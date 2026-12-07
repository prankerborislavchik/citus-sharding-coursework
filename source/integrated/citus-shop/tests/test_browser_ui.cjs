/* Browser/HTTP contract tests. Requires Playwright on NODE_PATH; no database or Docker. */
const {test} = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const fs = require('node:fs/promises');
const path = require('node:path');
const {chromium} = require('playwright');

async function fixture(t, config = {}) {
  const requests = [];
  const orders = [];
  const receipts = new Map();
  const intakes = [];
  const worker = {service: 'worker-1', state: 'running', sql_ready: true, observed_at: '2026-10-22T12:00:00Z', message: ''};
  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url, 'http://localhost');
    requests.push({path: url.pathname, method: req.method, actionHeader: req.headers['x-coursework-action']});
    const json = (body, status = 200) => {
      res.writeHead(status, {'content-type': 'application/json'});
      res.end(JSON.stringify(body));
    };
    if (url.pathname.startsWith('/api/')) {
      if (url.pathname === '/api/stores' && config.globalAvailable) return json({stores: [{store_id: 7, name: 'Магазин №07'}]});
      if (url.pathname === '/api/health') return json({status: 'ok', scope: 'coordinator'});
      if (url.pathname === '/api/topology') return json({nodes: [], tables: [], placements: []});
      if (url.pathname === '/api/workers') return json({workers: [worker], observed_at: worker.observed_at});
      if (/^\/api\/workers\/worker-1\/(stop|start)$/.test(url.pathname) && req.method === 'POST') {
        if (req.headers['x-coursework-action'] !== 'worker-control') return json({error: {message: 'Missing action header'}}, 403);
        const action = url.pathname.endsWith('/stop') ? 'stop' : 'start';
        worker.state = action === 'stop' ? 'exited' : 'running'; worker.sql_ready = false;
        return json({service: worker.service, action, status: 'completed', message: 'Команда выполнена.', started_at: worker.observed_at, finished_at: worker.observed_at, duration_ms: 10, operation_id: 'fixture-action'});
      }
      if (url.pathname === '/api/stores/7') return json({store_id: 7, name: 'Магазин №07'});
      if (url.pathname === '/api/stores/7/customers') return json({customers: [{customer_id: 1, name: 'Покупатель 01'}]});
      if (url.pathname === '/api/stores/7/products') {
        if (config.hangProducts) return;
        if (config.failProducts) return json({error: {code: 'database_unavailable', message: 'Каталог магазина временно недоступен.'}}, 503);
        return json({products: [{product_id: 1, title: 'Проверенный товар', description: 'Каталог доступного магазина', category: 'beauty', price: '9.99'}], total: 1, categories: ['beauty']});
      }
      if (url.pathname === '/api/stores/7/requests' && req.method === 'POST') {
        let body = ''; for await (const chunk of req) body += chunk;
        const input = JSON.parse(body);
        intakes.push(input);
        if (receipts.has(input.idempotency_key)) return json(receipts.get(input.idempotency_key), 202);
        if (config.changedPrice && input.expected_total !== '10.99') return json({error: {code:'price_changed',message:'Сумма изменилась'},quote:{total:'10.99',items:[{product_id:1,title:'Проверенный товар',quantity:1,unit_price:'10.99'}]}},409);
        const quantity = input.items[0].quantity;
        const order = {store_id: 7, order_id: '9d0a7460-075b-44fe-a135-bff673e07ab7', customer_id: 1, customer_name: 'Покупатель 01', status: 'new', created_at: '2026-10-22T12:00:00Z', items: [{line_no: 1, product_id: 1, title: 'Проверенный товар', quantity, unit_price: '9.99', line_total: (9.99 * quantity).toFixed(2)}], total: (9.99 * quantity).toFixed(2)};
        orders.push(order);
        const receipt = {request_id:input.idempotency_key, store_id:7,customer_id:1,items:order.items,total:order.total,status:'completed',terminal:true,order_id:order.order_id,accepted_at:order.created_at,updated_at:order.created_at,expires_at:'2026-10-22T12:02:00Z',attempts:1};
        receipts.set(input.idempotency_key,receipt);
        if (config.invalidOrderResponse) { res.writeHead(201, {'content-type': 'application/json'}); res.end('{'); return; }
        return json(receipt, 202);
      }
      if (url.pathname === '/api/stores/7/requests') return json({requests:[...receipts.values()]});
      if (url.pathname.startsWith('/api/stores/7/requests/')) return json(receipts.get(url.pathname.split('/').pop()));
      if (url.pathname === '/api/stores/7/orders') return json({orders});
      if (url.pathname.startsWith('/api/stores/7/orders/')) return json(orders[0]);
      return json({error: {code: 'database_unavailable', message: 'Общий запрос недоступен.'}}, 503);
    }
    try {
      const file = url.pathname === '/' ? 'index.html' : url.pathname.replace(/^\/static\//, '');
      if (!['index.html', 'app.js', 'queue.js', 'cluster.js', 'style.css'].includes(file)) { res.writeHead(404); res.end(); return; }
      const content = await fs.readFile(path.join(__dirname, '../static', file));
      res.writeHead(200, {'content-type': file.endsWith('.js') ? 'text/javascript' : file.endsWith('.css') ? 'text/css' : 'text/html'});
      res.end(content);
    } catch { res.writeHead(500); res.end(); }
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const browser = await chromium.launch({headless: true, ...(process.env.PLAYWRIGHT_CHANNEL ? {channel:process.env.PLAYWRIGHT_CHANNEL} : {})}).catch(error => { server.close(); throw error; });
  const page = await browser.newPage();
  t.after(async () => {
    if (process.env.UI_SCREENSHOT_DIR) {
      await fs.mkdir(process.env.UI_SCREENSHOT_DIR, {recursive: true});
      const name = t.name.replace(/[^a-z0-9]+/gi, '-');
      await page.screenshot({path: path.join(process.env.UI_SCREENSHOT_DIR, `${name}-desktop.png`), fullPage: true});
      await page.setViewportSize({width: 390, height: 844});
      await page.screenshot({path: path.join(process.env.UI_SCREENSHOT_DIR, `${name}-mobile.png`), fullPage: true});
    }
    await browser.close(); server.closeAllConnections(); await new Promise(resolve => server.close(resolve));
  });
  return {page, base: `http://127.0.0.1:${server.address().port}`, requests, orders, worker, intakes};
}

test('a direct store opens and creates a readable order while the global list is unavailable', async t => {
  const {page, base, requests} = await fixture(t);
  await page.goto(`${base}/?store=7`);
  await page.getByRole('button', {name: 'Добавить Проверенный товар в заказ', exact: true}).click({timeout: 3000});
  await page.getByLabel('Покупатель', {exact: true}).selectOption('1');
  await page.getByRole('button', {name: 'Подтвердить заявку'}).click();
  await page.getByRole('heading', {name: 'Состав заказа'}).waitFor();
  assert.match(await page.locator('#order-detail').innerText(), /9,99/);
  await page.reload();
  await page.locator('[data-order]').first().click();
  await page.getByRole('heading', {name: 'Состав заказа'}).waitFor();
  assert.match(await page.locator('#order-detail').innerText(), /9,99/);
  assert.equal(requests.some(request => ['/api/stores', '/api/health'].includes(request.path)), false);
});

test('lost intake response replays exactly the same key after reload and creates one order', async t => {
  const {page, base, requests, intakes, orders} = await fixture(t, {invalidOrderResponse: true});
  await page.goto(`${base}/?store=7`);
  await page.getByRole('button', {name: 'Добавить Проверенный товар в заказ', exact: true}).click();
  await page.getByLabel('Покупатель', {exact: true}).selectOption('1');
  await page.getByRole('button', {name: 'Подтвердить заявку'}).click();
  await page.getByRole('heading', {name:'Уточняем принятие заявки'}).waitFor({timeout: 3000});
  await page.reload();
  await page.getByRole('heading', {name: 'Состав заказа'}).waitFor({timeout:5000});
  assert.equal(intakes.length, 2);
  assert.deepEqual(intakes[0], intakes[1]);
  assert.equal(orders.length, 1);
});

test('price change requires explicit confirmation with a new intent key', async t => {
  const {page, base, intakes} = await fixture(t, {changedPrice:true});
  await page.goto(`${base}/?store=7`);
  await page.getByRole('button', {name: 'Добавить Проверенный товар в заказ', exact: true}).click();
  await page.getByLabel('Покупатель', {exact: true}).selectOption('1');
  await page.getByRole('button', {name: 'Подтвердить заявку'}).click();
  await page.getByRole('heading', {name:'Подтвердите новую сумму'}).waitFor({timeout:3000});
  assert.equal(intakes.length,1);
  await page.locator('[data-intent="confirm"]').click();
  await page.getByRole('heading', {name:'Состав заказа'}).waitFor({timeout:3000});
  assert.equal(intakes.length,2);
  assert.notEqual(intakes[0].idempotency_key,intakes[1].idempotency_key);
  assert.equal(intakes[1].expected_total,'10.99');
});

test('a hung store read stops waiting and recovers with refresh without restarting the page', async t => {
  const config = {hangProducts: true};
  const {page, base} = await fixture(t, config);
  await page.goto(`${base}/?store=7`);
  await page.getByText(/Сервер не ответил за 15 секунд/).waitFor({timeout: 18000});
  config.hangProducts = false;
  await page.getByRole('button', {name: 'Обновить магазин', exact: true}).click();
  await page.getByRole('button', {name: 'Добавить Проверенный товар в заказ', exact: true}).waitFor({timeout: 3000});
  assert.equal(new URL(page.url()).searchParams.get('store'), '7');
});

test('overview controls one worker even when global analytics fail and distinguishes start from SQL readiness', async t => {
  const {page, base, requests, worker} = await fixture(t, {globalAvailable: true});
  await page.goto(base);
  await page.getByRole('heading', {name: 'Обзор стенда'}).waitFor({timeout: 3000});
  assert.equal(await page.getByRole('link', {name: 'Магазин №07', exact: true}).getAttribute('href'), '/?store=7');
  await page.getByRole('button', {name: 'Внезапно остановить worker-1', exact: true}).click();
  await page.getByText('Контейнер остановлен', {exact: true}).waitFor();
  await page.getByRole('button', {name: 'Вернуть worker-1', exact: true}).click();
  await page.getByText('Контейнер работает; SQL пока не подтверждён', {exact: true}).waitFor();
  worker.sql_ready = true;
  await page.getByRole('button', {name: 'Обновить состояние worker', exact: true}).click();
  await page.getByText('SQL отвечает', {exact: true}).waitFor();
  await page.getByRole('button', {name: 'Аналитика', exact: true}).click();
  await page.getByText(/Полная аналитика недоступна/).waitFor();
  assert.deepEqual(requests.filter(request => request.method === 'POST').map(request => [request.path, request.actionHeader]), [
    ['/api/workers/worker-1/stop', 'worker-control'], ['/api/workers/worker-1/start', 'worker-control']
  ]);
  await page.getByRole('button', {name: 'Обзор', exact: true}).click();
});

test('editing an existing cart cannot revive a catalogue after its refresh failed', async t => {
  const config = {};
  const {page, base} = await fixture(t, config);
  await page.goto(`${base}/?store=7`);
  await page.getByRole('button', {name: 'Добавить Проверенный товар в заказ', exact: true}).click();
  config.failProducts = true;
  await page.getByRole('button', {name: 'Обновить магазин', exact: true}).click();
  await page.locator('#catalog-status.error').waitFor({timeout: 3000});
  await page.getByRole('button', {name: 'Увеличить количество Проверенный товар', exact: true}).click();
  assert.equal(await page.locator('#products .product-card').count(), 0);
  assert.equal(await page.locator('#product-count').innerText(), '—');
  assert.match(await page.locator('#catalog-status').innerText(), /Каталог магазина временно недоступен/);
  assert.equal(await page.getByRole('spinbutton', {name: 'Количество Проверенный товар', exact: true}).inputValue(), '2');
});
