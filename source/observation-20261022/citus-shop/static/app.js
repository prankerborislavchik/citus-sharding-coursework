'use strict';

const $ = (id) => document.getElementById(id);
const escapeHtml = (value) => String(value ?? '').replace(/[&<>"']/g, (char) => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[char]));
const money = (value) => new Intl.NumberFormat('ru-RU', {style: 'currency', currency: 'USD', maximumFractionDigits: 2}).format(Number(value) || 0);
const number = (value) => new Intl.NumberFormat('ru-RU').format(Number(value) || 0);
const date = (value) => {
  const parsed = new Date(value);
  return Number.isNaN(parsed.getTime()) ? 'Дата не указана' : new Intl.DateTimeFormat('ru-RU', {day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit'}).format(parsed);
};
const categoryNames = {
  beauty: 'Красота', fragrances: 'Парфюмерия', furniture: 'Мебель', groceries: 'Продукты',
  'home-decoration': 'Для дома', 'kitchen-accessories': 'Для кухни', laptops: 'Ноутбуки',
  'mens-shirts': 'Мужская одежда', 'mens-shoes': 'Мужская обувь', 'mens-watches': 'Мужские часы',
  'mobile-accessories': 'Аксессуары', motorcycle: 'Мотоциклы', 'skin-care': 'Уход за кожей',
  smartphones: 'Смартфоны', 'sports-accessories': 'Спорт', sunglasses: 'Очки', tablets: 'Планшеты',
  tops: 'Топы', vehicle: 'Автомобили', 'womens-bags': 'Сумки', 'womens-dresses': 'Платья',
  'womens-jewellery': 'Украшения', 'womens-shoes': 'Женская обувь', 'womens-watches': 'Женские часы',
};
const categoryName = (value) => categoryNames[value] || value || 'Без категории';
const statusName = (value) => ({new: 'Новый', processing: 'В обработке', completed: 'Завершён'}[value] || value);
const state = {storeId: null, stores: [], customers: [], products: [], total: 0, offset: 0, limit: 24, cart: new Map(), submitting: false, view: 'shop', allStores: false};
const requests = new Map();
let searchTimer;

function announce(message) { $('live-message').textContent = message; }
function cancel(key) { requests.get(key)?.abort(); requests.delete(key); }
function isAbort(error) { return error.name === 'AbortError'; }

async function request(key, path, options = {}) {
  cancel(key);
  const controller = new AbortController();
  requests.set(key, controller);
  try {
    const response = await fetch(path, {...options, signal: controller.signal, headers: {'Accept': 'application/json', ...(options.body ? {'Content-Type': 'application/json'} : {}), ...options.headers}});
    const data = await response.json().catch(() => null);
    if (requests.get(key) !== controller) throw new DOMException('Запрос отменён', 'AbortError');
    if (!response.ok) {
      if (response.status === 503) setHealth(false);
      throw new Error(data?.error?.message || `Не удалось выполнить запрос (${response.status}). Повторите попытку.`);
    }
    if (data === null) throw new Error('Сервер вернул некорректный ответ. Повторите попытку.');
    return data;
  } catch (error) {
    if (isAbort(error)) throw error;
    if (error instanceof TypeError) {
      const networkError = new Error('Нет связи с сервером. Проверьте, что приложение запущено.');
      networkError.code = 'NETWORK';
      throw networkError;
    }
    throw error;
  } finally {
    if (requests.get(key) === controller) requests.delete(key);
  }
}

function setHealth(online) {
  $('health').className = `health ${online ? '' : 'offline'}`;
  $('health').innerHTML = `<span class="status-dot" aria-hidden="true"></span><span>${online ? 'БД подключена' : 'БД недоступна'}</span>`;
}
async function checkHealth() {
  try { const data = await request('health', '/api/health'); setHealth(data.status === 'ok'); }
  catch (error) { if (!isAbort(error)) setHealth(false); }
}
function showStatus(id, message, retry, error = false) {
  const node = $(id);
  node.hidden = false;
  node.classList.toggle('error', error);
  node.textContent = message;
  if (retry) {
    const button = document.createElement('button');
    button.type = 'button'; button.className = 'button secondary small'; button.textContent = 'Повторить';
    button.addEventListener('click', retry); node.append(' ', button);
  }
}
function showCheckoutError(message) { $('checkout-error').textContent = message; $('checkout-error').hidden = !message; }
function storePath(suffix) { return `/api/stores/${encodeURIComponent(state.storeId)}${suffix}`; }

async function loadStores() {
  $('global-error').hidden = true;
  try {
    const data = await request('stores', '/api/stores');
    state.stores = data.stores;
    if (!state.stores.length) throw new Error('Магазинов пока нет. Сначала подготовьте учебные данные.');
    $('store-select').innerHTML = state.stores.map((store) => `<option value="${escapeHtml(store.store_id)}">${escapeHtml(store.name)}</option>`).join('');
    $('store-select').disabled = false;
    await changeStore($('store-select').value);
  } catch (error) {
    if (isAbort(error)) return;
    showStatus('global-error', error.message, loadStores, true);
    showStatus('catalog-status', 'Каталог появится после загрузки магазинов.');
    $('products').setAttribute('aria-busy', 'false');
    $('recent-orders').textContent = 'Магазин не выбран.';
  }
}

async function changeStore(id) {
  clearTimeout(searchTimer);
  for (const key of ['customers', 'products', 'orders', 'order-detail', 'analytics']) cancel(key);
  const hadCart = state.cart.size > 0;
  state.storeId = id; state.offset = 0; state.cart.clear(); state.products = []; state.customers = [];
  $('product-search').value = ''; $('category-select').innerHTML = '<option value="">Все категории</option>';
  $('customer-select').innerHTML = '<option value="">Загрузка покупателей…</option>'; $('customer-select').disabled = true;
  $('customer-error').hidden = true; $('order-detail').hidden = true; showCheckoutError('');
  $('products').innerHTML = ''; $('recent-orders').innerHTML = ''; $('product-count').textContent = '—';
  const store = state.stores.find((item) => String(item.store_id) === String(id));
  $('store-tag').textContent = store?.name || `Магазин ${id}`;
  renderCart();
  announce(hadCart ? 'Магазин изменён. Корзина очищена, выбранные товары относятся к предыдущему магазину.' : 'Магазин изменён. Загружаем данные.');
  await Promise.allSettled([loadCustomers(), loadProducts(), loadOrders(), state.view === 'analytics' ? loadAnalytics() : Promise.resolve()]);
}

async function loadCustomers() {
  $('customer-error').hidden = true;
  $('customer-select').disabled = true;
  try {
    const data = await request('customers', storePath('/customers'));
    state.customers = data.customers;
    $('customer-select').innerHTML = '<option value="">Выберите покупателя</option>' + state.customers.map((customer) => `<option value="${escapeHtml(customer.customer_id)}">${escapeHtml(customer.name)}</option>`).join('');
    $('customer-select').disabled = !state.customers.length || state.submitting;
    if (!state.customers.length) showStatus('customer-error', 'В этом магазине пока нет покупателей.');
    updateSubmit();
  } catch (error) {
    if (isAbort(error)) return;
    $('customer-select').innerHTML = '<option value="">Покупатели недоступны</option>';
    showStatus('customer-error', error.message, loadCustomers, true);
  }
}

const paths = {
  box: '<path d="m4 7 8-4 8 4-8 4-8-4Zm0 0v10l8 4 8-4V7M12 11v10M8 5l8 4"/>',
  beauty: '<rect x="7" y="8" width="10" height="13" rx="2"/><path d="M9 8V3h6v5M9 15h6M10 3v-1h4v1"/>',
  furniture: '<path d="M5 12V7a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2v5M5 17v3m14-3v3M5 13V11H2v6h20v-6h-3v2H5Z"/>',
  groceries: '<path d="M5 9h14l-1 12H6L5 9ZM8 9V6a4 4 0 0 1 8 0v3M9 13v4m6-4v4"/>',
  device: '<rect x="6" y="2" width="12" height="20" rx="2"/><path d="M10 5h4M11 19h2"/>',
  laptop: '<path d="M4 17V5h16v12M2 17h20l-2 3H4l-2-3Z"/>',
  shirt: '<path d="m8 3-6 4 3 5 3-2v11h8V10l3 2 3-5-6-4a4 4 0 0 1-8 0Z"/>',
  watch: '<rect x="6" y="6" width="12" height="12" rx="4"/><path d="m8 6 1-5h6l1 5m-8 12 1 5h6l1-5M12 9v3l2 2"/>',
  glasses: '<circle cx="6" cy="14" r="4"/><circle cx="18" cy="14" r="4"/><path d="M10 14a2 2 0 0 1 4 0M2 14 4 5h3m15 9-2-9h-3"/>',
  shoes: '<path d="M3 12V5h5l2 6 7 4h4v5H3v-8Zm7-1-2 2m5 0-2 2M3 17h18"/>',
  car: '<path d="m5 8 2-5h10l2 5M3 8h18v10H3V8Zm0 10v3h3v-3m12 0v3h3v-3M6 12h3m6 0h3"/>',
  jewel: '<path d="m3 8 4-5h10l4 5-9 13L3 8Zm0 0h18M7 3l5 18 5-18M7 3l5 5 5-5"/>',
};
function productIcon(category) {
  let type = 'box';
  if (/beauty|fragrances|skin/.test(category)) type = 'beauty';
  else if (/furniture|decoration/.test(category)) type = 'furniture';
  else if (/groceries|bags/.test(category)) type = 'groceries';
  else if (/laptops/.test(category)) type = 'laptop';
  else if (/mobile|smartphones|tablets/.test(category)) type = 'device';
  else if (/shirts|tops|dresses/.test(category)) type = 'shirt';
  else if (/watches/.test(category)) type = 'watch';
  else if (/sunglasses/.test(category)) type = 'glasses';
  else if (/shoes/.test(category)) type = 'shoes';
  else if (/motorcycle|vehicle/.test(category)) type = 'car';
  else if (/jewellery/.test(category)) type = 'jewel';
  return `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width=".9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${paths[type]}</svg>`;
}

async function loadProducts() {
  if (state.storeId === null) return;
  const selectedCategory = $('category-select').value;
  const query = new URLSearchParams({q: $('product-search').value.trim(), category: selectedCategory, limit: String(state.limit), offset: String(state.offset)});
  showStatus('catalog-status', 'Загружаем каталог…');
  $('products').setAttribute('aria-busy', 'true'); $('products').innerHTML = ''; $('pagination').hidden = true;
  try {
    const data = await request('products', storePath(`/products?${query}`));
    state.products = data.products; state.total = data.total;
    const categories = [...new Set(data.categories)];
    if (selectedCategory && !categories.includes(selectedCategory)) categories.push(selectedCategory);
    $('category-select').innerHTML = '<option value="">Все категории</option>' + categories.map((category) => `<option value="${escapeHtml(category)}">${escapeHtml(categoryName(category))}</option>`).join('');
    $('category-select').value = selectedCategory;
    $('product-count').textContent = number(data.total);
    renderProducts();
    $('catalog-status').hidden = data.products.length > 0;
    if (!data.products.length) showStatus('catalog-status', 'Ничего не найдено. Попробуйте другое название или категорию.');
    $('pagination').hidden = data.total <= state.limit;
    $('previous-page').disabled = state.offset === 0;
    $('next-page').disabled = state.offset + state.limit >= data.total;
    $('page-label').textContent = `${state.offset + 1}–${Math.min(state.offset + state.limit, data.total)} из ${number(data.total)}`;
    $('products').setAttribute('aria-busy', 'false');
  } catch (error) {
    if (isAbort(error)) return;
    $('products').setAttribute('aria-busy', 'false');
    showStatus('catalog-status', error.message, loadProducts, true);
  }
}

function renderProducts() {
  $('products').innerHTML = state.products.map((product) => {
    const quantity = state.cart.get(String(product.product_id))?.quantity || 0;
    const tone = [...product.category || ''].reduce((sum, char) => sum + char.charCodeAt(0), 0) % 5;
    return `<article class="product-card"><div class="product-art" data-tone="${tone}">${productIcon(product.category || '')}</div><div class="product-body"><p class="product-category">${escapeHtml(categoryName(product.category))}</p><h3 class="product-title">${escapeHtml(product.title)}</h3><p class="product-description">${escapeHtml(product.description)}</p><div class="product-bottom"><span class="price">${money(product.price)}</span><button type="button" class="add-product ${quantity ? 'in-cart' : ''}" data-add="${escapeHtml(product.product_id)}" aria-label="Добавить ${escapeHtml(product.title)} в заказ${quantity ? `, уже ${quantity}` : ''}" ${state.submitting ? 'disabled' : ''}>${quantity ? `<span>${quantity}</span> +` : '+'}</button></div></div></article>`;
  }).join('');
}

function renderCart() {
  const items = [...state.cart.values()];
  const quantity = items.reduce((sum, item) => sum + item.quantity, 0);
  const cents = items.reduce((sum, item) => sum + Math.round(Number(item.price) * 100) * item.quantity, 0);
  $('cart-count').textContent = number(quantity); $('cart-total').textContent = money(cents / 100);
  $('clear-cart').hidden = !items.length; $('clear-cart').disabled = state.submitting;
  $('cart-items').innerHTML = !items.length ? `<div class="cart-empty">${productIcon('groceries')}<strong>Здесь начинается заказ</strong><p>Добавьте товары из каталога.<br>Они появятся в этой корзине.</p></div>` : items.map((item) => `<div class="cart-item"><p class="cart-item-title">${escapeHtml(item.title)}</p><div class="cart-item-row"><div class="quantity-control"><button type="button" data-quantity="${escapeHtml(item.product_id)}" data-delta="-1" aria-label="Уменьшить количество ${escapeHtml(item.title)}" ${state.submitting ? 'disabled' : ''}>−</button><input type="number" min="1" max="1000" step="1" value="${item.quantity}" data-quantity-input="${escapeHtml(item.product_id)}" aria-label="Количество ${escapeHtml(item.title)}" ${state.submitting ? 'disabled' : ''}><button type="button" data-quantity="${escapeHtml(item.product_id)}" data-delta="1" aria-label="Увеличить количество ${escapeHtml(item.title)}" ${state.submitting || item.quantity >= 1000 ? 'disabled' : ''}>+</button></div><span class="cart-item-price">${money(Math.round(Number(item.price) * 100) * item.quantity / 100)}</span><button type="button" class="remove-item" data-remove="${escapeHtml(item.product_id)}" aria-label="Убрать ${escapeHtml(item.title)} из заказа" ${state.submitting ? 'disabled' : ''}>×</button></div></div>`).join('');
  updateSubmit();
}
function updateSubmit() { $('submit-order').disabled = state.submitting || !state.cart.size || !$('customer-select').value; }
function updateCart() { renderCart(); renderProducts(); showCheckoutError(''); }
function focusControl(attribute, value, delta) {
  const control = [...document.querySelectorAll(`[${attribute}]`)].find((element) => element.getAttribute(attribute) === String(value) && (delta === undefined || element.dataset.delta === delta));
  control?.focus({preventScroll: true});
}

async function submitOrder() {
  if (state.submitting) return;
  const customer = state.customers.find((item) => String(item.customer_id) === $('customer-select').value);
  if (!customer || !state.cart.size) { showCheckoutError('Выберите покупателя и добавьте хотя бы один товар.'); return; }
  state.submitting = true; showCheckoutError('');
  $('store-select').disabled = true; $('customer-select').disabled = true;
  $('submit-order').innerHTML = 'Сохраняем заказ…'; renderCart(); renderProducts();
  try {
    const order = await request('create-order', storePath('/orders'), {method: 'POST', body: JSON.stringify({customer_id: customer.customer_id, items: [...state.cart.values()].map((item) => ({product_id: item.product_id, quantity: item.quantity}))})});
    cancel('order-detail');
    state.cart.clear(); renderOrder(order, true); announce(`Заказ сохранён. Сумма ${money(order.total)}.`);
    await loadOrders();
    if (state.view === 'analytics') loadAnalytics();
    checkHealth();
  } catch (error) {
    if (!isAbort(error)) showCheckoutError(error.code === 'NETWORK' ? 'Не удалось получить подтверждение от сервера. Обновите последние заказы, прежде чем создавать заказ повторно: он мог сохраниться.' : error.message);
  } finally {
    state.submitting = false; $('store-select').disabled = false; $('customer-select').disabled = !state.customers.length;
    $('submit-order').innerHTML = 'Создать заказ <span aria-hidden="true">↗</span>'; renderCart(); renderProducts();
  }
}

async function loadOrders() {
  if (state.storeId === null) return;
  showStatus('recent-orders', 'Загружаем заказы…'); $('refresh-orders').disabled = true;
  try {
    const data = await request('orders', storePath('/orders?limit=10'));
    const node = $('recent-orders'); node.className = '';
    node.innerHTML = data.orders.length ? data.orders.map((order) => `<button type="button" class="recent-order" data-order="${escapeHtml(order.order_id)}" aria-label="Открыть заказ ${escapeHtml(order.order_id)} покупателя ${escapeHtml(order.customer_name)}"><span class="recent-order-icon" aria-hidden="true">↗</span><span><span class="recent-order-name">${escapeHtml(order.customer_name)}</span><span class="recent-order-date">${date(order.created_at)} · ${escapeHtml(statusName(order.status))}</span></span><span class="recent-order-total">${money(order.total)}</span></button>`).join('') : '<p class="quiet">Заказов ещё нет. Создайте первый.</p>';
  } catch (error) { if (!isAbort(error)) showStatus('recent-orders', error.message, loadOrders, true); }
  finally { $('refresh-orders').disabled = false; }
}
async function loadOrder(id) {
  showStatus('order-detail', 'Читаем сохранённый заказ…');
  try {
    const order = await request('order-detail', storePath(`/orders/${encodeURIComponent(id)}`));
    renderOrder(order, false);
    $('order-detail').scrollIntoView({behavior: 'smooth', block: 'nearest'});
  } catch (error) { if (!isAbort(error)) showStatus('order-detail', error.message, () => loadOrder(id), true); }
}
function renderOrder(order, created) {
  const node = $('order-detail'); node.hidden = false; node.className = 'order-result';
  node.innerHTML = `<p class="eyebrow">${created ? '✓ ЗАКАЗ СОХРАНЁН' : 'СОХРАНЁННЫЙ ЗАКАЗ'}</p><h2 id="order-detail-heading">${created ? 'Всё готово' : 'Состав заказа'}</h2><p class="order-meta">${escapeHtml(order.customer_name)}<br>${date(order.created_at)} · ${escapeHtml(statusName(order.status))}<span class="order-uuid">ID ${escapeHtml(order.order_id)}</span></p><table class="order-lines"><caption class="sr-only">Позиции сохранённого заказа</caption><thead class="sr-only"><tr><th>Товар и количество</th><th>Сумма</th></tr></thead><tbody>${order.items.map((item) => `<tr><td>${escapeHtml(item.title)}<small>${number(item.quantity)} × ${money(item.unit_price)}</small></td><td>${money(item.line_total)}</td></tr>`).join('')}</tbody></table><div class="order-saved-total"><span>Итог из базы данных</span><strong>${money(order.total)}</strong></div><p class="order-detail-note">Цена каждой позиции сохранена на момент оформления.</p>`;
}

async function loadAnalytics() {
  if (state.storeId === null) return;
  $('analytics-content').hidden = true; showStatus('analytics-status', 'Считаем продажи по сохранённым заказам…');
  const all = state.allStores;
  try {
    const data = await request('analytics', `/api/analytics${all ? '' : `?store_id=${encodeURIComponent(state.storeId)}`}`);
    $('analytics-status').hidden = true;
    const metrics = [{label: 'Выручка', value: money(data.revenue), note: 'Сумма позиций заказов'}, {label: 'Заказы', value: number(data.order_count), note: 'Всего оформлено'}, {label: 'Средний заказ', value: money(data.average_order), note: 'Выручка / число заказов'}, {label: 'Покупатели', value: number(data.customer_count), note: 'В выбранной области'}];
    const stores = [...data.stores].sort((a, b) => Number(b.revenue) - Number(a.revenue));
    const max = Math.max(...stores.map((store) => Number(store.revenue)), 0);
    const rows = stores.map((store, index) => `<div class="bar-row" ${index >= 12 ? 'data-extra-store hidden' : ''}><div class="bar-label">${escapeHtml(store.name)}<small>Заказов: ${number(store.order_count)}</small></div><div class="bar-track" role="img" aria-label="Выручка ${escapeHtml(store.name)}: ${money(store.revenue)}"><div class="bar-fill" style="width:${max > 0 ? Math.max(0, Math.min(100, Number(store.revenue) / max * 100)) : 0}%"></div></div><span class="bar-value">${money(store.revenue)}</span></div>`).join('');
    $('analytics-content').innerHTML = `<div class="metric-grid">${metrics.map((metric) => `<div class="metric-card"><span class="metric-label">${metric.label}</span><strong class="metric-value">${metric.value}</strong><span class="metric-unit">${metric.note}</span></div>`).join('')}</div><section class="surface"><h2>Выручка по магазинам</h2><p class="surface-description">${all ? 'Общий взгляд на продажи всех магазинов.' : 'Данные только выбранного магазина.'}</p>${rows || '<p class="quiet">Данных пока нет.</p>'}${stores.length > 12 ? `<button type="button" class="button secondary small" id="show-all-stores">Показать все ${number(stores.length)} магазинов</button><p id="stores-limit-note" class="quiet">Сейчас показаны 12 магазинов с наибольшей выручкой.</p>` : ''}<p class="scope-note">${all ? 'Область: все магазины.' : `Область: ${escapeHtml(state.stores.find((store) => String(store.store_id) === String(state.storeId))?.name || state.storeId)}.`} Учебные цены в USD.</p></section>`;
    $('analytics-content').hidden = false;
    $('show-all-stores')?.addEventListener('click', () => { document.querySelectorAll('[data-extra-store]').forEach((row) => { row.hidden = false; }); $('show-all-stores').hidden = true; $('stores-limit-note').hidden = true; });
  } catch (error) { if (!isAbort(error)) showStatus('analytics-status', error.message, loadAnalytics, true); }
}

async function loadTopology() {
  $('cluster-content').hidden = true; $('refresh-topology').disabled = true;
  showStatus('cluster-status', 'Читаем состояние кластера…');
  try {
    const data = await request('topology', '/api/topology');
    $('cluster-status').hidden = true;
    const tableRows = data.tables.map((table) => `<tr><td><code>${escapeHtml(table.name)}</code></td><td><span class="type-pill ${table.type === 'reference' ? 'reference' : ''}">${table.type === 'reference' ? 'Справочник' : table.type === 'distributed' ? 'Распределённая' : escapeHtml(table.type)}</span></td><td><code>${escapeHtml(table.distribution_column || '—')}</code></td><td>${escapeHtml(table.colocation_id ?? '—')}</td><td>${number(table.shard_count)}</td></tr>`).join('');
    const placementRows = data.placements.map((placement) => `<tr><td>${escapeHtml(placement.node)}</td><td><code>${escapeHtml(placement.table)}</code></td><td>${number(placement.shard_count)}</td></tr>`).join('');
    $('cluster-content').innerHTML = `<div class="cluster-explanation"><span class="cluster-symbol" aria-hidden="true">↳</span><div><strong>Один магазин — связанные данные рядом</strong><p>Ключ <code>store_id</code> распределяет покупателей, товары и заказы. Связанные записи размещаются на одном рабочем узле: запрос заказа может получить его позиции без обмена между узлами. Справочник статусов доступен на каждом узле.</p></div></div><div class="node-grid">${data.nodes.map((node) => `<article class="node-card"><div class="node-header"><span class="node-role">${node.role === 'coordinator' ? 'Координатор' : node.role === 'worker' ? 'Рабочий узел' : escapeHtml(node.role)}</span><span class="node-state ${node.active ? '' : 'inactive'}"><span class="status-dot" aria-hidden="true"></span>${node.active ? 'Активен в Citus' : 'Неактивен'}</span></div><h2 class="node-host">${escapeHtml(node.host)}</h2><div class="node-port">Порт ${escapeHtml(node.port)} · узел ${escapeHtml(node.node_id)}</div><div class="node-shards"><strong>${number(node.shard_count)}</strong> размещений шардов</div></article>`).join('')}</div><section class="surface"><h2>Таблицы и распределение</h2><p class="surface-description">Одинаковая группа колокации объединяет связанные распределённые таблицы.</p><div class="table-wrap"><table class="data-table"><thead><tr><th>Таблица</th><th>Тип</th><th>Ключ</th><th>Колокация</th><th>Шарды</th></tr></thead><tbody>${tableRows}</tbody></table></div></section><section class="surface"><h2>Размещения на узлах</h2><p class="surface-description">Количество шардов каждой таблицы на каждом узле.</p><div class="table-wrap"><table class="data-table"><thead><tr><th>Узел</th><th>Таблица</th><th>Шарды</th></tr></thead><tbody>${placementRows}</tbody></table></div></section><p class="quiet">«Активен в Citus» — состояние узла в метаданных, а не проверка его доступности. Индикатор БД в верхней панели проверяет распределённый запрос через координатор.</p>`;
    $('cluster-content').hidden = false;
  } catch (error) { if (!isAbort(error)) showStatus('cluster-status', error.message, loadTopology, true); }
  finally { $('refresh-topology').disabled = false; }
}

function setView(view) {
  state.view = view;
  document.querySelectorAll('[data-view]').forEach((button) => {
    const selected = button.dataset.view === view; button.classList.toggle('active', selected);
    if (selected) button.setAttribute('aria-current', 'page'); else button.removeAttribute('aria-current');
  });
  for (const name of ['shop', 'analytics', 'cluster']) $(`view-${name}`).hidden = view !== name;
  if (view === 'analytics') loadAnalytics();
  if (view === 'cluster') loadTopology();
}
function setScope(all) {
  state.allStores = all;
  $('scope-current').classList.toggle('selected', !all); $('scope-current').setAttribute('aria-pressed', String(!all));
  $('scope-all').classList.toggle('selected', all); $('scope-all').setAttribute('aria-pressed', String(all));
  loadAnalytics();
}

$('store-select').addEventListener('change', (event) => changeStore(event.target.value));
$('customer-select').addEventListener('change', () => { updateSubmit(); showCheckoutError(''); });
$('product-search').addEventListener('input', () => { clearTimeout(searchTimer); cancel('products'); searchTimer = setTimeout(() => { state.offset = 0; loadProducts(); }, 250); });
$('category-select').addEventListener('change', () => { clearTimeout(searchTimer); state.offset = 0; loadProducts(); });
$('previous-page').addEventListener('click', () => { state.offset = Math.max(0, state.offset - state.limit); loadProducts(); });
$('next-page').addEventListener('click', () => { state.offset += state.limit; loadProducts(); });
$('products').addEventListener('click', (event) => {
  const button = event.target.closest('[data-add]'); if (!button || state.submitting) return;
  const product = state.products.find((item) => String(item.product_id) === button.dataset.add); if (!product) return;
  const item = state.cart.get(String(product.product_id));
  if (!item && state.cart.size >= 100) { showCheckoutError('В одном заказе может быть не более 100 разных товаров.'); return; }
  if (item && item.quantity >= 1000) { announce('Максимальное количество товара — 1000.'); return; }
  state.cart.set(String(product.product_id), {...product, quantity: (item?.quantity || 0) + 1});
  updateCart(); focusControl('data-add', product.product_id); announce(`${product.title} добавлен в заказ.`);
});
$('cart-items').addEventListener('click', (event) => {
  if (state.submitting) return;
  const remove = event.target.closest('[data-remove]');
  if (remove) { state.cart.delete(remove.dataset.remove); updateCart(); return; }
  const button = event.target.closest('[data-quantity]'); if (!button) return;
  const item = state.cart.get(button.dataset.quantity); if (!item) return;
  const quantity = item.quantity + Number(button.dataset.delta);
  if (quantity <= 0) state.cart.delete(button.dataset.quantity); else item.quantity = Math.min(1000, quantity);
  updateCart(); focusControl('data-quantity', item.product_id, button.dataset.delta);
});
$('cart-items').addEventListener('change', (event) => {
  const input = event.target.closest('[data-quantity-input]'); if (!input || state.submitting) return;
  const item = state.cart.get(input.dataset.quantityInput); if (!item) return;
  const quantity = Number(input.value);
  if (!Number.isInteger(quantity) || quantity < 1 || quantity > 1000) { input.value = String(item.quantity); showCheckoutError('Количество должно быть целым числом от 1 до 1000.'); return; }
  item.quantity = quantity; updateCart(); focusControl('data-quantity-input', item.product_id);
});
$('clear-cart').addEventListener('click', () => { state.cart.clear(); updateCart(); announce('Корзина очищена.'); });
$('submit-order').addEventListener('click', submitOrder);
$('refresh-orders').addEventListener('click', loadOrders);
$('recent-orders').addEventListener('click', (event) => { const button = event.target.closest('[data-order]'); if (button) loadOrder(button.dataset.order); });
document.querySelectorAll('[data-view]').forEach((button) => button.addEventListener('click', () => setView(button.dataset.view)));
$('scope-current').addEventListener('click', () => setScope(false)); $('scope-all').addEventListener('click', () => setScope(true));
$('refresh-topology').addEventListener('click', loadTopology);
renderCart(); checkHealth(); loadStores(); setInterval(checkHealth, 30000);
