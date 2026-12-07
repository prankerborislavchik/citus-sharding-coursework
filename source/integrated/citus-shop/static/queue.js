'use strict';

// Save the complete intent before sending it. An uncertain response never gets a new key.
function readLocal(key) {
  try { return JSON.parse(localStorage.getItem(key) || 'null'); } catch (_) { return null; }
}
function saveLocal(key, value) {
  try {
    if (value === null) localStorage.removeItem(key);
    else localStorage.setItem(key, JSON.stringify(value));
  } catch (_) {
    throw new Error('Не удалось сохранить намерение в браузере. Разрешите локальное хранилище и повторите: заявка ещё не отправлена.');
  }
}
// Accepted receipts outlive the recent-list window. Terminal results are immutable;
// retain the last 20 locally so a completed receipt remains visible after reload.
const receiptReads = new Set();
const receiptReadAt = new Map();
const receiptReadErrors = new Map();
const RECEIPT_READ_LIMIT = 3;
const RECEIPT_READ_INTERVAL = 15000;
function receiptKey(storeId) { return `citus-shop-receipts-v1:${storeId}`; }
function knownReceipts(storeId) {
  const saved = readLocal(receiptKey(storeId));
  return Array.isArray(saved) ? saved.filter((item) => item && typeof item.request_id === 'string') : [];
}
function mergeReceipts(...lists) {
  const merged = new Map();
  for (const item of lists.flat()) {
    const previous = merged.get(item.request_id);
    const newer = !previous || (!previous.terminal && item.terminal) ||
      (Boolean(previous.terminal) === Boolean(item.terminal) && Date.parse(item.updated_at || item.accepted_at) >= Date.parse(previous.updated_at || previous.accepted_at));
    if (newer) merged.set(item.request_id, item);
  }
  return [...merged.values()].sort((a, b) => Date.parse(b.accepted_at) - Date.parse(a.accepted_at));
}
function rememberReceipts(storeId, receipts) {
  const existing = knownReceipts(storeId);
  const existingIds = new Set(existing.map((item) => item.request_id));
  // Track our explicit receipts and every unfinished receipt encountered in the list.
  const merged = mergeReceipts(existing, receipts.filter((item) => !item.terminal || existingIds.has(item.request_id)));
  let finished = 0;
  const kept = merged.filter((item) => !item.terminal || finished++ < 20);
  saveLocal(receiptKey(storeId), kept);
  return kept;
}
function rememberAcceptedReceipt(storeId, receipt) {
  const saved = mergeReceipts(knownReceipts(storeId), [receipt]);
  saveLocal(receiptKey(storeId), saved);
}
function renderReceiptReadStatus(storeId) {
  if (String(state.storeId) !== String(storeId)) return;
  const prefix = `${storeId}:`;
  const uncertain = [...receiptReadErrors.keys()].filter((key) => key.startsWith(prefix));
  $('request-status').textContent = uncertain.length ? 'Не удалось уточнить часть заявок. Показаны последние подтверждённые сведения; проверка повторится автоматически.' : '';
}
function refreshKnownReceipts(storeId) {
  const now = Date.now();
  const pending = knownReceipts(storeId).filter((item) => !item.terminal)
    .sort((a, b) => (receiptReadAt.get(`${storeId}:${a.request_id}`) || 0) - (receiptReadAt.get(`${storeId}:${b.request_id}`) || 0) || Date.parse(a.accepted_at) - Date.parse(b.accepted_at));
  for (const receipt of pending) {
    if (receiptReads.size >= RECEIPT_READ_LIMIT) break;
    const key = `${storeId}:${receipt.request_id}`;
    if (receiptReads.has(key) || now - (receiptReadAt.get(key) || 0) < RECEIPT_READ_INTERVAL) continue;
    receiptReads.add(key); receiptReadAt.set(key, now);
    refreshOneReceipt(storeId, receipt.request_id, key);
  }
}
async function refreshOneReceipt(storeId, requestId, key) {
  try {
    const receipt = await request(`receipt:${key}`, `/api/stores/${encodeURIComponent(storeId)}/requests/${encodeURIComponent(requestId)}`, {timeoutMs: 12000});
    if (receipt.request_id !== requestId || String(receipt.store_id) !== String(storeId)) throw new Error('Ответ относится к другой заявке.');
    const known = rememberReceipts(storeId, [receipt]);
    receiptReadErrors.delete(key);
    if (String(state.storeId) !== String(storeId)) return;
    state.orderRequests = mergeReceipts(state.orderRequests || [], known, [receipt]);
    renderOrderRequests();
    await showAwaitedOrder(storeId);
  } catch (error) {
    // A failed receipt read never changes a request's last confirmed status.
    receiptReadErrors.set(key, error.message);
  } finally {
    receiptReads.delete(key);
    renderReceiptReadStatus(storeId);
  }
}
async function showAwaitedOrder(storeId) {
  if (String(state.storeId) !== String(storeId)) return;
  const awaited = (state.orderRequests || []).find((item) => item.request_id === state.awaitedRequest);
  if (awaited?.terminal && awaited.status === 'completed' && awaited.order_id) {
    state.awaitedRequest = null;
    await Promise.allSettled([loadOrder(awaited.order_id), loadOrders()]);
    if (String(state.storeId) !== String(storeId)) return;
    if (state.view === 'analytics') loadAnalytics();
    announce('Заказ оформлен и сохранён.');
  }
}
function intentKey(storeId) { return `citus-shop-order-intent-v1:${storeId}`; }
function restoreOrderIntent(storeId) {
  state.orderIntent = readLocal(intentKey(storeId));
  state.submitting = Boolean(state.orderIntent);
  state.intakeBusy = false;
  state.orderRequests = knownReceipts(storeId);
  state.requestsRendered = null;
  $('order-requests').innerHTML = '';
  $('request-status').textContent = '';
  if (state.orderIntent) for (const item of state.orderIntent.cart || []) state.cart.set(String(item.product_id), item);
  renderOrderIntent();
  renderOrderRequests();
}
function persistOrderIntent(intent) {
  saveLocal(intentKey(state.storeId), intent);
  state.orderIntent = intent;
}
function unlockCheckout() {
  state.submitting = Boolean(state.orderIntent);
  state.intakeBusy = false;
  $('store-select').disabled = false;
  $('customer-select').disabled = !state.customers.length || state.submitting;
  renderCart(); renderProducts(); renderOrderIntent();
}
function renderOrderIntent() {
  const intent = state.orderIntent;
  const node = $('order-intent');
  node.hidden = !intent;
  if (!intent) { node.innerHTML = ''; return; }
  const priceChanged = intent.phase === 'price_changed';
  node.innerHTML = `<h2>${priceChanged ? 'Подтвердите новую сумму' : 'Уточняем принятие заявки'}</h2><p>${priceChanged ? `Цены изменились до принятия. Заявка ещё не принята. Было ${money(intent.body.expected_total)}, теперь <strong>${money(intent.quote.total)}</strong>.` : 'Ответ сервера ещё не подтверждён. Мы сохраняем прежнее намерение: проверка повторит его с тем же ключом и не создаст второй заказ.'}</p>${priceChanged ? `<ul class="quote-items">${intent.quote.items.map((item) => `<li>${escapeHtml(item.title)} · ${number(item.quantity)} × ${money(item.unit_price)}</li>`).join('')}</ul>` : ''}${intent.message ? `<p class="field-error">${escapeHtml(intent.message)}</p>` : ''}<div class="request-actions">${priceChanged ? `<button type="button" class="button primary small" data-intent="confirm" ${state.intakeBusy ? 'disabled' : ''}>Подтвердить ${money(intent.quote.total)}</button><button type="button" class="button secondary small" data-intent="edit" ${state.intakeBusy ? 'disabled' : ''}>Вернуться к корзине</button>` : `<button type="button" class="button secondary small" data-intent="retry" ${state.intakeBusy ? 'disabled' : ''}>${state.intakeBusy ? 'Проверяем…' : 'Уточнить принятие'}</button>`}</div><span class="request-id">Ключ намерения ${escapeHtml(intent.body.idempotency_key)}</span>`;
}
async function submitOrder() {
  if (state.submitting) return;
  const customer = state.customers.find((item) => String(item.customer_id) === $('customer-select').value);
  if (!customer || !state.cart.size) { showCheckoutError('Выберите покупателя и добавьте хотя бы один товар.'); return; }
  const cart = [...state.cart.values()].map((item) => ({...item}));
  const cents = cart.reduce((sum, item) => sum + Math.round(Number(item.price) * 100) * item.quantity, 0);
  try {
    persistOrderIntent({phase: 'sending', storeId: state.storeId, cart, body: {idempotency_key: crypto.randomUUID(), customer_id: customer.customer_id, items: cart.map((item) => ({product_id: item.product_id, quantity: item.quantity})), expected_total: (cents / 100).toFixed(2)}});
    await sendOrderIntent();
  } catch (error) { showCheckoutError(error.message); }
}
async function sendOrderIntent() {
  if (!state.orderIntent || state.intakeBusy || state.orderIntent.phase === 'price_changed') return;
  const intent = state.orderIntent;
  state.submitting = true; state.intakeBusy = true; showCheckoutError('');
  $('store-select').disabled = true; $('customer-select').disabled = true;
  renderCart(); renderProducts(); renderOrderIntent();
  try {
    const result = await request('order-intake', `/api/stores/${encodeURIComponent(intent.storeId)}/requests`, {method: 'POST', body: JSON.stringify(intent.body)});
    if (!result.request_id || !result.accepted_at) throw new Error('Сервер не подтвердил сохранение заявки. Уточните результат с прежним ключом.');
    // Save the accepted receipt before removing the replayable intake intent.
    rememberAcceptedReceipt(intent.storeId, result);
    persistOrderIntent(null);
    state.cart.clear(); state.awaitedRequest = result.request_id;
    state.orderRequests = [result, ...(state.orderRequests || []).filter((item) => item.request_id !== result.request_id)];
    renderOrderRequests();
    announce(`Заявка принята. Подтверждённая сумма ${money(result.total)}. Ожидаем результат оформления.`);
    await loadOrderRequests(true);
  } catch (error) {
    if (error.code === 'price_changed' && error.data?.quote) {
      persistOrderIntent({...intent, phase: 'price_changed', quote: error.data.quote, message: null});
      announce('Сумма изменилась. Подтвердите новую цену отдельно.');
    } else if (error.status >= 400 && error.status < 500) {
      persistOrderIntent(null);
      showCheckoutError(`Заявка не принята: ${error.message}`);
    } else {
      // Timeout, HTTP 5xx, interrupted fetch, and malformed success may follow a commit.
      persistOrderIntent({...intent, phase: 'unknown', message: error.message});
    }
  } finally { unlockCheckout(); }
}
async function handleIntentClick(event) {
  const button = event.target.closest('[data-intent]');
  if (!button || !state.orderIntent || state.intakeBusy) return;
  try {
    if (button.dataset.intent === 'retry') await sendOrderIntent();
    if (button.dataset.intent === 'edit' && state.orderIntent.phase === 'price_changed') {
      persistOrderIntent(null); unlockCheckout(); showCheckoutError('Заявка не была принята. Измените корзину или подтвердите её заново.');
    }
    if (button.dataset.intent === 'confirm' && state.orderIntent.phase === 'price_changed') {
      const prior = state.orderIntent;
      persistOrderIntent({...prior, phase: 'sending', quote: null, message: null, body: {...prior.body, idempotency_key: crypto.randomUUID(), expected_total: String(prior.quote.total)}});
      await sendOrderIntent();
    }
  } catch (error) { showCheckoutError(error.message); }
}
const requestLabels = {queued: 'Принята, ждёт оформления', retrying: 'Повторяем оформление', reconciling: 'Уточняем результат', completed: 'Заказ оформлен', cancelled: 'Отменена', expired: 'Срок истёк', rejected: 'Отклонена'};
function renderOrderRequests() {
  const list = state.orderRequests || [];
  const signature = JSON.stringify(list);
  if (state.requestsRendered === signature) return;
  state.requestsRendered = signature;
  const expanded = new Set([...document.querySelectorAll('[data-request-details][open]')].map((node) => node.dataset.requestDetails));
  $('order-requests').innerHTML = list.length ? list.map((item) => {
    const uncertain = item.needs_reconciliation || (!item.terminal && ['cancelled', 'expired', 'rejected'].includes(item.status));
    const label = uncertain ? 'Уточняем результат' : requestLabels[item.status] || item.status;
    const final = item.terminal === true;
    return `<article class="request-card ${final && item.status === 'completed' ? 'complete' : ''}"><div class="request-heading"><strong>${escapeHtml(label)}</strong><span>${money(item.total)}</span></div><p class="request-time">Принята ${date(item.accepted_at)}<br>${final ? `Результат ${date(item.updated_at)}` : `Срок оформления — до ${date(item.expires_at)}`}</p>${item.cancel_requested && !final ? '<p>Отмена запрошена. Проверяем, успел ли оформиться заказ.</p>' : ''}${uncertain ? '<p>Подтверждения пока нет. Заказ уже мог сохраниться; это не отказ.</p>' : ''}${item.reason?.message ? `<p class="request-reason">${escapeHtml(item.reason.message)}</p>` : ''}<details data-request-details="${escapeHtml(item.request_id)}" ${expanded.has(String(item.request_id)) ? 'open' : ''}><summary>Состав и сведения о заявке</summary><ul class="quote-items">${(item.items || []).map((line) => `<li>${escapeHtml(line.title)} · ${number(line.quantity)} × ${money(line.unit_price)}</li>`).join('')}</ul><p class="quiet">Цены зафиксированы при принятии. Попыток оформления: ${number(item.attempts)}.</p><span class="request-id">Заявка ${escapeHtml(item.request_id)}</span>${item.order_id ? `<span class="request-id">Заказ ${escapeHtml(item.order_id)}</span>` : ''}</details><div class="request-actions">${item.order_id ? `<button type="button" class="button secondary small" data-request-order="${escapeHtml(item.order_id)}">Открыть заказ ↗</button>` : ''}${!final && !item.cancel_requested ? `<button type="button" class="text-button" data-cancel-request="${escapeHtml(item.request_id)}">Отменить заявку</button>` : ''}</div></article>`;
  }).join('') : '<p class="quiet">Принятых заявок пока нет. Здесь появятся их сохранённые результаты.</p>';
}
async function loadOrderRequests(silent = false) {
  if (state.storeId === null || requests.has('order-requests')) return;
  const storeId = state.storeId;
  if (!silent) $('request-status').textContent = 'Читаем сохранённые заявки…';
  try {
    const data = await request('order-requests', `/api/stores/${encodeURIComponent(storeId)}/requests`);
    if (String(state.storeId) !== String(storeId)) return;
    const known = rememberReceipts(storeId, data.requests);
    state.orderRequests = mergeReceipts(data.requests, known);
    renderReceiptReadStatus(storeId);
    renderOrderRequests();
    refreshKnownReceipts(storeId); // Bounded background reads; never wait for all receipts here.
    await showAwaitedOrder(storeId);
  } catch (error) {
    if (!isAbort(error) && String(state.storeId) === String(storeId)) {
      $('request-status').textContent = `Не удалось обновить заявки. Последние известные результаты сохранены на экране. ${error.message}`;
      refreshKnownReceipts(storeId);
    }
  }
}
async function handleRequestClick(event) {
  const order = event.target.closest('[data-request-order]');
  if (order) { loadOrder(order.dataset.requestOrder); return; }
  const button = event.target.closest('[data-cancel-request]');
  if (!button) return;
  button.disabled = true;
  const id = button.dataset.cancelRequest;
  const storeId = state.storeId;
  try {
    const result = await request(`cancel-request:${id}`, `/api/stores/${encodeURIComponent(storeId)}/requests/${encodeURIComponent(id)}/cancel`, {method: 'POST', body: '{}'});
    rememberReceipts(storeId, [result]);
    if (state.storeId !== storeId) return;
    state.orderRequests = state.orderRequests.map((item) => item.request_id === id ? result : item);
    renderOrderRequests();
    announce(result.terminal ? (requestLabels[result.status] || result.status) : 'Запрос отмены получен. Ожидаем подтверждённый результат.');
  } catch (error) {
    if (state.storeId === storeId) $('request-status').textContent = `Отмена пока не подтверждена. Обновите статус: ${error.message}`;
  } finally { if (state.storeId === storeId) { button.disabled = false; loadOrderRequests(true); } }
}
