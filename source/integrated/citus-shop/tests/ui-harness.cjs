'use strict';

const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const {webcrypto} = require('node:crypto');

const staticDirectory = path.join(__dirname, '..', 'static');
const readScript = (name) => fs.readFileSync(path.join(staticDirectory, name), 'utf8');
const nextTurn = () => new Promise(setImmediate);

function receipt(id, {storeId = 1, terminal = false, time = '2026-10-22T12:00:00Z'} = {}) {
  return {
    request_id: id, store_id: storeId, customer_id: 3, accepted_at: time, updated_at: time,
    expires_at: '2026-10-22T12:02:00Z', status: terminal ? 'completed' : 'queued',
    terminal, needs_reconciliation: false, items: [], total: '9.00', order_id: terminal ? id : null,
  };
}

function harness({storage = new Map(), cluster = false, intakeOnly = false, clock = Date} = {}) {
  const elements = new Map();
  function element(id) {
    if (!elements.has(id)) elements.set(id, {value: '', innerHTML: '', textContent: '', hidden: false, disabled: false});
    return elements.get(id);
  }
  const context = vm.createContext({
    console, Date: clock, crypto: webcrypto, AbortController, DOMException, setTimeout, clearTimeout,
    localStorage: {
      getItem: (key) => storage.get(key),
      setItem: (key, value) => storage.set(key, value),
      removeItem: (key) => storage.delete(key),
    },
    document: {querySelectorAll: () => []}, $: element,
    state: {storeId: '1', customers: [{customer_id: 3}], cart: new Map(), submitting: false, orderRequests: []},
    requests: new Map(), money: String, number: String, date: String, escapeHtml: (value) => String(value ?? ''),
    renderCart() {}, renderProducts() {}, showCheckoutError() {}, showStatus() {}, announce() {}, setHealth() {},
    isAbort: (error) => error.name === 'AbortError',
    storePath: (suffix) => '/api/stores/1' + suffix,
    loadOrder: async () => {}, loadOrders: async () => {}, loadAnalytics: async () => {},
  });
  vm.runInContext(readScript('queue.js'), context, {filename: 'queue.js'});
  // Intake tests isolate POST recovery; receipt tests exercise the real list poll.
  if (intakeOnly) vm.runInContext('loadOrderRequests = async () => {};', context);
  if (cluster) {
    vm.runInContext(readScript('cluster.js'), context, {filename: 'cluster.js'});
    vm.runInContext('loadTopology = async () => {};', context);
  }
  element('customer-select').value = '3';
  return {context, storage, element, evaluate: (code) => vm.runInContext(code, context)};
}

function addCartItem(context) {
  context.state.cart.set('11', {product_id: 11, quantity: 2, price: '4.50', title: 'Чай'});
}

module.exports = {harness, receipt, addCartItem, nextTurn, readScript};
