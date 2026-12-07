'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {harness, receipt, addCartItem, readScript} = require('./ui-harness.cjs');

test('lost intake response survives reload and replays exactly the same body and key', async () => {
  const first = harness({intakeOnly: true});
  addCartItem(first.context);
  let originalBody;
  first.context.request = async (key, url, options) => {
    originalBody = options.body;
    throw new TypeError('connection lost after possible commit');
  };
  await first.context.submitOrder();
  assert.equal(first.context.state.orderIntent.phase, 'unknown');
  assert.equal(first.context.state.submitting, true);
  assert.equal(JSON.parse(originalBody).expected_total, '9.00');

  const reloaded = harness({storage: first.storage, intakeOnly: true});
  reloaded.context.restoreOrderIntent('1');
  let repeatedBody;
  reloaded.context.request = async (key, url, options) => {
    repeatedBody = options.body;
    return receipt('accepted-1');
  };
  await reloaded.context.sendOrderIntent();
  assert.equal(repeatedBody, originalBody);
  assert.equal(reloaded.context.state.orderIntent, null);
  assert.equal(reloaded.context.state.cart.size, 0);
  assert.equal(reloaded.context.state.submitting, false);
  assert.equal(reloaded.context.knownReceipts('1')[0].request_id, 'accepted-1');
});

test('changed price requires explicit confirmation and a new intent key', async () => {
  const {context} = harness({intakeOnly: true});
  addCartItem(context);
  context.request = async () => {
    const error = new Error('price changed');
    Object.assign(error, {status: 409, code: 'price_changed', data: {quote: {
      total: '12.00', items: [{title: 'Чай', quantity: 2, unit_price: '6.00'}],
    }}});
    throw error;
  };
  await context.submitOrder();
  const originalKey = context.state.orderIntent.body.idempotency_key;
  assert.equal(context.state.orderIntent.phase, 'price_changed');
  const calls = [];
  context.request = async (key, url, options) => {
    calls.push(JSON.parse(options.body));
    return receipt('accepted-2');
  };
  await context.sendOrderIntent();
  assert.equal(calls.length, 0, 'restoring a quote must not confirm it');
  await context.handleIntentClick({target: {closest: () => ({dataset: {intent: 'confirm'}})}});
  assert.equal(calls.length, 1);
  assert.equal(calls[0].expected_total, '12.00');
  assert.notEqual(calls[0].idempotency_key, originalKey);
  assert.equal(context.state.orderIntent, null);
});

test('definitive validation rejection unlocks the unchanged cart', async () => {
  const {context} = harness({intakeOnly: true});
  addCartItem(context);
  context.request = async () => { throw Object.assign(new Error('invalid customer'), {status: 400}); };
  await context.submitOrder();
  assert.equal(context.state.orderIntent, null);
  assert.equal(context.state.cart.size, 1);
  assert.equal(context.state.submitting, false);
});

test('node controls require two remaining workers and draining before removal', () => {
  const {context} = harness({cluster: true});
  const nodes = [1, 2, 3].map((id) => ({
    host: `worker-${id}`, running: true, registered: true, active: true,
    should_have_shards: true, distributed_shards: 12,
  }));
  const allowed = (node, all, action) => context.clusterRules(node, all).find((rule) => rule.action === action).allowed;
  assert.equal(allowed(nodes[0], nodes, 'drain'), true);
  assert.equal(allowed(nodes[0], nodes.slice(0, 2), 'drain'), false);
  assert.equal(allowed(nodes[0], nodes, 'remove'), false);
  assert.equal(allowed(nodes[0], nodes, 'stop'), false);
  const empty = {...nodes[2], should_have_shards: false, distributed_shards: 0};
  assert.equal(allowed(empty, [nodes[0], nodes[1], empty], 'remove'), true);
  const stopped = {...empty, running: false, registered: false, active: false};
  assert.equal(allowed(stopped, [nodes[0], nodes[1], stopped], 'start'), true);
});

test('lost node-operation response survives reload with the original intent key', async () => {
  const first = harness({cluster: true});
  first.context.pendingOperation({action: 'start', node: 'worker-3', idempotency_key: 'operation-intent-1'});
  let originalBody;
  first.context.request = async (key, url, options) => {
    originalBody = options.body;
    throw new Error('lost response');
  };
  await first.context.sendClusterOperation();
  const reloaded = harness({storage: first.storage, cluster: true});
  assert.equal(reloaded.evaluate('clusterPending.idempotency_key'), 'operation-intent-1');
  reloaded.context.request = async (key, url, options) => {
    assert.equal(options.body, originalBody);
    return {id: 'operation-1', action: 'start', status: 'queued'};
  };
  await reloaded.context.sendClusterOperation();
  assert.equal(reloaded.evaluate('clusterPending'), null);
});

test('receipt transport timeout aborts fetch and releases the request slot', async () => {
  const {context, evaluate} = harness();
  context.cancel = (key) => { context.requests.get(key)?.abort(); context.requests.delete(key); };
  context.fetch = (url, options) => new Promise((resolve, reject) => {
    options.signal.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')));
  });
  // app.js is a classic browser script; load only its transport function to avoid page startup.
  const source = readScript('app.js');
  evaluate(source.slice(source.indexOf('async function request('), source.indexOf('function setHealth(')));
  await assert.rejects(context.request('receipt:test', '/api/test', {timeoutMs: 5}), (error) => error.code === 'TIMEOUT');
  assert.equal(context.requests.size, 0);
});
