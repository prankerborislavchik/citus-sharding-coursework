'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {harness, receipt, nextTurn} = require('./ui-harness.cjs');

test('reload restores an unfinished receipt outside the latest-20 list and reads its result', async () => {
  const first = harness();
  first.context.rememberAcceptedReceipt('1', receipt('old-intent'));
  const {context} = harness({storage: first.storage});
  context.restoreOrderIntent('1');
  const newer = Array.from({length: 20}, (_,id) => receipt(`newer-${id}`, {terminal: true, time: '2026-10-22T12:01:00Z'}));
  let resolveReceipt;
  const reads = [];
  context.request = async (key, url, options) => {
    if (url.endsWith('/requests')) return {requests: newer};
    reads.push({url, options});
    return new Promise((resolve) => { resolveReceipt = resolve; });
  };
  await context.loadOrderRequests();
  assert.equal(context.state.orderRequests.length, 21);
  assert.equal(reads.length, 1);
  assert.match(reads[0].url, /\/old-intent$/);
  assert.equal(reads[0].options.timeoutMs, 12000);
  assert.equal(context.state.orderRequests.find((item) => item.request_id === 'old-intent').status, 'queued');
  resolveReceipt(receipt('old-intent', {terminal: true, time: '2026-10-22T12:01:30Z'}));
  await nextTurn();
  assert.equal(context.state.orderRequests.find((item) => item.request_id === 'old-intent').status, 'completed');
});

test('a completed recovered receipt remains visible after another reload', async () => {
  const first = harness();
  first.context.rememberAcceptedReceipt('1', receipt('recovered'));
  first.context.request = async (key, url) => url.endsWith('/requests') ? {requests: []} : receipt('recovered', {terminal: true});
  await first.context.loadOrderRequests();
  await nextTurn();
  const reloaded = harness({storage: first.storage});
  reloaded.context.restoreOrderIntent('1');
  assert.equal(reloaded.context.state.orderRequests[0].request_id, 'recovered');
  assert.equal(reloaded.context.state.orderRequests[0].status, 'completed');
});

test('20 pending receipts use at most 3 concurrent reads without blocking list polling', {timeout: 2000}, async () => {
  const {context} = harness();
  const pending = Array.from({length: 20}, (_,id) => receipt(`pending-${id}`));
  const reads = [];
  const resolvers = [];
  context.request = async (key, url) => {
    if (url.endsWith('/requests')) return {requests: pending};
    reads.push(url);
    return new Promise((resolve) => resolvers.push(() => resolve(receipt(url.split('/').at(-1), {terminal: true}))));
  };
  await context.loadOrderRequests(); // Must finish while the receipt reads are still unresolved.
  assert.equal(reads.length, 3);
  await context.loadOrderRequests();
  assert.equal(reads.length, 3);
  for (const resolve of resolvers) resolve();
  await nextTurn();
});

test('a late receipt response updates only its original store after a store change', async () => {
  const {context} = harness();
  context.rememberAcceptedReceipt('1', receipt('store-one'));
  let resolveReceipt;
  context.request = async (key, url) => url.endsWith('/requests') ? {requests: []} : new Promise((resolve) => { resolveReceipt = resolve; });
  await context.loadOrderRequests();
  context.state.storeId = '2';
  context.restoreOrderIntent('2');
  resolveReceipt(receipt('store-one', {terminal: true}));
  await nextTurn();
  assert.equal(context.state.orderRequests.length, 0);
  assert.equal(context.knownReceipts('1')[0].status, 'completed');
  assert.equal(context.knownReceipts('2').length, 0);
});

test('failed receipt reads preserve the last confirmed nonterminal status', async () => {
  const {context, evaluate} = harness();
  context.rememberAcceptedReceipt('1', receipt('unknown'));
  context.restoreOrderIntent('1');
  context.request = async (key, url) => {
    if (url.endsWith('/requests')) return {requests: []};
    throw new Error('read timeout');
  };
  await context.loadOrderRequests();
  await nextTurn();
  assert.equal(context.knownReceipts('1')[0].status, 'queued');
  assert.equal(context.state.orderRequests[0].status, 'queued');
  assert.equal(evaluate('receiptReads.size'), 0);
});

test('the same receipt is retried no more often than once per 15 seconds', async () => {
  let now = Date.parse('2026-10-22T12:00:00Z');
  class Clock extends Date { static now() { return now; } }
  const {context} = harness({clock: Clock});
  context.rememberAcceptedReceipt('1', receipt('retry-later'));
  let reads = 0;
  context.request = async (key, url) => {
    if (url.endsWith('/requests')) return {requests: []};
    reads += 1;
    throw new Error('temporarily unavailable');
  };
  await context.loadOrderRequests(); await nextTurn();
  now += 14999;
  await context.loadOrderRequests(); await nextTurn();
  assert.equal(reads, 1);
  now += 1;
  await context.loadOrderRequests(); await nextTurn();
  assert.equal(reads, 2);
});
