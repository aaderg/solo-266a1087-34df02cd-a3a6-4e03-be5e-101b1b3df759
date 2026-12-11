'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { startServer, client } = require('./helpers');

test('top-up then charge updates balance in integer cents', async (t) => {
  const srv = startServer();
  t.after(() => srv.stop());
  const api = client(await srv.ready);

  let r = await api.topup('C1', 'topup-1', 10000);
  assert.equal(r.status, 201);
  assert.equal(r.body.balanceCents, 10000);
  assert.equal(r.body.outcome, 'applied');
  assert.equal(r.body.duplicate, false);

  r = await api.charge('C1', 'charge-1', 2500);
  assert.equal(r.status, 201);
  assert.equal(r.body.balanceCents, 7500);

  r = await api.card('C1');
  assert.equal(r.status, 200);
  assert.deepEqual(r.body, { card: 'C1', balanceCents: 7500 });
});

test('unknown card is 404', async (t) => {
  const srv = startServer();
  t.after(() => srv.stop());
  const api = client(await srv.ready);
  const r = await api.card('nobody');
  assert.equal(r.status, 404);
});

test('insufficient balance is a durable refusal, not an error', async (t) => {
  const srv = startServer();
  t.after(() => srv.stop());
  const api = client(await srv.ready);

  await api.topup('C2', 'topup-2', 500);
  let r = await api.charge('C2', 'charge-2', 501);
  assert.equal(r.status, 201);
  assert.equal(r.body.outcome, 'insufficient');
  assert.equal(r.body.balanceCents, 500);

  r = await api.card('C2');
  assert.equal(r.body.balanceCents, 500);

  r = await api.txn('charge-2');
  assert.equal(r.status, 200);
  assert.equal(r.body.outcome, 'insufficient');
});

test('charge on an unknown card is refused with balance 0', async (t) => {
  const srv = startServer();
  t.after(() => srv.stop());
  const api = client(await srv.ready);
  const r = await api.charge('never-seen', 'charge-x', 100);
  assert.equal(r.status, 201);
  assert.equal(r.body.outcome, 'insufficient');
  assert.equal(r.body.balanceCents, 0);
});

test('amounts must be positive whole cents', async (t) => {
  const srv = startServer();
  t.after(() => srv.stop());
  const api = client(await srv.ready);
  for (const bad of [0, -5, 1.5, 'abc', null]) {
    const r = await api.topup('C3', `txn-${String(bad)}`, bad);
    assert.equal(r.status, 400, `amount ${bad}`);
  }
  const ok = await api.topup('C3', 'txn-string', '1234');
  assert.equal(ok.status, 201);
  assert.equal(ok.body.balanceCents, 1234);
});
