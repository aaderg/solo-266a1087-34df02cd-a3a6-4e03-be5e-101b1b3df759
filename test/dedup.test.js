'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { startServer, client } = require('./helpers');

test('resending the same transaction returns the first result and balance', async (t) => {
  const srv = startServer();
  t.after(() => srv.stop());
  const api = client(await srv.ready);

  await api.topup('D1', 'd-topup', 10000);
  const first = await api.charge('D1', 'd-charge', 3000);
  assert.equal(first.body.balanceCents, 7000);
  assert.equal(first.body.duplicate, false);

  // A later top-up must not change what the retry reports.
  await api.topup('D1', 'd-topup-2', 500);

  const again = await api.charge('D1', 'd-charge', 3000);
  assert.equal(again.status, 200);
  assert.equal(again.body.duplicate, true);
  assert.equal(again.body.balanceCents, 7000);
  assert.equal(again.body.ts, first.body.ts);

  // And the balance was debited only once.
  const card = await api.card('D1');
  assert.equal(card.body.balanceCents, 7500);
});

test('a duplicate is visible through the transaction query too', async (t) => {
  const srv = startServer();
  t.after(() => srv.stop());
  const api = client(await srv.ready);
  await api.topup('D2', 'd2-topup', 400);
  await api.charge('D2', 'd2-charge', 300);
  const r = await api.txn('d2-charge');
  assert.equal(r.status, 200);
  assert.equal(r.body.balanceCents, 100);
});

test('same id with a different amount or card is a conflict', async (t) => {
  const srv = startServer();
  t.after(() => srv.stop());
  const api = client(await srv.ready);
  await api.topup('D3', 'd3-topup', 1000);
  await api.charge('D3', 'd3-charge', 100);

  const wrongAmount = await api.charge('D3', 'd3-charge', 101);
  assert.equal(wrongAmount.status, 409);

  const wrongCard = await api.charge('D4', 'd3-charge', 100);
  assert.equal(wrongCard.status, 409);

  const wrongKind = await api.topup('D3', 'd3-charge', 100);
  assert.equal(wrongKind.status, 409);

  // The original still answers normally.
  const same = await api.charge('D3', 'd3-charge', 100);
  assert.equal(same.status, 200);
  assert.equal(same.body.duplicate, true);
});

test('dedup survives a restart and later top-ups', async (t) => {
  const srv = startServer({ env: { DEDUP_RETENTION_MS: '3600000' } });
  const api = client(await srv.ready);
  await api.topup('D5', 'd5-topup', 2000);
  const first = await api.charge('D5', 'd5-charge', 700);
  await api.topup('D5', 'd5-topup-2', 1000);
  await srv.stop();

  const srv2 = startServer({ dataDir: srv.dir, env: { DEDUP_RETENTION_MS: '3600000' } });
  t.after(() => srv2.stop());
  const api2 = client(await srv2.ready);

  const card = await api2.card('D5');
  assert.equal(card.body.balanceCents, 2300, 'balance includes both top-ups and the charge');

  const replay = await api2.charge('D5', 'd5-charge', 700);
  assert.equal(replay.status, 200);
  assert.equal(replay.body.duplicate, true);
  assert.equal(replay.body.balanceCents, first.body.balanceCents);
  assert.equal(replay.body.balanceCents, 1300, 'balance as of the first commit, not the restart balance');
});

test('ids are not deduplicated once the retention window has elapsed', async (t) => {
  // Short retention: after the pause below, the window is closed.
  const srv = startServer({ env: { DEDUP_RETENTION_MS: '300' } });
  t.after(() => srv.stop());
  const api = client(await srv.ready);
  await api.topup('D6', 'd6-topup', 1000);
  const first = await api.charge('D6', 'd6-charge', 100);
  assert.equal(first.body.balanceCents, 900);

  await new Promise((r) => setTimeout(r, 450));

  const reused = await api.topup('D6', 'd6-charge', 250);
  assert.equal(reused.status, 201, 'reuse after the window is a new transaction');
  assert.equal(reused.body.duplicate, false);
  assert.equal(reused.body.balanceCents, 1150);

  const card = await api.card('D6');
  assert.equal(card.body.balanceCents, 1150);

  const lookup = await api.txn('d6-charge');
  assert.equal(lookup.status, 200);
  assert.equal(lookup.body.kind, 'topup');
  assert.equal(lookup.body.balanceCents, 1150);
});
