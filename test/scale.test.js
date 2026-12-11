'use strict';

// Restart latency and disk growth at scale: 100k cards and 1M transactions
// must come back within 3 seconds, and pruning must keep disk use bounded.

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { loadConfig } = require('../src/config');
const { Engine } = require('../src/engine');
const { KIND_CHARGE, KIND_TOPUP } = require('../src/codec');

const silent = { info() {}, warn() {}, error() {}, debug() {} };

const CARDS = 100000;
const TXNS = 1000000;

async function build(dir, compactEveryBytes) {
  const config = loadConfig();
  config.dataDir = dir;
  config.compactEveryBytes = compactEveryBytes;
  config.maintenanceIntervalMs = 200;
  const engine = new Engine(config, silent);
  await engine.recover();
  engine.startMaintenance();
  for (let i = 0; i < CARDS; i++) {
    engine.apply({ txnId: `seed-${i}`, card: `card-${i}`, kind: KIND_TOPUP, amountCents: 100_000_000 });
  }
  for (let i = 0; i < TXNS; i++) {
    engine.apply({ txnId: `txn-${i}`, card: `card-${i % CARDS}`, kind: KIND_CHARGE, amountCents: 1 });
    if ((i & 0x7ff) === 0x7ff) await engine.commit();
  }
  await engine.commit();
  await engine.drain();
  // Let maintenance fold the log, then force a final covers-everything snapshot.
  await new Promise((r) => setTimeout(r, 300));
  await engine.checkpointNow();
  engine.close();
  return config;
}

function dirSize(dir) {
  let total = 0;
  for (const name of fs.readdirSync(dir)) {
    const p = path.join(dir, name);
    const st = fs.statSync(p);
    total += st.isDirectory() ? dirSize(p) : st.size;
  }
  return total;
}

test('1M transactions / 100k cards restart within 3s and compact disk usage', { timeout: 300000 }, async (t) => {
  const dir = fs.mkdtempSync('/tmp/gantry-scale-');
  const config = await build(dir, 8 * 1024 * 1024);

  const reopened = new Engine(config, silent);
  const t0 = process.hrtime.bigint();
  await reopened.recover();
  const restartMs = Number(process.hrtime.bigint() - t0) / 1e6;
  t.diagnostic(`restart ${restartMs.toFixed(0)}ms with ${reopened.txns.count} txns / ${reopened.cards.count} cards`);

  assert.equal(reopened.cards.count, CARDS);
  assert.ok(reopened.txns.count >= TXNS, `all live dedup rows should be restored, got ${reopened.txns.count}`);
  assert.ok(restartMs < 3000, `restart took ${restartMs.toFixed(0)}ms`);
  assert.ok(fs.readdirSync(path.join(dir, 'snapshots')).length > 0, 'a checkpoint should exist on disk');

  // A charge must be accepted promptly after restart.
  const t1 = process.hrtime.bigint();
  const r = reopened.apply({ txnId: 'after-restart', card: 'card-0', kind: KIND_CHARGE, amountCents: 1 });
  await reopened.commit();
  const acceptMs = Number(process.hrtime.bigint() - t1) / 1e6;
  assert.equal(r.result.outcome, 'applied');
  t.diagnostic(`first charge after restart ${acceptMs.toFixed(1)}ms`);
  assert.ok(acceptMs < 3000);

  // Disk usage is bounded by live state, not lifetime volume.
  const size = dirSize(dir);
  t.diagnostic(`data dir ${(size / 1e6).toFixed(1)}MB after ${TXNS + CARDS} writes`);
  assert.ok(size < 400 * 1024 * 1024, `data dir ${(size / 1e6).toFixed(1)}MB should stay bounded`);
  reopened.close();
});
