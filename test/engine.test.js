'use strict';

// Unit tests for the storage primitives: frame encoding, torn-tail recovery,
// snapshot round-trip, and the card/txn table semantics.

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const { loadConfig } = require('../src/config');
const { Engine } = require('../src/engine');
const { IdTable } = require('../src/ids');
const {
  crc32, KIND_CHARGE, KIND_TOPUP, OUTCOME_APPLIED, OUTCOME_INSUFFICIENT,
  txnRecordBytes, writeTxnRecord,
} = require('../src/codec');
const { Wal } = require('../src/wal');

const silent = { info() {}, warn() {}, error() {}, debug() {} };

test('crc32 matches the standard check value', () => {
  assert.equal(crc32(Buffer.from('123456789'), 0, 9), 0xcbf43926);
});

test('IdTable stores and finds ids, including after growth', () => {
  const t = new IdTable(128);
  const ids = [];
  for (let i = 0; i < 5000; i++) {
    const id = `card-${i.toString(36)}-${'x'.repeat(i % 11)}`;
    ids.push(id);
    const row = t.add(id);
    assert.equal(row, i);
  }
  for (let i = 0; i < ids.length; i++) {
    assert.equal(t.get(ids[i]), i);
    assert.equal(t.idStringAt(i), ids[i]);
  }
  assert.equal(t.get('absent'), -1);
});

test('IdTable byte lookups agree with string lookups', () => {
  const t = new IdTable(128);
  t.add('alpha');
  t.add('beta');
  const buf = Buffer.from('bet', 'latin1');
  assert.equal(t.getBytes(Buffer.concat([buf, Buffer.from('a')]), 0, 4), 1);
  assert.equal(t.getBytes(Buffer.from('zzz'), 0, 3), -1);
});

function openEngine(dir, extra = {}) {
  const config = loadConfig();
  config.dataDir = dir;
  Object.assign(config, extra);
  const engine = new Engine(config, silent);
  return { engine, config };
}

// Applies and commits one operation, returning its result view.
async function op(engine, card, txnId, kind, amountCents) {
  const r = engine.apply({ txnId, card, kind, amountCents });
  await engine.commit();
  return r.result;
}

test('a torn WAL tail is discarded on recovery', async () => {
  const dir = fs.mkdtempSync('/tmp/gantry-torn-');
  const { engine } = openEngine(dir);
  await engine.recover();
  for (let i = 0; i < 20; i++) {
    engine.apply({ txnId: `t${i}`, card: 'C1', kind: KIND_TOPUP, amountCents: 100 });
    await engine.commit();
  }
  const walFile = Wal.pathFor(path.join(dir, 'wal'), Wal.list(path.join(dir, 'wal'))[0]);
  const before = fs.statSync(walFile).size;
  engine.close();

  // Simulate a kill mid-write: append half of a valid frame.
  const idBytes = Buffer.from('torn');
  const cardBytes = Buffer.from('C1');
  const buf = Buffer.allocUnsafe(txnRecordBytes(idBytes.length, cardBytes.length));
  const end = writeTxnRecord(buf, 0, idBytes, cardBytes, KIND_TOPUP, OUTCOME_APPLIED, 1, 101, Date.now(), Date.now() + 1e9);
  fs.appendFileSync(walFile, buf.subarray(0, end - 5));
  assert.ok(fs.statSync(walFile).size > before);

  const { engine: reopened } = openEngine(dir);
  await reopened.recover();
  assert.equal(reopened.txns.count, 20, 'torn record must not be applied');
  assert.equal(reopened.getTxn('torn'), null);
  assert.equal(reopened.getCard('C1').balanceCents, 2000);
  reopened.close();
});

test('snapshot round-trip preserves results, balances and dedup', async () => {
  const dir = fs.mkdtempSync('/tmp/gantry-snap-');
  const { engine } = openEngine(dir, { compactEveryBytes: 4096 });
  await engine.recover();
  await engine.commit();
  await op(engine, 'C1', 'topup-1', KIND_TOPUP, 5000);
  await op(engine, 'C1', 'charge-1', KIND_CHARGE, 1200);
  await op(engine, 'C2', 'charge-2', KIND_CHARGE, 999); // insufficient
  await engine.checkpointNow();

  const snapDir = path.join(dir, 'snapshots');
  assert.equal(fs.readdirSync(snapDir).length, 1);
  assert.equal(fs.readdirSync(path.join(dir, 'wal')).length, 1);
  engine.close();

  const { engine: reopened } = openEngine(dir);
  await reopened.recover();
  assert.equal(reopened.getCard('C1').balanceCents, 3800);
  assert.equal(reopened.getCard('C2').balanceCents, 0);
  const t1 = reopened.getTxn('charge-1');
  assert.equal(t1.outcome, 'applied');
  assert.equal(t1.balanceCents, 3800);
  const t2 = reopened.getTxn('charge-2');
  assert.equal(t2.outcome, 'insufficient');
  reopened.close();
});

test('expired dedup rows are dropped by a checkpoint and the log shrinks', async () => {
  const dir = fs.mkdtempSync('/tmp/gantry-prune-');
  const { engine } = openEngine(dir, { dedupRetentionMs: 100, compactEveryBytes: 4096 });
  await engine.recover();
  await op(engine, 'C1', 'topup-1', KIND_TOPUP, 1000);
  await op(engine, 'C1', 'charge-1', KIND_CHARGE, 100);
  await new Promise((r) => setTimeout(r, 150));
  await engine.checkpointNow();
  assert.equal(engine.getTxn('charge-1'), null, 'expired transaction is not visible');
  assert.equal(engine.getCard('C1').balanceCents, 900, 'balance is unaffected by pruning');
  engine.close();

  const { engine: reopened } = openEngine(dir, { dedupRetentionMs: 100 });
  await reopened.recover();
  assert.equal(reopened.txns.count, 0, 'expired rows were not written to the snapshot');
  assert.equal(reopened.getCard('C1').balanceCents, 900);
  reopened.close();
});

test('card balances survive repeated restart cycles', async () => {
  const dir = fs.mkdtempSync('/tmp/gantry-cycle-');
  let expected = 0;
  for (let cycle = 0; cycle < 4; cycle++) {
    const { engine } = openEngine(dir, { compactEveryBytes: 1024 });
    await engine.recover();
    await engine.commit();
    assert.equal(engine.getCard('loop') ? engine.getCard('loop').balanceCents : 0, expected);
    for (let i = 0; i < 25; i++) {
      await op(engine, 'loop', `c${cycle}-${i}`, KIND_TOPUP, 7);
      expected += 7;
    }
    await engine.checkpointNow();
    engine.close();
  }
  const { engine } = openEngine(dir);
  await engine.recover();
  assert.equal(engine.getCard('loop').balanceCents, expected);
  engine.close();
});
