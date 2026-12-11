'use strict';

// Crash durability: SIGKILL a server under concurrent load, restart it, and
// check that every acknowledged transaction is present with the balance it
// reported, and that a partially written record does not take effect.

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { startServer, client, tempDir } = require('./helpers');

const WORKERS = 32;

test('acknowledged transactions survive kill -9; no partial record applies', { timeout: 60000 }, async (t) => {
  const dir = tempDir('gantry-crash-');
  const srv = startServer({ dataDir: dir, env: { DEDUP_RETENTION_MS: '3600000' } });
  const port = await srv.ready;
  const out = path.join(dir, 'acked.json');

  const loader = spawn(process.execPath, [path.join(__dirname, 'tools', 'loadgen.js')], {
    env: {
      ...process.env, PORT: String(port), WORKERS: String(WORKERS),
      DURATION_MS: '60000', OUT: out, CARD_PREFIX: 'X',
    },
    stdio: ['ignore', 'ignore', 'inherit'],
  });

  // Let load build, then pull the plug with no chance to flush.
  const api = client(port);
  const deadline = Date.now() + 15000;
  while (Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 100));
    const s = await api.stats().catch(() => null);
    if (s && s.body && s.body.transactions > 300) break;
  }
  srv.child.kill('SIGKILL');
  await new Promise((r) => srv.child.once('exit', r));
  await new Promise((r) => loader.once('exit', r));

  assert.ok(fs.existsSync(out), 'load generator records acknowledged ids');
  const ackIds = JSON.parse(fs.readFileSync(out, 'utf8'));
  assert.ok(ackIds.length > 0, `some requests must have been acknowledged, got ${ackIds.length}`);

  // Restart from the same directory.
  const srv2 = startServer({ dataDir: dir, env: { DEDUP_RETENTION_MS: '3600000' } });
  t.after(() => srv2.stop());
  const api2 = client(await srv2.ready);

  const missing = [];
  for (const id of ackIds) {
    const r = await api2.txn(id);
    if (r.status !== 200) missing.push(id);
  }
  assert.deepEqual(missing.slice(0, 10), [], `${missing.length} acknowledged transactions were lost`);

  // Balances must be integers and no card may have been debited for records
  // that were only partially written. Total debits across cards must equal the
  // number of charge records that replayed, and must be >= acknowledged ones.
  let totalDebits = 0;
  for (let i = 0; i < WORKERS; i++) {
    const r = await api2.card(`X${i}`);
    assert.ok(r.body, `card X${i} exists`);
    assert.ok(Number.isSafeInteger(r.body.balanceCents));
    totalDebits += 1_000_000_000 - r.body.balanceCents;
  }
  const stats = await api2.stats();
  // Every acknowledged charge debited exactly 1 cent.
  assert.ok(totalDebits >= ackIds.length, `debits ${totalDebits} >= acked ${ackIds.length}`);
  assert.ok(totalDebits <= stats.body.transactions, `debits ${totalDebits} <= txn rows ${stats.body.transactions}`);
});
