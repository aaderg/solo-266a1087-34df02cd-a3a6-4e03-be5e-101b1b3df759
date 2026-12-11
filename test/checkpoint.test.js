'use strict';

// Checkpointing must never lose or duplicate state while writes are in flight.
// This drives continuous concurrent writes through several forced checkpoints,
// then verifies every acknowledged result survives a restart.

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { startServer, client, tempDir } = require('./helpers');

const GATES = 16;
const PER_GATE = 60;

test('checkpoints under concurrent load preserve every acknowledged result', { timeout: 120000 }, async (t) => {
  const dir = tempDir('gantry-ckpt-');
  // Force a checkpoint every few kilobytes so many happen mid-traffic.
  const srv = startServer({
    dataDir: dir,
    env: { COMPACT_EVERY_BYTES: '8192', MAINTENANCE_INTERVAL_MS: '50', DEDUP_RETENTION_MS: '3600000' },
  });
  const port = await srv.ready;
  const api = client(port);

  for (let g = 0; g < GATES; g++) {
    await api.topup(`K${g}`, `seed-${g}`, 1_000_000_000);
  }

  const acked = new Map();
  await Promise.all(Array.from({ length: GATES }, (_, g) => (async () => {
    for (let i = 0; i < PER_GATE; i++) {
      const id = `g${g}-${i}`;
      const r = await api.charge(`K${g}`, id, 1);
      assert.ok(r.status === 201 || r.status === 409, `unexpected ${r.status}`);
      if (r.status === 201) acked.set(id, r.body.balanceCents);
    }
  })()));

  await srv.stop();

  // Restart from disk and verify.
  const srv2 = startServer({ dataDir: dir, env: { DEDUP_RETENTION_MS: '3600000' } });
  t.after(() => srv2.stop());
  const api2 = client(await srv2.ready);

  const missing = [];
  for (const [id, balanceCents] of acked) {
    const r = await api2.txn(id);
    if (r.status !== 200 || r.body.balanceCents !== balanceCents) missing.push(id);
  }
  assert.deepEqual(missing.slice(0, 5), [], `${missing.length} acknowledged results were lost or changed`);

  // Card balances must equal the seed minus the acknowledged charges.
  for (let g = 0; g < GATES; g++) {
    let expected = 1_000_000_000;
    for (let i = 0; i < PER_GATE; i++) if (acked.has(`g${g}-${i}`)) expected -= 1;
    const card = await api2.card(`K${g}`);
    assert.equal(card.body.balanceCents, expected, `card K${g} balance`);
  }

  const snaps = fs.readdirSync(`${dir}/snapshots`);
  assert.ok(snaps.length >= 1, 'at least one checkpoint should exist');
});
