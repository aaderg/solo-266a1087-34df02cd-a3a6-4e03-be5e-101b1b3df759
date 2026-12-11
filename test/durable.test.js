'use strict';

// A response must imply durability. This test acknowledges a batch of writes,
// SIGKILLs the process, and checks that every single acknowledged record is
// replayable — repeated across several rounds so timing is not lucky once.

const test = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const path = require('node:path');
const { startServer, client, tempDir } = require('./helpers');

const ROUNDS = 6;
const BATCH = 150;

test('every acknowledged write is durable across repeated kill -9 rounds', { timeout: 120000 }, async (t) => {
  const dir = tempDir('gantry-durable-');
  const acknowledged = new Map(); // txnId -> balanceCents reported

  for (let round = 0; round < ROUNDS; round++) {
    const srv = startServer({ dataDir: dir, env: { DEDUP_RETENTION_MS: '3600000' } });
    const port = await srv.ready;
    const api = client(port);

    if (round === 0) await api.topup('CARD', 'seed-0', 1_000_000_000);

    const pending = [];
    for (let i = 0; i < BATCH; i++) {
      const id = `r${round}-${i}`;
      pending.push(api.charge('CARD', id, 1).then((r) => {
        if (r.status >= 200 && r.status < 300) acknowledged.set(id, r.body.balanceCents);
      }));
    }
    await Promise.all(pending);

    // Kill hard, with no graceful shutdown.
    srv.child.kill('SIGKILL');
    await new Promise((r) => srv.child.once('exit', r));
  }

  // Final restart: every acknowledged record must be present with its exact
  // reported balance, and the card balance must equal the seed minus them.
  const srv = startServer({ dataDir: dir, env: { DEDUP_RETENTION_MS: '3600000' } });
  t.after(() => srv.stop());
  const api = client(await srv.ready);

  for (const [id, balanceCents] of acknowledged) {
    const r = await api.txn(id);
    assert.equal(r.status, 200, `acknowledged ${id} must survive`);
    assert.equal(r.body.balanceCents, balanceCents, `balance reported for ${id} must match`);
  }
  const card = await api.card('CARD');
  assert.equal(
    card.body.balanceCents,
    1_000_000_000 - acknowledged.size,
    'balance reflects exactly the acknowledged charges',
  );
});
