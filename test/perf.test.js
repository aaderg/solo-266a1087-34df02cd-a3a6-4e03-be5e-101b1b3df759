'use strict';

// Concurrency: 64 gantries submitting at once must reach at least 8x the
// throughput of a single gantry submitting serially.

const test = require('node:test');
const assert = require('node:assert/strict');
const { startServer, client } = require('./helpers');

const GATES = 64;

async function seed(api) {
  for (let i = 0; i < GATES; i++) {
    await api.topup(`G${i}`, `seed-${i}`, 1_000_000_000);
  }
}

// Every request needs a fresh id, otherwise repeats are served from the dedup
// table without touching the disk and the measurement is meaningless.
let seq = 0;
const nextId = () => `tx-${process.pid}-${seq++}`;

async function runSerial(api, n) {
  const t0 = process.hrtime.bigint();
  for (let i = 0; i < n; i++) {
    await api.charge('G0', nextId(), 1);
  }
  return n / (Number(process.hrtime.bigint() - t0) / 1e9);
}

async function runConcurrent(api, perGate) {
  const t0 = process.hrtime.bigint();
  await Promise.all(Array.from({ length: GATES }, (_, w) => (async () => {
    for (let i = 0; i < perGate; i++) {
      await api.charge(`G${w}`, nextId(), 1);
    }
  })()));
  return (GATES * perGate) / (Number(process.hrtime.bigint() - t0) / 1e9);
}

test('64 concurrent gates are at least 8x a serial gantry', { timeout: 120000 }, async (t) => {
  const srv = startServer();
  t.after(() => srv.stop());
  const api = client(await srv.ready);
  await seed(api);

  // Warm up so JIT and the filesystem are not skewed against either run.
  await runSerial(api, 20);
  await runConcurrent(api, 1);

  // Serial baseline: several short runs; use the median rate so a single
  // scheduling or I/O stall does not distort the comparison.
  const serialRuns = [];
  for (let r = 0; r < 5; r++) serialRuns.push(await runSerial(api, 100));
  const serial = median(serialRuns);

  // Concurrent: several bursts to average.
  const samples = [];
  for (let r = 0; r < 3; r++) samples.push(await runConcurrent(api, 40));
  const concurrent = median(samples);
  const speedup = concurrent / serial;

  t.diagnostic(`serial ${serial.toFixed(0)}/s, concurrent ${concurrent.toFixed(0)}/s, speedup ${speedup.toFixed(2)}x`);
  assert.ok(speedup >= 8, `speedup ${speedup.toFixed(2)}x should be >= 8x`);
});

function median(xs) {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.floor(s.length / 2)];
}
