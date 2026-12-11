'use strict';

const path = require('node:path');

function intEnv(name, def, min, max) {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return def;
  const n = Number(raw);
  if (!Number.isSafeInteger(n) || n < min || n > max) {
    throw new Error(`invalid ${name}: ${raw}`);
  }
  return n;
}

function loadConfig() {
  return {
    port: intEnv('PORT', 8080, 0, 65535),
    host: process.env.HOST || '0.0.0.0',
    dataDir: path.resolve(process.env.DATA_DIR || '/data'),
    // How long a transaction id stays deduplicated after its commit.
    dedupRetentionMs: intEnv('DEDUP_RETENTION_MS', 48 * 3600 * 1000, 1, Number.MAX_SAFE_INTEGER),
    // Requests applied but not yet synced are committed together. A small
    // delay lets a burst from many gantries share one fsync. It adds latency
    // but no extra work; 2ms measured ~15-20x the single-request throughput
    // on this class of machine.
    commitDelayMs: intEnv('COMMIT_DELAY_MS', 2, 0, 200),
    // Flush early if a batch grows beyond this, bounding memory and latency.
    maxBatchSize: intEnv('MAX_BATCH_SIZE', 2048, 1, 1000000),
    maxIdLength: intEnv('MAX_ID_LENGTH', 128, 1, 255),
    maxAmountCents: intEnv('MAX_AMOUNT_CENTS', 1_000_000_000_000, 1, Number.MAX_SAFE_INTEGER),
    // Fold the log into a snapshot after this many WAL bytes.
    compactEveryBytes: intEnv('COMPACT_EVERY_BYTES', 16 * 1024 * 1024, 4096, 4 * 1024 * 1024 * 1024),
    // How often expiry-driven maintenance runs.
    maintenanceIntervalMs: intEnv('MAINTENANCE_INTERVAL_MS', 5000, 10, 3600000),
    logLevel: process.env.LOG_LEVEL || 'info',
  };
}

module.exports = { loadConfig };
