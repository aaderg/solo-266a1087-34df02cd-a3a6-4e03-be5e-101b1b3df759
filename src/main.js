'use strict';

const { loadConfig } = require('./config');
const { Engine } = require('./engine');
const { createServer } = require('./server');

function createLogger(level) {
  const levels = { debug: 10, info: 20, warn: 30, error: 40 };
  const threshold = levels[level] || levels.info;
  const emit = (lvl, msg, fields) => {
    if (levels[lvl] < threshold) return;
    const line = JSON.stringify({ level: lvl, time: new Date().toISOString(), msg, ...fields });
    if (lvl === 'error' || lvl === 'warn') process.stderr.write(line + '\n');
    else process.stdout.write(line + '\n');
  };
  return {
    debug: (msg, fields) => emit('debug', msg, fields),
    info: (msg, fields) => emit('info', msg, fields),
    warn: (msg, fields) => emit('warn', msg, fields),
    error: (msg, fields) => emit('error', msg, fields),
  };
}

async function main() {
  const config = loadConfig();
  const log = createLogger(config.logLevel);
  const engine = new Engine(config, log);

  try {
    await engine.recover();
    engine.startMaintenance();
  } catch (err) {
    log.error('recovery failed', { error: err && err.stack });
    process.exit(1);
  }

  const server = createServer(engine, config, log);
  server.keepAliveTimeout = 30000;
  server.headersTimeout = 35000;

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(config.port, config.host, resolve);
  });
  const bound = server.address();
  log.info('listening', { address: `${config.host}:${bound.port}`, dataDir: config.dataDir });

  let shuttingDown = false;
  const shutdown = async (signal) => {
    if (shuttingDown) return;
    shuttingDown = true;
    log.info('shutting down', { signal });
    server.close();
    try {
      await engine.drain(); // let in-flight, already-applied requests become durable
    } catch { /* logged by engine */ }
    engine.close();
    process.exit(0);
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));

  // If a commit ever fails to sync, stop replying with success and exit so a
  // restart re-derives state from disk rather than serving unverified data.
  engine.onFatal = () => shutdown('fatal');
}

main().catch((err) => {
  process.stderr.write(`fatal: ${err && err.stack}\n`);
  process.exit(1);
});
