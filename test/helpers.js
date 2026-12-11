'use strict';

// Shared helpers for the test suite: start a server on an ephemeral port with
// a throwaway data directory, make requests, and shut it down.

const { spawn } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const http = require('node:http');

const MAIN = path.join(__dirname, '..', 'src', 'main.js');

function tempDir(prefix = 'gantry-test-') {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function startServer({ dataDir, env = {} } = {}) {
  const dir = dataDir || tempDir();
  const child = spawn(process.execPath, [MAIN], {
    env: { ...process.env, DATA_DIR: dir, PORT: '0', HOST: '127.0.0.1', LOG_LEVEL: 'info', ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const ready = new Promise((resolve, reject) => {
    let buf = '';
    const timer = setTimeout(() => reject(new Error(`server did not start: ${buf}`)), 15000);
    const onData = (chunk) => {
      buf += chunk.toString();
      const m = /"msg":"listening".*?"address":"[^"]*:(\d+)"/.exec(buf);
      if (m) {
        clearTimeout(timer);
        child.stdout.off('data', onData);
        resolve(Number(m[1]));
      }
    };
    child.stdout.on('data', onData);
    child.once('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`server exited early (${code}): ${buf}`));
    });
  });
  return {
    dir, child,
    ready,
    async stop(signal = 'SIGTERM') {
      if (child.exitCode !== null) return;
      const done = new Promise((r) => child.once('exit', r));
      child.kill(signal);
      await done;
    },
  };
}

function request(port, method, route, body) {
  return new Promise((resolve, reject) => {
    const payload = body === undefined ? null : JSON.stringify(body);
    const req = http.request({
      host: '127.0.0.1', port, path: route, method,
      headers: payload === null
        ? {}
        : { 'content-type': 'application/json', 'content-length': Buffer.byteLength(payload) },
    }, (res) => {
      let text = '';
      res.on('data', (c) => { text += c; });
      res.on('end', () => {
        let json = null;
        try { json = text ? JSON.parse(text) : null; } catch { /* leave null */ }
        resolve({ status: res.statusCode, body: json, text });
      });
    });
    req.on('error', reject);
    req.end(payload === null ? undefined : payload);
  });
}

// Convenience client bound to a port.
function client(port) {
  return {
    topup: (card, txnId, amountCents) => request(port, 'POST', `/cards/${encodeURIComponent(card)}/topups`, { txnId, amountCents }),
    charge: (card, txnId, amountCents) => request(port, 'POST', `/cards/${encodeURIComponent(card)}/charges`, { txnId, amountCents }),
    card: (card) => request(port, 'GET', `/cards/${encodeURIComponent(card)}`),
    txn: (txnId) => request(port, 'GET', `/transactions/${encodeURIComponent(txnId)}`),
    stats: () => request(port, 'GET', '/stats'),
    health: () => request(port, 'GET', '/healthz'),
  };
}

module.exports = { tempDir, startServer, request, client, MAIN };
