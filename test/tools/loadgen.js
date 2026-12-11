'use strict';

// Test load generator: fires charges from N workers until told to stop,
// recording every transaction id the server acknowledged. Used by the crash
// test to prove acknowledged work survives kill -9.

const http = require('node:http');
const fs = require('node:fs');

const port = Number(process.env.PORT || 18082);
const host = process.env.HOST || '127.0.0.1';
const workers = Number(process.env.WORKERS || 64);
const durationMs = Number(process.env.DURATION_MS || 1200);
const out = process.env.OUT || '/tmp/acked.json';
const cardsPrefix = process.env.CARD_PREFIX || 'K';

const agent = new http.Agent({ keepAlive: true, maxSockets: workers });

function post(path, body) {
  const data = JSON.stringify(body);
  return new Promise((resolve, reject) => {
    const req = http.request({
      host, port, path, method: 'POST', agent,
      headers: { 'content-type': 'application/json', 'content-length': Buffer.byteLength(data) },
    }, (res) => {
      let text = '';
      res.on('data', (c) => { text += c; });
      res.on('end', () => resolve({ status: res.statusCode, body: text }));
    });
    req.on('error', reject);
    req.end(data);
  });
}

async function main() {
  const seeded = [];
  for (let i = 0; i < workers; i++) {
    seeded.push(post(`/cards/${cardsPrefix}${i}/topups`, {
      txnId: `init-${process.pid}-${i}`, amountCents: 1_000_000_000,
    }));
  }
  await Promise.all(seeded);

  const acked = [];
  let stop = false;
  const timer = setTimeout(() => { stop = true; }, durationMs);

  const tasks = [];
  for (let w = 0; w < workers; w++) {
    tasks.push((async () => {
      let n = 0;
      while (!stop) {
        const txnId = `w${process.pid}-${w}-${n}`;
        try {
          const r = await post(`/cards/${cardsPrefix}${w}/charges`, { txnId, amountCents: 1 });
          if (r.status >= 200 && r.status < 300) acked.push(txnId);
          else throw new Error(`status ${r.status}`);
        } catch {
          break;
        }
        n++;
      }
    })());
  }
  await Promise.all(tasks);
  clearTimeout(timer);
  fs.writeFileSync(out, JSON.stringify(acked));
  process.stdout.write(`acked ${acked.length}\n`);
}

main().catch((err) => {
  process.stderr.write(String(err) + '\n');
  process.exit(1);
});
