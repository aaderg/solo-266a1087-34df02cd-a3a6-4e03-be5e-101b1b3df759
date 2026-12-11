'use strict';

// HTTP API.
//
//   POST /cards/:card/topups        { txnId, amountCents }  -> 201 | 200 duplicate
//   POST /cards/:card/charges       { txnId, amountCents }  -> 201 | 200 duplicate
//   POST /cards/:card/debits        alias of /charges
//   GET  /cards/:card                                      -> { card, balanceCents }
//   GET  /transactions/:txnId                              -> result
//   GET  /healthz                                          -> 200 when serving
//   GET  /stats                                            -> counters
//
// Duplicate submissions return the first result with HTTP 200 and
// "duplicate": true. Reusing an id with a different card or amount is 409.
// Insufficient balance is a normal, durable outcome: 201 with
// outcome="insufficient". A request only gets a response after its record is
// fsynced.

const http = require('node:http');
const { URL } = require('node:url');
const { ConflictError } = require('./engine');
const { KIND_CHARGE, KIND_TOPUP, validId, parseAmount } = require('./codec');

class HttpError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

function send(res, status, body) {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(payload),
    'connection': 'keep-alive',
  });
  res.end(payload);
}

function readJson(req, limit = 64 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > limit) {
        reject(new HttpError(413, 'payload_too_large', 'request body too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (size === 0) {
        resolve({});
        return;
      }
      try {
        const parsed = JSON.parse(Buffer.concat(chunks).toString('utf8'));
        if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
          reject(new HttpError(400, 'invalid_body', 'expected a JSON object'));
          return;
        }
        resolve(parsed);
      } catch {
        reject(new HttpError(400, 'invalid_json', 'body is not valid JSON'));
      }
    });
    req.on('error', reject);
  });
}

function decodeSegment(raw) {
  try {
    return decodeURIComponent(raw);
  } catch {
    throw new HttpError(400, 'invalid_path', 'malformed path segment');
  }
}

function createServer(engine, config, log) {
  return http.createServer((req, res) => {
    handle(engine, config, log, req, res).catch((err) => {
      if (res.headersSent) {
        res.destroy();
        return;
      }
      if (err instanceof HttpError) {
        send(res, err.status, { error: err.code, message: err.message });
      } else {
        log.error('unhandled request error', { error: err && err.stack });
        send(res, 500, { error: 'internal_error', message: 'internal error' });
      }
    });
  });
}

async function handle(engine, config, log, req, res) {
  const url = new URL(req.url, 'http://localhost');
  const parts = url.pathname.split('/').filter((p) => p.length > 0);
  const method = req.method;

  if (method === 'GET' && parts.length === 1 && parts[0] === 'healthz') {
    send(res, 200, { status: 'ok' });
    return;
  }
  if (method === 'GET' && parts.length === 1 && parts[0] === 'stats') {
    send(res, 200, {
      cards: engine.cards.count,
      transactions: engine.txns.count,
      startupMs: Math.round(engine.startupMs),
      ...engine.stats,
    });
    return;
  }

  if (parts[0] === 'cards' && parts.length >= 2) {
    const card = decodeSegment(parts[1]);
    if (!validId(card, config.maxIdLength)) {
      throw new HttpError(400, 'invalid_card', 'card id must be 1-128 printable ASCII characters');
    }

    if (method === 'GET' && parts.length === 2) {
      const found = engine.getCard(card);
      if (found === null) throw new HttpError(404, 'card_not_found', 'unknown card');
      send(res, 200, found);
      return;
    }

    if (method === 'POST' && parts.length === 3) {
      const action = parts[2];
      let kind;
      if (action === 'topups') kind = KIND_TOPUP;
      else if (action === 'charges' || action === 'debits') kind = KIND_CHARGE;
      else throw new HttpError(404, 'not_found', 'unknown endpoint');

      const body = await readJson(req);
      const txnId = body.txnId;
      if (!validId(txnId, config.maxIdLength)) {
        throw new HttpError(400, 'invalid_txn_id', 'txnId must be 1-128 printable ASCII characters');
      }
      const amountCents = parseAmount(body.amountCents, config.maxAmountCents);
      if (amountCents === null) {
        throw new HttpError(400, 'invalid_amount',
          `amountCents must be a positive integer no greater than ${config.maxAmountCents}`);
      }

      let applied;
      try {
        applied = engine.apply({ txnId, card, kind, amountCents });
      } catch (err) {
        if (err instanceof ConflictError) {
          throw new HttpError(409, 'txn_conflict', err.message);
        }
        throw err;
      }
      if (!applied.duplicate) await engine.commit();
      send(res, applied.duplicate ? 200 : 201, { ...applied.result, duplicate: applied.duplicate });
      return;
    }
  }

  if (method === 'GET' && parts[0] === 'transactions' && parts.length === 2) {
    const txnId = decodeSegment(parts[1]);
    const result = engine.getTxn(txnId);
    if (result === null) throw new HttpError(404, 'txn_not_found', 'unknown or expired transaction');
    send(res, 200, result);
    return;
  }

  throw new HttpError(404, 'not_found', 'unknown endpoint');
}

module.exports = { createServer };
