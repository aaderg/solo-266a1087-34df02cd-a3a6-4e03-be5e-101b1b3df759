'use strict';

// Wire and on-disk field encodings.
//
// WAL record frame:  [u32 bodyLen][u32 crc32(body)][body]
//   TAG_TXN body: tag | u8 flags | u8 idLen | id | u8 cardLen | card |
//                 kind(1 charge,2 topup) | outcome(1 applied,2 insufficient) |
//                 u32 amountCents | f64 balanceAfter | f64 ts | f64 expires
//   TAG_CARD body: tag | u8 cardLen | card | f64 balance
//
// A CRC lets recovery stop exactly at a torn tail, so a half-written
// transaction can never take effect.

const CRC_TABLE = (() => {
  const t = new Int32Array(256);
  for (let n = 0; n < 256; n++) {
    let c = n;
    for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    t[n] = c;
  }
  return t;
})();

function crc32(buf, start, end) {
  let c = -1;
  for (let i = start; i < end; i++) c = CRC_TABLE[(c ^ buf[i]) & 0xff] ^ (c >>> 8);
  return (c ^ -1) >>> 0;
}

const TAG_TXN = 1;
const TAG_CARD = 2;

const KIND_CHARGE = 1;
const KIND_TOPUP = 2;

const OUTCOME_APPLIED = 1;
const OUTCOME_INSUFFICIENT = 2;

const REC_HEADER = 8;

function txnRecordBytes(idLen, cardLen) {
  return REC_HEADER + 1 + 1 + 1 + idLen + 1 + cardLen + 1 + 1 + 4 + 8 + 8 + 8;
}

function cardRecordBytes(cardLen) {
  return REC_HEADER + 1 + 1 + cardLen + 8;
}

function writeTxnRecord(buf, off, idBytes, cardBytes, kind, outcome, amountCents, balanceAfter, ts, expires) {
  let p = off + REC_HEADER;
  const begin = p;
  buf[p++] = TAG_TXN;
  buf[p++] = 0; // flags, reserved
  buf[p++] = idBytes.length;
  buf.set(idBytes, p);
  p += idBytes.length;
  buf[p++] = cardBytes.length;
  buf.set(cardBytes, p);
  p += cardBytes.length;
  buf[p++] = kind;
  buf[p++] = outcome;
  buf.writeUInt32LE(amountCents, p); p += 4;
  buf.writeDoubleLE(balanceAfter, p); p += 8;
  buf.writeDoubleLE(ts, p); p += 8;
  buf.writeDoubleLE(expires, p); p += 8;
  const bodyLen = p - begin;
  buf.writeUInt32LE(bodyLen, off);
  buf.writeUInt32LE(crc32(buf, begin, p), off + 4);
  return p;
}

function writeCardRecord(buf, off, cardBytes, balance) {
  let p = off + REC_HEADER;
  const begin = p;
  buf[p++] = TAG_CARD;
  buf[p++] = cardBytes.length;
  buf.set(cardBytes, p);
  p += cardBytes.length;
  buf.writeDoubleLE(balance, p); p += 8;
  const bodyLen = p - begin;
  buf.writeUInt32LE(bodyLen, off);
  buf.writeUInt32LE(crc32(buf, begin, p), off + 4);
  return p;
}

// Small cache of id -> Buffer. Clients retry with the same literal id strings,
// so this usually avoids re-encoding on the hot dedup path.
class IdEncoder {
  constructor(limit = 65536) {
    this.cache = new Map();
    this.limit = limit;
  }

  encode(id) {
    let b = this.cache.get(id);
    if (b !== undefined) return b;
    b = Buffer.from(id, 'latin1');
    if (this.cache.size >= this.limit) this.cache.clear();
    this.cache.set(id, b);
    return b;
  }
}

const ID_PATTERN = /^[\x20-\x7e]{1,128}$/;

function validId(id, maxLen) {
  return typeof id === 'string' && id.length > 0 && id.length <= maxLen && ID_PATTERN.test(id);
}

// Amounts are positive integer cents; strings of digits are accepted too.
function parseAmount(raw, max) {
  let n;
  if (typeof raw === 'number') {
    n = raw;
  } else if (typeof raw === 'string' && /^[0-9]{1,16}$/.test(raw)) {
    n = Number(raw);
  } else {
    return null;
  }
  if (!Number.isSafeInteger(n) || n <= 0 || n > max) return null;
  return n;
}

module.exports = {
  crc32, TAG_TXN, TAG_CARD, KIND_CHARGE, KIND_TOPUP,
  OUTCOME_APPLIED, OUTCOME_INSUFFICIENT, REC_HEADER,
  txnRecordBytes, cardRecordBytes, writeTxnRecord, writeCardRecord,
  IdEncoder, validId, parseAmount,
};
