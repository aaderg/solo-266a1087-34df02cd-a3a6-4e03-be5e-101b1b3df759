'use strict';

// Snapshot container: gzip(header + blocks).
//
// The ledger's typed arrays are stored verbatim, so restore rebuilds only the
// hash indexes (no million-string allocation). Layout:
//
//   header: "GLDB" u32 | version u8 | createdAt f64 | retentionMs f64 |
//           lastSegment i64 | lastOffset i64 | txnCount u32 | cardCount u32
//   block : u32 byteLen | u32 elementCount | payload
//
// Blocks in order:
//  0 txn arena (u8)        1 txn offsets (i32)   2 txn lengths (u8)
//  3 txn kind (u8)         4 txn outcome (u8)    5 txn amount (u32)
//  6 txn balance (f64)     7 txn ts (f64)        8 txn expires (f64)
//  9 txn cardRow (i32)
// 10 card arena (u8)      11 card offsets (i32) 12 card lengths (u8)
// 13 card balances (f64)
//
// (lastSegment, lastOffset) names the WAL position the snapshot covers: its
// state equals replaying the durable log up to that byte.

const zlib = require('node:zlib');
const fs = require('node:fs');

const MAGIC = 0x474c4442; // "GLDB"
const VERSION = 1;
const HEADER_BYTES = 4 + 1 + 8 + 8 + 8 + 8 + 4 + 4;

const BLOCK_FIELDS = [
  ['txnArena', Uint8Array],
  ['txnOffsets', Int32Array],
  ['txnLengths', Uint8Array],
  ['txnKind', Uint8Array],
  ['txnOutcome', Uint8Array],
  ['txnAmount', Uint32Array],
  ['txnBalance', Float64Array],
  ['txnTs', Float64Array],
  ['txnExpires', Float64Array],
  ['txnCardRow', Int32Array],
  ['cardArena', Uint8Array],
  ['cardOffsets', Int32Array],
  ['cardLengths', Uint8Array],
  ['cardBalances', Float64Array],
];

const FNV_OFFSET = 2166136261;
const FNV_PRIME = 16777619;

class SnapshotWriter {
  constructor(meta) {
    this.chunks = [];
    this.length = 0;
    const h = Buffer.allocUnsafe(HEADER_BYTES);
    h.writeUInt32LE(MAGIC, 0);
    h.writeUInt8(VERSION, 4);
    h.writeDoubleLE(meta.createdAt, 5);
    h.writeDoubleLE(meta.retentionMs, 13);
    h.writeBigInt64LE(BigInt(meta.lastSegment), 21);
    h.writeBigInt64LE(BigInt(meta.lastOffset), 29);
    h.writeUInt32LE(meta.txnCount, 37);
    h.writeUInt32LE(meta.cardCount, 41);
    this.chunks.push(h);
    this.length += h.length;
  }

  add(typedArray) {
    const bytes = Buffer.from(typedArray.buffer, typedArray.byteOffset, typedArray.byteLength);
    const head = Buffer.allocUnsafe(8);
    head.writeUInt32LE(bytes.length, 0);
    head.writeUInt32LE(typedArray.length, 4);
    this.chunks.push(head, bytes);
    this.length += 8 + bytes.length;
  }

  finish() {
    const raw = Buffer.concat(this.chunks, this.length);
    this.chunks = [];
    return zlib.gzipSync(raw, { level: 1 });
  }
}

function read(file) {
  const gz = fs.readFileSync(file);
  const raw = zlib.gunzipSync(gz);
  let o = 0;
  if (raw.readUInt32LE(o) !== MAGIC) throw new Error('bad snapshot magic');
  o += 4;
  const version = raw.readUInt8(o); o += 1;
  if (version !== VERSION) throw new Error(`unsupported snapshot version ${version}`);
  const createdAt = raw.readDoubleLE(o); o += 8;
  const retentionMs = raw.readDoubleLE(o); o += 8;
  const lastSegment = Number(raw.readBigInt64LE(o)); o += 8;
  const lastOffset = Number(raw.readBigInt64LE(o)); o += 8;
  const txnCount = raw.readUInt32LE(o); o += 4;
  const cardCount = raw.readUInt32LE(o); o += 4;

  const out = { createdAt, retentionMs, lastSegment, lastOffset, txnCount, cardCount };
  for (let i = 0; i < BLOCK_FIELDS.length; i++) {
    const [name, Ctor] = BLOCK_FIELDS[i];
    if (o + 8 > raw.length) throw new Error(`snapshot truncated at block ${i}`);
    const bytes = raw.readUInt32LE(o); o += 4;
    const count = raw.readUInt32LE(o); o += 4;
    if (o + bytes > raw.length) throw new Error(`snapshot truncated at block ${i}`);
    // Copy into a fresh, aligned buffer so typed-array views are safe.
    const arr = new Ctor(count);
    new Uint8Array(arr.buffer).set(raw.subarray(o, o + bytes));
    out[name] = arr;
    o += bytes;
  }
  out.txnTable = buildIndex(out.txnArena, out.txnOffsets, out.txnLengths, txnCount);
  out.cardTable = buildIndex(out.cardArena, out.cardOffsets, out.cardLengths, cardCount);
  return out;
}

// Builds the open-addressed hash index for a restored string table.
function buildIndex(arena, offsets, lengths, count) {
  let cap = 64;
  while ((count + 1) * 10 > cap * 7) cap *= 2;
  const table = new Int32Array(cap);
  const mask = cap - 1;
  for (let row = 0; row < count; row++) {
    const off = offsets[row];
    const len = lengths[row];
    let h = FNV_OFFSET;
    for (let i = 0; i < len; i++) {
      h ^= arena[off + i];
      h = Math.imul(h, FNV_PRIME) >>> 0;
    }
    h &= mask;
    while (table[h] !== 0) h = (h + 1) & mask;
    table[h] = row + 1;
  }
  return { table, mask };
}

module.exports = { SnapshotWriter, read, buildIndex, HEADER_BYTES, MAGIC, VERSION };
