'use strict';

// Compact id dictionary: flat byte arena + open-addressed hash index.
//
// A busy set of gantries keeps roughly a million transaction ids inside a
// 48-hour dedup window. Holding them as JS strings in a Map costs hundreds of
// MB and slows cold start; storing ASCII bytes in one arena keeps both small.
// The hash index maps FNV-1a -> row, and hits are confirmed by byte compare so
// there are no false positives.
//
// Rows are append-only. Space is reclaimed only by rebuilding during a
// checkpoint (see tables.js).

const FNV_OFFSET = 2166136261 >>> 0;
const FNV_PRIME = 16777619;

function fnv1aBytes(buf, off, len) {
  let h = FNV_OFFSET;
  for (let i = 0; i < len; i++) {
    h ^= buf[off + i];
    h = Math.imul(h, FNV_PRIME) >>> 0;
  }
  return h;
}

function fnv1aString(s) {
  let h = FNV_OFFSET;
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, FNV_PRIME) >>> 0;
  }
  return h;
}

const MIN_TABLE = 64;

class IdTable {
  constructor(maxIdLength) {
    this.maxIdLength = maxIdLength;
    this.table = new Int32Array(MIN_TABLE); // 0 = empty, else row + 1
    this.mask = MIN_TABLE - 1;
    this.arena = new Uint8Array(16 * 1024);
    this.offsets = new Int32Array(256);
    this.lengths = new Uint8Array(256);
    this.count = 0;
    this.used = 0;
  }

  get byteSize() {
    return this.arena.length + this.offsets.byteLength + this.lengths.byteLength + this.table.byteLength;
  }

  _rehash(cap) {
    const table = new Int32Array(cap);
    const mask = cap - 1;
    const offsets = this.offsets;
    const lengths = this.lengths;
    const arena = this.arena;
    for (let row = 0; row < this.count; row++) {
      let h = fnv1aBytes(arena, offsets[row], lengths[row]) & mask;
      while (table[h] !== 0) h = (h + 1) & mask;
      table[h] = row + 1;
    }
    this.table = table;
    this.mask = mask;
  }

  _growTable(minEntries) {
    let cap = this.table.length;
    if ((minEntries + 1) * 10 <= cap * 7) return false;
    while ((minEntries + 1) * 10 > cap * 7) cap *= 2;
    this._rehash(cap);
    return true;
  }

  _growRows(minRows) {
    if (minRows <= this.offsets.length) return;
    let cap = Math.max(this.offsets.length, 256);
    while (cap < minRows) cap *= 2;
    const offsets = new Int32Array(cap);
    offsets.set(this.offsets);
    const lengths = new Uint8Array(cap);
    lengths.set(this.lengths);
    this.offsets = offsets;
    this.lengths = lengths;
  }

  _growArena(bytes) {
    if (this.used + bytes <= this.arena.length) return;
    let cap = Math.max(this.arena.length, 16 * 1024);
    while (cap < this.used + bytes) cap *= 2;
    const arena = new Uint8Array(cap);
    arena.set(this.arena.subarray(0, this.used));
    this.arena = arena;
  }

  reserve(rows, bytes) {
    this._growRows(this.count + rows);
    this._growTable(this.count + rows);
    this._growArena(bytes);
  }

  get(id) {
    const len = id.length;
    if (len === 0 || len > this.maxIdLength) return -1;
    const mask = this.mask;
    const table = this.table;
    const arena = this.arena;
    const offsets = this.offsets;
    const lengths = this.lengths;
    let h = fnv1aString(id) & mask;
    for (;;) {
      const v = table[h];
      if (v === 0) return -1;
      const row = v - 1;
      if (lengths[row] === len) {
        const o = offsets[row];
        let match = true;
        for (let i = 0; i < len; i++) {
          if (arena[o + i] !== id.charCodeAt(i)) { match = false; break; }
        }
        if (match) return row;
      }
      h = (h + 1) & mask;
    }
  }

  getBytes(buf, off, len) {
    const mask = this.mask;
    const table = this.table;
    const arena = this.arena;
    const offsets = this.offsets;
    const lengths = this.lengths;
    let h = fnv1aBytes(buf, off, len) & mask;
    for (;;) {
      const v = table[h];
      if (v === 0) return -1;
      const row = v - 1;
      if (lengths[row] === len) {
        const o = offsets[row];
        let match = true;
        for (let i = 0; i < len; i++) {
          if (arena[o + i] !== buf[off + i]) { match = false; break; }
        }
        if (match) return row;
      }
      h = (h + 1) & mask;
    }
  }

  add(id) {
    const len = id.length;
    this._growRows(this.count + 1);
    this._growArena(len);
    const row = this.count;
    const o = this.used;
    const arena = this.arena;
    for (let i = 0; i < len; i++) arena[o + i] = id.charCodeAt(i);
    this._place(row, o, len);
    return row;
  }

  addBytes(buf, off, len) {
    this._growRows(this.count + 1);
    this._growArena(len);
    const row = this.count;
    const o = this.used;
    this.arena.set(buf.subarray(off, off + len), o);
    this._place(row, o, len);
    return row;
  }

  _place(row, o, len) {
    this.offsets[row] = o;
    this.lengths[row] = len;
    this.used += len;
    this.count = row + 1;
    if (this._growTable(this.count)) return; // the rehash inserted this row
    const table = this.table;
    const mask = this.mask;
    let h = fnv1aBytes(this.arena, o, len) & mask;
    while (table[h] !== 0) h = (h + 1) & mask;
    table[h] = row + 1;
  }

  idBytesAt(row) {
    const o = this.offsets[row];
    return this.arena.subarray(o, o + this.lengths[row]);
  }

  // Points an existing id at a new row. Used when a dedup window has elapsed
  // and the same id is used again: the old row is retired (dropped later by a
  // snapshot) and a fresh row becomes authoritative. Without this the probe
  // would keep returning the stale row.
  rebind(id, row) {
    const len = id.length;
    const mask = this.mask;
    const table = this.table;
    const arena = this.arena;
    const offsets = this.offsets;
    const lengths = this.lengths;
    let h = fnv1aString(id) & mask;
    for (;;) {
      const v = table[h];
      if (v === 0) return false;
      const slot = v - 1;
      if (lengths[slot] === len) {
        const o = offsets[slot];
        let match = true;
        for (let i = 0; i < len; i++) {
          if (arena[o + i] !== id.charCodeAt(i)) { match = false; break; }
        }
        if (match) {
          table[h] = row + 1;
          return true;
        }
      }
      h = (h + 1) & mask;
    }
  }

  idStringAt(row) {
    const o = this.offsets[row];
    const len = this.lengths[row];
    let s = '';
    for (let i = 0; i < len; i++) s += String.fromCharCode(this.arena[o + i]);
    return s;
  }

  // Copies selected rows into new, tightly packed parts.
  toParts(rows) {
    if (rows === null) {
      return {
        count: this.count,
        arena: this.arena.slice(0, this.used),
        offsets: this.offsets.slice(0, this.count),
        lengths: this.lengths.slice(0, this.count),
      };
    }
    let bytes = 0;
    for (let i = 0; i < rows.length; i++) bytes += this.lengths[rows[i]];
    const arena = new Uint8Array(bytes);
    const offsets = new Int32Array(rows.length);
    const lengths = new Uint8Array(rows.length);
    let used = 0;
    for (let i = 0; i < rows.length; i++) {
      const row = rows[i];
      const o = this.offsets[row];
      const len = this.lengths[row];
      arena.set(this.arena.subarray(o, o + len), used);
      offsets[i] = used;
      lengths[i] = len;
      used += len;
    }
    return { count: rows.length, arena, offsets, lengths };
  }

  // Adopts parts produced by toParts() and rebuilds the hash index. Arrays are
  // copied unless `share` is true, so the caller can keep using the source
  // image independently.
  static fromParts(parts, maxIdLength, share = false) {
    const t = new IdTable(maxIdLength);
    t.arena = share ? parts.arena : parts.arena.slice();
    t.offsets = share ? parts.offsets : parts.offsets.slice();
    t.lengths = share ? parts.lengths : parts.lengths.slice();
    t.count = parts.count;
    t.used = t.arena.length;
    let cap = MIN_TABLE;
    while ((t.count + 1) * 10 > cap * 7) cap *= 2;
    t._rehash(cap);
    return t;
  }
}

module.exports = { IdTable, fnv1aBytes, fnv1aString };
