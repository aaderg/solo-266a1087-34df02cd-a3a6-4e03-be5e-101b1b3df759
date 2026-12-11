'use strict';

// Ledger tables held in memory.
//
// Both tables have an IdTable dictionary whose row indices address parallel
// typed arrays. Amounts and balances are integer cents held in Float64Array
// values that are always integers in range.

const { IdTable } = require('./ids');

class CardTable {
  constructor(maxIdLength) {
    this.ids = new IdTable(maxIdLength);
    this.balances = new Float64Array(256);
  }

  get count() {
    return this.ids.count;
  }

  find(card) {
    return this.ids.get(card);
  }

  balanceAt(row) {
    return this.balances[row];
  }

  // Returns the row for `card`, creating a zero-balance card when absent.
  ensure(card) {
    let row = this.ids.get(card);
    if (row >= 0) return row;
    row = this.ids.add(card);
    this.fit(row + 1);
    this.balances[row] = 0;
    return row;
  }

  ensureBytes(buf, off, len) {
    let row = this.ids.getBytes(buf, off, len);
    if (row >= 0) return row;
    row = this.ids.addBytes(buf, off, len);
    this.fit(row + 1);
    this.balances[row] = 0;
    return row;
  }

  addTo(row, delta) {
    this.balances[row] += delta;
  }

  set(row, value) {
    this.balances[row] = value;
  }

  fit(min) {
    if (min <= this.balances.length) return;
    let cap = Math.max(this.balances.length, 256);
    while (cap < min) cap *= 2;
    const next = new Float64Array(cap);
    next.set(this.balances);
    this.balances = next;
  }

  // Replaces the table with a compact checkpoint image.
  adopt(image) {
    this.ids = image.ids;
    this.balances = image.balances;
  }
}

class TxnTable {
  constructor(maxIdLength) {
    this.ids = new IdTable(maxIdLength);
    this.kind = new Uint8Array(256);
    this.outcome = new Uint8Array(256);
    this.amount = new Uint32Array(256);
    this.balance = new Float64Array(256);
    this.ts = new Float64Array(256);
    this.expires = new Float64Array(256);
    this.cardRow = new Int32Array(256);
  }

  get count() {
    return this.ids.count;
  }

  find(id) {
    return this.ids.get(id);
  }

  isLive(row, now) {
    return now < this.expires[row];
  }

  insert(id, cardRow, kind, outcome, amount, balance, ts, expires) {
    const row = this.ids.add(id);
    this.fit(row + 1);
    return this.write(row, cardRow, kind, outcome, amount, balance, ts, expires);
  }

  // Replaces the contents of an existing row (id reuse after its dedup window
  // has elapsed). The id table is untouched, so one id always maps to one row;
  // the old result simply stops being visible and is dropped by the snapshot.
  overwrite(row, cardRow, kind, outcome, amount, balance, ts, expires) {
    return this.write(row, cardRow, kind, outcome, amount, balance, ts, expires);
  }

  insertBytes(buf, off, len, cardRow, kind, outcome, amount, balance, ts, expires) {
    const row = this.ids.addBytes(buf, off, len);
    this.fit(row + 1);
    return this.write(row, cardRow, kind, outcome, amount, balance, ts, expires);
  }

  write(row, cardRow, kind, outcome, amount, balance, ts, expires) {
    this.cardRow[row] = cardRow;
    this.kind[row] = kind;
    this.outcome[row] = outcome;
    this.amount[row] = amount;
    this.balance[row] = balance;
    this.ts[row] = ts;
    this.expires[row] = expires;
    return row;
  }

  fit(min) {
    if (min <= this.kind.length) return;
    let cap = Math.max(this.kind.length, 256);
    while (cap < min) cap *= 2;
    this.kind = grow(this.kind, cap, Uint8Array);
    this.outcome = grow(this.outcome, cap, Uint8Array);
    this.amount = grow(this.amount, cap, Uint32Array);
    this.balance = grow(this.balance, cap, Float64Array);
    this.ts = grow(this.ts, cap, Float64Array);
    this.expires = grow(this.expires, cap, Float64Array);
    this.cardRow = grow(this.cardRow, cap, Int32Array);
  }

  // Replaces the table with a compact image produced by a checkpoint capture,
  // dropping expired rows from memory as well as from disk. Must run while no
  // request can observe an inconsistent intermediate state (the capture is
  // synchronous and swaps all fields at once).
  adopt(image, maxIdLength) {
    this.ids = image.ids;
    this.kind = image.kind;
    this.outcome = image.outcome;
    this.amount = image.amount;
    this.balance = image.balance;
    this.ts = image.ts;
    this.expires = image.expires;
    this.cardRow = image.cardRow;
    void maxIdLength;
  }
}

function grow(arr, cap, Ctor) {
  const next = new Ctor(cap);
  next.set(arr);
  return next;
}

module.exports = { CardTable, TxnTable };
