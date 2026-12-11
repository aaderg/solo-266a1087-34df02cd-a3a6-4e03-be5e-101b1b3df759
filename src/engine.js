'use strict';

// Durable ledger engine.
//
// Invariants:
//
//  1. apply() is synchronous: dedup check, memory mutation, and WAL staging
//     happen in one uninterruptible section. Log order equals memory order.
//  2. A result is released only after the WAL bytes containing it are
//     datasync'd (group commit). Anything acknowledged replays.
//  3. A request staged but not synced when the process is killed leaves an
//     incomplete frame. Recovery stops at the first bad frame, so it never
//     takes effect.
//  4. Dedup rows replay with their original result and balance, so a resend
//     after a later top-up or a restart returns the first answer verbatim.
//  5. A checkpoint serialises a consistent snapshot of the tables at a known
//     WAL position. Log segments below that position are deleted only after
//     the snapshot is on disk. Expired dedup rows and unreferenced cards are
//     dropped there, so disk usage tracks the live window.

const fs = require('node:fs');
const fsp = fs.promises;
const path = require('node:path');

const { Wal } = require('./wal');
const { CardTable, TxnTable } = require('./tables');
const snapshots = require('./snapshot');
const {
  KIND_CHARGE, OUTCOME_APPLIED, OUTCOME_INSUFFICIENT, REC_HEADER,
  TAG_TXN, TAG_CARD, IdEncoder, txnRecordBytes, writeTxnRecord, crc32,
} = require('./codec');

const SNAPSHOT_RE = /^snapshot-(\d{12})\.bin$/;

class ConflictError extends Error {}

class Engine {
  constructor(config, log) {
    this.config = config;
    this.log = log;
    this.walDir = path.join(config.dataDir, 'wal');
    this.snapDir = path.join(config.dataDir, 'snapshots');
    this.cards = new CardTable(config.maxIdLength);
    this.txns = new TxnTable(config.maxIdLength);
    this.wal = new Wal(this.walDir);
    this.encoder = new IdEncoder();

    this.batch = [];
    this.flushScheduled = false;
    this.chain = Promise.resolve();
    this.checkpointing = false;
    this.checkpointSeq = 0;
    this.closed = false;
    this.startupMs = 0;
    this.onFatal = null;

    this.stats = {
      replayedTxns: 0, replayedBytes: 0, batches: 0,
      acknowledged: 0, checkpoints: 0, prunedTxns: 0, prunedCards: 0,
    };
  }

  // ---------------------------------------------------------------------
  // Recovery
  // ---------------------------------------------------------------------

  async recover() {
    fs.mkdirSync(this.walDir, { recursive: true });
    fs.mkdirSync(this.snapDir, { recursive: true });
    const t0 = process.hrtime.bigint();
    const now = Date.now();

    let baseSegment = null;
    let baseOffset = 0;
    const snaps = listSnapshots(this.snapDir);
    const snapIndex = snaps.length ? snaps[snaps.length - 1] : 0;
    if (snapIndex > 0) {
      const img = snapshots.read(path.join(this.snapDir, snapshotName(snapIndex)));
      this._adopt(img);
      baseSegment = img.lastSegment;
      baseOffset = img.lastOffset;
      this.log.info('loaded checkpoint', {
        snapshot: snapIndex, txns: img.txnCount, cards: img.cardCount,
      });
    }

    const segments = Wal.list(this.walDir);
    let resumeIndex = baseSegment;
    let resumeOffset = baseOffset;
    const firstNew = segments.length ? segments[segments.length - 1] + 1 : 1;
    for (const index of segments) {
      if (baseSegment !== null && index < baseSegment) continue;
      const file = Wal.pathFor(this.walDir, index);
      let buf;
      try {
        buf = fs.readFileSync(file);
      } catch (err) {
        if (err.code === 'ENOENT') continue;
        throw err;
      }
      const skip = index === baseSegment ? baseOffset : 0;
      const valid = this._replay(buf, skip, now);
      this.stats.replayedBytes += valid - skip;
      if (valid < buf.length) {
        this.log.warn('discarded torn tail', { segment: index, kept: valid, had: buf.length });
        for (const later of segments) {
          if (later > index) {
            try { fs.unlinkSync(Wal.pathFor(this.walDir, later)); } catch { /* ignore */ }
          }
        }
        resumeIndex = index;
        resumeOffset = valid;
        break;
      }
      resumeIndex = index;
      resumeOffset = buf.length;
    }

    if (resumeIndex !== null) {
      await this.wal.open(resumeIndex, resumeOffset);
    } else {
      await this.wal.open(firstNew, 0);
    }

    // Remove segments that the checkpoint already folded into the snapshot.
    for (const index of segments) {
      if (baseSegment !== null && index < baseSegment) {
        try { fs.unlinkSync(Wal.pathFor(this.walDir, index)); } catch { /* ignore */ }
      }
    }

    const ms = Number(process.hrtime.bigint() - t0) / 1e6;
    this.startupMs = ms;
    this.log.info('recovery complete', {
      ms: Math.round(ms), cards: this.cards.count, txns: this.txns.count,
      replayedTxns: this.stats.replayedTxns,
    });
  }

  _adopt(img) {
    const { cards, txns } = this;
    cards.ids.arena = img.cardArena;
    cards.ids.offsets = img.cardOffsets;
    cards.ids.lengths = img.cardLengths;
    cards.ids.table = img.cardTable.table;
    cards.ids.mask = img.cardTable.mask;
    cards.ids.count = img.cardCount;
    cards.ids.used = img.cardArena.length;
    cards.balances = img.cardBalances;

    txns.ids.arena = img.txnArena;
    txns.ids.offsets = img.txnOffsets;
    txns.ids.lengths = img.txnLengths;
    txns.ids.table = img.txnTable.table;
    txns.ids.mask = img.txnTable.mask;
    txns.ids.count = img.txnCount;
    txns.ids.used = img.txnArena.length;
    txns.kind = img.txnKind;
    txns.outcome = img.txnOutcome;
    txns.amount = img.txnAmount;
    txns.balance = img.txnBalance;
    txns.ts = img.txnTs;
    txns.expires = img.txnExpires;
    txns.cardRow = img.txnCardRow;
  }

  _replay(buf, from, now) {
    const { cards, txns } = this;
    let o = from;
    while (o + REC_HEADER <= buf.length) {
      const bodyLen = buf.readUInt32LE(o);
      if (bodyLen === 0 || o + REC_HEADER + bodyLen > buf.length) break;
      if (crc32(buf, o + REC_HEADER, o + REC_HEADER + bodyLen) !== buf.readUInt32LE(o + 4)) break;
      const p = o + REC_HEADER;
      const tag = buf[p];
      if (tag === TAG_TXN) {
        let q = p + 2; // tag, flags
        const il = buf[q]; q += 1;
        const idOff = q; q += il;
        const cl = buf[q]; q += 1;
        const cardOff = q; q += cl;
        const kind = buf[q]; q += 1;
        const outcome = buf[q]; q += 1;
        const amount = buf.readUInt32LE(q); q += 4;
        const balance = buf.readDoubleLE(q); q += 8;
        const ts = buf.readDoubleLE(q); q += 8;
        const expires = buf.readDoubleLE(q); q += 8;
        // Every record carries the card balance after its own operation, so
        // replaying in log order restores exact balances even for records
        // whose dedup window has since elapsed.
        const cardRow = cards.ensureBytes(buf, cardOff, cl);
        cards.set(cardRow, balance);
        if (expires > now && txns.ids.getBytes(buf, idOff, il) < 0) {
          txns.insertBytes(buf, idOff, il, cardRow, kind, outcome, amount, balance, ts, expires);
          this.stats.replayedTxns++;
        }
      } else if (tag === TAG_CARD) {
        let q = p + 1;
        const cl = buf[q]; q += 1;
        const cardOff = q; q += cl;
        const balance = buf.readDoubleLE(q);
        const row = cards.ensureBytes(buf, cardOff, cl);
        cards.set(row, balance);
      } else {
        break;
      }
      o += REC_HEADER + bodyLen;
    }
    return o;
  }

  // ---------------------------------------------------------------------
  // Reads
  // ---------------------------------------------------------------------

  getCard(card) {
    const row = this.cards.find(card);
    if (row < 0) return null;
    return { card, balanceCents: this.cards.balanceAt(row) };
  }

  getTxn(txnId) {
    const row = this.txns.find(txnId);
    if (row < 0) return null;
    if (!this.txns.isLive(row, Date.now())) return null;
    return view(this.txns, row, txnId);
  }

  // ---------------------------------------------------------------------
  // Write path
  // ---------------------------------------------------------------------

  // Synchronously checks dedup, applies to memory, and stages the WAL record.
  // Returns { result, duplicate }. Throws ConflictError on id reuse. The caller
  // must await commit() before releasing the response.
  apply(op) {
    const now = Date.now();
    const { cards, txns } = this;

    const existing = txns.find(op.txnId);
    if (existing >= 0 && txns.isLive(existing, now)) {
      const sameCard = cards.ids.idStringAt(txns.cardRow[existing]) === op.card;
      if (txns.kind[existing] !== op.kind || txns.amount[existing] !== op.amountCents || !sameCard) {
        throw new ConflictError('transaction id reused with a different card or amount');
      }
      return { result: view(txns, existing, op.txnId), duplicate: true };
    }
    const reuseRow = existing;

    let applied;
    let balanceAfter;
    let cardRow;
    if (op.kind === KIND_CHARGE) {
      cardRow = cards.find(op.card);
      if (cardRow < 0) {
        cardRow = cards.ensure(op.card);
        applied = false;
        balanceAfter = 0;
      } else if (cards.balanceAt(cardRow) < op.amountCents) {
        applied = false;
        balanceAfter = cards.balanceAt(cardRow);
      } else {
        cards.addTo(cardRow, -op.amountCents);
        applied = true;
        balanceAfter = cards.balanceAt(cardRow);
      }
    } else {
      cardRow = cards.ensure(op.card);
      cards.addTo(cardRow, op.amountCents);
      applied = true;
      balanceAfter = cards.balanceAt(cardRow);
    }

    const outcome = applied ? OUTCOME_APPLIED : OUTCOME_INSUFFICIENT;
    const expires = now + this.config.dedupRetentionMs;
    const row = reuseRow >= 0
      ? txns.overwrite(reuseRow, cardRow, op.kind, outcome, op.amountCents, balanceAfter, now, expires)
      : txns.insert(op.txnId, cardRow, op.kind, outcome, op.amountCents, balanceAfter, now, expires);

    const idBytes = this.encoder.encode(op.txnId);
    const cardBytes = this.encoder.encode(op.card);
    const buf = Buffer.allocUnsafe(txnRecordBytes(idBytes.length, cardBytes.length));
    writeTxnRecord(buf, 0, idBytes, cardBytes, op.kind, outcome, op.amountCents, balanceAfter, now, expires);
    this.wal.stage(buf);
    return { result: view(txns, row, op.txnId), duplicate: false };
  }

  // Resolves once every record applied before this call is durable.
  commit() {
    return new Promise((resolve, reject) => {
      this.batch.push({ resolve, reject });
      if (!this.flushScheduled) {
        this.flushScheduled = true;
        this.scheduleFlush();
      } else if (this.batch.length >= this.config.maxBatchSize) {
        // A very large burst is flushed without waiting out the delay, which
        // bounds both response latency and the size of one synchronous write.
        setImmediate(() => this.runCommit());
      }
    });
  }

  // Coalesces the writes that piled up while the previous fsync was running.
  // A short timer gives requests arriving in the same event-loop turn a chance
  // to join one fsync, which is what makes N gantries pay one sync per burst
  // instead of one per request.
  scheduleFlush() {
    if (this.config.commitDelayMs > 0) {
      setTimeout(() => setImmediate(() => this.runCommit()), this.config.commitDelayMs);
    } else {
      setImmediate(() => this.runCommit());
    }
  }

  runCommit() {
    this.flushScheduled = false;
    const waiters = this.batch;
    this.batch = [];
    if (waiters.length === 0) return;
    this.chain = this.chain
      .then(() => this.wal.commit())
      .then((durable) => {
        this.stats.batches++;
        this.stats.acknowledged += waiters.length;
        for (const w of waiters) w.resolve();
        void durable;
        this.maybeCheckpoint();
        if (this.batch.length > 0 && !this.flushScheduled) {
          this.flushScheduled = true;
          this.scheduleFlush();
        }
      })
      .catch((err) => {
        this.log.error('commit failed', { error: err && err.message });
        for (const w of waiters) w.reject(err);
        if (this.onFatal) this.onFatal(err);
      });
  }

  // Waits until everything applied so far is durable.
  async drain() {
    if (this.wal.hasStaged) await this.commit();
    for (;;) {
      await this.chain;
      if (this.batch.length === 0 && !this.flushScheduled && !this.wal.hasStaged) break;
    }
  }

  // ---------------------------------------------------------------------
  // Checkpointing
  // ---------------------------------------------------------------------

  // Starts periodic maintenance. Checks happen after commits and on this
  // timer, so a service that goes idle after a burst still folds its log.
  startMaintenance() {
    if (this.maintenanceTimer) return;
    const tick = () => {
      this.maybeCheckpoint();
    };
    this.maintenanceTimer = setInterval(tick, this.config.maintenanceIntervalMs);
    this.maintenanceTimer.unref();
  }

  stopMaintenance() {
    if (this.maintenanceTimer) {
      clearInterval(this.maintenanceTimer);
      this.maintenanceTimer = null;
    }
  }

  // Forces a checkpoint regardless of the size threshold and waits for it.
  async checkpointNow() {
    if (this.checkpointing) await this.chain;
    this.checkpointing = true;
    const run = this.chain.then(() => this._checkpointWork());
    this.chain = run.catch(() => {}); // keep the chain usable on failure
    try {
      await run;
    } finally {
      this.checkpointing = false;
    }
  }

  // Runs on the commit chain, so it never overlaps a commit. It seals the
  // current segment first; the snapshot then covers the whole sealed segment
  // and new writes continue in a fresh one.
  maybeCheckpoint() {
    if (this.checkpointing || this.closed) return;
    if (this.wal.size + this.wal.stagedBytes < this.config.compactEveryBytes) return;
    this.checkpointing = true;
    this.chain = this.chain
      .then(() => this._checkpointWork())
      .catch((err) => {
        this.log.error('checkpoint failed', { error: err && err.message });
      })
      .finally(() => {
        this.checkpointing = false;
      });
  }

  async _checkpointWork() {
    const t0 = process.hrtime.bigint();
    // Seal the current segment. Any records still staged (applied but not yet
    // written) will be flushed into the fresh segment below.
    const sealed = await this.wal.rotate();

    // Capture synchronously. Memory matches "replay of all applied records",
    // including those still staged. The capture also compacts the in-memory
    // tables; records applied after this point use the compacted tables, which
    // is consistent because no await can occur inside the capture.
    const stagedAtCapture = this.wal.stagedBytes;
    const covered = { segment: this.wal.index, offset: stagedAtCapture };
    const c = this._capture(covered);
    const body = this._serialize(c);

    // Make every captured record durable before the snapshot is: the snapshot
    // must never describe state that a crash could erase. Records applied
    // during this await stage after `covered.offset` and are not in the
    // snapshot, so they are replayed normally on recovery.
    await this.wal.commit();

    const existing = listSnapshots(this.snapDir);
    this.checkpointSeq = Math.max(this.checkpointSeq, existing.length ? existing[existing.length - 1] : 0) + 1;
    const finalPath = path.join(this.snapDir, snapshotName(this.checkpointSeq));
    const tmpPath = `${finalPath}.tmp`;
    const fh = await fsp.open(tmpPath, 'w');
    try {
      let off = 0;
      while (off < body.length) off += (await fh.write(body, off, body.length - off)).bytesWritten;
      await fh.sync();
    } finally {
      await fh.close();
    }
    await fsp.rename(tmpPath, finalPath);
    syncDir(this.snapDir);

    // Segments <= `sealed` are entirely represented by the snapshot. The
    // covered segment itself is kept; recovery resumes at covered.offset.
    for (const idx of Wal.list(this.walDir)) {
      if (idx <= sealed) this.wal.remove(idx);
    }
    for (const idx of listSnapshots(this.snapDir)) {
      if (idx < this.checkpointSeq) {
        try { fs.unlinkSync(path.join(this.snapDir, snapshotName(idx))); } catch { /* ignore */ }
      }
    }

    this.stats.checkpoints++;
    const ms = Number(process.hrtime.bigint() - t0) / 1e6;
    this.log.info('checkpoint complete', {
      snapshot: this.checkpointSeq, txns: c.txnCount, cards: c.cardCount,
      prunedTxns: c.prunedTxns, ms: Math.round(ms),
    });
  }

  // Synchronous, consistent snapshot of the tables. Dropping expired rows is
  // safe because replay skips them too; dropping unreferenced zero-balance
  // cards is safe because they are recreated on demand with balance 0.
  _capture(covered) {
    const now = Date.now();
    const t = this.txns;
    const keepRows = [];
    for (let row = 0; row < t.count; row++) {
      if (t.expires[row] > now) keepRows.push(row);
    }
    const prunedTxns = t.count - keepRows.length;
    this.stats.prunedTxns += prunedTxns;

    const referenced = new Uint8Array(this.cards.count);
    for (let i = 0; i < keepRows.length; i++) referenced[t.cardRow[keepRows[i]]] = 1;
    const cardRows = [];
    for (let row = 0; row < this.cards.count; row++) {
      if (referenced[row] === 1 || this.cards.balances[row] !== 0) cardRows.push(row);
    }
    const remap = new Int32Array(this.cards.count).fill(-1);
    for (let i = 0; i < cardRows.length; i++) remap[cardRows[i]] = i;

    const n = keepRows.length;
    const kind = new Uint8Array(n);
    const outcome = new Uint8Array(n);
    const amount = new Uint32Array(n);
    const balance = new Float64Array(n);
    const ts = new Float64Array(n);
    const expires = new Float64Array(n);
    const cardRow = new Int32Array(n);
    for (let i = 0; i < n; i++) {
      const row = keepRows[i];
      kind[i] = t.kind[row];
      outcome[i] = t.outcome[row];
      amount[i] = t.amount[row];
      balance[i] = t.balance[row];
      ts[i] = t.ts[row];
      expires[i] = t.expires[row];
      cardRow[i] = remap[t.cardRow[row]];
    }
    const cardBalances = new Float64Array(cardRows.length);
    for (let i = 0; i < cardRows.length; i++) cardBalances[i] = this.cards.balances[cardRows[i]];

    // Adopt the compacted image in memory as well, so expired rows do not
    // accumulate for the lifetime of the process. This happens synchronously
    // before any other request can observe the tables.
    const txnIds = t.ids.toParts(keepRows);
    const cardIds = this.cards.ids.toParts(cardRows);
    const compactTxns = {
      ids: require('./ids').IdTable.fromParts(txnIds, this.config.maxIdLength, true),
      kind, outcome, amount, balance, ts, expires, cardRow,
    };
    const compactCards = {
      ids: require('./ids').IdTable.fromParts(cardIds, this.config.maxIdLength, true),
      balances: cardBalances,
    };
    t.adopt(compactTxns);
    this.cards.adopt(compactCards);

    return {
      createdAt: now, covered, txnCount: n, cardCount: cardRows.length, prunedTxns,
      txnIds, cardIds, cardBalances,
      kind, outcome, amount, balance, ts, expires, cardRow,
    };
  }

  _serialize(c) {
    const writer = new snapshots.SnapshotWriter({
      createdAt: c.createdAt,
      retentionMs: this.config.dedupRetentionMs,
      lastSegment: c.covered.segment,
      lastOffset: c.covered.offset,
      txnCount: c.txnCount,
      cardCount: c.cardCount,
    });
    writer.add(c.txnIds.arena);
    writer.add(c.txnIds.offsets);
    writer.add(c.txnIds.lengths);
    writer.add(c.kind);
    writer.add(c.outcome);
    writer.add(c.amount);
    writer.add(c.balance);
    writer.add(c.ts);
    writer.add(c.expires);
    writer.add(c.cardRow);
    writer.add(c.cardIds.arena);
    writer.add(c.cardIds.offsets);
    writer.add(c.cardIds.lengths);
    writer.add(c.cardBalances);
    return writer.finish();
  }

  close() {
    this.closed = true;
    this.stopMaintenance();
    this.wal.close();
  }
}

function view(txns, row, txnId) {
  return {
    txnId,
    kind: txns.kind[row] === KIND_CHARGE ? 'charge' : 'topup',
    outcome: txns.outcome[row] === OUTCOME_APPLIED ? 'applied' : 'insufficient',
    amountCents: txns.amount[row],
    balanceCents: txns.balance[row],
    ts: txns.ts[row],
  };
}

function listSnapshots(dir) {
  let names;
  try {
    names = fs.readdirSync(dir);
  } catch {
    return [];
  }
  const out = [];
  for (const name of names) {
    const m = SNAPSHOT_RE.exec(name);
    if (m) out.push(Number(m[1]));
  }
  return out.sort((a, b) => a - b);
}

function snapshotName(index) {
  return `snapshot-${String(index).padStart(12, '0')}.bin`;
}

function syncDir(dir) {
  let fd = -1;
  try {
    fd = fs.openSync(dir, 'r');
    fs.fsyncSync(fd);
  } catch {
    // Some filesystems disallow directory fsync; rename is still atomic.
  } finally {
    if (fd !== -1) {
      try { fs.closeSync(fd); } catch { /* ignore */ }
    }
  }
}

module.exports = { Engine, ConflictError, snapshotName, listSnapshots };
