'use strict';

// Append-only write-ahead log split into numbered segments.
//
// A commit writes every staged record with a single write(2), then datasync(2).
// (segment, offset) of the durable tail is the marker a checkpoint uses: a
// snapshot reflecting exactly the state produced by replaying the log up to
// that byte, followed by replay of the remaining bytes in that segment.
//
// Segments are named wal-<index>.log and sort in append order. Rotation happens
// only between commits, so a sealed segment's durable length is its size.

const fs = require('node:fs');
const fsp = fs.promises;
const path = require('node:path');

const SEGMENT_RE = /^wal-(\d{12})\.log$/;

function segmentName(index) {
  return `wal-${String(index).padStart(12, '0')}.log`;
}

class Wal {
  constructor(dir) {
    this.dir = dir;
    this.handle = null;
    this.index = -1;
    this.size = 0; // durable bytes in the current segment
    this.staged = [];
    this.stagedBytes = 0;
  }

  static list(dir) {
    let names;
    try {
      names = fs.readdirSync(dir);
    } catch {
      return [];
    }
    const out = [];
    for (const name of names) {
      const m = SEGMENT_RE.exec(name);
      if (m) out.push(Number(m[1]));
    }
    return out.sort((a, b) => a - b);
  }

  static pathFor(dir, index) {
    return path.join(dir, segmentName(index));
  }

  path(index) {
    return Wal.pathFor(this.dir, index);
  }

  // Opens `index` at durable byte `offset`. A longer file is a torn tail from a
  // kill and is truncated back to the last known-durable byte.
  async open(index, offset = 0) {
    this.handle = await fsp.open(this.path(index), 'a');
    this.index = index;
    const stat = await this.handle.stat();
    if (stat.size > offset) {
      await this.handle.truncate(offset);
      this.size = offset;
    } else {
      // The snapshot never claims more durable bytes than fsync returned, so a
      // shorter file would mean storage loss; trust the file and re-append.
      this.size = stat.size;
    }
    return this;
  }

  stage(buf) {
    this.staged.push(buf);
    this.stagedBytes += buf.length;
  }

  get hasStaged() {
    return this.stagedBytes > 0;
  }

  get position() {
    return { segment: this.index, offset: this.size };
  }

  // Writes and syncs all staged bytes. Resolves to the durable position.
  async commit() {
    if (this.stagedBytes === 0) return this.position;
    const body = this.staged.length === 1
      ? this.staged[0]
      : Buffer.concat(this.staged, this.stagedBytes);
    this.staged = [];
    this.stagedBytes = 0;
    const handle = this.handle;
    let off = 0;
    while (off < body.length) {
      const { bytesWritten } = await handle.write(body, off, body.length - off);
      off += bytesWritten;
    }
    await handle.datasync();
    this.size += body.length;
    return { segment: this.index, offset: this.size };
  }

  // Seals the current segment and opens the next. Returns the sealed index.
  async rotate() {
    const sealed = this.index;
    if (this.handle !== null) await this.handle.close();
    this.index = sealed + 1;
    this.size = 0;
    this.handle = await fsp.open(this.path(this.index), 'a');
    await this.handle.sync();
    await syncDir(this.dir);
    return sealed;
  }

  remove(index) {
    try {
      fs.unlinkSync(Wal.pathFor(this.dir, index));
    } catch (err) {
      if (err.code !== 'ENOENT') throw err;
    }
  }

  close() {
    if (this.handle !== null) {
      const handle = this.handle;
      this.handle = null;
      // Closing a FileHandle is asynchronous; the process is about to exit,
      // and all acknowledged writes are already synced, so fire and forget.
      handle.close().catch(() => { /* ignore */ });
    }
  }
}

async function syncDir(dir) {
  let fd = -1;
  try {
    fd = fs.openSync(dir, 'r');
    fs.fsyncSync(fd);
  } catch {
    // Some filesystems disallow directory fsync; renames remain atomic.
  } finally {
    if (fd !== -1) {
      try { fs.closeSync(fd); } catch { /* ignore */ }
    }
  }
}

module.exports = { Wal, segmentName, SEGMENT_RE, syncDir };
