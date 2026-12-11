# Gantry Ledger

Durable toll-charge accounting for a highway gantry network. Each charge is
answered only after its record is on disk, so a later network timeout can be
retried with the same transaction id and get the original answer back.

## Guarantees

* **Write before acknowledge.** A request is written to a CRC-framed
  write-ahead log and `fdatasync`'d before the HTTP response is sent. A request
  that was answered always survives a `kill -9`.
* **No partial transactions.** If the process dies mid-write, recovery stops at
  the first incomplete or corrupt log frame. A transaction that was applied in
  memory but never synced does not exist after restart.
* **Idempotent resubmission.** Within the dedup retention window (default 48
  hours) a retried transaction id returns the first result *and the balance as
  of that first result*, even if top-ups happened in between or the process
  restarted. Reusing an id with a different card, kind, or amount returns
  `409 Conflict`.
* **Bounded disk.** The log is folded into a snapshot once it grows past a
  threshold, and expired dedup rows are dropped at that point. Disk usage tracks
  the live dedup window, not the lifetime transaction count.
* **Group commit.** Concurrent requests share one `fsync` per batch. On the
  test machine 64 concurrent gantries sustain ~19x the throughput of one gantry
  submitting serially (the required minimum is 8x).

## Run with Docker Compose

```sh
docker compose up --build
```

The service listens on <http://localhost:8080>. Data lives in the `ledger-data`
volume. Ports and retention can be changed in `docker-compose.yml`.

The volume must be a real block-backed volume. A `tmpfs` mount would undermine
the durability guarantee across host restarts.

## Run without Docker

Requires Node.js 20 or newer; there are no third-party dependencies.

```sh
DATA_DIR=./data PORT=8080 npm start
```

## API

Amounts are **integer cents**. All ids are 1–128 printable ASCII characters.

### Top up a card

```http
POST /cards/:card/topups
Content-Type: application/json

{ "txnId": "gate7-20261211-000123", "amountCents": 5000 }
```

`201 Created` on first commit; `200 OK` with `"duplicate": true` for a resend;
`409 Conflict` if the id was used for a different card, kind, or amount.

```json
{
  "txnId": "gate7-20261211-000123",
  "kind": "topup",
  "outcome": "applied",
  "amountCents": 5000,
  "balanceCents": 5000,
  "ts": 1797028051092,
  "duplicate": false
}
```

### Charge a card

```http
POST /cards/:card/charges
Content-Type: application/json

{ "txnId": "gate7-20261211-000124", "amountCents": 1200 }
```

A charge with insufficient balance is a normal, durable outcome: `201` with
`"outcome": "insufficient"` and the unchanged balance. It is still deduplicated
by transaction id. `/cards/:card/debits` is an alias.

### Read state

```http
GET /cards/:card                 -> { "card": "...", "balanceCents": 3800 }
GET /transactions/:txnId         -> the first result of that transaction (404 once expired)
GET /healthz                     -> { "status": "ok" }
GET /stats                       -> counters and current table sizes
```

> **Note on expiry:** transaction results are retained for the dedup window and
> then pruned. `GET /transactions/:id` returns `404` for an expired id, while the
> card balance remains correct because it is stored separately.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `PORT` | `8080` | Listen port (0 picks a free port). |
| `HOST` | `0.0.0.0` | Listen address. |
| `DATA_DIR` | `/data` | Directory for the log and snapshots. |
| `DEDUP_RETENTION_MS` | `172800000` | Dedup window (48 h). |
| `COMMIT_DELAY_MS` | `2` | Group-commit window. Larger means fewer fsyncs and slightly higher latency. |
| `COMPACT_EVERY_BYTES` | `16777216` | Fold the log into a snapshot at this size. |
| `MAINTENANCE_INTERVAL_MS` | `5000` | How often idle servers check whether to checkpoint. |
| `MAX_AMOUNT_CENTS` | `1000000000000` | Upper bound on a single amount. |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error`. |

On disk, `DATA_DIR/wal/` holds the write-ahead log segments and
`DATA_DIR/snapshots/` holds checkpoint images. Both are safe to inspect; a
snapshot is written to a temporary file, fsynced, and renamed into place, so a
crash never exposes a half-written one.

## How it works

1. `apply()` runs synchronously: it checks dedup, mutates the in-memory tables,
   and appends the encoded record to the log buffer. No other request can
   interleave, so log order equals memory order.
2. Requests wait for the next group commit, which writes the batch with one
   `write(2)` followed by one `fsync`.
3. The WAL is split into segments. A checkpoint seals the current segment,
   captures the tables synchronously, writes a gzip snapshot stamped with the
   exact log position it covers, then deletes older segments.
4. Recovery loads the newest snapshot and replays the log from the recorded
   position, stopping at the first torn frame.

The rest of the tests are in `test/`:

```sh
npm test
```

* `basic` / `dedup` — API semantics and idempotency across restarts and top-ups.
* `engine` — CRC framing, torn-tail recovery, snapshot round-trip, pruning, and
  repeated restart cycles.
* `crash` — `SIGKILL` under 32-way load, then verify every acknowledged
  transaction replayed and no partial record applied.
* `durable` — six `SIGKILL` rounds; every acknowledged balance must replay exactly.
* `checkpoint` — continuous writes with background checkpoints; restart and
  verify every acknowledged result and card balance.
* `perf` — 64 concurrent gantries versus a serial one (must exceed 8x).
* `scale` — 100k cards and 1M transactions: restart under 3 s and bounded disk.

## Design limits

* The service is single-node and single-process; the durable log is the source
  of truth for that one process. Running two processes against the same
  `DATA_DIR` is not supported.
* `fsync` cost dominates throughput, which is why group commit exists. Lower
  `COMMIT_DELAY_MS` for lower latency at lower peak throughput; raise it to
  amortise disk syncs across a larger burst.
* Reading a result older than the retention window returns `404`; the balance
  itself is never lost.
