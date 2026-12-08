# 0004 — Stress-test fixes: SQLite write gate and worker completions off the read loop

- **Date:** 2026-12-08
- **Plan:** docs/plans/2026-12-08-stress-test-fixes.md
- **Crates:** arquebus-sqlite, arquebus-broker, arquebus (docs only)

## Purpose
A manual stress test (broker, 3 workers, 50 concurrent clients) found two bugs. First, SQLite in the
default (`DELETE`) journal mode returned `SQLITE_BUSY` ("database is locked"). The broker's own pool
connections were all racing for the write lock through SQLite's busy handler, which is not fair, and
clients got `ClientError::Broker { "internal storage error" }`. Second, a worker's `Ping` waited behind
the storing of earlier `Complete`s from the same connection. Slow stores delayed `Pong`s, workers
self-fenced, and 25 jobs ended `Failed{WorkerLost}`. After the fix, the same SQLite default-journal test
ran 8,000 jobs with no errors and no fencing, at 168 jobs/s (it was 134).

## How it works
**SQLite write gate** (`crates/arquebus-sqlite/src/db.rs`, `uow.rs`):
- `SqliteDb` holds `gate: Arc<tokio::sync::Mutex<()>>`, created in `SqliteDb::new(pool)`. The
  signature of `new` is unchanged.
- `Repo::begin` takes `lock_owned()` (tokio's mutex is FIFO) before `BEGIN IMMEDIATE`. The guard moves
  into `SqliteUow { tx, _gate }`. `tx` is declared first, so the transaction drops before the gate
  opens. As a result, one unit of work runs at a time per `SqliteDb` and its clones, in FIFO order.
- `migrate` does not take the gate.
- `arquebus-sqlite` now depends on `tokio` (workspace).
- The crate docs (`lib.rs`) have a new "Configuration" section with a `no_run` example. It recommends
  WAL journal mode and an explicit `busy_timeout`, and names `synchronous` FULL (sqlx's default) as the
  safe choice. It also notes WAL's caveats (local filesystem only, `-wal`/`-shm` files) and says to share
  one `SqliteDb` rather than build two over the same file. The `arquebus` facade docs point to these
  settings.

**Worker completion task** (`crates/arquebus-broker/src/conn.rs`):
- `OutboxTx` is a cloneable handle (`send_worker`, `send_client`) split out of `Outbox`. You get one
  from `Outbox::sender()`.
- `Completer::spawn` starts one `complete_loop` task per worker connection, right after the outbox. It
  is fed by an `mpsc` queue of `PendingCompletion` with capacity `COMPLETION_QUEUE_CAPACITY = 1024`.
  `store_completion` holds the old `Complete` logic, unchanged: `service.complete`, then `Ack` for
  `Final`, `Requeued` or `Stale`, and `Err(Close)` for `Unsupported` or a storage error (R20).
- `CompletionBudget` is a per-connection byte budget (D4b): a `Semaphore` with
  `COMPLETION_BUDGET_FRAMES (2) × max_message_size` permits. Each `Complete` acquires permits equal to
  its frame body length (capped at the total). The permit lives in `PendingCompletion` and is released
  when `store_completion` returns or the item is dropped.
- `WorkerConn::serve` now reads raw frames with `reader.recv()` and parses them with
  `serde_json::from_slice`, so it knows each body's size. `Ping` and `Ready` are handled inline. For a
  `Complete`, the loop acquires budget and then sends to the queue, waiting if either limit is reached
  (back-pressure). `serve` also returns `false` when the completion task ends.
- `CompletionTask` wraps the `JoinHandle` and caches its result. This lets `serve` observe the task
  ending, and `run_worker` join it later, without polling a finished handle again. A panic is logged
  and counts as `Err(Close)`.
- Shutdown in `run_worker`:
  - The queue sender is dropped first.
  - On a clean EOF, the task drains the queue. A broker stop (biased `select!`) or a failed store
    makes the end unclean.
  - Otherwise `halt` is dropped: the store in progress finishes and the queued items are discarded
    without an `Ack`.
  - The task always ends before `out.finish`, so the outbox can close. It is flushed only on a clean,
    fully drained end.

## Key decisions
- D1: only the in-process gate. There is no `SqliteDb::connect` helper and no journal-mode check at
  start-up; the docs recommend the settings instead.
- D3: completions are stored one at a time, in arrival order, per connection.
- D4/D4b: the queue is capped at 1024 entries and at 2 × `max_message_size` bytes, with back-pressure
  rather than errors.
- D5: the worker still counts only `Pong` as proof of life. A `Pong` may now overtake an `Ack`, which
  is safe because `Ack`s are matched by `(job_id, lease)`.
- The other guarantees are kept: `Ack` only after commit, lease fencing, re-queue with refund of
  unsent `Assign`s, and flush on a clean EOF. Nothing changed in the protocol, schema, repo traits or
  worker. Postgres gets the broker change automatically.

## Limits and follow-ups
- `Repo::begin_read` (read-only units of work) is not built (D2). Every SQLite unit of work, reads
  included, still goes through the single gate.
- Client connections still handle requests one at a time (D6).
- A job with an undeclared name stays queued until a worker declares that name (D7).
- The gate does not protect against another process or a second `SqliteDb` on the same file; only
  `busy_timeout` covers those.
