# Stress-test fixes: SQLite lock starvation and worker liveness behind slow completions

## Goal

Two bugs found by a manual stress test (broker + 3 workers + many client processes, `dead_after`
3 s, `poll_interval` 200 ms, worker heartbeat 1 s) are fixed:

1. **SQLite under concurrency.** The broker's own units of work no longer compete for SQLite's write
   lock through the busy handler: `SqliteDb` lets one unit of work run at a time, in FIFO order, so
   none of them fails with `SQLITE_BUSY` ("database is locked", code 5) because of contention between
   the broker's pool connections. Clients no longer get
   `ClientError::Broker { message: "internal storage error" }` from that cause. The crate docs
   recommend WAL journal mode and a `busy_timeout` as pool settings.
2. **Pings stuck behind completions.** A worker connection's `Ping` is answered with `Pong` (and
   refreshes the broker-side `last_ping`) without waiting for earlier `Complete` frames from the
   same connection to be stored. A slow store therefore no longer makes the worker self-fence
   ("no Pong from the broker within dead_after") or makes the broker declare the session dead, and
   healthy jobs are no longer failed as `WorkerLost`.

All existing guarantees stay:
- lease fencing on every finish or re-queue;
- `Ack` only after the `Complete` was stored;
- when storing a `Complete` fails, the connection closes without that `Ack` (R20) and the worker
  resends after resume;
- a clean end of stream still flushes every `Ack` for completions received before it.

## Context

Docs read: `docs/OVERVIEW.md` (stale, last compacted at feature 0000), `docs/features/0001`–`0003`.
Doc/code mismatch: OVERVIEW lists the sqlx features `tls-rustls-ring-webpki`, `postgres`, `sqlite`
and `any` at workspace level. The workspace `Cargo.toml` only has `runtime-tokio`, `macros` and
`migrate` there, and each backend crate adds its own feature (`arquebus-sqlite` adds `sqlite`).
Nothing in this plan depends on it.

### Bug 1: SQLite "database is locked"

- `crates/arquebus-sqlite/src/db.rs:21-23`: `SqliteDb::new(pool)` wraps a caller-built pool and
  configures nothing.
- `crates/arquebus-sqlite/src/db.rs:29-36`: **every** unit of work starts with
  `pool.begin_with("BEGIN IMMEDIATE")`, so every unit of work is a writer and takes SQLite's single
  write (RESERVED) lock at `BEGIN`.
- `crates/arquebus-broker/src/service.rs`: every operation opens a unit of work through
  `repo.begin()`. That includes the read-only `get` (lines 194-195), which runs for every
  `GetResult`, every wait set-up (`conn.rs:684`) and every wait re-check (`conn.rs:838`). It also
  includes:
  - `submit` (line 101);
  - `claim` (line 118, dispatcher);
  - `complete` (line 137, worker connections);
  - `worker_failed` (line 152, liveness);
  - `unassign` and `cleanup`.

  Under load all of these queue for the one write lock.
- sqlx 0.9.1 defaults (`Cargo.lock`; confirmed in
  `~/.cargo/registry/src/*/sqlx-sqlite-0.9.0/src/options/mod.rs:203` and in the sqlx docs):
  - `busy_timeout` is 5 s;
  - no journal mode is set, so the database stays in `DELETE` rollback-journal mode;
  - `synchronous` is FULL.
- SQLite's busy handler (`sqlite3_busy_timeout`) does not queue waiters. Each blocked connection
  sleeps and retries on its own schedule until its accumulated sleep reaches the timeout. With 8
  pool connections all running `BEGIN IMMEDIATE`, one connection can lose the race repeatedly, and
  its `BEGIN IMMEDIATE` returns `SQLITE_BUSY` after 5 s.
- Rollback-journal commits do extra fsyncs, so each holder keeps the lock longer, which makes
  starvation more likely. This matches the report: failures on every run in DELETE mode, none over
  6,000 jobs in WAL mode (shorter lock hold, 2.5x throughput). WAL does not make the busy handler
  fair, so WAL alone makes the failure rarer without removing the cause.
- Root-cause status: the error code (5 = `SQLITE_BUSY`) and the fact that every transaction is a
  writer are confirmed from the code. The starvation mechanism is inferred from SQLite's documented
  busy-handler behaviour and the reported WAL/DELETE difference; it was not re-run here.

One broker per database is a documented requirement, and every transaction is a writer, so SQLite
never runs two arquebus units of work at once anyway. Queueing them in-process in FIFO order (a fair
async mutex held for the life of a unit of work) removes the contention between the broker's own
connections without losing any concurrency. `busy_timeout` then only matters for other processes
that touch the file (backups, the `sqlite3` CLI) and for the short wait described in Design A.

### Bug 2: Pong queued behind Complete

- `crates/arquebus-broker/src/conn.rs:1010-1044` (`WorkerConn::serve`): for each received frame
  it calls `registry.touch` (line 1029) and then `self.handle(msg).await` (line 1030) before reading
  the next frame.
- `conn.rs:1047-1110` (`WorkerConn::handle`):
  - `Ping` only queues `Pong` (line 1050).
  - `Ready` only updates the registry (lines 1051-1061, no storage).
  - `Complete` awaits `ctx.service.complete(...)`, a storage transaction, and then queues `Ack`
    (lines 1062-1104).
- So while a `Complete` is being stored, frames behind it in the TCP stream (including `Ping`s and
  further `Complete`s) are not read. This has two consequences:
  1. The worker self-fences: its `fence_at` is `last_pong + dead_after`, and `last_pong` is set
     only on `Pong` (`crates/arquebus-worker/src/link.rs:284-313`, line 538). It aborts its running
     jobs and starts a new session. The old session then dies, and `Requeue` with `max_attempts = 1`
     fails those jobs as `WorkerLost` (observed: 25 jobs).
  2. The broker's own `last_ping` (`registry.rs:200-204`) is not refreshed either, so the liveness
     task (`liveness.rs`, `expire_sessions(dead_after)`) can declare the session dead by itself.

  Several `Complete`s queued in a row add up, so this can happen even when each store is fast.
- Other worker messages:
  - `Ready` does no storage.
  - Dispatch (`dispatcher.rs`) runs in its own task and only pushes `Assign`s into the link channel,
    which the connection's writer task drains. It does not block the read loop.
  - The only other await in the read loop is `Outbox::push` when the 256-frame outbox is full. It
    is bounded by the writer's `frame_read_timeout`: the connection closes if a write stalls.

  So `Complete` is the only storage-bound message on the worker read path.
- Broker-side liveness ("any frame refreshes `last_ping`") is fine once frames are read promptly.
  No change is needed there.
- Worker side:
  - `Ack`s are matched by `(job_id, lease)` (`link.rs:535-537`), not by order.
  - Pending (unacknowledged) completions are listed as held on resume (`link.rs:393-407`).

  So `Ack`s may arrive in any order relative to `Pong`s and to each other.
- Concurrency caps are enforced by worker-side credits (`crates/arquebus-worker/src/exec.rs:9-13`),
  so a `Ready` that takes effect before an earlier `Complete` is stored cannot exceed a cap.

## Decisions (user answers)

- **D1. SQLite fix shape:** only the in-process FIFO write gate. There is **no** `SqliteDb::connect`
  helper and **no** journal-mode check or warning at start-up. The `arquebus-sqlite` crate docs (and
  one pointer in the facade docs) recommend WAL journal mode and a `busy_timeout` as pool settings,
  and may name `synchronous` FULL (sqlx's default) as the safe choice. Nothing else is built.
- **D2. Read-only units of work** (`Repo::begin_read`): not in this fix. It is a follow-up and a
  separate feature.
- **D3. Completions:** stored one at a time, in arrival order, per worker connection.
- **D4. Completion queue:** bounded at 1024. When it is full, the read loop waits for room
  (back-pressure).
- **D4b. Completion queue byte budget** (added after review round 1, user decision): besides the
  1024-entry cap, the bytes queued per worker connection are capped at `2 × max_message_size`
  (16 MiB by default), counted as each `Complete` frame's body length. Before queueing a
  completion the read loop waits for that many bytes of budget (e.g. a per-connection
  `tokio::sync::Semaphore` in bytes); the budget is released once the completion has been stored
  (or dropped). A frame can never need more than `max_message_size`, so one frame always fits. The
  read loop waits when either the count or the byte limit is reached.
- **D5. Worker liveness:** no change. The worker counts only `Pong` as proof of life.
- **D6. Client connections:** they keep handling requests one at a time. Concurrent handling is a
  follow-up.
- **D7. Undeclared job names:** left as is. Such a job is stored and stays queued until a worker
  declares the name.

## Design

### Part A: SQLite write gate (arquebus-sqlite)

1. **Write gate (FIFO).**
   - `SqliteDb` gains `gate: Arc<tokio::sync::Mutex<()>>`, created in `SqliteDb::new`.
   - `Repo::begin` first runs `Arc::clone(&self.gate).lock_owned().await`, then
     `pool.begin_with("BEGIN IMMEDIATE")`. tokio's mutex is FIFO, and `lock_owned` returns an
     `OwnedMutexGuard<()>`, which is `Send + 'static`.
   - The guard moves into the `SqliteUow`, so it is released when the unit of work is committed,
     rolled back or dropped.
   - `SqliteUow` becomes `{ tx: Transaction<'static, Sqlite>, _gate: OwnedMutexGuard<()> }`. Declare
     `tx` **first**, so the transaction is dropped (and its rollback queued) before the gate opens.
   - `SqliteUow::new` takes the guard as a second argument.
   - If `begin_with` fails, the guard is dropped with the error, so the gate opens again.
   - `migrate` does not take the gate: it runs at start-up, before any unit of work.
   - `SqliteDb` stays `Clone`. Clones share the gate, which is required because clones belong to the
     same broker.
   - A transaction dropped without `commit` or `rollback` has its rollback run by sqlx when its
     connection is next used. The next unit of work may therefore wait briefly in SQLite's busy
     handler, and `busy_timeout` covers that.
   - `arquebus-sqlite/Cargo.toml` gains `tokio = { workspace = true }`. It is already a workspace
     dependency; do not change the workspace entry.
2. **Docs.** Add a "Configuration" section to the crate docs in `arquebus-sqlite/src/lib.rs`:
   - Recommend building the pool with `SqliteConnectOptions::journal_mode(SqliteJournalMode::Wal)`
     and an explicit `busy_timeout`. Give a short `no_run` or `ignore` example, or plain text using
     the re-exported `sqlx`.
   - Note that `synchronous` FULL (sqlx's default) is the safe choice for durability.
   - WAL needs a local filesystem, not a network share, and creates `-wal`/`-shm` files next to the
     database.
   - Describe the gate: each `SqliteDb` runs one unit of work at a time, in FIFO order. Share one
     `SqliteDb` (clone it) rather than building two over the same file.
   - Update the `SqliteDb` and `SqliteUow` type docs to match.

   In `crates/arquebus/src/lib.rs`, add one sentence that points SQLite users to the `sqlite`
   module docs for the recommended pool settings. Use a plain-text path: the module is
   feature-gated.

There are no schema or migration changes and no change to the `arquebus-repo` traits.

### Part B: worker-connection completion pipeline (arquebus-broker/src/conn.rs)

Move `Complete` handling off the read loop into a per-connection **completion task**. It stores
completions one at a time, in arrival order (D3), and queues their `Ack`s.

- **Outbox handle.**
  - Add a cloneable `OutboxTx { peer: SocketAddr, tx: mpsc::Sender<Vec<u8>> }` with
    `send_worker(&self, &BrokerToWorker) -> Result<(), Close>`. Move the serialization and `push`
    logic there. `Outbox::send_worker`, `send_client` and `push` either delegate to it or are
    replaced by it; `send_client` must keep working for clients.
  - `Outbox::sender(&self) -> OutboxTx` clones `tx`.
  - `Outbox::finish` closes the queue by dropping `tx`, but the queue only really closes once every
    `OutboxTx` clone is gone. The completion task must therefore end before `finish` is called; the
    sequencing below guarantees it.
- **Completion task.** New items in `conn.rs`:
  - `const COMPLETION_QUEUE_CAPACITY: usize = 1024;` (D4; may be written as `LINK_CAPACITY`).
  - `struct PendingCompletion { job_id: i64, attempt: u32, lease: u64, outcome: AttemptOutcome }`.
  - `async fn complete_loop<R: Repo>(ctx: ConnCtx<R>, peer, session_id: String, out: OutboxTx,
    mut rx: mpsc::Receiver<PendingCompletion>, mut halted: oneshot::Receiver<()>) -> Result<(), Close>`.
    It loops over a biased `select!`:
    - `halted` resolves → return `Ok(())`;
    - `rx.recv()` returns `None` → return `Ok(())`;
    - `rx.recv()` returns `Some(c)` → `store_completion(...).await?`.
  - `store_completion` is the body of today's `WorkerMsg::Complete` arm, moved verbatim. It calls
    `service.complete`, then, per `Completion`:
    - `Final` → queue `Ack`, then `registry.notify_final`;
    - `Requeued` → queue `Ack`, then `wake_dispatcher`;
    - `Stale` → queue `Ack`;
    - `Unsupported` → debug log, then `Err(Close)`;
    - storage error → the existing `tracing::error!` (R20), then `Err(Close)`.
  - The halt check sits only **between** completions, so a store in progress always finishes. This
    matches today, where a stop is only noticed between frames; the broker's `shutdown_grace` still
    bounds it.
  - A small owner struct, for example `Completer { tx: mpsc::Sender<PendingCompletion>, halt:
    oneshot::Sender<()>, task: JoinHandle<Result<(), Close>> }`. Spawn it with `tokio::spawn` in
    `run_worker`, right after `Outbox::spawn`. Give `WorkerConn` the queue sender as a new field, for
    example `completions: &'a mpsc::Sender<PendingCompletion>`.
- **Read loop (`WorkerConn::serve`/`handle`).**
  - `Ping` → queue `Pong` immediately (unchanged). `Ready` is unchanged, and `registry.touch` still
    runs on every frame.
  - `Complete` → `self.completions.send(PendingCompletion { .. }).await`. When the queue is full this
    waits for room (back-pressure, D4). The wait is bounded by the completion task's progress and
    needs no extra `select!`. An `Err` (the task is gone) → `Err(Close)`.
  - `serve`'s `select!` gains one arm: the completion task ending, polled through `&mut task` on the
    `JoinHandle` so `serve` does not consume it. If the task ends while the read loop runs, a store
    failed, an outcome was unsupported or the writer closed, so `serve` returns `false` (close
    without flush, like today's `Err(Close)` path). Log a `JoinError` at `error`, as `writer_link`
    does.
- **Shutdown sequencing in `run_worker`.** This replaces the lines around `conn.serve(...)` and
  `out.finish(...)`:
  1. `clean_eof = conn.serve(...)`.
  2. If `clean_eof`, drop the completion sender (`tx`) so the task drains every queued completion
     and ends, then await the task.
     - The await is a biased `select!` that checks `stopped(&mut stop)` first. On broker stop, drop
       `halt` (the task stops after the store in progress) and await the task.
     - If the task returns `Err(Close)` during the drain, treat the end as not clean
       (`flush = None`). The remaining queued completions stay un-`Ack`ed, as in R20.
  3. If not `clean_eof`, drop `halt` and the sender, then await the task. The store in progress, if
     any, completes. Queued completions are discarded without `Ack`, and the worker resends them
     after resume.
  4. Call `out.finish(flush, &mut stop)` with `flush = clean_and_drained.then_some(timeout)`,
     exactly as today. The task has ended, so its `OutboxTx` is dropped and the outbox queue can
     close.
  5. Detach the link and run `unassign_unsent` exactly as today.

  The `write_handshake` failure path needs no change, because the task is only spawned after the
  handshake succeeds.
- **Guarantees, re-checked.**
  - `Ack` only after the completion is committed: unchanged, because `store_completion` queues it
    after `service.complete` returns `Ok`.
  - Store failure → no `Ack` and the connection closes: the task returns `Err(Close)`, `serve` sees
    it end and returns `false`, and completions queued after the failed one are dropped un-`Ack`ed.
    `Ready` frames read meanwhile may have added credits; they are discarded with the detached link,
    as today.
  - `Ack` order: still the arrival order of the `Complete`s (one task, FIFO queue). A `Pong` may now
    overtake an `Ack`; the worker does not depend on that order.
  - A `Complete` stored on an old connection after the worker already resumed on a new one is fenced
    by `(id, lease, session_id, status='running')`. The worker resends it (it is held) and gets an
    `Ack` for `Stale`. The semantics are unchanged.
  - Clean end of stream: every `Complete` received before the EOF is stored and `Ack`ed, then
    flushed, as today.
- **Docs.**
  - `conn.rs` module docs, "Writes" section: completions are stored by a per-connection task,
    `Pong`s do not wait for them, and the shutdown order.
  - `arquebus-broker/src/lib.rs`, "Worker sessions": one sentence saying heartbeats are answered and
    counted even while earlier completions are being stored.

There are no new types in `arquebus-proto`, no protocol change and no worker change (D5).

## Packages to install

None. `arquebus-sqlite` gains `tokio = { workspace = true }` for the write gate; `tokio` is already
in `[workspace.dependencies]`. `tracing` is not needed, because there is no start-up warning.

## Tasks

The two parts touch disjoint files, so both run in wave 1.

### Wave 1 (parallel)

- **T1 — SQLite write gate and configuration docs**
  - Files: `crates/arquebus-sqlite/Cargo.toml`, `crates/arquebus-sqlite/src/db.rs`,
    `crates/arquebus-sqlite/src/uow.rs`, `crates/arquebus-sqlite/src/lib.rs`,
    `crates/arquebus/src/lib.rs`
  - Steps:
    1. Add `tokio = { workspace = true }` to the `arquebus-sqlite` `[dependencies]`.
    2. In `uow.rs`, add `_gate: tokio::sync::OwnedMutexGuard<()>` to `SqliteUow`, after `tx`.
       Change `SqliteUow::new(tx, gate)` and update the struct docs: one unit of work at a time per
       `SqliteDb`, and the guard is released on commit, rollback or drop.
    3. In `db.rs`, add `gate: Arc<tokio::sync::Mutex<()>>` to `SqliteDb` and initialise it in
       `new`. In `begin`, run `let gate = Arc::clone(&self.gate).lock_owned().await;` before
       `begin_with` and pass the guard to `SqliteUow::new`. Leave `migrate` unchanged and update the
       type docs.
    4. In `lib.rs`, add the "Configuration" section per Design A.2 and export nothing new.
    5. In `crates/arquebus/src/lib.rs`, add one sentence pointing SQLite users to the `sqlite`
       module's recommended pool settings. Use plain text, not an intra-doc link.
  - Done when:
    - `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets
      -- -D warnings` and `cargo fmt --all -- --check` pass;
    - `SqliteDb::begin` takes the gate before `BEGIN IMMEDIATE`, and the guard lives in `SqliteUow`
      after `tx`;
    - `SqliteDb::new(pool)` keeps its signature, and no other public constructor is added;
    - the docs recommend WAL and a `busy_timeout`.

- **T2 — Worker completions off the read loop**
  - Files: `crates/arquebus-broker/src/conn.rs`, `crates/arquebus-broker/src/lib.rs`
  - Steps:
    1. Add `OutboxTx` (a cloneable sender handle with `send_worker`) and `Outbox::sender()`. Keep
       `send_client` working for clients.
    2. Add `COMPLETION_QUEUE_CAPACITY` (1024), `PendingCompletion`, the completion task
       (`complete_loop` and `store_completion`) and its owner struct. Move the body of the current
       `WorkerMsg::Complete` arm (`conn.rs:1062-1104`) into `store_completion` without changing what
       it does.
    3. Spawn the task in `run_worker` alongside `Outbox::spawn`, and give `WorkerConn` the queue
       sender.
    4. In `WorkerConn::handle`, make `Complete` enqueue a `PendingCompletion` (waiting when the queue
       is full). `Ping` and `Ready` are unchanged.
    5. In `WorkerConn::serve`, add a `select!` arm for the completion task ending → `return false`.
       Log a `JoinError` at `error`.
    6. In `run_worker`, implement the shutdown sequencing of Design B: drain on a clean EOF unless
       the broker stops or a store fails; otherwise halt after the store in progress. Then call
       `out.finish`, detach the link and run `unassign_unsent`.
    7. Update the `conn.rs` module docs and the "Worker sessions" docs in `lib.rs` per Design B.
  - Done when:
    - the workspace check, clippy and fmt commands pass;
    - in `serve`, the read loop never awaits storage; its only awaits are `Outbox` pushes and the
      bounded completion-queue `send`;
    - `Ack` is queued only after `service.complete` returns `Ok`;
    - a storage error or an `Unsupported` outcome ends the task and closes the connection without
      that `Ack`;
    - on a clean EOF, every received completion is stored and its `Ack` flushed before the writer
      stops.

## Acceptance criteria

1. `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets -- -D warnings`
   and `cargo fmt --all -- --check` pass.
2. No new crates are added to `[workspace.dependencies]`. The only manifest change is
   `tokio = { workspace = true }` in `arquebus-sqlite`.
3. SQLite:
   - `SqliteDb::begin` serialises units of work in FIFO order through a `tokio::sync::Mutex` guard
     owned by `SqliteUow`, which is released on commit, rollback, drop or a failed `BEGIN`;
   - `SqliteDb::new(pool)` is unchanged;
   - there is no `connect` helper and no journal-mode check;
   - the crate docs recommend WAL, a `busy_timeout`, and `synchronous` FULL as the safe default.
4. Broker:
   - a worker connection's `Ping` is answered, and `registry.touch` runs, without waiting for any
     `Complete` to be stored;
   - `Complete`s are stored one at a time, in arrival order, by a per-connection task fed through a
     queue bounded at 1024, with back-pressure when it is full.
5. These guarantees are kept:
   - `Ack` is sent only after the completion committed;
   - a failed store closes the connection without `Ack` and drops later queued completions un-`Ack`ed;
   - stale completions still get an `Ack`;
   - a clean EOF stores and flushes every completion received before it;
   - a broker stop waits only for the store in progress;
   - `Assign`s left on the link are still re-queued with refund on close.
6. There are no protocol, schema, migration, `arquebus-repo` or worker changes.
7. The module and crate docs in `conn.rs`, `arquebus-broker/src/lib.rs`, `arquebus-sqlite/src/lib.rs`
   and `arquebus/src/lib.rs` match the new behaviour.

## Out of scope

- A `SqliteDb::connect` helper and a journal-mode check at start-up (D1).
- Read-only units of work, `Repo::begin_read` (D2; follow-up feature).
- Concurrent request handling on client connections (D6; follow-up).
- Changes to the worker watchdog (D5).
- Behaviour for submits of undeclared job names (D7).
- Postgres changes. Postgres already passed, and it gets Part B automatically.
- Tests (QE phase).
