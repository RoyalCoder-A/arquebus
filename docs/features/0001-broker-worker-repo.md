# 0001 — Broker, worker, and storage libraries

- **Date:** 2026-12-08
- **Plan:** docs/plans/2026-12-08-broker-worker-repo.md (decisions D1–D40, R1–R28)
- **Crates:** arquebus, arquebus-proto, arquebus-repo, arquebus-sqlite, arquebus-postgres, arquebus-broker, arquebus-worker

## Purpose
First working core: an app embeds a broker (`arquebus_broker::run(repo, listener, config, shutdown)`)
that stores jobs in SQLite or Postgres, and worker processes register typed handlers and pull jobs over
TCP. Clients submit jobs and fetch results via the same port (no client crate yet).

## How it works
**Crates.** `arquebus-proto`: framing (`u32` BE length + JSON, `frame.rs`), messages (`message.rs`),
`JobPolicy`/`RetryPolicy`/`Backoff`/`OnWorkerFailure`/`JobKind` (`policy.rs`). `arquebus-repo`: domain
types and the `Repo`/`UnitOfWork`/`JobStore`/`DefinitionStore` traits, no sqlx. `arquebus-sqlite` /
`arquebus-postgres`: `SqliteDb::new(pool)` / `PostgresDb::new(pool)`, embedded migrations, re-export
`sqlx`. `arquebus`: re-exports behind features `broker`, `worker` (default), `sqlite`, `postgres`.

**Protocol.** First frame is `Hello { protocol: 1, role: Client | Worker { name, heartbeat_interval_ms,
jobs, resume } }`; reply `Welcome { session_id, resumed, dead_after_ms, max_message_size }`,
`ClientWelcome`, or `Rejected { reason }`. Clients: `Submit`/`GetResult` with `Wait::{NoWait,
Timeout{ms}, Forever}` → `Submitted`, `Result{JobState}`, `Pending` (timeout expired), `Error`. Workers:
`Ready{job, slots}` (credits), `Complete{job_id, attempt, lease, outcome}`, `Ping`; broker sends
`Assign`, `Ack` (also for stale completions), `Pong`.

**Broker** (`arquebus-broker/src`): `service.rs` runs every operation as one unit of work (one
transaction, commit or rollback). `registry.rs` holds sessions, credits, declarations and result
waiters under a std mutex. `dispatcher.rs` claims jobs for sessions with credits (round-robin) on
notify or `poll_interval`. `liveness.rs` declares a session dead only after `dead_after` without any
frame; a TCP drop just detaches the link, and a reconnect within the window with identical
declarations resumes it (unheld jobs re-queued at once, attempt refunded). On death: `Cancel` →
canceled; `Requeue` → re-queued with backoff, counting an attempt, or `Failed{WorkerLost}` when
exhausted. Restart recovery treats leftover `running` jobs the same way. `cleanup.rs` deletes final jobs
after `result_ttl`. `conn.rs` handles handshakes, waits, and a per-connection writer task.

**Fencing.** Each claim bumps `arquebus_jobs.lease`; every finish/requeue is fenced on `(id, lease,
session_id, status='running')`, so late completions change nothing. Retries: retryable `Err` and
panics retry with `Backoff::delay(attempt)` (no jitter) until `max_attempts`; `BadPayload` and
`Internal` never retry. Assigns that cannot be delivered are re-queued with refund.

**Worker** (`arquebus-worker/src`): `Worker::new(state).io_job(name, handler, JobOptions::new(max_concurrency,
on_worker_failure).retry(..))`, `cpu_job`, `*_with_retry_if`, then `run`. Handlers take `(State<S>,
Payload<T>)` and return `Result<Json<R>, E>`. IO jobs are tokio tasks (abortable); CPU jobs use
`spawn_blocking` under a per-job semaphore. `link.rs` runs connection, pings and Pong watchdog on a
dedicated thread with its own current-thread runtime; without a Pong for `dead_after` the worker
self-fences (aborts IO, discards CPU results, starts a new session). Completions are kept until `Ack`
and resent on resume. Reconnect backoff doubles, resets after `Welcome`.

**Schema** (`migrations/0001_init.sql`, equivalent per backend): `arquebus_job_definitions` and
`arquebus_jobs` (status, attempts, lease, `run_at`/`finished_at` as Unix ms from the broker clock, JSON
as text). SQLite uses `BEGIN IMMEDIATE` and needs ≥ 3.35; Postgres claims with `FOR UPDATE SKIP LOCKED`.

**Defaults.** Broker: max message 8 MiB (min 64 KiB), `dead_after` 15 s, poll 1 s, `result_ttl` 7 d,
cleanup 10 min, migrations on, hello 10 s, shutdown 10 s, 1024 connections, 1024 waits/conn, frame
read/write timeout 30 s. Worker: heartbeat 5 s, reconnect 500 ms→30 s, handshake 10 s, shutdown 30 s.

## Key decisions
- Death is heartbeat-only; `2 × heartbeat > dead_after` or heartbeat < 100 ms is rejected (R5, R18).
- Declarations conflict only with live sessions (including detached ones until dead); otherwise
  the stored definition is overwritten (R3, R10, R11).
- `on_worker_failure` and `max_concurrency` are required; default retry is 1 attempt.
- Lease fence, not attempt, identifies a claim (R14). Worker requires multi-thread runtime (R6).

## Limits and follow-ups
- No encryption or auth; session ids are guessable and resume is unauthenticated. Bind to trusted networks.
- `Requeue` is at-least-once (handlers must be idempotent); `Cancel` is at-most-once.
- Requires a dedicated database; one broker per database.
- No client crate yet; no per-job timeouts, priorities, scheduling, cancellation, or multiple queues.
- No tests (QE phase).
