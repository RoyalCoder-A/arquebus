# Broker, worker, and storage libraries (first feature)

> Status: **final (revision 5).** Every open question is answered; decisions are recorded in
> "Decisions" below (D1–D40 from revision 3, R1–R6 from revision 4). Packages are approved. No open
> questions remain. Supersedes `2026-12-08-server-library.md` (removed).

## Goal

Five library crates (plus re-exports from `arquebus`) that together give:

1. **Broker library** (`arquebus-broker`): the user calls `arquebus_broker::run(repo, listener, config,
   shutdown)` from their own app. One broker per database. It listens on one **plain TCP** port (no
   encryption, no auth), accepts **client** and **worker** connections (role in the first `Hello`
   frame), persists jobs through a storage backend, dispatches jobs to workers that **pull** work via
   credits, enforces each job's **retry policy** and **on-worker-failure** behaviour, detects dead workers
   **only** by missing heartbeat pings, lets a disconnected worker **resume its session** within the
   dead window, and returns results according to an explicit wait mode (`NoWait`, `Timeout(d)` →
   `Pending` on expiry, or `Forever`) for both submit and result lookup. Finished jobs are deleted after
   a configurable TTL (default 7 days).
2. **Worker library** (`arquebus-worker`): `Worker::new(state)` (state shared read-only as `Arc<S>`),
   `io_job` (async handler, tokio task) and `cpu_job` (sync handler via `spawn_blocking`, at most
   `max_concurrency` at once), each with required `max_concurrency`, a retry policy and a required
   `on_worker_failure`; then `run`. Connection I/O and heartbeats run on a dedicated thread so blocking
   handlers cannot starve them; the worker self-fences when it stops hearing `Pong`s.
3. **Storage**: `arquebus-repo` (traits + domain types, no sqlx), `arquebus-sqlite`
   (`SqliteDb { pool: Pool<Sqlite> }`), `arquebus-postgres` (`PostgresDb { pool: Pool<Postgres> }`); unit
   of work = one `sqlx::Transaction` per service operation. Migrations embedded, run by the broker on
   start (configurable). arquebus requires a **dedicated database**.
4. **Protocol** (`arquebus-proto`): framing, messages, policy types shared by broker, worker, and the
   future client.

## Decisions (user answers to revision 3)

| # | Decision |
|---|----------|
| 1 | One broker process per database. |
| 2 | One TCP port; role in `Hello`. |
| 3 | No auth now; auth is future work. Docs must say: bind to a trusted network. |
| 4 | Max frame 8 MiB. |
| 5 | Unknown job names are accepted and queued. |
| 6 | Job ids are DB-generated `i64`. |
| 7 | Client disconnect: job continues, result fetchable. RPC wait has an optional timeout (`Submit{wait: Option<Duration>}`); on expiry the client gets `Pending{job_id}`. After a broker restart clients must fetch. |
| 8 | Finished jobs kept for a configurable TTL. |
| 9 | Failure reply: final error, kind, attempt count. |
| 10 | JSON stored as text. |
| 11 | `max_concurrency` is per worker only (IO and CPU). No cluster-wide cap. |
| 12 | A later worker with a conflicting declaration (policy or kind) is rejected. |
| 13 | Out of scope: priorities, scheduled submission, client cancellation, dedup, multiple queues. |
| 14 | Retry shape `max_attempts` + `None \| Fixed \| Exponential`; default `max_attempts = 1`; **no jitter**. |
| 15 | Retry every `Err(E)`, optionally filtered by a typed `retry_if`; parse failures never retried; panics retried like errors. |
| 16 | ~1 s retry granularity is fine. |
| 17 | Fencing + worker self-fence: broker ignores late completions from dead sessions; broker answers each `Ping` with `Pong`; a worker with no `Pong` within `dead_after` aborts its IO jobs and drops results, and discards CPU results when they finish. Docs: `Cancel` = at-most-once, `Requeue` = at-least-once (handlers must be idempotent). |
| 18 | `on_worker_failure` has **no default**; it must be stated at registration. |
| 19 | Re-queue after worker death counts against `max_attempts`; exhausted → `Failed{WorkerLost}`. Re-queue delay uses the retry backoff (19c: not answered; planner applied the coordinator's direction, no reason found to ask). |
| 20 | Dead **only** on ping timeout (TCP disconnect alone is not failure). Defaults: ping 5 s, `dead_after` 15 s. A worker reconnecting within `dead_after` resumes its session and keeps its in-flight jobs. |
| 21 | Pings run on a separate thread; the worker requires the tokio multi-thread runtime. `Pong` yes. |
| 22 | Late completions ignored. |
| 23 | On broker restart, leftover `running` jobs are treated as worker failure. |
| 24 | Handler signatures confirmed (response is the return value). |
| 25 | Worker auto-reconnects with backoff. |
| 26 | Worker shutdown grace 30 s, as proposed. |
| 27 | CPU jobs: `spawn_blocking` + per-job `Semaphore(max_concurrency)`. Document that tokio's `max_blocking_threads` (default 512) must exceed the sum of CPU `max_concurrency`. |
| 28 | `max_concurrency` is required. |
| 29 | Explicit string names; duplicate in one worker is an error. |
| 30 | Kind is sent to the broker for the conflict check. |
| 31 | `Worker::new` takes `S` or `Arc<S>`; `S: Send + Sync + 'static`; no `Clone`. |
| 32 | Broker runs migrations on start; `run_migrations`, default `true`. |
| 33 | Dedicated database required (documented); no `sqlx-toml`. |
| 34 | `arquebus_` table prefix. |
| 35 | Backends expose `new(pool)` only. |
| 36 | Narrow sqlx as proposed; **keep** `tls-rustls-ring-webpki`. |
| 37 | Crate names approved. |
| 38 | `arquebus` features: `broker`, `worker` on by default; `sqlite`, `postgres` opt-in. |
| 39–40 | `tracing` and `thiserror` approved. |
| R1 | Explicit wait mode `NoWait \| Timeout(Duration) \| Forever` for both `Submit` and `GetResult`; it supersedes the `Option<Duration>` form in D7. `Forever` waits until the job is final or the connection/broker goes away. |
| R2 | `result_ttl` default 7 days, applied to all final statuses (succeeded, failed, canceled), counted from `finished_at`; cleanup every 10 min. |
| R3 | A declaration conflicts only with declarations of **currently connected** workers (live sessions) for the same job name. With no live declarer, the new declaration is accepted and overwrites the stored definition. |
| R4 | On resume the worker lists the jobs it holds; every other `running` job of that session is re-queued immediately (`run_at = now`) with the attempt refunded, regardless of `on_worker_failure` (the worker never received it). |
| R5 | The worker sends its ping interval in `Hello`; the broker **rejects** the worker if `2 × heartbeat_interval > dead_after`, with a clear reason. |
| R6 | `Worker::run` returns `WorkerError::UnsupportedRuntime` unless running on the tokio multi-thread runtime. |
| R7 | `max_attempts` is `NonZeroU32` (user). |
| R8 | Worker reconnect backoff doubles from `initial_delay`, capped at `max_delay`, and resets after `Welcome` (user). |
| R9 | Failed Assign send re-queues immediately with refund (user). The dispatcher calls `Service::unassign(job_id, attempt, session)` (one unit of work: fenced `requeue` with `run_at = now`, `refund_attempt = true`, last error unchanged), then wakes the dispatcher. `Assign`s still queued for a connection when it closes are handled the same way. |
| R10 | A session counts as "connected" for the conflict check (R3) until it is declared dead, even while its TCP link is detached (user). |
| R11 | A worker that resumes with changed declarations while its old session is live is rejected (resume fails; the conflict check against its own old session rejects any differing job) until the old session expires (user). Documented in the broker crate docs. |
| R12 | Oversized payload rejected at Submit (user): the broker checks that the payload plus the `Assign` envelope (widest job id and attempt) fits `max_message_size`; if not, the job is not stored and the client gets `ClientReply::Error` with the reason. |
| R13 | `BrokerConfig::hello_timeout`, default 10 s, configurable (user): a connection that sends no `Hello` within it is closed. |
| R14 | Claim lease fence (user): `arquebus_jobs.lease` (`BIGINT`/`INTEGER NOT NULL DEFAULT 0`). Every claim sets `lease = lease + 1` and returns it (`ClaimedJob::lease: u64`); refunds never decrement it. Every fenced op (`mark_succeeded`/`mark_failed`/`mark_canceled`/`requeue`, and so `unassign`) fences on `(id, lease, session_id, status = 'running')` instead of attempts. `Assign`, `Complete` and `HeldJob` carry `lease: u64`; `attempt` stays in them for reporting. Supersedes the `attempt` fence argument in R9. |
| R15 | `HelloReply` split by role (user): `Welcome { session_id, resumed, dead_after_ms, max_message_size }` for workers, `ClientWelcome {}` for clients. |
| R16 | `Welcome.max_message_size: u32` (user): the broker sends its maximum frame body size; the worker adopts it for its connection, and a completion that would exceed it is reported as `AttemptOutcome::Internal { message: "result too large" }`. |
| R17 | DoS limits (user): `max_connections` 1024; `max_pending_waits_per_conn` 1024 (beyond it the request gets `ClientReply::Error`); per-frame read timeout 30 s, enforced by the broker; the frame reader never pre-allocates the declared body length and grows the body buffer in steps of at most 64 KiB as bytes arrive. |
| R18 | `Hello` validation (user): duplicate job names, or `max_concurrency`/`max_attempts` above `i32::MAX` → `Rejected`; heartbeat interval below 100 ms → `Rejected`; the worker's reconnect `initial_delay` must be at least 10 ms. |
| R19 | An `Err(E)` that cannot be serialized is retried as a normal `Err`, with the serialization failure message as a JSON string as its error value (user). |
| R20 | A storage error in the broker's `complete()` closes the worker connection, so the worker resends the completion on resume (user). |
| R21 | Re-exports (user): `pub use sqlx;` from `arquebus-sqlite` and `arquebus-postgres`; `arquebus_repo` from the broker. `BrokerError` and `RepoError` are `#[non_exhaustive]`. |
| R22 | `WorkerConfig.max_message_size` removed; the worker uses 8 MiB for the handshake, then the broker's value from `Welcome` (user). |
| R23 | `Ack` carries `lease` (orchestrator, consistency with R14). |
| R24 | Broker `max_message_size` minimum 64 KiB (`BrokerConfig::MIN_MAX_MESSAGE_SIZE`); `run` returns `BrokerError::Config` at start-up below it (user). |
| R25 | Worker handshake timeout: `WorkerConfig.handshake_timeout`, default 10 s; expiry is treated as a failed connect (orchestrator). |
| R26 | Each broker connection writes through its own writer task fed by a bounded queue, so it keeps reading while writing; a single frame write that does not finish within `frame_read_timeout` closes the connection (orchestrator, deadlock fix). `Assign`s still queued for the writer when the connection closes are re-queued with refund (R9). On a clean peer EOF, queued replies are flushed (bounded by frame_read_timeout) before the connection closes. |
| R27 | Each worker connection writes through its own writer task fed by a bounded queue (`WRITE_QUEUE_CAPACITY` = 16 frames), with frames waiting beyond it in a local outbox, so the link keeps reading, running the Pong watchdog and honouring the shutdown deadline while writing; a single frame write that does not finish within the session's `dead_after` is a connection failure (reconnect and resume). Completions stay in `pending` until acknowledged (orchestrator, deadlock fix). |
| R28 | Internal tuning constants, not user-configurable (orchestrator): broker writer queue `OUTBOX_CAPACITY` = 256 frames; per-session link channel `LINK_CAPACITY` = 1024; frame-timer tick clamped to 1 ms..1 s; refused-connection warning at most every 10 s; zero-length timer periods clamped to 1 ms (broker intervals and worker ping). The worker writer logs and skips a frame over the limit (unreachable: completions are size-checked first and Ping/Ready are smaller than the accepted Hello). |

## Context

- Workspace today: only `crates/arquebus` (doc comment, no deps). `docs/features/` empty.
  `docs/OVERVIEW.md` defers Postgres/SQLite switching to "the storage feature"; this feature defines it.
- `/Cargo.toml` `[workspace.dependencies]`: `tokio` 1.54 (`full`, includes `rt-multi-thread`),
  `dotenvy`, `clap`, `sqlx` 0.9 (`runtime-tokio`, `tls-rustls-ring-webpki`, `postgres`, `sqlite`, `any`,
  `macros`, `migrate`). Workspace features are unioned into every user, so today each backend would
  compile both drivers; this plan narrows the entry.
- Lints: `unsafe` forbidden, `missing_docs`, clippy pedantic, `unwrap_used`/`expect_used`/`panic`
  (checked with `-D warnings`).
- sqlx APIs used (from sqlx docs via Context7; Context7 had no 0.9-specific index and served current
  docs, so implementers confirm against 0.9): `Pool::begin() -> Transaction<'static, DB>`,
  `Pool::begin_with("BEGIN IMMEDIATE")`, `execute(&mut *tx)`, `tx.commit()/rollback()`,
  `sqlx::migrate!("./migrations").run(&pool)`, `#[derive(sqlx::FromRow)]`. Query strings are
  `impl SqlSafeStr`: use `&'static str` SQL only.

## Design

### Crates

| Crate | Depends on | Responsibility |
|-------|-----------|----------------|
| `arquebus-proto` | serde, serde_json, tokio, thiserror | Framing; all messages; `JobPolicy`, `RetryPolicy`, `Backoff::delay`, `OnWorkerFailure`, `JobKind`. |
| `arquebus-repo` | arquebus-proto, thiserror | Domain types, `Repo`/`UnitOfWork`/`JobStore`/`DefinitionStore`, `RepoError`. No sqlx. |
| `arquebus-sqlite` | arquebus-repo, arquebus-proto, sqlx (`sqlite`) | `SqliteDb`, `SqliteUow`, migrations. |
| `arquebus-postgres` | arquebus-repo, arquebus-proto, sqlx (`postgres`, `tls-rustls-ring-webpki`) | `PostgresDb`, `PostgresUow`, migrations. |
| `arquebus-broker` | arquebus-proto, arquebus-repo, tokio, serde_json, tracing, thiserror | `run`, config, service layer, registry, dispatcher, liveness, cleanup, connections. |
| `arquebus-worker` | arquebus-proto, tokio, serde, serde_json, tracing, thiserror | `Worker<S>`, handlers, CPU gating, link thread, heartbeat, self-fence, resume, reconnect. |
| `arquebus` | the above, optional | Features `broker`, `worker` (default), `sqlite`, `postgres`. |

### Wire protocol (`arquebus-proto`)

**Framing** (`frame.rs`): `u32` big-endian length + JSON. Length checked against `max_message_size`
(default `8 * 1024 * 1024`) before allocating. `split(TcpStream, max) -> (FrameReader, FrameWriter)`;
`FrameReader::recv() -> Result<Option<Vec<u8>>, ProtoError>` (`None` = clean EOF at a boundary);
`FrameWriter::send(&[u8])` (flushes); typed `recv_json`/`send_json`.

**Policy** (`policy.rs`):

```rust
pub enum JobKind { Io, Cpu }
pub struct JobPolicy {
    pub max_concurrency: u32,             // >= 1, required, per worker
    pub retry: RetryPolicy,
    pub on_worker_failure: OnWorkerFailure,  // required, no default
}
pub enum OnWorkerFailure { Requeue, Cancel }
pub struct RetryPolicy { pub max_attempts: u32 /* >= 1 */, pub backoff: Backoff }
impl Default for RetryPolicy { /* max_attempts = 1, Backoff::None */ }
pub enum Backoff { None, Fixed { delay_ms: u64 }, Exponential { initial_ms: u64, factor: u32, max_ms: u64 } }
impl Backoff { pub fn delay(&self, attempt: u32) -> Duration }  // saturating, clamped to max; no jitter
```

`JobPolicy` and `JobKind` derive `PartialEq, Eq` (conflict check).

**Session start** (`message.rs`): first frame from the connecting side:

```rust
pub struct Hello { pub protocol: u32 /* = 1 */, pub role: Role }
pub enum Role {
    Client,
    Worker {
        name: Option<String>,
        heartbeat_interval_ms: u64,        // R5: checked against dead_after
        jobs: Vec<JobDeclaration>,
        resume: Option<Resume>,
    },
}
pub struct JobDeclaration { pub name: String, pub kind: JobKind, pub policy: JobPolicy }
pub struct Resume { pub session_id: String, pub held: Vec<HeldJob> }   // R4
pub struct HeldJob { pub job_id: i64, pub attempt: u32, pub lease: u64 }   // R14
pub enum HelloReply {                                                      // R15, R16
    Welcome { session_id: String, resumed: bool, dead_after_ms: u64, max_message_size: u32 },
    ClientWelcome {},
    Rejected { reason: String },
}
```

`Rejected` reasons (human-readable, stable wording documented in the crate): unsupported protocol
version; heartbeat too slow (`"heartbeat interval {i} ms is too long: 2 × interval must be ≤ dead_after
{d} ms"`); conflicting declaration for job `{name}` (lists the differing fields); invalid worker
`Hello` (R18).

**Client ↔ broker** (durations in ms on the wire):

```rust
/// R1. Wire form: {"mode":"no_wait"} | {"mode":"timeout","ms":5000} | {"mode":"forever"}
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Wait { NoWait, Timeout { ms: u64 }, Forever }
impl Wait { pub fn timeout(d: Duration) -> Self }   // saturating ms conversion

pub enum ClientMsg {
    Submit { req_id: u64, job: String, payload: serde_json::Value, wait: Wait },
    GetResult { req_id: u64, job_id: i64, wait: Wait },
}
pub enum ClientReply {
    Submitted { req_id: u64, job_id: i64 },              // always first for Submit
    Result { req_id: u64, job_id: i64, state: JobState },// terminal state, or current state for NoWait
    Pending { req_id: u64, job_id: i64 },                // Timeout expired; job continues
    Error { req_id: u64, message: String },
}
pub enum JobState {
    Queued,
    Running { attempt: u32 },
    Succeeded { result: serde_json::Value, attempts: u32 },
    Failed { kind: FailureKind, error: Option<serde_json::Value>, message: Option<String>, attempts: u32 },
    Canceled { reason: CancelReason, attempts: u32 },
    NotFound,                                            // never existed or removed by TTL
}
pub enum FailureKind { JobError, BadPayload, Panicked, Internal, WorkerLost }
pub enum CancelReason { WorkerFailure }
```

**Worker ↔ broker**:

```rust
pub enum WorkerMsg {
    Ready { job: String, slots: u32 },                   // adds credits
    Complete { job_id: i64, attempt: u32, lease: u64, outcome: AttemptOutcome },   // R14
    Ping,
}
pub enum BrokerToWorker {
    Assign { job_id: i64, job: String, attempt: u32, lease: u64, payload: serde_json::Value },  // R14
    Ack { job_id: i64, attempt: u32, lease: u64 },       // R23; Complete committed (or fenced)
    Pong,
}
pub enum AttemptOutcome {
    Ok { result: serde_json::Value },
    Err { error: serde_json::Value, retryable: bool },
    BadPayload { message: String },
    Panicked,
    Internal { message: String },
}
```

All enums: `#[serde(tag = "type", rename_all = "snake_case")]`; `#[non_exhaustive]` on enums that may
grow. `ProtoError` (thiserror): `Io`, `MessageTooLarge { size, max }`, `Truncated`, `Json`.

### Storage

**Model** (`arquebus-repo/src/model.rs`): `type Millis = i64` (Unix ms from the broker clock; SQL never
calls `now()`); `JobId(pub i64)`; `JobStatus { Queued, Running, Succeeded, Failed, Canceled }`;
`NewJob { name, payload: String, run_at, created_at }`; `JobRecord { id, name, payload, status,
attempts: u32, run_at, session_id: Option<String>, result: Option<String>, error: Option<String>,
failure_kind: Option<FailureKind>, failure_message: Option<String>, cancel_reason:
Option<CancelReason>, created_at, finished_at: Option<Millis> }`; `ClaimedJob { id, name, payload,
attempt: u32, lease: u64, session_id: String }` (R14); `JobDefinition { name, kind: JobKind, policy: JobPolicy,
updated_at }`.

**Traits** (`repo.rs`), return-position `impl Future<Output = Result<T, RepoError>> + Send` (written
`F<T>` here):

```rust
pub trait Repo: Clone + Send + Sync + 'static {
    type Uow: UnitOfWork;
    fn begin(&self) -> F<Self::Uow>;
    fn migrate(&self) -> F<()>;
}
pub trait UnitOfWork: JobStore + DefinitionStore + Send {
    fn commit(self) -> F<()>;
    fn rollback(self) -> F<()>;
}
pub trait DefinitionStore {
    fn get_definition(&mut self, name: &str) -> F<Option<JobDefinition>>;
    fn upsert_definition(&mut self, def: &JobDefinition) -> F<()>;
}
pub trait JobStore {
    fn insert_job(&mut self, job: &NewJob) -> F<JobId>;
    fn get_job(&mut self, id: JobId) -> F<Option<JobRecord>>;
    fn claim(&mut self, name: &str, limit: u32, now: Millis, session_id: &str) -> F<Vec<ClaimedJob>>;
    // R14: claim increments `attempts` and `lease`. Fenced on (id, lease, session_id,
    // status = 'running'); return false when stale.
    fn mark_succeeded(&mut self, id: JobId, lease: u64, session_id: &str, result: &str, now: Millis) -> F<bool>;
    fn mark_failed(&mut self, id: JobId, lease: u64, session_id: &str, kind: FailureKind,
                   error: Option<&str>, message: Option<&str>, now: Millis) -> F<bool>;
    fn mark_canceled(&mut self, id: JobId, lease: u64, session_id: &str, reason: CancelReason, now: Millis) -> F<bool>;
    /// Back to queued at `run_at`, clears session; stores last error; `refund_attempt` decrements
    /// attempts (never the lease).
    fn requeue(&mut self, id: JobId, lease: u64, session_id: &str, run_at: Millis,
               last_error: Option<LastError<'_>>, refund_attempt: bool) -> F<bool>;
    fn running_for_session(&mut self, session_id: &str) -> F<Vec<ClaimedJob>>;
    fn all_running(&mut self) -> F<Vec<ClaimedJob>>;
    fn delete_finished_before(&mut self, before: Millis) -> F<u64>;
}
pub struct LastError<'a> { pub kind: FailureKind, pub error: Option<&'a str>, pub message: Option<&'a str> }
pub enum RepoError { Backend(Box<dyn std::error::Error + Send + Sync>), Corrupt(String) }  // thiserror
```

**Backends**: `SqliteDb::new(pool: Pool<Sqlite>)`, `begin()` = `pool.begin_with("BEGIN IMMEDIATE")`;
`PostgresDb::new(pool: Pool<Postgres>)`, `begin()` = `pool.begin()`. UoW structs hold
`Transaction<'static, DB>`; queries via `sqlx::query`/`query_as` on `&mut *self.tx` with private
`FromRow` row structs; enum ↔ text conversion in `rows.rs` (unknown text → `RepoError::Corrupt`).
`migrate()` = `sqlx::migrate!("./migrations").run(&self.pool)`. Crate docs state that arquebus needs a
**dedicated database** (its `_sqlx_migrations` table must not be shared).

`claim` SQL (Postgres): `UPDATE arquebus_jobs SET status='running', attempts=attempts+1,
session_id=$4 WHERE id IN (SELECT id FROM arquebus_jobs WHERE name=$1 AND status='queued' AND
run_at<=$3 ORDER BY run_at, id LIMIT $2 FOR UPDATE SKIP LOCKED) RETURNING id, name, payload, attempts,
session_id`. SQLite: same without `FOR UPDATE SKIP LOCKED` (needs SQLite ≥ 3.35).

**Schema** (`migrations/0001_init.sql` per backend):

| Column | Postgres | SQLite |
|---|---|---|
| `arquebus_job_definitions.name` | `TEXT PRIMARY KEY` | `TEXT PRIMARY KEY` |
| `kind` | `TEXT NOT NULL CHECK (kind IN ('io','cpu'))` | same |
| `max_concurrency`, `max_attempts` | `INTEGER NOT NULL` | `INTEGER NOT NULL` |
| `backoff_kind` | `TEXT NOT NULL CHECK (backoff_kind IN ('none','fixed','exponential'))` | same |
| `backoff_initial_ms`, `backoff_factor`, `backoff_max_ms` | `BIGINT NULL` | `INTEGER NULL` |
| `on_worker_failure` | `TEXT NOT NULL CHECK (on_worker_failure IN ('requeue','cancel'))` | same |
| `updated_at` | `BIGINT NOT NULL` | `INTEGER NOT NULL` |
| `arquebus_jobs.id` | `BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY` | `INTEGER PRIMARY KEY AUTOINCREMENT` |
| `name`, `payload` | `TEXT NOT NULL` | same |
| `status` | `TEXT NOT NULL CHECK (status IN ('queued','running','succeeded','failed','canceled'))` | same |
| `attempts` | `INTEGER NOT NULL DEFAULT 0` | same |
| `run_at`, `created_at` | `BIGINT NOT NULL` | `INTEGER NOT NULL` |
| `finished_at` | `BIGINT NULL` | `INTEGER NULL` |
| `session_id`, `result`, `error`, `failure_kind`, `failure_message`, `cancel_reason` | `TEXT NULL` | same |
| indexes | `(name, status, run_at)`, `(session_id)`, `(status, finished_at)` | same |

### Broker (`arquebus-broker`)

```rust
pub struct BrokerConfig {
    pub max_message_size: usize,     // 8 MiB, minimum 64 KiB (R24)
    pub dead_after: Duration,        // 15 s
    pub poll_interval: Duration,     // 1 s (dispatcher + liveness tick)
    pub result_ttl: Duration,        // 7 days, all final statuses (R2)
    pub cleanup_interval: Duration,  // 10 min (R2)
    pub run_migrations: bool,        // true
    pub hello_timeout: Duration,     // 10 s (R13)
    pub shutdown_grace: Duration,    // 10 s
    pub max_connections: usize,      // 1024 (R17)
    pub max_pending_waits_per_conn: usize,  // 1024 (R17)
    pub frame_read_timeout: Duration,       // 30 s (R17); also the per-frame write timeout (R26)
}
impl BrokerConfig { pub const MIN_MAX_MESSAGE_SIZE: usize = 64 * 1024; }   // R24
impl Default for BrokerConfig { .. }
pub async fn run<R: Repo>(repo: R, listener: TcpListener, config: BrokerConfig,
                          shutdown: impl Future<Output = ()> + Send) -> Result<(), BrokerError>;
#[non_exhaustive]
pub enum BrokerError { Repo(RepoError), Config(String) /* R24 */, Io(std::io::Error) }   // thiserror
```

- `clock.rs`: `now_ms()`.
- `service.rs` (unit-of-work layer, generic over `R`; each op = `begin → … → commit`, rollback on
  error; returns terminal `JobState`s for waiter notification):
  - `declare(jobs, live_declarations)`: R3 — reject if any job conflicts (kind or policy differs) with a
    declaration held by a live session in the registry; otherwise upsert all definitions.
  - `submit(name, payload)`: insert (unknown names accepted).
  - `claim(name, n, session)`.
  - `complete(job, lease, session, outcome)`: `Ok` → succeeded; `Err{retryable:true}` or `Panicked`
    with attempts left → `requeue(run_at = now + backoff.delay(attempt))`; otherwise `failed` with kind.
    Stale (fenced) → no-op. Always returns enough for the caller to send `Ack`.
  - `worker_failed(session)`: for each `running_for_session` job: `Cancel` → `mark_canceled`;
    `Requeue` → if `attempt < max_attempts`, `requeue(run_at = now + backoff.delay(attempt))` with
    `LastError{WorkerLost}`, else `mark_failed(WorkerLost)`. If the definition is missing, treat as
    `Requeue` with `RetryPolicy::default()` (i.e. fail as `WorkerLost`).
  - `resume(session, held)`: R4 — `requeue(refund_attempt = true, run_at = now)` for every
    running job of the session not in `held`.
  - `get(job_id)`, `recover_on_start()` (= `worker_failed` over `all_running`, grouped by session),
    `cleanup(now - result_ttl)`.
- `registry.rs` (`Arc<std::sync::Mutex<..>>`, never held across `.await`):
  sessions `session_id → { link: Option<mpsc::Sender<BrokerToWorker>>, credits: HashMap<String,u32>,
  declarations: Vec<JobDeclaration>, last_ping: Instant }`; waiters `job_id → Vec<Waiter{ sender,
  req_id }>`; dispatcher `Notify`. Session ids: `"{boot_ms}-{counter}"`. On worker TCP disconnect:
  `link = None`, credits cleared; the session stays until `dead_after` without ping.
- `dispatcher.rs`: single task; on `Notify` or tick, for sessions with a live link and credits, claim
  and send `Assign`, decrementing credits; round-robin across sessions.
- `liveness.rs`: on tick, sessions with `now - last_ping > dead_after` are removed (their link closed if
  any) and `service.worker_failed` runs; notify waiters, wake dispatcher.
- `cleanup.rs`: every `cleanup_interval`, `service.cleanup`.
- `conn.rs`: read `Hello` (protocol must be 1, else `Rejected`).
  - **Client**: loop over `ClientMsg`. `Submit` → `Submitted`, then by `wait`: `NoWait` → nothing
    more; `Timeout{ms}` → register a waiter, reply `Result` on final state or `Pending` when the
    timeout fires (waiter removed); `Forever` → register a waiter, reply `Result` on final state, no
    timer. `GetResult` → read the state first; `NoWait` or an already-final job: reply `Result` with
    the current `JobState` immediately (never subject to `max_pending_waits_per_conn`); otherwise
    check the cap and wait exactly as for `Submit`. `Submit` checks the cap before storing. A `Forever` wait ends without a reply only when
    the connection closes or the broker shuts down. On disconnect remove the connection's waiters; jobs
    continue.
  - **Worker**: first, if `2 × heartbeat_interval_ms > dead_after`, reply `Rejected` (R5) and close.
    Then, if `resume` names a live session whose declarations equal the new ones, reattach the
    link, run `service.resume`, reply `Welcome{resumed:true}`; otherwise create a new session (after the
    conflict check, `Rejected` on conflict) and reply `Welcome{resumed:false}`. Every received frame
    updates `last_ping`; `Ping` → `Pong`; `Ready` adds credits only if this connection's link is still
    the session's current link; `Complete` → `service.complete` → `Ack` (also for fenced/stale
    completions, so the worker can forget them).
  - **Writes** (R26): after the handshake reply, each connection writes through its own writer task,
    fed by a bounded queue of serialized frames (`Pong`, `Ack`, client replies); a worker
    connection's writer also reads the session link (`Assign`s). Every frame write is bounded by
    `frame_read_timeout`. The writer stopping (write error or timeout, link closed) closes the
    connection; the connection closing stops the writer and takes back the link, whose remaining
    `Assign`s are re-queued with refund (R9).
- `broker.rs`: `run` = optional `migrate`, `recover_on_start`, spawn dispatcher/liveness/cleanup, accept
  loop vs shutdown; shutdown: stop accepting, signal tasks via `watch`, wait `shutdown_grace`, abort rest.

### Worker (`arquebus-worker`)

**State and handlers** (`handler.rs`):

```rust
pub struct State<S>(pub Arc<S>);           // impl Deref<Target = S>
pub struct Payload<T>(pub T);
pub struct Json<T>(pub T);

pub trait IoHandler<S, T>: Clone + Send + Sync + 'static { .. }
impl<F, Fut, S, Req, Res, E> IoHandler<S, (Req, Res, E)> for F where
    F: Fn(State<S>, Payload<Req>) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Json<Res>, E>> + Send + 'static,
    S: Send + Sync + 'static, Req: DeserializeOwned + Send + 'static,
    Res: Serialize + Send + 'static, E: Serialize + Send + 'static;

pub trait CpuHandler<S, T>: Clone + Send + Sync + 'static { .. }
impl<F, S, Req, Res, E> CpuHandler<S, (Req, Res, E)> for F where
    F: Fn(State<S>, Payload<Req>) -> Result<Json<Res>, E> + Clone + Send + Sync + 'static, /* same bounds */;
```

Erased into private `ErasedJob<S>` producing `LocalOutcome` (mirrors `AttemptOutcome`). Payload parse
failure → `BadPayload`. Optional typed predicate `Fn(&E) -> bool + Send + Sync` sets `retryable`
(default `true`).

**Execution** (`exec.rs`): per job a `Semaphore(max_concurrency)`. IO: `tokio::spawn`, keep the
`AbortHandle` in an in-flight table keyed by `(job_id, attempt)`; panic via `JoinError::is_panic()`.
CPU (`cpu.rs`): acquire the job's permit, then `tokio::task::spawn_blocking` running parse + call +
serialize; panic via `JoinError::is_panic()`; the permit is released only when the blocking closure
returns. At `run`, if the sum of CPU `max_concurrency` exceeds 512 (tokio's default
`max_blocking_threads`), log `warn`; crate docs explain configuring
`tokio::runtime::Builder::max_blocking_threads`.

**Options** (`options.rs`):
`JobOptions::new(max_concurrency: NonZeroU32, on_worker_failure: OnWorkerFailure).retry(RetryPolicy)`
— both required fields are constructor arguments, so they cannot be omitted; `retry` defaults to
`RetryPolicy::default()`.

**Worker** (`worker.rs`):

```rust
pub struct Worker<S> { .. }
impl<S: Send + Sync + 'static> Worker<S> {
    pub fn new(state: impl Into<Arc<S>>) -> Self;
    pub fn io_job<H, T>(self, name: impl Into<String>, handler: H, options: JobOptions) -> Result<Self, WorkerError>
        where H: IoHandler<S, T>, T: 'static;
    pub fn cpu_job<H, T>(self, name: impl Into<String>, handler: H, options: JobOptions) -> Result<Self, WorkerError>
        where H: CpuHandler<S, T>, T: 'static;
    pub fn io_job_with_retry_if<..>(..) -> Result<Self, WorkerError>;
    pub fn cpu_job_with_retry_if<..>(..) -> Result<Self, WorkerError>;
    pub async fn run(self, addr: impl ToSocketAddrs, config: WorkerConfig,
                     shutdown: impl Future<Output = ()> + Send) -> Result<(), WorkerError>;
}
pub struct WorkerConfig {
    pub name: Option<String>,
    pub heartbeat_interval: Duration,     // 5 s
    pub reconnect: ReconnectPolicy,       // exponential: initial 500 ms, max 30 s
    pub handshake_timeout: Duration,      // 10 s (R25)
    pub shutdown_grace: Duration,         // 30 s
}
// R22: no max_message_size; 8 MiB for the handshake, then the broker's value from `Welcome`.
pub enum WorkerError { DuplicateJob(String), Rejected(String), Io(std::io::Error),
    Proto(ProtoError), ThreadSpawn(std::io::Error), UnsupportedRuntime /* R6 */ }
```

`run` first checks `tokio::runtime::Handle::current().runtime_flavor() == RuntimeFlavor::MultiThread`
and returns `WorkerError::UnsupportedRuntime` otherwise (R6), then resolves `addr` to a `SocketAddr`, then starts the
link thread.

**Link thread** (`link.rs`): a dedicated `std::thread` named `arquebus-worker-link` running its own
`tokio` current-thread runtime. It owns the TCP connection (reader, writer), the heartbeat timer and
the `Pong` watchdog, so blocking handlers on the main runtime cannot delay pings or pong handling. It
talks to the main runtime over `tokio::sync::mpsc` channels: `LinkEvent::{Assign, Ack, Connected{
resumed }, Fenced}` → main; `LinkCommand::{Ready, Complete, Shutdown}` → link. Behaviour:
- Connect with reconnect backoff. Send `Hello` with `heartbeat_interval_ms` and `resume = Some(Resume{session_id, held})` when it
  has a session; `held` comes from the main side's in-flight table plus unacknowledged completions.
- `Rejected` at `Hello` (heartbeat too slow, conflicting declaration, protocol) is not retried: `run`
  returns `WorkerError::Rejected(reason)` after shutting down local work.
- After `Welcome`, send `Ping` every `heartbeat_interval`; record `last_pong`. On `Welcome{resumed:
  false}` with a previous session, emit `Fenced`.
- **Self-fence**: if `now - last_pong > dead_after` (from `Welcome`), whether connected or not, drop the
  session id and emit `Fenced`, then reconnect as a new session. On `Fenced` the main side aborts all IO
  attempts (`AbortHandle::abort`), marks running CPU attempts as discard-on-finish, drops unacknowledged
  completions, and re-grants full credits on the next `Connected`.
- `Complete` messages are kept until `Ack` and resent after a resume.
- On `Connected`, the main side sends `Ready{job, free_permits}` per job.

**Main loop** (`worker.rs`/`exec.rs`): on `Assign` start the attempt; on finish send `Complete` (unless
discarded) and `Ready{job, 1}` after the permit is released. Shutdown: stop sending `Ready`, wait up to
`shutdown_grace` for in-flight attempts, then `LinkCommand::Shutdown` and join the link thread (via
`spawn_blocking` on the `JoinHandle`). Unfinished jobs are handled by the broker when the session times
out.

Crate docs (worker): `Requeue` = at-least-once, handlers must be idempotent; `Cancel` = at-most-once;
IO handlers should not block (use `cpu_job`); multi-thread runtime required; `max_blocking_threads`
note; unencrypted, unauthenticated, bind to a trusted network.

### Error handling

No panics in library code. Malformed frames or protocol violations close that connection only. A repo
error inside a service op rolls back its unit of work, is logged, and becomes `ClientReply::Error` for
client requests (for worker completions, no `Ack` is sent, so the worker resends after reconnect).
Migration or listener failure returns from `run`. Payloads are never logged.

## Packages to install (approved)

| Crate | Version | Features | Why |
|-------|---------|----------|-----|
| `serde` | `1.0` | `derive` | Wire messages; user `Req`/`Res`/`E`. |
| `serde_json` | `1.0.157` | default | JSON frames; erased payload/result; JSON text in DB. |
| `tracing` | `0.1.44` | default | Library logs. |
| `thiserror` | `2.0.21` | default | Error derives. |

**Approved change to `sqlx`:** workspace entry becomes
`sqlx = { version = "0.9", default-features = false, features = ["runtime-tokio", "macros", "migrate"] }`;
`arquebus-sqlite` adds `features = ["sqlite"]`; `arquebus-postgres` adds
`features = ["postgres", "tls-rustls-ring-webpki"]`. `any` removed. No `sqlx-toml`.

Not used: `fastrand` (not approved), `async-trait`, `uuid`, `futures`, `tokio-util`, `rayon`. `dotenvy`
and `clap` stay unused.

## Tasks

Rules for every task: public items documented; no `unwrap`/`expect`/`panic!`/`unsafe`; static SQL only;
names exactly as in Design (T1 writes all `pub use` lines against them); `cargo fmt --all`. Manifests
inherit `[package]` fields like `crates/arquebus/Cargo.toml`, set `[lints] workspace = true`, and use
`{ path = "../arquebus-x", version = "0.1.0" }` for inter-crate deps.

### Wave 1

- **T1 — Workspace scaffolding**
  - Files: `/Cargo.toml`; `crates/arquebus-{proto,repo,sqlite,postgres,broker,worker}/Cargo.toml`;
    `crates/arquebus-{proto,repo,sqlite,postgres,broker,worker}/src/lib.rs`; `crates/arquebus/Cargo.toml`;
    `crates/arquebus/src/lib.rs`.
  - Steps: add the four approved packages and the narrowed `sqlx` to `[workspace.dependencies]`; write
    manifests per the crate table; each `lib.rs` has crate docs (unencrypted/unauthenticated warning on
    proto/broker/worker; dedicated-database note on backends; delivery-guarantee and runtime notes on
    worker), `mod` lines for the files in T2–T9, and the `pub use` lines; `arquebus` gets optional deps,
    `[features] default = ["broker", "worker"]`, `broker`, `worker`, `sqlite`, `postgres`, and
    `#[cfg(feature = "x")] pub use arquebus_x as x;`.
  - Done when: all manifests and `lib.rs` files exist with module lists matching T2–T9.

### Wave 2 (parallel, after T1)

- **T2 — Protocol crate**
  - Files: `crates/arquebus-proto/src/{frame,message,policy,error}.rs`
  - Steps: framing with pre-allocation size check and EOF/`Truncated` distinction; every message type
    in Design; policy types with `Backoff::delay` (saturating, clamped, no jitter) and
    `RetryPolicy::default()`; `ProtoError`.
  - Done when: `cargo check -p arquebus-proto` passes.
- **T3 — Worker handlers and CPU gating**
  - Files: `crates/arquebus-worker/src/{handler,cpu}.rs`
  - Steps: `State` (+`Deref`), `Payload`, `Json`; `IoHandler`/`CpuHandler` blanket impls; private
    `ErasedJob<S>`, `LocalOutcome`, `erase_io`/`erase_cpu` with optional retry predicate (no proto
    dependency); `cpu.rs`: run an erased CPU job under a per-job `Semaphore` permit via `spawn_blocking`,
    permit held until the closure returns, panic captured.
  - Done when: an async fn and a sync fn of the confirmed shapes satisfy `IoHandler`/`CpuHandler` and
    erase to `ErasedJob<S>`.

### Wave 3 (parallel, after T2; T5 also after T3)

- **T4 — Repo crate**
  - Files: `crates/arquebus-repo/src/{model,repo,error}.rs`
  - Steps: domain types, traits, `LastError`, `RepoError` exactly as Design; document each method's
    state transition and fencing.
  - Done when: `cargo check -p arquebus-repo` passes.
- **T5 — Worker runtime**
  - Files: `crates/arquebus-worker/src/{options,worker,exec,link,config,error}.rs`
  - Steps: `JobOptions` (required fields in constructor); `Worker` builder with duplicate check;
    `WorkerConfig` + `Default`; `WorkerError`; runtime-flavor check (R6); blocking-thread sum warning;
    `exec.rs` in-flight table, IO spawn with `AbortHandle`, CPU via T3, discard-on-finish, credits;
    `link.rs` dedicated thread + current-thread runtime, reconnect backoff, Hello (incl. `heartbeat_interval_ms`) and resume with held jobs (R4),
    `Rejected` → `WorkerError::Rejected` without retry, Ping/Pong watchdog, self-fence, Complete-until-Ack; graceful shutdown (30 s) and
    link-thread join; map `LocalOutcome` → `AttemptOutcome`.
  - Done when: `cargo check -p arquebus-worker` and clippy pass.

### Wave 4 (parallel, after T4)

- **T6 — SQLite backend**
  - Files: `crates/arquebus-sqlite/src/{db,uow,rows}.rs`, `crates/arquebus-sqlite/migrations/0001_init.sql`
  - Steps: `SqliteDb::new(pool)`; `Repo` impl (`begin_with("BEGIN IMMEDIATE")`, `migrate`); `SqliteUow`
    implementing all store traits with fencing; schema per Design.
  - Done when: `cargo check -p arquebus-sqlite` passes.
- **T7 — Postgres backend**
  - Files: `crates/arquebus-postgres/src/{db,uow,rows}.rs`, `crates/arquebus-postgres/migrations/0001_init.sql`
  - Steps: as T6 for Postgres (`pool.begin()`, `FOR UPDATE SKIP LOCKED`, `$n` binds, `BIGINT`).
  - Done when: `cargo check -p arquebus-postgres` passes.
- **T8 — Broker core**
  - Files: `crates/arquebus-broker/src/{service,registry,clock,config,error}.rs`
  - Steps: `BrokerConfig` + `Default`; `BrokerError`; `now_ms`; `Registry` (sessions with optional link,
    credits, declarations, `last_ping`; waiters; `Notify`); service operations exactly as Design,
    including conflict rule against live sessions (R3), resume refund (R4), worker-failure accounting,
    restart recovery and TTL cleanup for all final statuses (R2).
  - Done when: these modules compile.

### Wave 5 (after T8)

- **T9 — Broker runtime**
  - Files: `crates/arquebus-broker/src/{broker,conn,dispatcher,liveness,cleanup}.rs`
  - Steps: `run` (migrate if configured, recover, spawn dispatcher/liveness/cleanup, accept loop,
    graceful shutdown); `Hello` handling incl. heartbeat check (R5), resume and conflict rejection; client loop with `Wait`
    modes (`NoWait`, `Timeout` → `Pending`, `Forever`); worker loop with `Pong`, credits, `Complete` → `Ack`; dispatcher; liveness (ping timeout
    only; disconnect just detaches the link); cleanup; waiter notification after commit.
  - Done when: `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets -- -D
    warnings`, `cargo fmt --all -- --check` pass.

## Acceptance criteria

1. Crates `arquebus-proto`, `-repo`, `-sqlite`, `-postgres`, `-broker`, `-worker` exist with workspace
   lints; `arquebus` exposes them behind features, `broker` and `worker` on by default.
2. Only the approved packages are added; sqlx is narrowed exactly as stated (Postgres keeps
   `tls-rustls-ring-webpki`); no `fastrand`, no encryption crates, no `sqlx-toml`.
3. `cargo check`, `cargo clippy -D warnings`, `cargo fmt --check` pass for the workspace.
4. `arquebus-repo` has no sqlx dependency; `SqliteDb`/`PostgresDb` hold `Pool<Sqlite>`/`Pool<Postgres>`,
   expose only `new(pool)`, implement `Repo`; each service op runs in exactly one transaction.
5. `arquebus_broker::run(repo, listener, config, shutdown)` is generic over `R: Repo`; it runs embedded
   migrations on start when `run_migrations` is true (default).
6. Both backends ship equivalent `arquebus_`-prefixed schemas; docs require a dedicated database.
7. One port; `Hello` declares the role; protocol version checked; frames capped at 8 MiB.
8. Unknown job names are queued; ids are DB `i64`; `Submit`/`GetResult` take `Wait::{NoWait, Timeout, Forever}`; `Timeout` ends
   in `Result` or `Pending`, `Forever` in `Result` (or connection/broker end); client disconnect never
   affects the job; jobs in any final status are deleted 7 days (default `result_ttl`) after finishing.
9. Workers declare name, kind, required `max_concurrency`, retry policy (default 1 attempt, no jitter)
   and required `on_worker_failure`; a later worker whose declaration conflicts with a
   currently connected worker's is rejected; a worker with `2 × ping interval > dead_after` is rejected
   with a clear reason; `Worker::run` on a non-multi-thread runtime returns `UnsupportedRuntime`.
10. Credit-based pull: a worker never receives more concurrent jobs of a name than its
    `max_concurrency`. IO jobs run as tokio tasks; CPU jobs via `spawn_blocking` under a per-job
    semaphore; both receive `State<S>` over `Arc<S>`; panics are caught and retried like errors; parse
    failures are never retried.
11. Liveness: worker pings every 5 s (default) from a dedicated link thread; broker answers `Pong`;
    broker declares a worker dead only after `dead_after` (15 s default) without pings; a reconnect
    within that window resumes the session and keeps its jobs (jobs it does not hold are re-queued at once with the attempt refunded); on death each job
    is re-queued (counting an attempt, backoff delay; exhausted → `Failed{WorkerLost}`) or canceled per
    `on_worker_failure`.
12. Fencing: completions from dead sessions or stale attempts are ignored (and acknowledged); a worker
    with no `Pong` for `dead_after` self-fences (aborts IO, discards CPU results).
13. Broker restart treats leftover `running` jobs as worker failure.
14. Worker auto-reconnects with backoff; shutdown waits up to 30 s for running jobs.
15. No `unwrap`/`expect`/`panic!`/`unsafe`; all public items documented; no payloads logged; docs cover
    trusted-network binding, dedicated database, idempotency (`Requeue` at-least-once, `Cancel`
    at-most-once), non-blocking IO handlers, multi-thread runtime and `max_blocking_threads`.

## Out of scope

- **Future work:** authentication (planned), encryption of the arquebus protocol. Session ids are
  guessable and resume is unauthenticated until auth exists.
- Per-job timeouts (by decision); a hung worker that keeps pinging keeps its jobs.
- The client library (next feature); this feature only defines and serves the client messages.
- Macros/attribute registration; extractors beyond `(State, Payload)`.
- Priorities, scheduled submission, client cancellation, dedup keys, multiple queues.
- Multiple brokers per database; cluster-wide concurrency caps.
- Binaries, `.env`/CLI config loading.
- Tests (QE phase).
