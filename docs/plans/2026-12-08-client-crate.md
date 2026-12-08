# Client crate (`arquebus-client`): trigger jobs, wait for results, or fire and forget

> Status: **revision 2, approved for implementation.** All open questions from revision 1 (Q1–Q10)
> are answered; see "Decisions". No packages to install.

## Goal

An application can depend on a new library crate, `arquebus-client` (re-exported by `arquebus`), and
with it:

1. **Connect** to a broker over TCP, presenting the shared `AuthToken` when one is configured.
2. **Trigger and forget:** submit a job by name with a serializable payload. The call returns once
   the broker has stored the job (`Submitted`), giving the job id. Nothing else is awaited.
3. **Trigger and wait:** submit a job and wait for its final state, forever or up to a timeout,
   getting the handler's result deserialized into a caller-chosen type, or an error describing the
   failure, cancellation, or timeout.
4. **Wait later:** wait for the result of a job submitted earlier, by its id.

Many tasks can share one `Client` (it is `Clone + Send + Sync`) and issue requests concurrently over
one connection.

## Decisions

| # | Question | Decision |
|---|----------|----------|
| D1 | API shape | One `Client` with typed `submit` (forget), `submit_and_wait` (wait) and `wait_result` (wait later), generic over `P: Serialize` and `R: DeserializeOwned`. |
| D2 | How job failures surface | Inside `ClientError` (`JobFailed`, `JobCanceled`, `JobNotFound`, `Timeout`) next to transport errors, plus `ClientError::job_id()`. |
| D3 | Extra calls | Include `wait_result(job_id, wait)`. No `status()`. A "list jobs" call for monitoring is a later feature. |
| D4 | Client max frame size | The broker advertises `max_message_size` in `ClientWelcome` (optional field, protocol stays v1); the client adopts it, falling back to 8 MiB when absent. |
| D5 | Connection loss | Lazy reconnect on the next call, one attempt under `handshake_timeout`. In-flight calls fail with `ConnectionLost { job_id }`. Submits are never retried automatically. |
| D6 | Dead connections (no client heartbeat) | No extra timeouts or keepalive. Documented: use `Wait::Timeout` or `tokio::time::timeout`. |
| D7 | Abandoned waits | Documented: the broker keeps the wait until it ends or the connection closes, counting against `max_pending_waits_per_conn`. No cancel-wait message. |
| D8 | Facade | `arquebus` gets a `client` feature, on by default, re-exporting `arquebus_client as client`. |
| D9 | "Fire and forget" | `submit` waits for the broker's `Submitted` and returns the `JobId`. |
| D10 | Blocking API | None; tokio only. |

## Context

From `docs/features/0001-broker-worker-repo.md` and `0002-auth-token.md`, confirmed in code:

- **There is no client crate.** Both feature docs list this as a follow-up. Clients today must speak
  the protocol by hand.
- **Protocol** (`crates/arquebus-proto/src/message.rs`): a client sends
  `Hello { protocol: 1, token: Option<AuthToken>, role: Role::Client }` and gets
  `HelloReply::ClientWelcome {}` (no fields, `message.rs` ~line 104), `Rejected { reason }` (e.g.
  wrong protocol version) or `Unauthorized {}`. Then:
  - `ClientMsg::Submit { req_id, job, payload: serde_json::Value, wait: Wait }`
  - `ClientMsg::GetResult { req_id, job_id: i64, wait: Wait }`
  - `Wait::{NoWait, Timeout { ms }, Forever}`, with `Wait::timeout(Duration)` saturating.
  - Replies: `ClientReply::{Submitted { req_id, job_id }, Result { req_id, job_id, state: JobState },
    Pending { req_id, job_id }, Error { req_id, message }}`.
  - `JobState::{Queued, Running { attempt }, Succeeded { result, attempts }, Failed { kind:
    FailureKind, error, message, attempts }, Canceled { reason: CancelReason, attempts }, NotFound}`.
  - All these enums are `#[non_exhaustive]` (except `Wait`, `FailureKind`, `CancelReason`).
- **Broker client handling** (`crates/arquebus-broker/src/conn.rs:509-850`):
  - Requests are handled in order; waits run concurrently in a `JoinSet`, so **replies to different
    requests can arrive out of order** and must be matched by `req_id`.
  - `Submit`: if `wait != NoWait` and the connection already has `max_pending_waits_per_conn`
    (default 1024) waits, the broker replies `Error` and **does not store the job**. An oversized
    payload also gets `Error` without storing (`oversized`, `conn.rs:~760`). A storage failure gets
    `Error { message: STORAGE_ERROR }`. Otherwise `Submitted` is always sent first, then (for
    `Timeout`/`Forever`) `Result` or `Pending`, or `Error` if reading the state fails.
  - `GetResult`: final state or `NoWait` replies at once (`Result`, possibly `NotFound`); otherwise
    a wait is registered (subject to the same cap).
  - When a client connection closes, its waits are aborted; **the jobs continue** (`conn.rs:582`).
  - There is **no cancel-wait message**: a wait only ends with a final state, its timeout, or the
    connection closing. A caller that abandons a `Forever` wait keeps one broker wait slot busy
    until the connection closes.
  - The broker **never pings clients** and does not time out idle client connections. Only partial
  frames are timed (`frame_read_timeout`, 30 s).
  - The broker frames to the client with `BrokerConfig::max_message_size` (default 8 MiB, min
    64 KiB). `ClientWelcome` does not advertise it, unlike the worker `Welcome`.
- **Worker reference** (`crates/arquebus-worker/src/link.rs:740-800`): `exchange_hello` does the
  handshake on the raw `TcpStream` with an 8 MiB limit, then splits with the broker's advertised
  max. `WorkerConfig` (`config.rs`) has `auth_token: Option<AuthToken>` and
  `handshake_timeout` (10 s). `WorkerError` (`error.rs`) has `Rejected(String)`, `Unauthorized`,
  `Io`, `Proto`. The client should mirror these names.
- **Framing** (`crates/arquebus-proto/src/frame.rs`): `split(stream, max)` gives a cancel-safe
  `FrameReader::recv_json` and a `FrameWriter::send_json` (which is **not** cancel-safe mid-write,
  so writes go through one writer task).
- **Facade** (`crates/arquebus/Cargo.toml`, `src/lib.rs`): features `broker`, `worker` (default),
  `sqlite`, `postgres`; its Security docs say "clients send it in their `Hello` too".
- Workspace `members = ["crates/*"]`, so a new crate directory needs no root `Cargo.toml` edit.
- Docs/code mismatch: `docs/OVERVIEW.md` still says the `arquebus` crate is empty and no features
  exist (it has not been compacted since 0001/0002). The feature docs are accurate.

## Design

### Crate placement

New crate **`crates/arquebus-client`** (`arquebus-client`). Submitting and awaiting jobs is its own
responsibility (the broker and worker crates are the other two peers of the protocol), and it must
not pull in sqlx, the broker or the worker. It depends only on `arquebus-proto` plus workspace deps
`tokio`, `serde`, `serde_json`, `tracing`, `thiserror`. The `arquebus` facade re-exports it as
`arquebus::client` behind a `client` feature, on by default (D8).

### Public API (D1, D3, D9)

```rust
// crates/arquebus-client/src/lib.rs
pub use arquebus_proto::{AuthToken, CancelReason, FailureKind, GenerateAuthTokenError, InvalidAuthToken};
pub use client::Client;
pub use config::ClientConfig;
pub use error::ClientError;
pub use job::{JobId, Wait};   // client-side types, see below

/// Cheap to clone; all clones share one connection.
#[derive(Clone, Debug)]
pub struct Client { inner: Arc<Inner> }

impl Client {
    /// Resolves `addr`, connects, sends `Hello` (with `config.auth_token`), waits for
    /// `ClientWelcome`, all within `config.handshake_timeout`.
    pub async fn connect(addr: impl ToSocketAddrs, config: ClientConfig) -> Result<Self, ClientError>;

    /// Trigger and forget: stores the job and returns its id once the broker replied `Submitted`.
    pub async fn submit<P: Serialize + ?Sized>(&self, job: &str, payload: &P) -> Result<JobId, ClientError>;

    /// Trigger and wait: one `Submit` with `wait`, then decodes the final state.
    pub async fn submit_and_wait<P, R>(&self, job: &str, payload: &P, wait: Wait) -> Result<R, ClientError>
    where P: Serialize + ?Sized, R: DeserializeOwned;

    /// Wait later: `GetResult { wait }` for an earlier job.
    pub async fn wait_result<R: DeserializeOwned>(&self, job_id: JobId, wait: Wait) -> Result<R, ClientError>;
}
```

- `JobId(pub i64)`: client-side newtype (`Debug, Clone, Copy, PartialEq, Eq, Hash, Display`,
  serde transparent). The client does not depend on `arquebus-repo`.
- `Wait` (client-side): `enum Wait { Forever, Timeout(Duration) }`, mapped to the proto `Wait`
  with `proto::Wait::timeout(d)` / `proto::Wait::Forever`. (`NoWait` is not offered for waiting
  calls; fire-and-forget is `submit`.)
- `R = serde_json::Value` gives untyped results.
- Payload is serialized with `serde_json::to_value` before sending; failure is
  `ClientError::Encode`.

### Result and error semantics (D2)

`submit_and_wait` / `wait_result` map the final reply:

| Reply | Return |
|---|---|
| `Result { state: Succeeded { result, .. } }` | `Ok(serde_json::from_value::<R>(result))`; decode failure → `ClientError::Decode { job_id, source }` |
| `Result { state: Failed { kind, error, message, attempts } }` | `Err(ClientError::JobFailed { job_id, kind, error, message, attempts })` |
| `Result { state: Canceled { reason, attempts } }` | `Err(ClientError::JobCanceled { job_id, reason, attempts })` |
| `Result { state: NotFound }` | `Err(ClientError::JobNotFound { job_id })` |
| `Result { state: Queued / Running }` (cannot happen for waiting calls; defensive) or unknown future variant | `Err(ClientError::UnexpectedReply)` |
| `Pending { job_id }` | `Err(ClientError::Timeout { job_id })`; the job continues and can be waited on again with `wait_result` |
| `Error { message }` | `Err(ClientError::Broker { job_id: Option<JobId>, message })`; `job_id` is `Some` when `Submitted` was already received (the job exists) and `None` when it was refused before storing |

`ClientError` (`#[non_exhaustive]`, `thiserror`), never containing the token, payloads or results
in its `Display`:

- `Rejected(String)`, `Unauthorized` — handshake outcomes (as in `WorkerError`).
- `Io(std::io::Error)`, `Proto(ProtoError)` — connect/handshake/framing failures.
- `HandshakeTimeout`.
- `ConnectionLost { job_id: Option<JobId> }` — the connection dropped while a request was in flight.
  `job_id` is `Some` if `Submitted` was received; `None` means **the submission may or may not have
  been stored** (documented; never retried automatically).
- `Encode(serde_json::Error)`, `Decode { job_id, source: serde_json::Error }`.
- `JobFailed { .. }`, `JobCanceled { .. }`, `JobNotFound { job_id }`, `Timeout { job_id }`,
  `Broker { job_id, message }`, `UnexpectedReply`.
- `MessageTooLarge` is surfaced through `Proto(ProtoError::MessageTooLarge)` when the outgoing
  `Submit` exceeds the frame limit (nothing is sent).
- Helper `ClientError::job_id(&self) -> Option<JobId>`.

### Configuration (`config.rs`)

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientConfig {
    pub auth_token: Option<AuthToken>,     // default None; sent in every Hello (incl. reconnects)
    pub handshake_timeout: Duration,       // default 10 s: resolve + TCP connect + Hello/reply
}
```
No `max_message_size` field (D4) and no request timeout (D6).

### Connection internals (`conn.rs`)

One `Connection` per live TCP connection, owned by `Inner` behind a `tokio::sync::Mutex<Option<Arc<Connection>>>`
(the mutex is held only to read/replace the slot, never across a request).

- **Handshake** (mirrors the worker's `exchange_hello`): `TcpStream::connect`, `set_nodelay(true)`,
  write the `Hello` frame by hand under an 8 MiB handshake limit, read the reply. `ClientWelcome`
  → split with the broker's advertised `max_message_size` (8 MiB if absent, D4); `Rejected { reason }` → `ClientError::Rejected`;
  `Unauthorized {}` → `ClientError::Unauthorized`; anything else → `UnexpectedReply`. The whole
  handshake runs under `tokio::time::timeout(handshake_timeout)` → `HandshakeTimeout`.
- **Writer task**: owns `FrameWriter`; receives already-serialized frames (`Vec<u8>`) on a bounded
  `mpsc` channel (capacity 1024) and writes them in order. Requests serialize and size-check their
  frame before enqueueing, so a dropped caller never leaves a half-written frame. Any write error
  marks the connection dead.
- **Reader task**: owns `FrameReader`, loops `recv_json::<ClientReply>()`, and routes each reply by
  `req_id` to the pending map. A reply for an unknown `req_id` (caller gave up) is dropped with a
  `debug` log (no body logged). EOF or error marks the connection dead and completes every pending
  request with `ConnectionLost { job_id }`.
- **Pending map**: `std::sync::Mutex<HashMap<u64, Pending>>`, where `Pending` holds a
  `oneshot::Sender<Outcome>`, the request kind (`SubmitNoWait`, `SubmitWait`, `GetResult`) and the
  `job_id` learned from `Submitted` (for `SubmitWait`, `Submitted` updates the entry and is not
  terminal; for `SubmitNoWait` it is terminal). Terminal replies remove the entry.
- **`req_id`**: `AtomicU64` per `Client`, starting at 1, `fetch_add(1, Relaxed)`.
- **Cancellation**: each request holds a guard that removes its pending entry on drop, so dropping a
  `submit_and_wait` future is safe on the client. The broker's wait keeps running until it ends or
  the connection closes (no cancel message exists; D7, documented).
- **Shutdown**: when the last `Client` clone is dropped, the writer channel closes, the writer task
  ends, the TCP connection closes, and the reader task ends. Jobs continue on the broker.
- **Runtime**: works on any tokio runtime (current-thread or multi-thread); `connect` must be called
  inside one. Tasks are spawned with `tokio::spawn`.
- **Reconnect (D5)**: on the next request after the connection is dead, the client reconnects once
  (full handshake under `handshake_timeout`); if that fails the request returns the error. Requests
  in flight when the connection died fail with `ConnectionLost` and are **never** resubmitted.
- **Logging**: `tracing` at `debug` for connect/disconnect (peer address only). Never log payloads,
  results, error values, or the token.

### Protocol and broker change (D4)

- `crates/arquebus-proto/src/message.rs`: `HelloReply::ClientWelcome {}` becomes
  `ClientWelcome { #[serde(default, skip_serializing_if = "Option::is_none")] max_message_size: Option<u32> }`.
  Old brokers (no field) still decode; `PROTOCOL_VERSION` stays 1. Doc: the client adopts it for
  both directions; `None` means "use 8 MiB".
- `crates/arquebus-broker/src/conn.rs` (`run_client`, ~line 529): send
  `ClientWelcome { max_message_size: Some(u32::try_from(max_message_size).unwrap_or(u32::MAX)) }`
  (same conversion the worker `Welcome` already uses).

### Storage / migrations

None. No Postgres or SQLite changes.

## Packages to install

None. The new crate uses only existing `[workspace.dependencies]` entries: `tokio`, `serde`,
`serde_json`, `tracing`, `thiserror`, plus the path dependency `arquebus-proto`.

## Open questions

None. Revision 1's Q1–Q10 are answered as D1–D10.

## Tasks

### Wave 1 (parallel)

- **T1 — Protocol and broker: advertise `max_message_size` to clients** (D4)
  - Files: `crates/arquebus-proto/src/message.rs`, `crates/arquebus-broker/src/conn.rs`
  - Steps:
    1. Change `HelloReply::ClientWelcome {}` to
       `ClientWelcome { max_message_size: Option<u32> }` with
       `#[serde(default, skip_serializing_if = "Option::is_none")]` and a doc comment (client adopts
       it for both directions; `None` from older brokers means 8 MiB).
    2. In `conn.rs::run_client`, send `Some(u32::try_from(ctx.config.max_message_size).unwrap_or(u32::MAX))`.
       Update the `conn.rs` module docs if they mention `ClientWelcome`.
  - Done when: `cargo check --workspace --all-targets` and clippy pass; a `ClientWelcome` JSON
    without the field still deserializes (`{"type":"client_welcome"}`).

- **T2 — Crate skeleton, config, errors, types**
  - Files: `crates/arquebus-client/Cargo.toml`, `crates/arquebus-client/LICENSE-MIT`,
    `crates/arquebus-client/LICENSE-APACHE` (copies of `crates/arquebus/`'s),
    `crates/arquebus-client/src/lib.rs`, `crates/arquebus-client/src/config.rs`,
    `crates/arquebus-client/src/error.rs`, `crates/arquebus-client/src/job.rs`
  - Steps:
    1. `Cargo.toml` like `arquebus-worker`'s: all `*.workspace = true` package keys, description
       "Client library for the arquebus job manager: submit jobs and wait for results.",
       deps `arquebus-proto = { path = "../arquebus-proto", version = "0.1.0" }`, `tokio`, `serde`,
       `serde_json`, `tracing`, `thiserror` (all `workspace = true`), `[lints] workspace = true`.
    2. `config.rs`: `ClientConfig` per Design (`auth_token`, `handshake_timeout` only) with `Default` and
       field docs stating defaults.
    3. `error.rs`: `ClientError` per Design, `#[non_exhaustive]`, `job_id()` helper. `Display`
       strings never include payloads, results, the job error value, or the token (`message` from
       the broker and `FailureKind` may be shown).
    4. `job.rs`: `JobId` newtype and client `Wait` enum with a `pub(crate) fn to_proto(self) -> arquebus_proto::Wait`.
    5. `lib.rs`: crate docs (usage examples for the three modes as `no_run` doc examples or
       plain text, delivery notes: `submit` returns after the job is stored; `ConnectionLost {
       job_id: None }` means unknown; waits do not cancel the job; abandoned waits keep a broker wait slot until they end or the connection closes (D7);
       a `Forever` wait on a half-open connection can hang, so use `Wait::Timeout` or
       `tokio::time::timeout` (D6); reconnect and no-resubmit rules (D5); Security section copied in spirit from the worker: token sent in clear,
       trusted network or tunnel). Declare modules `client`, `conn`, `config`, `error`, `job` and
       the re-exports from Design. Until T3 lands, `client.rs`/`conn.rs` may be stubs created by
       T2 **only if** needed to compile; T3 owns them and overwrites them.
  - Done when: crate compiles in the workspace (with stubs), clippy clean, all public items
    documented.

### Wave 2 (after wave 1)

- **T3 — Connection and `Client` implementation** (depends on T1 and T2)
  - Files: `crates/arquebus-client/src/client.rs`, `crates/arquebus-client/src/conn.rs`
  - Steps:
    1. `conn.rs`: handshake (8 MiB limit, `handshake_timeout`, `set_nodelay`), reply mapping,
       `split` with the adopted limit (D4), writer task with bounded `mpsc<Vec<u8>>` (1024), reader
       task routing by `req_id`, pending map with kinds and learned `job_id`, dead flag, and
       failure of all pending requests with `ConnectionLost { job_id }` on EOF/error/write failure.
       Outgoing frames are serialized and size-checked before enqueueing (`ProtoError::MessageTooLarge`
       → `ClientError::Proto`, nothing sent).
    2. `client.rs`: `Client { inner: Arc<Inner> }` with `connect`, `submit`, `submit_and_wait`,
       `wait_result` per Design; drop guard that removes the pending entry; lazy reconnect (D5);
       reply → result mapping table from Design; `Debug` impl that shows no token.
    3. Every public fn has `# Errors` docs listing the variants it can return.
  - Done when: `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets --
    -D warnings` and `cargo fmt --all --check` pass; no `unwrap`/`expect`/`panic`; no payload,
    result or token appears in any log or error `Display`.

- **T4 — Facade re-export** (depends on T2; D8)
  - Files: `crates/arquebus/Cargo.toml`, `crates/arquebus/src/lib.rs`
  - Steps:
    1. Add `arquebus-client = { path = "../arquebus-client", version = "0.1.0", optional = true }`,
       feature `client = ["dep:arquebus-client"]`, and add `"client"` to `default` (D8).
    2. `lib.rs`: `#[cfg(feature = "client")] pub use arquebus_client as client;`, add the row to the
       feature table, and update the Security paragraph to name `client::ClientConfig::auth_token`
       (plain-text path, like the existing ones) and `client::AuthToken`.
  - Done when: `cargo check -p arquebus`, `cargo check -p arquebus --no-default-features
    --features client` and clippy pass.

## Acceptance criteria

1. `crates/arquebus-client` exists, is a workspace member, uses only `arquebus-proto` and workspace
   dependencies, sets `[lints] workspace = true`, and no new entry is added to
   `[workspace.dependencies]`.
2. `Client::connect(addr, ClientConfig)` sends `Hello { protocol: 1, token: config.auth_token,
   role: Client }` and maps `ClientWelcome` / `Rejected` / `Unauthorized` / timeout to `Ok`,
   `ClientError::Rejected`, `ClientError::Unauthorized`, `ClientError::HandshakeTimeout`.
3. `submit` sends `Submit { wait: NoWait }` and returns `JobId` from `Submitted`; a broker `Error`
   becomes `ClientError::Broker { job_id: None, .. }`.
4. `submit_and_wait` sends one `Submit` with `Forever` or `Timeout { ms }` and maps replies exactly as
   in the Design table, including `Timeout { job_id }` for `Pending`.
5. `wait_result` sends `GetResult` with the given wait and uses the same mapping.
6. Concurrent calls on clones of one `Client` share a single TCP connection; replies are matched by
   `req_id` and may arrive in any order.
7. Dropping an in-flight call removes its pending entry; later replies for it are discarded without
   error.
8. Connection loss fails in-flight calls with `ConnectionLost { job_id }` (`Some` once `Submitted`
   was seen); no request is resent automatically; the next call after a loss reconnects once (D5).
9. `ClientWelcome` carries `max_message_size`, an absent field
   decodes as 8 MiB, and the broker sends it.
10. The facade exposes `arquebus::client` behind the `client` feature, enabled by default.
11. No log line or error `Display` contains a payload, a result, a job error value, or the token.
12. `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets -- -D warnings`
    and `cargo fmt --all --check` pass. All public items are documented.

## Out of scope

- Unit and integration tests (QE phase).
- `status()` and a "list jobs" call for monitoring (planned as a later feature, D3).
- Job cancellation, cancel-wait protocol message (D7), priorities, scheduling, multiple queues.
- Connection pools or multiple connections per `Client`.
- TLS, TCP keepalive, client request timeout (D6), heartbeats between broker and clients.
- Sync/blocking API (D10), CLI, `.env`/environment configuration.
- Shared typed job definitions between worker and client (for example a `JobDef` trait binding a
  job name to payload and result types).
- Updating `docs/OVERVIEW.md` (handled by the documenter / doc-compactor).
