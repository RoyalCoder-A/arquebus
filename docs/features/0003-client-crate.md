# 0003 — Client crate (`arquebus-client`)

- **Date:** 2026-12-08
- **Plan:** docs/plans/2026-12-08-client-crate.md
- **Crates:** arquebus-client (new), arquebus-proto, arquebus-broker, arquebus-worker, arquebus

## Purpose
Applications can now submit jobs and get results without speaking the protocol by hand. Three modes:
trigger and forget (`submit` returns the `JobId` once the broker has stored the job), trigger and
wait (`submit_and_wait`), and wait later by id (`wait_result`). Tokio only; no blocking API.

## How it works
- **Public API** (`crates/arquebus-client/src/client.rs`): `Client` is `Clone + Send + Sync` and all clones
  share one TCP connection. `Client::connect(addr, ClientConfig)` resolves the address, connects and
  does the `Hello` handshake, all under `handshake_timeout`. `submit<P: Serialize>`,
  `submit_and_wait<P, R: DeserializeOwned>(job, &payload, Wait)`, `wait_result<R>(JobId, Wait)`.
  Use `R = serde_json::Value` for untyped results.
- **Types** (`job.rs`): `JobId(pub i64)` (serde transparent, client-side, no `arquebus-repo` dep);
  client `Wait { Forever, Timeout(Duration) }`, mapped to the proto `Wait`. No `NoWait` for waiting calls.
- **Config** (`config.rs`): `ClientConfig { auth_token: Option<AuthToken>, handshake_timeout }`
  (defaults `None`, 10 s). No frame-size or request-timeout setting.
- **Errors** (`error.rs`): `ClientError` (`#[non_exhaustive]`): `Rejected`, `Unauthorized`, `Io`,
  `Proto` (includes `MessageTooLarge`, checked before enqueueing so nothing is sent), `HandshakeTimeout`,
  `ConnectionLost { job_id }`, `Encode`, `Decode { job_id }`, `JobFailed`, `JobCanceled`,
  `JobNotFound`, `Timeout { job_id }` (from `Pending`; the job continues), `Broker { job_id, message }`,
  `UnexpectedReply`; helper `job_id()`. `Display` never shows payloads, results, job error values or the token.
- **Connection** (`conn.rs`): handshake on the raw stream with an 8 MiB limit, then `split` with the
  broker's advertised limit. A writer task drains a bounded `mpsc<Vec<u8>>` (1024) of pre-serialized,
  size-checked bodies; a reader task routes replies by `req_id` (from a per-`Client` `AtomicU64`) to a
  pending map (`std::sync::Mutex`, holding a dead flag plus entries with request kind and the job id
  learned from `Submitted`). For `SubmitWait`, `Submitted` only records the id. A drop guard removes a
  request's entry when its caller gives up. Dropping the `Connection` aborts both tasks.
- **Protocol/broker change**: `HelloReply::ClientWelcome` now has
  `max_message_size: Option<u32>` (serde default, skipped if `None`; protocol stays v1). The broker
  sends its `BrokerConfig::max_message_size`; the client uses 8 MiB when it is absent. The worker's
  `link.rs` match became `ClientWelcome { .. }`.
- **Facade**: `arquebus` has a `client` feature (on by default) that re-exports `arquebus_client as
  client`. The Security docs list `client::ClientConfig::auth_token`.

## Key decisions
- Job failures surface inside `ClientError` (D2) rather than a separate result type.
- `job_id` on `Broker`/`ConnectionLost` is `Some` only once `Submitted` arrived. It is always `None`
  for `wait_result`. `ConnectionLost { job_id: None }` from a submit means the job may or may not
  have been stored. Submits are **never** resent automatically.
- An undecodable reply, or an unknown reply variant, fails only its own request with `UnexpectedReply`.
  The connection is torn down only if the `req_id` itself cannot be read.
- Addresses are resolved once in `connect` and reused for every reconnect.
- Lazy reconnect (D5): the next call after a loss makes one attempt under `handshake_timeout`, holding
  the slot mutex during the attempt. Callers queued behind a failed attempt get a replayed copy of its
  error (I/O errors keep kind and message) instead of dialling again. The next call that starts after
  that attempt makes a new one.

## Limits and follow-ups
- No client-side request timeout, TCP keepalive or heartbeat (D6). A `Forever` wait on a half-open
  connection can hang, so use `Wait::Timeout` or `tokio::time::timeout`.
- No cancel-wait message (D7). An abandoned wait keeps a broker slot (`max_pending_waits_per_conn`)
  until it ends or the connection closes.
- No `status()` and no job listing. A list call for monitoring is planned as a later feature.
- No job cancellation, connection pool, TLS, CLI/env config, or shared typed job definitions.
- Implementation note: on drop, the plan expected tasks to wind down when the channel closed. The code
  aborts the reader and writer tasks instead.
