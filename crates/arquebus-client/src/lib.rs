//! # arquebus-client
//!
//! Client library for the arquebus job manager: connect to a broker, submit jobs by name with a
//! serializable payload, and optionally wait for their results.
//!
//! A [`Client`] is cheap to clone and `Send + Sync`; all clones share one TCP connection, and many
//! tasks can issue requests on it concurrently. It requires a tokio runtime (current-thread or
//! multi-thread); there is no blocking API.
//!
//! ## Usage
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use arquebus_client::{Client, ClientConfig, ClientError, Wait};
//!
//! # async fn example() -> Result<(), ClientError> {
//! let client = Client::connect("127.0.0.1:7878", ClientConfig::default()).await?;
//!
//! // Trigger and forget: returns once the broker has stored the job.
//! let job_id = client.submit("send_email", &serde_json::json!({ "to": "a@example.com" })).await?;
//!
//! // Trigger and wait: submit, then wait (here up to 30 s) for the result.
//! let sum: u64 = client
//!     .submit_and_wait("add", &(1, 2), Wait::Timeout(Duration::from_secs(30)))
//!     .await?;
//!
//! // Wait later: wait for the result of a job submitted earlier.
//! let result: serde_json::Value = client.wait_result(job_id, Wait::Forever).await?;
//! # let _ = (sum, result);
//! # Ok(())
//! # }
//! ```
//!
//! Use `serde_json::Value` as the result type for untyped results. Job failures, cancellations,
//! unknown jobs and timeouts are reported as [`ClientError`] variants
//! ([`JobFailed`](ClientError::JobFailed), [`JobCanceled`](ClientError::JobCanceled),
//! [`JobNotFound`](ClientError::JobNotFound), [`Timeout`](ClientError::Timeout));
//! [`ClientError::job_id`] gives the job id when it is known.
//!
//! ## Delivery notes
//!
//! - `submit` returns after the broker has **stored** the job. It does not wait for a worker.
//! - Waiting never cancels a job. When a wait times out ([`ClientError::Timeout`]) or the caller
//!   drops the future, the job continues and its result can be fetched later with
//!   [`Client::wait_result`].
//! - An abandoned wait (a dropped future) is forgotten by the client, but the broker keeps the wait
//!   until it ends (final state or timeout) or the connection closes. Each such wait counts against
//!   the broker's per-connection wait limit (`max_pending_waits_per_conn`); there is no message to
//!   cancel a wait.
//! - The broker does not ping clients and the client sends no keepalive. A [`Wait::Forever`] on a
//!   half-open connection (for example after a silent network failure) can hang indefinitely, so
//!   prefer [`Wait::Timeout`] or wrap the call in `tokio::time::timeout`.
//! - If the connection is lost, requests in flight fail with
//!   [`ClientError::ConnectionLost`]. For a submission, `job_id: Some(..)` means the job was stored
//!   and continues; `job_id: None` means it is **unknown** whether it was stored. For
//!   [`Client::wait_result`], `job_id` is always `None` (the caller already has the id). Requests
//!   are **never** resent automatically, so a job is never submitted twice by the client.
//! - The next call after a connection loss reconnects once (a full handshake within
//!   [`ClientConfig::handshake_timeout`]); if that fails, the call returns the error. Calls that
//!   were waiting for that attempt return the same error without dialling again; the next call
//!   that starts afterwards tries again.
//!
//! ## Security
//!
//! The broker can require a shared secret token. Set [`ClientConfig::auth_token`] to the broker's
//! token (create one with [`AuthToken::generate`]); the client sends it in every `Hello`, including
//! reconnects. If the broker rejects it, the call returns [`ClientError::Unauthorized`].
//! [`AuthToken`]'s `Debug` output is redacted and the token is never logged.
//!
//! The connection is **not encrypted**: the token, payloads and results travel in clear over plain
//! TCP, so anyone who can observe the network can capture them. TLS is not provided. Connect
//! clients to a broker on a trusted network only, or tunnel the connection (VPN, SSH, stunnel).

mod client;
mod config;
mod conn;
mod error;
mod job;

pub use arquebus_proto::{
    AuthToken, CancelReason, FailureKind, GenerateAuthTokenError, InvalidAuthToken,
};
pub use client::Client;
pub use config::ClientConfig;
pub use error::ClientError;
pub use job::{JobId, Wait};
