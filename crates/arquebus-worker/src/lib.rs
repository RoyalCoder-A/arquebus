//! # arquebus-worker
//!
//! The arquebus worker as a library. Build a [`Worker`] with shared state, register handlers with
//! `io_job` (async handlers, run as tokio tasks) and `cpu_job` (sync handlers, run with
//! `tokio::task::spawn_blocking`), then call `run` to connect to a broker and process jobs.
//!
//! ## Delivery guarantees
//!
//! Each job states what happens when the worker running it dies (`OnWorkerFailure`, required at
//! registration):
//!
//! - `Requeue` is **at-least-once**: the job may run again on another worker after a worker failure,
//!   so its handler must be idempotent.
//! - `Cancel` is **at-most-once**: the job is canceled instead of being run again.
//!
//! ## Runtime requirements
//!
//! - `Worker::run` requires the tokio **multi-thread** runtime and returns
//!   `WorkerError::UnsupportedRuntime` otherwise. Connection I/O and heartbeats run on a dedicated
//!   thread so that busy handlers cannot delay them.
//! - IO handlers must not block. Put blocking or CPU-heavy work in a `cpu_job`.
//! - CPU jobs use tokio's blocking thread pool, at most `max_concurrency` at once per job. Tokio's
//!   `max_blocking_threads` (512 by default) must exceed the sum of all CPU jobs' `max_concurrency`;
//!   raise it with `tokio::runtime::Builder::max_blocking_threads` if needed.
//!
//! ## Security
//!
//! The broker can require a shared secret token. Set [`WorkerConfig::auth_token`] to the broker's
//! token (create one with [`AuthToken::generate`]); the worker sends it in every `Hello`, including
//! reconnects and resumes. If the broker rejects it, `Worker::run` returns
//! `WorkerError::Unauthorized` and does not reconnect. [`AuthToken`]'s `Debug` output is redacted
//! and the token is never logged.
//!
//! The connection is **not encrypted**: the token travels in clear over plain TCP, so anyone who
//! can observe the network can capture it. TLS is not provided. Connect workers to a broker on a
//! trusted network only, or tunnel the connection (VPN, SSH, stunnel).

mod config;
mod cpu;
mod error;
mod exec;
mod handler;
mod link;
mod options;
mod worker;

pub use arquebus_proto::{
    AuthToken, Backoff, GenerateAuthTokenError, InvalidAuthToken, JobKind, OnWorkerFailure,
    RetryPolicy,
};
pub use config::{ReconnectPolicy, WorkerConfig};
pub use error::WorkerError;
pub use handler::{CpuHandler, IoHandler, Json, Payload, State};
pub use options::JobOptions;
pub use worker::Worker;
