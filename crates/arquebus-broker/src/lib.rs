//! # arquebus-broker
//!
//! The arquebus broker as a library. Call [`run`] from your own application with a storage backend, a
//! bound `TcpListener`, a [`BrokerConfig`], and a shutdown future.
//!
//! The broker accepts client and worker connections on one TCP port, persists jobs through the
//! storage backend, hands jobs to workers that pull work with credits, applies each job's retry policy
//! and on-worker-failure behaviour, detects dead workers by missing heartbeats only, and deletes
//! finished jobs after `result_ttl`. Run exactly one broker per database; the database must be
//! dedicated to arquebus.
//!
//! ## Worker sessions
//!
//! A worker session starts with the worker's `Hello` and ends only when the broker hears no frame
//! from it for `dead_after`. A TCP disconnect alone just detaches the session's connection; a
//! worker that reconnects within `dead_after` with the same declarations resumes its session and
//! keeps its running jobs (jobs it does not report as held are re-queued at once with the attempt
//! refunded).
//!
//! - A session counts as connected for the declaration conflict check until it is declared dead,
//!   even while its TCP connection is detached.
//! - A worker that tries to resume with **changed** declarations while its old session is still
//!   live cannot resume, and its new declarations are checked against the old session's; if any job
//!   differs it is rejected as a conflict until the old session expires (`dead_after` after its last
//!   frame).
//! - If the broker claims a job for a worker but cannot hand the `Assign` to the worker's
//!   connection (it closed, or the session was declared dead or resumed on another connection
//!   meanwhile), the job is re-queued at once with the attempt refunded. If that re-queue fails in
//!   storage it is retried until it succeeds or the claim is no longer current.
//! - If storing a worker's `Complete` fails, the broker closes the worker's connection without an
//!   `Ack`; the worker resumes its session and resends the completion.
//! - A worker's heartbeats are answered and counted even while earlier completions from the same
//!   connection are still being stored.
//!
//! Every claim of a job carries a **lease**, unique per claim (a refunded attempt reuses its
//! attempt number but never its lease). `Assign`, `Complete`, `Ack` and the held jobs of a resume
//! carry it, and every update of a running job is fenced on `(job, lease, session)`, so late or
//! stale messages change nothing.
//!
//! `Hello` is rejected with a human-readable reason when the protocol version is unsupported, when
//! a worker declares the same job name twice, a `max_concurrency` or `max_attempts` above
//! `i32::MAX`, or a heartbeat interval below 100 ms, when `2 × heartbeat interval > dead_after`,
//! or when a declaration conflicts with a connected worker's. When [`BrokerConfig::auth_token`] is
//! set, a `Hello` (client or worker) with a missing or wrong token is answered `Unauthorized {}` and
//! the connection is closed, before any client request is served or any worker session is opened or
//! resumed. Accepted workers get `Welcome` (with the broker's maximum message size, which the worker
//! adopts); clients get `ClientWelcome`.
//!
//! ## Limits
//!
//! - [`BrokerConfig::max_connections`] (default 1024): connections beyond it are closed at once.
//! - [`BrokerConfig::max_pending_waits_per_conn`] (default 1024): a request whose wait would exceed
//!   it gets `ClientReply::Error` and is not carried out. A `GetResult` for a job that is already
//!   final is answered at once and never counts against it.
//! - [`BrokerConfig::frame_read_timeout`] (default 30 s): once a frame starts arriving it must
//!   arrive completely within this time, or the connection is closed. Idle time between frames is
//!   not limited by it; idle workers are governed by their heartbeat. A frame the broker sends that
//!   is not written within this time also closes the connection. Each connection writes through its
//!   own task, so it keeps reading while a write is in progress.
//! - [`BrokerConfig::hello_timeout`] (default 10 s) and [`BrokerConfig::max_message_size`]
//!   (default 8 MiB, minimum 64 KiB: [`run`] returns [`BrokerError::Config`] below it).
//!
//! ## Storage
//!
//! The storage traits come from [`arquebus_repo`], re-exported here so applications can name
//! them (for example `RepoError`) without depending on that crate directly.
//!
//! ## Security
//!
//! Authentication is optional: set [`BrokerConfig::auth_token`] to one shared secret
//! ([`AuthToken`]; create one with [`AuthToken::generate`]) and every client and worker must present
//! it in its `Hello`. Tokens are compared in constant time and never logged. With `auth_token: None`
//! (the default) authentication is disabled, anyone who can reach the listener can submit jobs, read
//! results, and act as a worker, and [`run`] logs a warning at start-up.
//!
//! The protocol is **unencrypted**: the token travels in clear over plain TCP, so anyone who can
//! observe the network can capture it. TLS is not provided. Bind the listener to a trusted network,
//! or tunnel the connection (VPN, SSH, stunnel).

mod broker;
mod cleanup;
mod clock;
mod config;
mod conn;
mod dispatcher;
mod error;
mod liveness;
mod registry;
mod service;

pub use arquebus_proto::{AuthToken, GenerateAuthTokenError, InvalidAuthToken};
pub use arquebus_repo;
pub use broker::run;
pub use config::BrokerConfig;
pub use error::BrokerError;
