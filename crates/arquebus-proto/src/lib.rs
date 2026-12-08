//! # arquebus-proto
//!
//! Wire protocol shared by the arquebus broker, worker, and client: length-prefixed JSON framing, every
//! message exchanged on a connection, and the job policy types (`JobPolicy`, `RetryPolicy`, `Backoff`,
//! `OnWorkerFailure`, `JobKind`).
//!
//! A frame is a big-endian `u32` length followed by that many bytes of JSON. Frame sizes are checked
//! against a maximum (8 MiB by default) before any buffer is allocated, and body buffers grow in
//! steps of at most 64 KiB as bytes arrive rather than being pre-allocated to the declared length.
//!
//! ## Security
//!
//! The broker can optionally require a shared secret token ([`AuthToken`]). Every connection, client
//! or worker, then presents it in the `token` field of its [`Hello`]; a missing or wrong token is
//! answered with [`HelloReply::Unauthorized`] and the connection is closed. Tokens are compared in
//! constant time and their `Debug` output is redacted. [`AuthToken::generate`] creates a fresh
//! random token. Without a configured token the broker accepts anyone who can reach its port.
//!
//! The protocol is **unencrypted**: the token travels **in clear** over plain TCP, so anyone who can
//! observe the network can capture it and then submit jobs, read results, and act as a worker.
//! TLS is not provided. Bind the broker to a trusted network, or tunnel the connection (VPN, SSH,
//! stunnel).

mod auth;
mod error;
mod frame;
mod message;
mod policy;

pub use auth::{AuthToken, GenerateAuthTokenError, InvalidAuthToken};
pub use error::ProtoError;
pub use frame::{FrameReader, FrameWriter, split};
pub use message::{
    AttemptOutcome, BrokerToWorker, CancelReason, ClientMsg, ClientReply, FailureKind, HeldJob,
    Hello, HelloReply, JobDeclaration, JobState, Resume, Role, Wait, WorkerMsg,
};
pub use policy::{Backoff, JobKind, JobPolicy, OnWorkerFailure, RetryPolicy};
