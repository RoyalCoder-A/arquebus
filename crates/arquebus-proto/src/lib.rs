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
//! The arquebus protocol is **unencrypted and unauthenticated**. Anyone who can reach the broker port
//! can submit jobs, read results, and act as a worker. Bind the broker to a trusted network only.

mod error;
mod frame;
mod message;
mod policy;

pub use error::ProtoError;
pub use frame::{FrameReader, FrameWriter, split};
pub use message::{
    AttemptOutcome, BrokerToWorker, CancelReason, ClientMsg, ClientReply, FailureKind, HeldJob,
    Hello, HelloReply, JobDeclaration, JobState, Resume, Role, Wait, WorkerMsg,
};
pub use policy::{Backoff, JobKind, JobPolicy, OnWorkerFailure, RetryPolicy};
