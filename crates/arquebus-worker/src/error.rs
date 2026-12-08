//! Errors returned by the worker.

use arquebus_proto::ProtoError;

/// An error returned while building or running a [`Worker`](crate::Worker).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WorkerError {
    /// A job with this name is already registered on the worker.
    #[error("job `{0}` is already registered on this worker")]
    DuplicateJob(String),
    /// The broker rejected the worker at `Hello`. The worker does not reconnect.
    #[error("the broker rejected the worker: {0}")]
    Rejected(String),
    /// The broker rejected the worker's authentication token at `Hello` (missing or wrong token).
    /// The worker does not reconnect.
    #[error("the broker rejected the worker's authentication token")]
    Unauthorized,
    /// An I/O error, for example while resolving the broker address.
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    /// A protocol error.
    #[error("protocol error: {0}")]
    Proto(#[from] ProtoError),
    /// The dedicated link thread could not be started.
    #[error("failed to spawn the worker link thread: {0}")]
    ThreadSpawn(std::io::Error),
    /// `Worker::run` was called outside a tokio multi-thread runtime.
    #[error("the arquebus worker requires the tokio multi-thread runtime")]
    UnsupportedRuntime,
}
