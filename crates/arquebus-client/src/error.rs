//! Errors returned by the client.

use arquebus_proto::{CancelReason, FailureKind, ProtoError};

use crate::JobId;

/// An error returned by a [`Client`](crate::Client) call.
///
/// Its `Display` output never contains job payloads, job results, the job's error value, or the
/// authentication token.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError {
    /// The broker rejected the client at `Hello` (for example, an unsupported protocol version).
    #[error("the broker rejected the client: {0}")]
    Rejected(String),
    /// The broker rejected the client's authentication token at `Hello` (missing or wrong token).
    #[error("the broker rejected the client's authentication token")]
    Unauthorized,
    /// An I/O error while resolving the broker address, connecting, or during the handshake.
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    /// A protocol error while connecting or framing a message. An outgoing request that exceeds
    /// the frame limit is reported as [`ProtoError::MessageTooLarge`] and nothing is sent.
    #[error("protocol error: {0}")]
    Proto(#[from] ProtoError),
    /// The connection attempt (TCP connect, `Hello` and reply, plus resolving the address in
    /// [`Client::connect`](crate::Client::connect)) did not finish within
    /// [`ClientConfig::handshake_timeout`](crate::ClientConfig::handshake_timeout).
    #[error("the connection handshake with the broker timed out")]
    HandshakeTimeout,
    /// The connection dropped while the request was in flight. The request is never resent.
    ///
    /// `job_id` is `Some` if the broker had already confirmed the submission (the job exists and
    /// continues; wait for it again with [`Client::wait_result`](crate::Client::wait_result)).
    /// For a submission, `None` means it is **unknown** whether it was stored. It is always `None`
    /// for [`Client::wait_result`](crate::Client::wait_result), whose job id the caller already
    /// has.
    #[error("the connection to the broker was lost")]
    ConnectionLost {
        /// Id of the job, if the broker confirmed the submission before the loss.
        job_id: Option<JobId>,
    },
    /// The payload could not be serialized to JSON. Nothing was sent.
    #[error("failed to encode the job payload")]
    Encode(#[source] serde_json::Error),
    /// The job succeeded but its result could not be deserialized into the requested type.
    #[error("failed to decode the result of job {job_id}")]
    Decode {
        /// Id of the job.
        job_id: JobId,
        /// The deserialization error.
        #[source]
        source: serde_json::Error,
    },
    /// The job failed permanently.
    #[error("job {job_id} failed ({kind:?}) after {attempts} attempt(s)")]
    JobFailed {
        /// Id of the job.
        job_id: JobId,
        /// Kind of the final failure.
        kind: FailureKind,
        /// The handler's error value, if any.
        error: Option<serde_json::Value>,
        /// Human-readable failure message, if any.
        message: Option<String>,
        /// Attempts used.
        attempts: u32,
    },
    /// The job was canceled.
    #[error("job {job_id} was canceled ({reason:?}) after {attempts} attempt(s)")]
    JobCanceled {
        /// Id of the job.
        job_id: JobId,
        /// Why the job was canceled.
        reason: CancelReason,
        /// Attempts used.
        attempts: u32,
    },
    /// The job never existed or was removed after its result TTL.
    #[error("job {job_id} was not found")]
    JobNotFound {
        /// Id of the job.
        job_id: JobId,
    },
    /// The wait ended before the job reached a final state. The job continues on the broker and
    /// can be waited on again with [`Client::wait_result`](crate::Client::wait_result).
    #[error("timed out waiting for job {job_id}")]
    Timeout {
        /// Id of the job.
        job_id: JobId,
    },
    /// The broker answered the request with an error.
    ///
    /// `job_id` is `Some` when the broker had confirmed the submission (the job is stored), and
    /// `None` when a submission was refused before anything was stored. It is always `None` for
    /// [`Client::wait_result`](crate::Client::wait_result).
    #[error("the broker returned an error: {message}")]
    Broker {
        /// Id of the job, if it was stored before the error.
        job_id: Option<JobId>,
        /// The broker's error message.
        message: String,
    },
    /// The broker sent a reply that does not fit the request.
    #[error("unexpected reply from the broker")]
    UnexpectedReply,
}

impl ClientError {
    /// The id of the job this error concerns, when known.
    #[must_use]
    pub fn job_id(&self) -> Option<JobId> {
        match self {
            Self::Decode { job_id, .. }
            | Self::JobFailed { job_id, .. }
            | Self::JobCanceled { job_id, .. }
            | Self::JobNotFound { job_id }
            | Self::Timeout { job_id } => Some(*job_id),
            Self::ConnectionLost { job_id } | Self::Broker { job_id, .. } => *job_id,
            Self::Rejected(_)
            | Self::Unauthorized
            | Self::Io(_)
            | Self::Proto(_)
            | Self::HandshakeTimeout
            | Self::Encode(_)
            | Self::UnexpectedReply => None,
        }
    }
}
