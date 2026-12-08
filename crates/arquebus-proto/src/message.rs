//! Every message exchanged on an arquebus connection.
//!
//! Durations travel as integer milliseconds. Tagged enums use a `"type"` field with `snake_case`
//! variant names, except [`Wait`], which uses a `"mode"` field.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::auth::AuthToken;
use crate::policy::{JobKind, JobPolicy};

/// First frame sent by the connecting side (client or worker).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Hello {
    /// Protocol version spoken by the sender. Currently [`Hello::PROTOCOL_VERSION`].
    pub protocol: u32,
    /// Shared secret token, required when the broker has authentication enabled; ignored
    /// otherwise. Shared by both roles. Omitted from the JSON frame when `None` and accepted when
    /// absent. It travels in clear text; its `Debug` output is redacted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<AuthToken>,
    /// Role of the connecting side.
    pub role: Role,
}

impl Hello {
    /// The protocol version defined by this crate.
    pub const PROTOCOL_VERSION: u32 = 1;
}

/// Role announced in [`Hello`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Role {
    /// A client that submits jobs and reads results.
    Client,
    /// A worker that runs jobs.
    Worker {
        /// Optional human-readable worker name.
        name: Option<String>,
        /// Interval at which the worker sends `Ping`, in milliseconds. The broker rejects the worker
        /// if twice this value exceeds its `dead_after`.
        heartbeat_interval_ms: u64,
        /// Jobs this worker can run.
        jobs: Vec<JobDeclaration>,
        /// Present when the worker tries to resume a previous session.
        resume: Option<Resume>,
    },
}

/// A job a worker can run, with its kind and policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobDeclaration {
    /// Job name.
    pub name: String,
    /// How the handler runs.
    pub kind: JobKind,
    /// Concurrency, retry and worker-failure policy.
    pub policy: JobPolicy,
}

/// Session resumption request sent by a reconnecting worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resume {
    /// Session id received in a previous [`HelloReply::Welcome`].
    pub session_id: String,
    /// Claims the worker still holds (running or completed but not yet acknowledged). Every other
    /// running claim of the session is re-queued immediately with the attempt refunded.
    pub held: Vec<HeldJob>,
}

/// One claim held by a resuming worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HeldJob {
    /// Job id.
    pub job_id: i64,
    /// Attempt number (for reporting).
    pub attempt: u32,
    /// Claim lease from the [`BrokerToWorker::Assign`]; identifies the claim the broker fences on.
    pub lease: u64,
}

/// Broker reply to [`Hello`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum HelloReply {
    /// A worker connection is accepted.
    Welcome {
        /// Session id, used to resume.
        session_id: String,
        /// Whether a previous worker session was resumed.
        resumed: bool,
        /// Broker's dead-after window in milliseconds; a worker that hears no `Pong` for this long
        /// fences itself.
        dead_after_ms: u64,
        /// Broker's maximum frame body size in bytes. The worker adopts it for its connection;
        /// a completion that would exceed it is reported as `Internal("result too large")`.
        max_message_size: u32,
    },
    /// A client connection is accepted.
    ClientWelcome {
        /// Broker's maximum frame body size in bytes. The client adopts it for both directions of
        /// its connection. `None` (absent, as sent by older brokers) means 8 MiB.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_message_size: Option<u32>,
    },
    /// The connection is refused and will be closed.
    ///
    /// Reasons are human-readable:
    /// - an unsupported protocol version;
    /// - `"heartbeat interval {i} ms is too long: 2 × interval must be ≤ dead_after {d} ms"`;
    /// - a conflicting declaration for job `{name}`, listing the differing fields;
    /// - an invalid worker `Hello`: duplicate job names, `max_concurrency` or `max_attempts` above
    ///   `i32::MAX`, or a heartbeat interval below 100 ms.
    Rejected {
        /// Human-readable reason.
        reason: String,
    },
    /// The broker requires a token and the [`Hello`] carried none or a wrong one. The connection is
    /// then closed.
    ///
    /// The reply does not distinguish a missing token from a wrong one.
    Unauthorized {},
}

/// How long the broker waits for a job to reach a final state before replying.
///
/// Wire form: `{"mode":"no_wait"}`, `{"mode":"timeout","ms":5000}` or `{"mode":"forever"}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Wait {
    /// Do not wait: reply with the current state.
    NoWait,
    /// Wait up to `ms` milliseconds, then reply [`ClientReply::Pending`].
    Timeout {
        /// Timeout in milliseconds.
        ms: u64,
    },
    /// Wait until the job is final or the connection or broker goes away.
    Forever,
}

impl Wait {
    /// A [`Wait::Timeout`] of `d`, saturating at `u64::MAX` milliseconds.
    #[must_use]
    pub fn timeout(d: Duration) -> Self {
        Self::Timeout {
            ms: u64::try_from(d.as_millis()).unwrap_or(u64::MAX),
        }
    }
}

/// Request from a client.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ClientMsg {
    /// Submit a job. The broker always replies [`ClientReply::Submitted`] first.
    Submit {
        /// Client-chosen request id echoed in replies.
        req_id: u64,
        /// Job name (unknown names are accepted and queued).
        job: String,
        /// Job payload.
        payload: serde_json::Value,
        /// Whether and how long to wait for the result.
        wait: Wait,
    },
    /// Look up a job's result.
    GetResult {
        /// Client-chosen request id echoed in replies.
        req_id: u64,
        /// Job id.
        job_id: i64,
        /// Whether and how long to wait for a final state.
        wait: Wait,
    },
}

/// Reply to a client.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ClientReply {
    /// The job was stored. Always the first reply to `Submit`.
    Submitted {
        /// Request id.
        req_id: u64,
        /// Id of the new job.
        job_id: i64,
    },
    /// A final state, or the current state for [`Wait::NoWait`].
    Result {
        /// Request id.
        req_id: u64,
        /// Job id.
        job_id: i64,
        /// Job state.
        state: JobState,
    },
    /// The wait timed out; the job continues.
    Pending {
        /// Request id.
        req_id: u64,
        /// Job id.
        job_id: i64,
    },
    /// The request failed.
    Error {
        /// Request id.
        req_id: u64,
        /// Human-readable error.
        message: String,
    },
}

/// State of a job as seen by a client.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum JobState {
    /// Waiting to be dispatched.
    Queued,
    /// Running on a worker.
    Running {
        /// Current attempt number.
        attempt: u32,
    },
    /// Finished successfully.
    Succeeded {
        /// Handler result.
        result: serde_json::Value,
        /// Attempts used.
        attempts: u32,
    },
    /// Failed permanently.
    Failed {
        /// Kind of the final failure.
        kind: FailureKind,
        /// Handler error value, if any.
        error: Option<serde_json::Value>,
        /// Human-readable message, if any.
        message: Option<String>,
        /// Attempts used.
        attempts: u32,
    },
    /// Canceled.
    Canceled {
        /// Why the job was canceled.
        reason: CancelReason,
        /// Attempts used.
        attempts: u32,
    },
    /// The job never existed or was removed after its result TTL.
    NotFound,
}

/// Kind of a job failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FailureKind {
    /// The handler returned an error.
    JobError,
    /// The payload could not be parsed (never retried).
    BadPayload,
    /// The handler panicked.
    Panicked,
    /// The worker failed internally (for example, the result could not be serialized).
    Internal,
    /// The worker running the job was declared dead and no attempts were left.
    WorkerLost,
}

/// Why a job was canceled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CancelReason {
    /// The worker running the job was declared dead and the job's policy is `Cancel`.
    WorkerFailure,
}

/// Message from a worker to the broker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum WorkerMsg {
    /// Grants `slots` more credits for `job`.
    Ready {
        /// Job name.
        job: String,
        /// Credits to add.
        slots: u32,
    },
    /// An attempt finished.
    Complete {
        /// Job id.
        job_id: i64,
        /// Attempt number (for reporting).
        attempt: u32,
        /// Claim lease from the [`BrokerToWorker::Assign`]; the broker fences on it.
        lease: u64,
        /// Result of the attempt.
        outcome: AttemptOutcome,
    },
    /// Heartbeat; the broker answers [`BrokerToWorker::Pong`].
    Ping,
}

/// Message from the broker to a worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum BrokerToWorker {
    /// Run an attempt of a job.
    Assign {
        /// Job id.
        job_id: i64,
        /// Job name.
        job: String,
        /// Attempt number (for reporting).
        attempt: u32,
        /// Claim lease: unique per claim of this job (a refunded attempt reuses its attempt number
        /// but never its lease). Echoed in [`WorkerMsg::Complete`] and [`HeldJob`].
        lease: u64,
        /// Job payload.
        payload: serde_json::Value,
    },
    /// A `Complete` was received and committed (or fenced as stale); the worker may forget it.
    Ack {
        /// Job id.
        job_id: i64,
        /// Attempt number.
        attempt: u32,
        /// Lease of the acknowledged claim.
        lease: u64,
    },
    /// Answer to [`WorkerMsg::Ping`].
    Pong,
}

/// Result of one attempt, reported by the worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum AttemptOutcome {
    /// The handler succeeded.
    Ok {
        /// Serialized handler result.
        result: serde_json::Value,
    },
    /// The handler returned an error.
    Err {
        /// Serialized handler error.
        error: serde_json::Value,
        /// Whether the error may be retried.
        retryable: bool,
    },
    /// The payload could not be parsed. Never retried.
    BadPayload {
        /// Parse error message.
        message: String,
    },
    /// The handler panicked. Retried like an error.
    Panicked,
    /// The worker failed internally.
    Internal {
        /// Human-readable message.
        message: String,
    },
}
