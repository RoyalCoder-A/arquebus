//! Domain types persisted by the storage backends.

use arquebus_proto::{CancelReason, FailureKind, JobKind, JobPolicy};

/// A point in time as Unix milliseconds, taken from the broker clock.
///
/// SQL never calls the database's `now()`; every timestamp is passed in by the broker.
pub type Millis = i64;

/// A database-generated job id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct JobId(pub i64);

/// The lifecycle status of a stored job.
///
/// `Queued` and `Running` are live; `Succeeded`, `Failed`, and `Canceled` are final.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JobStatus {
    /// Waiting to be claimed once `run_at` has passed.
    Queued,
    /// Claimed by a worker session and not yet finished.
    Running,
    /// Finished with a result.
    Succeeded,
    /// Finished with a failure.
    Failed,
    /// Finished without running to completion (for example after a worker failure with
    /// `OnWorkerFailure::Cancel`).
    Canceled,
}

/// A job to insert. It is stored as `Queued` with zero attempts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewJob {
    /// Job name (unknown names are accepted).
    pub name: String,
    /// Payload as JSON text.
    pub payload: String,
    /// Earliest time the job may be claimed.
    pub run_at: Millis,
    /// Creation time.
    pub created_at: Millis,
}

/// A stored job with all of its columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRecord {
    /// Job id.
    pub id: JobId,
    /// Job name.
    pub name: String,
    /// Payload as JSON text.
    pub payload: String,
    /// Current status.
    pub status: JobStatus,
    /// Number of attempts started so far (the current attempt number while `Running`).
    pub attempts: u32,
    /// Earliest time the job may be claimed (meaningful while `Queued`).
    pub run_at: Millis,
    /// Session currently running the job; `None` unless `Running`.
    pub session_id: Option<String>,
    /// Result as JSON text, set when `Succeeded`.
    pub result: Option<String>,
    /// Error value as JSON text from the final (or, while re-queued, the last) failed attempt.
    pub error: Option<String>,
    /// Failure kind of the final (or last) failed attempt.
    pub failure_kind: Option<FailureKind>,
    /// Human-readable failure message of the final (or last) failed attempt.
    pub failure_message: Option<String>,
    /// Why the job was canceled, set when `Canceled`.
    pub cancel_reason: Option<CancelReason>,
    /// Creation time.
    pub created_at: Millis,
    /// Time the job reached a final status; `None` while live.
    pub finished_at: Option<Millis>,
}

/// A job claimed by (or running in) a worker session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedJob {
    /// Job id.
    pub id: JobId,
    /// Job name.
    pub name: String,
    /// Payload as JSON text.
    pub payload: String,
    /// Attempt number of this run (1-based; equals the stored `attempts`). Reported to clients; not
    /// unique per claim, because a refunded attempt reuses its number.
    pub attempt: u32,
    /// Claim lease: the job's `lease` counter after this claim. Every claim increments it and refunds
    /// never decrement it, so it is unique per claim of a job and is the value fenced operations
    /// check.
    pub lease: u64,
    /// Session running the job.
    pub session_id: String,
}

/// The stored declaration of a job name: its kind and policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobDefinition {
    /// Job name (primary key).
    pub name: String,
    /// Whether the job is IO-bound or CPU-bound.
    pub kind: JobKind,
    /// Concurrency, retry, and worker-failure policy.
    pub policy: JobPolicy,
    /// Time of the last upsert.
    pub updated_at: Millis,
}
