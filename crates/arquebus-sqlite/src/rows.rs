//! Private row types and conversions between domain values and their stored text/integer forms.
//!
//! Unknown stored text or out-of-range stored numbers map to [`RepoError::Corrupt`].

use std::num::NonZeroU32;

use arquebus_proto::{
    Backoff, CancelReason, FailureKind, JobKind, JobPolicy, OnWorkerFailure, RetryPolicy,
};
use arquebus_repo::{ClaimedJob, JobDefinition, JobId, JobRecord, JobStatus, RepoError};

/// Wraps a driver (or other backend) error.
pub(crate) fn backend<E>(err: E) -> RepoError
where
    E: std::error::Error + Send + Sync + 'static,
{
    RepoError::Backend(Box::new(err))
}

/// Converts a stored integer to `u32`.
fn stored_u32(column: &str, value: i64) -> Result<u32, RepoError> {
    u32::try_from(value).map_err(|_| RepoError::Corrupt(format!("{column} out of range: {value}")))
}

/// Converts a stored integer to `u64`.
fn stored_u64(column: &str, value: i64) -> Result<u64, RepoError> {
    u64::try_from(value).map_err(|_| RepoError::Corrupt(format!("{column} out of range: {value}")))
}

/// Converts a `u64` to the stored `i64` form; values above `i64::MAX` cannot be stored and give
/// [`RepoError::Corrupt`].
pub(crate) fn to_stored_i64(value: u64) -> Result<i64, RepoError> {
    i64::try_from(value)
        .map_err(|_| RepoError::Corrupt(format!("value out of range for storage: {value}")))
}

/// Stored text of a job status.
pub(crate) fn status_to_text(status: JobStatus) -> &'static str {
    match status {
        JobStatus::Queued => "queued",
        JobStatus::Running => "running",
        JobStatus::Succeeded => "succeeded",
        JobStatus::Failed => "failed",
        JobStatus::Canceled => "canceled",
    }
}

/// Parses a stored job status.
fn status_from_text(text: &str) -> Result<JobStatus, RepoError> {
    match text {
        "queued" => Ok(JobStatus::Queued),
        "running" => Ok(JobStatus::Running),
        "succeeded" => Ok(JobStatus::Succeeded),
        "failed" => Ok(JobStatus::Failed),
        "canceled" => Ok(JobStatus::Canceled),
        other => Err(RepoError::Corrupt(format!("unknown job status: {other:?}"))),
    }
}

/// Stored text of a job kind.
pub(crate) fn kind_to_text(kind: JobKind) -> &'static str {
    match kind {
        JobKind::Io => "io",
        JobKind::Cpu => "cpu",
    }
}

/// Parses a stored job kind.
fn kind_from_text(text: &str) -> Result<JobKind, RepoError> {
    match text {
        "io" => Ok(JobKind::Io),
        "cpu" => Ok(JobKind::Cpu),
        other => Err(RepoError::Corrupt(format!("unknown job kind: {other:?}"))),
    }
}

/// Stored text of an on-worker-failure policy.
pub(crate) fn on_worker_failure_to_text(value: OnWorkerFailure) -> &'static str {
    match value {
        OnWorkerFailure::Requeue => "requeue",
        OnWorkerFailure::Cancel => "cancel",
    }
}

/// Parses a stored on-worker-failure policy.
fn on_worker_failure_from_text(text: &str) -> Result<OnWorkerFailure, RepoError> {
    match text {
        "requeue" => Ok(OnWorkerFailure::Requeue),
        "cancel" => Ok(OnWorkerFailure::Cancel),
        other => Err(RepoError::Corrupt(format!(
            "unknown on_worker_failure: {other:?}"
        ))),
    }
}

/// Stored text of a failure kind.
pub(crate) fn failure_kind_to_text(kind: FailureKind) -> &'static str {
    match kind {
        FailureKind::JobError => "job_error",
        FailureKind::BadPayload => "bad_payload",
        FailureKind::Panicked => "panicked",
        FailureKind::Internal => "internal",
        FailureKind::WorkerLost => "worker_lost",
    }
}

/// Parses a stored failure kind.
fn failure_kind_from_text(text: &str) -> Result<FailureKind, RepoError> {
    match text {
        "job_error" => Ok(FailureKind::JobError),
        "bad_payload" => Ok(FailureKind::BadPayload),
        "panicked" => Ok(FailureKind::Panicked),
        "internal" => Ok(FailureKind::Internal),
        "worker_lost" => Ok(FailureKind::WorkerLost),
        other => Err(RepoError::Corrupt(format!(
            "unknown failure kind: {other:?}"
        ))),
    }
}

/// Stored text of a cancel reason.
pub(crate) fn cancel_reason_to_text(reason: CancelReason) -> &'static str {
    match reason {
        CancelReason::WorkerFailure => "worker_failure",
    }
}

/// Parses a stored cancel reason.
fn cancel_reason_from_text(text: &str) -> Result<CancelReason, RepoError> {
    match text {
        "worker_failure" => Ok(CancelReason::WorkerFailure),
        other => Err(RepoError::Corrupt(format!(
            "unknown cancel reason: {other:?}"
        ))),
    }
}

/// The stored columns of a backoff: `(backoff_kind, backoff_initial_ms, backoff_factor,
/// backoff_max_ms)`.
///
/// `Fixed { delay_ms }` stores its delay in `backoff_initial_ms`; unused columns are `NULL`.
pub(crate) struct BackoffColumns {
    /// `backoff_kind` text.
    pub(crate) kind: &'static str,
    /// `backoff_initial_ms` (fixed delay or exponential initial delay).
    pub(crate) initial_ms: Option<i64>,
    /// `backoff_factor`.
    pub(crate) factor: Option<i64>,
    /// `backoff_max_ms`.
    pub(crate) max_ms: Option<i64>,
}

/// Converts a backoff to its stored columns.
pub(crate) fn backoff_to_columns(backoff: Backoff) -> Result<BackoffColumns, RepoError> {
    Ok(match backoff {
        Backoff::None => BackoffColumns {
            kind: "none",
            initial_ms: None,
            factor: None,
            max_ms: None,
        },
        Backoff::Fixed { delay_ms } => BackoffColumns {
            kind: "fixed",
            initial_ms: Some(to_stored_i64(delay_ms)?),
            factor: None,
            max_ms: None,
        },
        Backoff::Exponential {
            initial_ms,
            factor,
            max_ms,
        } => BackoffColumns {
            kind: "exponential",
            initial_ms: Some(to_stored_i64(initial_ms)?),
            factor: Some(i64::from(factor)),
            max_ms: Some(to_stored_i64(max_ms)?),
        },
    })
}

/// Returns the value of a column that must be set for the given backoff kind.
fn required(column: &str, kind: &str, value: Option<i64>) -> Result<i64, RepoError> {
    value.ok_or_else(|| RepoError::Corrupt(format!("{column} is NULL for {kind} backoff")))
}

/// Parses stored backoff columns.
fn backoff_from_columns(
    kind: &str,
    initial_ms: Option<i64>,
    factor: Option<i64>,
    max_ms: Option<i64>,
) -> Result<Backoff, RepoError> {
    match kind {
        "none" => Ok(Backoff::None),
        "fixed" => Ok(Backoff::Fixed {
            delay_ms: stored_u64(
                "backoff_initial_ms",
                required("backoff_initial_ms", kind, initial_ms)?,
            )?,
        }),
        "exponential" => Ok(Backoff::Exponential {
            initial_ms: stored_u64(
                "backoff_initial_ms",
                required("backoff_initial_ms", kind, initial_ms)?,
            )?,
            factor: stored_u32("backoff_factor", required("backoff_factor", kind, factor)?)?,
            max_ms: stored_u64("backoff_max_ms", required("backoff_max_ms", kind, max_ms)?)?,
        }),
        other => Err(RepoError::Corrupt(format!(
            "unknown backoff kind: {other:?}"
        ))),
    }
}

/// A full row of `arquebus_jobs`.
#[derive(sqlx::FromRow)]
pub(crate) struct JobRow {
    id: i64,
    name: String,
    payload: String,
    status: String,
    attempts: i64,
    run_at: i64,
    session_id: Option<String>,
    result: Option<String>,
    error: Option<String>,
    failure_kind: Option<String>,
    failure_message: Option<String>,
    cancel_reason: Option<String>,
    created_at: i64,
    finished_at: Option<i64>,
}

impl JobRow {
    /// Converts the row to a domain record.
    pub(crate) fn into_record(self) -> Result<JobRecord, RepoError> {
        Ok(JobRecord {
            id: JobId(self.id),
            name: self.name,
            payload: self.payload,
            status: status_from_text(&self.status)?,
            attempts: stored_u32("attempts", self.attempts)?,
            run_at: self.run_at,
            session_id: self.session_id,
            result: self.result,
            error: self.error,
            failure_kind: self
                .failure_kind
                .as_deref()
                .map(failure_kind_from_text)
                .transpose()?,
            failure_message: self.failure_message,
            cancel_reason: self
                .cancel_reason
                .as_deref()
                .map(cancel_reason_from_text)
                .transpose()?,
            created_at: self.created_at,
            finished_at: self.finished_at,
        })
    }
}

/// The columns of a running job returned by claim and the running-job queries.
#[derive(sqlx::FromRow)]
pub(crate) struct ClaimedRow {
    id: i64,
    name: String,
    payload: String,
    attempts: i64,
    lease: i64,
    session_id: Option<String>,
}

impl ClaimedRow {
    /// Converts the row to a claimed job. A running job must have a session id.
    pub(crate) fn into_claimed(self) -> Result<ClaimedJob, RepoError> {
        let session_id = self.session_id.ok_or_else(|| {
            RepoError::Corrupt(format!("running job {} has no session_id", self.id))
        })?;
        Ok(ClaimedJob {
            id: JobId(self.id),
            name: self.name,
            payload: self.payload,
            attempt: stored_u32("attempts", self.attempts)?,
            lease: stored_u64("lease", self.lease)?,
            session_id,
        })
    }
}

/// A full row of `arquebus_job_definitions`.
#[derive(sqlx::FromRow)]
pub(crate) struct DefinitionRow {
    name: String,
    kind: String,
    max_concurrency: i64,
    max_attempts: i64,
    backoff_kind: String,
    backoff_initial_ms: Option<i64>,
    backoff_factor: Option<i64>,
    backoff_max_ms: Option<i64>,
    on_worker_failure: String,
    updated_at: i64,
}

impl DefinitionRow {
    /// Converts the row to a domain definition.
    pub(crate) fn into_definition(self) -> Result<JobDefinition, RepoError> {
        Ok(JobDefinition {
            name: self.name,
            kind: kind_from_text(&self.kind)?,
            policy: JobPolicy {
                max_concurrency: stored_u32("max_concurrency", self.max_concurrency)?,
                retry: RetryPolicy {
                    max_attempts: NonZeroU32::new(stored_u32("max_attempts", self.max_attempts)?)
                        .ok_or_else(|| {
                        RepoError::Corrupt("max_attempts is 0".to_owned())
                    })?,
                    backoff: backoff_from_columns(
                        &self.backoff_kind,
                        self.backoff_initial_ms,
                        self.backoff_factor,
                        self.backoff_max_ms,
                    )?,
                },
                on_worker_failure: on_worker_failure_from_text(&self.on_worker_failure)?,
            },
            updated_at: self.updated_at,
        })
    }
}
