//! Private row types and conversions between domain values and their stored (text / integer) form.
//!
//! Every enum is mapped exhaustively in both directions; unknown stored text and out-of-range numbers
//! become [`RepoError::Corrupt`].

use std::num::NonZeroU32;

use arquebus_proto::{
    Backoff, CancelReason, FailureKind, JobKind, JobPolicy, OnWorkerFailure, RetryPolicy,
};
use arquebus_repo::{ClaimedJob, JobDefinition, JobId, JobRecord, JobStatus, RepoError};

/// Wraps a driver error as [`RepoError::Backend`].
pub(crate) fn backend<E>(error: E) -> RepoError
where
    E: std::error::Error + Send + Sync + 'static,
{
    RepoError::Backend(Box::new(error))
}

/// Converts a `u32` to the `i64` bound for integer parameters (Postgres has no unsigned types).
pub(crate) fn u32_param(value: u32) -> i64 {
    i64::from(value)
}

/// Converts a `u64` to an `i64` parameter for a `BIGINT` column.
pub(crate) fn u64_param(value: u64, field: &str) -> Result<i64, RepoError> {
    i64::try_from(value)
        .map_err(|_| RepoError::Corrupt(format!("{field} {value} is out of range for BIGINT")))
}

/// Converts a stored integer to `u32`.
fn to_u32(value: i64, field: &str) -> Result<u32, RepoError> {
    u32::try_from(value)
        .map_err(|_| RepoError::Corrupt(format!("{field} {value} is out of range for u32")))
}

/// Converts a stored integer to `u64`.
fn to_u64(value: i64, field: &str) -> Result<u64, RepoError> {
    u64::try_from(value)
        .map_err(|_| RepoError::Corrupt(format!("{field} {value} is out of range for u64")))
}

/// Returns a required stored value, or `Corrupt` when it is `NULL`.
fn required<T>(value: Option<T>, field: &str) -> Result<T, RepoError> {
    value.ok_or_else(|| RepoError::Corrupt(format!("{field} is NULL")))
}

/// Stored text of a [`JobStatus`].
pub(crate) fn status_text(status: JobStatus) -> &'static str {
    match status {
        JobStatus::Queued => "queued",
        JobStatus::Running => "running",
        JobStatus::Succeeded => "succeeded",
        JobStatus::Failed => "failed",
        JobStatus::Canceled => "canceled",
    }
}

/// Parses a stored [`JobStatus`].
fn status_from_text(text: &str) -> Result<JobStatus, RepoError> {
    match text {
        "queued" => Ok(JobStatus::Queued),
        "running" => Ok(JobStatus::Running),
        "succeeded" => Ok(JobStatus::Succeeded),
        "failed" => Ok(JobStatus::Failed),
        "canceled" => Ok(JobStatus::Canceled),
        other => Err(RepoError::Corrupt(format!("unknown job status {other:?}"))),
    }
}

/// Stored text of a [`JobKind`].
fn kind_text(kind: JobKind) -> &'static str {
    match kind {
        JobKind::Io => "io",
        JobKind::Cpu => "cpu",
    }
}

/// Parses a stored [`JobKind`].
fn kind_from_text(text: &str) -> Result<JobKind, RepoError> {
    match text {
        "io" => Ok(JobKind::Io),
        "cpu" => Ok(JobKind::Cpu),
        other => Err(RepoError::Corrupt(format!("unknown job kind {other:?}"))),
    }
}

/// Stored text of an [`OnWorkerFailure`].
fn on_worker_failure_text(value: OnWorkerFailure) -> &'static str {
    match value {
        OnWorkerFailure::Requeue => "requeue",
        OnWorkerFailure::Cancel => "cancel",
    }
}

/// Parses a stored [`OnWorkerFailure`].
fn on_worker_failure_from_text(text: &str) -> Result<OnWorkerFailure, RepoError> {
    match text {
        "requeue" => Ok(OnWorkerFailure::Requeue),
        "cancel" => Ok(OnWorkerFailure::Cancel),
        other => Err(RepoError::Corrupt(format!(
            "unknown on_worker_failure {other:?}"
        ))),
    }
}

/// Stored text of a [`FailureKind`].
pub(crate) fn failure_kind_text(kind: FailureKind) -> &'static str {
    match kind {
        FailureKind::JobError => "job_error",
        FailureKind::BadPayload => "bad_payload",
        FailureKind::Panicked => "panicked",
        FailureKind::Internal => "internal",
        FailureKind::WorkerLost => "worker_lost",
    }
}

/// Parses a stored [`FailureKind`].
fn failure_kind_from_text(text: &str) -> Result<FailureKind, RepoError> {
    match text {
        "job_error" => Ok(FailureKind::JobError),
        "bad_payload" => Ok(FailureKind::BadPayload),
        "panicked" => Ok(FailureKind::Panicked),
        "internal" => Ok(FailureKind::Internal),
        "worker_lost" => Ok(FailureKind::WorkerLost),
        other => Err(RepoError::Corrupt(format!(
            "unknown failure kind {other:?}"
        ))),
    }
}

/// Stored text of a [`CancelReason`].
pub(crate) fn cancel_reason_text(reason: CancelReason) -> &'static str {
    match reason {
        CancelReason::WorkerFailure => "worker_failure",
    }
}

/// Parses a stored [`CancelReason`].
fn cancel_reason_from_text(text: &str) -> Result<CancelReason, RepoError> {
    match text {
        "worker_failure" => Ok(CancelReason::WorkerFailure),
        other => Err(RepoError::Corrupt(format!(
            "unknown cancel reason {other:?}"
        ))),
    }
}

/// A row of `arquebus_jobs`.
#[derive(sqlx::FromRow)]
pub(crate) struct JobRow {
    id: i64,
    name: String,
    payload: String,
    status: String,
    attempts: i32,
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

impl TryFrom<JobRow> for JobRecord {
    type Error = RepoError;

    fn try_from(row: JobRow) -> Result<Self, Self::Error> {
        Ok(Self {
            id: JobId(row.id),
            status: status_from_text(&row.status)?,
            attempts: to_u32(i64::from(row.attempts), "attempts")?,
            failure_kind: row
                .failure_kind
                .as_deref()
                .map(failure_kind_from_text)
                .transpose()?,
            cancel_reason: row
                .cancel_reason
                .as_deref()
                .map(cancel_reason_from_text)
                .transpose()?,
            name: row.name,
            payload: row.payload,
            run_at: row.run_at,
            session_id: row.session_id,
            result: row.result,
            error: row.error,
            failure_message: row.failure_message,
            created_at: row.created_at,
            finished_at: row.finished_at,
        })
    }
}

/// The columns of a running job returned by `claim`, `running_for_session`, and `all_running`.
#[derive(sqlx::FromRow)]
pub(crate) struct ClaimedRow {
    id: i64,
    name: String,
    payload: String,
    attempts: i32,
    lease: i64,
    session_id: Option<String>,
}

impl TryFrom<ClaimedRow> for ClaimedJob {
    type Error = RepoError;

    fn try_from(row: ClaimedRow) -> Result<Self, Self::Error> {
        Ok(Self {
            id: JobId(row.id),
            attempt: to_u32(i64::from(row.attempts), "attempts")?,
            lease: to_u64(row.lease, "lease")?,
            session_id: required(row.session_id, "session_id of a running job")?,
            name: row.name,
            payload: row.payload,
        })
    }
}

/// A row of `arquebus_job_definitions`.
#[derive(sqlx::FromRow)]
pub(crate) struct DefinitionRow {
    name: String,
    kind: String,
    max_concurrency: i32,
    max_attempts: i32,
    backoff_kind: String,
    backoff_initial_ms: Option<i64>,
    backoff_factor: Option<i64>,
    backoff_max_ms: Option<i64>,
    on_worker_failure: String,
    updated_at: i64,
}

impl TryFrom<DefinitionRow> for JobDefinition {
    type Error = RepoError;

    fn try_from(row: DefinitionRow) -> Result<Self, Self::Error> {
        let backoff = match row.backoff_kind.as_str() {
            "none" => Backoff::None,
            "fixed" => Backoff::Fixed {
                delay_ms: to_u64(
                    required(row.backoff_initial_ms, "backoff_initial_ms")?,
                    "backoff_initial_ms",
                )?,
            },
            "exponential" => Backoff::Exponential {
                initial_ms: to_u64(
                    required(row.backoff_initial_ms, "backoff_initial_ms")?,
                    "backoff_initial_ms",
                )?,
                factor: to_u32(
                    required(row.backoff_factor, "backoff_factor")?,
                    "backoff_factor",
                )?,
                max_ms: to_u64(
                    required(row.backoff_max_ms, "backoff_max_ms")?,
                    "backoff_max_ms",
                )?,
            },
            other => {
                return Err(RepoError::Corrupt(format!(
                    "unknown backoff kind {other:?}"
                )));
            }
        };
        Ok(Self {
            name: row.name,
            kind: kind_from_text(&row.kind)?,
            policy: JobPolicy {
                max_concurrency: to_u32(i64::from(row.max_concurrency), "max_concurrency")?,
                retry: RetryPolicy {
                    max_attempts: NonZeroU32::new(to_u32(
                        i64::from(row.max_attempts),
                        "max_attempts",
                    )?)
                    .ok_or_else(|| RepoError::Corrupt("max_attempts is 0".to_owned()))?,
                    backoff,
                },
                on_worker_failure: on_worker_failure_from_text(&row.on_worker_failure)?,
            },
            updated_at: row.updated_at,
        })
    }
}

/// The bound parameters of a definition upsert, in stored form.
pub(crate) struct DefinitionParams {
    /// `kind` column.
    pub(crate) kind: &'static str,
    /// `max_concurrency` column.
    pub(crate) max_concurrency: i64,
    /// `max_attempts` column.
    pub(crate) max_attempts: i64,
    /// `backoff_kind` column.
    pub(crate) backoff_kind: &'static str,
    /// `backoff_initial_ms` column (`Fixed`: the delay; `Exponential`: the initial delay).
    pub(crate) backoff_initial_ms: Option<i64>,
    /// `backoff_factor` column (`Exponential` only).
    pub(crate) backoff_factor: Option<i64>,
    /// `backoff_max_ms` column (`Exponential` only).
    pub(crate) backoff_max_ms: Option<i64>,
    /// `on_worker_failure` column.
    pub(crate) on_worker_failure: &'static str,
}

impl DefinitionParams {
    /// Converts a definition to its stored form. Fails with `Corrupt` when a `u64` delay does not
    /// fit in `BIGINT`.
    pub(crate) fn new(def: &JobDefinition) -> Result<Self, RepoError> {
        let (backoff_kind, backoff_initial_ms, backoff_factor, backoff_max_ms) =
            match def.policy.retry.backoff {
                Backoff::None => ("none", None, None, None),
                Backoff::Fixed { delay_ms } => (
                    "fixed",
                    Some(u64_param(delay_ms, "backoff delay_ms")?),
                    None,
                    None,
                ),
                Backoff::Exponential {
                    initial_ms,
                    factor,
                    max_ms,
                } => (
                    "exponential",
                    Some(u64_param(initial_ms, "backoff initial_ms")?),
                    Some(u32_param(factor)),
                    Some(u64_param(max_ms, "backoff max_ms")?),
                ),
            };
        Ok(Self {
            kind: kind_text(def.kind),
            max_concurrency: u32_param(def.policy.max_concurrency),
            max_attempts: u32_param(def.policy.retry.max_attempts.get()),
            backoff_kind,
            backoff_initial_ms,
            backoff_factor,
            backoff_max_ms,
            on_worker_failure: on_worker_failure_text(def.policy.on_worker_failure),
        })
    }
}
