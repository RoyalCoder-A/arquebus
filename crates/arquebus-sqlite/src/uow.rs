//! The `SQLite` unit of work: one transaction.

use arquebus_proto::{CancelReason, FailureKind};
use arquebus_repo::{
    ClaimedJob, DefinitionStore, JobDefinition, JobId, JobRecord, JobStatus, JobStore, LastError,
    Millis, NewJob, RepoError, UnitOfWork,
};
use sqlx::{Sqlite, Transaction};
use tokio::sync::OwnedMutexGuard;

use crate::rows::{
    ClaimedRow, DefinitionRow, JobRow, backend, backoff_to_columns, cancel_reason_to_text,
    failure_kind_to_text, kind_to_text, on_worker_failure_to_text, status_to_text, to_stored_i64,
};

/// One `SQLite` transaction (started with `BEGIN IMMEDIATE`).
///
/// Each [`SqliteDb`](crate::SqliteDb) runs one unit of work at a time: a `SqliteUow` holds that
/// database's write gate for its whole life and releases it when it is committed, rolled back or
/// dropped.
///
/// Dropping it without calling [`UnitOfWork::commit`] rolls the transaction back.
#[derive(Debug)]
pub struct SqliteUow {
    // Declared before `_gate` so the transaction is dropped (and its rollback queued) before the
    // gate opens for the next unit of work.
    tx: Transaction<'static, Sqlite>,
    _gate: OwnedMutexGuard<()>,
}

impl SqliteUow {
    /// Wraps an open transaction together with the write-gate guard it runs under.
    pub(crate) fn new(tx: Transaction<'static, Sqlite>, gate: OwnedMutexGuard<()>) -> Self {
        Self { tx, _gate: gate }
    }
}

/// Fencing condition shared by every statement that finishes or re-queues a running attempt.
/// Binds: id, lease, session id.
macro_rules! fenced {
    () => {
        " WHERE id = ? AND lease = ? AND session_id = ? AND status = 'running'"
    };
}

const SELECT_JOB: &str = "SELECT id, name, payload, status, attempts, run_at, session_id, result, \
     error, failure_kind, failure_message, cancel_reason, created_at, finished_at \
     FROM arquebus_jobs WHERE id = ?";

const CLAIM: &str = "UPDATE arquebus_jobs SET status = 'running', attempts = attempts + 1, \
     lease = lease + 1, session_id = ? \
     WHERE id IN (SELECT id FROM arquebus_jobs WHERE name = ? AND status = 'queued' \
     AND run_at <= ? ORDER BY run_at, id LIMIT ?) \
     RETURNING id, name, payload, attempts, lease, session_id";

const MARK_SUCCEEDED: &str = concat!(
    "UPDATE arquebus_jobs SET status = 'succeeded', result = ?, finished_at = ?, \
     session_id = NULL",
    fenced!()
);

const MARK_FAILED: &str = concat!(
    "UPDATE arquebus_jobs SET status = 'failed', failure_kind = ?, error = ?, \
     failure_message = ?, finished_at = ?, session_id = NULL",
    fenced!()
);

const MARK_CANCELED: &str = concat!(
    "UPDATE arquebus_jobs SET status = 'canceled', cancel_reason = ?, finished_at = ?, \
     session_id = NULL",
    fenced!()
);

/// Re-queue storing a new last error. Binds: `run_at`, refund (bool), `failure_kind`, error, message,
/// then the fence.
const REQUEUE_WITH_ERROR: &str = concat!(
    "UPDATE arquebus_jobs SET status = 'queued', run_at = ?, \
     attempts = CASE WHEN ? THEN attempts - 1 ELSE attempts END, \
     session_id = NULL, failure_kind = ?, error = ?, failure_message = ?",
    fenced!()
);

/// Re-queue leaving the stored last error unchanged. Binds: `run_at`, refund (bool), then the fence.
const REQUEUE_KEEP_ERROR: &str = concat!(
    "UPDATE arquebus_jobs SET status = 'queued', run_at = ?, \
     attempts = CASE WHEN ? THEN attempts - 1 ELSE attempts END, \
     session_id = NULL",
    fenced!()
);

const RUNNING_FOR_SESSION: &str = "SELECT id, name, payload, attempts, lease, session_id \
     FROM arquebus_jobs WHERE status = 'running' AND session_id = ? ORDER BY id";

const ALL_RUNNING: &str = "SELECT id, name, payload, attempts, lease, session_id \
     FROM arquebus_jobs WHERE status = 'running' ORDER BY id";

const DELETE_FINISHED_BEFORE: &str = "DELETE FROM arquebus_jobs \
     WHERE status IN ('succeeded', 'failed', 'canceled') AND finished_at < ?";

const SELECT_DEFINITION: &str = "SELECT name, kind, max_concurrency, max_attempts, backoff_kind, \
     backoff_initial_ms, backoff_factor, backoff_max_ms, on_worker_failure, updated_at \
     FROM arquebus_job_definitions WHERE name = ?";

const UPSERT_DEFINITION: &str = "INSERT INTO arquebus_job_definitions \
     (name, kind, max_concurrency, max_attempts, backoff_kind, backoff_initial_ms, \
     backoff_factor, backoff_max_ms, on_worker_failure, updated_at) \
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
     ON CONFLICT (name) DO UPDATE SET kind = excluded.kind, \
     max_concurrency = excluded.max_concurrency, max_attempts = excluded.max_attempts, \
     backoff_kind = excluded.backoff_kind, backoff_initial_ms = excluded.backoff_initial_ms, \
     backoff_factor = excluded.backoff_factor, backoff_max_ms = excluded.backoff_max_ms, \
     on_worker_failure = excluded.on_worker_failure, updated_at = excluded.updated_at";

impl UnitOfWork for SqliteUow {
    async fn commit(self) -> Result<(), RepoError> {
        self.tx.commit().await.map_err(backend)
    }

    async fn rollback(self) -> Result<(), RepoError> {
        self.tx.rollback().await.map_err(backend)
    }
}

impl DefinitionStore for SqliteUow {
    async fn get_definition(&mut self, name: &str) -> Result<Option<JobDefinition>, RepoError> {
        sqlx::query_as::<_, DefinitionRow>(SELECT_DEFINITION)
            .bind(name)
            .fetch_optional(&mut *self.tx)
            .await
            .map_err(backend)?
            .map(DefinitionRow::into_definition)
            .transpose()
    }

    async fn upsert_definition(&mut self, def: &JobDefinition) -> Result<(), RepoError> {
        let backoff = backoff_to_columns(def.policy.retry.backoff)?;
        sqlx::query(UPSERT_DEFINITION)
            .bind(def.name.as_str())
            .bind(kind_to_text(def.kind))
            .bind(i64::from(def.policy.max_concurrency))
            .bind(i64::from(def.policy.retry.max_attempts.get()))
            .bind(backoff.kind)
            .bind(backoff.initial_ms)
            .bind(backoff.factor)
            .bind(backoff.max_ms)
            .bind(on_worker_failure_to_text(def.policy.on_worker_failure))
            .bind(def.updated_at)
            .execute(&mut *self.tx)
            .await
            .map_err(backend)?;
        Ok(())
    }
}

impl JobStore for SqliteUow {
    async fn insert_job(&mut self, job: &NewJob) -> Result<JobId, RepoError> {
        let id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO arquebus_jobs (name, payload, status, attempts, run_at, created_at) \
             VALUES (?, ?, ?, 0, ?, ?) RETURNING id",
        )
        .bind(job.name.as_str())
        .bind(job.payload.as_str())
        .bind(status_to_text(JobStatus::Queued))
        .bind(job.run_at)
        .bind(job.created_at)
        .fetch_one(&mut *self.tx)
        .await
        .map_err(backend)?;
        Ok(JobId(id))
    }

    async fn get_job(&mut self, id: JobId) -> Result<Option<JobRecord>, RepoError> {
        sqlx::query_as::<_, JobRow>(SELECT_JOB)
            .bind(id.0)
            .fetch_optional(&mut *self.tx)
            .await
            .map_err(backend)?
            .map(JobRow::into_record)
            .transpose()
    }

    async fn claim(
        &mut self,
        name: &str,
        limit: u32,
        now: Millis,
        session_id: &str,
    ) -> Result<Vec<ClaimedJob>, RepoError> {
        sqlx::query_as::<_, ClaimedRow>(CLAIM)
            .bind(session_id)
            .bind(name)
            .bind(now)
            .bind(i64::from(limit))
            .fetch_all(&mut *self.tx)
            .await
            .map_err(backend)?
            .into_iter()
            .map(ClaimedRow::into_claimed)
            .collect()
    }

    async fn mark_succeeded(
        &mut self,
        id: JobId,
        lease: u64,
        session_id: &str,
        result: &str,
        now: Millis,
    ) -> Result<bool, RepoError> {
        let done = sqlx::query(MARK_SUCCEEDED)
            .bind(result)
            .bind(now)
            .bind(id.0)
            .bind(to_stored_i64(lease)?)
            .bind(session_id)
            .execute(&mut *self.tx)
            .await
            .map_err(backend)?;
        Ok(done.rows_affected() > 0)
    }

    async fn mark_failed(
        &mut self,
        id: JobId,
        lease: u64,
        session_id: &str,
        kind: FailureKind,
        error: Option<&str>,
        message: Option<&str>,
        now: Millis,
    ) -> Result<bool, RepoError> {
        let done = sqlx::query(MARK_FAILED)
            .bind(failure_kind_to_text(kind))
            .bind(error)
            .bind(message)
            .bind(now)
            .bind(id.0)
            .bind(to_stored_i64(lease)?)
            .bind(session_id)
            .execute(&mut *self.tx)
            .await
            .map_err(backend)?;
        Ok(done.rows_affected() > 0)
    }

    async fn mark_canceled(
        &mut self,
        id: JobId,
        lease: u64,
        session_id: &str,
        reason: CancelReason,
        now: Millis,
    ) -> Result<bool, RepoError> {
        let done = sqlx::query(MARK_CANCELED)
            .bind(cancel_reason_to_text(reason))
            .bind(now)
            .bind(id.0)
            .bind(to_stored_i64(lease)?)
            .bind(session_id)
            .execute(&mut *self.tx)
            .await
            .map_err(backend)?;
        Ok(done.rows_affected() > 0)
    }

    async fn requeue(
        &mut self,
        id: JobId,
        lease: u64,
        session_id: &str,
        run_at: Millis,
        last_error: Option<LastError<'_>>,
        refund_attempt: bool,
    ) -> Result<bool, RepoError> {
        let query = match last_error {
            Some(last) => sqlx::query(REQUEUE_WITH_ERROR)
                .bind(run_at)
                .bind(refund_attempt)
                .bind(failure_kind_to_text(last.kind))
                .bind(last.error)
                .bind(last.message),
            None => sqlx::query(REQUEUE_KEEP_ERROR)
                .bind(run_at)
                .bind(refund_attempt),
        };
        let done = query
            .bind(id.0)
            .bind(to_stored_i64(lease)?)
            .bind(session_id)
            .execute(&mut *self.tx)
            .await
            .map_err(backend)?;
        Ok(done.rows_affected() > 0)
    }

    async fn running_for_session(
        &mut self,
        session_id: &str,
    ) -> Result<Vec<ClaimedJob>, RepoError> {
        sqlx::query_as::<_, ClaimedRow>(RUNNING_FOR_SESSION)
            .bind(session_id)
            .fetch_all(&mut *self.tx)
            .await
            .map_err(backend)?
            .into_iter()
            .map(ClaimedRow::into_claimed)
            .collect()
    }

    async fn all_running(&mut self) -> Result<Vec<ClaimedJob>, RepoError> {
        sqlx::query_as::<_, ClaimedRow>(ALL_RUNNING)
            .fetch_all(&mut *self.tx)
            .await
            .map_err(backend)?
            .into_iter()
            .map(ClaimedRow::into_claimed)
            .collect()
    }

    async fn delete_finished_before(&mut self, before: Millis) -> Result<u64, RepoError> {
        let done = sqlx::query(DELETE_FINISHED_BEFORE)
            .bind(before)
            .execute(&mut *self.tx)
            .await
            .map_err(backend)?;
        Ok(done.rows_affected())
    }
}
