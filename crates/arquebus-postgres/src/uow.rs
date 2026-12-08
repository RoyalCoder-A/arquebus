//! The `PostgreSQL` [`UnitOfWork`]: one transaction implementing the job and definition stores.

use arquebus_proto::{CancelReason, FailureKind};
use arquebus_repo::{
    ClaimedJob, DefinitionStore, JobDefinition, JobId, JobRecord, JobStatus, JobStore, LastError,
    Millis, NewJob, RepoError, UnitOfWork,
};
use sqlx::{Postgres, Transaction};

use crate::rows::{
    ClaimedRow, DefinitionParams, DefinitionRow, JobRow, backend, cancel_reason_text,
    failure_kind_text, status_text, u32_param, u64_param,
};

/// One `PostgreSQL` transaction. Obtained from [`PostgresDb`](crate::PostgresDb) via `Repo::begin`.
///
/// Dropping it without calling `commit` rolls the transaction back.
#[derive(Debug)]
pub struct PostgresUow {
    tx: Transaction<'static, Postgres>,
}

impl PostgresUow {
    /// Wraps an open transaction.
    pub(crate) fn new(tx: Transaction<'static, Postgres>) -> Self {
        Self { tx }
    }
}

impl UnitOfWork for PostgresUow {
    async fn commit(self) -> Result<(), RepoError> {
        self.tx.commit().await.map_err(backend)
    }

    async fn rollback(self) -> Result<(), RepoError> {
        self.tx.rollback().await.map_err(backend)
    }
}

impl DefinitionStore for PostgresUow {
    async fn get_definition(&mut self, name: &str) -> Result<Option<JobDefinition>, RepoError> {
        let row: Option<DefinitionRow> = sqlx::query_as(
            "SELECT name, kind, max_concurrency, max_attempts, backoff_kind, backoff_initial_ms, \
             backoff_factor, backoff_max_ms, on_worker_failure, updated_at \
             FROM arquebus_job_definitions WHERE name = $1",
        )
        .bind(name)
        .fetch_optional(&mut *self.tx)
        .await
        .map_err(backend)?;
        row.map(JobDefinition::try_from).transpose()
    }

    async fn upsert_definition(&mut self, def: &JobDefinition) -> Result<(), RepoError> {
        let params = DefinitionParams::new(def)?;
        sqlx::query(
            "INSERT INTO arquebus_job_definitions (name, kind, max_concurrency, max_attempts, \
             backoff_kind, backoff_initial_ms, backoff_factor, backoff_max_ms, on_worker_failure, \
             updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
             ON CONFLICT (name) DO UPDATE SET kind = EXCLUDED.kind, \
             max_concurrency = EXCLUDED.max_concurrency, max_attempts = EXCLUDED.max_attempts, \
             backoff_kind = EXCLUDED.backoff_kind, \
             backoff_initial_ms = EXCLUDED.backoff_initial_ms, \
             backoff_factor = EXCLUDED.backoff_factor, backoff_max_ms = EXCLUDED.backoff_max_ms, \
             on_worker_failure = EXCLUDED.on_worker_failure, updated_at = EXCLUDED.updated_at",
        )
        .bind(def.name.as_str())
        .bind(params.kind)
        .bind(params.max_concurrency)
        .bind(params.max_attempts)
        .bind(params.backoff_kind)
        .bind(params.backoff_initial_ms)
        .bind(params.backoff_factor)
        .bind(params.backoff_max_ms)
        .bind(params.on_worker_failure)
        .bind(def.updated_at)
        .execute(&mut *self.tx)
        .await
        .map_err(backend)?;
        Ok(())
    }
}

impl JobStore for PostgresUow {
    async fn insert_job(&mut self, job: &NewJob) -> Result<JobId, RepoError> {
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO arquebus_jobs (name, payload, status, attempts, run_at, created_at) \
             VALUES ($1, $2, $3, 0, $4, $5) RETURNING id",
        )
        .bind(job.name.as_str())
        .bind(job.payload.as_str())
        .bind(status_text(JobStatus::Queued))
        .bind(job.run_at)
        .bind(job.created_at)
        .fetch_one(&mut *self.tx)
        .await
        .map_err(backend)?;
        Ok(JobId(id))
    }

    async fn get_job(&mut self, id: JobId) -> Result<Option<JobRecord>, RepoError> {
        let row: Option<JobRow> = sqlx::query_as(
            "SELECT id, name, payload, status, attempts, run_at, session_id, result, error, \
             failure_kind, failure_message, cancel_reason, created_at, finished_at \
             FROM arquebus_jobs WHERE id = $1",
        )
        .bind(id.0)
        .fetch_optional(&mut *self.tx)
        .await
        .map_err(backend)?;
        row.map(JobRecord::try_from).transpose()
    }

    async fn claim(
        &mut self,
        name: &str,
        limit: u32,
        now: Millis,
        session_id: &str,
    ) -> Result<Vec<ClaimedJob>, RepoError> {
        let rows: Vec<ClaimedRow> = sqlx::query_as(
            "UPDATE arquebus_jobs SET status = 'running', attempts = attempts + 1, \
             lease = lease + 1, session_id = $4 \
             WHERE id IN (SELECT id FROM arquebus_jobs \
             WHERE name = $1 AND status = 'queued' AND run_at <= $3 \
             ORDER BY run_at, id LIMIT $2 FOR UPDATE SKIP LOCKED) \
             RETURNING id, name, payload, attempts, lease, session_id",
        )
        .bind(name)
        .bind(u32_param(limit))
        .bind(now)
        .bind(session_id)
        .fetch_all(&mut *self.tx)
        .await
        .map_err(backend)?;
        rows.into_iter().map(ClaimedJob::try_from).collect()
    }

    async fn mark_succeeded(
        &mut self,
        id: JobId,
        lease: u64,
        session_id: &str,
        result: &str,
        now: Millis,
    ) -> Result<bool, RepoError> {
        let done = sqlx::query(
            "UPDATE arquebus_jobs SET status = 'succeeded', result = $4, finished_at = $5, \
             session_id = NULL \
             WHERE id = $1 AND lease = $2 AND session_id = $3 AND status = 'running'",
        )
        .bind(id.0)
        .bind(u64_param(lease, "lease")?)
        .bind(session_id)
        .bind(result)
        .bind(now)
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
        let done = sqlx::query(
            "UPDATE arquebus_jobs SET status = 'failed', failure_kind = $4, error = $5, \
             failure_message = $6, finished_at = $7, session_id = NULL \
             WHERE id = $1 AND lease = $2 AND session_id = $3 AND status = 'running'",
        )
        .bind(id.0)
        .bind(u64_param(lease, "lease")?)
        .bind(session_id)
        .bind(failure_kind_text(kind))
        .bind(error)
        .bind(message)
        .bind(now)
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
        let done = sqlx::query(
            "UPDATE arquebus_jobs SET status = 'canceled', cancel_reason = $4, finished_at = $5, \
             session_id = NULL \
             WHERE id = $1 AND lease = $2 AND session_id = $3 AND status = 'running'",
        )
        .bind(id.0)
        .bind(u64_param(lease, "lease")?)
        .bind(session_id)
        .bind(cancel_reason_text(reason))
        .bind(now)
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
        let done = match last_error {
            Some(last) => sqlx::query(
                "UPDATE arquebus_jobs SET status = 'queued', run_at = $4, session_id = NULL, \
                 attempts = CASE WHEN $5 THEN attempts - 1 ELSE attempts END, \
                 failure_kind = $6, error = $7, failure_message = $8 \
                 WHERE id = $1 AND lease = $2 AND session_id = $3 AND status = 'running'",
            )
            .bind(id.0)
            .bind(u64_param(lease, "lease")?)
            .bind(session_id)
            .bind(run_at)
            .bind(refund_attempt)
            .bind(failure_kind_text(last.kind))
            .bind(last.error)
            .bind(last.message)
            .execute(&mut *self.tx)
            .await
            .map_err(backend)?,
            None => sqlx::query(
                "UPDATE arquebus_jobs SET status = 'queued', run_at = $4, session_id = NULL, \
                 attempts = CASE WHEN $5 THEN attempts - 1 ELSE attempts END \
                 WHERE id = $1 AND lease = $2 AND session_id = $3 AND status = 'running'",
            )
            .bind(id.0)
            .bind(u64_param(lease, "lease")?)
            .bind(session_id)
            .bind(run_at)
            .bind(refund_attempt)
            .execute(&mut *self.tx)
            .await
            .map_err(backend)?,
        };
        Ok(done.rows_affected() > 0)
    }

    async fn running_for_session(
        &mut self,
        session_id: &str,
    ) -> Result<Vec<ClaimedJob>, RepoError> {
        let rows: Vec<ClaimedRow> = sqlx::query_as(
            "SELECT id, name, payload, attempts, lease, session_id FROM arquebus_jobs \
             WHERE session_id = $1 AND status = 'running' ORDER BY id",
        )
        .bind(session_id)
        .fetch_all(&mut *self.tx)
        .await
        .map_err(backend)?;
        rows.into_iter().map(ClaimedJob::try_from).collect()
    }

    async fn all_running(&mut self) -> Result<Vec<ClaimedJob>, RepoError> {
        let rows: Vec<ClaimedRow> = sqlx::query_as(
            "SELECT id, name, payload, attempts, lease, session_id FROM arquebus_jobs \
             WHERE status = 'running' ORDER BY id",
        )
        .fetch_all(&mut *self.tx)
        .await
        .map_err(backend)?;
        rows.into_iter().map(ClaimedJob::try_from).collect()
    }

    async fn delete_finished_before(&mut self, before: Millis) -> Result<u64, RepoError> {
        let done = sqlx::query(
            "DELETE FROM arquebus_jobs \
             WHERE status IN ('succeeded', 'failed', 'canceled') AND finished_at < $1",
        )
        .bind(before)
        .execute(&mut *self.tx)
        .await
        .map_err(backend)?;
        Ok(done.rows_affected())
    }
}
