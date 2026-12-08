//! Storage traits implemented by the backends.
//!
//! # Fencing
//!
//! Every claim increments the job's `lease` counter and returns the new value in
//! [`ClaimedJob::lease`]. Refunds never decrement it, so `(id, lease)` identifies exactly one claim,
//! even when a refunded attempt reuses its attempt number.
//!
//! Every method that finishes or re-queues a running attempt takes the `(id, lease, session_id)` the
//! caller believes is current. The update applies only when the stored row matches
//! `id = id AND lease = lease AND session_id = session_id AND status = 'running'`; otherwise
//! nothing changes and the method returns `Ok(false)`. This lets the broker ignore late completions
//! from dead sessions and stale claims.

use std::future::Future;

use arquebus_proto::{CancelReason, FailureKind};

use crate::error::RepoError;
use crate::model::{ClaimedJob, JobDefinition, JobId, JobRecord, Millis, NewJob};

/// A storage backend: a cloneable handle (typically wrapping a connection pool) that opens units of
/// work.
pub trait Repo: Clone + Send + Sync + 'static {
    /// The unit-of-work type (one database transaction).
    type Uow: UnitOfWork;

    /// Begins a unit of work (one database transaction).
    fn begin(&self) -> impl Future<Output = Result<Self::Uow, RepoError>> + Send;

    /// Runs the backend's embedded migrations. arquebus requires a dedicated database.
    fn migrate(&self) -> impl Future<Output = Result<(), RepoError>> + Send;
}

/// One database transaction. All reads and writes of one service operation go through it; the caller
/// then commits or rolls back.
///
/// Dropping a unit of work without committing rolls it back.
pub trait UnitOfWork: JobStore + DefinitionStore + Send {
    /// Commits the transaction.
    fn commit(self) -> impl Future<Output = Result<(), RepoError>> + Send;

    /// Rolls the transaction back.
    fn rollback(self) -> impl Future<Output = Result<(), RepoError>> + Send;
}

/// Access to stored job definitions (`arquebus_job_definitions`).
pub trait DefinitionStore {
    /// Returns the definition stored for `name`, if any.
    fn get_definition(
        &mut self,
        name: &str,
    ) -> impl Future<Output = Result<Option<JobDefinition>, RepoError>> + Send;

    /// Inserts the definition, or overwrites the one stored under the same name.
    fn upsert_definition(
        &mut self,
        def: &JobDefinition,
    ) -> impl Future<Output = Result<(), RepoError>> + Send;
}

/// Access to stored jobs (`arquebus_jobs`).
pub trait JobStore {
    /// Inserts a job as `queued` with `attempts = 0` and returns its database-generated id.
    fn insert_job(&mut self, job: &NewJob)
    -> impl Future<Output = Result<JobId, RepoError>> + Send;

    /// Returns the job with `id`, or `None` if it never existed or was removed by cleanup.
    fn get_job(
        &mut self,
        id: JobId,
    ) -> impl Future<Output = Result<Option<JobRecord>, RepoError>> + Send;

    /// Claims up to `limit` jobs named `name` that are `queued` with `run_at <= now`, oldest
    /// `run_at` first (ties by id).
    ///
    /// Transition: `queued → running`; `attempts` and `lease` are incremented and `session_id` set.
    /// The returned `ClaimedJob::attempt` is the new `attempts` value and `ClaimedJob::lease` the new
    /// `lease` value.
    fn claim(
        &mut self,
        name: &str,
        limit: u32,
        now: Millis,
        session_id: &str,
    ) -> impl Future<Output = Result<Vec<ClaimedJob>, RepoError>> + Send;

    /// Transition: `running → succeeded`; stores `result` (JSON text), sets `finished_at = now`, and
    /// clears `session_id`.
    ///
    /// Fenced (see module docs): returns `false` and changes nothing when the claim is stale.
    fn mark_succeeded(
        &mut self,
        id: JobId,
        lease: u64,
        session_id: &str,
        result: &str,
        now: Millis,
    ) -> impl Future<Output = Result<bool, RepoError>> + Send;

    /// Transition: `running → failed`; stores `kind`, `error` (JSON text), and `message`, sets
    /// `finished_at = now`, and clears `session_id`.
    ///
    /// Fenced (see module docs): returns `false` and changes nothing when the claim is stale.
    #[allow(clippy::too_many_arguments)]
    fn mark_failed(
        &mut self,
        id: JobId,
        lease: u64,
        session_id: &str,
        kind: FailureKind,
        error: Option<&str>,
        message: Option<&str>,
        now: Millis,
    ) -> impl Future<Output = Result<bool, RepoError>> + Send;

    /// Transition: `running → canceled`; stores `reason`, sets `finished_at = now`, and clears
    /// `session_id`.
    ///
    /// Fenced (see module docs): returns `false` and changes nothing when the claim is stale.
    fn mark_canceled(
        &mut self,
        id: JobId,
        lease: u64,
        session_id: &str,
        reason: CancelReason,
        now: Millis,
    ) -> impl Future<Output = Result<bool, RepoError>> + Send;

    /// Transition: `running → queued` at `run_at`; clears `session_id`.
    ///
    /// When `last_error` is `Some`, its kind, error, and message are stored as the job's last
    /// failure. When `refund_attempt` is `true`, `attempts` is decremented so the attempt does not
    /// count (used for jobs the worker never received). `lease` is never decremented.
    ///
    /// Fenced (see module docs): returns `false` and changes nothing when the claim is stale.
    fn requeue(
        &mut self,
        id: JobId,
        lease: u64,
        session_id: &str,
        run_at: Millis,
        last_error: Option<LastError<'_>>,
        refund_attempt: bool,
    ) -> impl Future<Output = Result<bool, RepoError>> + Send;

    /// Returns every `running` job held by `session_id`.
    fn running_for_session(
        &mut self,
        session_id: &str,
    ) -> impl Future<Output = Result<Vec<ClaimedJob>, RepoError>> + Send;

    /// Returns every `running` job, across all sessions (used for recovery on broker start).
    fn all_running(&mut self) -> impl Future<Output = Result<Vec<ClaimedJob>, RepoError>> + Send;

    /// Deletes jobs in a final status (`succeeded`, `failed`, `canceled`) whose `finished_at` is
    /// earlier than `before`. Returns the number of deleted jobs.
    fn delete_finished_before(
        &mut self,
        before: Millis,
    ) -> impl Future<Output = Result<u64, RepoError>> + Send;
}

/// The failure of an attempt that is being re-queued, stored as the job's last error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LastError<'a> {
    /// Failure kind.
    pub kind: FailureKind,
    /// Error value as JSON text, if any.
    pub error: Option<&'a str>,
    /// Human-readable message, if any.
    pub message: Option<&'a str>,
}
