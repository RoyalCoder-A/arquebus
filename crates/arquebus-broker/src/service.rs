//! Service layer: every broker operation on storage runs as one unit of work
//! (`begin → … → commit`, rolled back on error).
//!
//! Operations return the final [`JobState`]s they produced so the caller can notify waiters after
//! the commit.

use std::collections::HashMap;

use arquebus_proto::{
    AttemptOutcome, BrokerToWorker, CancelReason, FailureKind, HeldJob, JobDeclaration, JobPolicy,
    JobState, OnWorkerFailure, RetryPolicy,
};
use arquebus_repo::{
    ClaimedJob, JobDefinition, JobId, JobRecord, JobStatus, JobStore, LastError, Millis, NewJob,
    Repo, RepoError, UnitOfWork,
};
use serde_json::Value;

use crate::clock::{after, now_ms};

/// Result of [`Service::declare`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DeclareOutcome {
    /// No conflict; all definitions were upserted.
    Accepted,
    /// A declaration conflicts with a live session's; nothing was stored. Holds the
    /// human-readable rejection reason.
    Conflict(String),
}

/// Result of [`Service::complete`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Completion {
    /// The job reached this final state; notify its waiters. Send `Ack`.
    Final(JobState),
    /// The attempt failed and the job was re-queued for another attempt. Send `Ack`.
    Requeued,
    /// The claim was not current (dead session, stale lease, or unknown job); nothing changed.
    /// Send `Ack` so the worker forgets it.
    Stale,
    /// The outcome variant is not known to this broker; nothing changed. Treat as a protocol
    /// violation (no `Ack`).
    Unsupported,
}

/// Identifies one running claim for fenced updates, with its attempt number (used for the retry
/// decision and for reporting; the fence itself is `(id, lease, session)`).
#[derive(Clone, Copy)]
struct Fence<'a> {
    id: JobId,
    lease: u64,
    attempt: u32,
    session: &'a str,
}

/// A failed attempt as reported by the worker (or synthesized for a lost worker).
struct Failure {
    kind: FailureKind,
    error: Option<Value>,
    message: Option<String>,
}

/// Storage operations of the broker, generic over the backend.
#[derive(Clone)]
pub(crate) struct Service<R> {
    repo: R,
}

impl<R: Repo> Service<R> {
    /// Wraps a storage backend.
    pub(crate) fn new(repo: R) -> Self {
        Self { repo }
    }

    /// R3: rejects `jobs` if any of them conflicts (kind or policy differs) with a declaration of
    /// the same name in `live` (declarations of live sessions); otherwise upserts every definition.
    pub(crate) async fn declare(
        &self,
        jobs: &[JobDeclaration],
        live: &[JobDeclaration],
    ) -> Result<DeclareOutcome, RepoError> {
        if let Some(reason) = find_conflict(jobs, live) {
            return Ok(DeclareOutcome::Conflict(reason));
        }
        let now = now_ms();
        let mut uow = self.repo.begin().await?;
        let result = upsert_definitions(&mut uow, jobs, now).await;
        finish(uow, result).await?;
        Ok(DeclareOutcome::Accepted)
    }

    /// Inserts a queued job (unknown names are accepted) and returns its id.
    pub(crate) async fn submit(&self, name: &str, payload: &Value) -> Result<JobId, RepoError> {
        let now = now_ms();
        let job = NewJob {
            name: name.to_owned(),
            payload: payload.to_string(),
            run_at: now,
            created_at: now,
        };
        let mut uow = self.repo.begin().await?;
        let result = uow.insert_job(&job).await;
        finish(uow, result).await
    }

    /// Claims up to `limit` due jobs named `name` for `session_id` and returns the `Assign`
    /// messages to send.
    pub(crate) async fn claim(
        &self,
        name: &str,
        limit: u32,
        session_id: &str,
    ) -> Result<Vec<BrokerToWorker>, RepoError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let now = now_ms();
        let mut uow = self.repo.begin().await?;
        let result = claim_in(&mut uow, name, limit, now, session_id).await;
        finish(uow, result).await
    }

    /// Applies a worker's `Complete` for the claim `(job_id, lease)`: `Ok` → succeeded; a
    /// retryable `Err` or `Panicked` with attempts left → re-queued at
    /// `now + backoff.delay(attempt)`; otherwise failed with the outcome's kind. A stale claim
    /// changes nothing.
    ///
    /// The attempt number used for the retry decision is the stored one, not the worker's.
    pub(crate) async fn complete(
        &self,
        job_id: JobId,
        lease: u64,
        session_id: &str,
        outcome: AttemptOutcome,
    ) -> Result<Completion, RepoError> {
        let now = now_ms();
        let mut uow = self.repo.begin().await?;
        let result = complete_in(&mut uow, job_id, lease, session_id, outcome, now).await;
        finish(uow, result).await
    }

    /// Handles the death of `session_id`: each of its running jobs is canceled
    /// (`OnWorkerFailure::Cancel`) or re-queued with backoff / failed as `WorkerLost` when no
    /// attempts are left (`OnWorkerFailure::Requeue`, also used when the definition is missing).
    ///
    /// Returns the final states produced.
    pub(crate) async fn worker_failed(
        &self,
        session_id: &str,
    ) -> Result<Vec<(JobId, JobState)>, RepoError> {
        let now = now_ms();
        let mut uow = self.repo.begin().await?;
        let result = match uow.running_for_session(session_id).await {
            Ok(jobs) => fail_lost_jobs(&mut uow, jobs, now).await,
            Err(e) => Err(e),
        };
        finish(uow, result).await
    }

    /// R4: re-queues at once, with the attempt refunded, every running job of `session_id` whose
    /// claim `(job_id, lease)` is not in `held`. Returns how many jobs were re-queued.
    pub(crate) async fn resume(
        &self,
        session_id: &str,
        held: &[HeldJob],
    ) -> Result<usize, RepoError> {
        let now = now_ms();
        let mut uow = self.repo.begin().await?;
        let result = resume_in(&mut uow, session_id, held, now).await;
        finish(uow, result).await
    }

    /// R9: the dispatcher claimed `(job_id, lease)` for `session_id` but could not hand the
    /// `Assign` to the session's connection, so the worker never received it. Re-queues the job at
    /// once (`run_at = now`) with the attempt refunded and the last error left unchanged.
    ///
    /// Fenced on `(job_id, lease, session_id, running)`; returns `false` if the claim is no longer
    /// current.
    pub(crate) async fn unassign(
        &self,
        job_id: JobId,
        lease: u64,
        session_id: &str,
    ) -> Result<bool, RepoError> {
        let now = now_ms();
        let mut uow = self.repo.begin().await?;
        let result = uow
            .requeue(job_id, lease, session_id, now, None, true)
            .await;
        finish(uow, result).await
    }

    /// Current state of a job; `NotFound` if it never existed or was removed.
    pub(crate) async fn get(&self, job_id: JobId) -> Result<JobState, RepoError> {
        let mut uow = self.repo.begin().await?;
        let result = match uow.get_job(job_id).await {
            Ok(Some(record)) => record_state(&record),
            Ok(None) => Ok(JobState::NotFound),
            Err(e) => Err(e),
        };
        finish(uow, result).await
    }

    /// Broker start: every leftover running job is handled as a worker failure of its session.
    /// Returns the final states produced.
    pub(crate) async fn recover_on_start(&self) -> Result<Vec<(JobId, JobState)>, RepoError> {
        let now = now_ms();
        let mut uow = self.repo.begin().await?;
        let result = match uow.all_running().await {
            Ok(jobs) => fail_lost_jobs(&mut uow, jobs, now).await,
            Err(e) => Err(e),
        };
        finish(uow, result).await
    }

    /// Deletes jobs in any final status that finished before `before`. Returns the number deleted.
    pub(crate) async fn cleanup(&self, before: Millis) -> Result<u64, RepoError> {
        let mut uow = self.repo.begin().await?;
        let result = uow.delete_finished_before(before).await;
        finish(uow, result).await
    }
}

/// Whether `state` is final (succeeded, failed, canceled, or not found).
pub(crate) fn is_final(state: &JobState) -> bool {
    // Any state other than queued or running is final; a state this broker does not know is
    // not one it waits on.
    !matches!(state, JobState::Queued | JobState::Running { .. })
}

/// Commits on `Ok`, rolls back on `Err` (a rollback failure is logged; the original error wins).
async fn finish<U: UnitOfWork, T>(uow: U, result: Result<T, RepoError>) -> Result<T, RepoError> {
    match result {
        Ok(value) => {
            uow.commit().await?;
            Ok(value)
        }
        Err(error) => {
            if let Err(rollback) = uow.rollback().await {
                tracing::warn!(error = %rollback, "rollback failed");
            }
            Err(error)
        }
    }
}

/// R3 conflict check. Returns the rejection reason for the first conflicting job.
fn find_conflict(jobs: &[JobDeclaration], live: &[JobDeclaration]) -> Option<String> {
    for job in jobs {
        for other in live.iter().filter(|d| d.name == job.name) {
            let fields = differences(job, other);
            if !fields.is_empty() {
                return Some(format!(
                    "conflicting declaration for job `{}`: {} (new vs connected worker)",
                    job.name,
                    fields.join(", ")
                ));
            }
        }
    }
    None
}

/// Lists the fields in which `new` differs from `old`, as `field (new vs old)`.
fn differences(new: &JobDeclaration, old: &JobDeclaration) -> Vec<String> {
    let mut fields = Vec::new();
    if new.kind != old.kind {
        fields.push(format!("kind ({:?} vs {:?})", new.kind, old.kind));
    }
    let (n, o) = (&new.policy, &old.policy);
    if n.max_concurrency != o.max_concurrency {
        fields.push(format!(
            "max_concurrency ({} vs {})",
            n.max_concurrency, o.max_concurrency
        ));
    }
    if n.retry.max_attempts != o.retry.max_attempts {
        fields.push(format!(
            "retry.max_attempts ({} vs {})",
            n.retry.max_attempts, o.retry.max_attempts
        ));
    }
    if n.retry.backoff != o.retry.backoff {
        fields.push(format!(
            "retry.backoff ({:?} vs {:?})",
            n.retry.backoff, o.retry.backoff
        ));
    }
    if n.on_worker_failure != o.on_worker_failure {
        fields.push(format!(
            "on_worker_failure ({:?} vs {:?})",
            n.on_worker_failure, o.on_worker_failure
        ));
    }
    fields
}

async fn upsert_definitions<U: UnitOfWork>(
    uow: &mut U,
    jobs: &[JobDeclaration],
    now: Millis,
) -> Result<(), RepoError> {
    for job in jobs {
        let def = JobDefinition {
            name: job.name.clone(),
            kind: job.kind,
            policy: job.policy,
            updated_at: now,
        };
        uow.upsert_definition(&def).await?;
    }
    Ok(())
}

async fn claim_in<U: UnitOfWork>(
    uow: &mut U,
    name: &str,
    limit: u32,
    now: Millis,
    session_id: &str,
) -> Result<Vec<BrokerToWorker>, RepoError> {
    let claimed = uow.claim(name, limit, now, session_id).await?;
    claimed
        .into_iter()
        .map(|job| {
            let payload = parse_json(job.id, "payload", &job.payload)?;
            Ok(BrokerToWorker::Assign {
                job_id: job.id.0,
                job: job.name,
                attempt: job.attempt,
                lease: job.lease,
                payload,
            })
        })
        .collect()
}

async fn complete_in<U: UnitOfWork>(
    uow: &mut U,
    job_id: JobId,
    lease: u64,
    session_id: &str,
    outcome: AttemptOutcome,
    now: Millis,
) -> Result<Completion, RepoError> {
    let Some(record) = uow.get_job(job_id).await? else {
        return Ok(Completion::Stale);
    };
    // The lease itself is checked by the fenced update below.
    if record.status != JobStatus::Running || record.session_id.as_deref() != Some(session_id) {
        return Ok(Completion::Stale);
    }
    let current = Fence {
        id: job_id,
        lease,
        attempt: record.attempts,
        session: session_id,
    };
    let retry = uow
        .get_definition(&record.name)
        .await?
        .map_or_else(RetryPolicy::default, |def| def.policy.retry);

    match outcome {
        AttemptOutcome::Ok { result } => {
            let text = result.to_string();
            let done = uow
                .mark_succeeded(current.id, current.lease, current.session, &text, now)
                .await?;
            Ok(if done {
                Completion::Final(JobState::Succeeded {
                    result,
                    attempts: current.attempt,
                })
            } else {
                Completion::Stale
            })
        }
        AttemptOutcome::Err { error, retryable } => {
            let failure = Failure {
                kind: FailureKind::JobError,
                error: Some(error),
                message: None,
            };
            fail_or_retry(uow, current, &retry, failure, retryable, now).await
        }
        AttemptOutcome::Panicked => {
            let failure = Failure {
                kind: FailureKind::Panicked,
                error: None,
                message: None,
            };
            fail_or_retry(uow, current, &retry, failure, true, now).await
        }
        AttemptOutcome::BadPayload { message } => {
            let failure = Failure {
                kind: FailureKind::BadPayload,
                error: None,
                message: Some(message),
            };
            fail_or_retry(uow, current, &retry, failure, false, now).await
        }
        AttemptOutcome::Internal { message } => {
            let failure = Failure {
                kind: FailureKind::Internal,
                error: None,
                message: Some(message),
            };
            fail_or_retry(uow, current, &retry, failure, false, now).await
        }
        // An outcome this broker does not understand: protocol violation, change nothing.
        _ => Ok(Completion::Unsupported),
    }
}

/// Re-queues the attempt at `now + backoff.delay(attempt)` if `retryable` and attempts are left;
/// otherwise marks the job failed.
async fn fail_or_retry<U: UnitOfWork>(
    uow: &mut U,
    current: Fence<'_>,
    retry: &RetryPolicy,
    failure: Failure,
    retryable: bool,
    now: Millis,
) -> Result<Completion, RepoError> {
    let error_text = failure.error.as_ref().map(Value::to_string);
    if retryable && current.attempt < retry.max_attempts.get() {
        let run_at = after(now, retry.backoff.delay(current.attempt));
        let last = LastError {
            kind: failure.kind,
            error: error_text.as_deref(),
            message: failure.message.as_deref(),
        };
        let requeued = uow
            .requeue(
                current.id,
                current.lease,
                current.session,
                run_at,
                Some(last),
                false,
            )
            .await?;
        return Ok(if requeued {
            Completion::Requeued
        } else {
            Completion::Stale
        });
    }
    let failed = uow
        .mark_failed(
            current.id,
            current.lease,
            current.session,
            failure.kind,
            error_text.as_deref(),
            failure.message.as_deref(),
            now,
        )
        .await?;
    Ok(if failed {
        Completion::Final(JobState::Failed {
            kind: failure.kind,
            error: failure.error,
            message: failure.message,
            attempts: current.attempt,
        })
    } else {
        Completion::Stale
    })
}

/// Worker-failure handling for `jobs` (each fenced on its own session and lease).
async fn fail_lost_jobs<U: UnitOfWork>(
    uow: &mut U,
    jobs: Vec<ClaimedJob>,
    now: Millis,
) -> Result<Vec<(JobId, JobState)>, RepoError> {
    let mut policies: HashMap<String, Option<JobPolicy>> = HashMap::new();
    let mut finals = Vec::new();
    for job in jobs {
        let policy = if let Some(policy) = policies.get(&job.name) {
            *policy
        } else {
            let policy = uow.get_definition(&job.name).await?.map(|def| def.policy);
            policies.insert(job.name.clone(), policy);
            policy
        };
        let current = Fence {
            id: job.id,
            lease: job.lease,
            attempt: job.attempt,
            session: &job.session_id,
        };
        let on_failure = policy.map_or(OnWorkerFailure::Requeue, |p| p.on_worker_failure);
        match on_failure {
            OnWorkerFailure::Cancel => {
                let reason = CancelReason::WorkerFailure;
                if uow
                    .mark_canceled(current.id, current.lease, current.session, reason, now)
                    .await?
                {
                    finals.push((
                        current.id,
                        JobState::Canceled {
                            reason,
                            attempts: current.attempt,
                        },
                    ));
                }
            }
            OnWorkerFailure::Requeue => {
                let retry = policy.map_or_else(RetryPolicy::default, |p| p.retry);
                let failure = Failure {
                    kind: FailureKind::WorkerLost,
                    error: None,
                    message: None,
                };
                if let Completion::Final(state) =
                    fail_or_retry(uow, current, &retry, failure, true, now).await?
                {
                    finals.push((current.id, state));
                }
            }
        }
    }
    Ok(finals)
}

async fn resume_in<U: UnitOfWork>(
    uow: &mut U,
    session_id: &str,
    held: &[HeldJob],
    now: Millis,
) -> Result<usize, RepoError> {
    let running = uow.running_for_session(session_id).await?;
    let mut requeued = 0;
    for job in running {
        let is_held = held
            .iter()
            .any(|h| h.job_id == job.id.0 && h.lease == job.lease);
        if is_held {
            continue;
        }
        if uow
            .requeue(job.id, job.lease, session_id, now, None, true)
            .await?
        {
            requeued += 1;
        }
    }
    Ok(requeued)
}

/// Maps a stored job to the client-facing state.
fn record_state(record: &JobRecord) -> Result<JobState, RepoError> {
    let id = record.id;
    let missing = |column: &str| {
        RepoError::Corrupt(format!(
            "job {}: column `{column}` is empty for status {:?}",
            id.0, record.status
        ))
    };
    Ok(match record.status {
        JobStatus::Queued => JobState::Queued,
        JobStatus::Running => JobState::Running {
            attempt: record.attempts,
        },
        JobStatus::Succeeded => {
            let text = record.result.as_deref().ok_or_else(|| missing("result"))?;
            JobState::Succeeded {
                result: parse_json(id, "result", text)?,
                attempts: record.attempts,
            }
        }
        JobStatus::Failed => JobState::Failed {
            kind: record.failure_kind.ok_or_else(|| missing("failure_kind"))?,
            error: record
                .error
                .as_deref()
                .map(|text| parse_json(id, "error", text))
                .transpose()?,
            message: record.failure_message.clone(),
            attempts: record.attempts,
        },
        JobStatus::Canceled => JobState::Canceled {
            reason: record
                .cancel_reason
                .ok_or_else(|| missing("cancel_reason"))?,
            attempts: record.attempts,
        },
    })
}

/// Parses stored JSON text; failure means corrupt data. The text itself is never included.
fn parse_json(id: JobId, column: &str, text: &str) -> Result<Value, RepoError> {
    serde_json::from_str(text).map_err(|e| {
        RepoError::Corrupt(format!(
            "job {}: column `{column}` is not valid JSON: {e}",
            id.0
        ))
    })
}
