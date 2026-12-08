//! Dispatcher: a single task that hands queued jobs to worker sessions with credits.
//!
//! On every wake-up (`Ready`, re-queue, worker death) or tick it walks the sessions that have a
//! live link and credits, starting at a different session each round (round-robin), claims up to
//! the session's credits per job name, and sends one `Assign` per claimed job, oldest first. A job
//! whose `Assign` cannot be handed to the connection is re-queued at once with its attempt refunded
//! (R9).
//!
//! The sessions are a snapshot taken before the claim commits. The `Assign`s are therefore handed
//! over under the registry lock only if the session still exists with the same link; otherwise
//! (declared dead, detached, or resumed on a newer connection meanwhile) the claimed jobs are
//! re-queued through the fenced `Service::unassign`, a no-op if the liveness check already handled
//! them. A re-queue that fails in storage is retried on every round until it succeeds or the claim
//! is no longer current.

use std::collections::HashSet;
use std::time::Duration;

use arquebus_proto::BrokerToWorker;
use arquebus_repo::{JobId, Repo};
use tokio::sync::watch;

use crate::broker::{stopped, ticker};
use crate::registry::{DispatchTarget, Registry, Unsent};
use crate::service::Service;

/// Runs the dispatcher until the broker stops.
pub(crate) async fn run<R: Repo>(
    service: Service<R>,
    registry: Registry,
    poll_interval: Duration,
    mut stop: watch::Receiver<bool>,
) {
    let mut tick = ticker(poll_interval);
    let mut round: usize = 0;
    loop {
        tokio::select! {
            () = stopped(&mut stop) => return,
            () = registry.dispatcher_woken() => {}
            _ = tick.tick() => {}
        }
        retry_unsent(&service, &registry).await;
        dispatch_round(&service, &registry, round).await;
        round = round.wrapping_add(1);
    }
}

/// One pass over all sessions with credits, starting at session `round % n`.
async fn dispatch_round<R: Repo>(service: &Service<R>, registry: &Registry, round: usize) {
    let mut targets = registry.dispatch_targets();
    if targets.is_empty() {
        return;
    }
    let len = targets.len();
    targets.rotate_left(round % len);

    // Job names with no more due jobs in this round.
    let mut drained: HashSet<String> = HashSet::new();
    for target in &targets {
        for (job, credits) in &target.credits {
            if drained.contains(job) {
                continue;
            }
            // Never claim more than the connection's channel can take right now.
            let room = u32::try_from(target.link.capacity()).unwrap_or(u32::MAX);
            let limit = (*credits).min(room);
            if limit == 0 {
                break;
            }
            let mut assigns = match service.claim(job, limit, &target.session_id).await {
                Ok(assigns) => assigns,
                Err(error) => {
                    tracing::error!(%error, job = %job, "claiming jobs failed");
                    continue;
                }
            };
            if assigns.len() < usize::try_from(limit).unwrap_or(usize::MAX) {
                drained.insert(job.clone());
            }
            // The claim's rows are not guaranteed to come back oldest first.
            assigns.sort_by_key(assign_job_id);
            send_assigns(service, registry, target, job, assigns).await;
        }
    }
}

/// Hands each claimed `Assign` to the session's connection (see [`Registry::send_assigns`]: only
/// if the session still exists with the snapshot's link) and consumes one credit per message
/// handed over. A message that cannot be handed over is re-queued at once with its attempt
/// refunded, and the dispatcher is woken.
async fn send_assigns<R: Repo>(
    service: &Service<R>,
    registry: &Registry,
    target: &DispatchTarget,
    job: &str,
    assigns: Vec<BrokerToWorker>,
) {
    let unsent = registry.send_assigns(&target.session_id, &target.link, job, assigns);
    let mut requeued = false;
    for (msg, reason) in unsent {
        let BrokerToWorker::Assign {
            job_id,
            attempt,
            lease,
            ..
        } = msg
        else {
            continue;
        };
        tracing::debug!(
            job_id,
            attempt,
            session = %target.session_id,
            reason,
            "could not hand Assign to the connection; re-queuing"
        );
        let unsent = Unsent {
            job_id: JobId(job_id),
            lease,
            session_id: target.session_id.clone(),
        };
        requeued |= unassign(service, registry, unsent).await;
    }
    if requeued {
        registry.wake_dispatcher();
    }
}

/// Retries the re-queues of unsent claims that failed in storage earlier. Wakes the dispatcher if
/// any job was re-queued.
async fn retry_unsent<R: Repo>(service: &Service<R>, registry: &Registry) {
    let mut requeued = false;
    for unsent in registry.take_unsent() {
        requeued |= unassign(service, registry, unsent).await;
    }
    if requeued {
        registry.wake_dispatcher();
    }
}

/// Re-queues one unsent claim (R9, fenced on its lease and session). On a storage error the claim
/// is recorded for a retry on the next round, so the job never stays running under a session that
/// never received it. Returns whether the job was re-queued.
pub(crate) async fn unassign<R: Repo>(
    service: &Service<R>,
    registry: &Registry,
    unsent: Unsent,
) -> bool {
    match service
        .unassign(unsent.job_id, unsent.lease, &unsent.session_id)
        .await
    {
        Ok(changed) => changed,
        Err(error) => {
            tracing::error!(
                %error,
                job_id = unsent.job_id.0,
                lease = unsent.lease,
                "re-queuing an unsent job failed; will retry"
            );
            registry.defer_unsent(unsent);
            false
        }
    }
}

/// Sort key of an `Assign`: its job id (ids grow with submission time).
fn assign_job_id(msg: &BrokerToWorker) -> i64 {
    match msg {
        BrokerToWorker::Assign { job_id, .. } => *job_id,
        _ => i64::MAX,
    }
}
