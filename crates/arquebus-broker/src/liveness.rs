//! Liveness check: declares worker sessions dead when no frame arrived for `dead_after`.
//!
//! A TCP disconnect alone never kills a session; only the missing heartbeat does. Each dead
//! session's running jobs go through `Service::worker_failed` (re-queue with backoff, fail as
//! `WorkerLost`, or cancel), waiters of jobs that became final are notified, and the dispatcher is
//! woken.

use std::time::Duration;

use arquebus_repo::Repo;
use tokio::sync::watch;

use crate::broker::{stopped, ticker};
use crate::registry::Registry;
use crate::service::Service;

/// Runs the liveness check every `poll_interval` until the broker stops.
pub(crate) async fn run<R: Repo>(
    service: Service<R>,
    registry: Registry,
    poll_interval: Duration,
    dead_after: Duration,
    mut stop: watch::Receiver<bool>,
) {
    let mut tick = ticker(poll_interval);
    // Dead sessions whose jobs could not be handled yet (storage error); retried on the next tick.
    let mut pending: Vec<String> = Vec::new();
    loop {
        tokio::select! {
            () = stopped(&mut stop) => return,
            _ = tick.tick() => {}
        }
        for session_id in registry.expire_sessions(dead_after) {
            tracing::warn!(session = %session_id, "worker session missed its heartbeats; declared dead");
            pending.push(session_id);
        }
        if pending.is_empty() {
            continue;
        }

        let mut retry = Vec::new();
        let mut handled = false;
        for session_id in pending.drain(..) {
            match service.worker_failed(&session_id).await {
                Ok(finals) => {
                    for (job_id, state) in &finals {
                        registry.notify_final(*job_id, state);
                    }
                    handled = true;
                }
                Err(error) => {
                    tracing::error!(
                        %error,
                        session = %session_id,
                        "handling a dead session's jobs failed; will retry"
                    );
                    retry.push(session_id);
                }
            }
        }
        pending = retry;
        if handled {
            registry.wake_dispatcher();
        }
    }
}
