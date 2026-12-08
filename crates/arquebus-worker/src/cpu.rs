//! CPU gating: runs an erased CPU handler on tokio's blocking pool under the job's semaphore.

use std::sync::Arc;

use serde_json::Value;
use tokio::sync::Semaphore;

use crate::handler::{CpuFn, LocalOutcome, State};

/// Runs one attempt of a CPU job.
///
/// Waits for a permit from `permits` (the job's `Semaphore(max_concurrency)`), then runs `job`
/// (payload parse, handler call, serialization) with `tokio::task::spawn_blocking`. The permit is
/// moved into the blocking closure and released only when that closure returns (or unwinds), so at
/// most `max_concurrency` attempts of the job occupy blocking threads at once, even if the caller
/// stops awaiting this future. A panic in the closure becomes [`LocalOutcome::Panicked`].
pub(crate) async fn run_cpu<S>(
    job: CpuFn<S>,
    permits: Arc<Semaphore>,
    state: State<S>,
    payload: Value,
) -> LocalOutcome
where
    S: Send + Sync + 'static,
{
    let Ok(permit) = permits.acquire_owned().await else {
        return LocalOutcome::Internal {
            message: "the job's concurrency semaphore is closed".to_owned(),
        };
    };
    let handle = tokio::task::spawn_blocking(move || {
        let outcome = job(state, payload);
        drop(permit);
        outcome
    });
    match handle.await {
        Ok(outcome) => outcome,
        Err(e) if e.is_panic() => LocalOutcome::Panicked,
        Err(_) => LocalOutcome::Internal {
            message: "the blocking task was cancelled".to_owned(),
        },
    }
}
