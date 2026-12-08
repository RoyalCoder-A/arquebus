//! Periodic deletion of jobs in a final status older than `result_ttl` (R2).

use std::time::Duration;

use arquebus_repo::Repo;
use tokio::sync::watch;

use crate::broker::{stopped, ticker};
use crate::clock::{before, now_ms};
use crate::service::Service;

/// Every `cleanup_interval` (starting at once), deletes jobs in any final status whose
/// `finished_at` is more than `result_ttl` ago. Runs until the broker stops.
pub(crate) async fn run<R: Repo>(
    service: Service<R>,
    cleanup_interval: Duration,
    result_ttl: Duration,
    mut stop: watch::Receiver<bool>,
) {
    let mut tick = ticker(cleanup_interval);
    loop {
        tokio::select! {
            () = stopped(&mut stop) => return,
            _ = tick.tick() => {}
        }
        match service.cleanup(before(now_ms(), result_ttl)).await {
            Ok(0) => {}
            Ok(deleted) => tracing::info!(deleted, "deleted expired finished jobs"),
            Err(error) => tracing::error!(%error, "deleting expired finished jobs failed"),
        }
    }
}
