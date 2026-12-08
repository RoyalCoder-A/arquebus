//! Per-job registration options.

use std::num::NonZeroU32;

use arquebus_proto::{OnWorkerFailure, RetryPolicy};

/// Options for a job registered with `io_job` or `cpu_job`.
///
/// `max_concurrency` and `on_worker_failure` are required and have no default; the retry policy
/// defaults to [`RetryPolicy::default()`] (one attempt, no retries).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobOptions {
    pub(crate) max_concurrency: NonZeroU32,
    pub(crate) on_worker_failure: OnWorkerFailure,
    pub(crate) retry: RetryPolicy,
}

impl JobOptions {
    /// Creates options with the required fields.
    ///
    /// - `max_concurrency`: how many attempts of this job this worker runs at once.
    /// - `on_worker_failure`: what the broker does with a running attempt if this worker dies
    ///   (`Requeue` = at-least-once, handlers must be idempotent; `Cancel` = at-most-once).
    #[must_use]
    pub fn new(max_concurrency: NonZeroU32, on_worker_failure: OnWorkerFailure) -> Self {
        Self {
            max_concurrency,
            on_worker_failure,
            retry: RetryPolicy::default(),
        }
    }

    /// Sets the retry policy applied to failed attempts.
    #[must_use]
    pub fn retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }
}
