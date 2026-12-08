//! Job policy types declared by workers and enforced by the broker.

use std::num::NonZeroU32;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// How a job's handler runs on the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum JobKind {
    /// Async handler run as a tokio task.
    Io,
    /// Sync handler run on tokio's blocking pool.
    Cpu,
}

/// Per-job policy declared by a worker. Two declarations of the same job conflict when their kind or
/// policy differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JobPolicy {
    /// Maximum number of attempts of this job a single worker runs at once. Must be at least 1.
    pub max_concurrency: u32,
    /// How failed attempts are retried.
    pub retry: RetryPolicy,
    /// What the broker does with a running attempt when its worker is declared dead.
    pub on_worker_failure: OnWorkerFailure,
}

/// What the broker does with a running attempt whose worker is declared dead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum OnWorkerFailure {
    /// Re-queue the job (at-least-once; handlers must be idempotent). Counts against `max_attempts`.
    Requeue,
    /// Cancel the job (at-most-once).
    Cancel,
}

/// Retry policy for failed attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RetryPolicy {
    /// Total number of attempts allowed, including the first. A zero on the wire fails to
    /// deserialize.
    pub max_attempts: NonZeroU32,
    /// Delay before the next attempt.
    pub backoff: Backoff,
}

impl Default for RetryPolicy {
    /// One attempt, no retries, no backoff.
    fn default() -> Self {
        Self {
            max_attempts: NonZeroU32::MIN,
            backoff: Backoff::None,
        }
    }
}

/// Delay between attempts. No jitter is applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Backoff {
    /// Retry immediately.
    None,
    /// Wait the same delay before every retry.
    Fixed {
        /// Delay in milliseconds.
        delay_ms: u64,
    },
    /// Wait `initial_ms * factor^(attempt - 1)`, capped at `max_ms`.
    Exponential {
        /// Delay after the first attempt, in milliseconds.
        initial_ms: u64,
        /// Multiplier applied per further attempt.
        factor: u32,
        /// Upper bound of the delay, in milliseconds.
        max_ms: u64,
    },
}

impl Backoff {
    /// Delay before the attempt following `attempt` (1-based number of the attempt that just ended).
    ///
    /// Arithmetic saturates and exponential delays are clamped to `max_ms`; `attempt = 0` is treated
    /// as 1. No jitter is applied.
    #[must_use]
    pub fn delay(&self, attempt: u32) -> Duration {
        match *self {
            Self::None => Duration::ZERO,
            Self::Fixed { delay_ms } => Duration::from_millis(delay_ms),
            Self::Exponential {
                initial_ms,
                factor,
                max_ms,
            } => {
                let exponent = attempt.saturating_sub(1);
                let multiplier = u64::from(factor).checked_pow(exponent).unwrap_or(u64::MAX);
                Duration::from_millis(initial_ms.saturating_mul(multiplier).min(max_ms))
            }
        }
    }
}
