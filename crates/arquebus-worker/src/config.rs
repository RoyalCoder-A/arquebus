//! Worker configuration: [`WorkerConfig`] and the reconnect backoff [`ReconnectPolicy`].

use std::time::Duration;

use arquebus_proto::AuthToken;

/// Configuration of [`Worker::run`](crate::Worker::run).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerConfig {
    /// Optional human-readable worker name sent to the broker in `Hello`. Default: `None`.
    pub name: Option<String>,
    /// Interval between heartbeat `Ping`s. The broker rejects the worker (see
    /// [`WorkerError::Rejected`](crate::WorkerError::Rejected)) if this interval is below 100 ms or
    /// if twice this interval exceeds its `dead_after`. Default: 5 s.
    ///
    /// There is no frame size setting: the worker adopts the broker's maximum frame body size from
    /// its `Welcome` (see [`Worker::run`](crate::Worker::run)).
    pub heartbeat_interval: Duration,
    /// Backoff between connection attempts. Default: exponential from 500 ms up to 30 s.
    pub reconnect: ReconnectPolicy,
    /// Time limit of one connection attempt: TCP connect, sending `Hello` and receiving the
    /// broker's reply. An attempt that does not finish in time counts as a failed attempt: the
    /// worker waits the [`reconnect`](Self::reconnect) backoff and tries again. Should be well
    /// above the network round trip; zero makes every attempt time out. Default: 10 s.
    pub handshake_timeout: Duration,
    /// How long shutdown waits for running attempts to finish. Default: 30 s.
    pub shutdown_grace: Duration,
    /// Shared secret token sent in every `Hello` (the first connection and every reconnect or
    /// resume). Must equal the broker's configured token when the broker has authentication
    /// enabled; if the broker rejects it, [`Worker::run`](crate::Worker::run) returns
    /// [`WorkerError::Unauthorized`](crate::WorkerError::Unauthorized) and does not reconnect.
    /// The token travels unencrypted over the connection. Default: `None` (no token sent).
    pub auth_token: Option<AuthToken>,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            name: None,
            heartbeat_interval: Duration::from_secs(5),
            reconnect: ReconnectPolicy::default(),
            handshake_timeout: Duration::from_secs(10),
            shutdown_grace: Duration::from_secs(30),
            auth_token: None,
        }
    }
}

/// Exponential backoff between connection attempts to the broker.
///
/// The first retry waits `initial_delay`; each further failed attempt doubles the delay, up to
/// `max_delay`. The delay resets to `initial_delay` after a successful handshake.
///
/// `initial_delay` is raised to at least 10 ms, and `max_delay` to at least the resulting
/// `initial_delay`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconnectPolicy {
    /// Delay before the first reconnect attempt (at least 10 ms). Default: 500 ms.
    pub initial_delay: Duration,
    /// Upper bound of the delay (at least `initial_delay`). Default: 30 s.
    pub max_delay: Duration,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            initial_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(30),
        }
    }
}

impl ReconnectPolicy {
    /// Smallest `initial_delay` the worker uses (10 ms); smaller values are raised to it.
    const MIN_INITIAL_DELAY: Duration = Duration::from_millis(10);

    /// The policy actually used: `initial_delay` raised to `MIN_INITIAL_DELAY`, and `max_delay`
    /// raised to that `initial_delay`.
    pub(crate) fn clamped(self) -> Self {
        let initial_delay = self.initial_delay.max(Self::MIN_INITIAL_DELAY);
        Self {
            initial_delay,
            max_delay: self.max_delay.max(initial_delay),
        }
    }

    /// The delay that follows `current` (doubled, saturating, capped at `max_delay`).
    pub(crate) fn next_delay(&self, current: Duration) -> Duration {
        current.saturating_mul(2).min(self.max_delay)
    }
}
