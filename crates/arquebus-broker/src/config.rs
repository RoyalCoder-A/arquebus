//! Broker configuration.

use std::time::Duration;

use arquebus_proto::AuthToken;

/// Configuration of a broker started with [`run`](crate::run).
///
/// Build it from [`BrokerConfig::default`] and override the fields you need.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerConfig {
    /// Largest accepted frame body in bytes, in both directions. Sent to workers in `Welcome`.
    /// Default: 8 MiB.
    ///
    /// Must be at least [`BrokerConfig::MIN_MAX_MESSAGE_SIZE`] (64 KiB);
    /// [`run`](crate::run) returns [`BrokerError::Config`](crate::BrokerError::Config) at start-up
    /// if it is smaller.
    pub max_message_size: usize,
    /// A worker session that sends no frame for this long is declared dead. Workers whose
    /// `2 × heartbeat interval` exceeds this value are rejected. Default: 15 s.
    pub dead_after: Duration,
    /// Tick of the dispatcher and the liveness check. Default: 1 s.
    pub poll_interval: Duration,
    /// How long jobs in a final status (succeeded, failed, canceled) are kept after they finish.
    /// Default: 7 days.
    pub result_ttl: Duration,
    /// How often expired finished jobs are deleted. Default: 10 min.
    pub cleanup_interval: Duration,
    /// Whether the backend's embedded migrations run when the broker starts. Default: `true`.
    pub run_migrations: bool,
    /// A connection that sends no `Hello` within this time is closed. Default: 10 s.
    pub hello_timeout: Duration,
    /// How long background tasks and connections get to stop on shutdown. Default: 10 s.
    pub shutdown_grace: Duration,
    /// Maximum number of open connections (clients and workers). A connection accepted beyond it
    /// is closed at once. Default: 1024.
    pub max_connections: usize,
    /// Maximum number of `Timeout`/`Forever` waits pending on one client connection. A request
    /// that would exceed it gets `ClientReply::Error` (a `Submit` is then not stored). Default: 1024.
    pub max_pending_waits_per_conn: usize,
    /// Once the first byte of a frame has arrived, the whole frame must arrive within this time or
    /// the connection is closed. Idle time between frames is not limited by it (the heartbeat
    /// governs idle workers). It also bounds writes: a single frame the broker sends that is not
    /// written completely within this time closes the connection. Default: 30 s.
    pub frame_read_timeout: Duration,
    /// Shared secret every connection (client or worker) must present in its `Hello`.
    /// Default: `None`.
    ///
    /// When `Some`, a `Hello` whose token is missing or not equal to this one is answered
    /// `Unauthorized {}` and the connection is closed. When `None`, authentication is disabled:
    /// any token sent is ignored and [`run`](crate::run) logs a warning at start-up.
    ///
    /// [`run`](crate::run) rejects a `Some` token whose length in bytes is outside
    /// [`AuthToken::MIN_LEN`]..=[`AuthToken::MAX_LEN`] with
    /// [`BrokerError::Config`](crate::BrokerError::Config). This covers tokens built through
    /// `Deserialize`, which skips [`AuthToken::new`]'s check.
    pub auth_token: Option<AuthToken>,
}

impl BrokerConfig {
    /// Smallest accepted [`max_message_size`](Self::max_message_size): 64 KiB.
    pub const MIN_MAX_MESSAGE_SIZE: usize = 64 * 1024;
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            max_message_size: 8 * 1024 * 1024,
            dead_after: Duration::from_secs(15),
            poll_interval: Duration::from_secs(1),
            result_ttl: Duration::from_hours(7 * 24),
            cleanup_interval: Duration::from_mins(10),
            run_migrations: true,
            shutdown_grace: Duration::from_secs(10),
            hello_timeout: Duration::from_secs(10),
            max_connections: 1024,
            max_pending_waits_per_conn: 1024,
            frame_read_timeout: Duration::from_secs(30),
            auth_token: None,
        }
    }
}
