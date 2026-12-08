//! Broker entry point: start-up (migrations, restart recovery), background tasks, the accept loop,
//! and graceful shutdown.

use std::future::Future;
use std::io::ErrorKind;
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arquebus_proto::AuthToken;
use arquebus_repo::Repo;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Semaphore, watch};
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Interval, MissedTickBehavior};

use crate::clock::now_ms;
use crate::config::BrokerConfig;
use crate::conn::{self, ConnCtx};
use crate::error::BrokerError;
use crate::registry::Registry;
use crate::service::Service;
use crate::{cleanup, dispatcher, liveness};

/// Shortest period used for periodic tasks (`tokio::time::interval` rejects a zero period).
const MIN_PERIOD: Duration = Duration::from_millis(1);

/// Minimum time between two warnings about connections refused by `max_connections`.
const REFUSED_WARN_EVERY: Duration = Duration::from_secs(10);

/// Runs a broker until `shutdown` completes or the listener fails.
///
/// Start-up: logs a warning if [`BrokerConfig::auth_token`] is `None` (authentication disabled),
/// runs the backend's migrations if [`BrokerConfig::run_migrations`] is set, then treats
/// every job left `running` by a previous broker as a worker failure. It then serves client and
/// worker connections on `listener` and runs the dispatcher, the liveness check, and the cleanup of
/// expired finished jobs in the background.
///
/// Shutdown: when `shutdown` completes, the broker stops accepting connections, tells every
/// connection and background task to stop, waits up to [`BrokerConfig::shutdown_grace`] for them,
/// and aborts whatever is still running. Jobs that were running on workers are recovered on the next
/// start.
///
/// # Errors
///
/// - [`BrokerError::Config`] if [`BrokerConfig::max_message_size`] is below
///   [`BrokerConfig::MIN_MAX_MESSAGE_SIZE`], or if [`BrokerConfig::auth_token`] is `Some` and its
///   length in bytes is outside [`AuthToken::MIN_LEN`]..=[`AuthToken::MAX_LEN`] (both checked before
///   anything else; the error message gives lengths only, never the token).
/// - [`BrokerError::Repo`] if migrations or start-up recovery fail.
/// - [`BrokerError::Io`] if the listener fails (per-connection accept errors such as an aborted
///   connection are logged and skipped).
pub async fn run<R: Repo>(
    repo: R,
    listener: TcpListener,
    config: BrokerConfig,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), BrokerError> {
    if config.max_message_size < BrokerConfig::MIN_MAX_MESSAGE_SIZE {
        return Err(BrokerError::Config(format!(
            "max_message_size {} is below the minimum of {} bytes",
            config.max_message_size,
            BrokerConfig::MIN_MAX_MESSAGE_SIZE
        )));
    }
    if let Some(token) = &config.auth_token {
        let len = token.expose_secret().len();
        if !(AuthToken::MIN_LEN..=AuthToken::MAX_LEN).contains(&len) {
            return Err(BrokerError::Config(format!(
                "auth_token is {len} bytes long; it must be between {} and {} bytes",
                AuthToken::MIN_LEN,
                AuthToken::MAX_LEN
            )));
        }
    }
    if config.auth_token.is_none() {
        tracing::warn!(
            "authentication is disabled; anyone who can reach the listener can use the broker"
        );
    }
    if config.run_migrations {
        repo.migrate().await?;
        tracing::info!("migrations applied");
    }

    let service = Service::new(repo);
    let registry = Registry::new(now_ms());

    let recovered = service.recover_on_start().await?;
    for (job_id, state) in &recovered {
        registry.notify_final(*job_id, state);
    }
    if !recovered.is_empty() {
        tracing::info!(
            finished = recovered.len(),
            "recovered jobs left running by a previous broker"
        );
    }

    let config = Arc::new(config);
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut tasks: JoinSet<()> = JoinSet::new();

    tasks.spawn(dispatcher::run(
        service.clone(),
        registry.clone(),
        config.poll_interval,
        stop_rx.clone(),
    ));
    tasks.spawn(liveness::run(
        service.clone(),
        registry.clone(),
        config.poll_interval,
        config.dead_after,
        stop_rx.clone(),
    ));
    tasks.spawn(cleanup::run(
        service.clone(),
        config.cleanup_interval,
        config.result_ttl,
        stop_rx.clone(),
    ));
    // Wake the dispatcher once for jobs re-queued by recovery.
    registry.wake_dispatcher();

    let ctx = ConnCtx {
        service,
        registry,
        config: Arc::clone(&config),
        hello_lock: Arc::new(Mutex::new(())),
    };

    if let Ok(addr) = listener.local_addr() {
        tracing::info!(%addr, "broker listening");
    } else {
        tracing::info!("broker listening");
    }

    let result = accept_loop(&listener, &ctx, &mut tasks, &stop_rx, shutdown).await;
    drop(listener);
    if let Err(error) = &result {
        tracing::error!(%error, "listener failed; shutting down");
    } else {
        tracing::info!("shutting down");
    }

    stop_tx.send_replace(true);
    drain(tasks, config.shutdown_grace).await;
    tracing::info!("broker stopped");
    result
}

/// Accepts connections until `shutdown` completes or the listener fails. Also reaps finished
/// connection tasks so the task set does not grow without bound.
///
/// At most [`BrokerConfig::max_connections`] connections are served at once; a connection accepted
/// beyond the limit is closed at once (logged at debug level each time, and as a warning with a
/// count at most every [`REFUSED_WARN_EVERY`]).
async fn accept_loop<R: Repo>(
    listener: &TcpListener,
    ctx: &ConnCtx<R>,
    tasks: &mut JoinSet<()>,
    stop: &watch::Receiver<bool>,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), BrokerError> {
    let mut shutdown = pin!(shutdown);
    let slots = Arc::new(Semaphore::new(
        ctx.config.max_connections.min(Semaphore::MAX_PERMITS),
    ));
    let mut refused = RefusedLog::default();
    loop {
        tokio::select! {
            () = &mut shutdown => return Ok(()),
            Some(joined) = tasks.join_next() => log_join(joined),
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
                        drop(stream);
                        refused.record(peer, ctx.config.max_connections);
                        continue;
                    };
                    let conn = conn::handle(stream, peer, ctx.clone(), stop.clone());
                    tasks.spawn(async move {
                        conn.await;
                        drop(permit);
                    });
                }
                Err(error) if is_connection_error(&error) => {
                    tracing::debug!(%error, "accept failed for one connection");
                }
                Err(error) => return Err(BrokerError::Io(error)),
            },
        }
    }
}

/// Rate-limited logging of connections refused because `max_connections` was reached.
#[derive(Default)]
struct RefusedLog {
    /// When the last warning was logged.
    last_warn: Option<Instant>,
    /// Connections refused since the last warning.
    since_warn: u64,
}

impl RefusedLog {
    /// Records one refused connection: always at debug level, and as a warning (with the count
    /// since the previous warning) at most every [`REFUSED_WARN_EVERY`].
    fn record(&mut self, peer: std::net::SocketAddr, max_connections: usize) {
        tracing::debug!(%peer, max_connections, "connection limit reached; closing new connection");
        self.since_warn = self.since_warn.saturating_add(1);
        let now = Instant::now();
        if self
            .last_warn
            .is_none_or(|at| now.saturating_duration_since(at) >= REFUSED_WARN_EVERY)
        {
            tracing::warn!(
                refused = self.since_warn,
                max_connections,
                "connection limit reached; refusing new connections"
            );
            self.last_warn = Some(now);
            self.since_warn = 0;
        }
    }
}

/// Errors from `accept` that concern one incoming connection, not the listener.
fn is_connection_error(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionRefused
            | ErrorKind::Interrupted
    )
}

/// Waits up to `grace` for every task to finish, then aborts the rest.
async fn drain(mut tasks: JoinSet<()>, grace: Duration) {
    let all = async {
        while let Some(joined) = tasks.join_next().await {
            log_join(joined);
        }
    };
    if tokio::time::timeout(grace, all).await.is_err() {
        tracing::warn!(
            remaining = tasks.len(),
            "shutdown grace elapsed; aborting remaining tasks"
        );
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
}

/// Logs a task that panicked (cancellation is expected during shutdown).
fn log_join(joined: Result<(), JoinError>) {
    if let Err(error) = joined
        && error.is_panic()
    {
        tracing::error!(%error, "broker task panicked");
    }
}

/// Resolves once the broker is stopping (the stop flag is set or its sender is gone).
///
/// Cancel-safe, so it can be a `tokio::select!` branch.
pub(crate) async fn stopped(stop: &mut watch::Receiver<bool>) {
    // An error means the sender is gone, which also means the broker is stopping.
    let _ = stop.wait_for(|stopping| *stopping).await;
}

/// A ticker with the given period (at least 1 ms). The first tick completes immediately; missed
/// ticks are delayed rather than bursted.
pub(crate) fn ticker(period: Duration) -> Interval {
    let mut interval = tokio::time::interval(period.max(MIN_PERIOD));
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    interval
}
