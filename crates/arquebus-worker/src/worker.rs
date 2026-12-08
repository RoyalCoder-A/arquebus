//! The [`Worker`] builder and its `run` entry point.

use std::future::Future;
use std::sync::Arc;

use arquebus_proto::{JobDeclaration, JobKind, JobPolicy};
use tokio::net::ToSocketAddrs;
use tokio::runtime::{Handle, RuntimeFlavor};
use tracing::warn;

use crate::config::WorkerConfig;
use crate::error::WorkerError;
use crate::exec::{self, ExecJob};
use crate::handler::{CpuHandler, ErasedJob, IoHandler, RetryIf, erase_cpu, erase_io};
use crate::link::{self, LinkParams};
use crate::options::JobOptions;

/// Tokio's default `max_blocking_threads`.
const DEFAULT_MAX_BLOCKING_THREADS: u64 = 512;

/// One registered job.
struct Registration<S> {
    name: String,
    kind: JobKind,
    options: JobOptions,
    job: ErasedJob<S>,
}

/// An arquebus worker: shared state plus registered job handlers.
///
/// Build it with [`Worker::new`], register handlers with [`Worker::io_job`] and [`Worker::cpu_job`]
/// (or their `_with_retry_if` variants), then call [`Worker::run`].
pub struct Worker<S> {
    state: Arc<S>,
    jobs: Vec<Registration<S>>,
}

impl<S: Send + Sync + 'static> Worker<S> {
    /// Creates a worker whose handlers share `state` read-only (as `Arc<S>`, see
    /// [`State`](crate::State)).
    pub fn new(state: impl Into<Arc<S>>) -> Self {
        Self {
            state: state.into(),
            jobs: Vec::new(),
        }
    }

    /// Registers an async handler for job `name`, run as a tokio task. Every handler error is
    /// retried (within the retry policy).
    ///
    /// # Errors
    ///
    /// [`WorkerError::DuplicateJob`] if a job with this name is already registered.
    pub fn io_job<H, T>(
        self,
        name: impl Into<String>,
        handler: H,
        options: JobOptions,
    ) -> Result<Self, WorkerError>
    where
        H: IoHandler<S, T>,
        T: 'static,
    {
        self.register(name.into(), JobKind::Io, options, erase_io(handler, None))
    }

    /// Registers a sync handler for job `name`, run with `tokio::task::spawn_blocking` (at most
    /// `max_concurrency` at once). Every handler error is retried (within the retry policy).
    ///
    /// # Errors
    ///
    /// [`WorkerError::DuplicateJob`] if a job with this name is already registered.
    pub fn cpu_job<H, T>(
        self,
        name: impl Into<String>,
        handler: H,
        options: JobOptions,
    ) -> Result<Self, WorkerError>
    where
        H: CpuHandler<S, T>,
        T: 'static,
    {
        self.register(name.into(), JobKind::Cpu, options, erase_cpu(handler, None))
    }

    /// Like [`Worker::io_job`], but a handler error is retried only when `retry_if` returns `true`
    /// for it.
    ///
    /// # Errors
    ///
    /// [`WorkerError::DuplicateJob`] if a job with this name is already registered.
    pub fn io_job_with_retry_if<H, T, P>(
        self,
        name: impl Into<String>,
        handler: H,
        options: JobOptions,
        retry_if: P,
    ) -> Result<Self, WorkerError>
    where
        H: IoHandler<S, T>,
        T: 'static,
        P: Fn(&H::Error) -> bool + Send + Sync + 'static,
    {
        let retry_if: RetryIf<H::Error> = Arc::new(retry_if);
        self.register(
            name.into(),
            JobKind::Io,
            options,
            erase_io(handler, Some(retry_if)),
        )
    }

    /// Like [`Worker::cpu_job`], but a handler error is retried only when `retry_if` returns `true`
    /// for it.
    ///
    /// # Errors
    ///
    /// [`WorkerError::DuplicateJob`] if a job with this name is already registered.
    pub fn cpu_job_with_retry_if<H, T, P>(
        self,
        name: impl Into<String>,
        handler: H,
        options: JobOptions,
        retry_if: P,
    ) -> Result<Self, WorkerError>
    where
        H: CpuHandler<S, T>,
        T: 'static,
        P: Fn(&H::Error) -> bool + Send + Sync + 'static,
    {
        let retry_if: RetryIf<H::Error> = Arc::new(retry_if);
        self.register(
            name.into(),
            JobKind::Cpu,
            options,
            erase_cpu(handler, Some(retry_if)),
        )
    }

    /// Adds a registration, rejecting duplicate names.
    fn register(
        mut self,
        name: String,
        kind: JobKind,
        options: JobOptions,
        job: ErasedJob<S>,
    ) -> Result<Self, WorkerError> {
        if self.jobs.iter().any(|r| r.name == name) {
            return Err(WorkerError::DuplicateJob(name));
        }
        self.jobs.push(Registration {
            name,
            kind,
            options,
            job,
        });
        Ok(self)
    }

    /// Connects to the broker at `addr` and processes jobs until `shutdown` resolves.
    ///
    /// Connection I/O and heartbeats run on a dedicated thread (`arquebus-worker-link`). The worker
    /// reconnects with backoff when the connection drops and resumes its session when the broker
    /// still knows it. On shutdown it stops asking for work, waits up to
    /// [`WorkerConfig::shutdown_grace`] for running attempts, then closes the connection.
    ///
    /// The `Hello` handshake is limited to 8 MiB frames; after the broker's `Welcome` the worker
    /// uses the broker's maximum message size. A result (or error) whose completion would exceed it
    /// fails the attempt as an internal error with the message `"result too large"` (the broker's
    /// maximum message size is at least 64 KiB, so that replacement always fits).
    ///
    /// Each connection attempt is limited to [`WorkerConfig::handshake_timeout`]. Once connected,
    /// a frame that cannot be written within the broker's `dead_after` counts as a lost
    /// connection; the worker then reconnects and resumes its session.
    ///
    /// # Errors
    ///
    /// - [`WorkerError::UnsupportedRuntime`] unless called on a tokio multi-thread runtime.
    /// - [`WorkerError::Io`] if `addr` cannot be resolved, or the link thread fails.
    /// - [`WorkerError::ThreadSpawn`] if the link thread cannot be started.
    /// - [`WorkerError::Rejected`] if the broker rejects the worker at `Hello` (not retried).
    /// - [`WorkerError::Unauthorized`] if the broker rejects the worker's authentication token
    ///   ([`WorkerConfig::auth_token`]) at `Hello` (not retried).
    pub async fn run(
        self,
        addr: impl ToSocketAddrs,
        config: WorkerConfig,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), WorkerError> {
        match Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {}
            _ => return Err(WorkerError::UnsupportedRuntime),
        }

        let addr = tokio::net::lookup_host(addr).await?.next().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "the broker address resolved to no socket address",
            )
        })?;

        let cpu_slots: u64 = self
            .jobs
            .iter()
            .filter(|r| r.kind == JobKind::Cpu)
            .map(|r| u64::from(r.options.max_concurrency.get()))
            .sum();
        if cpu_slots > DEFAULT_MAX_BLOCKING_THREADS {
            warn!(
                cpu_slots,
                "the sum of CPU jobs' max_concurrency exceeds tokio's default max_blocking_threads \
                 (512); raise it with tokio::runtime::Builder::max_blocking_threads"
            );
        }

        let declarations: Vec<JobDeclaration> = self
            .jobs
            .iter()
            .map(|r| JobDeclaration {
                name: r.name.clone(),
                kind: r.kind,
                policy: JobPolicy {
                    max_concurrency: r.options.max_concurrency.get(),
                    retry: r.options.retry,
                    on_worker_failure: r.options.on_worker_failure,
                },
            })
            .collect();
        let jobs: Vec<ExecJob<S>> = self
            .jobs
            .into_iter()
            .map(|r| ExecJob {
                name: r.name,
                max_concurrency: r.options.max_concurrency.get(),
                job: r.job,
            })
            .collect();

        let (events_tx, events_rx) = tokio::sync::mpsc::unbounded_channel();
        let (commands_tx, commands_rx) = tokio::sync::mpsc::unbounded_channel();
        let executor = exec::Executor::new(self.state, jobs, commands_tx);

        let link_thread = link::spawn(LinkParams {
            addr,
            name: config.name,
            heartbeat_interval: config.heartbeat_interval,
            reconnect: config.reconnect,
            handshake_timeout: config.handshake_timeout,
            jobs: declarations,
            auth_token: config.auth_token,
            in_flight: executor.in_flight(),
            events: events_tx,
            commands: commands_rx,
        })?;

        executor
            .run(events_rx, shutdown, config.shutdown_grace)
            .await;

        match tokio::task::spawn_blocking(move || link_thread.join()).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) | Err(_) => Err(WorkerError::Io(std::io::Error::other(
                "the worker link thread panicked",
            ))),
        }
    }
}
