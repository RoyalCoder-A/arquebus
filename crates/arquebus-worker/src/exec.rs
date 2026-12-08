//! Execution on the main runtime: starts attempts assigned by the broker, tracks them in the
//! in-flight table, reports their outcomes to the link thread, and grants credits.
//!
//! In-flight table: the link thread inserts an attempt ([`register_assignment`]) *before* it
//! forwards the `Assign` to the executor, so a resume always lists an attempt that was forwarded but
//! not started yet. The executor then starts it (or drops it if the worker fenced itself in
//! between) and removes it when it finishes. Attempts are keyed by `(job_id, lease)` ([`ClaimKey`]).
//!
//! Credits: each job has a count of free slots (initially `max_concurrency`). An `Assign` takes a
//! slot; a finished attempt returns it and sends `Ready{job, 1}`. On every new connection all free
//! slots are granted again (the broker drops a session's credits when its connection drops). Slot
//! counts and `Ready` sends happen under one lock and every `Ready` carries the connection epoch it
//! was computed for, so the link thread drops `Ready`s meant for an older connection and no slot is
//! granted twice.

use std::collections::HashMap;
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arquebus_proto::{AttemptOutcome, HeldJob};
use serde_json::Value;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::Instant;
use tracing::{debug, warn};

use crate::cpu::run_cpu;
use crate::handler::{ErasedJob, LocalOutcome, State};
use crate::link::{LinkCommand, LinkEvent, sleep_opt};

/// A registered job handed to the executor.
pub(crate) struct ExecJob<S> {
    /// Job name.
    pub(crate) name: String,
    /// Per-worker concurrency limit.
    pub(crate) max_concurrency: u32,
    /// Erased handler.
    pub(crate) job: ErasedJob<S>,
}

/// A job's handler and its concurrency semaphore.
struct JobSlot<S> {
    job: ErasedJob<S>,
    permits: Arc<Semaphore>,
}

/// Identifies one claim: the job and the lease of the `Assign` that handed it out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct ClaimKey {
    /// Job id.
    pub(crate) job_id: i64,
    /// Claim lease.
    pub(crate) lease: u64,
}

/// One assigned (forwarded or running) attempt.
pub(crate) struct InFlight {
    /// Attempt number (for reporting).
    attempt: u32,
    /// Abort handle of an IO attempt's task (`None` for CPU attempts, which cannot be aborted).
    abort: Option<AbortHandle>,
    /// Set when the worker fenced itself: the attempt's outcome is dropped when it finishes.
    discard: bool,
}

/// Assigned attempts keyed by `(job_id, lease)`. Shared with the link thread, which inserts
/// assignments, reads it to build the `held` list of a resume, and fences it. The lock is never held
/// across an `.await`.
pub(crate) type InFlightTable = Arc<Mutex<HashMap<ClaimKey, InFlight>>>;

/// Locks a mutex, recovering the data if a previous holder panicked.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The attempts of the current session that are assigned and not finished (discarded attempts
/// excluded).
pub(crate) fn held_attempts(table: &InFlightTable) -> Vec<HeldJob> {
    lock(table)
        .iter()
        .filter(|(_, entry)| !entry.discard)
        .map(|(key, entry)| HeldJob {
            job_id: key.job_id,
            attempt: entry.attempt,
            lease: key.lease,
        })
        .collect()
}

/// Records an assignment in the table before it is forwarded to the executor. Returns `false` (and
/// records nothing) if the claim is already in the table, i.e. the assignment is a duplicate.
pub(crate) fn register_assignment(table: &InFlightTable, key: ClaimKey, attempt: u32) -> bool {
    let mut table = lock(table);
    if table.contains_key(&key) {
        return false;
    }
    table.insert(
        key,
        InFlight {
            attempt,
            abort: None,
            discard: false,
        },
    );
    true
}

/// Self-fence: marks every attempt discard-on-finish and aborts every started IO attempt. Attempts
/// not started yet are dropped by the executor when their `Assign` reaches it.
pub(crate) fn fence_in_flight(table: &InFlightTable) {
    let mut table = lock(table);
    for entry in table.values_mut() {
        entry.discard = true;
        if let Some(abort) = &entry.abort {
            abort.abort();
        }
    }
}

/// Credit bookkeeping (see the module docs).
struct Credits {
    /// Epoch of the connection credits are granted on; `None` before the first connection.
    epoch: Option<u64>,
    /// Set at shutdown: no more `Ready`s are sent.
    draining: bool,
    /// Free slots per job.
    free: HashMap<String, u32>,
}

/// State shared by the executor and its attempt tasks.
struct Shared {
    in_flight: InFlightTable,
    credits: Mutex<Credits>,
    commands: UnboundedSender<LinkCommand>,
}

impl Shared {
    /// Grants every free slot on the connection `epoch`.
    fn grant_all(&self, epoch: u64) {
        let mut credits = lock(&self.credits);
        credits.epoch = Some(epoch);
        if credits.draining {
            return;
        }
        for (job, &slots) in &credits.free {
            if slots > 0 {
                let _ = self.commands.send(LinkCommand::Ready {
                    job: job.clone(),
                    slots,
                    epoch,
                });
            }
        }
    }

    /// Takes one free slot of `job`.
    fn take_slot(&self, job: &str) {
        let mut credits = lock(&self.credits);
        if let Some(free) = credits.free.get_mut(job) {
            *free = free.saturating_sub(1);
        }
    }

    /// Returns one slot of `job` and grants it on the current connection.
    fn release_slot(&self, job: &str) {
        let mut credits = lock(&self.credits);
        if let Some(free) = credits.free.get_mut(job) {
            *free = free.saturating_add(1);
        }
        if credits.draining {
            return;
        }
        if let Some(epoch) = credits.epoch {
            let _ = self.commands.send(LinkCommand::Ready {
                job: job.to_owned(),
                slots: 1,
                epoch,
            });
        }
    }

    /// Stops granting credits.
    fn drain(&self) {
        lock(&self.credits).draining = true;
    }

    /// Reports the outcome of an attempt (unless it is discarded, or `outcome` is `None` because
    /// it was aborted) and removes it from the in-flight table.
    ///
    /// The `Complete` is sent while the table lock is held, so the link thread always sees the
    /// attempt either in the table or as a sent completion when it builds a resume.
    fn report(&self, key: ClaimKey, outcome: Option<AttemptOutcome>) {
        let mut table = lock(&self.in_flight);
        if let Some(entry) = table.remove(&key)
            && let (false, Some(outcome)) = (entry.discard, outcome)
        {
            let _ = self.commands.send(LinkCommand::Complete {
                key,
                attempt: entry.attempt,
                outcome,
            });
        }
    }

    /// Records the end of a started attempt: reports it (see [`Shared::report`]) and returns its
    /// slot.
    fn finish(&self, key: ClaimKey, job: &str, outcome: Option<LocalOutcome>) {
        self.report(key, outcome.map(to_attempt_outcome));
        self.release_slot(job);
    }

    /// Self-fence (see [`fence_in_flight`]).
    fn fence(&self) {
        fence_in_flight(&self.in_flight);
    }
}

/// Maps a local attempt outcome onto the wire type.
fn to_attempt_outcome(outcome: LocalOutcome) -> AttemptOutcome {
    match outcome {
        LocalOutcome::Ok { result } => AttemptOutcome::Ok { result },
        LocalOutcome::Err { error, retryable } => AttemptOutcome::Err { error, retryable },
        LocalOutcome::BadPayload { message } => AttemptOutcome::BadPayload { message },
        LocalOutcome::Panicked => AttemptOutcome::Panicked,
        LocalOutcome::Internal { message } => AttemptOutcome::Internal { message },
    }
}

/// Runs attempts on the main runtime.
pub(crate) struct Executor<S> {
    state: Arc<S>,
    jobs: HashMap<String, JobSlot<S>>,
    shared: Arc<Shared>,
    tasks: JoinSet<()>,
}

impl<S: Send + Sync + 'static> Executor<S> {
    /// Creates an executor for `jobs`; outcomes and credits go to the link via `commands`.
    pub(crate) fn new(
        state: Arc<S>,
        jobs: Vec<ExecJob<S>>,
        commands: UnboundedSender<LinkCommand>,
    ) -> Self {
        let free = jobs
            .iter()
            .map(|j| (j.name.clone(), j.max_concurrency))
            .collect();
        let jobs = jobs
            .into_iter()
            .map(|j| {
                let permits = usize::try_from(j.max_concurrency).unwrap_or(usize::MAX);
                (
                    j.name,
                    JobSlot {
                        job: j.job,
                        permits: Arc::new(Semaphore::new(permits.min(Semaphore::MAX_PERMITS))),
                    },
                )
            })
            .collect();
        Self {
            state,
            jobs,
            shared: Arc::new(Shared {
                in_flight: Arc::new(Mutex::new(HashMap::new())),
                credits: Mutex::new(Credits {
                    epoch: None,
                    draining: false,
                    free,
                }),
                commands,
            }),
            tasks: JoinSet::new(),
        }
    }

    /// The in-flight table, for the link thread.
    pub(crate) fn in_flight(&self) -> InFlightTable {
        Arc::clone(&self.shared.in_flight)
    }

    /// Processes link events until `shutdown` resolves or the link thread ends, then shuts down:
    /// stops granting credits, waits up to `grace` for running attempts (still reporting their
    /// outcomes), aborts the IO attempts left, and tells the link thread to stop.
    pub(crate) async fn run(
        mut self,
        mut events: UnboundedReceiver<LinkEvent>,
        shutdown: impl Future<Output = ()> + Send,
        grace: Duration,
    ) {
        let mut shutdown = pin!(shutdown);
        let mut link_open = true;
        loop {
            tokio::select! {
                event = events.recv() => {
                    if let Some(event) = event {
                        self.handle(event);
                    } else {
                        link_open = false;
                        break;
                    }
                }
                () = &mut shutdown => break,
                Some(_) = self.tasks.join_next(), if !self.tasks.is_empty() => {}
            }
        }

        self.shared.drain();
        let deadline = Instant::now().checked_add(grace);
        if link_open {
            while !self.tasks.is_empty() {
                tokio::select! {
                    () = sleep_opt(deadline) => break,
                    _ = self.tasks.join_next() => {}
                    event = events.recv() => {
                        if let Some(event) = event {
                            self.handle(event);
                        } else {
                            link_open = false;
                            break;
                        }
                    }
                }
            }
        }

        if !self.tasks.is_empty() {
            debug!(
                remaining = self.tasks.len(),
                "abandoning attempts still running at shutdown"
            );
        }
        self.shared.fence();
        self.tasks.abort_all();
        if link_open {
            let _ = self
                .shared
                .commands
                .send(LinkCommand::Shutdown { deadline });
        }
    }

    /// Handles one event from the link thread.
    fn handle(&mut self, event: LinkEvent) {
        match event {
            LinkEvent::Assign { key, job, payload } => self.start(key, job, payload),
            LinkEvent::Connected { resumed, epoch } => {
                debug!(resumed, "connected to the broker");
                self.shared.grant_all(epoch);
            }
        }
    }

    /// Starts one attempt, already recorded in the in-flight table by the link thread.
    fn start(&mut self, key: ClaimKey, job: String, payload: Value) {
        {
            let mut table = lock(&self.shared.in_flight);
            match table.get(&key) {
                Some(entry) if !entry.discard => {}
                Some(_) => {
                    // The worker fenced itself before the attempt started: drop it.
                    table.remove(&key);
                    return;
                }
                None => return,
            }
        }
        let Some(slot) = self.jobs.get(&job) else {
            warn!(
                job,
                "the broker assigned a job that is not registered on this worker"
            );
            self.shared.report(
                key,
                Some(AttemptOutcome::Internal {
                    message: format!("job `{job}` is not registered on this worker"),
                }),
            );
            return;
        };
        self.shared.take_slot(&job);
        let state = State(Arc::clone(&self.state));
        let permits = Arc::clone(&slot.permits);
        let shared = Arc::clone(&self.shared);

        match &slot.job {
            ErasedJob::Io(handler) => {
                let fut = handler(state, payload);
                let inner = tokio::spawn(async move {
                    match permits.acquire_owned().await {
                        Ok(permit) => {
                            let outcome = fut.await;
                            drop(permit);
                            outcome
                        }
                        Err(_) => LocalOutcome::Internal {
                            message: "the job's concurrency semaphore is closed".to_owned(),
                        },
                    }
                });
                {
                    let mut table = lock(&self.shared.in_flight);
                    match table.get_mut(&key) {
                        Some(entry) => {
                            if entry.discard {
                                // Fenced while the task was being spawned.
                                inner.abort();
                            }
                            entry.abort = Some(inner.abort_handle());
                        }
                        None => inner.abort(),
                    }
                }
                self.tasks.spawn(async move {
                    let outcome = match inner.await {
                        Ok(outcome) => Some(outcome),
                        Err(e) if e.is_panic() => Some(LocalOutcome::Panicked),
                        Err(_) => None,
                    };
                    shared.finish(key, &job, outcome);
                });
            }
            ErasedJob::Cpu(handler) => {
                let handler = Arc::clone(handler);
                self.tasks.spawn(async move {
                    let outcome = run_cpu(handler, permits, state, payload).await;
                    shared.finish(key, &job, Some(outcome));
                });
            }
        }
    }
}
