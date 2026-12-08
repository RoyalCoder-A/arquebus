//! In-memory broker state shared by connections and background tasks: worker sessions (link,
//! credits, declarations, last ping), result waiters, re-queues of unsent jobs awaiting a retry, and
//! the dispatcher wake-up.
//!
//! All state sits behind one `std::sync::Mutex` that is never held across an `.await`.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use arquebus_proto::{BrokerToWorker, JobDeclaration, JobState};
use arquebus_repo::{JobId, Millis};
use tokio::sync::{Notify, mpsc, oneshot};

/// Channel to the task that writes frames to a worker connection.
pub(crate) type WorkerLink = mpsc::Sender<BrokerToWorker>;

/// A worker session. It outlives TCP connections and ends only when it misses pings for
/// `dead_after`.
struct Session {
    /// Writer channel of the current connection; `None` while disconnected.
    link: Option<WorkerLink>,
    /// Remaining credits per job name, granted by `Ready`.
    credits: HashMap<String, u32>,
    /// Jobs declared in the session's `Hello`.
    declarations: Vec<JobDeclaration>,
    /// When the last frame from the worker arrived.
    last_ping: Instant,
}

/// A client request waiting for a job to reach a final state.
struct Waiter {
    /// Unique id of this waiter (client request ids may be reused, so they cannot identify it).
    id: u64,
    /// Connection that registered the waiter.
    conn_id: u64,
    /// Receives the final state.
    sender: oneshot::Sender<JobState>,
}

/// A claim whose `Assign` never reached the worker and whose re-queue (`Service::unassign`) failed
/// in storage; the dispatcher retries it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Unsent {
    /// Job id.
    pub(crate) job_id: JobId,
    /// Lease of the claim.
    pub(crate) lease: u64,
    /// Session the job was claimed for.
    pub(crate) session_id: String,
}

#[derive(Default)]
struct Inner {
    sessions: BTreeMap<String, Session>,
    waiters: HashMap<JobId, Vec<Waiter>>,
    unsent: Vec<Unsent>,
}

/// Messages [`Registry::send_assigns`] could not hand over (the session is gone, its link
/// changed, or the channel is full or closed), each with the reason.
pub(crate) type NotSent = Vec<(BrokerToWorker, &'static str)>;

/// Snapshot of a session the dispatcher can assign jobs to: it has a live link and at least one
/// credit.
pub(crate) struct DispatchTarget {
    /// Session id.
    pub(crate) session_id: String,
    /// Writer channel of the session's connection.
    pub(crate) link: WorkerLink,
    /// Job names with a non-zero credit count, sorted by name.
    pub(crate) credits: Vec<(String, u32)>,
}

/// Shared in-memory broker state. Cloning is cheap; clones share the same state.
#[derive(Clone)]
pub(crate) struct Registry {
    inner: Arc<Mutex<Inner>>,
    dispatcher: Arc<Notify>,
    boot_ms: Millis,
    next_session: Arc<AtomicU64>,
    next_conn: Arc<AtomicU64>,
    next_waiter: Arc<AtomicU64>,
}

impl Registry {
    /// Creates an empty registry. `boot_ms` prefixes every session id.
    pub(crate) fn new(boot_ms: Millis) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner::default())),
            dispatcher: Arc::new(Notify::new()),
            boot_ms,
            next_session: Arc::new(AtomicU64::new(1)),
            next_conn: Arc::new(AtomicU64::new(1)),
            next_waiter: Arc::new(AtomicU64::new(1)),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // The state stays consistent even if a holder panicked: every update is a single
        // assignment or collection operation.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // ----- ids -----

    /// A new session id of the form `"{boot_ms}-{counter}"`.
    pub(crate) fn new_session_id(&self) -> String {
        let n = self.next_session.fetch_add(1, Ordering::Relaxed);
        format!("{}-{n}", self.boot_ms)
    }

    /// A new connection id, used to group a client connection's waiters.
    pub(crate) fn new_conn_id(&self) -> u64 {
        self.next_conn.fetch_add(1, Ordering::Relaxed)
    }

    // ----- dispatcher wake-up -----

    /// Wakes the dispatcher (a wake-up sent while it is busy is kept for its next wait).
    pub(crate) fn wake_dispatcher(&self) {
        self.dispatcher.notify_one();
    }

    /// Waits until [`wake_dispatcher`](Self::wake_dispatcher) is called.
    pub(crate) async fn dispatcher_woken(&self) {
        self.dispatcher.notified().await;
    }

    // ----- sessions -----

    /// Declarations of every live session (every session not yet declared dead, connected or
    /// within its `dead_after` window). Used for the conflict check (R3).
    pub(crate) fn live_declarations(&self) -> Vec<JobDeclaration> {
        self.lock()
            .sessions
            .values()
            .flat_map(|s| s.declarations.iter().cloned())
            .collect()
    }

    /// Registers a new session with a connected link, no credits, and `last_ping = now`.
    pub(crate) fn insert_session(
        &self,
        session_id: String,
        link: WorkerLink,
        declarations: Vec<JobDeclaration>,
    ) {
        self.lock().sessions.insert(
            session_id,
            Session {
                link: Some(link),
                credits: HashMap::new(),
                declarations,
                last_ping: Instant::now(),
            },
        );
    }

    /// Reattaches `link` to the live session `session_id` if its declarations equal
    /// `declarations` (order-insensitive). Credits start empty and `last_ping` is refreshed.
    ///
    /// Returns `false` (and changes nothing) if the session is unknown or the declarations differ.
    pub(crate) fn try_resume(
        &self,
        session_id: &str,
        declarations: &[JobDeclaration],
        link: WorkerLink,
    ) -> bool {
        let mut inner = self.lock();
        let Some(session) = inner.sessions.get_mut(session_id) else {
            return false;
        };
        if !same_declarations(&session.declarations, declarations) {
            return false;
        }
        session.link = Some(link);
        session.credits.clear();
        session.last_ping = Instant::now();
        true
    }

    /// Detaches the link of `session_id` after its TCP connection closed: the link becomes `None`
    /// and credits are cleared. The session itself stays until it misses pings for `dead_after`.
    ///
    /// Only detaches when the current link is `link` (a newer connection may already have resumed
    /// the session).
    pub(crate) fn detach_link(&self, session_id: &str, link: &WorkerLink) {
        let mut inner = self.lock();
        if let Some(session) = inner.sessions.get_mut(session_id)
            && session.link.as_ref().is_some_and(|l| l.same_channel(link))
        {
            session.link = None;
            session.credits.clear();
        }
    }

    /// Records that a frame arrived from `session_id` (`last_ping = now`).
    pub(crate) fn touch(&self, session_id: &str) {
        if let Some(session) = self.lock().sessions.get_mut(session_id) {
            session.last_ping = Instant::now();
        }
    }

    /// Adds `slots` credits for `job` to `session_id` and wakes the dispatcher.
    ///
    /// `link` is the link of the connection the `Ready` arrived on. Credits are only added if it is
    /// the session's current link, so `Ready` frames still buffered on a superseded connection
    /// (the session was resumed on a newer one) are ignored.
    ///
    /// Returns `false` (and changes nothing) if the session is unknown, its current link is not
    /// `link`, or it did not declare `job`.
    pub(crate) fn add_credits(
        &self,
        session_id: &str,
        link: &WorkerLink,
        job: &str,
        slots: u32,
    ) -> bool {
        {
            let mut inner = self.lock();
            let Some(session) = inner.sessions.get_mut(session_id) else {
                return false;
            };
            if !session.link.as_ref().is_some_and(|l| l.same_channel(link))
                || !session.declarations.iter().any(|d| d.name == job)
            {
                return false;
            }
            let credits = session.credits.entry(job.to_owned()).or_insert(0);
            *credits = credits.saturating_add(slots);
        }
        self.wake_dispatcher();
        true
    }

    /// Hands the `Assign`s claimed for `session_id` to its connection, under the registry lock.
    ///
    /// Nothing is sent unless the session still exists and its current link is `link` (the link
    /// seen when the dispatcher took its snapshot): the session may have been declared dead, its
    /// connection detached, or the session resumed on a newer connection after the claim. Each
    /// message handed over consumes one credit for `job`. Messages not handed over are returned so
    /// the caller can re-queue them.
    pub(crate) fn send_assigns(
        &self,
        session_id: &str,
        link: &WorkerLink,
        job: &str,
        assigns: Vec<BrokerToWorker>,
    ) -> NotSent {
        let mut inner = self.lock();
        let Some(session) = inner
            .sessions
            .get_mut(session_id)
            .filter(|s| s.link.as_ref().is_some_and(|l| l.same_channel(link)))
        else {
            return assigns
                .into_iter()
                .map(|msg| (msg, "session gone or reconnected"))
                .collect();
        };
        let mut sent: u32 = 0;
        let mut unsent = Vec::new();
        for msg in assigns {
            match link.try_send(msg) {
                Ok(()) => sent = sent.saturating_add(1),
                Err(mpsc::error::TrySendError::Closed(msg)) => unsent.push((msg, "link closed")),
                Err(mpsc::error::TrySendError::Full(msg)) => unsent.push((msg, "link full")),
            }
        }
        if sent > 0
            && let Some(credits) = session.credits.get_mut(job)
        {
            *credits = credits.saturating_sub(sent);
        }
        unsent
    }

    /// Sessions with a live link and at least one credit, in session-id order.
    pub(crate) fn dispatch_targets(&self) -> Vec<DispatchTarget> {
        self.lock()
            .sessions
            .iter()
            .filter_map(|(id, session)| {
                let link = session.link.clone()?;
                let mut credits: Vec<(String, u32)> = session
                    .credits
                    .iter()
                    .filter(|(_, n)| **n > 0)
                    .map(|(job, n)| (job.clone(), *n))
                    .collect();
                if credits.is_empty() {
                    return None;
                }
                credits.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                Some(DispatchTarget {
                    session_id: id.clone(),
                    link,
                    credits,
                })
            })
            .collect()
    }

    /// Removes every session whose last frame is older than `dead_after` and returns their ids.
    /// Dropping a removed session's link closes its connection's writer channel.
    pub(crate) fn expire_sessions(&self, dead_after: Duration) -> Vec<String> {
        let now = Instant::now();
        let mut inner = self.lock();
        let expired: Vec<String> = inner
            .sessions
            .iter()
            .filter(|(_, s)| now.saturating_duration_since(s.last_ping) > dead_after)
            .map(|(id, _)| id.clone())
            .collect();
        for id in &expired {
            inner.sessions.remove(id);
        }
        expired
    }

    // ----- unsent claims -----

    /// Records a claim whose re-queue failed, for the dispatcher to retry.
    pub(crate) fn defer_unsent(&self, unsent: Unsent) {
        self.lock().unsent.push(unsent);
    }

    /// Takes every recorded claim whose re-queue must be retried.
    pub(crate) fn take_unsent(&self) -> Vec<Unsent> {
        std::mem::take(&mut self.lock().unsent)
    }

    // ----- waiters -----

    /// Registers a waiter for `job_id` on connection `conn_id`. Returns the waiter's unique id and
    /// the receiver of the job's final state.
    pub(crate) fn add_waiter(
        &self,
        job_id: JobId,
        conn_id: u64,
    ) -> (u64, oneshot::Receiver<JobState>) {
        let id = self.next_waiter.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = oneshot::channel();
        self.lock().waiters.entry(job_id).or_default().push(Waiter {
            id,
            conn_id,
            sender,
        });
        (id, receiver)
    }

    /// Removes the waiter `waiter_id` of `job_id` (for example when its timeout fired).
    pub(crate) fn remove_waiter(&self, job_id: JobId, waiter_id: u64) {
        let mut inner = self.lock();
        if let Some(list) = inner.waiters.get_mut(&job_id) {
            list.retain(|w| w.id != waiter_id);
            if list.is_empty() {
                inner.waiters.remove(&job_id);
            }
        }
    }

    /// Removes every waiter registered by `conn_id` (the client connection closed).
    pub(crate) fn remove_conn_waiters(&self, conn_id: u64) {
        let mut inner = self.lock();
        inner.waiters.retain(|_, list| {
            list.retain(|w| w.conn_id != conn_id);
            !list.is_empty()
        });
    }

    /// Delivers the final `state` of `job_id` to all of its waiters and removes them. Waiters
    /// whose receiver is gone are skipped.
    pub(crate) fn notify_final(&self, job_id: JobId, state: &JobState) {
        let waiters = self.lock().waiters.remove(&job_id);
        for waiter in waiters.into_iter().flatten() {
            // The receiver may already be gone (timeout fired or connection closed).
            let _ = waiter.sender.send(state.clone());
        }
    }
}

/// Order-insensitive equality of two declaration lists, as multisets: every declaration occurs the
/// same number of times in both (correct even if a list repeats a declaration).
fn same_declarations(a: &[JobDeclaration], b: &[JobDeclaration]) -> bool {
    let count =
        |list: &[JobDeclaration], d: &JobDeclaration| list.iter().filter(|x| *x == d).count();
    a.len() == b.len() && a.iter().all(|d| count(a, d) == count(b, d))
}
