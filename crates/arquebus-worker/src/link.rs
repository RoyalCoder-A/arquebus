//! The link thread: owns the broker connection, heartbeats, the `Pong` watchdog, reconnects and
//! session resumption.
//!
//! It runs on a dedicated `std::thread` (`arquebus-worker-link`) with its own current-thread tokio
//! runtime, so blocking handlers on the main runtime cannot delay pings or `Pong` handling. It talks
//! to the main runtime over unbounded `tokio::sync::mpsc` channels: [`LinkEvent`]s to the executor,
//! [`LinkCommand`]s from it.
//!
//! Assignments are recorded in the in-flight table before they are forwarded to the executor, so
//! a resume lists them even if they have not started yet. Completions are kept here until the
//! broker acknowledges them and are resent after a resume; claims are identified by
//! `(job_id, lease)`. If no `Pong` arrives within the broker's `dead_after` (connected or not), the
//! link fences the in-flight table (aborting IO attempts, discarding results), drops its session and
//! unacknowledged completions, and reconnects as a new session.
//!
//! Frame size: the `Hello` handshake uses a fixed limit of 8 MiB (the protocol's default maximum
//! message size) for both the `Hello` and the broker's reply. After the `Welcome`, the connection
//! uses the broker's `max_message_size`. A completion whose `Complete` would exceed it is reported
//! as `AttemptOutcome::Internal { message: "result too large" }` instead. The broker enforces a
//! `max_message_size` of at least 64 KiB, so the replacement always fits; should it not, the
//! completion is dropped with an error log and the connection is closed.
//!
//! Timeouts: a connection attempt (TCP connect, `Hello`, reply) is limited to the configured
//! handshake timeout and counts as a failed attempt when it expires. Once connected, frames are
//! written by a writer task fed through a bounded queue, so reading, the `Pong` watchdog and the
//! shutdown deadline keep running while a write is blocked. A frame write that does not finish
//! within the session's `dead_after` counts as a lost connection (reconnect, then resume).

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::pin::pin;
use std::thread::JoinHandle;
use std::time::Duration;

use arquebus_proto::{
    AttemptOutcome, AuthToken, BrokerToWorker, FrameReader, FrameWriter, HeldJob, Hello,
    HelloReply, JobDeclaration, ProtoError, Resume, Role, WorkerMsg, split,
};
use serde::Serialize;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::mpsc::{Receiver, UnboundedReceiver, UnboundedSender};
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior};
use tracing::{debug, error, info, warn};

use crate::config::ReconnectPolicy;
use crate::error::WorkerError;
use crate::exec::{ClaimKey, InFlightTable, fence_in_flight, held_attempts, register_assignment};

/// Name of the link thread.
const THREAD_NAME: &str = "arquebus-worker-link";

/// Maximum frame body size, in bytes, used during the `Hello` handshake, before the broker's own
/// limit is known: 8 MiB, the protocol's default maximum message size.
const HANDSHAKE_MAX_MESSAGE_SIZE: usize = 8 * 1024 * 1024;

/// Message of the `Internal` outcome that replaces a completion too large to send.
const RESULT_TOO_LARGE: &str = "result too large";

/// Capacity of the queue between the link and its writer task, in frames. Frames beyond it wait
/// in the link's outbox.
const WRITE_QUEUE_CAPACITY: usize = 16;

/// Smallest period of the ping timer. Only guards the timer against a zero period: the broker
/// rejects heartbeat intervals below 100 ms at `Hello`.
const MIN_PING_PERIOD: Duration = Duration::from_millis(1);

/// Event sent from the link thread to the executor.
pub(crate) enum LinkEvent {
    /// The broker assigned an attempt, already recorded in the in-flight table.
    Assign {
        /// The claim.
        key: ClaimKey,
        /// Job name.
        job: String,
        /// Job payload.
        payload: Value,
    },
    /// A connection was established (new or resumed session); grant credits on it.
    Connected {
        /// Whether the previous session was resumed.
        resumed: bool,
        /// Connection epoch; `Ready`s must carry it.
        epoch: u64,
    },
}

/// Command sent from the executor to the link thread.
pub(crate) enum LinkCommand {
    /// Grant `slots` credits for `job` on connection `epoch` (dropped if that connection is gone).
    Ready {
        /// Job name.
        job: String,
        /// Credits to add.
        slots: u32,
        /// Connection epoch the credits were computed for.
        epoch: u64,
    },
    /// An attempt finished; report it and keep it until acknowledged.
    Complete {
        /// The claim.
        key: ClaimKey,
        /// Attempt number (for reporting).
        attempt: u32,
        /// Outcome of the attempt.
        outcome: AttemptOutcome,
    },
    /// Stop once every completion is acknowledged, or at `deadline` at the latest.
    Shutdown {
        /// Latest time to stop (`None`: no limit).
        deadline: Option<Instant>,
    },
}

/// Everything the link thread needs.
pub(crate) struct LinkParams {
    /// Broker address.
    pub(crate) addr: SocketAddr,
    /// Optional worker name.
    pub(crate) name: Option<String>,
    /// Ping interval.
    pub(crate) heartbeat_interval: Duration,
    /// Reconnect backoff.
    pub(crate) reconnect: ReconnectPolicy,
    /// Time limit of one connection attempt (connect, `Hello`, reply).
    pub(crate) handshake_timeout: Duration,
    /// Job declarations sent in `Hello`.
    pub(crate) jobs: Vec<JobDeclaration>,
    /// Shared secret token sent in every `Hello`.
    pub(crate) auth_token: Option<AuthToken>,
    /// The executor's in-flight table (for `held`).
    pub(crate) in_flight: InFlightTable,
    /// Events to the executor.
    pub(crate) events: UnboundedSender<LinkEvent>,
    /// Commands from the executor.
    pub(crate) commands: UnboundedReceiver<LinkCommand>,
}

/// Starts the link thread. Its result is `Err(WorkerError::Rejected)` if the broker rejected the
/// worker, `Err(WorkerError::Unauthorized)` if the broker rejected its token,
/// `Err(WorkerError::Io)` if its runtime could not be built, and `Ok(())` otherwise.
pub(crate) fn spawn(
    params: LinkParams,
) -> Result<JoinHandle<Result<(), WorkerError>>, WorkerError> {
    std::thread::Builder::new()
        .name(THREAD_NAME.to_owned())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            runtime.block_on(Link::new(params).run())
        })
        .map_err(WorkerError::ThreadSpawn)
}

/// Sleeps until `at`, or forever when `at` is `None`.
pub(crate) async fn sleep_opt(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Why the link stops.
enum Stop {
    /// Normal exit (shutdown finished, or the executor is gone).
    Exit,
    /// The broker rejected the worker at `Hello`.
    Rejected(String),
    /// The broker rejected the worker's authentication token at `Hello`.
    Unauthorized,
}

/// The current broker session.
struct Session {
    id: String,
    dead_after: Duration,
    /// The broker's maximum frame body size, adopted from its last `Welcome`.
    max_message_size: usize,
}

/// A completion that cannot be sent even as an `Internal` outcome; the connection is closed.
struct Unsendable;

/// A completion sent (or to send) and not yet acknowledged.
struct Pending {
    attempt: u32,
    outcome: AttemptOutcome,
}

/// Link thread state.
struct Link {
    addr: SocketAddr,
    name: Option<String>,
    heartbeat_interval: Duration,
    reconnect: ReconnectPolicy,
    handshake_timeout: Duration,
    jobs: Vec<JobDeclaration>,
    auth_token: Option<AuthToken>,
    in_flight: InFlightTable,
    events: UnboundedSender<LinkEvent>,
    commands: UnboundedReceiver<LinkCommand>,
    commands_closed: bool,
    session: Option<Session>,
    last_pong: Instant,
    /// Completions sent (or to send) and not yet acknowledged.
    pending: HashMap<ClaimKey, Pending>,
    /// Epoch of the current (or last) connection.
    epoch: u64,
    shutting_down: bool,
    shutdown_deadline: Option<Instant>,
}

impl Link {
    fn new(params: LinkParams) -> Self {
        Self {
            addr: params.addr,
            name: params.name,
            heartbeat_interval: params.heartbeat_interval,
            reconnect: params.reconnect.clamped(),
            handshake_timeout: params.handshake_timeout,
            jobs: params.jobs,
            auth_token: params.auth_token,
            in_flight: params.in_flight,
            events: params.events,
            commands: params.commands,
            commands_closed: false,
            session: None,
            last_pong: Instant::now(),
            pending: HashMap::new(),
            epoch: 0,
            shutting_down: false,
            shutdown_deadline: None,
        }
    }

    /// Connects, serves, and reconnects with backoff until shutdown or rejection.
    async fn run(mut self) -> Result<(), WorkerError> {
        let mut delay = self.reconnect.initial_delay;
        loop {
            match self.cycle(&mut delay).await {
                Ok(()) => {}
                Err(Stop::Exit) => return Ok(()),
                Err(Stop::Rejected(reason)) => {
                    warn!(reason, "the broker rejected the worker");
                    return Err(WorkerError::Rejected(reason));
                }
                Err(Stop::Unauthorized) => {
                    error!(
                        addr = %self.addr,
                        "the broker rejected the worker's authentication token; not reconnecting"
                    );
                    return Err(WorkerError::Unauthorized);
                }
            }
        }
    }

    /// One connection attempt, the session it opens (if any), and the backoff wait after it.
    async fn cycle(&mut self, delay: &mut Duration) -> Result<(), Stop> {
        self.check_done()?;
        if let Some((reader, writer)) = self.connect().await? {
            *delay = self.reconnect.initial_delay;
            self.serve(reader, writer).await?;
        }
        self.check_done()?;
        self.wait_offline(*delay).await?;
        *delay = self.reconnect.next_delay(*delay);
        Ok(())
    }

    /// Exits when shutting down and every completion is acknowledged (or dropped).
    fn check_done(&self) -> Result<(), Stop> {
        if self.shutting_down && self.pending.is_empty() {
            Err(Stop::Exit)
        } else {
            Ok(())
        }
    }

    /// When the watchdog fires: `dead_after` after the last `Pong` while a session exists.
    fn fence_at(&self) -> Option<Instant> {
        self.session
            .as_ref()
            .and_then(|s| self.last_pong.checked_add(s.dead_after))
    }

    /// When shutdown gives up waiting for acknowledgements.
    fn shutdown_at(&self) -> Option<Instant> {
        if self.shutting_down {
            self.shutdown_deadline
        } else {
            None
        }
    }

    /// Self-fence: fences the in-flight table (aborts IO attempts, discards every result), then
    /// drops the session and unacknowledged completions.
    ///
    /// The table is fenced here, synchronously, rather than by the executor, so that an assignment
    /// of the next session recorded afterwards is never discarded by this fence.
    fn fence(&mut self) {
        warn!(
            "no Pong from the broker within dead_after; fencing this worker and starting a new session"
        );
        fence_in_flight(&self.in_flight);
        self.session = None;
        self.pending.clear();
    }

    /// Handles a command while not connected.
    fn offline_command(&mut self, command: Option<LinkCommand>) -> Result<(), Stop> {
        match command {
            None => {
                self.commands_closed = true;
                if !self.shutting_down {
                    return Err(Stop::Exit);
                }
            }
            // Credits are granted again on the next connection.
            Some(LinkCommand::Ready { .. }) => {}
            Some(LinkCommand::Complete {
                key,
                attempt,
                outcome,
            }) => {
                // Without a session the attempt belongs to a fenced session; drop it.
                if self.session.is_some() {
                    self.pending.insert(key, Pending { attempt, outcome });
                }
            }
            Some(LinkCommand::Shutdown { deadline }) => {
                self.shutting_down = true;
                self.shutdown_deadline = deadline;
            }
        }
        self.check_done()
    }

    /// Processes every command already queued, without waiting.
    fn drain_commands(&mut self) -> Result<(), Stop> {
        while !self.commands_closed {
            match self.commands.try_recv() {
                Ok(command) => self.offline_command(Some(command))?,
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => self.offline_command(None)?,
            }
        }
        Ok(())
    }

    /// Waits `delay` before the next connection attempt, still handling commands, the watchdog and
    /// the shutdown deadline.
    async fn wait_offline(&mut self, delay: Duration) -> Result<(), Stop> {
        let until = Instant::now().checked_add(delay);
        loop {
            let fence_at = self.fence_at();
            let shutdown_at = self.shutdown_at();
            tokio::select! {
                () = sleep_opt(until) => return Ok(()),
                command = self.commands.recv(), if !self.commands_closed => {
                    self.offline_command(command)?;
                }
                () = sleep_opt(fence_at) => self.fence(),
                () = sleep_opt(shutdown_at) => return Err(Stop::Exit),
            }
        }
    }

    /// The worker `Hello`, carrying the configured token (if any) and `resume`.
    fn hello(&self, resume: Option<Resume>) -> Hello {
        Hello {
            protocol: Hello::PROTOCOL_VERSION,
            token: self.auth_token.clone(),
            role: Role::Worker {
                name: self.name.clone(),
                heartbeat_interval_ms: u64::try_from(self.heartbeat_interval.as_millis())
                    .unwrap_or(u64::MAX),
                jobs: self.jobs.clone(),
                resume,
            },
        }
    }

    /// Connects and performs the `Hello` handshake. Returns `Ok(None)` when the attempt failed and
    /// should be retried.
    async fn connect(&mut self) -> Result<Option<(FrameReader, FrameWriter)>, Stop> {
        // Snapshot the in-flight table before draining commands: an attempt that finishes in
        // between is then either in the snapshot or in `pending`.
        let running = held_attempts(&self.in_flight);
        self.drain_commands()?;
        let resume = self.session.as_ref().map(|session| {
            let held: HashSet<HeldJob> = running
                .into_iter()
                .chain(self.pending.iter().map(|(key, pending)| HeldJob {
                    job_id: key.job_id,
                    attempt: pending.attempt,
                    lease: key.lease,
                }))
                .collect();
            Resume {
                session_id: session.id.clone(),
                held: held.into_iter().collect(),
            }
        });
        let resuming = resume.is_some();
        let hello = self.hello(resume);

        let mut handshake = pin!(handshake(self.addr, hello, self.handshake_timeout));
        let result = loop {
            let fence_at = self.fence_at();
            let shutdown_at = self.shutdown_at();
            tokio::select! {
                result = &mut handshake => break result,
                command = self.commands.recv(), if !self.commands_closed => {
                    self.offline_command(command)?;
                }
                () = sleep_opt(fence_at) => {
                    // The resume would name a session we just abandoned; start over.
                    self.fence();
                    return Ok(None);
                }
                () = sleep_opt(shutdown_at) => return Err(Stop::Exit),
            }
        };

        match result {
            Ok((
                stream,
                HelloReply::Welcome {
                    session_id,
                    resumed,
                    dead_after_ms,
                    max_message_size,
                },
            )) => {
                if resuming && !resumed {
                    self.fence();
                }
                let max_message_size = usize::try_from(max_message_size).unwrap_or(usize::MAX);
                info!(
                    addr = %self.addr,
                    resumed,
                    max_message_size,
                    "connected to the broker"
                );
                let (reader, writer) = split(stream, max_message_size);
                self.session = Some(Session {
                    id: session_id,
                    dead_after: Duration::from_millis(dead_after_ms),
                    max_message_size,
                });
                self.last_pong = Instant::now();
                self.epoch = self.epoch.wrapping_add(1);
                self.events
                    .send(LinkEvent::Connected {
                        resumed,
                        epoch: self.epoch,
                    })
                    .map_err(|_| Stop::Exit)?;
                Ok(Some((reader, writer)))
            }
            Ok((_, HelloReply::Rejected { reason })) => Err(Stop::Rejected(reason)),
            Ok((_, HelloReply::Unauthorized {})) => Err(Stop::Unauthorized),
            Ok((_, HelloReply::ClientWelcome { .. })) => {
                warn!(
                    addr = %self.addr,
                    "protocol violation: the broker answered a worker Hello with ClientWelcome; \
                     reconnecting"
                );
                Ok(None)
            }
            Ok(_) => {
                warn!(addr = %self.addr, "unexpected handshake reply from the broker");
                Ok(None)
            }
            Err(e) => {
                warn!(addr = %self.addr, error = %e, "failed to connect to the broker");
                Ok(None)
            }
        }
    }

    /// Serves one connection until it drops (`Ok`) or the link must stop (`Err`).
    ///
    /// Frames are encoded here and handed to a writer task through a bounded queue; frames that do
    /// not fit the queue wait in a local outbox. The link therefore never awaits a write, and
    /// reading, the watchdog and the shutdown deadline keep running while the broker is slow to
    /// read. The writer task is aborted (closing the connection) when this returns.
    async fn serve(&mut self, mut reader: FrameReader, writer: FrameWriter) -> Result<(), Stop> {
        let Some(write_timeout) = self.session.as_ref().map(|s| s.dead_after) else {
            return Ok(());
        };
        let (queue, queue_rx) = tokio::sync::mpsc::channel(WRITE_QUEUE_CAPACITY);
        let mut writer_task = JoinSet::new();
        writer_task.spawn(write_frames(writer, queue_rx, write_timeout));
        let mut outbox: VecDeque<Vec<u8>> = VecDeque::new();

        let resend: Vec<ClaimKey> = self.pending.keys().copied().collect();
        for key in resend {
            if self.queue_completion(key, &mut outbox).is_err() {
                return Ok(());
            }
        }

        let period = self.heartbeat_interval.max(MIN_PING_PERIOD);
        let now = Instant::now();
        let first_ping = now.checked_add(period).unwrap_or(now);
        let mut ping = tokio::time::interval_at(first_ping, period);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            self.check_done()?;
            let fence_at = self.fence_at();
            let shutdown_at = self.shutdown_at();
            tokio::select! {
                frame = reader.recv_json::<BrokerToWorker>() => match frame {
                    Ok(Some(BrokerToWorker::Assign { job_id, job, attempt, lease, payload })) => {
                        let key = ClaimKey { job_id, lease };
                        // Record the attempt as held before forwarding it, so a resume always
                        // lists it even if the executor has not started it yet.
                        if self.pending.contains_key(&key)
                            || !register_assignment(&self.in_flight, key, attempt)
                        {
                            warn!(job_id, attempt, lease, "ignoring a duplicate assignment");
                        } else {
                            self.events
                                .send(LinkEvent::Assign { key, job, payload })
                                .map_err(|_| Stop::Exit)?;
                        }
                    }
                    Ok(Some(BrokerToWorker::Ack { job_id, lease, .. })) => {
                        self.pending.remove(&ClaimKey { job_id, lease });
                    }
                    Ok(Some(BrokerToWorker::Pong)) => self.last_pong = Instant::now(),
                    Ok(Some(_)) => {
                        warn!("unexpected message from the broker; reconnecting");
                        return Ok(());
                    }
                    Ok(None) => {
                        info!("the broker closed the connection");
                        return Ok(());
                    }
                    Err(e) => {
                        warn!(error = %e, "lost the broker connection");
                        return Ok(());
                    }
                },
                permit = queue.reserve(), if !outbox.is_empty() => {
                    let Ok(permit) = permit else {
                        warn!("lost the broker connection: the writer stopped");
                        return Ok(());
                    };
                    if let Some(body) = outbox.pop_front() {
                        permit.send(body);
                    }
                }
                joined = writer_task.join_next() => {
                    match joined {
                        Some(Ok(Err(e))) => warn!(error = %e, "lost the broker connection"),
                        Some(Err(e)) => warn!(error = %e, "the connection writer task failed"),
                        Some(Ok(Ok(()))) | None => warn!("the connection writer stopped"),
                    }
                    return Ok(());
                }
                _ = ping.tick() => queue_msg(&mut outbox, &WorkerMsg::Ping),
                () = sleep_opt(fence_at) => {
                    self.fence();
                    return Ok(());
                }
                command = self.commands.recv(), if !self.commands_closed => {
                    if self.online_command(command, &mut outbox)?.is_err() {
                        return Ok(());
                    }
                }
                () = sleep_opt(shutdown_at) => return Err(Stop::Exit),
            }
        }
    }

    /// Handles a command while connected, queueing frames on `outbox`. The outer error stops the
    /// link; the inner one means the connection must be closed (see [`Link::queue_completion`]).
    fn online_command(
        &mut self,
        command: Option<LinkCommand>,
        outbox: &mut VecDeque<Vec<u8>>,
    ) -> Result<Result<(), Unsendable>, Stop> {
        match command {
            None => {
                self.commands_closed = true;
                if !self.shutting_down {
                    return Err(Stop::Exit);
                }
                Ok(Ok(()))
            }
            Some(LinkCommand::Ready { job, slots, epoch }) => {
                if epoch != self.epoch {
                    debug!(job, "dropping credits granted for an older connection");
                    return Ok(Ok(()));
                }
                queue_msg(outbox, &WorkerMsg::Ready { job, slots });
                Ok(Ok(()))
            }
            Some(LinkCommand::Complete {
                key,
                attempt,
                outcome,
            }) => {
                self.pending.insert(key, Pending { attempt, outcome });
                Ok(self.queue_completion(key, outbox))
            }
            Some(LinkCommand::Shutdown { deadline }) => {
                self.shutting_down = true;
                self.shutdown_deadline = deadline;
                Ok(Ok(()))
            }
        }
    }
}

impl Link {
    /// Encodes the pending completion of `key` and queues it on `outbox`. If its `Complete` would
    /// exceed the broker's `max_message_size`, the stored outcome is first replaced by
    /// `Internal { message: "result too large" }`. The completion stays pending until the broker
    /// acknowledges it, and is resent after a resume.
    ///
    /// The broker's `max_message_size` is at least 64 KiB, so the replacement always fits. Should
    /// it not, the completion is dropped from `pending` with an error log and `Err` is returned:
    /// the caller closes the connection, and the attempt is no longer listed as held.
    fn queue_completion(
        &mut self,
        key: ClaimKey,
        outbox: &mut VecDeque<Vec<u8>>,
    ) -> Result<(), Unsendable> {
        let max = self
            .session
            .as_ref()
            .map_or(HANDSHAKE_MAX_MESSAGE_SIZE, |s| s.max_message_size);
        let Some(pending) = self.pending.get_mut(&key) else {
            return Ok(());
        };
        if let Some(body) = encode_completion(key, pending, max) {
            outbox.push_back(body);
            Ok(())
        } else {
            error!(
                job_id = key.job_id,
                lease = key.lease,
                max,
                "a completion does not fit the broker's maximum message size even as an internal \
                 error; dropping it and closing the connection"
            );
            self.pending.remove(&key);
            Err(Unsendable)
        }
    }
}

/// Serializes the `Complete` of a pending completion. If it would exceed `max` bytes (or fails to
/// serialize), the pending outcome is replaced by an `Internal` outcome and serialized again.
/// Returns `None` if even the replacement does not fit.
fn encode_completion(key: ClaimKey, pending: &mut Pending, max: usize) -> Option<Vec<u8>> {
    let encode = |pending: &Pending| {
        serde_json::to_vec(&WorkerMsg::Complete {
            job_id: key.job_id,
            attempt: pending.attempt,
            lease: key.lease,
            outcome: pending.outcome.clone(),
        })
    };
    let message = match encode(pending) {
        Ok(body) if body.len() <= max => return Some(body),
        Ok(body) => {
            warn!(
                job_id = key.job_id,
                lease = key.lease,
                size = body.len(),
                max,
                "the completion exceeds the broker's maximum message size; reporting it as an \
                 internal error"
            );
            RESULT_TOO_LARGE.to_owned()
        }
        Err(e) => format!("failed to serialize the completion: {e}"),
    };
    pending.outcome = AttemptOutcome::Internal { message };
    encode(pending).ok().filter(|body| body.len() <= max)
}

/// Serializes `msg` and queues it on `outbox`. A message that fails to serialize is logged and
/// skipped.
fn queue_msg<T: Serialize>(outbox: &mut VecDeque<Vec<u8>>, msg: &T) {
    match serde_json::to_vec(msg) {
        Ok(body) => outbox.push_back(body),
        Err(e) => error!(error = %e, "failed to serialize a message to the broker"),
    }
}

/// The writer task of one connection: writes every queued frame, each within `timeout`.
///
/// Returns `Ok` when the queue is closed. An oversized frame is logged and skipped (nothing was
/// written, so the connection is intact). A write error, or a write that does not finish within
/// `timeout` (the session's `dead_after`), is returned: the connection is lost.
async fn write_frames(
    mut writer: FrameWriter,
    mut queue: Receiver<Vec<u8>>,
    timeout: Duration,
) -> Result<(), ProtoError> {
    while let Some(body) = queue.recv().await {
        match tokio::time::timeout(timeout, writer.send(&body)).await {
            Ok(result) => result.or_else(not_too_large)?,
            Err(_) => {
                return Err(ProtoError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "writing a frame to the broker did not finish within dead_after",
                )));
            }
        }
    }
    Ok(())
}

/// Turns [`ProtoError::MessageTooLarge`] (nothing written) into a logged success; keeps every
/// other error.
fn not_too_large(e: ProtoError) -> Result<(), ProtoError> {
    match e {
        ProtoError::MessageTooLarge { size, max } => {
            warn!(
                size,
                max, "not sending a message that exceeds the broker's maximum message size"
            );
            Ok(())
        }
        e => Err(e),
    }
}

/// Runs [`exchange_hello`] within `timeout`; expiry is reported as a [`ProtoError::Io`] with
/// [`std::io::ErrorKind::TimedOut`] (a failed connection attempt).
async fn handshake(
    addr: SocketAddr,
    hello: Hello,
    timeout: Duration,
) -> Result<(TcpStream, HelloReply), ProtoError> {
    tokio::time::timeout(timeout, exchange_hello(addr, hello))
        .await
        .unwrap_or_else(|_| {
            Err(ProtoError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "the handshake did not finish within handshake_timeout",
            )))
        })
}

/// Opens a TCP connection, sends `hello`, and reads the broker's reply, both limited to
/// [`HANDSHAKE_MAX_MESSAGE_SIZE`]. The raw stream is returned so that the caller can split it with
/// the broker's own maximum message size. The broker sends nothing after its reply until the worker
/// does, so no bytes are lost.
async fn exchange_hello(
    addr: SocketAddr,
    hello: Hello,
) -> Result<(TcpStream, HelloReply), ProtoError> {
    let mut stream = TcpStream::connect(addr).await?;

    let body = serde_json::to_vec(&hello)?;
    let too_large = |size: usize| ProtoError::MessageTooLarge {
        size,
        max: HANDSHAKE_MAX_MESSAGE_SIZE,
    };
    if body.len() > HANDSHAKE_MAX_MESSAGE_SIZE {
        return Err(too_large(body.len()));
    }
    let len = u32::try_from(body.len()).map_err(|_| too_large(body.len()))?;
    let mut frame = Vec::with_capacity(body.len().saturating_add(4));
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(&body);
    stream.write_all(&frame).await?;
    stream.flush().await?;

    let mut header = [0_u8; 4];
    stream.read_exact(&mut header).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            ProtoError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "the broker closed the connection during the handshake",
            ))
        } else {
            ProtoError::Io(e)
        }
    })?;
    let declared = u32::from_be_bytes(header);
    let size = usize::try_from(declared).unwrap_or(usize::MAX);
    if size > HANDSHAKE_MAX_MESSAGE_SIZE {
        return Err(too_large(size));
    }
    // `read_to_end` grows the buffer as bytes arrive; the declared length is not pre-allocated.
    let mut reply = Vec::new();
    (&mut stream)
        .take(u64::from(declared))
        .read_to_end(&mut reply)
        .await?;
    if reply.len() < size {
        return Err(ProtoError::Truncated);
    }
    Ok((stream, serde_json::from_slice(&reply)?))
}
