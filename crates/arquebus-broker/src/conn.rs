//! One task per TCP connection: reads `Hello`, then serves a client or a worker.
//!
//! `Hello` is checked in order: protocol version (else `Rejected`), then, if the broker has an
//! `auth_token`, the presented token (missing or wrong: `Unauthorized {}`, logged at `warn` with the
//! peer and role kind only). Both failures close the connection before any client request is
//! served or any worker session is opened or resumed. `Hello` and its token are never logged.
//!
//! Malformed frames and protocol violations close only the offending connection. Message bodies are
//! never logged (they may carry payloads or results).
//!
//! ## Frame read timeout
//!
//! Once the first byte of a frame has arrived, the whole frame must arrive within
//! `frame_read_timeout`; idle time between frames is not limited. The frame reader's `recv` is
//! cancel-safe and keeps partial frames internally, and [`FrameReader::is_mid_frame`] reports
//! whether a frame has started arriving. At the top of every iteration of a connection's
//! `tokio::select!` loop, the deadline is armed (`now + frame_read_timeout`) if the reader is mid
//! frame and no deadline is set, and cleared if it is not mid frame; it is also cleared whenever a
//! complete frame is returned. A `recv` that has read part of a frame and is waiting for more does
//! not return to the loop by itself, so the loop also wakes on a periodic tick
//! (`min(frame_read_timeout, 1 s)`) and at the deadline, re-checks, and closes the connection once
//! the deadline has passed. A connection that is not mid frame never times out.
//!
//! ## Writes
//!
//! After the handshake (`Hello` and its reply, written directly), every frame to the peer is
//! written by the connection's own writer task (see [`Outbox`]), so the connection keeps reading
//! frames and checking the frame deadline while a write is in progress. The connection hands it
//! serialized frames (`Pong`, `Ack`, client replies) through a bounded queue; a worker connection's
//! writer also reads the `Assign`s the dispatcher puts on the session's link. If the queue is full
//! the connection waits for room; that wait is bounded because every frame write (including the
//! handshake reply) must finish within `frame_read_timeout`, otherwise the writer stops and the
//! connection closes. The writer stopping for any reason (write error, write timeout, link closed)
//! closes the connection; the connection closing stops the writer, even mid write.
//!
//! The one exception is a clean end of stream from the peer (it closed its side after a complete
//! frame): the connection then closes the queue without stopping the writer, so the replies already
//! queued for the requests it handled (`Submitted`, `Ack`, ...) are still written. That flush
//! ends once the queue is empty and is bounded as a whole by `frame_read_timeout`; after it, or
//! when it runs out of time, the writer is stopped as above. While flushing, the writer takes no
//! new `Assign`s from the link (queued frames always come first, and the writer stops as soon as
//! the closed queue is empty). Broker stop, protocol errors, frame timeouts and writer failures
//! stop the writer at once; a broker stop also cuts a flush short, whether it is signalled before
//! or during the flush, so the worker link is still handed back and re-queued promptly.
//!
//! ## Worker completions
//!
//! A worker connection never waits for storage while reading frames. Each `Complete` is put on a
//! bounded queue feeding the connection's own completion task, which stores the completions
//! one at a time, in arrival order, and queues each `Ack` only after its completion was stored. So
//! a `Ping` behind a slow store is still read, counted for liveness and answered with `Pong` at
//! once (a `Pong` may therefore overtake an `Ack`). The queue is bounded twice: at most 1024
//! completions, and at most `2 × max_message_size` bytes of `Complete` frame bodies queued and not
//! yet stored (each completion counts its frame's body length and gives its share back once it has
//! been stored or dropped; one frame always fits). When either limit is reached the connection
//! waits for room before reading the next frame. If a store fails or an outcome is unsupported, the task ends
//! without that `Ack`, the connection closes, and completions still queued are dropped un-`Ack`ed
//! (the worker resends them after resuming).
//!
//! Shutdown order: on a clean end of stream, the queue is closed and the task stores every
//! completion still queued before the outbox is flushed; a broker stop during that drain, or a
//! failed store, makes the end unclean (no flush). On any other close, the task is halted: the
//! store in progress finishes and queued completions are discarded. The task always ends before
//! the outbox is finished, so its handle on the outbox queue is gone by then.
//!
//! When a worker connection closes, the writer hands the link back, and every `Assign` still
//! queued in it (never written) is re-queued with its attempt refunded (R9). An `Assign` whose
//! write had started is treated as possibly delivered and is not refunded; the worker's resume or
//! the session's death decides its fate.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use arquebus_proto::{
    AttemptOutcome, BrokerToWorker, ClientMsg, ClientReply, FrameReader, FrameWriter, HeldJob,
    Hello, HelloReply, JobDeclaration, JobState, ProtoError, Resume, Role, Wait, WorkerMsg, split,
};
use arquebus_repo::{JobId, Repo};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

use crate::broker::stopped;
use crate::config::BrokerConfig;
use crate::dispatcher::unassign;
use crate::registry::{Registry, Unsent, WorkerLink};
use crate::service::{Completion, DeclareOutcome, Service, is_final};

/// Capacity of the channel carrying `Assign`s from the dispatcher to one worker connection. The
/// dispatcher never claims more jobs than the channel has room for.
const LINK_CAPACITY: usize = 1024;

/// Capacity of the queue carrying serialized frames from a connection to its writer task.
const OUTBOX_CAPACITY: usize = 256;

/// Capacity of the queue carrying a worker connection's `Complete`s to its completion task. When
/// it is full, the connection waits for room before reading the next frame.
const COMPLETION_QUEUE_CAPACITY: usize = 1024;

/// Byte budget of a worker connection's completion queue, as a multiple of `max_message_size`:
/// the bodies of the `Complete` frames queued and not yet stored may total at most this many
/// times `max_message_size` bytes.
const COMPLETION_BUDGET_FRAMES: usize = 2;

/// Message sent to a client when a request failed in storage (details are logged, not sent).
const STORAGE_ERROR: &str = "internal storage error";

/// Shortest heartbeat interval a worker may declare, in milliseconds (R18).
const MIN_HEARTBEAT_MS: u64 = 100;

/// Everything a connection task needs. Cloning is cheap.
#[derive(Clone)]
pub(crate) struct ConnCtx<R> {
    /// Storage operations.
    pub(crate) service: Service<R>,
    /// Shared in-memory state.
    pub(crate) registry: Registry,
    /// Broker configuration.
    pub(crate) config: Arc<BrokerConfig>,
    /// Serialises the conflict check and session registration of worker `Hello`s, so two
    /// conflicting workers can never both pass the check.
    pub(crate) hello_lock: Arc<Mutex<()>>,
}

/// The connection must be closed (the reason has been logged).
struct Close;

/// Serves one connection until it closes or the broker stops.
pub(crate) async fn handle<R: Repo>(
    stream: TcpStream,
    peer: SocketAddr,
    ctx: ConnCtx<R>,
    mut stop: watch::Receiver<bool>,
) {
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(%peer, %error, "could not set TCP_NODELAY");
    }
    let frames = FrameTimer::new(ctx.config.frame_read_timeout);
    let (mut reader, mut writer) = split(stream, ctx.config.max_message_size);

    let hello = tokio::select! {
        () = stopped(&mut stop) => return,
        hello = tokio::time::timeout(ctx.config.hello_timeout, reader.recv_json::<Hello>()) => {
            let Ok(hello) = hello else {
                tracing::debug!(%peer, "no Hello within hello_timeout; closing connection");
                return;
            };
            hello
        }
    };
    let hello = match hello {
        Ok(Some(hello)) => hello,
        Ok(None) => return,
        Err(error) => {
            log_proto_error(peer, &error);
            return;
        }
    };
    if hello.protocol != Hello::PROTOCOL_VERSION {
        let reason = format!(
            "unsupported protocol version {}: this broker speaks version {}",
            hello.protocol,
            Hello::PROTOCOL_VERSION
        );
        reject(peer, &mut writer, reason, ctx.config.frame_read_timeout).await;
        return;
    }
    if let Some(expected) = &ctx.config.auth_token {
        let authorized = hello
            .token
            .as_ref()
            .is_some_and(|presented| expected.verify(presented));
        if !authorized {
            let role_kind = match &hello.role {
                Role::Client => "client",
                Role::Worker { .. } => "worker",
                _ => "unknown",
            };
            unauthorized(peer, &mut writer, role_kind, ctx.config.frame_read_timeout).await;
            return;
        }
    }

    let io = Io {
        peer,
        reader,
        writer,
        frames,
    };
    match hello.role {
        Role::Client => run_client(io, ctx, stop).await,
        Role::Worker {
            name,
            heartbeat_interval_ms,
            jobs,
            resume,
        } => {
            let hello = WorkerHello {
                name,
                heartbeat_interval_ms,
                jobs,
                resume,
            };
            run_worker(io, ctx, stop, hello).await;
        }
        _ => tracing::debug!(%peer, "unknown role in Hello; closing connection"),
    }
}

/// The I/O of one connection after `Hello`.
struct Io {
    peer: SocketAddr,
    reader: FrameReader,
    writer: FrameWriter,
    frames: FrameTimer,
}

/// Longest time between two re-checks of the frame deadline.
const FRAME_TICK_MAX: Duration = Duration::from_secs(1);

/// Shortest time between two re-checks of the frame deadline, so a zero `frame_read_timeout` does
/// not make the loop spin.
const FRAME_TICK_MIN: Duration = Duration::from_millis(1);

/// Per-frame read deadline (see the module docs).
struct FrameTimer {
    timeout: Duration,
    /// Period of the re-check tick: `min(timeout, 1 s)`, at least [`FRAME_TICK_MIN`].
    tick: Duration,
    /// Whether a frame has started arriving and has not been received completely yet.
    armed: bool,
    /// When the armed frame must be complete; `None` if that is beyond the clock's range.
    deadline: Option<Instant>,
}

impl FrameTimer {
    fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            tick: timeout.clamp(FRAME_TICK_MIN, FRAME_TICK_MAX),
            armed: false,
            deadline: None,
        }
    }

    /// Re-checks the reader: arms the deadline when it is mid frame and no deadline is set, and
    /// clears it when it is not mid frame. Returns `true` if the armed deadline has passed.
    fn check(&mut self, reader: &FrameReader) -> bool {
        if reader.is_mid_frame() {
            if !self.armed {
                self.armed = true;
                self.deadline = Instant::now().checked_add(self.timeout);
            }
        } else {
            self.frame_done();
        }
        self.armed
            && self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
    }

    /// A complete frame was received; clears the deadline.
    fn frame_done(&mut self) {
        self.armed = false;
        self.deadline = None;
    }

    /// Resolves at the next re-check: after one tick, or at the armed deadline if that is sooner.
    /// Cancel-safe.
    async fn recheck(&self) {
        let tick = Instant::now().checked_add(self.tick);
        let at = match (tick, self.deadline) {
            (Some(tick), Some(deadline)) => Some(tick.min(deadline)),
            (tick, deadline) => tick.or(deadline),
        };
        match at {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    }
}

/// Logs a connection closed because a frame did not complete within `frame_read_timeout`.
fn log_frame_timeout(peer: SocketAddr) {
    tracing::debug!(%peer, "frame not completed within frame_read_timeout; closing connection");
}

/// Replies `Rejected { reason }` (bounded by `timeout`); the caller then closes the connection.
async fn reject(peer: SocketAddr, writer: &mut FrameWriter, reason: String, timeout: Duration) {
    tracing::info!(%peer, %reason, "rejected connection");
    let reply = HelloReply::Rejected { reason };
    // Failures are logged by `write_handshake`; the connection closes either way.
    let _ = write_handshake(peer, writer, &reply, timeout).await;
}

/// Replies `Unauthorized {}` (bounded by `timeout`); the caller then closes the connection.
///
/// Logs only the peer address and the role kind (`"client"`, `"worker"` or `"unknown"`), never
/// the presented token or the worker's name.
async fn unauthorized(
    peer: SocketAddr,
    writer: &mut FrameWriter,
    role_kind: &'static str,
    timeout: Duration,
) {
    tracing::warn!(%peer, role = role_kind, "authentication failed; closing connection");
    // Failures are logged by `write_handshake`; the connection closes either way.
    let _ = write_handshake(peer, writer, &HelloReply::Unauthorized {}, timeout).await;
}

/// Writes a handshake reply directly (before the writer task exists). The write must finish
/// within `timeout`.
async fn write_handshake(
    peer: SocketAddr,
    writer: &mut FrameWriter,
    reply: &HelloReply,
    timeout: Duration,
) -> Result<(), Close> {
    match tokio::time::timeout(timeout, writer.send_json(reply)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => {
            tracing::debug!(%peer, %error, "could not send the Hello reply; closing connection");
            Err(Close)
        }
        Err(_) => {
            log_write_timeout(peer);
            Err(Close)
        }
    }
}

/// Logs a connection closed because a frame was not written within `frame_read_timeout`.
fn log_write_timeout(peer: SocketAddr) {
    tracing::debug!(%peer, "frame not written within frame_read_timeout; closing connection");
}

/// A cloneable handle on a connection's outbox queue: serializes frames and queues them for the
/// writer task. The queue closes only once every handle (and the [`Outbox`]) is gone.
#[derive(Clone)]
struct OutboxTx {
    peer: SocketAddr,
    /// Serialized frames to write.
    tx: mpsc::Sender<Vec<u8>>,
}

impl OutboxTx {
    /// Queues one frame to a worker; waits while the queue is full.
    async fn send_worker(&self, msg: &BrokerToWorker) -> Result<(), Close> {
        let bytes = serde_json::to_vec(msg).map_err(|error| {
            tracing::debug!(peer = %self.peer, category = ?error.classify(), "could not serialize a message; closing connection");
            Close
        })?;
        self.push(bytes).await
    }

    /// Queues one client reply; waits while the queue is full.
    async fn send_client(&self, reply: &ClientReply) -> Result<(), Close> {
        let bytes = serde_json::to_vec(reply).map_err(|error| {
            tracing::debug!(peer = %self.peer, category = ?error.classify(), "could not serialize a reply; closing connection");
            Close
        })?;
        self.push(bytes).await
    }

    async fn push(&self, bytes: Vec<u8>) -> Result<(), Close> {
        // An error means the writer has stopped (and logged why).
        self.tx.send(bytes).await.map_err(|_| Close)
    }
}

/// A connection's writer task and the queue feeding it (see the module docs).
struct Outbox {
    peer: SocketAddr,
    /// Queue of serialized frames to write.
    tx: OutboxTx,
    /// Dropped to stop the writer, even mid write.
    halt: oneshot::Sender<()>,
    /// The writer task; yields the worker link it was reading, if any.
    task: JoinHandle<Option<mpsc::Receiver<BrokerToWorker>>>,
}

impl Outbox {
    /// Spawns the writer task. `link` is a worker connection's link (`None` for clients).
    fn spawn(
        peer: SocketAddr,
        writer: FrameWriter,
        link: Option<mpsc::Receiver<BrokerToWorker>>,
        timeout: Duration,
    ) -> Self {
        let (tx, rx) = mpsc::channel(OUTBOX_CAPACITY);
        let (halt, halted) = oneshot::channel();
        let task = tokio::spawn(write_loop(peer, writer, rx, link, halted, timeout));
        Self {
            peer,
            tx: OutboxTx { peer, tx },
            halt,
            task,
        }
    }

    /// A cloneable handle on the queue. The queue only closes (see [`Outbox::finish`]) once every
    /// handle has been dropped.
    fn sender(&self) -> OutboxTx {
        self.tx.clone()
    }

    /// Queues one frame to a worker; waits while the queue is full.
    async fn send_worker(&self, msg: &BrokerToWorker) -> Result<(), Close> {
        self.tx.send_worker(msg).await
    }

    /// Queues one client reply; waits while the queue is full.
    async fn send_client(&self, reply: &ClientReply) -> Result<(), Close> {
        self.tx.send_client(reply).await
    }

    /// Resolves once the writer task has stopped. Cancel-safe.
    async fn closed(&self) {
        self.tx.tx.closed().await;
    }

    /// Stops the writer task and returns the worker link it was reading, with every message it had
    /// not taken yet.
    ///
    /// With `flush = Some(timeout)` (clean end of stream from the peer) the queue is closed first
    /// and the writer writes the frames already queued; it is stopped (even mid write) once
    /// `timeout` has passed, or as soon as the broker stops (`stop`; a stop signalled before the
    /// call is seen at once). With `flush = None` it is stopped at once, even mid write. Every
    /// [`OutboxTx`] from [`Outbox::sender`] must have been dropped before the call, or the queue
    /// does not close and a flush only ends at its timeout.
    async fn finish(
        self,
        flush: Option<Duration>,
        stop: &mut watch::Receiver<bool>,
    ) -> Option<mpsc::Receiver<BrokerToWorker>> {
        let Self {
            peer,
            tx,
            halt,
            mut task,
        } = self;
        drop(tx);
        if let Some(timeout) = flush {
            // Biased: a broker stop (even one signalled before this call) wins over the flush.
            tokio::select! {
                biased;
                () = stopped(stop) => {
                    tracing::debug!(%peer, "broker stopping; queued frames not flushed");
                }
                joined = tokio::time::timeout(timeout, &mut task) => {
                    if let Ok(joined) = joined {
                        return writer_link(joined);
                    }
                    tracing::debug!(
                        %peer,
                        "queued frames not written within frame_read_timeout; closing connection"
                    );
                }
            }
        }
        drop(halt);
        writer_link(task.await)
    }
}

/// The link returned by a finished writer task (`None` if the task failed).
fn writer_link(
    joined: Result<Option<mpsc::Receiver<BrokerToWorker>>, tokio::task::JoinError>,
) -> Option<mpsc::Receiver<BrokerToWorker>> {
    match joined {
        Ok(link) => link,
        Err(error) => {
            tracing::error!(%error, "connection writer task failed");
            None
        }
    }
}

/// Receives from the worker link, or never resolves if there is none. Cancel-safe.
async fn recv_link(link: &mut Option<mpsc::Receiver<BrokerToWorker>>) -> Option<BrokerToWorker> {
    match link {
        Some(link) => link.recv().await,
        None => std::future::pending().await,
    }
}

/// Body of a writer task: writes queued frames and link messages until the connection stops it
/// (`halted` resolves, or `out` is closed and every frame queued in it has been written), the link
/// closes, or a write fails or does not finish within `timeout`. Returns the link.
async fn write_loop(
    peer: SocketAddr,
    mut writer: FrameWriter,
    mut out: mpsc::Receiver<Vec<u8>>,
    mut link: Option<mpsc::Receiver<BrokerToWorker>>,
    mut halted: oneshot::Receiver<()>,
    timeout: Duration,
) -> Option<mpsc::Receiver<BrokerToWorker>> {
    loop {
        // Biased: stopping wins, then the connection's own frames (`Pong`, `Ack`, replies).
        let bytes = tokio::select! {
            biased;
            _ = &mut halted => break,
            bytes = out.recv() => match bytes {
                Some(bytes) => bytes,
                None => break,
            },
            msg = recv_link(&mut link) => {
                let Some(msg) = msg else {
                    tracing::debug!(%peer, "session ended or resumed elsewhere; closing connection");
                    break;
                };
                match serde_json::to_vec(&msg) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        tracing::debug!(%peer, category = ?error.classify(), "could not serialize a message; closing connection");
                        break;
                    }
                }
            }
        };
        tokio::select! {
            biased;
            _ = &mut halted => break,
            written = tokio::time::timeout(timeout, writer.send(&bytes)) => match written {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::debug!(%peer, %error, "could not write a frame; closing connection");
                    break;
                }
                Err(_) => {
                    log_write_timeout(peer);
                    break;
                }
            },
        }
    }
    link
}

/// `d` in whole milliseconds, saturating.
fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Logs why a connection is closed because of a read error. For JSON errors only the category and
/// position are logged, since serde's message may quote parts of the frame.
fn log_proto_error(peer: SocketAddr, error: &ProtoError) {
    match error {
        ProtoError::Json(json) => tracing::debug!(
            %peer,
            category = ?json.classify(),
            line = json.line(),
            column = json.column(),
            "malformed message; closing connection"
        ),
        other => tracing::debug!(%peer, error = %other, "connection error; closing connection"),
    }
}

// ===================================================================================== clients ==

/// State of one client connection.
struct Client<R> {
    peer: SocketAddr,
    ctx: ConnCtx<R>,
    conn_id: u64,
    /// Writer task of the connection.
    out: Outbox,
    /// Pending `Timeout`/`Forever` waits; each yields the reply to send. Dropping the set aborts
    /// them.
    waits: JoinSet<ClientReply>,
}

/// Client loop: requests are handled in order; waits run concurrently and reply when they end.
async fn run_client<R: Repo>(io: Io, ctx: ConnCtx<R>, mut stop: watch::Receiver<bool>) {
    let Io {
        peer,
        mut reader,
        mut writer,
        mut frames,
    } = io;
    let timeout = ctx.config.frame_read_timeout;
    let welcome = HelloReply::ClientWelcome {
        max_message_size: Some(u32::try_from(ctx.config.max_message_size).unwrap_or(u32::MAX)),
    };
    if write_handshake(peer, &mut writer, &welcome, timeout)
        .await
        .is_err()
    {
        return;
    }
    let conn_id = ctx.registry.new_conn_id();
    let mut client = Client {
        peer,
        ctx,
        conn_id,
        out: Outbox::spawn(peer, writer, None, timeout),
        waits: JoinSet::new(),
    };
    tracing::debug!(%peer, conn_id, "client connected");

    // `true` when the peer ended the stream cleanly: queued replies are then flushed.
    let clean_eof = loop {
        if frames.check(&reader) {
            log_frame_timeout(peer);
            break false;
        }
        // Biased: a frame that has fully arrived is taken before the deadline is re-checked.
        tokio::select! {
            biased;
            () = stopped(&mut stop) => break false,
            msg = reader.recv_json::<ClientMsg>() => match msg {
                Ok(Some(msg)) => {
                    frames.frame_done();
                    if client.handle(msg).await.is_err() {
                        break false;
                    }
                }
                Ok(None) => break true,
                Err(error) => {
                    log_proto_error(peer, &error);
                    break false;
                }
            },
            () = frames.recheck() => {}
            Some(joined) = client.waits.join_next() => {
                if let Ok(reply) = joined
                    && client.reply(&reply).await.is_err()
                {
                    break false;
                }
            }
            () = client.out.closed() => break false,
        }
    };

    // The jobs continue; only this connection's waits end.
    client.waits.abort_all();
    client.ctx.registry.remove_conn_waiters(conn_id);
    let flush = clean_eof.then_some(timeout);
    let _ = client.out.finish(flush, &mut stop).await;
    tracing::debug!(%peer, conn_id, "client disconnected");
}

impl<R: Repo> Client<R> {
    /// Queues one reply for the writer task.
    async fn reply(&mut self, reply: &ClientReply) -> Result<(), Close> {
        self.out.send_client(reply).await
    }

    /// Handles one request.
    async fn handle(&mut self, msg: ClientMsg) -> Result<(), Close> {
        match msg {
            ClientMsg::Submit {
                req_id,
                job,
                payload,
                wait,
            } => {
                if wait != Wait::NoWait && self.waits_full() {
                    return self.too_many_waits(req_id).await;
                }
                if let Some(reason) = oversized(&job, &payload, self.ctx.config.max_message_size) {
                    tracing::info!(peer = %self.peer, job = %job, "submit rejected: payload too large");
                    return self
                        .reply(&ClientReply::Error {
                            req_id,
                            message: reason,
                        })
                        .await;
                }
                let job_id = match self.ctx.service.submit(&job, &payload).await {
                    Ok(job_id) => job_id,
                    Err(error) => {
                        tracing::error!(%error, job = %job, "submit failed");
                        return self.storage_error(req_id).await;
                    }
                };
                self.reply(&ClientReply::Submitted {
                    req_id,
                    job_id: job_id.0,
                })
                .await?;
                match wait {
                    Wait::NoWait => Ok(()),
                    Wait::Timeout { ms } => {
                        self.wait(job_id, req_id, Some(Duration::from_millis(ms)))
                            .await
                    }
                    Wait::Forever => self.wait(job_id, req_id, None).await,
                }
            }
            ClientMsg::GetResult {
                req_id,
                job_id,
                wait,
            } => {
                let job_id = JobId(job_id);
                // The state is read first: a final state (or `NoWait`) is replied at once and
                // never counts against `max_pending_waits_per_conn`.
                let state = match self.ctx.service.get(job_id).await {
                    Ok(state) => state,
                    Err(error) => {
                        tracing::error!(%error, job_id = job_id.0, "reading a job failed");
                        return self.storage_error(req_id).await;
                    }
                };
                let timeout = match wait {
                    Wait::NoWait => return self.result(req_id, job_id, state).await,
                    _ if is_final(&state) => return self.result(req_id, job_id, state).await,
                    Wait::Timeout { ms } => Some(Duration::from_millis(ms)),
                    Wait::Forever => None,
                };
                // Only a wait that would register a waiter is subject to the cap.
                if self.waits_full() {
                    return self.too_many_waits(req_id).await;
                }
                self.wait(job_id, req_id, timeout).await
            }
            _ => {
                tracing::debug!(peer = %self.peer, "unsupported client message; closing connection");
                Err(Close)
            }
        }
    }

    /// Waits for `job_id` to become final: the waiter is registered first, then the current state is
    /// read, so a final state reached in between is never missed. An already-final state is replied
    /// at once; otherwise a wait task is started (`timeout = None` waits forever).
    async fn wait(
        &mut self,
        job_id: JobId,
        req_id: u64,
        timeout: Option<Duration>,
    ) -> Result<(), Close> {
        let registry = self.ctx.registry.clone();
        let (waiter_id, receiver) = registry.add_waiter(job_id, self.conn_id);
        match self.ctx.service.get(job_id).await {
            Ok(state) if is_final(&state) => {
                registry.remove_waiter(job_id, waiter_id);
                self.result(req_id, job_id, state).await
            }
            Ok(_) => {
                let waiter = Waiting {
                    service: self.ctx.service.clone(),
                    registry,
                    job_id,
                    waiter_id,
                    req_id,
                    receiver,
                };
                self.waits.spawn(waiter.run(timeout));
                Ok(())
            }
            Err(error) => {
                registry.remove_waiter(job_id, waiter_id);
                tracing::error!(%error, job_id = job_id.0, "reading a job failed");
                self.storage_error(req_id).await
            }
        }
    }

    async fn result(&mut self, req_id: u64, job_id: JobId, state: JobState) -> Result<(), Close> {
        self.reply(&ClientReply::Result {
            req_id,
            job_id: job_id.0,
            state,
        })
        .await
    }

    async fn storage_error(&mut self, req_id: u64) -> Result<(), Close> {
        self.reply(&ClientReply::Error {
            req_id,
            message: STORAGE_ERROR.to_owned(),
        })
        .await
    }

    /// Whether this connection already has `max_pending_waits_per_conn` pending waits.
    fn waits_full(&self) -> bool {
        self.waits.len() >= self.ctx.config.max_pending_waits_per_conn
    }

    /// Refuses a request whose wait would exceed `max_pending_waits_per_conn`.
    async fn too_many_waits(&mut self, req_id: u64) -> Result<(), Close> {
        let max = self.ctx.config.max_pending_waits_per_conn;
        tracing::debug!(peer = %self.peer, max, "request refused: too many pending waits");
        self.reply(&ClientReply::Error {
            req_id,
            message: format!(
                "too many pending waits on this connection (maximum {max}); nothing was done"
            ),
        })
        .await
    }
}

/// R12: checks that the `Assign` for this job would fit in one frame of `max` bytes, using the
/// widest possible job id, attempt and lease. Returns the rejection reason if it would not (or if it
/// cannot be serialized).
///
/// The size is the serialized envelope (with a `null` payload) plus the payload's serialized
/// length, counted without copying the payload.
fn oversized(job: &str, payload: &serde_json::Value, max: usize) -> Option<String> {
    let envelope = BrokerToWorker::Assign {
        job_id: i64::MIN,
        job: job.to_owned(),
        attempt: u32::MAX,
        lease: u64::MAX,
        payload: serde_json::Value::Null,
    };
    let mut counter = ByteCounter(0);
    let size = serde_json::to_vec(&envelope)
        .and_then(|bytes| serde_json::to_writer(&mut counter, payload).map(|()| bytes.len()))
        .map(|envelope_len| {
            envelope_len
                .saturating_sub("null".len())
                .saturating_add(counter.0)
        });
    match size {
        Ok(size) if size <= max => None,
        Ok(size) => Some(format!(
            "payload too large: the job's Assign message would be {size} bytes, over the broker's \
             maximum message size of {max} bytes"
        )),
        Err(_) => Some("payload could not be serialized".to_owned()),
    }
}

/// An `io::Write` that only counts the bytes written to it.
struct ByteCounter(usize);

impl std::io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// One pending `Timeout`/`Forever` wait.
struct Waiting<R> {
    service: Service<R>,
    registry: Registry,
    job_id: JobId,
    /// Unique id of the registered waiter.
    waiter_id: u64,
    req_id: u64,
    receiver: oneshot::Receiver<JobState>,
}

impl<R: Repo> Waiting<R> {
    /// Body of one wait task: the final state as `Result`, or `Pending` when `timeout` expires (the
    /// waiter is then removed; `timeout = None` waits forever). If the waiter is dropped without a
    /// state while the connection is open, the current state is read and replied instead.
    async fn run(mut self, timeout: Option<Duration>) -> ClientReply {
        let received = match timeout {
            None => Some((&mut self.receiver).await),
            Some(timeout) => tokio::time::timeout(timeout, &mut self.receiver).await.ok(),
        };
        match received {
            Some(Ok(state)) => self.result(state),
            Some(Err(_)) => self.current().await,
            None => {
                self.registry.remove_waiter(self.job_id, self.waiter_id);
                // The final state may have been delivered just before the waiter was removed.
                match self.receiver.try_recv() {
                    Ok(state) => self.result(state),
                    Err(_) => ClientReply::Pending {
                        req_id: self.req_id,
                        job_id: self.job_id.0,
                    },
                }
            }
        }
    }

    fn result(&self, state: JobState) -> ClientReply {
        ClientReply::Result {
            req_id: self.req_id,
            job_id: self.job_id.0,
            state,
        }
    }

    /// The job's current state as `Result`, or `Error` if it cannot be read.
    async fn current(&self) -> ClientReply {
        match self.service.get(self.job_id).await {
            Ok(state) => self.result(state),
            Err(error) => {
                tracing::error!(%error, job_id = self.job_id.0, "reading a job failed");
                ClientReply::Error {
                    req_id: self.req_id,
                    message: STORAGE_ERROR.to_owned(),
                }
            }
        }
    }
}

// ===================================================================================== workers ==

/// The worker fields of `Hello`.
struct WorkerHello {
    name: Option<String>,
    heartbeat_interval_ms: u64,
    jobs: Vec<JobDeclaration>,
    resume: Option<Resume>,
}

/// Result of registering a worker session.
enum Opened {
    /// The session is registered with this connection's link.
    Session { id: String, resumed: bool },
    /// The declarations conflict with a live session's; reply `Rejected`.
    Rejected(String),
    /// A storage error occurred (logged); close without a reply so the worker retries.
    Failed,
}

/// Validates a worker `Hello` (R18): unique job names, `max_concurrency` and `max_attempts` at
/// most `i32::MAX`, and a heartbeat interval of at least [`MIN_HEARTBEAT_MS`]. Returns the
/// rejection reason of the first violation.
fn invalid_worker_hello(hello: &WorkerHello) -> Option<String> {
    let interval = hello.heartbeat_interval_ms;
    if interval < MIN_HEARTBEAT_MS {
        return Some(format!(
            "invalid Hello: heartbeat interval {interval} ms is too short; the minimum is \
             {MIN_HEARTBEAT_MS} ms"
        ));
    }
    let mut names = HashSet::new();
    for job in &hello.jobs {
        if !names.insert(job.name.as_str()) {
            return Some(format!(
                "invalid Hello: job `{}` is declared more than once",
                job.name
            ));
        }
        let max_concurrency = job.policy.max_concurrency;
        if i32::try_from(max_concurrency).is_err() {
            return Some(format!(
                "invalid Hello: job `{}`: max_concurrency {max_concurrency} exceeds the maximum of {}",
                job.name,
                i32::MAX
            ));
        }
        let max_attempts = job.policy.retry.max_attempts.get();
        if i32::try_from(max_attempts).is_err() {
            return Some(format!(
                "invalid Hello: job `{}`: retry.max_attempts {max_attempts} exceeds the maximum of {}",
                job.name,
                i32::MAX
            ));
        }
    }
    None
}

/// Worker connection: `Hello` validation (R18), heartbeat check (R5), session registration or
/// resume, then the frame loop.
async fn run_worker<R: Repo>(
    io: Io,
    ctx: ConnCtx<R>,
    mut stop: watch::Receiver<bool>,
    hello: WorkerHello,
) {
    let Io {
        peer,
        mut reader,
        mut writer,
        mut frames,
    } = io;
    let timeout = ctx.config.frame_read_timeout;
    if let Some(reason) = invalid_worker_hello(&hello) {
        reject(peer, &mut writer, reason, timeout).await;
        return;
    }
    let dead_after_ms = millis(ctx.config.dead_after);
    let interval = hello.heartbeat_interval_ms;
    if interval.saturating_mul(2) > dead_after_ms {
        let reason = format!(
            "heartbeat interval {interval} ms is too long: 2 × interval must be ≤ dead_after {dead_after_ms} ms"
        );
        reject(peer, &mut writer, reason, timeout).await;
        return;
    }

    // The registry holds the only strong sender, so the channel closes when the session expires
    // or a newer connection resumes it; this connection keeps a weak handle for `detach_link`.
    let (link, link_rx) = mpsc::channel(LINK_CAPACITY);
    let weak_link = link.downgrade();

    let (session_id, resumed) = match open_session(&ctx, &hello, link).await {
        Opened::Session { id, resumed } => (id, resumed),
        Opened::Rejected(reason) => {
            reject(peer, &mut writer, reason, timeout).await;
            return;
        }
        Opened::Failed => return,
    };
    let name = hello.name.as_deref().unwrap_or("");
    tracing::info!(%peer, worker = name, session = %session_id, resumed, "worker connected");

    let welcome = HelloReply::Welcome {
        session_id: session_id.clone(),
        resumed,
        dead_after_ms,
        max_message_size: u32::try_from(ctx.config.max_message_size).unwrap_or(u32::MAX),
    };
    let link_rx = if write_handshake(peer, &mut writer, &welcome, timeout)
        .await
        .is_err()
    {
        Some(link_rx)
    } else {
        // Assigns queued on the link before Welcome was written are written after it.
        let out = Outbox::spawn(peer, writer, Some(link_rx), timeout);
        let Completer {
            tx: completions,
            halt,
            mut task,
            budget,
        } = Completer::spawn(ctx.clone(), peer, session_id.clone(), out.sender());
        let conn = WorkerConn {
            ctx: &ctx,
            peer,
            session_id: &session_id,
            link: &weak_link,
            out: &out,
            completions: &completions,
            budget: &budget,
        };
        let clean_eof = conn
            .serve(&mut reader, &mut frames, &mut stop, &mut task)
            .await;
        // Closing the queue lets the completion task end once it is empty.
        drop(completions);
        let drained = if clean_eof {
            // Every completion received before the end of stream is stored and `Ack`ed, unless
            // the broker stops (then only the store in progress finishes) or a store fails.
            // Biased: a broker stop (even one signalled before this point) wins over the drain.
            let stopping = tokio::select! {
                biased;
                () = stopped(&mut stop) => true,
                () = task.ended() => false,
            };
            drop(halt);
            let stored = task.join().await.is_ok();
            !stopping && stored
        } else {
            // The store in progress, if any, finishes; queued completions are discarded without
            // `Ack`, and the worker resends them after resuming.
            drop(halt);
            let _ = task.join().await;
            false
        };
        // The completion task has ended, so its outbox handle is gone and the queue can close. On
        // a clean, fully drained end of stream, queued frames (`Ack`, `Pong`) are flushed first;
        // `Assign`s still on the link are not written and are re-queued below.
        out.finish(drained.then_some(timeout), &mut stop).await
    };

    // Disconnect only detaches the link; the session lives until it misses pings for dead_after.
    if let Some(link) = weak_link.upgrade() {
        ctx.registry.detach_link(&session_id, &link);
    }
    match link_rx {
        Some(mut link_rx) => unassign_unsent(&ctx, &session_id, &mut link_rx).await,
        None => {
            tracing::error!(%peer, session = %session_id, "the link was lost; Assigns still queued in it are not re-queued");
        }
    }
    tracing::info!(%peer, worker = name, session = %session_id, "worker disconnected");
}

/// A worker connection after `Welcome`.
struct WorkerConn<'a, R> {
    ctx: &'a ConnCtx<R>,
    peer: SocketAddr,
    session_id: &'a str,
    /// This connection's link (weak: the registry holds the only strong sender).
    link: &'a mpsc::WeakSender<BrokerToWorker>,
    /// Writer task of the connection.
    out: &'a Outbox,
    /// Queue feeding the connection's completion task.
    completions: &'a mpsc::Sender<PendingCompletion>,
    /// Byte budget of the completion queue (see the module docs).
    budget: &'a CompletionBudget,
}

impl<R: Repo> WorkerConn<'_, R> {
    /// Frame loop: until the peer closes, a frame is malformed or late, a message fails, the
    /// writer stops (which includes the session ending or being resumed elsewhere), the
    /// completion task ends (a store failed, an outcome was unsupported, or the writer stopped),
    /// or the broker stops. Returns `true` if the loop ended because the peer ended the stream
    /// cleanly.
    async fn serve(
        &self,
        reader: &mut FrameReader,
        frames: &mut FrameTimer,
        stop: &mut watch::Receiver<bool>,
        completer: &mut CompletionTask,
    ) -> bool {
        let peer = self.peer;
        loop {
            if frames.check(reader) {
                log_frame_timeout(peer);
                return false;
            }
            // Biased: a frame that has fully arrived is taken before the deadline is re-checked.
            tokio::select! {
                biased;
                () = stopped(stop) => return false,
                frame = reader.recv() => match frame {
                    Ok(Some(bytes)) => {
                        frames.frame_done();
                        let size = bytes.len();
                        let msg = match serde_json::from_slice::<WorkerMsg>(&bytes) {
                            Ok(msg) => msg,
                            Err(error) => {
                                log_proto_error(peer, &ProtoError::from(error));
                                return false;
                            }
                        };
                        drop(bytes);
                        self.ctx.registry.touch(self.session_id);
                        if self.handle(msg, size).await.is_err() {
                            return false;
                        }
                    }
                    Ok(None) => return true,
                    Err(error) => {
                        log_proto_error(peer, &error);
                        return false;
                    }
                },
                () = frames.recheck() => {}
                () = self.out.closed() => return false,
                () = completer.ended() => return false,
            }
        }
    }

    /// Handles one frame from the worker, whose body was `size` bytes long. Never waits for
    /// storage: a `Complete` is queued for the completion task, waiting only while that queue is
    /// full or its byte budget is used up.
    async fn handle(&self, msg: WorkerMsg, size: usize) -> Result<(), Close> {
        let (ctx, peer, session_id) = (self.ctx, self.peer, self.session_id);
        match msg {
            WorkerMsg::Ping => self.out.send_worker(&BrokerToWorker::Pong).await,
            WorkerMsg::Ready { job, slots } => {
                // Credits count only if this connection's link is still the session's current one.
                let added = self
                    .link
                    .upgrade()
                    .is_some_and(|link| ctx.registry.add_credits(session_id, &link, &job, slots));
                if !added {
                    tracing::debug!(%peer, session = %session_id, job = %job, "Ready ignored (job not declared, or this connection is no longer the session's)");
                }
                Ok(())
            }
            WorkerMsg::Complete {
                job_id,
                attempt,
                lease,
                outcome,
            } => {
                let budget = self.budget.acquire(size).await?;
                let pending = PendingCompletion {
                    job_id,
                    attempt,
                    lease,
                    outcome,
                    _budget: budget,
                };
                // An error means the completion task has ended (and logged why).
                self.completions.send(pending).await.map_err(|_| Close)
            }
            _ => {
                tracing::debug!(%peer, "unsupported worker message; closing connection");
                Err(Close)
            }
        }
    }
}

/// A `Complete` received from the worker, waiting to be stored by the completion task.
struct PendingCompletion {
    job_id: i64,
    attempt: u32,
    lease: u64,
    outcome: AttemptOutcome,
    /// The completion's share of the queue's byte budget; released when the completion has been
    /// stored or is dropped.
    _budget: OwnedSemaphorePermit,
}

/// Byte budget of a worker connection's completion queue: a semaphore with one permit per byte.
struct CompletionBudget {
    bytes: Arc<Semaphore>,
    /// Total permits; no single acquire asks for more, so one frame always fits.
    total: usize,
}

impl CompletionBudget {
    /// A budget of `COMPLETION_BUDGET_FRAMES × max_message_size` bytes (capped at the semaphore's
    /// limit).
    fn new(max_message_size: usize) -> Self {
        let total = max_message_size
            .saturating_mul(COMPLETION_BUDGET_FRAMES)
            .min(Semaphore::MAX_PERMITS);
        Self {
            bytes: Arc::new(Semaphore::new(total)),
            total,
        }
    }

    /// Waits until `size` bytes of budget are free and takes them. A frame body is at most
    /// `max_message_size` bytes; the request is capped at the total (and at `u32::MAX`, the most
    /// one acquire can ask for), so it can always be met once earlier completions are stored.
    async fn acquire(&self, size: usize) -> Result<OwnedSemaphorePermit, Close> {
        let wanted = size.min(self.total);
        let wanted = u32::try_from(wanted).unwrap_or(u32::MAX);
        // The semaphore is never closed; an error is treated as a closed connection.
        Arc::clone(&self.bytes)
            .acquire_many_owned(wanted)
            .await
            .map_err(|_| Close)
    }
}

/// A worker connection's completion task and the queue feeding it (see the module docs).
struct Completer {
    /// Queue of completions to store; dropping it lets the task end once the queue is empty.
    tx: mpsc::Sender<PendingCompletion>,
    /// Dropped to stop the task after the store in progress, discarding queued completions.
    halt: oneshot::Sender<()>,
    /// The task.
    task: CompletionTask,
    /// Byte budget of the queue: `COMPLETION_BUDGET_FRAMES × max_message_size` bytes of
    /// `Complete` frame bodies queued and not yet stored.
    budget: CompletionBudget,
}

impl Completer {
    /// Spawns the completion task of a worker connection; `out` is the connection's outbox, for
    /// the `Ack`s.
    fn spawn<R: Repo>(
        ctx: ConnCtx<R>,
        peer: SocketAddr,
        session_id: String,
        out: OutboxTx,
    ) -> Self {
        let (tx, rx) = mpsc::channel(COMPLETION_QUEUE_CAPACITY);
        let (halt, halted) = oneshot::channel();
        let budget = CompletionBudget::new(ctx.config.max_message_size);
        let handle = tokio::spawn(complete_loop(ctx, peer, session_id, out, rx, halted));
        Self {
            tx,
            halt,
            budget,
            task: CompletionTask {
                handle,
                result: None,
            },
        }
    }
}

/// The join handle of a completion task, remembering its result once it has ended (a
/// [`JoinHandle`] must not be polled again after it has returned).
struct CompletionTask {
    handle: JoinHandle<Result<(), Close>>,
    /// The task's result once it has ended; a failed (panicked) task counts as `Err(Close)`.
    result: Option<Result<(), Close>>,
}

impl CompletionTask {
    /// Resolves once the task has ended (at once if it already has). Cancel-safe.
    async fn ended(&mut self) {
        if self.result.is_some() {
            return;
        }
        let result = match (&mut self.handle).await {
            Ok(result) => result,
            Err(error) => {
                tracing::error!(%error, "connection completion task failed");
                Err(Close)
            }
        };
        self.result = Some(result);
    }

    /// Waits for the task to end and returns its result.
    async fn join(mut self) -> Result<(), Close> {
        self.ended().await;
        self.result.unwrap_or(Err(Close))
    }
}

/// Body of a completion task: stores the connection's completions one at a time, in arrival
/// order, until the queue is closed and empty or `halted` resolves (checked only between
/// completions, so a store in progress always finishes). Returns `Err(Close)` as soon as one
/// completion fails (its `Ack` is not sent and later queued completions are dropped).
async fn complete_loop<R: Repo>(
    ctx: ConnCtx<R>,
    peer: SocketAddr,
    session_id: String,
    out: OutboxTx,
    mut rx: mpsc::Receiver<PendingCompletion>,
    mut halted: oneshot::Receiver<()>,
) -> Result<(), Close> {
    loop {
        // Biased: a halt wins over the completions still queued.
        tokio::select! {
            biased;
            _ = &mut halted => return Ok(()),
            completion = rx.recv() => match completion {
                Some(completion) => {
                    store_completion(&ctx, peer, &session_id, &out, completion).await?;
                }
                None => return Ok(()),
            },
        }
    }
}

/// Stores one completion and, once it is stored, queues its `Ack`.
async fn store_completion<R: Repo>(
    ctx: &ConnCtx<R>,
    peer: SocketAddr,
    session_id: &str,
    out: &OutboxTx,
    completion: PendingCompletion,
) -> Result<(), Close> {
    let PendingCompletion {
        job_id,
        attempt,
        lease,
        outcome,
        _budget,
    } = completion;
    let ack = BrokerToWorker::Ack {
        job_id,
        attempt,
        lease,
    };
    match ctx
        .service
        .complete(JobId(job_id), lease, session_id, outcome)
        .await
    {
        Ok(Completion::Final(state)) => {
            let sent = out.send_worker(&ack).await;
            ctx.registry.notify_final(JobId(job_id), &state);
            sent
        }
        Ok(Completion::Requeued) => {
            let sent = out.send_worker(&ack).await;
            ctx.registry.wake_dispatcher();
            sent
        }
        Ok(Completion::Stale) => out.send_worker(&ack).await,
        Ok(Completion::Unsupported) => {
            tracing::debug!(%peer, job_id, lease, "unsupported attempt outcome; closing connection");
            Err(Close)
        }
        Err(error) => {
            // R20: no Ack, and the connection closes, so the worker resumes its session and
            // resends the completion.
            tracing::error!(%error, job_id, lease, "recording a completion failed; closing the connection");
            Err(Close)
        }
    }
}

/// Registers the worker's session, holding `hello_lock` so the conflict check and the
/// registration happen atomically with respect to other worker `Hello`s.
///
/// A `resume` naming a live session with equal declarations reattaches `link` to it and re-queues
/// (with refund) every running job of the session the worker does not hold (R4). Otherwise a new
/// session is created after the conflict check (R3); this also applies when a worker resumes with
/// changed declarations, which then conflict with its own still-live old session (R11).
async fn open_session<R: Repo>(ctx: &ConnCtx<R>, hello: &WorkerHello, link: WorkerLink) -> Opened {
    let guard = ctx.hello_lock.lock().await;

    if let Some(resume) = &hello.resume
        && ctx
            .registry
            .try_resume(&resume.session_id, &hello.jobs, link.clone())
    {
        drop(guard);
        return resume_session(ctx, &resume.session_id, &resume.held, &link).await;
    }

    let live = ctx.registry.live_declarations();
    match ctx.service.declare(&hello.jobs, &live).await {
        Ok(DeclareOutcome::Accepted) => {
            let id = ctx.registry.new_session_id();
            ctx.registry
                .insert_session(id.clone(), link, hello.jobs.clone());
            Opened::Session { id, resumed: false }
        }
        Ok(DeclareOutcome::Conflict(reason)) => Opened::Rejected(reason),
        Err(error) => {
            tracing::error!(%error, "storing job definitions failed");
            Opened::Failed
        }
    }
}

/// Runs `Service::resume` for a reattached session. On a storage error the link is detached again
/// and the connection closes without a reply, so the worker reconnects and retries the resume.
async fn resume_session<R: Repo>(
    ctx: &ConnCtx<R>,
    session_id: &str,
    held: &[HeldJob],
    link: &WorkerLink,
) -> Opened {
    match ctx.service.resume(session_id, held).await {
        Ok(requeued) => {
            if requeued > 0 {
                tracing::info!(session = %session_id, requeued, "re-queued jobs the resuming worker does not hold");
                ctx.registry.wake_dispatcher();
            }
            Opened::Session {
                id: session_id.to_owned(),
                resumed: true,
            }
        }
        Err(error) => {
            tracing::error!(%error, session = %session_id, "resuming a session failed");
            ctx.registry.detach_link(session_id, link);
            Opened::Failed
        }
    }
}

/// Closes the link channel and re-queues (with refund, R9) every `Assign` still queued in it: they
/// were never written to the worker. A re-queue that fails in storage is retried by the dispatcher.
async fn unassign_unsent<R: Repo>(
    ctx: &ConnCtx<R>,
    session_id: &str,
    link_rx: &mut mpsc::Receiver<BrokerToWorker>,
) {
    link_rx.close();
    let mut requeued = false;
    while let Ok(msg) = link_rx.try_recv() {
        if let BrokerToWorker::Assign { job_id, lease, .. } = msg {
            let unsent = Unsent {
                job_id: JobId(job_id),
                lease,
                session_id: session_id.to_owned(),
            };
            requeued |= unassign(&ctx.service, &ctx.registry, unsent).await;
        }
    }
    if requeued {
        ctx.registry.wake_dispatcher();
    }
}
