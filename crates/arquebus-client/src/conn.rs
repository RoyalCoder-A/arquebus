//! One live TCP connection to the broker.
//!
//! A [`Connection`] is created by [`Connection::open`], which performs the `Hello` handshake on the
//! raw stream (limited to 8 MiB) and then splits it with the maximum frame size the broker
//! advertised in `ClientWelcome` (8 MiB when absent). Two tasks run per connection:
//!
//! - the **writer task** owns the [`FrameWriter`] and writes already-serialized request bodies
//!   received on a bounded channel, in order. Requests serialize and size-check their body before
//!   enqueueing, so a caller that gives up never leaves a half-written frame. A write failure marks
//!   the connection dead.
//! - the **reader task** owns the [`FrameReader`] and routes every reply by `req_id` to the
//!   pending request it answers. Replies for unknown request ids (the caller gave up) are dropped.
//!   End of stream or a read error marks the connection dead.
//!
//! When the connection is marked dead, every pending request completes with
//! [`Outcome::Lost`] carrying the job id learned so far. When the last [`Connection`] handle is
//! dropped, both tasks are aborted, which closes the TCP connection and drops any bodies still
//! queued (no request is waiting for them any more). Aborting the writer also frees it if it is
//! blocked on a broker that stopped reading.
//!
//! Nothing in this module logs payloads, results, error values, or the token.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arquebus_proto::{
    AuthToken, ClientReply, FrameReader, FrameWriter, Hello, HelloReply, JobState, ProtoError,
    Role, split,
};
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;
use tracing::debug;

use crate::{ClientError, JobId};

/// Maximum frame body size used when the broker does not advertise one (8 MiB).
const DEFAULT_MAX_MESSAGE_SIZE: usize = 8 * 1024 * 1024;

/// Maximum frame body size for the `Hello` exchange, before the broker's limit is known (8 MiB).
const HANDSHAKE_MAX_MESSAGE_SIZE: usize = 8 * 1024 * 1024;

/// Capacity of the channel feeding the writer task.
const WRITE_QUEUE_CAPACITY: usize = 1024;

/// What a pending request is waiting for; decides which replies are terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestKind {
    /// `Submit` with `NoWait`: `Submitted` is terminal.
    SubmitNoWait,
    /// `Submit` with a wait: `Submitted` records the job id, then `Result`/`Pending`/`Error` is
    /// terminal.
    SubmitWait,
    /// `GetResult`: `Result`/`Pending`/`Error` is terminal.
    GetResult,
}

/// Terminal outcome of a request, delivered to the waiting caller.
#[derive(Debug)]
pub(crate) enum Outcome {
    /// The broker stored the job (terminal only for [`RequestKind::SubmitNoWait`]).
    Submitted(JobId),
    /// A job state.
    Result {
        /// Job id from the reply.
        job_id: JobId,
        /// The state.
        state: JobState,
    },
    /// The wait timed out; the job continues.
    Pending {
        /// Job id from the reply.
        job_id: JobId,
    },
    /// The broker answered with an error.
    Error {
        /// Job id known when the error arrived.
        job_id: Option<JobId>,
        /// The broker's message.
        message: String,
    },
    /// A reply that does not fit the request (or could not be decoded).
    Unexpected,
    /// The connection was lost before a terminal reply.
    Lost {
        /// Job id known when the connection was lost.
        job_id: Option<JobId>,
    },
}

/// A request waiting for its terminal reply.
#[derive(Debug)]
struct PendingRequest {
    tx: oneshot::Sender<Outcome>,
    kind: RequestKind,
    /// Job id learned from `Submitted`; always `None` for `GetResult`.
    job_id: Option<JobId>,
}

/// Pending requests and the dead flag, guarded together so that no request can be registered
/// after the connection has failed its pending requests.
#[derive(Debug, Default)]
struct State {
    dead: bool,
    pending: HashMap<u64, PendingRequest>,
}

/// State shared by a [`Connection`], its tasks, and its request guards.
#[derive(Debug, Default)]
struct Shared {
    state: Mutex<State>,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Marks the connection dead and completes every pending request with [`Outcome::Lost`].
    fn fail_all(&self) {
        let drained: Vec<PendingRequest> = {
            let mut state = self.lock();
            state.dead = true;
            state.pending.drain().map(|(_, p)| p).collect()
        };
        for p in drained {
            let _ = p.tx.send(Outcome::Lost { job_id: p.job_id });
        }
    }

    /// Removes the request `req_id` and completes it with `outcome`.
    fn complete(&self, req_id: u64, outcome: Outcome) {
        let entry = self.lock().pending.remove(&req_id);
        if let Some(p) = entry {
            let _ = p.tx.send(outcome);
        } else {
            debug!(
                req_id,
                "dropping a reply for a request that is no longer pending"
            );
        }
    }

    /// Routes one decoded reply to its pending request.
    fn route(&self, reply: KnownReply) {
        let (req_id, outcome) = {
            let mut state = self.lock();
            let req_id = reply.req_id();
            let Some(entry) = state.pending.get_mut(&req_id) else {
                debug!(
                    req_id,
                    "dropping a reply for a request that is no longer pending"
                );
                return;
            };
            let outcome = match (reply, entry.kind) {
                (KnownReply::Submitted { job_id, .. }, RequestKind::SubmitNoWait) => {
                    Outcome::Submitted(job_id)
                }
                (KnownReply::Submitted { job_id, .. }, RequestKind::SubmitWait) => {
                    entry.job_id = Some(job_id);
                    return;
                }
                (KnownReply::Submitted { .. }, RequestKind::GetResult)
                | (
                    KnownReply::Result { .. } | KnownReply::Pending { .. },
                    RequestKind::SubmitNoWait,
                ) => Outcome::Unexpected,
                (KnownReply::Result { job_id, state, .. }, _) => Outcome::Result { job_id, state },
                (KnownReply::Pending { job_id, .. }, _) => Outcome::Pending { job_id },
                (KnownReply::Error { message, .. }, _) => Outcome::Error {
                    job_id: entry.job_id,
                    message,
                },
            };
            (req_id, outcome)
        };
        self.complete(req_id, outcome);
    }
}

/// A [`ClientReply`] variant this client understands, with ids converted to [`JobId`].
enum KnownReply {
    Submitted {
        req_id: u64,
        job_id: JobId,
    },
    Result {
        req_id: u64,
        job_id: JobId,
        state: JobState,
    },
    Pending {
        req_id: u64,
        job_id: JobId,
    },
    Error {
        req_id: u64,
        message: String,
    },
}

impl KnownReply {
    fn from_reply(reply: ClientReply) -> Option<Self> {
        Some(match reply {
            ClientReply::Submitted { req_id, job_id } => Self::Submitted {
                req_id,
                job_id: JobId(job_id),
            },
            ClientReply::Result {
                req_id,
                job_id,
                state,
            } => Self::Result {
                req_id,
                job_id: JobId(job_id),
                state,
            },
            ClientReply::Pending { req_id, job_id } => Self::Pending {
                req_id,
                job_id: JobId(job_id),
            },
            ClientReply::Error { req_id, message } => Self::Error { req_id, message },
            _ => return None,
        })
    }

    fn req_id(&self) -> u64 {
        match self {
            Self::Submitted { req_id, .. }
            | Self::Result { req_id, .. }
            | Self::Pending { req_id, .. }
            | Self::Error { req_id, .. } => *req_id,
        }
    }
}

/// Only the `req_id` of a reply, used when the full reply cannot be decoded.
#[derive(Deserialize)]
struct ReqIdOnly {
    req_id: u64,
}

/// Removes its request's pending entry when dropped, so a caller that gives up leaves nothing
/// behind on the client.
#[derive(Debug)]
pub(crate) struct PendingGuard {
    shared: Arc<Shared>,
    req_id: u64,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.shared.lock().pending.remove(&self.req_id);
    }
}

/// One live, handshaken connection to the broker.
#[derive(Debug)]
pub(crate) struct Connection {
    tx: mpsc::Sender<Vec<u8>>,
    shared: Arc<Shared>,
    max_message_size: usize,
    reader: AbortHandle,
    writer: AbortHandle,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.reader.abort();
        self.writer.abort();
    }
}

impl Connection {
    /// Connects to the first reachable address of `addrs`, performs the `Hello` handshake with
    /// `token`, and starts the reader and writer tasks. Has no timeout of its own.
    pub(crate) async fn open(
        addrs: &[SocketAddr],
        token: Option<AuthToken>,
    ) -> Result<Self, ClientError> {
        let mut stream = TcpStream::connect(addrs).await?;
        stream.set_nodelay(true)?;
        let peer = stream.peer_addr()?;

        let hello = Hello {
            protocol: Hello::PROTOCOL_VERSION,
            token,
            role: Role::Client,
        };
        let max_message_size = match exchange_hello(&mut stream, &hello).await? {
            HelloReply::ClientWelcome { max_message_size } => max_message_size
                .map_or(DEFAULT_MAX_MESSAGE_SIZE, |m| {
                    usize::try_from(m).unwrap_or(usize::MAX)
                }),
            HelloReply::Rejected { reason } => return Err(ClientError::Rejected(reason)),
            HelloReply::Unauthorized {} => return Err(ClientError::Unauthorized),
            _ => return Err(ClientError::UnexpectedReply),
        };

        let (reader, writer) = split(stream, max_message_size);
        let shared = Arc::new(Shared::default());
        let (tx, rx) = mpsc::channel(WRITE_QUEUE_CAPACITY);
        let writer = tokio::spawn(write_loop(writer, rx, Arc::clone(&shared), peer)).abort_handle();
        let reader = tokio::spawn(read_loop(reader, Arc::clone(&shared), peer)).abort_handle();
        debug!(%peer, "connected to the broker");

        Ok(Self {
            tx,
            shared,
            max_message_size,
            reader,
            writer,
        })
    }

    /// Whether the connection has failed (end of stream, read or write error).
    pub(crate) fn is_dead(&self) -> bool {
        self.shared.lock().dead
    }

    /// Checks an outgoing body against the broker's maximum frame size.
    pub(crate) fn check_size(&self, size: usize) -> Result<(), ClientError> {
        if size > self.max_message_size {
            return Err(ClientError::Proto(ProtoError::MessageTooLarge {
                size,
                max: self.max_message_size,
            }));
        }
        Ok(())
    }

    /// Registers request `req_id` before its body is sent. No job id is known yet; it is learned
    /// only from `Submitted`.
    ///
    /// Fails with [`ClientError::ConnectionLost`] (`job_id: None`) if the connection is already
    /// dead.
    pub(crate) fn register(
        &self,
        req_id: u64,
        kind: RequestKind,
    ) -> Result<(PendingGuard, oneshot::Receiver<Outcome>), ClientError> {
        let (tx, rx) = oneshot::channel();
        {
            let mut state = self.shared.lock();
            if state.dead {
                return Err(ClientError::ConnectionLost { job_id: None });
            }
            state.pending.insert(
                req_id,
                PendingRequest {
                    tx,
                    kind,
                    job_id: None,
                },
            );
        }
        let guard = PendingGuard {
            shared: Arc::clone(&self.shared),
            req_id,
        };
        Ok((guard, rx))
    }

    /// Enqueues an already serialized and size-checked request body for the writer task.
    ///
    /// Returns `false` if the writer task has ended (the connection failed). Cancel-safe: if the
    /// future is dropped, the body is either fully enqueued or not at all.
    pub(crate) async fn send(&self, body: Vec<u8>) -> bool {
        self.tx.send(body).await.is_ok()
    }
}

/// Writes queued request bodies in order until the channel closes or a write fails.
async fn write_loop(
    mut writer: FrameWriter,
    mut rx: mpsc::Receiver<Vec<u8>>,
    shared: Arc<Shared>,
    peer: SocketAddr,
) {
    while let Some(body) = rx.recv().await {
        if let Err(e) = writer.send(&body).await {
            debug!(%peer, error = %describe(&e), "writing to the broker failed");
            shared.fail_all();
            return;
        }
    }
    debug!(%peer, "closing the connection to the broker");
}

/// Reads replies and routes them until end of stream or an error, then fails all pending requests.
async fn read_loop(mut reader: FrameReader, shared: Arc<Shared>, peer: SocketAddr) {
    loop {
        match reader.recv().await {
            Ok(Some(body)) => {
                if !handle_reply(&shared, &body) {
                    debug!(%peer, "the broker sent a reply without a usable request id");
                    break;
                }
            }
            Ok(None) => {
                debug!(%peer, "the broker closed the connection");
                break;
            }
            Err(e) => {
                debug!(%peer, error = %describe(&e), "reading from the broker failed");
                break;
            }
        }
    }
    shared.fail_all();
}

/// Decodes and routes one reply body. A reply that cannot be decoded (or is a variant this client
/// does not know) completes its request with [`Outcome::Unexpected`] when its `req_id` can be read.
/// Returns `false` if not even the `req_id` can be read (a protocol violation).
fn handle_reply(shared: &Shared, body: &[u8]) -> bool {
    if let Some(reply) = serde_json::from_slice::<ClientReply>(body)
        .ok()
        .and_then(KnownReply::from_reply)
    {
        shared.route(reply);
        return true;
    }
    match serde_json::from_slice::<ReqIdOnly>(body) {
        Ok(ReqIdOnly { req_id }) => {
            debug!(req_id, "the broker sent a reply this client cannot decode");
            shared.complete(req_id, Outcome::Unexpected);
            true
        }
        Err(_) => false,
    }
}

/// Describes a framing error without any message content.
fn describe(e: &ProtoError) -> String {
    match e {
        ProtoError::Io(io) => format!("i/o error: {}", io.kind()),
        ProtoError::MessageTooLarge { size, max } => {
            format!("message of {size} bytes exceeds the maximum of {max} bytes")
        }
        ProtoError::Truncated => "connection closed in the middle of a frame".to_owned(),
        ProtoError::Json(_) => "invalid JSON message".to_owned(),
        _ => "protocol error".to_owned(),
    }
}

/// Sends `hello` and reads the broker's reply on the raw stream, both limited to
/// [`HANDSHAKE_MAX_MESSAGE_SIZE`]. The broker sends nothing after its reply until the client
/// does, so no bytes are lost when the stream is split afterwards.
async fn exchange_hello(stream: &mut TcpStream, hello: &Hello) -> Result<HelloReply, ClientError> {
    let too_large = |size: usize| {
        ClientError::Proto(ProtoError::MessageTooLarge {
            size,
            max: HANDSHAKE_MAX_MESSAGE_SIZE,
        })
    };

    let body = serde_json::to_vec(hello).map_err(|e| ClientError::Proto(ProtoError::Json(e)))?;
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
            ClientError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "the broker closed the connection during the handshake",
            ))
        } else {
            ClientError::Io(e)
        }
    })?;
    let declared = u32::from_be_bytes(header);
    let size = usize::try_from(declared).unwrap_or(usize::MAX);
    if size > HANDSHAKE_MAX_MESSAGE_SIZE {
        return Err(too_large(size));
    }
    // `read_to_end` grows the buffer as bytes arrive; the declared length is not pre-allocated.
    let mut reply = Vec::new();
    (&mut *stream)
        .take(u64::from(declared))
        .read_to_end(&mut reply)
        .await?;
    if reply.len() < size {
        return Err(ClientError::Proto(ProtoError::Truncated));
    }
    serde_json::from_slice(&reply).map_err(|_| ClientError::UnexpectedReply)
}
