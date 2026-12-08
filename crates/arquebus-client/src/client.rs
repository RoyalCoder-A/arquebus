//! The [`Client`] handle.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arquebus_proto::{ClientMsg, JobState, ProtoError};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::net::ToSocketAddrs;

use crate::conn::{Connection, Outcome, RequestKind};
use crate::{ClientConfig, ClientError, JobId, Wait};

/// Handle to a broker connection, used to submit jobs and wait for their results.
///
/// Cheap to clone; all clones share one TCP connection and can issue requests concurrently.
/// When the connection is lost, requests in flight fail with [`ClientError::ConnectionLost`] and
/// the next call reconnects once (see [`Client::connect`] for how concurrent callers share a
/// reconnect attempt). Dropping the last clone closes the connection; submitted jobs
/// continue on the broker.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

/// State shared by all clones of a [`Client`].
struct Inner {
    /// Broker addresses resolved by [`Client::connect`], reused for reconnects.
    addrs: Vec<SocketAddr>,
    config: ClientConfig,
    /// The current connection and the last failed reconnect. The lock is held only to read or
    /// replace the slot (including a reconnect), never across a request.
    slot: tokio::sync::Mutex<Slot>,
    /// Number of reconnect attempts that have failed so far. Only changed while `slot` is locked.
    failed_attempts: AtomicU64,
    next_req_id: AtomicU64,
}

/// Contents of [`Inner::slot`].
struct Slot {
    /// The current connection, if any.
    conn: Option<Arc<Connection>>,
    /// Copy of the error of the latest reconnect attempt, if it failed (cleared on success).
    last_failure: Option<ClientError>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("addrs", &self.inner.addrs)
            .field("handshake_timeout", &self.inner.config.handshake_timeout)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// Resolves `addr`, connects to the broker, sends `Hello` (with
    /// [`ClientConfig::auth_token`]) and waits for the broker's welcome, all within
    /// [`ClientConfig::handshake_timeout`].
    ///
    /// The resolved addresses are kept and reused when the client reconnects. Must be called
    /// inside a tokio runtime.
    ///
    /// # Reconnects
    ///
    /// When a call finds the connection dead, it makes one reconnect attempt (TCP connect,
    /// `Hello` and reply within [`ClientConfig::handshake_timeout`]) and returns its error if it
    /// fails. Calls that were already waiting for that attempt share its outcome: on success they
    /// use the new connection, on failure they return the same error (an I/O error is reproduced
    /// with the same kind and message) without dialling again. The next call that starts after a
    /// failed attempt has finished makes a new attempt.
    ///
    /// # Errors
    ///
    /// - [`ClientError::Io`] if the address cannot be resolved or the connection fails.
    /// - [`ClientError::Proto`] if the handshake frame is too large or truncated.
    /// - [`ClientError::Rejected`] if the broker rejects the client (for example, an unsupported
    ///   protocol version).
    /// - [`ClientError::Unauthorized`] if the broker rejects the token.
    /// - [`ClientError::UnexpectedReply`] if the broker's reply is not a client welcome.
    /// - [`ClientError::HandshakeTimeout`] if all this does not finish in time.
    pub async fn connect(
        addr: impl ToSocketAddrs,
        config: ClientConfig,
    ) -> Result<Self, ClientError> {
        let token = config.auth_token.clone();
        let attempt = async {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host(addr).await?.collect();
            let conn = Connection::open(&addrs, token).await?;
            Ok::<_, ClientError>((addrs, conn))
        };
        let (addrs, conn) = tokio::time::timeout(config.handshake_timeout, attempt)
            .await
            .map_err(|_| ClientError::HandshakeTimeout)??;
        Ok(Self {
            inner: Arc::new(Inner {
                addrs,
                config,
                slot: tokio::sync::Mutex::new(Slot {
                    conn: Some(Arc::new(conn)),
                    last_failure: None,
                }),
                failed_attempts: AtomicU64::new(0),
                next_req_id: AtomicU64::new(1),
            }),
        })
    }

    /// Trigger and forget: submits job `job` with `payload` and returns its id once the broker
    /// has stored it. Does not wait for a worker.
    ///
    /// # Errors
    ///
    /// - [`ClientError::Encode`] if `payload` cannot be serialized (nothing is sent).
    /// - [`ClientError::Proto`] with [`MessageTooLarge`](arquebus_proto::ProtoError::MessageTooLarge)
    ///   if the request exceeds the broker's frame limit (nothing is sent).
    /// - [`ClientError::Broker`] with `job_id: None` if the broker refused the job (nothing was
    ///   stored).
    /// - [`ClientError::ConnectionLost`] with `job_id: None` if the connection dropped before the
    ///   broker confirmed: the job may or may not have been stored. It is never resent.
    /// - [`ClientError::UnexpectedReply`] if the broker's reply does not fit the request.
    /// - Every error of [`Client::connect`] if the connection was lost and reconnecting fails.
    pub async fn submit<P: Serialize + ?Sized>(
        &self,
        job: &str,
        payload: &P,
    ) -> Result<JobId, ClientError> {
        let payload = serde_json::to_value(payload).map_err(ClientError::Encode)?;
        let outcome = self
            .request(RequestKind::SubmitNoWait, |req_id| ClientMsg::Submit {
                req_id,
                job: job.to_owned(),
                payload,
                wait: arquebus_proto::Wait::NoWait,
            })
            .await?;
        match outcome {
            Outcome::Submitted(job_id) => Ok(job_id),
            other => Err(non_result_error(other)),
        }
    }

    /// Trigger and wait: submits job `job` with `payload` and waits, as `wait` allows, for its
    /// final state, returning the handler's result deserialized into `R`.
    ///
    /// Use `serde_json::Value` as `R` for an untyped result. Waiting never cancels the job;
    /// dropping the returned future stops waiting on the client, but the broker keeps the wait
    /// until it ends or the connection closes.
    ///
    /// # Errors
    ///
    /// - [`ClientError::Encode`] if `payload` cannot be serialized (nothing is sent).
    /// - [`ClientError::Proto`] with [`MessageTooLarge`](arquebus_proto::ProtoError::MessageTooLarge)
    ///   if the request exceeds the broker's frame limit (nothing is sent).
    /// - [`ClientError::Decode`] if the result cannot be deserialized into `R`.
    /// - [`ClientError::JobFailed`], [`ClientError::JobCanceled`] or [`ClientError::JobNotFound`]
    ///   for those final states.
    /// - [`ClientError::Timeout`] if `wait` ended first; the job continues.
    /// - [`ClientError::Broker`] if the broker answered with an error (`job_id` is `Some` when
    ///   the job had been stored).
    /// - [`ClientError::ConnectionLost`] if the connection dropped first (`job_id` is `Some` when
    ///   the job had been stored, `None` when that is unknown). It is never resent.
    /// - [`ClientError::UnexpectedReply`] if the broker's reply does not fit the request.
    /// - Every error of [`Client::connect`] if the connection was lost and reconnecting fails.
    pub async fn submit_and_wait<P, R>(
        &self,
        job: &str,
        payload: &P,
        wait: Wait,
    ) -> Result<R, ClientError>
    where
        P: Serialize + ?Sized,
        R: DeserializeOwned,
    {
        let payload = serde_json::to_value(payload).map_err(ClientError::Encode)?;
        let outcome = self
            .request(RequestKind::SubmitWait, |req_id| ClientMsg::Submit {
                req_id,
                job: job.to_owned(),
                payload,
                wait: wait.to_proto(),
            })
            .await?;
        final_result(outcome)
    }

    /// Wait later: waits, as `wait` allows, for the final state of the job `job_id` submitted
    /// earlier, returning its result deserialized into `R`.
    ///
    /// Waiting never cancels the job; dropping the returned future stops waiting on the client,
    /// but the broker keeps the wait until it ends or the connection closes.
    ///
    /// # Errors
    ///
    /// - [`ClientError::Decode`] if the result cannot be deserialized into `R`.
    /// - [`ClientError::JobFailed`], [`ClientError::JobCanceled`] or [`ClientError::JobNotFound`]
    ///   for those final states.
    /// - [`ClientError::Timeout`] if `wait` ended first; the job continues.
    /// - [`ClientError::Broker`] with `job_id: None` if the broker answered with an error.
    /// - [`ClientError::ConnectionLost`] with `job_id: None` if the connection dropped first; the
    ///   job is unaffected and can be waited on again.
    /// - [`ClientError::UnexpectedReply`] if the broker's reply does not fit the request.
    /// - [`ClientError::Encode`] or [`ClientError::Proto`] if the request cannot be framed
    ///   (nothing is sent).
    /// - Every error of [`Client::connect`] if the connection was lost and reconnecting fails.
    pub async fn wait_result<R: DeserializeOwned>(
        &self,
        job_id: JobId,
        wait: Wait,
    ) -> Result<R, ClientError> {
        let outcome = self
            .request(RequestKind::GetResult, |req_id| ClientMsg::GetResult {
                req_id,
                job_id: job_id.0,
                wait: wait.to_proto(),
            })
            .await?;
        final_result(outcome)
    }

    /// Sends one request and waits for its terminal outcome.
    async fn request(
        &self,
        kind: RequestKind,
        build: impl FnOnce(u64) -> ClientMsg,
    ) -> Result<Outcome, ClientError> {
        let conn = self.connection().await?;
        let req_id = self.inner.next_req_id.fetch_add(1, Ordering::Relaxed);
        let body = serde_json::to_vec(&build(req_id)).map_err(ClientError::Encode)?;
        conn.check_size(body.len())?;
        let (_guard, rx) = conn.register(req_id, kind)?;
        if !conn.send(body).await {
            return Err(ClientError::ConnectionLost { job_id: None });
        }
        rx.await
            .map_err(|_| ClientError::ConnectionLost { job_id: None })
    }

    /// Returns the live connection, reconnecting once (within the handshake timeout) if the
    /// current one is dead. A caller queued behind a reconnect attempt that failed returns that
    /// attempt's error instead of dialling again (see "Reconnects" on [`Client::connect`]).
    async fn connection(&self) -> Result<Arc<Connection>, ClientError> {
        let seen_failures = self.inner.failed_attempts.load(Ordering::Acquire);
        let mut slot = self.inner.slot.lock().await;
        if let Some(conn) = slot.conn.as_ref()
            && !conn.is_dead()
        {
            return Ok(Arc::clone(conn));
        }
        if self.inner.failed_attempts.load(Ordering::Acquire) != seen_failures
            && let Some(failure) = slot.last_failure.as_ref()
        {
            return Err(replay(failure));
        }
        slot.conn = None;
        let token = self.inner.config.auth_token.clone();
        let opened = tokio::time::timeout(
            self.inner.config.handshake_timeout,
            Connection::open(&self.inner.addrs, token),
        )
        .await
        .map_err(|_| ClientError::HandshakeTimeout)
        .and_then(|r| r);
        match opened {
            Ok(conn) => {
                let conn = Arc::new(conn);
                slot.conn = Some(Arc::clone(&conn));
                slot.last_failure = None;
                Ok(conn)
            }
            Err(e) => {
                slot.last_failure = Some(replay(&e));
                self.inner.failed_attempts.fetch_add(1, Ordering::Release);
                Err(e)
            }
        }
    }
}

/// Reproduces a connection-attempt error so it can be returned to several callers. I/O errors
/// keep their kind and message; an error that cannot be reproduced exactly (a JSON error while
/// encoding `Hello`) becomes an I/O error of kind `Other` with the same message.
fn replay(e: &ClientError) -> ClientError {
    let io = |io: &std::io::Error| std::io::Error::new(io.kind(), io.to_string());
    match e {
        ClientError::Rejected(reason) => ClientError::Rejected(reason.clone()),
        ClientError::Unauthorized => ClientError::Unauthorized,
        ClientError::HandshakeTimeout => ClientError::HandshakeTimeout,
        ClientError::UnexpectedReply => ClientError::UnexpectedReply,
        ClientError::Io(err) => ClientError::Io(io(err)),
        ClientError::Proto(ProtoError::Io(err)) => ClientError::Proto(ProtoError::Io(io(err))),
        ClientError::Proto(ProtoError::MessageTooLarge { size, max }) => {
            ClientError::Proto(ProtoError::MessageTooLarge {
                size: *size,
                max: *max,
            })
        }
        ClientError::Proto(ProtoError::Truncated) => ClientError::Proto(ProtoError::Truncated),
        other => ClientError::Io(std::io::Error::other(other.to_string())),
    }
}

/// Maps the terminal outcome of a waiting request to its result.
fn final_result<R: DeserializeOwned>(outcome: Outcome) -> Result<R, ClientError> {
    match outcome {
        Outcome::Result { job_id, state } => match state {
            JobState::Succeeded { result, .. } => serde_json::from_value(result)
                .map_err(|source| ClientError::Decode { job_id, source }),
            JobState::Failed {
                kind,
                error,
                message,
                attempts,
            } => Err(ClientError::JobFailed {
                job_id,
                kind,
                error,
                message,
                attempts,
            }),
            JobState::Canceled { reason, attempts } => Err(ClientError::JobCanceled {
                job_id,
                reason,
                attempts,
            }),
            JobState::NotFound => Err(ClientError::JobNotFound { job_id }),
            _ => Err(ClientError::UnexpectedReply),
        },
        Outcome::Pending { job_id } => Err(ClientError::Timeout { job_id }),
        other => Err(non_result_error(other)),
    }
}

/// Maps an outcome that carries no job result to its error.
fn non_result_error(outcome: Outcome) -> ClientError {
    match outcome {
        Outcome::Error { job_id, message } => ClientError::Broker { job_id, message },
        Outcome::Lost { job_id } => ClientError::ConnectionLost { job_id },
        Outcome::Submitted(_)
        | Outcome::Result { .. }
        | Outcome::Pending { .. }
        | Outcome::Unexpected => ClientError::UnexpectedReply,
    }
}
