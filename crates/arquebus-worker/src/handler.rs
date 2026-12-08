//! Handler model: the argument and return wrappers, the [`IoHandler`] and [`CpuHandler`] traits, and
//! their type erasure into [`ErasedJob`].

use std::future::Future;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

/// Shared worker state passed to every handler call.
///
/// The state given to `Worker::new` is shared read-only as an `Arc<S>`; `State<S>` dereferences to
/// `S`.
pub struct State<S>(pub Arc<S>);

impl<S> Clone for State<S> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<S> Deref for State<S> {
    type Target = S;

    fn deref(&self) -> &S {
        &self.0
    }
}

/// The job payload, deserialized from the submitted JSON into `T`.
///
/// A payload that does not deserialize into `T` fails the attempt as a bad payload; such failures
/// are never retried.
pub struct Payload<T>(pub T);

/// A handler's successful response (as `Ok(Json(value))`), serialized to JSON as the job result.
pub struct Json<T>(pub T);

/// An asynchronous job handler, run as a tokio task (register with `io_job`).
///
/// Implemented for every `Fn(State<S>, Payload<Req>) -> impl Future<Output = Result<Json<Res>, E>>`
/// that is `Clone + Send + Sync + 'static`, where `Req: DeserializeOwned` and `Res`, `E: Serialize`.
/// The type parameter `T` only exists to make that blanket implementation possible; it is inferred.
///
/// IO handlers must not block; put blocking or CPU-heavy work in a [`CpuHandler`].
pub trait IoHandler<S, T>: Clone + Send + Sync + 'static {
    /// The payload type the job's JSON payload is deserialized into.
    type Request: DeserializeOwned + Send + 'static;
    /// The response type serialized as the job result.
    type Response: Serialize + Send + 'static;
    /// The error type serialized as the job error.
    type Error: Serialize + Send + 'static;
    /// The future returned by [`IoHandler::call`].
    type Future: Future<Output = Result<Json<Self::Response>, Self::Error>> + Send + 'static;

    /// Runs the handler for one attempt.
    fn call(&self, state: State<S>, payload: Payload<Self::Request>) -> Self::Future;
}

impl<F, Fut, S, Req, Res, E> IoHandler<S, (Req, Res, E)> for F
where
    F: Fn(State<S>, Payload<Req>) -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Result<Json<Res>, E>> + Send + 'static,
    S: Send + Sync + 'static,
    Req: DeserializeOwned + Send + 'static,
    Res: Serialize + Send + 'static,
    E: Serialize + Send + 'static,
{
    type Request = Req;
    type Response = Res;
    type Error = E;
    type Future = Fut;

    fn call(&self, state: State<S>, payload: Payload<Req>) -> Fut {
        self(state, payload)
    }
}

/// A synchronous job handler, run on tokio's blocking thread pool (register with `cpu_job`).
///
/// Implemented for every `Fn(State<S>, Payload<Req>) -> Result<Json<Res>, E>` that is
/// `Clone + Send + Sync + 'static`, where `Req: DeserializeOwned` and `Res`, `E: Serialize`. The
/// type parameter `T` only exists to make that blanket implementation possible; it is inferred.
pub trait CpuHandler<S, T>: Clone + Send + Sync + 'static {
    /// The payload type the job's JSON payload is deserialized into.
    type Request: DeserializeOwned + Send + 'static;
    /// The response type serialized as the job result.
    type Response: Serialize + Send + 'static;
    /// The error type serialized as the job error.
    type Error: Serialize + Send + 'static;

    /// Runs the handler for one attempt.
    ///
    /// # Errors
    ///
    /// Returns the handler's own error, which fails (and possibly retries) the attempt.
    fn call(
        &self,
        state: State<S>,
        payload: Payload<Self::Request>,
    ) -> Result<Json<Self::Response>, Self::Error>;
}

impl<F, S, Req, Res, E> CpuHandler<S, (Req, Res, E)> for F
where
    F: Fn(State<S>, Payload<Req>) -> Result<Json<Res>, E> + Clone + Send + Sync + 'static,
    S: Send + Sync + 'static,
    Req: DeserializeOwned + Send + 'static,
    Res: Serialize + Send + 'static,
    E: Serialize + Send + 'static,
{
    type Request = Req;
    type Response = Res;
    type Error = E;

    fn call(&self, state: State<S>, payload: Payload<Req>) -> Result<Json<Res>, E> {
        self(state, payload)
    }
}

/// The local result of one attempt. Mirrors `arquebus_proto::AttemptOutcome`; panics are detected
/// by the executor, not by the erased handler.
#[derive(Debug)]
pub(crate) enum LocalOutcome {
    /// The handler returned `Ok`; `result` is the serialized response.
    Ok { result: Value },
    /// The handler returned `Err`; `retryable` is the retry predicate's verdict (default `true`).
    Err { error: Value, retryable: bool },
    /// The payload did not deserialize into the handler's request type. Never retried.
    BadPayload { message: String },
    /// The handler panicked.
    Panicked,
    /// The attempt failed inside the worker (e.g. the response could not be serialized). An error
    /// that cannot be serialized is reported as [`LocalOutcome::Err`] instead.
    Internal { message: String },
}

/// Optional typed predicate deciding whether a handler error is retryable.
pub(crate) type RetryIf<E> = Arc<dyn Fn(&E) -> bool + Send + Sync>;

/// Boxed future produced by an erased IO handler.
pub(crate) type IoFuture = Pin<Box<dyn Future<Output = LocalOutcome> + Send>>;

/// Erased IO handler: payload parse, handler call and serialization all happen inside the returned
/// future, so a panic anywhere in them surfaces through the spawned task's `JoinError`.
pub(crate) type IoFn<S> = Arc<dyn Fn(State<S>, Value) -> IoFuture + Send + Sync>;

/// Erased CPU handler: payload parse, handler call and serialization, run synchronously (inside
/// `spawn_blocking`, see `cpu.rs`).
pub(crate) type CpuFn<S> = Arc<dyn Fn(State<S>, Value) -> LocalOutcome + Send + Sync>;

/// A registered handler with its types erased.
pub(crate) enum ErasedJob<S> {
    /// An async handler, run as a tokio task.
    Io(IoFn<S>),
    /// A sync handler, run with `spawn_blocking` under the job's semaphore.
    Cpu(CpuFn<S>),
}

impl<S> Clone for ErasedJob<S> {
    fn clone(&self) -> Self {
        match self {
            Self::Io(f) => Self::Io(Arc::clone(f)),
            Self::Cpu(f) => Self::Cpu(Arc::clone(f)),
        }
    }
}

/// Erases an IO handler. `retry_if` decides whether an `Err` is retryable; `None` means always.
pub(crate) fn erase_io<S, H, T>(handler: H, retry_if: Option<RetryIf<H::Error>>) -> ErasedJob<S>
where
    S: Send + Sync + 'static,
    H: IoHandler<S, T>,
    T: 'static,
{
    ErasedJob::Io(Arc::new(move |state: State<S>, payload: Value| {
        let handler = handler.clone();
        let retry_if = retry_if.clone();
        let fut: IoFuture = Box::pin(async move {
            let request = match serde_json::from_value::<H::Request>(payload) {
                Ok(request) => request,
                Err(e) => return bad_payload(&e),
            };
            let result = handler.call(state, Payload(request)).await;
            to_outcome(result, retry_if.as_deref())
        });
        fut
    }))
}

/// Erases a CPU handler. `retry_if` decides whether an `Err` is retryable; `None` means always.
pub(crate) fn erase_cpu<S, H, T>(handler: H, retry_if: Option<RetryIf<H::Error>>) -> ErasedJob<S>
where
    S: Send + Sync + 'static,
    H: CpuHandler<S, T>,
    T: 'static,
{
    ErasedJob::Cpu(Arc::new(move |state: State<S>, payload: Value| {
        let request = match serde_json::from_value::<H::Request>(payload) {
            Ok(request) => request,
            Err(e) => return bad_payload(&e),
        };
        let result = handler.call(state, Payload(request));
        to_outcome(result, retry_if.as_deref())
    }))
}

/// Builds the outcome for a payload that failed to deserialize.
fn bad_payload(error: &serde_json::Error) -> LocalOutcome {
    LocalOutcome::BadPayload {
        message: error.to_string(),
    }
}

/// Serializes a handler result into a [`LocalOutcome`], applying the retry predicate to errors.
fn to_outcome<Res, E>(
    result: Result<Json<Res>, E>,
    retry_if: Option<&(dyn Fn(&E) -> bool + Send + Sync)>,
) -> LocalOutcome
where
    Res: Serialize,
    E: Serialize,
{
    match result {
        Ok(Json(response)) => match serde_json::to_value(response) {
            Ok(result) => LocalOutcome::Ok { result },
            Err(e) => LocalOutcome::Internal {
                message: format!("failed to serialize the job result: {e}"),
            },
        },
        Err(error) => {
            let retryable = retry_if.is_none_or(|retry_if| retry_if(&error));
            // An error that cannot be serialized is still a normal `Err` (R19): its error value is
            // the serialization failure message as a JSON string.
            let error = serde_json::to_value(&error).unwrap_or_else(|e| {
                Value::String(format!("failed to serialize the job error: {e}"))
            });
            LocalOutcome::Err { error, retryable }
        }
    }
}
