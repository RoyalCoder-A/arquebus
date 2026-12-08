//! Client-side job types: [`JobId`] and [`Wait`].

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Id of a job stored by the broker, returned by [`Client::submit`](crate::Client::submit) and
/// accepted by [`Client::wait_result`](crate::Client::wait_result).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JobId(pub i64);

impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// How long a waiting call waits for a job's final state.
///
/// Waiting never cancels the job: when a wait ends without a final state, the call returns
/// [`ClientError::Timeout`](crate::ClientError::Timeout) and the job continues on the broker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Wait {
    /// Wait until the job reaches a final state or the connection goes away.
    Forever,
    /// Wait at most this long (sent to the broker in milliseconds, saturating).
    Timeout(Duration),
}

impl Wait {
    /// The protocol [`Wait`](arquebus_proto::Wait) sent to the broker.
    pub(crate) fn to_proto(self) -> arquebus_proto::Wait {
        match self {
            Self::Forever => arquebus_proto::Wait::Forever,
            Self::Timeout(d) => arquebus_proto::Wait::timeout(d),
        }
    }
}
