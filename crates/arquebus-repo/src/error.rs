//! Error type returned by every storage operation.

/// An error from a storage backend.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RepoError {
    /// The backend (database driver, connection, transaction) failed.
    #[error("storage backend error: {0}")]
    Backend(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// A stored row could not be mapped to a domain value (for example an unknown status text or an
    /// out-of-range number). The message describes the offending value; it never contains payloads.
    #[error("corrupt stored data: {0}")]
    Corrupt(String),
}
