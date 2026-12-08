//! Error type returned by [`run`](crate::run).

use arquebus_repo::RepoError;

/// An error that stops the broker.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BrokerError {
    /// The storage backend failed (for example while running migrations or recovering on start).
    #[error("storage error: {0}")]
    Repo(#[from] RepoError),
    /// The [`BrokerConfig`](crate::BrokerConfig) is invalid (for example a `max_message_size`
    /// below [`BrokerConfig::MIN_MAX_MESSAGE_SIZE`](crate::BrokerConfig::MIN_MAX_MESSAGE_SIZE)).
    /// Nothing was started.
    #[error("invalid broker configuration: {0}")]
    Config(String),
    /// The listener failed.
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
}
