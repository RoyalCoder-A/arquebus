//! Errors produced while reading or writing protocol frames.

/// An error produced by the framing layer or by JSON (de)serialization of a frame.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ProtoError {
    /// The underlying connection failed.
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    /// A frame's declared (or outgoing) size exceeds the configured maximum.
    #[error("message of {size} bytes exceeds the maximum of {max} bytes")]
    MessageTooLarge {
        /// Size of the offending frame body in bytes.
        size: usize,
        /// Configured maximum frame body size in bytes.
        max: usize,
    },
    /// The connection closed in the middle of a frame.
    #[error("connection closed in the middle of a frame")]
    Truncated,
    /// A frame body was not valid JSON for the expected message type, or a message could not be
    /// serialized.
    #[error("invalid JSON message: {0}")]
    Json(#[from] serde_json::Error),
}
