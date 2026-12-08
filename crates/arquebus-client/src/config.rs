//! Client configuration: [`ClientConfig`].

use std::time::Duration;

use arquebus_proto::AuthToken;

/// Configuration of [`Client::connect`](crate::Client::connect).
///
/// There is no frame size setting: the client adopts the broker's maximum frame body size from
/// its `ClientWelcome` (8 MiB when an older broker does not advertise it). There is no request
/// timeout either: bound a wait with [`Wait::Timeout`](crate::Wait::Timeout) or
/// `tokio::time::timeout`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientConfig {
    /// Shared secret token sent in every `Hello` (the first connection and every reconnect).
    /// Must equal the broker's configured token when the broker has authentication enabled; if
    /// the broker rejects it, the call returns
    /// [`ClientError::Unauthorized`](crate::ClientError::Unauthorized). The token travels
    /// unencrypted over the connection. Default: `None` (no token sent).
    pub auth_token: Option<AuthToken>,
    /// Time limit of one connection attempt: TCP connect, sending `Hello` and receiving the
    /// broker's reply. For [`Client::connect`](crate::Client::connect) it also covers resolving
    /// the address; reconnects reuse the addresses resolved then. An attempt that does not finish in time fails with
    /// [`ClientError::HandshakeTimeout`](crate::ClientError::HandshakeTimeout). Default: 10 s.
    pub handshake_timeout: Duration,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            auth_token: None,
            handshake_timeout: Duration::from_secs(10),
        }
    }
}
