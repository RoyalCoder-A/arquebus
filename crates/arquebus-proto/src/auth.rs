//! Shared-secret authentication token carried in [`Hello`](crate::Hello).

use std::fmt;

use rand::TryRng as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use subtle::ConstantTimeEq as _;

/// Number of random bytes in a token created by [`AuthToken::generate`] (256 bits of entropy).
const GENERATED_BYTES: usize = 32;

/// Lowercase hexadecimal digits used by the token encoder.
const HEX: &[u8; 16] = b"0123456789abcdef";

/// A shared secret presented in `Hello`. Debug output is redacted.
///
/// Construct one from configuration with [`AuthToken::new`], which enforces the length limits, or
/// create a fresh random one with [`AuthToken::generate`]. Equality ([`PartialEq`]) is the
/// constant-time [`AuthToken::verify`]. There is no `Display` impl; use
/// [`AuthToken::expose_secret`] when the raw string is really needed.
///
/// On the wire the token is a plain JSON string. Deserialization does not validate its length: a
/// presented token that is too short or too long simply fails [`AuthToken::verify`].
#[derive(Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AuthToken(Box<str>);

impl AuthToken {
    /// Minimum length in bytes.
    pub const MIN_LEN: usize = 16;
    /// Maximum length in bytes.
    pub const MAX_LEN: usize = 1024;

    /// Validates the length of `token` (in bytes, between [`AuthToken::MIN_LEN`] and
    /// [`AuthToken::MAX_LEN`] inclusive) and returns the token. Any characters are allowed.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidAuthToken::TooShort`] or [`InvalidAuthToken::TooLong`] when the length is
    /// out of range. The error never contains the token itself.
    pub fn new(token: impl Into<String>) -> Result<Self, InvalidAuthToken> {
        let token = token.into();
        let len = token.len();
        if len < Self::MIN_LEN {
            return Err(InvalidAuthToken::TooShort {
                len,
                min: Self::MIN_LEN,
            });
        }
        if len > Self::MAX_LEN {
            return Err(InvalidAuthToken::TooLong {
                len,
                max: Self::MAX_LEN,
            });
        }
        Ok(Self(token.into_boxed_str()))
    }

    /// A new random token: 32 bytes from the operating system's CSPRNG, encoded as lowercase hex
    /// (64 characters).
    ///
    /// The returned token is a secret. Persist it in the application's own secret storage and
    /// configure the same value on the broker and on every worker; [`AuthToken::expose_secret`]
    /// yields the string.
    ///
    /// # Errors
    ///
    /// Returns [`GenerateAuthTokenError`] if the operating system's random source fails.
    pub fn generate() -> Result<Self, GenerateAuthTokenError> {
        let mut buf = [0u8; GENERATED_BYTES];
        rand::rngs::SysRng
            .try_fill_bytes(&mut buf)
            .map_err(GenerateAuthTokenError)?;
        Ok(Self(encode_hex(&buf).into_boxed_str()))
    }

    /// The raw secret, e.g. to print a generated token once or forward it. Named to make leaks
    /// visible in review.
    #[must_use]
    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    /// Constant-time check of a presented token against this one.
    ///
    /// Both tokens are hashed with SHA-256 and the digests are compared in constant time, so
    /// neither the content nor the length of this token leaks through timing.
    #[must_use]
    pub fn verify(&self, presented: &AuthToken) -> bool {
        let expected = Sha256::digest(self.0.as_bytes());
        let presented = Sha256::digest(presented.0.as_bytes());
        bool::from(expected.as_slice().ct_eq(presented.as_slice()))
    }
}

impl fmt::Debug for AuthToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AuthToken(<redacted>)")
    }
}

impl PartialEq for AuthToken {
    fn eq(&self, other: &Self) -> bool {
        self.verify(other)
    }
}

impl Eq for AuthToken {}

/// Encodes `bytes` as lowercase hexadecimal.
fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(2 * bytes.len());
    for &b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0x0f)]));
    }
    out
}

/// Error returned by [`AuthToken::new`] when the token length is out of range.
///
/// Messages state lengths only, never the token content.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidAuthToken {
    /// The token is shorter than [`AuthToken::MIN_LEN`] bytes.
    #[error("auth token is too short: {len} bytes, minimum is {min}")]
    TooShort {
        /// Length of the given token in bytes.
        len: usize,
        /// Minimum allowed length in bytes.
        min: usize,
    },
    /// The token is longer than [`AuthToken::MAX_LEN`] bytes.
    #[error("auth token is too long: {len} bytes, maximum is {max}")]
    TooLong {
        /// Length of the given token in bytes.
        len: usize,
        /// Maximum allowed length in bytes.
        max: usize,
    },
}

/// Error returned by [`AuthToken::generate`] when the operating system's random source fails.
#[derive(Debug, thiserror::Error)]
#[error("failed to read random bytes from the operating system: {0}")]
pub struct GenerateAuthTokenError(rand::rngs::SysError);
