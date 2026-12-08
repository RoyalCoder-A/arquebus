//! Length-prefixed JSON framing.
//!
//! A frame is a big-endian `u32` body length followed by that many bytes of JSON. The length is
//! checked against the maximum message size before any buffer for the body is allocated, and the
//! declared length is never pre-allocated: the body buffer grows in steps of at most 64 KiB as data
//! arrives, so memory held for a frame never exceeds the bytes actually received plus one step. The
//! reader has no timeout of its own; callers that need one (the broker enforces a per-frame read
//! timeout) use [`FrameReader::is_mid_frame`] to learn when a frame has started arriving.

use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::error::ProtoError;

/// Size in bytes of the length prefix.
const HEADER_LEN: usize = 4;

/// Largest step, in bytes, by which a frame body buffer grows while the body is being read (64 KiB).
const BODY_CHUNK: usize = 64 * 1024;

/// Splits a TCP stream into a frame reader and a frame writer that both enforce `max_message_size`
/// (in bytes) on frame bodies.
#[must_use]
pub fn split(stream: TcpStream, max_message_size: usize) -> (FrameReader, FrameWriter) {
    let (read, write) = stream.into_split();
    (
        FrameReader {
            inner: BufReader::new(read),
            max: max_message_size,
            header: [0; HEADER_LEN],
            header_filled: 0,
            body: None,
            body_len: 0,
            body_filled: 0,
        },
        FrameWriter {
            inner: BufWriter::new(write),
            max: max_message_size,
        },
    )
}

/// Reading half of a framed connection.
///
/// [`FrameReader::recv`] and [`FrameReader::recv_json`] are cancel-safe: partial progress on a frame
/// is kept inside the reader, so a `recv` future dropped inside `tokio::select!` loses no data and the
/// next call resumes where the previous one stopped.
#[derive(Debug)]
pub struct FrameReader {
    inner: BufReader<OwnedReadHalf>,
    max: usize,
    header: [u8; HEADER_LEN],
    header_filled: usize,
    /// Body bytes received so far for the current frame (plus zeroed space not yet filled).
    body: Option<Vec<u8>>,
    /// Declared body length of the current frame.
    body_len: usize,
    /// Number of body bytes actually received.
    body_filled: usize,
}

impl FrameReader {
    /// Whether a frame has started arriving but has not been received completely yet.
    ///
    /// True once any byte of the next frame (header or body) has been read from the socket and is
    /// held by this reader (in its read buffer or its partial-frame state); false between frames
    /// and right after [`FrameReader::recv`] returned a complete frame with nothing more buffered.
    #[must_use]
    pub fn is_mid_frame(&self) -> bool {
        self.header_filled > 0 || self.body.is_some() || !self.inner.buffer().is_empty()
    }

    /// Receives the next frame body.
    ///
    /// Returns `Ok(None)` when the peer closed the connection cleanly at a frame boundary.
    ///
    /// # Errors
    ///
    /// - [`ProtoError::MessageTooLarge`] if the declared length exceeds the maximum (checked before
    ///   allocating; the body buffer then grows in steps of at most 64 KiB as bytes arrive).
    /// - [`ProtoError::Truncated`] if the connection closes in the middle of a frame.
    /// - [`ProtoError::Io`] on any other read failure.
    pub async fn recv(&mut self) -> Result<Option<Vec<u8>>, ProtoError> {
        if self.body.is_none() {
            while self.header_filled < HEADER_LEN {
                let n = self
                    .inner
                    .read(&mut self.header[self.header_filled..])
                    .await?;
                if n == 0 {
                    if self.header_filled == 0 {
                        return Ok(None);
                    }
                    return Err(ProtoError::Truncated);
                }
                self.header_filled += n;
            }
            let declared = u32::from_be_bytes(self.header);
            let size = usize::try_from(declared).map_err(|_| ProtoError::MessageTooLarge {
                size: usize::MAX,
                max: self.max,
            })?;
            if size > self.max {
                return Err(ProtoError::MessageTooLarge {
                    size,
                    max: self.max,
                });
            }
            self.body = Some(Vec::new());
            self.body_len = size;
            self.body_filled = 0;
        }

        if let Some(body) = self.body.as_mut() {
            while self.body_filled < self.body_len {
                if self.body_filled == body.len() {
                    let step = (self.body_len - self.body_filled).min(BODY_CHUNK);
                    body.resize(self.body_filled + step, 0);
                }
                let n = self.inner.read(&mut body[self.body_filled..]).await?;
                if n == 0 {
                    return Err(ProtoError::Truncated);
                }
                self.body_filled += n;
            }
        }

        self.header_filled = 0;
        self.body_len = 0;
        self.body_filled = 0;
        Ok(self.body.take())
    }

    /// Receives the next frame and deserializes its JSON body into `T`.
    ///
    /// Returns `Ok(None)` on a clean end of stream at a frame boundary.
    ///
    /// # Errors
    ///
    /// Every error of [`FrameReader::recv`], plus [`ProtoError::Json`] if the body is not valid JSON
    /// for `T`.
    pub async fn recv_json<T: DeserializeOwned>(&mut self) -> Result<Option<T>, ProtoError> {
        match self.recv().await? {
            Some(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            None => Ok(None),
        }
    }
}

/// Writing half of a framed connection.
#[derive(Debug)]
pub struct FrameWriter {
    inner: BufWriter<OwnedWriteHalf>,
    max: usize,
}

impl FrameWriter {
    /// Sends `body` as one frame and flushes the connection.
    ///
    /// # Errors
    ///
    /// - [`ProtoError::MessageTooLarge`] if `body` exceeds the maximum message size (nothing is
    ///   written).
    /// - [`ProtoError::Io`] if writing or flushing fails.
    pub async fn send(&mut self, body: &[u8]) -> Result<(), ProtoError> {
        let size = body.len();
        if size > self.max {
            return Err(ProtoError::MessageTooLarge {
                size,
                max: self.max,
            });
        }
        let len = u32::try_from(size).map_err(|_| ProtoError::MessageTooLarge {
            size,
            max: self.max,
        })?;
        self.inner.write_all(&len.to_be_bytes()).await?;
        self.inner.write_all(body).await?;
        self.inner.flush().await?;
        Ok(())
    }

    /// Serializes `msg` to JSON and sends it as one frame.
    ///
    /// # Errors
    ///
    /// [`ProtoError::Json`] if serialization fails, plus every error of [`FrameWriter::send`].
    pub async fn send_json<T: Serialize + ?Sized>(&mut self, msg: &T) -> Result<(), ProtoError> {
        let bytes = serde_json::to_vec(msg)?;
        self.send(&bytes).await
    }
}
