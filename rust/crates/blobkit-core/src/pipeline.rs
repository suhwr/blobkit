//! Single-pass streaming ingestion pipeline ([`InspectingBody`]).
//!
//! Combines exact-size accounting, optional maximum size enforcement, streaming SHA-256 + MD5
//! hashing, and optional client checksum verification into a single zero-buffering [`AsyncRead`].

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use md5::Md5;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::io::{AsyncRead, ReadBuf};

use crate::error::{Kind, io_kind};
use crate::size_reader::SizeReader;
use crate::types::ExpectedSize;

/// Finalized hashes and byte count produced once an [`InspectingBody`] reaches EOF.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InspectionSummary {
    pub bytes_read: u64,
    pub sha256_hex: String,
    pub md5_hex: String,
    pub finished: bool,
}

/// Shared handle allowing the caller to read the finalized [`InspectionSummary`] after a driver
/// finishes consuming the stream.
#[derive(Debug, Clone, Default)]
pub struct InspectionHandle {
    inner: Arc<Mutex<InspectionSummary>>,
}

impl InspectionHandle {
    #[must_use]
    pub fn snapshot(&self) -> InspectionSummary {
        self.inner.lock().clone()
    }
}

/// Configuration for [`InspectingBody`].
#[derive(Debug, Clone, Default)]
pub struct InspectOptions {
    pub expected_size: ExpectedSize,
    /// Optional upper bound; exceeding it aborts the stream with [`Kind::UploadTooLarge`].
    pub max_size: Option<u64>,
    /// Optional expected hex-encoded SHA-256 checksum verified in constant time at EOF.
    pub expected_sha256: Option<String>,
}

/// Single-pass streaming `AsyncRead` enforcing exact size, max size, hashing, and checksums.
pub struct InspectingBody<R> {
    reader: SizeReader<R>,
    max_size: Option<u64>,
    expected_sha256: Option<String>,
    sha256: Sha256,
    md5: Md5,
    bytes_read: u64,
    finished: bool,
    failed: Option<Kind>,
    handle: InspectionHandle,
    scratch: Vec<u8>,
}

impl<R: AsyncRead + Unpin> InspectingBody<R> {
    /// Wraps `inner` with an inspecting pipeline and returns both the reader and a handle to
    /// inspect the computed digests after EOF.
    #[must_use]
    pub fn new(inner: R, opts: InspectOptions) -> (Self, InspectionHandle) {
        let handle = InspectionHandle::default();
        let reader = SizeReader::with_expected(inner, opts.expected_size);
        let body = Self {
            reader,
            max_size: opts.max_size,
            expected_sha256: opts.expected_sha256.map(|s| s.trim().to_ascii_lowercase()),
            sha256: Sha256::new(),
            md5: Md5::new(),
            bytes_read: 0,
            finished: false,
            failed: None,
            handle: handle.clone(),
            scratch: Vec::new(),
        };
        (body, handle)
    }

    fn finalize_stream(&mut self) -> std::io::Result<()> {
        if self.finished {
            return Ok(());
        }
        self.finished = true;
        let sha_hex = hex::encode(self.sha256.clone().finalize());
        let md5_hex = hex::encode(self.md5.clone().finalize());
        if let Some(expected) = &self.expected_sha256
            && !expected.is_empty()
        {
            let matched: bool = sha_hex.as_bytes().ct_eq(expected.as_bytes()).into();
            if !matched {
                self.failed = Some(Kind::ChecksumMismatch);
                return Err(io_kind(Kind::ChecksumMismatch));
            }
        }
        let mut guard = self.handle.inner.lock();
        guard.bytes_read = self.bytes_read;
        guard.sha256_hex = sha_hex;
        guard.md5_hex = md5_hex;
        guard.finished = true;
        Ok(())
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for InspectingBody<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if let Some(kind) = self.failed {
            return Poll::Ready(Err(io_kind(kind)));
        }
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        let cap = buf.remaining().min(64 * 1024);
        let this = &mut *self;
        this.scratch.resize(cap, 0);
        let mut tmp = ReadBuf::new(&mut this.scratch);
        match Pin::new(&mut this.reader).poll_read(cx, &mut tmp) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {
                let n = tmp.filled().len();
                if n == 0 {
                    return match this.finalize_stream() {
                        Ok(()) => Poll::Ready(Ok(())),
                        Err(e) => Poll::Ready(Err(e)),
                    };
                }
                let next_total = this.bytes_read.saturating_add(n as u64);
                if let Some(max) = this.max_size
                    && next_total > max
                {
                    this.failed = Some(Kind::UploadTooLarge);
                    return Poll::Ready(Err(io_kind(Kind::UploadTooLarge)));
                }
                let filled = tmp.filled();
                this.sha256.update(filled);
                this.md5.update(filled);
                buf.put_slice(filled);
                this.bytes_read = next_total;
                Poll::Ready(Ok(()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use crate::object::body;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn single_pass_hashes_and_verifies_checksum_and_max_size() {
        let payload = b"blobkit streaming pipeline test";
        let expected_sha = hex::encode(Sha256::digest(payload));
        let expected_md5 = hex::encode(Md5::digest(payload));

        let (mut reader, handle) = InspectingBody::new(
            body(payload.to_vec()),
            InspectOptions {
                expected_size: ExpectedSize::Exact(payload.len() as u64),
                max_size: Some(1024),
                expected_sha256: Some(expected_sha.clone()),
            },
        );
        let mut out = Vec::new();
        reader.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, payload);
        let summary = handle.snapshot();
        assert!(summary.finished);
        assert_eq!(summary.bytes_read, payload.len() as u64);
        assert_eq!(summary.sha256_hex, expected_sha);
        assert_eq!(summary.md5_hex, expected_md5);

        // Wrong checksum fails at EOF with ChecksumMismatch
        let (mut bad_reader, _) = InspectingBody::new(
            body(payload.to_vec()),
            InspectOptions {
                expected_size: ExpectedSize::Unknown,
                max_size: None,
                expected_sha256: Some("0".repeat(64)),
            },
        );
        let mut sink = Vec::new();
        let io_err = bad_reader.read_to_end(&mut sink).await.unwrap_err();
        assert_eq!(Error::from(io_err).kind, Kind::ChecksumMismatch);

        // Max size exceeded fails with UploadTooLarge
        let (mut big_reader, _) = InspectingBody::new(
            body(vec![b'a'; 100]),
            InspectOptions {
                expected_size: ExpectedSize::Unknown,
                max_size: Some(32),
                expected_sha256: None,
            },
        );
        let mut sink2 = Vec::new();
        let io_err2 = big_reader.read_to_end(&mut sink2).await.unwrap_err();
        assert_eq!(Error::from(io_err2).kind, Kind::UploadTooLarge);
    }
}
