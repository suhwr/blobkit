//! Exact-size enforcement (`size_reader.go`) with checked arithmetic and bounded memory helpers.

use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};

use crate::error::{Kind, io_kind};
use crate::object::{Body, PutOptions};
use crate::types::ExpectedSize;

/// Enforces exact byte accounting on an [`AsyncRead`] stream.
///
/// When `expected = Some(n)`:
/// - EOF before `n` bytes immediately fails with `Kind::SizeMismatch`.
/// - Even 1 surplus byte beyond `n` immediately fails with `Kind::SizeMismatch`.
pub struct SizeReader<R> {
    inner: R,
    expected: Option<u64>,
    read: u64,
    failed: bool,
    scratch: Vec<u8>,
}

impl<R: AsyncRead + Unpin> SizeReader<R> {
    /// Creates a `SizeReader`. `expected = None` passes everything through while counting bytes.
    pub fn new(inner: R, expected: Option<u64>) -> Self {
        Self {
            inner,
            expected,
            read: 0,
            failed: false,
            scratch: Vec::new(),
        }
    }

    /// Creates a `SizeReader` from a typed [`ExpectedSize`].
    pub fn with_expected(inner: R, expected: ExpectedSize) -> Self {
        Self::new(inner, expected.as_option())
    }

    #[must_use]
    pub const fn total_read(&self) -> u64 {
        self.read
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for SizeReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.failed {
            return Poll::Ready(Err(io_kind(Kind::SizeMismatch)));
        }
        let Some(expected) = self.expected else {
            let before = buf.filled().len();
            let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
            if let Poll::Ready(Ok(())) = &poll {
                let delta = buf.filled().len().saturating_sub(before) as u64;
                self.read = self.read.saturating_add(delta);
            }
            return poll;
        };
        let remaining = expected.saturating_sub(self.read);
        if remaining == 0 {
            let mut one = [0u8; 1];
            let mut probe = ReadBuf::new(&mut one);
            return match Pin::new(&mut self.inner).poll_read(cx, &mut probe) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) if probe.filled().is_empty() => Poll::Ready(Ok(())),
                Poll::Ready(Ok(())) => {
                    self.failed = true;
                    Poll::Ready(Err(io_kind(Kind::SizeMismatch)))
                }
            };
        }
        let cap = usize::try_from(remaining)
            .unwrap_or(usize::MAX)
            .min(buf.remaining())
            .min(64 * 1024);
        let this = &mut *self;
        this.scratch.resize(cap, 0);
        let mut tmp = ReadBuf::new(&mut this.scratch);
        match Pin::new(&mut this.inner).poll_read(cx, &mut tmp) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {
                let n = tmp.filled().len();
                if n == 0 && cap > 0 {
                    this.failed = true;
                    return Poll::Ready(Err(io_kind(Kind::SizeMismatch)));
                }
                buf.put_slice(tmp.filled());
                this.read = this.read.saturating_add(n as u64);
                Poll::Ready(Ok(()))
            }
        }
    }
}

/// Go `ResolvePayload`: the exact size to enforce, if any.
#[must_use]
pub fn expected_size(o: &PutOptions) -> Option<u64> {
    ExpectedSize::from_put_options(o)
        .ok()
        .and_then(ExpectedSize::as_option)
}

/// Reads a whole payload enforcing the exact-size rule.
pub async fn read_payload(body: Body, o: &PutOptions) -> crate::Result<Vec<u8>> {
    let expected = ExpectedSize::from_put_options(o)?;
    let mut r = SizeReader::with_expected(body, expected);
    let mut v = Vec::new();
    r.read_to_end(&mut v).await?;
    Ok(v)
}

/// Reads a whole payload enforcing both exact-size accounting and a hard memory cap.
pub async fn read_payload_bounded(
    body: Body,
    o: &PutOptions,
    max_bytes: u64,
) -> crate::Result<Vec<u8>> {
    let expected = ExpectedSize::from_put_options(o)?;
    if let ExpectedSize::Exact(n) = expected
        && n > max_bytes
    {
        return Err(Kind::MemoryBudgetExceeded.into());
    }
    let mut r = SizeReader::with_expected(body, expected);
    let mut v = Vec::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let n = r.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        let next_len = (v.len() as u64).saturating_add(n as u64);
        if next_len > max_bytes {
            return Err(Kind::MemoryBudgetExceeded.into());
        }
        if let Some(slice) = chunk.get(..n) {
            v.extend_from_slice(slice);
        }
    }
    Ok(v)
}

/// Reads up to `max_chunk` bytes from `reader`, returning an empty `Vec` only at EOF.
///
/// Guarantees bounded `O(max_chunk)` peak allocation per call so streaming multipart and resumable
/// upload drivers never buffer unbounded streams in RAM.
pub async fn read_next_chunk<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_chunk: usize,
) -> std::io::Result<Vec<u8>> {
    let cap = max_chunk.max(1);
    let mut out = Vec::with_capacity(cap.min(64 * 1024));
    let mut scratch = [0u8; 32 * 1024];
    while out.len() < cap {
        let want = cap.saturating_sub(out.len()).min(scratch.len());
        let Some(buf_slice) = scratch.get_mut(..want) else {
            break;
        };
        let n = reader.read(buf_slice).await?;
        if n == 0 {
            break;
        }
        if let Some(filled) = scratch.get(..n) {
            out.extend_from_slice(filled);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::body;

    #[tokio::test]
    async fn exact_size_rules() {
        let o = |size, explicit_size| PutOptions {
            size,
            explicit_size,
            ..PutOptions::default()
        };
        assert_eq!(
            read_payload(body("12345"), &o(5, true)).await.unwrap(),
            b"12345"
        );
        assert_eq!(
            read_payload(body("12345"), &o(10, true))
                .await
                .unwrap_err()
                .kind,
            Kind::SizeMismatch
        );
        assert_eq!(
            read_payload(body("0123456789"), &o(5, true))
                .await
                .unwrap_err()
                .kind,
            Kind::SizeMismatch
        );
        assert_eq!(read_payload(body(""), &o(0, true)).await.unwrap(), b"");
        assert_eq!(
            read_payload(body("x"), &o(0, true)).await.unwrap_err().kind,
            Kind::SizeMismatch
        );
        assert_eq!(
            read_payload(body("abc"), &o(0, false)).await.unwrap(),
            b"abc"
        );
        assert_eq!(
            read_payload(body("abc"), &o(2, false))
                .await
                .unwrap_err()
                .kind,
            Kind::SizeMismatch
        );
        assert_eq!(
            read_payload_bounded(body("abcdef"), &o(0, false), 4)
                .await
                .unwrap_err()
                .kind,
            Kind::MemoryBudgetExceeded
        );
    }
}
