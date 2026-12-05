//! Exact-size enforcement (`size_reader.go`): `SizeReader` and `ResolvePayload`.
//!
//! With an exact size the stream must end exactly there: an early EOF or one extra byte is
//! `SizeMismatch`. Go's `ResolvePayload` also sniffs `Len()` and peeks one byte to tell empty
//! from unknown streams; Rust callers state the size in `PutOptions` instead, and an unknown
//! size is simply read to the end.

use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};

use crate::error::{Kind, io_kind};
use crate::object::{Body, PutOptions};

/// Go `SizeReader`.
pub struct SizeReader<R> {
    inner: R,
    expected: Option<u64>,
    read: u64,
    failed: bool,
    scratch: Vec<u8>,
}

impl<R: AsyncRead + Unpin> SizeReader<R> {
    /// `expected = None` passes everything through (Go `exact = false`).
    pub fn new(inner: R, expected: Option<u64>) -> Self {
        Self {
            inner,
            expected,
            read: 0,
            failed: false,
            scratch: Vec::new(),
        }
    }

    pub fn total_read(&self) -> u64 {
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
            return Pin::new(&mut self.inner).poll_read(cx, buf);
        };
        let remaining = expected - self.read;
        if remaining == 0 {
            // Probe one byte: there must be nothing more.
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
                this.read += n as u64;
                Poll::Ready(Ok(()))
            }
        }
    }
}

/// Go `ResolvePayload`: the exact size to enforce, if any.
pub fn expected_size(o: &PutOptions) -> Option<u64> {
    if o.explicit_size || o.size > 0 {
        u64::try_from(o.size).ok()
    } else {
        None
    }
}

/// Reads a whole payload with the exact-size rule (memory driver, small objects).
pub async fn read_payload(body: Body, o: &PutOptions) -> crate::Result<Vec<u8>> {
    let mut r = SizeReader::new(body, expected_size(o));
    let mut v = Vec::new();
    r.read_to_end(&mut v).await?;
    Ok(v)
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
        // Size 0 without explicit_size means unknown.
        assert_eq!(
            read_payload(body("abc"), &o(0, false)).await.unwrap(),
            b"abc"
        );
        // Size > 0 is exact even without explicit_size (Go: `ExplicitSize || Size > 0`).
        assert_eq!(
            read_payload(body("abc"), &o(2, false))
                .await
                .unwrap_err()
                .kind,
            Kind::SizeMismatch
        );
    }
}
