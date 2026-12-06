//! Deterministic fault-injection [`Driver`] wrapper (`testutil/fault.go`).
//!
//! Upgraded over Go:
//! - Uses lock-free [`arc_swap::ArcSwap`] for dynamic fault configuration updates.
//! - Zero panics / zero slice indexing; safe checked offsets for partial read & bit-flip injection.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use blobkit_core::driver::{BatchDeleteOutcome, Driver, PermanentDeleter};
use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::object::{
    Body, Capability, CompletedPart, GetOptions, ListOptions, ListResult, Object, ObjectReader,
    PresignOptions, PresignedUrl, PutOptions,
};
use tokio::io::{AsyncRead, ReadBuf};

/// Rules for deterministic failure, latency, truncation, and corruption injection.
#[derive(Debug, Clone, Default)]
pub struct FaultConfig {
    pub latency: Option<Duration>,
    pub put_err: Option<Error>,
    pub get_err: Option<Error>,
    pub head_err: Option<Error>,
    pub delete_err: Option<Error>,
    pub delete_batch_err: Option<Error>,
    pub list_err: Option<Error>,
    pub copy_err: Option<Error>,
    pub multipart_err: Option<Error>,
    /// If `> 0`, return `fail_after_err` (or `ProviderUnavailable`) on or after this call count.
    pub fail_after_calls: i64,
    pub fail_after_err: Option<Error>,
    /// If `Some(n)`, truncate `Get` body after `n` bytes.
    pub partial_read_bytes: Option<u64>,
    /// If `Some(offset)`, flip all bits (`^= 0xFF`) of the byte at `offset` during `Get`.
    pub corrupt_bytes_at: Option<u64>,
    /// If `true`, return `UnexpectedEof` after at least one byte has been yielded.
    pub drop_connection: bool,
}

/// Wraps any [`Driver`] with deterministic fault injection.
pub struct FaultDriver<D> {
    inner: D,
    cfg: ArcSwap<FaultConfig>,
    calls: AtomicI64,
    faults: AtomicI64,
}

impl<D: std::fmt::Debug> std::fmt::Debug for FaultDriver<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FaultDriver")
            .field("inner", &self.inner)
            .field("calls", &self.calls.load(Ordering::Relaxed))
            .field("faults", &self.faults.load(Ordering::Relaxed))
            .finish()
    }
}

impl<D> FaultDriver<D> {
    #[must_use]
    pub fn new(inner: D, cfg: FaultConfig) -> Self {
        Self {
            inner,
            cfg: ArcSwap::from_pointee(cfg),
            calls: AtomicI64::new(0),
            faults: AtomicI64::new(0),
        }
    }

    /// Atomically replaces the active fault configuration.
    pub fn set_config(&self, cfg: FaultConfig) {
        self.cfg.store(Arc::new(cfg));
    }

    #[must_use]
    pub fn total_calls(&self) -> i64 {
        self.calls.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn faults_injected(&self) -> i64 {
        self.faults.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn inner(&self) -> &D {
        &self.inner
    }

    async fn pre_flight(&self, method_err: Option<Error>) -> Result<Arc<FaultConfig>> {
        let call_num = self.calls.fetch_add(1, Ordering::Relaxed).saturating_add(1);
        let cfg = self.cfg.load_full();
        if let Some(latency) = cfg.latency
            && !latency.is_zero()
        {
            tokio::time::sleep(latency).await;
        }
        if cfg.fail_after_calls > 0 && call_num >= cfg.fail_after_calls {
            self.faults.fetch_add(1, Ordering::Relaxed);
            return Err(cfg
                .fail_after_err
                .clone()
                .unwrap_or_else(|| Error::from(Kind::ProviderUnavailable)));
        }
        if let Some(err) = method_err {
            self.faults.fetch_add(1, Ordering::Relaxed);
            return Err(err);
        }
        Ok(cfg)
    }
}

struct FaultReader {
    inner: Body,
    offset: u64,
    partial_bytes: Option<u64>,
    corrupt_at: Option<u64>,
    drop_connection: bool,
}

impl AsyncRead for FaultReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.drop_connection && self.offset > 0 {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "injected connection drop",
            )));
        }
        if let Some(limit) = self.partial_bytes
            && self.offset >= limit
        {
            return Poll::Ready(Ok(()));
        }

        let max_to_read = match self.partial_bytes {
            Some(limit) => usize::try_from(limit.saturating_sub(self.offset))
                .unwrap_or(usize::MAX)
                .min(buf.remaining()),
            None => buf.remaining(),
        };

        let mut scratch = vec![0u8; max_to_read];
        let mut sub = ReadBuf::new(&mut scratch);
        match Pin::new(&mut self.inner).poll_read(cx, &mut sub) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {
                let n = sub.filled().len();
                if n > 0 {
                    if let Some(corrupt_at) = self.corrupt_at
                        && corrupt_at >= self.offset
                        && corrupt_at < self.offset.saturating_add(n as u64)
                        && let Ok(rel) = usize::try_from(corrupt_at.saturating_sub(self.offset))
                        && let Some(byte) = scratch.get_mut(rel)
                    {
                        *byte ^= 0xFF;
                    }
                    if let Some(filled) = scratch.get(..n) {
                        buf.put_slice(filled);
                    }
                    self.offset = self.offset.saturating_add(n as u64);
                }
                Poll::Ready(Ok(()))
            }
        }
    }
}

#[async_trait]
impl<D: Driver> Driver for FaultDriver<D> {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn capabilities(&self) -> Capability {
        self.inner.capabilities()
    }

    async fn put(&self, obj: &Object, body: Body, opts: &PutOptions) -> Result<Object> {
        let err = self.cfg.load().put_err.clone();
        self.pre_flight(err).await?;
        self.inner.put(obj, body, opts).await
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let err = self.cfg.load().get_err.clone();
        let cfg = self.pre_flight(err).await?;
        let reader = self.inner.get(key, opts).await?;
        if cfg.partial_read_bytes.is_some()
            || cfg.corrupt_bytes_at.is_some()
            || cfg.drop_connection
        {
            return Ok(ObjectReader {
                object: reader.object,
                body: Box::pin(FaultReader {
                    inner: reader.body,
                    offset: 0,
                    partial_bytes: cfg.partial_read_bytes,
                    corrupt_at: cfg.corrupt_bytes_at,
                    drop_connection: cfg.drop_connection,
                }),
            });
        }
        Ok(reader)
    }

    async fn head(&self, key: &str) -> Result<Object> {
        let err = self.cfg.load().head_err.clone();
        self.pre_flight(err).await?;
        self.inner.head(key).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let err = self.cfg.load().delete_err.clone();
        self.pre_flight(err).await?;
        self.inner.delete(key).await
    }

    async fn delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome {
        let err = self.cfg.load().delete_batch_err.clone();
        if let Err(e) = self.pre_flight(err).await {
            return BatchDeleteOutcome::err(e);
        }
        self.inner.delete_batch(keys).await
    }

    async fn copy(&self, src: &str, dst: &str) -> Result<()> {
        let err = self.cfg.load().copy_err.clone();
        self.pre_flight(err).await?;
        self.inner.copy(src, dst).await
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        let err = self.cfg.load().list_err.clone();
        self.pre_flight(err).await?;
        self.inner.list(opts).await
    }

    async fn presign_get(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl> {
        self.inner.presign_get(key, opts).await
    }

    async fn presign_put(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl> {
        self.inner.presign_put(key, opts).await
    }

    fn resolve_url(&self, key: &str) -> Result<String> {
        self.inner.resolve_url(key)
    }

    async fn create_multipart(&self, obj: &Object, opts: &PutOptions) -> Result<String> {
        let err = self.cfg.load().multipart_err.clone();
        self.pre_flight(err).await?;
        self.inner.create_multipart(obj, opts).await
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: i32,
        body: Body,
        size: i64,
    ) -> Result<String> {
        let err = self.cfg.load().multipart_err.clone();
        self.pre_flight(err).await?;
        self.inner
            .upload_part(key, upload_id, part_number, body, size)
            .await
    }

    async fn complete_multipart(
        &self,
        obj: &Object,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<Object> {
        let err = self.cfg.load().multipart_err.clone();
        self.pre_flight(err).await?;
        self.inner.complete_multipart(obj, upload_id, parts).await
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        let err = self.cfg.load().multipart_err.clone();
        self.pre_flight(err).await?;
        self.inner.abort_multipart(key, upload_id).await
    }

    async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>> {
        let err = self.cfg.load().multipart_err.clone();
        self.pre_flight(err).await?;
        self.inner.list_parts(key, upload_id).await
    }

    async fn close(&self) -> Result<()> {
        self.inner.close().await
    }

    fn permanent_deleter(&self) -> Option<&dyn PermanentDeleter> {
        self.inner.permanent_deleter()
    }
}
