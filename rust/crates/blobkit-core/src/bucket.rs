//! Lightweight stateless key-value [`Bucket`] wrapper over a single [`Driver`] (`bucket.go`).

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tokio::io::{AsyncWrite, AsyncWriteExt, DuplexStream};
use tokio::task::JoinHandle;

use crate::driver::{BatchDeleteOutcome, Driver};
use crate::error::{Error, Kind, Result, is_not_found};
use crate::key::ValidatedKey;
use crate::object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions, body,
};
use crate::seeker::RangeSeeker;

/// Stateless direct wire-level storage wrapper bypassing the metadata registry.
#[derive(Clone)]
pub struct Bucket {
    driver: Arc<dyn Driver>,
}

impl std::fmt::Debug for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Bucket")
            .field("driver", &self.driver.name())
            .finish()
    }
}

impl Bucket {
    #[must_use]
    pub fn new(driver: Arc<dyn Driver>) -> Self {
        Self { driver }
    }

    #[must_use]
    pub fn driver(&self) -> &Arc<dyn Driver> {
        &self.driver
    }

    #[must_use]
    pub fn name(&self) -> &str {
        self.driver.name()
    }

    #[must_use]
    pub fn capabilities(&self) -> Capability {
        self.driver.capabilities()
    }

    fn validate(&self, op: &str, key: &str) -> Result<ValidatedKey> {
        ValidatedKey::parse(key).map_err(|e| Error::wrap(op, key, self.driver.name(), e))
    }

    pub async fn put(&self, key: &str, r: Body, opts: &PutOptions) -> Result<Object> {
        let vkey = self.validate("put", key)?;
        let obj = Object {
            key: vkey.into_inner(),
            content_type: opts.content_type.clone(),
            metadata: opts.metadata.clone(),
            status: LifecycleState::Committed,
            provider: self.driver.name().to_owned(),
            ..Object::default()
        };
        self.driver.put(&obj, r, opts).await
    }

    pub async fn put_bytes(
        &self,
        key: &str,
        data: impl Into<Vec<u8>>,
        mut opts: PutOptions,
    ) -> Result<Object> {
        let bytes = data.into();
        opts.size = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
        opts.explicit_size = true;
        self.put(key, body(bytes), &opts).await
    }

    pub async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let vkey = self.validate("get", key)?;
        self.driver.get(vkey.as_str(), opts).await
    }

    pub async fn get_bytes(&self, key: &str, opts: &GetOptions) -> Result<(Vec<u8>, Object)> {
        let reader = self.get(key, opts).await?;
        let obj = reader.object.clone();
        let data = reader
            .bytes()
            .await
            .map_err(|e| Error::wrap("read_payload", key, self.driver.name(), e))?;
        Ok((data, obj))
    }

    pub async fn get_bytes_bounded(
        &self,
        key: &str,
        opts: &GetOptions,
        max_bytes: usize,
    ) -> Result<(Vec<u8>, Object)> {
        let reader = self.get(key, opts).await?;
        let obj = reader.object.clone();
        let data = reader
            .bytes_bounded(max_bytes)
            .await
            .map_err(|e| Error::wrap("read_payload", key, self.driver.name(), e))?;
        Ok((data, obj))
    }

    pub async fn head(&self, key: &str) -> Result<Object> {
        let vkey = self.validate("head", key)?;
        self.driver.head(vkey.as_str()).await
    }

    pub async fn exists(&self, key: &str) -> Result<bool> {
        match self.head(key).await {
            Ok(_) => Ok(true),
            Err(e) if is_not_found(&e) => Ok(false),
            Err(e) => Err(e),
        }
    }

    pub async fn delete(&self, key: &str) -> Result<()> {
        let vkey = self.validate("delete", key)?;
        self.driver.delete(vkey.as_str()).await
    }

    pub async fn delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome {
        if keys.is_empty() {
            return BatchDeleteOutcome::ok(Vec::new());
        }
        let mut valid = Vec::with_capacity(keys.len());
        let mut errs = Vec::new();
        for k in keys {
            match self.validate("delete_batch", k) {
                Ok(vk) => valid.push(vk.into_inner()),
                Err(e) => errs.push(e.to_string()),
            }
        }
        let mut outcome = if valid.is_empty() {
            BatchDeleteOutcome::ok(Vec::new())
        } else {
            self.driver.delete_batch(&valid).await
        };
        if !errs.is_empty() {
            let mut combined = errs.join("; ");
            if let Some(e) = outcome.error {
                combined.push_str("; ");
                combined.push_str(&e.to_string());
            }
            outcome.error = Some(crate::error::Error::new(
                crate::error::Kind::InvalidKey,
                combined,
            ));
        }
        outcome
    }

    pub async fn copy(&self, src: &str, dst: &str) -> Result<()> {
        let vsrc = self.validate("copy", src)?;
        let vdst = self.validate("copy", dst)?;
        self.driver.copy(vsrc.as_str(), vdst.as_str()).await
    }

    pub async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        self.driver.list(opts).await
    }

    pub async fn presign_get(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl> {
        let vkey = self.validate("presign_get", key)?;
        self.driver.presign_get(vkey.as_str(), opts).await
    }

    pub async fn presign_put(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl> {
        let vkey = self.validate("presign_put", key)?;
        self.driver.presign_put(vkey.as_str(), opts).await
    }

    pub fn resolve_url(&self, key: &str) -> Result<String> {
        let vkey = self.validate("resolve_url", key)?;
        self.driver.resolve_url(vkey.as_str())
    }

    pub async fn open_seeker(&self, key: &str) -> Result<RangeSeeker> {
        RangeSeeker::open(Arc::clone(&self.driver), key).await
    }

    /// Creates a push-based streaming [`BucketWriter`] backed by a bounded 64 KiB backpressure
    /// pipe (`tokio::io::duplex`).
    ///
    /// Upgrade over Go's `BucketWriter`:
    /// - Dropping a [`BucketWriter`] without calling [`BucketWriter::finish`] automatically aborts
    ///   the background upload task so no partial/truncated object is ever committed.
    /// - [`BucketWriter::finish`] returns the committed [`Object`].
    pub fn new_writer(&self, key: &str, mut opts: PutOptions) -> Result<BucketWriter> {
        let vkey = self.validate("new_writer", key)?;
        opts.size = 0;
        opts.explicit_size = false;
        let (writer, reader) = tokio::io::duplex(64 * 1024);
        let driver = Arc::clone(&self.driver);
        let obj = Object {
            key: vkey.into_inner(),
            content_type: opts.content_type.clone(),
            metadata: opts.metadata.clone(),
            status: LifecycleState::Pending,
            provider: driver.name().to_owned(),
            ..Object::default()
        };
        let handle = tokio::spawn(async move { driver.put(&obj, Box::pin(reader), &opts).await });
        Ok(BucketWriter {
            writer: Some(writer),
            handle: Some(handle),
        })
    }

    pub async fn create_multipart(&self, key: &str, opts: &PutOptions) -> Result<String> {
        let vkey = self.validate("create_multipart", key)?;
        let obj = Object {
            key: vkey.into_inner(),
            content_type: opts.content_type.clone(),
            metadata: opts.metadata.clone(),
            status: LifecycleState::Pending,
            provider: self.driver.name().to_owned(),
            ..Object::default()
        };
        self.driver.create_multipart(&obj, opts).await
    }

    pub async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: i32,
        r: Body,
        size: i64,
    ) -> Result<String> {
        let vkey = self.validate("upload_part", key)?;
        self.driver
            .upload_part(vkey.as_str(), upload_id, part_number, r, size)
            .await
    }

    pub async fn complete_multipart(
        &self,
        key: &str,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<Object> {
        let vkey = self.validate("complete_multipart", key)?;
        let obj = Object {
            key: vkey.into_inner(),
            status: LifecycleState::Committed,
            provider: self.driver.name().to_owned(),
            ..Object::default()
        };
        self.driver.complete_multipart(&obj, upload_id, parts).await
    }

    pub async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        let vkey = self.validate("abort_multipart", key)?;
        self.driver.abort_multipart(vkey.as_str(), upload_id).await
    }

    pub async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>> {
        let vkey = self.validate("list_parts", key)?;
        self.driver.list_parts(vkey.as_str(), upload_id).await
    }

    pub async fn close(&self) -> Result<()> {
        self.driver.close().await
    }
}

/// Push-based `AsyncWrite` streaming writer with bounded 64 KiB backpressure and RAII abort-on-drop.
pub struct BucketWriter {
    writer: Option<DuplexStream>,
    handle: Option<JoinHandle<Result<Object>>>,
}

impl std::fmt::Debug for BucketWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BucketWriter")
            .field("active", &self.writer.is_some())
            .finish()
    }
}

impl BucketWriter {
    /// Flushes and closes the stream, waits for storage persistence, and returns the committed [`Object`].
    pub async fn finish(mut self) -> Result<Object> {
        if let Some(mut w) = self.writer.take() {
            w.shutdown().await?;
        }
        let Some(handle) = self.handle.take() else {
            return Err(Error::new(Kind::Other, "bucket writer already finalized"));
        };
        handle
            .await
            .map_err(|e| Error::new(Kind::Other, format!("bucket writer task failed: {e}")))?
    }

    /// Explicitly aborts the streaming upload without committing any partial object.
    pub fn abort(mut self) {
        self.writer = None;
        if let Some(h) = self.handle.take() {
            h.abort();
        }
    }
}

impl Drop for BucketWriter {
    fn drop(&mut self) {
        self.writer = None;
        if let Some(h) = self.handle.take() {
            // Never commit a truncated stream if the caller dropped BucketWriter without finish().
            h.abort();
        }
    }
}

impl AsyncWrite for BucketWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.writer.as_mut() {
            Some(w) => Pin::new(w).poll_write(cx, buf),
            None => Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "blobkit: bucket writer is closed",
            ))),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.writer.as_mut() {
            Some(w) => Pin::new(w).poll_flush(cx),
            None => Poll::Ready(Ok(())),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.writer.as_mut() {
            Some(w) => Pin::new(w).poll_shutdown(cx),
            None => Poll::Ready(Ok(())),
        }
    }
}
