//! Composable [`Driver`] middleware chain (`middleware.go`).
//!
//! Preserves [`PermanentDeleter`] delegation cleanly through [`Driver::permanent_deleter`].

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::driver::{BatchDeleteOutcome, Driver, PermanentDeleter};
use crate::error::{Error, Result};
use crate::object::{
    Body, Capability, CompletedPart, GetOptions, ListOptions, ListResult, Object, ObjectReader,
    PresignOptions, PresignedUrl, PutOptions,
};
use crate::observer::Operation;

/// Transforms a `Driver` into a wrapped `Driver`.
pub type DriverMiddleware = Box<dyn Fn(Arc<dyn Driver>) -> Arc<dyn Driver> + Send + Sync>;

/// Wraps `driver` with middlewares so the first middleware in the slice is the outermost layer.
#[must_use]
pub fn wrap_driver(
    driver: Arc<dyn Driver>,
    middlewares: Vec<DriverMiddleware>,
) -> Arc<dyn Driver> {
    let mut wrapped = driver;
    for mw in middlewares.into_iter().rev() {
        wrapped = mw(wrapped);
    }
    wrapped
}

/// Callback invoked after wire-level driver calls with exact duration and optional error.
pub type LatencyReporter = Arc<dyn Fn(Operation, &str, Duration, Option<&Error>) + Send + Sync>;

/// Creates a middleware that measures wire-level latency for driver operations.
pub fn latency_middleware(reporter: LatencyReporter) -> DriverMiddleware {
    Box::new(move |next| {
        Arc::new(LatencyDriver {
            inner: next,
            reporter: Arc::clone(&reporter),
        })
    })
}

struct LatencyDriver {
    inner: Arc<dyn Driver>,
    reporter: LatencyReporter,
}

#[async_trait]
impl Driver for LatencyDriver {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn capabilities(&self) -> Capability {
        self.inner.capabilities()
    }

    async fn put(&self, obj: &Object, body: Body, opts: &PutOptions) -> Result<Object> {
        let start = Instant::now();
        let res = self.inner.put(obj, body, opts).await;
        (self.reporter)(Operation::Put, &obj.key, start.elapsed(), res.as_ref().err());
        res
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let start = Instant::now();
        let res = self.inner.get(key, opts).await;
        (self.reporter)(Operation::Get, key, start.elapsed(), res.as_ref().err());
        res
    }

    async fn head(&self, key: &str) -> Result<Object> {
        let start = Instant::now();
        let res = self.inner.head(key).await;
        (self.reporter)(Operation::Head, key, start.elapsed(), res.as_ref().err());
        res
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let start = Instant::now();
        let res = self.inner.delete(key).await;
        (self.reporter)(Operation::Delete, key, start.elapsed(), res.as_ref().err());
        res
    }

    async fn delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome {
        let start = Instant::now();
        let res = self.inner.delete_batch(keys).await;
        (self.reporter)(Operation::Delete, "", start.elapsed(), res.error.as_ref());
        res
    }

    async fn copy(&self, src: &str, dst: &str) -> Result<()> {
        let start = Instant::now();
        let res = self.inner.copy(src, dst).await;
        (self.reporter)(Operation::Copy, dst, start.elapsed(), res.as_ref().err());
        res
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        let start = Instant::now();
        let res = self.inner.list(opts).await;
        (self.reporter)(Operation::List, &opts.prefix, start.elapsed(), res.as_ref().err());
        res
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
        let start = Instant::now();
        let res = self
            .inner
            .upload_part(key, upload_id, part_number, body, size)
            .await;
        (self.reporter)(Operation::UploadPart, key, start.elapsed(), res.as_ref().err());
        res
    }

    async fn complete_multipart(
        &self,
        obj: &Object,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<Object> {
        self.inner.complete_multipart(obj, upload_id, parts).await
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        self.inner.abort_multipart(key, upload_id).await
    }

    async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>> {
        self.inner.list_parts(key, upload_id).await
    }

    async fn close(&self) -> Result<()> {
        self.inner.close().await
    }

    fn permanent_deleter(&self) -> Option<&dyn PermanentDeleter> {
        self.inner.permanent_deleter().map(|_| self as &dyn PermanentDeleter)
    }
}

#[async_trait]
impl PermanentDeleter for LatencyDriver {
    async fn permanent_delete(&self, key: &str) -> Result<()> {
        let start = Instant::now();
        let res = match self.inner.permanent_deleter() {
            Some(pd) => pd.permanent_delete(key).await,
            None => self.inner.delete(key).await,
        };
        (self.reporter)(
            Operation::PermanentDelete,
            key,
            start.elapsed(),
            res.as_ref().err(),
        );
        res
    }

    async fn permanent_delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome {
        let start = Instant::now();
        let res = match self.inner.permanent_deleter() {
            Some(pd) => pd.permanent_delete_batch(keys).await,
            None => self.inner.delete_batch(keys).await,
        };
        (self.reporter)(
            Operation::PermanentDelete,
            "",
            start.elapsed(),
            res.error.as_ref(),
        );
        res
    }
}

/// Convenience transparent delegating wrapper over any [`Driver`] (`middleware.go: DelegateDriver`).
///
/// Middleware authors can wrap [`DelegateDriver`] and override only the operations they intercept
/// while preserving [`PermanentDeleter`] forwarding automatically.
#[derive(Clone)]
pub struct DelegateDriver {
    inner: Arc<dyn Driver>,
}

impl std::fmt::Debug for DelegateDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DelegateDriver")
            .field("inner", &self.inner.name())
            .finish()
    }
}

impl DelegateDriver {
    #[must_use]
    pub fn new(inner: Arc<dyn Driver>) -> Self {
        Self { inner }
    }

    #[must_use]
    pub fn inner(&self) -> &Arc<dyn Driver> {
        &self.inner
    }
}

#[async_trait]
impl Driver for DelegateDriver {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn capabilities(&self) -> Capability {
        self.inner.capabilities()
    }

    async fn put(&self, obj: &Object, body: Body, opts: &PutOptions) -> Result<Object> {
        self.inner.put(obj, body, opts).await
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        self.inner.get(key, opts).await
    }

    async fn head(&self, key: &str) -> Result<Object> {
        self.inner.head(key).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(key).await
    }

    async fn delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome {
        self.inner.delete_batch(keys).await
    }

    async fn copy(&self, src: &str, dst: &str) -> Result<()> {
        self.inner.copy(src, dst).await
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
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
        self.inner.complete_multipart(obj, upload_id, parts).await
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        self.inner.abort_multipart(key, upload_id).await
    }

    async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>> {
        self.inner.list_parts(key, upload_id).await
    }

    async fn close(&self) -> Result<()> {
        self.inner.close().await
    }

    fn permanent_deleter(&self) -> Option<&dyn PermanentDeleter> {
        self.inner
            .permanent_deleter()
            .map(|_| self as &dyn PermanentDeleter)
    }
}

#[async_trait]
impl PermanentDeleter for DelegateDriver {
    async fn permanent_delete(&self, key: &str) -> Result<()> {
        match self.inner.permanent_deleter() {
            Some(pd) => pd.permanent_delete(key).await,
            None => self.inner.delete(key).await,
        }
    }

    async fn permanent_delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome {
        match self.inner.permanent_deleter() {
            Some(pd) => pd.permanent_delete_batch(keys).await,
            None => self.inner.delete_batch(keys).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::body;
    use crate::provider::memory::{Config, MemoryDriver};
    use parking_lot::Mutex;

    #[tokio::test]
    async fn latency_middleware_records_wire_operations() {
        let log: Arc<Mutex<Vec<(Operation, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let log_ref = Arc::clone(&log);
        let drv = wrap_driver(
            Arc::new(MemoryDriver::new(Config::default())),
            vec![latency_middleware(Arc::new(move |op, key, _dur, _err| {
                log_ref.lock().push((op, key.to_owned()));
            }))],
        );
        drv.put(&Object::at("a.txt"), body("hi"), &PutOptions::sized(2))
            .await
            .unwrap();
        let _ = drv.head("a.txt").await.unwrap();
        let events = log.lock().clone();
        assert_eq!(
            events,
            vec![
                (Operation::Put, "a.txt".into()),
                (Operation::Head, "a.txt".into()),
            ]
        );
    }
}
