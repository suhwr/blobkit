//! The storage driver contract (`driver.go`; normative text in `docs/driver_contract.md`).
//!
//! Cancellation in Rust is dropping the future (typically via `tokio::time::timeout` or
//! `CancellationToken`). Every driver MUST ensure a dropped `put` or `upload_part` leaves no
//! partial object visible (contract `ContextCancellation`).

use async_trait::async_trait;

use crate::error::Error;
use crate::Result;
use crate::object::{
    Body, Capability, CompletedPart, GetOptions, ListOptions, ListResult, Object, ObjectReader,
    PresignOptions, PresignedUrl, PutOptions,
};

/// Explicit partial-failure outcome for batch deletion operations (`docs/driver_contract.md` §3).
///
/// Always carries BOTH the list of keys confirmed deleted by the storage backend AND any
/// aggregated error when one or more keys failed, matching Go's `([]string, error)` contract.
#[derive(Debug, Clone, Default)]
pub struct BatchDeleteOutcome {
    pub deleted: Vec<String>,
    pub error: Option<Error>,
}

impl BatchDeleteOutcome {
    #[must_use]
    pub fn ok(deleted: Vec<String>) -> Self {
        Self {
            deleted,
            error: None,
        }
    }

    #[must_use]
    pub fn err(error: Error) -> Self {
        Self {
            deleted: Vec::new(),
            error: Some(error),
        }
    }

    #[must_use]
    pub fn partial(deleted: Vec<String>, error: Option<Error>) -> Self {
        Self { deleted, error }
    }

    #[must_use]
    pub const fn is_ok(&self) -> bool {
        self.error.is_none()
    }

    /// Converts into `Result<Vec<String>>` when the caller does not inspect partial deletions.
    pub fn into_result(self) -> Result<Vec<String>> {
        match self.error {
            None => Ok(self.deleted),
            Some(e) => Err(e),
        }
    }
}

/// Core storage driver contract implemented by every BlobKit backend.
#[async_trait]
pub trait Driver: Send + Sync {
    fn name(&self) -> &str;
    fn capabilities(&self) -> Capability;

    async fn put(&self, obj: &Object, body: Body, opts: &PutOptions) -> Result<Object>;
    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader>;
    async fn head(&self, key: &str) -> Result<Object>;
    /// Idempotent: deleting a missing key succeeds.
    async fn delete(&self, key: &str) -> Result<()>;
    /// Partial-failure aware batch deletion returning both deleted keys and any aggregated error.
    ///
    /// Default implementation iterates sequentially over `self.delete(key)` and collects partial
    /// deletions alongside the first error encountered.
    async fn delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome {
        let mut deleted = Vec::with_capacity(keys.len());
        let mut first_err: Option<Error> = None;
        for key in keys {
            match self.delete(key).await {
                Ok(()) => deleted.push(key.clone()),
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        BatchDeleteOutcome::partial(deleted, first_err)
    }

    /// Optional server-side copy (default returns `Kind::UnsupportedOperation`).
    async fn copy(&self, _src: &str, dst: &str) -> Result<()> {
        Err(Error::wrap(
            "copy",
            dst,
            self.name(),
            crate::error::Kind::UnsupportedOperation,
        ))
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult>;

    /// Optional presigned GET URL generation (default returns `Kind::UnsupportedOperation`).
    async fn presign_get(&self, key: &str, _opts: &PresignOptions) -> Result<PresignedUrl> {
        Err(Error::wrap(
            "presign_get",
            key,
            self.name(),
            crate::error::Kind::UnsupportedOperation,
        ))
    }

    /// Optional presigned PUT URL generation (default returns `Kind::UnsupportedOperation`).
    async fn presign_put(&self, key: &str, _opts: &PresignOptions) -> Result<PresignedUrl> {
        Err(Error::wrap(
            "presign_put",
            key,
            self.name(),
            crate::error::Kind::UnsupportedOperation,
        ))
    }

    /// Optional public URL resolver (default returns `Kind::UnsupportedOperation`).
    fn resolve_url(&self, key: &str) -> Result<String> {
        Err(Error::wrap(
            "resolve_url",
            key,
            self.name(),
            crate::error::Kind::UnsupportedOperation,
        ))
    }

    /// Optional multipart upload session creation (default returns `Kind::UnsupportedOperation`).
    async fn create_multipart(&self, obj: &Object, _opts: &PutOptions) -> Result<String> {
        Err(Error::wrap(
            "create_multipart",
            &obj.key,
            self.name(),
            crate::error::Kind::UnsupportedOperation,
        ))
    }

    /// Optional multipart part upload (default returns `Kind::UnsupportedOperation`).
    async fn upload_part(
        &self,
        key: &str,
        _upload_id: &str,
        _part_number: i32,
        _body: Body,
        _size: i64,
    ) -> Result<String> {
        Err(Error::wrap(
            "upload_part",
            key,
            self.name(),
            crate::error::Kind::UnsupportedOperation,
        ))
    }

    /// Optional multipart completion (default returns `Kind::UnsupportedOperation`).
    async fn complete_multipart(
        &self,
        obj: &Object,
        _upload_id: &str,
        _parts: &[CompletedPart],
    ) -> Result<Object> {
        Err(Error::wrap(
            "complete_multipart",
            &obj.key,
            self.name(),
            crate::error::Kind::UnsupportedOperation,
        ))
    }

    /// Optional multipart abort (default returns `Kind::UnsupportedOperation`).
    async fn abort_multipart(&self, key: &str, _upload_id: &str) -> Result<()> {
        Err(Error::wrap(
            "abort_multipart",
            key,
            self.name(),
            crate::error::Kind::UnsupportedOperation,
        ))
    }

    /// Optional multipart part listing (default returns `Kind::UnsupportedOperation`).
    async fn list_parts(&self, key: &str, _upload_id: &str) -> Result<Vec<CompletedPart>> {
        Err(Error::wrap(
            "list_parts",
            key,
            self.name(),
            crate::error::Kind::UnsupportedOperation,
        ))
    }

    /// Releases driver resources (default no-op).
    async fn close(&self) -> Result<()> {
        Ok(())
    }

    /// Explicit Rust capability hook replacing Go's runtime `driver.(PermanentDeleter)` cast.
    ///
    /// Drivers whose normal `delete` is soft (versioned S3/GCS buckets, GDrive trash) override
    /// this to return `Some(self)`.
    fn permanent_deleter(&self) -> Option<&dyn PermanentDeleter> {
        None
    }
}

/// Optional purge interface for drivers whose `delete` is soft (versioned buckets, trash).
#[async_trait]
pub trait PermanentDeleter: Send + Sync {
    async fn permanent_delete(&self, key: &str) -> Result<()>;
    async fn permanent_delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome;
}
