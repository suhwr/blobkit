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
    async fn delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome;
    async fn copy(&self, src: &str, dst: &str) -> Result<()>;
    async fn list(&self, opts: &ListOptions) -> Result<ListResult>;

    async fn presign_get(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl>;
    async fn presign_put(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl>;
    fn resolve_url(&self, key: &str) -> Result<String>;

    async fn create_multipart(&self, obj: &Object, opts: &PutOptions) -> Result<String>;
    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: i32,
        body: Body,
        size: i64,
    ) -> Result<String>;
    async fn complete_multipart(
        &self,
        obj: &Object,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<Object>;
    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()>;
    async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>>;

    async fn close(&self) -> Result<()>;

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
