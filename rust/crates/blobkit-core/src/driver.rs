//! The storage driver contract (`driver.go`; normative text in `docs/driver_contract.md`).
//!
//! Cancellation in Rust is dropping the future (typically via `tokio::time::timeout` or
//! `CancellationToken`). Every driver MUST ensure a dropped `put` or `upload_part` leaves no
//! partial object visible (contract `ContextCancellation`).

use async_trait::async_trait;

use crate::Result;
use crate::object::{
    Body, Capability, CompletedPart, GetOptions, ListOptions, ListResult, Object, ObjectReader,
    PresignOptions, PresignedUrl, PutOptions,
};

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
    async fn delete_batch(&self, keys: &[String]) -> Result<Vec<String>>;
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
    async fn permanent_delete_batch(&self, keys: &[String]) -> Result<Vec<String>>;
}
