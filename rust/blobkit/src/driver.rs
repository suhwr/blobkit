//! The storage driver contract (`driver.go`; normative text in `docs/driver_contract.md`).
//!
//! Go passes a `context.Context`; in Rust an operation is cancelled by dropping its future and
//! bounded with `tokio::time::timeout`. A dropped `put` must not leave a partial object visible
//! (contract `ContextCancellation`).

use async_trait::async_trait;

use crate::Result;
use crate::object::{
    Body, Capability, CompletedPart, GetOptions, ListOptions, ListResult, Object, ObjectReader,
    PresignOptions, PresignedUrl, PutOptions,
};

/// Go `Driver`.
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
}

/// Go `PermanentDeleter`: drivers whose `delete` is soft (versioned buckets, trash) and that
/// can also purge.
#[async_trait]
pub trait PermanentDeleter: Send + Sync {
    async fn permanent_delete(&self, key: &str) -> Result<()>;
    async fn permanent_delete_batch(&self, keys: &[String]) -> Result<Vec<String>>;
}
