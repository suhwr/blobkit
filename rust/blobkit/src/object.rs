//! Object model (`object.go`, `driver.go`, `url.go` at Go `c54381c`). JSON names match Go, so
//! records and API payloads stay interchangeable with the Go runtimes.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncRead;

/// Go `Visibility`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Visibility {
    #[default]
    Public,
    Private,
}

impl Visibility {
    pub fn as_str(self) -> &'static str {
        match self {
            Visibility::Public => "public",
            Visibility::Private => "private",
        }
    }
}

/// Go `LifecycleState` (persisted values).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LifecycleState {
    #[default]
    Pending,
    Committed,
    Aborted,
    Deleted,
}

impl LifecycleState {
    pub fn as_str(self) -> &'static str {
        match self {
            LifecycleState::Pending => "pending",
            LifecycleState::Committed => "committed",
            LifecycleState::Aborted => "aborted",
            LifecycleState::Deleted => "deleted",
        }
    }
}

fn is_false(b: &bool) -> bool {
    !*b
}

/// Go `Object`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Object {
    pub id: String,
    pub namespace: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub owner_id: String,
    pub key: String,
    pub bucket: String,
    pub size: i64,
    pub content_type: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub etag: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub checksum_sha256: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub original_filename: String,
    pub visibility: Visibility,
    pub status: LifecycleState,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_until: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub legal_hold: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deleted_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub client_checksum: String,
    /// Go zero time when unset.
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
    pub provider: String,
}

impl Object {
    /// An object to write at `key`.
    pub fn at(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            ..Self::default()
        }
    }
}

/// A request or response body.
pub type Body = Pin<Box<dyn AsyncRead + Send>>;

/// Body from bytes.
pub fn body(data: impl Into<Vec<u8>>) -> Body {
    Box::pin(std::io::Cursor::new(data.into()))
}

/// Go `ObjectReader`: object plus its body.
pub struct ObjectReader {
    pub object: Object,
    pub body: Body,
}

impl std::fmt::Debug for ObjectReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectReader")
            .field("object", &self.object)
            .finish_non_exhaustive()
    }
}

impl ObjectReader {
    /// Reads the whole body.
    pub async fn bytes(mut self) -> crate::Result<Vec<u8>> {
        use tokio::io::AsyncReadExt;
        let mut v = Vec::new();
        self.body.read_to_end(&mut v).await?;
        Ok(v)
    }
}

/// Go `PutOptions` (fields used by drivers; registry/policy fields arrive with the client).
#[derive(Debug, Clone, Default)]
pub struct PutOptions {
    pub id: String,
    pub key: String,
    pub namespace: String,
    pub owner_id: String,
    pub filename: String,
    pub content_type: String,
    /// Declared size; with `explicit_size` (or > 0) the stream must match it exactly.
    pub size: i64,
    pub explicit_size: bool,
    pub visibility: Option<Visibility>,
    pub metadata: BTreeMap<String, String>,
    pub content_disposition: String,
    pub cache_control: String,
    pub retention_until: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub legal_hold: bool,
    pub client_checksum: String,
    pub verify_integrity: bool,
    pub provider: String,
}

impl PutOptions {
    pub fn sized(size: usize) -> Self {
        Self {
            size: i64::try_from(size).unwrap_or(i64::MAX),
            explicit_size: true,
            ..Self::default()
        }
    }
}

/// Go `GetOptions` (RFC 7232 conditions, `Range: bytes=…`).
#[derive(Debug, Clone, Default)]
pub struct GetOptions {
    pub range: String,
    pub if_match: String,
    pub if_none_match: String,
    pub if_modified_since: Option<DateTime<Utc>>,
    pub if_unmodified_since: Option<DateTime<Utc>>,
}

/// Go `ListOptions`.
#[derive(Debug, Clone, Default)]
pub struct ListOptions {
    pub prefix: String,
    pub delimiter: String,
    pub cursor: String,
    pub limit: usize,
}

/// Go `ListResult`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListResult {
    pub objects: Vec<Object>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub next_cursor: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
}

/// Go `CompletedPart`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedPart {
    pub part_number: i32,
    pub etag: String,
    pub size: i64,
}

/// Go `PresignOptions`.
#[derive(Debug, Clone, Default)]
pub struct PresignOptions {
    /// Default 15 minutes.
    pub expiry: Option<Duration>,
    pub content_type: String,
    pub content_disposition: String,
}

/// Go `PresignedURL`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresignedUrl {
    pub url: String,
    pub method: String,
    pub expires_at: DateTime<Utc>,
}

/// Go `Capability` bit set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Capability(pub u32);

impl Capability {
    pub const DIRECT_PUT: Self = Self(1);
    pub const MULTIPART_PUT: Self = Self(1 << 1);
    pub const PRESIGN_GET: Self = Self(1 << 2);
    pub const PRESIGN_PUT: Self = Self(1 << 3);
    pub const BATCH_DELETE: Self = Self(1 << 4);
    pub const BYTE_RANGE_GET: Self = Self(1 << 5);
    pub const COPY: Self = Self(1 << 6);
    pub const MULTIPART_SESSION: Self = Self(1 << 7);

    pub fn has(self, c: Self) -> bool {
        self.0 & c.0 == c.0
    }
}

impl std::ops::BitOr for Capability {
    type Output = Self;
    fn bitor(self, o: Self) -> Self {
        Self(self.0 | o.0)
    }
}
