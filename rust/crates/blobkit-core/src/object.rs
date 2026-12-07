//! Object model (`object.go`, `driver.go`, `url.go` at Go `c54381c`).
//!
//! JSON field names and enum strings match Go verbatim so records, sidecars, and API payloads
//! remain 100% interchangeable between Go and Rust runtimes.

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
    Public,
    #[default]
    Private,
}

impl Visibility {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Visibility::Public => "public",
            Visibility::Private => "private",
        }
    }

    /// Parses a persisted Go visibility string (`public` / `private`).
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "public" => Some(Self::Public),
            "private" => Some(Self::Private),
            _ => None,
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
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            LifecycleState::Pending => "pending",
            LifecycleState::Committed => "committed",
            LifecycleState::Aborted => "aborted",
            LifecycleState::Deleted => "deleted",
        }
    }

    /// Parses a persisted Go lifecycle status string (case-insensitive for SQL compat).
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "pending" => Some(Self::Pending),
            "committed" => Some(Self::Committed),
            "aborted" => Some(Self::Aborted),
            "deleted" => Some(Self::Deleted),
            _ => None,
        }
    }

    /// Returns whether this state is readable by normal `Get`/`Head` operations.
    #[must_use]
    pub const fn is_readable(self) -> bool {
        matches!(self, Self::Committed)
    }

    /// Validates whether transitioning from `self` to `next` is legal in the lifecycle FSM.
    #[must_use]
    pub const fn can_transition_to(self, next: Self) -> bool {
        match (self, next) {
            (Self::Pending, Self::Committed | Self::Aborted | Self::Deleted) => true,
            (Self::Committed, Self::Deleted | Self::Committed) => true,
            (Self::Deleted, Self::Committed | Self::Deleted) => true, // restore or idempotent delete
            (Self::Aborted, Self::Aborted | Self::Deleted) => true,
            _ => false,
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
    #[serde(default)]
    pub created_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub updated_at: Option<DateTime<Utc>>,
    pub provider: String,
}

impl Object {
    /// Creates a minimal object referencing `key`.
    #[must_use]
    pub fn at(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            ..Self::default()
        }
    }
}

/// A streaming request or response body.
pub type Body = Pin<Box<dyn AsyncRead + Send>>;

/// Creates a [`Body`] from an in-memory byte buffer.
#[must_use]
pub fn body(data: impl Into<Vec<u8>>) -> Body {
    Box::pin(std::io::Cursor::new(data.into()))
}

/// Go `ObjectReader`: object metadata paired with its streaming payload.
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
    /// Reads the entire body into memory.
    pub async fn bytes(mut self) -> crate::Result<Vec<u8>> {
        use tokio::io::AsyncReadExt;
        let mut v = Vec::new();
        self.body.read_to_end(&mut v).await?;
        Ok(v)
    }

    /// Reads the entire body into memory up to `max_bytes`, failing with
    /// [`crate::Kind::MemoryBudgetExceeded`] if the stream exceeds the cap.
    pub async fn bytes_bounded(self, max_bytes: usize) -> crate::Result<Vec<u8>> {
        use tokio::io::AsyncReadExt;
        let mut v = Vec::new();
        let cap = u64::try_from(max_bytes).unwrap_or(u64::MAX);
        let limit = cap.saturating_add(1);
        self.body.take(limit).read_to_end(&mut v).await?;
        if v.len() > max_bytes {
            return Err(crate::Kind::MemoryBudgetExceeded.into());
        }
        Ok(v)
    }
}

/// Go `PutOptions`.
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
    #[must_use]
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
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedPart {
    #[serde(default)]
    pub part_number: i32,
    #[serde(default)]
    pub etag: String,
    #[serde(default)]
    pub size: i64,
}

/// Go `PresignOptions`.
#[derive(Debug, Clone, Default)]
pub struct PresignOptions {
    /// Default 15 minutes.
    pub expiry: Option<Duration>,
    pub content_type: String,
    pub content_disposition: String,
    pub query_params: BTreeMap<String, String>,
}

/// Go `PresignedURL`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresignedUrl {
    pub url: String,
    pub method: String,
    pub expires_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub signed_headers: BTreeMap<String, String>,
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

    #[must_use]
    pub const fn has(self, c: Self) -> bool {
        self.0 & c.0 == c.0
    }
}

impl std::ops::BitOr for Capability {
    type Output = Self;
    fn bitor(self, o: Self) -> Self {
        Self(self.0 | o.0)
    }
}
