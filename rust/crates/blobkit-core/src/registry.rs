//! Metadata registry model, unified [`MetadataStore`] trait, and [`MemoryRegistry`]
//! (`registry.go`, `session.go`, `registry/memory.go`).
//!
//! Upgrade over Go:
//! - Combines `MetadataStore`, `ScopedLifecycleStore`, `BatchLookupStore`, and
//!   `KeysetReconcileStore` into a single cohesive trait with clean defaults — eliminating
//!   fragile runtime interface assertions (`c.registry.(KeysetReconcileStore)`).
//! - JSON & database string representations remain 100% compatible with Go `c54381c`.

use std::collections::{BTreeMap, HashMap, HashSet};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Kind, Result};
use crate::object::{CompletedPart, LifecycleState, Object, Visibility};

/// Lifecycle state of a resumable multipart upload session (`session.go`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionState {
    #[default]
    Active,
    Committed,
    Aborted,
}

impl SessionState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Committed => "committed",
            Self::Aborted => "aborted",
        }
    }

    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "active" => Some(Self::Active),
            "committed" => Some(Self::Committed),
            "aborted" => Some(Self::Aborted),
            _ => None,
        }
    }
}

/// Persistent multipart upload session state (`session.go:UploadSession`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadSession {
    pub id: String,
    pub object_id: String,
    pub key: String,
    pub bucket: String,
    pub provider: String,
    pub upload_id: String,
    pub part_size: i64,
    pub total_size: i64,
    #[serde(default)]
    pub parts: Vec<CompletedPart>,
    pub expires_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub status: SessionState,
}

fn is_false(b: &bool) -> bool {
    !*b
}

/// Canonical metadata record stored in the registry (`registry.go:Record`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Record {
    pub object_id: String,
    pub namespace: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub owner_id: String,
    pub key: String,
    pub bucket: String,
    pub provider: String,
    pub mime_type: String,
    pub size: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub checksum_sha256: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub etag: String,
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
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub client_checksum: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deleted_at: Option<DateTime<Utc>>,
}

impl Record {
    /// Converts this canonical registry record into a BlobKit [`Object`].
    #[must_use]
    pub fn to_object(&self) -> Object {
        Object {
            id: self.object_id.clone(),
            namespace: self.namespace.clone(),
            owner_id: self.owner_id.clone(),
            key: self.key.clone(),
            bucket: self.bucket.clone(),
            size: self.size,
            content_type: self.mime_type.clone(),
            etag: self.etag.clone(),
            checksum_sha256: self.checksum_sha256.clone(),
            original_filename: self.original_filename.clone(),
            visibility: self.visibility,
            status: self.status,
            metadata: self.metadata.clone(),
            retention_until: self.retention_until,
            expires_at: self.expires_at,
            legal_hold: self.legal_hold,
            deleted_at: self.deleted_at,
            client_checksum: self.client_checksum.clone(),
            created_at: Some(self.created_at),
            updated_at: Some(self.updated_at),
            provider: self.provider.clone(),
        }
    }

    /// Returns `true` if this record is currently protected by legal hold or an active retention lock.
    #[must_use]
    pub fn is_locked(&self, now: DateTime<Utc>) -> bool {
        self.legal_hold || self.retention_until.is_some_and(|until| until > now)
    }
}

/// Query criteria for discovering objects by metadata (`registry.go:Filter`).
#[derive(Debug, Clone, Default)]
pub struct Filter {
    pub object_id: String,
    pub key: String,
    pub namespace: String,
    pub owner_id: String,
    pub mime_type: String,
    pub original_filename: String,
    pub status: Option<LifecycleState>,
    pub provider: String,
    pub providers: Vec<String>,
    pub created_after: Option<DateTime<Utc>>,
    pub created_before: Option<DateTime<Utc>>,
    pub updated_before: Option<DateTime<Utc>>,
    pub deleted_before: Option<DateTime<Utc>>,
    pub expires_before: Option<DateTime<Utc>>,
    pub exclude_locked: bool,
    pub metadata: BTreeMap<String, String>,
    pub limit: usize,
    pub offset: usize,
}

/// Unified metadata & upload-session registry contract.
#[async_trait]
pub trait MetadataStore: Send + Sync {
    async fn save(&self, record: &Record) -> Result<Record>;
    async fn get_by_id(&self, object_id: &str) -> Result<Record>;
    async fn get_by_key(&self, key: &str) -> Result<Record>;
    async fn find(&self, filter: &Filter) -> Result<Vec<Record>>;
    async fn update_status(&self, object_id: &str, status: LifecycleState) -> Result<()>;
    async fn update_metadata(
        &self,
        object_id: &str,
        metadata: BTreeMap<String, String>,
    ) -> Result<()>;
    async fn update_filename(&self, object_id: &str, new_filename: &str) -> Result<()>;
    async fn delete(&self, object_id: &str) -> Result<()>;
    async fn hard_delete(&self, object_id: &str) -> Result<()>;
    async fn find_expired(&self, before: DateTime<Utc>, limit: usize) -> Result<Vec<Record>>;

    /// Provider-scoped expired lookup (`ScopedLifecycleStore`).
    async fn find_expired_by_providers(
        &self,
        before: DateTime<Utc>,
        providers: &[String],
        limit: usize,
    ) -> Result<Vec<Record>> {
        if providers.is_empty() {
            return self.find_expired(before, limit).await;
        }
        self.find(&Filter {
            status: Some(LifecycleState::Committed),
            providers: providers.to_vec(),
            expires_before: Some(before),
            exclude_locked: true,
            limit,
            ..Filter::default()
        })
        .await
    }

    /// Batch lookup by IDs regardless of lifecycle status (`BatchLookupStore`).
    async fn get_by_ids_including_deleted(&self, object_ids: &[String]) -> Result<Vec<Record>>;

    /// Batch lookup of active (non-deleted) records by physical storage keys (`BatchLookupStore`).
    async fn get_by_keys(&self, keys: &[String]) -> Result<Vec<Record>>;

    /// Conditionally hard-deletes unlocked rows in one guarded batch (`BatchLookupStore`):
    /// - `only_not_committed_ids`: deleted only when `status != Committed` (guards concurrent Restore).
    /// - `committed_ids`: deleted regardless of status (explicit purge).
    /// All deletions enforce `legal_hold = false` and `retention_until <= now` (or `None`).
    async fn hard_delete_batch_conditionally(
        &self,
        only_not_committed_ids: &[String],
        committed_ids: &[String],
    ) -> Result<u64>;

    /// Keyset-paginated scan of committed records strictly after `after_object_id`
    /// ordered ascending by `object_id` (`KeysetReconcileStore`).
    async fn find_committed_after(
        &self,
        after_object_id: &str,
        limit: usize,
    ) -> Result<Vec<Record>>;

    async fn save_session(&self, session: &UploadSession) -> Result<UploadSession>;
    async fn get_session(&self, session_id: &str) -> Result<UploadSession>;
    async fn delete_session(&self, session_id: &str) -> Result<()>;
    async fn find_stale_sessions(
        &self,
        before: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<UploadSession>>;
    /// Provider-scoped stale active-session lookup so shared registries do not starve sessions.
    async fn find_stale_sessions_for_providers(
        &self,
        before: DateTime<Utc>,
        providers: &[String],
        include_empty_provider: bool,
        limit: usize,
    ) -> Result<Vec<UploadSession>> {
        let sessions = self.find_stale_sessions(before, limit).await?;
        if providers.is_empty() {
            return Ok(sessions);
        }
        Ok(sessions
            .into_iter()
            .filter(|s| {
                providers.iter().any(|p| p == &s.provider)
                    || (include_empty_provider && s.provider.is_empty())
            })
            .collect())
    }
    /// Returns committed/aborted session tombstones whose expiry is on or before `before`.
    async fn find_stale_terminal_sessions(
        &self,
        _before: DateTime<Utc>,
        _limit: usize,
    ) -> Result<Vec<UploadSession>> {
        Ok(Vec::new())
    }
    async fn close(&self) -> Result<()>;
}

/// Thread-safe in-memory [`MetadataStore`] (`registry/memory.go`).
#[derive(Debug, Default)]
pub struct MemoryRegistry {
    records: RwLock<HashMap<String, Record>>,
    sessions: RwLock<HashMap<String, UploadSession>>,
}

impl MemoryRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

fn matches_filter(rec: &Record, f: &Filter, now: DateTime<Utc>) -> bool {
    if !f.object_id.is_empty() && rec.object_id != f.object_id {
        return false;
    }
    if !f.key.is_empty() && rec.key != f.key {
        return false;
    }
    if !f.namespace.is_empty()
        && rec.namespace != f.namespace
        && !rec.namespace.starts_with(&format!("{}/", f.namespace))
    {
        return false;
    }
    if !f.owner_id.is_empty() && rec.owner_id != f.owner_id {
        return false;
    }
    if !f.mime_type.is_empty() && rec.mime_type != f.mime_type {
        return false;
    }
    if !f.original_filename.is_empty() && rec.original_filename != f.original_filename {
        return false;
    }
    if let Some(status) = f.status {
        if rec.status != status {
            return false;
        }
    } else if rec.status == LifecycleState::Deleted {
        return false;
    }
    if !f.provider.is_empty() && rec.provider != f.provider {
        return false;
    }
    if !f.providers.is_empty() && !f.providers.iter().any(|p| p == &rec.provider) {
        return false;
    }
    if let Some(after) = f.created_after
        && rec.created_at < after
    {
        return false;
    }
    if let Some(before) = f.created_before
        && rec.created_at > before
    {
        return false;
    }
    if let Some(before) = f.updated_before
        && rec.updated_at > before
    {
        return false;
    }
    if let Some(before) = f.deleted_before {
        let Some(del) = rec.deleted_at else {
            return false;
        };
        if del > before {
            return false;
        }
    }
    if let Some(before) = f.expires_before {
        let Some(exp) = rec.expires_at else {
            return false;
        };
        if exp > before {
            return false;
        }
    }
    if f.exclude_locked && rec.is_locked(now) {
        return false;
    }
    for (k, v) in &f.metadata {
        if rec.metadata.get(k) != Some(v) {
            return false;
        }
    }
    true
}

#[async_trait]
impl MetadataStore for MemoryRegistry {
    async fn save(&self, record: &Record) -> Result<Record> {
        if record.object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let now = Utc::now();
        let mut stored = record.clone();
        if stored.created_at.timestamp() == 0 && stored.created_at.timestamp_subsec_nanos() == 0 {
            stored.created_at = now;
        }
        stored.updated_at = now;
        let mut map = self.records.write();
        // Enforce unique active key across distinct object_ids (matching Go `registry/memory.go:48-54`).
        if !stored.key.is_empty()
            && stored.status != LifecycleState::Deleted
            && map.values().any(|other| {
                other.object_id != stored.object_id
                    && other.key == stored.key
                    && other.status != LifecycleState::Deleted
            })
        {
            return Err(Error::new(
                Kind::Other,
                format!("key collision: key {:?} already registered", stored.key),
            ));
        }
        map.insert(stored.object_id.clone(), stored.clone());
        Ok(stored)
    }

    async fn get_by_id(&self, object_id: &str) -> Result<Record> {
        if object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let map = self.records.read();
        match map.get(object_id) {
            Some(r) if r.status != LifecycleState::Deleted => Ok(r.clone()),
            _ => Err(Kind::ObjectNotFound.into()),
        }
    }

    async fn get_by_key(&self, key: &str) -> Result<Record> {
        if key.is_empty() {
            return Err(Kind::InvalidKey.into());
        }
        let map = self.records.read();
        map.values()
            .find(|r| r.key == key && r.status != LifecycleState::Deleted)
            .cloned()
            .ok_or_else(|| Error::from(Kind::ObjectNotFound))
    }

    async fn find(&self, filter: &Filter) -> Result<Vec<Record>> {
        let now = Utc::now();
        let map = self.records.read();
        let mut matched: Vec<Record> = map
            .values()
            .filter(|r| matches_filter(r, filter, now))
            .cloned()
            .collect();
        matched.sort_by_key(|a| std::cmp::Reverse(a.created_at));
        let limit = if filter.limit == 0 {
            100
        } else {
            filter.limit.min(1000)
        };
        let sliced = matched
            .into_iter()
            .skip(filter.offset)
            .take(limit)
            .collect();
        Ok(sliced)
    }

    async fn update_status(&self, object_id: &str, status: LifecycleState) -> Result<()> {
        if object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let mut map = self.records.write();
        let Some(rec) = map.get_mut(object_id) else {
            return Err(Kind::ObjectNotFound.into());
        };
        let now = Utc::now();
        rec.status = status;
        rec.updated_at = now;
        if status == LifecycleState::Deleted {
            rec.deleted_at = Some(now);
        } else {
            rec.deleted_at = None;
        }
        Ok(())
    }

    async fn update_metadata(
        &self,
        object_id: &str,
        metadata: BTreeMap<String, String>,
    ) -> Result<()> {
        if object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let mut map = self.records.write();
        let Some(rec) = map.get_mut(object_id) else {
            return Err(Kind::ObjectNotFound.into());
        };
        if rec.status == LifecycleState::Deleted {
            return Err(Kind::ObjectNotFound.into());
        }
        rec.metadata = metadata;
        rec.updated_at = Utc::now();
        Ok(())
    }

    async fn update_filename(&self, object_id: &str, new_filename: &str) -> Result<()> {
        if object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let mut map = self.records.write();
        let Some(rec) = map.get_mut(object_id) else {
            return Err(Kind::ObjectNotFound.into());
        };
        if rec.status == LifecycleState::Deleted {
            return Err(Kind::ObjectNotFound.into());
        }
        rec.original_filename = new_filename.to_owned();
        rec.updated_at = Utc::now();
        Ok(())
    }

    async fn delete(&self, object_id: &str) -> Result<()> {
        self.update_status(object_id, LifecycleState::Deleted).await
    }

    async fn hard_delete(&self, object_id: &str) -> Result<()> {
        if object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        self.records
            .write()
            .remove(object_id)
            .map(|_| ())
            .ok_or_else(|| Error::from(Kind::ObjectNotFound))
    }

    async fn find_expired(&self, before: DateTime<Utc>, limit: usize) -> Result<Vec<Record>> {
        self.find_expired_by_providers(before, &[], limit).await
    }

    async fn find_expired_by_providers(
        &self,
        before: DateTime<Utc>,
        providers: &[String],
        limit: usize,
    ) -> Result<Vec<Record>> {
        let cap = if limit == 0 { 100 } else { limit };
        let map = self.records.read();
        let mut out: Vec<Record> = map
            .values()
            .filter(|r| {
                r.status == LifecycleState::Committed
                    && r.expires_at.is_some_and(|e| e <= before)
                    && !r.is_locked(before)
                    && (providers.is_empty() || providers.iter().any(|p| p == &r.provider))
            })
            .cloned()
            .collect();
        out.sort_by_key(|r| r.expires_at);
        out.truncate(cap);
        Ok(out)
    }

    async fn get_by_ids_including_deleted(&self, object_ids: &[String]) -> Result<Vec<Record>> {
        let map = self.records.read();
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for id in object_ids {
            if !id.is_empty() && seen.insert(id.as_str())
                && let Some(rec) = map.get(id)
            {
                out.push(rec.clone());
            }
        }
        Ok(out)
    }

    async fn get_by_keys(&self, keys: &[String]) -> Result<Vec<Record>> {
        let key_set: HashSet<&str> = keys
            .iter()
            .filter(|k| !k.is_empty())
            .map(String::as_str)
            .collect();
        let map = self.records.read();
        Ok(map
            .values()
            .filter(|r| r.status != LifecycleState::Deleted && key_set.contains(r.key.as_str()))
            .cloned()
            .collect())
    }

    async fn hard_delete_batch_conditionally(
        &self,
        only_not_committed_ids: &[String],
        committed_ids: &[String],
    ) -> Result<u64> {
        let now = Utc::now();
        let mut map = self.records.write();
        let mut deleted = 0u64;

        for id in only_not_committed_ids {
            if let Some(rec) = map.get(id)
                && rec.status != LifecycleState::Committed
                && !rec.is_locked(now)
            {
                map.remove(id);
                deleted = deleted.saturating_add(1);
            }
        }

        for id in committed_ids {
            if let Some(rec) = map.get(id)
                && !rec.is_locked(now)
            {
                map.remove(id);
                deleted = deleted.saturating_add(1);
            }
        }

        Ok(deleted)
    }

    async fn find_committed_after(
        &self,
        after_object_id: &str,
        limit: usize,
    ) -> Result<Vec<Record>> {
        let cap = if limit == 0 { 1000 } else { limit };
        let map = self.records.read();
        let mut out: Vec<Record> = map
            .values()
            .filter(|r| {
                r.status == LifecycleState::Committed && r.object_id.as_str() > after_object_id
            })
            .cloned()
            .collect();
        out.sort_by(|a, b| a.object_id.cmp(&b.object_id));
        out.truncate(cap);
        Ok(out)
    }

    async fn save_session(&self, session: &UploadSession) -> Result<UploadSession> {
        if session.id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let mut stored = session.clone();
        if stored.created_at.timestamp() == 0 && stored.created_at.timestamp_subsec_nanos() == 0 {
            stored.created_at = Utc::now();
        }
        self.sessions
            .write()
            .insert(stored.id.clone(), stored.clone());
        Ok(stored)
    }

    async fn get_session(&self, session_id: &str) -> Result<UploadSession> {
        if session_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let map = self.sessions.read();
        match map.get(session_id) {
            Some(s) if s.status != SessionState::Aborted => Ok(s.clone()),
            _ => Err(Kind::SessionNotFound.into()),
        }
    }

    async fn delete_session(&self, session_id: &str) -> Result<()> {
        if session_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        self.sessions
            .write()
            .remove(session_id)
            .map(|_| ())
            .ok_or_else(|| Error::from(Kind::SessionNotFound))
    }

    async fn find_stale_sessions(
        &self,
        before: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<UploadSession>> {
        self.find_stale_sessions_for_providers(before, &[], true, limit).await
    }
    async fn find_stale_sessions_for_providers(
        &self,
        before: DateTime<Utc>,
        providers: &[String],
        include_empty_provider: bool,
        limit: usize,
    ) -> Result<Vec<UploadSession>> {
        let cap = if limit == 0 { 100 } else { limit };
        let map = self.sessions.read();
        let mut out: Vec<UploadSession> = map
            .values()
            .filter(|s| {
                s.status == SessionState::Active
                    && s.expires_at <= before
                    && (providers.is_empty()
                        || providers.iter().any(|p| p == &s.provider)
                        || (include_empty_provider && s.provider.is_empty()))
            })
            .cloned()
            .collect();
        out.sort_by_key(|s| s.expires_at);
        out.truncate(cap);
        Ok(out)
    }
    async fn find_stale_terminal_sessions(
        &self,
        before: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<UploadSession>> {
        let cap = if limit == 0 { 100 } else { limit };
        let map = self.sessions.read();
        let mut out: Vec<UploadSession> = map
            .values()
            .filter(|s| {
                matches!(s.status, SessionState::Committed | SessionState::Aborted)
                    && s.expires_at <= before
            })
            .cloned()
            .collect();
        out.sort_by_key(|s| s.expires_at);
        out.truncate(cap);
        Ok(out)
    }

    async fn close(&self) -> Result<()> {
        self.records.write().clear();
        self.sessions.write().clear();
        Ok(())
    }
}
