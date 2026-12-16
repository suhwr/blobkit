//! Read, singleflight epoch-fenced `head`, target resolution, listing, presigning, and metadata updates.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use chrono::{DateTime, Utc};

use crate::bucket::Bucket;
use crate::client::{Client, ResolvedTarget};
use crate::error::{Error, Kind, Result, is_not_found};
use crate::key::ValidatedKey;
use crate::keygen::{KeyInput, new_object_id};
use crate::object::{
    GetOptions, LifecycleState, ListOptions, ListResult, Object, ObjectReader, PresignOptions,
    PresignedUrl, PutOptions,
};
use crate::observer::Operation;
use crate::policy::{ValidationInput, sanitize_filename};
use crate::registry::{Filter, Record, SessionState, UploadSession};
use crate::router::RouteContext;
use crate::seeker::RangeSeeker;
use crate::types::ExpectedSize;

/// Normalizes a client lookup target (matching Go `blobkit.go:1385-1399`): trims whitespace,
/// strips `"blobkit:"` (but NOT `"blobkit://"`), and strips leading `'/'`.
pub(crate) fn normalize_target(raw: &str) -> &str {
    let trimmed = raw.trim();
    let without_scheme = if let Some(rest) = trimmed.strip_prefix("blobkit:") {
        if rest.starts_with("//") {
            trimmed
        } else {
            rest.trim()
        }
    } else {
        trimmed
    };
    without_scheme.trim_start_matches('/')
}

fn looks_like_uuid(s: &str) -> bool {
    uuid::Uuid::parse_str(s).is_ok()
}

impl Client {
    /// Resolves either a logical `ObjectID` (with optional `blobkit:` prefix) or a physical
    /// storage key into a [`ResolvedTarget`].
    ///
    /// Uses epoch-fenced L1 cache and singleflight when a registry is attached, rejects
    /// uncommitted or soft-deleted records with [`Kind::ObjectNotFound`], and falls back to raw
    /// physical key for non-UUID misses (matching Go `blobkit.go:1385-1526`).
    pub(crate) async fn resolve_target(&self, id_or_key: &str) -> Result<ResolvedTarget> {
        let normalized = normalize_target(id_or_key);
        if normalized.is_empty() {
            return Err(Kind::InvalidKey.into());
        }
        let Some(reg) = &self.registry else {
            return Ok(ResolvedTarget {
                object_id: String::new(),
                key: normalized.to_owned(),
                provider: String::new(),
                record: None,
            });
        };

        if let Some(cache) = &self.cache {
            if let Some(hit) = cache.get(normalized) {
                let rec = Record {
                    object_id: hit.id.clone(),
                    namespace: hit.namespace.clone(),
                    owner_id: hit.owner_id.clone(),
                    key: hit.key.clone(),
                    bucket: hit.bucket.clone(),
                    provider: hit.provider.clone(),
                    mime_type: hit.content_type.clone(),
                    size: hit.size,
                    checksum_sha256: hit.checksum_sha256.clone(),
                    etag: hit.etag.clone(),
                    original_filename: hit.original_filename.clone(),
                    visibility: hit.visibility,
                    status: hit.status,
                    metadata: hit.metadata.clone(),
                    retention_until: hit.retention_until,
                    expires_at: hit.expires_at,
                    legal_hold: hit.legal_hold,
                    client_checksum: hit.client_checksum.clone(),
                    created_at: hit.created_at.unwrap_or_else(Utc::now),
                    updated_at: hit.updated_at.unwrap_or_else(Utc::now),
                    deleted_at: hit.deleted_at,
                };
                return Ok(ResolvedTarget {
                    object_id: hit.id,
                    key: hit.key,
                    provider: hit.provider,
                    record: Some(rec),
                });
            }
            if cache.is_negative(normalized) {
                return Err(Kind::ObjectNotFound.into());
            }
        }

        let reg = Arc::clone(reg);
        let cache = self.cache.clone();
        let neg_ttl = self.negative_cache_ttl;
        let lookup = normalized.to_owned();
        self.resolve_sf
            .run(lookup.clone(), async move {
                let read_epoch = cache.as_ref().map(|c| c.snapshot_epoch()).unwrap_or(0);
                let rec_res = match reg.get_by_id(&lookup).await {
                    Ok(r) => Ok(r),
                    Err(e) if is_not_found(&e) => reg.get_by_key(&lookup).await,
                    Err(e) => Err(e),
                };
                match rec_res {
                    Ok(rec) => {
                        if !rec.status.is_readable() {
                            if let Some(c) = &cache {
                                c.set_negative_if_fresh(read_epoch, &lookup, neg_ttl);
                            }
                            return Err(Kind::ObjectNotFound.into());
                        }
                        Ok(ResolvedTarget {
                            object_id: rec.object_id.clone(),
                            key: rec.key.clone(),
                            provider: rec.provider.clone(),
                            record: Some(rec),
                        })
                    }
                    Err(e) if is_not_found(&e) => {
                        // Go `blobkit.go:1471-1478`: if not a UUID, fall back to raw physical key.
                        if !looks_like_uuid(&lookup) {
                            return Ok(ResolvedTarget {
                                object_id: String::new(),
                                key: lookup,
                                provider: String::new(),
                                record: None,
                            });
                        }
                        if let Some(c) = &cache {
                            c.set_negative_if_fresh(read_epoch, &lookup, neg_ttl);
                        }
                        Err(e)
                    }
                    Err(e) => Err(e),
                }
            })
            .await
    }

    /// Retrieves object metadata with epoch-fenced caching and cancellation-safe singleflight
    /// stampede protection.
    pub async fn head(&self, id_or_key: &str) -> Result<Object> {
        let started = Instant::now();
        self.observer.on_operation_start(Operation::Head, id_or_key);
        let normalized = normalize_target(id_or_key);

        if let Some(cache) = &self.cache {
            if let Some(hit) = cache.get(normalized) {
                self.observer
                    .on_operation_end(Operation::Head, id_or_key, started.elapsed(), None);
                return Ok(hit);
            }
            if cache.is_negative(normalized) {
                let err = Error::from(Kind::ObjectNotFound);
                self.observer.on_operation_end(
                    Operation::Head,
                    id_or_key,
                    started.elapsed(),
                    Some(&err),
                );
                return Err(err);
            }
        }

        let router = Arc::clone(&self.router);
        let registry = self.registry.clone();
        let cache = self.cache.clone();
        let cache_ttl = self.cache_ttl;
        let neg_ttl = self.negative_cache_ttl;
        let lookup = normalized.to_owned();

        let res = self
            .head_sf
            .run(lookup.clone(), async move {
                let read_epoch = cache.as_ref().map(|c| c.snapshot_epoch()).unwrap_or(0);

                // Resolve via registry if attached
                let (key, provider, reg_obj) = if let Some(reg) = &registry {
                    let rec_res = match reg.get_by_id(&lookup).await {
                        Ok(r) => Ok(r),
                        Err(e) if is_not_found(&e) => reg.get_by_key(&lookup).await,
                        Err(e) => Err(e),
                    };
                    match rec_res {
                        Ok(rec) => {
                            if !rec.status.is_readable() {
                                if let Some(c) = &cache {
                                    c.set_negative_if_fresh(read_epoch, &lookup, neg_ttl);
                                }
                                return Err(Kind::ObjectNotFound.into());
                            }
                            (rec.key.clone(), rec.provider.clone(), Some(rec.to_object()))
                        }
                        Err(e) if is_not_found(&e) && !looks_like_uuid(&lookup) => {
                            (lookup.clone(), String::new(), None)
                        }
                        Err(e) => {
                            if is_not_found(&e)
                                && let Some(c) = &cache
                            {
                                c.set_negative_if_fresh(read_epoch, &lookup, neg_ttl);
                            }
                            return Err(e);
                        }
                    }
                } else {
                    (lookup.clone(), String::new(), None)
                };

                let driver = router.select(&RouteContext {
                    op: Operation::Head,
                    key: key.clone(),
                    namespace: reg_obj
                        .as_ref()
                        .map(|r| r.namespace.clone())
                        .unwrap_or_default(),
                    forced_provider: provider,
                })?;
                let drv_name = driver.name().to_owned();
                let mut obj = match driver.head(&key).await {
                    Ok(o) => {
                        router.report_success(&drv_name);
                        o
                    }
                    Err(e) => {
                        router.report_failure(&drv_name, &e);
                        if is_not_found(&e)
                            && let Some(c) = &cache
                        {
                            c.set_negative_if_fresh(read_epoch, &lookup, neg_ttl);
                            if key != lookup {
                                c.set_negative_if_fresh(read_epoch, &key, neg_ttl);
                            }
                        }
                        return Err(e);
                    }
                };

                if let Some(ro) = reg_obj {
                    obj.id = ro.id;
                    obj.namespace = ro.namespace;
                    obj.owner_id = ro.owner_id;
                    obj.original_filename = ro.original_filename;
                    obj.visibility = ro.visibility;
                    obj.status = ro.status;
                    obj.retention_until = ro.retention_until;
                    obj.expires_at = ro.expires_at;
                    obj.legal_hold = ro.legal_hold;
                    obj.deleted_at = ro.deleted_at;
                    if obj.checksum_sha256.is_empty() {
                        obj.checksum_sha256 = ro.checksum_sha256;
                    }
                    // Registry metadata is authoritative (Go `blobkit.go:523,584`).
                    obj.metadata = ro.metadata;
                }

                if let Some(c) = &cache {
                    c.set_if_fresh(read_epoch, &lookup, &obj, cache_ttl);
                    if !obj.id.is_empty() && obj.id != lookup {
                        c.set_if_fresh(read_epoch, &obj.id, &obj, cache_ttl);
                    }
                    if !obj.key.is_empty() && obj.key != lookup {
                        c.set_if_fresh(read_epoch, &obj.key, &obj, cache_ttl);
                    }
                }
                Ok(obj)
            })
            .await;

        self.observer.on_operation_end(
            Operation::Head,
            id_or_key,
            started.elapsed(),
            res.as_ref().err(),
        );
        res
    }

    /// Streams an object payload by logical `ObjectID` or physical storage key.
    pub async fn get(&self, id_or_key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let started = Instant::now();
        self.observer.on_operation_start(Operation::Get, id_or_key);

        let target = match self.resolve_target(id_or_key).await {
            Ok(t) => t,
            Err(e) => {
                self.observer
                    .on_operation_end(Operation::Get, id_or_key, started.elapsed(), Some(&e));
                return Err(e);
            }
        };

        let driver = match self.router.select(&RouteContext {
            op: Operation::Get,
            key: target.key.clone(),
            namespace: target
                .record
                .as_ref()
                .map(|r| r.namespace.clone())
                .unwrap_or_default(),
            forced_provider: target.provider.clone(),
        }) {
            Ok(d) => d,
            Err(e) => {
                self.observer
                    .on_operation_end(Operation::Get, id_or_key, started.elapsed(), Some(&e));
                return Err(e);
            }
        };

        let drv_name = driver.name().to_owned();
        let res = match driver.get(&target.key, opts).await {
            Ok(mut reader) => {
                self.router.report_success(&drv_name);
                if let Some(rec) = target.record {
                    reader.object.id = rec.object_id;
                    reader.object.namespace = rec.namespace;
                    reader.object.owner_id = rec.owner_id;
                    reader.object.original_filename = rec.original_filename;
                    reader.object.visibility = rec.visibility;
                    reader.object.status = rec.status;
                    reader.object.retention_until = rec.retention_until;
                    reader.object.expires_at = rec.expires_at;
                    reader.object.legal_hold = rec.legal_hold;
                }
                Ok(reader)
            }
            Err(e) => {
                self.router.report_failure(&drv_name, &e);
                Err(e)
            }
        };

        self.observer.on_operation_end(
            Operation::Get,
            id_or_key,
            started.elapsed(),
            res.as_ref().err(),
        );
        res
    }

    /// Reads an object payload into memory.
    pub async fn get_bytes(&self, id_or_key: &str, opts: &GetOptions) -> Result<(Vec<u8>, Object)> {
        let reader = self.get(id_or_key, opts).await?;
        let obj = reader.object.clone();
        let bytes = reader.bytes().await?;
        self.observer
            .on_bytes_transferred(Operation::Get, bytes.len() as u64);
        Ok((bytes, obj))
    }

    /// Reads an object payload into memory up to `max_bytes`.
    pub async fn get_bytes_bounded(
        &self,
        id_or_key: &str,
        opts: &GetOptions,
        max_bytes: usize,
    ) -> Result<(Vec<u8>, Object)> {
        let reader = self.get(id_or_key, opts).await?;
        let obj = reader.object.clone();
        let bytes = reader.bytes_bounded(max_bytes).await?;
        self.observer
            .on_bytes_transferred(Operation::Get, bytes.len() as u64);
        Ok((bytes, obj))
    }

    /// Lists objects directly from the selected storage driver.
    pub async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        let driver = self.router.select(&RouteContext {
            op: Operation::List,
            key: opts.prefix.clone(),
            namespace: opts.prefix.clone(),
            forced_provider: String::new(),
        })?;
        let drv_name = driver.name().to_owned();
        match driver.list(opts).await {
            Ok(res) => {
                self.router.report_success(&drv_name);
                Ok(res)
            }
            Err(e) => {
                self.router.report_failure(&drv_name, &e);
                Err(e)
            }
        }
    }

    /// Queries metadata records from the attached [`MetadataStore`].
    pub async fn find(&self, filter: &Filter) -> Result<Vec<Record>> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(
                Kind::UnsupportedOperation,
                "registry is required for metadata queries",
            )
        })?;
        reg.find(filter).await
    }

    /// Returns `true` if the target (ObjectID or key) exists and is accessible.
    pub async fn exists(&self, id_or_key: &str) -> Result<bool> {
        match self.head(id_or_key).await {
            Ok(_) => Ok(true),
            Err(e) if is_not_found(&e) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Returns a stateless [`Bucket`] bound to a specific named provider from the client's router.
    pub fn bucket(&self, provider_name: &str) -> Result<Bucket> {
        let driver = self.router.select(&RouteContext {
            op: Operation::Put,
            key: String::new(),
            namespace: String::new(),
            forced_provider: provider_name.to_owned(),
        })?;
        Ok(Bucket::new(driver))
    }

    /// Opens a random-access [`RangeSeeker`] over an object identified by logical ID or storage key.
    pub async fn open_seeker(&self, id_or_key: &str) -> Result<RangeSeeker> {
        let target = self.resolve_target(id_or_key).await?;
        let driver = self.router.select(&RouteContext {
            op: Operation::Get,
            key: target.key.clone(),
            namespace: String::new(),
            forced_provider: target.provider,
        })?;
        RangeSeeker::open(driver, &target.key).await
    }

    /// Queries expired committed unlocked objects across all providers.
    pub async fn find_expired(&self, before: DateTime<Utc>, limit: usize) -> Result<Vec<Record>> {
        self.find_expired_for_providers(before, &[], limit).await
    }

    /// Queries expired committed unlocked objects scoped to `providers`.
    pub async fn find_expired_for_providers(
        &self,
        before: DateTime<Utc>,
        providers: &[String],
        limit: usize,
    ) -> Result<Vec<Record>> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(
                Kind::UnsupportedOperation,
                "registry is required for lifecycle queries",
            )
        })?;
        reg.find_expired_by_providers(before, providers, limit)
            .await
    }

    /// Queries soft-deleted objects older than `cutoff` across all providers.
    pub async fn find_soft_deleted(
        &self,
        cutoff: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<Record>> {
        self.find_soft_deleted_for_providers(cutoff, &[], limit)
            .await
    }

    /// Queries soft-deleted objects older than `cutoff`, optionally scoped to `providers`.
    pub async fn find_soft_deleted_for_providers(
        &self,
        cutoff: DateTime<Utc>,
        providers: &[String],
        limit: usize,
    ) -> Result<Vec<Record>> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(
                Kind::UnsupportedOperation,
                "registry is required for lifecycle queries",
            )
        })?;
        reg.find(&Filter {
            status: Some(LifecycleState::Deleted),
            providers: providers.to_vec(),
            deleted_before: Some(cutoff),
            exclude_locked: true,
            limit,
            ..Filter::default()
        })
        .await
    }

    /// Queries stale `Aborted` objects older than `cutoff`, optionally scoped to `providers`
    /// (plus empty-provider records when `include_empty_provider` is `true`, matching Go
    /// `FindStaleAbortedObjectsForProviders`).
    pub async fn find_stale_aborted_for_providers(
        &self,
        cutoff: DateTime<Utc>,
        providers: &[String],
        include_empty_provider: bool,
        limit: usize,
    ) -> Result<Vec<Record>> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(
                Kind::UnsupportedOperation,
                "registry is required for lifecycle queries",
            )
        })?;
        let mut query_providers = Vec::new();
        if !providers.is_empty() {
            query_providers.extend(providers.iter().cloned());
            if include_empty_provider && !query_providers.iter().any(String::is_empty) {
                query_providers.push(String::new());
            }
        }
        reg.find(&Filter {
            status: Some(LifecycleState::Aborted),
            providers: query_providers,
            updated_before: Some(cutoff),
            exclude_locked: true,
            limit,
            ..Filter::default()
        })
        .await
    }

    /// Queries stale `Pending` upload records older than `cutoff`, optionally scoped to
    /// `providers` (plus empty-provider records when `include_empty_provider` is `true`).
    pub async fn find_stale_pending_for_providers(
        &self,
        cutoff: DateTime<Utc>,
        providers: &[String],
        include_empty_provider: bool,
        limit: usize,
    ) -> Result<Vec<Record>> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(
                Kind::UnsupportedOperation,
                "registry is required for lifecycle queries",
            )
        })?;
        let mut query_providers = Vec::new();
        if !providers.is_empty() {
            query_providers.extend(providers.iter().cloned());
            if include_empty_provider && !query_providers.iter().any(String::is_empty) {
                query_providers.push(String::new());
            }
        }
        reg.find(&Filter {
            status: Some(LifecycleState::Pending),
            providers: query_providers,
            updated_before: Some(cutoff),
            exclude_locked: true,
            limit,
            ..Filter::default()
        })
        .await
    }
    /// Queries expired active multipart upload sessions from the registry.
    pub async fn find_stale_sessions(
        &self,
        before: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<UploadSession>> {
        if let Some(reg) = &self.registry {
            return reg.find_stale_sessions(before, limit).await;
        }
        self.find_stale_sessions_for_providers(before, &[], true, limit).await
    }
    /// Provider-scoped stale active-session query, avoiding cross-service starvation.
    pub async fn find_stale_sessions_for_providers(
        &self,
        before: DateTime<Utc>,
        providers: &[String],
        include_empty_provider: bool,
        limit: usize,
    ) -> Result<Vec<UploadSession>> {
        if let Some(reg) = &self.registry {
            return reg
                .find_stale_sessions_for_providers(before, providers, include_empty_provider, limit)
                .await;
        }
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
        out.truncate(limit.max(1));
        Ok(out)
    }
    /// Queries committed/aborted session tombstones past their expiry for pruning.
    pub async fn find_stale_terminal_sessions(
        &self,
        before: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<UploadSession>> {
        if let Some(reg) = &self.registry {
            return reg.find_stale_terminal_sessions(before, limit).await;
        }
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
        out.truncate(limit.max(1));
        Ok(out)
    }
    /// Deletes a persisted upload session (registry row or in-memory local session).
    pub async fn delete_upload_session(&self, session_id: &str) -> Result<()> {
        if let Some(reg) = &self.registry {
            return reg.delete_session(session_id).await;
        }
        self.sessions
            .write()
            .remove(session_id)
            .map(|_| ())
            .ok_or_else(|| Error::from(Kind::SessionNotFound))
    }

    /// Resolves a public/CDN URL for an object ID or key.
    pub async fn resolve_url(&self, id_or_key: &str) -> Result<String> {
        let target = self.resolve_target(id_or_key).await?;
        if let Some(resolver) = &self.url_resolver {
            let url = resolver.resolve_url(&target.key);
            if !url.is_empty() {
                return Ok(url);
            }
        }
        let driver = self.router.select(&RouteContext {
            op: Operation::Get,
            key: target.key.clone(),
            namespace: String::new(),
            forced_provider: target.provider,
        })?;
        driver.resolve_url(&target.key)
    }

    /// Generates a presigned GET URL.
    pub async fn presign_get(
        &self,
        id_or_key: &str,
        opts: &PresignOptions,
    ) -> Result<PresignedUrl> {
        let target = self.resolve_target(id_or_key).await?;
        let driver = self.router.select(&RouteContext {
            op: Operation::PresignGet,
            key: target.key.clone(),
            namespace: String::new(),
            forced_provider: target.provider,
        })?;
        driver.presign_get(&target.key, opts).await
    }

    /// Generates a presigned PUT URL for a key directly on a provider.
    pub async fn presign_put(
        &self,
        key: &str,
        provider: &str,
        opts: &PresignOptions,
    ) -> Result<PresignedUrl> {
        let driver = self.router.select(&RouteContext {
            op: Operation::PresignPut,
            key: key.to_owned(),
            namespace: String::new(),
            forced_provider: provider.to_owned(),
        })?;
        driver.presign_put(key, opts).await
    }

    /// Two-phase direct client upload (`Client.PresignPut` in Go): validates policy, allocates a
    /// UUIDv7 `ObjectID` and validated key, persists a `Pending` registry record, and returns the
    /// presigned PUT URL alongside the pending [`Object`]. Call [`Client::commit`] after the client
    /// completes uploading directly to the storage backend.
    pub async fn presign_put_with_record(
        &self,
        opts: PutOptions,
        presign_opts: &PresignOptions,
    ) -> Result<(PresignedUrl, Object)> {
        let expected_size = ExpectedSize::from_put_options(&opts)?;
        let clean_filename = sanitize_filename(&opts.filename);
        let content_type = if !opts.content_type.is_empty() {
            opts.content_type.clone()
        } else if !presign_opts.content_type.is_empty() {
            presign_opts.content_type.clone()
        } else {
            "application/octet-stream".into()
        };

        if let Some(policy) = &self.policy {
            policy.validate(&ValidationInput {
                namespace: &opts.namespace,
                filename: &opts.filename,
                content_type: &content_type,
                expected_size,
            })?;
        }

        let object_id = if opts.id.trim().is_empty() {
            new_object_id()
        } else {
            opts.id.clone()
        };
        let vkey = if opts.key.trim().is_empty() {
            self.key_gen.generate(&KeyInput {
                id: object_id.clone(),
                namespace: opts.namespace.clone(),
                filename: clean_filename.clone(),
                ext: String::new(),
                created_at: None,
            })?
        } else {
            ValidatedKey::parse(opts.key.trim())?
        };

        let driver = self.router.select(&RouteContext {
            op: Operation::PresignPut,
            key: vkey.as_str().to_owned(),
            namespace: opts.namespace.clone(),
            forced_provider: opts.provider.clone(),
        })?;
        let provider_name = driver.name().to_owned();
        let visibility = opts.visibility.unwrap_or(self.default_visibility);
        let now = Utc::now();

        if let Some(reg) = &self.registry {
            let pending = Record {
                object_id: object_id.clone(),
                namespace: opts.namespace.clone(),
                owner_id: opts.owner_id.clone(),
                key: vkey.as_str().to_owned(),
                bucket: String::new(),
                provider: provider_name.clone(),
                mime_type: content_type.clone(),
                size: opts.size.max(0),
                checksum_sha256: String::new(),
                etag: String::new(),
                original_filename: clean_filename.clone(),
                visibility,
                status: LifecycleState::Pending,
                metadata: opts.metadata.clone(),
                retention_until: opts.retention_until,
                expires_at: opts.expires_at,
                legal_hold: opts.legal_hold,
                client_checksum: opts.client_checksum.clone(),
                created_at: now,
                updated_at: now,
                deleted_at: None,
            };
            reg.save(&pending).await?;
        }

        let url = match driver.presign_put(vkey.as_str(), presign_opts).await {
            Ok(u) => u,
            Err(e) => {
                if let Some(reg) = &self.registry {
                    let _ = reg.update_status(&object_id, LifecycleState::Aborted).await;
                }
                return Err(e);
            }
        };

        let pending_obj = Object {
            id: object_id,
            namespace: opts.namespace,
            owner_id: opts.owner_id,
            key: vkey.into_inner(),
            content_type,
            original_filename: clean_filename,
            visibility,
            status: LifecycleState::Pending,
            metadata: opts.metadata,
            retention_until: opts.retention_until,
            expires_at: opts.expires_at,
            legal_hold: opts.legal_hold,
            client_checksum: opts.client_checksum,
            created_at: Some(now),
            updated_at: Some(now),
            provider: provider_name,
            ..Object::default()
        };
        Ok((url, pending_obj))
    }

    /// Finalizes a direct upload started via [`Client::presign_put_with_record`].
    ///
    /// Verifies the object physically exists in storage via `driver.head`, enforces `Policy` size
    /// ceilings against the actual uploaded size (automatically deleting the oversized blob and
    /// marking `Aborted` if violated), and transitions the registry record to `Committed`.
    pub async fn commit(&self, object_id: &str) -> Result<Object> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(Kind::UnsupportedOperation, "registry required for commit")
        })?;
        let mut rec = reg.get_by_id(object_id).await?;
        let driver = self.router.select(&RouteContext {
            op: Operation::Head,
            key: rec.key.clone(),
            namespace: rec.namespace.clone(),
            forced_provider: rec.provider.clone(),
        })?;
        let head = driver.head(&rec.key).await?;

        // Enforce Policy max/min object size against actual uploaded bytes!
        if let Some(policy) = &self.policy {
            let actual_size = u64::try_from(head.size.max(0)).unwrap_or(0);
            if let Some(max) = policy.max_object_size
                && max > 0
                && actual_size > max
            {
                let _ = driver.delete(&rec.key).await;
                let _ = reg.update_status(object_id, LifecycleState::Aborted).await;
                self.evict_cache(&[object_id, &rec.key]);
                return Err(Kind::UploadTooLarge.into());
            }
            if let Some(min) = policy.min_object_size
                && actual_size < min
            {
                let _ = driver.delete(&rec.key).await;
                let _ = reg.update_status(object_id, LifecycleState::Aborted).await;
                self.evict_cache(&[object_id, &rec.key]);
                return Err(Error::new(
                    Kind::SizeMismatch,
                    format!("uploaded object size {actual_size} below minimum {min}"),
                ));
            }
        }

        rec.bucket = head.bucket.clone();
        rec.size = head.size;
        rec.etag = head.etag.clone();
        if !head.checksum_sha256.is_empty() {
            rec.checksum_sha256 = head.checksum_sha256.clone();
        }
        if !head.content_type.is_empty() {
            rec.mime_type = head.content_type.clone();
        }
        rec.status = LifecycleState::Committed;
        rec.updated_at = Utc::now();
        let saved = reg.save(&rec).await?;
        self.evict_cache(&[&saved.object_id, &saved.key]);
        Ok(saved.to_object())
    }

    /// Replaces user-defined metadata in the registry (resolves by ObjectID or storage key) and evicts cache.
    pub async fn update_metadata(
        &self,
        id_or_key: &str,
        metadata: BTreeMap<String, String>,
    ) -> Result<()> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(Kind::UnsupportedOperation, "registry required for update_metadata")
        })?;
        let target = self.resolve_target(id_or_key).await?;
        reg.update_metadata(&target.object_id, metadata).await?;
        self.evict_cache(&[&target.object_id, &target.key, id_or_key]);
        Ok(())
    }

    /// Updates user-defined metadata for multiple objects (IDs or keys) in a batch, evicting cache for each.
    pub async fn batch_update_metadata(
        &self,
        updates: &BTreeMap<String, BTreeMap<String, String>>,
    ) -> Result<()> {
        if self.registry.is_none() {
            return Err(Error::new(
                Kind::UnsupportedOperation,
                "registry required for batch_update_metadata",
            ));
        }
        for (id_or_key, meta) in updates {
            self.update_metadata(id_or_key, meta.clone()).await?;
        }
        Ok(())
    }

    /// Updates the presentation filename for an object (by ObjectID or storage key) without moving bytes.
    pub async fn rename(&self, id_or_key: &str, new_filename: &str) -> Result<()> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(Kind::UnsupportedOperation, "registry required for rename")
        })?;
        if new_filename.trim().is_empty() {
            return Err(Kind::InvalidFilename.into());
        }
        let clean = sanitize_filename(new_filename);
        if clean.is_empty() {
            return Err(Kind::InvalidFilename.into());
        }
        let target = self.resolve_target(id_or_key).await?;
        reg.update_filename(&target.object_id, &clean).await?;
        self.evict_cache(&[&target.object_id, &target.key, id_or_key]);
        Ok(())
    }

    /// Alias for [`Client::rename`].
    pub async fn update_filename(&self, id_or_key: &str, new_filename: &str) -> Result<()> {
        self.rename(id_or_key, new_filename).await
    }

    /// Sets or clears a legal hold lock on a registry record.
    pub async fn set_legal_hold(&self, object_id: &str, legal_hold: bool) -> Result<()> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(Kind::UnsupportedOperation, "registry required for legal_hold")
        })?;
        let mut rec = reg.get_by_id(object_id).await?;
        rec.legal_hold = legal_hold;
        reg.save(&rec).await?;
        self.evict_cache(&[object_id, &rec.key]);
        Ok(())
    }

    /// Sets or extends the retention lock timestamp on a registry record.
    pub async fn set_retention(
        &self,
        object_id: &str,
        retention_until: Option<DateTime<Utc>>,
    ) -> Result<()> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(Kind::UnsupportedOperation, "registry required for retention")
        })?;
        let mut rec = reg.get_by_id(object_id).await?;
        rec.retention_until = retention_until;
        reg.save(&rec).await?;
        self.evict_cache(&[object_id, &rec.key]);
        Ok(())
    }
}
