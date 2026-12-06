//! Read, singleflight epoch-fenced `head`, target resolution, listing, presigning, and metadata updates.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use chrono::{DateTime, Utc};

use crate::client::{Client, ResolvedTarget};
use crate::error::{Error, Kind, Result, is_not_found};
use crate::object::{
    GetOptions, LifecycleState, ListOptions, ListResult, Object, ObjectReader, PresignOptions,
    PresignedUrl,
};
use crate::observer::Operation;
use crate::policy::sanitize_filename;
use crate::registry::{Filter, Record};
use crate::router::RouteContext;

impl Client {
    /// Resolves either a logical `ObjectID` or a physical storage key into a [`ResolvedTarget`].
    ///
    /// Rejects uncommitted or soft-deleted records with [`Kind::ObjectNotFound`].
    pub(crate) async fn resolve_target(&self, id_or_key: &str) -> Result<ResolvedTarget> {
        let Some(reg) = &self.registry else {
            return Ok(ResolvedTarget {
                object_id: String::new(),
                key: id_or_key.to_owned(),
                provider: String::new(),
                record: None,
            });
        };

        let reg = Arc::clone(reg);
        let lookup = id_or_key.to_owned();
        self.resolve_sf
            .run(lookup.clone(), async move {
                let rec = match reg.get_by_id(&lookup).await {
                    Ok(r) => r,
                    Err(e) if is_not_found(&e) => reg.get_by_key(&lookup).await?,
                    Err(e) => return Err(e),
                };
                if !rec.status.is_readable() {
                    return Err(Kind::ObjectNotFound.into());
                }
                Ok(ResolvedTarget {
                    object_id: rec.object_id.clone(),
                    key: rec.key.clone(),
                    provider: rec.provider.clone(),
                    record: Some(rec),
                })
            })
            .await
    }

    /// Retrieves object metadata with epoch-fenced caching and cancellation-safe singleflight
    /// stampede protection.
    pub async fn head(&self, id_or_key: &str) -> Result<Object> {
        let started = Instant::now();
        self.observer.on_operation_start(Operation::Head, id_or_key);

        if let Some(cache) = &self.cache {
            if let Some(hit) = cache.get(id_or_key) {
                self.observer
                    .on_operation_end(Operation::Head, id_or_key, started.elapsed(), None);
                return Ok(hit);
            }
            if cache.is_negative(id_or_key) {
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
        let lookup = id_or_key.to_owned();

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
                    namespace: String::new(),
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
                    if obj.checksum_sha256.is_empty() {
                        obj.checksum_sha256 = ro.checksum_sha256;
                    }
                    if obj.metadata.is_empty() {
                        obj.metadata = ro.metadata;
                    }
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
            namespace: String::new(),
            forced_provider: String::new(),
        })?;
        driver.list(opts).await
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

    /// Generates a presigned PUT URL for a key.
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

    /// Replaces user-defined metadata in the registry and evicts cache.
    pub async fn update_metadata(
        &self,
        object_id: &str,
        metadata: BTreeMap<String, String>,
    ) -> Result<()> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(Kind::UnsupportedOperation, "registry required for update_metadata")
        })?;
        let rec = reg.get_by_id(object_id).await?;
        reg.update_metadata(object_id, metadata).await?;
        self.evict_cache(&[object_id, &rec.key]);
        Ok(())
    }

    /// Updates presentation filename in the registry without moving physical bytes.
    pub async fn update_filename(&self, object_id: &str, new_filename: &str) -> Result<()> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(Kind::UnsupportedOperation, "registry required for update_filename")
        })?;
        let clean = sanitize_filename(new_filename);
        if clean.is_empty() {
            return Err(Kind::InvalidFilename.into());
        }
        let rec = reg.get_by_id(object_id).await?;
        reg.update_filename(object_id, &clean).await?;
        self.evict_cache(&[object_id, &rec.key]);
        Ok(())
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
