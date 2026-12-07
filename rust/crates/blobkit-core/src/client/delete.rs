//! Governance-checked delete, soft-delete, restore, version-aware permanent purge,
//! partial-failure batch delete, and copy/move operations.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use chrono::Utc;

use crate::client::Client;
use crate::client::get::normalize_target;
pub use crate::driver::BatchDeleteOutcome;
use crate::driver::Driver;
use crate::error::{Error, Kind, Result, is_not_found};
use crate::key::ValidatedKey;
use crate::keygen::{KeyInput, new_object_id, normalize_extension};
use crate::object::{Capability, GetOptions, LifecycleState, Object, PutOptions};
use crate::observer::Operation;
use crate::registry::{Filter, Record};
use crate::router::RouteContext;

async fn permanent_delete_driver_key(driver: &Arc<dyn Driver>, key: &str) -> Result<()> {
    if let Some(pd) = driver.permanent_deleter() {
        pd.permanent_delete(key).await
    } else {
        driver.delete(key).await
    }
}

async fn permanent_delete_driver_batch(
    driver: &Arc<dyn Driver>,
    keys: &[String],
) -> BatchDeleteOutcome {
    if let Some(pd) = driver.permanent_deleter() {
        pd.permanent_delete_batch(keys).await
    } else {
        driver.delete_batch(keys).await
    }
}

fn check_lock(rec: &Record) -> Result<()> {
    if rec.is_locked(Utc::now()) {
        return Err(Kind::ObjectLocked.into());
    }
    Ok(())
}

impl Client {
    /// Finds a record by ID or key across all states including `Deleted` and `Aborted`.
    async fn find_record_including_deleted(
        &self,
        reg: &Arc<dyn crate::registry::MetadataStore>,
        raw: &str,
    ) -> Result<Option<Record>> {
        let target = normalize_target(raw);
        if target.is_empty() {
            return Err(Kind::InvalidKey.into());
        }
        let by_id = reg.get_by_ids_including_deleted(&[target.to_owned()]).await?;
        if let Some(rec) = by_id.into_iter().next() {
            return Ok(Some(rec));
        }
        match reg.get_by_key(target).await {
            Ok(rec) => return Ok(Some(rec)),
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e),
        }
        for st in [LifecycleState::Deleted, LifecycleState::Aborted] {
            let rows = reg
                .find(&Filter {
                    key: target.to_owned(),
                    status: Some(st),
                    limit: 1,
                    ..Filter::default()
                })
                .await?;
            if let Some(rec) = rows.into_iter().next() {
                return Ok(Some(rec));
            }
        }
        Ok(None)
    }

    /// Soft-deletes an object in the registry (by ID or key) without removing physical bytes yet.
    pub async fn soft_delete(&self, id_or_key: &str) -> Result<()> {
        let started = Instant::now();
        self.observer
            .on_operation_start(Operation::SoftDelete, id_or_key);
        let res = async {
            let reg = self.registry.as_ref().ok_or_else(|| {
                Error::new(Kind::UnsupportedOperation, "registry required for soft_delete")
            })?;
            let target = normalize_target(id_or_key);
            let rec = match reg.get_by_id(target).await {
                Ok(r) => r,
                Err(e) if is_not_found(&e) => reg.get_by_key(target).await?,
                Err(e) => return Err(e),
            };
            check_lock(&rec)?;
            reg.update_status(&rec.object_id, LifecycleState::Deleted)
                .await?;
            self.evict_cache(&[&rec.object_id, &rec.key, target]);
            Ok(())
        }
        .await;
        self.observer.on_operation_end(
            Operation::SoftDelete,
            id_or_key,
            started.elapsed(),
            res.as_ref().err(),
        );
        res
    }

    /// Restores a previously soft-deleted object (by ID or key) back to [`LifecycleState::Committed`],
    /// verifying physical existence via `driver.head` so ghost records cannot be resurrected.
    pub async fn restore(&self, id_or_key: &str) -> Result<()> {
        let started = Instant::now();
        self.observer
            .on_operation_start(Operation::Restore, id_or_key);
        let res = async {
            let reg = self.registry.as_ref().ok_or_else(|| {
                Error::new(Kind::UnsupportedOperation, "registry required for restore")
            })?;
            let target = normalize_target(id_or_key);
            let rec = self
                .find_record_including_deleted(reg, target)
                .await?
                .ok_or_else(|| Error::from(Kind::ObjectNotFound))?;
            if rec.status == LifecycleState::Committed {
                return Ok(());
            }
            if rec.status != LifecycleState::Deleted {
                return Err(Error::new(
                    Kind::PreconditionFailed,
                    "object is not soft-deleted",
                ));
            }
            // Verify physical blob still exists before restoring (Go `blobkit.go:1611-1620`).
            let driver = self.router.select(&RouteContext {
                op: Operation::Head,
                key: rec.key.clone(),
                namespace: rec.namespace.clone(),
                forced_provider: rec.provider.clone(),
            })?;
            driver.head(&rec.key).await?;
            reg.update_status(&rec.object_id, LifecycleState::Committed)
                .await?;
            self.evict_cache(&[&rec.object_id, &rec.key, target]);
            Ok(())
        }
        .await;
        self.observer.on_operation_end(
            Operation::Restore,
            id_or_key,
            started.elapsed(),
            res.as_ref().err(),
        );
        res
    }

    /// Deletes an object physically from its storage driver and marks its registry record deleted.
    pub async fn delete(&self, id_or_key: &str) -> Result<()> {
        let started = Instant::now();
        self.observer.on_operation_start(Operation::Delete, id_or_key);

        let res = self.delete_inner(id_or_key).await;
        self.observer.on_operation_end(
            Operation::Delete,
            id_or_key,
            started.elapsed(),
            res.as_ref().err(),
        );
        res
    }

    async fn delete_inner(&self, id_or_key: &str) -> Result<()> {
        let target = self.resolve_target(id_or_key).await?;
        if let Some(rec) = &target.record {
            check_lock(rec)?;
        }

        let driver = self.router.select(&RouteContext {
            op: Operation::Delete,
            key: target.key.clone(),
            namespace: target
                .record
                .as_ref()
                .map(|r| r.namespace.clone())
                .unwrap_or_default(),
            forced_provider: target.provider.clone(),
        })?;
        let drv_name = driver.name().to_owned();
        if let Err(e) = permanent_delete_driver_key(&driver, &target.key).await {
            self.router.report_failure(&drv_name, &e);
            return Err(e);
        }
        self.router.report_success(&drv_name);
        self.evict_cache(&[&target.object_id, &target.key, normalize_target(id_or_key)]);

        if let Some(reg) = &self.registry
            && !target.object_id.is_empty()
        {
            reg.update_status(&target.object_id, LifecycleState::Deleted)
                .await?;
        }
        Ok(())
    }

    /// Deletes a batch of IDs or keys with partial-failure semantics:
    /// registry records are only marked `Deleted` for keys confirmed deleted by the driver.
    pub async fn delete_batch(&self, ids_or_keys: &[String]) -> BatchDeleteOutcome {
        if ids_or_keys.is_empty() {
            return BatchDeleteOutcome {
                deleted: Vec::new(),
                error: None,
            };
        }

        // Resolve targets and group by provider
        let mut by_provider: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new(); // provider -> (key, object_id)
        let mut errors: Vec<String> = Vec::new();

        for item in ids_or_keys {
            match self.resolve_target(item).await {
                Ok(t) => {
                    if let Some(rec) = &t.record
                        && let Err(e) = check_lock(rec)
                    {
                        errors.push(format!("{item}: {e}"));
                        continue;
                    }
                    by_provider
                        .entry(t.provider)
                        .or_default()
                        .push((t.key, t.object_id));
                }
                Err(e) if is_not_found(&e) => {}
                Err(e) => errors.push(format!("{item}: {e}")),
            }
        }

        let mut all_deleted = Vec::new();
        for (provider, pairs) in by_provider {
            let keys: Vec<String> = pairs.iter().map(|(k, _)| k.clone()).collect();
            let id_by_key: HashMap<&str, &str> = pairs
                .iter()
                .map(|(k, id)| (k.as_str(), id.as_str()))
                .collect();

            let driver = match self.router.select(&RouteContext {
                op: Operation::Delete,
                key: String::new(),
                namespace: String::new(),
                forced_provider: provider.clone(),
            }) {
                Ok(d) => d,
                Err(e) => {
                    errors.push(format!("provider {provider}: {e}"));
                    continue;
                }
            };

            let drv_name = driver.name().to_owned();
            let outcome = permanent_delete_driver_batch(&driver, &keys).await;
            if let Some(e) = outcome.error {
                self.router.report_failure(&drv_name, &e);
                errors.push(e.to_string());
            } else {
                self.router.report_success(&drv_name);
            }
            let confirmed = outcome.deleted;

            for k in &confirmed {
                if let Some(&oid) = id_by_key.get(k.as_str()) {
                    self.evict_cache(&[oid, k.as_str()]);
                    if let Some(reg) = &self.registry
                        && !oid.is_empty()
                        && let Err(re) = reg.update_status(oid, LifecycleState::Deleted).await
                    {
                        errors.push(format!("registry update {oid}: {re}"));
                    }
                }
            }
            all_deleted.extend(confirmed);
        }

        let error = if errors.is_empty() {
            None
        } else {
            Some(Error::new(Kind::Other, errors.join("; ")))
        };

        BatchDeleteOutcome {
            deleted: all_deleted,
            error,
        }
    }

    /// Permanently purges an object (including versioned storage / trash via [`PermanentDeleter`])
    /// and hard-deletes its registry row while enforcing legal hold & retention locks.
    pub async fn permanent_delete(&self, id_or_key: &str) -> Result<()> {
        let started = Instant::now();
        self.observer
            .on_operation_start(Operation::PermanentDelete, id_or_key);

        let res = self.permanent_delete_inner(id_or_key).await;
        self.observer.on_operation_end(
            Operation::PermanentDelete,
            id_or_key,
            started.elapsed(),
            res.as_ref().err(),
        );
        res
    }

    async fn permanent_delete_inner(&self, id_or_key: &str) -> Result<()> {
        let target = normalize_target(id_or_key);
        if target.is_empty() {
            return Err(Kind::InvalidKey.into());
        }
        if let Some(reg) = &self.registry {
            let Some(rec) = self.find_record_including_deleted(reg, target).await? else {
                return Ok(());
            };
            check_lock(&rec)?;
            let driver = self.router.select(&RouteContext {
                op: Operation::PermanentDelete,
                key: rec.key.clone(),
                namespace: rec.namespace.clone(),
                forced_provider: rec.provider.clone(),
            })?;
            let drv_name = driver.name().to_owned();
            if let Err(e) = permanent_delete_driver_key(&driver, &rec.key).await {
                self.router.report_failure(&drv_name, &e);
                return Err(e);
            }
            self.router.report_success(&drv_name);
            self.evict_cache(&[&rec.object_id, &rec.key, target]);
            if let Err(e) = reg.hard_delete(&rec.object_id).await
                && !is_not_found(&e)
            {
                return Err(e);
            }
            return Ok(());
        }

        let driver = self.router.select(&RouteContext {
            op: Operation::PermanentDelete,
            key: target.to_owned(),
            namespace: String::new(),
            forced_provider: String::new(),
        })?;
        let drv_name = driver.name().to_owned();
        if let Err(e) = permanent_delete_driver_key(&driver, target).await {
            self.router.report_failure(&drv_name, &e);
            return Err(e);
        }
        self.router.report_success(&drv_name);
        self.evict_cache(&[target]);
        Ok(())
    }

    /// Version-aware permanent batch purge with guarded conditional hard-delete in the registry
    /// (matching Go commit `920d066` & `c54381c`).
    pub async fn permanent_delete_batch(&self, object_ids: &[String]) -> BatchDeleteOutcome {
        let started = Instant::now();
        self.observer
            .on_operation_start(Operation::PermanentDelete, "batch");
        let out = self.permanent_delete_batch_inner(object_ids).await;
        self.observer.on_operation_end(
            Operation::PermanentDelete,
            "batch",
            started.elapsed(),
            out.error.as_ref(),
        );
        out
    }

    async fn permanent_delete_batch_inner(&self, object_ids: &[String]) -> BatchDeleteOutcome {
        if object_ids.is_empty() {
            return BatchDeleteOutcome {
                deleted: Vec::new(),
                error: None,
            };
        }

        let normalized: Vec<String> = object_ids
            .iter()
            .map(|s| normalize_target(s).to_owned())
            .filter(|s| !s.is_empty())
            .collect();

        let Some(reg) = &self.registry else {
            // Without a registry, treat inputs as raw keys on the default driver.
            let driver = match self.router.select(&RouteContext::new(Operation::PermanentDelete)) {
                Ok(d) => d,
                Err(e) => {
                    return BatchDeleteOutcome {
                        deleted: Vec::new(),
                        error: Some(e),
                    };
                }
            };
            let drv_name = driver.name().to_owned();
            let outcome = permanent_delete_driver_batch(&driver, &normalized).await;
            if let Some(ref e) = outcome.error {
                self.router.report_failure(&drv_name, e);
            } else {
                self.router.report_success(&drv_name);
            }
            for k in &outcome.deleted {
                self.evict_cache(&[k.as_str()]);
            }
            return outcome;
        };

        let mut records = match reg.get_by_ids_including_deleted(&normalized).await {
            Ok(r) => r,
            Err(e) => {
                return BatchDeleteOutcome {
                    deleted: Vec::new(),
                    error: Some(e),
                };
            }
        };
        let found_ids: HashSet<String> = records.iter().map(|r| r.object_id.clone()).collect();
        let mut errors = Vec::new();
        // Resolve any targets passed as keys (including soft-deleted/aborted) rather than object_ids.
        for item in &normalized {
            if found_ids.contains(item) {
                continue;
            }
            match self.find_record_including_deleted(reg, item).await {
                Ok(Some(rec)) => {
                    if !records.iter().any(|r| r.object_id == rec.object_id) {
                        records.push(rec);
                    }
                }
                Ok(None) => {}
                Err(e) => errors.push(format!("{item}: {e}")),
            }
        }

        let now = Utc::now();
        let mut by_driver: BTreeMap<String, (std::sync::Arc<dyn crate::driver::Driver>, Vec<Record>)> =
            BTreeMap::new();
        for rec in records {
            // Never purge in-flight Pending records (Go `blobkit.go:1819`).
            if rec.status == LifecycleState::Pending {
                errors.push(format!(
                    "{}: cannot permanently delete pending upload",
                    rec.object_id
                ));
                continue;
            }
            if rec.is_locked(now) {
                errors.push(format!("{}: {}", rec.object_id, Kind::ObjectLocked));
                continue;
            }
            let driver = match self.router.select(&RouteContext {
                op: Operation::PermanentDelete,
                key: rec.key.clone(),
                namespace: rec.namespace.clone(),
                forced_provider: rec.provider.clone(),
            }) {
                Ok(d) => d,
                Err(e) => {
                    errors.push(format!("provider {}: {e}", rec.provider));
                    continue;
                }
            };
            let drv_name = driver.name().to_owned();
            by_driver
                .entry(drv_name)
                .or_insert_with(|| (driver, Vec::new()))
                .1
                .push(rec);
        }

        let mut purged_ids = Vec::new();
        let mut only_not_committed_ids = Vec::new();
        let mut committed_ids = Vec::new();

        for (provider, (driver, recs)) in by_driver {
            let keys: Vec<String> = recs.iter().map(|r| r.key.clone()).collect();
            let outcome = permanent_delete_driver_batch(&driver, &keys).await;
            if let Some(e) = outcome.error {
                self.router.report_failure(&provider, &e);
                errors.push(format!("provider {provider}: {e}"));
            } else {
                self.router.report_success(&provider);
            }
            let deleted_keys: HashSet<String> = outcome.deleted.into_iter().collect();
            for rec in recs {
                if deleted_keys.contains(&rec.key) {
                    self.evict_cache(&[&rec.object_id, &rec.key]);
                    if rec.status == LifecycleState::Committed {
                        committed_ids.push(rec.object_id.clone());
                    } else {
                        only_not_committed_ids.push(rec.object_id.clone());
                    }
                    purged_ids.push(rec.object_id);
                }
            }
        }

        if (!only_not_committed_ids.is_empty() || !committed_ids.is_empty())
            && let Err(e) = reg
                .hard_delete_batch_conditionally(&only_not_committed_ids, &committed_ids)
                .await
        {
            errors.push(format!("registry conditional purge: {e}"));
        }

        BatchDeleteOutcome {
            deleted: purged_ids,
            error: if errors.is_empty() {
                None
            } else {
                Some(Error::new(Kind::Other, errors.join("; ")))
            },
        }
    }

    /// Copies an object to a new key (and new logical `ObjectID` if registry is enabled).
    ///
    /// Uses native server-side `driver.copy` when source and destination resolve to the same
    /// driver supporting [`Capability::COPY`], and falls back to streaming `get` -> `put` across
    /// different drivers or drivers without native copy (matching Go `blobkit.go:874-1099`).
    pub async fn copy(&self, src_id_or_key: &str, mut dst_opts: PutOptions) -> Result<Object> {
        let src = self.resolve_target(src_id_or_key).await?;
        let now = Utc::now();

        // Inherit source metadata/governance/filename/visibility unless explicitly overridden.
        if let Some(src_rec) = &src.record {
            if dst_opts.filename.is_empty() {
                dst_opts.filename.clone_from(&src_rec.original_filename);
            }
            if dst_opts.visibility.is_none() {
                dst_opts.visibility = Some(src_rec.visibility);
            }
            if dst_opts.metadata.is_empty() {
                dst_opts.metadata = src_rec.metadata.clone();
            }
            if dst_opts.retention_until.is_none() {
                dst_opts.retention_until = src_rec.retention_until;
            }
            if dst_opts.expires_at.is_none() {
                dst_opts.expires_at = src_rec.expires_at;
            }
            if !dst_opts.legal_hold {
                dst_opts.legal_hold = src_rec.legal_hold;
            }
            if dst_opts.content_type.is_empty() {
                dst_opts.content_type.clone_from(&src_rec.mime_type);
            }
        }

        let explicit_id = !dst_opts.id.trim().is_empty();
        let mut new_id = if explicit_id {
            dst_opts.id.trim().to_owned()
        } else {
            new_object_id()
        };
        let dst_key = if dst_opts.key.trim().is_empty() {
            self.key_gen.generate(&KeyInput {
                id: new_id.clone(),
                namespace: dst_opts.namespace.clone(),
                filename: dst_opts.filename.clone(),
                ext: normalize_extension(&dst_opts.filename, ""),
                created_at: None,
            })?
        } else {
            ValidatedKey::parse(dst_opts.key.trim())?
        };
        dst_opts.key = dst_key.as_str().to_owned();

        let src_driver = self.router.select(&RouteContext {
            op: Operation::Get,
            key: src.key.clone(),
            namespace: src
                .record
                .as_ref()
                .map(|r| r.namespace.clone())
                .unwrap_or_default(),
            forced_provider: src.provider.clone(),
        })?;
        let dst_driver = self.router.select(&RouteContext {
            op: Operation::Copy,
            key: dst_key.as_str().to_owned(),
            namespace: dst_opts.namespace.clone(),
            forced_provider: if dst_opts.provider.is_empty() {
                src.provider.clone()
            } else {
                dst_opts.provider.clone()
            },
        })?;

        // Cross-driver or no native COPY: stream `get` -> `put` (Go `blobkit.go:1063-1098`).
        if src_driver.name() != dst_driver.name()
            || !dst_driver.capabilities().has(Capability::COPY)
        {
            let reader = self.get(src_id_or_key, &GetOptions::default()).await?;
            if dst_opts.content_type.is_empty() {
                dst_opts.content_type = reader.object.content_type;
            }
            if reader.object.size > 0 {
                dst_opts.size = reader.object.size;
                dst_opts.explicit_size = true;
            }
            if dst_opts.provider.is_empty() {
                dst_opts.provider = dst_driver.name().to_owned();
            }
            return self.put(reader.body, dst_opts).await;
        }

        // Check destination overwrite locks & key-ownership collisions (Go `blobkit.go:919-934`).
        let mut dst_preexisted = false;
        if let Some(reg) = &self.registry {
            match reg.get_by_key(dst_key.as_str()).await {
                Ok(existing) => {
                    if existing.is_locked(now) {
                        return Err(Kind::ObjectLocked.into());
                    }
                    if explicit_id && existing.object_id != new_id {
                        return Err(Error::wrap(
                            "copy_collision",
                            dst_key.as_str(),
                            &existing.provider,
                            Error::new(
                                Kind::Other,
                                format!("key already owned by object {}", existing.object_id),
                            ),
                        ));
                    }
                    if !explicit_id {
                        new_id = existing.object_id;
                    }
                    dst_preexisted = true;
                }
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Err(e),
            }
        }

        dst_driver.copy(&src.key, dst_key.as_str()).await?;
        let mut head = match dst_driver.head(dst_key.as_str()).await {
            Ok(h) => h,
            Err(e) => {
                if !dst_preexisted {
                    let _ = permanent_delete_driver_key(&dst_driver, dst_key.as_str()).await;
                }
                self.evict_cache(&[&new_id, dst_key.as_str()]);
                return Err(e);
            }
        };
        head.id = new_id;
        head.namespace = dst_opts.namespace;
        head.owner_id = dst_opts.owner_id;
        head.original_filename = dst_opts.filename;
        head.visibility = dst_opts.visibility.unwrap_or(self.default_visibility);
        head.status = LifecycleState::Committed;
        head.metadata = dst_opts.metadata;
        head.retention_until = dst_opts.retention_until;
        head.expires_at = dst_opts.expires_at;
        head.legal_hold = dst_opts.legal_hold;
        head.client_checksum = dst_opts.client_checksum;

        if let Some(reg) = &self.registry {
            let rec = Record {
                object_id: head.id.clone(),
                namespace: head.namespace.clone(),
                owner_id: head.owner_id.clone(),
                key: head.key.clone(),
                bucket: head.bucket.clone(),
                provider: head.provider.clone(),
                mime_type: head.content_type.clone(),
                size: head.size,
                checksum_sha256: head.checksum_sha256.clone(),
                etag: head.etag.clone(),
                original_filename: head.original_filename.clone(),
                visibility: head.visibility,
                status: LifecycleState::Committed,
                metadata: head.metadata.clone(),
                retention_until: head.retention_until,
                expires_at: head.expires_at,
                legal_hold: head.legal_hold,
                client_checksum: head.client_checksum.clone(),
                created_at: now,
                updated_at: now,
                deleted_at: None,
            };
            if let Err(e) = reg.save(&rec).await {
                if !dst_preexisted {
                    let _ = permanent_delete_driver_key(&dst_driver, dst_key.as_str()).await;
                }
                self.evict_cache(&[&head.id, &head.key]);
                return Err(e);
            }
        }
        self.evict_cache(&[&head.id, &head.key]);
        Ok(head)
    }

    /// Moves an object by copying to the destination and deleting the source.
    ///
    /// Short-circuits self-moves (same key and provider) to avoid deleting the object, and checks
    /// source legal-hold / retention locks before copying (matching Go `blobkit.go:1103-1134`).
    pub async fn move_object(&self, src_id_or_key: &str, dst_opts: PutOptions) -> Result<Object> {
        let src = self.resolve_target(src_id_or_key).await?;
        if let Some(rec) = &src.record {
            check_lock(rec)?;
        }
        if !dst_opts.key.trim().is_empty()
            && let Ok(dst_vkey) = ValidatedKey::parse(dst_opts.key.trim())
        {
            let same_key = dst_vkey.as_str() == src.key;
            let same_provider = dst_opts.provider.is_empty()
                || src.provider.is_empty()
                || dst_opts.provider == src.provider;
            if same_key && same_provider {
                return self.head(src_id_or_key).await;
            }
        }
        let copied = self.copy(src_id_or_key, dst_opts).await?;
        self.delete(src_id_or_key).await?;
        Ok(copied)
    }
}
