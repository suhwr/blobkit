//! Governance-checked delete, soft-delete, restore, version-aware permanent purge,
//! partial-failure batch delete, and copy/move operations.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use chrono::Utc;

use crate::client::Client;
use crate::driver::Driver;
use crate::error::{Error, Kind, Result, is_not_found};
use crate::key::ValidatedKey;
use crate::keygen::{KeyInput, new_object_id};
use crate::object::{LifecycleState, Object, PutOptions};
use crate::observer::Operation;
use crate::registry::Record;
use crate::router::RouteContext;

/// Explicit partial-failure outcome for batch deletion operations.
#[derive(Debug, Clone)]
pub struct BatchDeleteOutcome {
    pub deleted: Vec<String>,
    pub error: Option<Error>,
}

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
) -> Result<Vec<String>> {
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
    /// Soft-deletes an object in the registry without removing physical bytes yet.
    pub async fn soft_delete(&self, object_id: &str) -> Result<()> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(Kind::UnsupportedOperation, "registry required for soft_delete")
        })?;
        let rec = reg.get_by_id(object_id).await?;
        check_lock(&rec)?;
        reg.update_status(object_id, LifecycleState::Deleted).await?;
        self.evict_cache(&[object_id, &rec.key]);
        Ok(())
    }

    /// Restores a previously soft-deleted object back to [`LifecycleState::Committed`].
    pub async fn restore(&self, object_id: &str) -> Result<()> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::new(Kind::UnsupportedOperation, "registry required for restore")
        })?;
        let found = reg
            .get_by_ids_including_deleted(&[object_id.to_owned()])
            .await?;
        let rec = found.first().ok_or_else(|| Error::from(Kind::ObjectNotFound))?;
        if rec.status != LifecycleState::Deleted {
            return Err(Error::new(
                Kind::PreconditionFailed,
                "object is not soft-deleted",
            ));
        }
        reg.update_status(object_id, LifecycleState::Committed).await?;
        self.evict_cache(&[object_id, &rec.key]);
        Ok(())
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
        let target = match self.resolve_target(id_or_key).await {
            Ok(t) => t,
            Err(e) if is_not_found(&e) => return Ok(()),
            Err(e) => return Err(e),
        };
        if let Some(rec) = &target.record {
            check_lock(rec)?;
        }

        let driver = self.router.select(&RouteContext {
            op: Operation::Delete,
            key: target.key.clone(),
            namespace: String::new(),
            forced_provider: target.provider.clone(),
        })?;
        let drv_name = driver.name().to_owned();
        if let Err(e) = driver.delete(&target.key).await {
            self.router.report_failure(&drv_name, &e);
            return Err(e);
        }
        self.router.report_success(&drv_name);
        self.evict_cache(&[&target.object_id, &target.key, id_or_key]);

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

            let confirmed = match driver.delete_batch(&keys).await {
                Ok(del) => del,
                Err(e) => {
                    // Driver failed or partially failed; check which keys actually disappeared if needed.
                    errors.push(e.to_string());
                    let mut verified = Vec::new();
                    for k in &keys {
                        if let Err(he) = driver.head(k).await
                            && is_not_found(&he)
                        {
                            verified.push(k.clone());
                        }
                    }
                    verified
                }
            };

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
        if let Some(reg) = &self.registry {
            let found = reg
                .get_by_ids_including_deleted(&[id_or_key.to_owned()])
                .await?;
            let rec = match found.into_iter().next() {
                Some(r) => r,
                None => match reg.get_by_key(id_or_key).await {
                    Ok(r) => r,
                    Err(e) if is_not_found(&e) => return Ok(()),
                    Err(e) => return Err(e),
                },
            };
            check_lock(&rec)?;
            let driver = self.router.select(&RouteContext {
                op: Operation::PermanentDelete,
                key: rec.key.clone(),
                namespace: rec.namespace.clone(),
                forced_provider: rec.provider.clone(),
            })?;
            permanent_delete_driver_key(&driver, &rec.key).await?;
            self.evict_cache(&[&rec.object_id, &rec.key, id_or_key]);
            reg.hard_delete(&rec.object_id).await?;
            return Ok(());
        }

        let driver = self.router.select(&RouteContext {
            op: Operation::PermanentDelete,
            key: id_or_key.to_owned(),
            namespace: String::new(),
            forced_provider: String::new(),
        })?;
        permanent_delete_driver_key(&driver, id_or_key).await?;
        self.evict_cache(&[id_or_key]);
        Ok(())
    }

    /// Version-aware permanent batch purge with guarded conditional hard-delete in the registry
    /// (matching Go commit `920d066` & `c54381c`).
    pub async fn permanent_delete_batch(&self, object_ids: &[String]) -> BatchDeleteOutcome {
        if object_ids.is_empty() {
            return BatchDeleteOutcome {
                deleted: Vec::new(),
                error: None,
            };
        }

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
            return match permanent_delete_driver_batch(&driver, object_ids).await {
                Ok(deleted) => BatchDeleteOutcome {
                    deleted,
                    error: None,
                },
                Err(e) => BatchDeleteOutcome {
                    deleted: Vec::new(),
                    error: Some(e),
                },
            };
        };

        let records = match reg.get_by_ids_including_deleted(object_ids).await {
            Ok(r) => r,
            Err(e) => {
                return BatchDeleteOutcome {
                    deleted: Vec::new(),
                    error: Some(e),
                };
            }
        };

        let now = Utc::now();
        let mut by_provider: BTreeMap<String, Vec<Record>> = BTreeMap::new();
        let mut errors = Vec::new();
        for rec in records {
            if rec.is_locked(now) {
                errors.push(format!("{}: {}", rec.object_id, Kind::ObjectLocked));
                continue;
            }
            by_provider
                .entry(rec.provider.clone())
                .or_default()
                .push(rec);
        }

        let mut purged_ids = Vec::new();
        let mut only_not_committed_ids = Vec::new();
        let mut committed_ids = Vec::new();

        for (provider, recs) in by_provider {
            let driver = match self.router.select(&RouteContext {
                op: Operation::PermanentDelete,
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
            let keys: Vec<String> = recs.iter().map(|r| r.key.clone()).collect();
            let deleted_keys: HashSet<String> = match permanent_delete_driver_batch(&driver, &keys).await {
                Ok(d) => d.into_iter().collect(),
                Err(e) => {
                    errors.push(format!("provider {provider}: {e}"));
                    HashSet::new()
                }
            };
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
    pub async fn copy(&self, src_id_or_key: &str, mut dst_opts: PutOptions) -> Result<Object> {
        let src = self.resolve_target(src_id_or_key).await?;
        let new_id = if dst_opts.id.is_empty() {
            new_object_id()
        } else {
            dst_opts.id.clone()
        };
        let dst_key = if dst_opts.key.trim().is_empty() {
            self.key_gen.generate(&KeyInput {
                id: new_id.clone(),
                namespace: dst_opts.namespace.clone(),
                filename: dst_opts.filename.clone(),
                ext: String::new(),
                created_at: None,
            })?
        } else {
            ValidatedKey::parse(dst_opts.key.trim())?
        };
        dst_opts.key = dst_key.as_str().to_owned();

        let driver = self.router.select(&RouteContext {
            op: Operation::Copy,
            key: dst_key.as_str().to_owned(),
            namespace: dst_opts.namespace.clone(),
            forced_provider: if dst_opts.provider.is_empty() {
                src.provider.clone()
            } else {
                dst_opts.provider.clone()
            },
        })?;
        driver.copy(&src.key, dst_key.as_str()).await?;
        let mut head = driver.head(dst_key.as_str()).await?;
        head.id = new_id;
        head.namespace = dst_opts.namespace;
        head.owner_id = dst_opts.owner_id;
        head.visibility = dst_opts.visibility.unwrap_or(self.default_visibility);
        head.status = LifecycleState::Committed;

        if let Some(reg) = &self.registry {
            let now = Utc::now();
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
                original_filename: dst_opts.filename,
                visibility: head.visibility,
                status: LifecycleState::Committed,
                metadata: head.metadata.clone(),
                created_at: now,
                updated_at: now,
                ..Record::default()
            };
            reg.save(&rec).await?;
        }
        Ok(head)
    }

    /// Moves an object by copying to the destination and deleting the source.
    pub async fn move_object(&self, src_id_or_key: &str, dst_opts: PutOptions) -> Result<Object> {
        let copied = self.copy(src_id_or_key, dst_opts).await?;
        self.delete(src_id_or_key).await?;
        Ok(copied)
    }
}
