//! Two-phase `Client::put` orchestration with single-pass inspection, `VerifyIntegrity`,
//! and RAII `Drop` rollback on both errors and mid-flight future cancellation.

use std::sync::Arc;
use std::time::Instant;

use chrono::Utc;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::io::AsyncReadExt;

use crate::cache::EpochFencedCache;
use crate::client::Client;
use crate::driver::Driver;
use crate::error::{Error, Kind, Result, is_not_found};
use crate::key::ValidatedKey;
use crate::keygen::{KeyInput, new_object_id, normalize_extension};
use crate::mime::sniff_body;
use crate::object::{Body, GetOptions, LifecycleState, Object, PutOptions, body};
use crate::observer::Operation;
use crate::pipeline::{InspectOptions, InspectingBody};
use crate::policy::{ValidationInput, sanitize_filename, sanitize_header};
use crate::registry::{MetadataStore, Record};
use crate::router::RouteContext;
use crate::types::ExpectedSize;

/// RAII rollback guard for 2-phase `Client::put`.
///
/// If the upload future is dropped/cancelled mid-flight before [`PendingPutGuard::disarm`] is
/// called after Phase 2 commit, `Drop` spawns an asynchronous cleanup task that deletes any
/// leaked physical blob, marks the `Pending` registry row `Aborted`, and evicts cache entries.
struct PutRegistryRollback {
    mutated: bool,
    previous_record: Option<Record>,
}

struct PendingPutGuard {
    armed: bool,
    preexisted: bool,
    rollback: PutRegistryRollback,
    driver: Arc<dyn Driver>,
    registry: Option<Arc<dyn MetadataStore>>,
    cache: Option<Arc<EpochFencedCache>>,
    object_id: String,
    key: String,
}

async fn permanent_delete_key(driver: &Arc<dyn Driver>, key: &str) {
    if let Some(pd) = driver.permanent_deleter() {
        let _ = pd.permanent_delete(key).await;
    } else {
        let _ = driver.delete(key).await;
    }
}

impl PendingPutGuard {
    fn arm(
        driver: Arc<dyn Driver>,
        registry: Option<Arc<dyn MetadataStore>>,
        cache: Option<Arc<EpochFencedCache>>,
        object_id: String,
        key: String,
        preexisted: bool,
        rollback: PutRegistryRollback,
    ) -> Self {
        Self {
            armed: true,
            preexisted,
            rollback,
            driver,
            registry,
            cache,
            object_id,
            key,
        }
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
    /// Rollback after a failed `driver.put`. Never destroys a pre-existing blob on failed overwrite.
    async fn rollback_driver_error(&mut self) {
        self.armed = false;
        if !self.preexisted {
            permanent_delete_key(&self.driver, &self.key).await;
        }
        self.rollback_registry().await;
        if let Some(cache) = &self.cache {
            cache.evict(&[&self.object_id, &self.key]);
        }
    }
    /// Rollback after `driver.put` succeeded (e.g. checksum/integrity/commit failure).
    async fn rollback_now(&mut self) {
        self.armed = false;
        if !self.preexisted {
            permanent_delete_key(&self.driver, &self.key).await;
        }
        self.rollback_registry().await;
        if let Some(cache) = &self.cache {
            cache.evict(&[&self.object_id, &self.key]);
        }
    }
    async fn rollback_registry(&mut self) {
        if !self.rollback.mutated {
            return;
        }
        let Some(reg) = &self.registry else {
            return;
        };
        if let Some(previous) = self.rollback.previous_record.take() {
            if reg.save(&previous).await.is_err() {
                let _ = reg
                    .update_status(&self.object_id, LifecycleState::Aborted)
                    .await;
            }
        } else {
            let _ = reg
                .update_status(&self.object_id, LifecycleState::Aborted)
                .await;
        }
    }
}

impl Drop for PendingPutGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let driver = Arc::clone(&self.driver);
        let registry = self.registry.clone();
        let cache = self.cache.clone();
        let object_id = std::mem::take(&mut self.object_id);
        let key = std::mem::take(&mut self.key);
        let preexisted = self.preexisted;
        let registry_mutated = self.rollback.mutated;
        let previous_record = self.rollback.previous_record.take();
        if let Some(c) = &cache {
            c.evict(&[&object_id, &key]);
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if !preexisted {
                    permanent_delete_key(&driver, &key).await;
                }
                if registry_mutated && let Some(reg) = registry {
                    if let Some(previous) = previous_record {
                        if reg.save(&previous).await.is_err() {
                            let _ = reg.update_status(&object_id, LifecycleState::Aborted).await;
                        }
                    } else {
                        let _ = reg.update_status(&object_id, LifecycleState::Aborted).await;
                    }
                }
                if let Some(c) = cache {
                    c.evict(&[&object_id, &key]);
                }
            });
        }
    }
}

impl Client {
    /// Convenience method to upload an in-memory byte slice with exact-size enforcement.
    pub async fn put_bytes(&self, data: impl Into<Vec<u8>>, mut opts: PutOptions) -> Result<Object> {
        let bytes = data.into();
        opts.size = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
        opts.explicit_size = true;
        self.put(body(bytes), opts).await
    }

    /// Streams an upload through MIME sniffing, security policy validation, single-pass
    /// exact-size + checksum inspection, optional end-to-end `verify_integrity` cryptographic
    /// verification, physical driver persistence, and 2-phase registry commit.
    ///
    /// Rollback guarantee:
    /// - Protected by [`PendingPutGuard`]: errors, integrity mismatches, commit failures, OR
    ///   mid-flight future drops/cancellations roll back the physical blob and mark the `Pending`
    ///   registry record [`LifecycleState::Aborted`].
    pub async fn put(&self, raw_body: Body, mut opts: PutOptions) -> Result<Object> {
        let started = Instant::now();
        self.observer.on_operation_start(Operation::Put, &opts.key);

        let res = self.put_inner(raw_body, &mut opts).await;
        match &res {
            Ok(obj) => {
                let bytes = u64::try_from(obj.size).unwrap_or(0);
                self.observer.on_bytes_transferred(Operation::Put, bytes);
                self.observer
                    .on_operation_end(Operation::Put, &obj.key, started.elapsed(), None);
            }
            Err(e) => {
                self.observer
                    .on_operation_end(Operation::Put, &opts.key, started.elapsed(), Some(e));
            }
        }
        res
    }

    async fn verify_stored_integrity(
        driver: &Arc<dyn Driver>,
        key: &str,
        stored: &Object,
        expected_sha256: &str,
        expected_bytes: u64,
    ) -> Result<()> {
        let expected_i64 = i64::try_from(expected_bytes).unwrap_or(i64::MAX);
        if stored.size != expected_i64 {
            return Err(Error::new(
                Kind::ChecksumMismatch,
                format!(
                    "verify_integrity size mismatch: uploaded {expected_bytes}, stored {}",
                    stored.size
                ),
            ));
        }
        if !stored.checksum_sha256.is_empty() {
            let a = stored.checksum_sha256.to_ascii_lowercase();
            let b = expected_sha256.to_ascii_lowercase();
            if a.as_bytes().ct_eq(b.as_bytes()).unwrap_u8() != 1 {
                return Err(Error::new(
                    Kind::ChecksumMismatch,
                    "verify_integrity SHA-256 mismatch against driver digest",
                ));
            }
            return Ok(());
        }
        // Driver did not return a SHA-256 checksum: stream-read back in bounded 32 KiB chunks.
        let mut reader = driver.get(key, &GetOptions::default()).await?;
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 32 * 1024];
        loop {
            let n = reader.body.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            if let Some(slice) = buf.get(..n) {
                hasher.update(slice);
            }
        }
        let actual = hex::encode(hasher.finalize());
        if actual
            .as_bytes()
            .ct_eq(expected_sha256.to_ascii_lowercase().as_bytes())
            .unwrap_u8()
            != 1
        {
            return Err(Error::new(
                Kind::ChecksumMismatch,
                "verify_integrity read-back SHA-256 mismatch",
            ));
        }
        Ok(())
    }

    async fn put_inner(&self, raw_body: Body, opts: &mut PutOptions) -> Result<Object> {
        // 1. Validate declared size upfront
        let expected_size = ExpectedSize::from_put_options(opts)?;

        // 2. Sanitize presentation filename and HTTP headers (CRLF/NUL injection defense)
        let raw_filename = opts.filename.clone();
        let clean_filename = sanitize_filename(&raw_filename);
        if !opts.content_disposition.is_empty() {
            opts.content_disposition = sanitize_header(&opts.content_disposition);
        }
        if !opts.cache_control.is_empty() {
            opts.cache_control = sanitize_header(&opts.cache_control);
        }

        // 3. Sniff MIME type from up to 512 bytes without buffering the full payload
        let (sniffed_body, detected_mime) =
            sniff_body(raw_body, &clean_filename, &opts.content_type).await?;
        if opts.content_type.trim().is_empty()
            || opts
                .content_type
                .eq_ignore_ascii_case("application/octet-stream")
        {
            opts.content_type = detected_mime;
        }

        // 4. Enforce upload security policy (filename, size bounds, extensions, MIME, mismatch)
        let policy_max_size = if let Some(policy) = &self.policy {
            policy.validate(&ValidationInput {
                namespace: &opts.namespace,
                filename: &raw_filename,
                content_type: &opts.content_type,
                expected_size,
            })?;
            policy.max_object_size.filter(|&m| m > 0)
        } else {
            None
        };

        // 5. Assign logical UUIDv7 ObjectID and validated physical storage key,
        //    checking overwrite locks & key-ownership collisions (Go `blobkit.go:203-277`).
        let now = Utc::now();
        let mut preexisted = false;
        let mut previous_record: Option<Record> = None;
        let explicit_id = !opts.id.trim().is_empty();
        let mut object_id = if explicit_id {
            opts.id.trim().to_owned()
        } else {
            new_object_id()
        };

        if explicit_id
            && let Some(reg) = &self.registry
        {
            match reg.get_by_id(&object_id).await {
                Ok(existing) => {
                    if existing.is_locked(now) {
                        return Err(Kind::ObjectLocked.into());
                    }
                    previous_record = Some(existing);
                    preexisted = true;
                }
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Err(e),
            }
        }

        let vkey = if opts.key.trim().is_empty() {
            self.key_gen.generate(&KeyInput {
                id: object_id.clone(),
                namespace: opts.namespace.clone(),
                filename: clean_filename.clone(),
                ext: normalize_extension(&clean_filename, ""),
                created_at: None,
            })?
        } else {
            ValidatedKey::parse(opts.key.trim())?
        };
        opts.key = vkey.as_str().to_owned();

        if let Some(reg) = &self.registry {
            match reg.get_by_key(vkey.as_str()).await {
                Ok(existing_by_key) => {
                    if existing_by_key.is_locked(now) {
                        return Err(Kind::ObjectLocked.into());
                    }
                    if explicit_id && existing_by_key.object_id != object_id {
                        return Err(Error::wrap(
                            "put_collision",
                            vkey.as_str(),
                            &existing_by_key.provider,
                            Error::new(
                                Kind::Other,
                                format!(
                                    "key already owned by object {}",
                                    existing_by_key.object_id
                                ),
                            ),
                        ));
                    }
                    if !explicit_id {
                        object_id = existing_by_key.object_id.clone();
                    }
                    if previous_record.is_none() {
                        previous_record = Some(existing_by_key);
                    }
                    preexisted = true;
                }
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Err(e),
            }
        }

        // 6. Select storage driver via Router
        let driver = self.router.select(&RouteContext {
            op: Operation::Put,
            key: vkey.as_str().to_owned(),
            namespace: opts.namespace.clone(),
            forced_provider: opts.provider.clone(),
        })?;
        let provider_name = driver.name().to_owned();

        let visibility = opts.visibility.unwrap_or(self.default_visibility);

        // 7. Phase 1 of 2-phase commit: persist Pending record in registry.
        // For overwriting an existing committed object, keep the old record intact until the new
        // upload succeeds so rollback never downgrades a live object into an aborted zombie.
        let preserve_existing = previous_record
            .as_ref()
            .is_some_and(|r| r.status == LifecycleState::Committed);
        let mut registry_mutated = false;
        if let Some(reg) = &self.registry
            && !preserve_existing
        {
            let pending = Record {
                object_id: object_id.clone(),
                namespace: opts.namespace.clone(),
                owner_id: opts.owner_id.clone(),
                key: vkey.as_str().to_owned(),
                bucket: String::new(),
                provider: provider_name.clone(),
                mime_type: opts.content_type.clone(),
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
            registry_mutated = true;
        }

        // Arm RAII rollback guard immediately so future cancellation/drop always cleans up.
        let mut rollback_guard = PendingPutGuard::arm(
            Arc::clone(&driver),
            self.registry.clone(),
            self.cache.clone(),
            object_id.clone(),
            vkey.as_str().to_owned(),
            preexisted,
            PutRegistryRollback {
                mutated: registry_mutated,
                previous_record,
            },
        );

        // 8. Wrap stream in single-pass InspectingBody (exact size + max size + SHA-256 + checksum)
        let expected_sha = if !opts.client_checksum.trim().is_empty() {
            Some(opts.client_checksum.trim().to_owned())
        } else {
            None
        };
        let (inspecting, inspect_handle) = InspectingBody::new(
            sniffed_body,
            InspectOptions {
                expected_size,
                max_size: policy_max_size,
                expected_sha256: expected_sha,
            },
        );
        let driver_obj = Object {
            id: object_id.clone(),
            namespace: opts.namespace.clone(),
            owner_id: opts.owner_id.clone(),
            key: vkey.as_str().to_owned(),
            content_type: opts.content_type.clone(),
            original_filename: clean_filename.clone(),
            visibility,
            status: LifecycleState::Pending,
            metadata: opts.metadata.clone(),
            retention_until: opts.retention_until,
            expires_at: opts.expires_at,
            legal_hold: opts.legal_hold,
            client_checksum: opts.client_checksum.clone(),
            created_at: Some(now),
            updated_at: Some(now),
            provider: provider_name.clone(),
            ..Object::default()
        };

        // 9. Stream to physical storage driver
        let put_result = driver.put(&driver_obj, Box::pin(inspecting), opts).await;

        let mut stored = match put_result {
            Ok(obj) => {
                self.router.report_success(&provider_name);
                obj
            }
            Err(err) => {
                self.router.report_failure(&provider_name, &err);
                rollback_guard.rollback_driver_error().await;
                return Err(err);
            }
        };

        // Merge verified single-pass inspection summary & enforce `verify_integrity` before commit.
        let summary = inspect_handle.snapshot();
        if opts.verify_integrity
            && summary.finished
            && let Err(v_err) = Self::verify_stored_integrity(
                &driver,
                vkey.as_str(),
                &stored,
                &summary.sha256_hex,
                summary.bytes_read,
            )
            .await
        {
            rollback_guard.rollback_now().await;
            return Err(v_err);
        }
        if summary.finished {
            if stored.checksum_sha256.is_empty() {
                stored.checksum_sha256 = summary.sha256_hex;
            }
            stored.size = i64::try_from(summary.bytes_read).unwrap_or(stored.size);
        }
        stored.id = object_id.clone();
        stored.namespace.clone_from(&opts.namespace);
        stored.owner_id.clone_from(&opts.owner_id);
        stored.original_filename = clean_filename;
        stored.visibility = visibility;
        stored.status = LifecycleState::Committed;
        stored.retention_until = opts.retention_until;
        stored.expires_at = opts.expires_at;
        stored.legal_hold = opts.legal_hold;
        stored.client_checksum.clone_from(&opts.client_checksum);
        stored.provider = provider_name;

        // 10. Phase 2 of 2-phase commit: commit record in registry (rollback physical blob on failure!)
        if let Some(reg) = &self.registry {
            let committed_rec = Record {
                object_id: stored.id.clone(),
                namespace: stored.namespace.clone(),
                owner_id: stored.owner_id.clone(),
                key: stored.key.clone(),
                bucket: stored.bucket.clone(),
                provider: stored.provider.clone(),
                mime_type: stored.content_type.clone(),
                size: stored.size,
                checksum_sha256: stored.checksum_sha256.clone(),
                etag: stored.etag.clone(),
                original_filename: stored.original_filename.clone(),
                visibility: stored.visibility,
                status: LifecycleState::Committed,
                metadata: stored.metadata.clone(),
                retention_until: stored.retention_until,
                expires_at: stored.expires_at,
                legal_hold: stored.legal_hold,
                client_checksum: stored.client_checksum.clone(),
                created_at: stored.created_at.unwrap_or(now),
                updated_at: stored.updated_at.unwrap_or(now),
                deleted_at: None,
            };

            if let Err(commit_err) = reg.save(&committed_rec).await {
                rollback_guard.rollback_now().await;
                return Err(Error::wrap(
                    "commit_record",
                    vkey.as_str(),
                    &stored.provider,
                    commit_err,
                ));
            }
        }

        // Disarm RAII rollback guard only after durable Phase 2 commit succeeds!
        rollback_guard.disarm();
        self.evict_cache(&[&stored.id, &stored.key]);
        Ok(stored)
    }
}
