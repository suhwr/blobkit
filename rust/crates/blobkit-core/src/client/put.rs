//! Two-phase `Client::put` orchestration with single-pass inspection and automatic rollback.

use std::time::Instant;

use chrono::Utc;

use crate::client::Client;
use crate::error::{Error, Result};
use crate::key::ValidatedKey;
use crate::keygen::{KeyInput, new_object_id};
use crate::mime::sniff_body;
use crate::object::{Body, LifecycleState, Object, PutOptions, body};
use crate::observer::Operation;
use crate::pipeline::{InspectOptions, InspectingBody};
use crate::policy::{ValidationInput, sanitize_filename};
use crate::registry::Record;
use crate::router::RouteContext;
use crate::types::ExpectedSize;

impl Client {
    /// Convenience method to upload an in-memory byte slice with exact-size enforcement.
    pub async fn put_bytes(&self, data: impl Into<Vec<u8>>, mut opts: PutOptions) -> Result<Object> {
        let bytes = data.into();
        opts.size = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
        opts.explicit_size = true;
        self.put(body(bytes), opts).await
    }

    /// Streams an upload through MIME sniffing, security policy validation, single-pass
    /// exact-size + checksum inspection, physical driver persistence, and 2-phase registry commit.
    ///
    /// Rollback guarantee:
    /// - If `driver.put` fails (e.g. `SizeMismatch`, `ChecksumMismatch`, `UploadTooLarge`, or I/O
    ///   error), any leaked physical blob is deleted and the pending registry record is marked
    ///   [`LifecycleState::Aborted`].
    /// - If the final registry commit fails after `driver.put` succeeded, the physical blob is
    ///   immediately deleted and the registry record is transitioned to [`LifecycleState::Aborted`].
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

    async fn put_inner(&self, raw_body: Body, opts: &mut PutOptions) -> Result<Object> {
        // 1. Validate declared size upfront
        let expected_size = ExpectedSize::from_put_options(opts)?;

        // 2. Sanitize presentation filename (preserve original for policy validation first)
        let raw_filename = opts.filename.clone();
        let clean_filename = sanitize_filename(&raw_filename);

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

        // 5. Assign logical UUIDv7 ObjectID and validated physical storage key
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
        opts.key = vkey.as_str().to_owned();

        // 6. Select storage driver via Router
        let driver = self.router.select(&RouteContext {
            op: Operation::Put,
            key: vkey.as_str().to_owned(),
            namespace: opts.namespace.clone(),
            forced_provider: opts.provider.clone(),
        })?;
        let provider_name = driver.name().to_owned();

        let visibility = opts.visibility.unwrap_or(self.default_visibility);
        let now = Utc::now();

        // 7. Phase 1 of 2-phase commit: persist Pending record in registry
        if let Some(reg) = &self.registry {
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
        }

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
        let put_result = driver
            .put(&driver_obj, Box::pin(inspecting), opts)
            .await;

        let mut stored = match put_result {
            Ok(obj) => {
                self.router.report_success(&provider_name);
                obj
            }
            Err(err) => {
                self.router.report_failure(&provider_name, &err);
                // Rollback: remove any leaked physical artifact and mark Pending record Aborted.
                let _ = driver.delete(vkey.as_str()).await;
                if let Some(reg) = &self.registry {
                    let _ = reg.update_status(&object_id, LifecycleState::Aborted).await;
                }
                self.evict_cache(&[&object_id, vkey.as_str()]);
                return Err(err);
            }
        };

        // Merge verified single-pass inspection summary into stored object
        let summary = inspect_handle.snapshot();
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
                // Critical rollback: prevent orphaned physical blob!
                let _ = driver.delete(vkey.as_str()).await;
                let _ = reg.update_status(&object_id, LifecycleState::Aborted).await;
                self.evict_cache(&[&object_id, vkey.as_str()]);
                return Err(Error::wrap(
                    "commit_record",
                    vkey.as_str(),
                    &stored.provider,
                    commit_err,
                ));
            }
        }

        self.evict_cache(&[&stored.id, &stored.key]);
        Ok(stored)
    }
}
