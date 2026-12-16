//! Resumable multipart upload sessions serialized via auto-evicting [`KeyedMutex`].

use chrono::{Duration, Utc};

use crate::client::Client;
use crate::error::{Error, Kind, Result};
use crate::key::ValidatedKey;
use crate::keygen::{KeyInput, new_object_id, normalize_extension};
use crate::object::{Body, Capability, CompletedPart, LifecycleState, Object, PutOptions};
use crate::observer::Operation;
use crate::policy::{sanitize_filename, sanitize_header};
use crate::registry::{Record, SessionState, UploadSession};
use crate::router::RouteContext;
use crate::types::PartNumber;

/// Default multipart session expiry window (24 hours).
pub const DEFAULT_SESSION_TTL_HOURS: i64 = 24;
const DEFAULT_PART_SIZE: i64 = 5 * 1024 * 1024;
const MAX_MULTIPART_PART_NUMBER: i32 = 10_000;

impl Client {
    /// Starts a resumable multipart upload session and persists both a `Pending` object record
    /// and the session to the registry if attached (matching Go `blobkit.go:1985-2152`).
    pub async fn init_upload(&self, mut opts: PutOptions, part_size: i64) -> Result<UploadSession> {
        let clean_filename = sanitize_filename(&opts.filename);
        opts.filename = clean_filename.clone();
        if !opts.content_disposition.is_empty() {
            opts.content_disposition = sanitize_header(&opts.content_disposition);
        }
        if !opts.cache_control.is_empty() {
            opts.cache_control = sanitize_header(&opts.cache_control);
        }

        let object_id = if opts.id.trim().is_empty() {
            new_object_id()
        } else {
            opts.id.trim().to_owned()
        };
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

        let driver = self.router.select(&RouteContext {
            op: Operation::Multipart,
            key: vkey.as_str().to_owned(),
            namespace: opts.namespace.clone(),
            forced_provider: opts.provider.clone(),
        })?;
        if !driver.capabilities().has(Capability::MULTIPART_SESSION) {
            return Err(Error::new(
                Kind::UnsupportedOperation,
                format!(
                    "driver {} does not support multipart sessions",
                    driver.name()
                ),
            ));
        }

        let visibility = opts.visibility.unwrap_or(self.default_visibility);
        let now = Utc::now();
        let obj = Object {
            id: object_id.clone(),
            namespace: opts.namespace.clone(),
            owner_id: opts.owner_id.clone(),
            key: vkey.as_str().to_owned(),
            content_type: opts.content_type.clone(),
            original_filename: clean_filename.clone(),
            visibility,
            metadata: opts.metadata.clone(),
            retention_until: opts.retention_until,
            expires_at: opts.expires_at,
            legal_hold: opts.legal_hold,
            client_checksum: opts.client_checksum.clone(),
            status: LifecycleState::Pending,
            provider: driver.name().to_owned(),
            ..Object::default()
        };
        let upload_id = driver.create_multipart(&obj, &opts).await?;
        let effective_part_size = if part_size <= 0 {
            DEFAULT_PART_SIZE
        } else {
            part_size
        };
        let session = UploadSession {
            id: new_object_id(),
            object_id: object_id.clone(),
            key: vkey.as_str().to_owned(),
            bucket: String::new(),
            provider: driver.name().to_owned(),
            upload_id: upload_id.clone(),
            part_size: effective_part_size,
            total_size: opts.size.max(0),
            parts: Vec::new(),
            expires_at: now + Duration::hours(DEFAULT_SESSION_TTL_HOURS),
            created_at: now,
            status: SessionState::Active,
        };

        if let Some(reg) = &self.registry {
            // Preserve an existing committed record so a failed overwrite never turns it into
            // an aborted zombie while the multipart upload is still in flight.
            let previous_record = match reg.get_by_id(&object_id).await {
                Ok(r) => Some(r),
                Err(_) => reg.get_by_key(vkey.as_str()).await.ok(),
            };
            let preserve_existing = previous_record
                .as_ref()
                .is_some_and(|r| r.status == LifecycleState::Committed);
            let mut registry_mutated = false;
            if !preserve_existing {
                // Persist Pending record so attributes survive commit (Go `blobkit.go:2125-2152`).
                let pending = Record {
                    object_id: object_id.clone(),
                    namespace: opts.namespace.clone(),
                    owner_id: opts.owner_id.clone(),
                    key: vkey.as_str().to_owned(),
                    bucket: String::new(),
                    provider: driver.name().to_owned(),
                    mime_type: opts.content_type.clone(),
                    size: opts.size.max(0),
                    checksum_sha256: String::new(),
                    etag: String::new(),
                    original_filename: clean_filename,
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
                if let Err(e) = reg.save(&pending).await {
                    let _ = driver.abort_multipart(vkey.as_str(), &upload_id).await;
                    return Err(e);
                }
                registry_mutated = true;
            }
            if let Err(e) = reg.save_session(&session).await {
                let _ = driver.abort_multipart(vkey.as_str(), &upload_id).await;
                if registry_mutated {
                    if let Some(previous) = previous_record {
                        let _ = reg.save(&previous).await;
                    } else {
                        let _ = reg.update_status(&object_id, LifecycleState::Aborted).await;
                    }
                }
                return Err(e);
            }
        } else {
            self.sessions
                .write()
                .insert(session.id.clone(), session.clone());
        }
        Ok(session)
    }

    async fn load_session(&self, session_id: &str) -> Result<UploadSession> {
        // When a registry is attached, always read authoritative state from it so multi-node
        // deployments never serve stale local session caches (Go `blobkit.go:2629-2667`).
        if let Some(reg) = &self.registry {
            return reg.get_session(session_id).await;
        }
        self.sessions
            .read()
            .get(session_id)
            .cloned()
            .ok_or_else(|| Error::from(Kind::SessionNotFound))
    }

    /// Uploads a single part to an active multipart session.
    ///
    /// Releases the per-session lock across the `driver.upload_part` network I/O so chunks can
    /// upload concurrently, re-acquiring only for the atomic session state merge.
    pub async fn upload_part(
        &self,
        session_id: &str,
        part_number: i32,
        body: Body,
        size: i64,
    ) -> Result<CompletedPart> {
        let pnum = PartNumber::from_i32(part_number)?;
        if pnum.as_i32() > MAX_MULTIPART_PART_NUMBER {
            return Err(Error::new(
                Kind::MultipartInvalidState,
                format!("part number {} exceeds maximum {MAX_MULTIPART_PART_NUMBER}", pnum.as_i32()),
            ));
        }
        let session = self.load_session(session_id).await?;
        if session.status != SessionState::Active {
            return Err(Kind::MultipartInvalidState.into());
        }
        if Utc::now() > session.expires_at {
            return Err(Kind::SessionExpired.into());
        }

        let driver = self.router.select(&RouteContext {
            op: Operation::UploadPart,
            key: session.key.clone(),
            namespace: String::new(),
            forced_provider: session.provider.clone(),
        })?;
        // Stream part WITHOUT holding `session_locks` (allows parallel chunk uploads).
        let etag = driver
            .upload_part(&session.key, &session.upload_id, pnum.as_i32(), body, size)
            .await?;

        let completed = CompletedPart {
            part_number: pnum.as_i32(),
            etag,
            size,
        };

        let _guard = self.session_locks.lock(session_id.to_owned()).await;
        let mut fresh = self.load_session(session_id).await?;
        if fresh.status != SessionState::Active {
            return Err(Kind::MultipartInvalidState.into());
        }
        fresh.parts.retain(|p| p.part_number != pnum.as_i32());
        fresh.parts.push(completed.clone());
        fresh.parts.sort_by_key(|p| p.part_number);

        if let Some(reg) = &self.registry {
            reg.save_session(&fresh).await?;
        } else {
            self.sessions.write().insert(fresh.id.clone(), fresh);
        }
        Ok(completed)
    }

    /// Completes an active multipart upload session and commits the resulting object in the registry.
    pub async fn complete_upload(&self, session_id: &str) -> Result<Object> {
        let _guard = self.session_locks.lock(session_id.to_owned()).await;
        let mut session = self.load_session(session_id).await?;
        if session.status == SessionState::Committed {
            let driver = self.router.select(&RouteContext {
                op: Operation::Multipart,
                key: session.key.clone(),
                namespace: String::new(),
                forced_provider: session.provider.clone(),
            })?;
            if driver.head(&session.key).await.is_ok()
                && let Some(reg) = &self.registry
                && let Ok(rec) = reg.get_by_id(&session.object_id).await
                && rec.status == LifecycleState::Committed
            {
                self.evict_cache(&[&rec.object_id, &rec.key]);
                return Ok(rec.to_object());
            }
            return Err(Kind::MultipartInvalidState.into());
        }
        if session.status != SessionState::Active {
            return Err(Kind::MultipartInvalidState.into());
        }
        if Utc::now() > session.expires_at {
            return Err(Kind::SessionExpired.into());
        }
        if session.parts.is_empty() {
            return Err(Kind::MultipartInvalidState.into());
        }

        let driver = self.router.select(&RouteContext {
            op: Operation::Multipart,
            key: session.key.clone(),
            namespace: String::new(),
            forced_provider: session.provider.clone(),
        })?;
        let pending_rec = if let Some(reg) = &self.registry {
            reg.get_by_id(&session.object_id).await.ok()
        } else {
            None
        };
        let obj_in = Object {
            id: session.object_id.clone(),
            namespace: pending_rec
                .as_ref()
                .map(|r| r.namespace.clone())
                .unwrap_or_default(),
            owner_id: pending_rec
                .as_ref()
                .map(|r| r.owner_id.clone())
                .unwrap_or_default(),
            key: session.key.clone(),
            content_type: pending_rec
                .as_ref()
                .map(|r| r.mime_type.clone())
                .unwrap_or_default(),
            original_filename: pending_rec
                .as_ref()
                .map(|r| r.original_filename.clone())
                .unwrap_or_default(),
            visibility: pending_rec
                .as_ref()
                .map(|r| r.visibility)
                .unwrap_or(self.default_visibility),
            metadata: pending_rec
                .as_ref()
                .map(|r| r.metadata.clone())
                .unwrap_or_default(),
            retention_until: pending_rec.as_ref().and_then(|r| r.retention_until),
            expires_at: pending_rec.as_ref().and_then(|r| r.expires_at),
            legal_hold: pending_rec.as_ref().is_some_and(|r| r.legal_hold),
            client_checksum: pending_rec
                .as_ref()
                .map(|r| r.client_checksum.clone())
                .unwrap_or_default(),
            provider: session.provider.clone(),
            ..Object::default()
        };
        let mut stored = driver
            .complete_multipart(&obj_in, &session.upload_id, &session.parts)
            .await?;
        stored.id.clone_from(&session.object_id);
        stored.namespace = obj_in.namespace;
        stored.owner_id = obj_in.owner_id;
        stored.original_filename = obj_in.original_filename;
        stored.visibility = obj_in.visibility;
        if stored.metadata.is_empty() {
            stored.metadata = obj_in.metadata;
        }
        stored.retention_until = obj_in.retention_until;
        stored.expires_at = obj_in.expires_at;
        stored.legal_hold = obj_in.legal_hold;
        stored.client_checksum = obj_in.client_checksum;
        stored.status = LifecycleState::Committed;

        if let Some(reg) = &self.registry {
            let now = Utc::now();
            let rec = Record {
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
            // Do NOT delete physical blob on registry save error so caller can retry commit
            // (matching Go `blobkit.go:2396-2400`).
            if let Err(e) = reg.save(&rec).await {
                return Err(Error::wrap("complete_upload", &stored.key, &stored.provider, e));
            }
            session.status = SessionState::Committed;
            if let Err(e) = reg.save_session(&session).await {
                return Err(Error::wrap(
                    "complete_upload_session",
                    &stored.key,
                    &stored.provider,
                    e,
                ));
            }
        } else {
            session.status = SessionState::Committed;
            self.sessions
                .write()
                .insert(session.id.clone(), session.clone());
        }
        self.evict_cache(&[&stored.id, &stored.key]);
        Ok(stored)
    }

    /// Aborts a multipart upload session, cleaning up staged driver parts and registry row.
    pub async fn abort_upload(&self, session_id: &str) -> Result<()> {
        let _guard = self.session_locks.lock(session_id.to_owned()).await;
        let session = match self.load_session(session_id).await {
            Ok(s) => s,
            Err(e) if e.is(Kind::SessionNotFound) => return Ok(()),
            Err(e) => return Err(e),
        };
        if session.status != SessionState::Active {
            return Err(Kind::MultipartInvalidState.into());
        }
        if let Ok(driver) = self.router.select(&RouteContext {
            op: Operation::Multipart,
            key: session.key.clone(),
            namespace: String::new(),
            forced_provider: session.provider.clone(),
        }) {
            let _ = driver.abort_multipart(&session.key, &session.upload_id).await;
        }
        if let Some(reg) = &self.registry {
            // Delete session first; if this fails the row stays active so the next sweep/retry
            // can clean it instead of leaking an unreachable aborted tombstone.
            reg.delete_session(session_id).await?;
            if !session.object_id.is_empty()
                && let Ok(rec) = reg.get_by_id(&session.object_id).await
                && rec.status == LifecycleState::Pending
            {
                let _ = reg
                    .update_status(&session.object_id, LifecycleState::Aborted)
                    .await;
            }
        } else {
            self.sessions.write().remove(session_id);
        }
        Ok(())
    }
    /// Lists uploaded parts recorded for a multipart session.
    pub async fn list_session_parts(&self, session_id: &str) -> Result<Vec<CompletedPart>> {
        let session = self.load_session(session_id).await?;
        let driver = self.router.select(&RouteContext {
            op: Operation::Multipart,
            key: session.key.clone(),
            namespace: String::new(),
            forced_provider: session.provider.clone(),
        })?;
        match driver.list_parts(&session.key, &session.upload_id).await {
            Ok(parts) => Ok(parts),
            Err(_) if !session.parts.is_empty() => Ok(session.parts),
            Err(e) => Err(e),
        }
    }
}
