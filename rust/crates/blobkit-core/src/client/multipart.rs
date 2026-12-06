//! Resumable multipart upload sessions serialized via auto-evicting [`KeyedMutex`].

use chrono::{Duration, Utc};

use crate::client::Client;
use crate::error::{Error, Kind, Result};
use crate::key::ValidatedKey;
use crate::keygen::{KeyInput, new_object_id};
use crate::object::{Body, CompletedPart, LifecycleState, Object, PutOptions};
use crate::observer::Operation;
use crate::registry::{Record, SessionState, UploadSession};
use crate::router::RouteContext;
use crate::types::PartNumber;

/// Default multipart session expiry window (24 hours).
pub const DEFAULT_SESSION_TTL_HOURS: i64 = 24;

impl Client {
    /// Starts a resumable multipart upload session and persists it to the registry if attached.
    pub async fn init_upload(&self, mut opts: PutOptions, part_size: i64) -> Result<UploadSession> {
        let object_id = if opts.id.is_empty() {
            new_object_id()
        } else {
            opts.id.clone()
        };
        let vkey = if opts.key.trim().is_empty() {
            self.key_gen.generate(&KeyInput {
                id: object_id.clone(),
                namespace: opts.namespace.clone(),
                filename: opts.filename.clone(),
                ext: String::new(),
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
        let obj = Object {
            id: object_id.clone(),
            namespace: opts.namespace.clone(),
            owner_id: opts.owner_id.clone(),
            key: vkey.as_str().to_owned(),
            content_type: opts.content_type.clone(),
            metadata: opts.metadata.clone(),
            status: LifecycleState::Pending,
            provider: driver.name().to_owned(),
            ..Object::default()
        };
        let upload_id = driver.create_multipart(&obj, &opts).await?;
        let now = Utc::now();
        let session = UploadSession {
            id: new_object_id(),
            object_id,
            key: vkey.into_inner(),
            bucket: String::new(),
            provider: driver.name().to_owned(),
            upload_id,
            part_size: part_size.max(0),
            total_size: opts.size.max(0),
            parts: Vec::new(),
            expires_at: now + Duration::hours(DEFAULT_SESSION_TTL_HOURS),
            created_at: now,
            status: SessionState::Active,
        };

        if let Some(reg) = &self.registry {
            reg.save_session(&session).await?;
        }
        self.sessions
            .write()
            .insert(session.id.clone(), session.clone());
        Ok(session)
    }

    async fn load_session(&self, session_id: &str) -> Result<UploadSession> {
        if let Some(s) = self.sessions.read().get(session_id).cloned() {
            return Ok(s);
        }
        if let Some(reg) = &self.registry {
            let s = reg.get_session(session_id).await?;
            self.sessions.write().insert(s.id.clone(), s.clone());
            return Ok(s);
        }
        Err(Kind::SessionNotFound.into())
    }

    /// Uploads a single part to an active multipart session (serialized per session ID).
    pub async fn upload_part(
        &self,
        session_id: &str,
        part_number: i32,
        body: Body,
        size: i64,
    ) -> Result<CompletedPart> {
        let pnum = PartNumber::from_i32(part_number)?;
        let _guard = self.session_locks.lock(session_id.to_owned()).await;
        let mut session = self.load_session(session_id).await?;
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
        let etag = driver
            .upload_part(&session.key, &session.upload_id, pnum.as_i32(), body, size)
            .await?;

        let completed = CompletedPart {
            part_number: pnum.as_i32(),
            etag,
            size,
        };
        session.parts.retain(|p| p.part_number != pnum.as_i32());
        session.parts.push(completed.clone());
        session.parts.sort_by_key(|p| p.part_number);

        if let Some(reg) = &self.registry {
            reg.save_session(&session).await?;
        }
        self.sessions.write().insert(session.id.clone(), session);
        Ok(completed)
    }

    /// Completes an active multipart upload session and commits the resulting object in the registry.
    pub async fn complete_upload(&self, session_id: &str) -> Result<Object> {
        let _guard = self.session_locks.lock(session_id.to_owned()).await;
        let mut session = self.load_session(session_id).await?;
        if session.status != SessionState::Active {
            return Err(Kind::MultipartInvalidState.into());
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
        let obj_in = Object {
            id: session.object_id.clone(),
            key: session.key.clone(),
            provider: session.provider.clone(),
            ..Object::default()
        };
        let mut stored = driver
            .complete_multipart(&obj_in, &session.upload_id, &session.parts)
            .await?;
        stored.id.clone_from(&session.object_id);
        stored.status = LifecycleState::Committed;

        if let Some(reg) = &self.registry {
            let now = Utc::now();
            let rec = Record {
                object_id: stored.id.clone(),
                key: stored.key.clone(),
                bucket: stored.bucket.clone(),
                provider: stored.provider.clone(),
                mime_type: stored.content_type.clone(),
                size: stored.size,
                checksum_sha256: stored.checksum_sha256.clone(),
                etag: stored.etag.clone(),
                visibility: self.default_visibility,
                status: LifecycleState::Committed,
                metadata: stored.metadata.clone(),
                created_at: stored.created_at.unwrap_or(now),
                updated_at: stored.updated_at.unwrap_or(now),
                ..Record::default()
            };
            if let Err(e) = reg.save(&rec).await {
                let _ = driver.delete(&stored.key).await;
                return Err(Error::wrap("complete_upload", &stored.key, &stored.provider, e));
            }
            let _ = reg.delete_session(session_id).await;
        }
        session.status = SessionState::Committed;
        self.sessions.write().remove(session_id);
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
        if let Ok(driver) = self.router.select(&RouteContext {
            op: Operation::Multipart,
            key: session.key.clone(),
            namespace: String::new(),
            forced_provider: session.provider.clone(),
        }) {
            let _ = driver.abort_multipart(&session.key, &session.upload_id).await;
        }
        if let Some(reg) = &self.registry {
            let _ = reg.delete_session(session_id).await;
        }
        self.sessions.write().remove(session_id);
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
        driver.list_parts(&session.key, &session.upload_id).await
    }
}
