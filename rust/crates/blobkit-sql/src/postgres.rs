//! PostgreSQL-backed [`MetadataStore`] (`registry/postgres`, `registry/sql`).
//!
//! Uses native `TIMESTAMPTZ`, `JSONB`, parameterized `$1..$N` queries via `sqlx::QueryBuilder`,
//! chunked batching, and atomic transactions for conditional batch hard deletes.

use std::collections::{BTreeMap, HashSet};

use async_trait::async_trait;
use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::object::{CompletedPart, LifecycleState, Visibility};
use blobkit_core::registry::{Filter, MetadataStore, Record, SessionState, UploadSession};
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, QueryBuilder, Row, postgres::PgRow, types::Json};

use crate::schema::auto_migrate_postgres;

const SELECT_RECORDS: &str = "SELECT object_id, namespace, owner_id, storage_key, bucket, provider, \
    mime_type, size, checksum_sha256, etag, original_filename, \
    visibility, status, metadata, retention_until, expires_at, \
    legal_hold, client_checksum, created_at, updated_at, deleted_at \
    FROM blobkit_records";

const SELECT_SESSIONS: &str = "SELECT session_id, object_id, storage_key, bucket, provider, upload_id, \
    part_size, total_size, status, parts, expires_at, created_at \
    FROM blobkit_sessions";

const BATCH_CHUNK: usize = 500;

/// PostgreSQL implementation of [`MetadataStore`].
#[derive(Debug, Clone)]
pub struct PostgresRegistry {
    pool: PgPool,
}

impl PostgresRegistry {
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn connect_and_migrate(url: &str) -> Result<Self> {
        let pool = PgPool::connect(url)
            .await
            .map_err(|e| Error::new(Kind::Other, format!("postgres connect failed: {e}")))?;
        auto_migrate_postgres(&pool).await?;
        Ok(Self { pool })
    }

    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    fn map_err(op: &str, err: sqlx::Error) -> Error {
        Error::new(Kind::Other, format!("postgres {op}: {err}"))
    }

    fn decode_record(row: &PgRow) -> Result<Record> {
        let vis_str: String = row.try_get("visibility").map_err(|e| Self::map_err("scan", e))?;
        let status_str: String = row.try_get("status").map_err(|e| Self::map_err("scan", e))?;
        let meta_json: Json<BTreeMap<String, String>> =
            row.try_get("metadata").map_err(|e| Self::map_err("scan", e))?;

        Ok(Record {
            object_id: row.try_get("object_id").map_err(|e| Self::map_err("scan", e))?,
            namespace: row.try_get("namespace").map_err(|e| Self::map_err("scan", e))?,
            owner_id: row.try_get("owner_id").map_err(|e| Self::map_err("scan", e))?,
            key: row.try_get("storage_key").map_err(|e| Self::map_err("scan", e))?,
            bucket: row.try_get("bucket").map_err(|e| Self::map_err("scan", e))?,
            provider: row.try_get("provider").map_err(|e| Self::map_err("scan", e))?,
            mime_type: row.try_get("mime_type").map_err(|e| Self::map_err("scan", e))?,
            size: row.try_get("size").map_err(|e| Self::map_err("scan", e))?,
            checksum_sha256: row
                .try_get("checksum_sha256")
                .map_err(|e| Self::map_err("scan", e))?,
            etag: row.try_get("etag").map_err(|e| Self::map_err("scan", e))?,
            original_filename: row
                .try_get("original_filename")
                .map_err(|e| Self::map_err("scan", e))?,
            visibility: Visibility::parse(&vis_str).unwrap_or(Visibility::Public),
            status: LifecycleState::parse(&status_str).unwrap_or(LifecycleState::Pending),
            metadata: meta_json.0,
            retention_until: row
                .try_get("retention_until")
                .map_err(|e| Self::map_err("scan", e))?,
            expires_at: row
                .try_get("expires_at")
                .map_err(|e| Self::map_err("scan", e))?,
            legal_hold: row
                .try_get("legal_hold")
                .map_err(|e| Self::map_err("scan", e))?,
            client_checksum: row
                .try_get("client_checksum")
                .map_err(|e| Self::map_err("scan", e))?,
            created_at: row
                .try_get("created_at")
                .map_err(|e| Self::map_err("scan", e))?,
            updated_at: row
                .try_get("updated_at")
                .map_err(|e| Self::map_err("scan", e))?,
            deleted_at: row
                .try_get("deleted_at")
                .map_err(|e| Self::map_err("scan", e))?,
        })
    }

    fn decode_session(row: &PgRow) -> Result<UploadSession> {
        let status_str: String = row
            .try_get("status")
            .map_err(|e| Self::map_err("scan_session", e))?;
        let parts_json: Json<Vec<CompletedPart>> = row
            .try_get("parts")
            .map_err(|e| Self::map_err("scan_session", e))?;
        Ok(UploadSession {
            id: row
                .try_get("session_id")
                .map_err(|e| Self::map_err("scan_session", e))?,
            object_id: row
                .try_get("object_id")
                .map_err(|e| Self::map_err("scan_session", e))?,
            key: row
                .try_get("storage_key")
                .map_err(|e| Self::map_err("scan_session", e))?,
            bucket: row
                .try_get("bucket")
                .map_err(|e| Self::map_err("scan_session", e))?,
            provider: row
                .try_get("provider")
                .map_err(|e| Self::map_err("scan_session", e))?,
            upload_id: row
                .try_get("upload_id")
                .map_err(|e| Self::map_err("scan_session", e))?,
            part_size: row
                .try_get("part_size")
                .map_err(|e| Self::map_err("scan_session", e))?,
            total_size: row
                .try_get("total_size")
                .map_err(|e| Self::map_err("scan_session", e))?,
            parts: parts_json.0,
            expires_at: row
                .try_get("expires_at")
                .map_err(|e| Self::map_err("scan_session", e))?,
            created_at: row
                .try_get("created_at")
                .map_err(|e| Self::map_err("scan_session", e))?,
            status: SessionState::parse(&status_str).unwrap_or(SessionState::Active),
        })
    }
}

fn dedupe_non_empty(items: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for s in items {
        if !s.is_empty() && seen.insert(s.as_str()) {
            out.push(s.clone());
        }
    }
    out
}

#[async_trait]
impl MetadataStore for PostgresRegistry {
    async fn save(&self, record: &Record) -> Result<Record> {
        if record.object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let now = Utc::now();
        let created_at = if record.created_at.timestamp() == 0
            && record.created_at.timestamp_subsec_nanos() == 0
        {
            now
        } else {
            record.created_at
        };
        let updated_at = now;

        let sql = "INSERT INTO blobkit_records (
                object_id, namespace, owner_id, storage_key, bucket, provider,
                mime_type, size, checksum_sha256, etag, original_filename,
                visibility, status, metadata, retention_until, expires_at,
                legal_hold, client_checksum, created_at, updated_at, deleted_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21)
            ON CONFLICT (object_id) DO UPDATE SET
                namespace = EXCLUDED.namespace,
                owner_id = EXCLUDED.owner_id,
                storage_key = EXCLUDED.storage_key,
                bucket = EXCLUDED.bucket,
                provider = EXCLUDED.provider,
                mime_type = EXCLUDED.mime_type,
                size = EXCLUDED.size,
                checksum_sha256 = EXCLUDED.checksum_sha256,
                etag = EXCLUDED.etag,
                original_filename = EXCLUDED.original_filename,
                visibility = EXCLUDED.visibility,
                status = EXCLUDED.status,
                metadata = EXCLUDED.metadata,
                retention_until = EXCLUDED.retention_until,
                expires_at = EXCLUDED.expires_at,
                legal_hold = EXCLUDED.legal_hold,
                client_checksum = EXCLUDED.client_checksum,
                updated_at = EXCLUDED.updated_at,
                deleted_at = EXCLUDED.deleted_at";

        sqlx::query(sql)
            .bind(&record.object_id)
            .bind(&record.namespace)
            .bind(&record.owner_id)
            .bind(&record.key)
            .bind(&record.bucket)
            .bind(&record.provider)
            .bind(&record.mime_type)
            .bind(record.size)
            .bind(&record.checksum_sha256)
            .bind(&record.etag)
            .bind(&record.original_filename)
            .bind(record.visibility.as_str())
            .bind(record.status.as_str())
            .bind(Json(&record.metadata))
            .bind(record.retention_until)
            .bind(record.expires_at)
            .bind(record.legal_hold)
            .bind(&record.client_checksum)
            .bind(created_at)
            .bind(updated_at)
            .bind(record.deleted_at)
            .execute(&self.pool)
            .await
            .map_err(|e| Self::map_err("save", e))?;

        let mut stored = record.clone();
        stored.created_at = created_at;
        stored.updated_at = updated_at;
        Ok(stored)
    }

    async fn get_by_id(&self, object_id: &str) -> Result<Record> {
        if object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(SELECT_RECORDS);
        qb.push(" WHERE object_id = ").push_bind(object_id);
        let row = qb
            .build()
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| Self::map_err("get_by_id", e))?
            .ok_or_else(|| Error::from(Kind::ObjectNotFound))?;
        let rec = Self::decode_record(&row)?;
        if rec.status == LifecycleState::Deleted {
            return Err(Kind::ObjectNotFound.into());
        }
        Ok(rec)
    }

    async fn get_by_key(&self, key: &str) -> Result<Record> {
        if key.is_empty() {
            return Err(Kind::InvalidKey.into());
        }
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(SELECT_RECORDS);
        qb.push(" WHERE storage_key = ").push_bind(key);
        let row = qb
            .build()
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| Self::map_err("get_by_key", e))?
            .ok_or_else(|| Error::from(Kind::ObjectNotFound))?;
        let rec = Self::decode_record(&row)?;
        if rec.status == LifecycleState::Deleted {
            return Err(Kind::ObjectNotFound.into());
        }
        Ok(rec)
    }

    async fn find(&self, filter: &Filter) -> Result<Vec<Record>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(SELECT_RECORDS);
        qb.push(" WHERE TRUE");

        if !filter.object_id.is_empty() {
            qb.push(" AND object_id = ").push_bind(&filter.object_id);
        }
        if !filter.key.is_empty() {
            qb.push(" AND storage_key = ").push_bind(&filter.key);
        }
        if !filter.namespace.is_empty() {
            qb.push(" AND (namespace = ")
                .push_bind(&filter.namespace)
                .push(" OR namespace LIKE ")
                .push_bind(format!("{}/%", filter.namespace))
                .push(")");
        }
        if !filter.owner_id.is_empty() {
            qb.push(" AND owner_id = ").push_bind(&filter.owner_id);
        }
        if !filter.mime_type.is_empty() {
            qb.push(" AND mime_type = ").push_bind(&filter.mime_type);
        }
        if !filter.original_filename.is_empty() {
            qb.push(" AND original_filename = ")
                .push_bind(&filter.original_filename);
        }
        if let Some(status) = filter.status {
            qb.push(" AND status = ").push_bind(status.as_str());
        }
        if !filter.provider.is_empty() {
            qb.push(" AND provider = ").push_bind(&filter.provider);
        }
        if !filter.providers.is_empty() {
            qb.push(" AND provider IN (");
            let mut sep = qb.separated(", ");
            for p in &filter.providers {
                sep.push_bind(p);
            }
            sep.push_unseparated(")");
        }
        if let Some(after) = filter.created_after {
            qb.push(" AND created_at >= ").push_bind(after);
        }
        if let Some(before) = filter.created_before {
            qb.push(" AND created_at <= ").push_bind(before);
        }
        if let Some(before) = filter.updated_before {
            qb.push(" AND updated_at <= ").push_bind(before);
        }
        if let Some(before) = filter.deleted_before {
            qb.push(" AND deleted_at IS NOT NULL AND deleted_at <= ")
                .push_bind(before);
        }
        if let Some(before) = filter.expires_before {
            qb.push(" AND expires_at IS NOT NULL AND expires_at <= ")
                .push_bind(before);
        }
        if filter.exclude_locked {
            qb.push(" AND legal_hold = FALSE AND (retention_until IS NULL OR retention_until <= ")
                .push_bind(Utc::now())
                .push(")");
        }
        if !filter.metadata.is_empty() {
            qb.push(" AND metadata @> ").push_bind(Json(&filter.metadata));
        }

        let limit = if filter.limit == 0 {
            100i64
        } else {
            i64::try_from(filter.limit.min(1000)).unwrap_or(1000)
        };
        let offset = i64::try_from(filter.offset).unwrap_or(0);
        qb.push(" ORDER BY created_at DESC LIMIT ")
            .push_bind(limit)
            .push(" OFFSET ")
            .push_bind(offset);

        let rows = qb
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Self::map_err("find", e))?;
        rows.iter().map(Self::decode_record).collect()
    }

    async fn update_status(&self, object_id: &str, status: LifecycleState) -> Result<()> {
        if object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let now = Utc::now();
        let res = if status == LifecycleState::Deleted {
            sqlx::query(
                "UPDATE blobkit_records SET status = $1, updated_at = $2, deleted_at = $3 WHERE object_id = $4",
            )
            .bind(status.as_str())
            .bind(now)
            .bind(now)
            .bind(object_id)
            .execute(&self.pool)
            .await
        } else {
            sqlx::query(
                "UPDATE blobkit_records SET status = $1, updated_at = $2 WHERE object_id = $3",
            )
            .bind(status.as_str())
            .bind(now)
            .bind(object_id)
            .execute(&self.pool)
            .await
        }
        .map_err(|e| Self::map_err("update_status", e))?;
        if res.rows_affected() == 0 {
            return Err(Kind::ObjectNotFound.into());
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
        let res = sqlx::query(
            "UPDATE blobkit_records SET metadata = $1, updated_at = $2 WHERE object_id = $3",
        )
        .bind(Json(&metadata))
        .bind(Utc::now())
        .bind(object_id)
        .execute(&self.pool)
        .await
        .map_err(|e| Self::map_err("update_metadata", e))?;
        if res.rows_affected() == 0 {
            return Err(Kind::ObjectNotFound.into());
        }
        Ok(())
    }

    async fn update_filename(&self, object_id: &str, new_filename: &str) -> Result<()> {
        if object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let res = sqlx::query(
            "UPDATE blobkit_records SET original_filename = $1, updated_at = $2 WHERE object_id = $3",
        )
        .bind(new_filename)
        .bind(Utc::now())
        .bind(object_id)
        .execute(&self.pool)
        .await
        .map_err(|e| Self::map_err("update_filename", e))?;
        if res.rows_affected() == 0 {
            return Err(Kind::ObjectNotFound.into());
        }
        Ok(())
    }

    async fn delete(&self, object_id: &str) -> Result<()> {
        self.update_status(object_id, LifecycleState::Deleted).await
    }

    async fn hard_delete(&self, object_id: &str) -> Result<()> {
        if object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let res = sqlx::query("DELETE FROM blobkit_records WHERE object_id = $1")
            .bind(object_id)
            .execute(&self.pool)
            .await
            .map_err(|e| Self::map_err("hard_delete", e))?;
        if res.rows_affected() == 0 {
            return Err(Kind::ObjectNotFound.into());
        }
        Ok(())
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
        let cap = if limit == 0 {
            100i64
        } else {
            i64::try_from(limit).unwrap_or(100)
        };
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(SELECT_RECORDS);
        qb.push(" WHERE status = ")
            .push_bind(LifecycleState::Committed.as_str())
            .push(" AND expires_at IS NOT NULL AND expires_at <= ")
            .push_bind(before)
            .push(" AND legal_hold = FALSE AND (retention_until IS NULL OR retention_until <= ")
            .push_bind(before)
            .push(")");
        if !providers.is_empty() {
            qb.push(" AND provider IN (");
            let mut sep = qb.separated(", ");
            for p in providers {
                sep.push_bind(p);
            }
            sep.push_unseparated(")");
        }
        qb.push(" ORDER BY expires_at ASC LIMIT ").push_bind(cap);
        let rows = qb
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Self::map_err("find_expired_by_providers", e))?;
        rows.iter().map(Self::decode_record).collect()
    }

    async fn get_by_ids_including_deleted(&self, object_ids: &[String]) -> Result<Vec<Record>> {
        let clean = dedupe_non_empty(object_ids);
        let mut out = Vec::with_capacity(clean.len());
        for chunk in clean.chunks(BATCH_CHUNK) {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(SELECT_RECORDS);
            qb.push(" WHERE object_id IN (");
            let mut sep = qb.separated(", ");
            for id in chunk {
                sep.push_bind(id);
            }
            sep.push_unseparated(")");
            let rows = qb
                .build()
                .fetch_all(&self.pool)
                .await
                .map_err(|e| Self::map_err("get_by_ids_including_deleted", e))?;
            for row in &rows {
                out.push(Self::decode_record(row)?);
            }
        }
        Ok(out)
    }

    async fn get_by_keys(&self, keys: &[String]) -> Result<Vec<Record>> {
        let clean = dedupe_non_empty(keys);
        let mut out = Vec::with_capacity(clean.len());
        for chunk in clean.chunks(BATCH_CHUNK) {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(SELECT_RECORDS);
            qb.push(" WHERE status <> ")
                .push_bind(LifecycleState::Deleted.as_str())
                .push(" AND storage_key IN (");
            let mut sep = qb.separated(", ");
            for k in chunk {
                sep.push_bind(k);
            }
            sep.push_unseparated(")");
            let rows = qb
                .build()
                .fetch_all(&self.pool)
                .await
                .map_err(|e| Self::map_err("get_by_keys", e))?;
            for row in &rows {
                out.push(Self::decode_record(row)?);
            }
        }
        Ok(out)
    }

    async fn hard_delete_batch_conditionally(
        &self,
        only_not_committed_ids: &[String],
        committed_ids: &[String],
    ) -> Result<u64> {
        let not_committed = dedupe_non_empty(only_not_committed_ids);
        let committed = dedupe_non_empty(committed_ids);
        if not_committed.is_empty() && committed.is_empty() {
            return Ok(0);
        }
        let now = Utc::now();
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| Self::map_err("begin_tx", e))?;
        let mut total = 0u64;

        for chunk in not_committed.chunks(BATCH_CHUNK) {
            let mut qb: QueryBuilder<Postgres> =
                QueryBuilder::new("DELETE FROM blobkit_records WHERE status <> ");
            qb.push_bind(LifecycleState::Committed.as_str())
                .push(" AND legal_hold = FALSE AND (retention_until IS NULL OR retention_until <= ")
                .push_bind(now)
                .push(") AND object_id IN (");
            let mut sep = qb.separated(", ");
            for id in chunk {
                sep.push_bind(id);
            }
            sep.push_unseparated(")");
            let res = qb
                .build()
                .execute(&mut *tx)
                .await
                .map_err(|e| Self::map_err("hard_delete_batch", e))?;
            total = total.saturating_add(res.rows_affected());
        }

        for chunk in committed.chunks(BATCH_CHUNK) {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                "DELETE FROM blobkit_records WHERE legal_hold = FALSE AND (retention_until IS NULL OR retention_until <= ",
            );
            qb.push_bind(now).push(") AND object_id IN (");
            let mut sep = qb.separated(", ");
            for id in chunk {
                sep.push_bind(id);
            }
            sep.push_unseparated(")");
            let res = qb
                .build()
                .execute(&mut *tx)
                .await
                .map_err(|e| Self::map_err("hard_delete_batch", e))?;
            total = total.saturating_add(res.rows_affected());
        }

        tx.commit()
            .await
            .map_err(|e| Self::map_err("commit_tx", e))?;
        Ok(total)
    }

    async fn find_committed_after(
        &self,
        after_object_id: &str,
        limit: usize,
    ) -> Result<Vec<Record>> {
        let cap = if limit == 0 {
            1000i64
        } else {
            i64::try_from(limit).unwrap_or(1000)
        };
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(SELECT_RECORDS);
        qb.push(" WHERE status = ")
            .push_bind(LifecycleState::Committed.as_str())
            .push(" AND object_id > ")
            .push_bind(after_object_id)
            .push(" ORDER BY object_id ASC LIMIT ")
            .push_bind(cap);
        let rows = qb
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Self::map_err("find_committed_after", e))?;
        rows.iter().map(Self::decode_record).collect()
    }

    async fn save_session(&self, session: &UploadSession) -> Result<UploadSession> {
        if session.id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let now = Utc::now();
        let created_at = if session.created_at.timestamp() == 0
            && session.created_at.timestamp_subsec_nanos() == 0
        {
            now
        } else {
            session.created_at
        };
        let sql = "INSERT INTO blobkit_sessions (
                session_id, object_id, storage_key, bucket, provider, upload_id,
                part_size, total_size, status, parts, expires_at, created_at
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
            ON CONFLICT (session_id) DO UPDATE SET
                object_id = EXCLUDED.object_id,
                storage_key = EXCLUDED.storage_key,
                bucket = EXCLUDED.bucket,
                provider = EXCLUDED.provider,
                upload_id = EXCLUDED.upload_id,
                part_size = EXCLUDED.part_size,
                total_size = EXCLUDED.total_size,
                status = EXCLUDED.status,
                parts = EXCLUDED.parts,
                expires_at = EXCLUDED.expires_at";
        sqlx::query(sql)
            .bind(&session.id)
            .bind(&session.object_id)
            .bind(&session.key)
            .bind(&session.bucket)
            .bind(&session.provider)
            .bind(&session.upload_id)
            .bind(session.part_size)
            .bind(session.total_size)
            .bind(session.status.as_str())
            .bind(Json(&session.parts))
            .bind(session.expires_at)
            .bind(created_at)
            .execute(&self.pool)
            .await
            .map_err(|e| Self::map_err("save_session", e))?;

        let mut stored = session.clone();
        stored.created_at = created_at;
        Ok(stored)
    }

    async fn get_session(&self, session_id: &str) -> Result<UploadSession> {
        if session_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(SELECT_SESSIONS);
        qb.push(" WHERE session_id = ").push_bind(session_id);
        let row = qb
            .build()
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| Self::map_err("get_session", e))?
            .ok_or_else(|| Error::from(Kind::SessionNotFound))?;
        let sess = Self::decode_session(&row)?;
        if sess.status == SessionState::Aborted {
            return Err(Kind::SessionNotFound.into());
        }
        Ok(sess)
    }

    async fn delete_session(&self, session_id: &str) -> Result<()> {
        if session_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let res = sqlx::query("DELETE FROM blobkit_sessions WHERE session_id = $1")
            .bind(session_id)
            .execute(&self.pool)
            .await
            .map_err(|e| Self::map_err("delete_session", e))?;
        if res.rows_affected() == 0 {
            return Err(Kind::SessionNotFound.into());
        }
        Ok(())
    }

    async fn find_stale_sessions(
        &self,
        before: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<UploadSession>> {
        let cap = if limit == 0 {
            100i64
        } else {
            i64::try_from(limit).unwrap_or(100)
        };
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(SELECT_SESSIONS);
        qb.push(" WHERE status = ")
            .push_bind(SessionState::Active.as_str())
            .push(" AND expires_at <= ")
            .push_bind(before)
            .push(" ORDER BY expires_at ASC LIMIT ")
            .push_bind(cap);
        let rows = qb
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Self::map_err("find_stale_sessions", e))?;
        rows.iter().map(Self::decode_session).collect()
    }

    async fn close(&self) -> Result<()> {
        self.pool.close().await;
        Ok(())
    }
}
