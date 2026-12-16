//! PostgreSQL-backed [`MetadataStore`] (`registry/postgres`, `registry/sql`).
//!
//! Uses native `TIMESTAMPTZ`, `JSONB`, parameterized `$1..$N` queries via `sqlx::QueryBuilder`,
//! chunked batching, and atomic transactions for conditional batch hard deletes.

use std::collections::BTreeMap;

use async_trait::async_trait;
use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::object::{CompletedPart, LifecycleState, Visibility};
use blobkit_core::registry::{Filter, MetadataStore, Record, SessionState, UploadSession};
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, QueryBuilder, Row, postgres::PgRow, types::Json};

use crate::common::{
    BATCH_CHUNK, SELECT_RECORDS, SELECT_SESSIONS, dedupe_non_empty, push_common_filter_clauses,
};
use crate::schema::auto_migrate_postgres;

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

    fn decode_metadata_value(raw: Option<serde_json::Value>) -> BTreeMap<String, String> {
        // Go `scanRecord` (`registry/sql/store.go:988-993`) reads the column as text and keeps
        // the map only when `json.Unmarshal` into `map[string]string` succeeds: SQL NULL, `{}`,
        // JSON `null` (written by older Go versions), non-objects and non-string values all
        // decode to an empty map instead of failing the row.
        raw.and_then(|v| serde_json::from_value::<BTreeMap<String, String>>(v).ok())
            .unwrap_or_default()
    }

    fn decode_parts_value(raw: Option<serde_json::Value>) -> Vec<CompletedPart> {
        // Go `scanSession` (`registry/sql/store.go:862-864`, `921-923`) writes `json.Marshal(nil)`
        // as JSON `null` and ignores unmarshal errors, decoding NULL/null/malformed values to empty.
        raw.and_then(|v| serde_json::from_value::<Vec<CompletedPart>>(v).ok())
            .unwrap_or_default()
    }

    fn decode_record(row: &PgRow) -> Result<Record> {
        let vis_str: String = row.try_get("visibility").map_err(|e| Self::map_err("scan", e))?;
        let status_str: String = row.try_get("status").map_err(|e| Self::map_err("scan", e))?;
        let meta_raw: Option<Json<serde_json::Value>> =
            row.try_get("metadata").map_err(|e| Self::map_err("scan", e))?;
        let metadata = Self::decode_metadata_value(meta_raw.map(|Json(v)| v));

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
            visibility: Visibility::parse(&vis_str).unwrap_or(Visibility::Private),
            status: LifecycleState::parse(&status_str).unwrap_or(LifecycleState::Pending),
            metadata,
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
        let parts_raw: Option<Json<serde_json::Value>> = row
            .try_get("parts")
            .map_err(|e| Self::map_err("scan_session", e))?;
        let parts = Self::decode_parts_value(parts_raw.map(|Json(v)| v));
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
            parts,
            expires_at: row
                .try_get("expires_at")
                .map_err(|e| Self::map_err("scan_session", e))?,
            created_at: row
                .try_get("created_at")
                .map_err(|e| Self::map_err("scan_session", e))?,
            status: SessionState::parse(&status_str).unwrap_or(SessionState::Active),
        })
    }

    /// Builds the parameterized PostgreSQL `find` query for `filter` (exposed for dialect tests).
    #[must_use]
    pub fn build_find_query(filter: &Filter) -> QueryBuilder<Postgres> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(SELECT_RECORDS);
        qb.push(" WHERE TRUE");
        push_common_filter_clauses(&mut qb, filter);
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
            qb.push(" AND metadata @> ").push_bind(Json(filter.metadata.clone()));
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
        qb
    }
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
        let mut qb = Self::build_find_query(filter);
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

    async fn find_stale_sessions_for_providers(
        &self,
        before: DateTime<Utc>,
        providers: &[String],
        include_empty_provider: bool,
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
            .push_bind(before);
        if !providers.is_empty() {
            qb.push(" AND provider IN (");
            let mut sep = qb.separated(", ");
            for p in providers {
                sep.push_bind(p.clone());
            }
            if include_empty_provider {
                sep.push_bind(String::new());
            }
            sep.push_unseparated(")");
        }
        qb.push(" ORDER BY expires_at ASC LIMIT ").push_bind(cap);
        let rows = qb
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Self::map_err("find_stale_sessions_for_providers", e))?;
        rows.iter().map(Self::decode_session).collect()
    }
    async fn find_stale_terminal_sessions(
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
        qb.push(" WHERE status IN (")
            .push_bind(SessionState::Committed.as_str())
            .push(", ")
            .push_bind(SessionState::Aborted.as_str())
            .push(") AND expires_at <= ")
            .push_bind(before)
            .push(" ORDER BY expires_at ASC LIMIT ")
            .push_bind(cap);
        let rows = qb
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Self::map_err("find_stale_terminal_sessions", e))?;
        rows.iter().map(Self::decode_session).collect()
    }
    async fn close(&self) -> Result<()> {
        self.pool.close().await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::POSTGRES_MIGRATIONS;

    #[test]
    fn postgres_find_query_uses_numbered_placeholders_and_jsonb_contains() {
        let mut meta = BTreeMap::new();
        meta.insert("tenant".into(), "acme".into());
        let filter = Filter {
            namespace: "avatars".into(),
            status: Some(LifecycleState::Committed),
            providers: vec!["s3".into(), "r2".into()],
            exclude_locked: true,
            metadata: meta,
            limit: 50,
            offset: 10,
            ..Filter::default()
        };
        let qb = PostgresRegistry::build_find_query(&filter);
        let sql_str = qb.sql();
        let sql = sql_str.as_str();
        assert!(sql.contains("namespace = $1 OR namespace LIKE $2"), "{sql}");
        assert!(sql.contains("status = $3"), "{sql}");
        assert!(sql.contains("provider IN ($4, $5)"), "{sql}");
        assert!(sql.contains("legal_hold = FALSE"), "{sql}");
        assert!(sql.contains("metadata @> $7"), "{sql}");
        assert!(sql.contains("LIMIT $8 OFFSET $9"), "{sql}");
    }

    #[test]
    fn postgres_schema_matches_go_tables_and_indexes() {
        let full = POSTGRES_MIGRATIONS.join("\n");
        assert!(full.contains("CREATE TABLE IF NOT EXISTS blobkit_records"));
        assert!(full.contains("CREATE TABLE IF NOT EXISTS blobkit_sessions"));
        assert!(full.contains("JSONB"));
        assert!(full.contains("TIMESTAMP WITH TIME ZONE"));
        assert!(full.contains("idx_blobkit_records_status_expires"));
    }

    #[test]
    fn postgres_decoders_handle_null_empty_and_partial_go_json() {
        // Production Go rows: JSON `null`, SQL `NULL`, `{}`, non-object, non-string values
        assert!(PostgresRegistry::decode_metadata_value(None).is_empty());
        assert!(PostgresRegistry::decode_metadata_value(Some(serde_json::Value::Null)).is_empty());
        assert!(PostgresRegistry::decode_metadata_value(Some(serde_json::json!({}))).is_empty());
        assert!(PostgresRegistry::decode_metadata_value(Some(serde_json::json!([]))).is_empty());
        assert!(
            PostgresRegistry::decode_metadata_value(Some(serde_json::json!({"n": 123}))).is_empty()
        );
        let ok = PostgresRegistry::decode_metadata_value(Some(
            serde_json::json!({"tenant": "shiro", "env": "prod"}),
        ));
        assert_eq!(ok.get("tenant").map(String::as_str), Some("shiro"));
        assert_eq!(ok.get("env").map(String::as_str), Some("prod"));

        // Go session parts: JSON `null` (nil slice), SQL `NULL`, `[]`, valid array, partial fields
        assert!(PostgresRegistry::decode_parts_value(None).is_empty());
        assert!(PostgresRegistry::decode_parts_value(Some(serde_json::Value::Null)).is_empty());
        assert!(PostgresRegistry::decode_parts_value(Some(serde_json::json!([]))).is_empty());
        assert!(PostgresRegistry::decode_parts_value(Some(serde_json::json!({}))).is_empty());
        let parts = PostgresRegistry::decode_parts_value(Some(serde_json::json!([
            {"part_number": 1, "etag": "\"e1\"", "size": 5242880},
            {"part_number": 2}
        ])));
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].part_number, 1);
        assert_eq!(parts[0].etag, "\"e1\"");
        assert_eq!(parts[0].size, 5_242_880);
        assert_eq!(parts[1].part_number, 2);
        assert_eq!(parts[1].etag, "");
        assert_eq!(parts[1].size, 0);
    }
}
