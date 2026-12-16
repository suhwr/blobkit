//! SQLite-backed [`MetadataStore`] (`registry/sqlite`, `registry/sql`).
//!
//! Uses strictly parameterized queries (`sqlx::QueryBuilder`), chunked batch operations (500),
//! atomic transactions for conditional batch purge, and Go-compatible schema & timestamps.

use std::collections::BTreeMap;

use async_trait::async_trait;
use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::object::{CompletedPart, LifecycleState, Visibility};
use blobkit_core::registry::{Filter, MetadataStore, Record, SessionState, UploadSession};
use chrono::{DateTime, Utc};
use sqlx::{QueryBuilder, Row, Sqlite, SqlitePool, sqlite::SqliteRow};

use crate::common::{
    BATCH_CHUNK, SELECT_RECORDS, SELECT_SESSIONS, dedupe_non_empty, push_common_filter_clauses,
};
use crate::schema::auto_migrate_sqlite;
use crate::time_compat::{format_sqlite_ts, parse_sqlite_opt_ts, parse_sqlite_ts};

/// SQLite implementation of [`MetadataStore`].
#[derive(Debug, Clone)]
pub struct SqliteRegistry {
    pool: SqlitePool,
}

impl SqliteRegistry {
    /// Wraps an existing `SqlitePool`.
    #[must_use]
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    /// Connects to a SQLite URL (e.g. `"sqlite::memory:"` or `"sqlite://path.db?mode=rwc"`),
    /// applies Go-compatible migrations, and returns a ready [`SqliteRegistry`].
    pub async fn connect_and_migrate(url: &str) -> Result<Self> {
        let pool = SqlitePool::connect(url)
            .await
            .map_err(|e| Error::new(Kind::Other, format!("sqlite connect failed: {e}")))?;
        auto_migrate_sqlite(&pool).await?;
        Ok(Self { pool })
    }

    #[must_use]
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    fn map_err(op: &str, err: sqlx::Error) -> Error {
        Error::new(Kind::Other, format!("sqlite {op}: {err}"))
    }

    fn decode_record(row: &SqliteRow) -> Result<Record> {
        let vis_str: String = row.try_get("visibility").map_err(|e| Self::map_err("scan", e))?;
        let status_str: String = row.try_get("status").map_err(|e| Self::map_err("scan", e))?;
        let meta_raw: Option<String> =
            row.try_get("metadata").map_err(|e| Self::map_err("scan", e))?;
        let legal_hold_i64: i64 = row.try_get("legal_hold").map_err(|e| Self::map_err("scan", e))?;
        let created_raw: String = row.try_get("created_at").map_err(|e| Self::map_err("scan", e))?;
        let updated_raw: String = row.try_get("updated_at").map_err(|e| Self::map_err("scan", e))?;
        let retention_raw: Option<String> = row
            .try_get("retention_until")
            .map_err(|e| Self::map_err("scan", e))?;
        let expires_raw: Option<String> = row
            .try_get("expires_at")
            .map_err(|e| Self::map_err("scan", e))?;
        let deleted_raw: Option<String> = row
            .try_get("deleted_at")
            .map_err(|e| Self::map_err("scan", e))?;

        let metadata: BTreeMap<String, String> = match meta_raw.as_deref().map(str::trim) {
            None | Some("" | "{}" | "null") => BTreeMap::new(),
            Some(s) => serde_json::from_str(s).unwrap_or_default(),
        };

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
            retention_until: parse_sqlite_opt_ts(retention_raw)?,
            expires_at: parse_sqlite_opt_ts(expires_raw)?,
            legal_hold: legal_hold_i64 != 0,
            client_checksum: row
                .try_get("client_checksum")
                .map_err(|e| Self::map_err("scan", e))?,
            created_at: parse_sqlite_ts(&created_raw)?,
            updated_at: parse_sqlite_ts(&updated_raw)?,
            deleted_at: parse_sqlite_opt_ts(deleted_raw)?,
        })
    }

    fn decode_session(row: &SqliteRow) -> Result<UploadSession> {
        let status_str: String = row.try_get("status").map_err(|e| Self::map_err("scan_session", e))?;
        let parts_raw: Option<String> = row
            .try_get("parts")
            .map_err(|e| Self::map_err("scan_session", e))?;
        let expires_raw: String = row
            .try_get("expires_at")
            .map_err(|e| Self::map_err("scan_session", e))?;
        let created_raw: String = row
            .try_get("created_at")
            .map_err(|e| Self::map_err("scan_session", e))?;
        let parts: Vec<CompletedPart> = match parts_raw.as_deref().map(str::trim) {
            None | Some("" | "[]" | "null") => Vec::new(),
            Some(s) => serde_json::from_str(s).unwrap_or_default(),
        };
        Ok(UploadSession {
            id: row.try_get("session_id").map_err(|e| Self::map_err("scan_session", e))?,
            object_id: row.try_get("object_id").map_err(|e| Self::map_err("scan_session", e))?,
            key: row.try_get("storage_key").map_err(|e| Self::map_err("scan_session", e))?,
            bucket: row.try_get("bucket").map_err(|e| Self::map_err("scan_session", e))?,
            provider: row.try_get("provider").map_err(|e| Self::map_err("scan_session", e))?,
            upload_id: row.try_get("upload_id").map_err(|e| Self::map_err("scan_session", e))?,
            part_size: row.try_get("part_size").map_err(|e| Self::map_err("scan_session", e))?,
            total_size: row.try_get("total_size").map_err(|e| Self::map_err("scan_session", e))?,
            parts,
            expires_at: parse_sqlite_ts(&expires_raw)?,
            created_at: parse_sqlite_ts(&created_raw)?,
            status: SessionState::parse(&status_str).unwrap_or(SessionState::Active),
        })
    }
}

#[async_trait]
impl MetadataStore for SqliteRegistry {
    async fn save(&self, record: &Record) -> Result<Record> {
        if record.object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let meta_json = if record.metadata.is_empty() {
            "{}".to_owned()
        } else {
            serde_json::to_string(&record.metadata)
                .map_err(|e| Error::new(Kind::Other, format!("marshal metadata: {e}")))?
        };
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
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (object_id) DO UPDATE SET
                namespace = excluded.namespace,
                owner_id = excluded.owner_id,
                storage_key = excluded.storage_key,
                bucket = excluded.bucket,
                provider = excluded.provider,
                mime_type = excluded.mime_type,
                size = excluded.size,
                checksum_sha256 = excluded.checksum_sha256,
                etag = excluded.etag,
                original_filename = excluded.original_filename,
                visibility = excluded.visibility,
                status = excluded.status,
                metadata = excluded.metadata,
                retention_until = excluded.retention_until,
                expires_at = excluded.expires_at,
                legal_hold = excluded.legal_hold,
                client_checksum = excluded.client_checksum,
                updated_at = excluded.updated_at,
                deleted_at = excluded.deleted_at";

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
            .bind(&meta_json)
            .bind(record.retention_until.map(format_sqlite_ts))
            .bind(record.expires_at.map(format_sqlite_ts))
            .bind(if record.legal_hold { 1i64 } else { 0i64 })
            .bind(&record.client_checksum)
            .bind(format_sqlite_ts(created_at))
            .bind(format_sqlite_ts(updated_at))
            .bind(record.deleted_at.map(format_sqlite_ts))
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
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(SELECT_RECORDS);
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
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(SELECT_RECORDS);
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
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(SELECT_RECORDS);
        qb.push(" WHERE 1=1");

        push_common_filter_clauses(&mut qb, filter);
        if let Some(after) = filter.created_after {
            qb.push(" AND created_at >= ")
                .push_bind(format_sqlite_ts(after));
        }
        if let Some(before) = filter.created_before {
            qb.push(" AND created_at <= ")
                .push_bind(format_sqlite_ts(before));
        }
        if let Some(before) = filter.updated_before {
            qb.push(" AND updated_at <= ")
                .push_bind(format_sqlite_ts(before));
        }
        if let Some(before) = filter.deleted_before {
            qb.push(" AND deleted_at IS NOT NULL AND deleted_at <= ")
                .push_bind(format_sqlite_ts(before));
        }
        if let Some(before) = filter.expires_before {
            qb.push(" AND expires_at IS NOT NULL AND expires_at <= ")
                .push_bind(format_sqlite_ts(before));
        }
        if filter.exclude_locked {
            let now_str = format_sqlite_ts(Utc::now());
            qb.push(" AND legal_hold = 0 AND (retention_until IS NULL OR retention_until <= ")
                .push_bind(now_str)
                .push(")");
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

        let mut results = Vec::with_capacity(rows.len());
        for row in &rows {
            let rec = Self::decode_record(row)?;
            if !filter.metadata.is_empty()
                && !filter
                    .metadata
                    .iter()
                    .all(|(k, v)| rec.metadata.get(k) == Some(v))
            {
                continue;
            }
            results.push(rec);
        }
        Ok(results)
    }

    async fn update_status(&self, object_id: &str, status: LifecycleState) -> Result<()> {
        if object_id.is_empty() {
            return Err(Kind::InvalidId.into());
        }
        let now = format_sqlite_ts(Utc::now());
        let res = if status == LifecycleState::Deleted {
            sqlx::query(
                "UPDATE blobkit_records SET status = ?, updated_at = ?, deleted_at = ? WHERE object_id = ?",
            )
            .bind(status.as_str())
            .bind(&now)
            .bind(&now)
            .bind(object_id)
            .execute(&self.pool)
            .await
        } else {
            sqlx::query("UPDATE blobkit_records SET status = ?, updated_at = ? WHERE object_id = ?")
                .bind(status.as_str())
                .bind(&now)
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
        let meta_json = if metadata.is_empty() {
            "{}".to_owned()
        } else {
            serde_json::to_string(&metadata)
                .map_err(|e| Error::new(Kind::Other, format!("marshal metadata: {e}")))?
        };
        let res = sqlx::query(
            "UPDATE blobkit_records SET metadata = ?, updated_at = ? WHERE object_id = ?",
        )
        .bind(&meta_json)
        .bind(format_sqlite_ts(Utc::now()))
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
            "UPDATE blobkit_records SET original_filename = ?, updated_at = ? WHERE object_id = ?",
        )
        .bind(new_filename)
        .bind(format_sqlite_ts(Utc::now()))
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
        let res = sqlx::query("DELETE FROM blobkit_records WHERE object_id = ?")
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
        let ts = format_sqlite_ts(before);
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(SELECT_RECORDS);
        qb.push(" WHERE status = ")
            .push_bind(LifecycleState::Committed.as_str())
            .push(" AND expires_at IS NOT NULL AND expires_at <= ")
            .push_bind(ts.clone())
            .push(" AND legal_hold = 0 AND (retention_until IS NULL OR retention_until <= ")
            .push_bind(ts)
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
            let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(SELECT_RECORDS);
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
            let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(SELECT_RECORDS);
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
        let now_str = format_sqlite_ts(Utc::now());
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| Self::map_err("begin_tx", e))?;
        let mut total = 0u64;

        for chunk in not_committed.chunks(BATCH_CHUNK) {
            let mut qb: QueryBuilder<Sqlite> =
                QueryBuilder::new("DELETE FROM blobkit_records WHERE status <> ");
            qb.push_bind(LifecycleState::Committed.as_str())
                .push(" AND legal_hold = 0 AND (retention_until IS NULL OR retention_until <= ")
                .push_bind(now_str.clone())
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
            let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
                "DELETE FROM blobkit_records WHERE legal_hold = 0 AND (retention_until IS NULL OR retention_until <= ",
            );
            qb.push_bind(now_str.clone())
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
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(SELECT_RECORDS);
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
        let parts_json = serde_json::to_string(&session.parts)
            .map_err(|e| Error::new(Kind::Other, format!("marshal session parts: {e}")))?;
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
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (session_id) DO UPDATE SET
                object_id = excluded.object_id,
                storage_key = excluded.storage_key,
                bucket = excluded.bucket,
                provider = excluded.provider,
                upload_id = excluded.upload_id,
                part_size = excluded.part_size,
                total_size = excluded.total_size,
                status = excluded.status,
                parts = excluded.parts,
                expires_at = excluded.expires_at";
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
            .bind(&parts_json)
            .bind(format_sqlite_ts(session.expires_at))
            .bind(format_sqlite_ts(created_at))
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
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(SELECT_SESSIONS);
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
        let res = sqlx::query("DELETE FROM blobkit_sessions WHERE session_id = ?")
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
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(SELECT_SESSIONS);
        qb.push(" WHERE status = ")
            .push_bind(SessionState::Active.as_str())
            .push(" AND expires_at <= ")
            .push_bind(format_sqlite_ts(before))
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
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(SELECT_SESSIONS);
        qb.push(" WHERE status = ")
            .push_bind(SessionState::Active.as_str())
            .push(" AND expires_at <= ")
            .push_bind(format_sqlite_ts(before));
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
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(SELECT_SESSIONS);
        qb.push(" WHERE status IN (")
            .push_bind(SessionState::Committed.as_str())
            .push(", ")
            .push_bind(SessionState::Aborted.as_str())
            .push(") AND expires_at <= ")
            .push_bind(format_sqlite_ts(before))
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
