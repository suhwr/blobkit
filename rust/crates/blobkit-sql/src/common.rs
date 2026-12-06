//! Shared SQL query constants, filter clauses, and batch helpers shared by SQLite & Postgres.

use std::collections::HashSet;

use blobkit_core::registry::Filter;
use sqlx::{Database, Encode, QueryBuilder, Type};

pub const SELECT_RECORDS: &str = "SELECT object_id, namespace, owner_id, storage_key, bucket, provider, \
    mime_type, size, checksum_sha256, etag, original_filename, \
    visibility, status, metadata, retention_until, expires_at, \
    legal_hold, client_checksum, created_at, updated_at, deleted_at \
    FROM blobkit_records";

pub const SELECT_SESSIONS: &str = "SELECT session_id, object_id, storage_key, bucket, provider, upload_id, \
    part_size, total_size, status, parts, expires_at, created_at \
    FROM blobkit_sessions";

pub const BATCH_CHUNK: usize = 500;

/// Deduplicates IDs while preserving original order and skipping empty entries.
#[must_use]
pub fn dedupe_non_empty(ids: &[String]) -> Vec<String> {
    let mut seen = HashSet::with_capacity(ids.len());
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        if !id.is_empty() && seen.insert(id.as_str()) {
            out.push(id.clone());
        }
    }
    out
}

/// Appends the dialect-independent string/enum filter predicates shared by SQLite and Postgres.
pub fn push_common_filter_clauses<DB>(qb: &mut QueryBuilder<DB>, filter: &Filter)
where
    DB: Database,
    for<'q> String: Encode<'q, DB> + Type<DB>,
    for<'q> &'q str: Encode<'q, DB> + Type<DB>,
{
    if !filter.object_id.is_empty() {
        qb.push(" AND object_id = ").push_bind(filter.object_id.clone());
    }
    if !filter.key.is_empty() {
        qb.push(" AND storage_key = ").push_bind(filter.key.clone());
    }
    if !filter.namespace.is_empty() {
        qb.push(" AND (namespace = ")
            .push_bind(filter.namespace.clone())
            .push(" OR namespace LIKE ")
            .push_bind(format!("{}/%", filter.namespace))
            .push(")");
    }
    if !filter.owner_id.is_empty() {
        qb.push(" AND owner_id = ").push_bind(filter.owner_id.clone());
    }
    if !filter.mime_type.is_empty() {
        qb.push(" AND mime_type = ").push_bind(filter.mime_type.clone());
    }
    if !filter.original_filename.is_empty() {
        qb.push(" AND original_filename = ")
            .push_bind(filter.original_filename.clone());
    }
    if let Some(status) = filter.status {
        qb.push(" AND status = ").push_bind(status.as_str().to_owned());
    }
    if !filter.provider.is_empty() {
        qb.push(" AND provider = ").push_bind(filter.provider.clone());
    }
    if !filter.providers.is_empty() {
        qb.push(" AND provider IN (");
        let mut sep = qb.separated(", ");
        for p in &filter.providers {
            sep.push_bind(p.clone());
        }
        sep.push_unseparated(")");
    }
}
