//! Conformance and Go-schema interoperability tests for `MemoryRegistry` and `SqliteRegistry`.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use blobkit::store::MemoryRegistry;
use blobkit::store::sql::{SqliteRegistry, sqlx};
use blobkit::testutil::run_registry_contract;
use blobkit::{LifecycleState, MetadataStore, Visibility};

#[tokio::test]
async fn memory_registry_passes_contract() {
    let reg = MemoryRegistry::new();
    run_registry_contract(&reg).await;
    reg.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_registry_passes_contract() {
    let reg = SqliteRegistry::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    run_registry_contract(&reg).await;
    reg.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_registry_reads_go_written_rows_and_timestamps() {
    // Simulates rows written directly by Go `registry/sql` (space-separated UTC timestamps,
    // integer legal_hold, JSON metadata text, exact Go column names).
    let reg = SqliteRegistry::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    sqlx::query(
        "INSERT INTO blobkit_records (
            object_id, namespace, owner_id, storage_key, bucket, provider,
            mime_type, size, checksum_sha256, etag, original_filename,
            visibility, status, metadata, retention_until, expires_at,
            legal_hold, client_checksum, created_at, updated_at, deleted_at
        ) VALUES (
            '01934b6e-7c3a-7d2e-9f10-aabbccddeeff',
            'groups/media',
            'bot-42',
            'groups/2026/01/02/01934b6e-7c3a-7d2e-9f10-aabbccddeeff.webp',
            'shiro-bucket',
            'r2-primary',
            'image/webp',
            2048,
            'deadbeef',
            '\"abc123\"',
            'sticker.webp',
            'public',
            'committed',
            '{\"source\":\"go-runtime\",\"v\":\"1\"}',
            NULL,
            '2026-01-03 00:00:00+00:00',
            0,
            '',
            '2026-01-02 10:20:30.123456+00:00',
            '2026-01-02 10:20:30.123456+00:00',
            NULL
        )",
    )
    .execute(reg.pool())
    .await
    .unwrap();

    let rec = reg
        .get_by_id("01934b6e-7c3a-7d2e-9f10-aabbccddeeff")
        .await
        .unwrap();
    assert_eq!(rec.namespace, "groups/media");
    assert_eq!(rec.owner_id, "bot-42");
    assert_eq!(rec.provider, "r2-primary");
    assert_eq!(rec.visibility, Visibility::Public);
    assert_eq!(rec.status, LifecycleState::Committed);
    assert_eq!(rec.metadata.get("source").map(String::as_str), Some("go-runtime"));
    assert!(rec.expires_at.is_some());
    assert!(!rec.legal_hold);
}

#[tokio::test]
async fn sqlite_registry_writes_rows_compatible_with_go_schema() {
    use blobkit::Record;
    use blobkit::store::sql::sqlx::Row;

    let reg = SqliteRegistry::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let mut meta = std::collections::BTreeMap::new();
    meta.insert("runtime".into(), "rust".into());
    let now = chrono::Utc::now();
    let rec = Record {
        object_id: "01934b6e-rust-to-go-0001".into(),
        namespace: "docs/invoices".into(),
        owner_id: "user-7".into(),
        key: "docs/invoices/2026/inv.pdf".into(),
        bucket: "prod-bucket".into(),
        provider: "s3-primary".into(),
        mime_type: "application/pdf".into(),
        size: 4096,
        checksum_sha256: "abcdef0123456789".into(),
        etag: "\"etag-1\"".into(),
        original_filename: "inv.pdf".into(),
        visibility: Visibility::Private,
        status: LifecycleState::Committed,
        metadata: meta,
        legal_hold: true,
        created_at: now,
        updated_at: now,
        ..Record::default()
    };
    reg.save(&rec).await.unwrap();

    // Query raw SQLite columns using exact Go column names & verify Go-compatible representations.
    let row = sqlx::query(
        "SELECT object_id, namespace, storage_key, visibility, status, metadata, legal_hold, created_at \
         FROM blobkit_records WHERE object_id = '01934b6e-rust-to-go-0001'",
    )
    .fetch_one(reg.pool())
    .await
    .unwrap();
    let vis: String = row.try_get("visibility").unwrap();
    let status: String = row.try_get("status").unwrap();
    let meta_json: String = row.try_get("metadata").unwrap();
    let hold: i64 = row.try_get("legal_hold").unwrap();
    let created_str: String = row.try_get("created_at").unwrap();

    assert_eq!(vis, "private");
    assert_eq!(status, "committed");
    assert_eq!(hold, 1);
    assert!(meta_json.contains("\"runtime\":\"rust\""));
    // Must parse cleanly as standard RFC 3339 / Go time.RFC3339Nano
    assert!(chrono::DateTime::parse_from_rfc3339(&created_str).is_ok());
}

#[tokio::test]
async fn sqlite_registry_handles_go_null_metadata_and_session_parts() {
    let reg = SqliteRegistry::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    // Go older versions wrote literal JSON `null` for nil metadata maps and nil session part slices.
    sqlx::query(
        "INSERT INTO blobkit_records \
         (object_id, namespace, owner_id, storage_key, bucket, provider, mime_type, size, \
          checksum_sha256, etag, original_filename, visibility, status, metadata, \
          legal_hold, client_checksum, created_at, updated_at) \
         VALUES \
         ('null-meta-1', 'default', '', 'k/null1', 'b', 'r2', 'text/plain', 5, \
          '', '', 'a.txt', 'public', 'committed', 'null', 0, '', \
          '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
    )
    .execute(reg.pool())
    .await
    .unwrap();

    let rec = reg.get_by_id("null-meta-1").await.unwrap();
    assert!(rec.metadata.is_empty());

    sqlx::query(
        "INSERT INTO blobkit_sessions \
         (session_id, object_id, storage_key, bucket, provider, upload_id, part_size, total_size, \
          status, parts, expires_at, created_at) \
         VALUES \
         ('null-sess-1', 'obj-1', 'k/mp1', 'b', 'r2', 'up-1', 5242880, 10485760, \
          'active', 'null', '2027-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
    )
    .execute(reg.pool())
    .await
    .unwrap();

    let sess = reg.get_session("null-sess-1").await.unwrap();
    assert!(sess.parts.is_empty());
}
