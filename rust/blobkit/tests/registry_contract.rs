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
