//! Integration tests covering Go-parity + Rust-upgraded APIs:
//! - `Client`: `exists`, `presign_put_with_record` + `commit` (with Policy size check & rollback),
//!   `rename`, `batch_update_metadata`, `bucket`, `open_seeker`, lifecycle query helpers
//! - `Bucket::new_writer` (`BucketWriter` backpressure streaming + RAII drop abort)
//! - `Driver` default trait stubs + `DelegateDriver`
//! - `Fleet`: `load_from_json`, `load_from_file`, routing, `client_builder`, reverse `close`, rollback
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::collections::BTreeMap;
use std::io::SeekFrom;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use blobkit::Fleet;
use blobkit::bucket::Bucket;
use blobkit::cache::LruCache;
use blobkit::client::ClientBuilder;
use blobkit::driver::Driver;
use blobkit::error::{Error, Kind, Result};
use blobkit::middleware::DelegateDriver;
use blobkit::object::{
    Body, Capability, GetOptions, LifecycleState, ListOptions, ListResult, Object, ObjectReader,
    PresignOptions, PresignedUrl, PutOptions, body,
};
use blobkit::policy::Policy;
use blobkit::provider::memory::{Config as MemConfig, MemoryDriver};
use blobkit::registry::{MemoryRegistry, MetadataStore, SessionState, UploadSession};
use chrono::{Duration as ChronoDuration, Utc};
use tokio::io::AsyncWriteExt;

/// Minimal custom driver that relies ONLY on `Driver` default stubs for optional ops.
#[derive(Debug)]
struct MinimalStubDriver {
    name: String,
    closed: Arc<AtomicUsize>,
}

#[async_trait]
impl Driver for MinimalStubDriver {
    fn name(&self) -> &str {
        &self.name
    }

    fn capabilities(&self) -> Capability {
        Capability::default()
    }

    async fn put(&self, obj: &Object, _body: Body, _opts: &PutOptions) -> Result<Object> {
        Ok(obj.clone())
    }

    async fn get(&self, _key: &str, _opts: &GetOptions) -> Result<ObjectReader> {
        Err(Kind::ObjectNotFound.into())
    }

    async fn head(&self, _key: &str) -> Result<Object> {
        Err(Kind::ObjectNotFound.into())
    }

    async fn delete(&self, _key: &str) -> Result<()> {
        Ok(())
    }

    async fn list(&self, _opts: &ListOptions) -> Result<ListResult> {
        Ok(ListResult::default())
    }

    async fn close(&self) -> Result<()> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Wrapper around `MemoryDriver` using `DelegateDriver` that adds `Capability::PRESIGN_PUT`
/// for exercising `Client::presign_put_with_record` + `Client::commit`.
#[derive(Debug)]
struct PresignableMemoryDriver {
    inner: DelegateDriver,
}

impl PresignableMemoryDriver {
    fn new(name: &str) -> Self {
        let mem = Arc::new(MemoryDriver::new(MemConfig {
            name: name.into(),
            bucket: "presign-bucket".into(),
            public_base_url: "https://cdn.example.test".into(),
        }));
        Self {
            inner: DelegateDriver::new(mem),
        }
    }
}

#[async_trait]
impl Driver for PresignableMemoryDriver {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn capabilities(&self) -> Capability {
        self.inner.capabilities() | Capability::PRESIGN_PUT | Capability::PRESIGN_GET
    }

    async fn put(&self, obj: &Object, data: Body, opts: &PutOptions) -> Result<Object> {
        self.inner.put(obj, data, opts).await
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        self.inner.get(key, opts).await
    }

    async fn head(&self, key: &str) -> Result<Object> {
        self.inner.head(key).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(key).await
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        self.inner.list(opts).await
    }

    async fn presign_put(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl> {
        let exp = opts.expiry.unwrap_or(Duration::from_secs(300));
        Ok(PresignedUrl {
            url: format!("https://upload.example.test/{key}?sig=mock"),
            method: "PUT".into(),
            expires_at: Utc::now() + ChronoDuration::from_std(exp).unwrap_or_default(),
            signed_headers: BTreeMap::new(),
        })
    }

    async fn close(&self) -> Result<()> {
        self.inner.close().await
    }
}

#[tokio::test]
async fn client_exists_rename_batch_metadata_bucket_seeker_and_lifecycle_queries() {
    let mem = Arc::new(MemoryDriver::new(MemConfig {
        name: "primary".into(),
        bucket: "b".into(),
        public_base_url: String::new(),
    }));
    let reg = Arc::new(MemoryRegistry::new());
    let cache = Arc::new(LruCache::new(128));
    let client = ClientBuilder::new()
        .driver(mem.clone())
        .registry(reg.clone())
        .cache(cache)
        .build()
        .unwrap();

    // 1. exists(): false -> put -> true
    assert!(!client.exists("does-not-exist").await.unwrap());

    let payload = b"0123456789abcdefghijklmnopqrstuvwxyz".to_vec();
    let put1 = client
        .put(
            body(payload.clone()),
            PutOptions {
                key: "docs/report.txt".into(),
                filename: "report.txt".into(),
                content_type: "text/plain".into(),
                size: payload.len() as i64,
                expires_at: Some(Utc::now() - ChronoDuration::hours(2)),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    let put2 = client
        .put(
            body("second file"),
            PutOptions {
                key: "docs/second.txt".into(),
                filename: "second.txt".into(),
                content_type: "text/plain".into(),
                size: 11,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    assert!(client.exists(&put1.id).await.unwrap());
    assert!(client.exists(&put1.key).await.unwrap());

    // 2. rename() by key AND by ID + cache invalidation + rejects empty filename
    let _ = client.head(&put1.id).await.unwrap(); // prime cache
    client.rename(&put1.key, "quarterly_report.txt").await.unwrap();
    let after_key_rename = client.head(&put1.id).await.unwrap();
    assert_eq!(after_key_rename.original_filename, "quarterly_report.txt");

    client.rename(&put1.id, "final_report.txt").await.unwrap();
    let after_id_rename = client.head(&put1.key).await.unwrap();
    assert_eq!(after_id_rename.original_filename, "final_report.txt");

    let empty_err = client.rename(&put1.id, "   ").await.unwrap_err();
    assert_eq!(empty_err.kind, Kind::InvalidFilename);

    // 3. batch_update_metadata() across both ID and key
    let mut updates = BTreeMap::new();
    updates.insert(
        put1.id.clone(),
        BTreeMap::from([("env".into(), "prod".into())]),
    );
    updates.insert(
        put2.key.clone(),
        BTreeMap::from([("tier".into(), "gold".into())]),
    );
    client.batch_update_metadata(&updates).await.unwrap();
    let rec1 = reg.get_by_id(&put1.id).await.unwrap();
    let rec2 = reg.get_by_id(&put2.id).await.unwrap();
    assert_eq!(rec1.metadata.get("env").map(String::as_str), Some("prod"));
    assert_eq!(rec2.metadata.get("tier").map(String::as_str), Some("gold"));

    // 4. open_seeker() random access over committed object by logical ID
    let seeker = client.open_seeker(&put1.id).await.unwrap();
    assert_eq!(seeker.size(), payload.len() as u64);
    assert_eq!(seeker.read_at(10, 6).await.unwrap(), b"abcdef");
    seeker.seek(SeekFrom::End(-4)).await.unwrap();
    let mut tail = [0u8; 4];
    let n = seeker.read(&mut tail).await.unwrap();
    assert_eq!(n, 4);
    assert_eq!(&tail, b"wxyz");

    // 5. bucket() direct access by provider name
    let bkt = client.bucket("primary").unwrap();
    let raw = bkt
        .get(&put2.key, &GetOptions::default())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(raw, b"second file");

    // 6. Lifecycle query helpers
    let expired = client.find_expired(Utc::now(), 10).await.unwrap();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].object_id, put1.id);

    // Soft delete put2 and verify find_soft_deleted
    client.delete(&put2.id).await.unwrap();
    assert!(!client.exists(&put2.id).await.unwrap());
    let soft = client
        .find_soft_deleted(Utc::now() + ChronoDuration::seconds(5), 10)
        .await
        .unwrap();
    assert_eq!(soft.len(), 1);
    assert_eq!(soft[0].object_id, put2.id);

    // Stale aborted record & stale multipart upload session
    let mut aborted = reg.get_by_id(&put1.id).await.unwrap();
    aborted.object_id = "aborted-obj-1".into();
    aborted.key = "docs/aborted.bin".into();
    aborted.status = LifecycleState::Aborted;
    aborted.updated_at = Utc::now() - ChronoDuration::hours(3);
    reg.save(&aborted).await.unwrap();

    let stale_aborted = client
        .find_stale_aborted_for_providers(Utc::now(), &["primary".into()], false, 10)
        .await
        .unwrap();
    assert_eq!(stale_aborted.len(), 1);
    assert_eq!(stale_aborted[0].object_id, "aborted-obj-1");

    reg.save_session(&UploadSession {
        id: "sess-id-1".into(),
        upload_id: "sess-stale-1".into(),
        object_id: "obj-sess-1".into(),
        key: "docs/mp.bin".into(),
        bucket: "b".into(),
        provider: "primary".into(),
        part_size: 5 * 1024 * 1024,
        total_size: 10 * 1024 * 1024,
        parts: Vec::new(),
        status: SessionState::Active,
        created_at: Utc::now() - ChronoDuration::hours(4),
        expires_at: Utc::now() - ChronoDuration::hours(1),
    })
    .await
    .unwrap();
    let stale_sessions = client.find_stale_sessions(Utc::now(), 10).await.unwrap();
    assert_eq!(stale_sessions.len(), 1);
    assert_eq!(stale_sessions[0].upload_id, "sess-stale-1");
}

#[tokio::test]
async fn client_presign_put_with_record_and_commit_enforces_policy_and_rolls_back() {
    let drv = Arc::new(PresignableMemoryDriver::new("s3-direct"));
    let reg = Arc::new(MemoryRegistry::new());
    let policy = Policy {
        max_object_size: Some(64),
        ..Policy::default()
    };
    let client = ClientBuilder::new()
        .driver(drv.clone())
        .registry(reg.clone())
        .policy(policy)
        .build()
        .unwrap();

    // Happy path: presign -> direct client upload -> commit
    let (presigned, pending) = client
        .presign_put_with_record(
            PutOptions {
                key: "uploads/ok.bin".into(),
                filename: "ok.bin".into(),
                content_type: "application/octet-stream".into(),
                ..PutOptions::default()
            },
            &PresignOptions::default(),
        )
        .await
        .unwrap();
    assert!(presigned.url.contains("uploads/ok.bin"));
    assert_eq!(pending.status, LifecycleState::Pending);
    assert!(!client.exists(&pending.id).await.unwrap()); // not yet committed

    // Simulate external client uploading 32 bytes directly to the presigned target
    drv.put(
        &Object::at(&pending.key),
        body(vec![b'X'; 32]),
        &PutOptions::sized(32),
    )
    .await
    .unwrap();

    let committed = client.commit(&pending.id).await.unwrap();
    assert_eq!(committed.status, LifecycleState::Committed);
    assert_eq!(committed.size, 32);
    assert!(client.exists(&committed.id).await.unwrap());

    // Violation path: presign without declared size -> malicious client uploads 128 bytes (> 64 policy ceiling)
    let (_url2, pending2) = client
        .presign_put_with_record(
            PutOptions {
                key: "uploads/too-big.bin".into(),
                filename: "too-big.bin".into(),
                content_type: "application/octet-stream".into(),
                ..PutOptions::default()
            },
            &PresignOptions::default(),
        )
        .await
        .unwrap();

    drv.put(
        &Object::at(&pending2.key),
        body(vec![b'Z'; 128]),
        &PutOptions::sized(128),
    )
    .await
    .unwrap();

    let err = client.commit(&pending2.id).await.unwrap_err();
    assert_eq!(err.kind, Kind::UploadTooLarge);

    // Must have auto-deleted the oversized blob from storage AND marked registry Aborted!
    assert_eq!(
        drv.head(&pending2.key).await.unwrap_err().kind,
        Kind::ObjectNotFound
    );
    let rec2 = reg.get_by_id(&pending2.id).await.unwrap();
    assert_eq!(rec2.status, LifecycleState::Aborted);
}

#[tokio::test]
async fn bucket_writer_streams_across_backpressure_buffer_and_aborts_on_drop() {
    let mem = Arc::new(MemoryDriver::new(MemConfig::default()));
    let bucket = Bucket::new(mem.clone());

    // 1. Happy path: stream 200 KiB (> 64 KiB duplex pipe) in chunks and call finish()
    let mut writer = bucket
        .new_writer(
            "stream/large.bin",
            PutOptions {
                content_type: "application/octet-stream".into(),
                ..PutOptions::default()
            },
        )
        .unwrap();
    let mut expected = Vec::with_capacity(200 * 1024);
    for i in 0u8..20 {
        let chunk = vec![i.wrapping_mul(13); 10 * 1024];
        writer.write_all(&chunk).await.unwrap();
        expected.extend_from_slice(&chunk);
    }
    let saved = writer.finish().await.unwrap();
    assert_eq!(saved.size, expected.len() as i64);

    let got = bucket
        .get("stream/large.bin", &GetOptions::default())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(got, expected);

    // 2. RAII Drop safety: write partial data and drop WITHOUT calling finish()
    {
        let mut abandoned = bucket
            .new_writer("stream/abandoned.bin", PutOptions::default())
            .unwrap();
        abandoned.write_all(b"partial truncated upload").await.unwrap();
        // dropped here without finish()!
    }
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        mem.head("stream/abandoned.bin").await.unwrap_err().kind,
        Kind::ObjectNotFound
    );
}

#[tokio::test]
async fn driver_default_stubs_and_delegate_driver_work() {
    let closed = Arc::new(AtomicUsize::new(0));
    let stub = Arc::new(MinimalStubDriver {
        name: "stub".into(),
        closed: Arc::clone(&closed),
    });

    // Optional methods return UnsupportedOperation by default
    assert_eq!(
        stub.copy("a", "b").await.unwrap_err().kind,
        Kind::UnsupportedOperation
    );
    assert_eq!(
        stub.presign_get("a", &PresignOptions::default())
            .await
            .unwrap_err()
            .kind,
        Kind::UnsupportedOperation
    );
    assert_eq!(
        stub.presign_put("a", &PresignOptions::default())
            .await
            .unwrap_err()
            .kind,
        Kind::UnsupportedOperation
    );
    assert_eq!(
        stub.create_multipart(&Object::at("a"), &PutOptions::default())
            .await
            .unwrap_err()
            .kind,
        Kind::UnsupportedOperation
    );
    assert_eq!(
        stub.resolve_url("a").unwrap_err().kind,
        Kind::UnsupportedOperation
    );
    let batch = stub
        .delete_batch(&["a".into(), "b".into()])
        .await
        .into_result()
        .unwrap();
    assert_eq!(batch.len(), 2);

    // DelegateDriver forwards calls cleanly
    let delegated = DelegateDriver::new(stub);
    assert_eq!(delegated.name(), "stub");
    assert_eq!(
        delegated.copy("a", "b").await.unwrap_err().kind,
        Kind::UnsupportedOperation
    );
    delegated.close().await.unwrap();
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn fleet_loads_from_json_and_file_routes_and_rolls_back_on_error() {
    let tmp = tempfile::tempdir().unwrap();
    let fs_root = tmp.path().join("cold-store");
    let cfg_path = tmp.path().join("fleet.json");

    let json = serde_json::json!({
        "providers": [
            { "name": "hot", "kind": "memory", "bucket": "hot-b" },
            { "name": "cold", "kind": "fs", "root_dir": fs_root.to_string_lossy() },
            {
                "name": "archive",
                "kind": "s3",
                "bucket": "archive-b",
                "endpoint": "http://127.0.0.1:9",
                "region": "us-east-1",
                "access_key": "AKIAEXAMPLE",
                "secret_key": "SECRETEXAMPLE",
                "options": { "use_path_style": "true" }
            }
        ],
        "routing": {
            "strategy": "namespace",
            "default_provider": "hot",
            "namespaces": {
                "cold": "cold"
            }
        }
    });
    let json_bytes = serde_json::to_vec_pretty(&json).unwrap();
    std::fs::write(&cfg_path, &json_bytes).unwrap();

    // Load from file
    let fleet = Fleet::load_from_file(&cfg_path).await.unwrap();
    assert_eq!(fleet.drivers().len(), 3);
    assert!(fleet.driver("hot").is_some());
    assert!(fleet.driver("cold").is_some());
    assert!(fleet.driver("archive").is_some());

    let client = fleet.client_builder().build().unwrap();
    let obj_hot = client
        .put(
            body("hot-data"),
            PutOptions {
                namespace: "default".into(),
                key: "default/a.txt".into(),
                size: 8,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(obj_hot.provider, "hot");

    let obj_cold = client
        .put(
            body("cold-data"),
            PutOptions {
                namespace: "cold".into(),
                key: "cold/b.txt".into(),
                size: 9,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(obj_cold.provider, "cold");
    assert!(fs_root.join("cold/b.txt").exists());

    fleet.close().await.unwrap();

    // Partial init failure must reject cleanly
    let bad_json = serde_json::json!({
        "providers": [
            { "name": "ok-mem", "kind": "memory" },
            { "name": "bad-drv", "kind": "nonexistent-provider" }
        ],
        "routing": {
            "strategy": "fixed",
            "default_provider": "ok-mem"
        }
    });
    let err: Error = Fleet::load_from_json(&serde_json::to_vec(&bad_json).unwrap())
        .await
        .unwrap_err();
    assert_eq!(err.kind, Kind::UnsupportedOperation);
}

#[tokio::test]
async fn sweeper_step4_purges_physical_bytes_and_empty_provider_aborted_records() {
    use blobkit::lifecycle::{Sweeper, SweeperConfig};
    use blobkit::registry::Record;
    use blobkit::store::sql::{SqliteRegistry, sqlx};
    use tokio_util::sync::CancellationToken;

    let mem = Arc::new(MemoryDriver::new(MemConfig {
        name: "primary".into(),
        bucket: "b".into(),
        public_base_url: String::new(),
    }));
    let reg = Arc::new(
        SqliteRegistry::connect_and_migrate("sqlite::memory:")
            .await
            .unwrap(),
    );
    let client = Arc::new(
        ClientBuilder::new()
            .driver(mem.clone())
            .registry(reg.clone())
            .build()
            .unwrap(),
    );

    // Plant physical blobs for 3 stale Aborted records:
    // 1. explicit provider = "primary" (must purge physical blob + DB row)
    // 2. empty provider = "" (must ALSO purge physical blob + DB row when sweeper has no explicit provider filter)
    // 3. legal_hold = true (must be spared!)
    let stale_time = Utc::now() - ChronoDuration::hours(48);
    for (oid, key, prov, locked) in [
        ("aborted-prov", "aborted/with-provider.bin", "primary", false),
        ("aborted-empty", "aborted/empty-provider.bin", "", false),
        ("aborted-locked", "aborted/locked.bin", "primary", true),
    ] {
        mem.put(&Object::at(key), body("orphaned-bytes"), &PutOptions::sized(14))
            .await
            .unwrap();
        reg.save(&Record {
            object_id: oid.into(),
            namespace: "default".into(),
            key: key.into(),
            bucket: "b".into(),
            provider: prov.into(),
            status: LifecycleState::Aborted,
            legal_hold: locked,
            created_at: stale_time,
            updated_at: stale_time,
            ..Record::default()
        })
        .await
        .unwrap();
    }
    // Backdate updated_at past aborted_ttl in SQLite (save() stamps updated_at = now).
    sqlx::query("UPDATE blobkit_records SET updated_at = ?")
        .bind(stale_time.to_rfc3339())
        .execute(reg.pool())
        .await
        .unwrap();

    let sweeper = Sweeper::new(
        Arc::clone(&client),
        SweeperConfig {
            aborted_ttl: Some(Duration::from_secs(3600)),
            ..SweeperConfig::default()
        },
    );
    let result = sweeper.run_once(&CancellationToken::new()).await.unwrap();
    assert_eq!(result.aborted_purged, 2, "{result:?}");
    assert!(result.errors.is_empty(), "{result:?}");

    // Both unlocked stale aborted records MUST be purged from BOTH physical storage AND registry!
    assert_eq!(
        mem.head("aborted/with-provider.bin").await.unwrap_err().kind,
        Kind::ObjectNotFound
    );
    assert_eq!(
        mem.head("aborted/empty-provider.bin").await.unwrap_err().kind,
        Kind::ObjectNotFound
    );
    assert!(reg.get_by_id("aborted-prov").await.is_err());
    assert!(reg.get_by_id("aborted-empty").await.is_err());

    // Locked aborted record MUST remain untouched in both storage and registry
    assert!(mem.head("aborted/locked.bin").await.is_ok());
    assert!(reg.get_by_id("aborted-locked").await.is_ok());
}
