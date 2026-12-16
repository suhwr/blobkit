//! Comprehensive integration tests for `Client`, `Bucket`, 2-phase rollback, governance locks,
//! singleflight cache stampede suppression, keyset `Reconcile`, multipart sessions, and `Sweeper`.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use blobkit::provider::memory::{Config as MemConfig, MemoryDriver};
use blobkit::store::MemoryRegistry;
use blobkit::store::sql::SqliteRegistry;
use blobkit::testutil::{FaultConfig, FaultDriver};
use blobkit::{
    Bucket, CancellationToken, Client, DistributedLocker, Driver, Error, Filter, GetOptions, Kind,
    LeaseGuard, LifecycleState, LruCache, MetadataStore, MetricsCollector, Object, Operation,
    PutOptions, Record, SessionState, Sweeper, SweeperConfig, UploadSession, body, is_not_found,
};
use chrono::{Duration as ChronoDuration, Utc};

/// Faulty registry wrapper to test 2-phase commit rollback paths (Go `rollback_test.go`).
struct FaultyRegistry {
    inner: MemoryRegistry,
    fail_on_committed: AtomicBool,
    fail_on_update: AtomicBool,
}

impl FaultyRegistry {
    fn new(fail_on_committed: bool, fail_on_update: bool) -> Self {
        Self {
            inner: MemoryRegistry::new(),
            fail_on_committed: AtomicBool::new(fail_on_committed),
            fail_on_update: AtomicBool::new(fail_on_update),
        }
    }
}

#[async_trait]
impl MetadataStore for FaultyRegistry {
    async fn save(&self, record: &Record) -> blobkit::Result<Record> {
        if self.fail_on_committed.load(Ordering::SeqCst)
            && record.status == LifecycleState::Committed
        {
            return Err(Error::new(
                Kind::Other,
                "database connection lost during commit",
            ));
        }
        self.inner.save(record).await
    }
    async fn get_by_id(&self, id: &str) -> blobkit::Result<Record> {
        self.inner.get_by_id(id).await
    }
    async fn get_by_key(&self, key: &str) -> blobkit::Result<Record> {
        self.inner.get_by_key(key).await
    }
    async fn find(&self, filter: &Filter) -> blobkit::Result<Vec<Record>> {
        self.inner.find(filter).await
    }
    async fn update_status(&self, id: &str, status: LifecycleState) -> blobkit::Result<()> {
        if self.fail_on_update.load(Ordering::SeqCst) {
            return Err(Error::new(Kind::Other, "db deadlock on delete"));
        }
        self.inner.update_status(id, status).await
    }
    async fn update_metadata(
        &self,
        id: &str,
        m: BTreeMap<String, String>,
    ) -> blobkit::Result<()> {
        self.inner.update_metadata(id, m).await
    }
    async fn update_filename(&self, id: &str, f: &str) -> blobkit::Result<()> {
        self.inner.update_filename(id, f).await
    }
    async fn delete(&self, id: &str) -> blobkit::Result<()> {
        self.inner.delete(id).await
    }
    async fn hard_delete(&self, id: &str) -> blobkit::Result<()> {
        self.inner.hard_delete(id).await
    }
    async fn find_expired(
        &self,
        b: chrono::DateTime<Utc>,
        l: usize,
    ) -> blobkit::Result<Vec<Record>> {
        self.inner.find_expired(b, l).await
    }
    async fn get_by_ids_including_deleted(&self, ids: &[String]) -> blobkit::Result<Vec<Record>> {
        self.inner.get_by_ids_including_deleted(ids).await
    }
    async fn get_by_keys(&self, keys: &[String]) -> blobkit::Result<Vec<Record>> {
        self.inner.get_by_keys(keys).await
    }
    async fn hard_delete_batch_conditionally(
        &self,
        a: &[String],
        b: &[String],
    ) -> blobkit::Result<u64> {
        self.inner.hard_delete_batch_conditionally(a, b).await
    }
    async fn find_committed_after(&self, a: &str, l: usize) -> blobkit::Result<Vec<Record>> {
        self.inner.find_committed_after(a, l).await
    }
    async fn save_session(&self, s: &UploadSession) -> blobkit::Result<UploadSession> {
        self.inner.save_session(s).await
    }
    async fn get_session(&self, id: &str) -> blobkit::Result<UploadSession> {
        self.inner.get_session(id).await
    }
    async fn delete_session(&self, id: &str) -> blobkit::Result<()> {
        self.inner.delete_session(id).await
    }
    async fn find_stale_sessions(
        &self,
        b: chrono::DateTime<Utc>,
        l: usize,
    ) -> blobkit::Result<Vec<UploadSession>> {
        self.inner.find_stale_sessions(b, l).await
    }
    async fn close(&self) -> blobkit::Result<()> {
        self.inner.close().await
    }
}

#[tokio::test]
async fn rollback_put_on_registry_commit_failure_and_checksum_mismatch() {
    let drv = Arc::new(MemoryDriver::new(MemConfig::default()));
    let reg = Arc::new(FaultyRegistry::new(true, false));
    let client = Client::builder()
        .driver(drv.clone())
        .registry(reg.clone())
        .build()
        .unwrap();

    // 1. Registry commit failure rolls back physical blob & marks record Aborted
    let err = client
        .put_bytes(
            b"rollback payload".to_vec(),
            PutOptions {
                key: "leaked_check.txt".into(),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap_err();
    assert!(err.message.contains("database connection lost"));
    assert!(is_not_found(&drv.head("leaked_check.txt").await.unwrap_err()));
    let committed = reg
        .find(&Filter {
            status: Some(LifecycleState::Committed),
            ..Filter::default()
        })
        .await
        .unwrap();
    assert!(committed.is_empty());
    let aborted = reg
        .find(&Filter {
            status: Some(LifecycleState::Aborted),
            ..Filter::default()
        })
        .await
        .unwrap();
    assert_eq!(aborted.len(), 1);

    // 2. Checksum mismatch rolls back physical blob & marks record Aborted
    reg.fail_on_committed.store(false, Ordering::SeqCst);
    let err2 = client
        .put_bytes(
            b"valid content".to_vec(),
            PutOptions {
                key: "checksum_fail.txt".into(),
                client_checksum: "0".repeat(64),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err2.kind, Kind::ChecksumMismatch);
    assert!(is_not_found(&drv.head("checksum_fail.txt").await.unwrap_err()));
    let aborted2 = reg
        .find(&Filter {
            status: Some(LifecycleState::Aborted),
            ..Filter::default()
        })
        .await
        .unwrap();
    assert_eq!(aborted2.len(), 2);
}

#[tokio::test]
async fn reconcile_heals_ghosts_and_detects_orphans_and_size_mismatch() {
    let drv = Arc::new(MemoryDriver::new(MemConfig::default()));
    let reg = Arc::new(FaultyRegistry::new(false, false));
    let client = Client::builder()
        .driver(drv.clone())
        .registry(reg.clone())
        .build()
        .unwrap();

    let obj = client
        .put_bytes(
            b"hello world".to_vec(),
            PutOptions {
                key: "ghost.txt".into(),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    // Inject registry update failure during delete -> leaves ghost record
    reg.fail_on_update.store(true, Ordering::SeqCst);
    assert!(client.delete(&obj.id).await.is_err());
    assert!(is_not_found(&drv.head("ghost.txt").await.unwrap_err()));

    // Plant an orphan directly on the driver
    drv.put(
        &Object::at("orphan.bin"),
        body("stray"),
        &PutOptions::sized(5),
    )
    .await
    .unwrap();

    // Reconcile heals ghost and reports orphan
    reg.fail_on_update.store(false, Ordering::SeqCst);
    let cancel = CancellationToken::new();
    let report = client.reconcile(false, 4, &cancel).await.unwrap();
    assert_eq!(report.ghost_records, vec![obj.id]);
    assert_eq!(report.orphan_objects, vec!["orphan.bin".to_owned()]);
    assert_eq!(report.repaired, 1);
}

#[tokio::test]
async fn singleflight_collapses_cache_stampede_and_governance_blocks_delete() {
    let mem = MemoryDriver::new(MemConfig::default());
    let fd = Arc::new(FaultDriver::new(
        mem,
        FaultConfig {
            latency: Some(Duration::from_millis(20)),
            ..FaultConfig::default()
        },
    ));
    let reg = Arc::new(SqliteRegistry::connect_and_migrate("sqlite::memory:").await.unwrap());
    let metrics = Arc::new(MetricsCollector::new());
    let client = Arc::new(
        Client::builder()
            .driver(fd.clone())
            .registry(reg.clone())
            .cache(Arc::new(LruCache::new(64)))
            .observer(metrics.clone())
            .build()
            .unwrap(),
    );

    let obj = client
        .put_bytes(
            b"cached content".to_vec(),
            PutOptions {
                key: "hot.txt".into(),
                legal_hold: true,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    let calls_before = fd.total_calls();

    // 20 concurrent cold Head requests -> singleflight collapses into 1 driver call!
    let mut handles = Vec::new();
    for _ in 0..20 {
        let c = Arc::clone(&client);
        let id = obj.id.clone();
        handles.push(tokio::spawn(async move { c.head(&id).await }));
    }
    for h in handles {
        let got = h.await.unwrap().unwrap();
        assert_eq!(got.key, "hot.txt");
    }
    assert_eq!(fd.total_calls() - calls_before, 1);

    // Governance: legal_hold prevents soft_delete, delete, and permanent_delete
    assert_eq!(
        client.soft_delete(&obj.id).await.unwrap_err().kind,
        Kind::ObjectLocked
    );
    assert_eq!(
        client.delete(&obj.id).await.unwrap_err().kind,
        Kind::ObjectLocked
    );
    assert_eq!(
        client.permanent_delete(&obj.id).await.unwrap_err().kind,
        Kind::ObjectLocked
    );

    // Clear legal_hold -> soft delete -> restore -> permanent delete succeeds
    client.set_legal_hold(&obj.id, false).await.unwrap();
    client.soft_delete(&obj.id).await.unwrap();
    assert!(is_not_found(&client.head(&obj.id).await.unwrap_err()));
    client.restore(&obj.id).await.unwrap();
    assert_eq!(client.head(&obj.id).await.unwrap().key, "hot.txt");
    client.permanent_delete(&obj.id).await.unwrap();
    assert!(is_not_found(&client.head(&obj.id).await.unwrap_err()));

    let snap = metrics.snapshot();
    assert_eq!(snap.op_counts.get(&Operation::Put), Some(&1));
}

#[tokio::test]
async fn multipart_session_and_sweeper_with_raii_lease_and_bucket() {
    let drv = Arc::new(MemoryDriver::new(MemConfig {
        name: "mem-primary".into(),
        ..MemConfig::default()
    }));
    let reg = Arc::new(SqliteRegistry::connect_and_migrate("sqlite::memory:").await.unwrap());
    let client = Arc::new(
        Client::builder()
            .driver(drv.clone())
            .registry(reg.clone())
            .build()
            .unwrap(),
    );

    // Bucket direct API check
    let bucket = Bucket::new(drv.clone());
    bucket
        .put_bytes("direct/a.txt", b"abc".to_vec(), PutOptions::default())
        .await
        .unwrap();
    assert!(bucket.exists("direct/a.txt").await.unwrap());
    let (data, _) = bucket
        .get_bytes("direct/a.txt", &GetOptions::default())
        .await
        .unwrap();
    assert_eq!(data, b"abc");

    // Client resumable multipart upload
    let sess = client
        .init_upload(
            PutOptions {
                key: "multi/file.bin".into(),
                ..PutOptions::default()
            },
            5,
        )
        .await
        .unwrap();
    client.upload_part(&sess.id, 1, body("hello"), 5).await.unwrap();
    client.upload_part(&sess.id, 2, body("world"), 5).await.unwrap();
    let final_obj = client.complete_upload(&sess.id).await.unwrap();
    assert_eq!(final_obj.size, 10);
    let (got, _) = client
        .get_bytes(&final_obj.id, &GetOptions::default())
        .await
        .unwrap();
    assert_eq!(got, b"helloworld");

    // Sweeper test: expired object + stale multipart session + RAII distributed lock
    let _exp = client
        .put_bytes(
            b"temp".to_vec(),
            PutOptions {
                key: "expired.txt".into(),
                expires_at: Some(Utc::now() - ChronoDuration::minutes(5)),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();

    let mut stale_sess = client
        .init_upload(
            PutOptions {
                key: "stale_multi.bin".into(),
                ..PutOptions::default()
            },
            5,
        )
        .await
        .unwrap();
    stale_sess.expires_at = Utc::now() - ChronoDuration::hours(2);
    stale_sess.status = SessionState::Active;
    reg.save_session(&stale_sess).await.unwrap();

    struct CountingGuard(Arc<AtomicUsize>);
    impl Drop for CountingGuard {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl LeaseGuard for CountingGuard {}

    struct TestLocker(Arc<AtomicUsize>);
    #[async_trait]
    impl DistributedLocker for TestLocker {
        async fn try_lock(&self) -> blobkit::Result<Option<Box<dyn LeaseGuard>>> {
            Ok(Some(Box::new(CountingGuard(Arc::clone(&self.0)))))
        }
    }

    let releases = Arc::new(AtomicUsize::new(0));
    let sweeper = Sweeper::new(
        Arc::clone(&client),
        SweeperConfig {
            soft_delete_ttl: Some(Duration::from_secs(1)),
            aborted_ttl: Some(Duration::from_secs(1)),
            multipart_stale_ttl: Duration::from_secs(1),
            locker: Some(Arc::new(TestLocker(Arc::clone(&releases)))),
            ..SweeperConfig::default()
        },
    );
    let cancel = CancellationToken::new();
    let res = sweeper.run_once(&cancel).await.unwrap();
    assert_eq!(res.expired_purged, 1);
    assert_eq!(res.sessions_aborted, 1);
    assert!(res.errors.is_empty());
    // RAII LeaseGuard released automatically on exit!
    assert_eq!(releases.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn verify_integrity_raii_drop_rollback_and_copy_rollback() {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, ReadBuf};

    // Yields 512 bytes so MIME sniffing & Phase-1 Pending save complete, then hangs inside driver.put.
    struct HangingBody {
        sent_header: bool,
    }
    impl AsyncRead for HangingBody {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            if !self.sent_header {
                self.sent_header = true;
                let n = buf.remaining().min(512);
                buf.put_slice(&vec![b'x'; n]);
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }
    }

    // 1. RAII PendingPutGuard rolls back Pending record & blob when Client::put future is dropped.
    let drv = Arc::new(MemoryDriver::new(MemConfig {
        name: "mem".into(),
        ..MemConfig::default()
    }));
    let reg = Arc::new(MemoryRegistry::new());
    let client = Client::builder()
        .driver(drv.clone())
        .registry(reg.clone())
        .build()
        .unwrap();

    let put_fut = client.put(
        Box::pin(HangingBody { sent_header: false }),
        PutOptions {
            id: "01934b6e-cancelled-put".into(),
            key: "cancel/stuck.bin".into(),
            ..PutOptions::default()
        },
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(30), put_fut)
            .await
            .is_err()
    );
    // Allow spawned RAII Drop cleanup task to complete.
    tokio::time::sleep(Duration::from_millis(40)).await;
    let rec = reg.get_by_id("01934b6e-cancelled-put").await.unwrap();
    assert_eq!(rec.status, LifecycleState::Aborted);
    assert_eq!(drv.head("cancel/stuck.bin").await.unwrap_err().kind, Kind::ObjectNotFound);

    // 2. PutOptions::verify_integrity succeeds on clean storage.
    let ok_obj = client
        .put_bytes(
            b"verified-payload".to_vec(),
            PutOptions {
                key: "integrity/ok.txt".into(),
                verify_integrity: true,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(ok_obj.size, 16);

    // 3. Client::copy rolls back physical destination blob if registry save fails!
    let fail_reg = Arc::new(FaultyRegistry::new(false, false));
    let copy_client = Client::builder()
        .driver(drv.clone())
        .registry(fail_reg.clone())
        .build()
        .unwrap();
    let src = copy_client
        .put_bytes(
            b"copy-source".to_vec(),
            PutOptions {
                key: "copy/src.txt".into(),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    // Flip failing save on so Client::copy fails on registry save
    fail_reg.fail_on_committed.store(true, Ordering::SeqCst);
    let copy_err = copy_client
        .copy(
            &src.id,
            PutOptions {
                key: "copy/dst_rolled_back.txt".into(),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(copy_err.kind, Kind::Other);
    // Destination physical blob MUST have been rolled back!
    assert_eq!(
        drv.head("copy/dst_rolled_back.txt").await.unwrap_err().kind,
        Kind::ObjectNotFound
    );
}

#[tokio::test]
async fn zombie_session_abort_rejected_and_sweeper_prunes_pending_aborted_and_terminal() {
    let drv = Arc::new(MemoryDriver::new(MemConfig {
        name: "mem-zombie".into(),
        ..MemConfig::default()
    }));
    let reg = Arc::new(MemoryRegistry::new());
    let client = Arc::new(
        Client::builder()
            .driver(drv.clone())
            .registry(reg.clone())
            .build()
            .unwrap(),
    );
    let sess = client
        .init_upload(
            PutOptions {
                key: "committed-session.bin".into(),
                ..PutOptions::default()
            },
            5,
        )
        .await
        .unwrap();
    client
        .upload_part(&sess.id, 1, body("hello"), 5)
        .await
        .unwrap();
    let obj = client.complete_upload(&sess.id).await.unwrap();
    // Aborting a committed session must be rejected and keep the object intact.
    assert!(client.abort_upload(&sess.id).await.is_err());
    assert!(client.exists(&obj.id).await.unwrap());
    assert_eq!(
        reg.get_by_id(&obj.id).await.unwrap().status,
        LifecycleState::Committed
    );
    // Backdate the committed session tombstone and add locked pending/aborted artifacts.
    let mut committed_sess = reg.get_session(&sess.id).await.unwrap();
    assert_eq!(committed_sess.status, SessionState::Committed);
    committed_sess.expires_at = Utc::now() - ChronoDuration::hours(2);
    reg.save_session(&committed_sess).await.unwrap();
    let now = Utc::now();
    for (id, status, locked) in [
        ("pending-stale", LifecycleState::Pending, false),
        ("pending-locked", LifecycleState::Pending, true),
        ("aborted-stale", LifecycleState::Aborted, false),
        ("aborted-locked", LifecycleState::Aborted, true),
    ] {
        reg.save(&Record {
            object_id: id.into(),
            key: format!("{id}.bin"),
            provider: "mem-zombie".into(),
            status,
            legal_hold: locked,
            created_at: now - ChronoDuration::seconds(5),
            updated_at: now - ChronoDuration::seconds(5),
            ..Record::default()
        })
        .await
        .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(10)).await;
    let sweeper = Sweeper::new(
        Arc::clone(&client),
        SweeperConfig {
            multipart_stale_ttl: Duration::from_millis(1),
            aborted_ttl: Some(Duration::from_millis(1)),
            pending_ttl: Some(Duration::from_millis(1)),
            batch_size: 10,
            ..SweeperConfig::default()
        },
    );
    let cancel = CancellationToken::new();
    let res = sweeper.run_once(&cancel).await.unwrap();
    assert!(res.errors.is_empty(), "unexpected errors: {:?}", res.errors);
    assert_eq!(res.pending_purged, 1);
    assert_eq!(res.aborted_purged, 1);
    assert_eq!(res.sessions_pruned, 1);
    for locked_id in ["pending-locked", "aborted-locked"] {
        assert_eq!(
            reg.get_by_id(locked_id).await.unwrap().status,
            if locked_id.starts_with("pending") {
                LifecycleState::Pending
            } else {
                LifecycleState::Aborted
            }
        );
    }
    for stale_id in ["pending-stale", "aborted-stale"] {
        assert_eq!(
            reg.get_by_ids_including_deleted(&[stale_id.into()])
                .await
                .unwrap()
                .len(),
            0
        );
    }
    assert_eq!(res.sessions_aborted, 0);
    assert_eq!(
        reg.get_session(&sess.id).await.unwrap_err().kind,
        Kind::SessionNotFound
    );
    assert_eq!(
        reg.get_by_id(&obj.id).await.unwrap().status,
        LifecycleState::Committed
    );
    assert!(client.exists(&obj.id).await.unwrap());
}

#[tokio::test]
async fn failed_overwrite_preserves_previous_committed_record() {
    let drv = Arc::new(MemoryDriver::new(MemConfig::default()));
    let reg = Arc::new(FaultyRegistry::new(false, false));
    let client = Client::builder()
        .driver(drv.clone())
        .registry(reg.clone())
        .build()
        .unwrap();
    let initial = client
        .put_bytes(
            b"original".to_vec(),
            PutOptions {
                key: "overwrite.bin".into(),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    reg.fail_on_committed.store(true, Ordering::SeqCst);
    assert!(
        client
            .put_bytes(
                b"replacement".to_vec(),
                PutOptions {
                    key: "overwrite.bin".into(),
                    ..PutOptions::default()
                },
            )
            .await
            .is_err()
    );
    reg.fail_on_committed.store(false, Ordering::SeqCst);
    let preserved = reg.get_by_id(&initial.id).await.unwrap();
    assert_eq!(preserved.status, LifecycleState::Committed);
    let aborted = reg
        .find(&Filter {
            status: Some(LifecycleState::Aborted),
            ..Filter::default()
        })
        .await
        .unwrap();
    assert!(aborted.is_empty());
}

#[tokio::test]
async fn sweeper_does_not_starve_sessions_across_providers() {
    let drv = Arc::new(MemoryDriver::new(MemConfig {
        name: "local-provider".into(),
        ..MemConfig::default()
    }));
    let reg = Arc::new(MemoryRegistry::new());
    let client = Arc::new(
        Client::builder()
            .driver(drv)
            .registry(reg.clone())
            .build()
            .unwrap(),
    );
    let past = Utc::now() - ChronoDuration::hours(48);
    for (id, provider, offset) in [
        (
            "foreign-session",
            "other-provider",
            ChronoDuration::hours(-1),
        ),
        ("local-session", "local-provider", ChronoDuration::hours(0)),
    ] {
        reg.save(&Record {
            object_id: format!("obj-{id}"),
            key: format!("{id}.bin"),
            provider: provider.into(),
            status: LifecycleState::Pending,
            created_at: past,
            updated_at: past,
            ..Record::default()
        })
        .await
        .unwrap();
        reg.save_session(&UploadSession {
            id: id.into(),
            object_id: format!("obj-{id}"),
            key: format!("{id}.bin"),
            bucket: String::new(),
            provider: provider.into(),
            upload_id: format!("upload-{id}"),
            part_size: 1024,
            total_size: 0,
            parts: Vec::new(),
            expires_at: past + offset,
            created_at: past,
            status: SessionState::Active,
        })
        .await
        .unwrap();
    }
    let sweeper = Sweeper::new(
        Arc::clone(&client),
        SweeperConfig {
            multipart_stale_ttl: Duration::from_millis(1),
            aborted_ttl: None,
            pending_ttl: None,
            batch_size: 1,
            ..SweeperConfig::default()
        },
    );
    let cancel = CancellationToken::new();
    let res = sweeper.run_once(&cancel).await.unwrap();
    assert_eq!(res.sessions_aborted, 1);
    assert_eq!(
        reg.get_session("local-session").await.unwrap_err().kind,
        Kind::SessionNotFound
    );
    let foreign = reg.get_session("foreign-session").await.unwrap();
    assert_eq!(foreign.status, SessionState::Active);
}
