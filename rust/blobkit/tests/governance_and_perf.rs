//! Phase 6 security, provider parity, concurrency, and performance audit tests.

use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use blobkit::cache::{EpochFencedCache, LruCache};
use blobkit::client::ClientBuilder;
use blobkit::keyed_mutex::KeyedMutex;
use blobkit::object::{Object, PutOptions};
use blobkit::provider::memory::{self, MemoryDriver};
use blobkit::registry::MemoryRegistry;
use blobkit::singleflight::Singleflight;
use tokio_util::sync::CancellationToken;

fn walk_rs_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.is_dir() {
            if p.file_name().and_then(|n| n.to_str()) == Some("target") {
                continue;
            }
            walk_rs_files(&p, out);
        } else if p.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(p);
        }
    }
}

#[test]
fn workspace_contains_zero_unsafe_code_and_forbids_unsafe_in_manifest() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let workspace_root = manifest_dir.parent().unwrap();

    // Verify workspace Cargo.toml explicitly forbids unsafe_code and denies panic/unwrap/expect/indexing.
    let cargo_toml = std::fs::read_to_string(workspace_root.join("Cargo.toml")).unwrap();
    assert!(cargo_toml.contains(r#"unsafe_code = "forbid""#));
    assert!(cargo_toml.contains(r#"unwrap_used = "deny""#));
    assert!(cargo_toml.contains(r#"expect_used = "deny""#));
    assert!(cargo_toml.contains(r#"panic = "deny""#));
    assert!(cargo_toml.contains(r#"indexing_slicing = "deny""#));

    // Scan every production source file across all crates for any `unsafe {` or `unsafe fn`.
    let mut rs_files = Vec::new();
    walk_rs_files(&workspace_root.join("crates"), &mut rs_files);
    walk_rs_files(&manifest_dir.join("src"), &mut rs_files);
    assert!(rs_files.len() >= 25, "expected full workspace crates");

    for file in rs_files {
        let src = std::fs::read_to_string(&file).unwrap();
        for (line_no, line) in src.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.starts_with("//") || trimmed.starts_with('*') {
                continue;
            }
            assert!(
                !trimmed.contains("unsafe {")
                    && !trimmed.starts_with("unsafe fn ")
                    && !trimmed.starts_with("pub unsafe fn ")
                    && !trimmed.starts_with("unsafe impl "),
                "forbidden unsafe construct found at {}:{}",
                file.display(),
                line_no + 1
            );
        }
    }
}

#[test]
fn all_eight_providers_instantiate_and_report_valid_capabilities() {
    use blobkit::Driver;
    use blobkit::SecretString;
    use blobkit::object::Capability;

    let tmp = tempfile::tempdir().unwrap();

    let mem = blobkit::provider::memory::MemoryDriver::new(blobkit::provider::memory::Config {
        name: "p-mem".into(),
        bucket: "b".into(),
        ..blobkit::provider::memory::Config::default()
    });
    assert_eq!(mem.name(), "p-mem");
    assert!(mem.capabilities().has(Capability::DIRECT_PUT | Capability::MULTIPART_SESSION));

    let fs = blobkit::provider::fs::FsDriver::new(blobkit::provider::fs::Config {
        name: "p-fs".into(),
        root_dir: tmp.path().join("fs"),
        ..blobkit::provider::fs::Config::default()
    })
    .unwrap();
    assert_eq!(fs.name(), "p-fs");
    assert!(fs.capabilities().has(Capability::DIRECT_PUT | Capability::MULTIPART_SESSION));

    let s3 = blobkit::provider::s3::S3Driver::new(blobkit::provider::s3::Config {
        name: "p-s3".into(),
        endpoint: "http://127.0.0.1:9000".into(),
        bucket: "b".into(),
        region: "us-east-1".into(),
        access_key_id: "AKIAEXAMPLE".into(),
        secret_access_key: SecretString::new("secret"),
        ..blobkit::provider::s3::Config::default()
    })
    .unwrap();
    assert_eq!(s3.name(), "p-s3");
    assert!(s3.capabilities().has(Capability::PRESIGN_GET | Capability::PRESIGN_PUT));

    let gdrive = blobkit::provider::gdrive::GDriveDriver::new(blobkit::provider::gdrive::Config {
        name: "p-gdrive".into(),
        folder_id: "folder-1".into(),
        bearer_token: Some(SecretString::new("tok")),
        ..blobkit::provider::gdrive::Config::default()
    })
    .unwrap();
    assert_eq!(gdrive.name(), "p-gdrive");
    assert!(gdrive.permanent_deleter().is_some());

    let gcs = blobkit::provider::gcs::GcsDriver::new(blobkit::provider::gcs::Config {
        name: "p-gcs".into(),
        bucket: "b".into(),
        bearer_token: Some(SecretString::new("tok")),
        ..blobkit::provider::gcs::Config::default()
    })
    .unwrap();
    assert_eq!(gcs.name(), "p-gcs");
    assert!(gcs.permanent_deleter().is_some());

    let azure = blobkit::provider::azure::AzureDriver::new(blobkit::provider::azure::Config {
        name: "p-azure".into(),
        account_name: "acct".into(),
        container: "c".into(),
        bearer_token: Some(SecretString::new("tok")),
        ..blobkit::provider::azure::Config::default()
    })
    .unwrap();
    assert_eq!(azure.name(), "p-azure");
    assert!(azure.permanent_deleter().is_some());

    let sftp_transport =
        Arc::new(blobkit::provider::sftp::LocalFsSftpTransport::new(tmp.path().join("sftp")).unwrap());
    let sftp = blobkit::provider::sftp::SftpDriver::with_transport(
        blobkit::provider::sftp::Config {
            name: "p-sftp".into(),
            host: "sftp.local".into(),
            user: "u".into(),
            password: Some(SecretString::new("p")),
            host_key: Some("ssh-ed25519 AAAATest".into()),
            ..blobkit::provider::sftp::Config::default()
        },
        sftp_transport,
    )
    .unwrap();
    assert_eq!(sftp.name(), "p-sftp");
    assert!(sftp.capabilities().has(Capability::DIRECT_PUT | Capability::MULTIPART_PUT));

    let webdav = blobkit::provider::webdav::WebDavDriver::new(blobkit::provider::webdav::Config {
        name: "p-webdav".into(),
        endpoint: "http://127.0.0.1:8080/dav".into(),
        ..blobkit::provider::webdav::Config::default()
    })
    .unwrap();
    assert_eq!(webdav.name(), "p-webdav");
    assert!(webdav.capabilities().has(Capability::DIRECT_PUT | Capability::COPY));
}

#[tokio::test]
async fn keyed_mutex_zero_memory_leak_after_2000_keys() {
    let km = KeyedMutex::<String>::new();
    for i in 0..2_000 {
        let guard = km.lock(format!("session-{i}")).await;
        drop(guard);
    }
    assert_eq!(km.tracked_len(), 0, "KeyedMutex leaked idle entries");
}

#[tokio::test]
async fn singleflight_50_way_stampede_collapse_and_cancellation_survival() {
    let sf = Arc::new(Singleflight::<String, usize>::new());
    let calls = Arc::new(AtomicUsize::new(0));

    // Launch caller 0 that cancels after 10ms, while 49 siblings wait for the 50ms work.
    let sf0 = Arc::clone(&sf);
    let calls0 = Arc::clone(&calls);
    let first = tokio::spawn(async move {
        let fut = sf0.run("hot-key".into(), async move {
            calls0.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok::<usize, blobkit::Error>(42)
        });
        let _ = tokio::time::timeout(Duration::from_millis(10), fut).await;
    });

    tokio::time::sleep(Duration::from_millis(5)).await;

    let mut handles = Vec::with_capacity(49);
    for _ in 0..49 {
        let sfc = Arc::clone(&sf);
        let cc = Arc::clone(&calls);
        handles.push(tokio::spawn(async move {
            sfc.run("hot-key".into(), async move {
                cc.fetch_add(1, Ordering::SeqCst);
                Ok::<usize, blobkit::Error>(99)
            })
            .await
            .unwrap()
        }));
    }

    first.await.unwrap();
    for h in handles {
        assert_eq!(h.await.unwrap(), 42);
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "50-way concurrent stampede must execute backend work exactly once"
    );
}

#[tokio::test]
async fn perf_audit_cache_and_keyset_reconcile_throughput() {
    // 1. Epoch-fenced LRU hot-hit micro-benchmark (10,000 lookups should finish in < 2s).
    let lru = Arc::new(LruCache::new(1024));
    let cache = EpochFencedCache::new(lru);
    for i in 0..512 {
        let ep = cache.snapshot_epoch();
        let obj = Object {
            key: format!("k-{i}"),
            size: i as i64,
            ..Object::default()
        };
        assert!(cache.set_if_fresh(ep, &obj.key, &obj, Duration::from_secs(60)));
    }
    let start = Instant::now();
    for i in 0..10_000 {
        let key = format!("k-{}", i % 512);
        assert!(cache.get(&key).is_some());
    }
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "cache lookup regression: {:?}",
        start.elapsed()
    );

    // 2. Bounded-concurrency keyset reconcile over 250 objects completes quickly with 0 anomalies.
    let driver = Arc::new(MemoryDriver::new(memory::Config {
        bucket: "perf-bucket".into(),
        ..memory::Config::default()
    }));
    let reg = Arc::new(MemoryRegistry::new());
    let client = ClientBuilder::new()
        .driver(driver)
        .registry(reg)
        .build()
        .unwrap();

    for i in 0..250 {
        let data = format!("payload-{i}").into_bytes();
        let len = data.len() as i64;
        client
            .put(
                Box::pin(Cursor::new(data)),
                PutOptions {
                    key: format!("bench/obj-{i:04}.txt"),
                    size: len,
                    explicit_size: true,
                    ..PutOptions::default()
                },
            )
            .await
            .unwrap();
    }

    let r_start = Instant::now();
    let cancel = CancellationToken::new();
    let report = client.reconcile(true, 8, &cancel).await.unwrap();
    assert_eq!(report.total_checked, 500); // 250 registry rows + 250 physical storage objects
    assert!(report.ghost_records.is_empty());
    assert!(report.orphan_objects.is_empty());
    assert!(report.mismatched_size.is_empty());
    assert!(
        r_start.elapsed() < Duration::from_secs(5),
        "reconcile regression: {:?}",
        r_start.elapsed()
    );
}
