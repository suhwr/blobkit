//! Pairwise differential equivalence tests comparing `MemoryDriver` and `FsDriver`
//! (port + expansion of Go `testutil/differential_test.go`).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;

use blobkit::provider::fs::{Config as FsConfig, FsDriver};
use blobkit::provider::memory::{Config as MemConfig, MemoryDriver};
use blobkit::{Driver, GetOptions, Kind, ListOptions, Object, PutOptions, body, is_not_found, is_permanent};

fn make_pair() -> (MemoryDriver, FsDriver, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mem = MemoryDriver::new(MemConfig {
        bucket: "diff-bucket".into(),
        ..MemConfig::default()
    });
    let fs = FsDriver::new(FsConfig {
        root_dir: dir.path().to_path_buf(),
        enable_sidecar_meta: true,
        ..FsConfig::default()
    })
    .unwrap();
    (mem, fs, dir)
}

#[tokio::test]
async fn differential_put_head_get_equivalence() {
    let (mem, fs, _dir) = make_pair();
    let key = "diff/data.bin";
    let data = b"differential equivalence payload 1234567890";
    let mut meta = BTreeMap::new();
    meta.insert("env".into(), "test".into());
    meta.insert("tenant".into(), "suhwr".into());

    let obj = Object {
        key: key.into(),
        content_type: "application/octet-stream".into(),
        metadata: meta.clone(),
        ..Object::default()
    };
    let opts = PutOptions {
        content_type: "application/octet-stream".into(),
        metadata: meta,
        ..PutOptions::sized(data.len())
    };

    let put_mem = mem.put(&obj, body(data.to_vec()), &opts).await.unwrap();
    let put_fs = fs.put(&obj, body(data.to_vec()), &opts).await.unwrap();
    assert_eq!(put_mem.size, put_fs.size);
    assert_eq!(put_mem.content_type, put_fs.content_type);
    assert_eq!(put_mem.checksum_sha256, put_fs.checksum_sha256);

    let head_mem = mem.head(key).await.unwrap();
    let head_fs = fs.head(key).await.unwrap();
    assert_eq!(head_mem.size, head_fs.size);
    assert_eq!(head_mem.content_type, head_fs.content_type);
    assert_eq!(head_mem.metadata, head_fs.metadata);

    let got_mem = mem.get(key, &GetOptions::default()).await.unwrap().bytes().await.unwrap();
    let got_fs = fs.get(key, &GetOptions::default()).await.unwrap().bytes().await.unwrap();
    assert_eq!(got_mem, got_fs);
}

#[tokio::test]
async fn differential_byte_range_and_empty_and_copy_and_rollback() {
    let (mem, fs, _dir) = make_pair();

    // Byte range
    let key = "diff/range.txt";
    let data = b"0123456789abcdefghijklmnopqrstuvwxyz";
    mem.put(&Object::at(key), body(data.to_vec()), &PutOptions::sized(data.len())).await.unwrap();
    fs.put(&Object::at(key), body(data.to_vec()), &PutOptions::sized(data.len())).await.unwrap();

    let range_opts = GetOptions {
        range: "bytes=5-9".into(),
        ..GetOptions::default()
    };
    let r_mem = mem.get(key, &range_opts).await.unwrap().bytes().await.unwrap();
    let r_fs = fs.get(key, &range_opts).await.unwrap().bytes().await.unwrap();
    assert_eq!(r_mem, b"56789");
    assert_eq!(r_mem, r_fs);

    // Empty object
    let ek = "diff/empty.txt";
    let pm = mem.put(&Object::at(ek), body(Vec::new()), &PutOptions::sized(0)).await.unwrap();
    let pf = fs.put(&Object::at(ek), body(Vec::new()), &PutOptions::sized(0)).await.unwrap();
    assert_eq!((pm.size, pf.size), (0, 0));

    // Size mismatch rollback
    let mk = "diff/mismatch.txt";
    let em = mem.put(&Object::at(mk), body("short"), &PutOptions::sized(100)).await.unwrap_err();
    let ef = fs.put(&Object::at(mk), body("short"), &PutOptions::sized(100)).await.unwrap_err();
    assert_eq!(em.kind, Kind::SizeMismatch);
    assert_eq!(ef.kind, Kind::SizeMismatch);
    assert_eq!(is_permanent(&em), is_permanent(&ef));
    assert!(is_not_found(&mem.head(mk).await.unwrap_err()));
    assert!(is_not_found(&fs.head(mk).await.unwrap_err()));

    // Delete idempotency
    mem.delete("diff/missing.txt").await.unwrap();
    fs.delete("diff/missing.txt").await.unwrap();

    // Copy equivalence
    mem.copy(key, "diff/copied.txt").await.unwrap();
    fs.copy(key, "diff/copied.txt").await.unwrap();
    assert_eq!(
        mem.head("diff/copied.txt").await.unwrap().size,
        fs.head("diff/copied.txt").await.unwrap().size
    );

    // List equivalence
    let lm = mem.list(&ListOptions { prefix: "diff/".into(), ..ListOptions::default() }).await.unwrap();
    let lf = fs.list(&ListOptions { prefix: "diff/".into(), ..ListOptions::default() }).await.unwrap();
    let km: Vec<_> = lm.objects.iter().map(|o| o.key.as_str()).collect();
    let kf: Vec<_> = lf.objects.iter().map(|o| o.key.as_str()).collect();
    assert_eq!(km, kf);
}
