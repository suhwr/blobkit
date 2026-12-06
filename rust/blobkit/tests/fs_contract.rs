//! The fs driver passes the contract suite, plus fs-specific checks (Go `provider/fs/*_test.go`).
#![allow(clippy::unwrap_used)]

use blobkit::provider::fs::{Config, FsDriver};
use blobkit::testutil::{ContractOptions, run_driver_contract};
use blobkit::{Driver, GetOptions, Kind, ListOptions, Object, PutOptions, body};

fn driver(dir: &std::path::Path, sidecar: bool) -> FsDriver {
    FsDriver::new(Config {
        root_dir: dir.to_path_buf(),
        enable_sidecar_meta: sidecar,
        ..Config::default()
    })
    .unwrap()
}

#[tokio::test]
async fn fs_driver_passes_contract_with_and_without_sidecar() {
    for sidecar in [false, true] {
        let dirs = std::sync::Mutex::new(Vec::new());
        let rep = run_driver_contract(
            || {
                let d = tempfile::tempdir().unwrap();
                let drv = driver(d.path(), sidecar);
                dirs.lock().unwrap().push(d);
                drv
            },
            ContractOptions::default(),
        )
        .await;
        assert_eq!(rep.ran.len(), 13, "sidecar={sidecar} {rep:?}");
        // No temp files or staging leftovers anywhere.
        for d in dirs.lock().unwrap().iter() {
            let leftovers: Vec<_> = walk(d.path())
                .into_iter()
                .filter(|p| p.contains(".tmp_"))
                .collect();
            assert!(leftovers.is_empty(), "{leftovers:?}");
        }
    }
}

fn walk(p: &std::path::Path) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(rd) = std::fs::read_dir(p) {
        for e in rd.flatten() {
            let path = e.path();
            out.push(path.to_string_lossy().into_owned());
            if path.is_dir() {
                out.extend(walk(&path));
            }
        }
    }
    out
}

#[tokio::test]
async fn layout_sidecar_and_guards_match_go() {
    let d = tempfile::tempdir().unwrap();
    let drv = driver(d.path(), true);
    let mut meta = std::collections::BTreeMap::new();
    meta.insert("a".to_string(), "b".to_string());
    let obj = Object {
        id: "0190abcd".into(),
        ..Object::at("groups/2026/01/02/x.webp")
    };
    let put = drv
        .put(
            &obj,
            body("RIFF"),
            &PutOptions {
                metadata: meta,
                ..PutOptions::sized(4)
            },
        )
        .await
        .unwrap();
    // md5("RIFF") as ETag, like Go.
    assert_eq!(
        put.etag,
        "\"3dd1d9c6e1c4a2a2dbc8fa0e09bda2ad\""
            .replace("3dd1d9c6e1c4a2a2dbc8fa0e09bda2ad", &hex_md5(b"RIFF"))
    );
    assert_eq!(put.content_type, "image/webp");
    let file = d.path().join("groups/2026/01/02/x.webp");
    assert_eq!(std::fs::read(&file).unwrap(), b"RIFF");
    let side: serde_json::Value = serde_json::from_slice(
        &std::fs::read(d.path().join("groups/2026/01/02/x.webp.meta.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(side["id"], "0190abcd");
    assert_eq!(side["key"], "groups/2026/01/02/x.webp");
    assert_eq!(side["metadata"]["a"], "b");
    let head = drv.head("groups/2026/01/02/x.webp").await.unwrap();
    assert_eq!(
        (head.id.as_str(), head.etag.as_str()),
        ("0190abcd", put.etag.as_str())
    );
    // Sidecars and the staging dir are not addressable; listing hides them.
    for k in ["groups/2026/01/02/x.webp.meta.json", ".staging/x"] {
        assert_eq!(
            drv.head(k).await.unwrap_err().kind,
            Kind::SecurityViolation,
            "{k}"
        );
    }
    let id = drv
        .create_multipart(&Object::at("m.bin"), &PutOptions::default())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(d.path().join(".staging").join(&id).join(".session.json")).unwrap(),
        b"{}"
    );
    let all = drv.list(&ListOptions::default()).await.unwrap();
    assert_eq!(
        all.objects
            .iter()
            .map(|o| o.key.as_str())
            .collect::<Vec<_>>(),
        ["groups/2026/01/02/x.webp"]
    );
    // fs range quirk: start == size with an explicit end gives an empty body.
    let r = drv
        .get(
            "groups/2026/01/02/x.webp",
            &GetOptions {
                range: "bytes=4-8".into(),
                ..GetOptions::default()
            },
        )
        .await
        .unwrap();
    assert!(r.bytes().await.unwrap().is_empty());
    assert!(drv.resolve_url("a b.txt").unwrap().starts_with("file:///"));
    assert!(drv.resolve_url("a b.txt").unwrap().ends_with("/a%20b.txt"));
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_out_of_root_is_rejected() {
    let d = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(outside.path(), d.path().join("link")).unwrap();
    let drv = driver(d.path(), false);
    let err = drv
        .put(
            &Object::at("link/escape.txt"),
            body("x"),
            &PutOptions::sized(1),
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind, Kind::SecurityViolation);
    assert!(
        std::fs::read_dir(outside.path()).unwrap().next().is_none(),
        "nothing written outside the root"
    );

    // Direct file symlink inside root must also be rejected on read (O_NOFOLLOW).
    let secret = outside.path().join("secret.txt");
    std::fs::write(&secret, b"top-secret").unwrap();
    std::os::unix::fs::symlink(&secret, d.path().join("sneaky.txt")).unwrap();
    let read_err = drv
        .get("sneaky.txt", &GetOptions::default())
        .await
        .unwrap_err();
    assert_eq!(read_err.kind, Kind::SecurityViolation);
    let head_err = drv.head("sneaky.txt").await.unwrap_err();
    assert_eq!(head_err.kind, Kind::SecurityViolation);
}

fn hex_md5(b: &[u8]) -> String {
    use md5::Digest;
    hex::encode(md5::Md5::digest(b))
}
