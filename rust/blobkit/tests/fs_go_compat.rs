//! Cross-runtime fs layout: a tree written by the Go fs driver (`tests/golden/fs_go`, made by
//! `tools/golden/gen.sh`) reads the same in Rust, and Rust writes byte-identical objects and
//! the same sidecar JSON fields for the same inputs.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::path::Path;

use blobkit::provider::fs::{Config, FsDriver};
use blobkit::{Driver, GetOptions, ListOptions, Object, PutOptions, body};

#[derive(serde::Deserialize)]
struct Row {
    key: String,
    id: String,
    size: i64,
    content_type: String,
    etag: String,
    checksum_sha256: String,
    metadata: Option<BTreeMap<String, String>>,
}

fn golden() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/fs_go")
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        let dst = to.join(e.file_name());
        if e.path().is_dir() {
            copy_tree(&e.path(), &dst)
        } else {
            std::fs::copy(e.path(), &dst).map(|_| ()).unwrap()
        }
    }
}

fn rows() -> Vec<Row> {
    serde_json::from_slice(&std::fs::read(golden().join("expected.json")).unwrap()).unwrap()
}

#[tokio::test]
async fn rust_reads_go_tree() {
    let tmp = tempfile::tempdir().unwrap();
    copy_tree(&golden().join("tree"), tmp.path());
    let d = FsDriver::new(Config {
        root_dir: tmp.path().into(),
        enable_sidecar_meta: true,
        ..Config::default()
    })
    .unwrap();
    for r in rows() {
        let h = d.head(&r.key).await.unwrap();
        assert_eq!(
            (
                &h.id,
                h.size,
                &h.content_type,
                &h.etag,
                &h.checksum_sha256,
                &h.metadata
            ),
            (
                &r.id,
                r.size,
                &r.content_type,
                &r.etag,
                &r.checksum_sha256,
                &r.metadata.clone().unwrap_or_default()
            ),
            "{}",
            r.key
        );
        let data = d
            .get(
                &r.key,
                &GetOptions {
                    if_match: r.etag.clone(),
                    ..GetOptions::default()
                },
            )
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(data.len() as i64, r.size);
    }
    let mut listed: Vec<String> = d
        .list(&ListOptions::default())
        .await
        .unwrap()
        .objects
        .into_iter()
        .map(|o| o.key)
        .collect();
    let mut want: Vec<String> = rows().into_iter().map(|r| r.key).collect();
    listed.sort();
    want.sort();
    assert_eq!(listed, want, "sidecars are not listed");
}

#[tokio::test]
async fn rust_writes_what_go_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let d = FsDriver::new(Config {
        root_dir: tmp.path().into(),
        enable_sidecar_meta: true,
        ..Config::default()
    })
    .unwrap();
    let go_tree = golden().join("tree");
    for r in rows() {
        let data = std::fs::read(go_tree.join(&r.key)).unwrap();
        let obj = Object {
            id: r.id.clone(),
            content_type: if r.key.ends_with(".txt") {
                r.content_type.clone()
            } else {
                String::new()
            },
            ..Object::at(&r.key)
        };
        let opts = PutOptions {
            metadata: r.metadata.clone().unwrap_or_default(),
            ..PutOptions::sized(data.len())
        };
        let put = d.put(&obj, body(data.clone()), &opts).await.unwrap();
        assert_eq!(
            (&put.etag, &put.checksum_sha256, &put.content_type),
            (&r.etag, &r.checksum_sha256, &r.content_type),
            "{}",
            r.key
        );
        assert_eq!(std::fs::read(tmp.path().join(&r.key)).unwrap(), data);
        let side = |root: &Path| -> serde_json::Value {
            let mut v: serde_json::Value = serde_json::from_slice(
                &std::fs::read(root.join(format!("{}.meta.json", r.key))).unwrap(),
            )
            .unwrap();
            let o = v.as_object_mut().unwrap();
            // Times differ by run; both must parse as RFC 3339.
            for t in ["created_at", "updated_at"] {
                let s = o.remove(t).unwrap();
                chrono::DateTime::parse_from_rfc3339(s.as_str().unwrap()).unwrap();
            }
            v
        };
        assert_eq!(side(tmp.path()), side(&go_tree), "sidecar of {}", r.key);
    }
}
