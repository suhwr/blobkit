//! Full conformance suite + logical ID & metadata preservation tests for `GcsDriver`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use blobkit_core::types::ByteRange;
use blobkit_core::{Driver, Object, PutOptions, SecretString, body};
use blobkit_gcs::{Config, GcsDriver};
use blobkit_testutil::{ContractOptions, run_driver_contract};
use chrono::{DateTime, Utc};
use md5::{Digest, Md5};
use parking_lot::RwLock;

#[derive(Clone)]
struct MockObj {
    name: String,
    bucket: String,
    content_type: String,
    data: Vec<u8>,
    etag: String,
    metadata: BTreeMap<String, String>,
    updated: DateTime<Utc>,
    generation: String,
}

#[derive(Default)]
struct GcsState {
    objects: HashMap<String, MockObj>,
}

type Shared = Arc<RwLock<GcsState>>;

async fn start_gcs_mock() -> (String, Shared) {
    let state: Shared = Arc::new(RwLock::new(GcsState::default()));
    let app = Router::new()
        .route("/upload/storage/v1/b/{bucket}/o", post(handle_upload))
        .route("/storage/v1/b/{bucket}/o", get(handle_list))
        .route(
            "/storage/v1/b/{bucket}/o/{object}",
            get(handle_get).delete(handle_delete),
        )
        .route(
            "/storage/v1/b/{src_b}/o/{src_o}/copyTo/b/{dst_b}/o/{dst_o}",
            post(handle_copy),
        )
        .with_state(Arc::clone(&state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state)
}

fn obj_json(o: &MockObj) -> serde_json::Value {
    serde_json::json!({
        "name": o.name,
        "bucket": o.bucket,
        "contentType": o.content_type,
        "size": o.data.len().to_string(),
        "etag": o.etag,
        "timeCreated": o.updated.to_rfc3339(),
        "updated": o.updated.to_rfc3339(),
        "metadata": o.metadata,
        "generation": o.generation,
    })
}

fn parse_multipart(headers: &HeaderMap, body: &[u8]) -> (serde_json::Value, Vec<u8>) {
    let ct = headers.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or("");
    let boundary = ct.split("boundary=").nth(1).unwrap_or("").trim();
    let delim = format!("--{boundary}").into_bytes();
    let mut positions = Vec::new();
    let mut i = 0;
    while i + delim.len() <= body.len() {
        if &body[i..i + delim.len()] == delim.as_slice() {
            positions.push(i);
            i += delim.len();
        } else {
            i += 1;
        }
    }
    let p1 = &body[positions[0] + delim.len()..positions[1]];
    let p2 = &body[positions[1] + delim.len()..positions[2]];
    let s1 = p1.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let s2 = p2.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let meta: serde_json::Value = serde_json::from_slice(&p1[s1 + 4..p1.len() - 2]).unwrap();
    (meta, p2[s2 + 4..p2.len() - 2].to_vec())
}

async fn handle_upload(
    State(state): State<Shared>,
    Path(bucket): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (meta, data) = parse_multipart(&headers, &body);
    let name = meta.get("name").and_then(|v| v.as_str()).unwrap_or("").to_owned();
    let ct = meta
        .get("contentType")
        .and_then(|v| v.as_str())
        .unwrap_or("application/octet-stream")
        .to_owned();
    let user_meta: BTreeMap<String, String> = meta
        .get("metadata")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default();
    let obj = MockObj {
        name: name.clone(),
        bucket,
        content_type: ct,
        etag: hex::encode(Md5::digest(&data)),
        data,
        metadata: user_meta,
        updated: Utc::now(),
        generation: uuid::Uuid::new_v4().to_string(),
    };
    let json = obj_json(&obj).to_string();
    state.write().objects.insert(name, obj);
    (StatusCode::OK, json).into_response()
}

async fn handle_get(
    State(state): State<Shared>,
    Path((_bucket, encoded)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let key = percent_encoding::percent_decode_str(&encoded)
        .decode_utf8_lossy()
        .into_owned();
    let st = state.read();
    let Some(o) = st.objects.get(&key) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if q.get("alt").map(String::as_str) == Some("media") {
        let range = headers.get("range").and_then(|v| v.to_str().ok()).unwrap_or("");
        if !range.is_empty() {
            return match ByteRange::parse(range, o.data.len() as u64) {
                Ok(Some(r)) => (
                    StatusCode::PARTIAL_CONTENT,
                    o.data[r.start as usize..=r.end as usize].to_vec(),
                )
                    .into_response(),
                Ok(None) => (StatusCode::OK, o.data.clone()).into_response(),
                Err(_) => StatusCode::RANGE_NOT_SATISFIABLE.into_response(),
            };
        }
        return (StatusCode::OK, o.data.clone()).into_response();
    }
    (StatusCode::OK, obj_json(o).to_string()).into_response()
}

async fn handle_delete(
    State(state): State<Shared>,
    Path((_bucket, encoded)): Path<(String, String)>,
) -> Response {
    let key = percent_encoding::percent_decode_str(&encoded)
        .decode_utf8_lossy()
        .into_owned();
    state.write().objects.remove(&key);
    StatusCode::NO_CONTENT.into_response()
}

async fn handle_copy(
    State(state): State<Shared>,
    Path((_sb, src_enc, dst_b, dst_enc)): Path<(String, String, String, String)>,
) -> Response {
    let src = percent_encoding::percent_decode_str(&src_enc)
        .decode_utf8_lossy()
        .into_owned();
    let dst = percent_encoding::percent_decode_str(&dst_enc)
        .decode_utf8_lossy()
        .into_owned();
    let mut st = state.write();
    let Some(mut cloned) = st.objects.get(&src).cloned() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    cloned.name = dst.clone();
    cloned.bucket = dst_b;
    cloned.updated = Utc::now();
    let resp = obj_json(&cloned).to_string();
    st.objects.insert(dst, cloned);
    (StatusCode::OK, resp).into_response()
}

async fn handle_list(
    State(state): State<Shared>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let prefix = q.get("prefix").cloned().unwrap_or_default();
    let delimiter = q.get("delimiter").cloned().unwrap_or_default();
    let cursor = q.get("pageToken").cloned().unwrap_or_default();
    let limit: usize = q
        .get("maxResults")
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);

    let st = state.read();
    let mut keys = Vec::new();
    let mut prefixes = BTreeSet::new();
    for k in st.objects.keys() {
        let Some(sub) = k.strip_prefix(&prefix) else {
            continue;
        };
        if !delimiter.is_empty()
            && let Some(i) = sub.find(&delimiter)
        {
            prefixes.insert(format!("{prefix}{}", &sub[..i + delimiter.len()]));
            continue;
        }
        keys.push(k.clone());
    }
    keys.sort();
    let start = if cursor.is_empty() {
        0
    } else {
        keys.partition_point(|k| k.as_str() <= cursor.as_str())
    };
    let slice = &keys[start..];
    let truncated = slice.len() > limit;
    let page = if truncated { &slice[..limit] } else { slice };
    let next_token = if truncated {
        page.last().cloned().unwrap_or_default()
    } else {
        String::new()
    };
    let items: Vec<_> = page
        .iter()
        .filter_map(|k| st.objects.get(k))
        .map(obj_json)
        .collect();
    (
        StatusCode::OK,
        serde_json::json!({
            "items": items,
            "prefixes": prefixes.into_iter().collect::<Vec<_>>(),
            "nextPageToken": next_token,
        })
        .to_string(),
    )
        .into_response()
}

#[tokio::test]
async fn gcs_passes_contract_and_preserves_logical_id_and_metadata() {
    let (base, state) = start_gcs_mock().await;

    // Generate ephemeral RSA-2048 PEM at test runtime to exercise real GCS V4 Signed URLs.
    let rsa_pem_out = std::process::Command::new("openssl")
        .args(["genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"])
        .output()
        .expect("openssl genpkey");
    assert!(rsa_pem_out.status.success());
    let rsa_pem = String::from_utf8(rsa_pem_out.stdout).unwrap();

    let rep = run_driver_contract(
        || {
            state.write().objects.clear();
            GcsDriver::new(Config {
                name: "gcs-test".into(),
                bucket: "gcs-bucket".into(),
                bearer_token: Some(SecretString::from("gcs-tok")),
                service_account_email: "blobkit@test-proj.iam.gserviceaccount.com".into(),
                private_key_pem: Some(SecretString::from(rsa_pem.as_str())),
                storage_api_base_url: format!("{base}/storage/v1"),
                upload_api_base_url: format!("{base}/upload/storage/v1"),
                ..Config::default()
            })
            .unwrap()
        },
        ContractOptions::default(),
    )
    .await;
    assert_eq!(rep.ran.len(), 14, "{rep:?}");
    assert!(rep.skipped.is_empty());

    // Verify logical ID + custom metadata preservation (Go commit d575ffe)
    let drv = GcsDriver::new(Config {
        name: "gcs-test".into(),
        bucket: "gcs-bucket".into(),
        bearer_token: Some(SecretString::from("gcs-tok")),
        storage_api_base_url: format!("{base}/storage/v1"),
        upload_api_base_url: format!("{base}/upload/storage/v1"),
        ..Config::default()
    })
    .unwrap();
    let mut meta = BTreeMap::new();
    meta.insert("tenant".into(), "shiro".into());
    let obj = Object {
        id: "01934b6e-logical-id".into(),
        key: "meta/test.bin".into(),
        metadata: meta.clone(),
        ..Object::default()
    };
    let saved = drv
        .put(
            &obj,
            body("abc"),
            &PutOptions {
                metadata: meta,
                ..PutOptions::sized(3)
            },
        )
        .await
        .unwrap();
    assert_eq!(saved.id, "01934b6e-logical-id");
    let head = drv.head("meta/test.bin").await.unwrap();
    assert_eq!(head.id, "01934b6e-logical-id");
    assert_eq!(head.metadata.get("tenant").map(String::as_str), Some("shiro"));
}

#[tokio::test]
async fn gcs_driver_authenticates_via_gce_metadata_server() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (base, _state) = start_gcs_mock().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&calls);

    let md_app = Router::new().route(
        "/computeMetadata/v1/instance/service-accounts/default/token",
        get(move |headers: HeaderMap| {
            let calls = Arc::clone(&calls_ref);
            async move {
                if headers
                    .get("metadata-flavor")
                    .and_then(|v| v.to_str().ok())
                    != Some("Google")
                {
                    return (StatusCode::FORBIDDEN, "missing Metadata-Flavor").into_response();
                }
                calls.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    serde_json::json!({
                        "access_token": "gce-auto-token-123",
                        "expires_in": 3600,
                        "token_type": "Bearer"
                    })
                    .to_string(),
                )
                    .into_response()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let md_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, md_app).await;
    });

    let drv = GcsDriver::new(Config {
        name: "gcs-gce".into(),
        bucket: "gcs-bucket".into(),
        use_gce_metadata: true,
        metadata_base_url: format!("http://{md_addr}"),
        storage_api_base_url: format!("{base}/storage/v1"),
        upload_api_base_url: format!("{base}/upload/storage/v1"),
        ..Config::default()
    })
    .unwrap();

    drv.put(
        &Object::at("gce/hello.txt"),
        body("from-gce"),
        &PutOptions::sized(8),
    )
    .await
    .unwrap();
    let head = drv.head("gce/hello.txt").await.unwrap();
    assert_eq!(head.size, 8);
    // Token must be cached across requests (only 1 metadata server fetch)
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
