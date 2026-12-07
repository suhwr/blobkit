//! Full conformance suite + stale-cache retry + OAuth2 refresh-token tests for `GDriveDriver`
//! running against an in-process real HTTP Google Drive v3 emulator.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use blobkit_core::types::ByteRange;
use blobkit_core::{Driver, Object, PutOptions, SecretString, body};
use blobkit_gdrive::auth::OAuth2Config;
use blobkit_gdrive::{Config, GDriveDriver};
use blobkit_testutil::{ContractOptions, run_driver_contract};
use chrono::{DateTime, Utc};
use md5::{Digest, Md5};
use parking_lot::RwLock;

#[derive(Clone)]
struct MockFile {
    id: String,
    name: String,
    mime_type: String,
    data: Vec<u8>,
    md5: String,
    app_properties: BTreeMap<String, String>,
    created_time: DateTime<Utc>,
    modified_time: DateTime<Utc>,
}

#[derive(Default)]
struct DriveState {
    files: HashMap<String, MockFile>, // file_id -> MockFile
}

type Shared = Arc<RwLock<DriveState>>;

async fn start_gdrive_mock() -> (String, Shared) {
    let state: Shared = Arc::new(RwLock::new(DriveState::default()));
    let app = Router::new()
        .route("/oauth/token", post(handle_token))
        .route("/drive/v3/files", get(handle_list))
        .route(
            "/drive/v3/files/{id}",
            get(handle_get_file).delete(handle_delete_file),
        )
        .route("/drive/v3/files/{id}/copy", post(handle_copy_file))
        .route("/upload/drive/v3/files", post(handle_upload_create))
        .route("/upload/drive/v3/files/{id}", patch(handle_upload_patch))
        .with_state(Arc::clone(&state));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state)
}

async fn handle_token() -> Response {
    (
        StatusCode::OK,
        serde_json::json!({
            "access_token": "mock-refreshed-token",
            "expires_in": 3600
        })
        .to_string(),
    )
        .into_response()
}

fn file_json(f: &MockFile) -> serde_json::Value {
    serde_json::json!({
        "id": f.id,
        "name": f.name,
        "mimeType": f.mime_type,
        "size": f.data.len().to_string(),
        "md5Checksum": f.md5,
        "createdTime": f.created_time.to_rfc3339(),
        "modifiedTime": f.modified_time.to_rfc3339(),
        "appProperties": f.app_properties,
    })
}

async fn handle_list(
    State(state): State<Shared>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let st = state.read();
    let qstr = q.get("q").cloned().unwrap_or_default();
    let parse_quoted = |marker: &str| {
        qstr.split(marker).nth(1).and_then(|rest| {
            let mut out = String::new();
            let mut chars = rest.chars();
            while let Some(c) = chars.next() {
                if c == '\\' {
                    if let Some(next) = chars.next() {
                        out.push(next);
                    }
                } else if c == '\'' {
                    return Some(out);
                } else {
                    out.push(c);
                }
            }
            None
        })
    };
    let key_filter = parse_quoted("value='").or_else(|| parse_quoted("name = '"));

    let files: Vec<serde_json::Value> = st
        .files
        .values()
        .filter(|f| match &key_filter {
            Some(target) => {
                f.app_properties
                    .get("blobkit_key")
                    .map(String::as_str)
                    == Some(target.as_str())
                    || &f.name == target
            }
            None => true,
        })
        .map(file_json)
        .collect();
    (
        StatusCode::OK,
        serde_json::json!({ "files": files }).to_string(),
    )
        .into_response()
}

async fn handle_get_file(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let st = state.read();
    let Some(f) = st.files.get(&id) else {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    };
    if q.get("alt").map(String::as_str) == Some("media") {
        let range = headers
            .get("range")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !range.is_empty() {
            return match ByteRange::parse(range, f.data.len() as u64) {
                Ok(Some(r)) => (
                    StatusCode::PARTIAL_CONTENT,
                    f.data[r.start as usize..=r.end as usize].to_vec(),
                )
                    .into_response(),
                Ok(None) => (StatusCode::OK, f.data.clone()).into_response(),
                Err(_) => StatusCode::RANGE_NOT_SATISFIABLE.into_response(),
            };
        }
        return (StatusCode::OK, f.data.clone()).into_response();
    }
    (StatusCode::OK, file_json(f).to_string()).into_response()
}

async fn handle_delete_file(State(state): State<Shared>, Path(id): Path<String>) -> Response {
    state.write().files.remove(&id);
    StatusCode::NO_CONTENT.into_response()
}

async fn handle_copy_file(
    State(state): State<Shared>,
    Path(id): Path<String>,
    body: Bytes,
) -> Response {
    let req: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    let dst_name = req
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_owned();
    let mut st = state.write();
    let Some(mut cloned) = st.files.get(&id).cloned() else {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    };
    cloned.id = uuid::Uuid::new_v4().to_string();
    cloned.name = dst_name;
    if let Some(props) = req
        .get("appProperties")
        .and_then(|v| serde_json::from_value::<BTreeMap<String, String>>(v.clone()).ok())
    {
        cloned.app_properties = props;
    }
    cloned.modified_time = Utc::now();
    let resp = file_json(&cloned).to_string();
    st.files.insert(cloned.id.clone(), cloned);
    (StatusCode::OK, resp).into_response()
}

fn parse_multipart_related(headers: &HeaderMap, body: &[u8]) -> (serde_json::Value, Vec<u8>) {
    let ct = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let boundary = ct
        .split("boundary=")
        .nth(1)
        .unwrap_or("")
        .trim();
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
    let part1_raw = &body[positions[0] + delim.len()..positions[1]];
    let part2_raw = &body[positions[1] + delim.len()..positions[2]];
    let sep = b"\r\n\r\n";
    let p1_split = part1_raw.windows(4).position(|w| w == sep).unwrap();
    let meta_bytes = &part1_raw[p1_split + 4..part1_raw.len() - 2];
    let p2_split = part2_raw.windows(4).position(|w| w == sep).unwrap();
    let data_bytes = &part2_raw[p2_split + 4..part2_raw.len() - 2];
    let meta: serde_json::Value = serde_json::from_slice(meta_bytes).unwrap();
    (meta, data_bytes.to_vec())
}

async fn handle_upload_create(
    State(state): State<Shared>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (meta, data) = parse_multipart_related(&headers, &body);
    let id = uuid::Uuid::new_v4().to_string();
    let now = Utc::now();
    let props: BTreeMap<String, String> = meta
        .get("appProperties")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default();
    let file = MockFile {
        id: id.clone(),
        name: meta.get("name").and_then(|v| v.as_str()).unwrap_or("").into(),
        mime_type: meta
            .get("mimeType")
            .and_then(|v| v.as_str())
            .unwrap_or("application/octet-stream")
            .into(),
        md5: hex::encode(Md5::digest(&data)),
        data,
        app_properties: props,
        created_time: now,
        modified_time: now,
    };
    let resp = file_json(&file).to_string();
    state.write().files.insert(id, file);
    (StatusCode::OK, resp).into_response()
}

async fn handle_upload_patch(
    State(state): State<Shared>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (meta, data) = parse_multipart_related(&headers, &body);
    // Real Google Drive API v3 rejects `parents` in PATCH with HTTP 403 `fieldNotWritable`.
    if meta.get("parents").is_some() {
        return (
            StatusCode::FORBIDDEN,
            r#"{"error":{"errors":[{"reason":"fieldNotWritable","message":"The parents field is not directly writable in update requests."}]}}"#,
        )
            .into_response();
    }
    let mut st = state.write();
    let Some(existing) = st.files.get_mut(&id) else {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    };
    existing.md5 = hex::encode(Md5::digest(&data));
    existing.data = data;
    existing.modified_time = Utc::now();
    if let Some(mt) = meta.get("mimeType").and_then(|v| v.as_str()) {
        existing.mime_type = mt.to_owned();
    }
    if let Some(props) = meta
        .get("appProperties")
        .and_then(|v| serde_json::from_value::<BTreeMap<String, String>>(v.clone()).ok())
    {
        existing.app_properties = props;
    }
    let resp = file_json(existing).to_string();
    (StatusCode::OK, resp).into_response()
}

#[tokio::test]
async fn gdrive_passes_contract_and_stale_cache_retry_and_oauth2() {
    let (base, state) = start_gdrive_mock().await;

    let rep = run_driver_contract(
        || {
            state.write().files.clear();
            GDriveDriver::new(Config {
                name: "gdrive-test".into(),
                folder_id: "root-folder-1".into(),
                oauth2: Some(OAuth2Config {
                    client_id: "cid".into(),
                    client_secret: SecretString::from("csec"),
                    refresh_token: SecretString::from("rtok"),
                    token_uri: format!("{base}/oauth/token"),
                }),
                drive_api_base_url: format!("{base}/drive/v3"),
                upload_api_base_url: format!("{base}/upload/drive/v3"),
                ..Config::default()
            })
            .unwrap()
        },
        ContractOptions {
            skip_presign: true,
            ..ContractOptions::default()
        },
    )
    .await;
    assert_eq!(rep.ran.len(), 13, "{rep:?}");

    // Verify stale cache invalidation & retry (Go commit a398f01)
    let drv = GDriveDriver::new(Config {
        name: "gdrive-stale".into(),
        folder_id: "root-folder-1".into(),
        bearer_token: Some(SecretString::from("static-tok")),
        drive_api_base_url: format!("{base}/drive/v3"),
        upload_api_base_url: format!("{base}/upload/drive/v3"),
        ..Config::default()
    })
    .unwrap();
    drv.put(&Object::at("cached.txt"), body("ok"), &PutOptions::sized(2))
        .await
        .unwrap();
    // Poison cache with a bogus file ID -> Driver must evict and re-resolve cleanly!
    drv.seed_cache_entry("cached.txt", "stale-deleted-id");
    let head = drv.head("cached.txt").await.unwrap();
    assert_eq!(head.size, 2);
}
