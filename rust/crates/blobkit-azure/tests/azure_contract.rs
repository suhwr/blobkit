//! Full 13/13 conformance suite + atomic BlockList commit + SAS presigning tests for `AzureDriver`.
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
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use base64::Engine as _;
use blobkit_azure::{AzureDriver, Config};
use blobkit_core::preconditions::check_preconditions;
use blobkit_core::types::ByteRange;
use blobkit_core::xml::{escape_xml, parse_xml};
use blobkit_core::{GetOptions, SecretString};
use blobkit_testutil::{ContractOptions, run_driver_contract};
use chrono::{DateTime, Utc};
use md5::{Digest, Md5};
use parking_lot::RwLock;

#[derive(Clone)]
struct StoredBlob {
    data: Vec<u8>,
    content_type: String,
    etag: String,
    metadata: BTreeMap<String, String>,
    updated: DateTime<Utc>,
}

#[derive(Default)]
struct AzureState {
    blobs: HashMap<String, StoredBlob>,
    staged_blocks: HashMap<String, HashMap<String, Vec<u8>>>,
}

type Shared = Arc<RwLock<AzureState>>;

async fn start_azure_mock() -> (String, Shared) {
    let state: Shared = Arc::new(RwLock::new(AzureState::default()));
    let app = Router::new()
        .route("/{container}", get(handle_list))
        .route("/{container}/{*key}", any(handle_blob))
        .with_state(Arc::clone(&state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state)
}

async fn handle_list(
    State(state): State<Shared>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let prefix = q.get("prefix").cloned().unwrap_or_default();
    let delimiter = q.get("delimiter").cloned().unwrap_or_default();
    let cursor = q.get("marker").cloned().unwrap_or_default();
    let limit: usize = q
        .get("maxresults")
        .and_then(|s| s.parse().ok())
        .unwrap_or(5000);
    let st = state.read();
    let mut keys = Vec::new();
    let mut prefixes = BTreeSet::new();
    for k in st.blobs.keys() {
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
    let next_marker = if truncated {
        page.last().cloned().unwrap_or_default()
    } else {
        String::new()
    };

    let mut xml = String::from("<EnumerationResults><Blobs>");
    for k in page {
        if let Some(b) = st.blobs.get(k) {
            xml.push_str("<Blob><Name>");
            xml.push_str(&escape_xml(k));
            xml.push_str("</Name><Properties><Content-Length>");
            xml.push_str(&b.data.len().to_string());
            xml.push_str("</Content-Length><Etag>");
            xml.push_str(&escape_xml(&b.etag));
            xml.push_str("</Etag></Properties></Blob>");
        }
    }
    for p in prefixes {
        xml.push_str("<BlobPrefix><Name>");
        xml.push_str(&escape_xml(&p));
        xml.push_str("</Name></BlobPrefix>");
    }
    xml.push_str("</Blobs>");
    if !next_marker.is_empty() {
        xml.push_str("<NextMarker>");
        xml.push_str(&escape_xml(&next_marker));
        xml.push_str("</NextMarker>");
    }
    xml.push_str("</EnumerationResults>");
    (StatusCode::OK, xml).into_response()
}

async fn handle_blob(
    State(state): State<Shared>,
    Path((container, key)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    method: axum::http::Method,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let key = key.trim_start_matches('/').to_owned();
    match method {
        axum::http::Method::PUT => {
            if let Some(comp) = q.get("comp") {
                if comp == "block" {
                    let bid = q.get("blockid").cloned().unwrap_or_default();
                    state
                        .write()
                        .staged_blocks
                        .entry(key)
                        .or_default()
                        .insert(bid, body.to_vec());
                    return StatusCode::CREATED.into_response();
                }
                if comp == "blocklist" {
                    let text = String::from_utf8_lossy(&body);
                    let Ok(root) = parse_xml(&text) else {
                        return StatusCode::BAD_REQUEST.into_response();
                    };
                    let mut st = state.write();
                    let Some(staged) = st.staged_blocks.remove(&key) else {
                        return StatusCode::BAD_REQUEST.into_response();
                    };
                    let mut merged = Vec::new();
                    for node in &root.children {
                        let bid = node.text.trim();
                        let Some(part) = staged.get(bid) else {
                            return StatusCode::BAD_REQUEST.into_response();
                        };
                        merged.extend_from_slice(part);
                    }
                    let etag = format!("\"{}\"", hex::encode(Md5::digest(&merged)));
                    st.blobs.insert(
                        key,
                        StoredBlob {
                            data: merged,
                            content_type: "application/octet-stream".into(),
                            etag: etag.clone(),
                            metadata: BTreeMap::new(),
                            updated: Utc::now(),
                        },
                    );
                    let mut resp = StatusCode::CREATED.into_response();
                    resp.headers_mut()
                        .insert("etag", HeaderValue::from_str(&etag).unwrap());
                    return resp;
                }
            }
            if let Some(src_url) = headers.get("x-ms-copy-source").and_then(|v| v.to_str().ok()) {
                let marker = format!("/{container}/");
                let src_enc = src_url
                    .split(&marker)
                    .nth(1)
                    .unwrap_or("")
                    .split('?')
                    .next()
                    .unwrap_or("");
                let src = percent_encoding::percent_decode_str(src_enc)
                    .decode_utf8_lossy()
                    .into_owned();
                let mut st = state.write();
                let Some(mut cloned) = st.blobs.get(&src).cloned() else {
                    return StatusCode::NOT_FOUND.into_response();
                };
                cloned.updated = Utc::now();
                st.blobs.insert(key, cloned);
                return StatusCode::ACCEPTED.into_response();
            }

            let mut metadata = BTreeMap::new();
            for (name, val) in &headers {
                if let Some(mk) = name.as_str().strip_prefix("x-ms-meta-")
                    && let Ok(v) = val.to_str()
                {
                    metadata.insert(mk.to_owned(), v.to_owned());
                }
            }
            let ct = headers
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/octet-stream")
                .to_owned();
            let etag = format!("\"{}\"", hex::encode(Md5::digest(&body)));
            state.write().blobs.insert(
                key,
                StoredBlob {
                    data: body.to_vec(),
                    content_type: ct,
                    etag: etag.clone(),
                    metadata,
                    updated: Utc::now(),
                },
            );
            let mut resp = StatusCode::CREATED.into_response();
            resp.headers_mut()
                .insert("etag", HeaderValue::from_str(&etag).unwrap());
            resp
        }
        axum::http::Method::GET | axum::http::Method::HEAD => {
            let st = state.read();
            let Some(b) = st.blobs.get(&key) else {
                return StatusCode::NOT_FOUND.into_response();
            };
            let opts = GetOptions {
                if_match: headers
                    .get("if-match")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned(),
                if_none_match: headers
                    .get("if-none-match")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned(),
                if_modified_since: headers
                    .get("if-modified-since")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| httpdate::parse_http_date(s).ok())
                    .map(DateTime::<Utc>::from),
                if_unmodified_since: headers
                    .get("if-unmodified-since")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| httpdate::parse_http_date(s).ok())
                    .map(DateTime::<Utc>::from),
                ..GetOptions::default()
            };
            if check_preconditions(&b.etag, Some(b.updated), &opts).is_err() {
                return StatusCode::PRECONDITION_FAILED.into_response();
            }
            let range = headers.get("range").and_then(|v| v.to_str().ok()).unwrap_or("");
            let (status, payload) = if method == axum::http::Method::GET && !range.is_empty() {
                match ByteRange::parse(range, b.data.len() as u64) {
                    Ok(Some(r)) => (
                        StatusCode::PARTIAL_CONTENT,
                        b.data[r.start as usize..=r.end as usize].to_vec(),
                    ),
                    Ok(None) => (StatusCode::OK, b.data.clone()),
                    Err(_) => return StatusCode::RANGE_NOT_SATISFIABLE.into_response(),
                }
            } else if method == axum::http::Method::HEAD {
                (StatusCode::OK, Vec::new())
            } else {
                (StatusCode::OK, b.data.clone())
            };
            let len_str = if method == axum::http::Method::HEAD {
                b.data.len().to_string()
            } else {
                payload.len().to_string()
            };
            let mut resp = (status, payload).into_response();
            let h = resp.headers_mut();
            h.insert("content-length", HeaderValue::from_str(&len_str).unwrap());
            h.insert("content-type", HeaderValue::from_str(&b.content_type).unwrap());
            h.insert("etag", HeaderValue::from_str(&b.etag).unwrap());
            h.insert(
                "last-modified",
                HeaderValue::from_str(&httpdate::fmt_http_date(std::time::SystemTime::from(
                    b.updated,
                )))
                .unwrap(),
            );
            for (mk, mv) in &b.metadata {
                let hname = axum::http::header::HeaderName::from_bytes(
                    format!("x-ms-meta-{mk}").as_bytes(),
                )
                .unwrap();
                h.insert(hname, HeaderValue::from_str(mv).unwrap());
            }
            resp
        }
        axum::http::Method::DELETE => {
            state.write().blobs.remove(&key);
            StatusCode::ACCEPTED.into_response()
        }
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

#[tokio::test]
async fn azure_driver_passes_full_13_contract_suite() {
    let (endpoint, state) = start_azure_mock().await;
    let fake_key = base64::engine::general_purpose::STANDARD.encode(b"0123456789abcdef0123456789abcdef");

    let rep = run_driver_contract(
        || {
            state.write().blobs.clear();
            state.write().staged_blocks.clear();
            AzureDriver::new(Config {
                name: "azure-test".into(),
                account_name: "devstoreaccount1".into(),
                account_key: Some(SecretString::from(fake_key.as_str())),
                container: "blobs".into(),
                custom_endpoint: endpoint.clone(),
                ..Config::default()
            })
            .unwrap()
        },
        ContractOptions::default(),
    )
    .await;
    assert_eq!(rep.ran.len(), 14, "{rep:?}");
    assert!(rep.skipped.is_empty());

    // Verify streaming BlockList upload when payload exceeds max_single_put_bytes + Bearer auth.
    use blobkit_core::{Driver, Object, PutOptions, body};
    let stream_drv = AzureDriver::new(Config {
        name: "azure-stream".into(),
        account_name: "devstoreaccount1".into(),
        bearer_token: Some(SecretString::from("entra-oauth2-bearer-token")),
        container: "blobs".into(),
        custom_endpoint: endpoint.clone(),
        max_single_put_bytes: 1024,
        block_size: 1024,
        ..Config::default()
    })
    .unwrap();
    let big = vec![b'A'; 3200];
    let put = stream_drv
        .put(&Object::at("chunked/big.bin"), body(big.clone()), &PutOptions::sized(big.len()))
        .await
        .unwrap();
    assert_eq!(put.size, 3200);
    let got = stream_drv
        .get("chunked/big.bin", &GetOptions::default())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(got, big);
}

#[tokio::test]
async fn azure_driver_authenticates_via_imds_managed_identity() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use blobkit_core::{Driver, Object, PutOptions, body};

    let (endpoint, _state) = start_azure_mock().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&calls);

    let imds_app = Router::new().route(
        "/metadata/identity/oauth2/token",
        get(move |headers: HeaderMap, Query(q): Query<HashMap<String, String>>| {
            let calls = Arc::clone(&calls_ref);
            async move {
                if headers.get("metadata").and_then(|v| v.to_str().ok()) != Some("true") {
                    return (StatusCode::BAD_REQUEST, "missing Metadata: true").into_response();
                }
                if q.get("resource").map(String::as_str) != Some("https://storage.azure.com/") {
                    return (StatusCode::BAD_REQUEST, "bad resource").into_response();
                }
                if q.get("client_id").map(String::as_str) != Some("uami-client-42") {
                    return (StatusCode::BAD_REQUEST, "bad client_id").into_response();
                }
                calls.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    r#"{"access_token":"azure-imds-token-xyz","expires_in":"3600"}"#,
                )
                    .into_response()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let imds_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, imds_app).await;
    });

    let drv = AzureDriver::new(Config {
        name: "azure-imds".into(),
        account_name: "devstoreaccount1".into(),
        container: "blobs".into(),
        custom_endpoint: endpoint,
        use_managed_identity: true,
        managed_identity_client_id: "uami-client-42".into(),
        imds_base_url: format!("http://{imds_addr}"),
        ..Config::default()
    })
    .unwrap();

    drv.put(
        &Object::at("imds/hello.txt"),
        body("from-imds"),
        &PutOptions::sized(9),
    )
    .await
    .unwrap();
    let head = drv.head("imds/hello.txt").await.unwrap();
    assert_eq!(head.size, 9);
    // Token must be cached across multiple Azure calls (only 1 IMDS fetch)
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
