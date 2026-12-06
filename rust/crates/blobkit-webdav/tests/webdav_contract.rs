use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use blobkit_core::driver::Driver;
use blobkit_core::error::Kind;
use blobkit_core::object::ListOptions;
use blobkit_core::preconditions::check_preconditions;
use blobkit_core::secret::SecretString;
use blobkit_core::types::ByteRange;
use blobkit_core::xml::escape_xml;
use blobkit_testutil::contract::{ContractOptions, run_driver_contract};
use blobkit_webdav::{Config, WebDavDriver};
use chrono::{DateTime, Utc};
use md5::{Digest, Md5};
use parking_lot::RwLock;

#[derive(Clone)]
struct StoredItem {
    data: Vec<u8>,
    content_type: String,
    etag: String,
    updated_at: DateTime<Utc>,
}

#[derive(Default)]
struct DavState {
    items: RwLock<HashMap<String, StoredItem>>,
    inject_xxe: AtomicBool,
}

async fn handle_root(
    State(state): State<Arc<DavState>>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    handle_dav(state, method, String::new(), headers, Bytes::new()).await
}

async fn handle_path(
    State(state): State<Arc<DavState>>,
    method: Method,
    Path(path): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_dav(state, method, path, headers, body).await
}

async fn handle_dav(
    state: Arc<DavState>,
    method: Method,
    path: String,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let key = path.trim_start_matches('/').to_owned();
    let method_str = method.as_str();

    if method_str == "MKCOL" {
        return StatusCode::CREATED.into_response();
    }

    if method_str == "PROPFIND" {
        if state.inject_xxe.load(Ordering::SeqCst) {
            let xxe = r#"<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]><D:multistatus xmlns:D="DAV:"><D:response><D:href>/dav/&xxe;</D:href></D:response></D:multistatus>"#;
            return (StatusCode::MULTI_STATUS, xxe).into_response();
        }
        let items = state.items.read();
        let mut xml = String::from(
            r#"<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">"#,
        );
        // Include root collection entry to verify collection filtering
        xml.push_str(
            r#"<D:response><D:href>/dav/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop></D:propstat></D:response>"#,
        );
        for (k, item) in items.iter() {
            let href = format!("/dav/{}", blobkit_core::escape_url_path(k));
            let lm = httpdate::fmt_http_date(std::time::SystemTime::from(item.updated_at));
            xml.push_str(&format!(
                "<D:response><D:href>{}</D:href><D:propstat><D:prop><D:getcontentlength>{}</D:getcontentlength><D:getetag>{}</D:getetag><D:getcontenttype>{}</D:getcontenttype><D:getlastmodified>{}</D:getlastmodified><D:resourcetype/></D:prop></D:propstat></D:response>",
                escape_xml(&href),
                item.data.len(),
                escape_xml(&item.etag),
                escape_xml(&item.content_type),
                escape_xml(&lm),
            ));
        }
        xml.push_str("</D:multistatus>");
        return (StatusCode::MULTI_STATUS, xml).into_response();
    }

    if method_str == "COPY" {
        let Some(dest_hdr) = headers.get("destination").and_then(|v| v.to_str().ok()) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let dst_path = url::Url::parse(dest_hdr)
            .map(|u| u.path().to_owned())
            .unwrap_or_else(|_| dest_hdr.to_owned());
        let decoded = percent_encoding::percent_decode_str(&dst_path)
            .decode_utf8_lossy()
            .into_owned();
        let dst_key = decoded
            .strip_prefix("/dav/")
            .unwrap_or(decoded.trim_start_matches('/'))
            .to_owned();
        let mut items = state.items.write();
        let Some(src) = items.get(&key).cloned() else {
            return StatusCode::NOT_FOUND.into_response();
        };
        items.insert(dst_key, src);
        return StatusCode::CREATED.into_response();
    }

    match method {
        Method::PUT => {
            let ct = headers
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/octet-stream")
                .to_owned();
            let etag = format!("\"{}\"", hex::encode(Md5::digest(&body)));
            let item = StoredItem {
                data: body.to_vec(),
                content_type: ct,
                etag: etag.clone(),
                updated_at: Utc::now(),
            };
            state.items.write().insert(key, item);
            let mut resp = StatusCode::CREATED.into_response();
            if let Ok(v) = HeaderValue::from_str(&etag) {
                resp.headers_mut().insert("etag", v);
            }
            resp
        }
        Method::HEAD => {
            let items = state.items.read();
            let Some(item) = items.get(&key) else {
                return StatusCode::NOT_FOUND.into_response();
            };
            let mut resp = StatusCode::OK.into_response();
            if let Ok(v) = HeaderValue::from_str(&item.data.len().to_string()) {
                resp.headers_mut().insert("content-length", v);
            }
            if let Ok(v) = HeaderValue::from_str(&item.content_type) {
                resp.headers_mut().insert("content-type", v);
            }
            if let Ok(v) = HeaderValue::from_str(&item.etag) {
                resp.headers_mut().insert("etag", v);
            }
            let lm = httpdate::fmt_http_date(std::time::SystemTime::from(item.updated_at));
            if let Ok(v) = HeaderValue::from_str(&lm) {
                resp.headers_mut().insert("last-modified", v);
            }
            resp
        }
        Method::GET => {
            let items = state.items.read();
            let Some(item) = items.get(&key) else {
                return StatusCode::NOT_FOUND.into_response();
            };
            let mut opts = blobkit_core::object::GetOptions::default();
            if let Some(v) = headers.get("if-match").and_then(|v| v.to_str().ok()) {
                opts.if_match = v.to_owned();
            }
            if let Some(v) = headers.get("if-none-match").and_then(|v| v.to_str().ok()) {
                opts.if_none_match = v.to_owned();
            }
            if let Some(v) = headers.get("if-modified-since").and_then(|v| v.to_str().ok())
                && let Ok(t) = httpdate::parse_http_date(v)
            {
                opts.if_modified_since = Some(DateTime::<Utc>::from(t));
            }
            if let Some(v) = headers
                .get("if-unmodified-since")
                .and_then(|v| v.to_str().ok())
                && let Ok(t) = httpdate::parse_http_date(v)
            {
                opts.if_unmodified_since = Some(DateTime::<Utc>::from(t));
            }
            if check_preconditions(&item.etag, Some(item.updated_at), &opts).is_err() {
                return StatusCode::PRECONDITION_FAILED.into_response();
            }

            let (status, slice) = if let Some(range_hdr) =
                headers.get("range").and_then(|v| v.to_str().ok())
            {
                match ByteRange::parse(range_hdr, item.data.len() as u64) {
                    Ok(Some(br)) => (
                        StatusCode::PARTIAL_CONTENT,
                        item.data
                            .get(br.start as usize..=br.end as usize)
                            .unwrap_or(&[])
                            .to_vec(),
                    ),
                    Ok(None) => (StatusCode::OK, item.data.clone()),
                    Err(_) => return StatusCode::RANGE_NOT_SATISFIABLE.into_response(),
                }
            } else {
                (StatusCode::OK, item.data.clone())
            };

            let mut resp = (status, slice.clone()).into_response();
            if let Ok(v) = HeaderValue::from_str(&slice.len().to_string()) {
                resp.headers_mut().insert("content-length", v);
            }
            if let Ok(v) = HeaderValue::from_str(&item.content_type) {
                resp.headers_mut().insert("content-type", v);
            }
            if let Ok(v) = HeaderValue::from_str(&item.etag) {
                resp.headers_mut().insert("etag", v);
            }
            let lm = httpdate::fmt_http_date(std::time::SystemTime::from(item.updated_at));
            if let Ok(v) = HeaderValue::from_str(&lm) {
                resp.headers_mut().insert("last-modified", v);
            }
            resp
        }
        Method::DELETE => {
            state.items.write().remove(&key);
            StatusCode::NO_CONTENT.into_response()
        }
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

async fn start_dav_server() -> std::io::Result<(String, Arc<DavState>)> {
    let state = Arc::new(DavState::default());
    let app = Router::new()
        .route("/dav", any(handle_root))
        .route("/dav/", any(handle_root))
        .route("/dav/{*path}", any(handle_path))
        .with_state(Arc::clone(&state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok((format!("http://{addr}/dav"), state))
}

#[tokio::test]
async fn webdav_driver_passes_contract_and_rejects_xxe() {
    let (endpoint, state) = start_dav_server().await.unwrap();
    let state_for_factory = Arc::clone(&state);
    let endpoint_for_factory = endpoint.clone();

    run_driver_contract(
        || {
            state_for_factory.items.write().clear();
            WebDavDriver::new(Config {
                name: "webdav-test".into(),
                endpoint: endpoint_for_factory.clone(),
                username: "admin".into(),
                password: Some(SecretString::new("s3cr3t")),
                ..Config::default()
            })
            .unwrap()
        },
        ContractOptions {
            skip_presign: true,
            skip_multipart: true,
            ..ContractOptions::default()
        },
    )
    .await;

    // Verify hardened XXE/DOCTYPE rejection in PROPFIND XML parsing.
    let driver = WebDavDriver::new(Config {
        name: "webdav-test".into(),
        endpoint,
        username: "admin".into(),
        password: Some(SecretString::new("s3cr3t")),
        ..Config::default()
    })
    .unwrap();
    state.inject_xxe.store(true, Ordering::SeqCst);
    let err = driver.list(&ListOptions::default()).await.unwrap_err();
    assert_eq!(err.kind, Kind::SecurityViolation);
}
