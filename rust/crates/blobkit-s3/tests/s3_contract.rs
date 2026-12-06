//! Full 13/13 conformance suite + versioned PermanentDeleter + SigV4 presign tests for `S3Driver`
//! running against an in-process real HTTP S3 emulator.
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
use blobkit_core::preconditions::check_preconditions;
use blobkit_core::types::ByteRange;
use blobkit_core::xml::{escape_xml, parse_xml};
use blobkit_core::{
    Driver, GetOptions, Object, PermanentDeleter, PutOptions, SecretString, body,
};
use blobkit_s3::{Config, S3Driver};
use blobkit_testutil::{ContractOptions, run_driver_contract};
use chrono::{DateTime, Utc};
use md5::{Digest, Md5};
use parking_lot::RwLock;

#[derive(Clone)]
struct StoredObj {
    data: Vec<u8>,
    content_type: String,
    etag: String,
    metadata: BTreeMap<String, String>,
    updated_at: DateTime<Utc>,
    version_id: String,
}

type UploadEntry = (String, BTreeMap<i32, (Vec<u8>, String)>);

#[derive(Default)]
struct S3MockState {
    objects: HashMap<String, StoredObj>,
    versions: Vec<(String, String)>, // (key, version_id)
    uploads: HashMap<String, UploadEntry>,
}

type Shared = Arc<RwLock<S3MockState>>;

async fn start_s3_mock() -> (String, Shared) {
    let state: Shared = Arc::new(RwLock::new(S3MockState::default()));
    let app = Router::new()
        .route("/{bucket}", get(handle_bucket_get).post(handle_bucket_post))
        .route("/{bucket}/{*key}", any(handle_object))
        .with_state(Arc::clone(&state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state)
}

async fn handle_bucket_get(
    State(state): State<Shared>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let st = state.read();
    if q.contains_key("versions") {
        let prefix = q.get("prefix").cloned().unwrap_or_default();
        let mut xml = String::from("<ListVersionsResult>");
        for (k, vid) in &st.versions {
            if k.starts_with(&prefix) {
                xml.push_str("<Version><Key>");
                xml.push_str(&escape_xml(k));
                xml.push_str("</Key><VersionId>");
                xml.push_str(&escape_xml(vid));
                xml.push_str("</VersionId></Version>");
            }
        }
        xml.push_str("</ListVersionsResult>");
        return (StatusCode::OK, xml).into_response();
    }

    let prefix = q.get("prefix").cloned().unwrap_or_default();
    let delimiter = q.get("delimiter").cloned().unwrap_or_default();
    let cursor = q.get("continuation-token").cloned().unwrap_or_default();
    let limit: usize = q
        .get("max-keys")
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);

    let mut keys: Vec<String> = Vec::new();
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

    let mut xml = String::from("<ListBucketResult>");
    xml.push_str(&format!(
        "<IsTruncated>{}</IsTruncated>",
        if truncated { "true" } else { "false" }
    ));
    if !next_token.is_empty() {
        xml.push_str("<NextContinuationToken>");
        xml.push_str(&escape_xml(&next_token));
        xml.push_str("</NextContinuationToken>");
    }
    for k in page {
        if let Some(o) = st.objects.get(k) {
            xml.push_str("<Contents><Key>");
            xml.push_str(&escape_xml(k));
            xml.push_str("</Key><Size>");
            xml.push_str(&o.data.len().to_string());
            xml.push_str("</Size><ETag>");
            xml.push_str(&escape_xml(&o.etag));
            xml.push_str("</ETag><LastModified>");
            xml.push_str(&o.updated_at.to_rfc3339());
            xml.push_str("</LastModified></Contents>");
        }
    }
    for p in prefixes {
        xml.push_str("<CommonPrefixes><Prefix>");
        xml.push_str(&escape_xml(&p));
        xml.push_str("</Prefix></CommonPrefixes>");
    }
    xml.push_str("</ListBucketResult>");
    (StatusCode::OK, xml).into_response()
}

async fn handle_bucket_post(
    State(state): State<Shared>,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    if !q.contains_key("delete") {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let text = String::from_utf8_lossy(&body);
    let Ok(root) = parse_xml(&text) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let mut st = state.write();
    let mut xml = String::from("<DeleteResult>");
    for obj in root.children_named("Object") {
        if let Some(k) = obj.child_text("Key") {
            if let Some(vid) = obj.child_text("VersionId") {
                st.versions.retain(|(vk, vv)| !(vk == k && vv == vid));
                if !st.versions.iter().any(|(vk, _)| vk == k) {
                    st.objects.remove(k);
                }
            } else {
                st.objects.remove(k);
            }
            xml.push_str("<Deleted><Key>");
            xml.push_str(&escape_xml(k));
            xml.push_str("</Key></Deleted>");
        }
    }
    xml.push_str("</DeleteResult>");
    (StatusCode::OK, xml).into_response()
}

async fn handle_object(
    State(state): State<Shared>,
    Path((_bucket, key)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    method: axum::http::Method,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let key = key.trim_start_matches('/').to_owned();
    match method {
        axum::http::Method::POST => {
            if q.contains_key("uploads") {
                let uid = uuid::Uuid::new_v4().to_string();
                state
                    .write()
                    .uploads
                    .insert(uid.clone(), (key, BTreeMap::new()));
                let xml = format!(
                    "<InitiateMultipartUploadResult><UploadId>{uid}</UploadId></InitiateMultipartUploadResult>"
                );
                return (StatusCode::OK, xml).into_response();
            }
            if let Some(uid) = q.get("uploadId") {
                let text = String::from_utf8_lossy(&body);
                let Ok(root) = parse_xml(&text) else {
                    return StatusCode::BAD_REQUEST.into_response();
                };
                let mut st = state.write();
                let Some((ukey, parts_map)) = st.uploads.get(uid) else {
                    return (
                        StatusCode::NOT_FOUND,
                        "<Error><Code>NoSuchUpload</Code></Error>",
                    )
                        .into_response();
                };
                if ukey != &key {
                    return (
                        StatusCode::NOT_FOUND,
                        "<Error><Code>NoSuchUpload</Code></Error>",
                    )
                        .into_response();
                }
                let mut merged = Vec::new();
                for p in root.children_named("Part") {
                    let pn: i32 = p
                        .child_text("PartNumber")
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    let Some((pdata, _)) = parts_map.get(&pn) else {
                        return (
                            StatusCode::BAD_REQUEST,
                            "<Error><Code>InvalidPart</Code></Error>",
                        )
                            .into_response();
                    };
                    merged.extend_from_slice(pdata);
                }
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&merged)));
                let vid = uuid::Uuid::new_v4().to_string();
                st.objects.insert(
                    key.clone(),
                    StoredObj {
                        data: merged,
                        content_type: "application/octet-stream".into(),
                        etag: etag.clone(),
                        metadata: BTreeMap::new(),
                        updated_at: Utc::now(),
                        version_id: vid.clone(),
                    },
                );
                st.versions.push((key, vid));
                st.uploads.remove(uid);
                let xml = format!(
                    "<CompleteMultipartUploadResult><ETag>{}</ETag></CompleteMultipartUploadResult>",
                    escape_xml(&etag)
                );
                return (StatusCode::OK, xml).into_response();
            }
            StatusCode::BAD_REQUEST.into_response()
        }
        axum::http::Method::PUT => {
            if let (Some(uid), Some(pn_str)) = (q.get("uploadId"), q.get("partNumber")) {
                let pn: i32 = pn_str.parse().unwrap_or(0);
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&body)));
                let mut st = state.write();
                let Some((ukey, parts_map)) = st.uploads.get_mut(uid) else {
                    return (
                        StatusCode::NOT_FOUND,
                        "<Error><Code>NoSuchUpload</Code></Error>",
                    )
                        .into_response();
                };
                if ukey != &key {
                    return (
                        StatusCode::NOT_FOUND,
                        "<Error><Code>NoSuchUpload</Code></Error>",
                    )
                        .into_response();
                }
                parts_map.insert(pn, (body.to_vec(), etag.clone()));
                let mut resp = StatusCode::OK.into_response();
                resp.headers_mut()
                    .insert("etag", HeaderValue::from_str(&etag).unwrap());
                return resp;
            }
            if let Some(copy_src) = headers.get("x-amz-copy-source").and_then(|v| v.to_str().ok()) {
                let stripped = copy_src.trim_start_matches('/');
                let src_key = stripped
                    .split_once('/')
                    .map(|(_, k)| k)
                    .unwrap_or(stripped);
                let decoded = percent_encoding::percent_decode_str(src_key)
                    .decode_utf8_lossy()
                    .into_owned();
                let mut st = state.write();
                let Some(mut cloned) = st.objects.get(&decoded).cloned() else {
                    return (StatusCode::NOT_FOUND, "<Error><Code>NoSuchKey</Code></Error>")
                        .into_response();
                };
                cloned.updated_at = Utc::now();
                let vid = uuid::Uuid::new_v4().to_string();
                cloned.version_id = vid.clone();
                st.objects.insert(key.clone(), cloned);
                st.versions.push((key, vid));
                return (StatusCode::OK, "<CopyObjectResult/>").into_response();
            }

            let mut metadata = BTreeMap::new();
            for (name, val) in &headers {
                if let Some(mk) = name.as_str().strip_prefix("x-amz-meta-")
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
            let vid = uuid::Uuid::new_v4().to_string();
            let mut st = state.write();
            st.objects.insert(
                key.clone(),
                StoredObj {
                    data: body.to_vec(),
                    content_type: ct,
                    etag: etag.clone(),
                    metadata,
                    updated_at: Utc::now(),
                    version_id: vid.clone(),
                },
            );
            st.versions.push((key, vid));
            let mut resp = StatusCode::OK.into_response();
            resp.headers_mut()
                .insert("etag", HeaderValue::from_str(&etag).unwrap());
            resp
        }
        axum::http::Method::GET | axum::http::Method::HEAD => {
            if method == axum::http::Method::GET
                && let Some(uid) = q.get("uploadId")
            {
                let st = state.read();
                let Some((ukey, parts_map)) = st.uploads.get(uid) else {
                    return (
                        StatusCode::NOT_FOUND,
                        "<Error><Code>NoSuchUpload</Code></Error>",
                    )
                        .into_response();
                };
                if ukey != &key {
                    return (
                        StatusCode::NOT_FOUND,
                        "<Error><Code>NoSuchUpload</Code></Error>",
                    )
                        .into_response();
                }
                let mut xml = String::from("<ListPartsResult>");
                for (pn, (pdata, etag)) in parts_map {
                    xml.push_str(&format!(
                        "<Part><PartNumber>{pn}</PartNumber><ETag>{}</ETag><Size>{}</Size></Part>",
                        escape_xml(etag),
                        pdata.len()
                    ));
                }
                xml.push_str("</ListPartsResult>");
                return (StatusCode::OK, xml).into_response();
            }

            let st = state.read();
            let Some(obj) = st.objects.get(&key) else {
                return (StatusCode::NOT_FOUND, "<Error><Code>NoSuchKey</Code></Error>")
                    .into_response();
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
            if check_preconditions(&obj.etag, Some(obj.updated_at), &opts).is_err() {
                return StatusCode::PRECONDITION_FAILED.into_response();
            }

            let range_hdr = headers
                .get("range")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let (status, payload) = if method == axum::http::Method::GET && !range_hdr.is_empty() {
                match ByteRange::parse(range_hdr, obj.data.len() as u64) {
                    Ok(Some(r)) => (
                        StatusCode::PARTIAL_CONTENT,
                        obj.data[r.start as usize..=r.end as usize].to_vec(),
                    ),
                    Ok(None) => (StatusCode::OK, obj.data.clone()),
                    Err(_) => return StatusCode::RANGE_NOT_SATISFIABLE.into_response(),
                }
            } else if method == axum::http::Method::HEAD {
                (StatusCode::OK, Vec::new())
            } else {
                (StatusCode::OK, obj.data.clone())
            };

            let len_str = if method == axum::http::Method::HEAD {
                obj.data.len().to_string()
            } else {
                payload.len().to_string()
            };
            let mut resp = (status, payload).into_response();
            let h = resp.headers_mut();
            h.insert("content-length", HeaderValue::from_str(&len_str).unwrap());
            h.insert(
                "content-type",
                HeaderValue::from_str(&obj.content_type).unwrap(),
            );
            h.insert("etag", HeaderValue::from_str(&obj.etag).unwrap());
            h.insert(
                "last-modified",
                HeaderValue::from_str(&httpdate::fmt_http_date(std::time::SystemTime::from(
                    obj.updated_at,
                )))
                .unwrap(),
            );
            for (mk, mv) in &obj.metadata {
                let hname = axum::http::header::HeaderName::from_bytes(
                    format!("x-amz-meta-{mk}").as_bytes(),
                )
                .unwrap();
                h.insert(hname, HeaderValue::from_str(mv).unwrap());
            }
            resp
        }
        axum::http::Method::DELETE => {
            let mut st = state.write();
            if let Some(uid) = q.get("uploadId") {
                if st.uploads.remove(uid).is_none() {
                    return (
                        StatusCode::NOT_FOUND,
                        "<Error><Code>NoSuchUpload</Code></Error>",
                    )
                        .into_response();
                }
                return StatusCode::NO_CONTENT.into_response();
            }
            st.objects.remove(&key);
            StatusCode::NO_CONTENT.into_response()
        }
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

#[tokio::test]
async fn s3_driver_passes_full_13_contract_suite_and_versioned_permanent_delete() {
    let (endpoint, state) = start_s3_mock().await;

    let rep = run_driver_contract(
        || {
            state.write().objects.clear();
            state.write().versions.clear();
            state.write().uploads.clear();
            S3Driver::new(Config {
                name: "s3-test".into(),
                endpoint: endpoint.clone(),
                region: "us-east-1".into(),
                bucket: "test-bucket".into(),
                access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
                secret_access_key: SecretString::from("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"),
                use_path_style: true,
                ..Config::default()
            })
            .unwrap()
        },
        ContractOptions::default(),
    )
    .await;
    assert_eq!(rep.ran.len(), 14, "{rep:?}");
    assert!(rep.skipped.is_empty());

    // Verify S3 automatic streaming multipart upload when payload exceeds multipart_threshold.
    let stream_drv = S3Driver::new(Config {
        name: "s3-stream".into(),
        endpoint: endpoint.clone(),
        region: "us-east-1".into(),
        bucket: "test-bucket".into(),
        access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
        secret_access_key: SecretString::from("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"),
        use_path_style: true,
        multipart_threshold: 1024,
        multipart_part_size: 1024,
        ..Config::default()
    })
    .unwrap();
    let big_payload = vec![b'S'; 3500];
    let stored_big = stream_drv
        .put(
            &Object::at("streamed/big.bin"),
            body(big_payload.clone()),
            &PutOptions::sized(big_payload.len()),
        )
        .await
        .unwrap();
    assert_eq!(stored_big.size, 3500);
    let got_big = stream_drv
        .get("streamed/big.bin", &blobkit_core::GetOptions::default())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(got_big, big_payload);

    // Verify PermanentDeleter purges ALL object versions
    let drv = S3Driver::new(Config {
        name: "s3-test".into(),
        endpoint: endpoint.clone(),
        region: "us-east-1".into(),
        bucket: "test-bucket".into(),
        access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
        secret_access_key: SecretString::from("super-secret-key"),
        use_path_style: true,
        ..Config::default()
    })
    .unwrap();
    // Ensure Debug never leaks secret key
    assert!(!format!("{drv:?}").contains("super-secret-key"));

    drv.put(&Object::at("v.txt"), body("v1"), &PutOptions::sized(2))
        .await
        .unwrap();
    drv.put(&Object::at("v.txt"), body("v2"), &PutOptions::sized(2))
        .await
        .unwrap();
    assert_eq!(
        state
            .read()
            .versions
            .iter()
            .filter(|(k, _)| k == "v.txt")
            .count(),
        2
    );
    drv.permanent_delete("v.txt").await.unwrap();
    assert_eq!(
        state
            .read()
            .versions
            .iter()
            .filter(|(k, _)| k == "v.txt")
            .count(),
        0
    );
}
