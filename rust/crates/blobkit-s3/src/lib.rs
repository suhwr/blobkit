//! Pure-Rust S3 / Cloudflare R2 / MinIO storage driver (`provider/s3`).
//!
//! Safety upgrades over Go:
//! - Credentials wrapped in [`SecretString`] (zeroized on drop, never logged).
//! - Pure-Rust `rustls` TLS + AWS SigV4 signing & presigning (zero heavy SDK bloat).
//! - Hardened XXE-proof XML parsing via [`blobkit_core::xml`].
//! - Implements both [`Driver`] and [`PermanentDeleter`] (versioned object + delete-marker purge).

pub mod credentials;
pub mod limiter;
pub mod sigv4;

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use blobkit_core::driver::{BatchDeleteOutcome, Driver, PermanentDeleter};
use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::http_util::get_condition_headers;
use blobkit_core::key::ValidatedKey;
use blobkit_core::object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions,
};
use blobkit_core::secret::SecretString;
use blobkit_core::size_reader::{SizeReader, read_next_chunk};
use blobkit_core::types::{ExpectedSize, PartNumber};
use blobkit_core::url::DEFAULT_PRESIGN_EXPIRY;
use blobkit_core::xml::{escape_xml, parse_xml};
use chrono::{DateTime, Utc};
use md5::Md5;
use reqwest::Method;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio_util::io::StreamReader;
use url::Url;

use crate::limiter::{DEFAULT_GLOBAL_MEMORY_LIMIT, MemoryLimiter};
use crate::sigv4::{Credentials, PresignRequest, SignRequest, presign_url, sign_headers};

pub const DEFAULT_MULTIPART_THRESHOLD: usize = 8 * 1024 * 1024;
pub const DEFAULT_MULTIPART_PART_SIZE: usize = 5 * 1024 * 1024;
pub const DEFAULT_MAX_RETRIES: u32 = 3;
pub const DEFAULT_REGION: &str = "auto";

/// S3-compatible provider configuration (`provider/s3/config.go`).
#[derive(Debug, Clone)]
pub struct Config {
    pub name: String,
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub access_key_id: String,
    pub secret_access_key: SecretString,
    pub session_token: Option<SecretString>,
    pub use_path_style: bool,
    pub public_base_url: String,
    pub max_retries: u32,
    pub multipart_threshold: usize,
    pub multipart_part_size: usize,
    pub request_timeout: Duration,
    pub memory_limiter: Option<MemoryLimiter>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            name: "s3".into(),
            endpoint: String::new(),
            region: DEFAULT_REGION.into(),
            bucket: String::new(),
            access_key_id: String::new(),
            secret_access_key: SecretString::default(),
            session_token: None,
            use_path_style: false,
            public_base_url: String::new(),
            max_retries: DEFAULT_MAX_RETRIES,
            multipart_threshold: DEFAULT_MULTIPART_THRESHOLD,
            multipart_part_size: DEFAULT_MULTIPART_PART_SIZE,
            request_timeout: Duration::from_secs(60),
            memory_limiter: None,
        }
    }
}

impl Config {
    /// Populates any unset credentials, region, or endpoint fields from standard AWS environment
    /// variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`,
    /// `AWS_REGION`/`AWS_DEFAULT_REGION`, `AWS_ENDPOINT_URL_S3`/`AWS_ENDPOINT_URL`) and
    /// `~/.aws/credentials`.
    #[must_use]
    pub fn with_env_fallback(mut self) -> Self {
        self.apply_env_fallback();
        self
    }

    pub(crate) fn apply_env_fallback(&mut self) {
        if self.access_key_id.trim().is_empty() && self.secret_access_key.is_empty()
            && let Some(resolved) = credentials::resolve_default_credentials()
        {
            self.access_key_id = resolved.access_key_id;
            self.secret_access_key = resolved.secret_access_key;
            if self.session_token.is_none() {
                self.session_token = resolved.session_token;
            }
        }
        if self.region.trim().is_empty()
            && let Ok(r) = std::env::var("AWS_REGION")
                .or_else(|_| std::env::var("AWS_DEFAULT_REGION"))
            && !r.trim().is_empty()
        {
            self.region = r.trim().to_owned();
        }
        if self.endpoint.trim().is_empty()
            && let Ok(ep) = std::env::var("AWS_ENDPOINT_URL_S3")
                .or_else(|_| std::env::var("AWS_ENDPOINT_URL"))
            && !ep.trim().is_empty()
        {
            self.endpoint = ep.trim().to_owned();
        }
    }
}

/// Pure-Rust S3 / R2 / MinIO [`Driver`] + [`PermanentDeleter`].
pub struct S3Driver {
    cfg: Config,
    scheme: String,
    base_host: String,
    creds: Credentials,
    http: reqwest::Client,
    limiter: MemoryLimiter,
    versioning_unsupported: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for S3Driver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Driver")
            .field("name", &self.cfg.name)
            .field("bucket", &self.cfg.bucket)
            .field("region", &self.cfg.region)
            .field("use_path_style", &self.cfg.use_path_style)
            .finish()
    }
}

impl S3Driver {
    pub fn new(mut cfg: Config) -> Result<Self> {
        if cfg.bucket.trim().is_empty() {
            return Err(Kind::BucketNotFound.into());
        }
        cfg.apply_env_fallback();
        if cfg.name.trim().is_empty() {
            cfg.name = "s3".into();
        }
        if cfg.region.trim().is_empty() {
            cfg.region = DEFAULT_REGION.into();
        }
        if cfg.endpoint.trim().is_empty() {
            cfg.endpoint = format!("https://s3.{}.amazonaws.com", cfg.region);
        }
        cfg.public_base_url = cfg.public_base_url.trim_end_matches('/').to_owned();
        let parsed = Url::parse(&cfg.endpoint)
            .map_err(|e| Error::new(Kind::Other, format!("s3 invalid endpoint: {e}")))?;
        let scheme = parsed.scheme().to_owned();
        let host = parsed
            .host_str()
            .ok_or_else(|| Error::new(Kind::Other, "s3 endpoint missing host"))?;
        let base_host = match parsed.port() {
            Some(p) => format!("{host}:{p}"),
            None => host.to_owned(),
        };
        let creds = Credentials {
            access_key_id: cfg.access_key_id.clone(),
            secret_access_key: cfg.secret_access_key.clone(),
            session_token: cfg.session_token.clone(),
            region: cfg.region.clone(),
        };
        // Match Go `NewPooledHTTPTransport` + `http.Client{Timeout: 0}`: do NOT apply a total
        // request timeout that would abort large streaming downloads/uploads mid-transfer.
        let mut http_builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(50)
            .tcp_keepalive(Duration::from_secs(30));
        if matches!(host, "127.0.0.1" | "localhost" | "[::1]" | "::1") {
            http_builder = http_builder.no_proxy();
        }
        let http = http_builder
            .build()
            .map_err(|e| Error::new(Kind::Other, format!("s3 http client build failed: {e}")))?;
        let limiter = cfg
            .memory_limiter
            .clone()
            .unwrap_or_else(|| MemoryLimiter::new(DEFAULT_GLOBAL_MEMORY_LIMIT));
        Ok(Self {
            cfg,
            scheme,
            base_host,
            creds,
            http,
            limiter,
            versioning_unsupported: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn err(&self, op: &str, key: &str, e: impl Into<Error>) -> Error {
        Error::wrap(op, key, &self.cfg.name, e)
    }

    fn endpoint_for(&self, key: Option<&str>) -> (String, String) {
        if self.cfg.use_path_style {
            let path = match key {
                Some(k) if !k.is_empty() => format!("/{}/{}", self.cfg.bucket, k.trim_start_matches('/')),
                _ => format!("/{}", self.cfg.bucket),
            };
            (self.base_host.clone(), path)
        } else {
            let host = format!("{}.{}", self.cfg.bucket, self.base_host);
            let path = match key {
                Some(k) if !k.is_empty() => format!("/{}", k.trim_start_matches('/')),
                _ => "/".into(),
            };
            (host, path)
        }
    }

    async fn send_signed(
        &self,
        op_key: (&str, &str),
        method: Method,
        obj_key: Option<&str>,
        query: &[(String, String)],
        extra_headers: &BTreeMap<String, String>,
        body_bytes: impl Into<bytes::Bytes>,
    ) -> Result<reqwest::Response> {
        let (op, key) = op_key;
        let body_bytes: bytes::Bytes = body_bytes.into();
        let (host, path) = self.endpoint_for(obj_key);
        let payload_hash = hex::encode(Sha256::digest(&body_bytes));
        let full_path = sigv4::canonical_uri(&path);
        let qs = sigv4::canonical_query(query);
        let url = if qs.is_empty() {
            format!("{}://{host}{full_path}", self.scheme)
        } else {
            format!("{}://{host}{full_path}?{qs}", self.scheme)
        };

        let mut attempt = 0u32;
        loop {
            let signed = sign_headers(
                &self.creds,
                &SignRequest {
                    method: method.as_str(),
                    host: &host,
                    path: &path,
                    query,
                    extra_headers,
                    payload_sha256: &payload_hash,
                    now: Utc::now(),
                },
            )?;

            let mut req = self.http.request(method.clone(), &url);
            for (k, v) in extra_headers {
                req = req.header(k.as_str(), v.as_str());
            }
            for (k, v) in &signed {
                req = req.header(k.as_str(), v.as_str());
            }
            if !body_bytes.is_empty() {
                req = req.body(body_bytes.clone());
            }

            let resp = req.send().await;
            match resp {
                Ok(r) if r.status().is_success() => return Ok(r),
                Ok(r) => {
                    let status = r.status();
                    let retry_after = r
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse::<u64>().ok())
                        .map(Duration::from_secs);
                    let err_body = r.text().await.unwrap_or_default();
                    let mapped = map_s3_status(status, &err_body, retry_after);
                    if attempt < self.cfg.max_retries && blobkit_core::is_transient(&mapped) {
                        attempt = attempt.saturating_add(1);
                        let backoff = retry_after.unwrap_or_else(|| {
                            let shift = attempt.saturating_sub(1).min(5);
                            Duration::from_millis(100u64.saturating_mul(1u64 << shift))
                        });
                        tokio::time::sleep(backoff.min(Duration::from_secs(5))).await;
                        continue;
                    }
                    return Err(self.err(op, key, mapped));
                }
                Err(e) => {
                    let mapped = if e.is_timeout() {
                        Error::new(Kind::DeadlineExceeded, e.to_string())
                    } else {
                        Error::new(Kind::ProviderUnavailable, e.to_string())
                    };
                    if attempt < self.cfg.max_retries {
                        attempt = attempt.saturating_add(1);
                        let shift = attempt.saturating_sub(1).min(5);
                        tokio::time::sleep(Duration::from_millis(
                            100u64.saturating_mul(1u64 << shift),
                        ))
                        .await;
                        continue;
                    }
                    return Err(self.err(op, key, mapped));
                }
            }
        }
    }

    fn parse_headers_object(&self, key: &str, headers: &reqwest::header::HeaderMap) -> Object {
        let size = headers
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let content_type = headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_owned();
        let etag = headers
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        let updated_at = headers
            .get("last-modified")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| httpdate::parse_http_date(s).ok())
            .map(DateTime::<Utc>::from);
        let mut metadata = BTreeMap::new();
        for (name, val) in headers {
            if let Some(meta_key) = name.as_str().strip_prefix("x-amz-meta-")
                && let Ok(v) = val.to_str()
            {
                metadata.insert(meta_key.to_owned(), v.to_owned());
            }
        }
        Object {
            key: key.to_owned(),
            bucket: self.cfg.bucket.clone(),
            size,
            content_type,
            etag,
            metadata,
            updated_at,
            created_at: updated_at,
            provider: self.cfg.name.clone(),
            status: LifecycleState::Committed,
            ..Object::default()
        }
    }

    async fn delete_objects_xml(
        &self,
        entries: &[(String, Option<String>)],
    ) -> Result<(Vec<String>, Vec<String>)> {
        if entries.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let mut xml = String::from(r#"<?xml version="1.0" encoding="UTF-8"?><Delete><Quiet>false</Quiet>"#);
        for (k, vid) in entries {
            xml.push_str("<Object><Key>");
            xml.push_str(&escape_xml(k));
            xml.push_str("</Key>");
            if let Some(v) = vid
                && !v.is_empty()
                && v != "null"
            {
                xml.push_str("<VersionId>");
                xml.push_str(&escape_xml(v));
                xml.push_str("</VersionId>");
            }
            xml.push_str("</Object>");
        }
        xml.push_str("</Delete>");
        let bytes = xml.into_bytes();
        let md5_b64 = base64::engine::general_purpose::STANDARD.encode(Md5::digest(&bytes));
        let mut hdrs = BTreeMap::new();
        hdrs.insert("content-type".into(), "application/xml".into());
        hdrs.insert("content-md5".into(), md5_b64);

        let resp = self
            .send_signed(
                ("delete_batch", ""),
                Method::POST,
                None,
                &[("delete".into(), String::new())],
                &hdrs,
                bytes,
            )
            .await?;
        let text = resp
            .text()
            .await
            .map_err(|e| self.err("delete_batch", "", Error::new(Kind::Other, e.to_string())))?;
        let mut deleted = Vec::new();
        let mut key_errors = Vec::new();
        if let Ok(root) = parse_xml(&text) {
            for node in root.children_named("Deleted") {
                if let Some(k) = node.child_text("Key") {
                    deleted.push(k.to_owned());
                }
            }
            for node in root.children_named("Error") {
                let k = node.child_text("Key").unwrap_or("");
                let code = node.child_text("Code").unwrap_or("Error");
                let msg = node.child_text("Message").unwrap_or("");
                key_errors.push(format!("{k}: {code} {msg}"));
            }
        }
        if deleted.is_empty() && key_errors.is_empty() {
            // If server returned empty success body with zero errors, treat requested keys as deleted.
            for (k, _) in entries {
                if !deleted.contains(k) {
                    deleted.push(k.clone());
                }
            }
        }
        Ok((deleted, key_errors))
    }

    async fn list_versions_for_key(&self, key: &str) -> Result<Vec<(String, Option<String>)>> {
        let mut out = Vec::new();
        let mut key_marker = String::new();
        let mut vid_marker = String::new();
        loop {
            let mut query = vec![
                ("versions".into(), String::new()),
                ("prefix".into(), key.to_owned()),
            ];
            if !key_marker.is_empty() {
                query.push(("key-marker".into(), key_marker.clone()));
            }
            if !vid_marker.is_empty() {
                query.push(("version-id-marker".into(), vid_marker.clone()));
            }
            let resp = self
                .send_signed(
                    ("list_versions", key),
                    Method::GET,
                    None,
                    &query,
                    &BTreeMap::new(),
                    Vec::new(),
                )
                .await?;
            let text = resp.text().await.map_err(|e| {
                self.err("list_versions", key, Error::new(Kind::Other, e.to_string()))
            })?;
            let Ok(root) = parse_xml(&text) else {
                break;
            };
            for tag in ["Version", "DeleteMarker"] {
                for node in root.children_named(tag) {
                    if node.child_text("Key") == Some(key) {
                        let vid = node
                            .child_text("VersionId")
                            .filter(|v| !v.is_empty() && *v != "null")
                            .map(str::to_owned);
                        out.push((key.to_owned(), vid));
                    }
                }
            }
            if root.child_text("IsTruncated") != Some("true") {
                break;
            }
            let next_km = root.child_text("NextKeyMarker").unwrap_or("").to_owned();
            let next_vm = root
                .child_text("NextVersionIdMarker")
                .unwrap_or("")
                .to_owned();
            if next_km.is_empty() && next_vm.is_empty() {
                break;
            }
            key_marker = next_km;
            vid_marker = next_vm;
        }
        Ok(out)
    }
}

fn check_xml_200_error(body: &str) -> Option<Error> {
    let root = parse_xml(body).ok()?;
    if root.name == "Error" {
        return Some(map_s3_status(reqwest::StatusCode::INTERNAL_SERVER_ERROR, body, None));
    }
    if let Some(err_node) = root.children_named("Error").next() {
        let code = err_node.child_text("Code").unwrap_or("InternalError");
        let msg = err_node.child_text("Message").unwrap_or(body);
        return Some(Error::new(
            Kind::ProviderUnavailable,
            format!("s3 200-OK XML error {code}: {msg}"),
        ));
    }
    None
}

fn map_s3_status(status: reqwest::StatusCode, body: &str, retry_after: Option<Duration>) -> Error {
    let code = parse_xml(body)
        .ok()
        .and_then(|n| n.child_text("Code").map(str::to_owned))
        .unwrap_or_default();

    let kind = match (status.as_u16(), code.as_str()) {
        (404, "NoSuchBucket") => Kind::BucketNotFound,
        (404, "NoSuchUpload") => Kind::SessionNotFound,
        (404, _) => Kind::ObjectNotFound,
        (401, _)
        | (
            403,
            "InvalidAccessKeyId" | "SignatureDoesNotMatch" | "ExpiredToken" | "InvalidToken",
        ) => Kind::InvalidCredentials,
        (403, _) => Kind::PermissionDenied,
        (405 | 501, _) => Kind::UnsupportedOperation,
        (304 | 412 | 416, _) => Kind::PreconditionFailed,
        (429, _) | (503, "SlowDown" | "Throttling" | "ThrottlingException") => Kind::RateLimited,
        (400, "EntityTooLarge") => Kind::UploadTooLarge,
        (400, "BadDigest" | "InvalidDigest") => Kind::ChecksumMismatch,
        (400, "RequestTimeout") => Kind::ProviderUnavailable,
        (400, "InvalidPart" | "InvalidPartOrder") => Kind::MultipartInvalidState,
        (500..=599, _) => Kind::ProviderUnavailable,
        _ => Kind::Other,
    };
    let mut err = Error::new(
        kind,
        format!("s3 status {} {}: {}", status.as_u16(), code, body),
    );
    if let Some(ra) = retry_after {
        err = err.with_retry_after(ra);
    }
    err
}

#[async_trait]
impl Driver for S3Driver {
    fn name(&self) -> &str {
        &self.cfg.name
    }

    fn capabilities(&self) -> Capability {
        Capability::DIRECT_PUT
            | Capability::MULTIPART_PUT
            | Capability::MULTIPART_SESSION
            | Capability::PRESIGN_GET
            | Capability::PRESIGN_PUT
            | Capability::BATCH_DELETE
            | Capability::BYTE_RANGE_GET
            | Capability::COPY
    }

    async fn put(&self, obj: &Object, body: Body, opts: &PutOptions) -> Result<Object> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        let expected = ExpectedSize::from_put_options(opts)?;
        let mut sr = SizeReader::with_expected(body, expected);

        let max_mem = self.limiter.max_bytes().max(1);
        let threshold = self.cfg.multipart_threshold.max(1).min(max_mem);
        let part_size = self.cfg.multipart_part_size.max(1).min(max_mem);

        let ct = if !opts.content_type.is_empty() {
            opts.content_type.clone()
        } else if !obj.content_type.is_empty() {
            obj.content_type.clone()
        } else {
            "application/octet-stream".into()
        };
        let meta = if opts.metadata.is_empty() {
            obj.metadata.clone()
        } else {
            opts.metadata.clone()
        };

        // Pre-acquire memory budget BEFORE reading chunk 1 + 1 probe byte.
        let probe_limit = threshold.saturating_add(1).min(max_mem);
        let effective_threshold = probe_limit.saturating_sub(1).max(1);
        let permit1 = self.limiter.acquire(probe_limit).await?;
        let mut chunk1 = read_next_chunk(&mut sr, probe_limit)
            .await
            .map_err(|e| self.err("put", vkey.as_str(), e))?;

        if chunk1.len() <= effective_threshold {
            // Single-shot PUT (zero-copy via bytes::Bytes).
            let data_len = chunk1.len();
            let sha = hex::encode(Sha256::digest(&chunk1));
            let md5_fallback = hex::encode(Md5::digest(&chunk1));
            let mut hdrs = BTreeMap::new();
            hdrs.insert("content-type".into(), ct.clone());
            for (k, v) in &meta {
                hdrs.insert(format!("x-amz-meta-{}", k.to_ascii_lowercase()), v.clone());
            }
            if !opts.cache_control.is_empty() {
                hdrs.insert("cache-control".into(), opts.cache_control.clone());
            }
            if !opts.content_disposition.is_empty() {
                hdrs.insert("content-disposition".into(), opts.content_disposition.clone());
            }

            let resp = self
                .send_signed(
                    ("put", vkey.as_str()),
                    Method::PUT,
                    Some(vkey.as_str()),
                    &[],
                    &hdrs,
                    chunk1,
                )
                .await?;
            drop(permit1);

            let etag = resp
                .headers()
                .get("etag")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("\"{md5_fallback}\""));
            let now = Utc::now();
            let mut stored = obj.clone();
            stored.bucket.clone_from(&self.cfg.bucket);
            stored.size = i64::try_from(data_len).unwrap_or(i64::MAX);
            stored.content_type = ct;
            stored.etag = etag;
            stored.checksum_sha256 = sha;
            stored.metadata = meta;
            stored.updated_at = Some(now);
            stored.created_at.get_or_insert(now);
            stored.provider.clone_from(&self.cfg.name);
            stored.status = LifecycleState::Committed;
            return Ok(stored);
        }

        // Stream exceeds threshold: split off the 1 probe byte and stream via S3 Multipart Upload.
        let mut carry = chunk1.split_off(effective_threshold);
        let upload_id = self.create_multipart(obj, opts).await?;
        let mut abort_guard = S3MultipartAbortGuard {
            armed: true,
            http: self.http.clone(),
            creds: self.creds.clone(),
            scheme: self.scheme.clone(),
            endpoint: self.endpoint_for(Some(vkey.as_str())),
            upload_id: upload_id.clone(),
        };

        let mut sha = Sha256::new();
        let mut total_bytes = 0u64;
        let mut completed = Vec::new();
        let mut part_no: i32 = 1;

        // Upload part 1 and release permit1 immediately before acquiring subsequent part permits.
        sha.update(&chunk1);
        let p1_len = chunk1.len();
        total_bytes = total_bytes.saturating_add(p1_len as u64);
        let etag1 = self
            .send_part_bytes(vkey.as_str(), &upload_id, part_no, chunk1)
            .await?;
        drop(permit1);
        completed.push(CompletedPart {
            part_number: part_no,
            etag: etag1,
            size: i64::try_from(p1_len).unwrap_or(i64::MAX),
        });
        part_no = part_no.saturating_add(1);

        // Pre-acquire MemoryLimiter permit BEFORE reading each subsequent part chunk.
        loop {
            let permit = self.limiter.acquire(part_size).await?;
            let rem = part_size.saturating_sub(carry.len());
            let mut next = std::mem::take(&mut carry);
            if rem > 0 {
                let more = read_next_chunk(&mut sr, rem)
                    .await
                    .map_err(|e| self.err("put", vkey.as_str(), e))?;
                next.extend_from_slice(&more);
            }
            if next.is_empty() {
                drop(permit);
                break;
            }
            sha.update(&next);
            let plen = next.len();
            total_bytes = total_bytes.saturating_add(plen as u64);
            let etag = self
                .send_part_bytes(vkey.as_str(), &upload_id, part_no, next)
                .await?;
            drop(permit);
            completed.push(CompletedPart {
                part_number: part_no,
                etag,
                size: i64::try_from(plen).unwrap_or(i64::MAX),
            });
            part_no = part_no.saturating_add(1);
        }

        let mut stored = self.complete_multipart(obj, &upload_id, &completed).await?;
        abort_guard.armed = false;
        let now = Utc::now();
        stored.bucket.clone_from(&self.cfg.bucket);
        stored.size = i64::try_from(total_bytes).unwrap_or(i64::MAX);
        stored.content_type = ct;
        stored.checksum_sha256 = hex::encode(sha.finalize());
        stored.metadata = meta;
        stored.updated_at = Some(now);
        stored.created_at.get_or_insert(now);
        stored.provider.clone_from(&self.cfg.name);
        stored.status = LifecycleState::Committed;
        Ok(stored)
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let vkey = ValidatedKey::parse(key)?;
        let mut hdrs = BTreeMap::new();
        for (k, v) in get_condition_headers(opts) {
            hdrs.insert(k.to_owned(), v);
        }

        let resp = self
            .send_signed(
                ("get", vkey.as_str()),
                Method::GET,
                Some(vkey.as_str()),
                &[],
                &hdrs,
                Vec::new(),
            )
            .await?;

        let obj = self.parse_headers_object(vkey.as_str(), resp.headers());
        let stream = futures::stream::try_unfold(resp, |mut r| async move {
            match r.chunk().await {
                Ok(Some(chunk)) => Ok(Some((chunk, r))),
                Ok(None) => Ok(None),
                Err(e) => Err(std::io::Error::other(e.to_string())),
            }
        });
        let reader = StreamReader::new(Box::pin(stream));
        Ok(ObjectReader {
            object: obj,
            body: Box::pin(reader),
        })
    }

    async fn head(&self, key: &str) -> Result<Object> {
        let vkey = ValidatedKey::parse(key)?;
        let resp = self
            .send_signed(
                ("head", vkey.as_str()),
                Method::HEAD,
                Some(vkey.as_str()),
                &[],
                &BTreeMap::new(),
                Vec::new(),
            )
            .await?;
        Ok(self.parse_headers_object(vkey.as_str(), resp.headers()))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        match self
            .send_signed(
                ("delete", vkey.as_str()),
                Method::DELETE,
                Some(vkey.as_str()),
                &[],
                &BTreeMap::new(),
                Vec::new(),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if e.is(Kind::ObjectNotFound) => Ok(()),
            Err(e) => Err(e),
        }
    }

    async fn delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome {
        if keys.is_empty() {
            return BatchDeleteOutcome::ok(Vec::new());
        }
        let mut entries = Vec::with_capacity(keys.len());
        let mut errs = Vec::new();
        for k in keys {
            match ValidatedKey::parse(k) {
                Ok(vk) => entries.push((vk.into_inner(), None)),
                Err(e) => errs.push(format!("{k}: {e}")),
            }
        }
        let mut deleted = Vec::new();
        for chunk in entries.chunks(1000) {
            match self.delete_objects_xml(chunk).await {
                Ok((d, kerrs)) => {
                    deleted.extend(d);
                    errs.extend(kerrs);
                }
                Err(e) => errs.push(e.to_string()),
            }
        }
        let error = if errs.is_empty() {
            None
        } else {
            Some(self.err("delete_batch", "", Error::new(Kind::Other, errs.join("; "))))
        };
        BatchDeleteOutcome::partial(deleted, error)
    }

    async fn copy(&self, src: &str, dst: &str) -> Result<()> {
        let vsrc = ValidatedKey::parse(src)?;
        let vdst = ValidatedKey::parse(dst)?;
        let mut hdrs = BTreeMap::new();
        hdrs.insert(
            "x-amz-copy-source".into(),
            format!("/{}/{}", self.cfg.bucket, vsrc.escape_url_path()),
        );
        // S3/R2/B2 reject self-copy unless metadata directive is REPLACE (Go `driver.go:873-875`).
        if vsrc == vdst {
            hdrs.insert("x-amz-metadata-directive".into(), "REPLACE".into());
        }
        let resp = self
            .send_signed(
                ("copy", vdst.as_str()),
                Method::PUT,
                Some(vdst.as_str()),
                &[],
                &hdrs,
                Vec::new(),
            )
            .await?;
        let body = resp.text().await.unwrap_or_default();
        if let Some(err) = check_xml_200_error(&body) {
            return Err(self.err("copy", vdst.as_str(), err));
        }
        Ok(())
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        let mut query = vec![("list-type".into(), "2".into())];
        if !opts.prefix.is_empty() {
            query.push(("prefix".into(), opts.prefix.clone()));
        }
        if !opts.delimiter.is_empty() {
            query.push(("delimiter".into(), opts.delimiter.clone()));
        }
        if !opts.cursor.is_empty() {
            query.push(("continuation-token".into(), opts.cursor.clone()));
        }
        if opts.limit > 0 {
            query.push(("max-keys".into(), opts.limit.min(1000).to_string()));
        }
        let resp = self
            .send_signed(
                ("list", &opts.prefix),
                Method::GET,
                None,
                &query,
                &BTreeMap::new(),
                Vec::new(),
            )
            .await?;
        let text = resp
            .text()
            .await
            .map_err(|e| self.err("list", &opts.prefix, Error::new(Kind::Other, e.to_string())))?;
        let root = parse_xml(&text)?;
        let mut res = ListResult {
            is_truncated: root.child_text("IsTruncated") == Some("true"),
            next_cursor: root
                .child_text("NextContinuationToken")
                .unwrap_or("")
                .to_owned(),
            ..ListResult::default()
        };
        for item in root.children_named("Contents") {
            let key = item.child_text("Key").unwrap_or("").to_owned();
            let size = item
                .child_text("Size")
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0);
            let etag = item.child_text("ETag").unwrap_or("").to_owned();
            let updated = item
                .child_text("LastModified")
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc));
            res.objects.push(Object {
                key,
                bucket: self.cfg.bucket.clone(),
                size,
                etag,
                updated_at: updated,
                created_at: updated,
                provider: self.cfg.name.clone(),
                status: LifecycleState::Committed,
                ..Object::default()
            });
        }
        for cp in root.children_named("CommonPrefixes") {
            if let Some(p) = cp.child_text("Prefix") {
                res.common_prefixes.push(p.to_owned());
            }
        }
        Ok(res)
    }

    async fn presign_get(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl> {
        let vkey = ValidatedKey::parse(key)?;
        let expiry = opts.expiry.unwrap_or(DEFAULT_PRESIGN_EXPIRY);
        let now = Utc::now();
        let (host, path) = self.endpoint_for(Some(vkey.as_str()));
        let mut extra_q: Vec<(String, String)> = opts
            .query_params
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if !opts.content_disposition.is_empty() {
            extra_q.push((
                "response-content-disposition".into(),
                opts.content_disposition.clone(),
            ));
        }
        let empty_hdrs = BTreeMap::new();
        let url = presign_url(
            &self.creds,
            &PresignRequest {
                scheme: &self.scheme,
                host: &host,
                path: &path,
                method: "GET",
                expiry,
                extra_query: &extra_q,
                signed_headers: &empty_hdrs,
                now,
            },
        )?;
        let expires_at = now
            + chrono::Duration::from_std(expiry).unwrap_or_else(|_| chrono::Duration::minutes(15));
        Ok(PresignedUrl {
            url,
            method: "GET".into(),
            expires_at,
            signed_headers: BTreeMap::new(),
        })
    }

    async fn presign_put(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl> {
        let vkey = ValidatedKey::parse(key)?;
        let expiry = opts.expiry.unwrap_or(DEFAULT_PRESIGN_EXPIRY);
        let now = Utc::now();
        let (host, path) = self.endpoint_for(Some(vkey.as_str()));
        let extra_q: Vec<(String, String)> = opts
            .query_params
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let mut signed_hdrs = BTreeMap::new();
        if !opts.content_type.is_empty() {
            signed_hdrs.insert("content-type".into(), opts.content_type.clone());
        }
        if !opts.content_disposition.is_empty() {
            signed_hdrs.insert(
                "content-disposition".into(),
                opts.content_disposition.clone(),
            );
        }
        let url = presign_url(
            &self.creds,
            &PresignRequest {
                scheme: &self.scheme,
                host: &host,
                path: &path,
                method: "PUT",
                expiry,
                extra_query: &extra_q,
                signed_headers: &signed_hdrs,
                now,
            },
        )?;
        let expires_at = now
            + chrono::Duration::from_std(expiry).unwrap_or_else(|_| chrono::Duration::minutes(15));
        Ok(PresignedUrl {
            url,
            method: "PUT".into(),
            expires_at,
            signed_headers: signed_hdrs,
        })
    }

    fn resolve_url(&self, key: &str) -> Result<String> {
        let vkey = ValidatedKey::parse(key)?;
        if !self.cfg.public_base_url.is_empty() {
            return Ok(format!(
                "{}/{}",
                self.cfg.public_base_url,
                vkey.escape_url_path()
            ));
        }
        let (host, path) = self.endpoint_for(Some(vkey.as_str()));
        Ok(format!(
            "{}://{host}{}",
            self.scheme,
            sigv4::canonical_uri(&path)
        ))
    }

    async fn create_multipart(&self, obj: &Object, opts: &PutOptions) -> Result<String> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        let mut hdrs = BTreeMap::new();
        let ct = if !opts.content_type.is_empty() {
            opts.content_type.clone()
        } else if !obj.content_type.is_empty() {
            obj.content_type.clone()
        } else {
            "application/octet-stream".into()
        };
        hdrs.insert("content-type".into(), ct);
        let meta = if opts.metadata.is_empty() {
            &obj.metadata
        } else {
            &opts.metadata
        };
        for (k, v) in meta {
            hdrs.insert(format!("x-amz-meta-{}", k.to_ascii_lowercase()), v.clone());
        }
        if !opts.cache_control.is_empty() {
            hdrs.insert("cache-control".into(), opts.cache_control.clone());
        }
        if !opts.content_disposition.is_empty() {
            hdrs.insert(
                "content-disposition".into(),
                opts.content_disposition.clone(),
            );
        }
        let resp = self
            .send_signed(
                ("create_multipart", vkey.as_str()),
                Method::POST,
                Some(vkey.as_str()),
                &[("uploads".into(), String::new())],
                &hdrs,
                Vec::new(),
            )
            .await?;
        let text = resp.text().await.map_err(|e| {
            self.err("create_multipart", vkey.as_str(), Error::new(Kind::Other, e.to_string()))
        })?;
        let root = parse_xml(&text)?;
        root.child_text("UploadId")
            .map(str::to_owned)
            .ok_or_else(|| self.err("create_multipart", vkey.as_str(), Error::new(Kind::Other, "missing UploadId")))
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: i32,
        body: Body,
        size: i64,
    ) -> Result<String> {
        let vkey = ValidatedKey::parse(key)?;
        if upload_id.is_empty() {
            return Err(self.err("upload_part", vkey.as_str(), Kind::InvalidId));
        }
        let pnum = PartNumber::from_i32(part_number)?;
        let exact = u64::try_from(size)
            .map_err(|_| self.err("upload_part", vkey.as_str(), Kind::SizeMismatch))?;
        let reserve = usize::try_from(exact).unwrap_or(usize::MAX).max(1);
        let _permit = self.limiter.acquire(reserve).await?;
        let mut sr = SizeReader::new(body, Some(exact));
        let mut data = Vec::new();
        sr.read_to_end(&mut data)
            .await
            .map_err(|e| self.err("upload_part", vkey.as_str(), e))?;

        self.send_part_bytes(vkey.as_str(), upload_id, pnum.as_i32(), data)
            .await
    }

    async fn complete_multipart(
        &self,
        obj: &Object,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<Object> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        if upload_id.is_empty() {
            return Err(self.err("complete_multipart", vkey.as_str(), Kind::InvalidId));
        }
        if parts.is_empty() {
            return Err(self.err(
                "complete_multipart",
                vkey.as_str(),
                Kind::MultipartInvalidState,
            ));
        }
        let mut sorted: Vec<(PartNumber, &CompletedPart)> = Vec::with_capacity(parts.len());
        for p in parts {
            let pn = PartNumber::from_i32(p.part_number)?;
            sorted.push((pn, p));
        }
        sorted.sort_by_key(|(pn, _)| *pn);
        if sorted.windows(2).any(|w| w.first().map(|x| x.0) == w.get(1).map(|x| x.0)) {
            return Err(self.err(
                "complete_multipart",
                vkey.as_str(),
                Kind::MultipartInvalidState,
            ));
        }

        let mut xml = String::from("<CompleteMultipartUpload>");
        for (pn, p) in &sorted {
            xml.push_str("<Part><PartNumber>");
            xml.push_str(&pn.get().to_string());
            xml.push_str("</PartNumber><ETag>");
            xml.push_str(&escape_xml(&p.etag));
            xml.push_str("</ETag></Part>");
        }
        xml.push_str("</CompleteMultipartUpload>");

        let mut hdrs = BTreeMap::new();
        hdrs.insert("content-type".into(), "application/xml".into());
        let resp = self
            .send_signed(
                ("complete_multipart", vkey.as_str()),
                Method::POST,
                Some(vkey.as_str()),
                &[("uploadId".into(), upload_id.to_owned())],
                &hdrs,
                xml.into_bytes(),
            )
            .await?;
        let text = resp.text().await.unwrap_or_default();
        if let Some(err) = check_xml_200_error(&text) {
            return Err(self.err("complete_multipart", vkey.as_str(), err));
        }
        let etag = parse_xml(&text)
            .ok()
            .and_then(|r| r.child_text("ETag").map(str::to_owned))
            .unwrap_or_default();
        let mut head = self.head(vkey.as_str()).await.unwrap_or_else(|_| {
            let mut o = obj.clone();
            o.etag = etag.clone();
            o
        });
        if !etag.is_empty() {
            head.etag = etag;
        }
        Ok(head)
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        if upload_id.is_empty() {
            return Err(self.err("abort_multipart", vkey.as_str(), Kind::SessionNotFound));
        }
        match self
            .send_signed(
                ("abort_multipart", vkey.as_str()),
                Method::DELETE,
                Some(vkey.as_str()),
                &[("uploadId".into(), upload_id.to_owned())],
                &BTreeMap::new(),
                Vec::new(),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if e.is(Kind::ObjectNotFound) => {
                Err(self.err("abort_multipart", vkey.as_str(), Kind::SessionNotFound))
            }
            Err(e) => Err(e),
        }
    }

    async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>> {
        let vkey = ValidatedKey::parse(key)?;
        if upload_id.is_empty() {
            return Err(self.err("list_parts", vkey.as_str(), Kind::InvalidId));
        }
        let mut out = Vec::new();
        let mut marker = String::new();
        loop {
            let mut query = vec![("uploadId".into(), upload_id.to_owned())];
            if !marker.is_empty() {
                query.push(("part-number-marker".into(), marker.clone()));
            }
            let resp = self
                .send_signed(
                    ("list_parts", vkey.as_str()),
                    Method::GET,
                    Some(vkey.as_str()),
                    &query,
                    &BTreeMap::new(),
                    Vec::new(),
                )
                .await?;
            let text = resp.text().await.map_err(|e| {
                self.err("list_parts", vkey.as_str(), Error::new(Kind::Other, e.to_string()))
            })?;
            let root = parse_xml(&text)?;
            for p in root.children_named("Part") {
                let part_number = p
                    .child_text("PartNumber")
                    .and_then(|s| s.parse::<i32>().ok())
                    .unwrap_or(0);
                let etag = p.child_text("ETag").unwrap_or("").to_owned();
                let size = p
                    .child_text("Size")
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                out.push(CompletedPart {
                    part_number,
                    etag,
                    size,
                });
            }
            if root.child_text("IsTruncated") != Some("true") {
                break;
            }
            let next = root
                .child_text("NextPartNumberMarker")
                .unwrap_or("")
                .to_owned();
            if next.is_empty() || next == marker {
                break;
            }
            marker = next;
        }
        out.sort_by_key(|p| p.part_number);
        Ok(out)
    }

    async fn close(&self) -> Result<()> {
        self.limiter.close();
        Ok(())
    }

    fn permanent_deleter(&self) -> Option<&dyn PermanentDeleter> {
        Some(self)
    }
}

#[async_trait]
impl PermanentDeleter for S3Driver {
    async fn permanent_delete(&self, key: &str) -> Result<()> {
        use std::sync::atomic::Ordering;
        let vkey = ValidatedKey::parse(key)?;
        if self.versioning_unsupported.load(Ordering::Relaxed) {
            return self.delete(vkey.as_str()).await;
        }
        let versions = match self.list_versions_for_key(vkey.as_str()).await {
            Ok(vs) => vs,
            Err(e)
                if e.is(Kind::UnsupportedOperation) || e.is(Kind::PermissionDenied) =>
            {
                // Fallback for R2 / non-versioned buckets (matching Go `driver.go:402-437`).
                self.versioning_unsupported.store(true, Ordering::Relaxed);
                return self.delete(vkey.as_str()).await;
            }
            Err(e) => return Err(e),
        };
        if versions.is_empty() {
            return self.delete(vkey.as_str()).await;
        }
        let mut all_errs = Vec::new();
        for chunk in versions.chunks(1000) {
            let (_, kerrs) = self.delete_objects_xml(chunk).await?;
            all_errs.extend(kerrs);
        }
        if !all_errs.is_empty() {
            return Err(self.err(
                "permanent_delete",
                vkey.as_str(),
                Error::new(Kind::Other, all_errs.join("; ")),
            ));
        }
        Ok(())
    }

    async fn permanent_delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome {
        use std::collections::HashSet;
        use std::sync::atomic::Ordering;
        if keys.is_empty() {
            return BatchDeleteOutcome::ok(Vec::new());
        }
        if self.versioning_unsupported.load(Ordering::Relaxed) {
            return self.delete_batch(keys).await;
        }
        let mut all_versions = Vec::new();
        let mut validated = Vec::with_capacity(keys.len());
        let mut seen = HashSet::with_capacity(keys.len());
        let mut errs = Vec::new();
        for k in keys {
            match ValidatedKey::parse(k) {
                Ok(vk) => {
                    if !seen.insert(vk.as_str().to_owned()) {
                        continue;
                    }
                    match self.list_versions_for_key(vk.as_str()).await {
                        Ok(vs) => {
                            if vs.is_empty() {
                                all_versions.push((vk.as_str().to_owned(), None));
                            } else {
                                all_versions.extend(vs);
                            }
                            validated.push(vk.into_inner());
                        }
                        Err(e)
                            if e.is(Kind::UnsupportedOperation) || e.is(Kind::PermissionDenied) =>
                        {
                            self.versioning_unsupported.store(true, Ordering::Relaxed);
                            return self.delete_batch(keys).await;
                        }
                        Err(e) => errs.push(format!("{k}: {e}")),
                    }
                }
                Err(e) => errs.push(format!("{k}: {e}")),
            }
        }
        let mut deleted = Vec::new();
        for chunk in all_versions.chunks(1000) {
            match self.delete_objects_xml(chunk).await {
                Ok((d, kerrs)) => {
                    for dk in d {
                        if !deleted.contains(&dk) {
                            deleted.push(dk);
                        }
                    }
                    errs.extend(kerrs);
                }
                Err(e) => errs.push(e.to_string()),
            }
        }
        if deleted.is_empty() && errs.is_empty() {
            deleted = validated;
        }
        let error = if errs.is_empty() {
            None
        } else {
            Some(self.err(
                "permanent_delete_batch",
                "",
                Error::new(Kind::Other, errs.join("; ")),
            ))
        };
        BatchDeleteOutcome::partial(deleted, error)
    }
}

/// RAII guard that spawns an S3 `AbortMultipartUpload` if an auto-multipart `put` fails or is dropped.
struct S3MultipartAbortGuard {
    armed: bool,
    http: reqwest::Client,
    creds: Credentials,
    scheme: String,
    endpoint: (String, String),
    upload_id: String,
}

impl Drop for S3MultipartAbortGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let http = self.http.clone();
        let creds = self.creds.clone();
        let scheme = self.scheme.clone();
        let (host, path) = self.endpoint.clone();
        let upload_id = self.upload_id.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let query = vec![("uploadId".into(), upload_id)];
                let empty_hash = hex::encode(Sha256::digest(b""));
                if let Ok(signed) = sign_headers(
                    &creds,
                    &SignRequest {
                        method: "DELETE",
                        host: &host,
                        path: &path,
                        query: &query,
                        extra_headers: &BTreeMap::new(),
                        payload_sha256: &empty_hash,
                        now: Utc::now(),
                    },
                ) {
                    let url = format!(
                        "{scheme}://{host}{}?{}",
                        sigv4::canonical_uri(&path),
                        sigv4::canonical_query(&query)
                    );
                    let mut req = http.delete(&url);
                    for (k, v) in signed {
                        req = req.header(k.as_str(), v.as_str());
                    }
                    let _ = req.send().await;
                }
            });
        }
    }
}

impl S3Driver {
    async fn send_part_bytes(
        &self,
        key: &str,
        upload_id: &str,
        part_number: i32,
        data: Vec<u8>,
    ) -> Result<String> {
        let resp = self
            .send_signed(
                ("upload_part", key),
                Method::PUT,
                Some(key),
                &[
                    ("partNumber".into(), part_number.to_string()),
                    ("uploadId".into(), upload_id.to_owned()),
                ],
                &BTreeMap::new(),
                data,
            )
            .await?;
        Ok(resp
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned())
    }
}
