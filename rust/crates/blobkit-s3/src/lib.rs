//! Pure-Rust S3 / Cloudflare R2 / MinIO storage driver (`provider/s3`).
//!
//! Safety upgrades over Go:
//! - Credentials wrapped in [`SecretString`] (zeroized on drop, never logged).
//! - Pure-Rust `rustls` TLS + AWS SigV4 signing & presigning (zero heavy SDK bloat).
//! - Hardened XXE-proof XML parsing via [`blobkit_core::xml`].
//! - Implements both [`Driver`] and [`PermanentDeleter`] (versioned object + delete-marker purge).

pub mod limiter;
pub mod sigv4;

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use blobkit_core::driver::{Driver, PermanentDeleter};
use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::key::ValidatedKey;
use blobkit_core::object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions,
};
use blobkit_core::secret::SecretString;
use blobkit_core::size_reader::{SizeReader, read_payload};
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

/// Pure-Rust S3 / R2 / MinIO [`Driver`] + [`PermanentDeleter`].
pub struct S3Driver {
    cfg: Config,
    scheme: String,
    base_host: String,
    creds: Credentials,
    http: reqwest::Client,
    limiter: MemoryLimiter,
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
        let mut http_builder = reqwest::Client::builder().timeout(cfg.request_timeout);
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
        body_bytes: Vec<u8>,
    ) -> Result<reqwest::Response> {
        let (op, key) = op_key;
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
                        tokio::time::sleep(Duration::from_millis(50u64.saturating_mul(u64::from(attempt)))).await;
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
                        tokio::time::sleep(Duration::from_millis(50u64.saturating_mul(u64::from(attempt)))).await;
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

    async fn delete_objects_xml(&self, entries: &[(String, Option<String>)]) -> Result<Vec<String>> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let mut xml = String::from(r#"<?xml version="1.0" encoding="UTF-8"?><Delete><Quiet>false</Quiet>"#);
        for (k, vid) in entries {
            xml.push_str("<Object><Key>");
            xml.push_str(&escape_xml(k));
            xml.push_str("</Key>");
            if let Some(v) = vid
                && !v.is_empty()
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
        if let Ok(root) = parse_xml(&text) {
            for node in root.children_named("Deleted") {
                if let Some(k) = node.child_text("Key") {
                    deleted.push(k.to_owned());
                }
            }
        }
        if deleted.is_empty() {
            // If server returned empty success body, treat all requested keys as deleted.
            for (k, _) in entries {
                if !deleted.contains(k) {
                    deleted.push(k.clone());
                }
            }
        }
        Ok(deleted)
    }

    async fn list_versions_for_key(&self, key: &str) -> Result<Vec<(String, Option<String>)>> {
        let resp = self
            .send_signed(
                ("list_versions", key),
                Method::GET,
                None,
                &[
                    ("versions".into(), String::new()),
                    ("prefix".into(), key.to_owned()),
                ],
                &BTreeMap::new(),
                Vec::new(),
            )
            .await?;
        let text = resp
            .text()
            .await
            .map_err(|e| self.err("list_versions", key, Error::new(Kind::Other, e.to_string())))?;
        let mut out = Vec::new();
        if let Ok(root) = parse_xml(&text) {
            for tag in ["Version", "DeleteMarker"] {
                for node in root.children_named(tag) {
                    if node.child_text("Key") == Some(key) {
                        let vid = node.child_text("VersionId").map(str::to_owned);
                        out.push((key.to_owned(), vid));
                    }
                }
            }
        }
        Ok(out)
    }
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
        (401, _) | (403, "InvalidAccessKeyId" | "SignatureDoesNotMatch" | "ExpiredToken") => {
            Kind::InvalidCredentials
        }
        (403, _) => Kind::PermissionDenied,
        (304 | 412 | 416, _) => Kind::PreconditionFailed,
        (429, _) | (503, "SlowDown") => Kind::RateLimited,
        (500..=599, _) => Kind::ProviderUnavailable,
        (400, "InvalidPart" | "InvalidPartOrder") => Kind::MultipartInvalidState,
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
        let _expected = ExpectedSize::from_put_options(opts)?;
        let data = read_payload(body, opts)
            .await
            .map_err(|e| self.err("put", vkey.as_str(), e))?;
        let _permit = self.limiter.acquire(data.len().max(1)).await?;

        let sha = hex::encode(Sha256::digest(&data));
        let mut hdrs = BTreeMap::new();
        let ct = if !opts.content_type.is_empty() {
            opts.content_type.clone()
        } else if !obj.content_type.is_empty() {
            obj.content_type.clone()
        } else {
            "application/octet-stream".into()
        };
        hdrs.insert("content-type".into(), ct.clone());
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
            hdrs.insert("content-disposition".into(), opts.content_disposition.clone());
        }

        let resp = self
            .send_signed(
                ("put", vkey.as_str()),
                Method::PUT,
                Some(vkey.as_str()),
                &[],
                &hdrs,
                data.clone(),
            )
            .await?;

        let etag = resp
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("\"{}\"", hex::encode(Md5::digest(&data))));
        let now = Utc::now();
        let mut stored = obj.clone();
        stored.bucket.clone_from(&self.cfg.bucket);
        stored.size = i64::try_from(data.len()).unwrap_or(i64::MAX);
        stored.content_type = ct;
        stored.etag = etag;
        stored.checksum_sha256 = sha;
        stored.metadata = meta.clone();
        stored.updated_at = Some(now);
        stored.created_at.get_or_insert(now);
        stored.provider.clone_from(&self.cfg.name);
        stored.status = LifecycleState::Committed;
        Ok(stored)
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let vkey = ValidatedKey::parse(key)?;
        let mut hdrs = BTreeMap::new();
        if !opts.range.is_empty() {
            hdrs.insert("range".into(), opts.range.clone());
        }
        if !opts.if_match.is_empty() {
            hdrs.insert("if-match".into(), opts.if_match.clone());
        }
        if !opts.if_none_match.is_empty() {
            hdrs.insert("if-none-match".into(), opts.if_none_match.clone());
        }
        if let Some(t) = opts.if_modified_since {
            hdrs.insert(
                "if-modified-since".into(),
                httpdate::fmt_http_date(std::time::SystemTime::from(t)),
            );
        }
        if let Some(t) = opts.if_unmodified_since {
            hdrs.insert(
                "if-unmodified-since".into(),
                httpdate::fmt_http_date(std::time::SystemTime::from(t)),
            );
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

    async fn delete_batch(&self, keys: &[String]) -> Result<Vec<String>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut entries = Vec::with_capacity(keys.len());
        for k in keys {
            let vk = ValidatedKey::parse(k)?;
            entries.push((vk.into_inner(), None));
        }
        let mut deleted = Vec::new();
        for chunk in entries.chunks(1000) {
            deleted.extend(self.delete_objects_xml(chunk).await?);
        }
        Ok(deleted)
    }

    async fn copy(&self, src: &str, dst: &str) -> Result<()> {
        let vsrc = ValidatedKey::parse(src)?;
        let vdst = ValidatedKey::parse(dst)?;
        let mut hdrs = BTreeMap::new();
        hdrs.insert(
            "x-amz-copy-source".into(),
            format!("/{}/{}", self.cfg.bucket, vsrc.escape_url_path()),
        );
        let _ = self
            .send_signed(
                ("copy", vdst.as_str()),
                Method::PUT,
                Some(vdst.as_str()),
                &[],
                &hdrs,
                Vec::new(),
            )
            .await?;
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
        let mut extra_q = Vec::new();
        if !opts.content_disposition.is_empty() {
            extra_q.push((
                "response-content-disposition".into(),
                opts.content_disposition.clone(),
            ));
        }
        let url = presign_url(
            &self.creds,
            &PresignRequest {
                scheme: &self.scheme,
                host: &host,
                path: &path,
                method: "GET",
                expiry,
                extra_query: &extra_q,
                now,
            },
        )?;
        let expires_at = now
            + chrono::Duration::from_std(expiry).unwrap_or_else(|_| chrono::Duration::minutes(15));
        Ok(PresignedUrl {
            url,
            method: "GET".into(),
            expires_at,
        })
    }

    async fn presign_put(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl> {
        let vkey = ValidatedKey::parse(key)?;
        let expiry = opts.expiry.unwrap_or(DEFAULT_PRESIGN_EXPIRY);
        let now = Utc::now();
        let (host, path) = self.endpoint_for(Some(vkey.as_str()));
        let url = presign_url(
            &self.creds,
            &PresignRequest {
                scheme: &self.scheme,
                host: &host,
                path: &path,
                method: "PUT",
                expiry,
                extra_query: &[],
                now,
            },
        )?;
        let expires_at = now
            + chrono::Duration::from_std(expiry).unwrap_or_else(|_| chrono::Duration::minutes(15));
        Ok(PresignedUrl {
            url,
            method: "PUT".into(),
            expires_at,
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
        for (k, v) in &opts.metadata {
            hdrs.insert(format!("x-amz-meta-{}", k.to_ascii_lowercase()), v.clone());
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
        let mut sr = SizeReader::new(body, Some(exact));
        let mut data = Vec::new();
        sr.read_to_end(&mut data)
            .await
            .map_err(|e| self.err("upload_part", vkey.as_str(), e))?;
        let _permit = self.limiter.acquire(data.len().max(1)).await?;

        let resp = self
            .send_signed(
                ("upload_part", vkey.as_str()),
                Method::PUT,
                Some(vkey.as_str()),
                &[
                    ("partNumber".into(), pnum.get().to_string()),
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
            return Ok(());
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
            Err(e) if e.is(Kind::SessionNotFound) || e.is(Kind::ObjectNotFound) => Ok(()),
            Err(e) => Err(e),
        }
    }

    async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>> {
        let vkey = ValidatedKey::parse(key)?;
        if upload_id.is_empty() {
            return Err(self.err("list_parts", vkey.as_str(), Kind::InvalidId));
        }
        let resp = self
            .send_signed(
                ("list_parts", vkey.as_str()),
                Method::GET,
                Some(vkey.as_str()),
                &[("uploadId".into(), upload_id.to_owned())],
                &BTreeMap::new(),
                Vec::new(),
            )
            .await?;
        let text = resp
            .text()
            .await
            .map_err(|e| self.err("list_parts", vkey.as_str(), Error::new(Kind::Other, e.to_string())))?;
        let root = parse_xml(&text)?;
        let mut out = Vec::new();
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
        out.sort_by_key(|p| p.part_number);
        Ok(out)
    }

    async fn close(&self) -> Result<()> {
        Ok(())
    }

    fn permanent_deleter(&self) -> Option<&dyn PermanentDeleter> {
        Some(self)
    }
}

#[async_trait]
impl PermanentDeleter for S3Driver {
    async fn permanent_delete(&self, key: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        let versions = self.list_versions_for_key(vkey.as_str()).await?;
        if versions.is_empty() {
            return self.delete(vkey.as_str()).await;
        }
        let _ = self.delete_objects_xml(&versions).await?;
        Ok(())
    }

    async fn permanent_delete_batch(&self, keys: &[String]) -> Result<Vec<String>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut all_versions = Vec::new();
        let mut validated = Vec::with_capacity(keys.len());
        for k in keys {
            let vk = ValidatedKey::parse(k)?;
            let vs = self.list_versions_for_key(vk.as_str()).await?;
            if vs.is_empty() {
                all_versions.push((vk.as_str().to_owned(), None));
            } else {
                all_versions.extend(vs);
            }
            validated.push(vk.into_inner());
        }
        for chunk in all_versions.chunks(1000) {
            let _ = self.delete_objects_xml(chunk).await?;
        }
        Ok(validated)
    }
}
