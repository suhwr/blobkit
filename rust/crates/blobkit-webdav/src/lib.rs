//! Pure-Rust RFC 4918 WebDAV storage driver (`provider/webdav`).
//!
//! Safety upgrades:
//! - Credentials wrapped in [`SecretString`] (Basic & Bearer auth).
//! - All `PROPFIND` XML parsed through [`blobkit_core::xml::parse_xml`] (XXE-proof & depth-bounded).
//! - Strict [`ValidatedKey`] confinement before constructing any WebDAV URI.

use std::collections::BTreeSet;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use blobkit_core::driver::{BatchDeleteOutcome, Driver};
use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::http_util::get_condition_headers;
use blobkit_core::key::ValidatedKey;
use blobkit_core::object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions,
};
use blobkit_core::secret::SecretString;
use blobkit_core::size_reader::read_payload_bounded;
use blobkit_core::types::ExpectedSize;
use blobkit_core::xml::parse_xml;
use chrono::{DateTime, Utc};
use md5::Md5;
use reqwest::Method;
use sha2::{Digest, Sha256};
use tokio_util::io::StreamReader;
use url::Url;

pub const DEFAULT_MAX_UPLOAD_BYTES: u64 = 64 * 1024 * 1024;

/// WebDAV driver configuration (`provider/webdav/config.go`).
#[derive(Debug, Clone)]
pub struct Config {
    pub name: String,
    pub endpoint: String,
    pub username: String,
    pub password: Option<SecretString>,
    pub bearer_token: Option<SecretString>,
    pub public_base_url: String,
    pub max_upload_bytes: u64,
    pub request_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            name: "webdav".into(),
            endpoint: String::new(),
            username: String::new(),
            password: None,
            bearer_token: None,
            public_base_url: String::new(),
            max_upload_bytes: DEFAULT_MAX_UPLOAD_BYTES,
            request_timeout: Duration::from_secs(30),
        }
    }
}

/// RFC 4918 WebDAV [`Driver`].
pub struct WebDavDriver {
    cfg: Config,
    base_path: String,
    http: reqwest::Client,
}

impl std::fmt::Debug for WebDavDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebDavDriver")
            .field("name", &self.cfg.name)
            .field("endpoint", &self.cfg.endpoint)
            .finish()
    }
}

impl WebDavDriver {
    pub fn new(mut cfg: Config) -> Result<Self> {
        if cfg.name.trim().is_empty() {
            cfg.name = "webdav".into();
        }
        cfg.endpoint = cfg.endpoint.trim().trim_end_matches('/').to_owned();
        if cfg.endpoint.is_empty() {
            return Err(Error::new(Kind::Other, "blobkit/webdav: endpoint is required"));
        }
        let parsed = Url::parse(&cfg.endpoint)
            .map_err(|e| Error::new(Kind::Other, format!("blobkit/webdav: invalid endpoint: {e}")))?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
            return Err(Error::new(
                Kind::Other,
                "blobkit/webdav: endpoint must use http or https",
            ));
        }
        let base_path = parsed.path().trim_end_matches('/').to_owned();
        cfg.public_base_url = cfg.public_base_url.trim_end_matches('/').to_owned();
        let mut http_builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(30));
        if matches!(
            parsed.host_str(),
            Some("127.0.0.1" | "localhost" | "[::1]" | "::1")
        ) {
            http_builder = http_builder.no_proxy();
        }
        let http = http_builder
            .build()
            .map_err(|e| Error::new(Kind::Other, format!("webdav http client: {e}")))?;
        Ok(Self {
            cfg,
            base_path,
            http,
        })
    }

    fn err(&self, op: &str, key: &str, e: impl Into<Error>) -> Error {
        Error::wrap(op, key, &self.cfg.name, e)
    }

    fn item_url(&self, key: &ValidatedKey) -> String {
        format!("{}/{}", self.cfg.endpoint, key.escape_url_path())
    }

    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Some(tok) = &self.cfg.bearer_token
            && !tok.is_empty()
        {
            return req.header("authorization", format!("Bearer {}", tok.expose_secret()));
        }
        if !self.cfg.username.is_empty() {
            let pass = self
                .cfg
                .password
                .as_ref()
                .map(SecretString::expose_secret)
                .unwrap_or("");
            let encoded = B64.encode(format!("{}:{pass}", self.cfg.username));
            return req.header("authorization", format!("Basic {encoded}"));
        }
        req
    }

    fn map_status(status: reqwest::StatusCode, body: &str) -> Error {
        let kind = match status.as_u16() {
            404 => Kind::ObjectNotFound,
            401 => Kind::InvalidCredentials,
            403 => Kind::PermissionDenied,
            304 | 412 | 416 => Kind::PreconditionFailed,
            429 => Kind::RateLimited,
            507 => Kind::QuotaExceeded,
            500..=599 => Kind::ProviderUnavailable,
            _ => Kind::Other,
        };
        Error::new(kind, format!("webdav status {}: {body}", status.as_u16()))
    }

    async fn ensure_parent_collections(&self, key: &ValidatedKey) -> Result<()> {
        let segments: Vec<&str> = key.as_str().split('/').collect();
        if segments.len() <= 1 {
            return Ok(());
        }
        let mkcol = Method::from_bytes(b"MKCOL")
            .map_err(|e| Error::new(Kind::Other, format!("mkcol method: {e}")))?;
        let mut prefix = String::new();
        for seg in segments.get(..segments.len().saturating_sub(1)).unwrap_or(&[]) {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(seg);
            let url = format!("{}/{}", self.cfg.endpoint, blobkit_core::escape_url_path(&prefix));
            let resp = self
                .apply_auth(self.http.request(mkcol.clone(), &url))
                .send()
                .await
                .map_err(|e| {
                    self.err("mkcol", key.as_str(), Error::new(Kind::ProviderUnavailable, e.to_string()))
                })?;
            // 201 Created, 405 Already Exists, 301/302 Redirect are all fine for MKCOL.
            let code = resp.status().as_u16();
            if !matches!(code, 200..=299 | 301 | 302 | 405) {
                let st = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(self.err("mkcol", key.as_str(), Self::map_status(st, &text)));
            }
        }
        Ok(())
    }

    fn headers_to_object(&self, key: &str, headers: &reqwest::header::HeaderMap) -> Object {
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
        Object {
            key: key.to_owned(),
            bucket: self.cfg.endpoint.clone(),
            size,
            content_type,
            etag,
            created_at: updated_at,
            updated_at,
            provider: self.cfg.name.clone(),
            status: LifecycleState::Committed,
            ..Object::default()
        }
    }
}

#[async_trait]
impl Driver for WebDavDriver {
    fn name(&self) -> &str {
        &self.cfg.name
    }

    fn capabilities(&self) -> Capability {
        Capability::DIRECT_PUT
            | Capability::BYTE_RANGE_GET
            | Capability::COPY
            | Capability::BATCH_DELETE
    }

    async fn put(&self, obj: &Object, body: Body, opts: &PutOptions) -> Result<Object> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        let _expected = ExpectedSize::from_put_options(opts)?;
        let cap = if self.cfg.max_upload_bytes == 0 {
            DEFAULT_MAX_UPLOAD_BYTES
        } else {
            self.cfg.max_upload_bytes
        };
        let data = read_payload_bounded(body, opts, cap)
            .await
            .map_err(|e| self.err("put", vkey.as_str(), e))?;
        self.ensure_parent_collections(&vkey).await?;

        let ct = if !opts.content_type.is_empty() {
            opts.content_type.clone()
        } else if !obj.content_type.is_empty() {
            obj.content_type.clone()
        } else {
            "application/octet-stream".into()
        };
        let data_len = data.len();
        let sha = hex::encode(Sha256::digest(&data));
        let md5_fallback = hex::encode(Md5::digest(&data));
        let url = self.item_url(&vkey);
        let resp = self
            .apply_auth(self.http.put(&url))
            .header("content-type", ct.as_str())
            .body(data)
            .send()
            .await
            .map_err(|e| self.err("put", vkey.as_str(), Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(self.err("put", vkey.as_str(), Self::map_status(st, &text)));
        }
        let etag = resp
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("\"{md5_fallback}\""));
        let now = Utc::now();
        let mut stored = obj.clone();
        stored.bucket.clone_from(&self.cfg.endpoint);
        stored.size = i64::try_from(data_len).unwrap_or(i64::MAX);
        stored.content_type = ct;
        stored.etag = etag;
        stored.checksum_sha256 = sha;
        stored.updated_at = Some(now);
        stored.created_at.get_or_insert(now);
        stored.provider.clone_from(&self.cfg.name);
        stored.status = LifecycleState::Committed;
        Ok(stored)
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let vkey = ValidatedKey::parse(key)?;
        let url = self.item_url(&vkey);
        let mut req = self.apply_auth(self.http.get(&url));
        for (k, v) in get_condition_headers(opts) {
            req = req.header(k, v);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| self.err("get", vkey.as_str(), Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(self.err("get", vkey.as_str(), Self::map_status(st, &text)));
        }
        let obj = self.headers_to_object(vkey.as_str(), resp.headers());
        let stream = futures::stream::try_unfold(resp, |mut r| async move {
            match r.chunk().await {
                Ok(Some(chunk)) => Ok(Some((chunk, r))),
                Ok(None) => Ok(None),
                Err(e) => Err(std::io::Error::other(e.to_string())),
            }
        });
        Ok(ObjectReader {
            object: obj,
            body: Box::pin(StreamReader::new(Box::pin(stream))),
        })
    }

    async fn head(&self, key: &str) -> Result<Object> {
        let vkey = ValidatedKey::parse(key)?;
        let url = self.item_url(&vkey);
        let resp = self
            .apply_auth(self.http.head(&url))
            .send()
            .await
            .map_err(|e| self.err("head", vkey.as_str(), Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(self.err("head", vkey.as_str(), Self::map_status(st, &text)));
        }
        Ok(self.headers_to_object(vkey.as_str(), resp.headers()))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        let url = self.item_url(&vkey);
        let resp = self
            .apply_auth(self.http.delete(&url))
            .send()
            .await
            .map_err(|e| self.err("delete", vkey.as_str(), Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if resp.status().is_success() || resp.status().as_u16() == 404 {
            Ok(())
        } else {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            Err(self.err("delete", vkey.as_str(), Self::map_status(st, &text)))
        }
    }

    async fn delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome {
        let mut deleted = Vec::with_capacity(keys.len());
        let mut errs = Vec::new();
        for k in keys {
            match ValidatedKey::parse(k) {
                Ok(vk) => match self.delete(vk.as_str()).await {
                    Ok(()) => deleted.push(vk.into_inner()),
                    Err(e) => errs.push(format!("{k}: {e}")),
                },
                Err(e) => errs.push(format!("{k}: {e}")),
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
        if vsrc == vdst {
            return self.head(vsrc.as_str()).await.map(|_| ());
        }
        self.ensure_parent_collections(&vdst).await?;
        let copy_method = Method::from_bytes(b"COPY")
            .map_err(|e| Error::new(Kind::Other, format!("copy method: {e}")))?;
        let resp = self
            .apply_auth(self.http.request(copy_method, self.item_url(&vsrc)))
            .header("destination", self.item_url(&vdst))
            .header("overwrite", "T")
            .send()
            .await
            .map_err(|e| self.err("copy", vdst.as_str(), Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(self.err("copy", vdst.as_str(), Self::map_status(st, &text)));
        }
        Ok(())
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        let propfind = Method::from_bytes(b"PROPFIND")
            .map_err(|e| Error::new(Kind::Other, format!("propfind method: {e}")))?;
        let req_xml = r#"<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:prop><D:getcontentlength/><D:getetag/><D:getcontenttype/><D:getlastmodified/><D:resourcetype/></D:prop></D:propfind>"#;
        let resp = self
            .apply_auth(self.http.request(propfind, &self.cfg.endpoint))
            .header("depth", "1")
            .header("content-type", "application/xml; charset=utf-8")
            .body(req_xml)
            .send()
            .await
            .map_err(|e| self.err("list", &opts.prefix, Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !resp.status().is_success() && resp.status().as_u16() != 207 {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(self.err("list", &opts.prefix, Self::map_status(st, &text)));
        }
        let xml_body = resp
            .text()
            .await
            .map_err(|e| self.err("list", &opts.prefix, Error::new(Kind::Other, e.to_string())))?;
        let root = parse_xml(&xml_body)?;

        let mut objects = Vec::new();
        let mut prefixes = BTreeSet::new();
        let base_prefix = if self.base_path.is_empty() {
            "/".to_owned()
        } else {
            format!("{}/", self.base_path)
        };
        for node in root.children_named("response") {
            let Some(href) = node.child_text("href") else {
                continue;
            };
            // Parse absolute `<D:href>` URLs before stripping `base_path` (Go `driver.go:528-536`).
            let raw_path = Url::parse(href)
                .map(|u| u.path().to_owned())
                .unwrap_or_else(|_| href.to_owned());
            let decoded = percent_encoding::percent_decode_str(&raw_path)
                .decode_utf8_lossy()
                .into_owned();
            let rel = if decoded == self.base_path || decoded == base_prefix {
                ""
            } else if let Some(rest) = decoded.strip_prefix(&base_prefix) {
                rest
            } else {
                decoded.trim_start_matches('/')
            };
            if rel.is_empty() || rel.ends_with('/') {
                continue;
            }
            // Select the `<propstat>` with HTTP 200 status (falling back to first `<propstat>` if
            // status is omitted by a minimal server; Go `driver.go:541-551`).
            let chosen_prop = node
                .children_named("propstat")
                .find(|ps| {
                    ps.child_text("status")
                        .is_none_or(|st| st.contains("200"))
                })
                .and_then(|ps| ps.child("prop"))
                .or_else(|| node.find_descendant("prop"));
            if let Some(prop) = chosen_prop {
                if prop
                    .child("resourcetype")
                    .and_then(|rt| rt.child("collection"))
                    .is_some()
                {
                    continue;
                }
                let Some(sub) = rel.strip_prefix(&opts.prefix) else {
                    continue;
                };
                if !opts.delimiter.is_empty()
                    && let Some(i) = sub.find(&opts.delimiter)
                    && let Some(end) = i.checked_add(opts.delimiter.len())
                    && let Some(part) = sub.get(..end)
                {
                    prefixes.insert(format!("{}{part}", opts.prefix));
                    continue;
                }
                let size = prop
                    .child_text("getcontentlength")
                    .and_then(|s| s.trim().parse::<i64>().ok())
                    .unwrap_or(0);
                let etag = prop.child_text("getetag").unwrap_or("").trim().to_owned();
                let content_type = prop
                    .child_text("getcontenttype")
                    .unwrap_or("application/octet-stream")
                    .trim()
                    .to_owned();
                let updated = prop
                    .child_text("getlastmodified")
                    .and_then(|s| httpdate::parse_http_date(s.trim()).ok())
                    .map(DateTime::<Utc>::from);
                objects.push(Object {
                    key: rel.to_owned(),
                    bucket: self.cfg.endpoint.clone(),
                    size,
                    content_type,
                    etag,
                    created_at: updated,
                    updated_at: updated,
                    provider: self.cfg.name.clone(),
                    status: LifecycleState::Committed,
                    ..Object::default()
                });
            }
        }
        objects.sort_by(|a, b| a.key.cmp(&b.key));
        let start = if opts.cursor.is_empty() {
            0
        } else {
            objects.partition_point(|o| o.key.as_str() <= opts.cursor.as_str())
        };
        let mut remaining = objects.split_off(start);
        let limit = if opts.limit == 0 { 1000 } else { opts.limit };
        let mut res = ListResult {
            common_prefixes: prefixes.into_iter().collect(),
            ..ListResult::default()
        };
        if remaining.len() > limit {
            res.is_truncated = true;
            if let Some(last) = limit.checked_sub(1).and_then(|i| remaining.get(i)) {
                res.next_cursor.clone_from(&last.key);
            }
            remaining.truncate(limit);
        }
        res.objects = remaining;
        Ok(res)
    }

    async fn presign_get(&self, key: &str, _opts: &PresignOptions) -> Result<PresignedUrl> {
        let _ = ValidatedKey::parse(key)?;
        Err(Kind::UnsupportedOperation.into())
    }

    async fn presign_put(&self, key: &str, _opts: &PresignOptions) -> Result<PresignedUrl> {
        let _ = ValidatedKey::parse(key)?;
        Err(Kind::UnsupportedOperation.into())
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
        Ok(self.item_url(&vkey))
    }

    async fn create_multipart(&self, obj: &Object, _opts: &PutOptions) -> Result<String> {
        let _ = ValidatedKey::parse(&obj.key)?;
        Err(Kind::UnsupportedOperation.into())
    }

    async fn upload_part(
        &self,
        key: &str,
        _upload_id: &str,
        _part_number: i32,
        _body: Body,
        _size: i64,
    ) -> Result<String> {
        let _ = ValidatedKey::parse(key)?;
        Err(Kind::UnsupportedOperation.into())
    }

    async fn complete_multipart(
        &self,
        obj: &Object,
        _upload_id: &str,
        _parts: &[CompletedPart],
    ) -> Result<Object> {
        let _ = ValidatedKey::parse(&obj.key)?;
        Err(Kind::UnsupportedOperation.into())
    }

    async fn abort_multipart(&self, key: &str, _upload_id: &str) -> Result<()> {
        let _ = ValidatedKey::parse(key)?;
        Err(Kind::UnsupportedOperation.into())
    }

    async fn list_parts(&self, key: &str, _upload_id: &str) -> Result<Vec<CompletedPart>> {
        let _ = ValidatedKey::parse(key)?;
        Err(Kind::UnsupportedOperation.into())
    }

    async fn close(&self) -> Result<()> {
        Ok(())
    }
}
