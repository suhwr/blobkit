//! Pure-Rust Azure Blob Storage driver (`provider/azure`).
//!
//! Features & safety upgrades:
//! - SharedKey HMAC-SHA256 signing & SAS URL presigning (`SecretString` credentials).
//! - **Atomic multipart commit** via Block Blob staging (`?comp=block`) + single atomic
//!   `PUT ?comp=blocklist` XML commit (CLM-003).
//! - Hardened XXE-proof XML parsing via [`blobkit_core::xml`].

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use blobkit_core::driver::{BatchDeleteOutcome, Driver, PermanentDeleter};
use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::http_util::get_condition_headers;
use blobkit_core::key::ValidatedKey;
use blobkit_core::object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions,
};
use blobkit_core::secret::SecretString;
use blobkit_core::size_reader::{SizeReader, read_next_chunk, read_payload_bounded};
use blobkit_core::types::{ExpectedSize, PartNumber};
use blobkit_core::url::DEFAULT_PRESIGN_EXPIRY;
use blobkit_core::xml::{escape_xml, parse_xml};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use md5::Md5;
use parking_lot::RwLock;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::Method;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio_util::io::StreamReader;

type HmacSha256 = Hmac<Sha256>;

pub const DEFAULT_API_VERSION: &str = "2020-10-02";
pub const DEFAULT_ENDPOINT_SUFFIX: &str = "blob.core.windows.net";
pub const DEFAULT_IMDS_BASE_URL: &str = "http://169.254.169.254";
pub const AZURE_STORAGE_RESOURCE: &str = "https://storage.azure.com/";
pub const DEFAULT_BLOCK_SIZE: usize = 4 * 1024 * 1024;
pub const DEFAULT_MAX_SINGLE_PUT_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_PART_MEMORY_BYTES: u64 = 64 * 1024 * 1024;

/// Azure Blob Storage configuration (`provider/azure/config.go`).
#[derive(Debug, Clone)]
pub struct Config {
    pub name: String,
    pub account_name: String,
    pub account_key: Option<SecretString>,
    pub sas_token: Option<SecretString>,
    /// Optional Azure AD / Entra ID OAuth2 Bearer token.
    pub bearer_token: Option<SecretString>,
    /// Enables automatic OAuth2 token fetching from Azure Instance Metadata Service (IMDS).
    pub use_managed_identity: bool,
    /// Optional user-assigned Managed Identity client ID (`client_id` query param for IMDS).
    pub managed_identity_client_id: String,
    /// Overrideable Azure IMDS base URL (defaults to `http://169.254.169.254`).
    pub imds_base_url: String,
    pub container: String,
    pub custom_endpoint: String,
    pub public_base_url: String,
    pub api_version: String,
    pub block_size: usize,
    pub max_single_put_bytes: usize,
    pub request_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            name: "azure".into(),
            account_name: String::new(),
            account_key: None,
            sas_token: None,
            bearer_token: None,
            use_managed_identity: false,
            managed_identity_client_id: String::new(),
            imds_base_url: DEFAULT_IMDS_BASE_URL.into(),
            container: String::new(),
            custom_endpoint: String::new(),
            public_base_url: String::new(),
            api_version: DEFAULT_API_VERSION.into(),
            block_size: DEFAULT_BLOCK_SIZE,
            max_single_put_bytes: DEFAULT_MAX_SINGLE_PUT_BYTES,
            request_timeout: Duration::from_secs(30),
        }
    }
}

/// Pure-Rust Azure Instance Metadata Service (IMDS) Managed Identity token provider.
pub struct ManagedIdentityTokenProvider {
    endpoint: String,
    http: reqwest::Client,
    cached: tokio::sync::RwLock<Option<(SecretString, std::time::Instant)>>,
}

#[derive(Deserialize)]
struct ImdsTokenResp {
    access_token: String,
    #[serde(default)]
    expires_in: String,
}

impl ManagedIdentityTokenProvider {
    #[must_use]
    pub fn new(imds_base_url: &str, client_id: &str, http: reqwest::Client) -> Self {
        let base = if imds_base_url.trim().is_empty() {
            DEFAULT_IMDS_BASE_URL
        } else {
            imds_base_url.trim().trim_end_matches('/')
        };
        let mut endpoint = format!(
            "{base}/metadata/identity/oauth2/token?api-version=2018-02-01&resource={}",
            utf8_percent_encode(AZURE_STORAGE_RESOURCE, NON_ALPHANUMERIC)
        );
        if !client_id.trim().is_empty() {
            endpoint.push_str("&client_id=");
            endpoint.push_str(&utf8_percent_encode(client_id.trim(), NON_ALPHANUMERIC).to_string());
        }
        Self {
            endpoint,
            http,
            cached: tokio::sync::RwLock::new(None),
        }
    }

    pub async fn access_token(&self) -> Result<SecretString> {
        {
            let guard = self.cached.read().await;
            if let Some((tok, exp)) = guard.as_ref()
                && std::time::Instant::now() < *exp
            {
                return Ok(tok.clone());
            }
        }
        let resp = self
            .http
            .get(&self.endpoint)
            .header("Metadata", "true")
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    Kind::InvalidCredentials,
                    format!("azure imds token request failed: {e}"),
                )
            })?;
        if !resp.status().is_success() {
            return Err(Error::new(
                Kind::InvalidCredentials,
                format!("azure imds token status {}", resp.status().as_u16()),
            ));
        }
        let parsed: ImdsTokenResp = resp.json().await.map_err(|e| {
            Error::new(
                Kind::InvalidCredentials,
                format!("azure imds token parse error: {e}"),
            )
        })?;
        let expires_in = parsed.expires_in.trim().parse::<u64>().unwrap_or(3600);
        let ttl = expires_in.saturating_sub(60).max(30);
        let tok = SecretString::new(parsed.access_token);
        let mut guard = self.cached.write().await;
        *guard = Some((tok.clone(), std::time::Instant::now() + Duration::from_secs(ttl)));
        Ok(tok)
    }
}

struct BlockSession {
    key: ValidatedKey,
    blocks: BTreeMap<PartNumber, (String, String, i64)>, // part_number -> (block_id_b64, etag, size)
}

/// Azure Blob Storage [`Driver`] + [`PermanentDeleter`].
pub struct AzureDriver {
    cfg: Config,
    endpoint: String,
    decoded_key: Option<Vec<u8>>,
    msi: Option<ManagedIdentityTokenProvider>,
    http: reqwest::Client,
    sessions: RwLock<HashMap<String, BlockSession>>,
}

impl std::fmt::Debug for AzureDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzureDriver")
            .field("name", &self.cfg.name)
            .field("account", &self.cfg.account_name)
            .field("container", &self.cfg.container)
            .finish()
    }
}

impl AzureDriver {
    pub fn new(mut cfg: Config) -> Result<Self> {
        if cfg.name.trim().is_empty() {
            cfg.name = "azure".into();
        }
        cfg.account_name = cfg.account_name.trim().to_owned();
        if cfg.account_name.is_empty() {
            return Err(Error::new(Kind::Other, "blobkit/azure: account_name is required"));
        }
        cfg.container = cfg.container.trim().to_owned();
        if cfg.container.is_empty() {
            return Err(Kind::BucketNotFound.into());
        }
        if cfg.api_version.trim().is_empty() {
            cfg.api_version = DEFAULT_API_VERSION.into();
        }
        cfg.public_base_url = cfg.public_base_url.trim_end_matches('/').to_owned();
        let endpoint = if cfg.custom_endpoint.trim().is_empty() {
            format!("https://{}.{DEFAULT_ENDPOINT_SUFFIX}", cfg.account_name)
        } else {
            cfg.custom_endpoint.trim().trim_end_matches('/').to_owned()
        };
        let decoded_key = match &cfg.account_key {
            Some(k) if !k.is_empty() => {
                let bytes = B64.decode(k.expose_secret().trim()).map_err(|e| {
                    Error::new(
                        Kind::InvalidCredentials,
                        format!("azure invalid base64 account_key: {e}"),
                    )
                })?;
                Some(bytes)
            }
            _ => None,
        };
        let mut http_builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(30));
        if endpoint.contains("127.0.0.1")
            || endpoint.contains("localhost")
            || endpoint.contains("[::1]")
        {
            http_builder = http_builder.no_proxy();
        }
        let http = http_builder
            .build()
            .map_err(|e| Error::new(Kind::Other, format!("azure http client: {e}")))?;

        let msi = if cfg.use_managed_identity {
            let mut imds_builder = reqwest::Client::builder().timeout(Duration::from_secs(10));
            if cfg.imds_base_url.contains("127.0.0.1")
                || cfg.imds_base_url.contains("localhost")
                || cfg.imds_base_url.contains("[::1]")
            {
                imds_builder = imds_builder.no_proxy();
            }
            let imds_http = imds_builder
                .build()
                .map_err(|e| Error::new(Kind::Other, format!("azure imds http: {e}")))?;
            Some(ManagedIdentityTokenProvider::new(
                &cfg.imds_base_url,
                &cfg.managed_identity_client_id,
                imds_http,
            ))
        } else {
            None
        };

        Ok(Self {
            cfg,
            endpoint,
            decoded_key,
            msi,
            http,
            sessions: RwLock::new(HashMap::new()),
        })
    }

    fn err(&self, op: &str, key: &str, e: impl Into<Error>) -> Error {
        Error::wrap(op, key, &self.cfg.name, e)
    }

    fn blob_url(&self, key: Option<&str>, query: &[(String, String)]) -> String {
        let base = match key {
            Some(k) => format!(
                "{}/{}/{}",
                self.endpoint,
                self.cfg.container,
                blobkit_core::escape_url_path(k)
            ),
            None => format!("{}/{}", self.endpoint, self.cfg.container),
        };
        let mut qs: Vec<String> = query
            .iter()
            .map(|(k, v)| {
                format!(
                    "{}={}",
                    utf8_percent_encode(k, NON_ALPHANUMERIC),
                    utf8_percent_encode(v, NON_ALPHANUMERIC)
                )
            })
            .collect();
        if let Some(sas) = &self.cfg.sas_token
            && !sas.is_empty()
        {
            qs.push(sas.expose_secret().trim_start_matches('?').to_owned());
        }
        if qs.is_empty() {
            base
        } else {
            format!("{base}?{}", qs.join("&"))
        }
    }

    fn sign_shared_key(
        &self,
        method: &str,
        key: Option<&str>,
        query: &[(String, String)],
        headers: &BTreeMap<String, String>,
        content_len: usize,
    ) -> Result<Option<String>> {
        let Some(secret) = &self.decoded_key else {
            return Ok(None);
        };
        let cl = if content_len == 0 {
            String::new()
        } else {
            content_len.to_string()
        };
        let content_type = headers.get("content-type").map(String::as_str).unwrap_or("");
        let if_match = headers.get("if-match").map(String::as_str).unwrap_or("");
        let if_none_match = headers.get("if-none-match").map(String::as_str).unwrap_or("");
        let if_mod = headers.get("if-modified-since").map(String::as_str).unwrap_or("");
        let if_unmod = headers.get("if-unmodified-since").map(String::as_str).unwrap_or("");
        let range = headers.get("range").map(String::as_str).unwrap_or("");

        let mut canon_hdrs = String::new();
        for (k, v) in headers {
            if k.starts_with("x-ms-") {
                canon_hdrs.push_str(k);
                canon_hdrs.push(':');
                canon_hdrs.push_str(v.trim());
                canon_hdrs.push('\n');
            }
        }
        // URL-encode blob key & preserve any custom endpoint path prefix (e.g. Azurite)
        // matching Go `provider/azure/auth.go:103-112`.
        let ep_prefix = reqwest::Url::parse(&self.endpoint)
            .ok()
            .map(|u| u.path().trim_end_matches('/').to_owned())
            .unwrap_or_default();
        let acct_prefix = if ep_prefix.is_empty() || ep_prefix == "/" {
            format!("/{}", self.cfg.account_name)
        } else {
            ep_prefix
        };
        let mut canon_res = match key {
            Some(k) => format!(
                "{acct_prefix}/{}/{}",
                self.cfg.container,
                blobkit_core::escape_url_path(k)
            ),
            None => format!("{acct_prefix}/{}", self.cfg.container),
        };
        let mut q_sorted: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (k, v) in query {
            q_sorted.entry(k.to_ascii_lowercase()).or_default().push(v.clone());
        }
        for (k, mut vals) in q_sorted {
            vals.sort();
            canon_res.push('\n');
            canon_res.push_str(&k);
            canon_res.push(':');
            canon_res.push_str(&vals.join(","));
        }

        let string_to_sign = format!(
            "{method}\n\n\n{cl}\n\n{content_type}\n\n{if_mod}\n{if_match}\n{if_none_match}\n{if_unmod}\n{range}\n{canon_hdrs}{canon_res}"
        );
        let mut mac = HmacSha256::new_from_slice(secret)
            .map_err(|e| Error::new(Kind::InvalidCredentials, format!("azure hmac: {e}")))?;
        mac.update(string_to_sign.as_bytes());
        let sig = B64.encode(mac.finalize().into_bytes());
        Ok(Some(format!("SharedKey {}:{sig}", self.cfg.account_name)))
    }

    async fn send(
        &self,
        op_key: (&str, &str),
        method: Method,
        blob_key: Option<&str>,
        query: &[(String, String)],
        mut headers: BTreeMap<String, String>,
        body: Vec<u8>,
    ) -> Result<reqwest::Response> {
        let (op, key) = op_key;
        headers.insert(
            "x-ms-date".into(),
            httpdate::fmt_http_date(std::time::SystemTime::now()),
        );
        headers.insert("x-ms-version".into(), self.cfg.api_version.clone());
        // Skip SharedKey signing when `sas_token` is set (Go `driver.go:988-1006`).
        let has_sas = self.cfg.sas_token.as_ref().is_some_and(|s| !s.is_empty());
        if !has_sas {
            if let Some(auth) =
                self.sign_shared_key(method.as_str(), blob_key, query, &headers, body.len())?
            {
                headers.insert("authorization".into(), auth);
            } else if let Some(tok) = &self.cfg.bearer_token
                && !tok.is_empty()
            {
                headers.insert(
                    "authorization".into(),
                    format!("Bearer {}", tok.expose_secret()),
                );
            } else if let Some(msi) = &self.msi {
                let tok = msi.access_token().await.map_err(|e| self.err(op, key, e))?;
                headers.insert(
                    "authorization".into(),
                    format!("Bearer {}", tok.expose_secret()),
                );
            }
        }

        let url = self.blob_url(blob_key, query);
        let mut req = self.http.request(method, &url);
        for (k, v) in &headers {
            req = req.header(k.as_str(), v.as_str());
        }
        if !body.is_empty() {
            req = req.body(body);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| self.err(op, key, Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(self.err(op, key, map_azure_status(st, &text)));
        }
        Ok(resp)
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
        let mut metadata = BTreeMap::new();
        for (name, val) in headers {
            if let Some(mk) = name.as_str().strip_prefix("x-ms-meta-")
                && let Ok(v) = val.to_str()
            {
                metadata.insert(mk.to_owned(), v.to_owned());
            }
        }
        Object {
            key: key.to_owned(),
            bucket: self.cfg.container.clone(),
            size,
            content_type,
            etag,
            metadata,
            created_at: updated_at,
            updated_at,
            provider: self.cfg.name.clone(),
            status: LifecycleState::Committed,
            ..Object::default()
        }
    }

    fn generate_sas(&self, key: &ValidatedKey, perm: &str, method: &str, expiry: Duration) -> Result<PresignedUrl> {
        let secret = self
            .decoded_key
            .as_ref()
            .ok_or_else(|| Error::from(Kind::UnsupportedOperation))?;
        let now = Utc::now();
        let exp = now
            + chrono::Duration::from_std(expiry).unwrap_or_else(|_| chrono::Duration::minutes(15));
        let start_s = (now - chrono::Duration::minutes(5)).format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let exp_s = exp.format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let canonical_res = format!("/blob/{}/{}/{}", self.cfg.account_name, self.cfg.container, key.as_str());
        let sts = format!(
            "{perm}\n{start_s}\n{exp_s}\n{canonical_res}\n\n\nhttps\n{}\nb\n\n\n\n\n\n\n",
            self.cfg.api_version
        );
        let mut mac = HmacSha256::new_from_slice(secret)
            .map_err(|e| Error::new(Kind::InvalidCredentials, format!("azure sas hmac: {e}")))?;
        mac.update(sts.as_bytes());
        let sig = B64.encode(mac.finalize().into_bytes());
        let url = format!(
            "{}/{}/{}?sv={}&sr=b&sp={}&st={}&se={}&spr=https&sig={}",
            self.endpoint,
            self.cfg.container,
            key.escape_url_path(),
            utf8_percent_encode(&self.cfg.api_version, NON_ALPHANUMERIC),
            perm,
            utf8_percent_encode(&start_s, NON_ALPHANUMERIC),
            utf8_percent_encode(&exp_s, NON_ALPHANUMERIC),
            utf8_percent_encode(&sig, NON_ALPHANUMERIC),
        );
        let mut signed_headers = BTreeMap::new();
        if method == "PUT" {
            signed_headers.insert("x-ms-blob-type".into(), "BlockBlob".into());
        }
        Ok(PresignedUrl {
            url,
            method: method.to_owned(),
            expires_at: exp,
            signed_headers,
        })
    }
}

fn map_azure_status(status: reqwest::StatusCode, body: &str) -> Error {
    let code = parse_xml(body)
        .ok()
        .and_then(|n| n.child_text("Code").map(str::to_owned))
        .unwrap_or_default();
    let kind = match (status.as_u16(), code.as_str()) {
        (404, "ContainerNotFound" | "ContainerBeingDeleted") => Kind::BucketNotFound,
        (404, _) => Kind::ObjectNotFound,
        (401, _) => Kind::InvalidCredentials,
        (403, _) => Kind::PermissionDenied,
        (304 | 412 | 416, _) | (_, "ConditionNotMet" | "TargetConditionNotMet") => {
            Kind::PreconditionFailed
        }
        (429, _) | (503, "ServerBusy") => Kind::RateLimited,
        (500..=599, _) => Kind::ProviderUnavailable,
        _ => Kind::Other,
    };
    Error::new(kind, format!("azure status {} {}: {body}", status.as_u16(), code))
}

#[async_trait]
impl Driver for AzureDriver {
    fn name(&self) -> &str {
        &self.cfg.name
    }

    fn capabilities(&self) -> Capability {
        let mut caps = Capability::DIRECT_PUT
            | Capability::MULTIPART_PUT
            | Capability::MULTIPART_SESSION
            | Capability::BYTE_RANGE_GET
            | Capability::COPY
            | Capability::BATCH_DELETE;
        if self.decoded_key.is_some() {
            caps = caps | Capability::PRESIGN_GET | Capability::PRESIGN_PUT;
        }
        caps
    }

    async fn put(&self, obj: &Object, body: Body, opts: &PutOptions) -> Result<Object> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        let expected = ExpectedSize::from_put_options(opts)?;
        let mut sr = SizeReader::with_expected(body, expected);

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

        let single_cap = self.cfg.max_single_put_bytes.max(1);
        let block_size = self.cfg.block_size.max(1);
        let chunk1 = read_next_chunk(&mut sr, single_cap)
            .await
            .map_err(|e| self.err("put", vkey.as_str(), e))?;
        let chunk2 = if chunk1.len() >= single_cap {
            read_next_chunk(&mut sr, block_size)
                .await
                .map_err(|e| self.err("put", vkey.as_str(), e))?
        } else {
            Vec::new()
        };

        if chunk2.is_empty() {
            let data_len = chunk1.len();
            let sha = hex::encode(Sha256::digest(&chunk1));
            let md5_fallback = hex::encode(Md5::digest(&chunk1));
            let mut hdrs = BTreeMap::new();
            hdrs.insert("x-ms-blob-type".into(), "BlockBlob".into());
            hdrs.insert("content-type".into(), ct.clone());
            for (k, v) in &meta {
                hdrs.insert(format!("x-ms-meta-{}", k.to_ascii_lowercase()), v.clone());
            }
            let resp = self
                .send(
                    ("put", vkey.as_str()),
                    Method::PUT,
                    Some(vkey.as_str()),
                    &[],
                    hdrs,
                    chunk1,
                )
                .await?;
            let etag = resp
                .headers()
                .get("etag")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("\"{md5_fallback}\""));
            let now = Utc::now();
            let mut stored = obj.clone();
            stored.bucket.clone_from(&self.cfg.container);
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

        // Streaming bounded-memory Block Blob upload (?comp=block -> atomic ?comp=blocklist).
        let stream_id = uuid::Uuid::new_v4().simple().to_string();
        let mut block_ids = Vec::new();
        let mut sha = Sha256::new();
        let mut total = 0u64;
        let mut idx: u32 = 1;

        for initial in [chunk1, chunk2] {
            if initial.is_empty() {
                continue;
            }
            sha.update(&initial);
            total = total.saturating_add(initial.len() as u64);
            let bid = B64.encode(format!("blk-{stream_id}-{idx:06}"));
            self.send(
                ("put", vkey.as_str()),
                Method::PUT,
                Some(vkey.as_str()),
                &[
                    ("comp".into(), "block".into()),
                    ("blockid".into(), bid.clone()),
                ],
                BTreeMap::new(),
                initial,
            )
            .await?;
            block_ids.push(bid);
            idx = idx.saturating_add(1);
        }
        loop {
            let chunk = read_next_chunk(&mut sr, block_size)
                .await
                .map_err(|e| self.err("put", vkey.as_str(), e))?;
            if chunk.is_empty() {
                break;
            }
            sha.update(&chunk);
            total = total.saturating_add(chunk.len() as u64);
            let bid = B64.encode(format!("blk-{stream_id}-{idx:06}"));
            self.send(
                ("put", vkey.as_str()),
                Method::PUT,
                Some(vkey.as_str()),
                &[
                    ("comp".into(), "block".into()),
                    ("blockid".into(), bid.clone()),
                ],
                BTreeMap::new(),
                chunk,
            )
            .await?;
            block_ids.push(bid);
            idx = idx.saturating_add(1);
        }

        let mut xml = String::from(r#"<?xml version="1.0" encoding="utf-8"?><BlockList>"#);
        for bid in &block_ids {
            xml.push_str("<Latest>");
            xml.push_str(&escape_xml(bid));
            xml.push_str("</Latest>");
        }
        xml.push_str("</BlockList>");
        let mut hdrs = BTreeMap::new();
        hdrs.insert("content-type".into(), "application/xml".into());
        hdrs.insert("x-ms-blob-content-type".into(), ct.clone());
        for (k, v) in &meta {
            hdrs.insert(format!("x-ms-meta-{}", k.to_ascii_lowercase()), v.clone());
        }
        let resp = self
            .send(
                ("put", vkey.as_str()),
                Method::PUT,
                Some(vkey.as_str()),
                &[("comp".into(), "blocklist".into())],
                hdrs,
                xml.into_bytes(),
            )
            .await?;
        let etag = resp
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        let now = Utc::now();
        let mut stored = obj.clone();
        stored.bucket.clone_from(&self.cfg.container);
        stored.size = i64::try_from(total).unwrap_or(i64::MAX);
        stored.content_type = ct;
        stored.etag = etag;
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
            .send(("get", vkey.as_str()), Method::GET, Some(vkey.as_str()), &[], hdrs, Vec::new())
            .await?;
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
        let resp = self
            .send(
                ("head", vkey.as_str()),
                Method::HEAD,
                Some(vkey.as_str()),
                &[],
                BTreeMap::new(),
                Vec::new(),
            )
            .await?;
        Ok(self.headers_to_object(vkey.as_str(), resp.headers()))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        match self
            .send(
                ("delete", vkey.as_str()),
                Method::DELETE,
                Some(vkey.as_str()),
                &[],
                BTreeMap::new(),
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
        let mut hdrs = BTreeMap::new();
        hdrs.insert("x-ms-copy-source".into(), self.blob_url(Some(vsrc.as_str()), &[]));
        let _ = self
            .send(("copy", vdst.as_str()), Method::PUT, Some(vdst.as_str()), &[], hdrs, Vec::new())
            .await?;
        Ok(())
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        let mut query = vec![
            ("restype".into(), "container".into()),
            ("comp".into(), "list".into()),
        ];
        if !opts.prefix.is_empty() {
            query.push(("prefix".into(), opts.prefix.clone()));
        }
        if !opts.delimiter.is_empty() {
            query.push(("delimiter".into(), opts.delimiter.clone()));
        }
        if !opts.cursor.is_empty() {
            query.push(("marker".into(), opts.cursor.clone()));
        }
        if opts.limit > 0 {
            query.push(("maxresults".into(), opts.limit.min(5000).to_string()));
        }
        let resp = self
            .send(("list", &opts.prefix), Method::GET, None, &query, BTreeMap::new(), Vec::new())
            .await?;
        let text = resp
            .text()
            .await
            .map_err(|e| self.err("list", &opts.prefix, Error::new(Kind::Other, e.to_string())))?;
        let root = parse_xml(&text)?;
        let next_marker = root.child_text("NextMarker").unwrap_or("").to_owned();
        let mut res = ListResult {
            is_truncated: !next_marker.is_empty(),
            next_cursor: next_marker,
            ..ListResult::default()
        };
        if let Some(blobs) = root.child("Blobs") {
            for b in blobs.children_named("Blob") {
                let key = b.child_text("Name").unwrap_or("").to_owned();
                let props = b.child("Properties");
                let size = props
                    .and_then(|p| p.child_text("Content-Length"))
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                let etag = props
                    .and_then(|p| p.child_text("Etag"))
                    .unwrap_or("")
                    .to_owned();
                res.objects.push(Object {
                    key,
                    bucket: self.cfg.container.clone(),
                    size,
                    etag,
                    provider: self.cfg.name.clone(),
                    status: LifecycleState::Committed,
                    ..Object::default()
                });
            }
            for bp in blobs.children_named("BlobPrefix") {
                if let Some(name) = bp.child_text("Name") {
                    res.common_prefixes.push(name.to_owned());
                }
            }
        }
        Ok(res)
    }

    async fn presign_get(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl> {
        let vkey = ValidatedKey::parse(key)?;
        self.generate_sas(&vkey, "r", "GET", opts.expiry.unwrap_or(DEFAULT_PRESIGN_EXPIRY))
    }

    async fn presign_put(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl> {
        let vkey = ValidatedKey::parse(key)?;
        self.generate_sas(&vkey, "cw", "PUT", opts.expiry.unwrap_or(DEFAULT_PRESIGN_EXPIRY))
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
        Ok(format!(
            "{}/{}/{}",
            self.endpoint,
            self.cfg.container,
            vkey.escape_url_path()
        ))
    }

    async fn create_multipart(&self, obj: &Object, _opts: &PutOptions) -> Result<String> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        let id = uuid::Uuid::new_v4().to_string();
        self.sessions.write().insert(
            id.clone(),
            BlockSession {
                key: vkey,
                blocks: BTreeMap::new(),
            },
        );
        Ok(id)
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
        let pnum = PartNumber::from_i32(part_number)?;
        let exact = u64::try_from(size)
            .map_err(|_| self.err("upload_part", vkey.as_str(), Kind::SizeMismatch))?;
        {
            let map = self.sessions.read();
            match map.get(upload_id) {
                Some(s) if s.key == vkey => {}
                _ => return Err(self.err("upload_part", vkey.as_str(), Kind::SessionNotFound)),
            }
        }
        let data = read_payload_bounded(
            body,
            &PutOptions {
                size: i64::try_from(exact).unwrap_or(i64::MAX),
                explicit_size: true,
                ..PutOptions::default()
            },
            MAX_PART_MEMORY_BYTES,
        )
        .await
        .map_err(|e| self.err("upload_part", vkey.as_str(), e))?;
        let block_id = B64.encode(format!("blk-{upload_id}-{:05}", pnum.get()));
        let etag = format!("\"{}\"", hex::encode(Md5::digest(&data)));
        let _ = self
            .send(
                ("upload_part", vkey.as_str()),
                Method::PUT,
                Some(vkey.as_str()),
                &[
                    ("comp".into(), "block".into()),
                    ("blockid".into(), block_id.clone()),
                ],
                BTreeMap::new(),
                data,
            )
            .await?;

        let mut map = self.sessions.write();
        if let Some(s) = map.get_mut(upload_id) {
            s.blocks.insert(pnum, (block_id, etag.clone(), size));
            Ok(etag)
        } else {
            Err(self.err("upload_part", vkey.as_str(), Kind::SessionNotFound))
        }
    }

    async fn complete_multipart(
        &self,
        obj: &Object,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<Object> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        if parts.is_empty() {
            return Err(self.err(
                "complete_multipart",
                vkey.as_str(),
                Kind::MultipartInvalidState,
            ));
        }
        let mut nums = Vec::with_capacity(parts.len());
        for p in parts {
            nums.push(PartNumber::from_i32(p.part_number)?);
        }
        nums.sort_unstable();
        if nums.windows(2).any(|w| w.first() == w.get(1)) {
            return Err(self.err(
                "complete_multipart",
                vkey.as_str(),
                Kind::MultipartInvalidState,
            ));
        }
        let block_ids: Vec<String> = {
            let map = self.sessions.read();
            let Some(sess) = map.get(upload_id) else {
                return Err(self.err("complete_multipart", vkey.as_str(), Kind::SessionNotFound));
            };
            if sess.key != vkey {
                return Err(self.err("complete_multipart", vkey.as_str(), Kind::SessionNotFound));
            }
            let mut ids = Vec::with_capacity(nums.len());
            for n in &nums {
                let (bid, _, _) = sess.blocks.get(n).ok_or_else(|| {
                    self.err(
                        "complete_multipart",
                        vkey.as_str(),
                        Error::new(Kind::Other, format!("missing block {}", n.get())),
                    )
                })?;
                ids.push(bid.clone());
            }
            ids
        };

        // Atomic single-call BlockList commit (CLM-003).
        let mut xml = String::from(r#"<?xml version="1.0" encoding="utf-8"?><BlockList>"#);
        for bid in &block_ids {
            xml.push_str("<Latest>");
            xml.push_str(&escape_xml(bid));
            xml.push_str("</Latest>");
        }
        xml.push_str("</BlockList>");
        let mut hdrs = BTreeMap::new();
        hdrs.insert("content-type".into(), "application/xml".into());
        if !obj.content_type.is_empty() {
            hdrs.insert("x-ms-blob-content-type".into(), obj.content_type.clone());
        }
        for (k, v) in &obj.metadata {
            hdrs.insert(format!("x-ms-meta-{}", k.to_ascii_lowercase()), v.clone());
        }
        let _ = self
            .send(
                ("complete_multipart", vkey.as_str()),
                Method::PUT,
                Some(vkey.as_str()),
                &[("comp".into(), "blocklist".into())],
                hdrs,
                xml.into_bytes(),
            )
            .await?;
        self.sessions.write().remove(upload_id);
        let mut stored = self.head(vkey.as_str()).await?;
        if stored.id.is_empty() {
            stored.id.clone_from(&obj.id);
        }
        Ok(stored)
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        if upload_id.is_empty() {
            return Err(self.err("abort_multipart", vkey.as_str(), Kind::SessionNotFound));
        }
        let mut map = self.sessions.write();
        if map.get(upload_id).is_some_and(|s| s.key == vkey) {
            map.remove(upload_id);
            Ok(())
        } else {
            Err(self.err("abort_multipart", vkey.as_str(), Kind::SessionNotFound))
        }
    }

    async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>> {
        let vkey = ValidatedKey::parse(key)?;
        let map = self.sessions.read();
        match map.get(upload_id) {
            Some(s) if s.key == vkey => Ok(s
                .blocks
                .iter()
                .map(|(n, (_, etag, size))| CompletedPart {
                    part_number: n.as_i32(),
                    etag: etag.clone(),
                    size: *size,
                })
                .collect()),
            _ => Err(self.err("list_parts", vkey.as_str(), Kind::SessionNotFound)),
        }
    }

    async fn close(&self) -> Result<()> {
        self.sessions.write().clear();
        Ok(())
    }

    fn permanent_deleter(&self) -> Option<&dyn PermanentDeleter> {
        Some(self)
    }
}

#[async_trait]
impl PermanentDeleter for AzureDriver {
    async fn permanent_delete(&self, key: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        // Match Go `provider/azure/driver.go:545-667`: delete live blob + snapshots without
        // `?deletetype=permanent` (which Azure rejects with 400 on live blobs), then purge any
        // enumerated versions/snapshots.
        let mut hdrs = BTreeMap::new();
        hdrs.insert("x-ms-delete-snapshots".into(), "include".into());
        match self
            .send(
                ("permanent_delete", vkey.as_str()),
                Method::DELETE,
                Some(vkey.as_str()),
                &[],
                hdrs,
                Vec::new(),
            )
            .await
        {
            Ok(_) => {}
            Err(e) if e.is(Kind::ObjectNotFound) => {}
            Err(e) => return Err(e),
        }
        let query = vec![
            ("restype".into(), "container".into()),
            ("comp".into(), "list".into()),
            ("prefix".into(), vkey.as_str().to_owned()),
            ("include".into(), "versions,snapshots".into()),
        ];
        if let Ok(resp) = self
            .send(
                ("permanent_delete_list", vkey.as_str()),
                Method::GET,
                None,
                &query,
                BTreeMap::new(),
                Vec::new(),
            )
            .await
            && let Ok(text) = resp.text().await
            && let Ok(root) = parse_xml(&text)
            && let Some(blobs) = root.child("Blobs")
        {
            for blob in blobs.children_named("Blob") {
                if blob.child_text("Name") != Some(vkey.as_str()) {
                    continue;
                }
                let mut del_q = Vec::new();
                if let Some(vid) = blob.child_text("VersionId").filter(|v| !v.is_empty()) {
                    del_q.push(("versionid".into(), vid.to_owned()));
                } else if let Some(snap) = blob.child_text("Snapshot").filter(|s| !s.is_empty()) {
                    del_q.push(("snapshot".into(), snap.to_owned()));
                } else {
                    continue;
                }
                match self
                    .send(
                        ("permanent_delete_version", vkey.as_str()),
                        Method::DELETE,
                        Some(vkey.as_str()),
                        &del_q,
                        BTreeMap::new(),
                        Vec::new(),
                    )
                    .await
                {
                    Ok(_) => {}
                    Err(e) if e.is(Kind::ObjectNotFound) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(())
    }

    async fn permanent_delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome {
        let mut deleted = Vec::with_capacity(keys.len());
        let mut errs = Vec::new();
        for k in keys {
            match ValidatedKey::parse(k) {
                Ok(vk) => match self.permanent_delete(vk.as_str()).await {
                    Ok(()) => deleted.push(vk.into_inner()),
                    Err(e) => errs.push(format!("{k}: {e}")),
                },
                Err(e) => errs.push(format!("{k}: {e}")),
            }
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
