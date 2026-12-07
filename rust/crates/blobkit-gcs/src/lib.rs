//! Pure-Rust Google Cloud Storage driver (`provider/gcs`).
//!
//! Features & safety upgrades:
//! - Preserves logical `id` (`blobkit_id`) and custom `metadata` on both `put` and
//!   `complete_multipart` (matching Go commit `d575ffe`).
//! - Pure-Rust GCS V4 Signed URLs (`PresignGet` / `PresignPut`) using `ring` RSA-SHA256.
//! - Credentials wrapped in [`SecretString`], zero `unsafe`, zero panics.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use blobkit_core::driver::{BatchDeleteOutcome, Driver, PermanentDeleter};
use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::key::ValidatedKey;
use blobkit_core::object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions,
};
use blobkit_core::preconditions::check_preconditions;
use blobkit_core::secret::SecretString;
use blobkit_core::size_reader::{SizeReader, read_next_chunk, read_payload_bounded};
use blobkit_core::types::{ExpectedSize, PartNumber};
use blobkit_core::url::DEFAULT_PRESIGN_EXPIRY;
use blobkit_gdrive::auth::{
    ServiceAccountTokenProvider, StaticTokenProvider, TokenProvider,
};
use chrono::{DateTime, Utc};
use md5::Md5;
use parking_lot::RwLock;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio_util::io::StreamReader;

pub const DEFAULT_STORAGE_API_BASE_URL: &str = "https://storage.googleapis.com/storage/v1";
pub const DEFAULT_UPLOAD_API_BASE_URL: &str = "https://storage.googleapis.com/upload/storage/v1";
pub const DEFAULT_GCE_METADATA_BASE_URL: &str = "http://metadata.google.internal";
pub const GCS_SCOPE: &str = "https://www.googleapis.com/auth/devstorage.full_control";
pub const DEFAULT_CHUNK_SIZE: usize = 8 * 1024 * 1024;
pub const MAX_PART_MEMORY_BYTES: u64 = 64 * 1024 * 1024;

const GCS_ENCODE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// GCS driver configuration (`provider/gcs/config.go`).
pub struct Config {
    pub name: String,
    pub bucket: String,
    pub bearer_token: Option<SecretString>,
    pub service_account_json: Option<SecretString>,
    pub token_provider: Option<Arc<dyn TokenProvider>>,
    /// Service account email + RSA private key PEM for V4 Signed URLs (optional).
    pub service_account_email: String,
    pub private_key_pem: Option<SecretString>,
    pub public_base_url: String,
    pub storage_api_base_url: String,
    pub upload_api_base_url: String,
    /// Enables automatic OAuth2 token fetching from the GCE/GKE/Cloud Run Metadata Server.
    pub use_gce_metadata: bool,
    /// Overrideable GCE metadata server base URL (defaults to `http://metadata.google.internal`).
    pub metadata_base_url: String,
    /// Chunk size for GCS resumable streaming uploads (default 8 MiB).
    pub chunk_size: usize,
    pub request_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            name: "gcs".into(),
            bucket: String::new(),
            bearer_token: None,
            service_account_json: None,
            token_provider: None,
            service_account_email: String::new(),
            private_key_pem: None,
            public_base_url: String::new(),
            storage_api_base_url: DEFAULT_STORAGE_API_BASE_URL.into(),
            upload_api_base_url: DEFAULT_UPLOAD_API_BASE_URL.into(),
            use_gce_metadata: false,
            metadata_base_url: DEFAULT_GCE_METADATA_BASE_URL.into(),
            chunk_size: DEFAULT_CHUNK_SIZE,
            request_timeout: Duration::from_secs(60),
        }
    }
}

/// Pure-Rust GCE / GKE / Cloud Run Metadata Server OAuth2 [`TokenProvider`].
pub struct GceMetadataTokenProvider {
    endpoint: String,
    http: reqwest::Client,
    cached: tokio::sync::RwLock<Option<(SecretString, std::time::Instant)>>,
}

#[derive(Deserialize)]
struct GceTokenResp {
    access_token: String,
    #[serde(default)]
    expires_in: u64,
}

impl GceMetadataTokenProvider {
    #[must_use]
    pub fn new(metadata_base_url: &str, service_account: &str, http: reqwest::Client) -> Self {
        let base = if metadata_base_url.trim().is_empty() {
            DEFAULT_GCE_METADATA_BASE_URL
        } else {
            metadata_base_url.trim().trim_end_matches('/')
        };
        let acct = if service_account.trim().is_empty() {
            "default"
        } else {
            service_account.trim()
        };
        Self {
            endpoint: format!(
                "{base}/computeMetadata/v1/instance/service-accounts/{acct}/token"
            ),
            http,
            cached: tokio::sync::RwLock::new(None),
        }
    }
}

#[async_trait]
impl TokenProvider for GceMetadataTokenProvider {
    async fn access_token(&self) -> Result<SecretString> {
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
            .header("Metadata-Flavor", "Google")
            .send()
            .await
            .map_err(|e| {
                Error::new(
                    Kind::InvalidCredentials,
                    format!("gcs gce metadata request failed: {e}"),
                )
            })?;
        if !resp.status().is_success() {
            return Err(Error::new(
                Kind::InvalidCredentials,
                format!("gcs gce metadata status {}", resp.status().as_u16()),
            ));
        }
        let parsed: GceTokenResp = resp.json().await.map_err(|e| {
            Error::new(
                Kind::InvalidCredentials,
                format!("gcs gce metadata parse error: {e}"),
            )
        })?;
        let ttl = parsed.expires_in.saturating_sub(60).max(30);
        let tok = SecretString::new(parsed.access_token);
        let mut guard = self.cached.write().await;
        *guard = Some((tok.clone(), std::time::Instant::now() + Duration::from_secs(ttl)));
        Ok(tok)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsObject {
    name: String,
    #[serde(default)]
    bucket: String,
    #[serde(default)]
    content_type: String,
    #[serde(default)]
    size: String,
    #[serde(default)]
    etag: String,
    #[serde(default)]
    md5_hash: String,
    #[serde(default)]
    time_created: Option<DateTime<Utc>>,
    #[serde(default)]
    updated: Option<DateTime<Utc>>,
    #[serde(default)]
    metadata: BTreeMap<String, String>,
    #[serde(default)]
    generation: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsListResponse {
    #[serde(default)]
    items: Vec<GcsObject>,
    #[serde(default)]
    prefixes: Vec<String>,
    #[serde(default)]
    next_page_token: String,
}

struct MultipartSession {
    key: ValidatedKey,
    obj: Object,
    parts: BTreeMap<PartNumber, (Vec<u8>, String)>,
}

/// Google Cloud Storage [`Driver`] + [`PermanentDeleter`].
pub struct GcsDriver {
    cfg: Config,
    http: reqwest::Client,
    auth: Arc<dyn TokenProvider>,
    v4_signer: Option<Arc<RsaKeyPair>>,
    sessions: RwLock<HashMap<String, MultipartSession>>,
}

impl std::fmt::Debug for GcsDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GcsDriver")
            .field("name", &self.cfg.name)
            .field("bucket", &self.cfg.bucket)
            .field("v4_signing", &self.v4_signer.is_some())
            .finish()
    }
}

impl GcsDriver {
    pub fn new(mut cfg: Config) -> Result<Self> {
        if cfg.name.trim().is_empty() {
            cfg.name = "gcs".into();
        }
        cfg.bucket = cfg.bucket.trim().to_owned();
        if cfg.bucket.is_empty() {
            return Err(Kind::BucketNotFound.into());
        }
        if cfg.chunk_size == 0 {
            cfg.chunk_size = DEFAULT_CHUNK_SIZE;
        } else if !cfg.chunk_size.is_multiple_of(256 * 1024) {
            return Err(Error::new(
                Kind::Other,
                "blobkit/gcs: chunk_size must be a multiple of 262144 bytes (256 KiB)",
            ));
        }
        cfg.storage_api_base_url = cfg.storage_api_base_url.trim_end_matches('/').to_owned();
        cfg.upload_api_base_url = cfg.upload_api_base_url.trim_end_matches('/').to_owned();
        cfg.public_base_url = cfg.public_base_url.trim_end_matches('/').to_owned();

        // Do NOT apply a total transfer timeout that would abort large streaming transfers.
        let mut http_builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(30));
        if cfg.storage_api_base_url.contains("127.0.0.1")
            || cfg.storage_api_base_url.contains("localhost")
            || cfg.storage_api_base_url.contains("[::1]")
        {
            http_builder = http_builder.no_proxy();
        }
        let http = http_builder
            .build()
            .map_err(|e| Error::new(Kind::Other, format!("gcs http client: {e}")))?;

        let auth: Arc<dyn TokenProvider> = if let Some(tp) = cfg.token_provider.take() {
            tp
        } else if let Some(sa) = cfg.service_account_json.as_ref() {
            Arc::new(ServiceAccountTokenProvider::from_json(
                sa.expose_secret().as_bytes(),
                GCS_SCOPE,
                http.clone(),
            )?)
        } else if let Some(tok) = cfg.bearer_token.clone() {
            Arc::new(StaticTokenProvider(tok))
        } else if let Ok(adc_path) = std::env::var("GOOGLE_APPLICATION_CREDENTIALS")
            && !adc_path.trim().is_empty()
        {
            let json_bytes = std::fs::read(adc_path.trim()).map_err(|e| {
                Error::new(
                    Kind::InvalidCredentials,
                    format!("blobkit/gcs: failed to read GOOGLE_APPLICATION_CREDENTIALS: {e}"),
                )
            })?;
            Arc::new(ServiceAccountTokenProvider::from_json(
                &json_bytes,
                GCS_SCOPE,
                http.clone(),
            )?)
        } else if cfg.use_gce_metadata {
            let mut md_builder = reqwest::Client::builder().timeout(Duration::from_secs(10));
            if cfg.metadata_base_url.contains("127.0.0.1")
                || cfg.metadata_base_url.contains("localhost")
                || cfg.metadata_base_url.contains("[::1]")
            {
                md_builder = md_builder.no_proxy();
            }
            let md_http = md_builder
                .build()
                .map_err(|e| Error::new(Kind::Other, format!("gcs metadata http: {e}")))?;
            Arc::new(GceMetadataTokenProvider::new(
                &cfg.metadata_base_url,
                &cfg.service_account_email,
                md_http,
            ))
        } else {
            return Err(Error::new(
                Kind::InvalidCredentials,
                "blobkit/gcs: bearer_token, service_account_json, GOOGLE_APPLICATION_CREDENTIALS, use_gce_metadata, or token_provider required",
            ));
        };

        let v4_signer = if let Some(pem_sec) = cfg.private_key_pem.as_ref() {
            if cfg.service_account_email.trim().is_empty() {
                return Err(Error::new(
                    Kind::InvalidCredentials,
                    "blobkit/gcs: service_account_email is required with private_key_pem",
                ));
            }
            let block = pem::parse(pem_sec.expose_secret().as_bytes())
                .map_err(|e| Error::new(Kind::InvalidCredentials, format!("gcs PEM error: {e}")))?;
            let kp = RsaKeyPair::from_pkcs8(block.contents())
                .or_else(|_| RsaKeyPair::from_der(block.contents()))
                .map_err(|e| Error::new(Kind::InvalidCredentials, format!("gcs RSA error: {e}")))?;
            Some(Arc::new(kp))
        } else {
            None
        };

        Ok(Self {
            cfg,
            http,
            auth,
            v4_signer,
            sessions: RwLock::new(HashMap::new()),
        })
    }

    fn err(&self, op: &str, key: &str, e: impl Into<Error>) -> Error {
        Error::wrap(op, key, &self.cfg.name, e)
    }

    async fn bearer_header(&self) -> Result<String> {
        let tok = self.auth.access_token().await?;
        Ok(format!("Bearer {}", tok.expose_secret()))
    }

    fn map_status(status: reqwest::StatusCode, body: &str) -> Error {
        // Parse GCS JSON `error.errors[].reason` (Go `provider/gcs/errors.go:34-100`).
        let reasons: Vec<String> = serde_json::from_str::<serde_json::Value>(body)
            .ok()
            .and_then(|v| {
                v.get("error")
                    .and_then(|e| e.get("errors"))
                    .and_then(|a| a.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|item| item.get("reason").and_then(|r| r.as_str()))
                            .map(str::to_owned)
                            .collect()
                    })
            })
            .unwrap_or_default();
        let has_reason = |r: &str| reasons.iter().any(|x| x.eq_ignore_ascii_case(r));

        let kind = if has_reason("notFound") {
            Kind::ObjectNotFound
        } else if has_reason("conditionNotMet") {
            Kind::PreconditionFailed
        } else if has_reason("rateLimitExceeded") || has_reason("userRateLimitExceeded") {
            Kind::RateLimited
        } else {
            match status.as_u16() {
                404 => Kind::ObjectNotFound,
                401 => Kind::InvalidCredentials,
                403 => Kind::PermissionDenied,
                409 => Kind::ObjectLocked,
                304 | 412 | 416 => Kind::PreconditionFailed,
                429 => Kind::RateLimited,
                500..=599 => Kind::ProviderUnavailable,
                _ => Kind::Other,
            }
        };
        Error::new(kind, format!("gcs status {}: {body}", status.as_u16()))
    }

    fn encode_key(key: &str) -> String {
        utf8_percent_encode(key, GCS_ENCODE).to_string()
    }

    fn to_object(&self, g: GcsObject) -> Object {
        let size = g.size.parse::<i64>().unwrap_or(0);
        let id = g.metadata.get("blobkit_id").cloned().unwrap_or_default();
        let etag = if !g.etag.is_empty() {
            if g.etag.starts_with('"') {
                g.etag
            } else {
                format!("\"{}\"", g.etag)
            }
        } else if !g.md5_hash.is_empty() {
            format!("\"{}\"", g.md5_hash)
        } else {
            String::new()
        };
        let mut user_meta = g.metadata;
        user_meta.remove("blobkit_id");
        Object {
            id,
            key: g.name,
            bucket: if g.bucket.is_empty() {
                self.cfg.bucket.clone()
            } else {
                g.bucket
            },
            size,
            content_type: if g.content_type.is_empty() {
                "application/octet-stream".into()
            } else {
                g.content_type
            },
            etag,
            metadata: user_meta,
            created_at: g.time_created.or(g.updated),
            updated_at: g.updated.or(g.time_created),
            provider: self.cfg.name.clone(),
            status: LifecycleState::Committed,
            ..Object::default()
        }
    }

    async fn upload_bytes(
        &self,
        vkey: &ValidatedKey,
        obj: &Object,
        data: Vec<u8>,
        opts: &PutOptions,
    ) -> Result<Object> {
        let ct = if !opts.content_type.is_empty() {
            opts.content_type.clone()
        } else if !obj.content_type.is_empty() {
            obj.content_type.clone()
        } else {
            "application/octet-stream".into()
        };
        let mut metadata = if opts.metadata.is_empty() {
            obj.metadata.clone()
        } else {
            opts.metadata.clone()
        };
        if !obj.id.is_empty() {
            metadata.insert("blobkit_id".into(), obj.id.clone());
        }

        let boundary = format!("blobkit_gcs_{}", uuid::Uuid::new_v4().simple());
        let meta_json = serde_json::json!({
            "name": vkey.as_str(),
            "contentType": ct,
            "metadata": metadata,
        })
        .to_string();

        let mut payload = Vec::with_capacity(meta_json.len().saturating_add(data.len()).saturating_add(256));
        payload.extend_from_slice(format!("--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n").as_bytes());
        payload.extend_from_slice(meta_json.as_bytes());
        payload.extend_from_slice(format!("\r\n--{boundary}\r\nContent-Type: {ct}\r\n\r\n").as_bytes());
        payload.extend_from_slice(&data);
        payload.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        let url = format!(
            "{}/b/{}/o?uploadType=multipart",
            self.cfg.upload_api_base_url, self.cfg.bucket
        );
        let auth = self.bearer_header().await?;
        let resp = self
            .http
            .post(&url)
            .header("authorization", auth)
            .header("content-type", format!("multipart/related; boundary={boundary}"))
            .body(payload)
            .send()
            .await
            .map_err(|e| self.err("put", vkey.as_str(), Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(self.err("put", vkey.as_str(), Self::map_status(st, &text)));
        }
        let gobj: GcsObject = resp
            .json()
            .await
            .map_err(|e| self.err("put", vkey.as_str(), Error::new(Kind::Other, e.to_string())))?;
        let mut stored = self.to_object(gobj);
        stored.size = i64::try_from(data.len()).unwrap_or(i64::MAX);
        stored.checksum_sha256 = hex::encode(Sha256::digest(&data));
        if stored.id.is_empty() {
            stored.id.clone_from(&obj.id);
        }
        Ok(stored)
    }

    fn sign_v4_url(
        &self,
        method: &str,
        key: &ValidatedKey,
        opts: &PresignOptions,
    ) -> Result<PresignedUrl> {
        let signer = self
            .v4_signer
            .as_ref()
            .ok_or_else(|| Error::from(Kind::UnsupportedOperation))?;
        let expiry = opts.expiry.unwrap_or(DEFAULT_PRESIGN_EXPIRY);
        let now = Utc::now();
        let date_stamp = now.format("%Y%m%d").to_string();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let scope = format!("{date_stamp}/auto/storage/goog4_request");
        let expires_secs = expiry.as_secs().clamp(1, 7 * 24 * 3600);
        let credential = format!("{}/{scope}", self.cfg.service_account_email);

        let host = "storage.googleapis.com";
        let canonical_uri = format!("/{}/{}", self.cfg.bucket, key.escape_url_path());

        let mut hdrs: BTreeMap<String, String> = BTreeMap::new();
        hdrs.insert("host".into(), host.to_owned());
        let mut returned_signed = BTreeMap::new();
        if method == "PUT" {
            if !opts.content_type.is_empty() {
                hdrs.insert("content-type".into(), opts.content_type.trim().to_owned());
                returned_signed.insert("content-type".into(), opts.content_type.trim().to_owned());
            }
            if !opts.content_disposition.is_empty() {
                hdrs.insert(
                    "content-disposition".into(),
                    opts.content_disposition.trim().to_owned(),
                );
                returned_signed.insert(
                    "content-disposition".into(),
                    opts.content_disposition.trim().to_owned(),
                );
            }
        }
        let mut canonical_headers = String::new();
        let mut signed_names = Vec::with_capacity(hdrs.len());
        for (k, v) in &hdrs {
            canonical_headers.push_str(k);
            canonical_headers.push(':');
            canonical_headers.push_str(v);
            canonical_headers.push('\n');
            signed_names.push(k.as_str());
        }
        let signed_headers_str = signed_names.join(";");

        let mut params: Vec<(String, String)> = opts
            .query_params
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        params.push(("X-Goog-Algorithm".into(), "GOOG4-RSA-SHA256".into()));
        params.push(("X-Goog-Credential".into(), credential));
        params.push(("X-Goog-Date".into(), amz_date.clone()));
        params.push(("X-Goog-Expires".into(), expires_secs.to_string()));
        params.push(("X-Goog-SignedHeaders".into(), signed_headers_str.clone()));
        params.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let canonical_query = params
            .iter()
            .map(|(k, v)| {
                format!(
                    "{}={}",
                    utf8_percent_encode(k, GCS_ENCODE),
                    utf8_percent_encode(v, GCS_ENCODE)
                )
            })
            .collect::<Vec<_>>()
            .join("&");

        let canonical_request = format!(
            "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers_str}\nUNSIGNED-PAYLOAD"
        );
        let req_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
        let string_to_sign = format!("GOOG4-RSA-SHA256\n{amz_date}\n{scope}\n{req_hash}");

        let rng = SystemRandom::new();
        let mut sig = vec![0u8; signer.public().modulus_len()];
        signer
            .sign(&RSA_PKCS1_SHA256, &rng, string_to_sign.as_bytes(), &mut sig)
            .map_err(|_| Error::new(Kind::InvalidCredentials, "gcs v4 url signing failed"))?;
        let sig_hex = hex::encode(sig);
        let url = format!("https://{host}{canonical_uri}?{canonical_query}&X-Goog-Signature={sig_hex}");
        let clamped_dur = Duration::from_secs(expires_secs);
        let expires_at = now
            + chrono::Duration::from_std(clamped_dur)
                .unwrap_or_else(|_| chrono::Duration::minutes(15));
        Ok(PresignedUrl {
            url,
            method: method.to_owned(),
            expires_at,
            signed_headers: returned_signed,
        })
    }
}

#[async_trait]
impl Driver for GcsDriver {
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
        if self.v4_signer.is_some() {
            caps = caps | Capability::PRESIGN_GET | Capability::PRESIGN_PUT;
        }
        caps
    }

    async fn put(&self, obj: &Object, body: Body, opts: &PutOptions) -> Result<Object> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        let expected = ExpectedSize::from_put_options(opts)?;
        let mut sr = SizeReader::with_expected(body, expected);
        let chunk_size = self.cfg.chunk_size.max(256 * 1024);

        let chunk1 = read_next_chunk(&mut sr, chunk_size)
            .await
            .map_err(|e| self.err("put", vkey.as_str(), e))?;
        let chunk2 = if chunk1.len() >= chunk_size {
            read_next_chunk(&mut sr, chunk_size)
                .await
                .map_err(|e| self.err("put", vkey.as_str(), e))?
        } else {
            Vec::new()
        };
        if chunk2.is_empty() {
            return self.upload_bytes(&vkey, obj, chunk1, opts).await;
        }
        // Stream via GCS Resumable Upload protocol (O(chunk_size) peak RAM).
        self.upload_resumable(&vkey, obj, opts, chunk1, chunk2, &mut sr)
            .await
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let vkey = ValidatedKey::parse(key)?;
        let mut obj = self.head(vkey.as_str()).await?;
        check_preconditions(&obj.etag, obj.updated_at, opts)
            .map_err(|k| self.err("get", vkey.as_str(), k))?;

        let url = format!(
            "{}/b/{}/o/{}?alt=media",
            self.cfg.storage_api_base_url,
            self.cfg.bucket,
            Self::encode_key(vkey.as_str())
        );
        let auth = self.bearer_header().await?;
        let mut req = self.http.get(&url).header("authorization", auth);
        if !opts.range.is_empty() {
            req = req.header("range", opts.range.as_str());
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
        if let Some(len) = resp.content_length() {
            obj.size = i64::try_from(len).unwrap_or(obj.size);
        }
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
        let url = format!(
            "{}/b/{}/o/{}",
            self.cfg.storage_api_base_url,
            self.cfg.bucket,
            Self::encode_key(vkey.as_str())
        );
        let auth = self.bearer_header().await?;
        let resp = self
            .http
            .get(&url)
            .header("authorization", auth)
            .send()
            .await
            .map_err(|e| self.err("head", vkey.as_str(), Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(self.err("head", vkey.as_str(), Self::map_status(st, &text)));
        }
        let gobj: GcsObject = resp
            .json()
            .await
            .map_err(|e| self.err("head", vkey.as_str(), Error::new(Kind::Other, e.to_string())))?;
        Ok(self.to_object(gobj))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        let url = format!(
            "{}/b/{}/o/{}",
            self.cfg.storage_api_base_url,
            self.cfg.bucket,
            Self::encode_key(vkey.as_str())
        );
        let auth = self.bearer_header().await?;
        let resp = self
            .http
            .delete(&url)
            .header("authorization", auth)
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
        let url = format!(
            "{}/b/{}/o/{}/copyTo/b/{}/o/{}",
            self.cfg.storage_api_base_url,
            self.cfg.bucket,
            Self::encode_key(vsrc.as_str()),
            self.cfg.bucket,
            Self::encode_key(vdst.as_str()),
        );
        let auth = self.bearer_header().await?;
        let resp = self
            .http
            .post(&url)
            .header("authorization", auth)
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
        let mut url = format!("{}/b/{}/o?", self.cfg.storage_api_base_url, self.cfg.bucket);
        let mut qp = Vec::new();
        if !opts.prefix.is_empty() {
            qp.push(format!("prefix={}", Self::encode_key(&opts.prefix)));
        }
        if !opts.delimiter.is_empty() {
            qp.push(format!("delimiter={}", Self::encode_key(&opts.delimiter)));
        }
        if !opts.cursor.is_empty() {
            qp.push(format!("pageToken={}", Self::encode_key(&opts.cursor)));
        }
        if opts.limit > 0 {
            qp.push(format!("maxResults={}", opts.limit.min(1000)));
        }
        url.push_str(&qp.join("&"));

        let auth = self.bearer_header().await?;
        let resp = self
            .http
            .get(&url)
            .header("authorization", auth)
            .send()
            .await
            .map_err(|e| self.err("list", &opts.prefix, Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(self.err("list", &opts.prefix, Self::map_status(st, &text)));
        }
        let lr: GcsListResponse = resp
            .json()
            .await
            .map_err(|e| self.err("list", &opts.prefix, Error::new(Kind::Other, e.to_string())))?;
        let is_truncated = !lr.next_page_token.is_empty();
        Ok(ListResult {
            objects: lr.items.into_iter().map(|g| self.to_object(g)).collect(),
            common_prefixes: lr.prefixes,
            next_cursor: lr.next_page_token,
            is_truncated,
        })
    }

    async fn presign_get(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl> {
        let vkey = ValidatedKey::parse(key)?;
        self.sign_v4_url("GET", &vkey, opts)
    }

    async fn presign_put(&self, key: &str, opts: &PresignOptions) -> Result<PresignedUrl> {
        let vkey = ValidatedKey::parse(key)?;
        self.sign_v4_url("PUT", &vkey, opts)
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
            "https://storage.googleapis.com/{}/{}",
            self.cfg.bucket,
            vkey.escape_url_path()
        ))
    }

    async fn create_multipart(&self, obj: &Object, _opts: &PutOptions) -> Result<String> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        let id = uuid::Uuid::new_v4().to_string();
        self.sessions.write().insert(
            id.clone(),
            MultipartSession {
                key: vkey,
                obj: obj.clone(),
                parts: BTreeMap::new(),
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
        let etag = format!("\"{}\"", hex::encode(Md5::digest(&data)));
        let mut map = self.sessions.write();
        match map.get_mut(upload_id) {
            Some(s) if s.key == vkey => {
                s.parts.insert(pnum, (data, etag.clone()));
                Ok(etag)
            }
            _ => Err(self.err("upload_part", vkey.as_str(), Kind::SessionNotFound)),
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
        let (merged, mut session_obj) = {
            let map = self.sessions.read();
            let Some(sess) = map.get(upload_id) else {
                return Err(self.err("complete_multipart", vkey.as_str(), Kind::SessionNotFound));
            };
            if sess.key != vkey {
                return Err(self.err("complete_multipart", vkey.as_str(), Kind::SessionNotFound));
            }
            let mut merged = Vec::new();
            for n in &nums {
                let (bytes, _) = sess.parts.get(n).ok_or_else(|| {
                    self.err(
                        "complete_multipart",
                        vkey.as_str(),
                        Error::new(Kind::Other, format!("missing part {}", n.get())),
                    )
                })?;
                merged.extend_from_slice(bytes);
            }
            (merged, sess.obj.clone())
        };
        if !obj.id.is_empty() {
            session_obj.id.clone_from(&obj.id);
        }
        if !obj.metadata.is_empty() {
            session_obj.metadata.clone_from(&obj.metadata);
        }
        let stored = self
            .upload_bytes(&vkey, &session_obj, merged, &PutOptions::default())
            .await?;
        self.sessions.write().remove(upload_id);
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
                .parts
                .iter()
                .map(|(n, (d, etag))| CompletedPart {
                    part_number: n.as_i32(),
                    etag: etag.clone(),
                    size: i64::try_from(d.len()).unwrap_or(i64::MAX),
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
impl PermanentDeleter for GcsDriver {
    async fn permanent_delete(&self, key: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        // Paginate `versions=true` and check every generation delete result (Go `driver.go:515-627`).
        let mut matching = Vec::new();
        let mut page_token = String::new();
        let mut fallback_to_delete = false;
        loop {
            let mut url = format!(
                "{}/b/{}/o?versions=true&prefix={}",
                self.cfg.storage_api_base_url,
                self.cfg.bucket,
                Self::encode_key(vkey.as_str())
            );
            if !page_token.is_empty() {
                url.push_str("&pageToken=");
                url.push_str(&Self::encode_key(&page_token));
            }
            let auth = self.bearer_header().await?;
            let resp = self
                .http
                .get(&url)
                .header("authorization", auth)
                .send()
                .await
                .map_err(|e| {
                    self.err(
                        "permanent_delete",
                        vkey.as_str(),
                        Error::new(Kind::ProviderUnavailable, e.to_string()),
                    )
                })?;
            let status = resp.status();
            if status.as_u16() == 403 || status.as_u16() == 501 {
                fallback_to_delete = true;
                break;
            }
            if !status.is_success() {
                let text = resp.text().await.unwrap_or_default();
                return Err(self.err("permanent_delete", vkey.as_str(), Self::map_status(status, &text)));
            }
            let Ok(lr) = resp.json::<GcsListResponse>().await else {
                fallback_to_delete = true;
                break;
            };
            matching.extend(lr.items.into_iter().filter(|g| g.name == vkey.as_str()));
            if lr.next_page_token.is_empty() {
                break;
            }
            page_token = lr.next_page_token;
        }
        if fallback_to_delete || matching.is_empty() {
            return self.delete(vkey.as_str()).await;
        }
        for g in matching {
            let del_url = if g.generation.is_empty() {
                format!(
                    "{}/b/{}/o/{}",
                    self.cfg.storage_api_base_url,
                    self.cfg.bucket,
                    Self::encode_key(&g.name)
                )
            } else {
                format!(
                    "{}/b/{}/o/{}?generation={}",
                    self.cfg.storage_api_base_url,
                    self.cfg.bucket,
                    Self::encode_key(&g.name),
                    g.generation
                )
            };
            let auth = self.bearer_header().await?;
            let resp = self
                .http
                .delete(&del_url)
                .header("authorization", auth)
                .send()
                .await
                .map_err(|e| {
                    self.err(
                        "permanent_delete",
                        vkey.as_str(),
                        Error::new(Kind::ProviderUnavailable, e.to_string()),
                    )
                })?;
            if !resp.status().is_success() && resp.status().as_u16() != 404 {
                let st = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(self.err("permanent_delete", vkey.as_str(), Self::map_status(st, &text)));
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

impl GcsDriver {
    async fn upload_resumable(
        &self,
        vkey: &ValidatedKey,
        obj: &Object,
        opts: &PutOptions,
        chunk1: Vec<u8>,
        chunk2: Vec<u8>,
        sr: &mut SizeReader<Body>,
    ) -> Result<Object> {
        let chunk_size = self.cfg.chunk_size.max(256 * 1024);
        let ct = if !opts.content_type.is_empty() {
            opts.content_type.clone()
        } else if !obj.content_type.is_empty() {
            obj.content_type.clone()
        } else {
            "application/octet-stream".into()
        };
        let mut meta = obj.metadata.clone();
        meta.extend(opts.metadata.clone());
        if !obj.id.is_empty() {
            meta.insert("blobkit_id".into(), obj.id.clone());
        }
        let init_url = format!(
            "{}/b/{}/o?uploadType=resumable&name={}",
            self.cfg.upload_api_base_url,
            self.cfg.bucket,
            Self::encode_key(vkey.as_str())
        );
        let init_body = serde_json::json!({
            "name": vkey.as_str(),
            "contentType": ct,
            "metadata": meta,
        });
        let auth = self.bearer_header().await?;
        let init_resp = self
            .http
            .post(&init_url)
            .header("authorization", auth.clone())
            .header("x-upload-content-type", ct.as_str())
            .json(&init_body)
            .send()
            .await
            .map_err(|e| self.err("put", vkey.as_str(), Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !init_resp.status().is_success() {
            let st = init_resp.status();
            let text = init_resp.text().await.unwrap_or_default();
            return Err(self.err("put", vkey.as_str(), Self::map_status(st, &text)));
        }
        let session_uri = init_resp
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .ok_or_else(|| self.err("put", vkey.as_str(), Error::new(Kind::Other, "gcs resumable missing Location header")))?;

        let mut sha = Sha256::new();
        let mut offset = 0u64;
        let mut current = chunk1;
        let mut next = chunk2;
        let mut final_gobj: Option<GcsObject> = None;

        loop {
            let is_last = next.is_empty();
            sha.update(&current);
            let clen = current.len() as u64;
            let end = offset.saturating_add(clen).saturating_sub(1);
            let total_part = if is_last {
                offset.saturating_add(clen).to_string()
            } else {
                "*".into()
            };
            let range_hdr = format!("bytes {offset}-{end}/{total_part}");
            // Refresh bearer token per chunk so >1h uploads never hit 401; abort session on error.
            let chunk_auth = match self.bearer_header().await {
                Ok(a) => a,
                Err(e) => {
                    let _ = self.http.delete(&session_uri).send().await;
                    return Err(e);
                }
            };
            let resp = match self
                .http
                .put(&session_uri)
                .header("authorization", chunk_auth.clone())
                .header("content-range", range_hdr)
                .body(current)
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    let _ = self
                        .http
                        .delete(&session_uri)
                        .header("authorization", chunk_auth)
                        .send()
                        .await;
                    return Err(self.err(
                        "put",
                        vkey.as_str(),
                        Error::new(Kind::ProviderUnavailable, e.to_string()),
                    ));
                }
            };
            let status = resp.status();
            offset = offset.saturating_add(clen);
            if status.as_u16() == 308 && !is_last {
                current = next;
                next = match read_next_chunk(sr, chunk_size).await {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = self
                            .http
                            .delete(&session_uri)
                            .header("authorization", chunk_auth)
                            .send()
                            .await;
                        return Err(self.err("put", vkey.as_str(), e));
                    }
                };
                continue;
            }
            if !status.is_success() {
                let text = resp.text().await.unwrap_or_default();
                return Err(self.err("put", vkey.as_str(), Self::map_status(status, &text)));
            }
            if let Ok(gobj) = resp.json::<GcsObject>().await {
                final_gobj = Some(gobj);
            }
            if is_last {
                break;
            }
            current = next;
            next = read_next_chunk(sr, chunk_size)
                .await
                .map_err(|e| self.err("put", vkey.as_str(), e))?;
        }

        let mut stored = match final_gobj {
            Some(g) => self.to_object(g),
            None => {
                let mut o = obj.clone();
                o.bucket.clone_from(&self.cfg.bucket);
                o.provider.clone_from(&self.cfg.name);
                o
            }
        };
        stored.size = i64::try_from(offset).unwrap_or(i64::MAX);
        stored.checksum_sha256 = hex::encode(sha.finalize());
        stored.status = LifecycleState::Committed;
        Ok(stored)
    }
}
