//! Pure-Rust Google Drive v3 storage driver (`provider/gdrive`).
//!
//! Features & safety upgrades:
//! - Dual Auth: OAuth2 Refresh Token, Service Account RS256 JWT, or custom [`TokenProvider`].
//! - Flat key mapping inside `folder_id` with bounded key→fileID cache and automatic stale-cache
//!   eviction & single retry on 404 (matching Go commit `a398f01`).
//! - Implements both [`Driver`] and [`PermanentDeleter`].

pub mod auth;

use std::collections::{BTreeMap, BTreeSet, HashMap};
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
use chrono::{DateTime, Utc};
use md5::Md5;
use parking_lot::RwLock;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::io::StreamReader;

use crate::auth::{
    DRIVE_SCOPE, OAuth2Config, OAuth2TokenProvider, ServiceAccountTokenProvider,
    StaticTokenProvider, TokenProvider,
};

pub const MIN_CHUNK_SIZE: usize = 256 * 1024;
pub const DEFAULT_CHUNK_SIZE: usize = 8 * 1024 * 1024;
pub const MAX_PART_MEMORY_BYTES: u64 = 64 * 1024 * 1024;
pub const DEFAULT_DRIVE_API_BASE_URL: &str = "https://www.googleapis.com/drive/v3";
pub const DEFAULT_UPLOAD_API_BASE_URL: &str = "https://www.googleapis.com/upload/drive/v3";

/// Google Drive storage driver configuration (`provider/gdrive/config.go`).
pub struct Config {
    pub name: String,
    pub folder_id: String,
    pub bearer_token: Option<SecretString>,
    pub oauth2: Option<OAuth2Config>,
    pub service_account_json: Option<SecretString>,
    pub token_provider: Option<Arc<dyn TokenProvider>>,
    pub chunk_size: usize,
    pub supports_all_drives: bool,
    pub public_base_url: String,
    pub key_cache_capacity: usize,
    pub request_timeout: Duration,
    pub drive_api_base_url: String,
    pub upload_api_base_url: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            name: "gdrive".into(),
            folder_id: String::new(),
            bearer_token: None,
            oauth2: None,
            service_account_json: None,
            token_provider: None,
            chunk_size: DEFAULT_CHUNK_SIZE,
            supports_all_drives: true,
            public_base_url: String::new(),
            key_cache_capacity: 10_000,
            request_timeout: Duration::from_secs(30),
            drive_api_base_url: DEFAULT_DRIVE_API_BASE_URL.into(),
            upload_api_base_url: DEFAULT_UPLOAD_API_BASE_URL.into(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveFile {
    id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    mime_type: String,
    #[serde(default)]
    size: Option<String>,
    #[serde(default)]
    md5_checksum: String,
    #[serde(default)]
    modified_time: Option<DateTime<Utc>>,
    #[serde(default)]
    created_time: Option<DateTime<Utc>>,
    #[serde(default)]
    app_properties: BTreeMap<String, String>,
    #[serde(default)]
    trashed: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveFileList {
    #[serde(default)]
    files: Vec<DriveFile>,
    #[serde(default)]
    next_page_token: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DriveCreateMeta<'a> {
    name: &'a str,
    parents: [&'a str; 1],
    #[serde(skip_serializing_if = "str::is_empty")]
    mime_type: &'a str,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    app_properties: &'a BTreeMap<String, String>,
}

/// Google Drive v3 rejects `"parents"` on PATCH with HTTP 403 `fieldNotWritable`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DrivePatchMeta<'a> {
    name: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    mime_type: &'a str,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    app_properties: &'a BTreeMap<String, String>,
}

const DRIVE_FILE_FIELDS: &str =
    "id,name,mimeType,size,md5Checksum,modifiedTime,createdTime,appProperties,trashed";

fn key_basename(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

fn escape_drive_query(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "\\'")
}

struct MultipartSession {
    key: ValidatedKey,
    obj: Object,
    parts: BTreeMap<PartNumber, (Vec<u8>, String)>,
}

/// Google Drive v3 [`Driver`] + [`PermanentDeleter`].
pub struct GDriveDriver {
    cfg: Config,
    http: reqwest::Client,
    auth: Arc<dyn TokenProvider>,
    key_cache: RwLock<HashMap<String, String>>,
    key_locks: blobkit_core::KeyedMutex<String>,
    sessions: RwLock<HashMap<String, MultipartSession>>,
}

impl std::fmt::Debug for GDriveDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GDriveDriver")
            .field("name", &self.cfg.name)
            .field("folder_id", &self.cfg.folder_id)
            .finish()
    }
}

impl GDriveDriver {
    pub fn new(mut cfg: Config) -> Result<Self> {
        if cfg.name.trim().is_empty() {
            cfg.name = "gdrive".into();
        }
        cfg.folder_id = cfg.folder_id.trim().to_owned();
        if cfg.folder_id.is_empty() {
            return Err(Error::new(Kind::Other, "blobkit/gdrive: folder_id is required"));
        }
        if cfg.chunk_size == 0 {
            cfg.chunk_size = DEFAULT_CHUNK_SIZE;
        } else if !cfg.chunk_size.is_multiple_of(MIN_CHUNK_SIZE) {
            return Err(Error::new(
                Kind::Other,
                format!("blobkit/gdrive: chunk_size must be a multiple of {MIN_CHUNK_SIZE}"),
            ));
        }
        cfg.drive_api_base_url = cfg.drive_api_base_url.trim_end_matches('/').to_owned();
        cfg.upload_api_base_url = cfg.upload_api_base_url.trim_end_matches('/').to_owned();
        cfg.public_base_url = cfg.public_base_url.trim_end_matches('/').to_owned();

        // Match Go `httpClient.Timeout = 0`: do NOT apply a total transfer timeout that would
        // abort large streaming uploads/downloads mid-transfer.
        let mut http_builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(30));
        if cfg.drive_api_base_url.contains("127.0.0.1")
            || cfg.drive_api_base_url.contains("localhost")
            || cfg.drive_api_base_url.contains("[::1]")
        {
            http_builder = http_builder.no_proxy();
        }
        let http = http_builder
            .build()
            .map_err(|e| Error::new(Kind::Other, format!("gdrive http client: {e}")))?;

        let auth: Arc<dyn TokenProvider> = if let Some(tp) = cfg.token_provider.take() {
            tp
        } else if let Some(sa) = cfg.service_account_json.as_ref() {
            Arc::new(ServiceAccountTokenProvider::from_json(
                sa.expose_secret().as_bytes(),
                DRIVE_SCOPE,
                http.clone(),
            )?)
        } else if let Some(oauth) = cfg.oauth2.clone() {
            Arc::new(OAuth2TokenProvider::new(oauth, http.clone())?)
        } else if let Some(tok) = cfg.bearer_token.clone() {
            Arc::new(StaticTokenProvider(tok))
        } else {
            return Err(Error::new(
                Kind::InvalidCredentials,
                "blobkit/gdrive: bearer_token, oauth2, service_account_json, or token_provider required",
            ));
        };

        Ok(Self {
            cfg,
            http,
            auth,
            key_cache: RwLock::new(HashMap::new()),
            key_locks: blobkit_core::KeyedMutex::new(),
            sessions: RwLock::new(HashMap::new()),
        })
    }

    fn err(&self, op: &str, key: &str, e: impl Into<Error>) -> Error {
        Error::wrap(op, key, &self.cfg.name, e)
    }

    /// Manually seeds the key-to-fileID cache (useful for testing stale-cache retry behavior).
    pub fn seed_cache_entry(&self, key: &str, file_id: &str) {
        if self.cfg.key_cache_capacity > 0 {
            self.key_cache
                .write()
                .insert(key.to_owned(), file_id.to_owned());
        }
    }

    fn cache_get(&self, key: &str) -> Option<String> {
        if self.cfg.key_cache_capacity == 0 {
            return None;
        }
        self.key_cache.read().get(key).cloned()
    }

    fn cache_set(&self, key: &str, file_id: &str) {
        if self.cfg.key_cache_capacity == 0 {
            return;
        }
        let mut map = self.key_cache.write();
        if map.len() >= self.cfg.key_cache_capacity {
            map.clear();
        }
        map.insert(key.to_owned(), file_id.to_owned());
    }

    fn cache_evict(&self, key: &str) {
        self.key_cache.write().remove(key);
    }

    async fn bearer_header(&self) -> Result<String> {
        let tok = self.auth.access_token().await?;
        Ok(format!("Bearer {}", tok.expose_secret()))
    }

    fn map_status(status: reqwest::StatusCode, body: &str) -> Error {
        // Parse Google API JSON `error.errors[].reason` (matching Go `provider/gdrive/errors.go:78-87`).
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

        let kind = match status.as_u16() {
            404 => Kind::ObjectNotFound,
            401 => Kind::InvalidCredentials,
            403 => {
                if has_reason("storageQuotaExceeded")
                    || body.to_ascii_lowercase().contains("storagequotaexceeded")
                {
                    Kind::QuotaExceeded
                } else if has_reason("rateLimitExceeded")
                    || has_reason("userRateLimitExceeded")
                    || has_reason("dailyLimitExceeded")
                    || body.to_ascii_lowercase().contains("ratelimitexceeded")
                {
                    Kind::RateLimited
                } else if body.to_ascii_lowercase().contains("quota") {
                    Kind::QuotaExceeded
                } else {
                    Kind::PermissionDenied
                }
            }
            304 | 412 | 416 => Kind::PreconditionFailed,
            429 => Kind::RateLimited,
            500..=599 => Kind::ProviderUnavailable,
            _ => Kind::Other,
        };
        Error::new(kind, format!("gdrive status {}: {body}", status.as_u16()))
    }

    async fn lookup_all_files_by_key(
        &self,
        key: &str,
        include_trashed: bool,
    ) -> Result<Vec<DriveFile>> {
        let escaped_key = escape_drive_query(key);
        let escaped_folder = escape_drive_query(&self.cfg.folder_id);
        let trashed_clause = if include_trashed {
            ""
        } else {
            " and trashed = false"
        };
        // Match Go `provider/gdrive/driver.go:879`: query `appProperties.blobkit_key` so existing
        // Go-uploaded files (stored with `name = basename(key)`) are 100% visible.
        let q = format!(
            "'{escaped_folder}' in parents and appProperties has {{ key='blobkit_key' and value='{escaped_key}' }}{trashed_clause}"
        );
        let q_enc = utf8_percent_encode(&q, NON_ALPHANUMERIC).to_string();
        let mut all = Vec::new();
        let mut page_token: Option<String> = None;
        loop {
            let mut url = format!(
                "{}/files?q={q_enc}&fields=nextPageToken,files({DRIVE_FILE_FIELDS})&pageSize=100&supportsAllDrives={}&includeItemsFromAllDrives={}",
                self.cfg.drive_api_base_url,
                self.cfg.supports_all_drives,
                self.cfg.supports_all_drives,
            );
            if let Some(tok) = &page_token {
                url.push_str("&pageToken=");
                url.push_str(&utf8_percent_encode(tok, NON_ALPHANUMERIC).to_string());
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
                        "lookup",
                        key,
                        Error::new(Kind::ProviderUnavailable, e.to_string()),
                    )
                })?;
            if !resp.status().is_success() {
                let st = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(self.err("lookup", key, Self::map_status(st, &text)));
            }
            let list: DriveFileList = resp
                .json()
                .await
                .map_err(|e| self.err("lookup", key, Error::new(Kind::Other, e.to_string())))?;
            all.extend(list.files);
            match list.next_page_token {
                Some(t) if !t.is_empty() => page_token = Some(t),
                _ => break,
            }
        }
        Ok(all)
    }

    async fn lookup_file_by_key(&self, key: &str) -> Result<Option<DriveFile>> {
        let files = self.lookup_all_files_by_key(key, false).await?;
        if let Some(f) = files.into_iter().next() {
            self.cache_set(key, &f.id);
            Ok(Some(f))
        } else {
            self.cache_evict(key);
            Ok(None)
        }
    }

    async fn fetch_file_meta(&self, key: &str, file_id: &str) -> Result<DriveFile> {
        let url = format!(
            "{}/files/{file_id}?fields={DRIVE_FILE_FIELDS}&supportsAllDrives={}",
            self.cfg.drive_api_base_url, self.cfg.supports_all_drives
        );
        let auth = self.bearer_header().await?;
        let resp = self
            .http
            .get(&url)
            .header("authorization", auth)
            .send()
            .await
            .map_err(|e| self.err("head", key, Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(self.err("head", key, Self::map_status(st, &text)));
        }
        let file: DriveFile = resp
            .json()
            .await
            .map_err(|e| self.err("head", key, Error::new(Kind::Other, e.to_string())))?;
        if file.trashed {
            self.cache_evict(key);
            return Err(self.err("head", key, Kind::ObjectNotFound));
        }
        Ok(file)
    }

    /// Resolves `DriveFile` metadata using the key→fileID cache with automatic single retry
    /// if the cached fileID is stale (404).
    async fn resolve_file(&self, key: &str) -> Result<DriveFile> {
        if let Some(cached_id) = self.cache_get(key) {
            match self.fetch_file_meta(key, &cached_id).await {
                Ok(f) => return Ok(f),
                Err(e) if e.is(Kind::ObjectNotFound) => {
                    self.cache_evict(key);
                }
                Err(e) => return Err(e),
            }
        }
        self.lookup_file_by_key(key)
            .await?
            .ok_or_else(|| self.err("resolve", key, Kind::ObjectNotFound))
    }

    fn drive_file_to_object(&self, key: &str, mut f: DriveFile) -> Object {
        let size = f
            .size
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let etag = if !f.md5_checksum.is_empty() {
            format!("\"{}\"", f.md5_checksum)
        } else {
            format!("\"{}\"", f.id)
        };
        let id = f
            .app_properties
            .remove("blobkit_id")
            .unwrap_or_else(|| f.id.clone());
        f.app_properties.remove("blobkit_key");
        Object {
            id,
            key: key.to_owned(),
            bucket: self.cfg.folder_id.clone(),
            size,
            content_type: if f.mime_type.is_empty() {
                "application/octet-stream".into()
            } else {
                f.mime_type
            },
            etag,
            metadata: f.app_properties,
            created_at: f.created_time.or(f.modified_time),
            updated_at: f.modified_time.or(f.created_time),
            provider: self.cfg.name.clone(),
            status: LifecycleState::Committed,
            ..Object::default()
        }
    }

    async fn upload_bytes(
        &self,
        key: &ValidatedKey,
        obj: &Object,
        data: Vec<u8>,
        opts: &PutOptions,
    ) -> Result<Object> {
        let _lock = self.key_locks.lock(key.as_str().to_owned()).await;
        let ct = if !opts.content_type.is_empty() {
            opts.content_type.clone()
        } else if !obj.content_type.is_empty() {
            obj.content_type.clone()
        } else {
            "application/octet-stream".into()
        };
        let mut props = if opts.metadata.is_empty() {
            obj.metadata.clone()
        } else {
            opts.metadata.clone()
        };
        props.insert("blobkit_key".into(), key.as_str().to_owned());
        if !obj.id.is_empty() {
            props.insert("blobkit_id".into(), obj.id.clone());
        }

        let existing = self.lookup_file_by_key(key.as_str()).await?;
        let auth = self.bearer_header().await?;
        let base_name = key_basename(key.as_str());

        let boundary = format!("blobkit_{}", uuid::Uuid::new_v4().simple());
        // Match Google Drive v3 & Go `provider/gdrive/multipart.go:365-372`:
        // include `parents` ONLY on POST (create), NEVER on PATCH (update).
        let (method, url, meta_json) = match existing {
            Some(f) => (
                reqwest::Method::PATCH,
                format!(
                    "{}/files/{}?uploadType=multipart&fields={DRIVE_FILE_FIELDS}&supportsAllDrives={}",
                    self.cfg.upload_api_base_url, f.id, self.cfg.supports_all_drives
                ),
                serde_json::to_string(&DrivePatchMeta {
                    name: base_name,
                    mime_type: &ct,
                    app_properties: &props,
                })
                .map_err(|e| {
                    self.err("put", key.as_str(), Error::new(Kind::Other, e.to_string()))
                })?,
            ),
            None => (
                reqwest::Method::POST,
                format!(
                    "{}/files?uploadType=multipart&fields={DRIVE_FILE_FIELDS}&supportsAllDrives={}",
                    self.cfg.upload_api_base_url, self.cfg.supports_all_drives
                ),
                serde_json::to_string(&DriveCreateMeta {
                    name: base_name,
                    parents: [&self.cfg.folder_id],
                    mime_type: &ct,
                    app_properties: &props,
                })
                .map_err(|e| {
                    self.err("put", key.as_str(), Error::new(Kind::Other, e.to_string()))
                })?,
            ),
        };

        let mut body_buf = Vec::with_capacity(meta_json.len().saturating_add(data.len()).saturating_add(256));
        body_buf.extend_from_slice(format!("--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n").as_bytes());
        body_buf.extend_from_slice(meta_json.as_bytes());
        body_buf.extend_from_slice(format!("\r\n--{boundary}\r\nContent-Type: {ct}\r\n\r\n").as_bytes());
        body_buf.extend_from_slice(&data);
        body_buf.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        let resp = self
            .http
            .request(method, &url)
            .header("authorization", auth)
            .header("content-type", format!("multipart/related; boundary={boundary}"))
            .body(body_buf)
            .send()
            .await
            .map_err(|e| self.err("put", key.as_str(), Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(self.err("put", key.as_str(), Self::map_status(st, &text)));
        }
        let file: DriveFile = resp
            .json()
            .await
            .map_err(|e| self.err("put", key.as_str(), Error::new(Kind::Other, e.to_string())))?;
        self.cache_set(key.as_str(), &file.id);

        let mut stored = self.drive_file_to_object(key.as_str(), file);
        stored.size = i64::try_from(data.len()).unwrap_or(i64::MAX);
        stored.checksum_sha256 = hex::encode(Sha256::digest(&data));
        if stored.etag.is_empty() {
            stored.etag = format!("\"{}\"", hex::encode(Md5::digest(&data)));
        }
        Ok(stored)
    }
}

#[async_trait]
impl Driver for GDriveDriver {
    fn name(&self) -> &str {
        &self.cfg.name
    }

    fn capabilities(&self) -> Capability {
        Capability::DIRECT_PUT
            | Capability::MULTIPART_PUT
            | Capability::MULTIPART_SESSION
            | Capability::BYTE_RANGE_GET
            | Capability::COPY
            | Capability::BATCH_DELETE
    }

    async fn put(&self, obj: &Object, body: Body, opts: &PutOptions) -> Result<Object> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        let expected = ExpectedSize::from_put_options(opts)?;
        let mut sr = SizeReader::with_expected(body, expected);
        let chunk_size = self.cfg.chunk_size.max(MIN_CHUNK_SIZE);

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
        // Stream via Google Drive v3 Resumable Upload protocol (O(chunk_size) peak RAM).
        self.upload_resumable(&vkey, obj, opts, chunk1, chunk2, &mut sr)
            .await
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let vkey = ValidatedKey::parse(key)?;
        let file = self.resolve_file(vkey.as_str()).await?;
        let mut obj = self.drive_file_to_object(vkey.as_str(), file.clone());
        check_preconditions(&obj.etag, obj.updated_at, opts)
            .map_err(|k| self.err("get", vkey.as_str(), k))?;

        let url = format!(
            "{}/files/{}?alt=media&supportsAllDrives={}",
            self.cfg.drive_api_base_url, file.id, self.cfg.supports_all_drives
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
        let file = self.resolve_file(vkey.as_str()).await?;
        Ok(self.drive_file_to_object(vkey.as_str(), file))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        let file = match self.resolve_file(vkey.as_str()).await {
            Ok(f) => f,
            Err(e) if e.is(Kind::ObjectNotFound) => return Ok(()),
            Err(e) => return Err(e),
        };
        let url = format!(
            "{}/files/{}?supportsAllDrives={}",
            self.cfg.drive_api_base_url, file.id, self.cfg.supports_all_drives
        );
        let auth = self.bearer_header().await?;
        let resp = self
            .http
            .delete(&url)
            .header("authorization", auth)
            .send()
            .await
            .map_err(|e| self.err("delete", vkey.as_str(), Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        self.cache_evict(vkey.as_str());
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
        let src_file = self.resolve_file(vsrc.as_str()).await?;
        if vsrc.as_str() == vdst.as_str() {
            return Ok(());
        }
        let _lock = self.key_locks.lock(vdst.as_str().to_owned()).await;
        // Record existing destination BEFORE copying, but delete it ONLY AFTER `/copy` succeeds
        // so failed copies never destroy existing data (matching Go `driver.go:670,718-720`).
        let old_dst = self.lookup_file_by_key(vdst.as_str()).await?;
        let url = format!(
            "{}/files/{}/copy?fields={DRIVE_FILE_FIELDS}&supportsAllDrives={}",
            self.cfg.drive_api_base_url, src_file.id, self.cfg.supports_all_drives
        );
        let mut props = src_file.app_properties;
        props.insert("blobkit_key".into(), vdst.as_str().to_owned());
        let payload = serde_json::json!({
            "name": key_basename(vdst.as_str()),
            "parents": [self.cfg.folder_id],
            "appProperties": props,
        });
        let auth = self.bearer_header().await?;
        let resp = self
            .http
            .post(&url)
            .header("authorization", auth)
            .json(&payload)
            .send()
            .await
            .map_err(|e| self.err("copy", vdst.as_str(), Error::new(Kind::ProviderUnavailable, e.to_string())))?;
        if !resp.status().is_success() {
            let st = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(self.err("copy", vdst.as_str(), Self::map_status(st, &text)));
        }
        if let Ok(created) = resp.json::<DriveFile>().await {
            self.cache_set(vdst.as_str(), &created.id);
        }
        if let Some(old) = old_dst {
            let del_url = format!(
                "{}/files/{}?supportsAllDrives={}",
                self.cfg.drive_api_base_url, old.id, self.cfg.supports_all_drives
            );
            if let Ok(a) = self.bearer_header().await {
                let _ = self.http.delete(&del_url).header("authorization", a).send().await;
            }
        }
        Ok(())
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        let q = format!("'{}' in parents and trashed = false", self.cfg.folder_id);
        let q_enc = utf8_percent_encode(&q, NON_ALPHANUMERIC).to_string();
        let mut all_files = Vec::new();
        let mut page_token: Option<String> = None;

        loop {
            let mut url = format!(
                "{}/files?q={q_enc}&fields=nextPageToken,files(id,name,mimeType,size,md5Checksum,modifiedTime,createdTime,appProperties)&pageSize=1000&supportsAllDrives={}&includeItemsFromAllDrives={}",
                self.cfg.drive_api_base_url,
                self.cfg.supports_all_drives,
                self.cfg.supports_all_drives,
            );
            if let Some(tok) = &page_token {
                url.push_str("&pageToken=");
                url.push_str(&utf8_percent_encode(tok, NON_ALPHANUMERIC).to_string());
            }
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
            let page: DriveFileList = resp
                .json()
                .await
                .map_err(|e| self.err("list", &opts.prefix, Error::new(Kind::Other, e.to_string())))?;
            all_files.extend(page.files);
            match page.next_page_token {
                Some(t) if !t.is_empty() => page_token = Some(t),
                _ => break,
            }
        }

        let mut objects = Vec::new();
        let mut prefixes = BTreeSet::new();
        for f in all_files {
            // Read logical key from `appProperties.blobkit_key`, falling back to `name`
            // (matching Go `provider/gdrive/driver.go:787-790`).
            let key = f
                .app_properties
                .get("blobkit_key")
                .filter(|k| !k.is_empty())
                .cloned()
                .unwrap_or_else(|| f.name.clone());
            let Some(sub) = key.strip_prefix(&opts.prefix) else {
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
            self.cache_set(&key, &f.id);
            objects.push(self.drive_file_to_object(&key, f));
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
        Ok(format!(
            "gdrive://{}/{}",
            self.cfg.folder_id,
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
        let (merged, session_obj) = {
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
        self.key_cache.write().clear();
        self.sessions.write().clear();
        Ok(())
    }

    fn permanent_deleter(&self) -> Option<&dyn PermanentDeleter> {
        Some(self)
    }
}

#[async_trait]
impl PermanentDeleter for GDriveDriver {
    async fn permanent_delete(&self, key: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        let _lock = self.key_locks.lock(vkey.as_str().to_owned()).await;
        // Match Go `provider/gdrive/driver.go:406-480`: purge ALL duplicates and trashed copies.
        let files = self.lookup_all_files_by_key(vkey.as_str(), true).await?;
        self.cache_evict(vkey.as_str());
        for f in files {
            let url = format!(
                "{}/files/{}?supportsAllDrives={}",
                self.cfg.drive_api_base_url, f.id, self.cfg.supports_all_drives
            );
            let auth = self.bearer_header().await?;
            let resp = self
                .http
                .delete(&url)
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

impl GDriveDriver {
    async fn abort_resumable_session(&self, session_uri: &str) {
        if let Ok(auth) = self.bearer_header().await {
            let _ = self
                .http
                .delete(session_uri)
                .header("authorization", auth)
                .send()
                .await;
        }
    }

    async fn upload_resumable(
        &self,
        vkey: &ValidatedKey,
        obj: &Object,
        opts: &PutOptions,
        chunk1: Vec<u8>,
        chunk2: Vec<u8>,
        sr: &mut SizeReader<Body>,
    ) -> Result<Object> {
        let _lock = self.key_locks.lock(vkey.as_str().to_owned()).await;
        let chunk_size = self.cfg.chunk_size.max(MIN_CHUNK_SIZE);
        let ct = if !opts.content_type.is_empty() {
            opts.content_type.clone()
        } else if !obj.content_type.is_empty() {
            obj.content_type.clone()
        } else {
            "application/octet-stream".into()
        };
        let existing = self.lookup_file_by_key(vkey.as_str()).await?;
        let mut props = obj.metadata.clone();
        props.extend(opts.metadata.clone());
        props.insert("blobkit_key".into(), vkey.as_str().to_owned());
        if !obj.id.is_empty() {
            props.insert("blobkit_id".into(), obj.id.clone());
        }
        let base_name = key_basename(vkey.as_str());
        let auth = self.bearer_header().await?;
        // Atomic in-place PATCH when overwriting (never delete before upload succeeds!).
        let init_resp = if let Some(f) = existing {
            let patch_url = format!(
                "{}/files/{}?uploadType=resumable&fields={DRIVE_FILE_FIELDS}&supportsAllDrives={}",
                self.cfg.upload_api_base_url, f.id, self.cfg.supports_all_drives
            );
            let meta = DrivePatchMeta {
                name: base_name,
                mime_type: ct.as_str(),
                app_properties: &props,
            };
            self.http
                .patch(&patch_url)
                .header("authorization", auth)
                .header("x-upload-content-type", ct.as_str())
                .json(&meta)
                .send()
                .await
                .map_err(|e| {
                    self.err(
                        "put",
                        vkey.as_str(),
                        Error::new(Kind::ProviderUnavailable, e.to_string()),
                    )
                })?
        } else {
            let init_url = format!(
                "{}/files?uploadType=resumable&fields={DRIVE_FILE_FIELDS}&supportsAllDrives={}",
                self.cfg.upload_api_base_url, self.cfg.supports_all_drives
            );
            let meta = DriveCreateMeta {
                name: base_name,
                parents: [&self.cfg.folder_id],
                mime_type: ct.as_str(),
                app_properties: &props,
            };
            self.http
                .post(&init_url)
                .header("authorization", auth)
                .header("x-upload-content-type", ct.as_str())
                .json(&meta)
                .send()
                .await
                .map_err(|e| {
                    self.err(
                        "put",
                        vkey.as_str(),
                        Error::new(Kind::ProviderUnavailable, e.to_string()),
                    )
                })?
        };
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
            .ok_or_else(|| self.err("put", vkey.as_str(), Error::new(Kind::Other, "gdrive resumable missing Location header")))?;

        let mut sha = Sha256::new();
        let mut offset = 0u64;
        let mut current = chunk1;
        let mut next = chunk2;
        let mut final_file: Option<DriveFile> = None;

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
            // Refresh bearer token per chunk so >1h uploads never fail with 401.
            let chunk_auth = match self.bearer_header().await {
                Ok(a) => a,
                Err(e) => {
                    self.abort_resumable_session(&session_uri).await;
                    return Err(e);
                }
            };
            let resp = match self
                .http
                .put(&session_uri)
                .header("authorization", chunk_auth)
                .header("content-range", range_hdr)
                .body(current)
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    self.abort_resumable_session(&session_uri).await;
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
                        self.abort_resumable_session(&session_uri).await;
                        return Err(self.err("put", vkey.as_str(), e));
                    }
                };
                continue;
            }
            if !status.is_success() {
                let text = resp.text().await.unwrap_or_default();
                self.abort_resumable_session(&session_uri).await;
                return Err(self.err("put", vkey.as_str(), Self::map_status(status, &text)));
            }
            if let Ok(df) = resp.json::<DriveFile>().await {
                self.cache_set(vkey.as_str(), &df.id);
                final_file = Some(df);
            }
            if is_last {
                break;
            }
            current = next;
            next = match read_next_chunk(sr, chunk_size).await {
                Ok(v) => v,
                Err(e) => {
                    self.abort_resumable_session(&session_uri).await;
                    return Err(self.err("put", vkey.as_str(), e));
                }
            };
        }

        let mut stored = match final_file {
            Some(df) => self.drive_file_to_object(vkey.as_str(), df),
            None => {
                let mut o = obj.clone();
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
