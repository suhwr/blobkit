//! Hardened local filesystem driver (`provider/fs` at Go `c54381c`).
//!
//! Upgrades over Go:
//! - Kernel-enforced TOCTOU-resistant symlink confinement via [`confinement::ConfinedRoot`]:
//!   every `put`, `get`, `head`, `delete`, `copy`, and `complete_multipart` runs anchored to
//!   directory descriptors (`openat(O_NOFOLLOW | O_DIRECTORY)`, `renameat`, `unlinkat`,
//!   `f.sync_all()`, and parent-directory `fsync`).
//! - RAII [`confinement::ConfinedTempGuard`] guarantees cancelled/dropped futures leave zero
//!   `.tmp_*` leftovers.
//! - Uses [`ValidatedKey`] and [`PartNumber`] at every boundary; zero panics or direct indexing.
//! - Maintains 100% Go-compatible on-disk layout and `.meta.json` sidecars.

pub mod confinement;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use blobkit_core::driver::{BatchDeleteOutcome, Driver};
use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::key::ValidatedKey;
use blobkit_core::object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions,
};
use blobkit_core::preconditions::check_preconditions;
use blobkit_core::size_reader::{SizeReader, expected_size};
use blobkit_core::types::{ExpectedSize, PartNumber};
use chrono::{DateTime, Utc};
use md5::Md5;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{Mutex, RwLock};

use crate::confinement::{ConfinedParent, ConfinedRoot, clean_lexical};

/// Go `fs.Config`.
#[derive(Debug, Clone, Default)]
pub struct Config {
    pub name: String,
    pub root_dir: PathBuf,
    pub public_base_url: String,
    /// Default 0o755.
    pub dir_mode: u32,
    /// Default 0o644.
    pub file_mode: u32,
    pub enable_sidecar_meta: bool,
    /// Default `.staging`.
    pub staging_dir: String,
}

impl Config {
    /// Validates defaults, resolves absolute root path, and creates the root directory.
    pub fn validate(mut self) -> Result<Self> {
        if self.name.is_empty() {
            self.name = "fs".into();
        }
        if self.root_dir.as_os_str().is_empty() || self.root_dir.to_string_lossy().trim().is_empty()
        {
            return Err(Error::new(Kind::Other, "blobkit/fs: RootDir is required"));
        }
        let abs = std::path::absolute(&self.root_dir).map_err(|e| {
            Error::new(
                Kind::Other,
                format!("blobkit/fs: failed to resolve absolute RootDir: {e}"),
            )
        })?;
        self.root_dir = clean_lexical(&abs);
        if self.dir_mode == 0 {
            self.dir_mode = 0o755;
        }
        if self.file_mode == 0 {
            self.file_mode = 0o644;
        }
        if self.staging_dir.is_empty() {
            self.staging_dir = ".staging".into();
        }
        std::fs::create_dir_all(&self.root_dir).map_err(|e| {
            Error::new(
                Kind::Other,
                format!(
                    "blobkit/fs: failed to create RootDir {:?}: {e}",
                    self.root_dir
                ),
            )
        })?;
        self.public_base_url = self.public_base_url.trim_end_matches('/').to_owned();
        Ok(self)
    }
}

/// Go `fsMetadata` (sidecar JSON).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct FsMeta {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    id: String,
    key: String,
    content_type: String,
    etag: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    checksum_sha256: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    metadata: BTreeMap<String, String>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

/// Go's built-in `mime` table (with its charsets), then `mime_guess`, then `application/octet-stream`.
#[must_use]
pub fn content_type_for(key: &str) -> String {
    let ext = Path::new(key)
        .extension()
        .map(|e| e.to_string_lossy().to_lowercase())
        .unwrap_or_default();
    let builtin = match ext.as_str() {
        "avif" => "image/avif",
        "css" => "text/css; charset=utf-8",
        "gif" => "image/gif",
        "htm" | "html" => "text/html; charset=utf-8",
        "jpeg" | "jpg" => "image/jpeg",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "json" => "application/json",
        "pdf" => "application/pdf",
        "png" => "image/png",
        "svg" => "image/svg+xml",
        "wasm" => "application/wasm",
        "webp" => "image/webp",
        "xml" => "text/xml; charset=utf-8",
        _ => "",
    };
    if !builtin.is_empty() {
        return builtin.into();
    }
    if ext.is_empty() {
        return "application/octet-stream".into();
    }
    mime_guess::from_ext(&ext)
        .first()
        .map(|m| m.to_string())
        .unwrap_or_else(|| "application/octet-stream".into())
}

/// RAII drop guard for staging part temp files.
struct StagingGuard(Option<PathBuf>);

impl StagingGuard {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for StagingGuard {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = std::fs::remove_file(p);
        }
    }
}

async fn mkdir_all(dir: &Path, mode: u32) -> std::io::Result<()> {
    let mut b = tokio::fs::DirBuilder::new();
    b.recursive(true);
    #[cfg(unix)]
    b.mode(mode);
    #[cfg(not(unix))]
    let _ = mode;
    b.create(dir).await
}

struct Session {
    key: ValidatedKey,
    staging: PathBuf,
    lock: Arc<Mutex<()>>,
}

/// Hardened POSIX filesystem [`Driver`].
pub struct FsDriver {
    cfg: Config,
    confined: ConfinedRoot,
    sessions: RwLock<HashMap<String, Session>>,
}

impl std::fmt::Debug for FsDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FsDriver")
            .field("name", &self.cfg.name)
            .field("root", &self.cfg.root_dir)
            .finish_non_exhaustive()
    }
}

impl FsDriver {
    pub fn new(cfg: Config) -> Result<Self> {
        let cfg = cfg.validate()?;
        let confined = ConfinedRoot::open(cfg.root_dir.clone(), cfg.staging_dir.clone())?;
        Ok(Self {
            cfg,
            confined,
            sessions: RwLock::new(HashMap::new()),
        })
    }

    #[must_use]
    pub fn root(&self) -> &Path {
        &self.cfg.root_dir
    }

    fn err(&self, op: &str, key: &str, e: impl Into<Error>) -> Error {
        Error::wrap(op, key, &self.cfg.name, e)
    }

    /// Resolves a key to a confined path inside the root directory.
    pub fn resolve_path(&self, key: &str) -> Result<PathBuf> {
        let vkey = ValidatedKey::parse(key)?;
        self.confined.resolve_path(&vkey)
    }

    /// Atomically writes the `.meta.json` sidecar inside `parent` using `openat(O_NOFOLLOW)` +
    /// `sync_all()` + `renameat` + parent dir `fsync`.
    async fn write_meta_confined(&self, parent: &ConfinedParent, meta: &FsMeta) -> Result<()> {
        let data = serde_json::to_vec_pretty(meta)
            .map_err(|e| Error::new(Kind::Other, format!("serialize sidecar: {e}")))?;
        let (tmp_name, std_file, mut guard) =
            parent.create_temp_file(".tmp_meta_", self.cfg.file_mode)?;
        let mut f = tokio::fs::File::from_std(std_file);
        f.write_all(&data).await?;
        f.sync_all().await?;
        drop(f);
        parent.atomic_rename_and_sync(&tmp_name, &parent.sidecar_name())?;
        guard.disarm();
        Ok(())
    }

    fn read_meta_confined(parent: &ConfinedParent) -> Option<FsMeta> {
        let bytes = parent.read_sidecar_bytes()?;
        serde_json::from_slice(&bytes).ok()
    }

    /// Streams `body` into a temp file inside `parent`, syncs it to disk (`sync_all`), and
    /// atomically swaps it into place via `renameat` + parent dir `fsync`.
    /// Returns `(size, md5_hex, sha256_hex)`.
    async fn atomic_write_confined(
        &self,
        parent: &ConfinedParent,
        prefix: &str,
        body: &mut (dyn tokio::io::AsyncRead + Send + Unpin),
    ) -> Result<(u64, String, String)> {
        let (tmp_name, std_file, mut guard) =
            parent.create_temp_file(prefix, self.cfg.file_mode)?;
        let mut f = tokio::fs::File::from_std(std_file);
        let (mut md5, mut sha) = (Md5::new(), Sha256::new());
        let mut buf = vec![0u8; 64 * 1024];
        let mut n_total = 0u64;
        loop {
            let n = body.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            if let Some(chunk) = buf.get(..n) {
                md5.update(chunk);
                sha.update(chunk);
                f.write_all(chunk).await?;
            }
            n_total = n_total.saturating_add(n as u64);
        }
        f.flush().await?;
        f.sync_all().await?;
        drop(f);
        parent.atomic_rename_and_sync(&tmp_name, parent.file_name())?;
        guard.disarm();
        Ok((
            n_total,
            hex::encode(md5.finalize()),
            hex::encode(sha.finalize()),
        ))
    }

    fn head_from_metadata(
        &self,
        key: &str,
        fi: &std::fs::Metadata,
        meta: Option<FsMeta>,
    ) -> Result<Object> {
        if fi.is_dir() {
            return Err(self.err("head", key, Kind::ObjectNotFound));
        }
        let mtime: DateTime<Utc> = fi.modified().map(DateTime::<Utc>::from).unwrap_or_default();
        let meta = meta.unwrap_or_default();
        let content_type = if meta.content_type.is_empty() {
            content_type_for(key)
        } else {
            meta.content_type
        };
        let etag = if meta.etag.is_empty() {
            format!(
                "\"{:x}-{:x}\"",
                mtime.timestamp_nanos_opt().unwrap_or(0),
                fi.len()
            )
        } else {
            meta.etag
        };
        let created = if meta.created_at.timestamp() <= 0 {
            mtime
        } else {
            meta.created_at
        };
        Ok(Object {
            id: meta.id,
            key: key.to_owned(),
            bucket: self.cfg.root_dir.to_string_lossy().into_owned(),
            size: i64::try_from(fi.len()).unwrap_or(i64::MAX),
            content_type,
            etag,
            checksum_sha256: meta.checksum_sha256,
            metadata: meta.metadata,
            created_at: Some(created),
            updated_at: Some(mtime),
            provider: self.cfg.name.clone(),
            status: LifecycleState::Committed,
            ..Object::default()
        })
    }

    fn head_confined(&self, vkey: &ValidatedKey) -> Result<Object> {
        let (std_file, parent) = self
            .confined
            .open_file_read(vkey)
            .map_err(|e| self.err("head", vkey.as_str(), e))?;
        let fi = std_file
            .metadata()
            .map_err(|e| self.err("head", vkey.as_str(), e))?;
        let meta = if self.cfg.enable_sidecar_meta {
            Self::read_meta_confined(&parent)
        } else {
            None
        };
        self.head_from_metadata(vkey.as_str(), &fi, meta)
    }
}

fn validate_upload_id(upload_id: &str) -> Result<()> {
    if upload_id.is_empty() {
        return Err(Kind::SessionNotFound.into());
    }
    if upload_id == "."
        || upload_id == ".."
        || upload_id.contains('/')
        || upload_id.contains('\\')
        || upload_id.contains('\0')
        || upload_id.bytes().any(|b| b < 0x20 || b == 0x7F)
    {
        return Err(Kind::SecurityViolation.into());
    }
    Ok(())
}

/// Go fs range handling (including Go quirk: `bytes=<size>-<n>` returns empty body).
fn fs_range(spec: &str, total: i64) -> std::result::Result<Option<(i64, i64)>, Kind> {
    let Some(s) = spec.strip_prefix("bytes=") else {
        return Ok(None);
    };
    let parts: Vec<&str> = s.split('-').collect();
    let [a, b] = parts.as_slice() else {
        return Ok(None);
    };
    let (start, mut end) = if a.is_empty() && !b.is_empty() {
        let n: i64 = b.parse().map_err(|_| Kind::PreconditionFailed)?;
        if n <= 0 {
            return Err(Kind::PreconditionFailed);
        }
        (
            if n >= total { 0 } else { total.saturating_sub(n) },
            total.saturating_sub(1),
        )
    } else if !a.is_empty() {
        let start: i64 = a.parse().map_err(|_| Kind::PreconditionFailed)?;
        let end: i64 = if b.is_empty() {
            total.saturating_sub(1)
        } else {
            b.parse().map_err(|_| Kind::PreconditionFailed)?
        };
        if start < 0 || start > total || end < start {
            return Err(Kind::PreconditionFailed);
        }
        (start, end)
    } else {
        return Err(Kind::PreconditionFailed);
    };
    if end >= total {
        end = total.saturating_sub(1);
    }
    Ok(Some((start, end.saturating_sub(start).saturating_add(1).max(0))))
}

#[async_trait]
impl Driver for FsDriver {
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
        let parent = self.confined.ensure_parent_dir(&vkey, self.cfg.dir_mode)?;
        let expected = ExpectedSize::from_put_options(opts)?;
        let mut sr = SizeReader::with_expected(body, expected);
        let (size, md5, sha) = self
            .atomic_write_confined(&parent, ".tmp_put_", &mut sr)
            .await
            .map_err(|e| self.err("put", vkey.as_str(), e))?;
        let now = Utc::now();
        let mut stored = obj.clone();
        stored.bucket = self.cfg.root_dir.to_string_lossy().into_owned();
        stored.size = i64::try_from(size).unwrap_or(i64::MAX);
        if stored.content_type.is_empty() {
            stored.content_type = content_type_for(vkey.as_str());
        }
        stored.etag = format!("\"{md5}\"");
        stored.checksum_sha256 = sha;
        stored.updated_at = Some(now);
        stored.created_at.get_or_insert(now);
        stored.provider.clone_from(&self.cfg.name);
        stored.status = LifecycleState::Committed;
        stored.metadata = if opts.metadata.is_empty() {
            obj.metadata.clone()
        } else {
            opts.metadata.clone()
        };
        if self.cfg.enable_sidecar_meta {
            let meta = FsMeta {
                id: stored.id.clone(),
                key: stored.key.clone(),
                content_type: stored.content_type.clone(),
                etag: stored.etag.clone(),
                checksum_sha256: stored.checksum_sha256.clone(),
                metadata: stored.metadata.clone(),
                created_at: stored.created_at.unwrap_or(now),
                updated_at: now,
            };
            if let Err(e) = self.write_meta_confined(&parent, &meta).await {
                let _ = parent.unlink_ignore_missing(parent.file_name());
                return Err(self.err("put", &stored.key, e));
            }
        }
        Ok(stored)
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let vkey = ValidatedKey::parse(key)?;
        // TOCTOU-resistant open via confined root descriptor (O_NOFOLLOW on Unix).
        let (std_file, parent) = self.confined.open_file_read(&vkey)?;
        let mut f = tokio::fs::File::from_std(std_file);
        let fi = f
            .metadata()
            .await
            .map_err(|_| self.err("get", vkey.as_str(), Kind::ObjectNotFound))?;
        if fi.is_dir() {
            return Err(self.err("get", vkey.as_str(), Kind::ObjectNotFound));
        }
        let meta = if self.cfg.enable_sidecar_meta {
            Self::read_meta_confined(&parent)
        } else {
            None
        };
        let mut obj = self.head_from_metadata(vkey.as_str(), &fi, meta)?;
        check_preconditions(&obj.etag, obj.updated_at, opts)
            .map_err(|k| self.err("get", vkey.as_str(), k))?;
        let total = i64::try_from(fi.len()).unwrap_or(i64::MAX);
        if !opts.range.is_empty()
            && let Some((start, len)) =
                fs_range(&opts.range, total).map_err(|k| self.err("get", vkey.as_str(), k))?
        {
            f.seek(std::io::SeekFrom::Start(u64::try_from(start).unwrap_or(0)))
                .await
                .map_err(|e| self.err("get", vkey.as_str(), e))?;
            obj.size = len;
            return Ok(ObjectReader {
                object: obj,
                body: Box::pin(f.take(u64::try_from(len).unwrap_or(0))),
            });
        }
        Ok(ObjectReader {
            object: obj,
            body: Box::pin(f),
        })
    }

    async fn head(&self, key: &str) -> Result<Object> {
        let vkey = ValidatedKey::parse(key)?;
        self.head_confined(&vkey)
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        self.confined
            .unlink_key_and_sidecar(&vkey)
            .map_err(|e| self.err("delete", vkey.as_str(), e))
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
            Some(self.err(
                "delete_batch",
                "",
                Error::new(
                    Kind::Other,
                    format!("batch delete errors: {}", errs.join("; ")),
                ),
            ))
        };
        BatchDeleteOutcome::partial(deleted, error)
    }

    async fn copy(&self, src: &str, dst: &str) -> Result<()> {
        let vsrc = ValidatedKey::parse(src)?;
        let vdst = ValidatedKey::parse(dst)?;
        if vsrc == vdst {
            return self.head(vsrc.as_str()).await.map(|_| ());
        }
        let (std_sf, src_parent) = self.confined.open_file_read(&vsrc)?;
        let dst_parent = self.confined.ensure_parent_dir(&vdst, self.cfg.dir_mode)?;
        let mut sf = tokio::fs::File::from_std(std_sf);
        self.atomic_write_confined(&dst_parent, ".tmp_copy_", &mut sf)
            .await
            .map_err(|e| self.err("copy", vdst.as_str(), e))?;
        if self.cfg.enable_sidecar_meta
            && let Some(mut meta) = Self::read_meta_confined(&src_parent)
        {
            meta.key = vdst.as_str().to_owned();
            meta.updated_at = Utc::now();
            if let Err(e) = self.write_meta_confined(&dst_parent, &meta).await {
                let _ = dst_parent.unlink_ignore_missing(dst_parent.file_name());
                return Err(self.err("copy", vdst.as_str(), e));
            }
        }
        Ok(())
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        let root = self.cfg.root_dir.clone();
        let staging = self.cfg.staging_dir.clone();
        let mut keys = Vec::new();
        let mut prefixes = BTreeSet::new();
        let mut stack = vec![root.clone()];
        while let Some(dir) = stack.pop() {
            let Ok(mut rd) = tokio::fs::read_dir(&dir).await else {
                continue;
            };
            while let Ok(Some(e)) = rd.next_entry().await {
                let path = e.path();
                let Ok(rel) = path.strip_prefix(&root) else {
                    continue;
                };
                let rel_slash = rel.to_string_lossy().replace('\\', "/");
                let name = e.file_name().to_string_lossy().into_owned();
                let Ok(ft) = e.file_type().await else {
                    continue;
                };
                if ft.is_symlink() {
                    continue;
                }
                if rel_slash == staging
                    || rel_slash.starts_with(&format!("{staging}/"))
                    || rel_slash.ends_with(".meta.json")
                    || name.starts_with(".tmp_")
                {
                    continue;
                }
                if ft.is_dir() {
                    stack.push(path);
                    continue;
                }
                let Some(sub) = rel_slash.strip_prefix(&opts.prefix) else {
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
                keys.push(rel_slash);
            }
        }
        keys.sort();
        let mut objects = Vec::with_capacity(keys.len());
        for key in &keys {
            if let Ok(vk) = ValidatedKey::parse(key)
                && let Ok(o) = self.head_confined(&vk)
            {
                objects.push(o);
            }
        }
        let start = if opts.cursor.is_empty() {
            0
        } else {
            objects.partition_point(|o| o.key.as_str() <= opts.cursor.as_str())
        };
        let mut objects = objects.split_off(start);
        let limit = if opts.limit == 0 { 1000 } else { opts.limit };
        let mut res = ListResult {
            common_prefixes: prefixes.into_iter().collect(),
            ..ListResult::default()
        };
        if objects.len() > limit {
            res.is_truncated = true;
            if let Some(last) = limit.checked_sub(1).and_then(|i| objects.get(i)) {
                res.next_cursor.clone_from(&last.key);
            }
            objects.truncate(limit);
        }
        res.objects = objects;
        Ok(res)
    }

    async fn presign_get(&self, key: &str, _opts: &PresignOptions) -> Result<PresignedUrl> {
        let vkey = ValidatedKey::parse(key)?;
        Err(self.err("presign_get", vkey.as_str(), Kind::UnsupportedOperation))
    }

    async fn presign_put(&self, key: &str, _opts: &PresignOptions) -> Result<PresignedUrl> {
        let vkey = ValidatedKey::parse(key)?;
        Err(self.err("presign_put", vkey.as_str(), Kind::UnsupportedOperation))
    }

    fn resolve_url(&self, key: &str) -> Result<String> {
        let vkey = ValidatedKey::parse(key)?;
        let target = self.confined.resolve_path(&vkey)?;
        if !self.cfg.public_base_url.is_empty() {
            return Ok(format!(
                "{}/{}",
                self.cfg.public_base_url,
                vkey.escape_url_path()
            ));
        }
        let p = target.to_string_lossy().replace('\\', "/");
        Ok(format!(
            "file://{}",
            percent_encoding::utf8_percent_encode(&p, FILE_PATH)
        ))
    }

    async fn create_multipart(&self, obj: &Object, _opts: &PutOptions) -> Result<String> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        self.confined.resolve_path(&vkey)?;
        let id = uuid::Uuid::new_v4().to_string();
        let staging = self.cfg.root_dir.join(&self.cfg.staging_dir).join(&id);
        mkdir_all(&staging, self.cfg.dir_mode)
            .await
            .map_err(|e| self.err("create_multipart", vkey.as_str(), e))?;
        let _ = tokio::fs::write(staging.join(".session.json"), b"{}").await;
        self.sessions.write().await.insert(
            id.clone(),
            Session {
                key: vkey,
                staging,
                lock: Arc::new(Mutex::new(())),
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
        let pnum = PartNumber::from_i32(part_number).map_err(|_| {
            self.err(
                "upload_part",
                vkey.as_str(),
                Error::new(Kind::Other, "part number must be >= 1"),
            )
        })?;
        let exact = u64::try_from(size)
            .map_err(|_| self.err("upload_part", vkey.as_str(), Kind::SizeMismatch))?;
        let (staging, lock) = match self.sessions.read().await.get(upload_id) {
            Some(s) if s.key == vkey => (s.staging.clone(), Arc::clone(&s.lock)),
            _ => return Err(self.err("upload_part", vkey.as_str(), Kind::SessionNotFound)),
        };
        let _g = lock.lock().await;
        let part = staging.join(format!("part_{:05}", pnum.get()));
        let mut guard = StagingGuard(Some(part.clone()));
        let mut f = tokio::fs::File::create(&part)
            .await
            .map_err(|e| self.err("upload_part", vkey.as_str(), e))?;
        let mut r = SizeReader::new(body, Some(exact));
        let mut md5 = Md5::new();
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = r
                .read(&mut buf)
                .await
                .map_err(|e| self.err("upload_part", vkey.as_str(), e))?;
            if n == 0 {
                break;
            }
            if let Some(chunk) = buf.get(..n) {
                md5.update(chunk);
                f.write_all(chunk)
                    .await
                    .map_err(|e| self.err("upload_part", vkey.as_str(), e))?;
            }
        }
        f.flush()
            .await
            .map_err(|e| self.err("upload_part", vkey.as_str(), e))?;
        f.sync_all()
            .await
            .map_err(|e| self.err("upload_part", vkey.as_str(), e))?;
        guard.disarm();
        let etag = format!("\"{}\"", hex::encode(md5.finalize()));
        let mut ep = part.into_os_string();
        ep.push(".etag");
        let _ = tokio::fs::write(PathBuf::from(ep), etag.as_bytes()).await;
        Ok(etag)
    }

    async fn complete_multipart(
        &self,
        obj: &Object,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<Object> {
        let op = "complete_multipart";
        let vkey = ValidatedKey::parse(&obj.key)?;
        if parts.is_empty() {
            return Err(self.err(op, vkey.as_str(), Kind::MultipartInvalidState));
        }
        let mut nums = Vec::with_capacity(parts.len());
        for p in parts {
            let pn = PartNumber::from_i32(p.part_number)
                .map_err(|_| self.err(op, vkey.as_str(), Kind::MultipartInvalidState))?;
            nums.push(pn);
        }
        nums.sort_unstable();
        if nums.windows(2).any(|w| w.first() == w.get(1)) {
            return Err(self.err(op, vkey.as_str(), Kind::MultipartInvalidState));
        }
        let (staging, lock) = match self.sessions.read().await.get(upload_id) {
            Some(s) if s.key == vkey => (s.staging.clone(), Arc::clone(&s.lock)),
            _ => return Err(self.err(op, vkey.as_str(), Kind::SessionNotFound)),
        };
        let _g = lock.lock().await;
        let parent = self.confined.ensure_parent_dir(&vkey, self.cfg.dir_mode)?;
        let mut chain: Box<dyn tokio::io::AsyncRead + Send + Unpin> = Box::new(tokio::io::empty());
        for n in &nums {
            let p = staging.join(format!("part_{:05}", n.get()));
            let f = tokio::fs::File::open(&p).await.map_err(|e| {
                self.err(
                    op,
                    vkey.as_str(),
                    Error::new(Kind::Other, format!("missing part {}: {e}", n.get())),
                )
            })?;
            chain = Box::new(chain.chain(f));
        }
        let (size, md5, sha) = self
            .atomic_write_confined(&parent, ".tmp_complete_", &mut chain)
            .await
            .map_err(|e| self.err(op, vkey.as_str(), e))?;
        let now = Utc::now();
        let mut res = obj.clone();
        res.bucket = self.cfg.root_dir.to_string_lossy().into_owned();
        res.size = i64::try_from(size).unwrap_or(i64::MAX);
        res.etag = format!("\"{md5}\"");
        res.checksum_sha256 = sha;
        res.updated_at = Some(now);
        res.created_at.get_or_insert(now);
        res.provider.clone_from(&self.cfg.name);
        res.status = LifecycleState::Committed;
        if self.cfg.enable_sidecar_meta {
            let meta = FsMeta {
                id: res.id.clone(),
                key: res.key.clone(),
                content_type: res.content_type.clone(),
                etag: res.etag.clone(),
                checksum_sha256: res.checksum_sha256.clone(),
                metadata: res.metadata.clone(),
                created_at: res.created_at.unwrap_or(now),
                updated_at: now,
            };
            if let Err(e) = self.write_meta_confined(&parent, &meta).await {
                let _ = parent.unlink_ignore_missing(parent.file_name());
                return Err(self.err(op, &res.key, e));
            }
        }
        let _ = tokio::fs::remove_dir_all(&staging).await;
        self.sessions.write().await.remove(upload_id);
        Ok(res)
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        validate_upload_id(upload_id).map_err(|e| self.err("abort_multipart", vkey.as_str(), e))?;
        let s = self.sessions.write().await.remove(upload_id);
        let staging = match s {
            Some(s) if s.key == vkey => {
                let _g = s.lock.lock().await;
                s.staging
            }
            Some(other) => {
                // Restore mismatched session and report SessionNotFound for this key.
                self.sessions.write().await.insert(upload_id.to_owned(), other);
                return Err(self.err("abort_multipart", vkey.as_str(), Kind::SessionNotFound));
            }
            None => {
                let candidate = self
                    .cfg
                    .root_dir
                    .join(&self.cfg.staging_dir)
                    .join(upload_id);
                if tokio::fs::metadata(&candidate).await.is_err() {
                    return Err(self.err("abort_multipart", vkey.as_str(), Kind::SessionNotFound));
                }
                candidate
            }
        };
        let _ = tokio::fs::remove_dir_all(staging).await;
        Ok(())
    }

    async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>> {
        let vkey = ValidatedKey::parse(key)?;
        if upload_id.is_empty() {
            return Err(self.err("list_parts", vkey.as_str(), Kind::InvalidId));
        }
        validate_upload_id(upload_id).map_err(|e| self.err("list_parts", vkey.as_str(), e))?;
        let staging = match self.sessions.read().await.get(upload_id) {
            Some(s) if s.key != vkey => {
                return Err(self.err("list_parts", vkey.as_str(), Kind::SessionNotFound));
            }
            Some(s) => s.staging.clone(),
            None => self
                .cfg
                .root_dir
                .join(&self.cfg.staging_dir)
                .join(upload_id),
        };
        let mut rd = match tokio::fs::read_dir(&staging).await {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(self.err("list_parts", vkey.as_str(), Kind::SessionNotFound));
            }
            Err(e) => return Err(self.err("list_parts", vkey.as_str(), e)),
        };
        let mut parts = Vec::new();
        while let Ok(Some(e)) = rd.next_entry().await {
            let name = e.file_name().to_string_lossy().into_owned();
            let Some(num) = name.strip_prefix("part_").filter(|n| !n.ends_with(".etag")) else {
                continue;
            };
            let Ok(n) = num.parse::<i32>() else { continue };
            let Ok(md) = e.metadata().await else { continue };
            let p = e.path();
            let mut ep = p.clone().into_os_string();
            ep.push(".etag");
            let etag = match tokio::fs::read_to_string(PathBuf::from(ep)).await {
                Ok(s) => s,
                Err(_) => match tokio::fs::read(&p).await {
                    Ok(d) => format!("\"{}\"", hex::encode(Md5::digest(&d))),
                    Err(_) => String::new(),
                },
            };
            parts.push(CompletedPart {
                part_number: n,
                etag,
                size: i64::try_from(md.len()).unwrap_or(i64::MAX),
            });
        }
        parts.sort_by_key(|p| p.part_number);
        Ok(parts)
    }

    async fn close(&self) -> Result<()> {
        self.sessions.write().await.clear();
        Ok(())
    }
}

/// `url.URL{Scheme: "file", Path: p}.String()` escaping: path chars stay, others are escaped.
const FILE_PATH: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
    .remove(b'/')
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~')
    .remove(b'$')
    .remove(b'&')
    .remove(b'+')
    .remove(b',')
    .remove(b':')
    .remove(b';')
    .remove(b'=')
    .remove(b'@');

#[doc(hidden)]
pub fn _fs_expected_size(o: &PutOptions) -> Option<u64> {
    expected_size(o)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_and_types_like_go() {
        assert_eq!(fs_range("bytes=5-9", 36), Ok(Some((5, 5))));
        assert_eq!(fs_range("bytes=-3", 10), Ok(Some((7, 3))));
        assert_eq!(fs_range("bytes=-30", 10), Ok(Some((0, 10))));
        assert_eq!(fs_range("bytes=10-12", 10), Ok(Some((10, 0))));
        assert_eq!(fs_range("bytes=10-", 10), Err(Kind::PreconditionFailed));
        assert_eq!(fs_range("bytes=11-", 10), Err(Kind::PreconditionFailed));
        assert_eq!(fs_range("bytes=-0", 10), Err(Kind::PreconditionFailed));
        assert_eq!(fs_range("bytes=1-2-3", 10), Ok(None));
        assert_eq!(fs_range("items=1-2", 10), Ok(None));
        assert_eq!(content_type_for("a/b.html"), "text/html; charset=utf-8");
        assert_eq!(content_type_for("a/b.WEBP"), "image/webp");
        assert_eq!(content_type_for("a/b"), "application/octet-stream");
        assert_eq!(content_type_for("x.mp4"), "video/mp4");
        assert_eq!(validate_upload_id("../escape").unwrap_err().kind, Kind::SecurityViolation);
        assert_eq!(validate_upload_id("a/b").unwrap_err().kind, Kind::SecurityViolation);
        assert_eq!(validate_upload_id("").unwrap_err().kind, Kind::SessionNotFound);
        assert!(validate_upload_id("01934b6e-valid-id").is_ok());
    }
}
