//! Local filesystem driver (`provider/fs`: `config.go`, `path.go`, `metadata.go`, `driver.go`,
//! `multipart.go` at Go `c54381c`).
//!
//! Layout, same as Go so either runtime can read the other's files:
//! - object `<root>/<key>`; optional sidecar `<root>/<key>.meta.json` (Go `fsMetadata` JSON);
//! - writes go to `<dir>/.tmp_put_*` / `.tmp_copy_*` / `.tmp_complete_*` and are renamed;
//! - multipart parts `<root>/<staging>/<upload id>/part_%05d` (+ `.etag`), manifest `.session.json`.
//!
//! Go writes `{}` as the session manifest (its session struct has only unexported fields);
//! Rust writes the same. A temp file of a dropped (cancelled) write is removed by a guard.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use md5::Md5;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{Mutex, RwLock};

use crate::driver::Driver;
use crate::error::{Error, Kind, Result};
use crate::key::{escape_url_path, validate_key};
use crate::object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions,
};
use crate::preconditions::check_preconditions;
use crate::size_reader::{SizeReader, expected_size};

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
    /// Go `Config.Validate`: defaults, absolute clean root, creates the root.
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
        self.root_dir = clean(&abs);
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

/// Lexical `filepath.Clean`.
fn clean(p: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in p.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() && !p.is_absolute() {
                    out.push("..");
                }
            }
            other => out.push(other),
        }
    }
    if out.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        out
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

fn meta_path(p: &Path) -> PathBuf {
    let mut s = p.as_os_str().to_owned();
    s.push(".meta.json");
    PathBuf::from(s)
}

/// Go's built-in `mime` table (with its charsets), then `mime_guess`, then octet-stream.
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

/// Removes a temp file unless disarmed (cancelled or failed writes).
struct TempGuard(Option<PathBuf>);

impl TempGuard {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for TempGuard {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = std::fs::remove_file(p);
        }
    }
}

fn temp_name(dir: &Path, prefix: &str) -> PathBuf {
    dir.join(format!("{prefix}{}", uuid::Uuid::new_v4().simple()))
}

#[cfg(unix)]
async fn chmod(p: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    tokio::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).await
}

#[cfg(not(unix))]
async fn chmod(_p: &Path, _mode: u32) -> std::io::Result<()> {
    Ok(())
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
    key: String,
    staging: PathBuf,
    lock: Arc<Mutex<()>>,
}

/// Go `fs.Driver`.
pub struct FsDriver {
    cfg: Config,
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
        Ok(Self {
            cfg: cfg.validate()?,
            sessions: RwLock::new(HashMap::new()),
        })
    }

    pub fn root(&self) -> &Path {
        &self.cfg.root_dir
    }

    fn err(&self, op: &str, key: &str, e: impl Into<Error>) -> Error {
        Error::wrap(op, key, &self.cfg.name, e)
    }

    /// Go `resolvePath`: validated key → path inside the root, never the staging dir or a
    /// sidecar, never through a symlink that leaves the root.
    pub fn resolve_path(&self, key: &str) -> Result<PathBuf> {
        validate_key(key)?;
        let violation = || Error::wrap("path", key, "fs", Kind::SecurityViolation);
        let key = key.trim();
        let ck = clean(Path::new(key));
        let cks = ck.to_string_lossy();
        if cks == "." || cks == "/" || cks == "\\" || ck.is_absolute() || cks.starts_with("..") {
            return Err(violation());
        }
        let first = ck
            .components()
            .next()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .unwrap_or_default();
        if first == self.cfg.staging_dir || cks.ends_with(".meta.json") {
            return Err(violation());
        }
        let root = &self.cfg.root_dir;
        let full = root.join(&ck);
        if !full.starts_with(root) || full == *root {
            return Err(violation());
        }
        if let Ok(real_root) = std::fs::canonicalize(root) {
            let mut check = full.clone();
            loop {
                if let Ok(target) = std::fs::canonicalize(&check) {
                    if !target.starts_with(&real_root) {
                        return Err(violation());
                    }
                    break;
                }
                match check.parent() {
                    Some(parent) if parent != check && parent != root.as_path() => {
                        check = parent.to_path_buf()
                    }
                    _ => break,
                }
            }
        }
        Ok(full)
    }

    async fn write_meta(&self, target: &Path, meta: &FsMeta) -> std::io::Result<()> {
        let data = serde_json::to_vec_pretty(meta).map_err(std::io::Error::other)?;
        let dir = target.parent().unwrap_or(Path::new("."));
        let tmp = temp_name(dir, ".tmp_meta_");
        let mut guard = TempGuard(Some(tmp.clone()));
        tokio::fs::write(&tmp, &data).await?;
        chmod(&tmp, self.cfg.file_mode).await?;
        tokio::fs::rename(&tmp, meta_path(target)).await?;
        guard.disarm();
        Ok(())
    }

    async fn read_meta(target: &Path) -> Option<FsMeta> {
        let data = tokio::fs::read(meta_path(target)).await.ok()?;
        serde_json::from_slice(&data).ok()
    }

    /// Streams `body` into a temp file next to `target`, then renames it into place.
    /// Returns (size, md5 hex, sha256 hex).
    async fn atomic_write(
        &self,
        target: &Path,
        prefix: &str,
        body: &mut (dyn tokio::io::AsyncRead + Send + Unpin),
    ) -> Result<(u64, String, String)> {
        let dir = target.parent().unwrap_or(Path::new("."));
        mkdir_all(dir, self.cfg.dir_mode).await?;
        let tmp = temp_name(dir, prefix);
        let mut guard = TempGuard(Some(tmp.clone()));
        let mut f = tokio::fs::File::create(&tmp).await?;
        let (mut md5, mut sha) = (Md5::new(), Sha256::new());
        let mut buf = vec![0u8; 64 * 1024];
        let mut n_total = 0u64;
        loop {
            let n = body.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            md5.update(&buf[..n]);
            sha.update(&buf[..n]);
            f.write_all(&buf[..n]).await?;
            n_total += n as u64;
        }
        f.flush().await?;
        drop(f);
        chmod(&tmp, self.cfg.file_mode).await?;
        tokio::fs::rename(&tmp, target).await?;
        guard.disarm();
        Ok((
            n_total,
            hex::encode(md5.finalize()),
            hex::encode(sha.finalize()),
        ))
    }

    fn head_blocking(&self, key: &str, target: &Path, meta: Option<FsMeta>) -> Result<Object> {
        let fi = match std::fs::metadata(target) {
            Ok(m) if m.is_dir() => return Err(self.err("head", key, Kind::ObjectNotFound)),
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(self.err("head", key, Kind::ObjectNotFound));
            }
            Err(e) => return Err(self.err("head", key, e)),
        };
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

    async fn head_path(&self, key: &str, target: &Path) -> Result<Object> {
        let meta = if self.cfg.enable_sidecar_meta {
            Self::read_meta(target).await
        } else {
            None
        };
        self.head_blocking(key, target, meta)
    }
}

/// Go fs range handling (differs from memory: `bytes=<size>-<n>` gives an empty body).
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
        (if n >= total { 0 } else { total - n }, total - 1)
    } else if !a.is_empty() {
        let start: i64 = a.parse().map_err(|_| Kind::PreconditionFailed)?;
        let end: i64 = if b.is_empty() {
            total - 1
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
        end = total - 1;
    }
    Ok(Some((start, (end - start + 1).max(0))))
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
        if obj.key.trim().is_empty() {
            return Err(Kind::InvalidKey.into());
        }
        let target = self.resolve_path(&obj.key)?;
        let mut sr = SizeReader::new(body, expected_size(opts));
        let (size, md5, sha) = self
            .atomic_write(&target, ".tmp_put_", &mut sr)
            .await
            .map_err(|e| self.err("put", &obj.key, e))?;
        let now = Utc::now();
        let mut stored = obj.clone();
        stored.bucket = self.cfg.root_dir.to_string_lossy().into_owned();
        stored.size = i64::try_from(size).unwrap_or(i64::MAX);
        if stored.content_type.is_empty() {
            stored.content_type = content_type_for(&obj.key);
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
            if let Err(e) = self.write_meta(&target, &meta).await {
                let _ = tokio::fs::remove_file(&target).await;
                return Err(self.err("put", &stored.key, e));
            }
        }
        Ok(stored)
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let target = self.resolve_path(key)?;
        let mut f = match tokio::fs::File::open(&target).await {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(self.err("get", key, Kind::ObjectNotFound));
            }
            Err(e) => return Err(self.err("get", key, e)),
        };
        let fi = f
            .metadata()
            .await
            .map_err(|_| self.err("get", key, Kind::ObjectNotFound))?;
        if fi.is_dir() {
            return Err(self.err("get", key, Kind::ObjectNotFound));
        }
        let mut obj = self.head_path(key, &target).await?;
        check_preconditions(&obj.etag, obj.updated_at, opts)
            .map_err(|k| self.err("get", key, k))?;
        let total = i64::try_from(fi.len()).unwrap_or(i64::MAX);
        if !opts.range.is_empty()
            && let Some((start, len)) =
                fs_range(&opts.range, total).map_err(|k| self.err("get", key, k))?
        {
            f.seek(std::io::SeekFrom::Start(u64::try_from(start).unwrap_or(0)))
                .await
                .map_err(|e| self.err("get", key, e))?;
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
        let target = self.resolve_path(key)?;
        self.head_path(key, &target).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let target = self.resolve_path(key)?;
        match tokio::fs::remove_file(&target).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(self.err("delete", key, e)),
        }
        let _ = tokio::fs::remove_file(meta_path(&target)).await;
        Ok(())
    }

    async fn delete_batch(&self, keys: &[String]) -> Result<Vec<String>> {
        for k in keys {
            validate_key(k)?;
        }
        let mut deleted = Vec::new();
        let mut errs = Vec::new();
        for k in keys {
            match self.delete(k).await {
                Ok(()) => deleted.push(k.clone()),
                Err(e) => errs.push(format!("{k}: {e}")),
            }
        }
        if errs.is_empty() {
            Ok(deleted)
        } else {
            Err(self.err(
                "delete_batch",
                "",
                Error::new(
                    Kind::Other,
                    format!("batch delete errors: {}", errs.join("; ")),
                ),
            ))
        }
    }

    async fn copy(&self, src: &str, dst: &str) -> Result<()> {
        if src == dst {
            return self.head(src).await.map(|_| ());
        }
        let sp = self.resolve_path(src)?;
        let dp = self.resolve_path(dst)?;
        let mut sf = match tokio::fs::File::open(&sp).await {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(self.err("copy", src, Kind::ObjectNotFound));
            }
            Err(e) => return Err(self.err("copy", src, e)),
        };
        self.atomic_write(&dp, ".tmp_copy_", &mut sf)
            .await
            .map_err(|e| self.err("copy", dst, e))?;
        if self.cfg.enable_sidecar_meta
            && let Some(mut meta) = Self::read_meta(&sp).await
        {
            meta.key = dst.to_owned();
            meta.updated_at = Utc::now();
            if let Err(e) = self.write_meta(&dp, &meta).await {
                let _ = tokio::fs::remove_file(&dp).await;
                return Err(self.err("copy", dst, e));
            }
        }
        Ok(())
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        // Walk the tree (Go `filepath.WalkDir`, lexical order), skipping staging, sidecars, temps.
        let root = self.cfg.root_dir.clone();
        let staging = self.cfg.staging_dir.clone();
        let mut files = Vec::new();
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
                let is_dir = e.file_type().await.is_ok_and(|t| t.is_dir());
                if rel_slash == staging
                    || rel_slash.starts_with(&format!("{staging}/"))
                    || rel_slash.ends_with(".meta.json")
                    || name.starts_with(".tmp_")
                {
                    continue;
                }
                if is_dir {
                    stack.push(path);
                    continue;
                }
                let Some(sub) = rel_slash.strip_prefix(&opts.prefix) else {
                    continue;
                };
                if !opts.delimiter.is_empty()
                    && let Some(i) = sub.find(&opts.delimiter)
                {
                    prefixes.insert(format!(
                        "{}{}",
                        opts.prefix,
                        &sub[..i + opts.delimiter.len()]
                    ));
                    continue;
                }
                files.push((rel_slash, path));
            }
        }
        files.sort();
        let mut objects = Vec::with_capacity(files.len());
        for (key, path) in &files {
            match self.head_path(key, path).await {
                Ok(o) => objects.push(o),
                Err(_) => continue,
            }
        }
        // Resume strictly after the cursor (Go restarts at 0 when nothing is greater).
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
            res.next_cursor = objects[limit - 1].key.clone();
            objects.truncate(limit);
        }
        res.objects = objects;
        Ok(res)
    }

    async fn presign_get(&self, key: &str, _opts: &PresignOptions) -> Result<PresignedUrl> {
        validate_key(key)?;
        Err(self.err("presign_get", key, Kind::UnsupportedOperation))
    }

    async fn presign_put(&self, key: &str, _opts: &PresignOptions) -> Result<PresignedUrl> {
        validate_key(key)?;
        Err(self.err("presign_put", key, Kind::UnsupportedOperation))
    }

    fn resolve_url(&self, key: &str) -> Result<String> {
        let target = self.resolve_path(key)?;
        if !self.cfg.public_base_url.is_empty() {
            return Ok(format!(
                "{}/{}",
                self.cfg.public_base_url,
                escape_url_path(key)
            ));
        }
        let p = target.to_string_lossy().replace('\\', "/");
        Ok(format!(
            "file://{}",
            percent_encoding::utf8_percent_encode(&p, FILE_PATH)
        ))
    }

    async fn create_multipart(&self, obj: &Object, _opts: &PutOptions) -> Result<String> {
        if obj.key.trim().is_empty() {
            return Err(Kind::InvalidKey.into());
        }
        self.resolve_path(&obj.key)?;
        let id = uuid::Uuid::new_v4().to_string();
        let staging = self.cfg.root_dir.join(&self.cfg.staging_dir).join(&id);
        mkdir_all(&staging, self.cfg.dir_mode)
            .await
            .map_err(|e| self.err("create_multipart", &obj.key, e))?;
        let _ = tokio::fs::write(staging.join(".session.json"), b"{}").await;
        self.sessions.write().await.insert(
            id.clone(),
            Session {
                key: obj.key.clone(),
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
        if part_number <= 0 {
            return Err(self.err(
                "upload_part",
                key,
                Error::new(Kind::Other, "part number must be >= 1"),
            ));
        }
        let (staging, lock) = match self.sessions.read().await.get(upload_id) {
            Some(s) if s.key == key => (s.staging.clone(), Arc::clone(&s.lock)),
            _ => return Err(self.err("upload_part", key, Kind::SessionNotFound)),
        };
        let _g = lock.lock().await;
        let part = staging.join(format!("part_{part_number:05}"));
        let mut guard = TempGuard(Some(part.clone()));
        let mut f = tokio::fs::File::create(&part)
            .await
            .map_err(|e| self.err("upload_part", key, e))?;
        let mut r = SizeReader::new(body, u64::try_from(size).ok());
        let mut md5 = Md5::new();
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = r
                .read(&mut buf)
                .await
                .map_err(|e| self.err("upload_part", key, e))?;
            if n == 0 {
                break;
            }
            md5.update(&buf[..n]);
            f.write_all(&buf[..n])
                .await
                .map_err(|e| self.err("upload_part", key, e))?;
        }
        f.flush()
            .await
            .map_err(|e| self.err("upload_part", key, e))?;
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
        validate_key(&obj.key)?;
        let mut nums: Vec<i32> = parts.iter().map(|p| p.part_number).collect();
        nums.sort_unstable();
        if nums.is_empty() || nums[0] <= 0 || nums.windows(2).any(|w| w[0] == w[1]) {
            return Err(self.err(op, &obj.key, Kind::MultipartInvalidState));
        }
        let (staging, lock) = match self.sessions.read().await.get(upload_id) {
            Some(s) if s.key == obj.key => (s.staging.clone(), Arc::clone(&s.lock)),
            _ => return Err(self.err(op, &obj.key, Kind::SessionNotFound)),
        };
        let _g = lock.lock().await;
        let target = self.resolve_path(&obj.key)?;
        // Concatenate parts through one reader into the atomic writer.
        let mut chain: Box<dyn tokio::io::AsyncRead + Send + Unpin> = Box::new(tokio::io::empty());
        for n in &nums {
            let p = staging.join(format!("part_{n:05}"));
            let f = tokio::fs::File::open(&p).await.map_err(|e| {
                self.err(
                    op,
                    &obj.key,
                    Error::new(Kind::Other, format!("missing part {n}: {e}")),
                )
            })?;
            chain = Box::new(chain.chain(f));
        }
        let (size, md5, sha) = self
            .atomic_write(&target, ".tmp_complete_", &mut chain)
            .await
            .map_err(|e| self.err(op, &obj.key, e))?;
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
            if let Err(e) = self.write_meta(&target, &meta).await {
                let _ = tokio::fs::remove_file(&target).await;
                return Err(self.err(op, &res.key, e));
            }
        }
        let _ = tokio::fs::remove_dir_all(&staging).await;
        self.sessions.write().await.remove(upload_id);
        Ok(res)
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        validate_key(key)?;
        if upload_id.is_empty() {
            return Ok(());
        }
        let s = self.sessions.write().await.remove(upload_id);
        let staging = match s {
            Some(s) => {
                let _g = s.lock.lock().await;
                s.staging
            }
            None => self
                .cfg
                .root_dir
                .join(&self.cfg.staging_dir)
                .join(upload_id),
        };
        let _ = tokio::fs::remove_dir_all(staging).await;
        Ok(())
    }

    async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>> {
        validate_key(key)?;
        if upload_id.is_empty() {
            return Err(self.err("list_parts", key, Kind::InvalidId));
        }
        let staging = match self.sessions.read().await.get(upload_id) {
            Some(s) if s.key != key => {
                return Err(self.err("list_parts", key, Kind::SessionNotFound));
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
                return Err(self.err("list_parts", key, Kind::SessionNotFound));
            }
            Err(e) => return Err(self.err("list_parts", key, e)),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_and_types_like_go() {
        assert_eq!(fs_range("bytes=5-9", 36), Ok(Some((5, 5))));
        assert_eq!(fs_range("bytes=-3", 10), Ok(Some((7, 3))));
        assert_eq!(fs_range("bytes=-30", 10), Ok(Some((0, 10))));
        assert_eq!(
            fs_range("bytes=10-12", 10),
            Ok(Some((10, 0))),
            "Go fs: start == size with an explicit end is an empty body"
        );
        assert_eq!(fs_range("bytes=10-", 10), Err(Kind::PreconditionFailed));
        assert_eq!(fs_range("bytes=11-", 10), Err(Kind::PreconditionFailed));
        assert_eq!(fs_range("bytes=-0", 10), Err(Kind::PreconditionFailed));
        assert_eq!(fs_range("bytes=1-2-3", 10), Ok(None));
        assert_eq!(fs_range("items=1-2", 10), Ok(None));
        assert_eq!(content_type_for("a/b.html"), "text/html; charset=utf-8");
        assert_eq!(content_type_for("a/b.WEBP"), "image/webp");
        assert_eq!(content_type_for("a/b"), "application/octet-stream");
        assert_eq!(content_type_for("x.mp4"), "video/mp4");
    }
}
