//! Safe, pure-Rust SFTP storage driver (`provider/sftp`) with zero `unsafe` and zero C `libssh2` dependencies.
//!
//! Safety upgrades over Go `provider/sftp`:
//! - All credentials (`password`, `private_key_pem`, `private_key_passphrase`) are wrapped in [`SecretString`]
//!   with zeroize-on-drop and redacted `Debug`/`Display`.
//! - Host-key verification is mandatory by default (`host_key` required unless `insecure_ignore_host_key = true`).
//! - Every remote path is built from [`ValidatedKey`] and strictly confined inside `base_dir`.
//! - Writes use atomic `.tmp_<uuid>` staging + POSIX rename, preventing partial/corrupted blobs.
//! - Pluggable async [`SftpTransport`] trait supports both [`OpenSshTransport`] (strict `BatchMode=yes`
//!   OpenSSH `sftp` CLI) and [`LocalFsSftpTransport`] (in-process POSIX SFTP transport for isolated testing).

use std::collections::{BTreeMap, BTreeSet};
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use blobkit_core::driver::{BatchDeleteOutcome, Driver};
use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::key::ValidatedKey;
use blobkit_core::object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions,
};
use blobkit_core::preconditions::check_preconditions;
use blobkit_core::secret::SecretString;
use blobkit_core::size_reader::read_payload_bounded;
use blobkit_core::types::{ByteRange, ExpectedSize, PartNumber};
use chrono::{DateTime, Utc};
use md5::Md5;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

/// Default SSH/SFTP port.
pub const DEFAULT_PORT: u16 = 22;
/// Default SSH dial timeout.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
/// Default remote directory mode.
pub const DEFAULT_DIR_MODE: u32 = 0o755;
/// Default remote file mode.
pub const DEFAULT_FILE_MODE: u32 = 0o644;
/// Default maximum single-operation RAM cap (64 MiB).
pub const DEFAULT_MAX_UPLOAD_BYTES: u64 = 64 * 1024 * 1024;

const MULTIPART_ROOT: &str = ".blobkit_multipart";

/// SFTP driver configuration (compatible with Go `provider/sftp/config.go`).
#[derive(Debug, Clone)]
pub struct Config {
    pub name: String,
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: Option<SecretString>,
    pub private_key_pem: Option<SecretString>,
    pub private_key_passphrase: Option<SecretString>,
    /// Expected SSH host public key or known_hosts entry for strict host key verification.
    pub host_key: Option<String>,
    /// Explicitly disables SSH host key verification (dev/testing only).
    pub insecure_ignore_host_key: bool,
    pub base_dir: String,
    pub enable_sidecar_meta: bool,
    pub public_base_url: String,
    pub timeout: Duration,
    pub dir_mode: u32,
    pub file_mode: u32,
    pub max_upload_bytes: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            name: "sftp".into(),
            host: String::new(),
            port: DEFAULT_PORT,
            user: String::new(),
            password: None,
            private_key_pem: None,
            private_key_passphrase: None,
            host_key: None,
            insecure_ignore_host_key: false,
            base_dir: String::new(),
            enable_sidecar_meta: true,
            public_base_url: String::new(),
            timeout: DEFAULT_TIMEOUT,
            dir_mode: DEFAULT_DIR_MODE,
            file_mode: DEFAULT_FILE_MODE,
            max_upload_bytes: DEFAULT_MAX_UPLOAD_BYTES,
        }
    }
}

impl Config {
    /// Validates and normalizes SFTP configuration matching Go's `Config.Validate()`.
    pub fn validate(&mut self) -> Result<()> {
        if self.name.trim().is_empty() {
            self.name = "sftp".into();
        }
        self.host = self.host.trim().to_owned();
        if self.host.is_empty() {
            return Err(Error::new(Kind::Other, "blobkit/sftp: host is required"));
        }
        if self.port == 0 {
            self.port = DEFAULT_PORT;
        }
        self.user = self.user.trim().to_owned();
        if self.user.is_empty() {
            return Err(Error::new(Kind::Other, "blobkit/sftp: user is required"));
        }
        let has_pass = self.password.as_ref().is_some_and(|p| !p.is_empty());
        let has_key = self.private_key_pem.as_ref().is_some_and(|k| !k.is_empty());
        if !has_pass && !has_key {
            return Err(Error::new(
                Kind::InvalidCredentials,
                "blobkit/sftp: either password or private_key_pem must be provided",
            ));
        }
        if !self.insecure_ignore_host_key
            && self
                .host_key
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .is_empty()
        {
            return Err(Error::new(
                Kind::SecurityViolation,
                "blobkit/sftp: host_key is required unless insecure_ignore_host_key is explicitly true",
            ));
        }
        if self.timeout.is_zero() {
            self.timeout = DEFAULT_TIMEOUT;
        }
        if self.dir_mode == 0 {
            self.dir_mode = DEFAULT_DIR_MODE;
        }
        if self.file_mode == 0 {
            self.file_mode = DEFAULT_FILE_MODE;
        }
        self.public_base_url = self.public_base_url.trim().trim_end_matches('/').to_owned();
        self.base_dir = self.base_dir.trim().trim_end_matches('/').to_owned();
        Ok(())
    }
}

/// Remote file stat returned by [`SftpTransport`].
#[derive(Debug, Clone)]
pub struct RemoteStat {
    pub path: String,
    pub size: u64,
    pub modified: DateTime<Utc>,
    pub is_dir: bool,
}

/// Pluggable async SFTP transport abstraction.
#[async_trait]
pub trait SftpTransport: Send + Sync {
    async fn mkdir_all(&self, rel_dir: &str) -> Result<()>;
    async fn write_file(&self, rel_path: &str, data: &[u8]) -> Result<()>;
    async fn rename(&self, from_rel: &str, to_rel: &str) -> Result<()>;
    async fn read_file(&self, rel_path: &str) -> Result<Vec<u8>>;
    async fn stat(&self, rel_path: &str) -> Result<RemoteStat>;
    async fn remove_file(&self, rel_path: &str) -> Result<()>;
    async fn remove_dir_all(&self, rel_dir: &str) -> Result<()>;
    async fn list_files(&self, rel_prefix_dir: &str) -> Result<Vec<RemoteStat>>;
    async fn close(&self) -> Result<()> {
        Ok(())
    }
}

/// Sidecar JSON layout compatible with Go `provider/fs` & `provider/sftp` (`<key>.meta.json`).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct SidecarMeta {
    #[serde(default)]
    content_type: String,
    #[serde(default)]
    etag: String,
    #[serde(default)]
    checksum_sha256: String,
    #[serde(default)]
    metadata: BTreeMap<String, String>,
    #[serde(default)]
    created_at: Option<DateTime<Utc>>,
    #[serde(default)]
    updated_at: Option<DateTime<Utc>>,
}

/// OpenSSH CLI-backed [`SftpTransport`] executing `ssh`/`sftp` with strict host-key verification.
///
/// Requires `ssh` and `sftp` binaries on `PATH` and key-based authentication (`private_key_pem`).
#[derive(Debug)]
pub struct OpenSshTransport {
    host: String,
    port: u16,
    user: String,
    base_dir: String,
    identity_file: PathBuf,
    known_hosts_file: Option<PathBuf>,
    insecure_ignore_host_key: bool,
    timeout: Duration,
}

impl OpenSshTransport {
    /// Creates an OpenSSH CLI transport using a validated [`Config`] and temporary key/known_hosts paths.
    pub fn new(cfg: &Config, identity_file: PathBuf, known_hosts_file: Option<PathBuf>) -> Self {
        Self {
            host: cfg.host.clone(),
            port: cfg.port,
            user: cfg.user.clone(),
            base_dir: cfg.base_dir.clone(),
            identity_file,
            known_hosts_file,
            insecure_ignore_host_key: cfg.insecure_ignore_host_key,
            timeout: cfg.timeout,
        }
    }

    fn remote_path(&self, rel: &str) -> Result<String> {
        validate_relative_sftp_path(rel)?;
        if self.base_dir.is_empty() {
            Ok(rel.to_owned())
        } else if rel.is_empty() {
            Ok(self.base_dir.clone())
        } else {
            Ok(format!("{}/{rel}", self.base_dir))
        }
    }

    fn ssh_args(&self) -> Vec<String> {
        let mut args = vec![
            "-o".into(),
            "BatchMode=yes".into(),
            "-o".into(),
            format!("ConnectTimeout={}", self.timeout.as_secs().max(1)),
            "-p".into(),
            self.port.to_string(),
            "-i".into(),
            self.identity_file.display().to_string(),
        ];
        if self.insecure_ignore_host_key {
            args.push("-o".into());
            args.push("StrictHostKeyChecking=no".into());
            args.push("-o".into());
            args.push("UserKnownHostsFile=/dev/null".into());
        } else {
            args.push("-o".into());
            args.push("StrictHostKeyChecking=yes".into());
            if let Some(kh) = &self.known_hosts_file {
                args.push("-o".into());
                args.push(format!("UserKnownHostsFile={}", kh.display()));
            }
        }
        args.push(format!("{}@{}", self.user, self.host));
        args
    }

    async fn run_ssh(&self, remote_cmd: &str, stdin_bytes: Option<&[u8]>) -> Result<Vec<u8>> {
        let mut cmd = tokio::process::Command::new("ssh");
        cmd.args(self.ssh_args()).arg(remote_cmd);
        cmd.stdout(std::process::Stdio::piped());
        cmd.stderr(std::process::Stdio::piped());
        if stdin_bytes.is_some() {
            cmd.stdin(std::process::Stdio::piped());
        } else {
            cmd.stdin(std::process::Stdio::null());
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| Error::new(Kind::ProviderUnavailable, format!("spawn ssh: {e}")))?;
        if let Some(bytes) = stdin_bytes
            && let Some(mut stdin) = child.stdin.take()
        {
            stdin
                .write_all(bytes)
                .await
                .map_err(|e| Error::new(Kind::ProviderUnavailable, format!("ssh stdin: {e}")))?;
            drop(stdin);
        }
        let out = child
            .wait_with_output()
            .await
            .map_err(|e| Error::new(Kind::ProviderUnavailable, format!("ssh wait: {e}")))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if stderr.contains("No such file") || stderr.contains("not found") {
                return Err(Error::new(Kind::ObjectNotFound, stderr.into_owned()));
            }
            if stderr.contains("Permission denied (") {
                return Err(Error::new(Kind::InvalidCredentials, stderr.into_owned()));
            }
            if stderr.contains("Permission denied") {
                return Err(Error::new(Kind::PermissionDenied, stderr.into_owned()));
            }
            return Err(Error::new(Kind::ProviderUnavailable, stderr.into_owned()));
        }
        Ok(out.stdout)
    }
}

fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\"'\"'"))
}

#[async_trait]
impl SftpTransport for OpenSshTransport {
    async fn mkdir_all(&self, rel_dir: &str) -> Result<()> {
        let path = self.remote_path(rel_dir)?;
        self.run_ssh(&format!("mkdir -p -- {}", shell_quote(&path)), None)
            .await?;
        Ok(())
    }

    async fn write_file(&self, rel_path: &str, data: &[u8]) -> Result<()> {
        let path = self.remote_path(rel_path)?;
        self.run_ssh(&format!("cat > {}", shell_quote(&path)), Some(data))
            .await?;
        Ok(())
    }

    async fn rename(&self, from_rel: &str, to_rel: &str) -> Result<()> {
        let from = self.remote_path(from_rel)?;
        let to = self.remote_path(to_rel)?;
        self.run_ssh(
            &format!("mv -f -- {} {}", shell_quote(&from), shell_quote(&to)),
            None,
        )
        .await?;
        Ok(())
    }

    async fn read_file(&self, rel_path: &str) -> Result<Vec<u8>> {
        let path = self.remote_path(rel_path)?;
        self.run_ssh(&format!("cat -- {}", shell_quote(&path)), None)
            .await
    }

    async fn stat(&self, rel_path: &str) -> Result<RemoteStat> {
        let path = self.remote_path(rel_path)?;
        let out = self
            .run_ssh(&format!("stat -c '%s %Y %F' -- {}", shell_quote(&path)), None)
            .await?;
        let line = String::from_utf8_lossy(&out);
        let mut parts = line.split_whitespace();
        let size = parts
            .next()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let mtime = parts
            .next()
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(|sec| DateTime::from_timestamp(sec, 0))
            .unwrap_or_else(Utc::now);
        let is_dir = parts.next().is_some_and(|t| t.contains("directory"));
        Ok(RemoteStat {
            path: rel_path.to_owned(),
            size,
            modified: mtime,
            is_dir,
        })
    }

    async fn remove_file(&self, rel_path: &str) -> Result<()> {
        let path = self.remote_path(rel_path)?;
        self.run_ssh(&format!("rm -f -- {}", shell_quote(&path)), None)
            .await?;
        Ok(())
    }

    async fn remove_dir_all(&self, rel_dir: &str) -> Result<()> {
        let path = self.remote_path(rel_dir)?;
        self.run_ssh(&format!("rm -rf -- {}", shell_quote(&path)), None)
            .await?;
        Ok(())
    }

    async fn list_files(&self, rel_prefix_dir: &str) -> Result<Vec<RemoteStat>> {
        let root = self.remote_path(rel_prefix_dir)?;
        let out = self
            .run_ssh(
                &format!(
                    "find {} -type f -printf '%P\\t%s\\t%T@\\n' 2>/dev/null || true",
                    shell_quote(&root)
                ),
                None,
            )
            .await?;
        let text = String::from_utf8_lossy(&out);
        let mut stats = Vec::new();
        for line in text.lines() {
            let mut cols = line.split('\t');
            let Some(rel) = cols.next() else { continue };
            if rel.is_empty() {
                continue;
            }
            let size = cols.next().and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
            let mtime = cols
                .next()
                .and_then(|s| s.split('.').next())
                .and_then(|s| s.parse::<i64>().ok())
                .and_then(|sec| DateTime::from_timestamp(sec, 0))
                .unwrap_or_else(Utc::now);
            let full_rel = if rel_prefix_dir.is_empty() {
                rel.to_owned()
            } else {
                format!("{rel_prefix_dir}/{rel}")
            };
            stats.push(RemoteStat {
                path: full_rel,
                size,
                modified: mtime,
                is_dir: false,
            });
        }
        Ok(stats)
    }
}

/// In-process root-confined local POSIX [`SftpTransport`] (for testing & local simulation).
#[derive(Debug, Clone)]
pub struct LocalFsSftpTransport {
    root: PathBuf,
}

impl LocalFsSftpTransport {
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        std::fs::create_dir_all(&root)
            .map_err(|e| Error::new(Kind::Other, format!("create sftp root: {e}")))?;
        Ok(Self { root })
    }

    fn resolve(&self, rel: &str) -> Result<PathBuf> {
        validate_relative_sftp_path(rel)?;
        if rel.is_empty() {
            return Ok(self.root.clone());
        }
        Ok(self.root.join(rel))
    }
}

fn validate_relative_sftp_path(rel: &str) -> Result<()> {
    if rel.starts_with('/') || rel.contains('\0') || rel.contains('\\') {
        return Err(Error::new(
            Kind::SecurityViolation,
            "sftp path must be strictly relative and free of control characters",
        ));
    }
    for seg in rel.split('/') {
        if seg == ".." {
            return Err(Error::new(
                Kind::SecurityViolation,
                "sftp path traversal segment '..' rejected",
            ));
        }
    }
    Ok(())
}

fn walk_local_files(root: &Path, dir: &Path, out: &mut Vec<RemoteStat>) -> Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(Error::new(Kind::Other, format!("read_dir: {e}"))),
    };
    for entry in entries {
        let entry = entry.map_err(|e| Error::new(Kind::Other, format!("dir entry: {e}")))?;
        let path = entry.path();
        let meta = entry
            .metadata()
            .map_err(|e| Error::new(Kind::Other, format!("metadata: {e}")))?;
        if meta.is_dir() {
            walk_local_files(root, &path, out)?;
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(root)
                .map_err(|e| Error::new(Kind::SecurityViolation, format!("strip_prefix: {e}")))?;
            let rel_str = rel
                .to_str()
                .ok_or_else(|| Error::new(Kind::Other, "non-utf8 path"))?
                .replace('\\', "/");
            let modified = meta
                .modified()
                .map(DateTime::<Utc>::from)
                .unwrap_or_else(|_| Utc::now());
            out.push(RemoteStat {
                path: rel_str,
                size: meta.len(),
                modified,
                is_dir: false,
            });
        }
    }
    Ok(())
}

#[async_trait]
impl SftpTransport for LocalFsSftpTransport {
    async fn mkdir_all(&self, rel_dir: &str) -> Result<()> {
        let p = self.resolve(rel_dir)?;
        tokio::fs::create_dir_all(p)
            .await
            .map_err(|e| Error::new(Kind::Other, format!("mkdir_all: {e}")))
    }

    async fn write_file(&self, rel_path: &str, data: &[u8]) -> Result<()> {
        let p = self.resolve(rel_path)?;
        if let Some(parent) = p.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| Error::new(Kind::Other, format!("mkdir parent: {e}")))?;
        }
        tokio::fs::write(p, data)
            .await
            .map_err(|e| Error::new(Kind::Other, format!("write_file: {e}")))
    }

    async fn rename(&self, from_rel: &str, to_rel: &str) -> Result<()> {
        let from = self.resolve(from_rel)?;
        let to = self.resolve(to_rel)?;
        if let Some(parent) = to.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| Error::new(Kind::Other, format!("mkdir parent: {e}")))?;
        }
        tokio::fs::rename(from, to)
            .await
            .map_err(|e| Error::new(Kind::Other, format!("rename: {e}")))
    }

    async fn read_file(&self, rel_path: &str) -> Result<Vec<u8>> {
        let p = self.resolve(rel_path)?;
        tokio::fs::read(p).await.map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => Error::new(Kind::ObjectNotFound, "sftp object not found"),
            std::io::ErrorKind::PermissionDenied => {
                Error::new(Kind::PermissionDenied, format!("read_file: {e}"))
            }
            _ => Error::new(Kind::Other, format!("read_file: {e}")),
        })
    }

    async fn stat(&self, rel_path: &str) -> Result<RemoteStat> {
        let p = self.resolve(rel_path)?;
        let meta = tokio::fs::metadata(p).await.map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => Error::new(Kind::ObjectNotFound, "sftp object not found"),
            std::io::ErrorKind::PermissionDenied => {
                Error::new(Kind::PermissionDenied, format!("stat: {e}"))
            }
            _ => Error::new(Kind::Other, format!("stat: {e}")),
        })?;
        let modified = meta
            .modified()
            .unwrap_or_else(|_| SystemTime::now());
        Ok(RemoteStat {
            path: rel_path.to_owned(),
            size: meta.len(),
            modified: DateTime::<Utc>::from(modified),
            is_dir: meta.is_dir(),
        })
    }

    async fn remove_file(&self, rel_path: &str) -> Result<()> {
        let p = self.resolve(rel_path)?;
        match tokio::fs::remove_file(p).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::new(Kind::Other, format!("remove_file: {e}"))),
        }
    }

    async fn remove_dir_all(&self, rel_dir: &str) -> Result<()> {
        let p = self.resolve(rel_dir)?;
        match tokio::fs::remove_dir_all(p).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::new(Kind::Other, format!("remove_dir_all: {e}"))),
        }
    }

    async fn list_files(&self, rel_prefix_dir: &str) -> Result<Vec<RemoteStat>> {
        let root = self.root.clone();
        let start = self.resolve(rel_prefix_dir)?;
        tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            walk_local_files(&root, &start, &mut out)?;
            Ok(out)
        })
        .await
        .map_err(|e| Error::new(Kind::Other, format!("list_files join: {e}")))?
    }
}

/// Safe SFTP [`Driver`] backed by any [`SftpTransport`].
pub struct SftpDriver {
    cfg: Config,
    transport: Arc<dyn SftpTransport>,
}

impl std::fmt::Debug for SftpDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SftpDriver")
            .field("name", &self.cfg.name)
            .field("host", &self.cfg.host)
            .field("port", &self.cfg.port)
            .field("base_dir", &self.cfg.base_dir)
            .finish()
    }
}

impl SftpDriver {
    /// Creates an [`SftpDriver`] with a validated [`Config`] and custom [`SftpTransport`].
    pub fn with_transport(mut cfg: Config, transport: Arc<dyn SftpTransport>) -> Result<Self> {
        cfg.validate()?;
        Ok(Self { cfg, transport })
    }

    fn err(&self, op: &str, key: &str, e: impl Into<Error>) -> Error {
        Error::wrap(op, key, &self.cfg.name, e)
    }

    fn sidecar_path(key: &ValidatedKey) -> String {
        format!("{}.meta.json", key.as_str())
    }

    fn tmp_path(key: &ValidatedKey) -> String {
        let id = Uuid::new_v4().simple();
        match key.as_str().rsplit_once('/') {
            Some((dir, file)) => format!("{dir}/.tmp_{id}_{file}"),
            None => format!(".tmp_{id}_{}", key.as_str()),
        }
    }

    fn multipart_dir(upload_id: &str) -> Result<String> {
        let valid_id = ValidatedKey::parse(upload_id)?;
        Ok(format!("{MULTIPART_ROOT}/{}", valid_id.as_str()))
    }

    fn part_path(upload_id: &str, part_num: PartNumber) -> Result<String> {
        Ok(format!(
            "{}/part_{:05}",
            Self::multipart_dir(upload_id)?,
            part_num.get()
        ))
    }

    async fn read_sidecar(&self, key: &ValidatedKey) -> Option<SidecarMeta> {
        if !self.cfg.enable_sidecar_meta {
            return None;
        }
        let bytes = self.transport.read_file(&Self::sidecar_path(key)).await.ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    async fn write_sidecar(&self, key: &ValidatedKey, meta: &SidecarMeta) -> Result<()> {
        if !self.cfg.enable_sidecar_meta {
            return Ok(());
        }
        let json = serde_json::to_vec(meta)
            .map_err(|e| Error::new(Kind::Other, format!("serialize sidecar: {e}")))?;
        let sidecar = Self::sidecar_path(key);
        let tmp = format!("{sidecar}.tmp_{}", Uuid::new_v4().simple());
        self.transport.write_file(&tmp, &json).await?;
        self.transport.rename(&tmp, &sidecar).await?;
        Ok(())
    }

    async fn build_object_from_stat(&self, key: &ValidatedKey, st: &RemoteStat) -> Object {
        let sidecar = self.read_sidecar(key).await;
        let mut obj = Object {
            key: key.as_str().to_owned(),
            bucket: self.cfg.base_dir.clone(),
            size: i64::try_from(st.size).unwrap_or(i64::MAX),
            content_type: "application/octet-stream".into(),
            etag: format!("\"{:x}-{:x}\"", st.size, st.modified.timestamp()),
            created_at: Some(st.modified),
            updated_at: Some(st.modified),
            provider: self.cfg.name.clone(),
            status: LifecycleState::Committed,
            ..Object::default()
        };
        if let Some(sc) = sidecar {
            if !sc.content_type.is_empty() {
                obj.content_type = sc.content_type;
            }
            if !sc.etag.is_empty() {
                obj.etag = sc.etag;
            }
            if !sc.checksum_sha256.is_empty() {
                obj.checksum_sha256 = sc.checksum_sha256;
            }
            obj.metadata = sc.metadata;
            if let Some(c) = sc.created_at {
                obj.created_at = Some(c);
            }
            if let Some(u) = sc.updated_at {
                obj.updated_at = Some(u);
            }
        }
        obj
    }

    async fn commit_bytes(
        &self,
        vkey: &ValidatedKey,
        obj: &Object,
        data: &[u8],
        content_type: String,
        metadata: BTreeMap<String, String>,
    ) -> Result<Object> {
        if let Some((parent, _)) = vkey.as_str().rsplit_once('/') {
            self.transport
                .mkdir_all(parent)
                .await
                .map_err(|e| self.err("put", vkey.as_str(), e))?;
        }
        let tmp = Self::tmp_path(vkey);
        if let Err(e) = self.transport.write_file(&tmp, data).await {
            let _ = self.transport.remove_file(&tmp).await;
            return Err(self.err("put", vkey.as_str(), e));
        }
        if let Err(e) = self.transport.rename(&tmp, vkey.as_str()).await {
            let _ = self.transport.remove_file(&tmp).await;
            return Err(self.err("put", vkey.as_str(), e));
        }
        let now = Utc::now();
        let etag = format!("\"{}\"", hex::encode(Md5::digest(data)));
        let sha256 = hex::encode(Sha256::digest(data));
        let sc = SidecarMeta {
            content_type: content_type.clone(),
            etag: etag.clone(),
            checksum_sha256: sha256.clone(),
            metadata: metadata.clone(),
            created_at: obj.created_at.or(Some(now)),
            updated_at: Some(now),
        };
        self.write_sidecar(vkey, &sc)
            .await
            .map_err(|e| self.err("put", vkey.as_str(), e))?;

        let mut stored = obj.clone();
        stored.bucket.clone_from(&self.cfg.base_dir);
        stored.size = i64::try_from(data.len()).unwrap_or(i64::MAX);
        stored.content_type = content_type;
        stored.etag = etag;
        stored.checksum_sha256 = sha256;
        stored.metadata = metadata;
        stored.created_at = sc.created_at;
        stored.updated_at = sc.updated_at;
        stored.provider.clone_from(&self.cfg.name);
        stored.status = LifecycleState::Committed;
        Ok(stored)
    }
}

fn is_internal_artifact(rel_path: &str) -> bool {
    if rel_path.starts_with(MULTIPART_ROOT) || rel_path.ends_with(".meta.json") {
        return true;
    }
    let name = rel_path.rsplit('/').next().unwrap_or(rel_path);
    name.starts_with(".tmp_")
}

#[async_trait]
impl Driver for SftpDriver {
    fn name(&self) -> &str {
        &self.cfg.name
    }

    fn capabilities(&self) -> Capability {
        Capability::DIRECT_PUT
            | Capability::MULTIPART_PUT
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
        let ct = if !opts.content_type.is_empty() {
            opts.content_type.clone()
        } else if !obj.content_type.is_empty() {
            obj.content_type.clone()
        } else {
            "application/octet-stream".into()
        };
        let mut meta = obj.metadata.clone();
        meta.extend(opts.metadata.clone());
        self.commit_bytes(&vkey, obj, &data, ct, meta).await
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let vkey = ValidatedKey::parse(key)?;
        let st = self
            .transport
            .stat(vkey.as_str())
            .await
            .map_err(|e| self.err("get", vkey.as_str(), e))?;
        let mut obj = self.build_object_from_stat(&vkey, &st).await;
        check_preconditions(&obj.etag, obj.updated_at, opts)
            .map_err(|e| self.err("get", vkey.as_str(), e))?;
        let raw = self
            .transport
            .read_file(vkey.as_str())
            .await
            .map_err(|e| self.err("get", vkey.as_str(), e))?;
        let slice = if !opts.range.is_empty() {
            if let Some(br) = ByteRange::parse(&opts.range, raw.len() as u64)
                .map_err(|e| self.err("get", vkey.as_str(), e))?
            {
                let start = usize::try_from(br.start).unwrap_or(0);
                let end_excl = usize::try_from(br.end.saturating_add(1)).unwrap_or(raw.len());
                let sub = raw.get(start..end_excl).unwrap_or(&[]).to_vec();
                obj.size = i64::try_from(sub.len()).unwrap_or(i64::MAX);
                sub
            } else {
                raw
            }
        } else {
            raw
        };
        Ok(ObjectReader {
            object: obj,
            body: Box::pin(Cursor::new(slice)),
        })
    }

    async fn head(&self, key: &str) -> Result<Object> {
        let vkey = ValidatedKey::parse(key)?;
        let st = self
            .transport
            .stat(vkey.as_str())
            .await
            .map_err(|e| self.err("head", vkey.as_str(), e))?;
        Ok(self.build_object_from_stat(&vkey, &st).await)
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        self.transport
            .remove_file(vkey.as_str())
            .await
            .map_err(|e| self.err("delete", vkey.as_str(), e))?;
        if self.cfg.enable_sidecar_meta {
            let _ = self.transport.remove_file(&Self::sidecar_path(&vkey)).await;
        }
        Ok(())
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
        let st = self
            .transport
            .stat(vsrc.as_str())
            .await
            .map_err(|e| self.err("copy", vsrc.as_str(), e))?;
        let src_obj = self.build_object_from_stat(&vsrc, &st).await;
        let data = self
            .transport
            .read_file(vsrc.as_str())
            .await
            .map_err(|e| self.err("copy", vsrc.as_str(), e))?;
        let mut dst_obj = src_obj.clone();
        dst_obj.key = vdst.as_str().to_owned();
        self.commit_bytes(
            &vdst,
            &dst_obj,
            &data,
            src_obj.content_type,
            src_obj.metadata,
        )
        .await?;
        Ok(())
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        let all_files = self
            .transport
            .list_files("")
            .await
            .map_err(|e| self.err("list", &opts.prefix, e))?;
        let mut objects = Vec::new();
        let mut prefixes = BTreeSet::new();
        for st in all_files {
            if is_internal_artifact(&st.path) {
                continue;
            }
            let Some(sub) = st.path.strip_prefix(&opts.prefix) else {
                continue;
            };
            if !opts.delimiter.is_empty()
                && let Some(idx) = sub.find(&opts.delimiter)
                && let Some(end) = idx.checked_add(opts.delimiter.len())
                && let Some(part) = sub.get(..end)
            {
                prefixes.insert(format!("{}{part}", opts.prefix));
                continue;
            }
            if let Ok(vk) = ValidatedKey::parse(&st.path) {
                objects.push(self.build_object_from_stat(&vk, &st).await);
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
        let base = if self.cfg.base_dir.is_empty() {
            String::new()
        } else {
            format!("/{}", self.cfg.base_dir.trim_start_matches('/'))
        };
        Ok(format!(
            "sftp://{}:{}{base}/{}",
            self.cfg.host,
            self.cfg.port,
            vkey.escape_url_path()
        ))
    }

    async fn create_multipart(&self, obj: &Object, opts: &PutOptions) -> Result<String> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        let upload_id = Uuid::now_v7().simple().to_string();
        let dir = Self::multipart_dir(&upload_id)?;
        self.transport
            .mkdir_all(&dir)
            .await
            .map_err(|e| self.err("create_multipart", vkey.as_str(), e))?;
        let ct = if !opts.content_type.is_empty() {
            opts.content_type.clone()
        } else if !obj.content_type.is_empty() {
            obj.content_type.clone()
        } else {
            "application/octet-stream".into()
        };
        let mut meta = obj.metadata.clone();
        meta.extend(opts.metadata.clone());
        let sc = SidecarMeta {
            content_type: ct,
            metadata: meta,
            ..SidecarMeta::default()
        };
        let json = serde_json::to_vec(&sc)
            .map_err(|e| Error::new(Kind::Other, format!("multipart meta: {e}")))?;
        self.transport
            .write_file(&format!("{dir}/meta.json"), &json)
            .await
            .map_err(|e| self.err("create_multipart", vkey.as_str(), e))?;
        Ok(upload_id)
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
        let pn = PartNumber::from_i32(part_number)?;
        let dir = Self::multipart_dir(upload_id)?;
        self.transport
            .stat(&dir)
            .await
            .map_err(|_| self.err("upload_part", vkey.as_str(), Kind::SessionNotFound))?;
        let cap = if self.cfg.max_upload_bytes == 0 {
            DEFAULT_MAX_UPLOAD_BYTES
        } else {
            self.cfg.max_upload_bytes
        };
        let data = read_payload_bounded(
            body,
            &PutOptions {
                size,
                explicit_size: size >= 0,
                ..PutOptions::default()
            },
            cap,
        )
        .await
        .map_err(|e| self.err("upload_part", vkey.as_str(), e))?;
        let p = Self::part_path(upload_id, pn)?;
        self.transport
            .write_file(&p, &data)
            .await
            .map_err(|e| self.err("upload_part", vkey.as_str(), e))?;
        Ok(format!("\"{}\"", hex::encode(Md5::digest(&data))))
    }

    async fn complete_multipart(
        &self,
        obj: &Object,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<Object> {
        let vkey = ValidatedKey::parse(&obj.key)?;
        let dir = Self::multipart_dir(upload_id)?;
        self.transport
            .stat(&dir)
            .await
            .map_err(|_| self.err("complete_multipart", vkey.as_str(), Kind::SessionNotFound))?;

        let sc: SidecarMeta = self
            .transport
            .read_file(&format!("{dir}/meta.json"))
            .await
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();

        let mut ordered: BTreeMap<u16, &CompletedPart> = BTreeMap::new();
        for p in parts {
            let pn = PartNumber::from_i32(p.part_number)?;
            ordered.insert(pn.get(), p);
        }
        let mut combined = Vec::new();
        for (num, cp) in ordered {
            let pn = PartNumber::from_i32(i32::from(num))?;
            let p = Self::part_path(upload_id, pn)?;
            let bytes = self
                .transport
                .read_file(&p)
                .await
                .map_err(|_| self.err("complete_multipart", vkey.as_str(), Kind::SessionNotFound))?;
            if !cp.etag.is_empty() {
                let actual = format!("\"{}\"", hex::encode(Md5::digest(&bytes)));
                if actual.trim_matches('"') != cp.etag.trim_matches('"') {
                    return Err(self.err(
                        "complete_multipart",
                        vkey.as_str(),
                        Kind::ChecksumMismatch,
                    ));
                }
            }
            combined.extend_from_slice(&bytes);
        }

        let ct = if !sc.content_type.is_empty() {
            sc.content_type
        } else if !obj.content_type.is_empty() {
            obj.content_type.clone()
        } else {
            "application/octet-stream".into()
        };
        let stored = self
            .commit_bytes(&vkey, obj, &combined, ct, sc.metadata)
            .await?;
        let _ = self.transport.remove_dir_all(&dir).await;
        Ok(stored)
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        let vkey = ValidatedKey::parse(key)?;
        if upload_id.is_empty() {
            return Err(self.err("abort_multipart", vkey.as_str(), Kind::SessionNotFound));
        }
        let dir = Self::multipart_dir(upload_id)?;
        self.transport
            .stat(&dir)
            .await
            .map_err(|_| self.err("abort_multipart", vkey.as_str(), Kind::SessionNotFound))?;
        self.transport.remove_dir_all(&dir).await
    }

    async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>> {
        let vkey = ValidatedKey::parse(key)?;
        let dir = Self::multipart_dir(upload_id)?;
        self.transport
            .stat(&dir)
            .await
            .map_err(|_| self.err("list_parts", vkey.as_str(), Kind::SessionNotFound))?;
        let files = self
            .transport
            .list_files(&dir)
            .await
            .map_err(|e| self.err("list_parts", vkey.as_str(), e))?;
        let mut parts = Vec::new();
        for f in files {
            let fname = f.path.rsplit('/').next().unwrap_or(&f.path);
            if let Some(num_str) = fname.strip_prefix("part_")
                && let Ok(num) = num_str.parse::<i32>()
            {
                let bytes = self.transport.read_file(&f.path).await.unwrap_or_default();
                parts.push(CompletedPart {
                    part_number: num,
                    etag: format!("\"{}\"", hex::encode(Md5::digest(&bytes))),
                    size: i64::try_from(bytes.len()).unwrap_or(i64::MAX),
                });
            }
        }
        parts.sort_by_key(|p| p.part_number);
        Ok(parts)
    }

    async fn close(&self) -> Result<()> {
        self.transport.close().await
    }
}
