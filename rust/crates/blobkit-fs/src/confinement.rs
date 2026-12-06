//! Kernel-enforced TOCTOU-resistant POSIX filesystem confinement.
//!
//! On Unix we hold an `OwnedFd` to the canonical root directory and execute EVERY key operation
//! anchored to directory file descriptors opened component-by-component with
//! `O_NOFOLLOW | O_DIRECTORY | O_CLOEXEC`:
//! - `openat(..., O_NOFOLLOW)` for reading objects, reading sidecars, and creating temp files
//! - `statat(..., AT_SYMLINK_NOFOLLOW)` for `head` metadata without following symlinks
//! - `renameat(dir_fd, tmp, dir_fd, target)` + `fsync(dir_fd)` for durable atomic swaps
//! - `unlinkat(dir_fd, name, 0)` for TOCTOU-free deletions and RAII temp file cleanup

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::key::ValidatedKey;

#[cfg(unix)]
use rustix::fs::{AtFlags, FileType, Mode, OFlags, fsync, mkdirat, openat, renameat, statat, unlinkat};
#[cfg(unix)]
use rustix::io::Errno;
#[cfg(unix)]
use std::os::fd::OwnedFd;

/// Confined leaf parent handle anchoring all mutations to an already-verified parent directory FD.
#[derive(Debug)]
pub struct ConfinedParent {
    #[cfg(unix)]
    dir_fd: Arc<OwnedFd>,
    #[cfg(not(unix))]
    dir_path: PathBuf,
    file_name: String,
    key_str: String,
}

/// RAII temp-file cleanup guard anchored to a confined parent directory descriptor.
pub struct ConfinedTempGuard {
    #[cfg(unix)]
    dir_fd: Option<Arc<OwnedFd>>,
    #[cfg(not(unix))]
    dir_path: Option<PathBuf>,
    tmp_name: String,
}

impl ConfinedTempGuard {
    pub fn disarm(&mut self) {
        #[cfg(unix)]
        {
            self.dir_fd = None;
        }
        #[cfg(not(unix))]
        {
            self.dir_path = None;
        }
    }
}

impl Drop for ConfinedTempGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Some(fd) = self.dir_fd.take() {
            let _ = unlinkat(&*fd, self.tmp_name.as_str(), AtFlags::empty());
        }
        #[cfg(not(unix))]
        if let Some(dir) = self.dir_path.take() {
            let _ = std::fs::remove_file(dir.join(&self.tmp_name));
        }
    }
}

impl ConfinedParent {
    #[must_use]
    pub fn file_name(&self) -> &str {
        &self.file_name
    }

    #[must_use]
    pub fn sidecar_name(&self) -> String {
        format!("{}.meta.json", self.file_name)
    }

    /// Creates a uniquely named temp file inside the confined parent directory with
    /// `O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC`, returning `(tmp_name, File, ConfinedTempGuard)`.
    #[cfg(unix)]
    pub fn create_temp_file(
        &self,
        prefix: &str,
        file_mode: u32,
    ) -> Result<(String, std::fs::File, ConfinedTempGuard)> {
        let tmp_name = format!("{prefix}{}", uuid::Uuid::new_v4().simple());
        let fd = openat(
            &*self.dir_fd,
            tmp_name.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_bits_truncate(file_mode),
        )
        .map_err(|e| Error::wrap("put", &self.key_str, "fs", std::io::Error::from(e)))?;
        let guard = ConfinedTempGuard {
            dir_fd: Some(Arc::clone(&self.dir_fd)),
            tmp_name: tmp_name.clone(),
        };
        Ok((tmp_name, std::fs::File::from(fd), guard))
    }

    #[cfg(not(unix))]
    pub fn create_temp_file(
        &self,
        prefix: &str,
        _file_mode: u32,
    ) -> Result<(String, std::fs::File, ConfinedTempGuard)> {
        let tmp_name = format!("{prefix}{}", uuid::Uuid::new_v4().simple());
        let full = self.dir_path.join(&tmp_name);
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&full)
            .map_err(|e| Error::wrap("put", &self.key_str, "fs", e))?;
        let guard = ConfinedTempGuard {
            dir_path: Some(self.dir_path.clone()),
            tmp_name: tmp_name.clone(),
        };
        Ok((tmp_name, file, guard))
    }

    /// Atomically swaps `tmp_name` into `target_name` inside the confined parent directory via
    /// `renameat` and syncs the parent directory descriptor (`fsync`).
    #[cfg(unix)]
    pub fn atomic_rename_and_sync(&self, tmp_name: &str, target_name: &str) -> Result<()> {
        // Re-check target leaf immediately before swap: never silently replace a symlink leaf.
        if let Ok(st) = statat(&*self.dir_fd, target_name, AtFlags::SYMLINK_NOFOLLOW)
            && FileType::from_raw_mode(st.st_mode) == FileType::Symlink
        {
            return Err(Error::wrap("put", &self.key_str, "fs", Kind::SecurityViolation));
        }
        renameat(&*self.dir_fd, tmp_name, &*self.dir_fd, target_name)
            .map_err(|e| Error::wrap("put", &self.key_str, "fs", std::io::Error::from(e)))?;
        let _ = fsync(&*self.dir_fd);
        Ok(())
    }

    #[cfg(not(unix))]
    pub fn atomic_rename_and_sync(&self, tmp_name: &str, target_name: &str) -> Result<()> {
        std::fs::rename(self.dir_path.join(tmp_name), self.dir_path.join(target_name))
            .map_err(|e| Error::wrap("put", &self.key_str, "fs", e))
    }

    /// Unlinks a file name inside the confined parent directory via `unlinkat` (ignoring ENOENT).
    #[cfg(unix)]
    pub fn unlink_ignore_missing(&self, name: &str) -> Result<()> {
        match unlinkat(&*self.dir_fd, name, AtFlags::empty()) {
            Ok(()) | Err(Errno::NOENT) => Ok(()),
            Err(e) => Err(Error::wrap("delete", &self.key_str, "fs", std::io::Error::from(e))),
        }
    }

    #[cfg(not(unix))]
    pub fn unlink_ignore_missing(&self, name: &str) -> Result<()> {
        match std::fs::remove_file(self.dir_path.join(name)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::wrap("delete", &self.key_str, "fs", e)),
        }
    }

    /// Reads an optional sidecar file from the same confined parent directory with `O_NOFOLLOW`.
    #[cfg(unix)]
    pub fn read_sidecar_bytes(&self) -> Option<Vec<u8>> {
        let name = self.sidecar_name();
        let fd = openat(
            &*self.dir_fd,
            name.as_str(),
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .ok()?;
        let mut f = std::fs::File::from(fd);
        let mut buf = Vec::new();
        std::io::Read::read_to_end(&mut f, &mut buf).ok()?;
        Some(buf)
    }

    #[cfg(not(unix))]
    pub fn read_sidecar_bytes(&self) -> Option<Vec<u8>> {
        std::fs::read(self.dir_path.join(self.sidecar_name())).ok()
    }
}

/// Confined root handle anchored to a validated canonical root directory.
#[derive(Debug)]
pub struct ConfinedRoot {
    root_path: PathBuf,
    staging_dir: String,
    #[cfg(unix)]
    root_fd: Arc<OwnedFd>,
}

impl ConfinedRoot {
    /// Opens a directory descriptor anchored at `root_path`.
    pub fn open(root_path: PathBuf, staging_dir: String) -> Result<Self> {
        #[cfg(unix)]
        let root_fd = Arc::new(
            openat(
                rustix::fs::CWD,
                &root_path,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|e| {
                Error::new(
                    Kind::Other,
                    format!("blobkit/fs: failed to open confined root {root_path:?}: {e}"),
                )
            })?,
        );

        Ok(Self {
            root_path,
            staging_dir,
            #[cfg(unix)]
            root_fd,
        })
    }

    #[must_use]
    pub fn root_path(&self) -> &Path {
        &self.root_path
    }

    /// Extracts validated relative normal components from a [`ValidatedKey`], rejecting the
    /// staging directory and `.meta.json` sidecar addresses.
    pub fn relative_components(&self, key: &ValidatedKey) -> Result<Vec<String>> {
        let violation = || Error::wrap("path", key.as_str(), "fs", Kind::SecurityViolation);
        let cleaned = clean_lexical(Path::new(key.as_str().trim()));
        let cleaned_str = cleaned.to_string_lossy();
        if cleaned_str == "."
            || cleaned_str == "/"
            || cleaned_str == "\\"
            || cleaned.is_absolute()
            || cleaned_str.starts_with("..")
            || cleaned_str.ends_with(".meta.json")
        {
            return Err(violation());
        }
        let mut parts = Vec::new();
        for comp in cleaned.components() {
            match comp {
                Component::Normal(os) => {
                    let s = os.to_string_lossy().into_owned();
                    if s.is_empty() || s == "." || s == ".." {
                        return Err(violation());
                    }
                    parts.push(s);
                }
                _ => return Err(violation()),
            }
        }
        if parts.is_empty() {
            return Err(violation());
        }
        if parts.first().is_some_and(|first| first == &self.staging_dir) {
            return Err(violation());
        }
        Ok(parts)
    }

    /// Resolves `key` to an absolute path inside the root after verifying every existing
    /// path prefix against symlink escapes.
    pub fn resolve_path(&self, key: &ValidatedKey) -> Result<PathBuf> {
        let parts = self.relative_components(key)?;
        self.verify_no_symlink_escape(key.as_str(), &parts)?;
        let mut full = self.root_path.clone();
        for p in &parts {
            full.push(p);
        }
        if !full.starts_with(&self.root_path) || full == self.root_path {
            return Err(Error::wrap("path", key.as_str(), "fs", Kind::SecurityViolation));
        }
        Ok(full)
    }

    /// Opens an existing object file AND its confined parent descriptor without following symlinks
    /// on ANY component (TOCTOU-resistant on Unix via `openat` + `O_NOFOLLOW`).
    #[cfg(unix)]
    pub fn open_file_read(&self, key: &ValidatedKey) -> Result<(std::fs::File, ConfinedParent)> {
        let parts = self.relative_components(key)?;
        let (file_name, dirs) = parts
            .split_last()
            .ok_or_else(|| Error::wrap("get", key.as_str(), "fs", Kind::SecurityViolation))?;
        let parent_fd = self.walk_existing_dirs(key.as_str(), dirs)?;
        let dir_fd = parent_fd.map(Arc::new).unwrap_or_else(|| Arc::clone(&self.root_fd));
        match openat(
            &*dir_fd,
            file_name.as_str(),
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => Ok((
                std::fs::File::from(fd),
                ConfinedParent {
                    dir_fd,
                    file_name: file_name.clone(),
                    key_str: key.as_str().to_owned(),
                },
            )),
            Err(Errno::LOOP) => {
                Err(Error::wrap("get", key.as_str(), "fs", Kind::SecurityViolation))
            }
            Err(Errno::NOENT | Errno::NOTDIR) => {
                Err(Error::wrap("get", key.as_str(), "fs", Kind::ObjectNotFound))
            }
            Err(e) => Err(Error::wrap(
                "get",
                key.as_str(),
                "fs",
                std::io::Error::from(e),
            )),
        }
    }

    #[cfg(not(unix))]
    pub fn open_file_read(&self, key: &ValidatedKey) -> Result<(std::fs::File, ConfinedParent)> {
        let path = self.resolve_path(key)?;
        let file = std::fs::File::open(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                Error::wrap("get", key.as_str(), "fs", Kind::ObjectNotFound)
            } else {
                Error::wrap("get", key.as_str(), "fs", e)
            }
        })?;
        let dir_path = path.parent().unwrap_or(&self.root_path).to_path_buf();
        let file_name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        Ok((
            file,
            ConfinedParent {
                dir_path,
                file_name,
                key_str: key.as_str().to_owned(),
            },
        ))
    }

    /// Opens an existing confined parent directory descriptor without creating directories.
    /// Returns `Ok(None)` if an intermediate directory does not exist (useful for idempotent delete).
    #[cfg(unix)]
    pub fn open_existing_parent(&self, key: &ValidatedKey) -> Result<Option<ConfinedParent>> {
        let parts = self.relative_components(key)?;
        let (file_name, dirs) = parts
            .split_last()
            .ok_or_else(|| Error::wrap("path", key.as_str(), "fs", Kind::SecurityViolation))?;
        match self.walk_existing_dirs(key.as_str(), dirs) {
            Ok(parent_fd) => {
                let dir_fd = parent_fd
                    .map(Arc::new)
                    .unwrap_or_else(|| Arc::clone(&self.root_fd));
                Ok(Some(ConfinedParent {
                    dir_fd,
                    file_name: file_name.clone(),
                    key_str: key.as_str().to_owned(),
                }))
            }
            Err(e) if e.is(Kind::ObjectNotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }

    #[cfg(not(unix))]
    pub fn open_existing_parent(&self, key: &ValidatedKey) -> Result<Option<ConfinedParent>> {
        let path = self.resolve_path(key)?;
        let dir_path = path.parent().unwrap_or(&self.root_path).to_path_buf();
        if !dir_path.exists() {
            return Ok(None);
        }
        let file_name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        Ok(Some(ConfinedParent {
            dir_path,
            file_name,
            key_str: key.as_str().to_owned(),
        }))
    }

    /// Creates all parent directories component-by-component using `mkdirat` +
    /// `openat(O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC)` and returns a descriptor-anchored
    /// [`ConfinedParent`] for TOCTOU-free file creation and `renameat`.
    #[cfg(unix)]
    pub fn ensure_parent_dir(&self, key: &ValidatedKey, dir_mode: u32) -> Result<ConfinedParent> {
        let parts = self.relative_components(key)?;
        let (file_name, dirs) = parts
            .split_last()
            .ok_or_else(|| Error::wrap("put", key.as_str(), "fs", Kind::SecurityViolation))?;
        let mode = Mode::from_bits_truncate(dir_mode);
        let mut current: Option<OwnedFd> = None;
        for seg in dirs {
            let base: &OwnedFd = current.as_ref().unwrap_or(&*self.root_fd);
            match mkdirat(base, seg.as_str(), mode) {
                Ok(()) | Err(Errno::EXIST) => {}
                Err(e) => {
                    return Err(Error::wrap(
                        "put",
                        key.as_str(),
                        "fs",
                        std::io::Error::from(e),
                    ));
                }
            }
            let next = openat(
                base,
                seg.as_str(),
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|e| match e {
                Errno::LOOP | Errno::NOTDIR => {
                    Error::wrap("put", key.as_str(), "fs", Kind::SecurityViolation)
                }
                other => Error::wrap("put", key.as_str(), "fs", std::io::Error::from(other)),
            })?;
            current = Some(next);
        }
        let dir_fd = current
            .map(Arc::new)
            .unwrap_or_else(|| Arc::clone(&self.root_fd));
        if let Ok(st) = statat(&*dir_fd, file_name.as_str(), AtFlags::SYMLINK_NOFOLLOW)
            && FileType::from_raw_mode(st.st_mode) == FileType::Symlink
        {
            return Err(Error::wrap("put", key.as_str(), "fs", Kind::SecurityViolation));
        }
        Ok(ConfinedParent {
            dir_fd,
            file_name: file_name.clone(),
            key_str: key.as_str().to_owned(),
        })
    }

    #[cfg(not(unix))]
    pub fn ensure_parent_dir(&self, key: &ValidatedKey, _dir_mode: u32) -> Result<ConfinedParent> {
        let full = self.resolve_path(key)?;
        let dir_path = full.parent().unwrap_or(&self.root_path).to_path_buf();
        std::fs::create_dir_all(&dir_path)
            .map_err(|e| Error::wrap("put", key.as_str(), "fs", e))?;
        let file_name = full
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        Ok(ConfinedParent {
            dir_path,
            file_name,
            key_str: key.as_str().to_owned(),
        })
    }

    /// Unlinks `key` and its optional `.meta.json` sidecar via `unlinkat` anchored to the confined
    /// parent descriptor (rejecting symlink targets or intermediate symlink components).
    #[cfg(unix)]
    pub fn unlink_key_and_sidecar(&self, key: &ValidatedKey) -> Result<()> {
        let Some(parent) = self.open_existing_parent(key)? else {
            return Ok(());
        };
        if let Ok(st) = statat(&*parent.dir_fd, parent.file_name(), AtFlags::SYMLINK_NOFOLLOW)
            && FileType::from_raw_mode(st.st_mode) == FileType::Symlink
        {
            return Err(Error::wrap(
                "delete",
                key.as_str(),
                "fs",
                Kind::SecurityViolation,
            ));
        }
        parent.unlink_ignore_missing(parent.file_name())?;
        let _ = parent.unlink_ignore_missing(&parent.sidecar_name());
        Ok(())
    }

    #[cfg(not(unix))]
    pub fn unlink_key_and_sidecar(&self, key: &ValidatedKey) -> Result<()> {
        let Some(parent) = self.open_existing_parent(key)? else {
            return Ok(());
        };
        parent.unlink_ignore_missing(parent.file_name())?;
        let _ = parent.unlink_ignore_missing(&parent.sidecar_name());
        Ok(())
    }

    #[cfg(unix)]
    fn walk_existing_dirs(&self, raw_key: &str, dirs: &[String]) -> Result<Option<OwnedFd>> {
        let mut current: Option<OwnedFd> = None;
        for seg in dirs {
            let base: &OwnedFd = current.as_ref().unwrap_or(&*self.root_fd);
            match openat(
                base,
                seg.as_str(),
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            ) {
                Ok(fd) => current = Some(fd),
                Err(Errno::LOOP) => {
                    return Err(Error::wrap("path", raw_key, "fs", Kind::SecurityViolation));
                }
                Err(Errno::NOENT | Errno::NOTDIR) => {
                    return Err(Error::wrap("path", raw_key, "fs", Kind::ObjectNotFound));
                }
                Err(e) => {
                    return Err(Error::wrap("path", raw_key, "fs", std::io::Error::from(e)));
                }
            }
        }
        Ok(current)
    }

    /// Walks existing path components under `root_fd` with `O_NOFOLLOW` so symlinks are
    /// caught even when leaf files don't exist yet (e.g. before `resolve_url`).
    #[cfg(unix)]
    fn verify_no_symlink_escape(&self, raw_key: &str, parts: &[String]) -> Result<()> {
        let mut current: Option<OwnedFd> = None;
        for (idx, seg) in parts.iter().enumerate() {
            let is_last = idx.saturating_add(1) == parts.len();
            let base: &OwnedFd = current.as_ref().unwrap_or(&*self.root_fd);
            let flags = if is_last {
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC
            } else {
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC
            };
            match openat(base, seg.as_str(), flags, Mode::empty()) {
                Ok(fd) => {
                    if !is_last {
                        current = Some(fd);
                    }
                }
                Err(Errno::LOOP) => {
                    return Err(Error::wrap("path", raw_key, "fs", Kind::SecurityViolation));
                }
                Err(Errno::NOENT) => {
                    break;
                }
                Err(Errno::NOTDIR) => {
                    if let Ok(st) = statat(base, seg.as_str(), AtFlags::SYMLINK_NOFOLLOW)
                        && FileType::from_raw_mode(st.st_mode) == FileType::Symlink
                    {
                        return Err(Error::wrap("path", raw_key, "fs", Kind::SecurityViolation));
                    }
                    break;
                }
                Err(_) => break,
            }
        }
        Ok(())
    }

    #[cfg(not(unix))]
    fn verify_no_symlink_escape(&self, raw_key: &str, parts: &[String]) -> Result<()> {
        let Ok(real_root) = std::fs::canonicalize(&self.root_path) else {
            return Ok(());
        };
        let mut check = self.root_path.clone();
        for p in parts {
            check.push(p);
            if let Ok(target) = std::fs::canonicalize(&check)
                && !target.starts_with(&real_root)
            {
                return Err(Error::wrap("path", raw_key, "fs", Kind::SecurityViolation));
            }
        }
        Ok(())
    }
}

/// Lexical `filepath.Clean`.
#[must_use]
pub fn clean_lexical(p: &Path) -> PathBuf {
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
