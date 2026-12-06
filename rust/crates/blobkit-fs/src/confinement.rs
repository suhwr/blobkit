//! Kernel-enforced TOCTOU-resistant POSIX filesystem confinement.
//!
//! Instead of relying purely on `canonicalize()` followed by a separate `open()` (which suffers
//! from a Time-Of-Check-to-Time-Of-Use symlink race), on Unix we hold an `OwnedFd` to the
//! canonical root directory and walk every path segment relative to that descriptor with
//! `O_NOFOLLOW | O_DIRECTORY | O_CLOEXEC`. Any symlink component anywhere along the path
//! immediately triggers `ELOOP` and is rejected with [`Kind::SecurityViolation`].

use std::path::{Component, Path, PathBuf};

use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::key::ValidatedKey;

#[cfg(unix)]
use rustix::fs::{Mode, OFlags, mkdirat, openat};
#[cfg(unix)]
use rustix::io::Errno;
#[cfg(unix)]
use std::os::fd::OwnedFd;

/// Confined root handle anchored to a validated canonical root directory.
#[derive(Debug)]
pub struct ConfinedRoot {
    root_path: PathBuf,
    staging_dir: String,
    #[cfg(unix)]
    root_fd: OwnedFd,
}

impl ConfinedRoot {
    /// Opens a directory descriptor anchored at `root_path`.
    pub fn open(root_path: PathBuf, staging_dir: String) -> Result<Self> {
        #[cfg(unix)]
        let root_fd = openat(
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
        })?;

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

    /// Opens an existing object file for reading without following symlinks on ANY component
    /// (TOCTOU-resistant on Unix via `openat` + `O_NOFOLLOW`).
    #[cfg(unix)]
    pub fn open_file_read(&self, key: &ValidatedKey) -> Result<std::fs::File> {
        let parts = self.relative_components(key)?;
        let (file_name, dirs) = parts
            .split_last()
            .ok_or_else(|| Error::wrap("get", key.as_str(), "fs", Kind::SecurityViolation))?;
        let parent_fd = self.walk_existing_dirs(key.as_str(), dirs)?;
        let dir_ref: &OwnedFd = parent_fd.as_ref().unwrap_or(&self.root_fd);
        match openat(
            dir_ref,
            file_name.as_str(),
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => Ok(std::fs::File::from(fd)),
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
    pub fn open_file_read(&self, key: &ValidatedKey) -> Result<std::fs::File> {
        let path = self.resolve_path(key)?;
        std::fs::File::open(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                Error::wrap("get", key.as_str(), "fs", Kind::ObjectNotFound)
            } else {
                Error::wrap("get", key.as_str(), "fs", e)
            }
        })
    }

    /// Creates all parent directories for `key` component-by-component using `mkdirat` +
    /// `openat(O_DIRECTORY | O_NOFOLLOW)`, rejecting any symlink component along the way.
    #[cfg(unix)]
    pub fn ensure_parent_dirs(&self, key: &ValidatedKey, dir_mode: u32) -> Result<PathBuf> {
        let parts = self.relative_components(key)?;
        let (_, dirs) = parts
            .split_last()
            .ok_or_else(|| Error::wrap("put", key.as_str(), "fs", Kind::SecurityViolation))?;
        let mode = Mode::from_bits_truncate(dir_mode);
        let mut current: Option<OwnedFd> = None;
        for seg in dirs {
            let base: &OwnedFd = current.as_ref().unwrap_or(&self.root_fd);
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
        // Also verify target itself (if it already exists) is not a symlink.
        let mut full = self.root_path.clone();
        for p in &parts {
            full.push(p);
        }
        if let Ok(meta) = std::fs::symlink_metadata(&full)
            && meta.file_type().is_symlink()
        {
            return Err(Error::wrap("put", key.as_str(), "fs", Kind::SecurityViolation));
        }
        Ok(full)
    }

    #[cfg(not(unix))]
    pub fn ensure_parent_dirs(&self, key: &ValidatedKey, _dir_mode: u32) -> Result<PathBuf> {
        let full = self.resolve_path(key)?;
        if let Some(parent) = full.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| Error::wrap("put", key.as_str(), "fs", e))?;
        }
        Ok(full)
    }

    #[cfg(unix)]
    fn walk_existing_dirs(&self, raw_key: &str, dirs: &[String]) -> Result<Option<OwnedFd>> {
        let mut current: Option<OwnedFd> = None;
        for seg in dirs {
            let base: &OwnedFd = current.as_ref().unwrap_or(&self.root_fd);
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
    /// caught even when leaf files don't exist yet (e.g. before `put` or `resolve_url`).
    #[cfg(unix)]
    fn verify_no_symlink_escape(&self, raw_key: &str, parts: &[String]) -> Result<()> {
        let mut current: Option<OwnedFd> = None;
        for (idx, seg) in parts.iter().enumerate() {
            let is_last = idx.saturating_add(1) == parts.len();
            let base: &OwnedFd = current.as_ref().unwrap_or(&self.root_fd);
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
                    // Component doesn't exist yet; stop checking deeper components.
                    break;
                }
                Err(Errno::NOTDIR) => {
                    // Existing intermediate entry might be a symlink to a file or a regular file.
                    let mut check_path = self.root_path.clone();
                    for p in parts.get(..=idx).unwrap_or(&[]) {
                        check_path.push(p);
                    }
                    if let Ok(md) = std::fs::symlink_metadata(&check_path)
                        && md.file_type().is_symlink()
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
