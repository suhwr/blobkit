//! Key generators (`key/generator.go`, `key/default.go`).
//!
//! Produces Go-compatible object IDs (UUIDv7) and physical storage keys while returning a
//! type-safe [`ValidatedKey`] directly.

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};

use crate::error::Result;
use crate::key::ValidatedKey;

/// Generates a time-sortable canonical UUIDv7 string (Go `key.NewObjectID`).
#[must_use]
pub fn new_object_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

/// Contextual input for a [`KeyGenerator`].
#[derive(Debug, Clone, Default)]
pub struct KeyInput {
    pub id: String,
    pub namespace: String,
    pub filename: String,
    pub ext: String,
    pub created_at: Option<DateTime<Utc>>,
}

/// Strategy for generating physical object storage keys.
pub trait KeyGenerator: Send + Sync {
    fn generate(&self, input: &KeyInput) -> Result<ValidatedKey>;
}

/// Cleans path delimiters, resolves relative dots lexically, and trims leading slashes
/// (Go `key.Sanitize`).
#[must_use]
pub fn sanitize_key_path(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    let normalized = raw.replace('\\', "/");
    let mut stack: Vec<&str> = Vec::new();
    for seg in normalized.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                let _ = stack.pop();
            }
            s => stack.push(s),
        }
    }
    stack.join("/")
}

/// Go `filepath.Ext` semantics: returns the suffix starting at the last `.` in the final path
/// element (including dotfiles such as `".gitignore"` and trailing dots such as `"file."`).
#[must_use]
pub(crate) fn go_filepath_ext(path: &str) -> &str {
    let bytes = path.as_bytes();
    let mut i = bytes.len();
    while i > 0 {
        i -= 1;
        match bytes.get(i) {
            Some(b'/' | b'\\') => return "",
            Some(b'.') => return path.get(i..).unwrap_or(""),
            _ => {}
        }
    }
    ""
}

/// Normalizes a file extension to lowercase dot-prefixed form (e.g. `".jpg"`), matching Go
/// `key.NormalizeExtension`.
#[must_use]
pub fn normalize_extension(filename: &str, explicit_ext: &str) -> String {
    let raw = if !explicit_ext.is_empty() {
        explicit_ext
    } else if !filename.is_empty() {
        go_filepath_ext(filename)
    } else {
        ""
    };
    if raw.is_empty() {
        return String::new();
    }
    let lowered = raw.trim().to_lowercase();
    if lowered.starts_with('.') {
        lowered
    } else {
        format!(".{lowered}")
    }
}

fn resolve_id(input: &KeyInput) -> String {
    if input.id.is_empty() {
        new_object_id()
    } else {
        input.id.clone()
    }
}

/// Formats keys as `[namespace/]<id><ext>` (Go `UUIDv7Generator`).
#[derive(Debug, Clone, Copy, Default)]
pub struct UuidV7Generator;

impl KeyGenerator for UuidV7Generator {
    fn generate(&self, input: &KeyInput) -> Result<ValidatedKey> {
        let id = resolve_id(input);
        let ext = normalize_extension(&input.filename, &input.ext);
        let file = format!("{id}{ext}");
        let raw = if input.namespace.is_empty() {
            file
        } else {
            format!("{}/{file}", input.namespace)
        };
        ValidatedKey::parse(sanitize_key_path(&raw))
    }
}

/// Formats keys with a UTC date hierarchy: `[namespace/]<YYYY>/<MM>/<DD>/<id><ext>`
/// (Go `DatePrefixGenerator`).
#[derive(Debug, Clone, Copy, Default)]
pub struct DatePrefixGenerator;

impl KeyGenerator for DatePrefixGenerator {
    fn generate(&self, input: &KeyInput) -> Result<ValidatedKey> {
        let id = resolve_id(input);
        let ext = normalize_extension(&input.filename, &input.ext);
        let file = format!("{id}{ext}");
        let ts = input.created_at.unwrap_or_else(Utc::now);
        let date_part = ts.format("%Y/%m/%d");
        let raw = if input.namespace.is_empty() {
            format!("{date_part}/{file}")
        } else {
            format!("{}/{date_part}/{file}", input.namespace)
        };
        ValidatedKey::parse(sanitize_key_path(&raw))
    }
}

/// Shards keys across 2-character SHA-256 hex prefix subdirectories:
/// `[namespace/]<shard1>/<shard2>/<id><ext>` (Go `HashShardedGenerator`).
#[derive(Debug, Clone, Copy)]
pub struct HashShardedGenerator {
    depth: usize,
}

impl HashShardedGenerator {
    #[must_use]
    pub fn new(depth: usize) -> Self {
        let clamped = if depth == 0 { 2 } else { depth.min(4) };
        Self { depth: clamped }
    }
}

impl Default for HashShardedGenerator {
    fn default() -> Self {
        Self { depth: 2 }
    }
}

impl KeyGenerator for HashShardedGenerator {
    fn generate(&self, input: &KeyInput) -> Result<ValidatedKey> {
        let id = resolve_id(input);
        let ext = normalize_extension(&input.filename, &input.ext);
        let file = format!("{id}{ext}");
        let hash_hex = hex::encode(Sha256::digest(id.as_bytes()));
        let mut parts = Vec::with_capacity(self.depth.saturating_add(2));
        if !input.namespace.is_empty() {
            parts.push(input.namespace.as_str());
        }
        for i in 0..self.depth {
            let start = i.saturating_mul(2);
            let end = start.saturating_add(2);
            if let Some(shard) = hash_hex.get(start..end) {
                parts.push(shard);
            }
        }
        parts.push(file.as_str());
        ValidatedKey::parse(sanitize_key_path(&parts.join("/")))
    }
}

/// Adapts any closure into a [`KeyGenerator`].
pub struct FnGenerator<F>(pub F);

impl<F> KeyGenerator for FnGenerator<F>
where
    F: Fn(&KeyInput) -> Result<ValidatedKey> + Send + Sync,
{
    fn generate(&self, input: &KeyInput) -> Result<ValidatedKey> {
        (self.0)(input)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn generators_match_go_format() {
        let ts = Utc.with_ymd_and_hms(2026, 1, 2, 12, 0, 0).unwrap();
        let input = KeyInput {
            id: "01934b6e-7c3a-7d2e-9f10-aabbccddeeff".into(),
            namespace: "avatars".into(),
            filename: "Photo.WEBP".into(),
            ext: String::new(),
            created_at: Some(ts),
        };
        assert_eq!(
            UuidV7Generator.generate(&input).unwrap().as_str(),
            "avatars/01934b6e-7c3a-7d2e-9f10-aabbccddeeff.webp"
        );
        assert_eq!(
            DatePrefixGenerator.generate(&input).unwrap().as_str(),
            "avatars/2026/01/02/01934b6e-7c3a-7d2e-9f10-aabbccddeeff.webp"
        );
        let sharded = HashShardedGenerator::new(2).generate(&input).unwrap();
        let segs: Vec<_> = sharded.as_str().split('/').collect();
        assert_eq!(segs.len(), 4);
        assert_eq!(segs[0], "avatars");
        assert_eq!(segs[1].len(), 2);
        assert_eq!(segs[2].len(), 2);
        assert_eq!(segs[3], "01934b6e-7c3a-7d2e-9f10-aabbccddeeff.webp");
    }

    #[test]
    fn sanitize_and_extension_helpers() {
        assert_eq!(sanitize_key_path("/a/b/../c\\d"), "a/c/d");
        assert_eq!(sanitize_key_path("."), "");
        assert_eq!(normalize_extension("file.PNG", ""), ".png");
        assert_eq!(normalize_extension("file.png", "JPG"), ".jpg");
        assert_eq!(normalize_extension("noext", ""), "");
    }
}
