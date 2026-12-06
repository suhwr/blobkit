//! Key validation, [`ValidatedKey`] newtype, and URL escaping (`key.go`, `url.go:EscapeURLPath`).

use std::fmt;
use std::ops::Deref;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode, utf8_percent_encode};
use serde::{Deserialize, Deserializer, Serialize};

use crate::error::{Error, Kind, Result};

/// Maximum allowed key length in bytes (`MaxKeyLength`).
pub const MAX_KEY_LENGTH: usize = 1024;

const BIDI: &[char] = &[
    '\u{200E}', '\u{200F}', '\u{202A}', '\u{202B}', '\u{202C}', '\u{202D}', '\u{202E}', '\u{2066}',
    '\u{2067}', '\u{2068}', '\u{2069}',
];
/// Fullwidth dot, slash, ideographic stop, fullwidth backslash.
const LOOKALIKE: &[char] = &['\u{ff0e}', '\u{ff0f}', '\u{3002}', '\u{ff3c}'];

fn has_control(s: &[u8]) -> bool {
    s.iter().any(|b| *b < 0x20 || *b == 0x7f)
}

fn check_segments(k: &str) -> std::result::Result<(), Kind> {
    let normalized = k.replace('\\', "/");
    if normalized
        .split('/')
        .any(|seg| matches!(seg.trim(), "." | ".."))
    {
        return Err(Kind::SecurityViolation);
    }
    Ok(())
}

/// Go `url.PathUnescape`: fails on `%` not followed by two hex digits. Works on bytes, like Go
/// (the result need not be UTF-8). Zero direct indexing.
fn path_unescape(s: &[u8]) -> std::result::Result<Vec<u8>, Kind> {
    let mut i = 0;
    while let Some(&b) = s.get(i) {
        if b == b'%' {
            let next1 = i.checked_add(1).and_then(|idx| s.get(idx));
            let next2 = i.checked_add(2).and_then(|idx| s.get(idx));
            if !next1.is_some_and(u8::is_ascii_hexdigit)
                || !next2.is_some_and(u8::is_ascii_hexdigit)
            {
                return Err(Kind::SecurityViolation);
            }
            i = i.saturating_add(3);
        } else {
            i = i.saturating_add(1);
        }
    }
    Ok(percent_decode(s).collect())
}

/// Validates a raw storage key against all BlobKit traversal, control character, bidi override,
/// lookalike punctuation, and 3-layer recursive percent-encoding defenses (Go `ValidateKey`).
pub fn validate_key(key: &str) -> std::result::Result<(), Kind> {
    if key.trim().is_empty() || key.len() > MAX_KEY_LENGTH {
        return Err(Kind::InvalidKey);
    }
    if has_control(key.as_bytes()) {
        return Err(Kind::SecurityViolation);
    }
    if key
        .chars()
        .any(|c| BIDI.contains(&c) || LOOKALIKE.contains(&c))
    {
        return Err(Kind::SecurityViolation);
    }
    if key.starts_with('/') || key.starts_with('\\') {
        return Err(Kind::SecurityViolation);
    }
    check_segments(key)?;
    let mut current = key.as_bytes().to_vec();
    for _ in 0..3 {
        if !current.contains(&b'%') {
            break;
        }
        let unescaped = path_unescape(&current)?;
        if unescaped == current {
            break;
        }
        if has_control(&unescaped) || unescaped.first().is_some_and(|b| *b == b'/' || *b == b'\\') {
            return Err(Kind::SecurityViolation);
        }
        check_segments(&String::from_utf8_lossy(&unescaped))?;
        current = unescaped;
    }
    Ok(())
}

/// A storage key guaranteed at the type level to have passed [`validate_key`].
///
/// Internal drivers and path confinement helpers accept `&ValidatedKey` so an unvalidated
/// raw string cannot slip past security boundaries.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct ValidatedKey(String);

impl ValidatedKey {
    /// Parses and validates a raw storage key.
    pub fn parse(raw: impl Into<String>) -> Result<Self> {
        let s = raw.into();
        validate_key(&s).map_err(Error::from)?;
        Ok(Self(s))
    }

    /// Returns the underlying validated key string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Consumes the wrapper and returns the inner `String`.
    #[must_use]
    pub fn into_inner(self) -> String {
        self.0
    }

    /// Returns the URL-escaped path representation of this key.
    #[must_use]
    pub fn escape_url_path(&self) -> String {
        escape_url_path(&self.0)
    }
}

impl Deref for ValidatedKey {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<str> for ValidatedKey {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ValidatedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for ValidatedKey {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        Self::parse(value)
    }
}

impl TryFrom<&str> for ValidatedKey {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

impl<'de> Deserialize<'de> for ValidatedKey {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::parse(raw).map_err(serde::de::Error::custom)
    }
}

/// Characters Go `url.PathEscape` leaves alone: unreserved plus `$&+,:;=@` (and not `/`).
const PATH_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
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

/// Go `EscapeURLPath`: escape each segment, keep `/`.
#[must_use]
pub fn escape_url_path(key: &str) -> String {
    let clean = key.trim_start_matches('/');
    clean
        .split('/')
        .map(|p| utf8_percent_encode(p, PATH_SEGMENT).to_string())
        .collect::<Vec<_>>()
        .join("/")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_like_go() {
        for ok in [
            "a.txt",
            "groups/2026/01/02/0190-x.webp",
            "a%20b",
            "dir/.hidden",
            "x..y",
            "a/%2Fb",
            "%ff",
        ] {
            assert_eq!(validate_key(ok), Ok(()), "{ok}");
            assert!(ValidatedKey::parse(ok).is_ok());
        }
        assert_eq!(validate_key(""), Err(Kind::InvalidKey));
        assert_eq!(validate_key("   "), Err(Kind::InvalidKey));
        assert_eq!(validate_key(&"a".repeat(1025)), Err(Kind::InvalidKey));
        for bad in [
            "../secret.txt",
            "../../etc/passwd",
            "/root/file.txt",
            "contract/../../escape.txt",
            "\\x",
            "a\\..\\b",
            "a\nb",
            "a\u{202E}b",
            "a\u{ff0f}b",
            "%2e%2e/x",
            "%252e%252e/x",
            "%zz",
            "a/%00",
        ] {
            assert_eq!(validate_key(bad), Err(Kind::SecurityViolation), "{bad:?}");
            assert!(ValidatedKey::parse(bad).is_err());
        }
    }

    #[test]
    fn escape_like_go() {
        assert_eq!(
            escape_url_path("/a b/c+d/é?.txt"),
            "a%20b/c+d/%C3%A9%3F.txt"
        );
        assert_eq!(escape_url_path(""), "");
    }

    #[test]
    fn serde_rejects_invalid_key() {
        let ok: ValidatedKey = serde_json::from_str("\"a/b.txt\"").unwrap();
        assert_eq!(ok.as_str(), "a/b.txt");
        let err = serde_json::from_str::<ValidatedKey>("\"../evil\"");
        assert!(err.is_err());
    }
}
