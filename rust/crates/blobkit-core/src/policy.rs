//! Upload security policies, filename sanitization, and HTTP header injection defense
//! (`policy.go`, `policy/policy.go`).

use std::path::Path;

use crate::error::{Error, Kind, Result};
use crate::types::ExpectedSize;

/// Default maximum client-facing filename length (Go `DefaultMaxFilenameLength`).
pub const DEFAULT_MAX_FILENAME_LENGTH: usize = 255;

/// Input metadata validated against a [`Policy`].
#[derive(Debug, Clone, Default)]
pub struct ValidationInput<'a> {
    pub namespace: &'a str,
    pub filename: &'a str,
    pub content_type: &'a str,
    pub expected_size: ExpectedSize,
}

/// Upload security constraints, MIME/extension allowlists & denylists, and size boundaries.
#[derive(Debug, Clone, Default)]
pub struct Policy {
    pub allowed_mimes: Vec<String>,
    pub denied_mimes: Vec<String>,
    pub allowed_extensions: Vec<String>,
    pub denied_extensions: Vec<String>,
    /// Maximum allowed object size in bytes (`None` or `Some(0)` means unlimited).
    pub max_object_size: Option<u64>,
    /// Minimum required object size in bytes.
    pub min_object_size: Option<u64>,
    /// Maximum filename length (defaults to [`DEFAULT_MAX_FILENAME_LENGTH`]).
    pub max_filename_length: Option<usize>,
    /// Reject deceptive mismatches (e.g. `.jpg` filename with `text/html` or executable payload).
    pub disallow_mime_mismatch: bool,
}

impl Policy {
    /// Validates upload parameters against all configured rules.
    pub fn validate(&self, input: &ValidationInput<'_>) -> Result<()> {
        let max_len = self
            .max_filename_length
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_MAX_FILENAME_LENGTH);

        // 1. Filename checks
        if !input.filename.is_empty() {
            if input.filename.len() > max_len {
                return Err(Error::new(
                    Kind::InvalidFilename,
                    format!("filename exceeds maximum length of {max_len}"),
                ));
            }
            if input
                .filename
                .bytes()
                .any(|b| b < 0x20 || b == 0x7f)
            {
                return Err(Error::new(
                    Kind::SecurityViolation,
                    "filename contains control characters or null bytes",
                ));
            }
            if input.filename.contains("..") {
                return Err(Error::new(
                    Kind::SecurityViolation,
                    "path traversal detected in filename",
                ));
            }
        }

        // 2. Size boundaries (when declared)
        if let ExpectedSize::Exact(size) = input.expected_size {
            if let Some(max) = self.max_object_size
                && max > 0
                && size > max
            {
                return Err(Error::new(
                    Kind::UploadTooLarge,
                    format!("size {size} exceeds policy limit {max}"),
                ));
            }
            if let Some(min) = self.min_object_size
                && min > 0
                && size < min
            {
                return Err(Error::new(
                    Kind::SecurityViolation,
                    format!("size {size} is below minimum required {min}"),
                ));
            }
        }

        // 3. Extension policy
        if !input.filename.is_empty() {
            let ext = Path::new(input.filename)
                .extension()
                .map(|e| format!(".{}", e.to_string_lossy().to_ascii_lowercase()))
                .unwrap_or_default();

            if !self.denied_extensions.is_empty()
                && self
                    .denied_extensions
                    .iter()
                    .any(|d| ext.eq_ignore_ascii_case(d))
            {
                return Err(Error::new(
                    Kind::SecurityViolation,
                    format!("file extension {ext:?} is forbidden by security policy"),
                ));
            }

            if !self.allowed_extensions.is_empty()
                && !self
                    .allowed_extensions
                    .iter()
                    .any(|a| ext.eq_ignore_ascii_case(a))
            {
                return Err(Error::new(
                    Kind::SecurityViolation,
                    format!("file extension {ext:?} is not in allowed extensions list"),
                ));
            }
        }

        // 4. MIME type policy
        if !input.content_type.is_empty() {
            let clean = input
                .content_type
                .split(';')
                .next()
                .unwrap_or(input.content_type)
                .trim()
                .to_ascii_lowercase();

            if !self.denied_mimes.is_empty()
                && self.denied_mimes.iter().any(|d| match_mime(&clean, d))
            {
                return Err(Error::new(
                    Kind::SecurityViolation,
                    format!("MIME type {clean:?} is denied by policy"),
                ));
            }

            if !self.allowed_mimes.is_empty()
                && !self.allowed_mimes.iter().any(|a| match_mime(&clean, a))
            {
                return Err(Error::new(
                    Kind::SecurityViolation,
                    format!("MIME type {clean:?} is not allowed by policy"),
                ));
            }

            // 5. Deceptive MIME / extension mismatch check
            if self.disallow_mime_mismatch && !input.filename.is_empty() {
                check_mime_mismatch(input.filename, &clean)?;
            }
        }

        Ok(())
    }
}

/// Removes directory components, null bytes, CRLF, and control characters from a filename.
#[must_use]
pub fn sanitize_filename(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    let slash_norm = raw.replace('\\', "/");
    let base = slash_norm
        .rsplit('/')
        .next()
        .unwrap_or(&slash_norm);
    let cleaned: String = base
        .chars()
        .filter(|&c| {
            let code = c as u32;
            code >= 0x20 && code != 0x7f
        })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() || matches!(trimmed, "." | ".." | "/") {
        return String::new();
    }
    trimmed.to_owned()
}

/// Strips null bytes and replaces CRLF with spaces to prevent HTTP header injection.
#[must_use]
pub fn sanitize_header(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    raw.chars()
        .filter(|&c| c != '\0')
        .map(|c| if c == '\r' || c == '\n' { ' ' } else { c })
        .collect()
}

fn match_mime(actual: &str, pattern: &str) -> bool {
    let pat = pattern.trim().to_ascii_lowercase();
    if pat == "*/*" || pat == "*" {
        return true;
    }
    if let Some(prefix) = pat.strip_suffix("/*") {
        return actual
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'));
    }
    actual == pat
}

fn check_mime_mismatch(filename: &str, mime: &str) -> Result<()> {
    let ext = Path::new(filename)
        .extension()
        .map(|e| format!(".{}", e.to_string_lossy().to_ascii_lowercase()))
        .unwrap_or_default();
    if ext.is_empty() {
        return Ok(());
    }
    if matches!(ext.as_str(), ".jpg" | ".jpeg" | ".png" | ".webp" | ".gif")
        && (mime.starts_with("text/html")
            || mime.contains("x-dosexec")
            || mime.contains("x-sh")
            || mime.contains("x-elf"))
    {
        return Err(Error::new(
            Kind::MimeMismatch,
            format!("image extension {ext:?} conflicts with payload type {mime:?}"),
        ));
    }
    if matches!(ext.as_str(), ".mp3" | ".ogg" | ".wav")
        && (mime.starts_with("text/")
            || mime.contains("x-dosexec")
            || mime.contains("x-elf"))
    {
        return Err(Error::new(
            Kind::MimeMismatch,
            format!("audio extension {ext:?} conflicts with payload type {mime:?}"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_enforces_size_ext_mime_and_mismatch() {
        let policy = Policy {
            allowed_mimes: vec!["image/*".into(), "audio/*".into()],
            denied_extensions: vec![".exe".into(), ".sh".into()],
            max_object_size: Some(1024),
            min_object_size: Some(4),
            disallow_mime_mismatch: true,
            ..Policy::default()
        };

        assert!(policy
            .validate(&ValidationInput {
                filename: "avatar.png",
                content_type: "image/png",
                expected_size: ExpectedSize::Exact(100),
                ..ValidationInput::default()
            })
            .is_ok());

        assert_eq!(
            policy
                .validate(&ValidationInput {
                    filename: "big.png",
                    content_type: "image/png",
                    expected_size: ExpectedSize::Exact(2000),
                    ..ValidationInput::default()
                })
                .unwrap_err()
                .kind,
            Kind::UploadTooLarge
        );

        assert_eq!(
            policy
                .validate(&ValidationInput {
                    filename: "payload.sh",
                    content_type: "image/png",
                    expected_size: ExpectedSize::Exact(10),
                    ..ValidationInput::default()
                })
                .unwrap_err()
                .kind,
            Kind::SecurityViolation
        );

        assert_eq!(
            Policy {
                disallow_mime_mismatch: true,
                ..Policy::default()
            }
            .validate(&ValidationInput {
                filename: "xss.png",
                content_type: "text/html",
                expected_size: ExpectedSize::Exact(20),
                ..ValidationInput::default()
            })
            .unwrap_err()
            .kind,
            Kind::MimeMismatch
        );
    }

    #[test]
    fn sanitizes_filenames_and_headers() {
        assert_eq!(sanitize_filename("../../evil/photo.jpg\r\n"), "photo.jpg");
        assert_eq!(sanitize_filename(".."), "");
        assert_eq!(
            sanitize_header("inline; filename=a.txt\r\nX-Injected: 1"),
            "inline; filename=a.txt  X-Injected: 1"
        );
    }
}
