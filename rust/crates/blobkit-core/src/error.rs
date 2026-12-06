//! Error sentinels, structured retry classification, and automatic credential sanitization.
//!
//! Upgraded from Go `errors.go` (`c54381c`):
//! - Every [`Error`] message is sanitized **at construction time** via [`sanitize_error_message`],
//!   preventing accidental leakage of tokens, private keys, query signatures, or RFC 1918 IPs
//!   even if callers inspect `error.message` directly.
//! - Structured [`RetryClass`] allows routers and clients to distinguish permanent client errors,
//!   transient infrastructure errors (with optional `retry_after`), and cancellations without
//!   relying solely on string heuristics.

use std::borrow::Cow;
use std::time::Duration;

use once_cell::sync::Lazy;
use regex::Regex;

/// The Go sentinel an error corresponds to. `Display` matches the Go sentinel message verbatim.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, thiserror::Error)]
pub enum Kind {
    #[error("blobkit: object not found")]
    ObjectNotFound,
    #[error("blobkit: bucket not found")]
    BucketNotFound,
    #[error("blobkit: invalid object key")]
    InvalidKey,
    #[error("blobkit: invalid object id")]
    InvalidId,
    #[error("blobkit: precondition failed")]
    PreconditionFailed,
    #[error("blobkit: provider unavailable")]
    ProviderUnavailable,
    #[error("blobkit: storage quota exceeded")]
    QuotaExceeded,
    #[error("blobkit: upload size exceeds maximum allowed")]
    UploadTooLarge,
    #[error("blobkit: unsupported operation")]
    UnsupportedOperation,
    #[error("blobkit: memory budget exceeded")]
    MemoryBudgetExceeded,
    #[error("blobkit: nil reader provided")]
    NilReader,
    #[error("blobkit: security violation")]
    SecurityViolation,
    #[error("blobkit: MIME type mismatch with content")]
    MimeMismatch,
    #[error("blobkit: invalid filename")]
    InvalidFilename,
    #[error("blobkit: checksum mismatch")]
    ChecksumMismatch,
    #[error("blobkit: size mismatch")]
    SizeMismatch,
    #[error("blobkit: object retention locked or legal hold active")]
    ObjectLocked,
    #[error("blobkit: upload session not found")]
    SessionNotFound,
    #[error("blobkit: upload session expired")]
    SessionExpired,
    #[error("blobkit: rate limit exceeded / throttled")]
    RateLimited,
    #[error("blobkit: permission denied")]
    PermissionDenied,
    #[error("blobkit: invalid credentials")]
    InvalidCredentials,
    #[error("blobkit: multipart invalid state transition")]
    MultipartInvalidState,
    /// Operation cancelled by the caller (Go `context.Canceled`).
    #[error("context canceled")]
    Canceled,
    /// Deadline exceeded (Go `context.DeadlineExceeded`).
    #[error("context deadline exceeded")]
    DeadlineExceeded,
    /// Anything else (driver/network error); classified by its message like Go.
    #[error("blobkit: other error")]
    Other,
}

/// Structured retry / failover classification for routers and retry policies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryClass {
    /// Client, validation, integrity, or auth error — never retry, never trip circuit breakers.
    Permanent,
    /// Infrastructure or throttling error — safe to retry with backoff or fail over.
    Transient { retry_after: Option<Duration> },
    /// Operation was cancelled by caller.
    Canceled,
    /// Unclassified error (e.g. session not found/expired, unknown internal error).
    NonRetryable,
}

/// A BlobKit error: a domain [`Kind`], an automatically sanitized message, and optional retry hint.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct Error {
    pub kind: Kind,
    pub message: String,
    pub retry_after: Option<Duration>,
}

impl Error {
    /// Constructs a new error, automatically sanitizing `message` against credential and IP leaks.
    pub fn new(kind: Kind, message: impl Into<String>) -> Self {
        let raw = message.into();
        Self {
            kind,
            message: sanitize_error_message(&raw),
            retry_after: None,
        }
    }

    /// Attaches a server-provided `Retry-After` hint (e.g. from HTTP 429/503 responses).
    #[must_use]
    pub fn with_retry_after(mut self, duration: Duration) -> Self {
        self.retry_after = Some(duration);
        self
    }

    /// Go `WrapError(op, key, provider, err)`: `blobkit: <op> key=<key>: [provider=<p>] <msg>`,
    /// preserving [`Kind`] and `retry_after` while sanitizing the resulting message.
    pub fn wrap(op: &str, key: &str, provider: &str, err: impl Into<Error>) -> Self {
        let err = err.into();
        let mut b = String::from("blobkit: ");
        if !op.is_empty() {
            b.push_str(op);
            b.push(' ');
        }
        if !key.is_empty() {
            b.push_str("key=");
            b.push_str(key);
            b.push_str(": ");
        }
        if !provider.is_empty() {
            b.push_str("[provider=");
            b.push_str(provider);
            b.push_str("] ");
        }
        b.push_str(&err.message);
        Self {
            kind: err.kind,
            message: sanitize_error_message(&b),
            retry_after: err.retry_after,
        }
    }

    /// Reports whether this error matches `kind` (Go `errors.Is(err, sentinel)`).
    #[must_use]
    pub fn is(&self, kind: Kind) -> bool {
        self.kind == kind
    }

    /// Returns the structured [`RetryClass`] for routing and retry decisions.
    #[must_use]
    pub fn retry_class(&self) -> RetryClass {
        if self.kind == Kind::Canceled {
            return RetryClass::Canceled;
        }
        if is_permanent(self) {
            return RetryClass::Permanent;
        }
        if is_transient(self) {
            return RetryClass::Transient {
                retry_after: self.retry_after,
            };
        }
        RetryClass::NonRetryable
    }
}

impl From<Kind> for Error {
    fn from(kind: Kind) -> Self {
        Self {
            kind,
            message: kind.to_string(),
            retry_after: None,
        }
    }
}

// Precompiled sanitization regexes matching Go `errors.go` + AWS access key IDs.
// Using `Option<Regex>` avoids any panic/unwrap in production code; unit tests assert all compile.
static RE_PROXY_DIAL: Lazy<Option<Regex>> =
    Lazy::new(|| Regex::new(r"proxyconnect tcp: dial tcp [0-9\.:]+: ").ok());
static RE_INTERNAL_IP: Lazy<Option<Regex>> = Lazy::new(|| {
    Regex::new(
        r"(?:dial tcp\s+)?(?:127\.0\.0\.1|10\.\d+\.\d+\.\d+|172\.(?:1[6-9]|2\d|3[01])\.\d+\.\d+|192\.168\.\d+\.\d+|\[::1\]|\[fe80:[0-9a-f:]+\]|\[(?:fc|fd)[0-9a-f:]+\])(?::\d+)?",
    )
    .ok()
});
static RE_BEARER_AUTH: Lazy<Option<Regex>> =
    Lazy::new(|| Regex::new(r"(?i)(Bearer\s+)[A-Za-z0-9\-\._~+/]+=*").ok());
static RE_BASIC_AUTH: Lazy<Option<Regex>> =
    Lazy::new(|| Regex::new(r"(?i)(Basic\s+)[A-Za-z0-9+/=]+").ok());
static RE_AUTH_HEADER: Lazy<Option<Regex>> =
    Lazy::new(|| Regex::new(r"(?i)(Authorization:\s*)[^\r\n]+").ok());
static RE_PRIVATE_KEY: Lazy<Option<Regex>> = Lazy::new(|| {
    Regex::new(r"(?s)-----BEGIN.*?PRIVATE KEY-----.*?(?:-----END.*?PRIVATE KEY-----|$)").ok()
});
static RE_SECRET_TOKEN: Lazy<Option<Regex>> = Lazy::new(|| {
    Regex::new(
        r"(?i)(token|access_token|refresh_token|api_key|apikey|secret_key|secret|client_secret|password|passwd|sig|signature|x-amz-signature|x-amz-credential|x-amz-security-token|awsaccesskeyid|x-goog-signature)=([a-zA-Z0-9_\-\.%]+)",
    )
    .ok()
});
static RE_JSON_SECRET: Lazy<Option<Regex>> = Lazy::new(|| {
    Regex::new(
        r#"(?i)"(token|access_token|refresh_token|api_key|apikey|secret_key|secret|client_secret|password|passwd|sig|signature|accessKeyId|secretAccessKey)"\s*:\s*"[^"]*""#,
    )
    .ok()
});
static RE_URL_SECRET: Lazy<Option<Regex>> = Lazy::new(|| {
    Regex::new(
        r#"(?i)([?&](?:sig|signature|token|key|api_key|apikey|x-amz-signature|x-goog-signature)=)[^&\s"']+"#,
    )
    .ok()
});
static RE_AWS_KEY_ID: Lazy<Option<Regex>> =
    Lazy::new(|| Regex::new(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b").ok());

fn replace_if_compiled<'a>(re: &Option<Regex>, input: Cow<'a, str>, rep: &str) -> Cow<'a, str> {
    match re {
        Some(r) => match r.replace_all(&input, rep) {
            Cow::Borrowed(_) => input,
            Cow::Owned(s) => Cow::Owned(s),
        },
        None => input,
    }
}

/// Strips internal proxy dials, RFC 1918 / loopback / ULA IPs, Authorization headers,
/// Bearer/Basic credentials, PEM private keys, AWS access key IDs, JSON secret fields,
/// and signed URL parameters from error strings.
#[must_use]
pub fn sanitize_error_message(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    let mut s = Cow::Borrowed(raw);
    s = replace_if_compiled(&RE_PROXY_DIAL, s, "");
    s = replace_if_compiled(&RE_INTERNAL_IP, s, "[scrubbed-address]");
    s = replace_if_compiled(&RE_BEARER_AUTH, s, "${1}[redacted]");
    s = replace_if_compiled(&RE_BASIC_AUTH, s, "${1}[redacted]");
    s = replace_if_compiled(&RE_AUTH_HEADER, s, "${1}[redacted]");
    s = replace_if_compiled(&RE_PRIVATE_KEY, s, "[redacted private key]");
    s = replace_if_compiled(&RE_SECRET_TOKEN, s, "${1}=[redacted]");
    s = replace_if_compiled(&RE_JSON_SECRET, s, r#""${1}":"[redacted]""#);
    s = replace_if_compiled(&RE_URL_SECRET, s, "${1}[redacted]");
    s = replace_if_compiled(&RE_AWS_KEY_ID, s, "[redacted]");
    s.into_owned()
}

/// Formats an error into a sanitized string (Go `FormatError`).
#[must_use]
pub fn format_error(err: &Error) -> String {
    sanitize_error_message(&err.message)
}

/// `IsPermanent` (`errors.go:278`): client/integrity/auth errors that must not be retried and
/// must not trip routers into failover.
#[must_use]
pub fn is_permanent(err: &Error) -> bool {
    use Kind::*;
    matches!(
        err.kind,
        ObjectNotFound
            | BucketNotFound
            | InvalidKey
            | InvalidId
            | InvalidFilename
            | PreconditionFailed
            | PermissionDenied
            | InvalidCredentials
            | ChecksumMismatch
            | SizeMismatch
            | UploadTooLarge
            | SecurityViolation
            | MimeMismatch
            | NilReader
            | ObjectLocked
            | UnsupportedOperation
            | MultipartInvalidState
    )
}

/// `IsTransient` (`errors.go:307`): explicit transient kinds, else substring heuristics on the
/// lower-cased message (same list and order as Go).
#[must_use]
pub fn is_transient(err: &Error) -> bool {
    if is_permanent(err) || err.kind == Kind::Canceled {
        return false;
    }
    if matches!(
        err.kind,
        Kind::ProviderUnavailable
            | Kind::RateLimited
            | Kind::DeadlineExceeded
            | Kind::QuotaExceeded
    ) {
        return true;
    }
    const HINTS: &[&str] = &[
        "connection refused",
        "connection reset",
        "broken pipe",
        "timeout",
        "temporary failure",
        "service unavailable",
        "bad gateway",
        "gateway timeout",
        "rate limit",
        "too many requests",
        "429",
        "500",
        "502",
        "503",
        "504",
        "quota exceeded",
    ];
    let msg = err.message.to_lowercase();
    HINTS.iter().any(|h| msg.contains(h))
}

#[must_use]
pub fn is_not_found(err: &Error) -> bool {
    matches!(err.kind, Kind::ObjectNotFound | Kind::BucketNotFound)
}

#[must_use]
pub fn is_precondition_failed(err: &Error) -> bool {
    err.kind == Kind::PreconditionFailed
}

#[must_use]
pub fn is_provider_unavailable(err: &Error) -> bool {
    err.kind == Kind::ProviderUnavailable
}

#[must_use]
pub fn is_quota_exceeded(err: &Error) -> bool {
    err.kind == Kind::QuotaExceeded
}

#[must_use]
pub fn is_security_violation(err: &Error) -> bool {
    matches!(err.kind, Kind::SecurityViolation | Kind::MimeMismatch)
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        // A SizeReader / InspectingBody sentinel travels through std::io::Error carrying KindBox.
        if let Some(k) = e.get_ref().and_then(|i| i.downcast_ref::<KindBox>()) {
            return k.0.into();
        }
        let kind = match e.kind() {
            std::io::ErrorKind::NotFound => Kind::ObjectNotFound,
            std::io::ErrorKind::PermissionDenied => Kind::PermissionDenied,
            std::io::ErrorKind::TimedOut => Kind::DeadlineExceeded,
            _ => Kind::Other,
        };
        Self::new(kind, e.to_string())
    }
}

/// Carries a [`Kind`] through `std::io::Error`.
#[derive(Debug)]
pub struct KindBox(pub Kind);

impl std::fmt::Display for KindBox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for KindBox {}

/// Wraps a [`Kind`] inside a `std::io::Error` so async readers can propagate domain errors.
#[must_use]
pub fn io_kind(kind: Kind) -> std::io::Error {
    std::io::Error::other(KindBox(kind))
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_sanitizer_regexes_compile() {
        assert!(RE_PROXY_DIAL.is_some());
        assert!(RE_INTERNAL_IP.is_some());
        assert!(RE_BEARER_AUTH.is_some());
        assert!(RE_BASIC_AUTH.is_some());
        assert!(RE_AUTH_HEADER.is_some());
        assert!(RE_PRIVATE_KEY.is_some());
        assert!(RE_SECRET_TOKEN.is_some());
        assert!(RE_JSON_SECRET.is_some());
        assert!(RE_URL_SECRET.is_some());
        assert!(RE_AWS_KEY_ID.is_some());
    }

    #[test]
    fn classification_matches_go() {
        assert!(is_permanent(&Kind::ObjectNotFound.into()));
        assert!(!is_transient(&Kind::ObjectNotFound.into()));
        assert!(is_transient(&Kind::RateLimited.into()));
        assert!(!is_permanent(&Kind::QuotaExceeded.into()));
        assert!(is_transient(&Kind::QuotaExceeded.into()));
        assert!(is_transient(&Error::new(
            Kind::QuotaExceeded,
            "507 insufficient storage"
        )));
        assert!(!is_permanent(&Kind::SessionNotFound.into()));
        assert!(!is_transient(&Kind::SessionNotFound.into()));
        assert!(!is_transient(&Kind::Canceled.into()));
        assert!(is_transient(&Error::new(
            Kind::Other,
            "dial tcp: Connection Refused"
        )));
        assert!(!is_transient(&Error::new(Kind::Other, "weird")));

        let rl = Error::from(Kind::RateLimited).with_retry_after(Duration::from_secs(5));
        assert_eq!(
            rl.retry_class(),
            RetryClass::Transient {
                retry_after: Some(Duration::from_secs(5))
            }
        );
        assert_eq!(
            Error::from(Kind::InvalidKey).retry_class(),
            RetryClass::Permanent
        );
        assert_eq!(
            Error::from(Kind::Canceled).retry_class(),
            RetryClass::Canceled
        );
    }

    #[test]
    fn sanitizes_secrets_and_internal_ips() {
        let cases = [
            (
                "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig",
                "eyJhbGci",
            ),
            ("Basic dXNlcjpwYXNzMTIz", "dXNlcjpwYXNzMTIz"),
            (
                "failed dial tcp 10.0.12.4:5432 connection refused",
                "10.0.12.4",
            ),
            ("connect to 127.0.0.1:9000 failed", "127.0.0.1"),
            ("connect to 192.168.1.55:443 failed", "192.168.1.55"),
            ("connect to 172.16.0.9:8080 failed", "172.16.0.9"),
            ("connect to [::1]:8080 failed", "[::1]"),
            (
                "https://s3.example.com/obj?X-Amz-Signature=deadbeef1234&foo=bar",
                "deadbeef1234",
            ),
            (
                r#"{"access_token": "ya29.supersecret", "secretAccessKey": "wJalrXUtnFEMI"}"#,
                "ya29.supersecret",
            ),
            (
                "-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEAtoken\n-----END RSA PRIVATE KEY-----",
                "MIIEpAIBAAKCAQEAtoken",
            ),
            ("aws key AKIAIOSFODNN7EXAMPLE rejected", "AKIAIOSFODNN7EXAMPLE"),
        ];

        for (raw, forbidden) in cases {
            let err = Error::new(Kind::Other, raw);
            assert!(
                !err.message.contains(forbidden),
                "leaked {forbidden:?} in {:?}",
                err.message
            );
        }
    }
}
