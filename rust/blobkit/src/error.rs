//! Error sentinels and classification, ported from `errors.go` (Go commit c54381c).

/// The Go sentinel an error corresponds to. `Display` is the Go sentinel message.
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

/// A blobkit error: a kind plus a (sanitized) message from the operation.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct Error {
    pub kind: Kind,
    pub message: String,
}

impl Error {
    pub fn new(kind: Kind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

impl From<Kind> for Error {
    fn from(kind: Kind) -> Self {
        Self {
            kind,
            message: kind.to_string(),
        }
    }
}

/// `IsPermanent` (`errors.go:278`): client/integrity/auth errors that must not be retried and
/// must not trip routers into failover.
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
pub fn is_transient(err: &Error) -> bool {
    if is_permanent(err) || err.kind == Kind::Canceled {
        return false;
    }
    if matches!(
        err.kind,
        Kind::ProviderUnavailable | Kind::RateLimited | Kind::DeadlineExceeded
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classification_matches_go() {
        assert!(is_permanent(&Kind::ObjectNotFound.into()));
        assert!(!is_transient(&Kind::ObjectNotFound.into()));
        assert!(is_transient(&Kind::RateLimited.into()));
        // QuotaExceeded is not permanent; its message makes it transient (Go behavior).
        assert!(!is_permanent(&Kind::QuotaExceeded.into()));
        assert!(is_transient(&Kind::QuotaExceeded.into()));
        // Session errors are neither.
        assert!(!is_permanent(&Kind::SessionNotFound.into()));
        assert!(!is_transient(&Kind::SessionNotFound.into()));
        assert!(!is_transient(&Kind::Canceled.into()));
        assert!(is_transient(&Error::new(
            Kind::Other,
            "dial tcp: Connection Refused"
        )));
        assert!(!is_transient(&Error::new(Kind::Other, "weird")));
    }
}
