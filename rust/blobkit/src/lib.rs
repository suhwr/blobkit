//! BlobKit Rust Facade Crate.
//!
//! Re-exports [`blobkit_core`] and optional storage providers, registries, and test utilities
//! behind Cargo feature flags.

pub use blobkit_core::{
    Body, ByteRange, Capability, CompletedPart, Driver, Error, ExpectedSize, GetOptions, Kind,
    LifecycleState, ListOptions, ListResult, MAX_KEY_LENGTH, Object, ObjectReader, PartNumber,
    PermanentDeleter, PresignOptions, PresignedUrl, PutOptions, Result, RetryClass, SecretString,
    ValidatedKey, Visibility, body, driver, error, escape_url_path, format_error, is_not_found,
    is_permanent, is_precondition_failed, is_provider_unavailable, is_quota_exceeded,
    is_security_violation, is_transient, key, object, preconditions, sanitize_error_message,
    secret, size_reader, types, validate_key,
};

#[cfg(feature = "testutil")]
pub use blobkit_testutil as testutil;

/// Storage provider implementations.
pub mod provider {
    pub use blobkit_core::provider::memory;
    #[cfg(feature = "fs")]
    pub use blobkit_fs as fs;
}
