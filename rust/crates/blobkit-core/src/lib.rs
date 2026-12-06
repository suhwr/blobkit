//! `blobkit-core`: zero-network foundation for the BlobKit Rust rebuild.
//!
//! Provides strict type-safe primitives, automatically sanitized errors, secret wrappers,
//! exact-size streaming readers, RFC 7232 preconditions, the `Driver` contract, and the
//! reference in-memory driver.

pub mod driver;
pub mod error;
pub mod key;
pub mod object;
pub mod preconditions;
pub mod provider;
pub mod secret;
pub mod size_reader;
pub mod types;

pub use driver::{Driver, PermanentDeleter};
pub use error::{
    Error, Kind, Result, RetryClass, format_error, is_not_found, is_permanent,
    is_precondition_failed, is_provider_unavailable, is_quota_exceeded, is_security_violation,
    is_transient, sanitize_error_message,
};
pub use key::{MAX_KEY_LENGTH, ValidatedKey, escape_url_path, validate_key};
pub use object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions, Visibility, body,
};
pub use secret::SecretString;
pub use types::{ByteRange, ExpectedSize, PartNumber};
