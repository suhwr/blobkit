//! BlobKit Rust Facade Crate.
//!
//! Re-exports [`blobkit_core`] and optional storage providers, registries, and test utilities
//! behind Cargo feature flags.

pub mod fleet;

pub use blobkit_core::*;
pub use fleet::Fleet;

#[cfg(feature = "testutil")]
pub use blobkit_testutil as testutil;

/// Storage provider implementations (full 8/8 parity: memory, fs, s3, gdrive, gcs, azure, sftp, webdav).
pub mod provider {
    pub use blobkit_core::provider::memory;
    #[cfg(feature = "fs")]
    pub use blobkit_fs as fs;
    #[cfg(feature = "s3")]
    pub use blobkit_s3 as s3;
    #[cfg(feature = "gdrive")]
    pub use blobkit_gdrive as gdrive;
    #[cfg(feature = "gcs")]
    pub use blobkit_gcs as gcs;
    #[cfg(feature = "azure")]
    pub use blobkit_azure as azure;
    #[cfg(feature = "sftp")]
    pub use blobkit_sftp as sftp;
    #[cfg(feature = "webdav")]
    pub use blobkit_webdav as webdav;
}

/// Metadata registry implementations.
pub mod store {
    pub use blobkit_core::registry::MemoryRegistry;
    #[cfg(feature = "sql")]
    pub use blobkit_sql as sql;
}
