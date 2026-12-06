//! BlobKit Rust Facade Crate.
//!
//! Re-exports [`blobkit_core`] and optional storage providers, registries, and test utilities
//! behind Cargo feature flags.

pub use blobkit_core::*;

#[cfg(feature = "testutil")]
pub use blobkit_testutil as testutil;

/// Storage provider implementations.
pub mod provider {
    pub use blobkit_core::provider::memory;
    #[cfg(feature = "fs")]
    pub use blobkit_fs as fs;
}

/// Metadata registry implementations.
pub mod store {
    pub use blobkit_core::registry::MemoryRegistry;
    #[cfg(feature = "sql")]
    pub use blobkit_sql as sql;
}
