//! Rust port of blobkit. The port follows the order in shiro-rs
//! `docs/reengineering/BLOBKIT_SPECIFICATION.md` §5: core contract, memory + fs drivers,
//! conformance suite, then s3 + SQL registry + key + lifecycle, gdrive, the rest.
//!
//! Status: error model, object model, key validation, preconditions, exact-size reader, the
//! `Driver` contract, the memory driver and the contract suite (`testutil`).

pub mod driver;
pub mod error;
pub mod key;
pub mod object;
pub mod preconditions;
pub mod provider;
pub mod size_reader;
pub mod testutil;

pub use driver::{Driver, PermanentDeleter};
pub use error::{Error, Kind, Result, is_permanent, is_transient};
pub use object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions, Visibility, body,
};
