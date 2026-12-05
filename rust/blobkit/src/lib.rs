//! Rust port of blobkit. The port follows the order in shiro-rs
//! `docs/reengineering/BLOBKIT_SPECIFICATION.md` §5: core contract, memory + fs drivers,
//! conformance suite, then s3 + SQL registry + key + lifecycle, gdrive, the rest.
//!
//! Status: error model only (Phase 4 skeleton).

pub mod error;

pub use error::{Error, Kind, is_permanent, is_transient};
