//! The memory driver passes the full contract suite (Go `provider/memory/driver_test.go`).
#![allow(clippy::unwrap_used)]

use blobkit::provider::memory::{Config, MemoryDriver};
use blobkit::testutil::{ContractOptions, run_driver_contract};

#[tokio::test]
async fn memory_driver_passes_contract() {
    let rep = run_driver_contract(
        || MemoryDriver::new(Config::default()),
        ContractOptions::default(),
    )
    .await;
    assert_eq!(rep.ran.len(), 13, "{rep:?}");
    assert_eq!(rep.skipped, vec!["Presign"], "{rep:?}");
}
