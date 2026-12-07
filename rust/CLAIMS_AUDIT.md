# BlobKit Rust Rebuild — Comprehensive Claims & Safety Audit

This document audits every technical claim from the original Go specification (`../docs/claims_audit.md`, `CLM-001`..`CLM-015`) against the Rust rebuild (`branch: rust-rebuild`), **plus** the 7 new Rust-enforced memory, type, OS-kernel, and concurrency safety guarantees (`CLM-016`..`CLM-022`).

---

## 1. Classification Taxonomy

- **PROVEN**: Verified by automated contract, property, fuzz, or static verification tests in this workspace.
- **CONDITIONALLY TRUE**: Holds under specific OS, filesystem, or remote server capabilities.
- **PARTIALLY PROVEN**: Verified for single-node / non-transactional dual-write failure modes; bounded by CAP theorem across independent metadata & object stores.
- **FALSE / WEAKENED**: Explicitly downgraded rather than overclaimed.

---

## 2. Go Parity Claims Matrix (`CLM-001`..`CLM-015`)

| Claim ID | Claimed Statement | Rust Crate / Module | Classification | Verification Evidence |
|:---:|---|---|:---:|---|
| **CLM-001** | Atomic file replacement on overwrite | `blobkit-fs` (`confinement.rs`, `lib.rs`) | **PROVEN** | Staged inside confined parent dir FD via `openat(O_CREAT \| O_EXCL \| O_NOFOLLOW)`, durably flushed (`f.sync_all()`), swapped via `renameat`, and parent directory synced (`fsync`). Verified by `tests/fs_contract.rs` (13/13) and `tests/differential.rs`. |
| **CLM-002** | Remote atomic file writes | `blobkit-sftp` (`src/lib.rs`) | **CONDITIONALLY TRUE** | Staged in `.tmp_<uuid>_<name>` then renamed via `SftpTransport::rename`. Verified via in-process `LocalFsSftpTransport` (`crates/blobkit-sftp/tests/sftp_contract.rs` 12/13); live `OpenSshTransport` atomicity depends on remote POSIX rename support. |
| **CLM-003** | Atomic multipart commit | `blobkit-azure` (`src/lib.rs`) | **PROVEN** | All staged blocks committed atomically via `PUT ?comp=blocklist` (including auto-streaming `put` above `max_single_put_bytes`). Verified by `crates/blobkit-azure/tests/azure_contract.rs` (14/14). |
| **CLM-004** | Atomic multi-key batch deletion | `blobkit-core` (`driver.rs`, `client/delete.rs`), all drivers | **FALSE / WEAKENED** | Cloud batch delete is not an ACID transaction; `Driver::delete_batch` & `PermanentDeleter::permanent_delete_batch` return `BatchDeleteOutcome { deleted, error }` preserving partial deletions alongside aggregated errors. Verified by `Contract_BatchDelete` across all 8 drivers. |
| **CLM-005** | Idempotent object deletion | All 8 drivers (`memory`, `fs`, `s3`, `gdrive`, `gcs`, `azure`, `sftp`, `webdav`) | **PROVEN** | Deleting a non-existent or already-deleted key returns `Ok(())`. Verified by `Contract_DeleteIdempotent` across all 8 drivers. |
| **CLM-006** | Concurrency & data-race safety | Entire workspace (`unsafe_code = "forbid"`) | **PROVEN** | Enforced statically by Rust's `Send`/`Sync` borrow checker + zero `unsafe` code (`tests/governance_and_perf.rs::workspace_contains_zero_unsafe_code_and_forbids_unsafe_in_manifest`). |
| **CLM-007** | Cache stampede suppression | `blobkit-core` (`singleflight.rs`, `client/get.rs`) | **PROVEN** | Generic cancellation-safe `Singleflight<K, V>` collapses concurrent misses to 1 backend call. Verified by `tests/client_lifecycle.rs` (20-way) & `tests/governance_and_perf.rs` (50-way + mid-flight caller cancellation). |
| **CLM-008** | Cancellation safety & partial stream abort | All 8 drivers + `blobkit-core` (`PendingPutGuard`, `BucketWriter`) + `blobkit-fs` (`ConfinedTempGuard`) + `blobkit-s3` (`S3MultipartAbortGuard`) | **PROVEN** | Dropping a `Client::put`, `Driver::put`, or `BucketWriter` (without `finish()`) triggers RAII `Drop` cleanup (deletes physical blob, marks `Pending` row `Aborted`, aborts auto-multipart upload / writer task, unlinks temp files via `unlinkat`). Verified by `Contract_ContextCancellation` (8/8 drivers), `tests/client_lifecycle.rs`, and `tests/parity_upgrades.rs`. |
| **CLM-009** | Dual-write registry & storage consistency | `blobkit-core` (`client/put.rs`, `client/get.rs`, `client/delete.rs`, `client/reconcile.rs`) | **PARTIALLY PROVEN** | 2-phase commit (`Pending` → `driver.put` → optional `VerifyIntegrity` SHA-256 verification → `Committed`) protected by RAII `PendingPutGuard`; 2-phase direct upload (`presign_put_with_record` → `commit`) verifies actual uploaded size against `Policy` and auto-deletes/aborts violations; `Client::copy` rolls back destination blob on registry failure; bounded-concurrency keyset `reconcile` heals ghosts & detects orphans/mismatches. Verified by `tests/client_lifecycle.rs` and `tests/parity_upgrades.rs`. |
| **CLM-010** | Failover resilience to permanent client errors | `blobkit-core` (`router/failover.rs`, `router/circuit.rs`, `error.rs`) | **PROVEN** | `report_failure` ignores `is_permanent(err)`; 404/InvalidKey/PreconditionFailed never trip failover/circuits, while transient errors including `Kind::QuotaExceeded` do. Verified deterministically with injectable `ManualClock` in `tests/routers.rs`. |
| **CLM-011** | Zero-allocation circuit breaker | `blobkit-core` (`router/circuit.rs`) | **FALSE / WEAKENED** | Documented accurately as a 3-state (`Closed`/`Open`/`HalfOpen`) canary-probe circuit breaker with `parking_lot::Mutex` state synchronization and injectable `Clock`. |
| **CLM-012** | Strict symlink confinement | `blobkit-fs` (`src/confinement.rs`, `src/lib.rs`) | **PROVEN** | Upgraded beyond Go's `EvalSymlinks`: every `put`, `get`, `head`, `delete`, `copy`, and `complete_multipart` runs anchored to directory FDs opened with `openat(O_NOFOLLOW | O_DIRECTORY | O_CLOEXEC)` using `statat(SYMLINK_NOFOLLOW)`, `renameat`, and `unlinkat`, eliminating TOCTOU symlink races. Verified by `tests/fs_contract.rs::symlink_out_of_root_is_rejected`. |
| **CLM-013** | Credential scrubbing from logs & errors | `blobkit-core` (`error.rs`, `secret.rs`) | **PROVEN** | Every `Error` auto-sanitizes at construction time via 10 compiled regexes; credentials live in `SecretString` (redacted `Debug`/`Display`, zeroized on drop). Verified by `tests/property_and_fuzz.rs::fuzz_sanitize_error_message_20k_cases` (20,000 iterations). |
| **CLM-014** | Exact size accounting & short/surplus read abort | `blobkit-core` (`size_reader.rs`, `pipeline.rs`, `types.rs`) | **PROVEN** | Typed `ExpectedSize` + `SizeReader` + single-pass `InspectingBody` reject short reads and even +1 surplus byte with `Kind::SizeMismatch`. Verified by `Contract_SizeMismatch` (8/8 drivers) and `tests/property_and_fuzz.rs::property_exact_byte_length_and_short_or_surplus_reads`. |
| **CLM-015** | RFC 7232 HTTP precondition parity | `blobkit-core` (`preconditions.rs`) | **PROVEN** | Strong/weak ETag matching + 1-second HTTP date truncation. Verified by `Contract_ConditionalRequests` (8/8 drivers) and `tests/property_and_fuzz.rs::fuzz_check_preconditions_20k_cases` (20,000 iterations). |

---

## 3. Upgraded Rust Safety Guarantees (`CLM-016`..`CLM-022`)

| Claim ID | Safety Guarantee | Rust Mechanism | Classification | Verification Evidence |
|:---:|---|---|:---:|---|
| **CLM-016** | Zero `unsafe` across entire workspace | `[workspace.lints.rust] unsafe_code = "forbid"` + pure-Rust `rustls` (no `openssl-sys`, no C `libssh2`) | **PROVEN** | Compiler-enforced across all 11 crates + `tests/governance_and_perf.rs::workspace_contains_zero_unsafe_code_and_forbids_unsafe_in_manifest`. |
| **CLM-017** | Panic-free production paths | Workspace Clippy `deny` on `unwrap_used`, `expect_used`, `panic`, `indexing_slicing`, `todo`, `unimplemented`, `await_holding_lock` | **PROVEN** | `cargo clippy --workspace --all-targets --all-features --offline -- -D warnings` passes with 0 warnings. |
| **CLM-018** | Parse-don't-validate key confinement | `ValidatedKey` newtype (private inner `String`, validated serde `Deserialize`) required by all drivers & URL builders | **PROVEN** | `tests/key_golden.rs` (46/46 Go parity) + `tests/property_and_fuzz.rs::fuzz_validate_key_20k_cases` (20,000 iterations). |
| **CLM-019** | Memory-zeroized, non-serializable secrets | `SecretString` implements `Drop` via `zeroize::Zeroize`, constant-time `PartialEq` via `subtle`, redacted `Debug`/`Display`, intentionally omits `Serialize` | **PROVEN** | `blobkit-core::secret::tests::*` + `crates/blobkit-sftp/tests/sftp_contract.rs`. |
| **CLM-020** | XXE-proof, depth-bounded XML parsing | `blobkit-core::xml::parse_xml` rejects `<!DOCTYPE`/`<!ENTITY`, enforces 8 MiB payload limit & depth <= 64 across S3, Azure, and WebDAV | **PROVEN** | `blobkit-core::xml::tests::*`, `crates/blobkit-webdav/tests/webdav_contract.rs`, and `tests/property_and_fuzz.rs::fuzz_xml_parser_10k_cases` (10,000 iterations). |
| **CLM-021** | Zero-leak per-key session serialization | `KeyedMutex<K>` stores `Weak<tokio::sync::Mutex<()>>` entries with RAII guard eviction on drop | **PROVEN** | `tests/governance_and_perf.rs::keyed_mutex_zero_memory_leak_after_2000_keys` (`active_keys() == 0`). |
| **CLM-022** | Compile-time SQL injection prevention & Go SQLite/Postgres schema compatibility | `sqlx 0.9` `SqlSafeStr` static query literals + shared `common.rs` `QueryBuilder` parameters + exact Go DDL & tolerant timestamp parser | **CONDITIONALLY TRUE / PROVEN (SQLite)** | SQLite bidirectional Go↔Rust compatibility proven in `tests/registry_contract.rs` (`sqlite_registry_reads_go_written_rows_and_timestamps` + `sqlite_registry_writes_rows_compatible_with_go_schema` + full contract suite). PostgreSQL DDL & `$1..$N` query generation verified by `blobkit-sql::postgres::tests::*` (live Postgres execution requires a Postgres instance). |
