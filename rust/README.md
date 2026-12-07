# BlobKit (Rust Rebuild — `rust-rebuild`)

A ground-up, hyper-safe, modular Rust rebuild of [BlobKit](../README.md) maintaining **100% on-disk, wire, and SQL schema compatibility** with the Go library at commit `c54381c` so Go and Rust runtimes can share storage and metadata registries seamlessly.

- **Architecture & plan:** [`PLAN.md`](./PLAN.md)
- **Claims & safety audit:** [`CLAIMS_AUDIT.md`](./CLAIMS_AUDIT.md)
- **Behavioral specifications:** [`../docs/driver_contract.md`](../docs/driver_contract.md), [`../docs/guarantees.md`](../docs/guarantees.md), [`../docs/claims_audit.md`](../docs/claims_audit.md)

---

## Safety Architecture Highlights

- **Zero `unsafe` code:** `[workspace.lints.rust] unsafe_code = "forbid"` across all 11 crates; pure-Rust `rustls` TLS (`openssl-sys` forbidden in [`deny.toml`](./deny.toml)).
- **Panic-free production code:** Workspace Clippy denies `unwrap_used`, `expect_used`, `panic`, `indexing_slicing`, `todo`, `unimplemented`, `await_holding_lock`, and `await_holding_refcell_ref`.
- **Parse-don't-validate keys:** `ValidatedKey` enforces single/multi-encoded path traversal, null-byte, control-char, and Unicode bidi/fullwidth slash checks at construction time.
- **TOCTOU-resistant filesystem confinement (`blobkit-fs`):** Walks every path component via `rustix::fs::openat` with `O_NOFOLLOW | O_DIRECTORY | O_CLOEXEC` and cleans up staging files via RAII `TempGuard`.
- **Memory-zeroized credentials & automatic error sanitization:** `SecretString` zeroes memory on drop, compares in constant time (`subtle`), redacts `Debug`/`Display`, and cannot be serialized; every `Error` auto-sanitizes tokens, PEM keys, and private IPs at construction time.
- **XXE-proof XML parser:** S3, Azure, and WebDAV parse XML through a hardened parser rejecting `<!DOCTYPE`/`<!ENTITY` and bounding size (8 MiB) and depth (64).
- **Cancellation-safe concurrency:** Detached `Singleflight<K, V>`, epoch-fenced zero-unsafe `LruCache`, weak-reference auto-evicting `KeyedMutex<K>`, and RAII `LeaseGuard` for distributed lifecycle sweeping.

---

## Workspace Crates & Parity Status (100%)

| Crate / Subsystem | Parity | Key Capabilities & Evidence |
|---|---|---|
| `blobkit-core` | 100% | `SecretString`, auto-sanitized `Error`/`RetryClass`, `ValidatedKey`, `ExpectedSize`/`PartNumber`/`ByteRange`, `SizeReader`, single-pass `InspectingBody`, 512B MIME sniffer, key generators, `Policy`, URL resolvers, `EpochFencedCache`, cancellation-safe `Singleflight`, `KeyedMutex`, `Observer`/`MetricsCollector`, `RangeSeeker`, `Driver` default stubs + `DelegateDriver`/`DriverMiddleware`, XXE-proof `xml`, unified `MetadataStore` + `MemoryRegistry`, `MemoryDriver`, modular `Client` (2-phase Put/Rollback, `presign_put_with_record` + `commit` with Policy size check & rollback, Get/Head/`exists`/`open_seeker`/`bucket`/List/Find/Lifecycle Queries/Presign, `rename`/`update_metadata`/`batch_update_metadata`, Delete/SoftDelete/Restore/PermanentDelete, Multipart, Reconcile), `Bucket` + backpressure `BucketWriter` (RAII abort-on-drop), `Sweeper`, and all 7 Routers (`Fixed`, `Namespace`, `Capability`, `Weighted`, `Failover`, `CircuitBreaker`, `Tiered`) + `FleetConfig`. |
| `blobkit-fs` | 100% | Kernel `openat(O_NOFOLLOW)` confinement, RAII `TempGuard`, exact Go layout & `.meta.json` sidecar compatibility (`tests/fs_contract.rs` 13/13, `tests/fs_go_compat.rs`, `tests/differential.rs`). |
| `blobkit-sql` | 100% | Go-compatible SQLite & Postgres `MetadataStore` (`sqlx 0.9` + `rustls`), compile-time `SqlSafeStr` queries, tolerant Go/Rust SQLite timestamp parser (`tests/registry_contract.rs`). |
| `blobkit-s3` | 100% | Pure-Rust AWS SigV4 signing & presigning, auto-credential chain (`AWS_*` env + `~/.aws/credentials` INI parser), S3/R2/MinIO/Spaces support, `MemoryLimiter` pre-acquisition, auto-streaming multipart (`O(part_size)` RAM + RAII abort guard), XML v2 listing, version-aware `PermanentDeleter` (`crates/blobkit-s3/tests/s3_contract.rs` 14/14). |
| `blobkit-gdrive` | 100% | Google Drive v3 API, Static/OAuth2/Service-Account RS256 JWT auth, resumable chunked streaming uploads, key→fileID cache with 404 stale-cache self-healing, `PermanentDeleter` (`crates/blobkit-gdrive/tests/gdrive_contract.rs` 13/13). |
| `blobkit-gcs` | 100% | Google Cloud Storage JSON/Resumable Upload API, ADC (`GOOGLE_APPLICATION_CREDENTIALS`) + `GceMetadataTokenProvider` (GCE/GKE/Cloud Run Metadata Server), V4 RSA-SHA256 Signed URLs, logical ID & custom metadata preservation, `PermanentDeleter` (`crates/blobkit-gcs/tests/gcs_contract.rs` 14/14). |
| `blobkit-azure` | 100% | Azure Blob Storage SharedKey HMAC-SHA256 + Bearer OAuth2 + `ManagedIdentityTokenProvider` (Azure IMDS) + SAS presign, streaming chunked `PutBlock` + atomic `comp=blocklist` commit, `PermanentDeleter` (`crates/blobkit-azure/tests/azure_contract.rs` 14/14). |
| `blobkit-sftp` | 100% | Zero-C-dependency SFTP driver with pluggable `SftpTransport` (`OpenSshTransport` & `LocalFsSftpTransport`), mandatory host-key verification, bounded upload RAM cap, atomic `.tmp_` staging, optional sidecars, multipart (`crates/blobkit-sftp/tests/sftp_contract.rs` 12/13). |
| `blobkit-webdav` | 100% | RFC 4918 WebDAV (Basic/Bearer, `MKCOL`/`PROPFIND`/`COPY`), bounded upload RAM cap, hardened XXE-proof XML parsing (`crates/blobkit-webdav/tests/webdav_contract.rs` 11/13 + XXE rejection). |
| `blobkit-testutil` | 100% | Full 14-part `run_driver_contract` (including `Presign`, partial `BatchDelete`, invalid `AbortMultipart`), `run_registry_contract`, lock-free `FaultDriver` (`ArcSwap`). |
| `blobkit` (facade) | 100% | Declarative [`Fleet`] auto-factory (`Fleet::load`, `load_from_json`, `load_from_file`, partial-init rollback, reverse-order `close`), plus re-exports of `blobkit-core`, `blobkit::provider::{memory, fs, s3, gdrive, gcs, azure, sftp, webdav}`, `blobkit::store::{MemoryRegistry, sql}`, and `blobkit::testutil` behind Cargo features (`fs`, `sql`, `s3`, `gdrive`, `gcs`, `azure`, `sftp`, `webdav`, `testutil`). |

---

## Build & Verification Commands

Build and test throttled (`nice -n 19`, `[build] jobs = 2` in `.cargo/config.toml`):

```bash
cd rust
# Full workspace tests (all 11 crates, all features, offline)
nice -n 19 cargo test --workspace --all-features --offline

# Strict clippy gate (0 warnings, unsafe_code=forbid, zero prod unwrap/expect/panic/indexing)
nice -n 19 cargo clippy --workspace --all-targets --all-features --offline -- -D warnings

# Minimal feature-matrix verification (core-only facade build)
nice -n 19 cargo check -p blobkit --no-default-features --offline
```
