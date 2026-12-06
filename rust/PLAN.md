# BlobKit Rust Rebuild Plan — Next-Gen Safe Architecture

> **Prinsip Utama:** Bukan sekadar *1:1 mechanical port* dari Go ke Rust, melainkan **membangun ulang (re-architect)** BlobKit memanfaatkan penuh sistem tipe, ownership, RAII, dan async model Rust untuk keamanan, keandalan, dan performa yang jauh lebih tinggi — sambil tetap menjaga **kompatibilitas data & storage** dengan runtime Go (`c54381c`).

**Goal:** Membangun implementasi Rust 100% lengkap untuk BlobKit yang *memory-safe*, *panic-free*, *cancellation-safe*, *secret-safe*, *TOCTOU-resistant*, dan terverifikasi penuh oleh contract tests, differential tests, property tests, dan fuzzing.

**Source of Truth (Behavior & Interop):**
- Kontrak perilaku: [driver_contract.md](file:///home/shiroine/blobkit/docs/driver_contract.md), [guarantees.md](file:///home/shiroine/blobkit/docs/guarantees.md), [claims_audit.md](file:///home/shiroine/blobkit/docs/claims_audit.md)
- Referensi kompatibilitas data: Go commit `c54381c` (layout FS + `.meta.json`, JSON payload `Object`/`Record`, skema SQL `blobkit_records` & `blobkit_sessions`, aturan validasi key)
- Basis saat ini: branch `rust-port` (`2375808` — ~15% selesai, sudah ada workspace awal, `error`, `object`, `key`, `preconditions`, `size_reader`, `driver`, `memory`, `fs`, dan 13/13 contract suite)

---

## 1. Global Safety Constraints (Kontrak Mutlak)

Setiap task di bawah ini wajib memenuhi aturan berikut tanpa pengecualian:

1. **Zero Unsafe:** `[workspace.lints.rust] unsafe_code = "forbid"` di seluruh crate.
2. **Zero Panic di Kode Produksi:**
   - `clippy::unwrap_used = "deny"`
   - `clippy::expect_used = "deny"`
   - `clippy::panic = "deny"`
   - `clippy::indexing_slicing = "deny"`
   - `clippy::todo = "deny"` & `clippy::unimplemented = "deny"`
   - `clippy::await_holding_lock = "deny"` & `clippy::await_holding_refcell_ref = "deny"`
   - *(Di `#[cfg(test)]` diperbolehkan lewat `clippy.toml`)*
3. **Checked Arithmetic:** Semua perhitungan byte size, offset, range HTTP, part count, dan TTL menggunakan `u64`/`NonZero*`/`checked_*`/`TryFrom` — tidak ada signed negative size bug atau integer overflow.
4. **Secret Hygiene:** Semua kredensial (API key, AWS secret, OAuth token, PEM private key, password SFTP/WebDAV) dibungkus tipe `SecretString` (`secrecy` + `zeroize`) dengan `Debug` teredaksi, dan setiap error disanitasi **saat konstruksi** via `sanitize_error_message`.
5. **Cancellation Safety (RAII):** Setiap operasi yang membuat state sementara (staging file, pending DB row, active upload lock, distributed lease) wajib memiliki RAII Drop guard / rollback terjamin ketika future di-drop di tengah jalan.
6. **Pure-Rust Crypto & TLS:** Default TLS menggunakan `rustls` (tanpa ketergantungan OpenSSL C), XML parser tahan XXE & entity expansion bomb.
7. **Supply-Chain Hygiene:** `cargo deny check` (lisensi + CVE advisory + banned crates) dan `cargo clippy --all-targets --all-features -- -D warnings` wajib hijau di setiap checkpoint.

---

## 2. Upgrade Arsitektur: Mengapa Ini "Membangun Ulang", Bukan Sekadar Convert

| Area | Implementasi Go Saat Ini (`main`) | Upgrade Arsitektur Rust (`blobkit-rs`) |
|---|---|---|
| **Validasi Key** | `string` mentah; setiap layer harus ingat memanggil `ValidateKey(key)` manual | Newtype **`ValidatedKey`** — validasi sekali di boundary; secara tipe mustahil key tidak valid masuk ke driver/path join |
| **Ukuran & Range** | `Size int64` (bisa negatif) + flag `ExplicitSize bool`; `partNumber int` | Enum **`ExpectedSize { Unknown, Exact(u64) }`**, **`PartNumber(NonZeroU16)`**, dan **`ByteRange`** tervalidasi (`start <= end`) |
| **Error & Redaksi** | String wrapping + `IsTransient` berbasis substring; sanitasi baru jalan saat `.Error()` | **`Error` terstruktur** dengan sanitasi **at-construction**, klasifikasi `RetryClass { Permanent, Transient { retry_after }, Canceled }` berbasis tipe, tanpa bocor raw error |
| **Kredensial** | Plain `string` di struct config — rawan terbawa log/`%+v` | **`SecretString` (`secrecy` + `zeroize`)** — otomatis di-zeroize saat drop dan selalu tercetak `[REDACTED]` di `Debug` |
| **FS Confinement** | `filepath.EvalSymlinks` lalu `os.Open` (rentan **TOCTOU symlink race**) | Confinement berbasis **directory handle (`cap-std` / `openat` + `O_NOFOLLOW`)** untuk mencegah TOCTOU race di level kernel |
| **Singleflight** | `map[string]*call` dengan `any` + `sync.WaitGroup` blocking (tidak aware cancel & tidak type-safe) | Generic **`Singleflight<K, V>`** async berbasis `tokio::sync::watch`/shared task — kalau caller #1 drop/cancel, waiter lain tidak ikut rusak/poisoned |
| **Session Locking** | `sync.Map` berisi `*sync.Mutex` per session ID yang tidak pernah di-evict (**memory leak** jangka panjang) | Sharded / weak-ref **`KeyedMutex<SessionId>`** yang otomatis membersihkan entry begitu tidak ada holder |
| **Streaming Pipeline** | Ad-hoc `io.TeeReader`, `SizeReader`, dan 512B peek terpisah-pisah | Single-pass **`InspectingBody`** (`AsyncRead`): exact-size accounting + streaming SHA-256/MD5 + 512B MIME sniffer + bounded memory budget dalam satu alur |
| **Client & Rollback** | Monolit `blobkit.go` (2.720 LOC); rollback manual di setiap cabang `if err != nil` | Modul terpecah rapi (`put`, `get`, `delete`, `multipart`, `governance`, `reconcile`) + **RAII Rollback Guard** sehingga early return / cancel tidak pernah meninggalkan orphan |
| **Extension Traits** | Runtime type assertion `driver.(PermanentDeleter)` & `registry.(KeysetReconcileStore)` | Capability method eksplisit di trait (`fn permanent_deleter(&self) -> Option<&dyn PermanentDeleter>`) & default/first-class trait methods pada `MetadataStore` |
| **Reconcile & Sweeper** | Loop `Head` serial; `[]error` tidak terstruktur; goroutine manual | Bounded concurrency (`buffer_unordered`) dengan backpressure, `CancellationToken` untuk graceful shutdown, dan laporan diagnostik terstruktur |

---

## 3. Struktur Workspace & Modul (Target Akhir)

Menggunakan **Cargo Workspace modular** (tetap bisa dipakai lewat satu facade crate `blobkit` dengan feature flags agar ergonomis, namun compile time cepat dan batas dependency tegas):

```text
rust/
├── Cargo.toml                   # Workspace root + strict lints + shared deps
├── deny.toml                    # cargo-deny (CVE, licenses, duplicate control)
├── clippy.toml
└── crates/
    ├── blobkit-core/            # Zero-network core: types, ValidatedKey, Error+Sanitizer,
    │                            # Preconditions, InspectingBody, Driver/Registry/Router traits,
    │                            # Policy, MIME sniffer, Key generator, Cache, Singleflight,
    │                            # Client orchestrator, Bucket, Reconcile, Lifecycle Sweeper,
    │                            # Routers (fixed, failover, circuit, tiered, fleet)
    ├── blobkit-fs/              # Hardened POSIX FS driver (cap-std / openat + Go layout compat)
    ├── blobkit-sql/             # SQLRegistry (SQLite + Postgres via sqlx, Go schema compat)
    ├── blobkit-s3/              # S3/R2/MinIO driver (aws-sdk-s3 / rustls, multipart, versioned purge)
    ├── blobkit-gdrive/          # Google Drive driver (OAuth2 + SA, flat key cache, stale retry)
    ├── blobkit-gcs/             # Google Cloud Storage driver (logical ID + metadata preservation)
    ├── blobkit-azure/           # Azure Blob Storage driver (atomic blocklist commit)
    ├── blobkit-sftp/            # Pure-Rust SFTP driver (russh-sftp, temp+rename, confinement)
    ├── blobkit-webdav/          # WebDAV driver (reqwest+rustls, hardened XML parser)
    ├── blobkit-testutil/        # 13-contract suite, FaultDriver, Differential harness, Go golden tools
    └── blobkit/                 # Facade crate (re-exports everything behind Cargo feature flags)
```

> **Catatan:** Jika lebih suka struktur lebih ringan (1 crate `blobkit` dengan feature flags tanpa multi-crate), seluruh modul & fase di bawah tetap berlaku 100% hanya beda penempatan direktori. Kita bisa kunci pilihan ini sebelum eksekusi Phase 0.

---

## 4. Review Focus — 7 Failure Mode Paling Berbahaya

Setiap item di bawah wajib dipagari oleh test otomatis khusus di fase pemiliknya:

1. **Dropped Future Saat Upload/Multipart:** Caller drop future `put`/`upload_part` di tengah stream → tidak boleh meninggalkan partial object, file `.tmp`, atau lock aktif *(dites di Phase 0 & 3)*.
2. **Symlink TOCTOU Escape pada FS Driver:** Symlink disisipkan di antara validasi path dan operasi file → diblokir di level descriptor (`O_NOFOLLOW` / `cap-std`), selalu return `Kind::SecurityViolation` *(dites di Phase 0)*.
3. **Kebocoran Kredensial via Error/Debug:** SDK gagal dengan header `Authorization`, URL `?X-Amz-Signature=...`, PEM key, atau IP internal `10.x/127.0.0.1` → tidak pernah keluar tanpa redaksi dari `Display` maupun `Debug` *(dites di Phase 0 & 5)*.
4. **Singleflight Cancellation Poisoning:** Caller #1 pada `Client::head` di-cancel saat request masih in-flight → caller #2..N yang ikut menunggu harus tetap mendapat hasil sukses *(dites di Phase 1)*.
5. **Epoch-Fenced Cache Race:** `Head` yang lambat (dimulai sebelum `Delete`/`Put`) selesai setelah mutasi → epoch berubah sehingga cache **tidak boleh** terisi data basi *(dites di Phase 1 & 3)*.
6. **Dual-Write Split-Brain (Storage vs Registry):** `driver.put` sukses lalu `registry.save` gagal (atau sebaliknya) → automatic rollback menghapus objek fisik + menandai state `Aborted`; sisa edge case terdeteksi & diperbaiki oleh `Reconcile` *(dites di Phase 3)*.
7. **Drift Kompatibilitas Go ↔ Rust:** Record/file yang ditulis Go (`c54381c`) gagal dibaca Rust atau sebaliknya (sidecar JSON, status string `pending`/`committed`/`aborted`/`deleted`, timestamp SQLite/Postgres, key validation) → dicegah oleh Go golden & cross-runtime integration test *(dites di Phase 0, 2, 3, 6)*.

---

## 5. Rencana Bertahap (Phases 0–6)

### Phase 0 — Hardening Pondasi & Upgrade Core yang Sudah Ada
*Meng-upgrade kode `rust-port` saat ini dari "port awal" menjadi pondasi *hyper-safe* sebelum membangun layer di atasnya.*

- [ ] **Task 0.1: Strict Lints, Workspace Layout & Supply-Chain Policy**
  - **Upgrade:** Naikkan `unwrap_used`, `expect_used`, `panic`, `indexing_slicing`, `await_holding_lock`, `todo` ke `deny`; tambah `deny.toml` (`cargo-deny`); siapkan struktur crate/feature flags.
  - **Verifikasi:** `cargo clippy --workspace --all-targets -- -D warnings` & `cargo deny check`.
- [ ] **Task 0.2: Error Sanitization & Structured Retry Classification**
  - **Upgrade:** Implementasi `sanitize_error_message` (setara Go + test redaksi AWS key, Bearer/Basic, PEM, query secret, JSON secret, RFC 1918/loopback IP); sanitasi otomatis di constructor `Error`; tambahkan `RetryClass` (`Permanent`, `Transient { retry_after }`, `Canceled`) + `SecretString` wrapper (`secrecy` + `zeroize`).
  - **Verifikasi:** Unit test + golden test parity dengan Go `TestSanitizeErrorMessage` + test `Debug` tidak mencetak isi `SecretString`.
- [ ] **Task 0.3: Type-Safe Domain Primitives (`ValidatedKey`, `ExpectedSize`, `PartNumber`, `ByteRange`)**
  - **Upgrade:** Refactor `Driver` trait & `Object` boundary agar menggunakan tipe tervalidasi (menghilangkan negative size, invalid part number, dan unvalidated key di internal driver), sambil mempertahankan serialisasi JSON identik dengan Go.
  - **Verifikasi:** `key_golden.rs` (46/46), `memory_contract.rs` (13/13), `fs_contract.rs` (13/13), `fs_go_compat.rs`.
- [ ] **Task 0.4: Hardened FS Driver (TOCTOU-Resistant Confinement & RAII Staging Guard)**
  - **Upgrade:** Ganti pengecekan path berbasis `canonicalize` + `open` terpisah dengan confinement berbasis directory handle (`cap-std` / `O_NOFOLLOW`), plus RAII `TempFileGuard` yang otomatis cleanup saat future di-drop.
  - **Verifikasi:** Contract suite + test simulasi symlink escape + test dropped `put` tanpa sisa file `.tmp`.
- [ ] **Task 0.5: `FaultDriver` & Differential Test Harness (`memory` vs `fs`)**
  - **Upgrade:** Port `testutil/fault.go` (injeksi latency, partial read, bit flip, transient/permanent error, cancel mid-stream) + differential test `memory` vs `fs` untuk semua operasi dasar & preconditions.
  - **Verifikasi:** `cargo test --test differential` & fault injection tests hijau.

> **Checkpoint 0:** Pondasi tipe, sanitizer, secret hygiene, FS TOCTOU-safe, dan `FaultDriver` selesai & 100% hijau dengan lints `deny`.

---

### Phase 1 — Core Subsystems & Zero-Network Engines
*Membangun seluruh komponen pendukung client dengan kualitas lebih tinggi dari versi Go.*

- [ ] **Task 1.1: Single-Pass `InspectingBody` Pipeline + MIME Sniffer**
  - **Upgrade:** Gabungkan exact-size enforcement, streaming SHA-256 & MD5 hasher, 512-byte MIME magic-byte sniffer (port [mime/sniffer.go](file:///home/shiroine/blobkit/mime/sniffer.go)), dan memory-budget guard dalam satu `AsyncRead` stream tanpa buffering penuh ke RAM.
  - **Verifikasi:** Unit & property test exact-size, short/overflow read, SHA-256 verification, `Kind::MimeMismatch`, dan `Kind::MemoryBudgetExceeded`.
- [ ] **Task 1.2: Key Generators, Policy & URL Resolver**
  - **Upgrade:** Port [key/generator.go](file:///home/shiroine/blobkit/key/generator.go) (UUIDv7, date-prefixed, custom), [policy/policy.go](file:///home/shiroine/blobkit/policy/policy.go) (size limit, allowed MIME, filename validation, visibility), dan [url.go](file:///home/shiroine/blobkit/url.go) dengan output `ValidatedKey`.
  - **Verifikasi:** Golden format test vs Go + edge-case policy enforcement tests.
- [ ] **Task 1.3: Epoch-Fenced LRU Cache & Cancellation-Safe Generic `Singleflight<K, V>`**
  - **Upgrade:** Port LRU cache + epoch fencing (dari `c54381c`), dan bangun `Singleflight<K, V>` async yang *type-safe* dan kebal cancellation poisoning (jika caller #1 drop, waiter lain tetap menerima hasil).
  - **Verifikasi:** Concurrent test 50 tasks → 1 backend call; test caller #1 cancel tidak menggagalkan caller #2; test stale-fill ditolak oleh epoch fence.
- [ ] **Task 1.4: Keyed Auto-Evicting Session Locks, Observer, Seeker & Middleware**
  - **Upgrade:** `KeyedMutex` berbasis `Weak<tokio::sync::Mutex<()>>` (zero memory leak!), `Observer` trait (non-panicking + `tracing` integration opsional), `RangeSeeker` (`AsyncRead + AsyncSeek`), dan composable `Middleware` driver wrapper.
  - **Verifikasi:** Unit test auto-eviction `KeyedMutex`, `RangeSeeker` random seeks/EOF/range boundaries, dan middleware ordering.

> **Checkpoint 1:** Seluruh subsystem non-jaringan selesai, teruji konkurensi & pembatalan, zero warning.

---

### Phase 2 — Registry Layer (Go-Compatible Schema + Strong Typing)
*Menjamin Go dan Rust dapat berbagi database SQLite/Postgres yang sama secara aman.*

- [ ] **Task 2.1: `MetadataStore` Trait & `MemoryRegistry`**
  - **Upgrade:** Satukan extension Go (`ScopedLifecycleStore`, `BatchLookupStore`, `KeysetReconcileStore`) menjadi method trait yang bersih (tanpa runtime type assertion), lengkapi dengan `Record`, `Filter`, dan `UploadSession` yang JSON/field-compatible dengan Go.
  - **Verifikasi:** Registry contract test suite (CRUD, status transitions, filters, `ExcludeLocked`, keyset pagination, conditional batch hard delete, session lifecycle).
- [ ] **Task 2.2: `SQLRegistry` (SQLite & PostgreSQL via `sqlx`)**
  - **Upgrade:** Query terparameterisasi ketat (zero SQL injection), skema & indeks identik dengan [schema.go](file:///home/shiroine/blobkit/registry/sql/schema.go) (`blobkit_records`, `blobkit_sessions`), transaksi atomik untuk conditional batch delete (`legal_hold = false AND (retention_until IS NULL OR retention_until <= now)`), dan keyset cursor pagination (`FindCommittedAfter`).
  - **Verifikasi:** Registry contract suite pada SQLite (in-memory & file) + Postgres (docker/feature-gated).
- [ ] **Task 2.3: Cross-Runtime Go ↔ Rust Registry Interop Test**
  - **Upgrade:** Fixture generator Go menulis records & sessions ke SQLite → Rust membaca, filter, update status, dan conditional-purge → Go memverifikasi hasil akhir (dan arah sebaliknya).
  - **Verifikasi:** `cargo test --test registry_go_compat` hijau 100%.

> **Checkpoint 2:** Layer registry siap dipakai bareng Go & Rust di database yang sama tanpa risiko korup atau schema drift.

---

### Phase 3 — Modular Client Orchestrator, Bucket, Reconcile & Lifecycle
*Memecah monolit 2.720 LOC Go menjadi modul bersih dengan RAII rollback dan bounded concurrency.*

- [ ] **Task 3.1: `Client` Core — `Put`, `Get`, `Head`, Governance & RAII Rollback**
  - **Upgrade:** Builder pattern (`ClientBuilder`) dengan validasi konfigurasi saat build; alur 2-phase (`Pending` → `InspectingBody` → `driver.put` → `Committed`) dilindungi RAII guard sehingga kegagalan atau future drop otomatis menghapus blob fisik dan menandai `Aborted`; streaming SHA-256 `VerifyIntegrity`; singleflight + epoch-fenced `Head`; validasi `LegalHold` & `RetentionUntil`.
  - **Verifikasi:** Port seluruh skenario [rollback_test.go](file:///home/shiroine/blobkit/rollback_test.go), [governance_test.go](file:///home/shiroine/blobkit/governance_test.go), dan cache stampede tests.
- [ ] **Task 3.2: `Client` — Delete, SoftDelete, Restore, PermanentDelete, Batch, Copy/Move & Multipart Sessions**
  - **Upgrade:** Version-aware `permanent_delete` & `permanent_delete_batch` (partial-failure reporting yang eksplisit), conditional batch purge di registry, sesi multipart terproteksi `KeyedMutex`, `Bucket` (namespace/prefix wrapper).
  - **Verifikasi:** Unit & integration tests seluruh lifecycle state machine dan partial batch failure.
- [ ] **Task 3.3: `Reconcile` Engine (Concurrent & Bounded)**
  - **Upgrade:** Keyset pagination `FindCommittedAfter` + pengecekan `Head` paralel dengan batas konkurensi (`max_concurrency`), deteksi ghost/orphan/size-mismatch, `dry_run`, serta `CancellationToken`.
  - **Verifikasi:** Port [reconcile_test.go](file:///home/shiroine/blobkit/reconcile_test.go) + test tidak ada row terlewat saat live repair.
- [ ] **Task 3.4: `Lifecycle::Sweeper` (Provider-Scoped Draining + RAII Distributed Lease)**
  - **Upgrade:** Port [lifecycle/sweeper.go](file:///home/shiroine/blobkit/lifecycle/sweeper.go) dengan `DistributedLocker` yang mengembalikan RAII `LeaseGuard` (otomatis unlock saat drop/error), provider-scoped draining loop (expired, soft-deleted, stale multipart, aborted), graceful shutdown via `CancellationToken`.
  - **Verifikasi:** Port [lifecycle/sweeper_test.go](file:///home/shiroine/blobkit/lifecycle/sweeper_test.go) + test multi-provider isolation & lease contention.

> **Checkpoint 3:** Full local stack (`Client + Bucket + Reconcile + Sweeper + SQLRegistry + Memory/FS`) sudah production-ready end-to-end.

---

### Phase 4 — Router & Resilience Layer
*Semua strategi routing di `router/`, diuji habis-habisan pakai `FaultDriver`.*

- [ ] **Task 4.1: Core Routers (`Fixed`, `Namespace`, `Capability`, `Weighted`)**
  - **Upgrade:** `Router` trait + seleksi berbasis `Operation` & `Capability` bitmask + lock-free atomic weighted selection.
  - **Verifikasi:** Unit tests untuk setiap strategi routing dan `ForcedProvider`.
- [ ] **Task 4.2: Resilient Routers (`Failover`, `CircuitBreaker`, `Tiered`)**
  - **Upgrade:** 3-state circuit breaker (`Closed` / `Open` / `HalfOpen`) dengan clock injectable (tes deterministik tanpa `sleep` lambat!); **wajib** mengabaikan `is_permanent(err)` agar error 404/invalid key tidak memicu circuit trip atau failover.
  - **Verifikasi:** Fault injection tests (transient 5xx/timeout memicu failover & trip circuit; permanent 404/security error tidak pernah trip).
- [ ] **Task 4.3: `Fleet` Router & Declarative Config Factory**
  - **Upgrade:** Port `router/fleet/` dengan validasi konfigurasi saat load dan secret field terbungkus `SecretString`.
  - **Verifikasi:** Port `router/fleet/fleet_test.go`.

> **Checkpoint 4:** Seluruh routing, failover, dan circuit breaker lolos stress test dengan `FaultDriver`.

---

### Phase 5 — Cloud & Remote Storage Providers (6 Drivers)
*Setiap driver harus lolos **13/13 Contract Suite**, **Error Classification Test**, dan **Credential Sanitization Test**.*

#### Gelombang 1 — Prioritas Utama (`shiro-rs`)
- [ ] **Task 5.1: `s3` Driver (S3 / R2 / MinIO)**
  - **Upgrade:** Pure-Rust TLS (`rustls`), bounded concurrency semaphore (port `limiter.go`), streaming multipart dengan RAII abort guard saat gagal, presigned GET/PUT, version-aware `PermanentDeleter` (`ListObjectVersions` + `DeleteObjects`), error mapping ketat & sanitized.
  - **Verifikasi:** 13/13 contract suite (terhadap MinIO/mock S3) + `permanent_delete` test + secret redaction test.
- [ ] **Task 5.2: `gdrive` Driver (Google Drive)**
  - **Upgrade:** Dual auth (OAuth2 + Service Account JWT via `rustls` + `SecretString`), flat key mapping & folder/file metadata cache dengan automatic stale-cache invalidation & retry, resumable upload, permanent purge (bypass/empty trash).
  - **Verifikasi:** 13/13 contract suite (mock HTTP server) + dual auth test + stale cache retry test.

#### Gelombang 2 — Menuju 100% Provider Parity
- [ ] **Task 5.3: `gcs` Driver (Google Cloud Storage)**
  - **Upgrade:** Auth (Service Account / ADC), preservasi logical object identity & custom metadata pada `put` & `complete_multipart` (mengikuti fix `d575ffe`), resumable upload, presigned URL v4.
  - **Verifikasi:** 13/13 contract suite + metadata preservation test.
- [ ] **Task 5.4: `azure` Driver (Azure Blob Storage)**
  - **Upgrade:** SharedKey / SAS / Bearer auth (`SecretString`), atomic blocklist commit (`comp=blocklist`) untuk multipart, strict XML parsing tanpa XXE.
  - **Verifikasi:** 13/13 contract suite + atomic blocklist commit test.
- [ ] **Task 5.5: `sftp` Driver (Pure-Rust SSH/SFTP)**
  - **Upgrade:** Menggunakan `russh` + `russh-sftp` (pure Rust, zero C `libssh2`), koneksi pooled/reconnecting yang aman, staging `.tmp` + POSIX rename, confinement path ketat.
  - **Verifikasi:** 13/13 contract suite terhadap in-process Rust SFTP test server.
- [ ] **Task 5.6: `webdav` Driver (Hardened HTTP/XML)**
  - **Upgrade:** `reqwest` (`rustls`), XML parser berbasis `quick-xml` dengan batas ukuran dokumen & tanpa entity expansion (anti-XXE / anti-DoS), path confinement & proper URL escaping.
  - **Verifikasi:** 13/13 contract suite terhadap in-process WebDAV test server + adversarial XML tests.

> **Checkpoint 5:** Semua 8/8 provider (`memory`, `fs`, `s3`, `gdrive`, `gcs`, `azure`, `sftp`, `webdav`) lolos 13/13 contract suite.

---

### Phase 6 — Deep Verification, Fuzzing, Benchmarks & Claims Audit
*Membuktikan klaim "sangat safety" dengan bukti empiris, bukan asumsi.*

- [ ] **Task 6.1: Property-Based Testing (`proptest`)**
  - Port [property_test.go](file:///home/shiroine/blobkit/property_test.go): exact byte accounting, arbitrary key fuzz invariants, precondition RFC 7232 parity, state machine transitions.
- [ ] **Task 6.2: Fuzzing Harnesses (`cargo-fuzz`)**
  - Target fuzzing: `validate_key`, `sanitize_error_message`, `check_preconditions`, FS `.meta.json` sidecar parser, dan XML parsers (`webdav`/`azure`/`s3`). Jalankan masing-masing minimal ratusan ribu iterasi tanpa panic/OOM.
- [ ] **Task 6.3: Performance Benchmarks & Memory Audit (`criterion`)**
  - Bandingkan throughput streaming, `Head` cache hit/singleflight, keyset reconcile, dan alokasi memori melawan [bench_test.go](file:///home/shiroine/blobkit/bench_test.go) & [perf_audit_test.go](file:///home/shiroine/blobkit/perf_audit_test.go).
- [ ] **Task 6.4: Rust Claims Audit & Final Release Gate**
  - Buat `rust/CLAIMS_AUDIT.md` memverifikasi seluruh 15 klaim dari [claims_audit.md](file:///home/shiroine/blobkit/docs/claims_audit.md) plus klaim baru Rust (zero unsafe, zero panic, TOCTOU confinement, cancellation safety).
  - Final gate: `cargo test --workspace --all-features`, `cargo clippy --workspace --all-targets --all-features -- -D warnings`, `cargo deny check`.

---

## 6. Risiko & Mitigasi

| Risiko | Dampak | Mitigasi |
|---|---|---|
| **Breaking compat dengan Go** saat kita meng-upgrade tipe (mis. `ObjectSize`, `LifecycleState`) | Tinggi — Go & Rust berbagi storage & DB | Pisahkan *internal domain types* (ketat) dari *wire/storage DTO* (ser-de identik Go) + jalankan golden & cross-runtime test di tiap fase |
| **Dependency bloat & compile time lambat** (karena 6 cloud SDK + SQL) | Sedang | Pisahkan ke workspace crates (`blobkit-core`, `blobkit-s3`, dst.) + feature flags di facade `blobkit` |
| **Async cancellation subtlety** (future di-drop di tengah I/O network/FS) | Tinggi — orphan file / lock leak | Wajibkan RAII Drop guard untuk semua staging & lock + uji eksplisit di contract suite |
| **Perbedaan perilaku `cap-std` / OS symlink** antar Linux/macOS | Sedang | Isolasi confinement di modul `fs/confinement.rs` dengan test eksplisit symlink loop & escape |

---

## 7. Keputusan yang Perlu Kamu Konfirmasi Sebelum Eksekusi

1. **Struktur Crate:** Setuju pakai **multi-crate workspace** (`blobkit-core`, `blobkit-fs`, `blobkit-sql`, `blobkit-s3`, ..., + facade `blobkit`) atau mau tetap **single crate** `blobkit` dengan feature flags?
2. **Lokasi & Branch Kerja:** Lanjut langsung mengembangkan di branch **`rust-port`** (worktree `/home/shiroine/blobkit-rs`) dengan meng-upgrade kode yang sudah ada di Phase 0?
3. **Metode Eksekusi:**
   - **Subagent-driven** *(Rekomendasi untuk proyek sebesar ini)* — tiap task dikerjakan & direview secara ketat satu per satu sebelum lanjut ke task berikutnya.
   - **Native (inline)** — saya kerjakan langsung bertahap per fase di sesi ini dengan checkpoint review di setiap akhir fase.
