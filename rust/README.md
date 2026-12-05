# blobkit (Rust port)

Branch `rust-port` of the blobkit repository. The Go library at the repository root is unchanged;
this directory holds the Rust port, done with the shiroine reengineering project
(`/home/shiroine/shiro-rs`, see `docs/reengineering/BLOBKIT_SPECIFICATION.md` there).

- Source of truth for behavior: `../docs/driver_contract.md`, `../docs/guarantees.md`,
  `../docs/providers/*.md`, and the Go code at commit `c54381c`.
- Data written by this port must stay compatible with the Go library (same keys, IDs, registry
  rows and status strings), because Go and Rust runtimes share storage.

Build and test (throttled; production services share the host):

    cd rust && nice -n 19 cargo test

## Status

| Part | State | Evidence |
|---|---|---|
| Errors (`error.rs`): sentinels, `IsPermanent`/`IsTransient`, `WrapError` format | done | unit tests |
| Object model (`object.rs`): Go JSON names, states, options, capabilities | done | used by the suite |
| Key validation + URL escaping (`key.rs`) | done | `tests/key_golden.rs`: 46/46 equal to Go |
| Preconditions (`preconditions.rs`, RFC 7232, 1-s precision) | done | unit tests |
| Exact-size reader (`size_reader.rs`) | done | unit tests |
| `Driver` contract (`driver.rs`) | done | — |
| Memory driver (`provider/memory.rs`) | done | `tests/memory_contract.rs`: 13/13 contracts |
| Contract suite (`testutil.rs`, port of `testutil/contract.go`) | done | — |
| fs driver (`provider/fs.rs`): same on-disk layout, sidecars, staging, symlink guard | done | `tests/fs_contract.rs` (13/13 with and without sidecars, no temp leftovers, symlink escape), `tests/fs_go_compat.rs` (reads a Go-written tree; writes byte-identical files and identical sidecar fields) |
| Error message sanitization (`SanitizeErrorMessage`) | todo | |
| s3, SQL registry, key generators, lifecycle, gdrive, others | todo | |

Differences from Go, on purpose:

- Cancellation is dropping the future (no `context.Context`). The `ContextCancellation`
  contract checks that a dropped `put` leaves no object.
- Memory driver `list` with a cursor at or past the last key returns an empty page (Go restarts
  from the first key).
- fs `list` also resumes strictly after the cursor; fs `DeleteBatch` deletes sequentially (Go uses 16 goroutines; same result).
- `ResolvePayload`'s `Len()` sniffing and 1-byte peek don't exist: callers state the size in
  `PutOptions`; unknown sizes are read to the end.
