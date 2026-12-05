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
