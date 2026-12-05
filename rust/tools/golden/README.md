# Golden data from the Go package

`gen.sh` runs a Go test that exists only in this folder, injected with `go test -overlay`, so
no Go file of blobkit is added or changed. Outputs go to `../../blobkit/tests/golden/`.

| Output | Go source | Input |
|---|---|---|
| `keys.json` | `ValidateKey` (`key.go`), `EscapeURLPath` (`url.go`) | `keys.json` here (46 keys: traversal, percent-encoding depth 1–4, control/bidi/fullwidth chars, length limit) |

| `fs_go/` | `provider/fs` driver with `EnableSidecarMeta` | 3 objects (UUIDv7 id + metadata, unicode key, empty file); `expected.json` = Go `Head` results |

Regenerate: `./tools/golden/gen.sh` (needs Go; uses `nice`, `-p 1`).
