#!/usr/bin/env bash
# Regenerates rust/blobkit/tests/golden/*.json from the Go package at the repo root,
# using `go test -overlay` so no Go file of blobkit is added or changed.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../../.." && pwd)"
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
printf '{"Replace":{"%s":"%s"}}' "$root/zz_key_golden_test.go" "$here/zz_key_golden_test.go" > "$tmp/overlay.json"
cd "$root"
KEYS_IN="$here/keys.json" KEYS_OUT="$here/../../blobkit/tests/golden/keys.json" \
  nice -n 19 go test -p 1 -overlay "$tmp/overlay.json" -run '^TestZZKeyGolden$' -count=1 . 
