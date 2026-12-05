package blobkit

// Overlay-only test (never added to the Go package): writes Go's ValidateKey and
// EscapeURLPath results for the Rust port. See rust/tools/golden/README.md.

import (
	"encoding/json"
	"errors"
	"os"
	"testing"
)

func TestZZKeyGolden(t *testing.T) {
	raw, err := os.ReadFile(os.Getenv("KEYS_IN"))
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	if err := json.Unmarshal(raw, &keys); err != nil {
		t.Fatal(err)
	}
	type row struct {
		Key     string `json:"key"`
		Result  string `json:"result"`
		Escaped string `json:"escaped"`
	}
	out := make([]row, 0, len(keys))
	for _, k := range keys {
		r := "ok"
		if e := ValidateKey(k); e != nil {
			switch {
			case errors.Is(e, ErrSecurityViolation):
				r = "security_violation"
			case errors.Is(e, ErrInvalidKey):
				r = "invalid_key"
			default:
				r = e.Error()
			}
		}
		out = append(out, row{k, r, EscapeURLPath(k)})
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	if err := os.WriteFile(os.Getenv("KEYS_OUT"), b, 0o644); err != nil {
		t.Fatal(err)
	}
}
