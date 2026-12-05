package fs

// Overlay-only test: the Go fs driver writes a fixture tree (with sidecar metadata) and
// records what Go's Head returns, for the Rust driver to read. See rust/tools/golden/README.md.

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/suhwr/blobkit"
)

func TestZZFsGolden(t *testing.T) {
	root := os.Getenv("FS_OUT")
	_ = os.RemoveAll(root)
	d, err := NewDriver(Config{RootDir: filepath.Join(root, "tree"), EnableSidecarMeta: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	type in struct {
		obj  blobkit.Object
		data string
		meta map[string]string
	}
	inputs := []in{
		{blobkit.Object{ID: "01934b6e-7c3a-7d2e-9f10-aabbccddeeff", Key: "groups/2026/01/02/01934b6e-7c3a-7d2e-9f10-aabbccddeeff.webp", Namespace: "groups"}, "RIFF....WEBP", map[string]string{"source": "sticker"}},
		{blobkit.Object{Key: "users/a b/ü.txt", ContentType: "text/plain; charset=utf-8"}, "hello", nil},
		{blobkit.Object{Key: "empty.bin"}, "", nil},
	}
	type row struct {
		Key            string            `json:"key"`
		ID             string            `json:"id"`
		Size           int64             `json:"size"`
		ContentType    string            `json:"content_type"`
		ETag           string            `json:"etag"`
		ChecksumSHA256 string            `json:"checksum_sha256"`
		Metadata       map[string]string `json:"metadata"`
	}
	var rows []row
	for _, i := range inputs {
		obj := i.obj
		if _, err := d.Put(ctx, &obj, bytes.NewReader([]byte(i.data)), blobkit.PutOptions{Size: int64(len(i.data)), ExplicitSize: true, Metadata: i.meta}); err != nil {
			t.Fatal(err)
		}
		h, err := d.Head(ctx, obj.Key)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row{h.Key, h.ID, h.Size, h.ContentType, h.ETag, h.ChecksumSHA256, h.Metadata})
	}
	b, _ := json.MarshalIndent(rows, "", "  ")
	if err := os.WriteFile(filepath.Join(root, "expected.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
}
