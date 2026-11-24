package s3_test

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/suhwr/blobkit"
	"github.com/suhwr/blobkit/provider/s3"
)

type versionEntry struct {
	key            string
	versionID      string
	isDeleteMarker bool
	data           []byte
}

type mockVersionedS3 struct {
	mu                     sync.Mutex
	bucket                 string
	versions               []versionEntry
	notImplementedVersions bool
	listVersionsCalls      atomic.Int32
	deleteBatchCalls       atomic.Int32
	deleteObjectCalls      atomic.Int32
}

func (m *mockVersionedS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.SplitN(path, "/", 2)
	key := ""
	if len(parts) > 1 {
		key = parts[1]
	}

	// ListObjectVersions: GET /{bucket}?versions
	if r.Method == http.MethodGet && r.URL.Query().Has("versions") {
		m.listVersionsCalls.Add(1)
		if m.notImplementedVersions {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotImplemented)
			_, _ = w.Write([]byte(`<Error><Code>NotImplemented</Code><Message>ListObjectVersions not implemented</Message></Error>`))
			return
		}

		prefix := r.URL.Query().Get("prefix")
		m.mu.Lock()
		var buf bytes.Buffer
		buf.WriteString(`<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>`)
		for _, v := range m.versions {
			if prefix != "" && !strings.HasPrefix(v.key, prefix) {
				continue
			}
			if v.isDeleteMarker {
				buf.WriteString(fmt.Sprintf(`<DeleteMarker><Key>%s</Key><VersionId>%s</VersionId><IsLatest>true</IsLatest></DeleteMarker>`, v.key, v.versionID))
			} else {
				buf.WriteString(fmt.Sprintf(`<Version><Key>%s</Key><VersionId>%s</VersionId><IsLatest>false</IsLatest><Size>%d</Size></Version>`, v.key, v.versionID, len(v.data)))
			}
		}
		buf.WriteString(`</ListVersionsResult>`)
		m.mu.Unlock()

		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf.Bytes())
		return
	}

	// DeleteObjects: POST /{bucket}?delete
	if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
		m.deleteBatchCalls.Add(1)
		body, _ := io.ReadAll(r.Body)
		type delObj struct {
			Key       string `xml:"Key"`
			VersionId string `xml:"VersionId"`
		}
		type delReq struct {
			Objects []delObj `xml:"Object"`
		}
		var req delReq
		_ = xml.Unmarshal(body, &req)

		m.mu.Lock()
		var buf bytes.Buffer
		buf.WriteString(`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
		for _, target := range req.Objects {
			if target.VersionId == "" {
				// Standard S3 unversioned delete: on versioned bucket this only adds a delete marker;
				// on non-versioned fallback (R2) it deletes the entry directly.
				if m.notImplementedVersions {
					kept := m.versions[:0]
					for _, v := range m.versions {
						if v.key != target.Key {
							kept = append(kept, v)
						}
					}
					m.versions = kept
				} else {
					m.versions = append(m.versions, versionEntry{
						key:            target.Key,
						versionID:      fmt.Sprintf("dm-%d", len(m.versions)+1),
						isDeleteMarker: true,
					})
				}
				buf.WriteString(fmt.Sprintf(`<Deleted><Key>%s</Key></Deleted>`, target.Key))
			} else {
				kept := m.versions[:0]
				for _, v := range m.versions {
					if v.key == target.Key && v.versionID == target.VersionId {
						continue
					}
					kept = append(kept, v)
				}
				m.versions = kept
				buf.WriteString(fmt.Sprintf(`<Deleted><Key>%s</Key><VersionId>%s</VersionId></Deleted>`, target.Key, target.VersionId))
			}
		}
		buf.WriteString(`</DeleteResult>`)
		m.mu.Unlock()

		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf.Bytes())
		return
	}

	// Single DeleteObject: DELETE /{bucket}/{key}
	if r.Method == http.MethodDelete && key != "" {
		m.deleteObjectCalls.Add(1)
		m.mu.Lock()
		kept := m.versions[:0]
		for _, v := range m.versions {
			if v.key != key {
				kept = append(kept, v)
			}
		}
		m.versions = kept
		m.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		return
	}

	w.WriteHeader(http.StatusNotFound)
}

func TestS3_PermanentDelete_PurgesAllVersionsAndDeleteMarkers(t *testing.T) {
	mock := &mockVersionedS3{
		bucket: "b2-bucket",
		versions: []versionEntry{
			{key: "temp/2026/11/24/a.mp4", versionID: "v1", data: []byte("old-bytes")},
			{key: "temp/2026/11/24/a.mp4", versionID: "v2", data: []byte("new-bytes")},
			{key: "temp/2026/11/24/a.mp4", versionID: "dm1", isDeleteMarker: true},
			// Sibling sharing prefix must NEVER be touched
			{key: "temp/2026/11/24/a.mp4.bak", versionID: "v-sibling", data: []byte("keep-me")},
			{key: "temp/2026/11/24/b.png", versionID: "vb1", data: []byte("png-bytes")},
			{key: "temp/2026/11/24/b.png", versionID: "dmb1", isDeleteMarker: true},
		},
	}
	ts := httptest.NewServer(mock)
	defer ts.Close()

	driver, err := s3.NewDriver(s3.Config{
		Name:            "b2-primary",
		Bucket:          "b2-bucket",
		Endpoint:        ts.URL,
		AccessKeyID:     "key",
		SecretAccessKey: "secret",
		UsePathStyle:    true,
		HTTPClient:      ts.Client(),
	})
	if err != nil {
		t.Fatalf("NewDriver failed: %v", err)
	}
	defer driver.Close()

	ctx := context.Background()

	// 1. Single PermanentDelete on temp/2026/11/24/a.mp4 must remove v1, v2, dm1 while keeping sibling
	if err := driver.PermanentDelete(ctx, "temp/2026/11/24/a.mp4"); err != nil {
		t.Fatalf("PermanentDelete failed: %v", err)
	}

	mock.mu.Lock()
	for _, v := range mock.versions {
		if v.key == "temp/2026/11/24/a.mp4" {
			t.Fatalf("expected all versions/markers of a.mp4 purged, found %+v", v)
		}
	}
	siblingFound := false
	for _, v := range mock.versions {
		if v.key == "temp/2026/11/24/a.mp4.bak" && v.versionID == "v-sibling" {
			siblingFound = true
		}
	}
	mock.mu.Unlock()
	if !siblingFound {
		t.Fatal("prefix sibling a.mp4.bak was erroneously deleted")
	}

	// 2. PermanentDeleteBatch must purge b.png (version + marker) and be idempotent for already-gone keys
	deleted, err := driver.PermanentDeleteBatch(ctx, []string{"temp/2026/11/24/b.png", "temp/2026/11/24/already-gone.txt"})
	if err != nil {
		t.Fatalf("PermanentDeleteBatch failed: %v", err)
	}
	if len(deleted) != 2 {
		t.Fatalf("expected 2 deleted keys, got %v", deleted)
	}

	mock.mu.Lock()
	defer mock.mu.Unlock()
	if len(mock.versions) != 1 || mock.versions[0].key != "temp/2026/11/24/a.mp4.bak" {
		t.Fatalf("expected only untouched sibling remaining, got %+v", mock.versions)
	}
}

func TestS3_PermanentDelete_R2NotImplementedFallbackCached(t *testing.T) {
	mock := &mockVersionedS3{
		bucket:                 "r2-bucket",
		notImplementedVersions: true,
		versions: []versionEntry{
			{key: "status/cache/1.jpg", versionID: "null", data: []byte("img1")},
			{key: "status/cache/2.jpg", versionID: "null", data: []byte("img2")},
			{key: "status/cache/3.jpg", versionID: "null", data: []byte("img3")},
		},
	}
	ts := httptest.NewServer(mock)
	defer ts.Close()

	driver, err := s3.NewDriver(s3.Config{
		Name:            "r2-primary",
		Bucket:          "r2-bucket",
		Endpoint:        ts.URL,
		AccessKeyID:     "key",
		SecretAccessKey: "secret",
		UsePathStyle:    true,
		HTTPClient:      ts.Client(),
	})
	if err != nil {
		t.Fatalf("NewDriver failed: %v", err)
	}
	defer driver.Close()

	ctx := context.Background()

	// First call detects 501 NotImplemented and falls back to Delete
	if err := driver.PermanentDelete(ctx, "status/cache/1.jpg"); err != nil {
		t.Fatalf("PermanentDelete fallback failed: %v", err)
	}
	if calls := mock.listVersionsCalls.Load(); calls != 1 {
		t.Fatalf("expected 1 ListObjectVersions probe call, got %d", calls)
	}

	// Second call (batch) must NOT probe ListObjectVersions again
	deleted, err := driver.PermanentDeleteBatch(ctx, []string{"status/cache/2.jpg", "status/cache/3.jpg"})
	if err != nil {
		t.Fatalf("PermanentDeleteBatch fallback failed: %v", err)
	}
	if len(deleted) != 2 {
		t.Fatalf("expected 2 deleted keys, got %v", deleted)
	}
	if calls := mock.listVersionsCalls.Load(); calls != 1 {
		t.Fatalf("expected ListObjectVersions to remain cached at 1 call, got %d", calls)
	}

	mock.mu.Lock()
	defer mock.mu.Unlock()
	if len(mock.versions) != 0 {
		t.Fatalf("expected all R2 objects deleted, got %+v", mock.versions)
	}

	// Verify compile-time interface contract
	var _ blobkit.PermanentDeleter = driver
}
