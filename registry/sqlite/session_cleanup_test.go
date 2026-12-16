package sqlite_test

import (
	"context"
	"testing"
	"time"

	"github.com/suhwr/blobkit"
	"github.com/suhwr/blobkit/registry/sqlite"
)

func TestSQLiteStore_ScopedAndTerminalSessionQueries(t *testing.T) {
	ctx := context.Background()
	store, err := sqlite.New(sqlite.Config{FilePath: ":memory:", AutoMigrate: true})
	if err != nil {
		t.Fatalf("init sqlite store failed: %v", err)
	}
	defer store.Close()

	past := time.Now().UTC().Add(-time.Hour)
	sessions := []*blobkit.UploadSession{
		{ID: "active-s3", Provider: "s3", Status: blobkit.SessionActive, ExpiresAt: past},
		{ID: "active-other", Provider: "other", Status: blobkit.SessionActive, ExpiresAt: past.Add(-time.Minute)},
		{ID: "committed-s3", Provider: "s3", Status: blobkit.SessionCommitted, ExpiresAt: past},
		{ID: "aborted-s3", Provider: "s3", Status: blobkit.SessionAborted, ExpiresAt: past},
	}
	for _, sess := range sessions {
		if err := store.SaveSession(ctx, sess); err != nil {
			t.Fatalf("SaveSession(%s) failed: %v", sess.ID, err)
		}
	}

	scoped, err := store.FindStaleSessionsForProviders(ctx, time.Now().UTC(), []string{"s3"}, false, 10)
	if err != nil {
		t.Fatalf("FindStaleSessionsForProviders failed: %v", err)
	}
	if len(scoped) != 1 || scoped[0].ID != "active-s3" {
		t.Fatalf("expected only active-s3, got %+v", scoped)
	}

	terminal, err := store.FindStaleTerminalSessions(ctx, time.Now().UTC(), 10)
	if err != nil {
		t.Fatalf("FindStaleTerminalSessions failed: %v", err)
	}
	if len(terminal) != 2 {
		t.Fatalf("expected 2 terminal sessions, got %+v", terminal)
	}
}
