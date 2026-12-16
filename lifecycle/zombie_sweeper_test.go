package lifecycle_test

import (
	"context"
	"testing"
	"time"

	"github.com/suhwr/blobkit"
	"github.com/suhwr/blobkit/lifecycle"
	"github.com/suhwr/blobkit/provider/memory"
	"github.com/suhwr/blobkit/registry"
)

func TestSweeper_PurgesPendingAbortedAndTerminalSessions(t *testing.T) {
	ctx := context.Background()
	driver := memory.NewDriver(memory.Config{Name: "mem-zombie"})
	store := registry.NewMemoryStore()
	client, err := blobkit.New(
		blobkit.WithDriver(driver),
		blobkit.WithRegistry(store),
	)
	if err != nil {
		t.Fatalf("init client failed: %v", err)
	}
	defer client.Close()

	now := time.Now().UTC()
	// Stale unlocked pending/aborted records must be purged; locked records stay protected
	// (and must not starve cleanup of unlocked records sharing the same batch).
	if err := store.Save(ctx, &blobkit.Record{
		ObjectID:  "pending-stale",
		Key:       "pending.bin",
		Provider:  "mem-zombie",
		Status:    blobkit.StatePending,
		CreatedAt: now,
		UpdatedAt: now,
	}); err != nil {
		t.Fatalf("save pending failed: %v", err)
	}
	if err := store.Save(ctx, &blobkit.Record{
		ObjectID:  "pending-locked",
		Key:       "pending-locked.bin",
		Provider:  "mem-zombie",
		Status:    blobkit.StatePending,
		LegalHold: true,
		CreatedAt: now,
		UpdatedAt: now,
	}); err != nil {
		t.Fatalf("save locked pending failed: %v", err)
	}
	if err := store.Save(ctx, &blobkit.Record{
		ObjectID:  "aborted-stale",
		Key:       "aborted.bin",
		Provider:  "mem-zombie",
		Status:    blobkit.StateAborted,
		CreatedAt: now,
		UpdatedAt: now,
	}); err != nil {
		t.Fatalf("save aborted failed: %v", err)
	}
	if err := store.Save(ctx, &blobkit.Record{
		ObjectID:       "aborted-locked",
		Key:            "aborted-locked.bin",
		Provider:       "mem-zombie",
		Status:         blobkit.StateAborted,
		RetentionUntil: func() *time.Time { v := now.Add(24 * time.Hour); return &v }(),
		CreatedAt:      now,
		UpdatedAt:      now,
	}); err != nil {
		t.Fatalf("save locked aborted failed: %v", err)
	}

	past := now.Add(-48 * time.Hour)
	terminal := []struct {
		id     string
		status blobkit.SessionState
	}{
		{id: "sess-committed", status: blobkit.SessionCommitted},
		{id: "sess-aborted", status: blobkit.SessionAborted},
	}
	for _, tc := range terminal {
		if err := store.SaveSession(ctx, &blobkit.UploadSession{
			ID:        tc.id,
			ObjectID:  "obj-" + tc.id,
			Key:       tc.id + ".bin",
			Provider:  "mem-zombie",
			UploadID:  "upload-" + tc.id,
			PartSize:  1024,
			Status:    tc.status,
			ExpiresAt: past,
			CreatedAt: past,
		}); err != nil {
			t.Fatalf("save terminal session failed: %v", err)
		}
	}
	time.Sleep(5 * time.Millisecond)

	sweeper, err := lifecycle.NewSweeper(client, lifecycle.SweeperConfig{
		BatchSize:         10,
		MultipartStaleTTL: time.Millisecond,
		AbortedTTL:        time.Millisecond,
		PendingTTL:        time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSweeper failed: %v", err)
	}
	res, err := sweeper.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}
	if res.PendingPurged != 1 || res.AbortedPurged != 1 {
		t.Fatalf("expected pending=1 aborted=1 purged, got %+v", res)
	}
	if res.SessionsPruned != 2 {
		t.Fatalf("expected 2 terminal sessions pruned, got %d", res.SessionsPruned)
	}
	for _, tc := range []struct {
		status blobkit.LifecycleState
		want   int
	}{
		{blobkit.StatePending, 1},
		{blobkit.StateAborted, 1},
	} {
		recs, _ := store.Find(ctx, blobkit.Filter{Status: tc.status})
		if len(recs) != tc.want {
			t.Fatalf("expected %d %s record(s) left (locked only), got %d", tc.want, tc.status, len(recs))
		}
		if recs[0].ObjectID != string(tc.status)+"-locked" {
			t.Fatalf("expected locked %s record preserved, got %+v", tc.status, recs[0])
		}
	}
	for _, tc := range terminal {
		if _, err := store.GetSession(ctx, tc.id); err == nil {
			t.Fatalf("expected terminal session %s pruned", tc.id)
		}
	}
}

func TestSweeper_DoesNotStarveSessionsAcrossProviders(t *testing.T) {
	ctx := context.Background()
	driver := memory.NewDriver(memory.Config{Name: "local-provider"})
	store := registry.NewMemoryStore()
	client, err := blobkit.New(
		blobkit.WithDriver(driver),
		blobkit.WithRegistry(store),
	)
	if err != nil {
		t.Fatalf("init client failed: %v", err)
	}
	defer client.Close()

	past := time.Now().UTC().Add(-48 * time.Hour)
	// Foreign session expires earlier and would fill a BatchSize=1 page if unfiltered.
	for _, sess := range []struct {
		id       string
		provider string
		offset   time.Duration
	}{
		{id: "foreign-session", provider: "other-provider", offset: -time.Hour},
		{id: "local-session", provider: "local-provider", offset: 0},
	} {
		objectID := "obj-" + sess.id
		if err := store.Save(ctx, &blobkit.Record{
			ObjectID:  objectID,
			Key:       sess.id + ".bin",
			Provider:  sess.provider,
			Status:    blobkit.StatePending,
			CreatedAt: past,
			UpdatedAt: past,
		}); err != nil {
			t.Fatalf("save record failed: %v", err)
		}
		if err := store.SaveSession(ctx, &blobkit.UploadSession{
			ID:        sess.id,
			ObjectID:  objectID,
			Key:       sess.id + ".bin",
			Provider:  sess.provider,
			UploadID:  "upload-" + sess.id,
			PartSize:  1024,
			Status:    blobkit.SessionActive,
			ExpiresAt: past.Add(sess.offset),
			CreatedAt: past,
		}); err != nil {
			t.Fatalf("save session failed: %v", err)
		}
	}

	sweeper, err := lifecycle.NewSweeper(client, lifecycle.SweeperConfig{
		BatchSize:         1,
		MultipartStaleTTL: time.Millisecond,
		AbortedTTL:        -time.Second,
		PendingTTL:        -time.Second,
	})
	if err != nil {
		t.Fatalf("NewSweeper failed: %v", err)
	}
	res, err := sweeper.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}
	if res.SessionsAborted != 1 {
		t.Fatalf("expected local provider session aborted, got %+v", res)
	}
	if _, err := store.GetSession(ctx, "local-session"); err == nil {
		t.Fatal("expected local session removed after abort")
	}
	if sess, err := store.GetSession(ctx, "foreign-session"); err != nil || sess.Status != blobkit.SessionActive {
		t.Fatalf("foreign session must remain untouched, got %+v err=%v", sess, err)
	}
}
