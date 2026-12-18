package blobkit_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/suhwr/blobkit"
	"github.com/suhwr/blobkit/provider/memory"
	"github.com/suhwr/blobkit/registry"
)

type failingSessionStore struct {
	*registry.MemoryStore
	failSaveSession bool
	failDelete      bool
}

func (s *failingSessionStore) SaveSession(ctx context.Context, session *blobkit.UploadSession) error {
	if s.failSaveSession {
		return errors.New("simulated session save failure")
	}
	return s.MemoryStore.SaveSession(ctx, session)
}

func (s *failingSessionStore) DeleteSession(ctx context.Context, sessionID string) error {
	if s.failDelete {
		s.failDelete = false
		return errors.New("simulated session delete failure")
	}
	return s.MemoryStore.DeleteSession(ctx, sessionID)
}

func TestAbortResumableUpload_RejectsCommittedSession(t *testing.T) {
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

	session, err := client.InitiateResumableUpload(ctx, blobkit.PutOptions{
		Filename: "committed.bin",
	}, 1024, time.Hour)
	if err != nil {
		t.Fatalf("InitiateResumableUpload failed: %v", err)
	}
	payload := []byte("committed payload")
	if _, err := client.UploadPart(ctx, session.ID, 1, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("UploadPart failed: %v", err)
	}
	obj, err := client.CommitResumableUpload(ctx, session.ID)
	if err != nil {
		t.Fatalf("CommitResumableUpload failed: %v", err)
	}

	// Aborting a committed session must be rejected and must not downgrade the live object.
	if err := client.AbortResumableUpload(ctx, session.ID); err == nil {
		t.Fatal("expected error aborting committed session")
	}
	rec, err := store.GetByID(ctx, obj.ID)
	if err != nil || rec.Status != blobkit.StateCommitted {
		t.Fatalf("expected committed record to remain intact, got %+v, err=%v", rec, err)
	}
	if exists, err := client.Exists(ctx, obj.ID); err != nil || !exists {
		t.Fatalf("expected committed object to remain readable, exists=%v err=%v", exists, err)
	}
}

func TestAbortResumableUpload_DeleteFailureRetriesCleanly(t *testing.T) {
	ctx := context.Background()
	driver := memory.NewDriver(memory.Config{Name: "mem-retry"})
	base := registry.NewMemoryStore()
	store := &failingSessionStore{MemoryStore: base, failDelete: true}
	client, err := blobkit.New(
		blobkit.WithDriver(driver),
		blobkit.WithRegistry(store),
	)
	if err != nil {
		t.Fatalf("init client failed: %v", err)
	}
	defer client.Close()

	session, err := client.InitiateResumableUpload(ctx, blobkit.PutOptions{Filename: "retry.bin"}, 1024, time.Hour)
	if err != nil {
		t.Fatalf("InitiateResumableUpload failed: %v", err)
	}
	if _, err := client.UploadPart(ctx, session.ID, 1, bytes.NewReader([]byte("data")), 4); err != nil {
		t.Fatalf("UploadPart failed: %v", err)
	}
	if err := client.AbortResumableUpload(ctx, session.ID); err == nil {
		t.Fatal("expected first abort to report delete failure")
	}
	// The session must remain active (not stuck as an unreachable aborted row) so a retry can clean it.
	sess, err := store.GetSession(ctx, session.ID)
	if err != nil || sess.Status != blobkit.SessionActive {
		t.Fatalf("expected active session after delete failure, got %+v, err=%v", sess, err)
	}
	_ = client.AbortResumableUpload(ctx, session.ID)
	if _, err := store.GetSession(ctx, session.ID); !errors.Is(err, blobkit.ErrSessionNotFound) {
		t.Fatalf("expected session removed after retry, got %v", err)
	}
	aborted, _ := store.Find(ctx, blobkit.Filter{Status: blobkit.StateAborted})
	if len(aborted) != 1 {
		t.Fatalf("expected object record marked aborted, got %d", len(aborted))
	}
}

func TestInitiateResumableUpload_SaveSessionFailureMarksAborted(t *testing.T) {
	ctx := context.Background()
	driver := memory.NewDriver(memory.Config{Name: "mem-savefail"})
	store := &failingSessionStore{MemoryStore: registry.NewMemoryStore(), failSaveSession: true}
	client, err := blobkit.New(
		blobkit.WithDriver(driver),
		blobkit.WithRegistry(store),
	)
	if err != nil {
		t.Fatalf("init client failed: %v", err)
	}
	defer client.Close()

	if _, err := client.InitiateResumableUpload(ctx, blobkit.PutOptions{Filename: "fail.bin"}, 1024, time.Hour); err == nil {
		t.Fatal("expected InitiateResumableUpload to fail")
	}
	pending, _ := store.Find(ctx, blobkit.Filter{Status: blobkit.StatePending})
	if len(pending) != 0 {
		t.Fatalf("expected no pending zombie records, got %d", len(pending))
	}
	aborted, _ := store.Find(ctx, blobkit.Filter{Status: blobkit.StateAborted})
	if len(aborted) != 1 {
		t.Fatalf("expected 1 aborted record, got %d", len(aborted))
	}
}

func TestPutFailedOverwritePreservesPreviousRecord(t *testing.T) {
	ctx := context.Background()
	driver := memory.NewDriver(memory.Config{Name: "mem-overwrite"})
	base := registry.NewMemoryStore()
	store := &faultyRegistryStore{MemoryStore: base}
	client, err := blobkit.New(
		blobkit.WithDriver(driver),
		blobkit.WithRegistry(store),
	)
	if err != nil {
		t.Fatalf("init client failed: %v", err)
	}
	defer client.Close()

	obj, err := client.Put(ctx, bytes.NewReader([]byte("original")), blobkit.PutOptions{
		Key: "overwrite.bin",
	})
	if err != nil {
		t.Fatalf("initial Put failed: %v", err)
	}
	store.failOnCommitted = true
	store.failErr = errors.New("db down during commit")
	if _, err := client.Put(ctx, bytes.NewReader([]byte("replacement")), blobkit.PutOptions{
		Key: "overwrite.bin",
	}); err == nil {
		t.Fatal("expected overwrite Put to fail")
	}
	store.failOnCommitted = false

	rec, err := store.GetByID(ctx, obj.ID)
	if err != nil || rec.Status != blobkit.StateCommitted {
		t.Fatalf("expected previous committed record preserved, got %+v, err=%v", rec, err)
	}
	aborted, _ := store.Find(ctx, blobkit.Filter{Status: blobkit.StateAborted})
	if len(aborted) != 0 {
		t.Fatalf("expected no aborted zombie from failed overwrite, got %d", len(aborted))
	}
}
