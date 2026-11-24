package lifecycle_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/suhwr/blobkit"
	"github.com/suhwr/blobkit/lifecycle"
	"github.com/suhwr/blobkit/provider/memory"
	"github.com/suhwr/blobkit/registry"
	"github.com/suhwr/blobkit/router"
)

func TestSweeper_RunOnce(t *testing.T) {
	ctx := context.Background()
	driver := memory.NewDriver(memory.Config{Name: "mem-sweep"})
	store := registry.NewMemoryStore()

	client, err := blobkit.New(
		blobkit.WithDriver(driver),
		blobkit.WithRegistry(store),
	)
	if err != nil {
		t.Fatalf("failed to init client: %v", err)
	}
	defer client.Close()

	// 1. Create expired object
	past := time.Now().Add(-10 * time.Minute)
	expiredObj, err := client.Put(ctx, strings.NewReader("expired content"), blobkit.PutOptions{
		Namespace: "ephemeral",
		Filename:  "token.txt",
		ExpiresAt: &past,
	})
	if err != nil {
		t.Fatalf("Put expired failed: %v", err)
	}

	// 2. Create soft-deleted object with past deletion timestamp
	softObj, err := client.Put(ctx, strings.NewReader("soft-deleted content"), blobkit.PutOptions{
		Namespace: "trash",
		Filename:  "trash.txt",
	})
	if err != nil {
		t.Fatalf("Put soft failed: %v", err)
	}
	if err := client.SoftDelete(ctx, softObj.ID); err != nil {
		t.Fatalf("SoftDelete failed: %v", err)
	}
	// Manually backdate DeletedAt in store for testing TTL purge
	softRec, _ := store.GetByID(ctx, softObj.ID)
	if softRec == nil {
		// find via soft-deleted filter
		recs, _ := store.Find(ctx, registry.Filter{ObjectID: softObj.ID, Status: blobkit.StateDeleted})
		if len(recs) > 0 {
			softRec = &recs[0]
		}
	}
	if softRec != nil {
		twoHoursAgo := time.Now().Add(-2 * time.Hour)
		softRec.DeletedAt = &twoHoursAgo
		_ = store.Save(ctx, softRec)
	}

	// 3. Create stale upload session
	staleSess, err := client.InitiateResumableUpload(ctx, blobkit.PutOptions{
		Namespace: "uploads",
		Filename:  "stale.bin",
	}, 1024, time.Hour)
	if err != nil {
		t.Fatalf("InitiateResumableUpload failed: %v", err)
	}
	sRec, _ := store.GetSession(ctx, staleSess.ID)
	if sRec != nil {
		sRec.ExpiresAt = time.Now().Add(-10 * time.Minute)
		_ = store.SaveSession(ctx, sRec)
	}

	sweeper, err := lifecycle.NewSweeper(client, lifecycle.SweeperConfig{
		SoftDeleteTTL:     1 * time.Hour,
		MultipartStaleTTL: 5 * time.Minute,
		BatchSize:         50,
	})
	if err != nil {
		t.Fatalf("NewSweeper failed: %v", err)
	}

	result, err := sweeper.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}

	if result.ExpiredPurged != 1 {
		t.Fatalf("expected 1 expired purged, got %d", result.ExpiredPurged)
	}
	if result.SoftDeletePurged != 1 {
		t.Fatalf("expected 1 soft-deleted purged, got %d", result.SoftDeletePurged)
	}
	if result.SessionsAborted != 1 {
		t.Fatalf("expected 1 session aborted, got %d", result.SessionsAborted)
	}

	// Verify expired object does not exist
	existsExpired, _ := client.Exists(ctx, expiredObj.ID)
	if existsExpired {
		t.Fatal("expected expired object to be permanently purged")
	}

	// Verify soft-deleted object does not exist
	existsSoft, _ := client.Exists(ctx, softObj.ID)
	if existsSoft {
		t.Fatal("expected soft-deleted object to be permanently purged")
	}

	// Verify session aborted
	_, err = client.ListSessionParts(ctx, staleSess.ID)
	if !blobkit.IsNotFound(err) && err != blobkit.ErrSessionNotFound {
		t.Fatalf("expected session not found after sweep abort, got %v", err)
	}
}

func TestSweeper_StartStop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	driver := memory.NewDriver(memory.Config{Name: "mem-sweep-loop"})
	client, err := blobkit.New(blobkit.WithDriver(driver))
	if err != nil {
		t.Fatalf("failed to init client: %v", err)
	}
	defer client.Close()

	sweeper, err := lifecycle.NewSweeper(client, lifecycle.SweeperConfig{
		Interval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSweeper failed: %v", err)
	}

	if err := sweeper.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	// Start second time should return error
	if err := sweeper.Start(ctx); err == nil {
		t.Fatal("expected error on double Start")
	}

	time.Sleep(120 * time.Millisecond)
	sweeper.Stop()
}

func TestSweeper_ConcurrentStop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	driver := memory.NewDriver(memory.Config{Name: "mem-sweep-concurrent"})
	client, err := blobkit.New(blobkit.WithDriver(driver))
	if err != nil {
		t.Fatalf("failed to init client: %v", err)
	}
	defer client.Close()

	sweeper, err := lifecycle.NewSweeper(client, lifecycle.SweeperConfig{
		Interval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSweeper failed: %v", err)
	}

	if err := sweeper.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	// Call Stop from multiple goroutines concurrently
	const workers = 10
	errChan := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("Stop panicked: %v", r)
				}
				errChan <- nil
			}()
			sweeper.Stop()
		}()
	}

	for i := 0; i < workers; i++ {
		<-errChan
	}
}

func TestSweeper_MultiServiceProviderIsolation(t *testing.T) {
	ctx := context.Background()
	sharedStore := registry.NewMemoryStore()

	r2Driver := memory.NewDriver(memory.Config{Name: "r2-primary"})
	b2Driver := memory.NewDriver(memory.Config{Name: "b2-primary"})

	// Service A (e.g. bot engine): owns both r2-primary and b2-primary
	nsRouter := router.NewNamespaceRouter(r2Driver)
	nsRouter.Register("temp", b2Driver)
	clientA, err := blobkit.New(
		blobkit.WithRouter(nsRouter),
		blobkit.WithRegistry(sharedStore),
	)
	if err != nil {
		t.Fatalf("init clientA failed: %v", err)
	}
	defer clientA.Close()

	// Service B (e.g. web backend): ONLY owns r2-primary, shares same DB registry
	clientB, err := blobkit.New(
		blobkit.WithDriver(r2Driver),
		blobkit.WithRegistry(sharedStore),
	)
	if err != nil {
		t.Fatalf("init clientB failed: %v", err)
	}
	defer clientB.Close()

	past := time.Now().UTC().Add(-10 * time.Minute)
	objR2, err := clientA.Put(ctx, strings.NewReader("r2-expired"), blobkit.PutOptions{
		Namespace: "status/cache",
		Filename:  "r2.jpg",
		ExpiresAt: &past,
	})
	if err != nil {
		t.Fatalf("Put r2 failed: %v", err)
	}
	objB2, err := clientA.Put(ctx, strings.NewReader("b2-expired"), blobkit.PutOptions{
		Namespace: "temp",
		Filename:  "b2.mp4",
		ExpiresAt: &past,
	})
	if err != nil {
		t.Fatalf("Put b2 failed: %v", err)
	}

	// Client B sweeps: MUST purge only r2-primary with ZERO errors (must NOT fail on b2-primary)
	sweeperB, err := lifecycle.NewSweeper(clientB, lifecycle.SweeperConfig{BatchSize: 10})
	if err != nil {
		t.Fatalf("NewSweeper B failed: %v", err)
	}
	resB, err := sweeperB.RunOnce(ctx)
	if err != nil {
		t.Fatalf("clientB RunOnce returned unexpected error on unregistered provider: %v", err)
	}
	if resB.ExpiredPurged != 1 {
		t.Fatalf("expected clientB to purge 1 r2 object, got %d", resB.ExpiredPurged)
	}

	if exists, _ := clientA.Exists(ctx, objR2.ID); exists {
		t.Fatal("expected R2 object to be purged by clientB")
	}
	if exists, _ := clientA.Exists(ctx, objB2.ID); !exists {
		t.Fatal("expected B2 object to remain intact until clientA sweeps it")
	}

	// Client A sweeps: purges b2-primary cleanly
	sweeperA, err := lifecycle.NewSweeper(clientA, lifecycle.SweeperConfig{BatchSize: 10})
	if err != nil {
		t.Fatalf("NewSweeper A failed: %v", err)
	}
	resA, err := sweeperA.RunOnce(ctx)
	if err != nil {
		t.Fatalf("clientA RunOnce failed: %v", err)
	}
	if resA.ExpiredPurged != 1 {
		t.Fatalf("expected clientA to purge 1 b2 object, got %d", resA.ExpiredPurged)
	}
	if exists, _ := clientA.Exists(ctx, objB2.ID); exists {
		t.Fatal("expected B2 object to be purged by clientA")
	}
}

func TestSweeper_DrainMultipleBatchesAndLockedNonStarvation(t *testing.T) {
	ctx := context.Background()
	driver := memory.NewDriver(memory.Config{Name: "mem-drain"})
	store := registry.NewMemoryStore()

	client, err := blobkit.New(
		blobkit.WithDriver(driver),
		blobkit.WithRegistry(store),
	)
	if err != nil {
		t.Fatalf("init client failed: %v", err)
	}
	defer client.Close()

	past := time.Now().UTC().Add(-1 * time.Hour)
	futureRetention := time.Now().UTC().Add(24 * time.Hour)

	// 4 locked objects (2 LegalHold, 2 active RetentionUntil) that expired earlier than unlocked ones
	olderPast := time.Now().UTC().Add(-2 * time.Hour)
	for i := 0; i < 2; i++ {
		_, err := client.Put(ctx, strings.NewReader("legal-hold"), blobkit.PutOptions{
			Namespace: "temp",
			Filename:  fmt.Sprintf("hold-%d.txt", i),
			ExpiresAt: &olderPast,
			LegalHold: true,
		})
		if err != nil {
			t.Fatalf("Put legal hold failed: %v", err)
		}
		_, err = client.Put(ctx, strings.NewReader("retention"), blobkit.PutOptions{
			Namespace:      "temp",
			Filename:       fmt.Sprintf("ret-%d.txt", i),
			ExpiresAt:      &olderPast,
			RetentionUntil: &futureRetention,
		})
		if err != nil {
			t.Fatalf("Put retention failed: %v", err)
		}
	}

	// 11 unlocked expired objects (exceeds BatchSize=3, must drain in multiple batches)
	for i := 0; i < 11; i++ {
		_, err := client.Put(ctx, strings.NewReader("expired"), blobkit.PutOptions{
			Namespace: "temp",
			Filename:  fmt.Sprintf("exp-%d.txt", i),
			ExpiresAt: &past,
		})
		if err != nil {
			t.Fatalf("Put expired failed: %v", err)
		}
	}

	// Also create 1 stale aborted record older than AbortedTTL
	staleAborted := &blobkit.Record{
		ObjectID:  "aborted-stale-1",
		Namespace: "temp",
		Key:       "temp/aborted.bin",
		Provider:  "mem-drain",
		Status:    blobkit.StateAborted,
		CreatedAt: time.Now().UTC().Add(-48 * time.Hour),
		UpdatedAt: time.Now().UTC().Add(-48 * time.Hour),
	}
	if err := store.Save(ctx, staleAborted); err != nil {
		t.Fatalf("save aborted failed: %v", err)
	}
	// Backdate UpdatedAt (Save overwrites UpdatedAt to now, so test with very short AbortedTTL below)
	time.Sleep(5 * time.Millisecond)

	sweeper, err := lifecycle.NewSweeper(client, lifecycle.SweeperConfig{
		BatchSize:  3,
		MaxBatches: 20,
		AbortedTTL: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSweeper failed: %v", err)
	}

	res, err := sweeper.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}
	if res.ExpiredPurged != 11 {
		t.Fatalf("expected all 11 unlocked expired objects drained across batches, got %d", res.ExpiredPurged)
	}
	if res.AbortedPurged != 1 {
		t.Fatalf("expected 1 stale aborted record purged, got %d", res.AbortedPurged)
	}

	remaining, err := store.Find(ctx, blobkit.Filter{Status: blobkit.StateCommitted})
	if err != nil {
		t.Fatalf("Find remaining failed: %v", err)
	}
	if len(remaining) != 4 {
		t.Fatalf("expected 4 locked records preserved, got %d", len(remaining))
	}
}

func TestSweeper_Start_RunOnStartAndCallback(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	driver := memory.NewDriver(memory.Config{Name: "mem-cb"})
	store := registry.NewMemoryStore()
	client, err := blobkit.New(blobkit.WithDriver(driver), blobkit.WithRegistry(store))
	if err != nil {
		t.Fatalf("init client failed: %v", err)
	}
	defer client.Close()

	past := time.Now().UTC().Add(-5 * time.Minute)
	_, err = client.Put(ctx, strings.NewReader("gone"), blobkit.PutOptions{
		Namespace: "temp",
		Filename:  "gone.txt",
		ExpiresAt: &past,
	})
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	var purged atomic.Int32
	done := make(chan struct{}, 1)
	sweeper, err := lifecycle.NewSweeper(client, lifecycle.SweeperConfig{
		Interval:   time.Hour,
		RunOnStart: true,
		OnSweep: func(res *lifecycle.SweepResult, err error) {
			if err == nil && res != nil {
				purged.Add(int32(res.ExpiredPurged))
			}
			select {
			case done <- struct{}{}:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("NewSweeper failed: %v", err)
	}

	if err := sweeper.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer sweeper.Stop()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for RunOnStart OnSweep callback")
	}
	if purged.Load() != 1 {
		t.Fatalf("expected 1 expired object purged on startup, got %d", purged.Load())
	}
}

