package blobkit_test

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/suhwr/blobkit"
	"github.com/suhwr/blobkit/cache"
	"github.com/suhwr/blobkit/key"
	"github.com/suhwr/blobkit/provider/memory"
	"github.com/suhwr/blobkit/registry"
	"github.com/suhwr/blobkit/registry/sqlite"
)

type countingStore struct {
	*registry.MemoryStore
	getByIDCalls    atomic.Int64
	getByKeyCalls   atomic.Int64
	batchIDsCalls   atomic.Int64
	batchKeysCalls  atomic.Int64
	batchDelCalls   atomic.Int64
	keysetCalls     atomic.Int64
	restoreBeforeDel func()
}

func (s *countingStore) GetByID(ctx context.Context, id string) (*blobkit.Record, error) {
	s.getByIDCalls.Add(1)
	return s.MemoryStore.GetByID(ctx, id)
}

func (s *countingStore) GetByKey(ctx context.Context, key string) (*blobkit.Record, error) {
	s.getByKeyCalls.Add(1)
	return s.MemoryStore.GetByKey(ctx, key)
}

func (s *countingStore) GetByIDsIncludingDeleted(ctx context.Context, ids []string) ([]blobkit.Record, error) {
	s.batchIDsCalls.Add(1)
	return s.MemoryStore.GetByIDsIncludingDeleted(ctx, ids)
}

func (s *countingStore) GetByKeys(ctx context.Context, keys []string) ([]blobkit.Record, error) {
	s.batchKeysCalls.Add(1)
	return s.MemoryStore.GetByKeys(ctx, keys)
}

func (s *countingStore) HardDeleteBatchConditionally(ctx context.Context, onlyNotCommittedIDs, committedIDs []string) (int64, error) {
	if s.restoreBeforeDel != nil {
		s.restoreBeforeDel()
	}
	s.batchDelCalls.Add(1)
	return s.MemoryStore.HardDeleteBatchConditionally(ctx, onlyNotCommittedIDs, committedIDs)
}

func (s *countingStore) FindCommittedAfter(ctx context.Context, afterObjectID string, limit int) ([]blobkit.Record, error) {
	s.keysetCalls.Add(1)
	return s.MemoryStore.FindCommittedAfter(ctx, afterObjectID, limit)
}

func TestResolveTarget_WithCache_SingleflightAndEpochFencing(t *testing.T) {
	ctx := context.Background()
	memDriver := memory.NewDriver(memory.Config{
		Name:          "mem-cdn",
		Bucket:        "b1",
		PublicBaseURL: "https://cdn.example.com",
	})
	store := &countingStore{MemoryStore: registry.NewMemoryStore()}
	lru := cache.NewLRUCache(1000)

	client, err := blobkit.New(
		blobkit.WithDriver(memDriver),
		blobkit.WithRegistry(store),
		blobkit.WithCache(lru),
		blobkit.WithKeyGenerator(key.NewUUIDv7Generator()),
	)
	if err != nil {
		t.Fatalf("New client failed: %v", err)
	}
	defer client.Close()

	obj, err := client.Put(ctx, bytes.NewReader([]byte("hello world")), blobkit.PutOptions{
		Namespace: "avatars",
		Filename:  "avatar.png",
	})
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	store.getByIDCalls.Store(0)
	store.getByKeyCalls.Store(0)

	// Run 25 concurrent ResolveURL calls while cold: resolveSF collapses them to 1 GetByID call,
	// and subsequent ResolveURL + Get calls hit L1 cache with zero DB round-trips.
	var wg sync.WaitGroup
	errs := make(chan error, 25)
	for i := 0; i < 25; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			u, err := client.ResolveURL(ctx, obj.ID)
			if err != nil {
				errs <- err
				return
			}
			if !strings.HasPrefix(u, "https://cdn.example.com/") {
				errs <- fmt.Errorf("unexpected URL: %s", u)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("concurrent ResolveURL error: %v", e)
	}

	if got := store.getByIDCalls.Load(); got != 1 {
		t.Fatalf("expected resolveSF to collapse cold ResolveURL burst to 1 GetByID call, got %d", got)
	}

	for i := 0; i < 20; i++ {
		if _, err := client.ResolveURL(ctx, obj.ID); err != nil {
			t.Fatalf("cached ResolveURL failed: %v", err)
		}
		if _, err := client.ResolveURL(ctx, obj.Key); err != nil {
			t.Fatalf("cached ResolveURL by key failed: %v", err)
		}
	}
	if got := store.getByIDCalls.Load() + store.getByKeyCalls.Load(); got != 1 {
		t.Fatalf("expected zero extra DB queries on cached hits, got total=%d", got)
	}

	// SoftDelete invalidates cache & bumps epoch; ResolveURL must now fail.
	if err := client.SoftDelete(ctx, obj.ID); err != nil {
		t.Fatalf("SoftDelete failed: %v", err)
	}
	if _, err := client.ResolveURL(ctx, obj.ID); !blobkit.IsNotFound(err) {
		t.Fatalf("expected ErrObjectNotFound after SoftDelete, got %v", err)
	}

	// Restore invalidates negative cache entry; ResolveURL must succeed again.
	if err := client.Restore(ctx, obj.ID); err != nil {
		t.Fatalf("Restore failed: %v", err)
	}
	u, err := client.ResolveURL(ctx, obj.ID)
	if err != nil || !strings.HasPrefix(u, "https://cdn.example.com/") {
		t.Fatalf("expected restored URL after Restore, got %q err=%v", u, err)
	}
}

func TestPermanentDeleteBatch_TwoQueryAndConcurrentRestoreSafety(t *testing.T) {
	ctx := context.Background()
	memDriver := memory.NewDriver(memory.Config{Name: "mem-batch", Bucket: "b1"})
	store := &countingStore{MemoryStore: registry.NewMemoryStore()}

	client, err := blobkit.New(
		blobkit.WithDriver(memDriver),
		blobkit.WithRegistry(store),
		blobkit.WithKeyGenerator(key.NewUUIDv7Generator()),
	)
	if err != nil {
		t.Fatalf("New client failed: %v", err)
	}
	defer client.Close()

	// Create 15 soft-deleted objects + 1 restored concurrently + 1 expired committed object
	ids := make([]string, 0, 15)
	for i := 0; i < 15; i++ {
		o, putErr := client.Put(ctx, bytes.NewReader([]byte("payload")), blobkit.PutOptions{
			Namespace: "temp",
			Filename:  fmt.Sprintf("f_%d.txt", i),
		})
		if putErr != nil {
			t.Fatalf("Put failed: %v", putErr)
		}
		if delErr := client.SoftDelete(ctx, o.ID); delErr != nil {
			t.Fatalf("SoftDelete failed: %v", delErr)
		}
		ids = append(ids, o.ID)
	}

	expiredObj, err := client.Put(ctx, bytes.NewReader([]byte("expired")), blobkit.PutOptions{
		Namespace: "temp",
		Filename:  "expired.txt",
	})
	if err != nil {
		t.Fatalf("Put expired failed: %v", err)
	}
	ids = append(ids, expiredObj.ID)

	// Simulate concurrent Restore of ids[0] right before HardDeleteBatchConditionally executes!
	store.restoreBeforeDel = func() {
		_ = store.MemoryStore.UpdateStatus(ctx, ids[0], blobkit.StateCommitted)
	}

	store.getByIDCalls.Store(0)
	store.getByKeyCalls.Store(0)
	store.batchIDsCalls.Store(0)
	store.batchDelCalls.Store(0)

	deleted, err := client.PermanentDeleteBatch(ctx, ids)
	if err != nil {
		t.Fatalf("PermanentDeleteBatch failed: %v", err)
	}
	if len(deleted) != len(ids) {
		t.Fatalf("expected %d driver deletes, got %d", len(ids), len(deleted))
	}

	// Verify batch lookup & delete avoided per-item GetByID/GetByKey N+1 queries!
	if store.batchIDsCalls.Load() != 1 || store.batchDelCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 batch SELECT + 1 batch DELETE, got select=%d delete=%d",
			store.batchIDsCalls.Load(), store.batchDelCalls.Load())
	}
	if store.getByIDCalls.Load() != 0 || store.getByKeyCalls.Load() != 0 {
		t.Fatalf("expected zero single-row GetByID/GetByKey calls in batch path, got id=%d key=%d",
			store.getByIDCalls.Load(), store.getByKeyCalls.Load())
	}

	// Concurrently restored ids[0] must NOT be purged from registry; expiredObj & ids[1:] MUST be gone.
	restoredRec, rErr := store.MemoryStore.GetByID(ctx, ids[0])
	if rErr != nil || restoredRec.Status != blobkit.StateCommitted {
		t.Fatalf("concurrently restored record should be preserved as COMMITTED, got rec=%v err=%v", restoredRec, rErr)
	}
	if _, err := store.MemoryStore.GetByID(ctx, expiredObj.ID); !blobkit.IsNotFound(err) {
		t.Fatalf("expected expired committed object to be purged from registry, got err=%v", err)
	}
}

func TestSQLiteRegistry_MetadataEmptyJSON_NoDuplicateStorageKeyIndex_BatchAndReconcile(t *testing.T) {
	ctx := context.Background()
	dbPath := fmt.Sprintf("%s/blobkit_test.db", t.TempDir())
	store, err := sqlite.New(sqlite.Config{
		FilePath:    dbPath,
		WAL:         true,
		AutoMigrate: true,
	})
	if err != nil {
		t.Fatalf("sqlite.New failed: %v", err)
	}
	defer store.Close()

	// 1. Verify redundant idx_blobkit_records_storage_key is NOT created
	var dupCount int
	err = store.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_blobkit_records_storage_key'`,
	).Scan(&dupCount)
	if err != nil {
		t.Fatalf("sqlite_master query failed: %v", err)
	}
	if dupCount != 0 {
		t.Fatalf("expected idx_blobkit_records_storage_key to be absent, got count=%d", dupCount)
	}

	// 2. Verify nil metadata saves as "{}" (not "null")
	memDriver := memory.NewDriver(memory.Config{Name: "mem-sql", Bucket: "b1"})
	client, err := blobkit.New(
		blobkit.WithDriver(memDriver),
		blobkit.WithRegistry(store),
		blobkit.WithCache(cache.NewLRUCache(100)),
	)
	if err != nil {
		t.Fatalf("New client failed: %v", err)
	}
	defer client.Close()

	obj, err := client.Put(ctx, bytes.NewReader([]byte("meta check")), blobkit.PutOptions{
		Namespace: "docs",
		Filename:  "empty_meta.txt",
	})
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	var rawMeta string
	if err := store.DB().QueryRowContext(ctx, `SELECT metadata FROM blobkit_records WHERE object_id = ?`, obj.ID).Scan(&rawMeta); err != nil {
		t.Fatalf("query metadata failed: %v", err)
	}
	if rawMeta != "{}" {
		t.Fatalf("expected empty metadata stored as \"{}\", got %q", rawMeta)
	}

	// 3. Test Reconcile keyset pagination + batched GetByKeys with multiple ghosts
	for i := 0; i < 5; i++ {
		g, err := client.Put(ctx, bytes.NewReader([]byte("ghost")), blobkit.PutOptions{
			Namespace: "docs",
			Filename:  fmt.Sprintf("ghost_%d.txt", i),
		})
		if err != nil {
			t.Fatalf("Put ghost failed: %v", err)
		}
		_ = memDriver.Delete(ctx, g.Key)
	}
	rep, err := client.Reconcile(ctx, false)
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	if len(rep.GhostRecords) != 5 || rep.Repaired != 5 {
		t.Fatalf("expected 5 repaired ghosts via keyset reconcile, got ghosts=%d repaired=%d", len(rep.GhostRecords), rep.Repaired)
	}
}

func BenchmarkClient_ResolveURL_WithVsWithoutCache(b *testing.B) {
	ctx := context.Background()
	runBench := func(b *testing.B, withCache bool) {
		memDriver := memory.NewDriver(memory.Config{
			Name:          "mem-bench",
			Bucket:        "b1",
			PublicBaseURL: "https://cdn.example.com",
		})
		opts := []blobkit.Option{
			blobkit.WithDriver(memDriver),
			blobkit.WithRegistry(registry.NewMemoryStore()),
			blobkit.WithKeyGenerator(key.NewUUIDv7Generator()),
		}
		if withCache {
			opts = append(opts, blobkit.WithCache(cache.NewLRUCache(10000)))
		}
		client, err := blobkit.New(opts...)
		if err != nil {
			b.Fatal(err)
		}
		defer client.Close()

		obj, err := client.Put(ctx, bytes.NewReader([]byte("bench-payload")), blobkit.PutOptions{
			Namespace: "bench",
			Filename:  "item.jpg",
		})
		if err != nil {
			b.Fatal(err)
		}
		// Warm once
		if _, err := client.ResolveURL(ctx, obj.ID); err != nil {
			b.Fatal(err)
		}

		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := client.ResolveURL(ctx, obj.ID); err != nil {
				b.Fatal(err)
			}
		}
	}

	b.Run("Uncached", func(b *testing.B) { runBench(b, false) })
	b.Run("Cached", func(b *testing.B) { runBench(b, true) })
}
