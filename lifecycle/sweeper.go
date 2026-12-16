package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/suhwr/blobkit"
)

// DistributedLocker provides mutual exclusion for background maintenance workers.
type DistributedLocker interface {
	// TryLock attempts to acquire the lock. Returns unlock func, acquired flag, and error.
	TryLock(ctx context.Context) (unlock func(), acquired bool, err error)
}

// SweeperConfig tunes the automated lifecycle sweeper worker.
type SweeperConfig struct {
	// Interval is the frequency of periodic background sweeps. Default is 1 hour.
	Interval time.Duration

	// SoftDeleteTTL is the grace period before soft-deleted objects are permanently purged.
	// Default is 30 days. If 0 or negative, soft-deleted objects are not auto-purged.
	SoftDeleteTTL time.Duration

	// MultipartStaleTTL is the maximum age of abandoned multipart sessions before aborting.
	// Default is 24 hours.
	MultipartStaleTTL time.Duration

	// AbortedTTL is the retention period before stale aborted upload records are purged.
	// Default is 24 hours. Set to a negative duration to disable aborted record cleanup.
	AbortedTTL time.Duration
	// PendingTTL is the maximum age of orphaned pending upload records (e.g. presigned
	// uploads that were never committed) before they are purged.
	// Default is 24 hours. Set to a negative duration to disable pending record cleanup.
	PendingTTL time.Duration

	// BatchSize bounds the number of records inspected or purged per batch.
	// Default is 100.
	BatchSize int

	// MaxBatches bounds the maximum number of batches drained per lifecycle phase in a single RunOnce.
	// Default is 50 (up to 5,000 objects per phase with default BatchSize).
	MaxBatches int

	// Providers optionally restricts sweeping to records belonging to these provider names.
	// When empty (default), Sweeper automatically scopes to all drivers registered on the client's router
	// so multi-service deployments sharing one registry do not fail on another service's providers.
	Providers []string

	// RunOnStart triggers an immediate RunOnce immediately after Start launches the background loop.
	RunOnStart bool

	// OnSweep is an optional callback invoked after every background sweep iteration in Start,
	// receiving the SweepResult and any error returned by RunOnce.
	OnSweep func(res *SweepResult, err error)

	// Locker is an optional distributed locker preventing concurrent sweeper executions
	// across multi-node or multi-pod deployments.
	Locker DistributedLocker
}

// SweepResult provides telemetry and diagnostics about a completed sweep iteration.
type SweepResult struct {
	ExpiredPurged    int           `json:"expired_purged"`
	SoftDeletePurged int           `json:"soft_delete_purged"`
	SessionsAborted  int           `json:"sessions_aborted"`
	SessionsPruned   int           `json:"sessions_pruned"`
	AbortedPurged    int           `json:"aborted_purged"`
	PendingPurged    int           `json:"pending_purged"`
	Duration         time.Duration `json:"duration"`
	Errors           []error       `json:"errors,omitempty"`
}

// Sweeper manages background lifecycle reconciliation: purging expired objects,
// garbage collecting soft-deleted items exceeding retention, aborting stale multipart sessions,
// and cleaning up stale aborted upload records.
type Sweeper struct {
	client  *blobkit.Client
	cfg     SweeperConfig
	stopCh  chan struct{}
	doneCh  chan struct{}
	running atomic.Bool
	mu      sync.Mutex
}

// NewSweeper creates a lifecycle Sweeper attached to a BlobKit client.
func NewSweeper(client *blobkit.Client, cfg SweeperConfig) (*Sweeper, error) {
	if client == nil {
		return nil, errors.New("blobkit: client cannot be nil")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = time.Hour
	}
	if cfg.MultipartStaleTTL <= 0 {
		cfg.MultipartStaleTTL = 24 * time.Hour
	}
	if cfg.AbortedTTL == 0 {
		cfg.AbortedTTL = 24 * time.Hour
	}
	if cfg.PendingTTL == 0 {
		cfg.PendingTTL = 24 * time.Hour
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.MaxBatches <= 0 {
		cfg.MaxBatches = 50
	}

	return &Sweeper{
		client: client,
		cfg:    cfg,
	}, nil
}

// RunOnce executes a single reconciliation sweep synchronously, draining backlogs up to MaxBatches per phase.
func (s *Sweeper) RunOnce(ctx context.Context) (*SweepResult, error) {
	start := time.Now()
	res := &SweepResult{}

	// 0. Mutual exclusion via distributed locker (if configured)
	if s.cfg.Locker != nil {
		unlock, acquired, err := s.cfg.Locker.TryLock(ctx)
		if err != nil {
			return res, fmt.Errorf("sweeper distributed lock failed: %w", err)
		}
		if !acquired {
			// Another worker instance holds the lock. Exit gracefully.
			return res, nil
		}
		defer unlock()
	}

	now := time.Now().UTC()

	targetProviders := s.cfg.Providers
	explicitProviders := len(targetProviders) > 0
	if !explicitProviders {
		targetProviders = s.client.RegisteredProviders()
	}
	// 1. Purge expired objects in bulk batches (drain loop)
	for batch := 0; batch < s.cfg.MaxBatches; batch++ {
		if ctx.Err() != nil {
			res.Errors = append(res.Errors, ctx.Err())
			break
		}
		expiredRecords, err := s.client.FindExpiredObjectsForProviders(ctx, now, targetProviders, s.cfg.BatchSize)
		if err != nil {
			res.Errors = append(res.Errors, fmt.Errorf("find expired: %w", err))
			break
		}
		if len(expiredRecords) == 0 {
			break
		}

		var candidateIDs []string
		for _, rec := range expiredRecords {
			if rec.LegalHold {
				continue
			}
			if rec.RetentionUntil != nil && rec.RetentionUntil.After(now) {
				continue
			}
			candidateIDs = append(candidateIDs, rec.ObjectID)
		}
		if len(candidateIDs) == 0 {
			break
		}

		deleted, delErr := s.client.PermanentDeleteBatch(ctx, candidateIDs)
		res.ExpiredPurged += len(deleted)
		if delErr != nil {
			res.Errors = append(res.Errors, fmt.Errorf("purge expired batch: %w", delErr))
		}
		if len(deleted) == 0 || len(expiredRecords) < s.cfg.BatchSize {
			break
		}
	}

	// 2. Purge soft-deleted objects older than SoftDeleteTTL in bulk batches (drain loop)
	if s.cfg.SoftDeleteTTL > 0 {
		cutoff := now.Add(-s.cfg.SoftDeleteTTL)
		for batch := 0; batch < s.cfg.MaxBatches; batch++ {
			if ctx.Err() != nil {
				res.Errors = append(res.Errors, ctx.Err())
				break
			}
			softDeleted, err := s.client.FindSoftDeletedObjectsForProviders(ctx, cutoff, targetProviders, s.cfg.BatchSize)
			if err != nil {
				res.Errors = append(res.Errors, fmt.Errorf("find soft deleted: %w", err))
				break
			}
			if len(softDeleted) == 0 {
				break
			}

			var candidateIDs []string
			for _, rec := range softDeleted {
				if rec.LegalHold {
					continue
				}
				if rec.RetentionUntil != nil && rec.RetentionUntil.After(now) {
					continue
				}
				candidateIDs = append(candidateIDs, rec.ObjectID)
			}
			if len(candidateIDs) == 0 {
				break
			}

			deleted, delErr := s.client.PermanentDeleteBatch(ctx, candidateIDs)
			res.SoftDeletePurged += len(deleted)
			if delErr != nil {
				res.Errors = append(res.Errors, fmt.Errorf("purge soft deleted batch: %w", delErr))
			}
			if len(deleted) == 0 || len(softDeleted) < s.cfg.BatchSize {
				break
			}
		}
	}

	// 3. Abort stale active multipart upload sessions (drain loop, provider-scoped in store)
	sessionCutoff := now.Add(-s.cfg.MultipartStaleTTL)
	for batch := 0; batch < s.cfg.MaxBatches; batch++ {
		if ctx.Err() != nil {
			res.Errors = append(res.Errors, ctx.Err())
			break
		}
		staleSessions, err := s.client.FindStaleSessionsForProviders(ctx, sessionCutoff, targetProviders, !explicitProviders, s.cfg.BatchSize)
		if err != nil {
			res.Errors = append(res.Errors, fmt.Errorf("find stale sessions: %w", err))
			break
		}
		if len(staleSessions) == 0 {
			break
		}

		abortedInBatch := 0
		for _, sess := range staleSessions {
			if abortErr := s.client.AbortResumableUpload(ctx, sess.ID); abortErr != nil {
				res.Errors = append(res.Errors, fmt.Errorf("abort session %s: %w", sess.ID, abortErr))
			} else {
				res.SessionsAborted++
				abortedInBatch++
			}
		}
		if abortedInBatch == 0 || len(staleSessions) < s.cfg.BatchSize {
			break
		}
	}

	// 4. Prune committed/aborted session tombstones past their expiry window.
	for batch := 0; batch < s.cfg.MaxBatches; batch++ {
		if ctx.Err() != nil {
			res.Errors = append(res.Errors, ctx.Err())
			break
		}
		terminalSessions, err := s.client.FindStaleTerminalSessions(ctx, sessionCutoff, s.cfg.BatchSize)
		if err != nil {
			res.Errors = append(res.Errors, fmt.Errorf("find stale terminal sessions: %w", err))
			break
		}
		if len(terminalSessions) == 0 {
			break
		}
		prunedInBatch := 0
		for _, sess := range terminalSessions {
			if delErr := s.client.DeleteUploadSession(ctx, sess.ID); delErr != nil {
				if !blobkit.IsNotFound(delErr) {
					res.Errors = append(res.Errors, fmt.Errorf("prune session %s: %w", sess.ID, delErr))
				}
				continue
			}
			res.SessionsPruned++
			prunedInBatch++
		}
		if prunedInBatch == 0 || len(terminalSessions) < s.cfg.BatchSize {
			break
		}
	}

	// 5. Purge stale unlocked aborted upload records (drain loop). The finder excludes locked
	// rows before applying the batch limit, so locked records cannot starve cleanup.
	if s.cfg.AbortedTTL > 0 {
		abortedCutoff := now.Add(-s.cfg.AbortedTTL)
		for batch := 0; batch < s.cfg.MaxBatches; batch++ {
			if ctx.Err() != nil {
				res.Errors = append(res.Errors, ctx.Err())
				break
			}
			abortedRecords, err := s.client.FindStaleAbortedObjectsForProviders(ctx, abortedCutoff, targetProviders, !explicitProviders, s.cfg.BatchSize)
			if err != nil {
				res.Errors = append(res.Errors, fmt.Errorf("find stale aborted: %w", err))
				break
			}
			if len(abortedRecords) == 0 {
				break
			}

			candidateIDs := make([]string, 0, len(abortedRecords))
			for _, rec := range abortedRecords {
				candidateIDs = append(candidateIDs, rec.ObjectID)
			}

			deleted, delErr := s.client.PermanentDeleteBatch(ctx, candidateIDs)
			res.AbortedPurged += len(deleted)
			if delErr != nil {
				res.Errors = append(res.Errors, fmt.Errorf("purge aborted batch: %w", delErr))
			}
			if len(deleted) == 0 || len(abortedRecords) < s.cfg.BatchSize {
				break
			}
		}
	}

	// 6. Purge stale unlocked orphaned pending upload records (e.g. never-committed presigned uploads).
	if s.cfg.PendingTTL > 0 {
		pendingCutoff := now.Add(-s.cfg.PendingTTL)
		for batch := 0; batch < s.cfg.MaxBatches; batch++ {
			if ctx.Err() != nil {
				res.Errors = append(res.Errors, ctx.Err())
				break
			}
			pendingRecords, err := s.client.FindStalePendingObjectsForProviders(ctx, pendingCutoff, targetProviders, !explicitProviders, s.cfg.BatchSize)
			if err != nil {
				res.Errors = append(res.Errors, fmt.Errorf("find stale pending: %w", err))
				break
			}
			if len(pendingRecords) == 0 {
				break
			}
			candidateIDs := make([]string, 0, len(pendingRecords))
			for _, rec := range pendingRecords {
				candidateIDs = append(candidateIDs, rec.ObjectID)
			}
			deleted, delErr := s.client.PermanentDeleteBatch(ctx, candidateIDs)
			res.PendingPurged += len(deleted)
			if delErr != nil {
				res.Errors = append(res.Errors, fmt.Errorf("purge pending batch: %w", delErr))
			}
			if len(deleted) == 0 || len(pendingRecords) < s.cfg.BatchSize {
				break
			}
		}
	}

	res.Duration = time.Since(start)
	if len(res.Errors) > 0 {
		return res, errors.Join(res.Errors...)
	}
	return res, nil
}

// Start launches the periodic background sweeper loop in a separate goroutine.
func (s *Sweeper) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.running.Swap(true) {
		s.mu.Unlock()
		return errors.New("sweeper is already running")
	}
	s.stopCh = make(chan struct{})
	s.doneCh = make(chan struct{})
	s.mu.Unlock()

	go func() {
		defer func() {
			s.running.Store(false)
			close(s.doneCh)
		}()

		run := func() {
			res, err := s.RunOnce(ctx)
			if s.cfg.OnSweep != nil {
				s.cfg.OnSweep(res, err)
			}
		}

		if s.cfg.RunOnStart {
			run()
		}

		ticker := time.NewTicker(s.cfg.Interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-s.stopCh:
				return
			case <-ticker.C:
				run()
			}
		}
	}()

	return nil
}

// Stop gracefully signals the background sweeper loop to shut down and waits for completion.
func (s *Sweeper) Stop() {
	s.mu.Lock()
	if !s.running.Load() || s.stopCh == nil {
		s.mu.Unlock()
		return
	}
	select {
	case <-s.stopCh:
		// already closed
	default:
		close(s.stopCh)
	}
	done := s.doneCh
	s.mu.Unlock()

	if done != nil {
		<-done
	}
}
