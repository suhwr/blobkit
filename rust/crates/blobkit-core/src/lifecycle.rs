//! Provider-scoped draining lifecycle [`Sweeper`] with RAII distributed lock leases
//! (`lifecycle/sweeper.go`).
//!
//! Upgrade over Go:
//! - [`DistributedLocker::try_lock`] returns an RAII [`LeaseGuard`] so the distributed lock is
//!   guaranteed to release automatically even if a sweep future is cancelled/dropped.
//! - Cooperative graceful shutdown via [`tokio_util::sync::CancellationToken`].

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::client::Client;
use crate::error::{Error, Kind, Result};

/// RAII handle representing an acquired distributed lock lease; releasing occurs on [`Drop`].
pub trait LeaseGuard: Send + Sync {}

/// Distributed mutual exclusion provider for multi-node sweeper deployments.
#[async_trait]
pub trait DistributedLocker: Send + Sync {
    /// Attempts to acquire the sweep lease. Returns `Ok(Some(guard))` if acquired,
    /// `Ok(None)` if another worker holds the lease, or `Err` on backend error.
    async fn try_lock(&self) -> Result<Option<Box<dyn LeaseGuard>>>;
}

/// Callback invoked after every background sweep iteration.
pub type OnSweepCallback = Arc<dyn Fn(&SweepResult, Option<&Error>) + Send + Sync>;

/// Tuning parameters for [`Sweeper`].
pub struct SweeperConfig {
    pub interval: Duration,
    /// Grace period before soft-deleted objects are permanently purged. `None` disables auto-purge.
    pub soft_delete_ttl: Option<Duration>,
    /// Maximum age of abandoned multipart sessions before aborting.
    pub multipart_stale_ttl: Duration,
    /// Retention period before stale `Aborted` records are purged. `None` disables cleanup.
    pub aborted_ttl: Option<Duration>,
    /// Maximum age of orphaned `Pending` upload records before purging. `None` disables.
    pub pending_ttl: Option<Duration>,
    pub batch_size: usize,
    pub max_batches: usize,
    /// Optional provider allowlist; when empty, automatically scopes to `client.registered_providers()`.
    pub providers: Vec<String>,
    pub run_on_start: bool,
    pub on_sweep: Option<OnSweepCallback>,
    pub locker: Option<Arc<dyn DistributedLocker>>,
}

impl Default for SweeperConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(3600),
            soft_delete_ttl: Some(Duration::from_secs(30 * 24 * 3600)),
            multipart_stale_ttl: Duration::from_secs(24 * 3600),
            aborted_ttl: Some(Duration::from_secs(24 * 3600)),
            pending_ttl: Some(Duration::from_secs(24 * 3600)),
            batch_size: 100,
            max_batches: 50,
            providers: Vec::new(),
            run_on_start: false,
            on_sweep: None,
            locker: None,
        }
    }
}

/// Telemetry and diagnostics produced by a single sweep run.
#[derive(Debug, Clone, Default)]
pub struct SweepResult {
    pub expired_purged: usize,
    pub soft_delete_purged: usize,
    pub sessions_aborted: usize,
    pub sessions_pruned: usize,
    pub aborted_purged: usize,
    pub pending_purged: usize,
    pub duration: Duration,
    pub errors: Vec<String>,
}

/// Automated background lifecycle reconciliation worker.
pub struct Sweeper {
    client: Arc<Client>,
    cfg: SweeperConfig,
}

impl Sweeper {
    #[must_use]
    pub fn new(client: Arc<Client>, mut cfg: SweeperConfig) -> Self {
        if cfg.interval.is_zero() {
            cfg.interval = Duration::from_secs(3600);
        }
        if cfg.multipart_stale_ttl.is_zero() {
            cfg.multipart_stale_ttl = Duration::from_secs(24 * 3600);
        }
        if cfg.batch_size == 0 {
            cfg.batch_size = 100;
        }
        if cfg.max_batches == 0 {
            cfg.max_batches = 50;
        }
        Self { client, cfg }
    }

    /// Executes one draining sweep pass synchronously across all 4 lifecycle phases.
    pub async fn run_once(&self, cancel: &CancellationToken) -> Result<SweepResult> {
        let start = Instant::now();
        let mut res = SweepResult::default();

        // 0. Distributed lock lease (RAII guard automatically unlocks on drop/return/cancel).
        let _lease = if let Some(locker) = &self.cfg.locker {
            match locker.try_lock().await? {
                Some(guard) => Some(guard),
                None => {
                    res.duration = start.elapsed();
                    return Ok(res);
                }
            }
        } else {
            None
        };

        let now = Utc::now();
        let explicit_providers = !self.cfg.providers.is_empty();
        let target_providers: Vec<String> = if explicit_providers {
            self.cfg.providers.clone()
        } else {
            self.client.registered_providers()
        };

        // 1. Drain expired committed unlocked objects
        for _ in 0..self.cfg.max_batches {
            if cancel.is_cancelled() {
                res.errors.push(Kind::Canceled.to_string());
                break;
            }
            let expired = match self
                .client
                .find_expired_for_providers(now, &target_providers, self.cfg.batch_size)
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    res.errors.push(format!("find expired: {e}"));
                    break;
                }
            };
            if expired.is_empty() {
                break;
            }
            let fetched = expired.len();
            let ids: Vec<String> = expired
                .into_iter()
                .filter(|r| !r.is_locked(now))
                .map(|r| r.object_id)
                .collect();
            if ids.is_empty() {
                break;
            }
            let outcome = self.client.permanent_delete_batch(&ids).await;
            res.expired_purged = res.expired_purged.saturating_add(outcome.deleted.len());
            if let Some(e) = outcome.error {
                res.errors.push(format!("purge expired batch: {e}"));
            }
            if outcome.deleted.is_empty() || fetched < self.cfg.batch_size {
                break;
            }
        }

        // 2. Drain soft-deleted objects older than `soft_delete_ttl`
        if let Some(ttl) = self.cfg.soft_delete_ttl
            && !ttl.is_zero()
            && let Ok(cttl) = ChronoDuration::from_std(ttl)
        {
            let cutoff = now - cttl;
            for _ in 0..self.cfg.max_batches {
                if cancel.is_cancelled() {
                    res.errors.push(Kind::Canceled.to_string());
                    break;
                }
                let soft_deleted = match self
                    .client
                    .find_soft_deleted_for_providers(cutoff, &target_providers, self.cfg.batch_size)
                    .await
                {
                    Ok(v) => v,
                    Err(e) => {
                        res.errors.push(format!("find soft deleted: {e}"));
                        break;
                    }
                };
                if soft_deleted.is_empty() {
                    break;
                }
                let fetched = soft_deleted.len();
                let ids: Vec<String> = soft_deleted
                    .into_iter()
                    .filter(|r| !r.is_locked(now))
                    .map(|r| r.object_id)
                    .collect();
                if ids.is_empty() {
                    break;
                }
                let outcome = self.client.permanent_delete_batch(&ids).await;
                res.soft_delete_purged =
                    res.soft_delete_purged.saturating_add(outcome.deleted.len());
                if let Some(e) = outcome.error {
                    res.errors.push(format!("purge soft deleted batch: {e}"));
                }
                if outcome.deleted.is_empty() || fetched < self.cfg.batch_size {
                    break;
                }
            }
        }

        // 3. Abort stale active multipart upload sessions (provider-scoped in store)
        let session_cutoff = ChronoDuration::from_std(self.cfg.multipart_stale_ttl)
            .map(|d| now - d)
            .unwrap_or(now);
        for _ in 0..self.cfg.max_batches {
            if cancel.is_cancelled() {
                res.errors.push(Kind::Canceled.to_string());
                break;
            }
            let stale = match self
                .client
                .find_stale_sessions_for_providers(
                    session_cutoff,
                    &target_providers,
                    !explicit_providers,
                    self.cfg.batch_size,
                )
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    res.errors.push(format!("find stale sessions: {e}"));
                    break;
                }
            };
            if stale.is_empty() {
                break;
            }
            let fetched = stale.len();
            let mut aborted_in_batch = 0usize;
            for sess in stale {
                match self.client.abort_upload(&sess.id).await {
                    Ok(()) => {
                        res.sessions_aborted = res.sessions_aborted.saturating_add(1);
                        aborted_in_batch = aborted_in_batch.saturating_add(1);
                    }
                    Err(e) => res.errors.push(format!("abort session {}: {e}", sess.id)),
                }
            }
            if aborted_in_batch == 0 || fetched < self.cfg.batch_size {
                break;
            }
        }

        // 4. Prune committed/aborted session tombstones past their expiry window
        for _ in 0..self.cfg.max_batches {
            if cancel.is_cancelled() {
                res.errors.push(Kind::Canceled.to_string());
                break;
            }
            let terminal = match self
                .client
                .find_stale_terminal_sessions(session_cutoff, self.cfg.batch_size)
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    res.errors.push(format!("find stale terminal sessions: {e}"));
                    break;
                }
            };
            if terminal.is_empty() {
                break;
            }
            let fetched = terminal.len();
            let mut pruned_in_batch = 0usize;
            for sess in terminal {
                match self.client.delete_upload_session(&sess.id).await {
                    Ok(()) => {
                        res.sessions_pruned = res.sessions_pruned.saturating_add(1);
                        pruned_in_batch = pruned_in_batch.saturating_add(1);
                    }
                    Err(e) if e.is(Kind::SessionNotFound) => {
                        res.sessions_pruned = res.sessions_pruned.saturating_add(1);
                        pruned_in_batch = pruned_in_batch.saturating_add(1);
                    }
                    Err(e) => res.errors.push(format!("prune session {}: {e}", sess.id)),
                }
            }
            if pruned_in_batch == 0 || fetched < self.cfg.batch_size {
                break;
            }
        }

        // 5. Purge stale unlocked Aborted upload records older than `aborted_ttl`.
        // The finder excludes locked rows before applying the batch limit to avoid starvation.
        if let Some(ttl) = self.cfg.aborted_ttl
            && !ttl.is_zero()
            && let Ok(cttl) = ChronoDuration::from_std(ttl)
        {
            let cutoff = now - cttl;
            for _ in 0..self.cfg.max_batches {
                if cancel.is_cancelled() {
                    res.errors.push(Kind::Canceled.to_string());
                    break;
                }
                let aborted = match self
                    .client
                    .find_stale_aborted_for_providers(
                        cutoff,
                        &target_providers,
                        !explicit_providers,
                        self.cfg.batch_size,
                    )
                    .await
                {
                    Ok(v) => v,
                    Err(e) => {
                        res.errors.push(format!("find stale aborted: {e}"));
                        break;
                    }
                };
                if aborted.is_empty() {
                    break;
                }
                let fetched = aborted.len();
                let ids: Vec<String> = aborted.into_iter().map(|r| r.object_id).collect();
                let outcome = self.client.permanent_delete_batch(&ids).await;
                res.aborted_purged = res.aborted_purged.saturating_add(outcome.deleted.len());
                if let Some(e) = outcome.error {
                    res.errors.push(format!("purge aborted batch: {e}"));
                }
                if outcome.deleted.is_empty() || fetched < self.cfg.batch_size {
                    break;
                }
            }
        }

        // 6. Purge stale unlocked orphaned Pending upload records older than `pending_ttl`.
        if let Some(ttl) = self.cfg.pending_ttl
            && !ttl.is_zero()
            && let Ok(cttl) = ChronoDuration::from_std(ttl)
        {
            let cutoff = now - cttl;
            for _ in 0..self.cfg.max_batches {
                if cancel.is_cancelled() {
                    res.errors.push(Kind::Canceled.to_string());
                    break;
                }
                let pending = match self
                    .client
                    .find_stale_pending_for_providers(
                        cutoff,
                        &target_providers,
                        !explicit_providers,
                        self.cfg.batch_size,
                    )
                    .await
                {
                    Ok(v) => v,
                    Err(e) => {
                        res.errors.push(format!("find stale pending: {e}"));
                        break;
                    }
                };
                if pending.is_empty() {
                    break;
                }
                let fetched = pending.len();
                let ids: Vec<String> = pending.into_iter().map(|r| r.object_id).collect();
                let outcome = self.client.permanent_delete_batch(&ids).await;
                res.pending_purged = res.pending_purged.saturating_add(outcome.deleted.len());
                if let Some(e) = outcome.error {
                    res.errors.push(format!("purge pending batch: {e}"));
                }
                if outcome.deleted.is_empty() || fetched < self.cfg.batch_size {
                    break;
                }
            }
        }
        res.duration = start.elapsed();
        Ok(res)
    }

    /// Spawns the periodic background sweep loop, stopping cleanly when `cancel` is triggered.
    #[must_use]
    pub fn spawn(self: Arc<Self>, cancel: CancellationToken) -> JoinHandle<()> {
        tokio::spawn(async move {
            if self.cfg.run_on_start {
                self.run_and_notify(&cancel).await;
            }
            let mut ticker = tokio::time::interval(self.cfg.interval);
            ticker.tick().await; // consume immediate initial tick
            loop {
                tokio::select! {
                    () = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        self.run_and_notify(&cancel).await;
                    }
                }
            }
        })
    }

    async fn run_and_notify(&self, cancel: &CancellationToken) {
        match self.run_once(cancel).await {
            Ok(res) => {
                if let Some(cb) = &self.cfg.on_sweep {
                    let phase_err = if res.errors.is_empty() {
                        None
                    } else {
                        Some(Error::new(Kind::Other, res.errors.join("; ")))
                    };
                    cb(&res, phase_err.as_ref());
                }
            }
            Err(err) => {
                if let Some(cb) = &self.cfg.on_sweep {
                    cb(&SweepResult::default(), Some(&err));
                }
            }
        }
    }
}
