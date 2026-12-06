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
use crate::object::LifecycleState;
use crate::registry::Filter;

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
    pub aborted_purged: usize,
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
        let target_providers: Vec<String> = if self.cfg.providers.is_empty() {
            self.client.registered_providers()
        } else {
            self.cfg.providers.clone()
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

        // 3. Abort stale active multipart upload sessions
        if let Some(reg) = self.client.registry() {
            for _ in 0..self.cfg.max_batches {
                if cancel.is_cancelled() {
                    break;
                }
                let stale = match reg.find_stale_sessions(now, self.cfg.batch_size).await {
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
                    if !target_providers.is_empty()
                        && !target_providers.iter().any(|p| p == &sess.provider)
                    {
                        continue;
                    }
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
        }

        // 4. Purge stale Aborted upload records older than `aborted_ttl`
        if let Some(reg) = self.client.registry()
            && let Some(ttl) = self.cfg.aborted_ttl
            && let Ok(cttl) = ChronoDuration::from_std(ttl)
        {
            let cutoff = now - cttl;
            for _ in 0..self.cfg.max_batches {
                if cancel.is_cancelled() {
                    break;
                }
                let aborted = match reg
                    .find(&Filter {
                        status: Some(LifecycleState::Aborted),
                        providers: target_providers.clone(),
                        updated_before: Some(cutoff),
                        limit: self.cfg.batch_size,
                        ..Filter::default()
                    })
                    .await
                {
                    Ok(v) => v,
                    Err(e) => {
                        res.errors.push(format!("find aborted: {e}"));
                        break;
                    }
                };
                if aborted.is_empty() {
                    break;
                }
                let fetched = aborted.len();
                let ids: Vec<String> = aborted.into_iter().map(|r| r.object_id).collect();
                match reg.hard_delete_batch_conditionally(&ids, &[]).await {
                    Ok(n) => {
                        let count = usize::try_from(n).unwrap_or(usize::MAX);
                        res.aborted_purged = res.aborted_purged.saturating_add(count);
                        if count == 0 || fetched < self.cfg.batch_size {
                            break;
                        }
                    }
                    Err(e) => {
                        res.errors.push(format!("purge aborted: {e}"));
                        break;
                    }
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
                    cb(&res, None);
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
