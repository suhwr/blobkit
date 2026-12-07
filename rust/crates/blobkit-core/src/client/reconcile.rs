//! Bounded-concurrency keyset reconciliation engine (`reconcile.go`).
//!
//! Upgrades over Go:
//! - Uses keyset cursor pagination (`find_committed_after`) so live ghost repairs never shift
//!   offsets or skip rows.
//! - Audits physical objects in parallel with bounded concurrency (`futures::stream::buffer_unordered`).
//! - Supports cooperative cancellation via [`tokio_util::sync::CancellationToken`].

use std::collections::HashMap;
use std::sync::Arc;

use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::client::Client;
use crate::error::{Error, Kind, Result, is_not_found};
use crate::object::{LifecycleState, ListOptions};
use crate::observer::Operation;
use crate::router::RouteContext;

/// Reconciliation audit summary (`ReconciliationReport`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationReport {
    pub total_checked: u64,
    pub orphan_objects: Vec<String>,
    pub ghost_records: Vec<String>,
    pub mismatched_size: Vec<String>,
    pub repaired: u64,
}

const RECONCILE_BATCH_SIZE: usize = 1000;

impl Client {
    /// Audits and optionally repairs inconsistencies between the metadata registry and storage
    /// drivers. If `dry_run` is `false`, detected ghost records are transitioned to
    /// [`LifecycleState::Deleted`].
    pub async fn reconcile(
        &self,
        dry_run: bool,
        max_concurrency: usize,
        cancel: &CancellationToken,
    ) -> Result<ReconciliationReport> {
        let reg = self.registry.as_ref().ok_or_else(|| {
            Error::wrap(
                "reconcile",
                "",
                "",
                Error::new(
                    Kind::UnsupportedOperation,
                    "registry required for reconciliation",
                ),
            )
        })?;

        let concurrency = max_concurrency.clamp(1, 64);
        let mut report = ReconciliationReport::default();

        // 1. Keyset-paginated audit of committed registry records for ghosts & size mismatches.
        let mut after_id = String::new();
        loop {
            if cancel.is_cancelled() {
                return Err(Kind::Canceled.into());
            }
            let recs = reg
                .find_committed_after(&after_id, RECONCILE_BATCH_SIZE)
                .await
                .map_err(|e| Error::wrap("reconcile_find_records", "", "", e))?;
            if recs.is_empty() {
                break;
            }
            let batch_len = recs.len();
            if let Some(last) = recs.last() {
                after_id.clone_from(&last.object_id);
            }

            let checks = stream::iter(recs.into_iter().map(|rec| {
                let router = Arc::clone(&self.router);
                async move {
                    let driver = router.select(&RouteContext {
                        op: Operation::Head,
                        key: rec.key.clone(),
                        namespace: rec.namespace.clone(),
                        forced_provider: rec.provider.clone(),
                    });
                    let Ok(drv) = driver else {
                        return (rec, None);
                    };
                    let head_res = drv.head(&rec.key).await;
                    (rec, Some(head_res))
                }
            }))
            .buffer_unordered(concurrency);

            futures::pin_mut!(checks);
            while let Some((rec, outcome)) = checks.next().await {
                if cancel.is_cancelled() {
                    return Err(Kind::Canceled.into());
                }
                report.total_checked = report.total_checked.saturating_add(1);
                let Some(head_res) = outcome else {
                    continue;
                };
                match head_res {
                    Ok(head_obj) => {
                        if head_obj.size != rec.size {
                            report.mismatched_size.push(rec.key);
                        }
                    }
                    Err(e) if is_not_found(&e) => {
                        report.ghost_records.push(rec.object_id.clone());
                        if !dry_run
                            && reg
                                .update_status(&rec.object_id, LifecycleState::Deleted)
                                .await
                                .is_ok()
                        {
                            report.repaired = report.repaired.saturating_add(1);
                            self.evict_cache(&[&rec.object_id, &rec.key]);
                        }
                    }
                    Err(_) => {}
                }
            }

            if batch_len < RECONCILE_BATCH_SIZE {
                break;
            }
        }

        // 2. Audit all registered drivers for orphan physical files via batched key lookups.
        for drv in self.router.all_drivers() {
            let mut cursor = String::new();
            loop {
                if cancel.is_cancelled() {
                    return Err(Kind::Canceled.into());
                }
                let Ok(list_res) = drv
                    .list(&ListOptions {
                        cursor: cursor.clone(),
                        limit: RECONCILE_BATCH_SIZE,
                        ..ListOptions::default()
                    })
                    .await
                else {
                    break;
                };

                if !list_res.objects.is_empty() {
                    let clean_keys: Vec<String> = list_res
                        .objects
                        .iter()
                        .map(|o| o.key.trim_start_matches('/').to_owned())
                        .filter(|k| !k.is_empty())
                        .collect();
                    match reg.get_by_keys(&clean_keys).await {
                        Ok(found_recs) => {
                            let by_key: HashMap<&str, LifecycleState> = found_recs
                                .iter()
                                .map(|r| (r.key.as_str(), r.status))
                                .collect();
                            for obj in &list_res.objects {
                                report.total_checked = report.total_checked.saturating_add(1);
                                let clean = obj.key.trim_start_matches('/');
                                if by_key.get(clean) != Some(&LifecycleState::Committed) {
                                    report.orphan_objects.push(obj.key.clone());
                                }
                            }
                        }
                        Err(_) => {
                            // Fall back to per-key lookup on batch error so transient DB errors
                            // never produce a 1000-object false-orphan flood (Go `reconcile.go:132`).
                            for obj in &list_res.objects {
                                report.total_checked = report.total_checked.saturating_add(1);
                                let clean = obj.key.trim_start_matches('/');
                                match reg.get_by_key(clean).await {
                                    Ok(rec) if rec.status == LifecycleState::Committed => {}
                                    Ok(_) => report.orphan_objects.push(obj.key.clone()),
                                    Err(e) if is_not_found(&e) => {
                                        report.orphan_objects.push(obj.key.clone());
                                    }
                                    Err(_) => {}
                                }
                            }
                        }
                    }
                }

                if !list_res.is_truncated || list_res.next_cursor.is_empty() {
                    break;
                }
                cursor = list_res.next_cursor;
            }
        }

        report.ghost_records.sort();
        report.orphan_objects.sort();
        report.mismatched_size.sort();
        Ok(report)
    }
}
