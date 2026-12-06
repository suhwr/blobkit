//! Multi-tier cascading priority router (`router/tiered.go`).
//!
//! Balances traffic across healthy weighted accounts within the highest-priority tier,
//! automatically cascading down to lower tiers when all accounts in a tier are tripped.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::driver::Driver;
use crate::error::{Error, Kind, Result, is_permanent};
use crate::router::{RouteContext, Router};

/// A single provider target inside a priority [`Tier`].
#[derive(Clone)]
pub struct TierTarget {
    pub driver: Arc<dyn Driver>,
    pub weight: u64,
    pub max_failures: u32,
    pub cooldown: Duration,
}

/// Priority tier containing one or more storage accounts.
#[derive(Clone)]
pub struct Tier {
    pub name: String,
    pub targets: Vec<TierTarget>,
}

struct TargetHealth {
    driver: Arc<dyn Driver>,
    weight: u64,
    max_failures: u32,
    cooldown: Duration,
    failures: u32,
    last_tripped: Option<Instant>,
}

struct TierInternal {
    _name: String,
    target_indices: Vec<usize>,
}

/// Cascading multi-tier storage router with per-target circuit breakers.
pub struct TieredRouter {
    tiers: Vec<TierInternal>,
    targets: Mutex<Vec<TargetHealth>>,
    by_name: HashMap<String, usize>,
    all: Vec<Arc<dyn Driver>>,
    counter: AtomicU64,
}

impl std::fmt::Debug for TieredRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TieredRouter")
            .field("tiers", &self.tiers.len())
            .field("drivers", &self.all.len())
            .finish()
    }
}

impl TieredRouter {
    pub fn new(tiers: Vec<Tier>) -> Result<Self> {
        if tiers.is_empty() {
            return Err(Error::new(
                Kind::Other,
                "tiered router requires at least one tier",
            ));
        }
        let mut health_list = Vec::new();
        let mut by_name = HashMap::new();
        let mut all = Vec::new();
        let mut internal_tiers = Vec::with_capacity(tiers.len());

        for (idx, tier) in tiers.into_iter().enumerate() {
            if tier.targets.is_empty() {
                return Err(Error::new(
                    Kind::Other,
                    format!("tier {idx} ({:?}) has no targets", tier.name),
                ));
            }
            let mut indices = Vec::with_capacity(tier.targets.len());
            for t in tier.targets {
                let name = t.driver.name().to_owned();
                if by_name.contains_key(&name) {
                    return Err(Error::new(
                        Kind::Other,
                        format!("duplicate driver name {name:?} in tiered router"),
                    ));
                }
                let pos = health_list.len();
                by_name.insert(name, pos);
                all.push(Arc::clone(&t.driver));
                health_list.push(TargetHealth {
                    driver: t.driver,
                    weight: if t.weight == 0 { 1 } else { t.weight },
                    max_failures: if t.max_failures == 0 {
                        3
                    } else {
                        t.max_failures
                    },
                    cooldown: if t.cooldown.is_zero() {
                        Duration::from_secs(30)
                    } else {
                        t.cooldown
                    },
                    failures: 0,
                    last_tripped: None,
                });
                indices.push(pos);
            }
            internal_tiers.push(TierInternal {
                _name: tier.name,
                target_indices: indices,
            });
        }

        Ok(Self {
            tiers: internal_tiers,
            targets: Mutex::new(health_list),
            by_name,
            all,
            counter: AtomicU64::new(0),
        })
    }
}

impl Router for TieredRouter {
    fn select(&self, rc: &RouteContext) -> Result<Arc<dyn Driver>> {
        if !rc.forced_provider.is_empty() {
            let idx = *self.by_name.get(&rc.forced_provider).ok_or_else(|| {
                Error::new(
                    Kind::ProviderUnavailable,
                    format!("driver {:?} not found in tiered router", rc.forced_provider),
                )
            })?;
            return self
                .all
                .get(idx)
                .cloned()
                .ok_or_else(|| Error::from(Kind::ProviderUnavailable));
        }

        let targets = self.targets.lock();
        for tier in &self.tiers {
            let mut healthy: Vec<(Arc<dyn Driver>, u64)> = Vec::new();
            let mut total_weight = 0u64;
            for &idx in &tier.target_indices {
                if let Some(st) = targets.get(idx) {
                    let tripped = st.failures >= st.max_failures;
                    let can_probe = st
                        .last_tripped
                        .is_some_and(|t| t.elapsed() >= st.cooldown);
                    if !tripped || can_probe {
                        total_weight = total_weight.saturating_add(st.weight);
                        healthy.push((Arc::clone(&st.driver), st.weight));
                    }
                }
            }
            if !healthy.is_empty() {
                if healthy.len() == 1 || total_weight == 0 {
                    if let Some((drv, _)) = healthy.into_iter().next() {
                        return Ok(drv);
                    }
                } else {
                    let slot = self.counter.fetch_add(1, Ordering::Relaxed) % total_weight;
                    let mut accum = 0u64;
                    for (drv, w) in &healthy {
                        accum = accum.saturating_add(*w);
                        if slot < accum {
                            return Ok(Arc::clone(drv));
                        }
                    }
                    if let Some((drv, _)) = healthy.into_iter().last() {
                        return Ok(drv);
                    }
                }
            }
        }

        Err(Error::new(
            Kind::ProviderUnavailable,
            "all tiers and storage providers are currently unavailable or in cooldown",
        ))
    }

    fn all_drivers(&self) -> Vec<Arc<dyn Driver>> {
        self.all.clone()
    }

    fn report_failure(&self, driver_name: &str, err: &Error) {
        if is_permanent(err) {
            return;
        }
        let Some(&idx) = self.by_name.get(driver_name) else {
            return;
        };
        let mut targets = self.targets.lock();
        if let Some(st) = targets.get_mut(idx) {
            st.failures = st.failures.saturating_add(1);
            if st.failures >= st.max_failures {
                st.last_tripped = Some(Instant::now());
            }
        }
    }

    fn report_success(&self, driver_name: &str) {
        let Some(&idx) = self.by_name.get(driver_name) else {
            return;
        };
        let mut targets = self.targets.lock();
        if let Some(st) = targets.get_mut(idx) {
            st.failures = 0;
            st.last_tripped = None;
        }
    }
}
