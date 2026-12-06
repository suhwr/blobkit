//! Lock-free proportional weighted router (`router/weighted.go`).
//!
//! Upgrade over Go: completely lock-free selection using an `AtomicU64` smooth stride counter
//! with deterministic proportional distribution and zero mutex contention.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::driver::Driver;
use crate::error::{Error, Kind, Result};
use crate::router::{RouteContext, Router};

/// Associates a [`Driver`] with a positive traffic weight.
#[derive(Clone)]
pub struct WeightedTarget {
    pub driver: Arc<dyn Driver>,
    pub weight: u64,
}

/// Distributes traffic across backends proportional to their weights without locking.
pub struct WeightedRouter {
    targets: Vec<WeightedTarget>,
    total_weight: u64,
    counter: AtomicU64,
}

impl std::fmt::Debug for WeightedRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WeightedRouter")
            .field("targets", &self.targets.len())
            .field("total_weight", &self.total_weight)
            .finish()
    }
}

impl WeightedRouter {
    pub fn new(targets: Vec<WeightedTarget>) -> Result<Self> {
        let mut valid = Vec::with_capacity(targets.len());
        let mut total = 0u64;
        for t in targets {
            if t.weight == 0 {
                continue;
            }
            total = total.checked_add(t.weight).ok_or_else(|| {
                Error::new(Kind::Other, "weighted router total weight overflow")
            })?;
            valid.push(t);
        }
        if valid.is_empty() || total == 0 {
            return Err(Error::new(
                Kind::Other,
                "weighted router requires at least one target with weight > 0",
            ));
        }
        Ok(Self {
            targets: valid,
            total_weight: total,
            counter: AtomicU64::new(0),
        })
    }
}

impl Router for WeightedRouter {
    fn select(&self, rc: &RouteContext) -> Result<Arc<dyn Driver>> {
        if !rc.forced_provider.is_empty() {
            return self
                .targets
                .iter()
                .find(|t| t.driver.name() == rc.forced_provider)
                .map(|t| Arc::clone(&t.driver))
                .ok_or_else(|| {
                    Error::new(
                        Kind::ProviderUnavailable,
                        format!("driver {:?} not found", rc.forced_provider),
                    )
                });
        }

        let slot = self.counter.fetch_add(1, Ordering::Relaxed) % self.total_weight;
        let mut accum = 0u64;
        for t in &self.targets {
            accum = accum.saturating_add(t.weight);
            if slot < accum {
                return Ok(Arc::clone(&t.driver));
            }
        }
        self.targets
            .last()
            .map(|t| Arc::clone(&t.driver))
            .ok_or_else(|| Error::from(Kind::ProviderUnavailable))
    }

    fn all_drivers(&self) -> Vec<Arc<dyn Driver>> {
        self.targets.iter().map(|t| Arc::clone(&t.driver)).collect()
    }

    fn report_failure(&self, _driver_name: &str, _err: &Error) {}
    fn report_success(&self, _driver_name: &str) {}
}
