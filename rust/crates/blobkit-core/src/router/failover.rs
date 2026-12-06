//! Active-passive failover router (`router/failover.go`).
//!
//! Honors CLM-010: permanent client errors (`is_permanent(err)`) NEVER trigger failover.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::driver::Driver;
use crate::error::{Error, Kind, Result, is_permanent};
use crate::router::{RouteContext, Router};

/// Configuration for [`FailoverRouter`].
#[derive(Clone)]
pub struct FailoverConfig {
    pub primary: Arc<dyn Driver>,
    pub secondary: Option<Arc<dyn Driver>>,
    pub max_consecutive_failures: u32,
    pub cooldown: Duration,
}

struct FailoverState {
    failures: u32,
    last_tripped: Option<Instant>,
}

/// Automatically fails over from `primary` to `secondary` after consecutive transient failures,
/// probing `primary` again once `cooldown` elapses.
pub struct FailoverRouter {
    primary: Arc<dyn Driver>,
    secondary: Option<Arc<dyn Driver>>,
    max_failures: u32,
    cooldown: Duration,
    state: Mutex<FailoverState>,
}

impl std::fmt::Debug for FailoverRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FailoverRouter")
            .field("primary", &self.primary.name())
            .field("secondary", &self.secondary.as_ref().map(|d| d.name()))
            .finish()
    }
}

impl FailoverRouter {
    #[must_use]
    pub fn new(cfg: FailoverConfig) -> Self {
        Self {
            primary: cfg.primary,
            secondary: cfg.secondary,
            max_failures: if cfg.max_consecutive_failures == 0 {
                3
            } else {
                cfg.max_consecutive_failures
            },
            cooldown: if cfg.cooldown.is_zero() {
                Duration::from_secs(30)
            } else {
                cfg.cooldown
            },
            state: Mutex::new(FailoverState {
                failures: 0,
                last_tripped: None,
            }),
        }
    }
}

impl Router for FailoverRouter {
    fn select(&self, rc: &RouteContext) -> Result<Arc<dyn Driver>> {
        if !rc.forced_provider.is_empty() {
            if rc.forced_provider == self.primary.name() {
                return Ok(Arc::clone(&self.primary));
            }
            if let Some(sec) = &self.secondary
                && rc.forced_provider == sec.name()
            {
                return Ok(Arc::clone(sec));
            }
            return Err(Error::new(
                Kind::ProviderUnavailable,
                format!("provider {:?} not found in failover router", rc.forced_provider),
            ));
        }

        let (tripped, cooldown_expired) = {
            let st = self.state.lock();
            let tripped = st.failures >= self.max_failures;
            let expired = st
                .last_tripped
                .is_some_and(|t| t.elapsed() >= self.cooldown);
            (tripped, expired)
        };

        if !tripped || cooldown_expired {
            return Ok(Arc::clone(&self.primary));
        }
        if let Some(sec) = &self.secondary {
            return Ok(Arc::clone(sec));
        }
        Ok(Arc::clone(&self.primary))
    }

    fn all_drivers(&self) -> Vec<Arc<dyn Driver>> {
        let mut out = vec![Arc::clone(&self.primary)];
        if let Some(sec) = &self.secondary {
            out.push(Arc::clone(sec));
        }
        out
    }

    fn report_failure(&self, driver_name: &str, err: &Error) {
        if is_permanent(err) || driver_name != self.primary.name() {
            return;
        }
        let mut st = self.state.lock();
        st.failures = st.failures.saturating_add(1);
        if st.failures >= self.max_failures {
            st.last_tripped = Some(Instant::now());
        }
    }

    fn report_success(&self, driver_name: &str) {
        if driver_name != self.primary.name() {
            return;
        }
        let mut st = self.state.lock();
        st.failures = 0;
        st.last_tripped = None;
    }
}
