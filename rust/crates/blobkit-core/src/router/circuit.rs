//! 3-state circuit breaker router (`router/circuit.go`).
//!
//! Honors CLM-010: permanent client errors (`is_permanent(err)`) never trip the breaker.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::driver::Driver;
use crate::error::{Error, Kind, Result, is_permanent};
use crate::router::{RouteContext, Router};

/// Operational state of a [`CircuitBreakerRouter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

/// Configuration for [`CircuitBreakerRouter`].
#[derive(Clone)]
pub struct CircuitBreakerConfig {
    pub primary: Arc<dyn Driver>,
    pub fallback: Option<Arc<dyn Driver>>,
    pub failure_threshold: u32,
    pub success_threshold: u32,
    pub cooldown: Duration,
}

struct BreakerState {
    state: CircuitState,
    consecutive_fails: u32,
    consecutive_wins: u32,
    last_tripped: Option<Instant>,
    probe_in_flight: bool,
    probe_started: Option<Instant>,
}

/// Automated 3-state circuit breaker protecting a primary backend with optional fallback.
pub struct CircuitBreakerRouter {
    primary: Arc<dyn Driver>,
    fallback: Option<Arc<dyn Driver>>,
    failure_threshold: u32,
    success_threshold: u32,
    cooldown: Duration,
    state: Mutex<BreakerState>,
}

impl std::fmt::Debug for CircuitBreakerRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CircuitBreakerRouter")
            .field("primary", &self.primary.name())
            .field("state", &self.state())
            .finish()
    }
}

impl CircuitBreakerRouter {
    #[must_use]
    pub fn new(cfg: CircuitBreakerConfig) -> Self {
        Self {
            primary: cfg.primary,
            fallback: cfg.fallback,
            failure_threshold: if cfg.failure_threshold == 0 {
                3
            } else {
                cfg.failure_threshold
            },
            success_threshold: if cfg.success_threshold == 0 {
                2
            } else {
                cfg.success_threshold
            },
            cooldown: if cfg.cooldown.is_zero() {
                Duration::from_secs(30)
            } else {
                cfg.cooldown
            },
            state: Mutex::new(BreakerState {
                state: CircuitState::Closed,
                consecutive_fails: 0,
                consecutive_wins: 0,
                last_tripped: None,
                probe_in_flight: false,
                probe_started: None,
            }),
        }
    }

    #[must_use]
    pub fn state(&self) -> CircuitState {
        let mut st = self.state.lock();
        if st.state == CircuitState::Open
            && st.last_tripped.is_some_and(|t| t.elapsed() >= self.cooldown)
        {
            st.state = CircuitState::HalfOpen;
            st.consecutive_wins = 0;
        }
        st.state
    }
}

impl Router for CircuitBreakerRouter {
    fn select(&self, rc: &RouteContext) -> Result<Arc<dyn Driver>> {
        if !rc.forced_provider.is_empty() {
            if rc.forced_provider == self.primary.name() {
                return Ok(Arc::clone(&self.primary));
            }
            if let Some(fb) = &self.fallback
                && rc.forced_provider == fb.name()
            {
                return Ok(Arc::clone(fb));
            }
            return Err(Error::new(
                Kind::ProviderUnavailable,
                format!("driver {:?} not found in circuit breaker", rc.forced_provider),
            ));
        }

        let mut st = self.state.lock();
        match st.state {
            CircuitState::Closed => Ok(Arc::clone(&self.primary)),
            CircuitState::Open => {
                if st.last_tripped.is_some_and(|t| t.elapsed() >= self.cooldown) {
                    st.state = CircuitState::HalfOpen;
                    st.consecutive_wins = 0;
                    st.probe_in_flight = true;
                    st.probe_started = Some(Instant::now());
                    return Ok(Arc::clone(&self.primary));
                }
                if let Some(fb) = &self.fallback {
                    Ok(Arc::clone(fb))
                } else {
                    Err(Error::new(
                        Kind::ProviderUnavailable,
                        "primary driver circuit is open",
                    ))
                }
            }
            CircuitState::HalfOpen => {
                let lease_expired = st
                    .probe_started
                    .is_some_and(|t| t.elapsed() >= self.cooldown);
                if !st.probe_in_flight || lease_expired {
                    st.probe_in_flight = true;
                    st.probe_started = Some(Instant::now());
                    return Ok(Arc::clone(&self.primary));
                }
                if let Some(fb) = &self.fallback {
                    Ok(Arc::clone(fb))
                } else {
                    Err(Error::new(
                        Kind::ProviderUnavailable,
                        "primary driver circuit is half-open (probe in flight)",
                    ))
                }
            }
        }
    }

    fn all_drivers(&self) -> Vec<Arc<dyn Driver>> {
        let mut out = vec![Arc::clone(&self.primary)];
        if let Some(fb) = &self.fallback {
            out.push(Arc::clone(fb));
        }
        out
    }

    fn report_failure(&self, driver_name: &str, err: &Error) {
        if driver_name != self.primary.name() {
            return;
        }
        let mut st = self.state.lock();
        if st.state == CircuitState::HalfOpen {
            st.probe_in_flight = false;
            if is_permanent(err) {
                return;
            }
            st.state = CircuitState::Open;
            st.last_tripped = Some(Instant::now());
            st.consecutive_wins = 0;
            return;
        }
        if is_permanent(err) {
            return;
        }
        if st.state == CircuitState::Closed {
            st.consecutive_fails = st.consecutive_fails.saturating_add(1);
            if st.consecutive_fails >= self.failure_threshold {
                st.state = CircuitState::Open;
                st.last_tripped = Some(Instant::now());
            }
        }
    }

    fn report_success(&self, driver_name: &str) {
        if driver_name != self.primary.name() {
            return;
        }
        let mut st = self.state.lock();
        match st.state {
            CircuitState::HalfOpen => {
                st.probe_in_flight = false;
                st.consecutive_wins = st.consecutive_wins.saturating_add(1);
                if st.consecutive_wins >= self.success_threshold {
                    st.state = CircuitState::Closed;
                    st.consecutive_fails = 0;
                    st.consecutive_wins = 0;
                    st.last_tripped = None;
                }
            }
            CircuitState::Closed => {
                st.consecutive_fails = 0;
            }
            CircuitState::Open => {}
        }
    }
}
