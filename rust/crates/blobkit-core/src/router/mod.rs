//! Storage routing trait, routing context, and all resilience/topology routers (`router/`).

pub mod capability;
pub mod circuit;
pub mod failover;
pub mod fleet;
pub mod namespace;
pub mod tiered;
pub mod weighted;

pub use capability::CapabilityRouter;
pub use circuit::{
    CircuitBreakerConfig, CircuitBreakerRouter, CircuitState, Clock, ManualClock, SystemClock,
};
pub use failover::{FailoverConfig, FailoverRouter};
pub use fleet::{
    FleetCircuitSpec, FleetConfig, FleetFailoverSpec, FleetProviderSpec, FleetRoutingConfig,
    RoutingStrategy, build_fleet_router,
};
pub use namespace::NamespaceRouter;
pub use tiered::{Tier, TierTarget, TieredRouter};
pub use weighted::{WeightedRouter, WeightedTarget};

use std::sync::Arc;

use crate::driver::Driver;
use crate::error::{Error, Kind, Result};
use crate::observer::Operation;

/// Routing intent passed from `Client` to a [`Router`].
#[derive(Debug, Clone)]
pub struct RouteContext {
    pub op: Operation,
    pub key: String,
    pub namespace: String,
    pub forced_provider: String,
}

impl RouteContext {
    #[must_use]
    pub fn new(op: Operation) -> Self {
        Self {
            op,
            key: String::new(),
            namespace: String::new(),
            forced_provider: String::new(),
        }
    }
}

/// Resolves which storage [`Driver`] executes a given operation and tracks backend health.
pub trait Router: Send + Sync {
    fn select(&self, rc: &RouteContext) -> Result<Arc<dyn Driver>>;
    fn all_drivers(&self) -> Vec<Arc<dyn Driver>>;
    fn report_failure(&self, driver_name: &str, err: &Error);
    fn report_success(&self, driver_name: &str);
}

/// Single-driver router directing all operations to one fixed [`Driver`].
#[derive(Clone)]
pub struct FixedRouter {
    driver: Arc<dyn Driver>,
}

impl std::fmt::Debug for FixedRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FixedRouter")
            .field("driver", &self.driver.name())
            .finish()
    }
}

impl FixedRouter {
    #[must_use]
    pub fn new(driver: Arc<dyn Driver>) -> Self {
        Self { driver }
    }
}

impl Router for FixedRouter {
    fn select(&self, rc: &RouteContext) -> Result<Arc<dyn Driver>> {
        if !rc.forced_provider.is_empty() && rc.forced_provider != self.driver.name() {
            return Err(Error::new(
                Kind::ProviderUnavailable,
                format!("provider {:?} not found", rc.forced_provider),
            ));
        }
        Ok(Arc::clone(&self.driver))
    }

    fn all_drivers(&self) -> Vec<Arc<dyn Driver>> {
        vec![Arc::clone(&self.driver)]
    }

    fn report_failure(&self, _driver_name: &str, _err: &Error) {}
    fn report_success(&self, _driver_name: &str) {}
}
