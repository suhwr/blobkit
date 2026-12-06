//! Declarative fleet routing topology builder (`router/fleet`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::driver::Driver;
use crate::error::{Error, Kind, Result};
use crate::router::{
    CircuitBreakerConfig, CircuitBreakerRouter, FailoverConfig, FailoverRouter, FixedRouter,
    NamespaceRouter, Router, WeightedRouter, WeightedTarget,
};
use crate::secret::SecretString;

/// Declarative provider entry inside [`FleetConfig`] with secret-protected credentials.
#[derive(Debug, Clone, Deserialize)]
pub struct FleetProviderSpec {
    pub name: String,
    pub kind: String,
    #[serde(default)]
    pub endpoint: String,
    #[serde(default)]
    pub bucket: String,
    #[serde(default)]
    pub region: String,
    #[serde(default)]
    pub root_dir: String,
    #[serde(default)]
    pub access_key: Option<String>,
    #[serde(default)]
    pub secret_key: Option<SecretString>,
    #[serde(default)]
    pub bearer_token: Option<SecretString>,
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

/// Top-level declarative fleet configuration bundling providers and routing rules (`router/fleet`).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct FleetConfig {
    #[serde(default)]
    pub providers: Vec<FleetProviderSpec>,
    #[serde(default)]
    pub routing: FleetRoutingConfig,
}

impl FleetConfig {
    /// Validates provider uniqueness and cross-references with routing rules.
    pub fn validate(&self) -> Result<()> {
        if self.providers.is_empty() {
            return Err(Error::new(
                Kind::Other,
                "fleet: at least one provider must be configured",
            ));
        }
        let mut seen = std::collections::HashSet::new();
        for p in &self.providers {
            if p.name.trim().is_empty() || p.kind.trim().is_empty() {
                return Err(Error::new(
                    Kind::Other,
                    "fleet: provider name and kind are required",
                ));
            }
            if !seen.insert(p.name.as_str()) {
                return Err(Error::new(
                    Kind::Other,
                    format!("fleet: duplicate provider name {:?}", p.name),
                ));
            }
        }
        if !self.routing.default_provider.is_empty()
            && !seen.contains(self.routing.default_provider.as_str())
        {
            return Err(Error::new(
                Kind::Other,
                format!(
                    "fleet: default_provider {:?} not found in providers",
                    self.routing.default_provider
                ),
            ));
        }
        Ok(())
    }
}

/// Supported declarative fleet routing strategies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoutingStrategy {
    #[default]
    Fixed,
    Namespace,
    Failover,
    CircuitBreaker,
    Weighted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetFailoverSpec {
    pub primary: String,
    pub secondary: String,
    #[serde(default)]
    pub max_consecutive_failures: u32,
    #[serde(default)]
    pub cooldown_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetCircuitSpec {
    pub primary: String,
    pub fallback: Option<String>,
    #[serde(default)]
    pub failure_threshold: u32,
    #[serde(default)]
    pub success_threshold: u32,
    #[serde(default)]
    pub cooldown_secs: u64,
}

/// Declarative routing specification matching Go `fleet.RoutingConfig`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FleetRoutingConfig {
    #[serde(default)]
    pub strategy: RoutingStrategy,
    #[serde(default)]
    pub default_provider: String,
    #[serde(default)]
    pub namespaces: BTreeMap<String, String>,
    #[serde(default)]
    pub failover: Option<FleetFailoverSpec>,
    #[serde(default)]
    pub circuit_breaker: Option<FleetCircuitSpec>,
    #[serde(default)]
    pub weights: BTreeMap<String, u64>,
}

/// Validates and builds a [`Router`] from a declarative [`FleetRoutingConfig`] and a map of
/// instantiated named drivers.
pub fn build_fleet_router(
    cfg: &FleetRoutingConfig,
    drivers: &HashMap<String, Arc<dyn Driver>>,
) -> Result<Arc<dyn Router>> {
    if drivers.is_empty() {
        return Err(Error::new(
            Kind::ProviderUnavailable,
            "fleet: at least one provider driver must be registered",
        ));
    }

    let lookup = |name: &str, role: &str| -> Result<Arc<dyn Driver>> {
        drivers.get(name).cloned().ok_or_else(|| {
            Error::new(
                Kind::ProviderUnavailable,
                format!("fleet: {role} provider {name:?} is not defined"),
            )
        })
    };

    match cfg.strategy {
        RoutingStrategy::Fixed => {
            let name = if !cfg.default_provider.is_empty() {
                cfg.default_provider.as_str()
            } else if drivers.len() == 1 {
                drivers
                    .keys()
                    .next()
                    .map(String::as_str)
                    .unwrap_or_default()
            } else {
                return Err(Error::new(
                    Kind::Other,
                    "fleet: fixed strategy requires default_provider",
                ));
            };
            let drv = lookup(name, "default")?;
            Ok(Arc::new(FixedRouter::new(drv)))
        }
        RoutingStrategy::Namespace => {
            if cfg.namespaces.is_empty() {
                return Err(Error::new(
                    Kind::Other,
                    "fleet: namespace strategy requires at least one namespace mapping",
                ));
            }
            let default_drv = if cfg.default_provider.is_empty() {
                None
            } else {
                Some(lookup(&cfg.default_provider, "default")?)
            };
            let router = NamespaceRouter::new(default_drv);
            for (ns, p_name) in &cfg.namespaces {
                let drv = lookup(p_name, "namespace")?;
                router.register(ns, drv);
            }
            Ok(Arc::new(router))
        }
        RoutingStrategy::Failover => {
            let spec = cfg.failover.as_ref().ok_or_else(|| {
                Error::new(Kind::Other, "fleet: failover strategy requires failover spec")
            })?;
            let primary = lookup(&spec.primary, "failover primary")?;
            let secondary = if spec.secondary.is_empty() {
                None
            } else {
                Some(lookup(&spec.secondary, "failover secondary")?)
            };
            Ok(Arc::new(FailoverRouter::new(FailoverConfig {
                primary,
                secondary,
                max_consecutive_failures: spec.max_consecutive_failures,
                cooldown: Duration::from_secs(spec.cooldown_secs),
            })))
        }
        RoutingStrategy::CircuitBreaker => {
            let spec = cfg.circuit_breaker.as_ref().ok_or_else(|| {
                Error::new(
                    Kind::Other,
                    "fleet: circuit_breaker strategy requires circuit_breaker spec",
                )
            })?;
            let primary = lookup(&spec.primary, "circuit primary")?;
            let fallback = match &spec.fallback {
                Some(fb) if !fb.is_empty() => Some(lookup(fb, "circuit fallback")?),
                _ => None,
            };
            Ok(Arc::new(CircuitBreakerRouter::new(CircuitBreakerConfig {
                primary,
                fallback,
                failure_threshold: spec.failure_threshold,
                success_threshold: spec.success_threshold,
                cooldown: Duration::from_secs(spec.cooldown_secs),
                clock: None,
            })))
        }
        RoutingStrategy::Weighted => {
            let mut targets = Vec::with_capacity(cfg.weights.len());
            for (p_name, &weight) in &cfg.weights {
                let drv = lookup(p_name, "weighted")?;
                targets.push(WeightedTarget {
                    driver: drv,
                    weight,
                });
            }
            let router = WeightedRouter::new(targets)?;
            Ok(Arc::new(router))
        }
    }
}
