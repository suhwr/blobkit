//! Longest-prefix namespace routing (`router/namespace.go`).

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;

use crate::driver::Driver;
use crate::error::{Error, Kind, Result};
use crate::router::{RouteContext, Router};

/// Routes operations based on the longest matching namespace or key prefix.
pub struct NamespaceRouter {
    routes: RwLock<HashMap<String, Arc<dyn Driver>>>,
    all_drivers: RwLock<HashMap<String, Arc<dyn Driver>>>,
    default_driver: Option<Arc<dyn Driver>>,
}

impl std::fmt::Debug for NamespaceRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NamespaceRouter")
            .field("routes", &self.routes.read().len())
            .finish()
    }
}

impl NamespaceRouter {
    #[must_use]
    pub fn new(default_driver: Option<Arc<dyn Driver>>) -> Self {
        let mut all = HashMap::new();
        if let Some(d) = &default_driver {
            all.insert(d.name().to_owned(), Arc::clone(d));
        }
        Self {
            routes: RwLock::new(HashMap::new()),
            all_drivers: RwLock::new(all),
            default_driver,
        }
    }

    pub fn register(&self, namespace_prefix: &str, driver: Arc<dyn Driver>) {
        let clean = namespace_prefix.trim_matches('/').to_owned();
        let name = driver.name().to_owned();
        self.routes.write().insert(clean, Arc::clone(&driver));
        self.all_drivers.write().insert(name, driver);
    }
}

impl Router for NamespaceRouter {
    fn select(&self, rc: &RouteContext) -> Result<Arc<dyn Driver>> {
        if !rc.forced_provider.is_empty() {
            return self
                .all_drivers
                .read()
                .get(&rc.forced_provider)
                .cloned()
                .ok_or_else(|| {
                    Error::new(
                        Kind::ProviderUnavailable,
                        format!("driver {:?} not registered in namespace router", rc.forced_provider),
                    )
                });
        }

        let target = rc.namespace.trim_matches('/');
        let clean_key = rc.key.trim_matches('/');

        let routes = self.routes.read();
        let mut best_len = 0usize;
        let mut selected: Option<Arc<dyn Driver>> = None;

        for (prefix, driver) in routes.iter() {
            let prefix_slash = format!("{prefix}/");
            let matched = (!target.is_empty()
                && (target == prefix || target.starts_with(&prefix_slash)))
                || (!clean_key.is_empty()
                    && (clean_key == prefix || clean_key.starts_with(&prefix_slash)));
            if matched && prefix.len() >= best_len {
                best_len = prefix.len();
                selected = Some(Arc::clone(driver));
            }
        }

        if let Some(drv) = selected {
            return Ok(drv);
        }
        if let Some(def) = &self.default_driver {
            return Ok(Arc::clone(def));
        }
        Err(Kind::ProviderUnavailable.into())
    }

    fn all_drivers(&self) -> Vec<Arc<dyn Driver>> {
        self.all_drivers.read().values().cloned().collect()
    }

    fn report_failure(&self, _driver_name: &str, _err: &Error) {}
    fn report_success(&self, _driver_name: &str) {}
}
