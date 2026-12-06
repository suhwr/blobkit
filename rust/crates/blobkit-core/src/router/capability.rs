//! Capability-aware router (`router/capability.go`).

use std::sync::Arc;

use crate::driver::Driver;
use crate::error::{Error, Kind, Result};
use crate::object::Capability;
use crate::observer::Operation;
use crate::router::{RouteContext, Router};

/// Selects the first registered driver advertising the [`Capability`] required by `rc.op`.
pub struct CapabilityRouter {
    drivers: Vec<Arc<dyn Driver>>,
}

impl std::fmt::Debug for CapabilityRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CapabilityRouter")
            .field("count", &self.drivers.len())
            .finish()
    }
}

impl CapabilityRouter {
    #[must_use]
    pub fn new(drivers: Vec<Arc<dyn Driver>>) -> Self {
        Self { drivers }
    }
}

impl Router for CapabilityRouter {
    fn select(&self, rc: &RouteContext) -> Result<Arc<dyn Driver>> {
        if !rc.forced_provider.is_empty() {
            return self
                .drivers
                .iter()
                .find(|d| d.name() == rc.forced_provider)
                .cloned()
                .ok_or_else(|| {
                    Error::new(
                        Kind::ProviderUnavailable,
                        format!("driver {:?} not found", rc.forced_provider),
                    )
                });
        }

        let required = match rc.op {
            Operation::Copy | Operation::Move => Capability::COPY,
            Operation::UploadPart | Operation::Multipart => Capability::MULTIPART_SESSION,
            Operation::PresignGet => Capability::PRESIGN_GET,
            Operation::PresignPut => Capability::PRESIGN_PUT,
            Operation::Put => Capability::DIRECT_PUT,
            _ => Capability(0),
        };

        for d in &self.drivers {
            if d.capabilities().has(required) {
                return Ok(Arc::clone(d));
            }
        }

        if self.drivers.is_empty() {
            return Err(Error::new(
                Kind::ProviderUnavailable,
                "no driver registered in capability router",
            ));
        }
        Err(Error::new(
            Kind::UnsupportedOperation,
            format!("operation {} requires capability {:?}", rc.op.as_str(), required),
        ))
    }

    fn all_drivers(&self) -> Vec<Arc<dyn Driver>> {
        self.drivers.clone()
    }

    fn report_failure(&self, _driver_name: &str, _err: &Error) {}
    fn report_success(&self, _driver_name: &str) {}
}
