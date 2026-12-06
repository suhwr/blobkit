//! Vendor-neutral observability hooks, metrics collector, and structured `tracing` observer
//! (`observer.go`, `observer/collector.go`).

use std::collections::BTreeMap;
use std::time::Duration;

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::error::Error;

/// High-level storage operation identifier (`router.go:Operation`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Put,
    Get,
    Head,
    Delete,
    List,
    PresignGet,
    PresignPut,
    Copy,
    Move,
    UploadPart,
    Multipart,
    SoftDelete,
    Restore,
    PermanentDelete,
}

impl Operation {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Put => "put",
            Self::Get => "get",
            Self::Head => "head",
            Self::Delete => "delete",
            Self::List => "list",
            Self::PresignGet => "presign_get",
            Self::PresignPut => "presign_put",
            Self::Copy => "copy",
            Self::Move => "move",
            Self::UploadPart => "upload_part",
            Self::Multipart => "multipart",
            Self::SoftDelete => "soft_delete",
            Self::Restore => "restore",
            Self::PermanentDelete => "permanent_delete",
        }
    }
}

/// Telemetry instrumentation hook implemented by collectors or tracing adapters.
pub trait Observer: Send + Sync {
    fn on_operation_start(&self, op: Operation, key: &str);
    fn on_operation_end(&self, op: Operation, key: &str, duration: Duration, err: Option<&Error>);
    fn on_bytes_transferred(&self, op: Operation, bytes: u64);
    fn on_limiter_wait(&self, driver: &str, wait_duration: Duration);
}

/// Zero-cost inert observer.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopObserver;

impl Observer for NoopObserver {
    fn on_operation_start(&self, _op: Operation, _key: &str) {}
    fn on_operation_end(&self, _op: Operation, _key: &str, _duration: Duration, _err: Option<&Error>) {}
    fn on_bytes_transferred(&self, _op: Operation, _bytes: u64) {}
    fn on_limiter_wait(&self, _driver: &str, _wait_duration: Duration) {}
}

/// Structured `tracing` observer that emits sanitized operation telemetry.
#[derive(Debug, Clone, Copy, Default)]
pub struct TracingObserver;

impl Observer for TracingObserver {
    fn on_operation_start(&self, op: Operation, key: &str) {
        tracing::debug!(op = op.as_str(), key, "blobkit operation start");
    }

    fn on_operation_end(&self, op: Operation, key: &str, duration: Duration, err: Option<&Error>) {
        match err {
            Some(e) => tracing::warn!(
                op = op.as_str(),
                key,
                duration_ms = duration.as_millis() as u64,
                kind = ?e.kind,
                error = %e,
                "blobkit operation failed"
            ),
            None => tracing::debug!(
                op = op.as_str(),
                key,
                duration_ms = duration.as_millis() as u64,
                "blobkit operation succeeded"
            ),
        }
    }

    fn on_bytes_transferred(&self, op: Operation, bytes: u64) {
        tracing::trace!(op = op.as_str(), bytes, "blobkit bytes transferred");
    }

    fn on_limiter_wait(&self, driver: &str, wait_duration: Duration) {
        tracing::debug!(
            driver,
            wait_ms = wait_duration.as_millis() as u64,
            "blobkit limiter wait"
        );
    }
}

/// Point-in-time snapshot of collected metrics (`observer.MetricsSnapshot`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetricsSnapshot {
    pub op_counts: BTreeMap<Operation, u64>,
    pub error_counts: BTreeMap<Operation, u64>,
    pub bytes_transferred: BTreeMap<Operation, u64>,
    pub total_duration_nanos: BTreeMap<Operation, u128>,
    pub limiter_waits_nanos: BTreeMap<String, u128>,
    pub limiter_counts: BTreeMap<String, u64>,
}

/// Thread-safe in-memory metrics collector (`observer.MetricsCollector`).
#[derive(Debug, Default)]
pub struct MetricsCollector {
    inner: RwLock<MetricsSnapshot>,
}

impl MetricsCollector {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn snapshot(&self) -> MetricsSnapshot {
        self.inner.read().clone()
    }
}

impl Observer for MetricsCollector {
    fn on_operation_start(&self, op: Operation, _key: &str) {
        let mut st = self.inner.write();
        let entry = st.op_counts.entry(op).or_insert(0);
        *entry = entry.saturating_add(1);
    }

    fn on_operation_end(&self, op: Operation, _key: &str, duration: Duration, err: Option<&Error>) {
        let mut st = self.inner.write();
        let dur = st.total_duration_nanos.entry(op).or_insert(0);
        *dur = dur.saturating_add(duration.as_nanos());
        if err.is_some() {
            let ec = st.error_counts.entry(op).or_insert(0);
            *ec = ec.saturating_add(1);
        }
    }

    fn on_bytes_transferred(&self, op: Operation, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut st = self.inner.write();
        let entry = st.bytes_transferred.entry(op).or_insert(0);
        *entry = entry.saturating_add(bytes);
    }

    fn on_limiter_wait(&self, driver: &str, wait_duration: Duration) {
        let mut st = self.inner.write();
        let cnt = st.limiter_counts.entry(driver.to_owned()).or_insert(0);
        *cnt = cnt.saturating_add(1);
        let wait = st.limiter_waits_nanos.entry(driver.to_owned()).or_insert(0);
        *wait = wait.saturating_add(wait_duration.as_nanos());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Kind;

    #[test]
    fn metrics_collector_records_and_snapshots() {
        let mc = MetricsCollector::new();
        mc.on_operation_start(Operation::Put, "a");
        mc.on_bytes_transferred(Operation::Put, 128);
        mc.on_operation_end(Operation::Put, "a", Duration::from_millis(5), None);
        mc.on_operation_start(Operation::Get, "missing");
        let e = Error::from(Kind::ObjectNotFound);
        mc.on_operation_end(Operation::Get, "missing", Duration::from_millis(2), Some(&e));
        mc.on_limiter_wait("s3", Duration::from_millis(10));

        let snap = mc.snapshot();
        assert_eq!(snap.op_counts.get(&Operation::Put), Some(&1));
        assert_eq!(snap.bytes_transferred.get(&Operation::Put), Some(&128));
        assert_eq!(snap.error_counts.get(&Operation::Get), Some(&1));
        assert_eq!(snap.limiter_counts.get("s3"), Some(&1));
    }
}
