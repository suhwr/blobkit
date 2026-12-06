//! Process-wide bounded memory limiter (`provider/s3/limiter.go`) with RAII permit release.

use std::sync::Arc;

use blobkit_core::error::{Error, Kind, Result};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Default global memory ceiling across concurrent multipart uploads (64 MiB).
pub const DEFAULT_GLOBAL_MEMORY_LIMIT: usize = 64 * 1024 * 1024;

/// RAII memory reservation; releases bytes back to [`MemoryLimiter`] automatically on drop.
#[derive(Debug)]
pub struct MemoryPermit {
    _permit: OwnedSemaphorePermit,
}

/// Enforces a process-wide memory ceiling (in KiB units) across concurrent streams.
#[derive(Debug, Clone)]
pub struct MemoryLimiter {
    max_kib: u32,
    sem: Arc<Semaphore>,
}

impl MemoryLimiter {
    #[must_use]
    pub fn new(max_bytes: usize) -> Self {
        let bytes = if max_bytes == 0 {
            DEFAULT_GLOBAL_MEMORY_LIMIT
        } else {
            max_bytes
        };
        let kib = u32::try_from(bytes.div_ceil(1024)).unwrap_or(u32::MAX).max(1);
        Self {
            max_kib: kib,
            sem: Arc::new(Semaphore::new(kib as usize)),
        }
    }

    #[must_use]
    pub const fn max_bytes(&self) -> usize {
        (self.max_kib as usize).saturating_mul(1024)
    }

    /// Acquires `bytes` from the global memory budget, waiting asynchronously if necessary.
    pub async fn acquire(&self, bytes: usize) -> Result<MemoryPermit> {
        let needed = u32::try_from(bytes.div_ceil(1024))
            .unwrap_or(u32::MAX)
            .max(1);
        if needed > self.max_kib {
            return Err(Error::from(Kind::MemoryBudgetExceeded));
        }
        let permit = Arc::clone(&self.sem)
            .acquire_many_owned(needed)
            .await
            .map_err(|_| Error::from(Kind::MemoryBudgetExceeded))?;
        Ok(MemoryPermit { _permit: permit })
    }
}
