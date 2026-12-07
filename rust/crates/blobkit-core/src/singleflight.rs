//! Cancellation-safe generic async [`Singleflight`] request coalescer (`singleflight.go`).
//!
//! Upgrade over Go:
//! - Strongly typed `Singleflight<K, V>` (no untyped `any`).
//! - The in-flight future runs inside a detached `tokio::spawn` task publishing its result over
//!   a `tokio::sync::watch` channel, so **dropping/cancelling Caller #1 never cancels or
//!   poisons Callers #2..N** waiting on the same key!

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::watch;

use crate::error::{Error, Kind, Result};

type SharedOutcome<V> = Option<Result<V>>;

/// Coalesces concurrent async operations sharing the same key `K` into a single execution.
pub struct Singleflight<K, V> {
    inflight: Arc<Mutex<HashMap<K, watch::Receiver<SharedOutcome<V>>>>>,
}

impl<K, V> Default for Singleflight<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> std::fmt::Debug for Singleflight<K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Singleflight")
            .field("inflight", &self.inflight.lock().len())
            .finish()
    }
}

impl<K, V> Singleflight<K, V> {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inflight: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl<K, V> Singleflight<K, V>
where
    K: Eq + Hash + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    /// Executes `fut` if no call for `key` is currently in flight, otherwise awaits the existing
    /// call's result. Safe against individual caller cancellation.
    pub async fn run<F>(&self, key: K, fut: F) -> Result<V>
    where
        F: Future<Output = Result<V>> + Send + 'static,
    {
        let mut rx = {
            let mut map = self.inflight.lock();
            if let Some(existing) = map.get(&key) {
                existing.clone()
            } else {
                let (tx, rx) = watch::channel::<SharedOutcome<V>>(None);
                map.insert(key.clone(), rx.clone());
                let inflight_ref = Arc::clone(&self.inflight);
                let cleanup_key = key;
                tokio::spawn(async move {
                    struct CleanupGuard<K: Eq + Hash, V> {
                        inflight: Arc<Mutex<HashMap<K, watch::Receiver<SharedOutcome<V>>>>>,
                        key: Option<K>,
                    }
                    impl<K: Eq + Hash, V> Drop for CleanupGuard<K, V> {
                        fn drop(&mut self) {
                            if let Some(k) = self.key.take() {
                                self.inflight.lock().remove(&k);
                            }
                        }
                    }
                    let mut guard = CleanupGuard {
                        inflight: inflight_ref,
                        key: Some(cleanup_key),
                    };
                    let outcome = fut.await;
                    // Remove before publishing so subsequent callers after completion start fresh.
                    if let Some(k) = guard.key.take() {
                        guard.inflight.lock().remove(&k);
                    }
                    let _ = tx.send(Some(outcome));
                });
                rx
            }
        };

        loop {
            if let Some(res) = rx.borrow().clone() {
                return res;
            }
            if rx.changed().await.is_err() {
                return Err(Error::new(
                    Kind::Other,
                    "singleflight task terminated unexpectedly",
                ));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn collapses_concurrent_calls_and_survives_caller_cancellation() {
        let sf: Arc<Singleflight<String, String>> = Arc::new(Singleflight::new());
        let calls = Arc::new(AtomicUsize::new(0));

        // Caller #1 starts and gets cancelled after 10ms, while work takes 40ms.
        let sf1 = Arc::clone(&sf);
        let calls1 = Arc::clone(&calls);
        let h1 = tokio::spawn(async move {
            sf1.run("k1".into(), async move {
                calls1.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(40)).await;
                Ok("fresh-value".into())
            })
            .await
        });

        tokio::time::sleep(Duration::from_millis(5)).await;

        // 19 more callers join the same key.
        let mut handles = Vec::new();
        for _ in 0..19 {
            let sfc = Arc::clone(&sf);
            let cc = Arc::clone(&calls);
            handles.push(tokio::spawn(async move {
                sfc.run("k1".into(), async move {
                    cc.fetch_add(1, Ordering::SeqCst);
                    Ok("should-not-run".into())
                })
                .await
            }));
        }

        // Cancel caller #1 while in-flight!
        tokio::time::sleep(Duration::from_millis(5)).await;
        h1.abort();

        // All 19 remaining waiters must succeed with the shared result from the single call.
        for h in handles {
            let val = h.await.unwrap().unwrap();
            assert_eq!(val, "fresh-value");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
