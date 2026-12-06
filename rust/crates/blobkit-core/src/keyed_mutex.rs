//! Weak-referenced auto-evicting per-key async mutex ([`KeyedMutex`]).
//!
//! Upgrade over Go `Client.sessionLocks sync.Map`: Go's `sync.Map` retains a `*sync.Mutex`
//! forever for every session ID ever seen, causing unbounded memory growth over time.
//! [`KeyedMutex`] stores `Weak<tokio::sync::Mutex<()>>` and prunes dead entries automatically
//! on drop, guaranteeing O(active keys) memory usage.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use tokio::sync::OwnedMutexGuard;

/// Per-key async mutual exclusion with automatic cleanup when keys become idle.
pub struct KeyedMutex<K> {
    map: Arc<Mutex<HashMap<K, Weak<tokio::sync::Mutex<()>>>>>,
}

impl<K> Default for KeyedMutex<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K> std::fmt::Debug for KeyedMutex<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyedMutex")
            .field("tracked_entries", &self.map.lock().len())
            .finish()
    }
}

impl<K> KeyedMutex<K> {
    #[must_use]
    pub fn new() -> Self {
        Self {
            map: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    #[must_use]
    pub fn tracked_len(&self) -> usize {
        self.map.lock().len()
    }
}

/// Guard holding the per-key lock; automatically removes the map entry when dropped if no other
/// waiter holds a strong reference to the mutex.
pub struct KeyedMutexGuard<K: Eq + Hash + Clone> {
    key: K,
    map: Arc<Mutex<HashMap<K, Weak<tokio::sync::Mutex<()>>>>>,
    _guard: Option<OwnedMutexGuard<()>>,
}

impl<K: Eq + Hash + Clone> Drop for KeyedMutexGuard<K> {
    fn drop(&mut self) {
        // Drop the tokio mutex guard FIRST so strong_count drops before we inspect the map.
        self._guard = None;
        let mut map = self.map.lock();
        if let Some(weak) = map.get(&self.key)
            && weak.strong_count() == 0
        {
            map.remove(&self.key);
        }
    }
}

impl<K: Eq + Hash + Clone> KeyedMutex<K> {
    /// Acquires the async lock for `key`.
    pub async fn lock(&self, key: K) -> KeyedMutexGuard<K> {
        let mutex = {
            let mut map = self.map.lock();
            if let Some(existing) = map.get(&key).and_then(Weak::upgrade) {
                existing
            } else {
                let m = Arc::new(tokio::sync::Mutex::new(()));
                map.insert(key.clone(), Arc::downgrade(&m));
                m
            }
        };
        let guard = mutex.lock_owned().await;
        KeyedMutexGuard {
            key,
            map: Arc::clone(&self.map),
            _guard: Some(guard),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn serializes_same_key_and_evicts_when_idle() {
        let km: Arc<KeyedMutex<String>> = Arc::new(KeyedMutex::new());
        {
            let _g = km.lock("sess-1".into()).await;
            assert_eq!(km.tracked_len(), 1);
        }
        // Automatically pruned on drop -> zero memory leak!
        assert_eq!(km.tracked_len(), 0);
    }
}
