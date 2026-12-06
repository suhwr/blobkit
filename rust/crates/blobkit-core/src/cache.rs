//! Bounded LRU metadata cache with TTL, negative caching, and epoch fencing
//! (`cache.go`, `cache/lru.go`, and epoch-fenced cache from commit `c54381c`).
//!
//! Zero `unsafe` pointers: recency is tracked via a monotonic sequence counter paired with a
//! `BTreeMap<u64, String>`, guaranteeing O(log N) eviction and 100% memory safety.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::object::Object;

/// Metadata cache interface used by [`crate::client::Client`].
pub trait Cache: Send + Sync {
    fn get(&self, key: &str) -> Option<Object>;
    fn set(&self, key: &str, obj: &Object, ttl: Duration);
    fn set_negative(&self, key: &str, ttl: Duration);
    fn is_negative(&self, key: &str) -> bool;
    fn delete(&self, key: &str);
    fn purge(&self);
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

struct Entry {
    obj: Option<Object>,
    expires_at: Option<Instant>,
    is_negative: bool,
    seq: u64,
}

struct LruState {
    entries: HashMap<String, Entry>,
    order: BTreeMap<u64, String>,
    next_seq: u64,
}

/// Thread-safe bounded LRU cache supporting positive/negative TTL entries.
pub struct LruCache {
    capacity: usize,
    state: Mutex<LruState>,
}

impl std::fmt::Debug for LruCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LruCache")
            .field("capacity", &self.capacity)
            .field("len", &self.len())
            .finish()
    }
}

impl LruCache {
    /// Creates a new LRU cache. `capacity == 0` defaults to 1000.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: if capacity == 0 { 1000 } else { capacity },
            state: Mutex::new(LruState {
                entries: HashMap::new(),
                order: BTreeMap::new(),
                next_seq: 0,
            }),
        }
    }

    fn alloc_seq(st: &mut LruState) -> u64 {
        st.next_seq = st.next_seq.saturating_add(1);
        st.next_seq
    }

    fn evict_oldest_if_full(&self, st: &mut LruState) {
        while st.entries.len() >= self.capacity {
            let Some((&oldest_seq, _)) = st.order.iter().next() else {
                break;
            };
            if let Some(old_key) = st.order.remove(&oldest_seq) {
                st.entries.remove(&old_key);
            }
        }
    }

    fn remove_key(st: &mut LruState, key: &str) {
        if let Some(old) = st.entries.remove(key) {
            st.order.remove(&old.seq);
        }
    }
}

impl Cache for LruCache {
    fn get(&self, key: &str) -> Option<Object> {
        let mut st = self.state.lock();
        let now = Instant::now();
        let expired = st
            .entries
            .get(key)
            .and_then(|e| e.expires_at)
            .is_some_and(|exp| now >= exp);
        if expired {
            Self::remove_key(&mut st, key);
            return None;
        }
        let is_neg = st.entries.get(key).is_none_or(|e| e.is_negative);
        if is_neg {
            return None;
        }
        let new_seq = Self::alloc_seq(&mut st);
        let (old_seq, obj) = {
            let entry = st.entries.get_mut(key)?;
            let prev = entry.seq;
            entry.seq = new_seq;
            (prev, entry.obj.clone())
        };
        st.order.remove(&old_seq);
        st.order.insert(new_seq, key.to_owned());
        obj
    }

    fn set(&self, key: &str, obj: &Object, ttl: Duration) {
        if key.is_empty() {
            return;
        }
        let mut st = self.state.lock();
        Self::remove_key(&mut st, key);
        self.evict_oldest_if_full(&mut st);
        let seq = Self::alloc_seq(&mut st);
        let expires_at = if ttl.is_zero() {
            None
        } else {
            Instant::now().checked_add(ttl)
        };
        st.entries.insert(
            key.to_owned(),
            Entry {
                obj: Some(obj.clone()),
                expires_at,
                is_negative: false,
                seq,
            },
        );
        st.order.insert(seq, key.to_owned());
    }

    fn set_negative(&self, key: &str, ttl: Duration) {
        if key.is_empty() {
            return;
        }
        let mut st = self.state.lock();
        Self::remove_key(&mut st, key);
        self.evict_oldest_if_full(&mut st);
        let seq = Self::alloc_seq(&mut st);
        let expires_at = if ttl.is_zero() {
            None
        } else {
            Instant::now().checked_add(ttl)
        };
        st.entries.insert(
            key.to_owned(),
            Entry {
                obj: None,
                expires_at,
                is_negative: true,
                seq,
            },
        );
        st.order.insert(seq, key.to_owned());
    }

    fn is_negative(&self, key: &str) -> bool {
        let mut st = self.state.lock();
        let now = Instant::now();
        let expired = st
            .entries
            .get(key)
            .and_then(|e| e.expires_at)
            .is_some_and(|exp| now >= exp);
        if expired {
            Self::remove_key(&mut st, key);
            return false;
        }
        let Some(entry) = st.entries.get(key) else {
            return false;
        };
        if !entry.is_negative {
            return false;
        }
        let new_seq = Self::alloc_seq(&mut st);
        let old_seq = match st.entries.get_mut(key) {
            Some(e) => {
                let prev = e.seq;
                e.seq = new_seq;
                prev
            }
            None => return false,
        };
        st.order.remove(&old_seq);
        st.order.insert(new_seq, key.to_owned());
        true
    }

    fn delete(&self, key: &str) {
        let mut st = self.state.lock();
        Self::remove_key(&mut st, key);
    }

    fn purge(&self) {
        let mut st = self.state.lock();
        st.entries.clear();
        st.order.clear();
    }

    fn len(&self) -> usize {
        self.state.lock().entries.len()
    }
}

/// Epoch-fenced wrapper around any [`Cache`] preventing stale reads from re-populating the
/// cache after a concurrent write or delete (matching Go commit `c54381c`).
pub struct EpochFencedCache {
    inner: std::sync::Arc<dyn Cache>,
    epoch: AtomicU64,
}

impl EpochFencedCache {
    #[must_use]
    pub fn new(inner: std::sync::Arc<dyn Cache>) -> Self {
        Self {
            inner,
            epoch: AtomicU64::new(0),
        }
    }

    /// Captures the current mutation epoch before starting an uncached read.
    #[must_use]
    pub fn snapshot_epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// Advances the epoch and evicts the given keys atomically.
    pub fn evict(&self, keys: &[&str]) {
        self.epoch.fetch_add(1, Ordering::AcqRel);
        for &k in keys {
            if !k.is_empty() {
                self.inner.delete(k);
            }
        }
    }

    /// Populates the cache only if no mutation occurred since `read_epoch`.
    pub fn set_if_fresh(&self, read_epoch: u64, key: &str, obj: &Object, ttl: Duration) -> bool {
        if self.epoch.load(Ordering::Acquire) == read_epoch {
            self.inner.set(key, obj, ttl);
            true
        } else {
            false
        }
    }

    /// Populates a negative entry only if no mutation occurred since `read_epoch`.
    pub fn set_negative_if_fresh(&self, read_epoch: u64, key: &str, ttl: Duration) -> bool {
        if self.epoch.load(Ordering::Acquire) == read_epoch {
            self.inner.set_negative(key, ttl);
            true
        } else {
            false
        }
    }

    #[must_use]
    pub fn get(&self, key: &str) -> Option<Object> {
        self.inner.get(key)
    }

    #[must_use]
    pub fn is_negative(&self, key: &str) -> bool {
        self.inner.is_negative(key)
    }

    pub fn purge(&self) {
        self.epoch.fetch_add(1, Ordering::AcqRel);
        self.inner.purge();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn lru_eviction_ttl_and_negative_cache() {
        let c = LruCache::new(2);
        c.set("a", &Object::at("a"), Duration::from_secs(60));
        c.set("b", &Object::at("b"), Duration::from_secs(60));
        // Touch "a" so "b" becomes oldest.
        assert_eq!(c.get("a").unwrap().key, "a");
        c.set("c", &Object::at("c"), Duration::from_secs(60));
        assert!(c.get("b").is_none());
        assert!(c.get("a").is_some());
        assert!(c.get("c").is_some());

        c.set_negative("missing", Duration::from_secs(60));
        assert!(c.is_negative("missing"));
        assert!(c.get("missing").is_none());
    }

    #[test]
    fn epoch_fence_blocks_stale_fill_after_evict() {
        let fenced = EpochFencedCache::new(Arc::new(LruCache::new(16)));
        let epoch = fenced.snapshot_epoch();
        fenced.evict(&["k1"]);
        assert!(!fenced.set_if_fresh(epoch, "k1", &Object::at("k1"), Duration::from_secs(30)));
        assert!(fenced.get("k1").is_none());

        let epoch2 = fenced.snapshot_epoch();
        assert!(fenced.set_if_fresh(epoch2, "k1", &Object::at("k1"), Duration::from_secs(30)));
        assert!(fenced.get("k1").is_some());
    }
}
