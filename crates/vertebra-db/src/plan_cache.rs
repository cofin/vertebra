//! Pure-Rust bounded SQL/parameter plan LRU caches shared across database drivers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::sync_util::lock_state;

/// Default per-process capacity for compiled SQL/parameter plan LRU caches.
pub const DEFAULT_PLAN_CACHE_CAPACITY: usize = 512;

#[derive(Debug)]
struct LruNode<V> {
    entry: Option<(Arc<str>, V)>,
    prev: Option<usize>,
    next: Option<usize>,
    next_free: Option<usize>,
}

/// Bounded SQL plan cache. The head is most recently used. Eviction and removal reuse
/// slots via a free list so node indices remain stable until the cache is cleared.
#[derive(Debug)]
pub struct PlanLruCache<V> {
    capacity: usize,
    index: HashMap<Arc<str>, usize>,
    nodes: Vec<LruNode<V>>,
    head: Option<usize>,
    tail: Option<usize>,
    free: Option<usize>,
}

impl<V: Clone> PlanLruCache<V> {
    /// Construct a bounded LRU cache holding at most `capacity` entries (clamped to `>= 1`).
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        let initial = capacity.min(256);
        Self {
            capacity,
            index: HashMap::with_capacity(initial),
            nodes: Vec::with_capacity(initial),
            head: None,
            tail: None,
            free: None,
        }
    }

    fn detach(&mut self, idx: usize) {
        let LruNode { prev, next, .. } = self.nodes[idx];
        if let Some(prev) = prev {
            self.nodes[prev].next = next;
        } else {
            self.head = next;
        }
        if let Some(next) = next {
            self.nodes[next].prev = prev;
        } else {
            self.tail = prev;
        }
        self.nodes[idx].prev = None;
        self.nodes[idx].next = None;
    }

    fn push_front(&mut self, idx: usize) {
        self.nodes[idx].prev = None;
        self.nodes[idx].next = self.head;
        if let Some(head) = self.head {
            self.nodes[head].prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
    }

    /// Look up `key`, promoting it to most-recently-used on hit and returning a shared reference.
    pub fn get_ref(&mut self, key: &str) -> Option<&V> {
        let &idx = self.index.get(key)?;
        if self.head != Some(idx) {
            self.detach(idx);
            self.push_front(idx);
        }
        self.nodes[idx].entry.as_ref().map(|(_, v)| v)
    }

    /// Look up `key`, promoting it to most-recently-used on hit.
    pub fn get(&mut self, key: &str) -> Option<V> {
        self.get_ref(key).cloned()
    }

    /// Return the cached plan on a hit or insert `value`, returning `(stored, evicted)`.
    pub fn insert_with_evicted(&mut self, key: impl Into<Arc<str>>, value: V) -> (V, Option<V>) {
        let key: Arc<str> = key.into();
        if let Some(existing) = self.get(key.as_ref()) {
            return (existing, None);
        }
        let mut evicted = None;
        let idx = if let Some(free_idx) = self.free {
            self.free = self.nodes[free_idx].next_free;
            self.nodes[free_idx].next_free = None;
            free_idx
        } else if self.index.len() == self.capacity {
            let tail = self.tail.expect("a full cache has a tail");
            self.detach(tail);
            if let Some((old_key, old_val)) = self.nodes[tail].entry.take() {
                self.index.remove(old_key.as_ref());
                evicted = Some(old_val);
            }
            tail
        } else {
            self.nodes.push(LruNode {
                entry: None,
                prev: None,
                next: None,
                next_free: None,
            });
            self.nodes.len() - 1
        };
        self.nodes[idx].entry = Some((Arc::clone(&key), value.clone()));
        self.index.insert(key, idx);
        self.push_front(idx);
        (value, evicted)
    }

    /// Return the cached plan on a hit or insert `value`, evicting the oldest plan if full.
    pub fn insert(&mut self, key: Box<str>, value: V) -> V {
        self.insert_with_evicted(key, value).0
    }

    /// Remove `key` from the cache in O(1), returning its value if present.
    pub fn remove(&mut self, key: &str) -> Option<V> {
        let idx = self.index.remove(key)?;
        self.detach(idx);
        let removed = self.nodes[idx].entry.take().map(|(_, v)| v);
        self.nodes[idx].next_free = self.free;
        self.free = Some(idx);
        removed
    }

    /// Remove and return all cached values from least-recently-used to most-recently-used.
    pub fn drain_values(&mut self) -> Vec<V> {
        let mut out = Vec::with_capacity(self.index.len());
        let mut cursor = self.tail;
        while let Some(idx) = cursor {
            cursor = self.nodes[idx].prev;
            if let Some((_, val)) = self.nodes[idx].entry.take() {
                out.push(val);
            }
        }
        self.clear();
        out
    }

    /// Return the current number of cached entries.
    pub fn len(&self) -> usize {
        self.index.len()
    }

    /// Return `true` when the cache holds no entries.
    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    /// Remove all cached entries.
    pub fn clear(&mut self) {
        self.index.clear();
        self.nodes.clear();
        self.head = None;
        self.tail = None;
        self.free = None;
    }
}

const PLAN_CACHE_SHARDS: usize = 16;

/// 16-shard mutex-guarded [`PlanLruCache`] reducing contention under free-threaded Python.
pub struct ShardedPlanCache<V> {
    shards: [Mutex<PlanLruCache<V>>; PLAN_CACHE_SHARDS],
}

impl<V: Clone> ShardedPlanCache<V> {
    /// Construct a sharded cache with approximately `total_capacity` entries split across 16 shards.
    #[must_use]
    pub fn new(total_capacity: usize) -> Self {
        let per_shard = (total_capacity / PLAN_CACHE_SHARDS).max(1);
        Self {
            shards: std::array::from_fn(|_| Mutex::new(PlanLruCache::new(per_shard))),
        }
    }

    #[inline]
    fn shard_for(&self, key: &str) -> &Mutex<PlanLruCache<V>> {
        let hash = vertebra_core::util::fnv1a_64(key.as_bytes()) as usize;
        &self.shards[hash & (PLAN_CACHE_SHARDS - 1)]
    }

    /// Look up `key` inside its shard.
    pub fn get(&self, key: &str) -> Option<V> {
        lock_state(self.shard_for(key)).get(key)
    }

    /// Insert `value` for `key` inside its shard, returning the stored entry.
    pub fn insert(&self, key: impl Into<Arc<str>>, value: V) -> V {
        let key: Arc<str> = key.into();
        lock_state(self.shard_for(key.as_ref()))
            .insert_with_evicted(key, value)
            .0
    }

    /// Return the cached value for `key`, invoking `build` without holding any shard lock on miss.
    pub fn get_or_try_insert<E>(
        &self,
        key: &str,
        build: impl FnOnce() -> Result<V, E>,
    ) -> Result<V, E> {
        let shard = self.shard_for(key);
        if let Some(hit) = lock_state(shard).get(key) {
            return Ok(hit);
        }
        let built = build()?;
        Ok(lock_state(shard).insert_with_evicted(key, built).0)
    }

    /// Return the total entry count across all shards.
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| lock_state(s).len()).sum()
    }

    /// Return `true` when every shard is empty.
    pub fn is_empty(&self) -> bool {
        self.shards.iter().all(|s| lock_state(s).is_empty())
    }

    /// Clear every shard.
    pub fn clear(&self) {
        for shard in &self.shards {
            lock_state(shard).clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{PlanLruCache, ShardedPlanCache};

    #[test]
    fn plan_lru_cache_mru_hit_promotion_and_eviction() {
        let mut cache = PlanLruCache::new(3);
        cache.insert("a".into(), 1);
        cache.insert("b".into(), 2);
        cache.insert("c".into(), 3);
        assert_eq!(cache.get("c"), Some(3));
        assert_eq!(cache.get("a"), Some(1));
        cache.insert("d".into(), 4);
        assert_eq!(cache.get("b"), None);
        assert_eq!(cache.get("a"), Some(1));
        assert_eq!(cache.get("c"), Some(3));
        assert_eq!(cache.get("d"), Some(4));
        assert_eq!(cache.len(), 3);
    }

    #[test]
    fn plan_lru_cache_insert_returns_existing_value() {
        let mut cache = PlanLruCache::new(2);
        cache.insert("k".into(), 1);
        cache.insert("j".into(), 3);
        assert_eq!(cache.insert("k".into(), 2), 1);
        cache.insert("a".into(), 4);
        assert_eq!(cache.get("k"), Some(1));
        assert_eq!(cache.get("j"), None);
    }

    #[test]
    fn plan_lru_cache_capacity_zero_and_one() {
        for capacity in [0, 1] {
            let mut cache = PlanLruCache::new(capacity);
            cache.insert("a".into(), 1);
            assert_eq!(cache.get("a"), Some(1));
            cache.insert("b".into(), 2);
            assert_eq!(cache.get("a"), None);
            assert_eq!(cache.get("b"), Some(2));
            assert_eq!(cache.len(), 1);
        }
    }

    #[test]
    fn plan_lru_cache_reuses_slots_and_clears() {
        let mut cache = PlanLruCache::new(4);
        for i in 0..1000 {
            cache.insert(i.to_string().into(), i);
        }
        assert_eq!(cache.len(), 4);
        assert_eq!(cache.nodes.len(), 4);
        assert_eq!(cache.get("995"), None);
        assert_eq!(cache.get("996"), Some(996));
        cache.clear();
        assert!(cache.is_empty());
        assert_eq!(cache.get("996"), None);
        cache.insert("a".into(), 1);
        assert_eq!(cache.get("a"), Some(1));
    }

    #[test]
    fn sharded_plan_cache_inserts_looks_up_and_clears() {
        let cache = ShardedPlanCache::new(64);
        assert!(cache.is_empty());
        assert_eq!(cache.insert("select 1", 10_u32), 10);
        assert_eq!(cache.get("select 1"), Some(10));
        let val = cache
            .get_or_try_insert("select 2", || Ok::<_, ()>(20_u32))
            .unwrap();
        assert_eq!(val, 20);
        assert_eq!(cache.len(), 2);
        cache.clear();
        assert!(cache.is_empty());
    }
}
