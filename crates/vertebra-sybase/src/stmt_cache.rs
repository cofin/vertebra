//! Bounded per-session LRU cache mapping SQL text to Sybase `TDS_DYNAMIC` statement ids.

use vertebra_db::plan_cache::PlanLruCache;

/// Bounded LRU prepared-statement cache tracking server-side `TDS_DYNAMIC` ids per session.
#[derive(Debug)]
pub struct PreparedStmtCache {
    capacity: usize,
    next_id: u64,
    inner: Option<PlanLruCache<String>>,
    hits: u64,
    misses: u64,
    inserts: u64,
    evictions: u64,
}

impl PreparedStmtCache {
    /// Construct a cache holding at most `capacity` prepared statements (`0` disables caching).
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            next_id: 1,
            inner: if capacity == 0 {
                None
            } else {
                Some(PlanLruCache::new(capacity))
            },
            hits: 0,
            misses: 0,
            inserts: 0,
            evictions: 0,
        }
    }

    /// Return the configured maximum capacity (`0` means caching is disabled).
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    /// Return the number of currently cached statement ids.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.as_ref().map_or(0, PlanLruCache::len)
    }

    /// Return `true` when no statements are cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inner.as_ref().is_none_or(PlanLruCache::is_empty)
    }

    /// Return cache lookup hits.
    #[must_use]
    pub const fn hits(&self) -> u64 {
        self.hits
    }

    /// Return cache lookup misses.
    #[must_use]
    pub const fn misses(&self) -> u64 {
        self.misses
    }

    /// Return total inserted statements.
    #[must_use]
    pub const fn inserts(&self) -> u64 {
        self.inserts
    }

    /// Return total evicted statements.
    #[must_use]
    pub const fn evictions(&self) -> u64 {
        self.evictions
    }

    fn alloc_id(&mut self) -> String {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);
        format!("vtb_d{id}")
    }

    /// Look up `sql`, promoting it to most-recently-used on hit.
    pub fn lookup(&mut self, sql: &str) -> Option<&str> {
        let Some(inner) = self.inner.as_mut() else {
            self.misses = self.misses.saturating_add(1);
            return None;
        };
        if let Some(id) = inner.get_ref(sql) {
            self.hits = self.hits.saturating_add(1);
            Some(id.as_str())
        } else {
            self.misses = self.misses.saturating_add(1);
            None
        }
    }

    /// Allocate a new statement id (`vtb_d1`, `vtb_d2`, ...) and insert `sql`, returning
    /// `(new_id, evicted_id)`. When `capacity == 0`, returns `(new_id, None)` without storing.
    pub fn insert(&mut self, sql: &str) -> (String, Option<String>) {
        if self.inner.is_none() {
            self.inserts = self.inserts.saturating_add(1);
            return (self.alloc_id(), None);
        }

        if let Some(existing) = self.lookup(sql).map(str::to_owned) {
            return (existing, None);
        }

        let id = self.alloc_id();
        let (stored, evicted) = self
            .inner
            .as_mut()
            .expect("checked inner.is_some() above")
            .insert_with_evicted(sql, id);
        if evicted.is_some() {
            self.evictions = self.evictions.saturating_add(1);
        }
        self.inserts = self.inserts.saturating_add(1);
        (stored, evicted)
    }

    /// Remove a single entry by SQL text (used if `prepare_dynamic` fails on the server).
    pub fn remove(&mut self, sql: &str) -> Option<String> {
        self.inner.as_mut()?.remove(sql)
    }

    /// Remove and return every cached statement id for server-side deallocation.
    pub fn clear(&mut self) -> Vec<String> {
        self.inner
            .as_mut()
            .map_or_else(Vec::new, PlanLruCache::drain_values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eviction_drops_oldest_entry() {
        let mut cache = PreparedStmtCache::new(2);
        let (id1, ev1) = cache.insert("SELECT 1");
        assert_eq!(id1, "vtb_d1");
        assert!(ev1.is_none());

        let (id2, ev2) = cache.insert("SELECT 2");
        assert_eq!(id2, "vtb_d2");
        assert!(ev2.is_none());

        let (id3, ev3) = cache.insert("SELECT 3");
        assert_eq!(id3, "vtb_d3");
        assert_eq!(ev3.as_deref(), Some("vtb_d1"));
        assert!(cache.lookup("SELECT 1").is_none());
    }

    #[test]
    fn lookup_promotes_entry_past_eviction() {
        let mut cache = PreparedStmtCache::new(2);
        let (id_a, _) = cache.insert("SELECT 'A'");
        let (id_b, _) = cache.insert("SELECT 'B'");
        assert_eq!(cache.lookup("SELECT 'A'"), Some(id_a.as_str()));

        let (_id_c, evicted) = cache.insert("SELECT 'C'");
        assert_eq!(evicted.as_deref(), Some(id_b.as_str()));
        assert_eq!(cache.lookup("SELECT 'A'"), Some(id_a.as_str()));
        assert!(cache.lookup("SELECT 'B'").is_none());
    }

    #[test]
    fn zero_capacity_never_caches() {
        let mut cache = PreparedStmtCache::new(0);
        let (id1, ev1) = cache.insert("SELECT ?");
        assert_eq!(id1, "vtb_d1");
        assert!(ev1.is_none());
        assert!(cache.lookup("SELECT ?").is_none());
        assert!(cache.is_empty());
    }

    #[test]
    fn ten_thousandth_id_stays_within_30_ascii_bytes() {
        let mut cache = PreparedStmtCache::new(0);
        let mut last = String::new();
        for i in 0..10_000 {
            let (id, _) = cache.insert(&format!("SELECT {i}"));
            last = id;
        }
        assert_eq!(last, "vtb_d10000");
        assert!(last.len() <= 30);
        assert!(last.is_ascii());
    }

    #[test]
    fn clear_returns_all_cached_ids() {
        let mut cache = PreparedStmtCache::new(4);
        let (id1, _) = cache.insert("SELECT 1");
        let (id2, _) = cache.insert("SELECT 2");
        let cleared = cache.clear();
        assert_eq!(cleared, vec![id1, id2]);
        assert!(cache.is_empty());
    }
}
