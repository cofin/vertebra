//! RESP3 `CLIENT TRACKING` L1 LRU cache and `>invalidate` push invalidation.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use lru::LruCache;
use parking_lot::Mutex;

use crate::codec::RespValue;

/// Maximum buffered invalidation key names retained before dropping oldest entries.
pub const MAX_INVALIDATION_EVENTS: usize = 4096;

#[derive(Debug, Clone)]
struct CacheEntry {
    value: Bytes,
    expires_at: Option<Instant>,
}

/// Thread-safe bounded L1 client-side cache invalidated by RESP3 push frames.
#[derive(Debug)]
pub struct TrackingCache {
    lru: Mutex<LruCache<Bytes, CacheEntry>>,
    invalidated_keys: Mutex<VecDeque<String>>,
    ttl: Option<Duration>,
    hits: AtomicU64,
    misses: AtomicU64,
    invalidations: AtomicU64,
}

impl TrackingCache {
    /// Construct an L1 cache with bounded entry capacity and optional per-entry TTL.
    #[must_use]
    pub fn new(capacity: usize, ttl: Option<Duration>) -> Self {
        let cap = NonZeroUsize::new(capacity.max(1)).expect("capacity >= 1");
        Self {
            lru: Mutex::new(LruCache::new(cap)),
            invalidated_keys: Mutex::new(VecDeque::new()),
            ttl,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            invalidations: AtomicU64::new(0),
        }
    }

    fn push_invalidation(inv: &mut VecDeque<String>, key: String) {
        if inv.len() >= MAX_INVALIDATION_EVENTS {
            inv.pop_front();
        }
        inv.push_back(key);
    }

    /// Look up `key` in the L1 cache, evicting expired entries if TTL is active.
    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<Bytes> {
        let mut guard = self.lru.lock();
        let entry = guard.get(key)?;
        if let Some(exp) = entry.expires_at
            && Instant::now() >= exp
        {
            guard.pop(key);
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let val = entry.value.clone();
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(val)
    }

    /// Record a cache hit candidate after a server read using the default cache TTL.
    pub fn insert(&self, key: Bytes, value: Bytes) {
        self.insert_with_ttl(key, value, None);
    }

    /// Record a cache entry with an optional per-entry TTL override.
    pub fn insert_with_ttl(&self, key: Bytes, value: Bytes, ttl_override: Option<Duration>) {
        let effective_ttl = match (ttl_override, self.ttl) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        let expires_at = effective_ttl.map(|d| Instant::now() + d);
        let mut guard = self.lru.lock();
        guard.put(key, CacheEntry { value, expires_at });
    }

    /// Evict a key from the local cache without recording an invalidation event.
    pub fn evict_local(&self, key: &[u8]) {
        let mut guard = self.lru.lock();
        guard.pop(key);
    }

    /// Evict `Some(key)` or flush the entire cache when `key` is `None`.
    pub fn invalidate_key(&self, key: Option<&[u8]>) -> usize {
        let mut guard = self.lru.lock();
        let evicted = match key {
            Some(k) => {
                let s = String::from_utf8_lossy(k).into_owned();
                let mut inv = self.invalidated_keys.lock();
                Self::push_invalidation(&mut inv, s);
                if guard.pop(k).is_some() { 1 } else { 0 }
            }
            None => {
                let count = guard.len();
                let mut inv = self.invalidated_keys.lock();
                for (k, _) in guard.iter() {
                    Self::push_invalidation(&mut inv, String::from_utf8_lossy(k).into_owned());
                }
                guard.clear();
                count
            }
        };
        self.invalidations.fetch_add(1, Ordering::Relaxed);
        evicted
    }

    /// Invalidate a collection of keys or all keys if `None`.
    pub fn invalidate_keys(&self, keys: Option<&[Vec<u8>]>) -> usize {
        match keys {
            Some(ks) => {
                let mut count = 0;
                for k in ks {
                    count += self.invalidate_key(Some(k));
                }
                count
            }
            None => self.invalidate_key(None),
        }
    }

    /// Return all key names currently resident in the cache in LRU order (oldest to newest).
    #[must_use]
    pub fn cached_keys(&self) -> Vec<String> {
        let guard = self.lru.lock();
        guard
            .iter()
            .rev()
            .map(|(k, _)| String::from_utf8_lossy(k).into_owned())
            .collect()
    }

    /// Drain all queued invalidation events since the last call.
    pub fn drain_invalidations(&self) -> Vec<String> {
        let mut guard = self.invalidated_keys.lock();
        guard.drain(..).collect()
    }

    /// Return the current number of cached keys.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lru.lock().len()
    }

    /// Return true when the cache has zero entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lru.lock().is_empty()
    }

    /// Total L1 cache hits observed.
    #[must_use]
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// Total L1 cache misses observed.
    #[must_use]
    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    /// Total invalidation calls processed.
    #[must_use]
    pub fn invalidations(&self) -> u64 {
        self.invalidations.load(Ordering::Relaxed)
    }

    /// Inspect a RESP3 `Push` frame and process `>invalidate` notifications.
    ///
    /// Returns `true` when `frame` is a RESP3 `invalidate` push message.
    pub fn handle_push_frame(&self, frame: &RespValue) -> bool {
        let RespValue::Push(items) = frame.unattributed() else {
            return false;
        };
        let Some(first) = items.first() else {
            return false;
        };
        let Some(kind) = first.as_bytes() else {
            return false;
        };
        if !kind.eq_ignore_ascii_case(b"invalidate") {
            return false;
        }
        self.apply_push_invalidation(items.get(1).map(RespValue::unattributed));
        true
    }

    /// Inspect a RESP2 Pub/Sub `message` frame on `__redis__:invalidate` and evict cached keys.
    ///
    /// Returns `true` when `frame` is a RESP2 invalidation message on `__redis__:invalidate`.
    pub fn handle_resp2_invalidation_frame(&self, frame: &RespValue) -> bool {
        let RespValue::Array(items) = frame.unattributed() else {
            return false;
        };
        if items.len() < 3 {
            return false;
        }
        let Some(kind) = items[0].as_bytes() else {
            return false;
        };
        if !kind.eq_ignore_ascii_case(b"message") {
            return false;
        }
        let Some(channel) = items[1].as_bytes() else {
            return false;
        };
        if channel != b"__redis__:invalidate" {
            return false;
        }
        let payload = items[2].unattributed();
        match payload {
            RespValue::Null => {
                self.invalidate_key(None);
            }
            RespValue::Array(keys) => {
                for key_val in keys {
                    if let Some(k) = key_val.as_bytes() {
                        self.invalidate_key(Some(k));
                    }
                }
            }
            other => {
                if let Some(k) = other.as_bytes() {
                    self.invalidate_key(Some(k));
                } else {
                    self.invalidate_key(None);
                }
            }
        }
        true
    }

    fn apply_push_invalidation(&self, payload: Option<&RespValue>) {
        match payload {
            Some(RespValue::Null) => {
                self.invalidate_key(None);
            }
            Some(RespValue::Array(keys)) => {
                for key_val in keys {
                    if let Some(k) = key_val.as_bytes() {
                        self.invalidate_key(Some(k));
                    }
                }
            }
            _ => {
                self.invalidate_key(None);
            }
        }
    }
}

fn append_tracking_options(cmd: &mut Vec<Vec<u8>>, prefixes: &[String], bcast: bool) {
    let mut has_prefix = false;
    for prefix in prefixes {
        if !prefix.is_empty() {
            has_prefix = true;
            cmd.push(b"PREFIX".to_vec());
            cmd.push(prefix.as_bytes().to_vec());
        }
    }
    if bcast || has_prefix {
        cmd.push(b"BCAST".to_vec());
    }
}

/// Build `CLIENT TRACKING ON [PREFIX <p> ...] [BCAST]`.
#[must_use]
pub fn build_client_tracking_cmd(prefixes: &[String], bcast: bool) -> Vec<Vec<u8>> {
    let mut cmd = vec![b"CLIENT".to_vec(), b"TRACKING".to_vec(), b"ON".to_vec()];
    append_tracking_options(&mut cmd, prefixes, bcast);
    cmd
}

/// Build `CLIENT TRACKING ON REDIRECT <id> [PREFIX <p> ...] [BCAST]`.
#[must_use]
pub fn build_client_tracking_redirect_cmd(
    client_id: u64,
    prefixes: &[String],
    bcast: bool,
) -> Vec<Vec<u8>> {
    let mut cmd = vec![
        b"CLIENT".to_vec(),
        b"TRACKING".to_vec(),
        b"ON".to_vec(),
        b"REDIRECT".to_vec(),
        client_id.to_string().into_bytes(),
    ];
    append_tracking_options(&mut cmd, prefixes, bcast);
    cmd
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_client_tracking_redirect_cmd_formats_options() {
        let basic = build_client_tracking_redirect_cmd(42, &[], false);
        assert_eq!(
            basic,
            vec![
                b"CLIENT".to_vec(),
                b"TRACKING".to_vec(),
                b"ON".to_vec(),
                b"REDIRECT".to_vec(),
                b"42".to_vec(),
            ]
        );

        let with_prefix =
            build_client_tracking_redirect_cmd(99, &["app:".to_string(), "".to_string()], false);
        assert_eq!(
            with_prefix,
            vec![
                b"CLIENT".to_vec(),
                b"TRACKING".to_vec(),
                b"ON".to_vec(),
                b"REDIRECT".to_vec(),
                b"99".to_vec(),
                b"PREFIX".to_vec(),
                b"app:".to_vec(),
                b"BCAST".to_vec(),
            ]
        );

        let bcast_only = build_client_tracking_redirect_cmd(7, &[], true);
        assert_eq!(
            bcast_only,
            vec![
                b"CLIENT".to_vec(),
                b"TRACKING".to_vec(),
                b"ON".to_vec(),
                b"REDIRECT".to_vec(),
                b"7".to_vec(),
                b"BCAST".to_vec(),
            ]
        );
    }

    #[test]
    fn handle_resp2_invalidation_frame_evicts_keys_and_ignores_subscribe_ack() {
        let cache = TrackingCache::new(16, None);
        cache.insert(Bytes::from_static(b"app:1"), Bytes::from_static(b"v1"));
        cache.insert(Bytes::from_static(b"app:2"), Bytes::from_static(b"v2"));

        let sub_ack = RespValue::Array(vec![
            RespValue::BulkString(Bytes::from_static(b"subscribe")),
            RespValue::BulkString(Bytes::from_static(b"__redis__:invalidate")),
            RespValue::Integer(1),
        ]);
        assert!(!cache.handle_resp2_invalidation_frame(&sub_ack));
        assert_eq!(cache.len(), 2);

        let inv_one = RespValue::Array(vec![
            RespValue::BulkString(Bytes::from_static(b"message")),
            RespValue::BulkString(Bytes::from_static(b"__redis__:invalidate")),
            RespValue::Array(vec![RespValue::BulkString(Bytes::from_static(b"app:1"))]),
        ]);
        assert!(cache.handle_resp2_invalidation_frame(&inv_one));
        assert!(cache.get(b"app:1").is_none());
        assert_eq!(cache.get(b"app:2"), Some(Bytes::from_static(b"v2")));

        let inv_all = RespValue::Array(vec![
            RespValue::BulkString(Bytes::from_static(b"message")),
            RespValue::BulkString(Bytes::from_static(b"__redis__:invalidate")),
            RespValue::Null,
        ]);
        assert!(cache.handle_resp2_invalidation_frame(&inv_all));
        assert!(cache.get(b"app:2").is_none());
    }
}
