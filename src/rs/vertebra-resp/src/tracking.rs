//! RESP3 `CLIENT TRACKING` L1 LRU cache and `>invalidate` push invalidation.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use lru::LruCache;
use parking_lot::Mutex;

use crate::codec::RespValue;

/// Maximum buffered invalidation key names retained before dropping oldest entries.
pub const MAX_INVALIDATION_EVENTS: usize = 4096;

const REVISION_SHARDS: usize = 64;

#[repr(align(64))]
#[derive(Debug)]
struct PaddedAtomicU64(AtomicU64);

/// Snapshot of the global flush epoch and a key's shard revision taken before a wire call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CacheRevision {
    global: u64,
    shard: u64,
}

fn revision_shard_index(key: &[u8]) -> usize {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &byte in key {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (hash as usize) & (REVISION_SHARDS - 1)
}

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
    global_revision: PaddedAtomicU64,
    shard_revisions: [PaddedAtomicU64; REVISION_SHARDS],
    connections: AtomicUsize,
    hits: AtomicU64,
    misses: AtomicU64,
    invalidations: AtomicU64,
}

/// The watcher owns this guard across pool checkout, idle reads and cancellation.
pub(crate) struct TrackingSession(Arc<TrackingCache>);

impl Drop for TrackingSession {
    fn drop(&mut self) {
        self.0.connections.fetch_sub(1, Ordering::Release);
        self.0.invalidate_key(None);
    }
}

impl TrackingCache {
    pub(crate) fn session(self: &Arc<Self>) -> TrackingSession {
        self.connections.fetch_add(1, Ordering::Release);
        TrackingSession(Arc::clone(self))
    }

    pub(crate) fn active(&self) -> bool {
        self.connections.load(Ordering::Acquire) != 0
    }

    pub(crate) fn revision_for(&self, key: &[u8]) -> CacheRevision {
        let idx = revision_shard_index(key);
        CacheRevision {
            global: self.global_revision.0.load(Ordering::Acquire),
            shard: self.shard_revisions[idx].0.load(Ordering::Acquire),
        }
    }

    pub(crate) fn insert_if_current(
        &self,
        revision: CacheRevision,
        key: Bytes,
        value: Bytes,
        ttl: Option<Duration>,
    ) {
        self.insert_entry(key, value, ttl, Some(revision), false);
    }

    pub(crate) fn write_through(
        &self,
        revision: CacheRevision,
        key: Bytes,
        value: Bytes,
        ttl: Option<Duration>,
    ) {
        self.insert_entry(key, value, ttl, Some(revision), true);
    }

    /// Construct an L1 cache with bounded entry capacity and optional per-entry TTL.
    #[must_use]
    pub fn new(capacity: usize, ttl: Option<Duration>) -> Self {
        let cap = NonZeroUsize::new(capacity).unwrap_or(NonZeroUsize::MIN);
        Self {
            lru: Mutex::new(LruCache::new(cap)),
            invalidated_keys: Mutex::new(VecDeque::new()),
            ttl,
            global_revision: PaddedAtomicU64(AtomicU64::new(0)),
            shard_revisions: std::array::from_fn(|_| PaddedAtomicU64(AtomicU64::new(0))),
            connections: AtomicUsize::new(0),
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
        let Some(entry) = guard.get(key) else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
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
        self.insert_entry(key, value, ttl_override, None, false);
    }

    fn insert_entry(
        &self,
        key: Bytes,
        value: Bytes,
        ttl_override: Option<Duration>,
        revision: Option<CacheRevision>,
        write: bool,
    ) {
        let effective_ttl = match (ttl_override, self.ttl) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        let expires_at = effective_ttl.map(|d| Instant::now() + d);
        let idx = revision_shard_index(&key);
        let mut guard = self.lru.lock();
        // A push or local write may have invalidated this key while GET was waiting.
        let current_global = self.global_revision.0.load(Ordering::Acquire);
        let current_shard = if write {
            self.shard_revisions[idx].0.fetch_add(1, Ordering::AcqRel)
        } else {
            self.shard_revisions[idx].0.load(Ordering::Acquire)
        };
        let current = CacheRevision {
            global: current_global,
            shard: current_shard,
        };
        if revision.is_some_and(|expected| !self.active() || expected != current) {
            if write {
                guard.pop(&key);
            }
            return;
        }
        guard.put(key, CacheEntry { value, expires_at });
    }

    /// Evict a key from the local cache without recording an invalidation event.
    pub fn evict_local(&self, key: &[u8]) {
        let idx = revision_shard_index(key);
        let mut guard = self.lru.lock();
        self.shard_revisions[idx].0.fetch_add(1, Ordering::Release);
        guard.pop(key);
    }

    /// Evict all keys from the local cache without recording invalidation events.
    pub fn evict_local_all(&self) {
        let mut guard = self.lru.lock();
        self.global_revision.0.fetch_add(1, Ordering::Release);
        guard.clear();
    }

    /// Evict `Some(key)` or flush the entire cache when `key` is `None`.
    pub fn invalidate_key(&self, key: Option<&[u8]>) -> usize {
        let shard_idx = key.map(revision_shard_index);
        let mut guard = self.lru.lock();
        let evicted = match (key, shard_idx) {
            (Some(k), Some(idx)) => {
                self.shard_revisions[idx].0.fetch_add(1, Ordering::Release);
                let s = String::from_utf8_lossy(k).into_owned();
                let mut inv = self.invalidated_keys.lock();
                Self::push_invalidation(&mut inv, s);
                if guard.pop(k).is_some() { 1 } else { 0 }
            }
            _ => {
                self.global_revision.0.fetch_add(1, Ordering::Release);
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
        self.handle_push_frame_with_mode(frame, true)
    }

    /// Apply a RESP3 `>invalidate` push frame to L1 entries without queueing invalidation events.
    pub(crate) fn handle_push_frame_silent(&self, frame: &RespValue) -> bool {
        self.handle_push_frame_with_mode(frame, false)
    }

    fn handle_push_frame_with_mode(&self, frame: &RespValue, record: bool) -> bool {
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
        self.apply_push_invalidation(items.get(1).map(RespValue::unattributed), record);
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

    fn apply_push_invalidation(&self, payload: Option<&RespValue>, record: bool) {
        match payload {
            Some(RespValue::Array(keys)) => {
                for key_val in keys {
                    if let Some(k) = key_val.as_bytes() {
                        if record {
                            self.invalidate_key(Some(k));
                        } else {
                            self.evict_local(k);
                        }
                    }
                }
            }
            _ => {
                if record {
                    self.invalidate_key(None);
                } else {
                    self.evict_local_all();
                }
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
    cmd.push(b"NOLOOP".to_vec());
}

/// Build `CLIENT TRACKING ON [PREFIX <p> ...] [BCAST] NOLOOP`.
#[must_use]
pub fn build_client_tracking_cmd(prefixes: &[String], bcast: bool) -> Vec<Vec<u8>> {
    let mut cmd = vec![b"CLIENT".to_vec(), b"TRACKING".to_vec(), b"ON".to_vec()];
    append_tracking_options(&mut cmd, prefixes, bcast);
    cmd
}

/// Build `CLIENT TRACKING ON REDIRECT <id> [PREFIX <p> ...] [BCAST] NOLOOP`.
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
    fn write_through_fences_pending_reads_and_evicts_ambiguous_concurrent_writes() {
        let cache = Arc::new(TrackingCache::new(4, None));
        let _session = cache.session();
        let key = Bytes::from_static(b"k");
        let before = cache.revision_for(&key);
        cache.write_through(before, key.clone(), Bytes::from_static(b"new"), None);
        cache.insert_if_current(before, key.clone(), Bytes::from_static(b"old"), None);
        assert_eq!(cache.get(&key), Some(Bytes::from_static(b"new")));
        cache.write_through(before, key, Bytes::from_static(b"other"), None);
        assert!(cache.is_empty());
    }

    #[test]
    fn delayed_replies_cannot_repopulate_after_invalidation_or_disconnect() {
        let cache = Arc::new(TrackingCache::new(4, None));
        let insert = |revision| {
            cache.insert_if_current(
                revision,
                Bytes::from_static(b"k"),
                Bytes::from_static(b"v"),
                None,
            )
        };
        insert(cache.revision_for(b"k"));
        assert!(cache.is_empty());
        let session = cache.session();
        let before = cache.revision_for(b"k");
        cache.invalidate_key(Some(b"k"));
        insert(before);
        assert!(cache.is_empty());
        let before = cache.revision_for(b"k");
        cache.evict_local(b"k");
        insert(before);
        assert!(cache.is_empty());
        insert(cache.revision_for(b"k"));
        assert_eq!(cache.len(), 1);
        let before = cache.revision_for(b"k");
        drop(session);
        let _next = cache.session();
        insert(before);
        assert!(cache.is_empty());
        assert_eq!(cache.get(b"k"), None);
        assert_eq!(cache.misses(), 1);
    }

    #[test]
    fn evict_local_all_clears_without_queueing_and_fences_inflight_fills() {
        let cache = Arc::new(TrackingCache::new(8, None));
        let _session = cache.session();
        cache.invalidate_key(Some(b"sibling"));
        let prior_invalidations = cache.invalidations();
        cache.insert(Bytes::from_static(b"a"), Bytes::from_static(b"1"));
        cache.insert(Bytes::from_static(b"b"), Bytes::from_static(b"2"));
        let rev_a = cache.revision_for(b"a");
        let rev_b = cache.revision_for(b"b");

        cache.evict_local_all();
        assert!(cache.is_empty());
        assert_eq!(cache.invalidations(), prior_invalidations);
        assert_eq!(cache.drain_invalidations(), vec!["sibling"]);

        cache.insert_if_current(
            rev_a,
            Bytes::from_static(b"a"),
            Bytes::from_static(b"stale"),
            None,
        );
        cache.write_through(
            rev_b,
            Bytes::from_static(b"b"),
            Bytes::from_static(b"stale"),
            None,
        );
        assert!(cache.is_empty());
    }

    #[test]
    fn sharded_revisions_isolate_unrelated_keys_and_global_flush_fences_all() {
        let cache = Arc::new(TrackingCache::new(8, None));
        let _session = cache.session();
        let k1 = Bytes::from_static(b"key:0");
        let k1_shard = revision_shard_index(&k1);
        let k2 = (1..256)
            .map(|i| Bytes::from(format!("key:{i}")))
            .find(|candidate| revision_shard_index(candidate) != k1_shard)
            .expect("distinct revision shard exists");

        let rev1 = cache.revision_for(&k1);
        let rev2 = cache.revision_for(&k2);
        cache.invalidate_key(Some(&k1));
        cache.insert_if_current(rev1, k1.clone(), Bytes::from_static(b"stale"), None);
        cache.insert_if_current(rev2, k2.clone(), Bytes::from_static(b"fresh"), None);
        assert_eq!(cache.get(&k1), None);
        assert_eq!(cache.get(&k2), Some(Bytes::from_static(b"fresh")));

        let rev1 = cache.revision_for(&k1);
        let rev2 = cache.revision_for(&k2);
        cache.invalidate_key(None);
        cache.insert_if_current(rev1, k1, Bytes::from_static(b"s1"), None);
        cache.insert_if_current(rev2, k2, Bytes::from_static(b"s2"), None);
        assert!(cache.is_empty());
    }

    #[test]
    fn handle_push_frame_silent_evicts_without_queueing() {
        let cache = TrackingCache::new(8, None);
        cache.invalidate_key(Some(b"sibling"));
        cache.insert(Bytes::from_static(b"wire"), Bytes::from_static(b"1"));
        cache.insert(Bytes::from_static(b"keep"), Bytes::from_static(b"2"));

        let push_one = RespValue::Push(vec![
            RespValue::BulkString(Bytes::from_static(b"invalidate")),
            RespValue::Array(vec![RespValue::BulkString(Bytes::from_static(b"wire"))]),
        ]);
        assert!(cache.handle_push_frame_silent(&push_one));
        assert_eq!(cache.cached_keys(), vec!["keep"]);

        let push_all = RespValue::Push(vec![
            RespValue::BulkString(Bytes::from_static(b"invalidate")),
            RespValue::Null,
        ]);
        assert!(cache.handle_push_frame_silent(&push_all));
        assert!(cache.is_empty());
        assert_eq!(cache.drain_invalidations(), vec!["sibling"]);
    }

    #[test]
    fn build_client_tracking_cmds_format_options() {
        let resp3 = build_client_tracking_cmd(&["user:".to_string(), "order:".to_string()], true);
        assert_eq!(
            resp3,
            vec![
                b"CLIENT".to_vec(),
                b"TRACKING".to_vec(),
                b"ON".to_vec(),
                b"PREFIX".to_vec(),
                b"user:".to_vec(),
                b"PREFIX".to_vec(),
                b"order:".to_vec(),
                b"BCAST".to_vec(),
                b"NOLOOP".to_vec(),
            ]
        );

        let basic = build_client_tracking_redirect_cmd(42, &[], false);
        assert_eq!(
            basic,
            vec![
                b"CLIENT".to_vec(),
                b"TRACKING".to_vec(),
                b"ON".to_vec(),
                b"REDIRECT".to_vec(),
                b"42".to_vec(),
                b"NOLOOP".to_vec(),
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
                b"NOLOOP".to_vec(),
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
                b"NOLOOP".to_vec(),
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
