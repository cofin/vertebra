//! Lock-free Rust Pub/Sub broker (`PubSubBroker`) with `DashMap<String, broadcast::Sender<Bytes>>`,
//! wildcard pattern subscriptions, per-topic `Last-Event-ID` ring replay, `1024`-entry
//! `idempotencyKey` deduplication, `SseHub` integration, and shared-memory cross-worker
//! broadcast slot forwarding.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use vertebra_core::bridge::SHM_PUBSUB_CHANNEL;
use vertebra_core::broker::ShmLeaseTable;
use vertebra_core::ipc::decode_shm_pubsub_channel_frame;

use crate::sse::{SseEvent, SseHub};

/// Maximum number of recent idempotency keys retained per topic.
pub const MAX_IDEMPOTENCY_KEYS: usize = 1024;

/// Default per-topic `tokio::sync::broadcast` channel capacity.
pub const DEFAULT_BROADCAST_CAPACITY: usize = 256;

/// Default maximum number of raw/metadata topics retained in `PubSubBroker`.
pub const DEFAULT_MAX_TOPICS: usize = 16_384;

/// Default maximum number of wildcard pattern channels retained in `PubSubBroker`.
pub const DEFAULT_MAX_PATTERNS: usize = 4_096;

const EVICTION_TOTAL_SCAN_LIMIT: usize = 512;
const EVICTION_IDLE_SAMPLE: usize = 64;
const PATTERN_PREFIX_MASK_BITS: usize = 63;

#[inline]
fn pattern_bucket_prefix(pattern: &str) -> &str {
    match pattern.split_once('*') {
        Some((prefix, _)) => prefix,
        None => pattern,
    }
}

/// Envelope representing a published topic event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PubSubEnvelope {
    pub event_id: u64,
    pub origin_worker_id: u32,
    pub topic: String,
    pub payload: Bytes,
    pub idempotency_key: Option<String>,
}

impl PubSubEnvelope {
    /// Encode this envelope into a compact binary frame for SHM cross-worker ring slots,
    /// returning `None` if `topic`, `idempotency_key`, or `payload` exceeds wire length bounds.
    ///
    /// Layout:
    /// `[event_id: u64 LE][origin_worker_id: u32 LE][topic_len: u16 LE][idem_len: u16 LE][payload_len: u32 LE][topic][idem][payload]`
    pub fn try_encode_shm_frame(&self) -> Option<Bytes> {
        let topic_bytes = self.topic.as_bytes();
        let idem_bytes = self
            .idempotency_key
            .as_deref()
            .map(str::as_bytes)
            .unwrap_or(&[]);
        let topic_len = u16::try_from(topic_bytes.len()).ok()?;
        let idem_len = u16::try_from(idem_bytes.len()).ok()?;
        let payload_len = u32::try_from(self.payload.len()).ok()?;
        let total_len = 20usize
            .checked_add(topic_bytes.len())?
            .checked_add(idem_bytes.len())?
            .checked_add(self.payload.len())?;
        let mut buf = BytesMut::with_capacity(total_len);
        buf.extend_from_slice(&self.event_id.to_le_bytes());
        buf.extend_from_slice(&self.origin_worker_id.to_le_bytes());
        buf.extend_from_slice(&topic_len.to_le_bytes());
        buf.extend_from_slice(&idem_len.to_le_bytes());
        buf.extend_from_slice(&payload_len.to_le_bytes());
        buf.extend_from_slice(topic_bytes);
        buf.extend_from_slice(idem_bytes);
        buf.extend_from_slice(&self.payload);
        Some(buf.freeze())
    }

    /// Encode this envelope into a compact binary frame for SHM cross-worker ring slots.
    ///
    /// Panics if `topic` or `idempotency_key` exceeds `u16::MAX` bytes or `payload` exceeds
    /// `u32::MAX` bytes. Use [`Self::try_encode_shm_frame`] for untrusted inputs.
    pub fn encode_shm_frame(&self) -> Bytes {
        self.try_encode_shm_frame()
            .expect("PubSubEnvelope topic, idempotency_key, or payload exceeds SHM frame bounds")
    }

    /// Decode a `PubSubEnvelope` from a raw SHM slot byte slice.
    pub fn decode_shm_frame(raw: &[u8]) -> Option<Self> {
        if raw.len() < 20 {
            return None;
        }
        let event_id = u64::from_le_bytes(raw[0..8].try_into().ok()?);
        let origin_worker_id = u32::from_le_bytes(raw[8..12].try_into().ok()?);
        let topic_len = u16::from_le_bytes(raw[12..14].try_into().ok()?) as usize;
        let idem_len = u16::from_le_bytes(raw[14..16].try_into().ok()?) as usize;
        let payload_len = u32::from_le_bytes(raw[16..20].try_into().ok()?) as usize;

        let expected_len = 20usize
            .checked_add(topic_len)?
            .checked_add(idem_len)?
            .checked_add(payload_len)?;
        if raw.len() < expected_len {
            return None;
        }

        let topic_end = 20 + topic_len;
        let idem_end = topic_end + idem_len;
        let payload_end = idem_end + payload_len;

        let topic = std::str::from_utf8(&raw[20..topic_end]).ok()?.to_owned();
        let idempotency_key = if idem_len > 0 {
            Some(
                std::str::from_utf8(&raw[topic_end..idem_end])
                    .ok()?
                    .to_owned(),
            )
        } else {
            None
        };
        let payload = Bytes::copy_from_slice(&raw[idem_end..payload_end]);

        Some(Self {
            event_id,
            origin_worker_id,
            topic,
            payload,
            idempotency_key,
        })
    }
}

struct ShmSlot {
    seq: AtomicU64,
    data: Mutex<(u64, Bytes)>,
}

/// Shared-memory style multi-reader broadcast slot ring for cross-worker Pub/Sub fan-out.
pub struct ShmBroadcastRing {
    write_seq: AtomicU64,
    slot_capacity: usize,
    slots: Vec<ShmSlot>,
}

impl ShmBroadcastRing {
    /// Create a new broadcast ring with `num_slots` slots, each up to `slot_capacity` bytes.
    pub fn new(num_slots: usize, slot_capacity: usize) -> Self {
        let count = num_slots.max(2).next_power_of_two();
        let mut slots = Vec::with_capacity(count);
        for _ in 0..count {
            slots.push(ShmSlot {
                seq: AtomicU64::new(0),
                data: Mutex::new((0, Bytes::new())),
            });
        }
        Self {
            write_seq: AtomicU64::new(0),
            slot_capacity: slot_capacity.max(256),
            slots,
        }
    }

    /// Publish a binary frame into the next ring slot.
    pub fn write_frame(&self, frame: &[u8]) -> bool {
        if frame.len() > self.slot_capacity {
            return false;
        }
        self.write_frame_bytes(Bytes::copy_from_slice(frame))
    }

    /// Publish an owned `Bytes` frame into the next ring slot without copying.
    pub fn write_frame_bytes(&self, frame: Bytes) -> bool {
        if frame.len() > self.slot_capacity {
            return false;
        }
        let seq = self.write_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let idx = (seq as usize) & (self.slots.len() - 1);
        let slot = &self.slots[idx];
        let mut guard = slot.data.lock().unwrap_or_else(PoisonError::into_inner);
        if seq > guard.0 {
            guard.0 = seq;
            guard.1 = frame;
            slot.seq.store(seq, Ordering::Release);
        }
        true
    }

    /// Read all frames newer than `*cursor`, advancing `*cursor` to the latest sequence.
    pub fn read_since(&self, cursor: &mut u64) -> Vec<Bytes> {
        let head = self.write_seq.load(Ordering::Acquire);
        if head <= *cursor {
            return Vec::new();
        }
        let ring_len = self.slots.len() as u64;
        let start = (*cursor + 1).max(head.saturating_sub(ring_len - 1));
        let mut out = Vec::with_capacity((head - start + 1) as usize);

        for seq in start..=head {
            let idx = (seq as usize) & (self.slots.len() - 1);
            let slot = &self.slots[idx];
            if slot.seq.load(Ordering::Acquire) == seq {
                let guard = slot.data.lock().unwrap_or_else(PoisonError::into_inner);
                if guard.0 == seq {
                    out.push(guard.1.clone());
                }
            }
        }
        *cursor = head;
        out
    }
}

struct IdempotencyWindow {
    order: VecDeque<Arc<str>>,
    set: HashSet<Arc<str>>,
}

impl IdempotencyWindow {
    fn new() -> Self {
        Self {
            order: VecDeque::new(),
            set: HashSet::new(),
        }
    }

    fn check_and_insert(&mut self, key: &str) -> bool {
        if self.set.contains(key) {
            return false;
        }
        if self.order.len() >= MAX_IDEMPOTENCY_KEYS
            && let Some(evicted) = self.order.pop_front()
        {
            self.set.remove(&evicted);
        }
        let owned: Arc<str> = Arc::from(key);
        self.set.insert(Arc::clone(&owned));
        self.order.push_back(owned);
        true
    }
}

/// Per-topic subscriber and history state.
pub struct TopicSubscribers {
    pub next_event_id: AtomicU64,
    pub envelope_tx: broadcast::Sender<PubSubEnvelope>,
    pub history: RwLock<VecDeque<(u64, PubSubEnvelope)>>,
    idempotency: Mutex<Option<IdempotencyWindow>>,
    pub max_history: usize,
    last_access: AtomicU64,
}

impl TopicSubscribers {
    fn new(max_history: usize, access_seq: u64) -> Self {
        let (envelope_tx, _) = broadcast::channel(DEFAULT_BROADCAST_CAPACITY);
        Self {
            next_event_id: AtomicU64::new(1),
            envelope_tx,
            history: RwLock::new(VecDeque::new()),
            idempotency: Mutex::new(None),
            max_history: max_history.max(1),
            last_access: AtomicU64::new(access_seq),
        }
    }
}

struct ChannelEntry {
    tx: broadcast::Sender<Bytes>,
    last_access: AtomicU64,
}

impl ChannelEntry {
    fn new(access_seq: u64) -> Self {
        let (tx, _) = broadcast::channel(DEFAULT_BROADCAST_CAPACITY);
        Self {
            tx,
            last_access: AtomicU64::new(access_seq),
        }
    }
}

/// Prefix of topics that only ingress-owned subscribers reach.
///
/// The leading NUL keeps the namespace out of wildcard pattern channels and the SSE mirror.
pub const PRIVATE_TOPIC_PREFIX: &str = "\u{0}rt:";

/// Return `true` if `topic` is in the private namespace.
pub fn is_private_topic(topic: &str) -> bool {
    topic.starts_with(PRIVATE_TOPIC_PREFIX)
}

/// Return `true` if `topic` matches a wildcard `pattern` (`*` or prefix ending with `*`).
pub fn topic_matches_pattern(pattern: &str, topic: &str) -> bool {
    if pattern == "*" || pattern == topic {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return topic.starts_with(prefix);
    }
    false
}

/// Unified lock-free Rust Pub/Sub broker supporting `O(1)` `DashMap<String, broadcast::Sender<Bytes>>`
/// fan-out, wildcard pattern subscriptions, `Last-Event-ID` ring replay, `1024`-entry idempotency
/// deduplication, and SHM cross-worker forwarding.
pub struct PubSubBroker {
    worker_id: u32,
    max_history: usize,
    max_topics: usize,
    max_patterns: usize,
    access_seq: AtomicU64,
    raw_channels: DashMap<String, ChannelEntry>,
    pattern_buckets: DashMap<String, Vec<(String, ChannelEntry)>>,
    long_pattern_channels: DashMap<String, ChannelEntry>,
    pattern_len_mask: AtomicU64,
    pattern_mask_lock: Mutex<()>,
    pattern_count: AtomicUsize,
    topic_meta: DashMap<String, Arc<TopicSubscribers>>,
    sse_hub: Option<Arc<SseHub>>,
    shm_ring: Option<Arc<ShmBroadcastRing>>,
}

impl PubSubBroker {
    /// Create a new `PubSubBroker` for `worker_id` using default topic and pattern capacity bounds.
    pub fn new(
        worker_id: u32,
        max_history: usize,
        sse_hub: Option<Arc<SseHub>>,
        shm_ring: Option<Arc<ShmBroadcastRing>>,
    ) -> Self {
        Self::with_limits(
            worker_id,
            max_history,
            DEFAULT_MAX_TOPICS,
            DEFAULT_MAX_PATTERNS,
            sse_hub,
            shm_ring,
        )
    }

    /// Create a new `PubSubBroker` with explicit topic and wildcard pattern limits.
    pub fn with_limits(
        worker_id: u32,
        max_history: usize,
        max_topics: usize,
        max_patterns: usize,
        sse_hub: Option<Arc<SseHub>>,
        shm_ring: Option<Arc<ShmBroadcastRing>>,
    ) -> Self {
        Self {
            worker_id,
            max_history: max_history.max(1),
            max_topics: max_topics.max(1),
            max_patterns: max_patterns.max(1),
            access_seq: AtomicU64::new(1),
            raw_channels: DashMap::new(),
            pattern_buckets: DashMap::new(),
            long_pattern_channels: DashMap::new(),
            pattern_len_mask: AtomicU64::new(0),
            pattern_mask_lock: Mutex::new(()),
            pattern_count: AtomicUsize::new(0),
            topic_meta: DashMap::new(),
            sse_hub,
            shm_ring,
        }
    }

    #[inline]
    fn next_access(&self) -> u64 {
        self.access_seq.fetch_add(1, Ordering::Relaxed)
    }

    fn evict_one_idle_raw(&self) -> bool {
        let victim = self
            .raw_channels
            .iter()
            .take(EVICTION_TOTAL_SCAN_LIMIT)
            .filter(|entry| entry.value().tx.receiver_count() == 0)
            .take(EVICTION_IDLE_SAMPLE)
            .min_by_key(|entry| entry.value().last_access.load(Ordering::Relaxed))
            .map(|entry| entry.key().clone());
        let Some(key) = victim else {
            return false;
        };
        self.raw_channels
            .remove_if(&key, |_, entry| entry.tx.receiver_count() == 0)
            .is_some()
    }

    fn evict_one_idle_meta(&self) -> bool {
        let victim = self
            .topic_meta
            .iter()
            .take(EVICTION_TOTAL_SCAN_LIMIT)
            .filter(|entry| {
                entry.value().envelope_tx.receiver_count() == 0
                    && self
                        .raw_channels
                        .get(entry.key())
                        .is_none_or(|raw| raw.value().tx.receiver_count() == 0)
            })
            .take(EVICTION_IDLE_SAMPLE)
            .min_by_key(|entry| entry.value().last_access.load(Ordering::Relaxed))
            .map(|entry| entry.key().clone());
        let Some(key) = victim else {
            return false;
        };
        let removed = self
            .topic_meta
            .remove_if(&key, |_, meta| meta.envelope_tx.receiver_count() == 0)
            .is_some();
        if removed {
            let _ = self
                .raw_channels
                .remove_if(&key, |_, entry| entry.tx.receiver_count() == 0);
        }
        removed
    }

    fn recompute_pattern_len_mask_locked(&self) {
        let mut mask = 0u64;
        for bucket in self.pattern_buckets.iter() {
            if !bucket.value().is_empty() {
                let len = bucket.key().len();
                if len < PATTERN_PREFIX_MASK_BITS {
                    mask |= 1u64 << len;
                }
            }
        }
        if !self.long_pattern_channels.is_empty() {
            mask |= 1u64 << PATTERN_PREFIX_MASK_BITS;
        }
        self.pattern_len_mask.store(mask, Ordering::Release);
    }

    /// Remove wildcard pattern channels that currently have no active subscribers.
    pub fn prune_empty_patterns(&self) -> usize {
        let _mask_guard = self
            .pattern_mask_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut removed = 0usize;
        let mut empty_buckets = Vec::new();
        for mut bucket in self.pattern_buckets.iter_mut() {
            let before = bucket.value().len();
            bucket
                .value_mut()
                .retain(|(_, entry)| entry.tx.receiver_count() > 0);
            removed += before - bucket.value().len();
            if bucket.value().is_empty() {
                empty_buckets.push(bucket.key().clone());
            }
        }
        for key in empty_buckets {
            let _ = self
                .pattern_buckets
                .remove_if(&key, |_, entries| entries.is_empty());
        }
        let empty_long: Vec<String> = self
            .long_pattern_channels
            .iter()
            .filter(|entry| entry.value().tx.receiver_count() == 0)
            .map(|entry| entry.key().clone())
            .collect();
        for key in empty_long {
            if self
                .long_pattern_channels
                .remove_if(&key, |_, entry| entry.tx.receiver_count() == 0)
                .is_some()
            {
                removed += 1;
            }
        }
        if removed > 0 {
            self.pattern_count.fetch_sub(removed, Ordering::Relaxed);
            self.recompute_pattern_len_mask_locked();
        }
        removed
    }

    fn get_or_create_raw_tx(&self, topic: &str) -> Option<broadcast::Sender<Bytes>> {
        let seq = self.next_access();
        if let Some(entry) = self.raw_channels.get(topic) {
            entry.value().last_access.store(seq, Ordering::Relaxed);
            return Some(entry.value().tx.clone());
        }
        if self.raw_channels.len() >= self.max_topics && !self.evict_one_idle_raw() {
            return None;
        }
        Some(
            self.raw_channels
                .entry(topic.to_owned())
                .or_insert_with(|| ChannelEntry::new(seq))
                .value()
                .tx
                .clone(),
        )
    }

    fn get_or_create_pattern_tx(&self, pattern: &str) -> Option<broadcast::Sender<Bytes>> {
        let seq = self.next_access();
        let prefix = pattern_bucket_prefix(pattern);
        if prefix.len() < PATTERN_PREFIX_MASK_BITS {
            if let Some(bucket) = self.pattern_buckets.get(prefix)
                && let Some((_, entry)) = bucket.iter().find(|(p, _)| p == pattern)
            {
                entry.last_access.store(seq, Ordering::Relaxed);
                return Some(entry.tx.clone());
            }
            if self.pattern_count.load(Ordering::Relaxed) >= self.max_patterns
                && self.prune_empty_patterns() == 0
                && self.pattern_count.load(Ordering::Relaxed) >= self.max_patterns
            {
                return None;
            }
            let _mask_guard = self
                .pattern_mask_lock
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let mut bucket = self.pattern_buckets.entry(prefix.to_owned()).or_default();
            if let Some((_, entry)) = bucket.iter().find(|(p, _)| p == pattern) {
                entry.last_access.store(seq, Ordering::Relaxed);
                return Some(entry.tx.clone());
            }
            let entry = ChannelEntry::new(seq);
            let tx = entry.tx.clone();
            bucket.push((pattern.to_owned(), entry));
            self.pattern_len_mask
                .fetch_or(1u64 << prefix.len(), Ordering::Release);
            self.pattern_count.fetch_add(1, Ordering::Release);
            return Some(tx);
        }
        if let Some(entry) = self.long_pattern_channels.get(pattern) {
            entry.value().last_access.store(seq, Ordering::Relaxed);
            return Some(entry.value().tx.clone());
        }
        if self.pattern_count.load(Ordering::Relaxed) >= self.max_patterns
            && self.prune_empty_patterns() == 0
            && self.pattern_count.load(Ordering::Relaxed) >= self.max_patterns
        {
            return None;
        }
        let _mask_guard = self
            .pattern_mask_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match self.long_pattern_channels.entry(pattern.to_owned()) {
            dashmap::Entry::Occupied(existing) => {
                existing.get().last_access.store(seq, Ordering::Relaxed);
                Some(existing.get().tx.clone())
            }
            dashmap::Entry::Vacant(slot) => {
                let entry = ChannelEntry::new(seq);
                let tx = entry.tx.clone();
                let _guard = slot.insert(entry);
                self.pattern_len_mask
                    .fetch_or(1u64 << PATTERN_PREFIX_MASK_BITS, Ordering::Release);
                self.pattern_count.fetch_add(1, Ordering::Release);
                Some(tx)
            }
        }
    }

    fn get_or_create_meta(&self, topic: &str) -> Option<Arc<TopicSubscribers>> {
        let seq = self.next_access();
        if let Some(meta) = self.topic_meta.get(topic) {
            meta.value().last_access.store(seq, Ordering::Relaxed);
            return Some(Arc::clone(meta.value()));
        }
        if self.topic_meta.len() >= self.max_topics && !self.evict_one_idle_meta() {
            return None;
        }
        Some(Arc::clone(
            self.topic_meta
                .entry(topic.to_owned())
                .or_insert_with(|| Arc::new(TopicSubscribers::new(self.max_history, seq)))
                .value(),
        ))
    }

    /// Try subscribing to raw payload `Bytes` published on `topic`, returning `None` if at capacity.
    pub fn try_subscribe_raw(&self, topic: &str) -> Option<broadcast::Receiver<Bytes>> {
        self.get_or_create_raw_tx(topic).map(|tx| tx.subscribe())
    }

    /// Subscribe to raw payload `Bytes` published on `topic` (`O(1)` lookup).
    ///
    /// When the topic table is full of active channels and no idle topic can be evicted,
    /// returns a closed detached receiver without inserting a new map entry.
    pub fn subscribe_raw(&self, topic: &str) -> broadcast::Receiver<Bytes> {
        self.try_subscribe_raw(topic)
            .unwrap_or_else(|| broadcast::channel(1).1)
    }

    /// Try subscribing to raw payload `Bytes` matching a wildcard pattern, returning `None` if at capacity.
    pub fn try_subscribe_pattern(&self, pattern: &str) -> Option<broadcast::Receiver<Bytes>> {
        self.get_or_create_pattern_tx(pattern)
            .map(|tx| tx.subscribe())
    }

    /// Try subscribing to structured `PubSubEnvelope` events with `Last-Event-ID` catch-up replay,
    /// returning `None` if the topic table is full of active subscribers.
    pub fn try_subscribe_with_replay(
        &self,
        topic: &str,
        last_event_id: Option<u64>,
    ) -> Option<(Vec<PubSubEnvelope>, broadcast::Receiver<PubSubEnvelope>)> {
        let meta = self.get_or_create_meta(topic)?;
        let rx = meta.envelope_tx.subscribe();
        let replayed = match last_event_id {
            Some(since_id) => {
                let guard = meta.history.read().unwrap_or_else(PoisonError::into_inner);
                guard
                    .iter()
                    .filter(|(id, _)| *id > since_id)
                    .map(|(_, env)| env.clone())
                    .collect()
            }
            None => Vec::new(),
        };
        Some((replayed, rx))
    }

    /// Publish a raw payload directly to active subscribers of `topic` without allocating
    /// topic history, replay metadata, idempotency windows, or `PubSubEnvelope` values.
    ///
    /// Returns the number of local subscribers that received the frame (`0` when no channel
    /// or subscriber is active for `topic`).
    pub fn publish_raw_only(&self, topic: &str, payload: Bytes) -> usize {
        let Some(entry) = self.raw_channels.get(topic) else {
            return 0;
        };
        entry
            .value()
            .last_access
            .store(self.next_access(), Ordering::Relaxed);
        entry.value().tx.send(payload).unwrap_or(0)
    }

    /// Publish `payload` to `topic`, returning `Some(event_id)` on delivery or `None` if
    /// suppressed by the `1024`-entry `idempotency_key` deduplication window.
    ///
    /// A private topic ([`is_private_topic`]) reaches `subscribe_raw` and replay subscribers
    /// only. Pattern subscribers and the SSE hub never see it.
    pub fn pubsub_publish(
        &self,
        topic: &str,
        payload: Bytes,
        idempotency_key: Option<&str>,
    ) -> Option<u64> {
        self.publish_internal(topic, payload, idempotency_key, self.worker_id, true)
    }

    fn publish_internal(
        &self,
        topic: &str,
        payload: Bytes,
        idempotency_key: Option<&str>,
        origin_worker_id: u32,
        forward_to_shm: bool,
    ) -> Option<u64> {
        let meta = self.get_or_create_meta(topic)?;

        if let Some(key) = idempotency_key
            && !key.is_empty()
        {
            let mut guard = meta
                .idempotency
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let window = guard.get_or_insert_with(IdempotencyWindow::new);
            if !window.check_and_insert(key) {
                return None;
            }
        }

        let event_id = meta.next_event_id.fetch_add(1, Ordering::Relaxed);
        let envelope = PubSubEnvelope {
            event_id,
            origin_worker_id,
            topic: topic.to_owned(),
            payload: payload.clone(),
            idempotency_key: idempotency_key.map(str::to_owned),
        };

        {
            let mut history = meta.history.write().unwrap_or_else(PoisonError::into_inner);
            if history.len() >= meta.max_history {
                history.pop_front();
            }
            history.push_back((event_id, envelope.clone()));
        }

        if let Some(raw_tx) = self.get_or_create_raw_tx(topic) {
            let _ = raw_tx.send(payload.clone());
        }
        let _ = meta.envelope_tx.send(envelope.clone());

        let public = !is_private_topic(topic);

        if public && self.pattern_count.load(Ordering::Acquire) > 0 {
            let mut bits = self.pattern_len_mask.load(Ordering::Acquire);
            let check_long = (bits & (1u64 << PATTERN_PREFIX_MASK_BITS)) != 0;
            bits &= !(1u64 << PATTERN_PREFIX_MASK_BITS);
            let mut empty_buckets: Vec<String> = Vec::new();
            let mut removed = 0usize;
            while bits != 0 {
                let len = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let Some(prefix) = topic.get(..len) else {
                    continue;
                };
                let mut saw_empty = false;
                if let Some(bucket) = self.pattern_buckets.get(prefix) {
                    for (pattern, entry) in bucket.iter() {
                        if entry.tx.receiver_count() == 0 {
                            saw_empty = true;
                        } else if topic_matches_pattern(pattern, topic) {
                            let _ = entry.tx.send(payload.clone());
                        }
                    }
                }
                if saw_empty {
                    let is_empty = if let Some(mut bucket) = self.pattern_buckets.get_mut(prefix) {
                        let before = bucket.len();
                        bucket.retain(|(_, entry)| entry.tx.receiver_count() > 0);
                        removed += before - bucket.len();
                        bucket.is_empty()
                    } else {
                        false
                    };
                    if is_empty {
                        empty_buckets.push(prefix.to_owned());
                    }
                }
            }
            for key in empty_buckets {
                let _ = self
                    .pattern_buckets
                    .remove_if(&key, |_, entries| entries.is_empty());
            }
            if check_long {
                let mut empty_long = Vec::new();
                for entry in self.long_pattern_channels.iter() {
                    if entry.value().tx.receiver_count() == 0 {
                        empty_long.push(entry.key().clone());
                    } else if topic_matches_pattern(entry.key(), topic) {
                        let _ = entry.value().tx.send(payload.clone());
                    }
                }
                for pattern in empty_long {
                    if self
                        .long_pattern_channels
                        .remove_if(&pattern, |_, entry| entry.tx.receiver_count() == 0)
                        .is_some()
                    {
                        removed += 1;
                    }
                }
            }
            if removed > 0 {
                self.pattern_count.fetch_sub(removed, Ordering::Relaxed);
                let _mask_guard = self
                    .pattern_mask_lock
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                self.recompute_pattern_len_mask_locked();
            }
        }

        if public
            && let Some(ref sse_hub) = self.sse_hub
            && sse_hub.has_topic(topic)
        {
            let text = String::from_utf8_lossy(&payload).into_owned();
            let sse_event = SseEvent::new(text)
                .with_id(event_id.to_string())
                .with_event(topic.to_owned());
            sse_hub.publish(topic, sse_event);
        }

        if forward_to_shm
            && let Some(ref shm) = self.shm_ring
            && let Some(frame) = envelope.try_encode_shm_frame()
        {
            shm.write_frame_bytes(frame);
        }

        Some(event_id)
    }

    /// Drain any new cross-worker frames from the shared `ShmBroadcastRing` and fan them
    /// out to local WebSocket and SSE subscribers, skipping frames originating from `self.worker_id`.
    pub fn poll_shm_ring(&self, cursor: &mut u64) -> usize {
        let Some(ref shm) = self.shm_ring else {
            return 0;
        };
        let frames = shm.read_since(cursor);
        let mut delivered = 0;
        for raw in frames {
            if let Some(env) = PubSubEnvelope::decode_shm_frame(&raw)
                && env.origin_worker_id != self.worker_id
            {
                self.publish_internal(
                    &env.topic,
                    env.payload,
                    env.idempotency_key.as_deref(),
                    env.origin_worker_id,
                    false,
                );
                delivered += 1;
            }
        }
        delivered
    }

    /// Spawn an adaptive-polling background task draining `b"__vtb_pubsub__"` channel
    /// frames from `lease_table` and publishing them locally until `shutdown` fires.
    pub fn spawn_shm_channel_forwarder(
        self: &Arc<Self>,
        lease_table: Arc<ShmLeaseTable>,
        shutdown: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let broker = Arc::clone(self);
        tokio::spawn(async move {
            let mut backoff = std::time::Duration::from_millis(1);
            let max_backoff = std::time::Duration::from_millis(20);
            loop {
                let frames = lease_table.drain_channel(SHM_PUBSUB_CHANNEL);
                if frames.is_empty() {
                    backoff = (backoff * 2).min(max_backoff);
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => break,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                } else {
                    backoff = std::time::Duration::from_millis(1);
                    for frame in frames {
                        if let Some((topic, payload, key)) =
                            decode_shm_pubsub_channel_frame(&frame.payload)
                        {
                            broker.pubsub_publish(&topic, Bytes::from(payload), key.as_deref());
                        }
                    }
                    if shutdown.is_cancelled() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;

    #[test]
    fn shm_broadcast_ring_read_since_has_no_torn_reads_under_concurrent_wraparound() {
        const WRITERS: usize = 4;
        const WRITES_PER_WRITER: u64 = 3_000;
        const READERS: usize = 3;

        let ring = Arc::new(ShmBroadcastRing::new(8, 256));
        let start = Arc::new(Barrier::new(WRITERS + READERS));
        let done = Arc::new(AtomicBool::new(false));

        let mut writer_handles = Vec::with_capacity(WRITERS);
        for w in 0..WRITERS {
            let ring = Arc::clone(&ring);
            let start = Arc::clone(&start);
            writer_handles.push(std::thread::spawn(move || {
                start.wait();
                let mut frame = vec![0u8; 64];
                for i in 0..WRITES_PER_WRITER {
                    let tag = ((w as u64) << 32) | i;
                    let fill = (tag.wrapping_mul(31) & 0xff) as u8;
                    frame[0..8].copy_from_slice(&tag.to_le_bytes());
                    frame[8..56].fill(fill);
                    frame[56..64].copy_from_slice(&(!tag).to_le_bytes());
                    assert!(ring.write_frame(&frame));
                }
            }));
        }

        let mut reader_handles = Vec::with_capacity(READERS);
        for _ in 0..READERS {
            let ring = Arc::clone(&ring);
            let start = Arc::clone(&start);
            let done = Arc::clone(&done);
            reader_handles.push(std::thread::spawn(move || {
                start.wait();
                let mut cursor = 0u64;
                let mut observed = 0usize;
                let mut prev_cursor = 0u64;
                let mut seen_tags = HashSet::new();
                let mut last_per_writer = [None::<u64>; WRITERS];
                let mut verify_frame = |raw: &[u8]| {
                    assert_eq!(raw.len(), 64, "torn frame length");
                    let tag = u64::from_le_bytes(raw[0..8].try_into().unwrap());
                    let inv = u64::from_le_bytes(raw[56..64].try_into().unwrap());
                    assert_eq!(inv, !tag, "torn frame header/trailer mismatch");
                    let expected_fill = (tag.wrapping_mul(31) & 0xff) as u8;
                    assert!(
                        raw[8..56].iter().all(|&b| b == expected_fill),
                        "torn frame payload body"
                    );
                    assert!(seen_tags.insert(tag), "duplicate frame tag {tag:#x}");
                    let writer = (tag >> 32) as usize;
                    let writer_seq = tag & 0xffff_ffff;
                    if let Some(prev) = last_per_writer[writer] {
                        assert!(
                            writer_seq > prev,
                            "out-of-order frame for writer {writer}: {writer_seq} <= {prev}"
                        );
                    }
                    last_per_writer[writer] = Some(writer_seq);
                    observed += 1;
                };
                while !done.load(Ordering::Acquire) {
                    let frames = ring.read_since(&mut cursor);
                    assert!(cursor >= prev_cursor);
                    prev_cursor = cursor;
                    for raw in frames {
                        verify_frame(&raw);
                    }
                }
                for raw in ring.read_since(&mut cursor) {
                    verify_frame(&raw);
                }
                observed
            }));
        }

        for h in writer_handles {
            h.join().unwrap();
        }
        done.store(true, Ordering::Release);
        let total_observed: usize = reader_handles.into_iter().map(|h| h.join().unwrap()).sum();
        assert!(total_observed > 0);

        let total_writes = (WRITERS as u64) * WRITES_PER_WRITER;
        let ring_len = ring.slots.len() as u64;
        for (idx, slot) in ring.slots.iter().enumerate() {
            let guard = slot.data.lock().unwrap();
            let slot_seq = slot.seq.load(Ordering::Acquire);
            assert_eq!(
                slot_seq, guard.0,
                "slot {idx} seq diverged from payload seq"
            );
            assert!(
                guard.0 > total_writes - ring_len,
                "slot {idx} retained stale seq {} (total {total_writes})",
                guard.0
            );
        }
    }

    #[test]
    fn shm_broadcast_ring_rejects_stale_writer_and_mismatched_slot_seq() {
        let ring = ShmBroadcastRing::new(4, 256);

        // Simulate a newer writer (seq 5, slot 1) finishing before a delayed writer (seq 1).
        {
            let mut guard = ring.slots[1].data.lock().unwrap();
            *guard = (5, Bytes::from_static(b"newer"));
            ring.slots[1].seq.store(5, Ordering::Release);
        }
        assert!(ring.write_frame(b"stale"));
        {
            let guard = ring.slots[1].data.lock().unwrap();
            assert_eq!(guard.0, 5);
            assert_eq!(guard.1.as_ref(), b"newer");
            assert_eq!(ring.slots[1].seq.load(Ordering::Acquire), 5);
        }

        // Simulate a reader observing `slot.seq == 1` while `guard.0` has already wrapped to 5.
        ring.slots[1].seq.store(1, Ordering::Release);
        let mut cursor = 0u64;
        let frames = ring.read_since(&mut cursor);
        assert!(
            frames.is_empty(),
            "reader must skip mismatched slot payload"
        );
        assert_eq!(cursor, 1);
    }

    #[test]
    fn idempotency_window_deduplicates_and_evicts_oldest() {
        let mut window = IdempotencyWindow::new();
        for i in 0..MAX_IDEMPOTENCY_KEYS {
            let key = format!("k-{i}");
            assert!(window.check_and_insert(&key));
            assert!(!window.check_and_insert(&key));
        }
        assert!(window.check_and_insert("k-overflow"));
        assert!(!window.check_and_insert("k-1"));
        assert!(window.check_and_insert("k-0"));
        assert!(!window.check_and_insert("k-2"));
        assert!(window.check_and_insert("k-1"));
    }

    #[test]
    fn topic_subscribers_lazy_allocation_raw_only_publish_mask_clearing_and_frame_bounds() {
        let broker = PubSubBroker::new(1, 128, None, None);

        // `publish_raw_only` delivers directly to raw subscribers without creating topic_meta.
        assert_eq!(
            broker.publish_raw_only("\u{0}rt:room-1", Bytes::from_static(b"nobody")),
            0
        );
        assert!(!broker.topic_meta.contains_key("\u{0}rt:room-1"));

        let mut raw_rx = broker.subscribe_raw("\u{0}rt:room-1");
        assert_eq!(
            broker.publish_raw_only("\u{0}rt:room-1", Bytes::from_static(b"hello")),
            1
        );
        assert_eq!(raw_rx.try_recv().unwrap(), Bytes::from_static(b"hello"));
        assert!(
            !broker.topic_meta.contains_key("\u{0}rt:room-1"),
            "publish_raw_only must not allocate TopicSubscribers metadata"
        );

        // TopicSubscribers allocates history and idempotency window lazily on demand.
        let sub = TopicSubscribers::new(256, 1);
        assert_eq!(sub.history.read().unwrap().capacity(), 0);
        assert!(sub.idempotency.lock().unwrap().is_none());

        // Pruning dropped pattern subscribers clears pattern_len_mask bits.
        let pat_rx = broker.try_subscribe_pattern("orders.*").unwrap();
        assert_ne!(broker.pattern_len_mask.load(Ordering::Acquire), 0);
        drop(pat_rx);
        assert_eq!(broker.prune_empty_patterns(), 1);
        assert_eq!(broker.pattern_len_mask.load(Ordering::Acquire), 0);

        // Oversized SHM frame metadata returns None instead of silently truncating u16 lengths.
        let oversized = PubSubEnvelope {
            event_id: 1,
            origin_worker_id: 0,
            topic: "a".repeat(usize::from(u16::MAX) + 1),
            payload: Bytes::from_static(b"x"),
            idempotency_key: None,
        };
        assert!(oversized.try_encode_shm_frame().is_none());
    }
}
