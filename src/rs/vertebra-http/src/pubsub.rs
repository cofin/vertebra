//! Lock-free Rust Pub/Sub broker (`PubSubBroker`) with `DashMap<String, broadcast::Sender<Bytes>>`,
//! wildcard pattern subscriptions, per-topic `Last-Event-ID` ring replay, `1024`-entry
//! `idempotencyKey` deduplication, `SseHub` integration, and shared-memory cross-worker
//! broadcast slot forwarding.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use vertebra_core::bridge::SHM_PUBSUB_CHANNEL;
use vertebra_core::broker::ShmLeaseTable;
use vertebra_core::ipc::decode_pubsub_message;

use crate::sse::{SseEvent, SseHub};

/// Maximum number of recent idempotency keys retained per topic.
pub const MAX_IDEMPOTENCY_KEYS: usize = 1024;

/// Default per-topic `tokio::sync::broadcast` channel capacity.
pub const DEFAULT_BROADCAST_CAPACITY: usize = 1024;

/// Default maximum number of raw/metadata topics retained in `PubSubBroker`.
pub const DEFAULT_MAX_TOPICS: usize = 100_000;

/// Default maximum number of wildcard pattern channels retained in `PubSubBroker`.
pub const DEFAULT_MAX_PATTERNS: usize = 4_096;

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
    /// Encode this envelope into a compact binary frame for SHM cross-worker ring slots.
    ///
    /// Layout:
    /// `[event_id: u64 LE][origin_worker_id: u32 LE][topic_len: u16 LE][idem_len: u16 LE][payload_len: u32 LE][topic][idem][payload]`
    pub fn encode_shm_frame(&self) -> Bytes {
        let topic_bytes = self.topic.as_bytes();
        let idem_bytes = self
            .idempotency_key
            .as_deref()
            .map(str::as_bytes)
            .unwrap_or(&[]);
        let total_len =
            8 + 4 + 2 + 2 + 4 + topic_bytes.len() + idem_bytes.len() + self.payload.len();
        let mut buf = BytesMut::with_capacity(total_len);
        buf.extend_from_slice(&self.event_id.to_le_bytes());
        buf.extend_from_slice(&self.origin_worker_id.to_le_bytes());
        buf.extend_from_slice(&(topic_bytes.len() as u16).to_le_bytes());
        buf.extend_from_slice(&(idem_bytes.len() as u16).to_le_bytes());
        buf.extend_from_slice(&(self.payload.len() as u32).to_le_bytes());
        buf.extend_from_slice(topic_bytes);
        buf.extend_from_slice(idem_bytes);
        buf.extend_from_slice(&self.payload);
        buf.freeze()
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

        let expected_len = 20 + topic_len + idem_len + payload_len;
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
    data: Mutex<Vec<u8>>,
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
                data: Mutex::new(Vec::with_capacity(slot_capacity)),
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
        let seq = self.write_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let idx = (seq as usize) & (self.slots.len() - 1);
        let slot = &self.slots[idx];
        {
            let mut guard = slot.data.lock().expect("shm slot lock");
            guard.clear();
            guard.extend_from_slice(frame);
        }
        slot.seq.store(seq, Ordering::Release);
        true
    }

    /// Read all frames newer than `*cursor`, advancing `*cursor` to the latest sequence.
    pub fn read_since(&self, cursor: &mut u64) -> Vec<Vec<u8>> {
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
                let guard = slot.data.lock().expect("shm slot lock");
                out.push(guard.clone());
            }
        }
        *cursor = head;
        out
    }
}

struct IdempotencyWindow {
    order: VecDeque<String>,
    set: HashSet<String>,
}

impl IdempotencyWindow {
    fn new() -> Self {
        Self {
            order: VecDeque::with_capacity(MAX_IDEMPOTENCY_KEYS),
            set: HashSet::with_capacity(MAX_IDEMPOTENCY_KEYS),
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
        let owned = key.to_owned();
        self.set.insert(owned.clone());
        self.order.push_back(owned);
        true
    }
}

/// Per-topic subscriber and history state.
pub struct TopicSubscribers {
    pub next_event_id: AtomicU64,
    pub envelope_tx: broadcast::Sender<PubSubEnvelope>,
    pub history: RwLock<VecDeque<(u64, PubSubEnvelope)>>,
    idempotency: Mutex<IdempotencyWindow>,
    pub max_history: usize,
    last_access: AtomicU64,
}

impl TopicSubscribers {
    fn new(max_history: usize, access_seq: u64) -> Self {
        let (envelope_tx, _) = broadcast::channel(DEFAULT_BROADCAST_CAPACITY);
        Self {
            next_event_id: AtomicU64::new(1),
            envelope_tx,
            history: RwLock::new(VecDeque::with_capacity(max_history.max(1))),
            idempotency: Mutex::new(IdempotencyWindow::new()),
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
    pattern_channels: DashMap<String, ChannelEntry>,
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
            pattern_channels: DashMap::new(),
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
            .filter(|entry| entry.value().tx.receiver_count() == 0)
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
            .filter(|entry| {
                entry.value().envelope_tx.receiver_count() == 0
                    && self
                        .raw_channels
                        .get(entry.key())
                        .is_none_or(|raw| raw.value().tx.receiver_count() == 0)
            })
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

    /// Remove wildcard pattern channels that currently have no active subscribers.
    pub fn prune_empty_patterns(&self) -> usize {
        let empty: Vec<String> = self
            .pattern_channels
            .iter()
            .filter(|entry| entry.value().tx.receiver_count() == 0)
            .map(|entry| entry.key().clone())
            .collect();
        let mut removed = 0;
        for key in empty {
            if self
                .pattern_channels
                .remove_if(&key, |_, entry| entry.tx.receiver_count() == 0)
                .is_some()
            {
                removed += 1;
            }
        }
        removed
    }

    /// Return the number of retained raw topic channels.
    pub fn raw_topic_count(&self) -> usize {
        self.raw_channels.len()
    }

    /// Return the number of retained wildcard pattern channels.
    pub fn pattern_count(&self) -> usize {
        self.pattern_channels.len()
    }

    /// Return the number of retained topic metadata entries.
    pub fn topic_meta_count(&self) -> usize {
        self.topic_meta.len()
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
        if let Some(entry) = self.pattern_channels.get(pattern) {
            entry.value().last_access.store(seq, Ordering::Relaxed);
            return Some(entry.value().tx.clone());
        }
        if self.pattern_channels.len() >= self.max_patterns
            && self.prune_empty_patterns() == 0
            && self.pattern_channels.len() >= self.max_patterns
        {
            return None;
        }
        Some(
            self.pattern_channels
                .entry(pattern.to_owned())
                .or_insert_with(|| ChannelEntry::new(seq))
                .value()
                .tx
                .clone(),
        )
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

    /// Subscribe to raw payload `Bytes` matching a wildcard pattern (e.g. `"orders.*"`).
    ///
    /// When the pattern table is full of active channels, returns a closed detached receiver
    /// without inserting a new map entry.
    pub fn subscribe_pattern(&self, pattern: &str) -> broadcast::Receiver<Bytes> {
        self.try_subscribe_pattern(pattern)
            .unwrap_or_else(|| broadcast::channel(1).1)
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
                let guard = meta.history.read().expect("topic history read lock");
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

    /// Subscribe to structured `PubSubEnvelope` events with `Last-Event-ID` catch-up replay.
    pub fn subscribe_with_replay(
        &self,
        topic: &str,
        last_event_id: Option<u64>,
    ) -> (Vec<PubSubEnvelope>, broadcast::Receiver<PubSubEnvelope>) {
        self.try_subscribe_with_replay(topic, last_event_id)
            .unwrap_or_else(|| (Vec::new(), broadcast::channel(1).1))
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
            let mut guard = meta.idempotency.lock().expect("idempotency mutex");
            if !guard.check_and_insert(key) {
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
            let mut history = meta.history.write().expect("topic history write lock");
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

        if public && !self.pattern_channels.is_empty() {
            let mut empty_patterns = Vec::new();
            for entry in self.pattern_channels.iter() {
                if entry.value().tx.receiver_count() == 0 {
                    empty_patterns.push(entry.key().clone());
                } else if topic_matches_pattern(entry.key(), topic) {
                    let _ = entry.value().tx.send(payload.clone());
                }
            }
            for pattern in empty_patterns {
                let _ = self
                    .pattern_channels
                    .remove_if(&pattern, |_, entry| entry.tx.receiver_count() == 0);
            }
        }

        if public && let Some(ref sse_hub) = self.sse_hub {
            let text = String::from_utf8_lossy(&payload).into_owned();
            let sse_event = SseEvent::new(text)
                .with_id(event_id.to_string())
                .with_event(topic.to_owned());
            sse_hub.publish(topic, sse_event);
        }

        if forward_to_shm && let Some(ref shm) = self.shm_ring {
            let frame = envelope.encode_shm_frame();
            shm.write_frame(&frame);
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
                        if let Some((topic, payload, key)) = decode_pubsub_message(&frame.payload) {
                            broker.pubsub_publish(topic, Bytes::copy_from_slice(payload), key);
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
