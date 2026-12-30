//! RFC 8895 / WHATWG `EventSource` Server-Sent Events framing, `Last-Event-ID`
//! bounded topic replay buffer, and `DashMap`-backed `SseHub` with non-blocking
//! Tokio heartbeat tasks.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use http::header::{self, HeaderValue};
use http::{Response, StatusCode};
use hyper::body::Frame;
use tokio::sync::{broadcast, mpsc, watch};

use vertebra_core::sse_control::{AttachRequest, ReplayMode, TopicOp, TopicOpKind};

use crate::body::FrameReceiver;

/// Keepalive comment frame emitted on idle intervals.
const SSE_KEEPALIVE_PING: &[u8] = b": ping\r\n\r\n";

/// Default per-topic broadcast channel capacity.
const DEFAULT_TOPIC_CHANNEL_CAPACITY: usize = 256;
const EVICTION_TOTAL_SCAN_LIMIT: usize = 512;
const EVICTION_IDLE_SAMPLE: usize = 64;

pub type SseStreamingResponse = Response<FrameReceiver>;

/// A single Server-Sent Events message frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    pub id: Option<String>,
    pub event: Option<String>,
    pub data: String,
    pub retry_ms: Option<u64>,
    pub comment: Option<String>,
}

impl SseEvent {
    /// Construct a new `SseEvent` with the given `data` payload.
    pub fn new(data: impl Into<String>) -> Self {
        Self {
            id: None,
            event: None,
            data: data.into(),
            retry_ms: None,
            comment: None,
        }
    }

    /// Set the `id:` field.
    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Set the `event:` field.
    pub fn with_event(mut self, event: impl Into<String>) -> Self {
        self.event = Some(event.into());
        self
    }

    /// Set the `retry:` reconnection interval in milliseconds.
    #[cfg(test)]
    pub(crate) fn with_retry_ms(mut self, retry_ms: u64) -> Self {
        self.retry_ms = Some(retry_ms);
        self
    }

    /// Set an optional `: comment` preamble.
    #[cfg(test)]
    pub(crate) fn with_comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = Some(comment.into());
        self
    }

    /// Encode this event into `dst` according to RFC 8895 / WHATWG EventSource.
    pub fn encode_into(&self, dst: &mut BytesMut) {
        self.encode_into_with_id(dst, None);
    }

    /// Encode this event into `dst`, substituting `override_id` when provided.
    fn encode_into_with_id(&self, dst: &mut BytesMut, override_id: Option<&str>) {
        if let Some(ref comment) = self.comment {
            for_each_whatwg_line(comment, |line| push_sse_line(dst, b": ", line));
        }
        if let Some(id) = override_id.or(self.id.as_deref()) {
            let clean_id = sanitize_header_field(id);
            if !clean_id.is_empty() {
                push_sse_line(dst, b"id: ", &clean_id);
            }
        }
        if let Some(ref event) = self.event {
            let clean_event = sanitize_header_field(event);
            if !clean_event.is_empty() {
                push_sse_line(dst, b"event: ", &clean_event);
            }
        }
        if let Some(retry_ms) = self.retry_ms {
            let retry_buf = itoa_buf(retry_ms);
            push_sse_line(dst, b"retry: ", retry_buf.as_str());
        }
        for_each_whatwg_line(&self.data, |line| push_sse_line(dst, b"data: ", line));
        dst.extend_from_slice(b"\r\n");
    }

    /// Encode this event into an immutable `Bytes` frame, substituting `override_id` when provided.
    fn encode_with_id(&self, override_id: Option<&str>) -> Bytes {
        let mut buf = BytesMut::with_capacity(self.data.len() + 64);
        self.encode_into_with_id(&mut buf, override_id);
        buf.freeze()
    }

    /// Encode this event into an immutable `Bytes` frame.
    pub fn encode(&self) -> Bytes {
        self.encode_with_id(None)
    }
}

#[inline]
fn push_sse_line(dst: &mut BytesMut, prefix: &[u8], value: &str) {
    dst.extend_from_slice(prefix);
    dst.extend_from_slice(value.as_bytes());
    dst.extend_from_slice(b"\r\n");
}

/// Strip `\r`, `\n`, and `\0` from single-line SSE header fields (`id`, `event`)
/// to prevent CRLF frame injection.
fn sanitize_header_field(raw: &str) -> Cow<'_, str> {
    if !raw.contains(['\r', '\n', '\0']) {
        return Cow::Borrowed(raw);
    }
    Cow::Owned(
        raw.chars()
            .filter(|&ch| ch != '\r' && ch != '\n' && ch != '\0')
            .collect(),
    )
}

/// Iterate lines split across `\r\n`, `\r`, or `\n` per the WHATWG EventSource line grammar.
fn for_each_whatwg_line(input: &str, mut f: impl FnMut(&str)) {
    let bytes = input.as_bytes();
    let mut start = 0;
    for index in memchr::memchr2_iter(b'\r', b'\n', bytes) {
        if index < start {
            continue;
        }
        f(&input[start..index]);
        start = index + 1;
        if bytes[index] == b'\r' && bytes.get(start) == Some(&b'\n') {
            start += 1;
        }
    }
    f(&input[start..]);
}

/// Event identifier stored in [`SseTopicBuffer`] without heap allocation for auto-sequenced IDs.
#[derive(Debug)]
enum EventId {
    Seq(SeqId),
    Custom(String),
}

impl EventId {
    fn as_str(&self) -> &str {
        match self {
            Self::Seq(seq) => seq.as_str(),
            Self::Custom(id) => id.as_str(),
        }
    }
}

/// Bounded ring buffer storing encoded SSE frames per topic for `Last-Event-ID` catch-up replay.
#[derive(Debug)]
struct SseTopicBuffer {
    capacity: usize,
    entries: VecDeque<(EventId, Bytes)>,
}

impl SseTopicBuffer {
    /// Create a new bounded ring buffer holding at most `capacity` events.
    fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            capacity: cap,
            entries: VecDeque::with_capacity(cap),
        }
    }

    /// Return the number of buffered events currently retained.
    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }

    /// Push an event into the ring buffer, evicting the oldest entry if at capacity.
    #[cfg(test)]
    fn push(&mut self, event: SseEvent) -> Bytes {
        let encoded = event.encode();
        if let Some(id) = event.id {
            let clean_id = match sanitize_header_field(&id) {
                Cow::Borrowed(_) => id,
                Cow::Owned(sanitized) => sanitized,
            };
            if self.entries.len() >= self.capacity {
                self.entries.pop_front();
            }
            self.entries
                .push_back((EventId::Custom(clean_id), encoded.clone()));
        }
        encoded
    }

    /// Push a pre-encoded event with an explicit ID into the ring buffer.
    fn push_encoded(&mut self, id: EventId, encoded: Bytes) {
        if self.entries.len() >= self.capacity {
            self.entries.pop_front();
        }
        let clean_id = match id {
            EventId::Seq(seq) => EventId::Seq(seq),
            EventId::Custom(raw) => match sanitize_header_field(&raw) {
                Cow::Borrowed(_) => EventId::Custom(raw),
                Cow::Owned(sanitized) => EventId::Custom(sanitized),
            },
        };
        self.entries.push_back((clean_id, encoded));
    }

    /// Return all frames strictly newer than `last_event_id` in publication order.
    fn replay_since(&self, last_event_id: &str) -> Vec<Bytes> {
        let target = sanitize_header_field(last_event_id);
        if let Some(pos) = self
            .entries
            .iter()
            .rposition(|(id, _)| id.as_str() == target.as_ref())
        {
            self.entries
                .iter()
                .skip(pos + 1)
                .map(|(_, frame)| frame.clone())
                .collect()
        } else {
            Vec::new()
        }
    }
}

struct SseTopicChannel {
    next_seq: AtomicU64,
    buffer: RwLock<SseTopicBuffer>,
    tx: broadcast::Sender<Bytes>,
    last_activity_ms: AtomicU64,
}

impl SseTopicChannel {
    fn new(replay_capacity: usize, now_ms: u64) -> Self {
        let (tx, _) = broadcast::channel(DEFAULT_TOPIC_CHANNEL_CAPACITY);
        Self {
            next_seq: AtomicU64::new(1),
            buffer: RwLock::new(SseTopicBuffer::new(replay_capacity)),
            tx,
            last_activity_ms: AtomicU64::new(now_ms),
        }
    }
}

/// Concurrent `DashMap`-backed SSE topic hub with `Last-Event-ID` replay and Tokio heartbeat multiplexing.
///
/// The public map serves `/__vertebra/sse/{topic}` and pub/sub fan-out. A second,
/// scoped map serves agent streams driven by [`TopicOp`] and [`AttachRequest`]
/// control frames; the public route cannot reach it.
pub struct SseHub {
    topics: DashMap<String, Arc<SseTopicChannel>>,
    replay_capacity: usize,
    heartbeat_interval: Duration,
    shutdown_tx: watch::Sender<bool>,
    scoped: Arc<ScopedState>,
    runtime: Option<tokio::runtime::Handle>,
}

impl SseHub {
    /// Create a new `SseHub` with per-topic `replay_capacity` and keepalive `heartbeat_interval`.
    pub fn new(replay_capacity: usize, heartbeat_interval: Duration) -> Self {
        Self::with_config(SseHubConfig {
            replay_capacity,
            heartbeat_interval,
            ..SseHubConfig::default()
        })
    }

    /// Create a hub from `config`, capturing the current Tokio runtime handle when one exists.
    ///
    /// Scoped attaches spawn their subscriber tasks on that handle, so they work from
    /// threads outside the runtime. A hub built outside a runtime answers every scoped
    /// attach with [`AttachOutcome::NotFound`].
    pub fn with_config(config: SseHubConfig) -> Self {
        let (shutdown_tx, _) = watch::channel(false);
        let heartbeat_interval = config.heartbeat_interval.max(Duration::from_millis(10));
        let config = SseHubConfig {
            replay_capacity: config.replay_capacity.max(1),
            heartbeat_interval,
            subscriber_queue: config.subscriber_queue.max(1),
            sweep_interval: config.sweep_interval.max(Duration::from_millis(10)),
            ..config
        };
        Self {
            topics: DashMap::new(),
            replay_capacity: config.replay_capacity,
            heartbeat_interval,
            shutdown_tx,
            scoped: Arc::new(ScopedState::new(config)),
            runtime: tokio::runtime::Handle::try_current().ok(),
        }
    }

    /// Close all active SSE subscription streams cleanly on server shutdown.
    pub fn close_all(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    fn get_or_create_topic(&self, topic: &str) -> Option<Arc<SseTopicChannel>> {
        let now_ms = self.scoped.now_ms();
        if let Some(existing) = self.topics.get(topic) {
            existing.last_activity_ms.store(now_ms, Ordering::Relaxed);
            return Some(Arc::clone(existing.value()));
        }
        if self.topics.len() >= self.scoped.config.max_topics && !self.evict_one_idle_public() {
            return None;
        }
        Some(Arc::clone(
            self.topics
                .entry(topic.to_owned())
                .or_insert_with(|| Arc::new(SseTopicChannel::new(self.replay_capacity, now_ms)))
                .value(),
        ))
    }

    /// Return `true` when `topic` already has an active or replay-capable channel in the hub.
    pub fn has_topic(&self, topic: &str) -> bool {
        self.topics.contains_key(topic)
    }

    fn evict_one_idle_public(&self) -> bool {
        let victim = self
            .topics
            .iter()
            .take(EVICTION_TOTAL_SCAN_LIMIT)
            .filter(|entry| entry.value().tx.receiver_count() == 0)
            .take(EVICTION_IDLE_SAMPLE)
            .min_by_key(|entry| entry.value().last_activity_ms.load(Ordering::Relaxed))
            .map(|entry| entry.key().clone());
        let Some(name) = victim else {
            return false;
        };
        self.topics
            .remove_if(&name, |_, ch| ch.tx.receiver_count() == 0)
            .is_some()
    }

    /// Publish an `SseEvent` to `topic`, assigning a monotonic ID if none is set,
    /// recording it in the topic's replay ring, and broadcasting to active subscribers.
    pub fn publish(&self, topic: &str, event: SseEvent) -> Bytes {
        let Some(channel) = self.get_or_create_topic(topic) else {
            return event.encode();
        };
        let (assigned_id, encoded) = match event.id {
            Some(ref id) => {
                let encoded = event.encode();
                (
                    EventId::Custom(sanitize_header_field(id).into_owned()),
                    encoded,
                )
            }
            None => {
                let seq = channel.next_seq.fetch_add(1, Ordering::Relaxed);
                let seq_id = itoa_buf(seq);
                let encoded = event.encode_with_id(Some(seq_id.as_str()));
                (EventId::Seq(seq_id), encoded)
            }
        };
        {
            let mut guard = channel
                .buffer
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            guard.push_encoded(assigned_id, encoded.clone());
        }
        let _ = channel.tx.send(encoded.clone());
        encoded
    }

    /// Try subscribing to `topic`, returning `None` when the public topic map is full of active topics.
    ///
    /// An optional `stream_guard` is moved into the spawned forwarding task so backpressure stream
    /// limits stay accounted for until the client disconnects or the server shuts down.
    pub fn try_subscribe_response_with_guard(
        &self,
        topic: &str,
        last_event_id: Option<&str>,
        stream_guard: Option<crate::backpressure::StreamGuard>,
    ) -> Option<SseStreamingResponse> {
        let channel = self.get_or_create_topic(topic)?;
        let mut broadcast_rx = channel.tx.subscribe();
        let replayed = match last_event_id {
            Some(last_id) if !last_id.is_empty() => {
                let guard = channel
                    .buffer
                    .read()
                    .unwrap_or_else(PoisonError::into_inner);
                guard.replay_since(last_id)
            }
            _ => Vec::new(),
        };

        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Infallible>>(64);
        let heartbeat_interval = self.heartbeat_interval;
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        tokio::spawn(async move {
            let _stream_guard = stream_guard;
            if *shutdown_rx.borrow_and_update() {
                return;
            }
            for frame_bytes in replayed {
                if tx.send(Ok(Frame::data(frame_bytes))).await.is_err() {
                    return;
                }
            }

            let mut ticker = tokio::time::interval(heartbeat_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;

            loop {
                tokio::select! {
                    biased;
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow_and_update() {
                            break;
                        }
                    }
                    () = tx.closed() => break,
                    msg = broadcast_rx.recv() => {
                        match msg {
                            Ok(bytes) => {
                                if tx.send(Ok(Frame::data(bytes))).await.is_err() {
                                    break;
                                }
                            }
                            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                                let comment = Bytes::from(format!(": lagged {skipped}\r\n\r\n"));
                                if tx.send(Ok(Frame::data(comment))).await.is_err() {
                                    break;
                                }
                            }
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    _ = ticker.tick() => {
                        let ping = Bytes::from_static(SSE_KEEPALIVE_PING);
                        if tx.send(Ok(Frame::data(ping))).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });

        Some(
            Response::builder()
                .status(StatusCode::OK)
                .header(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/event-stream; charset=utf-8"),
                )
                .header(
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("no-cache, no-transform"),
                )
                .header(header::CONNECTION, HeaderValue::from_static("keep-alive"))
                .header("x-accel-buffering", HeaderValue::from_static("no"))
                .body(FrameReceiver::new(rx))
                .expect("valid SSE streaming response"),
        )
    }
}

/// Keepalive comment for scoped subscribers; matches the Python broker's keepalive bytes.
pub(crate) const SSE_SCOPED_KEEPALIVE: &[u8] = b": keepalive\n\n";

/// Replay-window signal sent when an attach carries no `exceeded_frame`.
pub const SSE_DEFAULT_EXCEEDED_FRAME: &[u8] = b"event: resync\ndata:\n\n";

const DETACH_PENDING_CAP: usize = 65_536;
const SEQ_WINDOW: u64 = 64;
const CAP_REJECT_BODY: &[u8] = b"{\"error\":\"sse_topic_capacity_exhausted\"}";

/// Sizing and timing for an [`SseHub`].
#[derive(Debug, Clone, Copy)]
pub struct SseHubConfig {
    /// Entries retained per topic when the creator gives no capacity.
    pub replay_capacity: usize,
    /// Interval between keepalive comments on idle streams.
    pub heartbeat_interval: Duration,
    /// Frames queued per scoped subscriber before it falls back to the ring.
    pub subscriber_queue: usize,
    /// Time a topic with no subscribers is kept after its last activity.
    pub idle_ttl: Duration,
    /// Most public topics held at once.
    pub max_topics: usize,
    /// Most scoped topics held at once.
    pub max_scoped_topics: usize,
    /// Interval of the eviction sweeper.
    pub sweep_interval: Duration,
}

impl Default for SseHubConfig {
    fn default() -> Self {
        Self {
            replay_capacity: 256,
            heartbeat_interval: Duration::from_secs(15),
            subscriber_queue: 64,
            idle_ttl: Duration::from_secs(3600),
            max_topics: 100_000,
            max_scoped_topics: 100_000,
            sweep_interval: Duration::from_secs(30),
        }
    }
}

/// Result of [`SseHub::attach`].
#[derive(Debug)]
pub enum AttachOutcome {
    /// The subscription's frame stream.
    Stream(mpsc::Receiver<Result<Frame<Bytes>, Infallible>>),
    /// The owner is at its stream limit or the topic map is full.
    Rejected { status: u16, body: Bytes },
    /// The topic belongs to another owner, or the hub has no runtime.
    NotFound,
}

/// Callback that reports a finished subscription as `(detach_channel, topic)`.
///
/// Returns `true` when the notice was accepted; `false` queues it for the next sweep.
pub type DetachSink = Arc<dyn Fn(&str, &str) -> bool + Send + Sync>;

enum EventName {
    Empty,
    Message,
    Custom(Box<str>),
}

impl EventName {
    #[inline]
    fn from_str(value: &str) -> Self {
        match value {
            "" => Self::Empty,
            "message" => Self::Message,
            other => Self::Custom(other.into()),
        }
    }

    #[inline]
    fn as_str(&self) -> &str {
        match self {
            Self::Empty => "",
            Self::Message => "message",
            Self::Custom(name) => name,
        }
    }
}

struct ScopedEntry {
    seq: u64,
    id: EventId,
    event: EventName,
    data: Bytes,
    frame: Bytes,
    terminal: bool,
    pause: bool,
}

#[derive(Clone)]
enum HubSignal {
    Entry(Arc<ScopedEntry>),
    End,
}

/// Sequences recorded within `SEQ_WINDOW` of the highest one.
///
/// Bit `i` of `bits` records `last - i`. Sequences older than the window count
/// as recorded, so a late event is accepted only while it is within the window.
#[derive(Clone, Copy, Default)]
struct SeqWindow {
    last: u64,
    bits: u64,
}

impl SeqWindow {
    fn contains(&self, seq: u64) -> bool {
        if seq > self.last {
            return false;
        }
        let distance = self.last - seq;
        distance >= SEQ_WINDOW || self.bits & (1 << distance) != 0
    }

    /// Record `seq` and return whether it was new.
    fn insert(&mut self, seq: u64) -> bool {
        if seq > self.last {
            let shift = seq - self.last;
            self.bits = if shift >= SEQ_WINDOW {
                0
            } else {
                self.bits << shift
            };
            self.bits |= 1;
            self.last = seq;
            return true;
        }
        if self.contains(seq) {
            return false;
        }
        self.bits |= 1 << (self.last - seq);
        true
    }

    /// Record every sequence up to and including `seq`.
    fn mark_through(&mut self, seq: u64) {
        if seq >= self.last {
            self.last = seq;
            self.bits = u64::MAX;
        } else if self.last - seq < SEQ_WINDOW {
            self.bits |= u64::MAX << (self.last - seq);
        }
    }
}

struct ScopedRing {
    entries: VecDeque<Arc<ScopedEntry>>,
    applied: SeqWindow,
}

const MAX_RECYCLED_FRAME_BYTES: usize = 256 * 1024;

#[derive(Default)]
struct PublishState {
    /// Mirror of `ScopedRing::applied` guarded by `ScopedTopic::publish` so publishers
    /// can assign `seq` and encode frames outside `ring.write()` without exposing an
    /// uncommitted sequence to `attach()` or `entries_unseen()`.
    applied: SeqWindow,
    recycled: Option<Arc<ScopedEntry>>,
}

struct ScopedTopic {
    owner: OnceLock<Box<str>>,
    /// Serializes publishers ahead of `ring.write()` (lock order: `publish` -> `ring`).
    publish: Mutex<PublishState>,
    ring: RwLock<ScopedRing>,
    capacity: AtomicUsize,
    /// Set by `Configure` or by an attach that creates the topic; a topic an event
    /// recreated after removal stays unconfigured and refuses attaches.
    configured: AtomicBool,
    evicted: AtomicBool,
    closed: AtomicBool,
    dropped: AtomicBool,
    tx: broadcast::Sender<HubSignal>,
    last_activity_ms: AtomicU64,
    idle_ttl_ms: AtomicU64,
    subscribers: AtomicUsize,
}

impl ScopedTopic {
    fn new(
        owner: &str,
        capacity: usize,
        idle_ttl_ms: u64,
        queue: usize,
        now_ms: u64,
        configured: bool,
    ) -> Self {
        let (tx, _) = broadcast::channel(queue.max(16));
        let owner_cell = OnceLock::new();
        if !owner.is_empty() {
            let _ = owner_cell.set(owner.into());
        }
        Self {
            owner: owner_cell,
            publish: Mutex::new(PublishState::default()),
            ring: RwLock::new(ScopedRing {
                entries: VecDeque::with_capacity(capacity.min(64)),
                applied: SeqWindow::default(),
            }),
            capacity: AtomicUsize::new(capacity),
            configured: AtomicBool::new(configured),
            evicted: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            dropped: AtomicBool::new(false),
            tx,
            last_activity_ms: AtomicU64::new(now_ms),
            idle_ttl_ms: AtomicU64::new(idle_ttl_ms),
            subscribers: AtomicUsize::new(0),
        }
    }

    /// Apply a `Configure` to an existing topic: claim it for `owner` when it has none,
    /// resize its ring when `capacity` is non-zero, and mark it configured.
    fn configure(&self, owner: &str, capacity: u32) {
        if !owner.is_empty() {
            let _ = self.owner.get_or_init(|| owner.into());
        }
        if capacity != 0 {
            self.capacity.store(capacity as usize, Ordering::Relaxed);
        }
        self.configured.store(true, Ordering::Release);
    }

    /// Return retained entries `seen` has not recorded, whether entries it missed were evicted,
    /// and whether the topic had ended when the ring was read.
    ///
    /// `ended` is read under the ring lock, which a terminal event and `End` also hold while
    /// marking the topic closed, so every entry before the end is in the returned list.
    fn entries_unseen(&self, seen: &SeqWindow) -> (Vec<Arc<ScopedEntry>>, bool, bool) {
        let ring = self.ring.read().unwrap_or_else(PoisonError::into_inner);
        let ended = self.closed.load(Ordering::Acquire) || self.dropped.load(Ordering::Acquire);
        let gap = ring
            .entries
            .front()
            .is_some_and(|first| first.seq > seen.last + 1)
            || (ring.entries.is_empty() && ring.applied.last > seen.last);
        let unseen = ring
            .entries
            .iter()
            .filter(|entry| !seen.contains(entry.seq))
            .cloned()
            .collect();
        (unseen, gap, ended)
    }
}

struct ScopedState {
    config: SseHubConfig,
    topics: DashMap<String, Arc<ScopedTopic>>,
    owners: DashMap<Box<str>, usize>,
    detach_sink: RwLock<Option<DetachSink>>,
    pending: Mutex<VecDeque<(Box<str>, Box<str>)>>,
    dropped_ops: AtomicU64,
    epoch: Instant,
    #[cfg(test)]
    attach_hook: Mutex<Option<AttachHook>>,
}

#[cfg(test)]
type AttachHook = Box<dyn Fn(&ScopedState) + Send + Sync>;

impl ScopedState {
    fn new(config: SseHubConfig) -> Self {
        Self {
            config,
            topics: DashMap::new(),
            owners: DashMap::new(),
            detach_sink: RwLock::new(None),
            pending: Mutex::new(VecDeque::new()),
            dropped_ops: AtomicU64::new(0),
            epoch: Instant::now(),
            #[cfg(test)]
            attach_hook: Mutex::new(None),
        }
    }

    fn now_ms(&self) -> u64 {
        self.ms_at(Instant::now())
    }

    fn ms_at(&self, now: Instant) -> u64 {
        u64::try_from(now.saturating_duration_since(self.epoch).as_millis()).unwrap_or(u64::MAX)
    }

    fn default_idle_ttl_ms(&self) -> u64 {
        u64::try_from(self.config.idle_ttl.as_millis()).unwrap_or(u64::MAX)
    }

    /// Return the topic, creating it when absent. `None` means the map is full and
    /// no idle topic could be evicted. `configured` applies only to a created topic.
    fn topic(
        &self,
        name: &str,
        owner: &str,
        capacity: u32,
        idle_ttl_ms: u32,
        configured: bool,
    ) -> Option<Arc<ScopedTopic>> {
        if let Some(existing) = self.topics.get(name) {
            return Some(Arc::clone(existing.value()));
        }
        if self.topics.len() >= self.config.max_scoped_topics && !self.evict_one_idle() {
            self.dropped_ops.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let capacity = if capacity == 0 {
            self.config.replay_capacity
        } else {
            capacity as usize
        };
        let ttl = if idle_ttl_ms == 0 {
            self.default_idle_ttl_ms()
        } else {
            u64::from(idle_ttl_ms)
        };
        let now_ms = self.now_ms();
        Some(Arc::clone(
            self.topics
                .entry(name.to_owned())
                .or_insert_with(|| {
                    Arc::new(ScopedTopic::new(
                        owner,
                        capacity,
                        ttl,
                        self.config.subscriber_queue,
                        now_ms,
                        configured,
                    ))
                })
                .value(),
        ))
    }

    /// Count a new subscriber on `name`, creating the topic for `owner` when absent.
    ///
    /// The count is taken while the map shard is read-locked, so a concurrent
    /// `remove_if` whose predicate requires zero subscribers either runs first,
    /// and the next lookup creates a fresh topic, or sees this subscriber.
    fn acquire(&self, name: &str, owner: &str) -> Acquired {
        loop {
            if let Some(entry) = self.topics.get(name) {
                let topic = entry.value();
                if !topic.configured.load(Ordering::Acquire) {
                    return Acquired::NotFound;
                }
                if let Some(current) = topic.owner.get() {
                    if **current != *owner {
                        return Acquired::NotFound;
                    }
                } else if !owner.is_empty() {
                    let current = topic.owner.get_or_init(|| owner.into());
                    if **current != *owner {
                        return Acquired::NotFound;
                    }
                }
                topic.subscribers.fetch_add(1, Ordering::AcqRel);
                return Acquired::Topic(Arc::clone(topic));
            }
            if self.topic(name, owner, 0, 0, true).is_none() {
                return Acquired::Full;
            }
        }
    }

    fn evict_one_idle(&self) -> bool {
        let victim = self
            .topics
            .iter()
            .take(EVICTION_TOTAL_SCAN_LIMIT)
            .filter(|entry| entry.subscribers.load(Ordering::Acquire) == 0)
            .take(EVICTION_IDLE_SAMPLE)
            .min_by_key(|entry| entry.last_activity_ms.load(Ordering::Relaxed))
            .map(|entry| entry.key().clone());
        let Some(name) = victim else {
            return false;
        };
        self.remove_if(&name, |topic| {
            topic.subscribers.load(Ordering::Acquire) == 0
        })
    }

    fn remove_if(&self, name: &str, predicate: impl FnOnce(&ScopedTopic) -> bool) -> bool {
        match self.topics.remove_if(name, |_, topic| predicate(topic)) {
            Some((_, topic)) => {
                topic.dropped.store(true, Ordering::Release);
                let _ = topic.tx.send(HubSignal::End);
                true
            }
            None => false,
        }
    }

    fn notify_detach(&self, channel: &str, topic: &str) {
        let Some(sink) = self.detach_sink.read().ok().and_then(|sink| sink.clone()) else {
            return;
        };
        let accepted =
            std::panic::catch_unwind(AssertUnwindSafe(|| sink(channel, topic))).unwrap_or(false);
        if !accepted && let Ok(mut pending) = self.pending.lock() {
            if pending.len() >= DETACH_PENDING_CAP {
                pending.pop_front();
            }
            pending.push_back((channel.into(), topic.into()));
        }
    }

    fn retry_pending(&self) {
        let Some(sink) = self.detach_sink.read().ok().and_then(|sink| sink.clone()) else {
            return;
        };
        let batch: Vec<_> = match self.pending.lock() {
            Ok(mut pending) => pending.drain(..).collect(),
            Err(_) => return,
        };
        let mut failed = Vec::new();
        for (channel, topic) in batch {
            let accepted = std::panic::catch_unwind(AssertUnwindSafe(|| sink(&channel, &topic)))
                .unwrap_or(false);
            if !accepted {
                failed.push((channel, topic));
            }
        }
        if !failed.is_empty()
            && let Ok(mut pending) = self.pending.lock()
        {
            for item in failed.into_iter().rev() {
                pending.push_front(item);
            }
        }
    }

    fn release_owner(&self, key: &str) {
        if let Some(mut count) = self.owners.get_mut(key) {
            if *count > 1 {
                *count -= 1;
                return;
            }
        } else {
            return;
        }
        if let dashmap::Entry::Occupied(mut slot) = self.owners.entry(key.into()) {
            if *slot.get() <= 1 {
                slot.remove();
            } else {
                *slot.get_mut() -= 1;
            }
        }
    }
}

enum Acquired {
    Topic(Arc<ScopedTopic>),
    NotFound,
    Full,
}

/// Releases a scoped subscription's counts and reports its detach when its task ends.
struct SubscriberGuard {
    state: Arc<ScopedState>,
    topic: Arc<ScopedTopic>,
    name: Box<str>,
    owner_key: Option<Box<str>>,
    detach_channel: Box<str>,
    evict_on_detach: bool,
}

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        if let Some(key) = self.owner_key.take() {
            self.state.release_owner(&key);
        }
        self.topic
            .last_activity_ms
            .store(self.state.now_ms(), Ordering::Relaxed);
        let remaining = self.topic.subscribers.fetch_sub(1, Ordering::AcqRel) - 1;
        if remaining == 0 && self.evict_on_detach {
            let topic = Arc::clone(&self.topic);
            self.state.remove_if(&self.name, move |current| {
                std::ptr::eq(current, Arc::as_ptr(&topic))
                    && current.subscribers.load(Ordering::Acquire) == 0
            });
        }
        if !self.detach_channel.is_empty() {
            self.state.notify_detach(&self.detach_channel, &self.name);
        }
    }
}

struct SubscriberPlan {
    prelude: Bytes,
    replay: Vec<Arc<ScopedEntry>>,
    seen: SeqWindow,
    end_after_replay: bool,
    exceeded: Option<Bytes>,
    exceeded_frame: Bytes,
    prefix: Bytes,
    suffix: Bytes,
    end_on_pause: bool,
}

impl SubscriberPlan {
    fn frame_for(&self, entry: &ScopedEntry) -> Bytes {
        if self.prefix.is_empty() && self.suffix.is_empty() {
            return entry.frame.clone();
        }
        let event = entry.event.as_str();
        let mut dst = BytesMut::with_capacity(
            entry.data.len()
                + self.prefix.len()
                + self.suffix.len()
                + entry.id.as_str().len()
                + event.len()
                + 32,
        );
        encode_frame(
            entry.id.as_str(),
            event,
            &[&self.prefix, &entry.data, &self.suffix],
            &mut dst,
        );
        dst.freeze()
    }

    fn ends_after(&self, entry: &ScopedEntry) -> bool {
        entry.terminal || (entry.pause && self.end_on_pause)
    }
}

type FrameSender = mpsc::Sender<Result<Frame<Bytes>, Infallible>>;

async fn send_frame(out: &FrameSender, frame: Bytes) -> bool {
    out.send(Ok(Frame::data(frame))).await.is_ok()
}

async fn run_subscriber(
    topic: Arc<ScopedTopic>,
    mut rx: broadcast::Receiver<HubSignal>,
    out: FrameSender,
    plan: SubscriberPlan,
    guard: SubscriberGuard,
    mut shutdown: watch::Receiver<bool>,
    heartbeat: Duration,
) {
    let _guard = guard;
    if *shutdown.borrow_and_update() {
        return;
    }
    if !plan.prelude.is_empty() && !send_frame(&out, plan.prelude.clone()).await {
        return;
    }
    if let Some(exceeded) = plan.exceeded.clone() {
        let _ = send_frame(&out, exceeded).await;
        return;
    }
    let mut seen = plan.seen;
    for entry in &plan.replay {
        if !send_frame(&out, plan.frame_for(entry)).await {
            return;
        }
        if plan.ends_after(entry) {
            return;
        }
    }
    if plan.end_after_replay {
        return;
    }
    let mut ticker = tokio::time::interval(heartbeat);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await;
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow_and_update() {
                    return;
                }
            }
            () = out.closed() => return,
            signal = rx.recv() => match signal {
                Ok(HubSignal::Entry(entry)) => {
                    if !seen.insert(entry.seq) {
                        continue;
                    }
                    if !send_frame(&out, plan.frame_for(&entry)).await {
                        return;
                    }
                    if plan.ends_after(&entry) {
                        return;
                    }
                }
                Ok(HubSignal::End) | Err(broadcast::error::RecvError::Closed) => return,
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    let (missed, gap, ended) = topic.entries_unseen(&seen);
                    if gap {
                        let _ = send_frame(&out, plan.exceeded_frame.clone()).await;
                        return;
                    }
                    for entry in missed {
                        if !seen.insert(entry.seq) {
                            continue;
                        }
                        if !send_frame(&out, plan.frame_for(&entry)).await {
                            return;
                        }
                        if plan.ends_after(&entry) {
                            return;
                        }
                    }
                    if ended {
                        return;
                    }
                }
            },
            _ = ticker.tick() => {
                if !send_frame(&out, Bytes::from_static(SSE_SCOPED_KEEPALIVE)).await {
                    return;
                }
            }
        }
    }
}

impl SseHub {
    /// Apply a scoped topic operation decoded from a publish frame.
    ///
    /// `data` is the event payload for `Event` and `Terminal`; other kinds ignore it.
    pub fn apply(&self, op: TopicOp<'_>, data: Bytes) {
        let state = &self.scoped;
        match op.kind {
            TopicOpKind::Configure => {
                if let Some(topic) =
                    state.topic(op.topic, op.owner, op.replay_capacity, op.idle_ttl_ms, true)
                {
                    topic.configure(op.owner, op.replay_capacity);
                    if op.idle_ttl_ms != 0 {
                        topic
                            .idle_ttl_ms
                            .store(u64::from(op.idle_ttl_ms), Ordering::Relaxed);
                    }
                    topic
                        .last_activity_ms
                        .store(state.now_ms(), Ordering::Relaxed);
                }
            }
            TopicOpKind::End => {
                if let Some(topic) = state
                    .topics
                    .get(op.topic)
                    .map(|entry| Arc::clone(entry.value()))
                {
                    let mut pub_state =
                        topic.publish.lock().unwrap_or_else(PoisonError::into_inner);
                    pub_state.recycled = None;
                    let _ring = topic.ring.write().unwrap_or_else(PoisonError::into_inner);
                    topic.closed.store(true, Ordering::Release);
                    let _ = topic.tx.send(HubSignal::End);
                }
            }
            TopicOpKind::Close => {
                state.remove_if(op.topic, |_| true);
            }
            TopicOpKind::Event | TopicOpKind::Terminal => {
                let Some(topic) = state.topic(op.topic, "", 0, 0, false) else {
                    return;
                };
                let terminal = op.kind == TopicOpKind::Terminal;
                let mut pub_state = topic.publish.lock().unwrap_or_else(PoisonError::into_inner);
                let seq = if op.seq == 0 {
                    pub_state.applied.last + 1
                } else {
                    op.seq
                };
                if pub_state.applied.contains(seq) {
                    return;
                }
                let id = if op.id.is_empty() && op.assign_id {
                    EventId::Seq(itoa_buf(seq))
                } else {
                    EventId::Custom(op.id.into())
                };
                let newline_count = memchr::memchr2_iter(b'\n', b'\r', &data).count();
                let needed = data
                    .len()
                    .saturating_add(newline_count.saturating_mul(6))
                    .saturating_add(id.as_str().len())
                    .saturating_add(op.event.len())
                    .saturating_add(32);
                // Encode outside `ring.write()` so `attach` and lagging-subscriber replay
                // reads do not stall behind frame encoding or buffer allocation.
                // Subscribers may retain either the entry or the encoded frame, so reuse
                // only uniquely owned `Arc<ScopedEntry>` slots and comparable-size buffers.
                let entry = if let Some(mut arc) = pub_state.recycled.take()
                    && let Some(slot) = Arc::get_mut(&mut arc)
                {
                    let mut frame = std::mem::take(&mut slot.frame)
                        .try_into_mut()
                        .ok()
                        .filter(|buf| {
                            buf.capacity() >= needed && buf.capacity() <= needed.saturating_mul(2)
                        })
                        .unwrap_or_else(|| BytesMut::with_capacity(needed));
                    frame.clear();
                    encode_single_frame(id.as_str(), op.event, &data, newline_count, &mut frame);
                    slot.seq = seq;
                    slot.id = id;
                    slot.event = EventName::from_str(op.event);
                    slot.data = data;
                    slot.frame = frame.freeze();
                    slot.terminal = terminal;
                    slot.pause = op.pause;
                    arc
                } else {
                    let mut frame = BytesMut::with_capacity(needed);
                    encode_single_frame(id.as_str(), op.event, &data, newline_count, &mut frame);
                    Arc::new(ScopedEntry {
                        seq,
                        id,
                        event: EventName::from_str(op.event),
                        data,
                        frame: frame.freeze(),
                        terminal,
                        pause: op.pause,
                    })
                };
                let capacity = topic.capacity.load(Ordering::Relaxed).max(1);
                let mut evicted = None;
                {
                    let mut ring = topic.ring.write().unwrap_or_else(PoisonError::into_inner);
                    let inserted = ring.applied.insert(seq);
                    debug_assert!(inserted);
                    if ring.entries.len() >= capacity {
                        topic.evicted.store(true, Ordering::Release);
                        while ring.entries.len() > capacity {
                            ring.entries.pop_front();
                        }
                        // Deliver a late event live but retain the newest sequences.
                        if ring.entries.front().is_some_and(|first| first.seq < seq) {
                            evicted = ring.entries.pop_front();
                        }
                    }
                    if seq == ring.applied.last {
                        ring.entries.push_back(Arc::clone(&entry));
                    } else if ring.entries.len() < capacity {
                        let position = ring.entries.partition_point(|retained| retained.seq < seq);
                        ring.entries.insert(position, Arc::clone(&entry));
                    }
                    if terminal {
                        topic.closed.store(true, Ordering::Release);
                    }
                    let _ = topic.tx.send(HubSignal::Entry(entry));
                }
                pub_state.applied.insert(seq);
                if !terminal
                    && !topic.closed.load(Ordering::Acquire)
                    && let Some(mut old) = evicted
                    && let Some(slot) = Arc::get_mut(&mut old)
                {
                    slot.data = Bytes::new();
                    slot.event = EventName::Empty;
                    slot.id = EventId::Seq(itoa_buf(0));
                    if slot.frame.len() > MAX_RECYCLED_FRAME_BYTES {
                        slot.frame = Bytes::new();
                    }
                    pub_state.recycled = Some(old);
                }
                drop(pub_state);
                topic
                    .last_activity_ms
                    .store(state.now_ms(), Ordering::Relaxed);
            }
        }
    }

    /// Attach a subscriber to a scoped topic and spawn its frame task.
    pub fn attach(&self, request: AttachRequest<'_>) -> AttachOutcome {
        let Some(runtime) = self.runtime.as_ref() else {
            return AttachOutcome::NotFound;
        };
        let state = &self.scoped;
        let reject_status = if request.reject_status == 0 {
            503
        } else {
            request.reject_status
        };
        let owner_key: Option<Box<str>> =
            (request.max_owner_streams > 0).then(|| request.owner.into());
        if let Some(key) = &owner_key {
            let mut slot = state.owners.entry(key.clone()).or_insert(0);
            if *slot >= usize::from(request.max_owner_streams) {
                drop(slot);
                return AttachOutcome::Rejected {
                    status: reject_status,
                    body: Bytes::copy_from_slice(request.reject_body),
                };
            }
            *slot += 1;
        }
        let topic = match state.acquire(request.topic, request.owner) {
            Acquired::Topic(topic) => topic,
            Acquired::NotFound => {
                if let Some(key) = &owner_key {
                    state.release_owner(key);
                }
                return AttachOutcome::NotFound;
            }
            Acquired::Full => {
                if let Some(key) = &owner_key {
                    state.release_owner(key);
                }
                return AttachOutcome::Rejected {
                    status: 503,
                    body: Bytes::from_static(CAP_REJECT_BODY),
                };
            }
        };
        topic
            .last_activity_ms
            .store(state.now_ms(), Ordering::Relaxed);
        let guard = SubscriberGuard {
            state: Arc::clone(state),
            topic: Arc::clone(&topic),
            name: request.topic.into(),
            owner_key,
            detach_channel: request.detach_channel.into(),
            evict_on_detach: request.evict_on_detach,
        };
        let exceeded_frame = if request.exceeded_frame.is_empty() {
            Bytes::from_static(SSE_DEFAULT_EXCEEDED_FRAME)
        } else {
            Bytes::copy_from_slice(request.exceeded_frame)
        };
        #[cfg(test)]
        if let Some(hook) = state
            .attach_hook
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            hook(state);
        }
        let rx = topic.tx.subscribe();
        let plan = {
            let ring = topic.ring.read().unwrap_or_else(PoisonError::into_inner);
            let closed =
                topic.closed.load(Ordering::Acquire) || topic.dropped.load(Ordering::Acquire);
            let evicted = topic.evicted.load(Ordering::Acquire);
            let (start, gap) = if request.resume_seq > 0 {
                let gap = ring
                    .entries
                    .front()
                    .is_some_and(|first| first.seq > request.resume_seq + 1);
                (
                    ring.entries
                        .partition_point(|e| e.seq <= request.resume_seq),
                    gap,
                )
            } else {
                match request.replay {
                    ReplayMode::Live => (ring.entries.len(), false),
                    ReplayMode::Retained => (0, evicted),
                    ReplayMode::Cursor => {
                        match ring
                            .entries
                            .iter()
                            .rposition(|e| e.id.as_str() == request.cursor)
                        {
                            Some(pos) => (pos + 1, false),
                            None => (ring.entries.len(), !ring.entries.is_empty() || evicted),
                        }
                    }
                }
            };
            let replay: Vec<_> = if gap {
                Vec::new()
            } else {
                ring.entries.range(start..).cloned().collect()
            };
            let mut seen = ring.applied;
            if request.resume_seq > 0 {
                seen.mark_through(request.resume_seq);
            }
            SubscriberPlan {
                prelude: Bytes::copy_from_slice(request.prelude),
                replay,
                seen,
                end_after_replay: closed,
                exceeded: gap.then(|| exceeded_frame.clone()),
                exceeded_frame,
                prefix: Bytes::copy_from_slice(request.data_prefix),
                suffix: Bytes::copy_from_slice(request.data_suffix),
                end_on_pause: request.end_on_pause,
            }
        };
        let (out, receiver) = mpsc::channel(state.config.subscriber_queue);
        runtime.spawn(run_subscriber(
            topic,
            rx,
            out,
            plan,
            guard,
            self.shutdown_tx.subscribe(),
            self.heartbeat_interval,
        ));
        AttachOutcome::Stream(receiver)
    }

    /// Install the callback that receives detach notices.
    pub fn set_detach_sink(&self, sink: DetachSink) {
        if let Ok(mut slot) = self.scoped.detach_sink.write() {
            *slot = Some(sink);
        }
    }

    /// Number of topics in the scoped map.
    pub fn scoped_topic_count(&self) -> usize {
        self.scoped.topics.len()
    }

    /// Live subscriptions counted against `owner` by attaches that set a stream limit.
    pub fn owner_stream_count(&self, owner: &str) -> usize {
        self.scoped.owners.get(owner).map_or(0, |count| *count)
    }

    /// Scoped operations dropped because the topic map was full.
    pub fn dropped_ops(&self) -> u64 {
        self.scoped.dropped_ops.load(Ordering::Relaxed)
    }

    /// Detach notices waiting for a retry.
    pub fn pending_detach_notices(&self) -> usize {
        self.scoped
            .pending
            .lock()
            .map_or(0, |pending| pending.len())
    }

    /// Retry queued detach notices, then drop idle scoped and public topics.
    ///
    /// Returns the number of topics removed.
    pub fn sweep(&self, now: Instant) -> usize {
        if *self.shutdown_tx.borrow() {
            return 0;
        }
        let state = &self.scoped;
        state.retry_pending();
        let now_ms = state.ms_at(now);
        let idle = |last: u64, ttl: u64| now_ms.saturating_sub(last) > ttl;
        let stale: Vec<String> = state
            .topics
            .iter()
            .filter(|topic| {
                topic.subscribers.load(Ordering::Acquire) == 0
                    && idle(
                        topic.last_activity_ms.load(Ordering::Relaxed),
                        topic.idle_ttl_ms.load(Ordering::Relaxed),
                    )
            })
            .map(|topic| topic.key().clone())
            .collect();
        let mut removed = 0;
        for name in stale {
            if state.remove_if(&name, |topic| {
                topic.subscribers.load(Ordering::Acquire) == 0
                    && idle(
                        topic.last_activity_ms.load(Ordering::Relaxed),
                        topic.idle_ttl_ms.load(Ordering::Relaxed),
                    )
            }) {
                removed += 1;
            }
        }
        let public_ttl = state.default_idle_ttl_ms();
        let before = self.topics.len();
        self.topics.retain(|_, channel| {
            channel.tx.receiver_count() > 0
                || !idle(channel.last_activity_ms.load(Ordering::Relaxed), public_ttl)
        });
        removed + before.saturating_sub(self.topics.len())
    }

    /// Run [`SseHub::sweep`] every `sweep_interval` on the stored runtime until shutdown.
    pub fn spawn_sweeper(self: &Arc<Self>) -> Option<tokio::task::JoinHandle<()>> {
        let runtime = self.runtime.as_ref()?;
        let hub = Arc::downgrade(self);
        let mut shutdown = self.shutdown_tx.subscribe();
        let interval = self.scoped.config.sweep_interval;
        Some(runtime.spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow_and_update() {
                            return;
                        }
                    }
                    _ = ticker.tick() => {
                        let Some(hub) = hub.upgrade() else { return };
                        hub.sweep(Instant::now());
                    }
                }
            }
        }))
    }
}

#[derive(Debug, Clone, Copy)]
struct SeqId {
    buf: [u8; 20],
    start: usize,
}

impl SeqId {
    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.buf[self.start..]).expect("ascii digits")
    }
}

fn itoa_buf(mut value: u64) -> SeqId {
    let mut buf = [0u8; 20];
    let mut start = buf.len();
    loop {
        start -= 1;
        buf[start] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    SeqId { buf, start }
}

fn push_clean_field(dst: &mut BytesMut, name: &[u8], value: &str) {
    dst.extend_from_slice(name);
    if value.contains(['\r', '\n', '\0']) {
        for byte in value.bytes().filter(|b| !matches!(b, b'\r' | b'\n' | 0)) {
            dst.extend_from_slice(&[byte]);
        }
    } else {
        dst.extend_from_slice(value.as_bytes());
    }
    dst.extend_from_slice(b"\n");
}

fn encode_single_frame(
    id: &str,
    event: &str,
    data: &[u8],
    newline_count: usize,
    dst: &mut BytesMut,
) {
    if newline_count == 0 && !data.is_empty() {
        if !id.is_empty() {
            push_clean_field(dst, b"id: ", id);
        }
        if !event.is_empty() && event != "message" {
            push_clean_field(dst, b"event: ", event);
        }
        dst.extend_from_slice(b"data: ");
        dst.extend_from_slice(data);
        dst.extend_from_slice(b"\n\n");
        return;
    }
    encode_frame(id, event, &[data], dst);
}

/// Encode one scoped SSE frame into `dst`, byte for byte equal to the Python
/// `SseFrame.encode()` output for the same id, event, and concatenated data.
///
/// The id line is written when `id` is non-empty, the event line when `event` is
/// non-empty and not `message`. Data splits only on LF, CR, and CRLF; empty data
/// writes `data:` with no trailing space. CR, LF, and NUL are stripped from `id` and `event`.
pub fn encode_frame(id: &str, event: &str, data: &[&[u8]], dst: &mut BytesMut) {
    if !id.is_empty() {
        push_clean_field(dst, b"id: ", id);
    }
    if !event.is_empty() && event != "message" {
        push_clean_field(dst, b"event: ", event);
    }
    let total: usize = data.iter().map(|part| part.len()).sum();
    if total == 0 {
        dst.extend_from_slice(b"data:\n\n");
        return;
    }
    dst.reserve(total + 16);
    dst.extend_from_slice(b"data: ");
    let mut pending_cr = false;
    for part in data {
        let mut start = 0;
        for index in memchr::memchr2_iter(b'\n', b'\r', part) {
            dst.extend_from_slice(&part[start..index]);
            let lf_after_cr = part[index] == b'\n' && pending_cr && index == start;
            if !lf_after_cr {
                dst.extend_from_slice(b"\ndata: ");
            }
            pending_cr = part[index] == b'\r';
            start = index + 1;
        }
        if start < part.len() {
            pending_cr = false;
            dst.extend_from_slice(&part[start..]);
        }
    }
    dst.extend_from_slice(b"\n\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn configure(hub: &SseHub, topic: &str) {
        hub.apply(TopicOp::new(TopicOpKind::Configure, topic), Bytes::new());
    }

    #[test]
    fn sse_event_encodes_multiline_data_and_all_fields() {
        let event = SseEvent::new("line-1\r\nline-2\rline-3\nline-4")
            .with_id("42")
            .with_event("chat.message")
            .with_retry_ms(3000)
            .with_comment("trace-1\ntrace-2");

        let encoded = event.encode();
        let text = std::str::from_utf8(&encoded).expect("valid utf-8");

        assert_eq!(
            text,
            ": trace-1\r\n: trace-2\r\nid: 42\r\nevent: chat.message\r\nretry: 3000\r\ndata: line-1\r\ndata: line-2\r\ndata: line-3\r\ndata: line-4\r\n\r\n"
        );
    }

    #[test]
    fn scoped_eviction_preserves_outstanding_frames_and_sequence_order() {
        let hub = SseHub::new(2, Duration::from_secs(60));
        let mut config = TopicOp::new(TopicOpKind::Configure, "ordered");
        config.replay_capacity = 2;
        hub.apply(config, Bytes::new());
        let publish = |seq| {
            let mut op = TopicOp::new(TopicOpKind::Event, "ordered");
            op.assign_id = true;
            op.seq = seq;
            hub.apply(op, Bytes::from_static(b"x"));
        };
        publish(1);
        let topic = hub.scoped.topics.get("ordered").unwrap().clone();
        let held = topic.ring.read().unwrap().entries[0].frame.clone();
        for seq in [2, 4, 3] {
            publish(seq);
        }
        assert_eq!(held.as_ref(), b"id: 1\ndata: x\n\n");
        let ring = topic.ring.read().unwrap();
        assert_eq!(ring.entries.len(), 2);
        assert_eq!(ring.entries[0].frame.as_ref(), b"id: 3\ndata: x\n\n");
        assert_eq!(ring.entries[1].frame.as_ref(), b"id: 4\ndata: x\n\n");
    }

    #[test]
    fn scoped_publish_reuses_evicted_arc_and_encodes_multiline_without_event_alloc() {
        let hub = SseHub::new(1, Duration::from_secs(60));
        let mut config = TopicOp::new(TopicOpKind::Configure, "reuse");
        config.replay_capacity = 1;
        hub.apply(config, Bytes::new());

        let publish = |event: &str, body: &'static [u8]| {
            let mut op = TopicOp::new(TopicOpKind::Event, "reuse");
            op.assign_id = true;
            op.event = event;
            hub.apply(op, Bytes::from_static(body));
        };

        publish("", b"a\nb\r\nc\rd");
        let topic = hub.scoped.topics.get("reuse").unwrap().clone();
        let first_ptr = {
            let ring = topic.ring.read().unwrap();
            assert!(matches!(ring.entries[0].event, EventName::Empty));
            assert_eq!(
                ring.entries[0].frame.as_ref(),
                b"id: 1\ndata: a\ndata: b\ndata: c\ndata: d\n\n"
            );
            Arc::as_ptr(&ring.entries[0])
        };

        // Publishing seq 2 evicts seq 1 into the recycled slot; seq 3 reuses its Arc in place.
        publish("message", b"plain");
        {
            let ring = topic.ring.read().unwrap();
            assert!(matches!(ring.entries[0].event, EventName::Message));
            assert_eq!(ring.entries[0].frame.as_ref(), b"id: 2\ndata: plain\n\n");
        }
        publish("custom", b"a\nb\nc\nd");
        {
            let ring = topic.ring.read().unwrap();
            assert_eq!(Arc::as_ptr(&ring.entries[0]), first_ptr);
            assert!(matches!(ring.entries[0].event, EventName::Custom(_)));
            assert_eq!(
                ring.entries[0].frame.as_ref(),
                b"id: 3\nevent: custom\ndata: a\ndata: b\ndata: c\ndata: d\n\n"
            );
        }
    }

    #[test]
    fn scoped_publish_drops_recycled_on_end_terminal_and_oversized_frame() {
        let hub = SseHub::new(1, Duration::from_secs(60));
        let mut config = TopicOp::new(TopicOpKind::Configure, "recycle-bounds");
        config.replay_capacity = 1;
        hub.apply(config, Bytes::new());
        let topic = hub.scoped.topics.get("recycle-bounds").unwrap().clone();

        let big = Bytes::from(vec![b'a'; MAX_RECYCLED_FRAME_BYTES + 1]);
        hub.apply(TopicOp::new(TopicOpKind::Event, "recycle-bounds"), big);
        hub.apply(
            TopicOp::new(TopicOpKind::Event, "recycle-bounds"),
            Bytes::from_static(b"small"),
        );
        {
            let pub_state = topic.publish.lock().unwrap();
            let recycled = pub_state.recycled.as_ref().expect("slot recycled");
            assert!(recycled.frame.is_empty());
        }

        hub.apply(
            TopicOp::new(TopicOpKind::Event, "recycle-bounds"),
            Bytes::from_static(b"next"),
        );
        assert!(
            !topic
                .publish
                .lock()
                .unwrap()
                .recycled
                .as_ref()
                .expect("small slot recycled")
                .frame
                .is_empty()
        );

        hub.apply(
            TopicOp::new(TopicOpKind::End, "recycle-bounds"),
            Bytes::new(),
        );
        assert!(topic.closed.load(Ordering::Acquire));
        assert!(topic.publish.lock().unwrap().recycled.is_none());

        hub.apply(
            TopicOp::new(TopicOpKind::Event, "recycle-bounds"),
            Bytes::from_static(b"after-end"),
        );
        assert!(topic.publish.lock().unwrap().recycled.is_none());

        let mut term_cfg = TopicOp::new(TopicOpKind::Configure, "recycle-term");
        term_cfg.replay_capacity = 1;
        hub.apply(term_cfg, Bytes::new());
        let term_topic = hub.scoped.topics.get("recycle-term").unwrap().clone();
        hub.apply(
            TopicOp::new(TopicOpKind::Event, "recycle-term"),
            Bytes::from_static(b"first"),
        );
        hub.apply(
            TopicOp::new(TopicOpKind::Terminal, "recycle-term"),
            Bytes::from_static(b"done"),
        );
        assert!(term_topic.closed.load(Ordering::Acquire));
        assert!(term_topic.publish.lock().unwrap().recycled.is_none());
    }

    #[test]
    fn sse_topic_buffer_replays_events_after_last_event_id_with_ring_eviction() {
        let mut buffer = SseTopicBuffer::new(3);

        for seq in 1..=5_u64 {
            let ev = SseEvent::new(format!("msg-{seq}")).with_id(seq.to_string());
            buffer.push(ev);
        }

        assert_eq!(buffer.len(), 3);

        let replayed = buffer.replay_since("3");
        assert_eq!(replayed.len(), 2);
        assert_eq!(
            std::str::from_utf8(&replayed[0]).unwrap(),
            "id: 4\r\ndata: msg-4\r\n\r\n"
        );
        assert_eq!(
            std::str::from_utf8(&replayed[1]).unwrap(),
            "id: 5\r\ndata: msg-5\r\n\r\n"
        );
    }

    #[tokio::test]
    async fn sweep_removes_idle_public_topic() {
        let hub = SseHub::with_config(SseHubConfig {
            heartbeat_interval: Duration::from_secs(60),
            ..SseHubConfig::default()
        });
        drop(
            hub.try_subscribe_response_with_guard("public", None, None)
                .expect("subscribe"),
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(hub.topics.len(), 1);
        hub.sweep(Instant::now() + Duration::from_secs(7200));
        assert_eq!(hub.topics.len(), 0);
    }

    #[tokio::test]
    async fn attach_racing_idle_removal_keeps_subscriber_on_live_topic() {
        let hub = SseHub::with_config(SseHubConfig {
            heartbeat_interval: Duration::from_secs(60),
            ..SseHubConfig::default()
        });
        configure(&hub, "t");
        *hub.scoped.attach_hook.lock().unwrap() = Some(Box::new(|state: &ScopedState| {
            state.remove_if("t", |topic| topic.subscribers.load(Ordering::Acquire) == 0);
        }));
        let AttachOutcome::Stream(mut rx) = hub.attach(AttachRequest::new("t")) else {
            panic!("expected stream");
        };
        *hub.scoped.attach_hook.lock().unwrap() = None;
        let mut op = TopicOp::new(TopicOpKind::Event, "t");
        op.id = "1";
        hub.apply(op, Bytes::from_static(b"live"));
        let frame = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("subscriber receives the next event")
            .expect("stream open")
            .unwrap()
            .into_data()
            .unwrap();
        assert_eq!(&frame[..], b"id: 1\ndata: live\n\n");
        assert_eq!(hub.scoped_topic_count(), 1);
    }

    #[tokio::test]
    async fn lagged_subscriber_delivers_a_terminal_published_after_its_recovery_snapshot() {
        let hub = SseHub::with_config(SseHubConfig {
            heartbeat_interval: Duration::from_secs(60),
            subscriber_queue: 1,
            ..SseHubConfig::default()
        });
        configure(&hub, "t");
        let AttachOutcome::Stream(mut rx) = hub.attach(AttachRequest::new("t")) else {
            panic!("expected stream");
        };
        let publish = |id: &str, kind: TopicOpKind| {
            let mut op = TopicOp::new(kind, "t");
            op.id = id;
            hub.apply(op, Bytes::from_static(b"x"));
        };
        let ids: Vec<String> = (1..=41).map(|n| n.to_string()).collect();
        for id in &ids[..40] {
            publish(id, TopicOpKind::Event);
        }
        let mut frames = Vec::new();
        let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("subscriber sends from its recovery snapshot")
            .expect("stream open")
            .unwrap();
        frames.push(first.into_data().unwrap());
        publish(&ids[40], TopicOpKind::Terminal);
        while let Some(frame) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("stream ends after the terminal event")
        {
            frames.push(frame.unwrap().into_data().unwrap());
        }
        let expected: Vec<Bytes> = ids
            .iter()
            .map(|id| Bytes::from(format!("id: {id}\ndata: x\n\n")))
            .collect();
        assert_eq!(frames, expected);
    }

    #[test]
    fn publish_auto_seq_uses_stack_seq_id_and_replays_large_u64_values() {
        let hub = SseHub::new(8, Duration::from_secs(60));
        let first = hub.publish("updates", SseEvent::new("one"));
        let second = hub.publish("updates", SseEvent::new("two").with_event("tick"));
        assert_eq!(&first[..], b"id: 1\r\ndata: one\r\n\r\n");
        assert_eq!(&second[..], b"id: 2\r\nevent: tick\r\ndata: two\r\n\r\n");

        let channel = hub.topics.get("updates").expect("topic created");
        {
            let buffer = channel.buffer.read().unwrap();
            assert!(matches!(buffer.entries[0].0, EventId::Seq(_)));
            assert!(matches!(buffer.entries[1].0, EventId::Seq(_)));
            let replayed = buffer.replay_since("1");
            assert_eq!(replayed, vec![second]);
        }

        channel.next_seq.store(u64::MAX - 1, Ordering::Relaxed);
        drop(channel);

        let penult = hub.publish("updates", SseEvent::new("near-max"));
        let max_frame = hub.publish("updates", SseEvent::new("max"));
        let penult_id = (u64::MAX - 1).to_string();
        let max_id = u64::MAX.to_string();
        assert_eq!(
            std::str::from_utf8(&penult).unwrap(),
            format!("id: {penult_id}\r\ndata: near-max\r\n\r\n")
        );
        assert_eq!(
            std::str::from_utf8(&max_frame).unwrap(),
            format!("id: {max_id}\r\ndata: max\r\n\r\n")
        );

        let channel = hub.topics.get("updates").expect("topic retained");
        let buffer = channel.buffer.read().unwrap();
        let replayed = buffer.replay_since(&penult_id);
        assert_eq!(replayed, vec![max_frame]);
    }

    #[test]
    fn publish_custom_id_sanitizes_crlf_and_nul_on_wire_and_replay() {
        let hub = SseHub::new(8, Duration::from_secs(60));
        let first = hub.publish("sanitized", SseEvent::new("a").with_id("evt\r\n1\0x"));
        let second = hub.publish("sanitized", SseEvent::new("b").with_id("evt2"));
        assert_eq!(&first[..], b"id: evt1x\r\ndata: a\r\n\r\n");
        assert_eq!(&second[..], b"id: evt2\r\ndata: b\r\n\r\n");

        let channel = hub.topics.get("sanitized").expect("topic created");
        let buffer = channel.buffer.read().unwrap();
        assert!(matches!(buffer.entries[0].0, EventId::Custom(ref id) if id == "evt1x"));
        assert_eq!(buffer.replay_since("evt1x"), vec![second.clone()]);
        assert_eq!(buffer.replay_since("evt\r\n1\0x"), vec![second]);
    }

    #[tokio::test]
    async fn publish_returns_encoded_event_when_topic_map_is_full() {
        let hub = SseHub::with_config(SseHubConfig {
            max_topics: 1,
            heartbeat_interval: Duration::from_secs(60),
            ..SseHubConfig::default()
        });
        let _active = hub
            .try_subscribe_response_with_guard("occupied", None, None)
            .expect("subscribe");
        let fallback = hub.publish("overflow", SseEvent::new("payload").with_id("custom"));
        assert_eq!(&fallback[..], b"id: custom\r\ndata: payload\r\n\r\n");
        assert!(!hub.topics.contains_key("overflow"));
    }
}
