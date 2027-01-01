//! Slab-based O(1) correlation table for request/response matching.
//!
//! Each in-flight request gets a slot in the slab. The correlation ID embeds
//! the shard index (lower 8 bits), slot index (middle 24 bits), and a generation
//! counter (upper 32 bits) to prevent ABA problems when slots are reused without
//! truncating generation bits.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use tracing::debug;
use vertebra_core::buffer::CacheLine;

use crate::body::PendingResponse;

pub(super) const CORRELATION_SHARDS: usize = 8;
pub(super) const CORRELATION_SHARD_MASK: usize = CORRELATION_SHARDS - 1;
pub(super) type ClosedAndExpired = (
    Vec<(CorrelationId, u32)>,
    Vec<(oneshot::Sender<PendingResponse>, u32)>,
);

/// Packed 64-bit correlation identifier encoding shard (8 bits), slot index (24 bits),
/// and generation counter (32 bits).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CorrelationId(u64);

impl CorrelationId {
    /// Maximum supported slot index fitting within 24 bits.
    pub const MAX_SLOT: u32 = 0x00FF_FFFF;

    /// Encode shard (8 bits), slot (24 bits), and generation (32 bits) into a 64-bit ID.
    #[inline]
    pub const fn encode(shard: u8, slot: u32, generation: u32) -> Self {
        debug_assert!(slot <= Self::MAX_SLOT);
        let raw =
            ((generation as u64) << 32) | (((slot & Self::MAX_SLOT) as u64) << 8) | (shard as u64);
        Self(raw)
    }

    /// Construct a `CorrelationId` directly from a raw 64-bit value.
    #[inline]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    /// Extract the underlying raw 64-bit integer.
    #[inline]
    pub const fn raw(self) -> u64 {
        self.0
    }

    /// Extract the 8-bit shard index.
    #[inline]
    pub const fn shard(self) -> usize {
        (self.0 & 0xFF) as usize
    }

    /// Extract the 24-bit slot index.
    #[inline]
    pub const fn slot(self) -> usize {
        ((self.0 >> 8) & (Self::MAX_SLOT as u64)) as usize
    }

    /// Extract the 32-bit generation counter.
    #[inline]
    pub const fn generation(self) -> u32 {
        (self.0 >> 32) as u32
    }
}

/// Entry in the correlation slab.
struct CorrelationEntry {
    reply: oneshot::Sender<PendingResponse>,
    created_at: Instant,
    worker_id: u32,
}

/// O(1) correlation table using a pre-allocated slab with generation counters.
pub struct InFlightRequests {
    slots: Vec<Option<CorrelationEntry>>,
    free_list: Vec<u32>,
    generations: Vec<u32>,
    capacity: usize,
}

impl InFlightRequests {
    /// Create a new slab with the given capacity.
    pub fn new(capacity: usize) -> Self {
        assert!(capacity <= (CorrelationId::MAX_SLOT as usize) + 1);
        let free_list: Vec<u32> = (0..capacity as u32).rev().collect();
        Self {
            slots: (0..capacity).map(|_| None).collect(),
            free_list,
            generations: vec![0; capacity],
            capacity,
        }
    }

    /// Insert a reply channel using a caller-supplied timestamp to amortize `Instant::now()` across a batch.
    #[inline]
    pub fn insert_with_now(
        &mut self,
        shard: u8,
        reply: oneshot::Sender<PendingResponse>,
        worker_id: u32,
        now: Instant,
    ) -> Option<CorrelationId> {
        let index = self.free_list.pop()? as usize;
        self.generations[index] = self.generations[index].wrapping_add(1);
        let generation = self.generations[index];

        self.slots[index] = Some(CorrelationEntry {
            reply,
            created_at: now,
            worker_id,
        });

        Some(CorrelationId::encode(shard, index as u32, generation))
    }

    /// Insert a reply channel and return a correlation ID preserving 32-bit generation.
    #[inline]
    pub fn insert(
        &mut self,
        shard: u8,
        reply: oneshot::Sender<PendingResponse>,
        worker_id: u32,
    ) -> Option<CorrelationId> {
        self.insert_with_now(shard, reply, worker_id, Instant::now())
    }

    /// Pop a matching reply sender and target worker ID from the slab so the caller can invoke `send` outside locks.
    #[inline]
    pub fn take_completed_with_worker(
        &mut self,
        id: CorrelationId,
    ) -> Option<(oneshot::Sender<PendingResponse>, u32)> {
        let index = id.slot();
        let expected_gen = id.generation();

        if index >= self.capacity || self.generations[index] != expected_gen {
            return None;
        }

        let entry = self.slots[index].take()?;
        self.free_list.push(index as u32);
        Some((entry.reply, entry.worker_id))
    }

    /// Pop a matching reply sender from the slab so the caller can invoke `send` outside locks.
    #[inline]
    pub fn take_completed(
        &mut self,
        id: CorrelationId,
    ) -> Option<oneshot::Sender<PendingResponse>> {
        self.take_completed_with_worker(id).map(|(reply, _)| reply)
    }

    /// Check whether `id` is still pending before its first response frame.
    ///
    /// Returns `Some((true, worker_id))` when the caller is still waiting,
    /// `Some((false, worker_id))` when the receiver dropped (and reclaims the slot),
    /// or `None` when `id` is not present.
    #[inline]
    pub fn probe_pending(&mut self, id: CorrelationId) -> Option<(bool, u32)> {
        let index = id.slot();
        let expected_gen = id.generation();
        if index >= self.capacity || self.generations[index] != expected_gen {
            return None;
        }
        let worker_id = {
            let entry = self.slots[index].as_ref()?;
            if !entry.reply.is_closed() {
                return Some((true, entry.worker_id));
            }
            entry.worker_id
        };
        let _ = self.slots[index].take();
        self.free_list.push(index as u32);
        Some((false, worker_id))
    }

    /// Reclaim pending entries whose reply receiver has already been dropped.
    pub fn take_closed_with_worker(&mut self, shard: u8) -> Vec<(CorrelationId, u32)> {
        let mut remaining = self.in_flight();
        let mut closed = Vec::new();
        if remaining == 0 {
            return closed;
        }
        for index in 0..self.capacity {
            let Some(entry) = &self.slots[index] else {
                continue;
            };
            remaining -= 1;
            if entry.reply.is_closed()
                && let Some(entry) = self.slots[index].take()
            {
                let cid = CorrelationId::encode(shard, index as u32, self.generations[index]);
                self.free_list.push(index as u32);
                closed.push((cid, entry.worker_id));
            }
            if remaining == 0 {
                break;
            }
        }
        closed
    }

    /// Reclaim both closed-receiver and expired entries in a single scan using one `now`.
    pub(super) fn take_closed_and_expired_with_worker(
        &mut self,
        shard: u8,
        now: Instant,
        timeout: Duration,
    ) -> ClosedAndExpired {
        let mut remaining = self.in_flight();
        let mut closed = Vec::new();
        let mut expired = Vec::new();
        if remaining == 0 {
            return (closed, expired);
        }
        for index in 0..self.capacity {
            let Some(entry) = &self.slots[index] else {
                continue;
            };
            remaining -= 1;
            let is_closed = entry.reply.is_closed();
            let is_expired = !is_closed && now.duration_since(entry.created_at) >= timeout;
            if (is_closed || is_expired)
                && let Some(entry) = self.slots[index].take()
            {
                self.free_list.push(index as u32);
                if is_closed {
                    let cid = CorrelationId::encode(shard, index as u32, self.generations[index]);
                    closed.push((cid, entry.worker_id));
                } else {
                    expired.push((entry.reply, entry.worker_id));
                }
            }
            if remaining == 0 {
                break;
            }
        }
        (closed, expired)
    }

    /// Complete a correlation by sending the response through the oneshot.
    pub fn complete(&mut self, id: CorrelationId, response: PendingResponse) -> bool {
        if let Some(reply) = self.take_completed(id) {
            let _ = reply.send(response);
            true
        } else {
            false
        }
    }

    /// Remove and return expired `(reply, worker_id)` pairs older than `timeout`.
    pub fn take_expired_with_worker(
        &mut self,
        timeout: Duration,
    ) -> Vec<(oneshot::Sender<PendingResponse>, u32)> {
        if self.in_flight() == 0 {
            return Vec::new();
        }
        self.take_expired_with_worker_at(Instant::now(), timeout)
    }

    pub(super) fn take_expired_with_worker_at(
        &mut self,
        now: Instant,
        timeout: Duration,
    ) -> Vec<(oneshot::Sender<PendingResponse>, u32)> {
        let mut remaining = self.in_flight();
        let mut expired = Vec::new();
        if remaining == 0 {
            return expired;
        }
        for index in 0..self.capacity {
            let Some(entry) = &self.slots[index] else {
                continue;
            };
            remaining -= 1;
            if now.duration_since(entry.created_at) >= timeout
                && let Some(entry) = self.slots[index].take()
            {
                self.free_list.push(index as u32);
                expired.push((entry.reply, entry.worker_id));
            }
            if remaining == 0 {
                break;
            }
        }
        expired
    }

    /// Remove and return expired reply senders older than `timeout`.
    pub fn take_expired(&mut self, timeout: Duration) -> Vec<oneshot::Sender<PendingResponse>> {
        self.take_expired_with_worker(timeout)
            .into_iter()
            .map(|(reply, _)| reply)
            .collect()
    }

    /// Sweep for expired entries older than `timeout`.
    pub fn sweep_expired(&mut self, timeout: Duration) -> usize {
        let expired = self.take_expired(timeout);
        let count = expired.len();
        for reply in expired {
            let _ = reply.send(PendingResponse {
                status: 504,
                headers_mp: bytes::Bytes::new(),
                body: bytes::Bytes::from_static(b"Gateway Timeout"),
                stream_rx: None,
            });
        }
        count
    }

    /// Remove and return reply senders targeting a specific dead worker.
    pub fn take_for_worker(
        &mut self,
        dead_worker_id: u32,
    ) -> Vec<oneshot::Sender<PendingResponse>> {
        let mut remaining = self.in_flight();
        let mut targets = Vec::new();
        if remaining == 0 {
            return targets;
        }
        for index in 0..self.capacity {
            let Some(entry) = &self.slots[index] else {
                continue;
            };
            remaining -= 1;
            if entry.worker_id == dead_worker_id
                && let Some(entry) = self.slots[index].take()
            {
                self.free_list.push(index as u32);
                targets.push(entry.reply);
            }
            if remaining == 0 {
                break;
            }
        }
        targets
    }

    /// Number of active in-flight requests.
    pub fn in_flight(&self) -> usize {
        self.capacity - self.free_list.len()
    }

    /// Total capacity of the slab.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Set generation for testing generation wraps and high-bit preservation.
    #[doc(hidden)]
    pub fn set_generation(&mut self, slot: usize, generation: u32) {
        if slot < self.capacity {
            self.generations[slot] = generation;
        }
    }
}

/// Eight-shard O(1) correlation table shared by embedded bridge and SHM dispatchers.
pub(super) struct CorrelationTable {
    pub(super) shards: [CacheLine<Mutex<InFlightRequests>>; CORRELATION_SHARDS],
    pub(super) next_batch: AtomicUsize,
    pub(super) active_requests: CacheLine<AtomicUsize>,
}

impl CorrelationTable {
    pub(super) fn new(per_shard_capacity: usize) -> Self {
        Self {
            shards: std::array::from_fn(|_| {
                CacheLine::new(Mutex::new(InFlightRequests::new(per_shard_capacity)))
            }),
            next_batch: AtomicUsize::new(0),
            active_requests: CacheLine::new(AtomicUsize::new(0)),
        }
    }

    #[inline]
    pub(super) fn in_flight(&self, ordering: Ordering) -> usize {
        self.active_requests.0.load(ordering)
    }

    #[inline]
    pub(super) fn add_active(&self, count: usize, ordering: Ordering) {
        if count > 0 {
            self.active_requests.0.fetch_add(count, ordering);
        }
    }

    #[inline]
    pub(super) fn sub_active(&self, count: usize) {
        if count > 0 {
            let prev = self.active_requests.0.fetch_sub(count, Ordering::Release);
            debug_assert!(
                prev >= count,
                "active_requests underflow: prev={prev}, count={count}"
            );
        }
    }

    #[inline]
    pub(super) fn take_completed_with_hook(
        &self,
        correlation_id: u64,
        on_taken_locked: impl FnOnce(u32),
    ) -> Option<(oneshot::Sender<PendingResponse>, u32)> {
        let cid = CorrelationId::from_raw(correlation_id);
        let shard_idx = cid.shard() & CORRELATION_SHARD_MASK;
        let completed = {
            let mut slab = self.shards[shard_idx]
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let completed = slab.take_completed_with_worker(cid);
            if let Some((_, worker_id)) = &completed {
                on_taken_locked(*worker_id);
            }
            completed
        };
        if completed.is_some() {
            self.sub_active(1);
        }
        completed
    }

    #[inline]
    pub(super) fn complete(&self, correlation_id: u64, response: PendingResponse) -> bool {
        if let Some((tx, _)) = self.take_completed_with_hook(correlation_id, |_| {}) {
            tx.send(response).is_ok()
        } else {
            false
        }
    }

    #[inline]
    pub(super) fn cancel_correlation(&self, correlation_id: u64) -> Option<u32> {
        let (tx, worker_id) = self.take_completed_with_hook(correlation_id, |_| {})?;
        drop(tx);
        Some(worker_id)
    }

    #[inline]
    fn drain_shard_bucket(
        &self,
        shard_idx: usize,
        items: impl IntoIterator<Item = (CorrelationId, PendingResponse)>,
        ready: &mut Vec<(oneshot::Sender<PendingResponse>, PendingResponse, u32)>,
        on_flush: &mut impl FnMut(&mut Vec<(oneshot::Sender<PendingResponse>, PendingResponse, u32)>),
    ) {
        ready.clear();
        {
            let mut slab = self.shards[shard_idx]
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for (cid, resp) in items {
                if let Some((tx, worker_id)) = slab.take_completed_with_worker(cid) {
                    ready.push((tx, resp, worker_id));
                } else {
                    debug!(
                        id = cid.raw(),
                        shard = shard_idx,
                        "no pending request for correlation ID"
                    );
                }
            }
        }
        if !ready.is_empty() {
            self.sub_active(ready.len());
            on_flush(ready);
        }
    }

    #[inline]
    pub(super) fn complete_many_inner<T, FId, FResp, FOne, FFlush>(
        &self,
        responses: &mut Vec<T>,
        get_id: FId,
        into_resp: FResp,
        mut on_one: FOne,
        mut on_flush: FFlush,
    ) where
        FId: Fn(&T) -> u64,
        FResp: Fn(T) -> PendingResponse,
        FOne: FnMut(oneshot::Sender<PendingResponse>, PendingResponse, u32),
        FFlush: FnMut(&mut Vec<(oneshot::Sender<PendingResponse>, PendingResponse, u32)>),
    {
        if responses.is_empty() {
            return;
        }
        if responses.len() == 1 {
            if let Some(item) = responses.pop() {
                let raw_id = get_id(&item);
                let resp = into_resp(item);
                if let Some((tx, worker_id)) = self.take_completed_with_hook(raw_id, |_| {}) {
                    on_one(tx, resp, worker_id);
                } else {
                    debug!(id = raw_id, "no pending request for correlation ID");
                }
            }
            return;
        }

        let first_shard =
            CorrelationId::from_raw(get_id(&responses[0])).shard() & CORRELATION_SHARD_MASK;
        let all_same_shard = responses[1..].iter().all(|item| {
            (CorrelationId::from_raw(get_id(item)).shard() & CORRELATION_SHARD_MASK) == first_shard
        });
        COMPLETE_MANY_SCRATCH.with(|cell| {
            let mut scratch_guard = cell.try_borrow_mut().ok();
            let mut fallback;
            let scratch = match scratch_guard.as_deref_mut() {
                Some(s) => s,
                None => {
                    fallback = CompleteManyScratch::default();
                    &mut fallback
                }
            };
            if all_same_shard {
                self.drain_shard_bucket(
                    first_shard,
                    responses
                        .drain(..)
                        .map(|item| (CorrelationId::from_raw(get_id(&item)), into_resp(item))),
                    &mut scratch.ready,
                    &mut on_flush,
                );
                scratch.trim();
                return;
            }

            for item in responses.drain(..) {
                let cid = CorrelationId::from_raw(get_id(&item));
                scratch.buckets[cid.shard() & CORRELATION_SHARD_MASK].push((cid, into_resp(item)));
            }

            for (shard_idx, bucket) in scratch.buckets.iter_mut().enumerate() {
                if !bucket.is_empty() {
                    self.drain_shard_bucket(
                        shard_idx,
                        bucket.drain(..),
                        &mut scratch.ready,
                        &mut on_flush,
                    );
                }
            }
            scratch.trim();
        });
    }

    pub(super) fn sweep_expired(
        &self,
        timeout: Duration,
        mut on_expired: impl FnMut(Vec<(oneshot::Sender<PendingResponse>, u32)>),
    ) -> usize {
        if self.active_requests.0.load(Ordering::Acquire) == 0 {
            return 0;
        }
        let now = Instant::now();
        let mut total = 0usize;
        for shard in &self.shards {
            let expired = {
                let mut slab = shard.lock().unwrap_or_else(PoisonError::into_inner);
                slab.take_expired_with_worker_at(now, timeout)
            };
            if !expired.is_empty() {
                total += expired.len();
                self.sub_active(expired.len());
                on_expired(expired);
            }
        }
        total
    }

    pub(super) fn sweep_closed_and_expired(
        &self,
        timeout: Duration,
        mut on_shard: impl FnMut(
            Vec<(CorrelationId, u32)>,
            Vec<(oneshot::Sender<PendingResponse>, u32)>,
        ),
    ) -> usize {
        if self.active_requests.0.load(Ordering::Acquire) == 0 {
            return 0;
        }
        let now = Instant::now();
        let mut total_expired = 0usize;
        for (shard_idx, shard) in self.shards.iter().enumerate() {
            let (closed, expired) = {
                let mut slab = shard.lock().unwrap_or_else(PoisonError::into_inner);
                slab.take_closed_and_expired_with_worker(shard_idx as u8, now, timeout)
            };
            let removed = closed.len() + expired.len();
            if removed > 0 {
                total_expired += expired.len();
                self.sub_active(removed);
                on_shard(closed, expired);
            }
        }
        total_expired
    }
}

struct CompleteManyScratch {
    ready: Vec<(oneshot::Sender<PendingResponse>, PendingResponse, u32)>,
    buckets: [Vec<(CorrelationId, PendingResponse)>; CORRELATION_SHARDS],
}

impl Default for CompleteManyScratch {
    fn default() -> Self {
        Self {
            ready: Vec::new(),
            buckets: std::array::from_fn(|_| Vec::new()),
        }
    }
}

impl CompleteManyScratch {
    fn trim(&mut self) {
        self.ready.clear();
        if self.ready.capacity() > 4096 {
            self.ready.shrink_to(256);
        }
        for bucket in &mut self.buckets {
            bucket.clear();
            if bucket.capacity() > 4096 {
                bucket.shrink_to(256);
            }
        }
    }
}

thread_local! {
    static COMPLETE_MANY_SCRATCH: std::cell::RefCell<CompleteManyScratch> =
        std::cell::RefCell::new(CompleteManyScratch::default());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_slab_is_empty() {
        let slab = InFlightRequests::new(1024);
        assert_eq!(slab.in_flight(), 0);
        assert_eq!(slab.capacity(), 1024);
    }

    #[test]
    fn insert_and_complete_round_trip() {
        let mut slab = InFlightRequests::new(64);
        let (tx, mut rx) = oneshot::channel();

        let id = slab.insert(0, tx, 0).expect("should insert");
        assert_eq!(slab.in_flight(), 1);

        let completed = slab.complete(
            id,
            PendingResponse {
                status: 200,
                headers_mp: bytes::Bytes::new(),
                body: bytes::Bytes::from_static(b"ok"),
                stream_rx: None,
            },
        );
        assert!(completed);
        assert_eq!(slab.in_flight(), 0);

        let resp = rx.try_recv().expect("should receive response");
        assert_eq!(resp.status, 200);
    }

    #[test]
    fn insert_1000_complete_random_order() {
        let mut slab = InFlightRequests::new(2048);
        let mut ids_and_rxs = Vec::new();

        for i in 0..1000u64 {
            let (tx, rx) = oneshot::channel();
            let id = slab
                .insert((i % 4) as u8, tx, (i % 4) as u32)
                .expect("should insert");
            ids_and_rxs.push((id, rx));
        }
        assert_eq!(slab.in_flight(), 1000);

        // Complete in reverse order
        for (id, mut rx) in ids_and_rxs.into_iter().rev() {
            slab.complete(
                id,
                PendingResponse {
                    status: 200,
                    headers_mp: bytes::Bytes::new(),
                    body: bytes::Bytes::from_static(b"ok"),
                    stream_rx: None,
                },
            );
            let resp = rx.try_recv().expect("should receive");
            assert_eq!(resp.status, 200);
        }
        assert_eq!(slab.in_flight(), 0);
    }

    #[test]
    fn generation_prevents_aba() {
        let mut slab = InFlightRequests::new(4);
        let (tx1, _rx1) = oneshot::channel();
        let id1 = slab.insert(0, tx1, 0).expect("insert");

        // Complete the first entry
        slab.complete(
            id1,
            PendingResponse {
                status: 200,
                headers_mp: bytes::Bytes::new(),
                body: bytes::Bytes::from_static(b"ok"),
                stream_rx: None,
            },
        );

        // Insert a new entry in the same slot
        let (tx2, _rx2) = oneshot::channel();
        let id2 = slab.insert(0, tx2, 0).expect("insert");

        // id1 and id2 have different generations
        assert_ne!(id1, id2);
        assert_eq!(id1.slot(), id2.slot());
        assert_ne!(id1.generation(), id2.generation());

        // Completing with the OLD id should fail
        let stale_complete = slab.complete(
            id1,
            PendingResponse {
                status: 500,
                headers_mp: bytes::Bytes::new(),
                body: bytes::Bytes::from_static(b"stale"),
                stream_rx: None,
            },
        );
        assert!(!stale_complete, "stale ID should not complete");
        assert_eq!(slab.in_flight(), 1, "entry should still be in-flight");
    }

    #[test]
    fn capacity_exhaustion() {
        let mut slab = InFlightRequests::new(2);
        let (tx1, _rx1) = oneshot::channel();
        let (tx2, _rx2) = oneshot::channel();
        let (tx3, _rx3) = oneshot::channel();

        assert!(slab.insert(0, tx1, 0).is_some());
        assert!(slab.insert(0, tx2, 0).is_some());
        assert!(slab.insert(0, tx3, 0).is_none(), "should be full");
    }

    #[test]
    fn complete_invalid_id() {
        let mut slab = InFlightRequests::new(4);
        let result = slab.complete(
            CorrelationId::from_raw(9999),
            PendingResponse {
                status: 200,
                headers_mp: bytes::Bytes::new(),
                body: bytes::Bytes::from_static(b"ok"),
                stream_rx: None,
            },
        );
        assert!(!result);
    }

    #[test]
    fn insert_with_now_records_batch_timestamp_for_expiry() {
        let mut slab = InFlightRequests::new(4);
        let now = Instant::now();
        let (old_now, fresh_now, timeout) =
            if let Some(past) = now.checked_sub(Duration::from_secs(10)) {
                (past, now, Duration::from_secs(5))
            } else {
                std::thread::sleep(Duration::from_millis(25));
                (now, Instant::now(), Duration::from_millis(10))
            };
        let (tx1, _rx1) = oneshot::channel();
        let (tx2, _rx2) = oneshot::channel();

        let cid1 = slab
            .insert_with_now(1, tx1, 7, old_now)
            .expect("insert old");
        let cid2 = slab
            .insert_with_now(1, tx2, 9, fresh_now)
            .expect("insert fresh");
        assert_eq!(cid1.shard(), 1);
        assert_eq!(cid2.shard(), 1);

        let expired = slab.take_expired_with_worker(timeout);
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].1, 7);
        assert_eq!(slab.in_flight(), 1);
        assert!(slab.take_completed(cid2).is_some());
        assert_eq!(slab.in_flight(), 0);
    }

    #[test]
    fn take_for_worker_reclaims_only_dead_worker_entries() {
        let mut slab = InFlightRequests::new(64);

        // Insert entries for workers 0, 1, 2
        for w in 0..3u32 {
            for _ in 0..5 {
                let (tx, _rx) = oneshot::channel();
                slab.insert(w as u8, tx, w).expect("insert");
            }
        }
        assert_eq!(slab.in_flight(), 15);

        assert_eq!(slab.take_for_worker(1).len(), 5);
        assert_eq!(slab.in_flight(), 10);
    }

    #[test]
    fn sweep_expired() {
        let mut slab = InFlightRequests::new(64);
        let (tx, _rx) = oneshot::channel();
        slab.insert(0, tx, 0).expect("insert");

        let expired = slab.sweep_expired(Duration::ZERO);
        assert_eq!(expired, 1);
        assert_eq!(slab.in_flight(), 0);
    }

    #[test]
    fn probe_pending_tracks_receiver_liveness_and_reclaims_closed() {
        let mut slab = InFlightRequests::new(4);
        let (tx, rx) = oneshot::channel();
        let id = slab.insert(0, tx, 3).expect("insert");
        assert_eq!(slab.probe_pending(id), Some((true, 3)));
        assert_eq!(slab.in_flight(), 1);

        drop(rx);
        assert_eq!(slab.probe_pending(id), Some((false, 3)));
        assert_eq!(slab.in_flight(), 0);
        assert_eq!(slab.probe_pending(id), None);
    }

    #[test]
    fn take_closed_with_worker_reclaims_only_dropped_receivers() {
        let mut slab = InFlightRequests::new(4);
        let (tx_open, _rx_open) = oneshot::channel();
        let (tx_closed, rx_closed) = oneshot::channel();
        let _id_open = slab.insert(2, tx_open, 1).expect("insert");
        let id_closed = slab.insert(2, tx_closed, 4).expect("insert");
        drop(rx_closed);

        let closed = slab.take_closed_with_worker(2);
        assert_eq!(closed, vec![(id_closed, 4)]);
        assert_eq!(slab.in_flight(), 1);
    }
}
