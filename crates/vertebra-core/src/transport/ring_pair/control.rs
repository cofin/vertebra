use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::RingPairError;
use crate::channel::ChannelError;
use crate::shm::ShmRegion;

/// Capacity of the per-worker closed-stream ring, in request ids.
pub const CLOSED_STREAM_RING_CAPACITY: usize = 1024;

const CLOSED_STREAM_HEADER_BYTES: usize = 128;
const CLOSED_STREAM_TAIL_OFFSET: usize = 64;
const CLOSED_STREAM_RING_BYTES: usize =
    CLOSED_STREAM_HEADER_BYTES + CLOSED_STREAM_RING_CAPACITY * std::mem::size_of::<u64>();

/// Byte offset of the closed-stream ring inside the request ring's shared region.
const fn closed_stream_offset(request_layout_size: usize) -> usize {
    request_layout_size.next_multiple_of(CLOSED_STREAM_HEADER_BYTES)
}

/// Total request-region size: the request ring layout, closed-stream ring, and stream-credit ring.
pub(super) const fn request_region_size(request_layout_size: usize) -> usize {
    stream_credit_offset(request_layout_size) + STREAM_CREDIT_RING_BYTES
}

/// Single-producer single-consumer ring of closed response-stream request ids.
///
/// The supervisor pushes the id of every response stream whose client went away; the
/// worker drains them so producers stop writing. It lives after the request ring layout
/// in the same shared region, so it needs no extra descriptor or environment variable.
/// The head counter sits at offset `0`, the tail counter at offset `64`, and ids follow
/// at offset `128`.
pub struct ClosedStreamRing {
    region: Arc<ShmRegion>,
    offset: usize,
    drain_lock: Mutex<()>,
}

impl ClosedStreamRing {
    pub(super) fn new(
        region: Arc<ShmRegion>,
        request_layout_size: usize,
    ) -> Result<Self, RingPairError> {
        let offset = closed_stream_offset(request_layout_size);
        if region.len() < offset + CLOSED_STREAM_RING_BYTES {
            return Err(RingPairError::Channel(ChannelError::InvalidLayout));
        }
        Ok(Self {
            region,
            offset,
            drain_lock: Mutex::new(()),
        })
    }

    #[inline]
    fn counter(&self, at: usize) -> &AtomicU64 {
        // SAFETY: `new` verified the region covers `offset + CLOSED_STREAM_RING_BYTES`;
        // `offset` is a multiple of 64 and `at` is a multiple of 8, so the pointer is aligned
        // for `AtomicU64`, and the mapping outlives `self` through the held `Arc<ShmRegion>`.
        unsafe { &*(self.region.as_ptr().add(self.offset + at) as *const AtomicU64) }
    }

    #[inline]
    fn slot(&self, index: u64) -> &AtomicU64 {
        let slot = (index as usize) % CLOSED_STREAM_RING_CAPACITY;
        self.counter(CLOSED_STREAM_HEADER_BYTES + slot * std::mem::size_of::<u64>())
    }

    /// Append `request_id`; returns `false` when the ring is full. One producer at a time.
    pub fn push(&self, request_id: u64) -> bool {
        let tail = self
            .counter(CLOSED_STREAM_TAIL_OFFSET)
            .load(Ordering::Relaxed);
        let head = self.counter(0).load(Ordering::Acquire);
        if tail.wrapping_sub(head) >= CLOSED_STREAM_RING_CAPACITY as u64 {
            return false;
        }
        self.slot(tail).store(request_id, Ordering::Relaxed);
        self.counter(CLOSED_STREAM_TAIL_OFFSET)
            .store(tail.wrapping_add(1), Ordering::Release);
        true
    }

    /// Move every queued id into `into`, oldest first. Serialized across concurrent callers.
    pub fn drain(&self, into: &mut Vec<u64>) {
        let _guard = self
            .drain_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let head = self.counter(0).load(Ordering::Relaxed);
        let tail = self
            .counter(CLOSED_STREAM_TAIL_OFFSET)
            .load(Ordering::Acquire);
        if head == tail {
            return;
        }
        let count = tail
            .wrapping_sub(head)
            .min(CLOSED_STREAM_RING_CAPACITY as u64);
        into.reserve(count as usize);
        for offset in 0..count {
            into.push(self.slot(head.wrapping_add(offset)).load(Ordering::Relaxed));
        }
        self.counter(0).store(tail, Ordering::Release);
    }

    /// Return `true` when no id is queued.
    pub fn is_empty(&self) -> bool {
        self.counter(0).load(Ordering::Acquire)
            == self
                .counter(CLOSED_STREAM_TAIL_OFFSET)
                .load(Ordering::Acquire)
    }

    pub(super) fn reset(&self) {
        let _guard = self
            .drain_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.counter(0).store(0, Ordering::Release);
        self.counter(CLOSED_STREAM_TAIL_OFFSET)
            .store(0, Ordering::Release);
    }
}

/// Capacity of the per-worker stream-credit ring, in `(request_id, credits)` grants.
pub const STREAM_CREDIT_RING_CAPACITY: usize = 2048;

const STREAM_CREDIT_HEADER_BYTES: usize = 384;
const STREAM_CREDIT_TAIL_OFFSET: usize = 128;
const STREAM_CREDIT_SLEEPING_OFFSET: usize = 256;
const STREAM_CREDIT_QUEUE_DEPTH_OFFSET: usize = 320;
const STREAM_CREDIT_SLOT_BYTES: usize = 2 * std::mem::size_of::<u64>();
const STREAM_CREDIT_RING_BYTES: usize =
    STREAM_CREDIT_HEADER_BYTES + STREAM_CREDIT_RING_CAPACITY * STREAM_CREDIT_SLOT_BYTES;

/// Byte offset of the stream-credit ring inside the request ring's shared region.
const fn stream_credit_offset(request_layout_size: usize) -> usize {
    (closed_stream_offset(request_layout_size) + CLOSED_STREAM_RING_BYTES).next_multiple_of(128)
}

/// Single-producer single-consumer ring of per-stream flow-control credit grants
/// plus shared control-plane state (`control_sleeping` and configured `stream_queue_depth`).
///
/// The supervisor pushes `(request_id, credits)` grants as HTTP clients drain buffered
/// response frames; the worker's control watcher drains them and wakes paused stream
/// producers. Lives after `ClosedStreamRing` inside `req_region`.
pub struct StreamCreditRing {
    region: Arc<ShmRegion>,
    offset: usize,
    drain_lock: Mutex<()>,
}

impl StreamCreditRing {
    pub(super) fn new(
        region: Arc<ShmRegion>,
        request_layout_size: usize,
    ) -> Result<Self, RingPairError> {
        let offset = stream_credit_offset(request_layout_size);
        if region.len() < offset + STREAM_CREDIT_RING_BYTES {
            return Err(RingPairError::Channel(ChannelError::InvalidLayout));
        }
        Ok(Self {
            region,
            offset,
            drain_lock: Mutex::new(()),
        })
    }

    #[inline]
    fn counter64(&self, at: usize) -> &AtomicU64 {
        // SAFETY: `new` verified the region covers `offset + STREAM_CREDIT_RING_BYTES`;
        // `offset` and `at` are multiples of 8, so the pointer is aligned for `AtomicU64`,
        // and the mapping outlives `self` through the held `Arc<ShmRegion>`.
        unsafe { &*(self.region.as_ptr().add(self.offset + at) as *const AtomicU64) }
    }

    #[inline]
    fn counter32(&self, at: usize) -> &AtomicU32 {
        // SAFETY: `new` verified the region covers `offset + STREAM_CREDIT_RING_BYTES`;
        // `offset` and `at` are multiples of 64, so the pointer is aligned for `AtomicU32`,
        // and the mapping outlives `self` through the held `Arc<ShmRegion>`.
        unsafe { &*(self.region.as_ptr().add(self.offset + at) as *const AtomicU32) }
    }

    #[inline]
    fn slot(&self, index: u64) -> (&AtomicU64, &AtomicU64) {
        let slot = (index as usize) % STREAM_CREDIT_RING_CAPACITY;
        let base = STREAM_CREDIT_HEADER_BYTES + slot * STREAM_CREDIT_SLOT_BYTES;
        (
            self.counter64(base),
            self.counter64(base + std::mem::size_of::<u64>()),
        )
    }

    /// Append `(request_id, credits)`; returns `false` when the ring is full. One producer at a time.
    pub fn push(&self, request_id: u64, credits: u64) -> bool {
        if credits == 0 {
            return true;
        }
        let tail = self
            .counter64(STREAM_CREDIT_TAIL_OFFSET)
            .load(Ordering::Relaxed);
        let head = self.counter64(0).load(Ordering::Acquire);
        if tail.wrapping_sub(head) >= STREAM_CREDIT_RING_CAPACITY as u64 {
            return false;
        }
        let (id_slot, credit_slot) = self.slot(tail);
        id_slot.store(request_id, Ordering::Relaxed);
        credit_slot.store(credits, Ordering::Relaxed);
        self.counter64(STREAM_CREDIT_TAIL_OFFSET)
            .store(tail.wrapping_add(1), Ordering::Release);
        true
    }

    /// Move every queued `(request_id, credits)` pair into `into`, oldest first.
    /// Serialized across concurrent callers.
    pub fn drain(&self, into: &mut Vec<(u64, u64)>) {
        let _guard = self
            .drain_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let head = self.counter64(0).load(Ordering::Relaxed);
        let tail = self
            .counter64(STREAM_CREDIT_TAIL_OFFSET)
            .load(Ordering::Acquire);
        if head == tail {
            return;
        }
        let count = tail
            .wrapping_sub(head)
            .min(STREAM_CREDIT_RING_CAPACITY as u64);
        into.reserve(count as usize);
        for offset in 0..count {
            let (id_slot, credit_slot) = self.slot(head.wrapping_add(offset));
            into.push((
                id_slot.load(Ordering::Relaxed),
                credit_slot.load(Ordering::Relaxed),
            ));
        }
        self.counter64(0).store(tail, Ordering::Release);
    }

    /// Return `true` when no credit grant is queued.
    pub fn is_empty(&self) -> bool {
        self.counter64(0).load(Ordering::Acquire)
            == self
                .counter64(STREAM_CREDIT_TAIL_OFFSET)
                .load(Ordering::Acquire)
    }

    /// Configure the per-stream staging queue depth communicated to the worker.
    pub fn set_stream_queue_depth(&self, depth: usize) {
        let clamped = u32::try_from(depth.max(1)).unwrap_or(u32::MAX);
        self.counter32(STREAM_CREDIT_QUEUE_DEPTH_OFFSET)
            .store(clamped, Ordering::Release);
    }

    /// Read the configured per-stream staging queue depth (defaults to 64 if unset).
    pub fn stream_queue_depth(&self) -> usize {
        let val = self
            .counter32(STREAM_CREDIT_QUEUE_DEPTH_OFFSET)
            .load(Ordering::Acquire);
        if val == 0 { 64 } else { val as usize }
    }

    #[inline]
    pub(super) fn set_sleeping(&self, sleeping: bool) {
        self.counter32(STREAM_CREDIT_SLEEPING_OFFSET)
            .store(u32::from(sleeping), Ordering::Release);
    }

    #[inline]
    pub(super) fn is_sleeping(&self) -> bool {
        self.counter32(STREAM_CREDIT_SLEEPING_OFFSET)
            .load(Ordering::Acquire)
            != 0
    }

    pub(super) fn reset(&self) {
        let _guard = self
            .drain_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.counter64(0).store(0, Ordering::Release);
        self.counter64(STREAM_CREDIT_TAIL_OFFSET)
            .store(0, Ordering::Release);
        self.set_sleeping(false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_ring_drains_clamp_corrupt_cursor_deltas() {
        let req_layout_size = 4096;
        let region_len = stream_credit_offset(req_layout_size) + STREAM_CREDIT_RING_BYTES + 4096;
        let region = Arc::new(ShmRegion::create(region_len).expect("create shm region"));

        let closed = ClosedStreamRing::new(Arc::clone(&region), req_layout_size).expect("closed");
        closed
            .counter(CLOSED_STREAM_TAIL_OFFSET)
            .store(CLOSED_STREAM_RING_CAPACITY as u64 + 100, Ordering::Release);
        let mut drained_closed = Vec::new();
        closed.drain(&mut drained_closed);
        assert_eq!(drained_closed.len(), CLOSED_STREAM_RING_CAPACITY);
        assert!(closed.is_empty());

        // Wrapped u64::MAX delta clamps rather than looping or allocating unbounded memory.
        closed.counter(0).store(10, Ordering::Release);
        closed
            .counter(CLOSED_STREAM_TAIL_OFFSET)
            .store(9, Ordering::Release);
        drained_closed.clear();
        closed.drain(&mut drained_closed);
        assert_eq!(drained_closed.len(), CLOSED_STREAM_RING_CAPACITY);
        assert!(closed.is_empty());

        let credit = StreamCreditRing::new(region, req_layout_size).expect("credit");
        credit
            .counter64(STREAM_CREDIT_TAIL_OFFSET)
            .store(STREAM_CREDIT_RING_CAPACITY as u64 + 100, Ordering::Release);
        let mut drained_credit = Vec::new();
        credit.drain(&mut drained_credit);
        assert_eq!(drained_credit.len(), STREAM_CREDIT_RING_CAPACITY);
        assert!(credit.is_empty());
    }
}
