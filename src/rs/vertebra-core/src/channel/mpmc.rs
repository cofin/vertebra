use super::{ChannelError, RingStats, SLOT_FLAG_ABORTED, validate_region_for_layout};
use crate::buffer::{
    ABI_VERSION, CacheLine, ChannelMode, MAGIC, RegionState, RingLayout, ShmHeader, SlotHeader,
};
use crate::notify::Notifier;
use crate::shm::ShmRegion;
use core::ptr;
use core::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use crossbeam_utils::Backoff;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Zero-copy view into an [`MpmcRing`] slot.
///
/// Holds a reference to the ring buffer and defers advancing the slot's
/// sequence number (`head + mask + 1`) until the view is dropped or explicitly
/// released. Multiple `MpmcSlotView`s for distinct slots may coexist concurrently.
pub struct MpmcSlotView {
    ring: Arc<MpmcRing>,
    slot_index: usize,
    release_sequence: u64,
    data_ptr: *const u8,
    length: usize,
    flags: u32,
    released: bool,
}

// SAFETY: `MpmcSlotView` holds an `Arc<MpmcRing>` keeping the underlying SHM region mapped,
// and the slot remains exclusively owned by this consumer until `release_sequence` is stored.
unsafe impl Send for MpmcSlotView {}
// SAFETY: Shared references to `MpmcSlotView` only expose immutable payload bytes via `as_slice()`
// while the slot cannot be reclaimed by producers until `release_sequence` is published on drop.
unsafe impl Sync for MpmcSlotView {}

impl MpmcSlotView {
    /// Get the payload data as a byte slice (zero-copy).
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: data_ptr points to valid memory in the ring slot with validated length,
        // and the slot cannot be overwritten until release() publishes release_sequence.
        unsafe { std::slice::from_raw_parts(self.data_ptr, self.length) }
    }

    /// Get the payload length.
    #[inline]
    pub fn len(&self) -> usize {
        self.length
    }

    /// Check if payload is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    /// Get the message flags.
    #[inline]
    pub fn flags(&self) -> u32 {
        self.flags
    }

    /// Explicitly release the slot back to the MPMC ring.
    pub fn release(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        self.ring
            .sequence(self.slot_index)
            .store(self.release_sequence, Ordering::Release);
    }
}

impl core::fmt::Debug for MpmcSlotView {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("MpmcSlotView")
            .field("slot_index", &self.slot_index)
            .field("length", &self.length)
            .field("flags", &self.flags)
            .field("released", &self.released)
            .finish()
    }
}

impl Drop for MpmcSlotView {
    fn drop(&mut self) {
        self.release();
    }
}

impl AsRef<[u8]> for MpmcSlotView {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

#[derive(Debug)]
pub struct MpmcRing {
    /// Keeps the shared memory region alive for the lifetime of the ring.
    /// Not accessed directly after construction, but the Arc prevents deallocation.
    #[allow(
        dead_code,
        reason = "Arc<ShmRegion> is retained to keep the shared memory mapping alive for the ring lifetime"
    )]
    region: Arc<ShmRegion>,
    header: *mut ShmHeader,
    sequences: *mut CacheLine<AtomicU64>,
    data: *mut u8,
    layout: RingLayout,
    mask: u64,
}

// SAFETY: `MpmcRing` owns an `Arc<ShmRegion>` and synchronizes all header, sequence, and slot
// accesses across producers and consumers via atomic CAS and Acquire/Release operations.
unsafe impl Send for MpmcRing {}
// SAFETY: Concurrent access through `&MpmcRing` is governed by atomic `head`/`tail`/`sequence`
// slot ownership protocol without unsynchronized interior mutation.
unsafe impl Sync for MpmcRing {}

impl MpmcRing {
    /// Initialize a shared region in-place and return a ring handle.
    ///
    /// # Safety
    /// Caller must ensure exclusive initialization (single writer) and that
    /// the region is at least `layout.total_size` bytes.
    pub unsafe fn initialize(
        region: Arc<ShmRegion>,
        layout: RingLayout,
        creator_pid: u32,
        creator_epoch: u64,
    ) -> Result<Self, ChannelError> {
        if !layout.is_power_of_two()
            || layout.slot_size < core::mem::size_of::<SlotHeader>()
            || layout.mode != ChannelMode::Mpmc
        {
            return Err(ChannelError::InvalidLayout);
        }
        if region.len() < layout.total_size {
            return Err(ChannelError::InvalidLayout);
        }

        let header = region.as_ptr().cast::<ShmHeader>();
        // SAFETY: Caller guarantees exclusive initialization, `ShmHeader` alignment, and
        // `region.len() >= layout.total_size` (verified above) covering `ShmHeader`.
        let header_ref = unsafe { &mut *header };
        header_ref.magic = MAGIC;
        header_ref.abi_version = ABI_VERSION;
        header_ref.flags = 0;
        header_ref.total_size = layout.total_size as u64;
        header_ref.ring_offset = layout.ring_offset() as u64;
        header_ref.ring_size = layout.ring_size as u64;
        header_ref.generation.store(1, Ordering::Relaxed);
        header_ref
            .state
            .store(RegionState::Ready as u32, Ordering::Release);
        header_ref.creator_pid = creator_pid;
        header_ref.creator_epoch = creator_epoch;
        header_ref.read_head.0.store(0, Ordering::Relaxed);
        header_ref.write_head.0.store(0, Ordering::Relaxed);
        header_ref.wait_read.0.store(0, Ordering::Relaxed);
        header_ref.wait_write.0.store(0, Ordering::Relaxed);
        header_ref.send_waiters.0.store(0, Ordering::Relaxed);
        header_ref.recv_waiters.0.store(0, Ordering::Relaxed);
        header_ref.consumer_sleeping.0.store(0, Ordering::Relaxed);
        header_ref.active_flags.0.store(0, Ordering::Relaxed);

        // SAFETY: Caller guarantees exclusive initialization and valid region bounds for `layout`;
        // `sequences` covers `layout.slots` cache-line-aligned entries before `Self::from_region`.
        unsafe {
            let sequences = region
                .as_ptr()
                .add(layout.seq_offset())
                .cast::<CacheLine<AtomicU64>>();
            for i in 0..layout.slots {
                (*sequences.add(i)).0.store(i as u64, Ordering::Relaxed);
            }
            Self::from_region(region, layout)
        }
    }

    /// Attach to an existing shared region.
    ///
    /// # Safety
    /// Caller must ensure the region stays mapped for the lifetime of the ring.
    pub unsafe fn attach(region: Arc<ShmRegion>, layout: RingLayout) -> Result<Self, ChannelError> {
        validate_region_for_layout(
            &region,
            &layout,
            core::mem::align_of::<ShmHeader>().max(core::mem::align_of::<CacheLine<AtomicU64>>()),
        )?;
        if layout.mode != ChannelMode::Mpmc {
            return Err(ChannelError::InvalidLayout);
        }
        let header = region.as_ptr().cast::<ShmHeader>();
        // SAFETY: `validate_region_for_layout` verified `region` is aligned and covers `ShmHeader`.
        let header_ref = unsafe { &*header };
        if header_ref.magic != MAGIC || header_ref.abi_version != ABI_VERSION {
            return Err(ChannelError::NotReady);
        }
        if header_ref.state.load(Ordering::Acquire) != RegionState::Ready as u32 {
            return Err(ChannelError::NotReady);
        }
        // SAFETY: header magic, ABI version, ready state, and MPMC layout are verified above.
        unsafe { Self::from_region(region, layout) }
    }

    /// Create a ring without initializing the header.
    ///
    /// # Safety
    /// Caller must ensure the region is already initialized correctly.
    pub unsafe fn from_region(
        region: Arc<ShmRegion>,
        layout: RingLayout,
    ) -> Result<Self, ChannelError> {
        validate_region_for_layout(
            &region,
            &layout,
            core::mem::align_of::<ShmHeader>().max(core::mem::align_of::<CacheLine<AtomicU64>>()),
        )?;
        if layout.mode != ChannelMode::Mpmc {
            return Err(ChannelError::InvalidLayout);
        }
        let header = region.as_ptr().cast::<ShmHeader>();
        // SAFETY: `validate_region_for_layout` verified `seq_offset` alignment and bounds for `slots` entries.
        let sequences = unsafe {
            region
                .as_ptr()
                .add(layout.seq_offset())
                .cast::<CacheLine<AtomicU64>>()
        };
        // SAFETY: `validate_region_for_layout` verified `ring_offset + ring_size <= region.len()`.
        let data = unsafe { region.as_ptr().add(layout.ring_offset()) };
        Ok(Self {
            region,
            header,
            sequences,
            data,
            layout,
            mask: (layout.slots as u64).wrapping_sub(1),
        })
    }

    /// Create a new anonymous MPMC ring.
    pub fn new(slot_size: usize, slots: usize) -> Result<Self, ChannelError> {
        let layout = RingLayout::new(slot_size, slots, ChannelMode::Mpmc);
        let region = Arc::new(ShmRegion::create(layout.total_size)?);
        // SAFETY: `region` was freshly created with `layout.total_size` bytes and exclusive ownership.
        unsafe { Self::initialize(region, layout, 0, 0) }
    }

    pub fn payload_capacity(&self) -> usize {
        self.layout.slot_size - core::mem::size_of::<SlotHeader>()
    }

    /// Get the underlying shared memory region's handle (FD on Unix, HANDLE on Windows).
    #[cfg(any(unix, windows))]
    pub fn region_handle(&self) -> Option<crate::shm::ShmHandle> {
        self.region.handle()
    }

    pub fn stats(&self) -> RingStats {
        RingStats {
            slot_size: self.layout.slot_size,
            slots: self.layout.slots,
            read_head: self.head().load(Ordering::Acquire),
            write_head: self.tail().load(Ordering::Acquire),
        }
    }

    /// Check if data is available in the ring buffer.
    ///
    /// This is a fast check using Relaxed ordering - suitable for spin loops.
    #[inline]
    pub fn has_data(&self) -> bool {
        let head = self.head().load(Ordering::Relaxed);
        let tail = self.tail().load(Ordering::Relaxed);
        head != tail
    }

    /// Check if at least one slot is currently available for writing.
    #[inline]
    pub fn has_capacity(&self) -> bool {
        let tail = self.tail().load(Ordering::Relaxed);
        let index = (tail & self.mask) as usize;
        let seq = self.sequence(index).load(Ordering::Acquire);
        (seq as i64 - tail as i64) >= 0
    }

    fn head(&self) -> &AtomicU64 {
        // SAFETY: `self.header` is aligned and valid for the lifetime of `self.region`.
        unsafe { &(*self.header).read_head.0 }
    }

    fn tail(&self) -> &AtomicU64 {
        // SAFETY: `self.header` is aligned and valid for the lifetime of `self.region`.
        unsafe { &(*self.header).write_head.0 }
    }

    fn sequence(&self, index: usize) -> &AtomicU64 {
        // SAFETY: Callers mask `index` with `self.mask` (`slots - 1`) and `validate_region_for_layout`
        // verified `self.sequences` is aligned and covers `slots` `CacheLine<AtomicU64>` entries.
        unsafe { &(*self.sequences.add(index)).0 }
    }

    /// Access the Dekker `consumer_sleeping` flag in `ShmHeader`.
    #[inline]
    pub fn consumer_sleeping(&self) -> &AtomicU32 {
        // SAFETY: `self.header` is aligned and valid for the lifetime of `self.region`.
        unsafe { &(*self.header).consumer_sleeping.0 }
    }

    /// Access the `active_flags` bitmask in `ShmHeader`.
    #[inline]
    pub fn active_flags(&self) -> &AtomicU32 {
        // SAFETY: `self.header` is aligned and valid for the lifetime of `self.region`.
        unsafe { &(*self.header).active_flags.0 }
    }

    /// Check whether the current head slot has a committed message ready to claim.
    #[inline]
    pub fn has_ready_slot(&self) -> bool {
        let head = self.head().load(Ordering::Acquire);
        let index = (head & self.mask) as usize;
        let seq = self.sequence(index).load(Ordering::Acquire);
        (seq as i64 - (head + 1) as i64) >= 0
    }

    /// Arm the Dekker `consumer_sleeping` flag (`1`) and re-verify no committed slot is ready.
    #[inline]
    pub fn prepare_sleep(&self) -> bool {
        self.consumer_sleeping().store(1, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.has_ready_slot() {
            self.consumer_sleeping().store(0, Ordering::SeqCst);
            return false;
        }
        true
    }

    /// Disarm the Dekker `consumer_sleeping` flag (`0`).
    #[inline]
    pub fn cancel_sleep(&self) {
        self.consumer_sleeping().store(0, Ordering::SeqCst);
    }

    /// Atomically check and clear `consumer_sleeping` after publishing a slot (`SeqCst` Dekker).
    #[inline]
    pub fn should_notify_and_clear(&self) -> bool {
        std::sync::atomic::fence(Ordering::SeqCst);
        let sleeping = self.consumer_sleeping();
        if sleeping.load(Ordering::Relaxed) == 0 {
            return false;
        }
        sleeping.swap(0, Ordering::SeqCst) != 0
    }

    /// Notify `notifier` only if the consumer has armed `consumer_sleeping == 1`.
    #[inline]
    pub fn notify_if_sleeping(&self, notifier: &Notifier) -> std::io::Result<bool> {
        if self.should_notify_and_clear() {
            notifier.notify()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub fn try_send(&self, payload: &[u8], flags: u32) -> Result<(), ChannelError> {
        if payload.len() > self.payload_capacity() {
            return Err(ChannelError::PayloadTooLarge {
                len: payload.len(),
                capacity: self.payload_capacity(),
            });
        }

        let mut tail = self.tail().load(Ordering::Relaxed);
        loop {
            let index = (tail & self.mask) as usize;
            let seq = self.sequence(index).load(Ordering::Acquire);
            let diff = seq as i64 - tail as i64;

            if diff == 0 {
                match self.tail().compare_exchange(
                    tail,
                    tail + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // SAFETY: CAS claimed exclusive producer ownership of `index` (`seq == tail`),
                        // and `payload.len() <= self.payload_capacity()` was checked above.
                        unsafe {
                            self.write_slot(index, payload, flags);
                        }
                        self.sequence(index).store(tail + 1, Ordering::Release);
                        return Ok(());
                    }
                    Err(actual) => {
                        tail = actual;
                        continue;
                    }
                }
            } else if diff < 0 {
                return Err(ChannelError::Full);
            } else {
                tail = self.tail().load(Ordering::Relaxed);
            }
        }
    }

    /// Zero-copy send: reserve a slot and call `f` to write the payload.
    ///
    /// # Arguments
    ///
    /// * `flags` - Protocol flags for the slot
    /// * `f` - Closure that receives a mutable slice to the slot payload and returns number of bytes written.
    pub fn try_send_with<F>(&self, flags: u32, f: F) -> Result<(), ChannelError>
    where
        F: FnOnce(&mut [u8]) -> usize,
    {
        let mut tail = self.tail().load(Ordering::Relaxed);
        loop {
            let index = (tail & self.mask) as usize;
            let seq = self.sequence(index).load(Ordering::Acquire);
            let diff = seq as i64 - tail as i64;

            if diff == 0 {
                match self.tail().compare_exchange(
                    tail,
                    tail + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        struct MpmcSendGuard<'a> {
                            header: *mut SlotHeader,
                            seq: &'a AtomicU64,
                            release_seq: u64,
                            armed: bool,
                        }
                        impl<'a> Drop for MpmcSendGuard<'a> {
                            fn drop(&mut self) {
                                if self.armed {
                                    // SAFETY: `self.header` points to the claimed slot exclusively
                                    // owned by this producer until `self.seq.store(Release)` below.
                                    unsafe {
                                        (*self.header).len = 0;
                                        (*self.header).flags = SLOT_FLAG_ABORTED;
                                    }
                                    self.seq.store(self.release_seq, Ordering::Release);
                                }
                            }
                        }

                        // SAFETY: `index` is masked by `self.mask` inside the validated ring region.
                        let slot = unsafe { self.slot_ptr(index) };
                        let header = slot.cast::<SlotHeader>();
                        let mut guard = MpmcSendGuard {
                            header,
                            seq: self.sequence(index),
                            release_seq: tail + 1,
                            armed: true,
                        };

                        // SAFETY: `SlotHeader` sits at the start of `slot`, leaving
                        // `self.payload_capacity()` writable bytes inside the claimed slot.
                        let payload_ptr = unsafe { slot.add(core::mem::size_of::<SlotHeader>()) };
                        // SAFETY: `payload_ptr` is exclusively owned by this producer for
                        // `self.payload_capacity()` bytes until `sequence.store(Release)`.
                        let payload_slice = unsafe {
                            core::slice::from_raw_parts_mut(payload_ptr, self.payload_capacity())
                        };
                        let written = f(payload_slice);
                        if written > self.payload_capacity() {
                            return Err(ChannelError::PayloadTooLarge {
                                len: written,
                                capacity: self.payload_capacity(),
                            });
                        }
                        // SAFETY: `header` points to the exclusively claimed `SlotHeader`.
                        unsafe {
                            (*header).len = written as u32;
                            (*header).flags = flags;
                        }
                        guard.armed = false;
                        self.sequence(index).store(tail + 1, Ordering::Release);
                        return Ok(());
                    }
                    Err(actual) => {
                        tail = actual;
                        continue;
                    }
                }
            } else if diff < 0 {
                return Err(ChannelError::Full);
            } else {
                tail = self.tail().load(Ordering::Relaxed);
            }
        }
    }

    pub fn send(&self, payload: &[u8], flags: u32) -> Result<(), ChannelError> {
        let backoff = Backoff::new();
        loop {
            match self.try_send(payload, flags) {
                Ok(()) => return Ok(()),
                Err(ChannelError::Full) => {
                    backoff.snooze();
                }
                Err(err) => return Err(err),
            }
        }
    }

    pub fn try_recv(&self, out: &mut [u8]) -> Result<usize, ChannelError> {
        let mut head = self.head().load(Ordering::Relaxed);
        loop {
            let index = (head & self.mask) as usize;
            let seq = self.sequence(index).load(Ordering::Acquire);
            let diff = seq as i64 - (head + 1) as i64;

            if diff == 0 {
                match self.head().compare_exchange(
                    head,
                    head + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // SAFETY: `index` is masked by `self.mask` inside the validated ring region.
                        let slot = unsafe { self.slot_ptr(index) };
                        // SAFETY: Acquire load of `sequence` synchronized producer writes and CAS
                        // granted exclusive consumer ownership of `SlotHeader` until release below.
                        let header = unsafe { &*slot.cast::<SlotHeader>() };
                        if (header.flags & SLOT_FLAG_ABORTED) != 0 {
                            self.sequence(index)
                                .store(head + self.mask + 1, Ordering::Release);
                            head = self.head().load(Ordering::Relaxed);
                            continue;
                        }
                        // SAFETY: Slot `index` is exclusively claimed by this consumer until
                        // `sequence.store(Release)` advances the slot's cycle.
                        let res = unsafe { self.read_slot(index, out) };
                        self.sequence(index)
                            .store(head + self.mask + 1, Ordering::Release);
                        return res;
                    }
                    Err(actual) => {
                        head = actual;
                        continue;
                    }
                }
            } else if diff < 0 {
                return Err(ChannelError::Empty);
            } else {
                head = self.head().load(Ordering::Relaxed);
            }
        }
    }

    pub fn try_recv_with_flags(&self, out: &mut [u8]) -> Result<(usize, u32), ChannelError> {
        let mut head = self.head().load(Ordering::Relaxed);
        loop {
            let index = (head & self.mask) as usize;
            let seq = self.sequence(index).load(Ordering::Acquire);
            let diff = seq as i64 - (head + 1) as i64;

            if diff == 0 {
                match self.head().compare_exchange(
                    head,
                    head + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // SAFETY: `index` is masked by `self.mask` inside the validated ring region.
                        let slot = unsafe { self.slot_ptr(index) };
                        // SAFETY: Acquire load of `sequence` synchronized producer writes and CAS
                        // granted exclusive consumer ownership of `SlotHeader` until release below.
                        let header = unsafe { &*slot.cast::<SlotHeader>() };
                        if (header.flags & SLOT_FLAG_ABORTED) != 0 {
                            self.sequence(index)
                                .store(head + self.mask + 1, Ordering::Release);
                            head = self.head().load(Ordering::Relaxed);
                            continue;
                        }
                        // SAFETY: Slot `index` is exclusively claimed by this consumer until
                        // `sequence.store(Release)` advances the slot's cycle.
                        let res = unsafe { self.read_slot_with_flags(index, out) };
                        self.sequence(index)
                            .store(head + self.mask + 1, Ordering::Release);
                        return res;
                    }
                    Err(actual) => {
                        head = actual;
                        continue;
                    }
                }
            } else if diff < 0 {
                return Err(ChannelError::Empty);
            } else {
                head = self.head().load(Ordering::Relaxed);
            }
        }
    }

    pub fn recv(&self, out: &mut [u8]) -> Result<usize, ChannelError> {
        let backoff = Backoff::new();
        loop {
            match self.try_recv(out) {
                Ok(len) => return Ok(len),
                Err(ChannelError::Empty) => backoff.snooze(),
                Err(err) => return Err(err),
            }
        }
    }

    pub fn recv_timeout(
        &self,
        out: &mut [u8],
        timeout: Duration,
    ) -> Result<Option<usize>, ChannelError> {
        let deadline = Instant::now() + timeout;
        let backoff = Backoff::new();
        loop {
            match self.try_recv(out) {
                Ok(len) => return Ok(Some(len)),
                Err(ChannelError::Empty) => {
                    if Instant::now() >= deadline {
                        return Ok(None);
                    }
                    backoff.snooze();
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Try to receive a message as a zero-copy [`MpmcSlotView`].
    ///
    /// Multiple `MpmcSlotView`s for distinct slots may coexist simultaneously; each slot's
    /// sequence counter is released independently when its view is dropped.
    pub fn try_recv_view(self: &Arc<Self>) -> Result<MpmcSlotView, ChannelError> {
        let mut head = self.head().load(Ordering::Relaxed);
        loop {
            let index = (head & self.mask) as usize;
            let seq = self.sequence(index).load(Ordering::Acquire);
            let diff = seq as i64 - (head + 1) as i64;

            if diff == 0 {
                match self.head().compare_exchange(
                    head,
                    head + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        let release_sequence = head + self.mask + 1;
                        // SAFETY: Acquire load of `sequence` synchronized producer writes and CAS
                        // granted exclusive consumer ownership of slot `index` until `release_sequence`.
                        let (len, flags, payload_ptr) = unsafe {
                            let slot = self.slot_ptr(index);
                            let header = &*slot.cast::<SlotHeader>();
                            (
                                header.len as usize,
                                header.flags,
                                slot.add(core::mem::size_of::<SlotHeader>()),
                            )
                        };
                        if (flags & SLOT_FLAG_ABORTED) != 0 {
                            self.sequence(index)
                                .store(release_sequence, Ordering::Release);
                            head = self.head().load(Ordering::Relaxed);
                            continue;
                        }
                        if len > self.payload_capacity() {
                            self.sequence(index)
                                .store(release_sequence, Ordering::Release);
                            return Err(ChannelError::CorruptedSlot);
                        }
                        return Ok(MpmcSlotView {
                            ring: Arc::clone(self),
                            slot_index: index,
                            release_sequence,
                            data_ptr: payload_ptr,
                            length: len,
                            flags,
                            released: false,
                        });
                    }
                    Err(actual) => {
                        head = actual;
                        continue;
                    }
                }
            } else if diff < 0 {
                return Err(ChannelError::Empty);
            } else {
                head = self.head().load(Ordering::Relaxed);
            }
        }
    }

    unsafe fn slot_ptr(&self, index: usize) -> *mut u8 {
        let offset = index * self.layout.slot_size;
        // SAFETY: Callers mask `index` with `self.mask` (`slots - 1`) and
        // `validate_region_for_layout` verified `slots * slot_size <= layout.ring_size`.
        unsafe { self.data.add(offset) }
    }

    unsafe fn write_slot(&self, index: usize, payload: &[u8], flags: u32) {
        // SAFETY: Caller guarantees exclusive producer ownership of slot `index` and
        // `payload.len() <= self.payload_capacity()`; `slot_ptr(index)` is `SlotHeader`-aligned.
        unsafe {
            let slot = self.slot_ptr(index);
            let header = slot.cast::<SlotHeader>();
            (*header).len = payload.len() as u32;
            (*header).flags = flags;
            let payload_ptr = slot.add(core::mem::size_of::<SlotHeader>());
            ptr::copy_nonoverlapping(payload.as_ptr(), payload_ptr, payload.len());
        }
    }

    unsafe fn read_slot(&self, index: usize, out: &mut [u8]) -> Result<usize, ChannelError> {
        // SAFETY: Caller guarantees slot `index` was synchronized via Acquire load of `sequence`
        // and exclusively claimed until release; `len` is bounds-checked before copy.
        unsafe { self.read_slot_with_flags(index, out).map(|(len, _)| len) }
    }

    unsafe fn read_slot_with_flags(
        &self,
        index: usize,
        out: &mut [u8],
    ) -> Result<(usize, u32), ChannelError> {
        // SAFETY: Caller guarantees slot `index` was synchronized via Acquire load of `sequence`
        // and exclusively claimed until release; `len` is bounds-checked before copy.
        unsafe {
            let slot = self.slot_ptr(index);
            let header = &*slot.cast::<SlotHeader>();
            let len = header.len as usize;
            if len > self.payload_capacity() {
                return Err(ChannelError::CorruptedSlot);
            }
            if len > out.len() {
                return Err(ChannelError::BufferTooSmall {
                    len,
                    capacity: out.len(),
                });
            }
            let payload_ptr = slot.add(core::mem::size_of::<SlotHeader>());
            ptr::copy_nonoverlapping(payload_ptr, out.as_mut_ptr(), len);
            Ok((len, header.flags))
        }
    }

    fn try_recv_vec_with_flags(&self) -> Result<(Vec<u8>, u32), ChannelError> {
        let mut head = self.head().load(Ordering::Relaxed);
        loop {
            let index = (head & self.mask) as usize;
            let seq = self.sequence(index).load(Ordering::Acquire);
            let diff = seq as i64 - (head + 1) as i64;

            if diff == 0 {
                match self.head().compare_exchange(
                    head,
                    head + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        let release_sequence = head + self.mask + 1;
                        // SAFETY: `index` is masked by `self.mask` inside the validated ring region.
                        let slot = unsafe { self.slot_ptr(index) };
                        // SAFETY: Acquire load of `sequence` synchronized producer writes and CAS
                        // granted exclusive consumer ownership of `SlotHeader` until release below.
                        let header = unsafe { &*slot.cast::<SlotHeader>() };
                        if (header.flags & SLOT_FLAG_ABORTED) != 0 {
                            self.sequence(index)
                                .store(release_sequence, Ordering::Release);
                            head = self.head().load(Ordering::Relaxed);
                            continue;
                        }
                        let len = header.len as usize;
                        let flags = header.flags;
                        if len > self.payload_capacity() {
                            self.sequence(index)
                                .store(release_sequence, Ordering::Release);
                            return Err(ChannelError::CorruptedSlot);
                        }
                        let mut payload = Vec::with_capacity(len);
                        // SAFETY: `len <= self.payload_capacity()` was checked above, `payload_ptr`
                        // points to `len` initialized bytes in the exclusively claimed slot, and
                        // `payload` has capacity `len`.
                        unsafe {
                            let payload_ptr = slot.add(core::mem::size_of::<SlotHeader>());
                            ptr::copy_nonoverlapping(payload_ptr, payload.as_mut_ptr(), len);
                            payload.set_len(len);
                        }
                        self.sequence(index)
                            .store(release_sequence, Ordering::Release);
                        return Ok((payload, flags));
                    }
                    Err(actual) => {
                        head = actual;
                        continue;
                    }
                }
            } else if diff < 0 {
                return Err(ChannelError::Empty);
            } else {
                head = self.head().load(Ordering::Relaxed);
            }
        }
    }

    /// Drain up to `max` messages without blocking.
    ///
    /// For MPMC rings, this uses a loop of CAS operations internally,
    /// but amortizes the Vec allocations and Python/Rust boundary crossings.
    ///
    /// # Arguments
    ///
    /// * `max` - Maximum number of messages to receive
    ///
    /// # Returns
    ///
    /// Vector of `(payload, flags)` tuples. Returns empty Vec if ring is empty.
    pub fn try_recv_batch(&self, max: usize) -> Vec<(Vec<u8>, u32)> {
        if max == 0 || !self.has_data() {
            return Vec::new();
        }
        let mut results = Vec::new();
        for _ in 0..max {
            match self.try_recv_vec_with_flags() {
                Ok(item) => {
                    if results.is_empty() {
                        results.reserve(max.min(self.layout.slots));
                    }
                    results.push(item);
                }
                Err(ChannelError::Empty) => break,
                Err(_) => break, // Stop on any error
            }
        }

        results
    }

    /// Reset the ring to empty state.
    ///
    /// # Safety
    /// Caller must ensure no other thread is reading or writing to this ring.
    pub unsafe fn reset(&self) {
        self.head().store(0, Ordering::Release);
        self.tail().store(0, Ordering::Release);
        self.consumer_sleeping().store(0, Ordering::Release);
        self.active_flags().store(0, Ordering::Release);
        // SAFETY: Caller guarantees exclusive access (no concurrent readers/writers); `self.sequences`
        // covers `self.layout.slots` entries and `self.header` is valid for `self.region`.
        unsafe {
            for i in 0..self.layout.slots {
                (*self.sequences.add(i))
                    .0
                    .store(i as u64, Ordering::Release);
            }
            // Bump generation
            let header = &*self.header;
            header.generation.fetch_add(1, Ordering::Release);
        }
    }
}
