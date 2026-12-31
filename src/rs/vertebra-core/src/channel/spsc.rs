use super::{ChannelError, RingStats, validate_region_for_layout};
use crate::buffer::{
    ABI_VERSION, CacheLine, MAGIC, RegionState, RingLayout, ShmHeader, SlotHeader,
};
use crate::notify::Notifier;
#[cfg(windows)]
use crate::notify::WinNamedEvent;
use crate::shm::ShmRegion;
use crate::sync;
use core::ptr;
use core::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use crossbeam_utils::Backoff;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Zero-copy view into a ring buffer slot.
///
/// This struct holds a reference to the data in the ring buffer without copying.
/// The slot is released (read cursor advanced) when the SlotView is dropped.
///
/// # Safety
/// The SlotView borrows data from the ring buffer. The ring must outlive the view.
pub struct SlotView {
    ring: Arc<SpscRing>,
    slot_index: u64,
    data_ptr: *const u8,
    length: usize,
    flags: u32,
    released: bool,
}

// SAFETY: `SlotView` holds an `Arc<SpscRing>` keeping the shared-memory backing valid, and
// `SpscRing` enforces single-borrow semantics (`slot_borrowed`) across threads until drop.
unsafe impl Send for SlotView {}
// SAFETY: Shared references to `SlotView` only expose immutable payload bytes via `as_slice()`
// while the slot cannot be overwritten until `SlotView::drop` advances `read_head`.
unsafe impl Sync for SlotView {}

impl SlotView {
    /// Get the payload data as a byte slice (zero-copy).
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: data_ptr points to valid memory in the ring buffer,
        // and the ring is kept alive by Arc.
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
}

impl core::fmt::Debug for SlotView {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SlotView")
            .field("slot_index", &self.slot_index)
            .field("length", &self.length)
            .field("flags", &self.flags)
            .field("released", &self.released)
            .finish()
    }
}

impl SlotView {
    /// Explicitly release the slot back to the ring buffer.
    ///
    /// This is called automatically on drop, but can be called early.
    pub fn release(&mut self) {
        if self.released {
            return;
        }
        self.released = true;

        // Advance read head to release the slot
        let next = self.slot_index.wrapping_add(1) & self.ring.mask;
        SpscRing::publish_cursor(self.ring.read_head(), next);
        if self.ring.send_waiters().load(Ordering::SeqCst) > 0 {
            self.ring.wait_read_ptr().fetch_add(1, Ordering::SeqCst);
            let _ = self.ring.wake_senders(false);
        }

        // Clear the borrowed flag to allow new borrows
        self.ring.slot_borrowed.store(false, Ordering::Release);
    }
}

impl Drop for SlotView {
    fn drop(&mut self) {
        self.release();
    }
}

impl AsRef<[u8]> for SlotView {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

/// SPSC ring channel backed by a shared memory region.
#[derive(Debug)]
pub struct SpscRing {
    /// Keeps the shared memory region alive for the lifetime of the ring.
    /// Not accessed directly after construction, but the Arc prevents deallocation.
    #[allow(
        dead_code,
        reason = "Arc<ShmRegion> is retained to keep the shared memory mapping alive for the ring lifetime"
    )]
    region: Arc<ShmRegion>,
    header: *mut ShmHeader,
    data: *mut u8,
    layout: RingLayout,
    mask: u64,
    /// Tracks if a SlotView is currently borrowing data (prevents concurrent borrows).
    slot_borrowed: std::sync::atomic::AtomicBool,
    /// Producer-local cached snapshot of `read_head` to avoid cross-core SHM loads while space remains.
    cached_read_head: CacheLine<AtomicU64>,
    /// Consumer-local cached snapshot of `write_head` to avoid cross-core SHM loads while draining bursts.
    cached_write_head: CacheLine<AtomicU64>,
    /// Last observed `ShmHeader.generation` to invalidate local head caches across `reset()`.
    cached_generation: AtomicU32,
    /// Cross-process Win32 auto-reset event signaled when consumer frees slots for blocked senders.
    #[cfg(windows)]
    send_wake_event: Option<WinNamedEvent>,
    /// Cross-process Win32 auto-reset event signaled when producer writes slots for blocked receivers.
    #[cfg(windows)]
    recv_wake_event: Option<WinNamedEvent>,
}

// SAFETY: `SpscRing` owns an `Arc<ShmRegion>` and synchronizes all header and slot accesses
// via atomic Acquire/Release/SeqCst operations on cache-line-aligned header fields.
unsafe impl Send for SpscRing {}
// SAFETY: Concurrent access through `&SpscRing` is governed by atomic head/tail/waiter fields
// and single-producer / single-consumer protocol invariants.
unsafe impl Sync for SpscRing {}

impl SpscRing {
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
        if !layout.is_power_of_two() || layout.slot_size < core::mem::size_of::<SlotHeader>() {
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
        header_ref.ring_offset = layout.header_size as u64;
        header_ref.ring_size = layout.ring_size as u64;
        header_ref.generation.store(1, Ordering::Relaxed);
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
        header_ref
            .state
            .store(RegionState::Ready as u32, Ordering::Release);
        // SAFETY: `ShmHeader` fields were just initialized above; `from_region` validates
        // alignment and layout bounds before constructing `Self`.
        unsafe { Self::from_region(region, layout) }
    }

    /// Attach to an existing shared region and validate the header.
    ///
    /// # Safety
    /// Caller must ensure the region stays mapped for the lifetime of the ring.
    pub unsafe fn attach(region: Arc<ShmRegion>, layout: RingLayout) -> Result<Self, ChannelError> {
        validate_region_for_layout(&region, &layout, core::mem::align_of::<ShmHeader>())?;
        let header = region.as_ptr().cast::<ShmHeader>();
        // SAFETY: `validate_region_for_layout` verified `region` is aligned and covers `ShmHeader`.
        let header_ref = unsafe { &*header };
        if header_ref.magic != MAGIC || header_ref.abi_version != ABI_VERSION {
            return Err(ChannelError::NotReady);
        }
        if header_ref.state.load(Ordering::Acquire) != RegionState::Ready as u32 {
            return Err(ChannelError::NotReady);
        }
        // SAFETY: header magic, ABI version, and ready state are verified above.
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
        validate_region_for_layout(&region, &layout, core::mem::align_of::<ShmHeader>())?;
        let header = region.as_ptr().cast::<ShmHeader>();
        // SAFETY: `validate_region_for_layout` verified `region` is aligned and covers `ShmHeader`.
        let header_ref = unsafe { &*header };
        let init_read = header_ref.read_head.0.load(Ordering::Acquire);
        let init_write = header_ref.write_head.0.load(Ordering::Acquire);
        let init_gen = header_ref.generation.load(Ordering::Acquire);
        // SAFETY: `validate_region_for_layout` verified `layout.header_size <= layout.total_size <= region.len()`.
        let data = unsafe { region.as_ptr().add(layout.header_size) };
        #[cfg(windows)]
        let (send_wake_event, recv_wake_event) = {
            let creator_pid = header_ref.creator_pid;
            let creator_epoch = header_ref.creator_epoch;
            if creator_pid != 0 || creator_epoch != 0 {
                let send_name = format!(r"Local\vtb-spsc-s-{creator_pid:x}-{creator_epoch:016x}");
                let recv_name = format!(r"Local\vtb-spsc-r-{creator_pid:x}-{creator_epoch:016x}");
                (
                    WinNamedEvent::open_or_create_auto_reset(&send_name).ok(),
                    WinNamedEvent::open_or_create_auto_reset(&recv_name).ok(),
                )
            } else {
                (None, None)
            }
        };
        Ok(Self {
            region,
            header,
            data,
            layout,
            mask: (layout.slots as u64).wrapping_sub(1),
            slot_borrowed: std::sync::atomic::AtomicBool::new(false),
            cached_read_head: CacheLine(AtomicU64::new(init_read)),
            cached_write_head: CacheLine(AtomicU64::new(init_write)),
            cached_generation: AtomicU32::new(init_gen),
            #[cfg(windows)]
            send_wake_event,
            #[cfg(windows)]
            recv_wake_event,
        })
    }

    pub fn payload_capacity(&self) -> usize {
        self.layout.slot_size - core::mem::size_of::<SlotHeader>()
    }

    /// Get the underlying shared memory region's handle (FD on Unix, HANDLE on Windows).
    ///
    /// Used for handle inheritance across process boundaries.
    #[cfg(any(unix, windows))]
    pub fn region_handle(&self) -> Option<crate::shm::ShmHandle> {
        self.region.handle()
    }

    pub fn stats(&self) -> RingStats {
        RingStats {
            slot_size: self.layout.slot_size,
            slots: self.layout.slots,
            read_head: self.read_head().load(Ordering::Acquire),
            write_head: self.write_head().load(Ordering::Acquire),
        }
    }

    /// Check if data is available in the ring buffer.
    ///
    /// This is a fast check using Relaxed ordering - suitable for spin loops
    /// where the actual recv will use proper Acquire ordering.
    #[inline]
    pub fn has_data(&self) -> bool {
        self.sync_generation();
        let head = self.read_head().load(Ordering::Relaxed);
        let cached_tail = self.cached_write_head.0.load(Ordering::Acquire);
        if head != cached_tail {
            return true;
        }
        let tail = self.write_head().load(Ordering::Relaxed);
        head != tail
    }

    /// Check if data is available using `Acquire` ordering on both cursors.
    #[inline]
    pub fn has_data_acquire(&self) -> bool {
        self.read_head().load(Ordering::Acquire) != self.write_head().load(Ordering::Acquire)
    }

    #[inline]
    fn sync_generation(&self) {
        // SAFETY: `self.header` points to a `ShmHeader` validated by `validate_region_for_layout`
        // and kept alive by `self.region`; `generation` is an `AtomicU32` safe for shared Acquire reads.
        let generation = unsafe { (*self.header).generation.load(Ordering::Acquire) };
        let cached = self.cached_generation.load(Ordering::Relaxed);
        if generation != cached {
            let read = self.read_head().load(Ordering::Acquire);
            let write = self.write_head().load(Ordering::Acquire);
            self.cached_read_head.0.store(read, Ordering::Release);
            self.cached_write_head.0.store(write, Ordering::Release);
            self.cached_generation.store(generation, Ordering::Release);
        }
    }

    #[inline]
    fn load_consumer_tail(&self, head: u64) -> u64 {
        self.sync_generation();
        let mut tail = self.cached_write_head.0.load(Ordering::Acquire);
        if head == tail {
            tail = self.write_head().load(Ordering::Acquire);
            self.cached_write_head.0.store(tail, Ordering::Release);
        }
        tail
    }

    #[inline]
    fn has_producer_space(&self, next: u64) -> bool {
        self.sync_generation();
        let mut head = self.cached_read_head.0.load(Ordering::Acquire);
        if next == head {
            head = self.read_head().load(Ordering::Acquire);
            self.cached_read_head.0.store(head, Ordering::Release);
            if next == head {
                return false;
            }
        }
        true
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

    /// Arm the Dekker `consumer_sleeping` flag (`1`) and re-verify the ring is empty.
    ///
    /// Returns `true` when the ring remains empty and the caller may safely block on its
    /// `Notifier`; returns `false` (and resets `consumer_sleeping` to `0`) if unread data is
    /// already present.
    #[inline]
    pub fn prepare_sleep(&self) -> bool {
        self.consumer_sleeping().store(1, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.read_head().load(Ordering::Acquire) != self.write_head().load(Ordering::Acquire) {
            self.consumer_sleeping().store(0, Ordering::SeqCst);
            return false;
        }
        true
    }

    /// Disarm the Dekker `consumer_sleeping` flag (`0`) after waking or cancelling a wait.
    #[inline]
    pub fn cancel_sleep(&self) {
        self.consumer_sleeping().store(0, Ordering::SeqCst);
    }

    /// Atomically check and clear `consumer_sleeping` assuming the caller just executed a
    /// `SeqCst` publish barrier (such as [`Self::try_send`] or [`Self::try_send_with`]).
    #[inline]
    pub fn should_notify_and_clear_after_fence(&self) -> bool {
        let sleeping = self.consumer_sleeping();
        if sleeping.load(Ordering::SeqCst) == 0 {
            return false;
        }
        sleeping.swap(0, Ordering::SeqCst) != 0
    }

    /// Atomically check and clear `consumer_sleeping` after publishing writes (`SeqCst` Dekker).
    #[inline]
    pub fn should_notify_and_clear(&self) -> bool {
        std::sync::atomic::fence(Ordering::SeqCst);
        self.should_notify_and_clear_after_fence()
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

    /// Notify `notifier` when `consumer_sleeping == 1` directly after a `SeqCst` cursor publish,
    /// avoiding a duplicate `SeqCst` fence.
    #[inline]
    pub fn notify_if_sleeping_after_publish(&self, notifier: &Notifier) -> std::io::Result<bool> {
        if self.should_notify_and_clear_after_fence() {
            notifier.notify()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    #[inline]
    pub fn try_send(&self, payload: &[u8], flags: u32) -> Result<(), ChannelError> {
        if payload.len() > self.payload_capacity() {
            return Err(ChannelError::PayloadTooLarge {
                len: payload.len(),
                capacity: self.payload_capacity(),
            });
        }
        let tail = self.write_head().load(Ordering::Relaxed);
        let next = tail.wrapping_add(1) & self.mask;
        if !self.has_producer_space(next) {
            return Err(ChannelError::Full);
        }
        // SAFETY: `has_producer_space(next)` confirmed slot `tail` is free and owned exclusively by
        // the producer, and `payload.len() <= self.payload_capacity()` was checked above.
        unsafe {
            self.write_slot(tail, payload, flags);
        }
        self.publish_write(next)
    }

    /// Zero-copy send: reserve a slot and call `writer` to populate `len` bytes of payload.
    pub fn try_send_with<F>(&self, len: usize, flags: u32, writer: F) -> Result<(), ChannelError>
    where
        F: FnOnce(&mut [u8]),
    {
        if len > self.payload_capacity() {
            return Err(ChannelError::PayloadTooLarge {
                len,
                capacity: self.payload_capacity(),
            });
        }
        let tail = self.write_head().load(Ordering::Relaxed);
        let next = tail.wrapping_add(1) & self.mask;
        if !self.has_producer_space(next) {
            return Err(ChannelError::Full);
        }
        struct SpscSendGuard {
            header: *mut SlotHeader,
            armed: bool,
        }
        impl Drop for SpscSendGuard {
            fn drop(&mut self) {
                if self.armed {
                    // SAFETY: `self.header` points to the un-published slot exclusively held by the
                    // producer until `publish_write` stores `write_head` with Release ordering.
                    unsafe {
                        (*self.header).len = 0;
                    }
                }
            }
        }

        // SAFETY: `slot_ptr(tail)` returns a `SlotHeader`-aligned pointer inside the validated ring
        // region; the slot is exclusively owned by the producer until `publish_write`, and
        // `len <= self.payload_capacity()` guarantees `payload_slice` stays within the slot.
        unsafe {
            let slot = self.slot_ptr(tail);
            let header = slot.cast::<SlotHeader>();
            let mut guard = SpscSendGuard {
                header,
                armed: true,
            };
            (*header).len = len as u32;
            (*header).flags = flags;
            let payload_ptr = slot.add(core::mem::size_of::<SlotHeader>());
            let payload_slice = core::slice::from_raw_parts_mut(payload_ptr, len);
            writer(payload_slice);
            guard.armed = false;
        }
        self.publish_write(next)
    }

    #[inline]
    fn wake_senders(&self, all: bool) -> Result<(), ChannelError> {
        #[cfg(windows)]
        if let Some(ref event) = self.send_wake_event {
            let _ = event.signal();
        }
        if all {
            sync::wake_all(self.wait_read_ptr())?;
        } else {
            sync::wake_one(self.wait_read_ptr())?;
        }
        Ok(())
    }

    #[inline]
    fn wake_receivers(&self) -> Result<(), ChannelError> {
        #[cfg(windows)]
        if let Some(ref event) = self.recv_wake_event {
            let _ = event.signal();
        }
        sync::wake_one(self.wait_write_ptr())?;
        Ok(())
    }

    #[inline]
    fn publish_cursor(cursor: &AtomicU64, next: u64) {
        #[cfg(target_arch = "x86_64")]
        {
            // On x86_64, `store(SeqCst)` lowers to `xchg` on the cursor itself, stalling
            // consecutive same-side reloads during bursts. A `Release` store plus a
            // `SeqCst` fence keeps a plain store on the cursor and moves the locked
            // store-load barrier off the shared cursor cache line. The fence enters the
            // `SeqCst` total order and orders the preceding `Release` store against the
            // waiter's `SeqCst` registration and cursor recheck (and sleep-side fences).
            cursor.store(next, Ordering::Release);
            std::sync::atomic::fence(Ordering::SeqCst);
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            cursor.store(next, Ordering::SeqCst);
        }
    }

    #[inline]
    // The SC-ordered cursor publish and waiter load pair with waiter registration
    // followed by the SC cursor recheck. Only a registered waiter needs a wait-word RMW.
    fn publish_write(&self, next: u64) -> Result<(), ChannelError> {
        Self::publish_cursor(self.write_head(), next);
        if self.recv_waiters().load(Ordering::SeqCst) > 0 {
            self.wait_write_ptr().fetch_add(1, Ordering::SeqCst);
            self.wake_receivers()?;
        }
        Ok(())
    }

    #[inline]
    fn publish_read(&self, next: u64) -> Result<(), ChannelError> {
        Self::publish_cursor(self.read_head(), next);
        if self.send_waiters().load(Ordering::SeqCst) > 0 {
            self.wait_read_ptr().fetch_add(1, Ordering::SeqCst);
            self.wake_senders(false)?;
        }
        Ok(())
    }

    fn park_send(&self, deadline: Option<Instant>) -> Result<bool, ChannelError> {
        let remaining = match deadline {
            Some(dl) => {
                let now = Instant::now();
                if now >= dl {
                    return Ok(false);
                }
                Some(dl - now)
            }
            None => None,
        };
        let wait_word = self.wait_read_ptr();
        let expected = wait_word.load(Ordering::SeqCst);

        self.send_waiters().fetch_add(1, Ordering::SeqCst);

        let head = self.read_head().load(Ordering::SeqCst);
        let tail = self.write_head().load(Ordering::SeqCst);
        let next = tail.wrapping_add(1) & self.mask;
        if next != head {
            self.send_waiters().fetch_sub(1, Ordering::SeqCst);
            return Ok(true);
        }

        #[cfg(windows)]
        let woke = {
            if let Some(ref event) = self.send_wake_event {
                let slice = remaining
                    .map(|rem| rem.min(Duration::from_millis(5)))
                    .unwrap_or(Duration::from_millis(5));
                let signaled = event.wait(slice).map_err(sync::SyncError::Syscall);
                match signaled {
                    Ok(true) => Ok(true),
                    Ok(false) => {
                        let progressed = wait_word.load(Ordering::SeqCst) != expected
                            || (self.write_head().load(Ordering::SeqCst).wrapping_add(1)
                                & self.mask)
                                != self.read_head().load(Ordering::SeqCst);
                        Ok(progressed || deadline.is_none_or(|dl| Instant::now() < dl))
                    }
                    Err(e) => Err(e),
                }
            } else {
                let slice = remaining
                    .map(|rem| rem.min(Duration::from_millis(1)))
                    .unwrap_or(Duration::from_millis(1));
                let waited = sync::wait_on_address_timeout(wait_word, expected, slice);
                waited.map(|w| w || deadline.is_none_or(|dl| Instant::now() < dl))
            }
        };
        #[cfg(not(windows))]
        let woke = match remaining {
            Some(rem) => sync::wait_on_address_timeout(wait_word, expected, rem),
            None => sync::wait_on_address(wait_word, expected).map(|()| true),
        };
        self.send_waiters().fetch_sub(1, Ordering::SeqCst);
        Ok(woke?)
    }

    fn park_recv(&self, deadline: Option<Instant>) -> Result<bool, ChannelError> {
        let remaining = match deadline {
            Some(dl) => {
                let now = Instant::now();
                if now >= dl {
                    return Ok(false);
                }
                Some(dl - now)
            }
            None => None,
        };
        let wait_word = self.wait_write_ptr();
        let expected = wait_word.load(Ordering::SeqCst);

        self.recv_waiters().fetch_add(1, Ordering::SeqCst);

        let head = self.read_head().load(Ordering::SeqCst);
        let tail = self.write_head().load(Ordering::SeqCst);
        if head != tail {
            self.recv_waiters().fetch_sub(1, Ordering::SeqCst);
            return Ok(true);
        }

        #[cfg(windows)]
        let woke = {
            if let Some(ref event) = self.recv_wake_event {
                let slice = remaining
                    .map(|rem| rem.min(Duration::from_millis(5)))
                    .unwrap_or(Duration::from_millis(5));
                let signaled = event.wait(slice).map_err(sync::SyncError::Syscall);
                match signaled {
                    Ok(true) => Ok(true),
                    Ok(false) => {
                        let progressed = wait_word.load(Ordering::SeqCst) != expected
                            || self.read_head().load(Ordering::SeqCst)
                                != self.write_head().load(Ordering::SeqCst);
                        Ok(progressed || deadline.is_none_or(|dl| Instant::now() < dl))
                    }
                    Err(e) => Err(e),
                }
            } else {
                let slice = remaining
                    .map(|rem| rem.min(Duration::from_millis(1)))
                    .unwrap_or(Duration::from_millis(1));
                let waited = sync::wait_on_address_timeout(wait_word, expected, slice);
                waited.map(|w| w || deadline.is_none_or(|dl| Instant::now() < dl))
            }
        };
        #[cfg(not(windows))]
        let woke = match remaining {
            Some(rem) => sync::wait_on_address_timeout(wait_word, expected, rem),
            None => sync::wait_on_address(wait_word, expected).map(|()| true),
        };
        self.recv_waiters().fetch_sub(1, Ordering::SeqCst);
        Ok(woke?)
    }

    /// Blocking zero-copy send: waits for space if full, then calls `writer` to populate `len` bytes.
    pub fn send_with<F>(&self, len: usize, flags: u32, mut writer: F) -> Result<(), ChannelError>
    where
        F: FnMut(&mut [u8]),
    {
        let mut spins = 0u32;
        let backoff = Backoff::new();
        loop {
            match self.try_send_with(len, flags, &mut writer) {
                Ok(()) => return Ok(()),
                Err(ChannelError::Full) => {
                    if spins < 32 {
                        spins += 1;
                        backoff.spin();
                        continue;
                    }
                    spins = 0;
                    backoff.reset();
                    self.park_send(None)?;
                }
                Err(err) => return Err(err),
            }
        }
    }

    pub fn send(&self, payload: &[u8], flags: u32) -> Result<(), ChannelError> {
        let mut spins = 0u32;
        let backoff = Backoff::new();
        loop {
            match self.try_send(payload, flags) {
                Ok(()) => return Ok(()),
                Err(ChannelError::Full) => {
                    if spins < 32 {
                        spins += 1;
                        backoff.spin();
                        continue;
                    }
                    spins = 0;
                    backoff.reset();
                    self.park_send(None)?;
                }
                Err(err) => return Err(err),
            }
        }
    }

    pub fn send_timeout(
        &self,
        payload: &[u8],
        flags: u32,
        timeout: Duration,
    ) -> Result<bool, ChannelError> {
        let deadline = Instant::now() + timeout;
        let mut spins = 0u32;
        let backoff = Backoff::new();
        loop {
            match self.try_send(payload, flags) {
                Ok(()) => return Ok(true),
                Err(ChannelError::Full) => {
                    if spins < 32 {
                        if Instant::now() >= deadline {
                            return Ok(false);
                        }
                        spins += 1;
                        backoff.spin();
                        continue;
                    }
                    spins = 0;
                    backoff.reset();
                    if !self.park_send(Some(deadline))? {
                        return Ok(false);
                    }
                }
                Err(err) => return Err(err),
            }
        }
    }

    pub fn try_recv(&self, out: &mut [u8]) -> Result<usize, ChannelError> {
        if self.slot_borrowed.load(Ordering::Acquire) {
            return Err(ChannelError::SlotBorrowed);
        }
        let head = self.read_head().load(Ordering::Relaxed);
        let tail = self.load_consumer_tail(head);
        if head == tail {
            return Err(ChannelError::Empty);
        }
        // SAFETY: `load_consumer_tail` synchronized the producer's Release write via Acquire load;
        // `head != tail` guarantees slot `head` is published and exclusively readable by the consumer.
        let len = unsafe { self.read_slot(head, out)? };
        let next = head.wrapping_add(1) & self.mask;
        self.publish_read(next)?;
        Ok(len)
    }

    pub fn try_recv_with_flags(&self, out: &mut [u8]) -> Result<(usize, u32), ChannelError> {
        if self.slot_borrowed.load(Ordering::Acquire) {
            return Err(ChannelError::SlotBorrowed);
        }
        let head = self.read_head().load(Ordering::Relaxed);
        let tail = self.load_consumer_tail(head);
        if head == tail {
            return Err(ChannelError::Empty);
        }
        // SAFETY: `load_consumer_tail` synchronized the producer's Release write via Acquire load;
        // `head != tail` guarantees slot `head` is published and exclusively readable by the consumer.
        let (len, flags) = unsafe { self.read_slot_with_flags(head, out)? };
        let next = head.wrapping_add(1) & self.mask;
        self.publish_read(next)?;
        Ok((len, flags))
    }

    pub fn recv(&self, out: &mut [u8]) -> Result<usize, ChannelError> {
        loop {
            match self.try_recv(out) {
                Ok(len) => return Ok(len),
                Err(ChannelError::Empty) => {
                    self.park_recv(None)?;
                }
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
        loop {
            match self.try_recv(out) {
                Ok(len) => return Ok(Some(len)),
                Err(ChannelError::Empty) => {
                    if !self.park_recv(Some(deadline))? {
                        return Ok(None);
                    }
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Receive with hybrid spin-wait for low-latency sync scenarios.
    ///
    /// Spins checking for data availability for `spin_us` microseconds before
    /// falling back to futex-based blocking. This captures immediate responses
    /// with minimal overhead while still allowing efficient blocking for longer
    /// waits.
    ///
    /// # Arguments
    ///
    /// * `out` - Output buffer for received data
    /// * `spin_us` - Microseconds to spin before blocking (typically 2-10)
    /// * `timeout` - Total timeout (includes spin time)
    ///
    /// # Returns
    ///
    /// * `Ok(Some(len))` - Data received, returns length
    /// * `Ok(None)` - Timeout expired
    /// * `Err` - Error during receive
    ///
    /// # Performance
    ///
    /// For immediate data (common case):
    /// - Returns in ~1-3µs without syscall
    ///
    /// For delayed data arriving during spin:
    /// - Returns in ~spin_us without syscall
    ///
    /// For delayed data arriving after spin:
    /// - Falls back to futex wait (~5-10µs wakeup latency)
    pub fn recv_hybrid(
        &self,
        out: &mut [u8],
        spin_us: u64,
        timeout: Duration,
    ) -> Result<Option<usize>, ChannelError> {
        // Fast path: data already available
        match self.try_recv(out) {
            Ok(len) => return Ok(Some(len)),
            Err(ChannelError::Empty) => {}
            Err(e) => return Err(e),
        }

        let start = Instant::now();
        let spin_deadline = start + Duration::from_micros(spin_us);
        let timeout_deadline = start + timeout;

        // Spin phase: tight loop checking for data
        while Instant::now() < spin_deadline {
            if self.has_data() {
                match self.try_recv(out) {
                    Ok(len) => return Ok(Some(len)),
                    Err(ChannelError::Empty) => {} // Spurious, retry
                    Err(e) => return Err(e),
                }
            }
            std::hint::spin_loop();
        }

        // Park phase: fall back to futex-based wait
        loop {
            match self.try_recv(out) {
                Ok(len) => return Ok(Some(len)),
                Err(ChannelError::Empty) => {
                    if !self.park_recv(Some(timeout_deadline))? {
                        return Ok(None);
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Try to receive a message as a zero-copy view.
    ///
    /// Returns a `SlotView` that provides direct access to the ring buffer data.
    /// The slot is released when the view is dropped.
    ///
    /// # Note
    /// Only one SlotView can be active at a time per ring. The next recv will
    /// return `SlotBorrowed` until the current SlotView is released.
    pub fn try_recv_view(self: &Arc<Self>) -> Result<SlotView, ChannelError> {
        if self.slot_borrowed.load(Ordering::Acquire) {
            return Err(ChannelError::SlotBorrowed);
        }

        let head = self.read_head().load(Ordering::Relaxed);
        let tail = self.load_consumer_tail(head);
        if head == tail {
            return Err(ChannelError::Empty);
        }

        if self
            .slot_borrowed
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Err(ChannelError::SlotBorrowed);
        }

        let head = self.read_head().load(Ordering::Acquire);
        let tail = self.load_consumer_tail(head);
        if head == tail {
            self.slot_borrowed.store(false, Ordering::Release);
            return Err(ChannelError::Empty);
        }

        // SAFETY: `load_consumer_tail` synchronized the producer's Release write via Acquire load;
        // `head != tail` guarantees slot `head` is published and valid until `SlotView` drops.
        let (data_ptr, length, flags) = unsafe { self.peek_slot(head) };
        if length > self.payload_capacity() {
            self.slot_borrowed.store(false, Ordering::Release);
            return Err(ChannelError::CorruptedSlot);
        }

        Ok(SlotView {
            ring: Arc::clone(self),
            slot_index: head,
            data_ptr,
            length,
            flags,
            released: false,
        })
    }

    /// Drain up to `max` messages from the ring without blocking.
    ///
    /// This is more efficient than calling `try_recv` in a loop because:
    /// 1. Only one atomic read_head store at the end (amortized)
    /// 2. Only one conditional wake check at the end
    ///
    /// # Arguments
    ///
    /// * `max` - Maximum number of messages to receive
    ///
    /// # Returns
    ///
    /// Vector of `(payload, flags)` tuples. Returns empty Vec if ring is empty.
    ///
    /// # Performance
    ///
    /// For N messages: O(1) atomic stores instead of O(N).
    /// Wake syscall amortized across batch.
    /// Drain up to `max` messages without blocking.
    ///
    /// Returns a vector of `(payload, flags)` tuples, or an empty `Vec` if the ring is empty or
    /// currently borrowed by a `SlotView`.
    ///
    /// # Errors
    /// Returns [`ChannelError::CorruptedSlot`] if an unread slot header claims a payload length
    /// exceeding [`Self::payload_capacity`]. Any slots validated prior to the corrupted slot are
    /// committed to `read_head`; `read_head` does not advance past the corrupted slot.
    pub fn try_recv_batch(&self, max: usize) -> Result<Vec<(Vec<u8>, u32)>, ChannelError> {
        if max == 0 || self.slot_borrowed.load(Ordering::Acquire) {
            return Ok(Vec::new());
        }

        // PERF: Relaxed loads for availability check
        let mut head = self.read_head().load(Ordering::Relaxed);
        let tail = self.write_head().load(Ordering::Relaxed);

        if head == tail {
            return Ok(Vec::new()); // Empty - fast return
        }

        let available = (tail.wrapping_sub(head) & self.mask) as usize;
        let mut results = Vec::with_capacity(max.min(available));

        // CRITICAL: Acquire fence before reading any slot data
        std::sync::atomic::fence(Ordering::Acquire);

        // Drain available messages up to max
        let mut count = 0;
        let mut batch_err = None;
        while head != tail && count < max {
            match self.read_slot_to_vec_after_fence(head) {
                Ok((payload, flags)) => {
                    results.push((payload, flags));
                    head = head.wrapping_add(1) & self.mask;
                    count += 1;
                }
                Err(err) => {
                    batch_err = Some(err);
                    break;
                }
            }
        }

        if count > 0 {
            // Single atomic store for all reads
            Self::publish_cursor(self.read_head(), head);

            // PERF: Single conditional wake for entire batch
            if self.send_waiters().load(Ordering::SeqCst) > 0 {
                self.wait_read_ptr()
                    .fetch_add(count as u32, Ordering::SeqCst);
                // Wake all waiting senders since we freed multiple slots
                let _ = self.wake_senders(true);
            }
        }

        if let Some(err) = batch_err {
            return Err(err);
        }

        Ok(results)
    }

    /// Drain up to `max_items` slots in-place without allocating heap `Vec<u8>` buffers,
    /// advancing `read_head` and waking waiting senders once for the entire drained batch.
    pub fn drain_with<F>(&self, max_items: usize, mut f: F) -> Result<usize, ChannelError>
    where
        F: FnMut(&[u8], u32),
    {
        if max_items == 0 {
            return Ok(0);
        }
        if self.slot_borrowed.load(Ordering::Acquire) {
            return Err(ChannelError::SlotBorrowed);
        }

        let initial_head = self.read_head().load(Ordering::Relaxed);
        let initial_tail = self.load_consumer_tail(initial_head);
        if initial_head == initial_tail {
            return Ok(0);
        }

        if self
            .slot_borrowed
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Err(ChannelError::SlotBorrowed);
        }

        struct DrainCommitGuard<'a> {
            ring: &'a SpscRing,
            head: u64,
            count: usize,
        }
        impl Drop for DrainCommitGuard<'_> {
            fn drop(&mut self) {
                if self.count > 0 {
                    SpscRing::publish_cursor(self.ring.read_head(), self.head);
                    if self.ring.send_waiters().load(Ordering::SeqCst) > 0 {
                        self.ring
                            .wait_read_ptr()
                            .fetch_add(self.count as u32, Ordering::SeqCst);
                        let _ = self.ring.wake_senders(true);
                    }
                }
                self.ring.slot_borrowed.store(false, Ordering::Release);
            }
        }

        let head = self.read_head().load(Ordering::Acquire);
        let mut tail = self.load_consumer_tail(head);
        if head == tail {
            self.slot_borrowed.store(false, Ordering::Release);
            return Ok(0);
        }

        let mut guard = DrainCommitGuard {
            ring: self,
            head,
            count: 0,
        };
        let cap = self.payload_capacity();

        loop {
            while guard.head != tail && guard.count < max_items {
                // SAFETY: guard.head != tail and Acquire load of write_head synchronized slot writes.
                let (data_ptr, length, flags) = unsafe { self.peek_slot(guard.head) };
                if length > cap {
                    return Err(ChannelError::CorruptedSlot);
                }
                // SAFETY: length <= payload_capacity() and slot remains borrowed until DrainCommitGuard drops.
                let slice = unsafe { core::slice::from_raw_parts(data_ptr, length) };
                guard.head = guard.head.wrapping_add(1) & self.mask;
                guard.count += 1;
                f(slice, flags);
            }

            if guard.count >= max_items {
                break;
            }
            let fresh_tail = self.write_head().load(Ordering::Acquire);
            if fresh_tail == tail {
                break;
            }
            self.cached_write_head
                .0
                .store(fresh_tail, Ordering::Release);
            tail = fresh_tail;
        }

        Ok(guard.count)
    }

    /// Read a slot into a new `Vec` without requiring a pre-allocated buffer.
    ///
    /// # Errors
    /// Returns [`ChannelError::CorruptedSlot`] if the slot header's `len` exceeds
    /// [`Self::payload_capacity`].
    pub fn read_slot_to_vec(&self, index: u64) -> Result<(Vec<u8>, u32), ChannelError> {
        std::sync::atomic::fence(Ordering::Acquire);
        self.read_slot_to_vec_after_fence(index)
    }

    #[inline]
    fn read_slot_to_vec_after_fence(&self, index: u64) -> Result<(Vec<u8>, u32), ChannelError> {
        // SAFETY: `self.slot_ptr(index)` masks `index` with `self.mask` (`slots - 1`) inside the
        // validated `layout.ring_size` region, and `layout.slot_size >= size_of::<SlotHeader>()`.
        let slot = unsafe { self.slot_ptr(index) };
        // SAFETY: `slot` lies within the validated ring region and is aligned to `SlotHeader`.
        let header = unsafe { &*slot.cast::<SlotHeader>() };
        let len = header.len as usize;
        if len > self.payload_capacity() {
            return Err(ChannelError::CorruptedSlot);
        }
        let flags = header.flags;
        // SAFETY: `SlotHeader` sits at the start of the slot; `payload_ptr` is within the slot's
        // `payload_capacity()` bytes and `len <= self.payload_capacity()` was checked above.
        let payload_ptr = unsafe { slot.add(core::mem::size_of::<SlotHeader>()) };

        let mut payload = Vec::with_capacity(len);
        // SAFETY: `payload_ptr` points to `len` readable bytes inside the slot, `payload` has
        // `len` bytes of non-overlapping uninitialized capacity, and `set_len(len)` runs only
        // after every byte has been written.
        unsafe {
            ptr::copy_nonoverlapping(payload_ptr, payload.as_mut_ptr(), len);
            payload.set_len(len);
        }
        Ok((payload, flags))
    }

    /// Reset the ring to empty state. Used for reclaiming rings from dead workers.
    ///
    /// # Safety
    /// Caller must ensure no other thread is reading or writing to this ring.
    /// Typically called after a worker process has died and before respawning.
    pub unsafe fn reset(&self) {
        self.read_head().store(0, Ordering::Release);
        self.write_head().store(0, Ordering::Release);
        self.wait_read_ptr().store(0, Ordering::Release);
        self.wait_write_ptr().store(0, Ordering::Release);
        self.send_waiters().store(0, Ordering::Release);
        self.recv_waiters().store(0, Ordering::Release);
        self.consumer_sleeping().store(0, Ordering::Release);
        self.active_flags().store(0, Ordering::Release);
        self.cached_read_head.0.store(0, Ordering::Release);
        self.cached_write_head.0.store(0, Ordering::Release);
        self.slot_borrowed.store(false, Ordering::Release);
        // SAFETY: `self.header` points to a validated `ShmHeader` kept alive by `self.region`, and
        // `generation` is an `AtomicU32` safe to reference under shared `&self`.
        let header = unsafe { &*self.header };
        let next_gen = header
            .generation
            .fetch_add(1, Ordering::Release)
            .wrapping_add(1);
        self.cached_generation.store(next_gen, Ordering::Release);
    }

    pub(super) fn read_head(&self) -> &core::sync::atomic::AtomicU64 {
        // SAFETY: `self.header` is aligned and valid for the lifetime of `self.region`.
        unsafe { &(*self.header).read_head.0 }
    }

    fn write_head(&self) -> &core::sync::atomic::AtomicU64 {
        // SAFETY: `self.header` is aligned and valid for the lifetime of `self.region`.
        unsafe { &(*self.header).write_head.0 }
    }

    fn wait_read_ptr(&self) -> &core::sync::atomic::AtomicU32 {
        // SAFETY: `self.header` is aligned and valid for the lifetime of `self.region`.
        unsafe { &(*self.header).wait_read.0 }
    }

    fn wait_write_ptr(&self) -> &core::sync::atomic::AtomicU32 {
        // SAFETY: `self.header` is aligned and valid for the lifetime of `self.region`.
        unsafe { &(*self.header).wait_write.0 }
    }

    /// Counter for threads blocked waiting to send (ring full).
    fn send_waiters(&self) -> &core::sync::atomic::AtomicU32 {
        // SAFETY: `self.header` is aligned and valid for the lifetime of `self.region`.
        unsafe { &(*self.header).send_waiters.0 }
    }

    /// Counter for threads blocked waiting to recv (ring empty).
    pub(super) fn recv_waiters(&self) -> &core::sync::atomic::AtomicU32 {
        // SAFETY: `self.header` is aligned and valid for the lifetime of `self.region`.
        unsafe { &(*self.header).recv_waiters.0 }
    }

    pub(super) unsafe fn slot_ptr(&self, index: u64) -> *mut u8 {
        let offset = (index as usize & self.mask as usize) * self.layout.slot_size;
        // SAFETY: `index & self.mask < self.layout.slots` and `validate_region_for_layout` verified
        // `slots * slot_size <= layout.ring_size` within `self.region`.
        unsafe { self.data.add(offset) }
    }

    unsafe fn write_slot(&self, index: u64, payload: &[u8], flags: u32) {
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

    unsafe fn read_slot(&self, index: u64, out: &mut [u8]) -> Result<usize, ChannelError> {
        // SAFETY: Caller guarantees slot `index` was published via Acquire load of `write_head`
        // and no producer overwrites it before `publish_read`; `len` is bounds-checked before copy.
        unsafe { self.read_slot_with_flags(index, out).map(|(len, _)| len) }
    }

    unsafe fn read_slot_with_flags(
        &self,
        index: u64,
        out: &mut [u8],
    ) -> Result<(usize, u32), ChannelError> {
        // SAFETY: Caller guarantees slot `index` was published via Acquire load of `write_head`
        // and no producer overwrites it before `publish_read`; `len` is bounds-checked before copy.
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

    /// Peek at a slot without copying or advancing the cursor.
    ///
    /// Returns (data_ptr, length, flags).
    ///
    /// # Safety
    /// Caller must ensure the index is valid (head <= index < tail).
    unsafe fn peek_slot(&self, index: u64) -> (*const u8, usize, u32) {
        // SAFETY: Caller guarantees `index` is published and readable (`head <= index < tail`);
        // `slot_ptr(index)` is `SlotHeader`-aligned inside the validated ring region.
        unsafe {
            let slot = self.slot_ptr(index);
            let header = &*slot.cast::<SlotHeader>();
            let len = header.len as usize;
            let flags = header.flags;
            let payload_ptr = slot.add(core::mem::size_of::<SlotHeader>());
            (payload_ptr, len, flags)
        }
    }
}
