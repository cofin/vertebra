mod layout;
mod ops;

#[cfg(any(unix, windows))]
use super::map_shm_error;
use crate::broker::{BrokerError, CLOCK_REF_BIT, ShmLeaseTable, monotonic_now_ns};
use crate::shm::ShmRegion;
#[cfg(any(unix, windows))]
use crate::shm::{NamedAttach, ShmError};
#[cfg(test)]
use layout::BUSY_BACKOFF_HOOK;
use layout::{
    ArenaEntry, CacheSlotSnapshot, MAX_SHM_CACHE_CAPACITY, SHM_CACHE_HEADER_VERSION,
    SHM_CACHE_MAGIC, VAL_FLAG_ARENA,
};
pub use layout::{
    SHM_CACHE_MAX_KEY_BYTES, SHM_CACHE_MAX_VALUE_BYTES, SharedCacheStats, ShmCacheHeader,
    ShmCacheSlot,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

const ARENA_UNLOCKED: u32 = 0;
const ARENA_CONTENDED_BIT: u32 = 1 << 31;
const ARENA_PID_MASK: u32 = !ARENA_CONTENDED_BIT;
const ARENA_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

#[inline]
fn current_arena_lock_pid() -> u32 {
    let pid = std::process::id() & ARENA_PID_MASK;
    if pid == 0 { 1 } else { pid }
}

pub(super) struct ArenaLockGuard<'a> {
    lock: &'a AtomicU32,
}

impl<'a> ArenaLockGuard<'a> {
    pub(super) fn try_acquire(lock: &'a AtomicU32) -> Option<Self> {
        Self::try_acquire_with_timeout(lock, ARENA_LOCK_TIMEOUT)
    }

    pub(super) fn try_acquire_with_timeout(
        lock: &'a AtomicU32,
        timeout: std::time::Duration,
    ) -> Option<Self> {
        let self_pid = current_arena_lock_pid();
        if lock
            .compare_exchange(
                ARENA_UNLOCKED,
                self_pid,
                Ordering::Acquire,
                Ordering::Relaxed,
            )
            .is_ok()
        {
            return Some(Self { lock });
        }
        Self::acquire_slow(lock, self_pid, timeout)
    }

    #[cold]
    fn acquire_slow(
        lock: &'a AtomicU32,
        self_pid: u32,
        timeout: std::time::Duration,
    ) -> Option<Self> {
        let deadline = std::time::Instant::now() + timeout;
        let contended_self = self_pid | ARENA_CONTENDED_BIT;
        let mut spins = 0u32;
        let mut state = lock.load(Ordering::Relaxed);
        loop {
            if state == ARENA_UNLOCKED {
                match lock.compare_exchange_weak(
                    ARENA_UNLOCKED,
                    contended_self,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => return Some(Self { lock }),
                    Err(observed) => {
                        state = observed;
                        continue;
                    }
                }
            }
            if spins < 32 {
                spins += 1;
                std::hint::spin_loop();
                state = lock.load(Ordering::Relaxed);
                continue;
            }
            let holder_pid = state & ARENA_PID_MASK;
            if holder_pid != 0 && holder_pid != self_pid && !crate::shm::is_pid_alive(holder_pid) {
                if lock
                    .compare_exchange(state, contended_self, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return Some(Self { lock });
                }
                state = lock.load(Ordering::Relaxed);
                continue;
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return None;
            }
            if (state & ARENA_CONTENDED_BIT) == 0 {
                let marked = state | ARENA_CONTENDED_BIT;
                match lock.compare_exchange(state, marked, Ordering::Relaxed, Ordering::Relaxed) {
                    Ok(_) => state = marked,
                    Err(observed) => {
                        state = observed;
                        continue;
                    }
                }
            }
            let wait_slice = (deadline - now).min(std::time::Duration::from_millis(1));
            if crate::sync::wait_on_address_timeout(lock, state, wait_slice).is_err() {
                std::thread::yield_now();
            }
            state = lock.load(Ordering::Relaxed);
        }
    }
}

impl Drop for ArenaLockGuard<'_> {
    fn drop(&mut self) {
        let prev = self.lock.swap(ARENA_UNLOCKED, Ordering::Release);
        if (prev & ARENA_CONTENDED_BIT) != 0 {
            let _ = crate::sync::wake_one(self.lock);
        }
    }
}

struct LiveArenaEntry {
    slot_idx: usize,
    seq: u64,
    ticket: u64,
    byte_off: usize,
    aligned_len: usize,
    alloc_seq: u64,
    expiry_ns: u64,
    has_clock_ref: bool,
    skipped: bool,
}

#[derive(Clone, Copy)]
enum TombstonePolicy {
    Unconditional,
    LiveVictim {
        was_clock_ref: bool,
        prev_expiry_ns: u64,
    },
}

#[inline]
fn slot_in_clock_arc(hand: usize, target: usize, idx: usize, mask: usize) -> bool {
    let dist_target = target.wrapping_sub(hand) & mask;
    let dist_idx = idx.wrapping_sub(hand) & mask;
    dist_idx <= dist_target
}

pub struct SharedCache {
    header: *mut ShmCacheHeader,
    slots: *mut ShmCacheSlot,
    capacity: usize,
    max_value_bytes: usize,
    arena: *mut AtomicU64,
    arena_size: usize,
    _region: Option<Arc<ShmRegion>>,
    lease_table: std::sync::RwLock<Option<Arc<ShmLeaseTable>>>,
    last_channel_dropped: AtomicU64,
}

// SAFETY: All `ShmCacheHeader`, `ShmCacheSlot`, and overflow arena words accessed after
// initialization use atomics, and `capacity`, `max_value_bytes`, and `arena_size` are validated
// once and stored immutably on `SharedCache`.
unsafe impl Send for SharedCache {}
// SAFETY: Shared references only perform atomic operations or read immutable layout fields.
unsafe impl Sync for SharedCache {}

impl SharedCache {
    fn from_region_at_offset(
        region: Arc<ShmRegion>,
        offset: usize,
        capacity: u32,
        max_value_bytes: usize,
        arena_bytes: usize,
        create: bool,
    ) -> Result<Self, BrokerError> {
        if !offset.is_multiple_of(std::mem::align_of::<ShmCacheHeader>()) {
            return Err(BrokerError::InvalidCapacity);
        }

        let (validated_cap, resolved_max_val, resolved_arena_off, resolved_arena_sz) = if create {
            let base = capacity.max(16);
            if base > MAX_SHM_CACHE_CAPACITY {
                return Err(BrokerError::InvalidCapacity);
            }
            let cap = base
                .checked_next_power_of_two()
                .ok_or(BrokerError::InvalidCapacity)?;
            let (max_val, arena_sz) =
                Self::normalize_value_and_arena(max_value_bytes, arena_bytes)?;
            let slots_end = Self::required_size(cap, 0);
            let req_size = Self::required_size(cap, arena_sz);
            let arena_off = if arena_sz > 0 { slots_end } else { 0 };
            let expected_end = offset
                .checked_add(req_size)
                .ok_or(BrokerError::InvalidCapacity)?;
            if region.len() < expected_end {
                return Err(BrokerError::RegionTooSmall {
                    expected: expected_end,
                    actual: region.len(),
                });
            }
            // SAFETY: `region` spans at least `offset + req_size` bytes and `offset` is 64B-aligned.
            unsafe {
                std::ptr::write_bytes(region.as_ptr().add(offset), 0, req_size);
                let hdr = &mut *(region.as_ptr().add(offset) as *mut ShmCacheHeader);
                hdr.magic = SHM_CACHE_MAGIC;
                hdr.capacity = cap;
                hdr.max_entries = cap;
                hdr.capacity_bytes = req_size as u64;
                hdr.clock_hand.store(0, Ordering::Relaxed);
                hdr.header_version = SHM_CACHE_HEADER_VERSION;
                hdr.hits.store(0, Ordering::Relaxed);
                hdr.misses.store(0, Ordering::Relaxed);
                hdr.sets.store(0, Ordering::Relaxed);
                hdr.evictions.store(0, Ordering::Relaxed);
                hdr.expirations.store(0, Ordering::Relaxed);
                hdr.max_value_bytes = max_val as u32;
                hdr.arena_offset = arena_off as u64;
                hdr.arena_size = arena_sz as u64;
                hdr.arena_write_cursor.store(0, Ordering::Relaxed);
                hdr.arena_lock.store(0, Ordering::Relaxed);
                hdr.arena_cursor_off.store(0, Ordering::Relaxed);
                hdr.arena_alloc_seq.store(0, Ordering::Relaxed);
                hdr._pad2 = [0u8; 16];
            }
            (cap, max_val, arena_off, arena_sz)
        } else {
            let hdr_end = offset
                .checked_add(std::mem::size_of::<ShmCacheHeader>())
                .ok_or(BrokerError::InvalidCapacity)?;
            if region.len() < hdr_end {
                return Err(BrokerError::RegionTooSmall {
                    expected: hdr_end,
                    actual: region.len(),
                });
            }
            // SAFETY: `region` spans at least `offset + size_of::<ShmCacheHeader>()` and `offset` is 64B-aligned.
            let (hdr_magic, cap, hdr_version, hdr_max_val, hdr_arena_off, hdr_arena_sz) = unsafe {
                let hdr = region.as_ptr().add(offset) as *const ShmCacheHeader;
                (
                    std::ptr::addr_of!((*hdr).magic).read_volatile(),
                    std::ptr::addr_of!((*hdr).capacity).read_volatile(),
                    std::ptr::addr_of!((*hdr).header_version).read_volatile(),
                    std::ptr::addr_of!((*hdr).max_value_bytes).read_volatile(),
                    std::ptr::addr_of!((*hdr).arena_offset).read_volatile(),
                    std::ptr::addr_of!((*hdr).arena_size).read_volatile(),
                )
            };
            let (max_val, arena_off, arena_sz, req_size) = Self::validate_header_layout(
                hdr_magic,
                cap,
                hdr_version,
                hdr_max_val,
                hdr_arena_off,
                hdr_arena_sz,
            )?;
            let expected_end = offset
                .checked_add(req_size)
                .ok_or(BrokerError::InvalidCapacity)?;
            if region.len() < expected_end {
                return Err(BrokerError::RegionTooSmall {
                    expected: expected_end,
                    actual: region.len(),
                });
            }
            (cap, max_val, arena_off, arena_sz)
        };

        // SAFETY: `offset + total_needed <= region.len()` was verified above.
        let header_ptr = unsafe { region.as_ptr().add(offset) as *mut ShmCacheHeader };
        // SAFETY: `slots_ptr` immediately follows `ShmCacheHeader` within the validated region.
        let slots_ptr = unsafe {
            (header_ptr as *mut u8).add(std::mem::size_of::<ShmCacheHeader>()) as *mut ShmCacheSlot
        };
        let arena_ptr = if resolved_arena_sz > 0 {
            // SAFETY: `resolved_arena_off` is 64B-aligned and `resolved_arena_off + resolved_arena_sz`
            // lies within `region` starting at `header_ptr`.
            unsafe { (header_ptr as *mut u8).add(resolved_arena_off) as *mut AtomicU64 }
        } else {
            std::ptr::null_mut()
        };

        Ok(Self {
            header: header_ptr,
            slots: slots_ptr,
            capacity: validated_cap as usize,
            max_value_bytes: resolved_max_val,
            arena: arena_ptr,
            arena_size: resolved_arena_sz,
            _region: Some(region),
            lease_table: std::sync::RwLock::new(None),
            last_channel_dropped: AtomicU64::new(0),
        })
    }

    #[cfg(any(unix, windows))]
    pub fn open_or_create_named(
        name: &str,
        capacity_bytes: usize,
        max_entries: u32,
        max_value_bytes: usize,
        arena_bytes: usize,
    ) -> Result<(Self, bool), BrokerError> {
        let (resolved_max_val, resolved_arena) =
            Self::normalize_value_and_arena(max_value_bytes, arena_bytes)?;
        let entries_from_bytes = (capacity_bytes / std::mem::size_of::<ShmCacheSlot>()) as u32;
        let target = max_entries.max(entries_from_bytes).max(16);
        if target > MAX_SHM_CACHE_CAPACITY {
            return Err(BrokerError::InvalidCapacity);
        }
        let cap = target
            .checked_next_power_of_two()
            .ok_or(BrokerError::InvalidCapacity)?;
        let slots_end = Self::required_size(cap, 0);
        let req_size = Self::required_size(cap, resolved_arena);
        let arena_off = if resolved_arena > 0 { slots_end } else { 0 };
        let normalized = if name.starts_with('/') {
            name.to_string()
        } else {
            format!("/{name}")
        };
        let attach_res = ShmRegion::open_or_create_named(&normalized, req_size, |region| {
            let len = region.len();
            if len < req_size {
                return Err(ShmError::InvalidSize);
            }
            // Zero-filling commits every page; refuse up front when the backing tmpfs cannot
            // hold the segment so creation fails with `ENOSPC` instead of faulting mid-fill.
            if !crate::shm::dev_shm_has_headroom(req_size) {
                #[cfg(unix)]
                return Err(std::io::Error::from_raw_os_error(libc::ENOSPC).into());
                #[cfg(windows)]
                return Err(ShmError::InvalidSize);
            }
            // SAFETY: Exclusive initialization closure owns `region` up to `req_size`.
            unsafe {
                let slice = region.as_mut_slice();
                slice[..req_size].fill(0);
                let chdr = &mut *(slice.as_mut_ptr() as *mut ShmCacheHeader);
                chdr.magic = SHM_CACHE_MAGIC;
                chdr.capacity = cap;
                chdr.max_entries = cap;
                chdr.capacity_bytes = req_size as u64;
                chdr.clock_hand.store(0, Ordering::Relaxed);
                chdr.header_version = SHM_CACHE_HEADER_VERSION;
                chdr.max_value_bytes = resolved_max_val as u32;
                chdr.arena_offset = arena_off as u64;
                chdr.arena_size = resolved_arena as u64;
                chdr.arena_write_cursor.store(0, Ordering::Relaxed);
                chdr.arena_lock.store(0, Ordering::Relaxed);
                chdr.arena_cursor_off.store(0, Ordering::Relaxed);
                chdr.arena_alloc_seq.store(0, Ordering::Relaxed);
                chdr._pad2 = [0u8; 16];
            }
            Ok(())
        });

        let (mut region, created) = match attach_res {
            Ok(NamedAttach::Created(r)) => (r, true),
            Ok(NamedAttach::Attached(r)) => (r, false),
            Err(ShmError::InUse { owner_pid }) => {
                // Existing live segment may have a smaller size than `req_size`; probe its
                // `ShmCacheHeader` and attach adopting the creator's exact layout.
                let probe =
                    ShmRegion::open_named(&normalized, std::mem::size_of::<ShmCacheHeader>())
                        .map_err(|_| BrokerError::SegmentInUse { owner_pid })?;
                let existing_needed =
                    Self::inspect_existing_region_size(&probe).map_err(|err| match err {
                        BrokerError::UnsupportedAbi(_) | BrokerError::InvalidMagic(_) => err,
                        _ => BrokerError::SegmentInUse { owner_pid },
                    })?;
                let attached = if probe.len() >= existing_needed {
                    probe
                } else {
                    drop(probe);
                    ShmRegion::open_named(&normalized, existing_needed)
                        .map_err(|e| map_shm_error(e, &normalized))?
                };
                (attached, false)
            }
            Err(e) => return Err(map_shm_error(e, &normalized)),
        };
        if !created {
            let needed = Self::inspect_existing_region_size(&region)?;
            if region.len() < needed {
                drop(region);
                region = ShmRegion::open_named(&normalized, needed)
                    .map_err(|e| map_shm_error(e, &normalized))?;
            }
        }
        let cache = Self::from_region_at_offset(
            Arc::new(region),
            0,
            cap,
            SHM_CACHE_MAX_VALUE_BYTES,
            0,
            false,
        )?;
        Ok((cache, created))
    }

    #[inline]
    fn header(&self) -> &ShmCacheHeader {
        // SAFETY: `self.header` points to a validated `ShmCacheHeader` kept alive by `self._region`.
        unsafe { &*self.header }
    }

    #[inline]
    fn slot(&self, index: usize) -> &ShmCacheSlot {
        debug_assert!(index < self.capacity);
        // SAFETY: `index < self.capacity` and `self.slots` was validated for `self.capacity` entries.
        unsafe { &*self.slots.add(index) }
    }

    #[inline]
    pub fn capacity(&self) -> u32 {
        self.capacity as u32
    }

    #[inline]
    pub fn max_value_bytes(&self) -> usize {
        self.max_value_bytes
    }

    #[inline]
    pub fn arena_bytes(&self) -> usize {
        self.arena_size
    }

    #[inline]
    fn is_arena_entry_live(&self, ticket: u64, val_len: usize) -> bool {
        if self.arena_size == 0 || self.arena.is_null() || val_len <= SHM_CACHE_MAX_VALUE_BYTES {
            return false;
        }
        let Some(aligned_len) = val_len.checked_add(7).map(|n| (n & !7) as u64) else {
            return false;
        };
        let (alloc_seq, byte_off) = Self::unpack_arena_ticket(ticket);
        if alloc_seq == 0 || (byte_off & 7) != 0 {
            return false;
        }
        if alloc_seq > self.header().arena_alloc_seq.load(Ordering::Acquire) {
            return false;
        }
        byte_off.saturating_add(aligned_len) <= self.arena_size as u64
    }

    #[inline]
    fn is_snapshot_live(
        &self,
        expiry_ns: u64,
        now: u64,
        val_len: usize,
        arena_ticket: Option<u64>,
    ) -> bool {
        if expiry_ns > 0 && now >= expiry_ns {
            return false;
        }
        if let Some(ticket) = arena_ticket {
            return self.is_arena_entry_live(ticket, val_len);
        }
        true
    }

    /// Digest binding an arena payload to the reservation it was published under.
    #[inline]
    fn arena_payload_digest(ticket: u64, value: &[u8]) -> u64 {
        twox_hash::XxHash3_64::oneshot_with_seed(ticket, value)
    }

    #[cfg(test)]
    fn reserve_and_write_arena(&self, value: &[u8]) -> Option<ArenaEntry> {
        let guard = ArenaLockGuard::try_acquire(&self.header().arena_lock)?;
        let (entry, evicted_live) = self.reserve_and_write_arena_locked(&guard, value, None)?;
        if evicted_live > 0 {
            self.header()
                .evictions
                .fetch_add(evicted_live, Ordering::Relaxed);
        }
        Some(entry)
    }

    fn reserve_and_write_arena_locked(
        &self,
        guard: &ArenaLockGuard<'_>,
        value: &[u8],
        exclude_key_hash: Option<(u64, &[u8])>,
    ) -> Option<(ArenaEntry, u64)> {
        self.reserve_and_write_arena_inner(guard, value, exclude_key_hash, true)
    }

    fn find_next_fit_gap(
        live_entries: &[LiveArenaEntry],
        needed: usize,
        cursor_off: usize,
        arena_size: usize,
    ) -> Option<usize> {
        let mut wrap_match: Option<usize> = None;
        let mut pos = 0usize;
        for entry in live_entries {
            let start = entry.byte_off;
            let end = start + entry.aligned_len;
            if start > pos {
                let gap_start = pos;
                let gap_end = start;
                if wrap_match.is_none() && gap_end - gap_start >= needed {
                    wrap_match = Some(gap_start);
                }
                let after_cursor = gap_start.max(cursor_off);
                if gap_end.saturating_sub(after_cursor) >= needed {
                    return Some(after_cursor);
                }
            }
            pos = pos.max(end);
        }
        if arena_size > pos {
            let gap_start = pos;
            let gap_end = arena_size;
            if wrap_match.is_none() && gap_end - gap_start >= needed {
                wrap_match = Some(gap_start);
            }
            let after_cursor = gap_start.max(cursor_off);
            if gap_end.saturating_sub(after_cursor) >= needed {
                return Some(after_cursor);
            }
        }
        wrap_match
    }

    fn tombstone_arena_slot_matching_ticket(
        &self,
        slot_idx: usize,
        initial_seq: u64,
        ticket: u64,
        policy: TombstonePolicy,
    ) -> Option<bool> {
        let slot = self.slot(slot_idx);
        let mut expected_seq = initial_seq;
        for _ in 0..16 {
            let odd_seq = expected_seq.wrapping_add(1);
            if slot
                .seq
                .compare_exchange(expected_seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                Self::write_tombstone_locked(slot, odd_seq);
                return Some(true);
            }
            match self.read_slot_snapshot(slot) {
                CacheSlotSnapshot::Occupied {
                    seq,
                    arena_ticket,
                    expiry_ns,
                    clock_and_flags,
                    ..
                } if arena_ticket == Some(ticket) => {
                    if let TombstonePolicy::LiveVictim {
                        was_clock_ref,
                        prev_expiry_ns,
                    } = policy
                    {
                        if !was_clock_ref && (clock_and_flags & CLOCK_REF_BIT) != 0 {
                            return None;
                        }
                        if prev_expiry_ns > 0 && (expiry_ns == 0 || expiry_ns > prev_expiry_ns) {
                            return None;
                        }
                    }
                    expected_seq = seq;
                }
                CacheSlotSnapshot::Busy => return None,
                _ => return Some(false),
            }
        }
        None
    }

    fn evict_arena_victim_slot(&self, victim: &LiveArenaEntry) -> Option<bool> {
        self.tombstone_arena_slot_matching_ticket(
            victim.slot_idx,
            victim.seq,
            victim.ticket,
            TombstonePolicy::LiveVictim {
                was_clock_ref: victim.has_clock_ref,
                prev_expiry_ns: victim.expiry_ns,
            },
        )
    }

    fn reset_arena_epoch_locked(
        &self,
        _guard: &ArenaLockGuard<'_>,
        allow_evict: bool,
    ) -> Option<u64> {
        let hdr = self.header();
        let now = monotonic_now_ns();
        let mut live_slots: Vec<(usize, u64, u64)> = Vec::new();
        for idx in 0..self.capacity {
            let slot = self.slot(idx);
            for retry in 0..4u32 {
                match self.read_slot_snapshot(slot) {
                    CacheSlotSnapshot::Busy => {
                        if retry == 3 {
                            break;
                        }
                        std::thread::yield_now();
                    }
                    CacheSlotSnapshot::Occupied {
                        seq,
                        expiry_ns,
                        val_len,
                        arena_ticket: Some(ticket),
                        ..
                    } => {
                        if !self.is_arena_entry_live(ticket, val_len) {
                            break;
                        }
                        if expiry_ns > 0 && now >= expiry_ns {
                            if let Some(true) = self.tombstone_arena_slot_matching_ticket(
                                idx,
                                seq,
                                ticket,
                                TombstonePolicy::Unconditional,
                            ) {
                                hdr.expirations.fetch_add(1, Ordering::Relaxed);
                            }
                            break;
                        }
                        if !allow_evict {
                            return None;
                        }
                        live_slots.push((idx, seq, ticket));
                        break;
                    }
                    _ => break,
                }
            }
        }
        let mut evicted = 0u64;
        for (idx, seq, ticket) in live_slots {
            if let Some(true) = self.tombstone_arena_slot_matching_ticket(
                idx,
                seq,
                ticket,
                TombstonePolicy::Unconditional,
            ) {
                evicted += 1;
            }
        }
        hdr.arena_cursor_off.store(0, Ordering::Relaxed);
        hdr.arena_write_cursor.store(0, Ordering::Relaxed);
        hdr.arena_alloc_seq.store(0, Ordering::Release);
        Some(evicted)
    }

    fn reserve_and_write_arena_inner(
        &self,
        guard: &ArenaLockGuard<'_>,
        value: &[u8],
        exclude_key_hash: Option<(u64, &[u8])>,
        allow_evict: bool,
    ) -> Option<(ArenaEntry, u64)> {
        debug_assert!(value.len() > SHM_CACHE_MAX_VALUE_BYTES);
        debug_assert!(value.len() <= self.max_value_bytes);
        if self.arena_size == 0 || self.arena.is_null() {
            return None;
        }
        let aligned_len = value.len().checked_add(7)? & !7;
        if aligned_len >= self.arena_size {
            return None;
        }

        let hdr = self.header();
        let mut evicted_live_count = 0u64;
        let cur_seq = hdr.arena_alloc_seq.load(Ordering::Relaxed);
        if cur_seq >= u64::from(u32::MAX) {
            evicted_live_count = self.reset_arena_epoch_locked(guard, allow_evict)?;
        }

        let cursor_off = hdr.arena_cursor_off.load(Ordering::Relaxed) as usize;
        let has_wrapped = hdr.arena_write_cursor.load(Ordering::Relaxed) != 0;
        if !has_wrapped && cursor_off.saturating_add(aligned_len) <= self.arena_size {
            let byte_off = cursor_off;
            hdr.arena_cursor_off
                .store((byte_off + aligned_len) as u32, Ordering::Relaxed);
            let alloc_seq = hdr.arena_alloc_seq.fetch_add(1, Ordering::AcqRel) + 1;
            let ticket = Self::pack_arena_ticket(alloc_seq as u32, byte_off as u32);
            self.write_arena_payload(ticket, value);
            return Some((
                ArenaEntry {
                    ticket,
                    digest: Self::arena_payload_digest(ticket, value),
                },
                evicted_live_count,
            ));
        }

        hdr.arena_write_cursor.store(1, Ordering::Relaxed);
        let now = monotonic_now_ns();
        let mut live_entries: Vec<LiveArenaEntry> = Vec::new();
        let mut excluded_slot: Option<(usize, u64, u64, usize, usize)> = None;

        for idx in 0..self.capacity {
            let slot = self.slot(idx);
            let mut slot_retries = 0u32;
            loop {
                match self.read_slot_snapshot(slot) {
                    CacheSlotSnapshot::Busy => {
                        if slot_retries >= 4 {
                            break;
                        }
                        slot_retries += 1;
                        if slot_retries > 2 {
                            std::thread::yield_now();
                        } else {
                            std::hint::spin_loop();
                        }
                    }
                    CacheSlotSnapshot::Occupied {
                        seq,
                        key_hash,
                        expiry_ns,
                        key_len,
                        key_words,
                        val_len,
                        arena_ticket: Some(ticket),
                        clock_and_flags,
                    } => {
                        if !self.is_arena_entry_live(ticket, val_len) {
                            break;
                        }
                        if expiry_ns > 0 && now >= expiry_ns {
                            let odd_seq = seq.wrapping_add(1);
                            if slot
                                .seq
                                .compare_exchange(seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                                .is_ok()
                            {
                                Self::write_tombstone_locked(slot, odd_seq);
                                hdr.expirations.fetch_add(1, Ordering::Relaxed);
                                break;
                            }
                            if slot_retries >= 8 {
                                break;
                            }
                            slot_retries += 1;
                            std::hint::spin_loop();
                            continue;
                        }
                        let (alloc_seq, byte_off_u64) = Self::unpack_arena_ticket(ticket);
                        let byte_off = byte_off_u64 as usize;
                        let entry_aligned_len = (val_len + 7) & !7;
                        if let Some((excl_hash, excl_key)) = exclude_key_hash
                            && key_hash == excl_hash
                            && Self::key_words_eq(&key_words, key_len, excl_key)
                        {
                            excluded_slot =
                                Some((idx, seq, ticket, byte_off, byte_off + entry_aligned_len));
                            break;
                        }
                        live_entries.push(LiveArenaEntry {
                            slot_idx: idx,
                            seq,
                            ticket,
                            byte_off,
                            aligned_len: entry_aligned_len,
                            alloc_seq,
                            expiry_ns,
                            has_clock_ref: (clock_and_flags & CLOCK_REF_BIT) != 0,
                            skipped: false,
                        });
                        break;
                    }
                    _ => break,
                }
            }
        }

        live_entries.sort_unstable_by_key(|entry| entry.byte_off);
        let alloc_off = if let Some(off) =
            Self::find_next_fit_gap(&live_entries, aligned_len, cursor_off, self.arena_size)
        {
            off
        } else {
            if !allow_evict {
                return None;
            }
            let mask = self.capacity - 1;
            let mut hand = (hdr.clock_hand.load(Ordering::Relaxed) as usize) & mask;
            let mut found_off: Option<usize> = None;

            loop {
                let mut any_unreferenced = false;
                let mut any_candidate = false;
                for entry in &live_entries {
                    if entry.skipped {
                        continue;
                    }
                    any_candidate = true;
                    if !entry.has_clock_ref {
                        any_unreferenced = true;
                        break;
                    }
                }
                if !any_candidate {
                    break;
                }
                if !any_unreferenced {
                    for entry in &mut live_entries {
                        if !entry.skipped && entry.has_clock_ref {
                            self.slot(entry.slot_idx)
                                .clock_and_flags
                                .fetch_and(!CLOCK_REF_BIT, Ordering::Relaxed);
                            entry.has_clock_ref = false;
                        }
                    }
                }

                let best_pos = live_entries
                    .iter()
                    .enumerate()
                    .filter(|(_, entry)| !entry.skipped && !entry.has_clock_ref)
                    .min_by_key(|(_, entry)| {
                        let expiry_sort_key = if entry.expiry_ns == 0 {
                            u64::MAX
                        } else {
                            entry.expiry_ns
                        };
                        (expiry_sort_key, entry.alloc_seq)
                    })
                    .map(|(i, _)| i);
                let Some(best_i) = best_pos else {
                    break;
                };

                let victim_slot_idx = live_entries[best_i].slot_idx;
                for entry in &mut live_entries {
                    if !entry.skipped
                        && entry.has_clock_ref
                        && slot_in_clock_arc(hand, victim_slot_idx, entry.slot_idx, mask)
                    {
                        self.slot(entry.slot_idx)
                            .clock_and_flags
                            .fetch_and(!CLOCK_REF_BIT, Ordering::Relaxed);
                        entry.has_clock_ref = false;
                    }
                }
                hand = (victim_slot_idx + 1) & mask;

                let Some(counted_eviction) = self.evict_arena_victim_slot(&live_entries[best_i])
                else {
                    live_entries[best_i].skipped = true;
                    continue;
                };
                if counted_eviction {
                    evicted_live_count += 1;
                }
                live_entries.remove(best_i);
                if let Some(off) =
                    Self::find_next_fit_gap(&live_entries, aligned_len, cursor_off, self.arena_size)
                {
                    found_off = Some(off);
                    break;
                }
            }
            hdr.clock_hand.store(hand as u32, Ordering::Relaxed);
            found_off?
        };

        if let Some((excl_idx, excl_seq, excl_ticket, old_start, old_end)) = excluded_slot {
            let alloc_end = alloc_off + aligned_len;
            if alloc_off < old_end && old_start < alloc_end {
                self.tombstone_arena_slot_matching_ticket(
                    excl_idx,
                    excl_seq,
                    excl_ticket,
                    TombstonePolicy::Unconditional,
                )?;
            }
        }

        hdr.arena_cursor_off
            .store((alloc_off + aligned_len) as u32, Ordering::Relaxed);
        let alloc_seq = hdr.arena_alloc_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let ticket = Self::pack_arena_ticket(alloc_seq as u32, alloc_off as u32);
        self.write_arena_payload(ticket, value);
        Some((
            ArenaEntry {
                ticket,
                digest: Self::arena_payload_digest(ticket, value),
            },
            evicted_live_count,
        ))
    }

    #[cfg(test)]
    fn reserve_arena(&self, val_len: usize) -> Option<u64> {
        if self.arena_size == 0 || self.arena.is_null() {
            return None;
        }
        let aligned_len = val_len.checked_add(7)? & !7;
        if aligned_len >= self.arena_size {
            return None;
        }
        let guard = ArenaLockGuard::try_acquire(&self.header().arena_lock)?;
        let hdr = self.header();
        let cur_seq = hdr.arena_alloc_seq.load(Ordering::Relaxed);
        if cur_seq >= u64::from(u32::MAX) {
            self.reset_arena_epoch_locked(&guard, true)?;
        }
        let cursor_off = hdr.arena_cursor_off.load(Ordering::Relaxed) as usize;
        let byte_off = if cursor_off.saturating_add(aligned_len) <= self.arena_size {
            cursor_off
        } else {
            hdr.arena_write_cursor.store(1, Ordering::Relaxed);
            0
        };
        hdr.arena_cursor_off
            .store((byte_off + aligned_len) as u32, Ordering::Relaxed);
        let alloc_seq = hdr.arena_alloc_seq.fetch_add(1, Ordering::AcqRel) + 1;
        Some(Self::pack_arena_ticket(alloc_seq as u32, byte_off as u32))
    }

    /// Copy `value` into the arena bytes reserved under `ticket`.
    ///
    /// Nothing ties these stores to the reservation still being current: a writer that stalls
    /// here can be lapped and then overwrite a newer published payload. Readers therefore
    /// validate every arena copy against the digest recorded in the slot at publish time.
    fn write_arena_payload(&self, ticket: u64, value: &[u8]) {
        // Order the cursor reservation and any prior tombstones ahead of payload writes so
        // concurrent readers observe the updated state before overwritten words become visible.
        std::sync::atomic::fence(Ordering::Release);

        let byte_off = (ticket & 0xFFFF_FFFF) as usize;
        let word_off = byte_off / 8;
        let (full_chunks, remainder) = value.as_chunks::<8>();
        debug_assert!(byte_off + value.len().div_ceil(8) * 8 <= self.arena_size);
        for (i, chunk) in full_chunks.iter().enumerate() {
            let word = u64::from_ne_bytes(*chunk);
            // SAFETY: reservation returned `ticket` for at least `value.len()` aligned bytes
            // ending inside the arena, and `self.arena` points to `self.arena_size / 8` 64-bit
            // atomic words inside the validated region.
            unsafe {
                (*self.arena.add(word_off + i)).store(word, Ordering::Relaxed);
            }
        }
        if !remainder.is_empty() {
            let mut tail = [0u8; 8];
            tail[..remainder.len()].copy_from_slice(remainder);
            let word = u64::from_ne_bytes(tail);
            // SAFETY: `word_off + full_chunks.len() < self.arena_size / 8`.
            unsafe {
                (*self.arena.add(word_off + full_chunks.len())).store(word, Ordering::Relaxed);
            }
        }
        std::sync::atomic::fence(Ordering::Release);
    }

    #[cfg(test)]
    fn set_slot_expiry_for_test(&self, index: usize, expiry_ns: u64) {
        let slot = self.slot(index);
        let seq = slot.seq.load(Ordering::Acquire);
        let odd_seq = if (seq & 1) == 0 {
            seq.wrapping_add(1)
        } else {
            seq
        };
        slot.seq.store(odd_seq, Ordering::Release);
        std::sync::atomic::fence(Ordering::Release);
        slot.expiry_ns.store(expiry_ns, Ordering::Relaxed);
        Self::unlock_slot(slot, odd_seq);
    }

    #[inline]
    pub(super) fn backoff_odd_seq(seq: u64, last_odd_seq: &mut u64, stuck_spins: &mut u32) -> bool {
        if seq == *last_odd_seq {
            *stuck_spins += 1;
            if *stuck_spins > 2048 {
                return false;
            }
            if *stuck_spins > 64 {
                std::thread::yield_now();
            } else {
                std::hint::spin_loop();
            }
        } else {
            *last_odd_seq = seq;
            *stuck_spins = 1;
            std::hint::spin_loop();
        }
        true
    }

    #[inline]
    pub(super) fn seqlock_unchanged(slot: &ShmCacheSlot, seq1: u64) -> bool {
        std::sync::atomic::fence(Ordering::Acquire);
        slot.seq.load(Ordering::Relaxed) == seq1
    }

    /// # Safety
    /// When `klen <= SHM_CACHE_MAX_KEY_BYTES`, the caller must have initialized the first
    /// `klen.div_ceil(8)` words of `key_words`.
    #[inline]
    pub(super) unsafe fn uninit_key_words_eq(
        key_words: &[std::mem::MaybeUninit<u64>; 16],
        klen: usize,
        expected: &[u8],
    ) -> bool {
        if klen != expected.len() || klen > SHM_CACHE_MAX_KEY_BYTES {
            return false;
        }
        // SAFETY: Caller initialized the first `klen.div_ceil(8)` words (`>= klen` bytes)
        // of `key_words` and `klen <= SHM_CACHE_MAX_KEY_BYTES` (128) == `size_of_val(key_words)`.
        let key_bytes =
            unsafe { std::slice::from_raw_parts(key_words.as_ptr().cast::<u8>(), klen) };
        key_bytes == expected
    }

    #[inline]
    fn read_slot_snapshot(&self, slot: &ShmCacheSlot) -> CacheSlotSnapshot {
        self.read_slot_snapshot_inner(slot, true)
    }

    fn read_slot_snapshot_inner(
        &self,
        slot: &ShmCacheSlot,
        spin_on_odd: bool,
    ) -> CacheSlotSnapshot {
        const MAX_NONBLOCKING_RETRIES: u32 = 4;
        let mut last_odd_seq = 0u64;
        let mut stuck_spins = 0u32;
        let mut retries = 0u32;
        loop {
            let seq1 = slot.seq.load(Ordering::Acquire);
            if seq1 == 0 {
                return CacheSlotSnapshot::Empty;
            }
            if (seq1 & 1) != 0 {
                if !spin_on_odd || !Self::backoff_odd_seq(seq1, &mut last_odd_seq, &mut stuck_spins)
                {
                    return CacheSlotSnapshot::Busy;
                }
                continue;
            }
            let klen = slot.key_len.load(Ordering::Relaxed) as usize;
            if klen == 0 {
                if Self::seqlock_unchanged(slot, seq1) {
                    return CacheSlotSnapshot::Tombstone { seq: seq1 };
                }
                retries = retries.saturating_add(1);
                if !spin_on_odd && retries >= MAX_NONBLOCKING_RETRIES {
                    return CacheSlotSnapshot::Busy;
                }
                std::hint::spin_loop();
                continue;
            }
            if klen > SHM_CACHE_MAX_KEY_BYTES {
                if Self::seqlock_unchanged(slot, seq1) {
                    return CacheSlotSnapshot::Unreadable;
                }
                retries = retries.saturating_add(1);
                if !spin_on_odd && retries >= MAX_NONBLOCKING_RETRIES {
                    return CacheSlotSnapshot::Busy;
                }
                std::hint::spin_loop();
                continue;
            }
            let key_hash = slot.key_hash.load(Ordering::Relaxed);
            let expiry_ns = slot.expiry_ns.load(Ordering::Relaxed);
            let vlen = slot.val_len.load(Ordering::Relaxed) as usize;
            let flags = slot.clock_and_flags.load(Ordering::Relaxed);
            let is_arena = (flags & VAL_FLAG_ARENA) != 0;
            let max_allowed_vlen = if is_arena {
                self.max_value_bytes
            } else {
                SHM_CACHE_MAX_VALUE_BYTES.min(self.max_value_bytes)
            };
            if vlen > max_allowed_vlen || (is_arena && vlen <= SHM_CACHE_MAX_VALUE_BYTES) {
                if Self::seqlock_unchanged(slot, seq1) {
                    return CacheSlotSnapshot::Unreadable;
                }
                retries = retries.saturating_add(1);
                if !spin_on_odd && retries >= MAX_NONBLOCKING_RETRIES {
                    return CacheSlotSnapshot::Busy;
                }
                std::hint::spin_loop();
                continue;
            }
            let arena_ticket = if is_arena {
                Some(slot.value[0].load(Ordering::Relaxed))
            } else {
                None
            };
            let mut key_words = [0u64; 16];
            let num_kwords = klen.div_ceil(8);
            for (i, w) in key_words.iter_mut().enumerate().take(num_kwords) {
                *w = slot.key[i].load(Ordering::Relaxed);
            }
            if Self::seqlock_unchanged(slot, seq1) {
                return CacheSlotSnapshot::Occupied {
                    seq: seq1,
                    key_hash,
                    expiry_ns,
                    key_len: klen,
                    key_words,
                    val_len: vlen,
                    arena_ticket,
                    clock_and_flags: flags,
                };
            }
            retries = retries.saturating_add(1);
            if !spin_on_odd && retries >= MAX_NONBLOCKING_RETRIES {
                return CacheSlotSnapshot::Busy;
            }
            std::hint::spin_loop();
        }
    }

    #[cfg(any(unix, windows))]
    pub fn unlink(&self) -> bool {
        self._region.as_ref().is_some_and(|r| r.unlink_now())
    }

    #[cfg(not(any(unix, windows)))]
    pub fn unlink(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests;
