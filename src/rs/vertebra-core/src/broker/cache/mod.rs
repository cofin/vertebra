mod layout;
mod ops;

#[cfg(unix)]
use super::map_shm_error;
use crate::broker::{BrokerError, ShmLeaseTable};
use crate::shm::ShmRegion;
#[cfg(unix)]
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
use std::sync::atomic::{AtomicU64, Ordering};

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
                hdr._pad2 = [0u8; 32];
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

    #[cfg(unix)]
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
                return Err(std::io::Error::from_raw_os_error(libc::ENOSPC).into());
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
                chdr._pad2 = [0u8; 32];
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
        let arena_size = self.arena_size as u64;
        let mask = arena_size - 1;
        let off = ticket & mask;
        if off.saturating_add(aligned_len) > arena_size {
            return false;
        }
        let Some(entry_end) = ticket.checked_add(aligned_len) else {
            return false;
        };
        let cursor = self.header().arena_write_cursor.load(Ordering::Acquire);
        cursor >= entry_end && cursor.saturating_sub(ticket) < arena_size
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

    fn reserve_and_write_arena(&self, value: &[u8]) -> Option<ArenaEntry> {
        debug_assert!(value.len() > SHM_CACHE_MAX_VALUE_BYTES);
        debug_assert!(value.len() <= self.max_value_bytes);
        let ticket = self.reserve_arena(value.len())?;
        self.write_arena_payload(ticket, value);
        Some(ArenaEntry {
            ticket,
            digest: Self::arena_payload_digest(ticket, value),
        })
    }

    /// Advance the arena cursor past `val_len` bytes and return the reservation ticket.
    fn reserve_arena(&self, val_len: usize) -> Option<u64> {
        if self.arena_size == 0 || self.arena.is_null() {
            return None;
        }
        let aligned_len = val_len.checked_add(7)? & !7;
        let aligned_len_u64 = aligned_len as u64;
        let arena_size = self.arena_size as u64;
        if aligned_len_u64 >= arena_size {
            return None;
        }
        let mask = arena_size - 1;
        let hdr = self.header();
        let mut cur = hdr.arena_write_cursor.load(Ordering::Acquire);
        loop {
            let off = cur & mask;
            let candidate = if off.saturating_add(aligned_len_u64) > arena_size {
                cur.checked_add(arena_size - off)?
            } else {
                cur
            };
            let next_cursor = candidate.checked_add(aligned_len_u64)?;
            match hdr.arena_write_cursor.compare_exchange_weak(
                cur,
                next_cursor,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(candidate),
                Err(observed) => {
                    cur = observed;
                    std::hint::spin_loop();
                }
            }
        }
    }

    /// Copy `value` into the arena bytes reserved under `ticket`.
    ///
    /// Nothing ties these stores to the reservation still being current: a writer that stalls
    /// here can be lapped and then overwrite a newer published payload. Readers therefore
    /// validate every arena copy against the digest recorded in the slot at publish time.
    fn write_arena_payload(&self, ticket: u64, value: &[u8]) {
        // Order the cursor reservation ahead of payload writes so concurrent readers on a
        // wrapped ticket observe the updated cursor before any overwritten word becomes visible.
        std::sync::atomic::fence(Ordering::Release);

        let mask = (self.arena_size as u64) - 1;
        let byte_off = (ticket & mask) as usize;
        let word_off = byte_off / 8;
        let (full_chunks, remainder) = value.as_chunks::<8>();
        debug_assert!(byte_off + value.len().div_ceil(8) * 8 <= self.arena_size);
        for (i, chunk) in full_chunks.iter().enumerate() {
            let word = u64::from_ne_bytes(*chunk);
            // SAFETY: `reserve_arena` returned `ticket` for at least `value.len()` aligned bytes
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
        slot.expiry_ns.store(expiry_ns, Ordering::Relaxed);
        Self::unlock_slot(slot, odd_seq);
    }

    fn read_slot_snapshot(&self, slot: &ShmCacheSlot) -> CacheSlotSnapshot {
        let mut last_odd_seq = 0u64;
        let mut stuck_spins = 0u32;
        loop {
            let seq1 = slot.seq.load(Ordering::Acquire);
            if seq1 == 0 {
                return CacheSlotSnapshot::Empty;
            }
            if (seq1 & 1) != 0 {
                if seq1 == last_odd_seq {
                    stuck_spins += 1;
                    if stuck_spins > 2048 {
                        return CacheSlotSnapshot::Busy;
                    }
                    if stuck_spins > 64 {
                        std::thread::yield_now();
                    } else {
                        std::hint::spin_loop();
                    }
                } else {
                    last_odd_seq = seq1;
                    stuck_spins = 1;
                    std::hint::spin_loop();
                }
                continue;
            }
            let klen = slot.key_len.load(Ordering::Relaxed) as usize;
            if klen == 0 {
                std::sync::atomic::fence(Ordering::Acquire);
                if slot.seq.load(Ordering::Relaxed) == seq1 {
                    return CacheSlotSnapshot::Tombstone { seq: seq1 };
                }
                std::hint::spin_loop();
                continue;
            }
            if klen > SHM_CACHE_MAX_KEY_BYTES {
                std::sync::atomic::fence(Ordering::Acquire);
                if slot.seq.load(Ordering::Relaxed) == seq1 {
                    return CacheSlotSnapshot::Unreadable;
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
                std::sync::atomic::fence(Ordering::Acquire);
                if slot.seq.load(Ordering::Relaxed) == seq1 {
                    return CacheSlotSnapshot::Unreadable;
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
            std::sync::atomic::fence(Ordering::Acquire);
            if slot.seq.load(Ordering::Relaxed) == seq1 {
                return CacheSlotSnapshot::Occupied {
                    seq: seq1,
                    key_hash,
                    expiry_ns,
                    key_len: klen,
                    key_words,
                    val_len: vlen,
                    arena_ticket,
                };
            }
            std::hint::spin_loop();
        }
    }

    #[cfg(unix)]
    pub fn unlink(&self) -> bool {
        self._region.as_ref().is_some_and(|r| r.unlink_now())
    }

    #[cfg(not(unix))]
    pub fn unlink(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests;
