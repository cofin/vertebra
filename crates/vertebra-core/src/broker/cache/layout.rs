use super::SharedCache;
use crate::broker::{BrokerError, CLOCK_REF_BIT};
use crate::shm::ShmRegion;
use std::sync::atomic::{AtomicU16, AtomicU32, AtomicU64, Ordering};

pub const SHM_CACHE_MAX_KEY_BYTES: usize = 128;
pub const SHM_CACHE_MAX_VALUE_BYTES: usize = 856;
pub(super) const SHM_CACHE_MAX_CONFIGURABLE_VALUE_BYTES: usize = 4 * 1024 * 1024;
pub(super) const SHM_CACHE_DEFAULT_ARENA_MIN_BYTES: usize = 4 * 1024 * 1024;
pub(super) const SHM_CACHE_MAX_ARENA_BYTES: usize = 256 * 1024 * 1024;
pub(super) const SHM_CACHE_HEADER_VERSION: u32 = 2;
/// Value of `ShmCacheHeader::magic`.
///
/// Header version 1 stored the slot capacity at this offset, so the value sits outside the
/// valid capacity range and attachers built against that layout reject the segment.
pub(super) const SHM_CACHE_MAGIC: u32 = 0x4342_5456;
pub(super) const MAX_SHM_CACHE_CAPACITY: u32 = 1 << 20;
pub(super) const SHM_CACHE_PROBE_STEPS: usize = 16;
pub(super) const SHM_CACHE_MAX_BUSY_RETRIES: u32 = 64;
pub(super) const VAL_FLAG_ARENA: u32 = 1 << 9;

#[cfg(test)]
pub(super) type BusyBackoffCallback = Box<dyn FnMut(u32)>;

#[cfg(test)]
thread_local! {
    pub(super) static BUSY_BACKOFF_HOOK: std::cell::RefCell<Option<BusyBackoffCallback>> =
        const { std::cell::RefCell::new(None) };
}

const _: () = assert!(SHM_CACHE_MAGIC > MAX_SHM_CACHE_CAPACITY);

#[repr(C, align(64))]
pub struct ShmCacheSlot {
    pub seq: AtomicU64,
    pub key_hash: AtomicU64,
    pub expiry_ns: AtomicU64,
    pub val_len: AtomicU32,
    pub clock_and_flags: AtomicU32,
    pub key_len: AtomicU16,
    pub _reserved: [u8; 6],
    pub key: [AtomicU64; 16],
    pub value: [AtomicU64; 107],
}

const _: () = assert!(std::mem::size_of::<ShmCacheSlot>() == 1024);
const _: () = assert!(std::mem::align_of::<ShmCacheSlot>() == 64);

#[repr(C, align(64))]
pub struct ShmCacheHeader {
    pub magic: u32,
    pub header_version: u32,
    pub capacity_bytes: u64,
    pub clock_hand: AtomicU32,
    pub capacity: u32,
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub sets: AtomicU64,
    pub evictions: AtomicU64,
    pub expirations: AtomicU64,
    pub max_value_bytes: u32,
    pub max_entries: u32,
    pub arena_offset: u64,
    pub arena_size: u64,
    pub arena_write_cursor: AtomicU64,
    pub arena_lock: AtomicU32,
    pub arena_cursor_off: AtomicU32,
    pub arena_alloc_seq: AtomicU64,
    pub _pad2: [u8; 16],
}

const _: () = assert!(std::mem::size_of::<ShmCacheHeader>() == 128);
const _: () = assert!(std::mem::align_of::<ShmCacheHeader>() == 64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SharedCacheStats {
    pub capacity: u32,
    pub max_entries: u32,
    pub capacity_bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub sets: u64,
    pub evictions: u64,
    pub expirations: u64,
    pub max_value_bytes: u32,
    pub arena_bytes: u64,
}

/// Location and content digest of one published overflow arena payload.
#[derive(Clone, Copy)]
pub(super) struct ArenaEntry {
    pub(super) ticket: u64,
    pub(super) digest: u64,
}

#[derive(Clone, Copy)]
pub(super) enum CacheSlotSnapshot {
    Empty,
    Tombstone {
        seq: u64,
    },
    Busy,
    Unreadable,
    Occupied {
        seq: u64,
        key_hash: u64,
        expiry_ns: u64,
        key_len: usize,
        key_words: [u64; 16],
        val_len: usize,
        arena_ticket: Option<u64>,
        clock_and_flags: u32,
    },
}

impl SharedCache {
    #[inline]
    pub(super) fn compute_key_hash(key: &[u8]) -> u64 {
        let mut hash = 0xcbf29ce484222325u64;
        for &b in key {
            hash ^= b as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
        hash
    }

    pub(super) const fn required_size(capacity: u32, arena_bytes: usize) -> usize {
        let base = if capacity < 16 { 16 } else { capacity };
        let cap = if base > MAX_SHM_CACHE_CAPACITY {
            MAX_SHM_CACHE_CAPACITY
        } else {
            base.next_power_of_two()
        };
        let raw = std::mem::size_of::<ShmCacheHeader>()
            .saturating_add((cap as usize).saturating_mul(std::mem::size_of::<ShmCacheSlot>()));
        let slots_end = raw.saturating_add(63) & !63;
        let total = slots_end.saturating_add(arena_bytes);
        total.saturating_add(63) & !63
    }

    pub(super) fn normalize_value_and_arena(
        max_value_bytes: usize,
        arena_bytes: usize,
    ) -> Result<(usize, usize), BrokerError> {
        if max_value_bytes == 0
            || max_value_bytes > SHM_CACHE_MAX_CONFIGURABLE_VALUE_BYTES
            || arena_bytes > SHM_CACHE_MAX_ARENA_BYTES
        {
            return Err(BrokerError::InvalidCapacity);
        }
        if max_value_bytes <= SHM_CACHE_MAX_VALUE_BYTES {
            return Ok((max_value_bytes, 0));
        }
        let aligned_max = max_value_bytes
            .checked_add(7)
            .ok_or(BrokerError::InvalidCapacity)?
            & !7;
        let min_arena = aligned_max
            .checked_add(1)
            .and_then(usize::checked_next_power_of_two)
            .ok_or(BrokerError::InvalidCapacity)?
            .max(64);
        let resolved_arena = if arena_bytes == 0 {
            let scaled = aligned_max
                .checked_mul(8)
                .and_then(usize::checked_next_power_of_two)
                .ok_or(BrokerError::InvalidCapacity)?;
            scaled.max(SHM_CACHE_DEFAULT_ARENA_MIN_BYTES)
        } else {
            let pow2 = arena_bytes
                .max(64)
                .checked_next_power_of_two()
                .ok_or(BrokerError::InvalidCapacity)?;
            if pow2 < min_arena {
                return Err(BrokerError::InvalidCapacity);
            }
            pow2
        };
        if resolved_arena > SHM_CACHE_MAX_ARENA_BYTES {
            return Err(BrokerError::InvalidCapacity);
        }
        Ok((max_value_bytes, resolved_arena))
    }

    pub(super) fn validate_header_layout(
        hdr_magic: u32,
        cap: u32,
        hdr_version: u32,
        hdr_max_value: u32,
        hdr_arena_offset: u64,
        hdr_arena_size: u64,
    ) -> Result<(usize, usize, usize, usize), BrokerError> {
        if hdr_magic != SHM_CACHE_MAGIC {
            return Err(BrokerError::InvalidMagic(u64::from(hdr_magic)));
        }
        if hdr_version != SHM_CACHE_HEADER_VERSION {
            return Err(BrokerError::UnsupportedAbi(hdr_version));
        }
        if !(16..=MAX_SHM_CACHE_CAPACITY).contains(&cap) || !cap.is_power_of_two() {
            return Err(BrokerError::InvalidCapacity);
        }
        let max_val = hdr_max_value as usize;
        if max_val == 0 || max_val > SHM_CACHE_MAX_CONFIGURABLE_VALUE_BYTES {
            return Err(BrokerError::InvalidCapacity);
        }
        let slots_end = Self::required_size(cap, 0);
        let arena_off =
            usize::try_from(hdr_arena_offset).map_err(|_| BrokerError::InvalidCapacity)?;
        let arena_sz = usize::try_from(hdr_arena_size).map_err(|_| BrokerError::InvalidCapacity)?;
        if max_val <= SHM_CACHE_MAX_VALUE_BYTES {
            if arena_sz != 0 || arena_off != 0 {
                return Err(BrokerError::InvalidCapacity);
            }
            return Ok((max_val, 0, 0, slots_end));
        }
        let aligned_max = max_val.checked_add(7).ok_or(BrokerError::InvalidCapacity)? & !7;
        if !(64..=SHM_CACHE_MAX_ARENA_BYTES).contains(&arena_sz)
            || !arena_sz.is_power_of_two()
            || arena_sz <= aligned_max
            || arena_off < slots_end
            || !arena_off.is_multiple_of(64)
        {
            return Err(BrokerError::InvalidCapacity);
        }
        let total_needed = arena_off
            .checked_add(arena_sz)
            .ok_or(BrokerError::InvalidCapacity)?;
        Ok((max_val, arena_off, arena_sz, total_needed))
    }

    #[inline]
    pub(super) const fn pack_arena_ticket(alloc_seq: u32, byte_off: u32) -> u64 {
        ((alloc_seq as u64) << 32) | (byte_off as u64)
    }

    #[inline]
    pub(super) const fn unpack_arena_ticket(ticket: u64) -> (u64, u64) {
        (ticket >> 32, ticket & 0xFFFF_FFFF)
    }

    #[cfg(any(unix, windows))]
    pub(super) fn inspect_existing_region_size(region: &ShmRegion) -> Result<usize, BrokerError> {
        if region.len() < std::mem::size_of::<ShmCacheHeader>() {
            return Err(BrokerError::RegionTooSmall {
                expected: std::mem::size_of::<ShmCacheHeader>(),
                actual: region.len(),
            });
        }
        // SAFETY: `region.len() >= size_of::<ShmCacheHeader>()` and `region.as_ptr()` is page-aligned.
        let (hdr_magic, cap, hdr_version, hdr_max_value, hdr_arena_offset, hdr_arena_size) = unsafe {
            let hdr = region.as_ptr() as *const ShmCacheHeader;
            (
                std::ptr::addr_of!((*hdr).magic).read_volatile(),
                std::ptr::addr_of!((*hdr).capacity).read_volatile(),
                std::ptr::addr_of!((*hdr).header_version).read_volatile(),
                std::ptr::addr_of!((*hdr).max_value_bytes).read_volatile(),
                std::ptr::addr_of!((*hdr).arena_offset).read_volatile(),
                std::ptr::addr_of!((*hdr).arena_size).read_volatile(),
            )
        };
        let (_, _, _, total_needed) = Self::validate_header_layout(
            hdr_magic,
            cap,
            hdr_version,
            hdr_max_value,
            hdr_arena_offset,
            hdr_arena_size,
        )?;
        Ok(total_needed)
    }

    #[inline]
    pub(super) fn unlock_slot(slot: &ShmCacheSlot, odd_seq: u64) {
        debug_assert_eq!(odd_seq & 1, 1);
        let next_even = odd_seq.wrapping_add(1);
        let pub_seq = if next_even == 0 { 2 } else { next_even };
        slot.seq.store(pub_seq, Ordering::Release);
    }

    #[inline]
    pub(super) fn write_tombstone_locked(slot: &ShmCacheSlot, odd_seq: u64) {
        // Pair with readers' `fence(Acquire)` before `seq2` so relaxed slot stores
        // stay ordered after the caller's odd-sequence CAS on ARM64.
        std::sync::atomic::fence(Ordering::Release);
        slot.key_hash.store(0, Ordering::Relaxed);
        slot.expiry_ns.store(0, Ordering::Relaxed);
        slot.key_len.store(0, Ordering::Relaxed);
        slot.val_len.store(0, Ordering::Relaxed);
        slot.clock_and_flags.store(0, Ordering::Relaxed);
        Self::unlock_slot(slot, odd_seq);
    }

    #[inline]
    fn write_key_locked(slot: &ShmCacheSlot, key: &[u8]) {
        debug_assert!(key.len() <= SHM_CACHE_MAX_KEY_BYTES);
        let mut key_buf = [0u8; SHM_CACHE_MAX_KEY_BYTES];
        key_buf[..key.len()].copy_from_slice(key);
        let num_key_words = key.len().div_ceil(8);
        let (key_chunks, _) = key_buf.as_chunks::<8>();
        for (dst, chunk) in slot.key.iter().zip(key_chunks.iter()).take(num_key_words) {
            let w = u64::from_ne_bytes(*chunk);
            dst.store(w, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(super) fn write_entry_locked(
        slot: &ShmCacheSlot,
        odd_seq: u64,
        hash: u64,
        key: &[u8],
        value: &[u8],
        expiry_ns: u64,
    ) {
        debug_assert!(key.len() <= SHM_CACHE_MAX_KEY_BYTES);
        debug_assert!(value.len() <= SHM_CACHE_MAX_VALUE_BYTES);

        std::sync::atomic::fence(Ordering::Release);
        Self::write_key_locked(slot, key);

        let mut val_buf = [0u8; SHM_CACHE_MAX_VALUE_BYTES];
        val_buf[..value.len()].copy_from_slice(value);
        let num_val_words = value.len().div_ceil(8);
        let (val_chunks, _) = val_buf.as_chunks::<8>();
        for (dst, chunk) in slot.value.iter().zip(val_chunks.iter()).take(num_val_words) {
            let w = u64::from_ne_bytes(*chunk);
            dst.store(w, Ordering::Relaxed);
        }

        slot.key_len.store(key.len() as u16, Ordering::Relaxed);
        slot.val_len.store(value.len() as u32, Ordering::Relaxed);
        slot.expiry_ns.store(expiry_ns, Ordering::Relaxed);
        slot.clock_and_flags.store(CLOCK_REF_BIT, Ordering::Relaxed);
        slot.key_hash.store(hash, Ordering::Relaxed);
        Self::unlock_slot(slot, odd_seq);
    }

    #[inline]
    pub(super) fn write_arena_entry_locked(
        slot: &ShmCacheSlot,
        odd_seq: u64,
        hash: u64,
        key: &[u8],
        val_len: usize,
        entry: ArenaEntry,
        expiry_ns: u64,
    ) {
        debug_assert!(key.len() <= SHM_CACHE_MAX_KEY_BYTES);
        debug_assert!(val_len > SHM_CACHE_MAX_VALUE_BYTES);

        std::sync::atomic::fence(Ordering::Release);
        Self::write_key_locked(slot, key);
        slot.value[0].store(entry.ticket, Ordering::Relaxed);
        slot.value[1].store(entry.digest, Ordering::Relaxed);
        slot.key_len.store(key.len() as u16, Ordering::Relaxed);
        slot.val_len.store(val_len as u32, Ordering::Relaxed);
        slot.expiry_ns.store(expiry_ns, Ordering::Relaxed);
        slot.clock_and_flags
            .store(CLOCK_REF_BIT | VAL_FLAG_ARENA, Ordering::Relaxed);
        slot.key_hash.store(hash, Ordering::Relaxed);
        Self::unlock_slot(slot, odd_seq);
    }

    #[inline]
    pub(super) fn key_words_eq(key_words: &[u64; 16], klen: usize, expected: &[u8]) -> bool {
        if klen != expected.len() || klen > SHM_CACHE_MAX_KEY_BYTES {
            return false;
        }
        // SAFETY: `klen <= SHM_CACHE_MAX_KEY_BYTES` (128) == `size_of_val(key_words)`.
        let key_bytes =
            unsafe { std::slice::from_raw_parts(key_words.as_ptr().cast::<u8>(), klen) };
        key_bytes == expected
    }

    pub(super) fn select_clock_victim(
        &self,
        start_idx: usize,
        max_probes: usize,
        mask: usize,
    ) -> Option<usize> {
        let mut fallback: Option<usize> = None;
        for _ in 0..2 {
            for step in 0..max_probes {
                let idx = (start_idx + step) & mask;
                let slot = self.slot(idx);
                if (slot.seq.load(Ordering::Acquire) & 1) != 0 {
                    continue;
                }
                if fallback.is_none() {
                    fallback = Some(idx);
                }
                let cf = slot.clock_and_flags.load(Ordering::Relaxed);
                if (cf & CLOCK_REF_BIT) != 0 {
                    slot.clock_and_flags
                        .fetch_and(!CLOCK_REF_BIT, Ordering::Relaxed);
                } else {
                    return Some(idx);
                }
            }
        }
        fallback
    }

    #[inline]
    pub(super) fn backoff_busy_writer(retry: u32) {
        #[cfg(test)]
        BUSY_BACKOFF_HOOK.with(|hook| {
            if let Some(cb) = hook.borrow_mut().as_mut() {
                cb(retry);
            }
        });
        if retry <= 8 {
            std::thread::yield_now();
        } else {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
}
