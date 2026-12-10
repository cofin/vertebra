use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicU32, AtomicU64, Ordering};

#[cfg(unix)]
use super::map_shm_error;
use super::{BrokerError, CLOCK_REF_BIT, ShmLeaseTable, monotonic_now_ns};
use crate::shm::ShmRegion;
#[cfg(unix)]
use crate::shm::{NamedAttach, ShmError};

pub const SHM_CACHE_MAX_KEY_BYTES: usize = 128;
pub const SHM_CACHE_MAX_VALUE_BYTES: usize = 856;
const SHM_CACHE_MAX_CONFIGURABLE_VALUE_BYTES: usize = 4 * 1024 * 1024;
const SHM_CACHE_DEFAULT_ARENA_MIN_BYTES: usize = 4 * 1024 * 1024;
const SHM_CACHE_MAX_ARENA_BYTES: usize = 256 * 1024 * 1024;
const SHM_CACHE_HEADER_VERSION: u32 = 2;
/// Value of `ShmCacheHeader::magic`.
///
/// Header version 1 stored the slot capacity at this offset, so the value sits outside the
/// valid capacity range and attachers built against that layout reject the segment.
const SHM_CACHE_MAGIC: u32 = 0x4342_5456;
const MAX_SHM_CACHE_CAPACITY: u32 = 1 << 20;
const SHM_CACHE_PROBE_STEPS: usize = 16;
const SHM_CACHE_MAX_BUSY_RETRIES: u32 = 64;
const VAL_FLAG_ARENA: u32 = 1 << 9;

#[cfg(test)]
type BusyBackoffCallback = Box<dyn FnMut(u32)>;

#[cfg(test)]
thread_local! {
    static BUSY_BACKOFF_HOOK: std::cell::RefCell<Option<BusyBackoffCallback>> =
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
    pub _pad2: [u8; 32],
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

pub struct SharedCache {
    header: *mut ShmCacheHeader,
    slots: *mut ShmCacheSlot,
    capacity: usize,
    max_value_bytes: usize,
    arena: *mut AtomicU64,
    arena_size: usize,
    _region: Option<Arc<ShmRegion>>,
    lease_table: std::sync::RwLock<Option<Arc<ShmLeaseTable>>>,
}

/// Location and content digest of one published overflow arena payload.
#[derive(Clone, Copy)]
struct ArenaEntry {
    ticket: u64,
    digest: u64,
}

#[derive(Clone, Copy)]
enum CacheSlotSnapshot {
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
    },
}

// SAFETY: All `ShmCacheHeader`, `ShmCacheSlot`, and overflow arena words accessed after
// initialization use atomics, and `capacity`, `max_value_bytes`, and `arena_size` are validated
// once and stored immutably on `SharedCache`.
unsafe impl Send for SharedCache {}
// SAFETY: Shared references only perform atomic operations or read immutable layout fields.
unsafe impl Sync for SharedCache {}

impl SharedCache {
    #[inline]
    fn compute_key_hash(key: &[u8]) -> u64 {
        let mut hash = 0xcbf29ce484222325u64;
        for &b in key {
            hash ^= b as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
        hash
    }

    const fn required_size(capacity: u32, arena_bytes: usize) -> usize {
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

    fn normalize_value_and_arena(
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

    fn validate_header_layout(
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

    #[cfg(unix)]
    fn inspect_existing_region_size(region: &ShmRegion) -> Result<usize, BrokerError> {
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

    #[inline]
    fn unlock_slot(slot: &ShmCacheSlot, odd_seq: u64) {
        debug_assert_eq!(odd_seq & 1, 1);
        let next_even = odd_seq.wrapping_add(1);
        let pub_seq = if next_even == 0 { 2 } else { next_even };
        slot.seq.store(pub_seq, Ordering::Release);
    }

    #[inline]
    fn write_tombstone_locked(slot: &ShmCacheSlot, odd_seq: u64) {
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
    fn write_entry_locked(
        slot: &ShmCacheSlot,
        odd_seq: u64,
        hash: u64,
        key: &[u8],
        value: &[u8],
        expiry_ns: u64,
    ) {
        debug_assert!(key.len() <= SHM_CACHE_MAX_KEY_BYTES);
        debug_assert!(value.len() <= SHM_CACHE_MAX_VALUE_BYTES);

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
    fn write_arena_entry_locked(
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

    #[inline]
    fn key_words_eq(key_words: &[u64; 16], klen: usize, expected: &[u8]) -> bool {
        if klen != expected.len() || klen > SHM_CACHE_MAX_KEY_BYTES {
            return false;
        }
        // SAFETY: `klen <= SHM_CACHE_MAX_KEY_BYTES` (128) == `size_of_val(key_words)`.
        let key_bytes =
            unsafe { std::slice::from_raw_parts(key_words.as_ptr().cast::<u8>(), klen) };
        key_bytes == expected
    }

    fn select_clock_victim(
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

    pub fn attach_lease_table(&self, table: Arc<ShmLeaseTable>) {
        if let Ok(mut guard) = self.lease_table.write() {
            *guard = Some(table);
        }
    }

    fn publish_invalidation(&self, payload: &[u8]) {
        if let Ok(guard) = self.lease_table.read()
            && let Some(table) = guard.as_ref()
        {
            let _ = table.publish_channel(b"vtb:cache:inv", payload, 0, None);
        }
    }

    pub fn drain_invalidations(&self, max_frames: usize) -> Vec<Vec<u8>> {
        if let Ok(guard) = self.lease_table.read()
            && let Some(table) = guard.as_ref()
        {
            let frames = table.drain_channel(b"vtb:cache:inv");
            return frames
                .into_iter()
                .take(max_frames)
                .map(|f| f.payload)
                .collect();
        }
        Vec::new()
    }

    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        if key.is_empty() || key.len() > SHM_CACHE_MAX_KEY_BYTES {
            self.header().misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let hash = Self::compute_key_hash(key);
        let hdr = self.header();
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let now = monotonic_now_ns();

        for step in 0..SHM_CACHE_PROBE_STEPS.min(cap) {
            let idx = (start_idx + step) & mask;
            let slot = self.slot(idx);
            let mut last_odd_seq = 0u64;
            let mut stuck_spins = 0u32;

            loop {
                let seq1 = slot.seq.load(Ordering::Acquire);
                if seq1 == 0 {
                    hdr.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                if (seq1 & 1) != 0 {
                    if seq1 == last_odd_seq {
                        stuck_spins += 1;
                        if stuck_spins > 2048 {
                            break;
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
                        break;
                    }
                    std::hint::spin_loop();
                    continue;
                }
                if klen > SHM_CACHE_MAX_KEY_BYTES {
                    std::sync::atomic::fence(Ordering::Acquire);
                    if slot.seq.load(Ordering::Relaxed) == seq1 {
                        break;
                    }
                    std::hint::spin_loop();
                    continue;
                }
                let slot_hash = slot.key_hash.load(Ordering::Relaxed);
                if slot_hash != hash || klen != key.len() {
                    std::sync::atomic::fence(Ordering::Acquire);
                    if slot.seq.load(Ordering::Relaxed) == seq1 {
                        break;
                    }
                    std::hint::spin_loop();
                    continue;
                }
                let exp = slot.expiry_ns.load(Ordering::Relaxed);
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
                        break;
                    }
                    std::hint::spin_loop();
                    continue;
                }

                let mut key_words = [0u64; 16];
                let num_kwords = klen.div_ceil(8);
                for (i, w) in key_words.iter_mut().enumerate().take(num_kwords) {
                    *w = slot.key[i].load(Ordering::Relaxed);
                }

                let expired = exp > 0 && now >= exp;

                if !is_arena {
                    let mut val_words = [0u64; 107];
                    if !expired {
                        let num_vwords = vlen.div_ceil(8);
                        for (i, w) in val_words.iter_mut().enumerate().take(num_vwords) {
                            *w = slot.value[i].load(Ordering::Relaxed);
                        }
                    }

                    std::sync::atomic::fence(Ordering::Acquire);
                    let seq2 = slot.seq.load(Ordering::Relaxed);
                    if seq1 != seq2 {
                        std::hint::spin_loop();
                        continue;
                    }

                    if !Self::key_words_eq(&key_words, klen, key) {
                        break;
                    }
                    if expired {
                        hdr.expirations.fetch_add(1, Ordering::Relaxed);
                        hdr.misses.fetch_add(1, Ordering::Relaxed);
                        return None;
                    }
                    slot.clock_and_flags
                        .fetch_or(CLOCK_REF_BIT, Ordering::Relaxed);
                    hdr.hits.fetch_add(1, Ordering::Relaxed);
                    // SAFETY: `vlen <= SHM_CACHE_MAX_VALUE_BYTES` (856) == `size_of_val(&val_words)`.
                    let val_bytes = unsafe {
                        std::slice::from_raw_parts(val_words.as_ptr().cast::<u8>(), vlen)
                    };
                    return Some(val_bytes.to_vec());
                }

                let ticket = slot.value[0].load(Ordering::Relaxed);
                let digest = slot.value[1].load(Ordering::Relaxed);
                std::sync::atomic::fence(Ordering::Acquire);
                if slot.seq.load(Ordering::Relaxed) != seq1 {
                    std::hint::spin_loop();
                    continue;
                }
                if !Self::key_words_eq(&key_words, klen, key) {
                    break;
                }
                if expired {
                    hdr.expirations.fetch_add(1, Ordering::Relaxed);
                    hdr.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                if !self.is_arena_entry_live(ticket, vlen) {
                    hdr.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }

                let num_vwords = vlen.div_ceil(8);
                let mut out = Vec::with_capacity(num_vwords * 8);
                let arena_mask = (self.arena_size as u64) - 1;
                let word_off = ((ticket & arena_mask) as usize) / 8;
                for i in 0..num_vwords {
                    // SAFETY: `is_arena_entry_live` verified `(ticket & arena_mask) + num_vwords * 8 <= self.arena_size`
                    // and `self.arena` points to `self.arena_size / 8` atomic words inside the validated region.
                    let word = unsafe { (*self.arena.add(word_off + i)).load(Ordering::Relaxed) };
                    out.extend_from_slice(&word.to_ne_bytes());
                }
                out.truncate(vlen);

                std::sync::atomic::fence(Ordering::Acquire);
                let seq2 = slot.seq.load(Ordering::Acquire);
                if seq1 != seq2 {
                    std::hint::spin_loop();
                    continue;
                }
                let cursor_after = hdr.arena_write_cursor.load(Ordering::Acquire);
                if cursor_after.saturating_sub(ticket) >= (self.arena_size as u64)
                    || Self::arena_payload_digest(ticket, &out) != digest
                {
                    hdr.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }

                slot.clock_and_flags
                    .fetch_or(CLOCK_REF_BIT, Ordering::Relaxed);
                hdr.hits.fetch_add(1, Ordering::Relaxed);
                return Some(out);
            }
        }

        hdr.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    pub fn set(&self, key: &[u8], value: &[u8], ttl_ns: Option<u64>) -> bool {
        if key.is_empty()
            || key.len() > SHM_CACHE_MAX_KEY_BYTES
            || value.len() > self.max_value_bytes
        {
            return false;
        }
        let use_arena = value.len() > SHM_CACHE_MAX_VALUE_BYTES;
        let mut prepared = if use_arena {
            let Some(entry) = self.reserve_and_write_arena(value) else {
                return false;
            };
            Some(entry)
        } else {
            None
        };
        let hash = Self::compute_key_hash(key);
        let hdr = self.header();
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);

        let mut busy_retries = 0u32;

        for _attempt in 0..65_536 {
            if let Some(entry) = prepared
                && !self.is_arena_entry_live(entry.ticket, value.len())
            {
                let Some(next_entry) = self.reserve_and_write_arena(value) else {
                    return false;
                };
                prepared = Some(next_entry);
            }
            let now = monotonic_now_ns();
            let expiry = ttl_ns.map(|ns| now.saturating_add(ns)).unwrap_or(0);
            let mut existing_match: Option<(usize, u64)> = None;
            let mut first_reusable: Option<(usize, u64)> = None;
            let mut saw_busy = false;

            for step in 0..max_probes {
                let idx = (start_idx + step) & mask;
                let slot = self.slot(idx);
                match self.read_slot_snapshot(slot) {
                    CacheSlotSnapshot::Empty => {
                        if first_reusable.is_none() {
                            first_reusable = Some((idx, 0));
                        }
                        break;
                    }
                    CacheSlotSnapshot::Tombstone { seq } => {
                        if first_reusable.is_none() {
                            first_reusable = Some((idx, seq));
                        }
                    }
                    CacheSlotSnapshot::Busy => {
                        saw_busy = true;
                    }
                    CacheSlotSnapshot::Unreadable => {}
                    CacheSlotSnapshot::Occupied {
                        seq,
                        key_hash,
                        expiry_ns,
                        key_len,
                        key_words,
                        val_len,
                        arena_ticket,
                    } => {
                        if key_hash == hash && Self::key_words_eq(&key_words, key_len, key) {
                            existing_match = Some((idx, seq));
                            break;
                        }
                        if !self.is_snapshot_live(expiry_ns, now, val_len, arena_ticket)
                            && first_reusable.is_none()
                        {
                            first_reusable = Some((idx, seq));
                        }
                    }
                }
            }

            if existing_match.is_none() && saw_busy {
                if busy_retries < SHM_CACHE_MAX_BUSY_RETRIES {
                    busy_retries += 1;
                    Self::backoff_busy_writer(busy_retries);
                    continue;
                }
                // Treat persistently busy slots (for example, from a killed writer) as
                // unreadable so `set` can still land in another slot in the probe window.
            } else {
                busy_retries = 0;
            }

            let (target_idx, expected_seq, is_eviction) = if let Some((idx, seq)) = existing_match {
                (idx, seq, false)
            } else if let Some((idx, seq)) = first_reusable {
                (idx, seq, false)
            } else {
                let Some(chosen) = self.select_clock_victim(start_idx, max_probes, mask) else {
                    if saw_busy && busy_retries >= SHM_CACHE_MAX_BUSY_RETRIES {
                        return false;
                    }
                    std::hint::spin_loop();
                    continue;
                };
                let seq = self.slot(chosen).seq.load(Ordering::Acquire);
                if (seq & 1) != 0 {
                    std::hint::spin_loop();
                    continue;
                }
                (chosen, seq, true)
            };

            let slot = self.slot(target_idx);
            let odd_seq = expected_seq.wrapping_add(1);
            if slot
                .seq
                .compare_exchange(expected_seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                if let Some(entry) = prepared {
                    Self::write_arena_entry_locked(
                        slot,
                        odd_seq,
                        hash,
                        key,
                        value.len(),
                        entry,
                        expiry,
                    );
                } else {
                    Self::write_entry_locked(slot, odd_seq, hash, key, value, expiry);
                }
                if is_eviction {
                    hdr.evictions.fetch_add(1, Ordering::Relaxed);
                }
                hdr.sets.fetch_add(1, Ordering::Relaxed);
                self.publish_invalidation(key);
                return true;
            }
            std::hint::spin_loop();
        }
        false
    }

    #[inline]
    fn backoff_busy_writer(retry: u32) {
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

    pub fn delete(&self, key: &[u8]) -> bool {
        if key.is_empty() || key.len() > SHM_CACHE_MAX_KEY_BYTES {
            return false;
        }
        let hash = Self::compute_key_hash(key);
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);

        for _attempt in 0..65_536 {
            let now = monotonic_now_ns();
            let mut contended = false;

            for step in 0..max_probes {
                let idx = (start_idx + step) & mask;
                let slot = self.slot(idx);
                match self.read_slot_snapshot(slot) {
                    CacheSlotSnapshot::Empty => return false,
                    CacheSlotSnapshot::Tombstone { .. }
                    | CacheSlotSnapshot::Busy
                    | CacheSlotSnapshot::Unreadable => {}
                    CacheSlotSnapshot::Occupied {
                        seq,
                        key_hash,
                        expiry_ns,
                        key_len,
                        key_words,
                        val_len,
                        arena_ticket,
                    } => {
                        if key_hash == hash && Self::key_words_eq(&key_words, key_len, key) {
                            let was_live =
                                self.is_snapshot_live(expiry_ns, now, val_len, arena_ticket);
                            let odd_seq = seq.wrapping_add(1);
                            if slot
                                .seq
                                .compare_exchange(seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                                .is_ok()
                            {
                                Self::write_tombstone_locked(slot, odd_seq);
                                if was_live {
                                    self.publish_invalidation(key);
                                }
                                return was_live;
                            }
                            contended = true;
                            break;
                        }
                    }
                }
            }

            if !contended {
                return false;
            }
            std::hint::spin_loop();
        }
        false
    }

    /// Insert `key` only when it is absent.
    ///
    /// When `evict` is `false`, returns `false` rather than evicting a live entry.
    pub fn add(&self, key: &[u8], value: &[u8], ttl_ns: Option<u64>, evict: bool) -> bool {
        if key.is_empty()
            || key.len() > SHM_CACHE_MAX_KEY_BYTES
            || value.len() > self.max_value_bytes
        {
            return false;
        }
        let use_arena = value.len() > SHM_CACHE_MAX_VALUE_BYTES;
        let mut prepared: Option<ArenaEntry> = None;
        let hash = Self::compute_key_hash(key);
        let hdr = self.header();
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);

        let mut busy_retries = 0u32;

        for _attempt in 0..65_536 {
            let now = monotonic_now_ns();
            let expiry = ttl_ns.map(|ns| now.saturating_add(ns)).unwrap_or(0);
            let mut existing_expired: Option<(usize, u64)> = None;
            let mut first_reusable: Option<(usize, u64)> = None;
            let mut saw_busy = false;

            for step in 0..max_probes {
                let idx = (start_idx + step) & mask;
                let slot = self.slot(idx);
                match self.read_slot_snapshot(slot) {
                    CacheSlotSnapshot::Empty => {
                        if first_reusable.is_none() {
                            first_reusable = Some((idx, 0));
                        }
                        break;
                    }
                    CacheSlotSnapshot::Tombstone { seq } => {
                        if first_reusable.is_none() {
                            first_reusable = Some((idx, seq));
                        }
                    }
                    CacheSlotSnapshot::Busy => {
                        saw_busy = true;
                    }
                    CacheSlotSnapshot::Unreadable => {}
                    CacheSlotSnapshot::Occupied {
                        seq,
                        key_hash,
                        expiry_ns,
                        key_len,
                        key_words,
                        val_len,
                        arena_ticket,
                    } => {
                        let live = self.is_snapshot_live(expiry_ns, now, val_len, arena_ticket);
                        if key_hash == hash && Self::key_words_eq(&key_words, key_len, key) {
                            if live {
                                return false;
                            }
                            existing_expired = Some((idx, seq));
                            break;
                        }
                        if !live && first_reusable.is_none() {
                            first_reusable = Some((idx, seq));
                        }
                    }
                }
            }

            if existing_expired.is_none() && saw_busy {
                busy_retries += 1;
                if busy_retries > SHM_CACHE_MAX_BUSY_RETRIES {
                    return false;
                }
                Self::backoff_busy_writer(busy_retries);
                continue;
            }
            busy_retries = 0;

            let (target_idx, expected_seq, is_eviction) = if let Some((idx, seq)) = existing_expired
            {
                (idx, seq, false)
            } else if let Some((idx, seq)) = first_reusable {
                (idx, seq, false)
            } else if !evict {
                return false;
            } else {
                let Some(chosen) = self.select_clock_victim(start_idx, max_probes, mask) else {
                    std::hint::spin_loop();
                    continue;
                };
                let seq = self.slot(chosen).seq.load(Ordering::Acquire);
                if (seq & 1) != 0 {
                    std::hint::spin_loop();
                    continue;
                }
                (chosen, seq, true)
            };

            if use_arena
                && prepared.is_none_or(|entry| !self.is_arena_entry_live(entry.ticket, value.len()))
            {
                let Some(next_entry) = self.reserve_and_write_arena(value) else {
                    return false;
                };
                prepared = Some(next_entry);
            }

            let slot = self.slot(target_idx);
            let odd_seq = expected_seq.wrapping_add(1);
            if slot
                .seq
                .compare_exchange(expected_seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                if let Some(entry) = prepared {
                    Self::write_arena_entry_locked(
                        slot,
                        odd_seq,
                        hash,
                        key,
                        value.len(),
                        entry,
                        expiry,
                    );
                } else {
                    Self::write_entry_locked(slot, odd_seq, hash, key, value, expiry);
                }
                if is_eviction {
                    hdr.evictions.fetch_add(1, Ordering::Relaxed);
                }
                hdr.sets.fetch_add(1, Ordering::Relaxed);
                self.publish_invalidation(key);
                return true;
            }
            std::hint::spin_loop();
        }
        false
    }

    /// Report whether `key` holds a live entry without copying its value.
    ///
    /// Counts toward `hits` and `misses` like [`SharedCache::get`]. An overflow arena entry is
    /// checked against the arena cursor only; its payload digest is verified on `get`.
    pub fn has_key(&self, key: &[u8]) -> bool {
        let hdr = self.header();
        if key.is_empty() || key.len() > SHM_CACHE_MAX_KEY_BYTES {
            hdr.misses.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        let hash = Self::compute_key_hash(key);
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let now = monotonic_now_ns();

        for step in 0..SHM_CACHE_PROBE_STEPS.min(cap) {
            let slot = self.slot((start_idx + step) & mask);
            match self.read_slot_snapshot(slot) {
                CacheSlotSnapshot::Empty => break,
                CacheSlotSnapshot::Tombstone { .. }
                | CacheSlotSnapshot::Busy
                | CacheSlotSnapshot::Unreadable => {}
                CacheSlotSnapshot::Occupied {
                    key_hash,
                    expiry_ns,
                    key_len,
                    key_words,
                    val_len,
                    arena_ticket,
                    ..
                } => {
                    if key_hash != hash || !Self::key_words_eq(&key_words, key_len, key) {
                        continue;
                    }
                    if expiry_ns > 0 && now >= expiry_ns {
                        hdr.expirations.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                    if let Some(ticket) = arena_ticket
                        && !self.is_arena_entry_live(ticket, val_len)
                    {
                        break;
                    }
                    slot.clock_and_flags
                        .fetch_or(CLOCK_REF_BIT, Ordering::Relaxed);
                    hdr.hits.fetch_add(1, Ordering::Relaxed);
                    return true;
                }
            }
        }

        hdr.misses.fetch_add(1, Ordering::Relaxed);
        false
    }

    pub fn touch(&self, key: &[u8], ttl_ns: Option<u64>) -> bool {
        if key.is_empty() || key.len() > SHM_CACHE_MAX_KEY_BYTES {
            return false;
        }
        let hash = Self::compute_key_hash(key);
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);

        for _attempt in 0..65_536 {
            let now = monotonic_now_ns();
            let new_expiry = ttl_ns.map(|ns| now.saturating_add(ns)).unwrap_or(0);
            let mut contended = false;

            for step in 0..max_probes {
                let idx = (start_idx + step) & mask;
                let slot = self.slot(idx);
                match self.read_slot_snapshot(slot) {
                    CacheSlotSnapshot::Empty => return false,
                    CacheSlotSnapshot::Tombstone { .. }
                    | CacheSlotSnapshot::Busy
                    | CacheSlotSnapshot::Unreadable => {}
                    CacheSlotSnapshot::Occupied {
                        seq,
                        key_hash,
                        expiry_ns,
                        key_len,
                        key_words,
                        val_len,
                        arena_ticket,
                    } => {
                        if key_hash == hash && Self::key_words_eq(&key_words, key_len, key) {
                            if !self.is_snapshot_live(expiry_ns, now, val_len, arena_ticket) {
                                return false;
                            }
                            let odd_seq = seq.wrapping_add(1);
                            if slot
                                .seq
                                .compare_exchange(seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                                .is_ok()
                            {
                                slot.expiry_ns.store(new_expiry, Ordering::Relaxed);
                                slot.clock_and_flags
                                    .fetch_or(CLOCK_REF_BIT, Ordering::Relaxed);
                                Self::unlock_slot(slot, odd_seq);
                                return true;
                            }
                            contended = true;
                            break;
                        }
                    }
                }
            }

            if !contended {
                return false;
            }
            std::hint::spin_loop();
        }
        false
    }

    pub fn incr(&self, key: &[u8], delta: i64) -> Result<i64, BrokerError> {
        if key.is_empty() || key.len() > SHM_CACHE_MAX_KEY_BYTES {
            return Err(BrokerError::InvalidCapacity);
        }
        let hash = Self::compute_key_hash(key);
        let hdr = self.header();
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);

        let mut busy_retries = 0u32;

        for _attempt in 0..65_536 {
            let now = monotonic_now_ns();
            let mut existing_match: Option<(usize, u64)> = None;
            let mut first_reusable: Option<(usize, u64)> = None;
            let mut saw_busy = false;

            for step in 0..max_probes {
                let idx = (start_idx + step) & mask;
                let slot = self.slot(idx);
                match self.read_slot_snapshot(slot) {
                    CacheSlotSnapshot::Empty => {
                        if first_reusable.is_none() {
                            first_reusable = Some((idx, 0));
                        }
                        break;
                    }
                    CacheSlotSnapshot::Tombstone { seq } => {
                        if first_reusable.is_none() {
                            first_reusable = Some((idx, seq));
                        }
                    }
                    CacheSlotSnapshot::Busy => {
                        saw_busy = true;
                    }
                    CacheSlotSnapshot::Unreadable => {}
                    CacheSlotSnapshot::Occupied {
                        seq,
                        key_hash,
                        expiry_ns,
                        key_len,
                        key_words,
                        val_len,
                        arena_ticket,
                    } => {
                        if key_hash == hash && Self::key_words_eq(&key_words, key_len, key) {
                            existing_match = Some((idx, seq));
                            break;
                        }
                        if !self.is_snapshot_live(expiry_ns, now, val_len, arena_ticket)
                            && first_reusable.is_none()
                        {
                            first_reusable = Some((idx, seq));
                        }
                    }
                }
            }

            if existing_match.is_none() && saw_busy {
                busy_retries += 1;
                if busy_retries > SHM_CACHE_MAX_BUSY_RETRIES {
                    return Err(BrokerError::PoolExhausted);
                }
                Self::backoff_busy_writer(busy_retries);
                continue;
            }
            busy_retries = 0;

            if let Some((idx, expected_seq)) = existing_match {
                let slot = self.slot(idx);
                let odd_seq = expected_seq.wrapping_add(1);
                if slot
                    .seq
                    .compare_exchange(expected_seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    let exp = slot.expiry_ns.load(Ordering::Relaxed);
                    let flags = slot.clock_and_flags.load(Ordering::Relaxed);
                    let is_arena = (flags & VAL_FLAG_ARENA) != 0;
                    let vlen = slot.val_len.load(Ordering::Relaxed) as usize;
                    let arena_ticket = if is_arena {
                        Some(slot.value[0].load(Ordering::Relaxed))
                    } else {
                        None
                    };
                    let live = self.is_snapshot_live(exp, now, vlen, arena_ticket);
                    let (new_val, preserved_expiry) = if live {
                        let cur = if !is_arena && vlen <= SHM_CACHE_MAX_VALUE_BYTES {
                            let mut val_words = [0u64; 107];
                            let num_vwords = vlen.div_ceil(8);
                            for (i, w) in val_words.iter_mut().enumerate().take(num_vwords) {
                                *w = slot.value[i].load(Ordering::Relaxed);
                            }
                            // SAFETY: `vlen <= SHM_CACHE_MAX_VALUE_BYTES` (856) == `size_of_val(&val_words)`.
                            let val_bytes = unsafe {
                                std::slice::from_raw_parts(val_words.as_ptr().cast::<u8>(), vlen)
                            };
                            if let Ok(s) = std::str::from_utf8(val_bytes) {
                                s.trim().parse::<i64>().unwrap_or(0)
                            } else if val_bytes.len() == 8 {
                                i64::from_le_bytes(val_bytes.try_into().unwrap_or([0; 8]))
                            } else {
                                0
                            }
                        } else {
                            0
                        };
                        (cur.wrapping_add(delta), exp)
                    } else {
                        (delta, 0)
                    };
                    let encoded = new_val.to_string();
                    Self::write_entry_locked(
                        slot,
                        odd_seq,
                        hash,
                        key,
                        encoded.as_bytes(),
                        preserved_expiry,
                    );
                    hdr.sets.fetch_add(1, Ordering::Relaxed);
                    self.publish_invalidation(key);
                    return Ok(new_val);
                }
                std::hint::spin_loop();
                continue;
            }

            let (target_idx, expected_seq, is_eviction) = if let Some((idx, seq)) = first_reusable {
                (idx, seq, false)
            } else {
                let Some(chosen) = self.select_clock_victim(start_idx, max_probes, mask) else {
                    std::hint::spin_loop();
                    continue;
                };
                let seq = self.slot(chosen).seq.load(Ordering::Acquire);
                if (seq & 1) != 0 {
                    std::hint::spin_loop();
                    continue;
                }
                (chosen, seq, true)
            };

            let slot = self.slot(target_idx);
            let odd_seq = expected_seq.wrapping_add(1);
            if slot
                .seq
                .compare_exchange(expected_seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                let encoded = delta.to_string();
                Self::write_entry_locked(slot, odd_seq, hash, key, encoded.as_bytes(), 0);
                if is_eviction {
                    hdr.evictions.fetch_add(1, Ordering::Relaxed);
                }
                hdr.sets.fetch_add(1, Ordering::Relaxed);
                self.publish_invalidation(key);
                return Ok(delta);
            }
            std::hint::spin_loop();
        }
        Err(BrokerError::PoolExhausted)
    }

    pub fn decr(&self, key: &[u8], delta: i64) -> Result<i64, BrokerError> {
        self.incr(key, delta.wrapping_neg())
    }

    pub fn invalidate_prefix(&self, prefix: &[u8]) -> u32 {
        if prefix.len() > SHM_CACHE_MAX_KEY_BYTES {
            return 0;
        }
        let cap = self.capacity;
        let now = monotonic_now_ns();
        let mut count = 0u32;

        for idx in 0..cap {
            let slot = self.slot(idx);
            for _attempt in 0..64 {
                match self.read_slot_snapshot(slot) {
                    CacheSlotSnapshot::Empty
                    | CacheSlotSnapshot::Tombstone { .. }
                    | CacheSlotSnapshot::Busy
                    | CacheSlotSnapshot::Unreadable => break,
                    CacheSlotSnapshot::Occupied {
                        seq,
                        expiry_ns,
                        key_len,
                        key_words,
                        val_len,
                        arena_ticket,
                        ..
                    } => {
                        if key_len < prefix.len() || key_len > SHM_CACHE_MAX_KEY_BYTES {
                            break;
                        }
                        // SAFETY: `key_len <= SHM_CACHE_MAX_KEY_BYTES` (128) == `size_of_val(&key_words)`.
                        let key_bytes = unsafe {
                            std::slice::from_raw_parts(key_words.as_ptr().cast::<u8>(), key_len)
                        };
                        if !key_bytes.starts_with(prefix) {
                            break;
                        }
                        let was_live = self.is_snapshot_live(expiry_ns, now, val_len, arena_ticket);
                        let odd_seq = seq.wrapping_add(1);
                        if slot
                            .seq
                            .compare_exchange(seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                            .is_ok()
                        {
                            Self::write_tombstone_locked(slot, odd_seq);
                            if was_live {
                                count += 1;
                            }
                            break;
                        }
                        std::hint::spin_loop();
                    }
                }
            }
        }
        if count > 0 {
            self.publish_invalidation(prefix);
        }
        count
    }

    pub fn clear(&self) {
        let cap = self.capacity;
        for idx in 0..cap {
            let slot = self.slot(idx);
            for _spin in 0..64 {
                let seq1 = slot.seq.load(Ordering::Acquire);
                if seq1 == 0 {
                    break;
                }
                if (seq1 & 1) != 0 {
                    std::hint::spin_loop();
                    continue;
                }
                let odd_seq = seq1.wrapping_add(1);
                if slot
                    .seq
                    .compare_exchange_weak(seq1, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    Self::write_tombstone_locked(slot, odd_seq);
                    break;
                }
                std::hint::spin_loop();
            }
        }
        self.publish_invalidation(b"");
    }

    pub fn stats(&self) -> SharedCacheStats {
        let hdr = self.header();
        SharedCacheStats {
            capacity: self.capacity as u32,
            max_entries: hdr.max_entries,
            capacity_bytes: hdr.capacity_bytes,
            hits: hdr.hits.load(Ordering::Relaxed),
            misses: hdr.misses.load(Ordering::Relaxed),
            sets: hdr.sets.load(Ordering::Relaxed),
            evictions: hdr.evictions.load(Ordering::Relaxed),
            expirations: hdr.expirations.load(Ordering::Relaxed),
            max_value_bytes: self.max_value_bytes as u32,
            arena_bytes: self.arena_size as u64,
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
mod tests {
    use super::*;

    fn unique_test_shm_name(prefix: &str) -> String {
        static TEST_SHM_SEQ: std::sync::atomic::AtomicUsize =
            std::sync::atomic::AtomicUsize::new(0);
        let seq = TEST_SHM_SEQ.fetch_add(1, Ordering::Relaxed);
        format!("{prefix}-{}-{seq}", std::process::id())
    }

    #[test]
    fn test_shm_cache_lifecycle() {
        let name = unique_test_shm_name("test-shm-cache");
        let (cache, created) =
            SharedCache::open_or_create_named(&name, 1024 * 32, 32, SHM_CACHE_MAX_VALUE_BYTES, 0)
                .unwrap();
        assert!(created);
        assert!(cache.set(b"key1", b"val1", None));
        assert_eq!(cache.get(b"key1").unwrap(), b"val1");
        assert!(cache.has_key(b"key1"));
        assert!(!cache.has_key(b"key2"));

        // incr / decr
        assert_eq!(cache.incr(b"counter", 5).unwrap(), 5);
        assert_eq!(cache.incr(b"counter", 2).unwrap(), 7);
        assert_eq!(cache.decr(b"counter", 3).unwrap(), 4);

        // prefix invalidation
        cache.set(b"pref:a", b"1", None);
        cache.set(b"pref:b", b"2", None);
        assert_eq!(cache.invalidate_prefix(b"pref:"), 2);
        assert!(!cache.has_key(b"pref:a"));

        // stats
        let s = cache.stats();
        assert!(s.hits >= 1);
        assert!(s.sets >= 5);

        cache.clear();
        assert!(!cache.has_key(b"key1"));
        cache.unlink();
    }

    #[test]
    fn test_shm_cache_attach_validates_capacity_and_corrupted_slot_lengths() {
        let req_size = SharedCache::required_size(16, 0);
        let region = Arc::new(ShmRegion::create(req_size).unwrap());
        let cache = SharedCache::from_region_at_offset(
            Arc::clone(&region),
            0,
            16,
            SHM_CACHE_MAX_VALUE_BYTES,
            0,
            true,
        )
        .unwrap();
        assert_eq!(cache.capacity(), 16);
        assert!(cache.set(b"alpha", b"1", None));

        // Corrupting `hdr.capacity` to 0, non-power-of-two, or oversized must reject attach
        // while existing `cache` keeps its validated local capacity.
        // SAFETY: `region` holds a valid `ShmCacheHeader` at offset 0 and no concurrent mutators exist in this test.
        unsafe {
            let hdr = &mut *(region.as_ptr() as *mut ShmCacheHeader);
            hdr.capacity = 0;
        }
        assert_eq!(
            SharedCache::from_region_at_offset(
                Arc::clone(&region),
                0,
                16,
                SHM_CACHE_MAX_VALUE_BYTES,
                0,
                false,
            )
            .err(),
            Some(BrokerError::InvalidCapacity)
        );
        // SAFETY: `region` holds a valid `ShmCacheHeader` at offset 0 and no concurrent mutators exist in this test.
        unsafe {
            let hdr = &mut *(region.as_ptr() as *mut ShmCacheHeader);
            hdr.capacity = 24;
        }
        assert_eq!(
            SharedCache::from_region_at_offset(
                Arc::clone(&region),
                0,
                16,
                SHM_CACHE_MAX_VALUE_BYTES,
                0,
                false,
            )
            .err(),
            Some(BrokerError::InvalidCapacity)
        );
        // SAFETY: `region` holds a valid `ShmCacheHeader` at offset 0 and no concurrent mutators exist in this test.
        unsafe {
            let hdr = &mut *(region.as_ptr() as *mut ShmCacheHeader);
            hdr.capacity = 64;
        }
        assert!(matches!(
            SharedCache::from_region_at_offset(
                Arc::clone(&region),
                0,
                16,
                SHM_CACHE_MAX_VALUE_BYTES,
                0,
                false,
            )
            .err(),
            Some(BrokerError::RegionTooSmall { .. })
        ));
        // Existing attached instance does not re-read corrupted `hdr.capacity`.
        assert_eq!(cache.capacity(), 16);
        assert_eq!(cache.get(b"alpha").as_deref(), Some(&b"1"[..]));

        // Corrupt `key_len` and `val_len` on slot 0 beyond stack buffer bounds and verify no OOB.
        let slot0 = cache.slot(0);
        slot0.seq.store(2, Ordering::Relaxed);
        slot0.key_len.store(u16::MAX, Ordering::Relaxed);
        slot0.val_len.store(u32::MAX, Ordering::Relaxed);
        slot0
            .key_hash
            .store(SharedCache::compute_key_hash(b"probe"), Ordering::Relaxed);
        slot0.seq.store(4, Ordering::Release);

        assert_eq!(cache.get(b"probe"), None);
        assert_eq!(cache.invalidate_prefix(b""), 1);
        assert!(!cache.delete(b"probe"));
        assert!(!cache.touch(b"probe", None));
    }

    #[test]
    fn test_shm_cache_tombstone_monotonicity_and_expired_collision_probing() {
        let req_size = SharedCache::required_size(16, 0);
        let region = ShmRegion::create(req_size).unwrap();
        let cache = SharedCache::from_region_at_offset(
            Arc::new(region),
            0,
            16,
            SHM_CACHE_MAX_VALUE_BYTES,
            0,
            true,
        )
        .unwrap();

        // Find three distinct keys hashing to the same bucket index (`hash & 15`).
        let target_bucket = (SharedCache::compute_key_hash(b"k0") as usize) & 15;
        let mut colliding = vec![b"k0".to_vec()];
        let mut candidate = 1u64;
        while colliding.len() < 3 {
            let k = format!("cand-{candidate}").into_bytes();
            if ((SharedCache::compute_key_hash(&k) as usize) & 15) == target_bucket {
                colliding.push(k);
            }
            candidate += 1;
        }
        let (k0, k1, k2) = (&colliding[0], &colliding[1], &colliding[2]);

        assert!(cache.set(k0, b"v0", Some(40_000_000))); // 40ms TTL -> expires after k1/k2 land behind it
        assert!(cache.set(k1, b"v1", None));
        assert!(cache.set(k2, b"v2", None));
        cache.set_slot_expiry_for_test(target_bucket, 1);

        // Expired `k0` at the head of the chain must NOT abort linear probing for `k1` or `k2`.
        assert_eq!(cache.get(k0), None);
        assert_eq!(cache.get(k1).as_deref(), Some(&b"v1"[..]));
        assert_eq!(cache.get(k2).as_deref(), Some(&b"v2"[..]));

        // Deleting `k1` creates a tombstone (`seq != 0`, `key_len == 0`) without breaking `k2`.
        assert!(cache.delete(k1));
        let slot1 = cache.slot((target_bucket + 1) & 15);
        assert_ne!(slot1.seq.load(Ordering::Acquire), 0);
        assert_eq!(slot1.key_len.load(Ordering::Acquire), 0);
        assert_eq!(cache.get(k2).as_deref(), Some(&b"v2"[..]));

        // Updating `k2` must update `k2` in place despite earlier expired/tombstone slots.
        assert!(cache.set(k2, b"v2-updated", None));
        assert_eq!(cache.get(k2).as_deref(), Some(&b"v2-updated"[..]));
        assert!(cache.delete(k2));
        assert_eq!(cache.get(k2), None);

        // Wrap-around from `u64::MAX - 1` must publish `2`, never `0`.
        slot1.seq.store(u64::MAX - 1, Ordering::Release);
        cache.clear();
        assert_eq!(slot1.seq.load(Ordering::Acquire), 2);
    }

    #[test]
    fn test_shm_cache_concurrent_atomic_add_and_incr_preserves_ttl() {
        let req_size = SharedCache::required_size(64, 0);
        let region = ShmRegion::create(req_size).unwrap();
        let cache = Arc::new(
            SharedCache::from_region_at_offset(
                Arc::new(region),
                0,
                64,
                SHM_CACHE_MAX_VALUE_BYTES,
                0,
                true,
            )
            .unwrap(),
        );

        let barrier = Arc::new(std::sync::Barrier::new(8));
        let wins: usize = std::thread::scope(|s| {
            let mut handles = Vec::with_capacity(8);
            for i in 0..8usize {
                let c = Arc::clone(&cache);
                let b = Arc::clone(&barrier);
                handles.push(s.spawn(move || {
                    b.wait();
                    usize::from(c.add(b"once-key", format!("val-{i}").as_bytes(), None, true))
                }));
            }
            handles.into_iter().map(|h| h.join().unwrap()).sum()
        });
        assert_eq!(wins, 1);

        assert!(cache.set(b"ttl-counter", b"10", Some(60_000_000_000)));
        let bucket = (SharedCache::compute_key_hash(b"ttl-counter") as usize) & 63;
        let orig_expiry = cache.slot(bucket).expiry_ns.load(Ordering::Acquire);
        assert!(orig_expiry > 0);

        let barrier2 = Arc::new(std::sync::Barrier::new(8));
        std::thread::scope(|s| {
            for _ in 0..8 {
                let c = Arc::clone(&cache);
                let b = Arc::clone(&barrier2);
                s.spawn(move || {
                    b.wait();
                    for _ in 0..50 {
                        c.incr(b"ttl-counter", 1).unwrap();
                    }
                });
            }
        });

        assert_eq!(cache.get(b"ttl-counter").as_deref(), Some(&b"410"[..]));
        assert_eq!(
            cache.slot(bucket).expiry_ns.load(Ordering::Acquire),
            orig_expiry
        );
    }

    struct BusyBackoffHookGuard;

    impl BusyBackoffHookGuard {
        fn install(cb: impl FnMut(u32) + 'static) -> Self {
            BUSY_BACKOFF_HOOK.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(cb));
            });
            Self
        }
    }

    impl Drop for BusyBackoffHookGuard {
        fn drop(&mut self) {
            BUSY_BACKOFF_HOOK.with(|hook| {
                *hook.borrow_mut() = None;
            });
        }
    }

    fn run_while_slot_busy<T: Send + 'static>(
        cache: &Arc<SharedCache>,
        bucket: usize,
        next_bucket: usize,
        op: impl FnOnce(Arc<SharedCache>) -> T + Send + 'static,
    ) -> T {
        let slot = cache.slot(bucket);
        let seq = slot.seq.load(Ordering::Acquire);
        assert_eq!(seq & 1, 0, "bucket must start unlocked");
        let odd_seq = seq.wrapping_add(1);
        slot.seq.store(odd_seq, Ordering::Release);

        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (unlock_tx, unlock_rx) = std::sync::mpsc::channel::<()>();
        let worker_cache = Arc::clone(cache);
        let handle = std::thread::spawn(move || {
            let mut signalled = false;
            let _guard = BusyBackoffHookGuard::install(move |retry| {
                if !signalled && retry == 1 {
                    signalled = true;
                    entered_tx.send(()).expect("signal busy backoff entry");
                    unlock_rx.recv().expect("wait for slot unlock");
                }
            });
            op(worker_cache)
        });

        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("caller must enter busy backoff while slot is locked");
        assert_eq!(
            cache.slot(next_bucket).seq.load(Ordering::Acquire),
            0,
            "next slot must remain untouched while writer holds the bucket"
        );
        SharedCache::unlock_slot(cache.slot(bucket), odd_seq);
        unlock_tx.send(()).expect("release caller after unlock");
        handle.join().expect("caller thread joined")
    }

    #[test]
    fn busy_slot_waits_for_writer_without_inserting_duplicate_key() {
        let req_size = SharedCache::required_size(16, 0);
        let region = ShmRegion::create(req_size).unwrap();
        let cache = Arc::new(
            SharedCache::from_region_at_offset(
                Arc::new(region),
                0,
                16,
                SHM_CACHE_MAX_VALUE_BYTES,
                0,
                true,
            )
            .unwrap(),
        );

        assert!(cache.set(b"counter", b"10", None));
        let bucket = (SharedCache::compute_key_hash(b"counter") as usize) & 15;
        let next_bucket = (bucket + 1) & 15;

        // `incr` waits for the busy writer and updates the existing slot in place.
        let incr_val = run_while_slot_busy(&cache, bucket, next_bucket, |c| {
            c.incr(b"counter", 5).unwrap()
        });
        assert_eq!(incr_val, 15);
        assert_eq!(cache.get(b"counter").as_deref(), Some(&b"15"[..]));
        assert_eq!(cache.slot(next_bucket).seq.load(Ordering::Acquire), 0);

        // `set` waits for the busy writer and overwrites the existing slot in place.
        let set_ok = run_while_slot_busy(&cache, bucket, next_bucket, |c| {
            c.set(b"counter", b"25", None)
        });
        assert!(set_ok);
        assert_eq!(cache.get(b"counter").as_deref(), Some(&b"25"[..]));
        assert_eq!(cache.slot(next_bucket).seq.load(Ordering::Acquire), 0);

        // `add` on a live busy key waits and rejects duplicate insertion.
        let add_live_ok = run_while_slot_busy(&cache, bucket, next_bucket, |c| {
            c.add(b"counter", b"99", None, true)
        });
        assert!(!add_live_ok);
        assert_eq!(cache.get(b"counter").as_deref(), Some(&b"25"[..]));
        assert_eq!(cache.slot(next_bucket).seq.load(Ordering::Acquire), 0);

        // `add` on an expired busy key waits, then reclaims the slot in place and succeeds.
        cache.set_slot_expiry_for_test(bucket, 1);
        let add_expired_ok = run_while_slot_busy(&cache, bucket, next_bucket, |c| {
            c.add(b"counter", b"30", None, true)
        });
        assert!(add_expired_ok);
        assert_eq!(cache.get(b"counter").as_deref(), Some(&b"30"[..]));
        assert_eq!(cache.slot(next_bucket).seq.load(Ordering::Acquire), 0);

        // Permanently stuck slot (simulating a killed writer): `add` and `incr` fail cleanly
        // without creating duplicates, while `set` skips the stuck slot and lands in another slot.
        let stuck_seq = cache.slot(bucket).seq.load(Ordering::Acquire);
        let stuck_odd = stuck_seq.wrapping_add(1);
        cache.slot(bucket).seq.store(stuck_odd, Ordering::Release);
        assert_eq!(
            cache.incr(b"counter", 1).err(),
            Some(BrokerError::PoolExhausted)
        );
        assert!(!cache.add(b"counter", b"20", None, true));
        assert_eq!(cache.slot(next_bucket).seq.load(Ordering::Acquire), 0);

        assert!(cache.set(b"counter", b"40", None));
        assert_ne!(cache.slot(next_bucket).seq.load(Ordering::Acquire), 0);
        assert_eq!(cache.get(b"counter").as_deref(), Some(&b"40"[..]));

        // Even when every other slot in the probe window is live, `set` evicts a live non-stuck
        // victim instead of spinning forever on the stuck slot.
        for i in 0..32usize {
            let k = format!("fill-{i}");
            assert!(cache.set(k.as_bytes(), b"v", None));
        }
        assert!(cache.set(b"after-full", b"landed", None));
        assert_eq!(cache.get(b"after-full").as_deref(), Some(&b"landed"[..]));

        SharedCache::unlock_slot(cache.slot(bucket), stuck_odd);
    }

    #[test]
    fn concurrent_set_same_key_never_creates_duplicate_slots() {
        let cap = 64u32;
        let req_size = SharedCache::required_size(cap, 0);
        let region = ShmRegion::create(req_size).unwrap();
        let cache = Arc::new(
            SharedCache::from_region_at_offset(
                Arc::new(region),
                0,
                cap,
                SHM_CACHE_MAX_VALUE_BYTES,
                0,
                true,
            )
            .unwrap(),
        );

        let keys: Vec<Vec<u8>> = (0..8)
            .map(|i| format!("hot-key-{i}").into_bytes())
            .collect();
        let threads = 8usize;
        let iters = 100usize;
        let barrier = Arc::new(std::sync::Barrier::new(threads));

        std::thread::scope(|s| {
            for tid in 0..threads {
                let c = Arc::clone(&cache);
                let b = Arc::clone(&barrier);
                let keys_ref = &keys;
                s.spawn(move || {
                    b.wait();
                    for iter in 0..iters {
                        for key in keys_ref {
                            let val = format!("t{tid}-{iter}");
                            assert!(c.set(key, val.as_bytes(), None));
                        }
                    }
                });
            }
        });

        let now = monotonic_now_ns();
        for key in &keys {
            let hash = SharedCache::compute_key_hash(key);
            let start_idx = (hash as usize) & ((cap as usize) - 1);
            let max_probes = SHM_CACHE_PROBE_STEPS.min(cap as usize);
            let mut probe_matches = 0usize;
            for step in 0..max_probes {
                let idx = (start_idx + step) & ((cap as usize) - 1);
                if let CacheSlotSnapshot::Occupied {
                    key_hash,
                    expiry_ns,
                    key_len,
                    key_words,
                    val_len,
                    arena_ticket,
                    ..
                } = cache.read_slot_snapshot(cache.slot(idx))
                    && key_hash == hash
                    && SharedCache::key_words_eq(&key_words, key_len, key)
                    && cache.is_snapshot_live(expiry_ns, now, val_len, arena_ticket)
                {
                    probe_matches += 1;
                }
            }
            assert_eq!(
                probe_matches,
                1,
                "expected exactly one live slot in probe window for {:?}",
                String::from_utf8_lossy(key)
            );
            let val = cache.get(key).expect("key must remain readable");
            assert!(val.starts_with(b"t"));
        }
    }

    #[test]
    fn add_no_evict_refuses_when_probe_window_is_live() {
        let req_size = SharedCache::required_size(16, 0);
        let region = ShmRegion::create(req_size).unwrap();
        let cache = SharedCache::from_region_at_offset(
            Arc::new(region),
            0,
            16,
            SHM_CACHE_MAX_VALUE_BYTES,
            0,
            true,
        )
        .unwrap();

        let keys: Vec<Vec<u8>> = (0..16).map(|i| format!("live-{i}").into_bytes()).collect();
        for key in &keys {
            assert!(cache.add(key, b"v", Some(60_000_000_000), false));
        }
        assert!(!cache.add(&keys[0], b"again", None, false));

        assert!(!cache.add(b"refused", b"v", None, false));
        assert_eq!(cache.stats().evictions, 0);
        for key in &keys {
            assert_eq!(cache.get(key).as_deref(), Some(&b"v"[..]));
        }

        assert!(cache.delete(&keys[3]));
        assert!(cache.add(b"tombstone", b"v", None, false));
        cache.set_slot_expiry_for_test(0, 1);
        assert!(cache.add(b"expired", b"v", None, false));
        assert!(!cache.add(b"refused", b"v", None, false));

        assert!(cache.add(b"evicting", b"v", None, true));
        assert_eq!(cache.stats().evictions, 1);
    }

    #[test]
    fn test_shm_cache_overflow_arena_roundtrips_and_transitions() {
        let cap = 64u32;
        let max_val = 65_536usize;
        let arena_bytes = 256 * 1024usize;
        let req_size = SharedCache::required_size(cap, arena_bytes);
        let region = ShmRegion::create(req_size).unwrap();
        let cache = SharedCache::from_region_at_offset(
            Arc::new(region),
            0,
            cap,
            max_val,
            arena_bytes,
            true,
        )
        .unwrap();

        assert_eq!(cache.max_value_bytes(), max_val);
        assert_eq!(cache.arena_bytes(), arena_bytes);
        let st = cache.stats();
        assert_eq!(st.max_value_bytes, max_val as u32);
        assert_eq!(st.arena_bytes, arena_bytes as u64);

        let payload_empty = Vec::<u8>::new();
        let payload_856: Vec<u8> = (0..856usize).map(|i| (i % 251) as u8).collect();
        let payload_857: Vec<u8> = (0..857usize).map(|i| ((i * 3) % 251) as u8).collect();
        let payload_1k = vec![0x11u8; 1024];
        let payload_16k: Vec<u8> = (0..16_384usize)
            .map(|i| ((i * 7 + 13) % 256) as u8)
            .collect();
        let payload_64k: Vec<u8> = (0..65_536usize)
            .map(|i| ((i * 11 + 5) % 256) as u8)
            .collect();
        let payload_oversize = vec![0xEEu8; 65_537];

        assert!(cache.set(b"k:empty", &payload_empty, None));
        assert!(cache.set(b"k:856", &payload_856, None));
        assert!(cache.set(b"k:857", &payload_857, None));
        assert!(cache.set(b"k:1k", &payload_1k, None));
        assert!(cache.set(b"k:16k", &payload_16k, None));
        assert!(cache.set(b"k:64k", &payload_64k, None));
        assert!(!cache.set(b"k:oversize", &payload_oversize, None));
        assert!(!cache.add(b"k:oversize", &payload_oversize, None, true));

        assert_eq!(cache.get(b"k:empty").as_deref(), Some(&payload_empty[..]));
        assert_eq!(cache.get(b"k:856").as_deref(), Some(&payload_856[..]));
        assert_eq!(cache.get(b"k:857").as_deref(), Some(&payload_857[..]));
        assert_eq!(cache.get(b"k:1k").as_deref(), Some(&payload_1k[..]));
        assert_eq!(cache.get(b"k:16k").as_deref(), Some(&payload_16k[..]));
        assert_eq!(cache.get(b"k:64k").as_deref(), Some(&payload_64k[..]));
        assert_eq!(cache.get(b"k:oversize"), None);

        // Transition large -> small -> large -> incr (inline counter).
        assert!(cache.set(b"k:16k", b"tiny-inline", None));
        assert_eq!(cache.get(b"k:16k").as_deref(), Some(&b"tiny-inline"[..]));
        assert!(cache.set(b"k:16k", &payload_16k, None));
        assert_eq!(cache.get(b"k:16k").as_deref(), Some(&payload_16k[..]));
        assert_eq!(cache.incr(b"k:16k", 5).unwrap(), 5);
        assert_eq!(cache.get(b"k:16k").as_deref(), Some(&b"5"[..]));

        // Touch preserves arena flag and updates TTL; expiry hides entry.
        assert!(cache.touch(b"k:1k", Some(60_000_000_000)));
        assert_eq!(cache.get(b"k:1k").as_deref(), Some(&payload_1k[..]));
        let bucket_1k = (0..cache.capacity() as usize)
            .find(|&idx| {
                let slot = cache.slot(idx);
                slot.key_hash.load(Ordering::Acquire) == SharedCache::compute_key_hash(b"k:1k")
            })
            .unwrap();
        cache.set_slot_expiry_for_test(bucket_1k, 1);
        assert_eq!(cache.get(b"k:1k"), None);
        assert!(!cache.touch(b"k:1k", Some(60_000_000_000)));
        assert!(cache.add(b"k:1k", &payload_857, None, true));
        assert_eq!(cache.get(b"k:1k").as_deref(), Some(&payload_857[..]));

        // Delete and prefix invalidation across mixed inline and arena entries.
        assert!(cache.delete(b"k:64k"));
        assert!(!cache.delete(b"k:64k"));
        assert_eq!(cache.get(b"k:64k"), None);

        assert!(cache.set(b"pfx:inline", b"short", None));
        assert!(cache.set(b"pfx:large", &payload_16k, None));
        assert_eq!(cache.invalidate_prefix(b"pfx:"), 2);
        assert_eq!(cache.get(b"pfx:inline"), None);
        assert_eq!(cache.get(b"pfx:large"), None);
    }

    #[test]
    fn test_shm_cache_arena_wraparound_evicts_oldest_large_values() {
        let cap = 64u32;
        let max_val = 4096usize;
        let arena_bytes = 16_384usize;
        let req_size = SharedCache::required_size(cap, arena_bytes);
        let region = ShmRegion::create(req_size).unwrap();
        let cache = SharedCache::from_region_at_offset(
            Arc::new(region),
            0,
            cap,
            max_val,
            arena_bytes,
            true,
        )
        .unwrap();

        let v0 = vec![0xA0u8; 4096];
        assert!(cache.set(b"wrap:0", &v0, None));
        assert_eq!(cache.get(b"wrap:0").as_deref(), Some(&v0[..]));

        for i in 1..=5u8 {
            let key = format!("wrap:{i}");
            let val = vec![0xA0u8 + i; 4096];
            assert!(cache.set(key.as_bytes(), &val, None));
        }

        // First entry's ticket is >= arena_bytes behind cursor -> treated as evicted miss.
        assert_eq!(cache.get(b"wrap:0"), None);
        assert!(!cache.touch(b"wrap:0", None));
        assert!(!cache.delete(b"wrap:0"));
        assert!(cache.add(b"wrap:0", &vec![0xCCu8; 2000], None, true));
        assert_eq!(
            cache.get(b"wrap:0").as_deref(),
            Some(&vec![0xCCu8; 2000][..])
        );
    }

    /// Build a payload whose every byte depends on the key index, the length, and `tag`.
    fn arena_stress_payload(key_idx: usize, len: usize, tag: u8) -> Vec<u8> {
        let mut payload = Vec::with_capacity(len);
        payload.push(tag);
        payload.extend(
            (1..len).map(|i| ((key_idx * 31 + len * 7 + usize::from(tag) + i) % 251) as u8),
        );
        payload
    }

    #[test]
    fn test_shm_cache_arena_concurrent_wraparound_returns_only_values_written_for_the_key() {
        const MIN_READER_HITS: usize = 256;
        const MAX_WRITER_ITERATIONS: usize = 2_000_000;

        let cap = 64u32;
        let arena_bytes = 32_768usize;
        let region = ShmRegion::create(SharedCache::required_size(cap, arena_bytes)).unwrap();
        let cache = Arc::new(
            SharedCache::from_region_at_offset(Arc::new(region), 0, cap, 4096, arena_bytes, true)
                .unwrap(),
        );
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let barrier = Arc::new(std::sync::Barrier::new(8));

        std::thread::scope(|s| {
            let mut writer_handles = Vec::with_capacity(4);
            for writer_id in 0..4usize {
                let c = Arc::clone(&cache);
                let b = Arc::clone(&barrier);
                let h = Arc::clone(&hits);
                writer_handles.push(s.spawn(move || {
                    b.wait();
                    let mut iter = 0usize;
                    while iter < 400
                        || (h.load(Ordering::Acquire) < MIN_READER_HITS
                            && iter < MAX_WRITER_ITERATIONS)
                    {
                        let key_idx = iter % 8;
                        let len = 900 + ((iter * 137 + writer_id * 53) % 2900);
                        let tag = ((writer_id * 61 + iter) % 250 + 1) as u8;
                        let key = format!("hot:{key_idx}");
                        assert!(c.set(
                            key.as_bytes(),
                            &arena_stress_payload(key_idx, len, tag),
                            None
                        ));
                        iter += 1;
                    }
                }));
            }

            let mut reader_handles = Vec::with_capacity(4);
            for reader_id in 0..4usize {
                let c = Arc::clone(&cache);
                let b = Arc::clone(&barrier);
                let d = Arc::clone(&done);
                let h = Arc::clone(&hits);
                reader_handles.push(s.spawn(move || {
                    b.wait();
                    let mut checked = 0usize;
                    while !d.load(Ordering::Acquire) {
                        let key_idx = (checked + reader_id) % 8;
                        let key = format!("hot:{key_idx}");
                        if let Some(bytes) = c.get(key.as_bytes()) {
                            assert!((900..=3800).contains(&bytes.len()));
                            assert_eq!(
                                bytes,
                                arena_stress_payload(key_idx, bytes.len(), bytes[0]),
                                "arena read for key {key} returned bytes never written for it"
                            );
                            h.fetch_add(1, Ordering::AcqRel);
                        }
                        checked += 1;
                    }
                }));
            }

            for handle in writer_handles {
                handle.join().unwrap();
            }
            done.store(true, Ordering::Release);
            for handle in reader_handles {
                handle.join().unwrap();
            }
        });

        assert!(hits.load(Ordering::Acquire) >= MIN_READER_HITS);
    }

    #[test]
    fn test_shm_cache_arena_read_misses_after_lapped_writer_overwrites_published_payload() {
        let region = ShmRegion::create(SharedCache::required_size(16, 2048)).unwrap();
        let cache =
            SharedCache::from_region_at_offset(Arc::new(region), 0, 16, 1024, 2048, true).unwrap();
        let stalled_payload = vec![0xA1u8; 1024];
        let published_payload: Vec<u8> = (0..1024usize).map(|i| (i % 251) as u8).collect();

        // A writer reserves the first half of the ring and stalls before copying its payload.
        let stalled_ticket = cache.reserve_arena(stalled_payload.len()).unwrap();
        assert_eq!(stalled_ticket, 0);

        // Two more large writes lap the ring; the second lands on the stalled reservation.
        assert!(cache.set(b"filler", &vec![0xB1u8; 1024], None));
        assert!(cache.set(b"published", &published_payload, None));
        assert_eq!(
            cache.get(b"published").as_deref(),
            Some(&published_payload[..])
        );

        // The stalled writer resumes and copies over the newer, already published payload.
        cache.write_arena_payload(stalled_ticket, &stalled_payload);
        assert!(!cache.is_arena_entry_live(stalled_ticket, stalled_payload.len()));

        let misses_before = cache.stats().misses;
        assert_eq!(cache.get(b"published"), None);
        assert_eq!(cache.stats().misses, misses_before + 1);

        assert!(cache.set(b"published", &published_payload, None));
        assert_eq!(
            cache.get(b"published").as_deref(),
            Some(&published_payload[..])
        );
    }

    #[test]
    fn test_shm_cache_attach_rejects_corrupted_arena_header_fields() {
        let req_size = SharedCache::required_size(16, 16_384);
        let region = Arc::new(ShmRegion::create(req_size).unwrap());
        let cache =
            SharedCache::from_region_at_offset(Arc::clone(&region), 0, 16, 4096, 16_384, true)
                .unwrap();
        let large = vec![0x5Au8; 2048];
        assert!(cache.set(b"large", &large, None));

        let attach_err = || {
            SharedCache::from_region_at_offset(Arc::clone(&region), 0, 16, 4096, 16_384, false)
                .err()
        };
        // SAFETY: `region` holds a valid `ShmCacheHeader` at offset 0 and this test is the only writer.
        let header = || unsafe { &mut *(region.as_ptr() as *mut ShmCacheHeader) };
        assert_eq!(attach_err(), None);

        header().magic = 16;
        assert_eq!(attach_err(), Some(BrokerError::InvalidMagic(16)));
        header().magic = 0xDEAD_BEEF;
        assert_eq!(attach_err(), Some(BrokerError::InvalidMagic(0xDEAD_BEEF)));
        header().magic = SHM_CACHE_MAGIC;

        header().header_version = 0;
        assert_eq!(attach_err(), Some(BrokerError::UnsupportedAbi(0)));
        header().header_version = SHM_CACHE_HEADER_VERSION + 1;
        assert_eq!(
            attach_err(),
            Some(BrokerError::UnsupportedAbi(SHM_CACHE_HEADER_VERSION + 1))
        );
        header().header_version = SHM_CACHE_HEADER_VERSION;

        header().max_value_bytes = 0;
        assert_eq!(attach_err(), Some(BrokerError::InvalidCapacity));
        header().max_value_bytes = (SHM_CACHE_MAX_CONFIGURABLE_VALUE_BYTES + 1) as u32;
        assert_eq!(attach_err(), Some(BrokerError::InvalidCapacity));
        header().max_value_bytes = 4096;

        let arena_offset = header().arena_offset;
        header().arena_offset = arena_offset - 64;
        assert_eq!(attach_err(), Some(BrokerError::InvalidCapacity));
        header().arena_offset = arena_offset + 8;
        assert_eq!(attach_err(), Some(BrokerError::InvalidCapacity));
        header().arena_offset = arena_offset + (1 << 20);
        assert!(matches!(
            attach_err(),
            Some(BrokerError::RegionTooSmall { .. })
        ));
        header().arena_offset = arena_offset;

        header().arena_size = 12_000;
        assert_eq!(attach_err(), Some(BrokerError::InvalidCapacity));
        header().arena_size = 4096;
        assert_eq!(attach_err(), Some(BrokerError::InvalidCapacity));
        header().arena_size = 32_768;
        assert!(matches!(
            attach_err(),
            Some(BrokerError::RegionTooSmall { .. })
        ));
        header().arena_size = 16_384;

        assert_eq!(attach_err(), None);
        assert_eq!(cache.get(b"large").as_deref(), Some(&large[..]));
    }

    #[test]
    fn test_shm_cache_arena_slot_with_out_of_range_ticket_or_length_reads_as_absent() {
        let region = ShmRegion::create(SharedCache::required_size(16, 16_384)).unwrap();
        let cache = SharedCache::from_region_at_offset(Arc::new(region), 0, 16, 4096, 16_384, true)
            .unwrap();
        let large = vec![0x3Cu8; 2048];
        assert!(cache.set(b"large", &large, None));
        let idx = (0..cache.capacity() as usize)
            .find(|&idx| {
                cache.slot(idx).key_hash.load(Ordering::Acquire)
                    == SharedCache::compute_key_hash(b"large")
            })
            .unwrap();
        let slot = cache.slot(idx);
        let ticket = slot.value[0].load(Ordering::Acquire);

        // A ticket whose payload would run past the end of the arena.
        slot.value[0].store(16_384 - 1024, Ordering::Release);
        assert_eq!(cache.get(b"large"), None);
        assert!(!cache.has_key(b"large"));

        // A ticket the cursor has not reached yet.
        slot.value[0].store(1 << 40, Ordering::Release);
        assert_eq!(cache.get(b"large"), None);
        assert!(!cache.touch(b"large", None));

        // An arena flag on a length that only the inline path may hold.
        slot.value[0].store(ticket, Ordering::Release);
        slot.val_len.store(64, Ordering::Release);
        assert_eq!(cache.get(b"large"), None);
        assert!(!cache.has_key(b"large"));

        slot.val_len.store(large.len() as u32, Ordering::Release);
        assert!(cache.has_key(b"large"));
        assert_eq!(cache.get(b"large").as_deref(), Some(&large[..]));
    }

    #[cfg(unix)]
    #[test]
    fn test_shm_cache_named_cross_handle_attach_adopts_creator_limits() {
        let name_large = unique_test_shm_name("test-shm-large");
        let (creator, created) =
            SharedCache::open_or_create_named(&name_large, 65_536, 64, 65_536, 0).unwrap();
        assert!(created);
        assert_eq!(creator.max_value_bytes(), 65_536);
        assert_eq!(creator.arena_bytes(), SHM_CACHE_DEFAULT_ARENA_MIN_BYTES);

        let large_val: Vec<u8> = (0..16_384usize).map(|i| (i % 251) as u8).collect();
        assert!(creator.set(b"shared:large", &large_val, None));

        // Attacher using inline-only limits must adopt creator's arena & value limit.
        let (attacher, attacher_created) = SharedCache::open_or_create_named(
            &name_large,
            16_384,
            16,
            SHM_CACHE_MAX_VALUE_BYTES,
            0,
        )
        .unwrap();
        assert!(!attacher_created);
        assert_eq!(attacher.max_value_bytes(), 65_536);
        assert_eq!(attacher.arena_bytes(), SHM_CACHE_DEFAULT_ARENA_MIN_BYTES);
        assert_eq!(
            attacher.get(b"shared:large").as_deref(),
            Some(&large_val[..])
        );
        creator.unlink();

        // Reverse direction: inline-only creator, large-value attacher adopts creator's 856B limit.
        let name_inline = unique_test_shm_name("test-shm-inline");
        let (inline_creator, inline_created) = SharedCache::open_or_create_named(
            &name_inline,
            16_384,
            16,
            SHM_CACHE_MAX_VALUE_BYTES,
            0,
        )
        .unwrap();
        assert!(inline_created);
        assert_eq!(inline_creator.max_value_bytes(), SHM_CACHE_MAX_VALUE_BYTES);
        assert_eq!(inline_creator.arena_bytes(), 0);
        assert!(inline_creator.set(b"small", b"ok", None));

        let (large_attacher, large_attacher_created) =
            SharedCache::open_or_create_named(&name_inline, 65_536, 64, 65_536, 0).unwrap();
        assert!(!large_attacher_created);
        assert_eq!(large_attacher.max_value_bytes(), SHM_CACHE_MAX_VALUE_BYTES);
        assert_eq!(large_attacher.arena_bytes(), 0);
        assert_eq!(large_attacher.get(b"small").as_deref(), Some(&b"ok"[..]));
        assert!(!large_attacher.set(b"too-big", &vec![1u8; 1024], None));
        inline_creator.unlink();
    }

    #[test]
    fn test_shm_cache_rejects_invalid_value_and_arena_limits() {
        let req_size = SharedCache::required_size(16, 16_384);
        let region = Arc::new(ShmRegion::create(req_size).unwrap());
        assert_eq!(
            SharedCache::from_region_at_offset(Arc::clone(&region), 0, 16, 0, 0, true).err(),
            Some(BrokerError::InvalidCapacity)
        );
        assert_eq!(
            SharedCache::from_region_at_offset(
                Arc::clone(&region),
                0,
                16,
                SHM_CACHE_MAX_CONFIGURABLE_VALUE_BYTES + 1,
                0,
                true,
            )
            .err(),
            Some(BrokerError::InvalidCapacity)
        );
        assert_eq!(
            SharedCache::from_region_at_offset(Arc::clone(&region), 0, 16, 4096, 4096, true).err(),
            Some(BrokerError::InvalidCapacity)
        );
        assert_eq!(
            SharedCache::from_region_at_offset(
                Arc::clone(&region),
                0,
                16,
                4096,
                SHM_CACHE_MAX_ARENA_BYTES + 1,
                true,
            )
            .err(),
            Some(BrokerError::InvalidCapacity)
        );
    }
}
