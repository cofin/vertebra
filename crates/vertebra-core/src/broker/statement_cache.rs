use std::mem::MaybeUninit;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicU32, AtomicU64, Ordering};

#[cfg(any(unix, windows))]
use super::map_shm_error;
use super::{BrokerError, CLOCK_REF_BIT, MAX_STATEMENT_CAPACITY, checked_aligned_section};
use crate::shm::ShmRegion;
#[cfg(any(unix, windows))]
use crate::shm::{NamedAttach, ShmError};

const STMT_SLOT_PAYLOAD_BYTES: usize = 224;
const MAX_STUCK_SPINS: u32 = 2048;
const MAX_TOTAL_CLAIM_SPINS: u32 = MAX_STUCK_SPINS * 16;
const VALID_BIT: u32 = 1 << 9;

#[repr(C, align(64))]
pub struct StatementSlot {
    pub seq: AtomicU64,
    pub sql_hash: AtomicU64,
    pub dialect_and_clock: AtomicU32,
    pub param_count: AtomicU16,
    pub sql_len: AtomicU16,
    pub plan_len: AtomicU16,
    pub _reserved: [u8; 6],
    pub payload: [AtomicU64; 28],
}

const _: () = assert!(std::mem::size_of::<StatementSlot>() == 256);
const _: () = assert!(std::mem::align_of::<StatementSlot>() == 64);

#[repr(C, align(64))]
pub struct ShmStatementHeader {
    pub capacity: u32,
    pub set_mask: u32,
    pub invalidation_epoch: AtomicU64,
    pub _pad0: [u8; 16],
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub inserts: AtomicU64,
    pub evictions: AtomicU64,
}

const _: () = assert!(std::mem::size_of::<ShmStatementHeader>() == 64);
const _: () = assert!(std::mem::align_of::<ShmStatementHeader>() == 64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatementPlanEntry {
    pub sql_hash: u64,
    pub dialect_tag: u8,
    pub param_count: u16,
    pub compiled_sql: Vec<u8>,
    pub param_plan: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StatementCacheStats {
    pub capacity: u32,
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub evictions: u64,
}

pub struct ShmStatementCache {
    header: *mut ShmStatementHeader,
    slots: *mut StatementSlot,
    _region: Option<Arc<ShmRegion>>,
}

// SAFETY: All StatementSlot and ShmStatementHeader memory is accessed via atomic primitives.
unsafe impl Send for ShmStatementCache {}
// SAFETY: Shared references only perform atomic operations or read immutable header metadata.
unsafe impl Sync for ShmStatementCache {}

impl ShmStatementCache {
    pub fn compute_sql_hash(dialect_tag: u8, raw_sql: &[u8]) -> u64 {
        use std::hash::Hasher as _;

        let mut hasher =
            twox_hash::xxhash3_64::RawHasher::new(twox_hash::xxhash3_64::SecretBuffer::default());
        hasher.write(&[dialect_tag]);
        hasher.write(raw_sql);
        hasher.finish()
    }

    pub const fn required_size(capacity: u32) -> usize {
        let base = if capacity < 4 { 4 } else { capacity };
        let cap = if base > MAX_STATEMENT_CAPACITY {
            MAX_STATEMENT_CAPACITY
        } else {
            base.next_power_of_two()
        };
        let raw = std::mem::size_of::<ShmStatementHeader>()
            .saturating_add((cap as usize).saturating_mul(std::mem::size_of::<StatementSlot>()));
        raw.saturating_add(63) & !63
    }

    pub fn from_region_at_offset(
        region: Arc<ShmRegion>,
        offset: usize,
        max_entries: u32,
        create: bool,
    ) -> Result<Self, BrokerError> {
        let base = max_entries.max(4);
        if base > MAX_STATEMENT_CAPACITY {
            return Err(BrokerError::InvalidCapacity);
        }
        let cap = base
            .checked_next_power_of_two()
            .ok_or(BrokerError::InvalidCapacity)?;
        let req_size = Self::required_size(cap);
        let region_len = region.len();
        let region_base = region.as_ptr() as *const u8;
        let header_ptr = checked_aligned_section::<ShmStatementHeader>(
            region_base,
            offset,
            req_size,
            region_len,
        )?;
        let slots_offset = offset
            .checked_add(std::mem::size_of::<ShmStatementHeader>())
            .ok_or(BrokerError::RegionTooSmall {
                expected: usize::MAX,
                actual: region_len,
            })?;
        let slots_bytes = (cap as usize)
            .checked_mul(std::mem::size_of::<StatementSlot>())
            .ok_or(BrokerError::InvalidCapacity)?;
        let slots_ptr = checked_aligned_section::<StatementSlot>(
            region_base,
            slots_offset,
            slots_bytes,
            region_len,
        )?;

        if create {
            // SAFETY: `header_ptr` and `req_size` bytes at `offset` were validated by `checked_aligned_section`.
            unsafe {
                std::ptr::write_bytes(header_ptr as *mut u8, 0, req_size);
                let hdr = &mut *header_ptr;
                hdr.capacity = cap;
                hdr.set_mask = (cap / 4) - 1;
                hdr.invalidation_epoch.store(0, Ordering::Relaxed);
                hdr.hits.store(0, Ordering::Relaxed);
                hdr.misses.store(0, Ordering::Relaxed);
                hdr.inserts.store(0, Ordering::Relaxed);
                hdr.evictions.store(0, Ordering::Relaxed);
            }
        }

        Ok(Self {
            header: header_ptr,
            slots: slots_ptr,
            _region: Some(region),
        })
    }

    #[cfg(any(unix, windows))]
    pub fn open_or_create_named(name: &str, capacity: u32) -> Result<(Self, bool), BrokerError> {
        let base = capacity.max(4);
        if base > MAX_STATEMENT_CAPACITY {
            return Err(BrokerError::InvalidCapacity);
        }
        let cap = base
            .checked_next_power_of_two()
            .ok_or(BrokerError::InvalidCapacity)?;
        let req_size = Self::required_size(cap);
        let attach = ShmRegion::open_or_create_named(name, req_size, |region| {
            let len = region.len();
            if len < req_size {
                return Err(ShmError::InvalidSize);
            }
            // SAFETY: region slice has exclusive access during initialization.
            unsafe {
                let slice = region.as_mut_slice();
                slice[..req_size].fill(0);
                let shdr = &mut *(slice.as_mut_ptr() as *mut ShmStatementHeader);
                shdr.capacity = cap;
                shdr.set_mask = (cap / 4) - 1;
                shdr.invalidation_epoch.store(0, Ordering::Relaxed);
            }
            Ok(())
        })
        .map_err(|e| map_shm_error(e, name))?;
        let (region, created) = match attach {
            NamedAttach::Created(r) => (r, true),
            NamedAttach::Attached(r) => (r, false),
        };
        let cache = Self::from_region_at_offset(Arc::new(region), 0, cap, false)?;
        if !created && cache.capacity() != cap {
            return Err(BrokerError::SegmentInUse {
                owner_pid: cache.owner_pid().unwrap_or(0),
            });
        }
        Ok((cache, created))
    }

    #[inline]
    pub fn owner_pid(&self) -> Option<u32> {
        self._region.as_ref().and_then(|r| r.owner_pid())
    }

    #[cfg(any(unix, windows))]
    pub fn unlink(&self) -> bool {
        self._region.as_ref().is_some_and(|r| r.unlink_now())
    }

    #[cfg(not(any(unix, windows)))]
    pub fn unlink(&self) -> bool {
        false
    }

    #[inline]
    fn header(&self) -> &ShmStatementHeader {
        // SAFETY: `self.header` points to a validated `ShmStatementHeader` kept alive by `self._region` or caller.
        unsafe { &*self.header }
    }

    #[inline]
    fn slot(&self, index: usize) -> &StatementSlot {
        // SAFETY: `index` is bounded by `set_mask * 4 + 4 <= capacity` and `self.slots` spans `capacity` entries.
        unsafe { &*self.slots.add(index) }
    }

    #[inline]
    pub fn capacity(&self) -> u32 {
        self.header().capacity
    }

    /// Return the shared-memory invalidation epoch, incremented after every
    /// invalidation and after overwriting a valid slot for the same `(dialect_tag, sql_hash)`.
    #[inline]
    pub fn invalidation_epoch(&self) -> u64 {
        self.header().invalidation_epoch.load(Ordering::Acquire)
    }

    #[inline]
    fn claim_slot_writer(slot: &StatementSlot) -> Option<(u64, bool)> {
        let mut cur = slot.seq.load(Ordering::Acquire);
        let mut last_odd_seq = 0u64;
        let mut stuck_spins = 0u32;
        let mut total_spins = 0u32;
        loop {
            if (cur & 1) == 0 {
                match slot.seq.compare_exchange_weak(
                    cur,
                    cur.wrapping_add(1),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        // Pair with `lookup`'s `fence(Acquire)` before `seq2` so relaxed
                        // slot stores stay ordered after the odd sequence on ARM64.
                        std::sync::atomic::fence(Ordering::Release);
                        return Some((cur.wrapping_add(1), false));
                    }
                    Err(actual) => {
                        cur = actual;
                    }
                }
            } else {
                if cur == last_odd_seq {
                    stuck_spins += 1;
                } else {
                    last_odd_seq = cur;
                    stuck_spins = 1;
                }
                if stuck_spins >= MAX_STUCK_SPINS {
                    let next_odd = cur.saturating_add(2);
                    match slot.seq.compare_exchange(
                        cur,
                        next_odd,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            std::sync::atomic::fence(Ordering::Release);
                            return Some((next_odd, true));
                        }
                        Err(actual) => {
                            cur = actual;
                            last_odd_seq = 0;
                            stuck_spins = 0;
                        }
                    }
                } else {
                    if stuck_spins > 64 {
                        std::thread::yield_now();
                    } else {
                        std::hint::spin_loop();
                    }
                    cur = slot.seq.load(Ordering::Acquire);
                }
            }
            total_spins += 1;
            if total_spins >= MAX_TOTAL_CLAIM_SPINS {
                return None;
            }
        }
    }

    #[inline]
    fn publish_slot_seq(slot: &StatementSlot, claimed_odd: u64) {
        let next_even = claimed_odd.wrapping_add(1);
        let pub_seq = if next_even == 0 { 2 } else { next_even };
        slot.seq.store(pub_seq, Ordering::Release);
    }

    #[inline]
    fn clear_slot_entry(slot: &StatementSlot) {
        slot.dialect_and_clock.store(0, Ordering::Relaxed);
        slot.sql_hash.store(0, Ordering::Relaxed);
        slot.sql_len.store(0, Ordering::Relaxed);
        slot.plan_len.store(0, Ordering::Relaxed);
        slot.param_count.store(0, Ordering::Relaxed);
    }

    pub fn invalidate(&self, dialect_tag: u8, raw_sql: Option<&[u8]>) -> u32 {
        let hdr = self.header();
        let mut removed = 0u32;

        if let Some(sql) = raw_sql {
            let hash = Self::compute_sql_hash(dialect_tag, sql);
            let set_idx = (hash as usize) & (hdr.set_mask as usize);
            let base = set_idx * 4;
            for way in 0..4 {
                let slot = self.slot(base + way);
                let seq = slot.seq.load(Ordering::Acquire);
                if seq == 0 {
                    continue;
                }
                if (seq & 1) == 0 {
                    let dc = slot.dialect_and_clock.load(Ordering::Relaxed);
                    if (dc & VALID_BIT) == 0
                        || (dc as u8) != dialect_tag
                        || slot.sql_hash.load(Ordering::Relaxed) != hash
                    {
                        continue;
                    }
                }
                let Some((claimed_odd, _)) = Self::claim_slot_writer(slot) else {
                    continue;
                };
                let dc = slot.dialect_and_clock.load(Ordering::Relaxed);
                if (dc & VALID_BIT) != 0
                    && (dc as u8) == dialect_tag
                    && slot.sql_hash.load(Ordering::Relaxed) == hash
                {
                    Self::clear_slot_entry(slot);
                    removed = removed.saturating_add(1);
                }
                Self::publish_slot_seq(slot, claimed_odd);
            }
            // Bump even when `removed == 0` so worker L1 caches drop entries already evicted from SHM.
            hdr.invalidation_epoch.fetch_add(1, Ordering::AcqRel);
            return removed;
        }

        let cap = hdr.capacity as usize;
        for idx in 0..cap {
            let slot = self.slot(idx);
            let seq = slot.seq.load(Ordering::Acquire);
            if seq == 0 {
                continue;
            }
            if (seq & 1) == 0 {
                let dc = slot.dialect_and_clock.load(Ordering::Relaxed);
                if (dc & VALID_BIT) == 0 || (dc as u8) != dialect_tag {
                    continue;
                }
            }
            let Some((claimed_odd, _)) = Self::claim_slot_writer(slot) else {
                continue;
            };
            let dc = slot.dialect_and_clock.load(Ordering::Relaxed);
            if (dc & VALID_BIT) != 0 && (dc as u8) == dialect_tag {
                Self::clear_slot_entry(slot);
                removed = removed.saturating_add(1);
            }
            Self::publish_slot_seq(slot, claimed_odd);
        }

        hdr.invalidation_epoch.fetch_add(1, Ordering::AcqRel);
        removed
    }

    pub fn invalidate_all(&self) {
        let hdr = self.header();
        let cap = hdr.capacity as usize;
        for idx in 0..cap {
            let slot = self.slot(idx);
            let seq = slot.seq.load(Ordering::Acquire);
            if seq == 0 {
                continue;
            }
            if (seq & 1) == 0 && (slot.dialect_and_clock.load(Ordering::Relaxed) & VALID_BIT) == 0 {
                continue;
            }
            if let Some((claimed_odd, _)) = Self::claim_slot_writer(slot) {
                Self::clear_slot_entry(slot);
                Self::publish_slot_seq(slot, claimed_odd);
            }
        }
        hdr.invalidation_epoch.fetch_add(1, Ordering::AcqRel);
    }

    pub fn lookup(&self, dialect_tag: u8, raw_sql: &[u8]) -> Option<StatementPlanEntry> {
        let hash = Self::compute_sql_hash(dialect_tag, raw_sql);
        let hdr = self.header();
        let set_idx = (hash as usize) & (hdr.set_mask as usize);
        let base = set_idx * 4;

        for way in 0..4 {
            let slot = self.slot(base + way);
            let seq1 = slot.seq.load(Ordering::Acquire);

            // Odd sequence means write in progress, 0 means empty
            if seq1 == 0 || (seq1 & 1) != 0 {
                continue;
            }

            let dc = slot.dialect_and_clock.load(Ordering::Relaxed);
            if (dc & VALID_BIT) == 0 || (dc as u8) != dialect_tag {
                continue;
            }

            if slot.sql_hash.load(Ordering::Relaxed) != hash {
                continue;
            }

            let sql_len = slot.sql_len.load(Ordering::Relaxed) as usize;
            let plan_len = slot.plan_len.load(Ordering::Relaxed) as usize;
            let param_count = slot.param_count.load(Ordering::Relaxed);

            if sql_len + plan_len > STMT_SLOT_PAYLOAD_BYTES {
                continue;
            }

            let total_bytes = sql_len + plan_len;
            let num_words = total_bytes.div_ceil(8);
            let mut words = [MaybeUninit::<u64>::uninit(); 28];
            for (i, word) in words.iter_mut().enumerate().take(num_words.min(28)) {
                word.write(slot.payload[i].load(Ordering::Relaxed));
            }

            std::sync::atomic::fence(Ordering::Acquire);
            let seq2 = slot.seq.load(Ordering::Relaxed);

            if seq1 == seq2 {
                if (dc & CLOCK_REF_BIT) == 0 {
                    slot.dialect_and_clock
                        .fetch_or(CLOCK_REF_BIT, Ordering::Relaxed);
                }
                hdr.hits.fetch_add(1, Ordering::Relaxed);

                let byte_ptr = words.as_ptr().cast::<u8>();
                // SAFETY: `total_bytes == sql_len + plan_len <= STMT_SLOT_PAYLOAD_BYTES` (224) == `size_of_val(&words)`,
                // and the first `total_bytes.div_ceil(8)` words (`>= total_bytes` bytes) were initialized above.
                let payload_slice = unsafe { std::slice::from_raw_parts(byte_ptr, total_bytes) };

                let compiled_sql = payload_slice[..sql_len].to_vec();
                let param_plan = payload_slice[sql_len..sql_len + plan_len].to_vec();

                return Some(StatementPlanEntry {
                    sql_hash: hash,
                    dialect_tag,
                    param_count,
                    compiled_sql,
                    param_plan,
                });
            }
        }

        hdr.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    pub fn insert(
        &self,
        dialect_tag: u8,
        raw_sql: &[u8],
        param_count: u16,
        compiled_sql: &[u8],
        param_plan: &[u8],
    ) -> bool {
        let total_bytes = compiled_sql.len() + param_plan.len();
        if total_bytes > STMT_SLOT_PAYLOAD_BYTES {
            return false;
        }

        let hash = Self::compute_sql_hash(dialect_tag, raw_sql);
        let hdr = self.header();
        let set_idx = (hash as usize) & (hdr.set_mask as usize);
        let base = set_idx * 4;

        let mut empty_way = None;
        let mut target_way = None;

        for way in 0..4 {
            let slot = self.slot(base + way);
            let seq = slot.seq.load(Ordering::Acquire);
            if seq == 0 {
                if empty_way.is_none() {
                    empty_way = Some(way);
                }
                continue;
            }
            if (seq & 1) == 0 {
                let dc = slot.dialect_and_clock.load(Ordering::Relaxed);
                if (dc & VALID_BIT) == 0 {
                    if empty_way.is_none() {
                        empty_way = Some(way);
                    }
                } else if (dc as u8) == dialect_tag && slot.sql_hash.load(Ordering::Relaxed) == hash
                {
                    target_way = Some(way);
                    break;
                }
            }
        }

        if target_way.is_none() {
            target_way = empty_way;
        }

        if target_way.is_none() {
            for _ in 0..2 {
                for way in 0..4 {
                    let slot = self.slot(base + way);
                    let dc = slot.dialect_and_clock.load(Ordering::Relaxed);
                    if (dc & CLOCK_REF_BIT) != 0 {
                        slot.dialect_and_clock
                            .fetch_and(!CLOCK_REF_BIT, Ordering::Relaxed);
                    } else {
                        target_way = Some(way);
                        break;
                    }
                }
                if target_way.is_some() {
                    break;
                }
            }
        }

        let way = target_way.unwrap_or(0);
        let slot = self.slot(base + way);

        let Some((claimed_odd, recovered_stuck)) = Self::claim_slot_writer(slot) else {
            return false;
        };
        let prev_dc = slot.dialect_and_clock.load(Ordering::Relaxed);
        let was_valid = (prev_dc & VALID_BIT) != 0;
        let overwrote_same_key = was_valid
            && (prev_dc as u8) == dialect_tag
            && slot.sql_hash.load(Ordering::Relaxed) == hash;
        let was_eviction = recovered_stuck || was_valid;

        let mut payload_buf = [0u8; STMT_SLOT_PAYLOAD_BYTES];
        payload_buf[..compiled_sql.len()].copy_from_slice(compiled_sql);
        payload_buf[compiled_sql.len()..compiled_sql.len() + param_plan.len()]
            .copy_from_slice(param_plan);

        let num_words = total_bytes.div_ceil(8).min(28);

        slot.dialect_and_clock.store(
            (dialect_tag as u32) | CLOCK_REF_BIT | VALID_BIT,
            Ordering::Relaxed,
        );
        slot.param_count.store(param_count, Ordering::Relaxed);
        slot.sql_len
            .store(compiled_sql.len() as u16, Ordering::Relaxed);
        slot.plan_len
            .store(param_plan.len() as u16, Ordering::Relaxed);

        for (i, chunk) in payload_buf
            .as_chunks::<8>()
            .0
            .iter()
            .take(num_words)
            .enumerate()
        {
            slot.payload[i].store(u64::from_ne_bytes(*chunk), Ordering::Relaxed);
        }

        slot.sql_hash.store(hash, Ordering::Relaxed);

        Self::publish_slot_seq(slot, claimed_odd);
        if overwrote_same_key {
            hdr.invalidation_epoch.fetch_add(1, Ordering::AcqRel);
        }

        hdr.inserts.fetch_add(1, Ordering::Relaxed);
        if was_eviction {
            hdr.evictions.fetch_add(1, Ordering::Relaxed);
        }

        true
    }

    pub fn stats(&self) -> StatementCacheStats {
        let hdr = self.header();
        StatementCacheStats {
            capacity: hdr.capacity,
            hits: hdr.hits.load(Ordering::Relaxed),
            misses: hdr.misses.load(Ordering::Relaxed),
            inserts: hdr.inserts.load(Ordering::Relaxed),
            evictions: hdr.evictions.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_statement_cache_lookup_insert() {
        let req_size = ShmStatementCache::required_size(16);
        let region = ShmRegion::create(req_size).unwrap();
        let cache =
            ShmStatementCache::from_region_at_offset(Arc::new(region), 0, 16, true).unwrap();

        let sql = b"SELECT id, name FROM users WHERE id = $1";
        let compiled = b"SELECT id, name FROM users WHERE id = :p0";
        let plan = b"\x91\xa2p0";

        assert_eq!(cache.lookup(1, sql), None);

        let ok = cache.insert(1, sql, 1, compiled, plan);
        assert!(ok);

        let entry = cache.lookup(1, sql).unwrap();
        assert_eq!(entry.dialect_tag, 1);
        assert_eq!(entry.param_count, 1);
        assert_eq!(entry.compiled_sql, compiled);
        assert_eq!(entry.param_plan, plan);

        let stats = cache.stats();
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.inserts, 1);
    }

    #[test]
    fn test_statement_cache_recovers_from_stuck_odd_seqlock() {
        let req_size = ShmStatementCache::required_size(16);
        let region = ShmRegion::create(req_size).unwrap();
        let cache =
            ShmStatementCache::from_region_at_offset(Arc::new(region), 0, 16, true).unwrap();

        let raw_sql = b"SELECT * FROM stuck_seqlock WHERE id = $1";
        let compiled_sql = b"SELECT * FROM stuck_seqlock WHERE id = :p0";
        let param_plan = b"\x91\xa2p0";
        let hash = ShmStatementCache::compute_sql_hash(1, raw_sql);
        let set_idx = (hash as usize) & (cache.header().set_mask as usize);
        let base = set_idx * 4;

        for way in 0..4 {
            cache.slot(base + way).seq.store(1, Ordering::Release);
        }

        assert!(cache.insert(1, raw_sql, 2, compiled_sql, param_plan));
        let entry = cache
            .lookup(1, raw_sql)
            .expect("recovered statement cache slot must be readable");
        assert_eq!(entry.dialect_tag, 1);
        assert_eq!(entry.param_count, 2);
        assert_eq!(&entry.compiled_sql[..], compiled_sql);
        assert_eq!(&entry.param_plan[..], param_plan);
        assert_eq!(cache.slot(base).seq.load(Ordering::Acquire), 4);
        assert_eq!(cache.stats().inserts, 1);
        assert_eq!(cache.stats().evictions, 1);
    }

    #[test]
    fn test_statement_cache_selective_invalidation_and_monotonic_seq() {
        let req_size = ShmStatementCache::required_size(4);
        let region = Arc::new(ShmRegion::create(req_size).unwrap());
        let handle_a =
            ShmStatementCache::from_region_at_offset(Arc::clone(&region), 0, 4, true).unwrap();
        let handle_b = ShmStatementCache::from_region_at_offset(region, 0, 4, false).unwrap();

        let sql1 = b"SELECT 1";
        let sql2 = b"SELECT 2";
        assert!(handle_a.insert(1, sql1, 0, b"c1_d1", b"p1"));
        assert!(handle_a.insert(1, sql2, 0, b"c2_d1", b"p2"));
        assert!(handle_a.insert(2, sql1, 0, b"c1_d2", b"p3"));
        assert!(handle_a.insert(2, sql2, 0, b"c2_d2", b"p4"));

        let seq_before = handle_a.slot(0).seq.load(Ordering::Acquire);
        assert!(seq_before >= 2 && (seq_before & 1) == 0);

        assert_eq!(handle_b.invalidate(1, Some(sql1)), 1);
        assert_eq!(handle_b.invalidate(1, Some(sql1)), 0);
        assert_eq!(handle_a.lookup(1, sql1), None);
        assert_eq!(
            handle_a
                .lookup(1, sql2)
                .expect("d1 sql2 survives")
                .compiled_sql,
            b"c2_d1"
        );
        assert_eq!(
            handle_a
                .lookup(2, sql1)
                .expect("d2 sql1 survives")
                .compiled_sql,
            b"c1_d2"
        );
        assert_eq!(
            handle_a
                .lookup(2, sql2)
                .expect("d2 sql2 survives")
                .compiled_sql,
            b"c2_d2"
        );

        let seq_after = handle_a.slot(0).seq.load(Ordering::Acquire);
        assert!(
            seq_after > seq_before && (seq_after & 1) == 0,
            "slot.seq must advance monotonically to non-zero even value without resetting to 0"
        );

        assert_eq!(handle_b.invalidate(2, None), 2);
        assert_eq!(handle_b.invalidate(2, None), 0);
        assert_eq!(handle_a.lookup(2, sql1), None);
        assert_eq!(handle_a.lookup(2, sql2), None);
        assert_eq!(
            handle_a
                .lookup(1, sql2)
                .expect("d1 sql2 still warm")
                .compiled_sql,
            b"c2_d1"
        );

        handle_b.invalidate_all();
        assert_eq!(handle_a.lookup(1, sql2), None);
        for way in 0..4 {
            let s = handle_a.slot(way).seq.load(Ordering::Acquire);
            assert!(
                s >= 2 && (s & 1) == 0,
                "invalidate_all must never reset seq to 0"
            );
        }
    }

    #[test]
    fn test_statement_cache_concurrent_invalidate_and_replace_no_torn_reads() {
        use std::sync::atomic::AtomicBool;
        use std::thread;

        let req_size = ShmStatementCache::required_size(4);
        let region = Arc::new(ShmRegion::create(req_size).unwrap());
        let writer = Arc::new(
            ShmStatementCache::from_region_at_offset(Arc::clone(&region), 0, 4, true).unwrap(),
        );
        let reader = Arc::new(
            ShmStatementCache::from_region_at_offset(Arc::clone(&region), 0, 4, false).unwrap(),
        );
        let invalidator =
            Arc::new(ShmStatementCache::from_region_at_offset(region, 0, 4, false).unwrap());
        let stop = Arc::new(AtomicBool::new(false));

        let sql = b"SELECT id FROM t WHERE id = ?";
        let plan_a = (
            b"COMPILED_PLAN_ALPHA_00001".as_slice(),
            b"PLAN_A".as_slice(),
        );
        let plan_b = (
            b"COMPILED_PLAN_BETA__99999".as_slice(),
            b"PLAN_B".as_slice(),
        );

        let stop_w = Arc::clone(&stop);
        let w_handle = thread::spawn(move || {
            for i in 0..2000u32 {
                let (c, p) = if i % 2 == 0 { plan_a } else { plan_b };
                writer.insert(1, sql, (i % 2) as u16, c, p);
            }
            stop_w.store(true, Ordering::Release);
        });

        let stop_i = Arc::clone(&stop);
        let i_handle = thread::spawn(move || {
            while !stop_i.load(Ordering::Acquire) {
                let _ = invalidator.invalidate(1, Some(sql));
                thread::yield_now();
            }
        });

        while !stop.load(Ordering::Acquire) {
            if let Some(entry) = reader.lookup(1, sql) {
                let valid_a = entry.param_count == 0
                    && entry.compiled_sql == plan_a.0
                    && entry.param_plan == plan_a.1;
                let valid_b = entry.param_count == 1
                    && entry.compiled_sql == plan_b.0
                    && entry.param_plan == plan_b.1;
                assert!(
                    valid_a || valid_b,
                    "observed torn statement cache entry: {entry:?}"
                );
            }
        }

        w_handle.join().unwrap();
        i_handle.join().unwrap();
    }

    #[test]
    fn test_statement_cache_clock_ref_bit_resets_after_sweep_and_payload_bounds() {
        let req_size = ShmStatementCache::required_size(4);
        let region = ShmRegion::create(req_size).unwrap();
        let cache = ShmStatementCache::from_region_at_offset(Arc::new(region), 0, 4, true).unwrap();

        // Test boundary payload sizes (0 bytes and full 224 bytes) with MaybeUninit buffer.
        assert!(cache.insert(1, b"empty_payload", 0, b"", b""));
        let empty = cache.lookup(1, b"empty_payload").expect("empty entry");
        assert!(empty.compiled_sql.is_empty());
        assert!(empty.param_plan.is_empty());

        let max_sql = vec![b's'; 200];
        let max_plan = vec![b'p'; 24];
        assert!(cache.insert(1, b"max_payload", 3, &max_sql, &max_plan));
        let full = cache.lookup(1, b"max_payload").expect("max entry");
        assert_eq!(full.compiled_sql, max_sql);
        assert_eq!(full.param_plan, max_plan);

        // CLOCK_REF_BIT starts set on insert, clears on sweep, and re-sets on lookup.
        let slot0 = cache.slot(0);
        assert_ne!(
            slot0.dialect_and_clock.load(Ordering::Acquire) & CLOCK_REF_BIT,
            0
        );
        slot0
            .dialect_and_clock
            .fetch_and(!CLOCK_REF_BIT, Ordering::AcqRel);
        assert_eq!(
            slot0.dialect_and_clock.load(Ordering::Acquire) & CLOCK_REF_BIT,
            0
        );

        assert!(cache.lookup(1, b"empty_payload").is_some());
        assert_ne!(
            slot0.dialect_and_clock.load(Ordering::Acquire) & CLOCK_REF_BIT,
            0
        );
    }

    #[test]
    fn test_statement_cache_invalidation_epoch_tracks_invalidations_and_overwrites() {
        assert_eq!(std::mem::size_of::<ShmStatementHeader>(), 64);
        assert_eq!(std::mem::align_of::<ShmStatementHeader>(), 64);

        let req_size = ShmStatementCache::required_size(4);
        let region = Arc::new(ShmRegion::create(req_size).unwrap());
        let writer =
            ShmStatementCache::from_region_at_offset(Arc::clone(&region), 0, 4, true).unwrap();
        let reader =
            ShmStatementCache::from_region_at_offset(Arc::clone(&region), 0, 4, false).unwrap();
        assert_eq!(writer.invalidation_epoch(), 0);
        assert_eq!(reader.invalidation_epoch(), 0);

        // Fresh inserts (including same SQL under a different dialect) and evicting a
        // different key do not bump the invalidation epoch.
        assert!(writer.insert(1, b"SELECT 1", 0, b"c1", b"p1"));
        assert!(writer.insert(2, b"SELECT 1", 0, b"c1_d2", b"p1"));
        assert!(writer.insert(1, b"SELECT 2", 0, b"c2", b"p2"));
        assert!(writer.insert(1, b"SELECT 3", 0, b"c3", b"p3"));
        assert!(writer.insert(1, b"SELECT 4", 0, b"c4", b"p4"));
        assert_eq!(reader.invalidation_epoch(), 0);

        // Overwriting an existing valid slot with the same (dialect_tag, sql_hash) bumps.
        assert!(writer.insert(1, b"SELECT 4", 0, b"c4_v2", b"p4"));
        assert_eq!(reader.invalidation_epoch(), 1);
        assert_eq!(
            reader.lookup(1, b"SELECT 4").unwrap().compiled_sql,
            b"c4_v2"
        );

        // Selective invalidate bumps both when a slot matches and when removed == 0.
        assert_eq!(writer.invalidate(1, Some(b"SELECT 4")), 1);
        assert_eq!(reader.invalidation_epoch(), 2);
        assert_eq!(writer.invalidate(1, Some(b"SELECT 4")), 0);
        assert_eq!(reader.invalidation_epoch(), 3);
        assert_eq!(writer.invalidate(1, Some(b"SELECT never_present")), 0);
        assert_eq!(reader.invalidation_epoch(), 4);

        // Dialect-wide invalidate bumps unconditionally.
        assert!(writer.invalidate(1, None) > 0);
        assert_eq!(reader.invalidation_epoch(), 5);
        assert_eq!(writer.invalidate(1, None), 0);
        assert_eq!(reader.invalidation_epoch(), 6);

        // invalidate_all bumps unconditionally, including on an already-empty cache.
        writer.invalidate_all();
        assert_eq!(reader.invalidation_epoch(), 7);
        writer.invalidate_all();
        assert_eq!(reader.invalidation_epoch(), 8);

        // Re-initializing the header resets the epoch to 0.
        let reset = ShmStatementCache::from_region_at_offset(region, 0, 4, true).unwrap();
        assert_eq!(reset.invalidation_epoch(), 0);
    }

    #[test]
    fn compute_sql_hash_matches_contiguous_oneshot_across_lengths() {
        for len in [0usize, 1, 8, 15, 16, 17, 128, 240, 241, 511, 512, 1024] {
            let sql: Vec<u8> = (0..len).map(|i| b'a' + (i % 26) as u8).collect();
            let mut combined = Vec::with_capacity(len + 1);
            combined.push(7u8);
            combined.extend_from_slice(&sql);
            assert_eq!(
                ShmStatementCache::compute_sql_hash(7, &sql),
                super::super::stable_hash64(&combined),
                "hash mismatch at len={len}"
            );
        }
    }
}
