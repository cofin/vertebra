use super::layout::{
    ArenaEntry, CacheSlotSnapshot, SHM_CACHE_MAX_BUSY_RETRIES, SHM_CACHE_MAX_KEY_BYTES,
    SHM_CACHE_MAX_VALUE_BYTES, SHM_CACHE_PROBE_STEPS, SharedCacheStats, VAL_FLAG_ARENA,
};
use super::{ArenaLockGuard, SharedCache};
use crate::broker::{
    BrokerError, CHAN_MAX_PAYLOAD_BYTES, CLOCK_REF_BIT, ShmLeaseTable, monotonic_now_ns,
};
use std::borrow::Cow;
use std::mem::MaybeUninit;
use std::sync::Arc;
use std::sync::atomic::Ordering;

fn parse_strict_i64_bytes(raw: &[u8]) -> Result<i64, BrokerError> {
    let decoded = std::str::from_utf8(raw)
        .map_err(|_| BrokerError::InvalidValue("cache value is not valid UTF-8 integer bytes"))?;
    if !decoded.is_ascii() {
        return Err(BrokerError::InvalidValue(
            "cache value is not a valid integer",
        ));
    }
    let text = decoded.trim_ascii();
    if text.is_empty() {
        return Err(BrokerError::InvalidValue(
            "cache value is not a valid integer",
        ));
    }
    text.parse::<i64>()
        .map_err(|_| BrokerError::InvalidValue("cache value is not a valid integer"))
}

impl SharedCache {
    pub fn attach_lease_table(&self, table: Arc<ShmLeaseTable>) {
        if let Ok(mut guard) = self.lease_table.write() {
            self.last_channel_dropped
                .store(table.channel_total_dropped(), Ordering::Release);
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

    #[inline]
    fn publish_invalidation_with_table(table: Option<&Arc<ShmLeaseTable>>, payload: &[u8]) {
        if let Some(table) = table {
            let _ = table.publish_channel(b"vtb:cache:inv", payload, 0, None);
        }
    }

    pub fn drain_invalidations(&self, max_frames: usize) -> Vec<Vec<u8>> {
        if let Ok(guard) = self.lease_table.read()
            && let Some(table) = guard.as_ref()
        {
            let frames = table.drain_channel(b"vtb:cache:inv");
            let dropped = table.channel_total_dropped();
            let prev_dropped = self
                .last_channel_dropped
                .fetch_max(dropped, Ordering::AcqRel);
            if dropped > prev_dropped
                || frames.len() > max_frames
                || frames.len() >= crate::broker::DEFAULT_CHANNEL_CAPACITY as usize
            {
                return vec![Vec::new()];
            }
            return frames.into_iter().map(|f| f.payload).collect();
        }
        Vec::new()
    }

    fn lookup_with<R>(
        &self,
        key: &[u8],
        allow_arena: bool,
        spin_on_odd: bool,
        f: impl FnOnce(Cow<'_, [u8]>) -> R,
    ) -> Option<Option<R>> {
        const MAX_NONBLOCKING_RETRIES: u32 = 4;
        if key.is_empty() || key.len() > SHM_CACHE_MAX_KEY_BYTES {
            self.header().misses.fetch_add(1, Ordering::Relaxed);
            return Some(None);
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
            let mut retries = 0u32;

            loop {
                let seq1 = slot.seq.load(Ordering::Acquire);
                if seq1 == 0 {
                    hdr.misses.fetch_add(1, Ordering::Relaxed);
                    return Some(None);
                }
                if (seq1 & 1) != 0 {
                    if !spin_on_odd {
                        return None;
                    }
                    if !Self::backoff_odd_seq(seq1, &mut last_odd_seq, &mut stuck_spins) {
                        break;
                    }
                    continue;
                }
                let klen = slot.key_len.load(Ordering::Relaxed) as usize;
                if klen == 0 || klen > SHM_CACHE_MAX_KEY_BYTES {
                    if Self::seqlock_unchanged(slot, seq1) {
                        break;
                    }
                    retries = retries.saturating_add(1);
                    if !spin_on_odd && retries >= MAX_NONBLOCKING_RETRIES {
                        return None;
                    }
                    std::hint::spin_loop();
                    continue;
                }
                let slot_hash = slot.key_hash.load(Ordering::Relaxed);
                if slot_hash != hash || klen != key.len() {
                    if Self::seqlock_unchanged(slot, seq1) {
                        break;
                    }
                    retries = retries.saturating_add(1);
                    if !spin_on_odd && retries >= MAX_NONBLOCKING_RETRIES {
                        return None;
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
                    if Self::seqlock_unchanged(slot, seq1) {
                        break;
                    }
                    retries = retries.saturating_add(1);
                    if !spin_on_odd && retries >= MAX_NONBLOCKING_RETRIES {
                        return None;
                    }
                    std::hint::spin_loop();
                    continue;
                }

                let mut key_words = [MaybeUninit::<u64>::uninit(); 16];
                let num_kwords = klen.div_ceil(8);
                for (i, w) in key_words.iter_mut().enumerate().take(num_kwords) {
                    w.write(slot.key[i].load(Ordering::Relaxed));
                }

                let expired = exp > 0 && now >= exp;

                if !is_arena {
                    let mut val_words = [MaybeUninit::<u64>::uninit(); 107];
                    if !expired {
                        let num_vwords = vlen.div_ceil(8);
                        for (i, w) in val_words.iter_mut().enumerate().take(num_vwords) {
                            w.write(slot.value[i].load(Ordering::Relaxed));
                        }
                    }

                    if !Self::seqlock_unchanged(slot, seq1) {
                        retries = retries.saturating_add(1);
                        if !spin_on_odd && retries >= MAX_NONBLOCKING_RETRIES {
                            return None;
                        }
                        std::hint::spin_loop();
                        continue;
                    }

                    // SAFETY: `klen <= SHM_CACHE_MAX_KEY_BYTES` and the first `klen.div_ceil(8)`
                    // words of `key_words` were initialized above.
                    if !unsafe { Self::uninit_key_words_eq(&key_words, klen, key) } {
                        break;
                    }
                    if expired {
                        hdr.expirations.fetch_add(1, Ordering::Relaxed);
                        hdr.misses.fetch_add(1, Ordering::Relaxed);
                        return Some(None);
                    }
                    if (flags & CLOCK_REF_BIT) == 0 {
                        slot.clock_and_flags
                            .fetch_or(CLOCK_REF_BIT, Ordering::Relaxed);
                    }
                    hdr.hits.fetch_add(1, Ordering::Relaxed);
                    // SAFETY: `vlen <= SHM_CACHE_MAX_VALUE_BYTES` (856) == `size_of_val(&val_words)`,
                    // and the first `vlen.div_ceil(8)` words (`>= vlen` bytes) were initialized above.
                    let val_bytes = unsafe {
                        std::slice::from_raw_parts(val_words.as_ptr().cast::<u8>(), vlen)
                    };
                    return Some(Some(f(Cow::Borrowed(val_bytes))));
                }

                let ticket = slot.value[0].load(Ordering::Relaxed);
                let digest = slot.value[1].load(Ordering::Relaxed);
                if !Self::seqlock_unchanged(slot, seq1) {
                    retries = retries.saturating_add(1);
                    if !spin_on_odd && retries >= MAX_NONBLOCKING_RETRIES {
                        return None;
                    }
                    std::hint::spin_loop();
                    continue;
                }
                // SAFETY: `klen <= SHM_CACHE_MAX_KEY_BYTES` and the first `klen.div_ceil(8)`
                // words of `key_words` were initialized above.
                if !unsafe { Self::uninit_key_words_eq(&key_words, klen, key) } {
                    break;
                }
                if expired {
                    hdr.expirations.fetch_add(1, Ordering::Relaxed);
                    hdr.misses.fetch_add(1, Ordering::Relaxed);
                    return Some(None);
                }
                if !self.is_arena_entry_live(ticket, vlen) {
                    hdr.misses.fetch_add(1, Ordering::Relaxed);
                    return Some(None);
                }
                if !allow_arena {
                    return None;
                }

                let num_vwords = vlen.div_ceil(8);
                let mut out = Vec::with_capacity(num_vwords * 8);
                let byte_off = (ticket & 0xFFFF_FFFF) as usize;
                let word_off = byte_off / 8;
                for i in 0..num_vwords {
                    // SAFETY: `is_arena_entry_live` verified `(ticket & 0xFFFF_FFFF) + num_vwords * 8 <= self.arena_size`
                    // and `self.arena` points to `self.arena_size / 8` atomic words inside the validated region.
                    let word = unsafe { (*self.arena.add(word_off + i)).load(Ordering::Relaxed) };
                    out.extend_from_slice(&word.to_ne_bytes());
                }
                out.truncate(vlen);

                if !Self::seqlock_unchanged(slot, seq1) {
                    retries = retries.saturating_add(1);
                    if !spin_on_odd && retries >= MAX_NONBLOCKING_RETRIES {
                        return None;
                    }
                    std::hint::spin_loop();
                    continue;
                }
                if Self::arena_payload_digest(ticket, &out) != digest {
                    hdr.misses.fetch_add(1, Ordering::Relaxed);
                    return Some(None);
                }

                if (flags & CLOCK_REF_BIT) == 0 {
                    slot.clock_and_flags
                        .fetch_or(CLOCK_REF_BIT, Ordering::Relaxed);
                }
                hdr.hits.fetch_add(1, Ordering::Relaxed);
                return Some(Some(f(Cow::Owned(out))));
            }
        }

        hdr.misses.fetch_add(1, Ordering::Relaxed);
        Some(None)
    }

    /// Look up an inline entry without yielding on odd-sequence contention, returning `None`
    /// (without updating hit/miss stats) on a live arena entry or a contended slot.
    pub fn try_get_inline_with<R>(
        &self,
        key: &[u8],
        f: impl FnOnce(&[u8]) -> R,
    ) -> Option<Option<R>> {
        self.lookup_with(key, false, false, |val| f(&val))
    }

    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.lookup_with(key, true, true, |val| val.into_owned())
            .flatten()
    }

    /// Insert or update an inline entry without blocking, yielding, or entering the overflow arena.
    ///
    /// Returns `None` when `value.len() > SHM_CACHE_MAX_VALUE_BYTES` or when any probed slot or
    /// lock is contended so callers can fall back to the full detached path.
    pub fn try_set_inline(&self, key: &[u8], value: &[u8], ttl_ns: Option<u64>) -> Option<bool> {
        if key.is_empty()
            || key.len() > SHM_CACHE_MAX_KEY_BYTES
            || value.len() > self.max_value_bytes
        {
            return Some(false);
        }
        if value.len() > SHM_CACHE_MAX_VALUE_BYTES {
            return None;
        }
        let inv_guard = match self.lease_table.try_read() {
            Ok(g) => g,
            Err(std::sync::TryLockError::WouldBlock) => return None,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
        };
        let hash = Self::compute_key_hash(key);
        let hdr = self.header();
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);
        let now = monotonic_now_ns();
        let expiry = ttl_ns.map(|ns| now.saturating_add(ns)).unwrap_or(0);
        let mut existing_match: Option<(usize, u64)> = None;
        let mut first_reusable: Option<(usize, u64)> = None;

        for step in 0..max_probes {
            let idx = (start_idx + step) & mask;
            let slot = self.slot(idx);
            match self.read_slot_snapshot_inner(slot, false) {
                CacheSlotSnapshot::Empty => {
                    first_reusable.get_or_insert((idx, 0));
                    break;
                }
                CacheSlotSnapshot::Tombstone { seq } => {
                    first_reusable.get_or_insert((idx, seq));
                }
                CacheSlotSnapshot::Busy => return None,
                CacheSlotSnapshot::Unreadable => {}
                CacheSlotSnapshot::Occupied {
                    seq,
                    key_hash,
                    expiry_ns,
                    key_len,
                    key_words,
                    val_len,
                    arena_ticket,
                    ..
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

        let (target_idx, expected_seq, is_eviction) =
            if let Some((idx, seq)) = existing_match.or(first_reusable) {
                (idx, seq, false)
            } else {
                let chosen = self.select_clock_victim(start_idx, max_probes, mask)?;
                let seq = self.slot(chosen).seq.load(Ordering::Acquire);
                if (seq & 1) != 0 {
                    return None;
                }
                (chosen, seq, true)
            };

        let slot = self.slot(target_idx);
        let odd_seq = expected_seq.wrapping_add(1);
        slot.seq
            .compare_exchange(expected_seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
            .ok()?;
        Self::write_entry_locked(slot, odd_seq, hash, key, value, expiry);
        if is_eviction {
            hdr.evictions.fetch_add(1, Ordering::Relaxed);
        }
        hdr.sets.fetch_add(1, Ordering::Relaxed);
        Self::publish_invalidation_with_table(inv_guard.as_ref(), key);
        Some(true)
    }

    pub fn set(&self, key: &[u8], value: &[u8], ttl_ns: Option<u64>) -> bool {
        if key.is_empty()
            || key.len() > SHM_CACHE_MAX_KEY_BYTES
            || value.len() > self.max_value_bytes
        {
            return false;
        }
        let hash = Self::compute_key_hash(key);
        let hdr = self.header();
        let use_arena = value.len() > SHM_CACHE_MAX_VALUE_BYTES;
        let _arena_guard = if use_arena {
            let Some(guard) = ArenaLockGuard::try_acquire(&hdr.arena_lock) else {
                return false;
            };
            Some(guard)
        } else {
            None
        };
        let prepared = if let Some(ref guard) = _arena_guard {
            let Some((entry, evicted_live)) =
                self.reserve_and_write_arena_locked(guard, value, Some((hash, key)))
            else {
                return false;
            };
            if evicted_live > 0 {
                hdr.evictions.fetch_add(evicted_live, Ordering::Relaxed);
            }
            Some(entry)
        } else {
            None
        };
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);

        let mut busy_retries = 0u32;

        for _attempt in 0..65_536 {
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
                        first_reusable.get_or_insert((idx, 0));
                        break;
                    }
                    CacheSlotSnapshot::Tombstone { seq } => {
                        first_reusable.get_or_insert((idx, seq));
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
                        ..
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

            let (target_idx, expected_seq, is_eviction) =
                if let Some((idx, seq)) = existing_match.or(first_reusable) {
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

    /// Delete `key` in one non-blocking attempt, returning `None` on odd-sequence or CAS contention.
    pub fn try_delete_inline(&self, key: &[u8]) -> Option<bool> {
        if key.is_empty() || key.len() > SHM_CACHE_MAX_KEY_BYTES {
            return Some(false);
        }
        let inv_guard = match self.lease_table.try_read() {
            Ok(g) => g,
            Err(std::sync::TryLockError::WouldBlock) => return None,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
        };
        let hash = Self::compute_key_hash(key);
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);
        let now = monotonic_now_ns();

        for step in 0..max_probes {
            let idx = (start_idx + step) & mask;
            let slot = self.slot(idx);
            match self.read_slot_snapshot_inner(slot, false) {
                CacheSlotSnapshot::Empty => return Some(false),
                CacheSlotSnapshot::Busy => return None,
                CacheSlotSnapshot::Tombstone { .. } | CacheSlotSnapshot::Unreadable => {}
                CacheSlotSnapshot::Occupied {
                    seq,
                    key_hash,
                    expiry_ns,
                    key_len,
                    key_words,
                    val_len,
                    arena_ticket,
                    ..
                } => {
                    if key_hash == hash && Self::key_words_eq(&key_words, key_len, key) {
                        let was_live = self.is_snapshot_live(expiry_ns, now, val_len, arena_ticket);
                        let odd_seq = seq.wrapping_add(1);
                        slot.seq
                            .compare_exchange(seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                            .ok()?;
                        Self::write_tombstone_locked(slot, odd_seq);
                        if was_live {
                            Self::publish_invalidation_with_table(inv_guard.as_ref(), key);
                        }
                        return Some(was_live);
                    }
                }
            }
        }
        Some(false)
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
                        ..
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

    /// Insert `key` if absent in one non-blocking inline attempt without entering the overflow arena.
    ///
    /// Returns `None` when `value.len() > SHM_CACHE_MAX_VALUE_BYTES` or on slot/lock contention.
    pub fn try_add_inline(
        &self,
        key: &[u8],
        value: &[u8],
        ttl_ns: Option<u64>,
        evict: bool,
    ) -> Option<bool> {
        if key.is_empty()
            || key.len() > SHM_CACHE_MAX_KEY_BYTES
            || value.len() > self.max_value_bytes
        {
            return Some(false);
        }
        if value.len() > SHM_CACHE_MAX_VALUE_BYTES {
            return None;
        }
        let inv_guard = match self.lease_table.try_read() {
            Ok(g) => g,
            Err(std::sync::TryLockError::WouldBlock) => return None,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
        };
        let hash = Self::compute_key_hash(key);
        let hdr = self.header();
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);
        let now = monotonic_now_ns();
        let expiry = ttl_ns.map(|ns| now.saturating_add(ns)).unwrap_or(0);
        let mut existing_expired: Option<(usize, u64)> = None;
        let mut first_reusable: Option<(usize, u64)> = None;

        for step in 0..max_probes {
            let idx = (start_idx + step) & mask;
            let slot = self.slot(idx);
            match self.read_slot_snapshot_inner(slot, false) {
                CacheSlotSnapshot::Empty => {
                    first_reusable.get_or_insert((idx, 0));
                    break;
                }
                CacheSlotSnapshot::Tombstone { seq } => {
                    first_reusable.get_or_insert((idx, seq));
                }
                CacheSlotSnapshot::Busy => return None,
                CacheSlotSnapshot::Unreadable => {}
                CacheSlotSnapshot::Occupied {
                    seq,
                    key_hash,
                    expiry_ns,
                    key_len,
                    key_words,
                    val_len,
                    arena_ticket,
                    ..
                } => {
                    let live = self.is_snapshot_live(expiry_ns, now, val_len, arena_ticket);
                    if key_hash == hash && Self::key_words_eq(&key_words, key_len, key) {
                        if live {
                            return Some(false);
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

        let (target_idx, expected_seq, is_eviction) =
            if let Some((idx, seq)) = existing_expired.or(first_reusable) {
                (idx, seq, false)
            } else if !evict {
                return Some(false);
            } else {
                let chosen = self.select_clock_victim(start_idx, max_probes, mask)?;
                let seq = self.slot(chosen).seq.load(Ordering::Acquire);
                if (seq & 1) != 0 {
                    return None;
                }
                (chosen, seq, true)
            };

        let slot = self.slot(target_idx);
        let odd_seq = expected_seq.wrapping_add(1);
        slot.seq
            .compare_exchange(expected_seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
            .ok()?;
        Self::write_entry_locked(slot, odd_seq, hash, key, value, expiry);
        if is_eviction {
            hdr.evictions.fetch_add(1, Ordering::Relaxed);
        }
        hdr.sets.fetch_add(1, Ordering::Relaxed);
        Self::publish_invalidation_with_table(inv_guard.as_ref(), key);
        Some(true)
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
        let mut _arena_guard: Option<ArenaLockGuard<'_>> = None;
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
                        first_reusable.get_or_insert((idx, 0));
                        break;
                    }
                    CacheSlotSnapshot::Tombstone { seq } => {
                        first_reusable.get_or_insert((idx, seq));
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
                        ..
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

            let (target_idx, expected_seq, is_eviction) =
                if let Some((idx, seq)) = existing_expired.or(first_reusable) {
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

            if use_arena && prepared.is_none() {
                if _arena_guard.is_none() {
                    let Some(guard) = ArenaLockGuard::try_acquire(&hdr.arena_lock) else {
                        return false;
                    };
                    _arena_guard = Some(guard);
                    // Re-scan under `arena_lock` so a concurrent winner is observed before evicting.
                    continue;
                }
                let guard = _arena_guard.as_ref().expect("arena lock acquired");
                let Some((next_entry, evicted_live)) =
                    self.reserve_and_write_arena_inner(guard, value, None, evict)
                else {
                    return false;
                };
                if evicted_live > 0 {
                    hdr.evictions.fetch_add(evicted_live, Ordering::Relaxed);
                }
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
        self.has_key_inner(key, true).unwrap_or(false)
    }

    /// Report whether `key` holds a live entry without yielding on odd-sequence contention.
    ///
    /// Returns `None` without updating `hits` or `misses` when a probed slot is contended.
    pub fn try_has_key(&self, key: &[u8]) -> Option<bool> {
        self.has_key_inner(key, false)
    }

    fn has_key_inner(&self, key: &[u8], spin_on_odd: bool) -> Option<bool> {
        let hdr = self.header();
        if key.is_empty() || key.len() > SHM_CACHE_MAX_KEY_BYTES {
            hdr.misses.fetch_add(1, Ordering::Relaxed);
            return Some(false);
        }
        let hash = Self::compute_key_hash(key);
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let now = monotonic_now_ns();

        for step in 0..SHM_CACHE_PROBE_STEPS.min(cap) {
            let slot = self.slot((start_idx + step) & mask);
            match self.read_slot_snapshot_inner(slot, spin_on_odd) {
                CacheSlotSnapshot::Empty => break,
                CacheSlotSnapshot::Busy => {
                    if !spin_on_odd {
                        return None;
                    }
                }
                CacheSlotSnapshot::Tombstone { .. } | CacheSlotSnapshot::Unreadable => {}
                CacheSlotSnapshot::Occupied {
                    key_hash,
                    expiry_ns,
                    key_len,
                    key_words,
                    val_len,
                    arena_ticket,
                    clock_and_flags,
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
                    if (clock_and_flags & CLOCK_REF_BIT) == 0 {
                        slot.clock_and_flags
                            .fetch_or(CLOCK_REF_BIT, Ordering::Relaxed);
                    }
                    hdr.hits.fetch_add(1, Ordering::Relaxed);
                    return Some(true);
                }
            }
        }

        hdr.misses.fetch_add(1, Ordering::Relaxed);
        Some(false)
    }

    /// Refresh `key`'s TTL in one non-blocking attempt, returning `None` on contention.
    pub fn try_touch_inline(&self, key: &[u8], ttl_ns: Option<u64>) -> Option<bool> {
        if key.is_empty() || key.len() > SHM_CACHE_MAX_KEY_BYTES {
            return Some(false);
        }
        let hash = Self::compute_key_hash(key);
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);
        let now = monotonic_now_ns();
        let new_expiry = ttl_ns.map(|ns| now.saturating_add(ns)).unwrap_or(0);

        for step in 0..max_probes {
            let idx = (start_idx + step) & mask;
            let slot = self.slot(idx);
            match self.read_slot_snapshot_inner(slot, false) {
                CacheSlotSnapshot::Empty => return Some(false),
                CacheSlotSnapshot::Busy => return None,
                CacheSlotSnapshot::Tombstone { .. } | CacheSlotSnapshot::Unreadable => {}
                CacheSlotSnapshot::Occupied {
                    seq,
                    key_hash,
                    expiry_ns,
                    key_len,
                    key_words,
                    val_len,
                    arena_ticket,
                    ..
                } => {
                    if key_hash == hash && Self::key_words_eq(&key_words, key_len, key) {
                        if !self.is_snapshot_live(expiry_ns, now, val_len, arena_ticket) {
                            return Some(false);
                        }
                        let odd_seq = seq.wrapping_add(1);
                        slot.seq
                            .compare_exchange(seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                            .ok()?;
                        std::sync::atomic::fence(Ordering::Release);
                        slot.expiry_ns.store(new_expiry, Ordering::Relaxed);
                        slot.clock_and_flags
                            .fetch_or(CLOCK_REF_BIT, Ordering::Relaxed);
                        Self::unlock_slot(slot, odd_seq);
                        return Some(true);
                    }
                }
            }
        }
        Some(false)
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
                        ..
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
                                std::sync::atomic::fence(Ordering::Release);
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

    /// Increment `key` in one non-blocking attempt, returning `None` on slot or lock contention.
    pub fn try_incr_inline(&self, key: &[u8], delta: i64) -> Option<Result<i64, BrokerError>> {
        if key.is_empty() || key.len() > SHM_CACHE_MAX_KEY_BYTES {
            return Some(Err(BrokerError::InvalidCapacity));
        }
        let inv_guard = match self.lease_table.try_read() {
            Ok(g) => g,
            Err(std::sync::TryLockError::WouldBlock) => return None,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
        };
        let hash = Self::compute_key_hash(key);
        let hdr = self.header();
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);
        let now = monotonic_now_ns();
        let mut existing_match: Option<(usize, u64)> = None;
        let mut first_reusable: Option<(usize, u64)> = None;

        for step in 0..max_probes {
            let idx = (start_idx + step) & mask;
            let slot = self.slot(idx);
            match self.read_slot_snapshot_inner(slot, false) {
                CacheSlotSnapshot::Empty => {
                    first_reusable.get_or_insert((idx, 0));
                    break;
                }
                CacheSlotSnapshot::Tombstone { seq } => {
                    first_reusable.get_or_insert((idx, seq));
                }
                CacheSlotSnapshot::Busy => return None,
                CacheSlotSnapshot::Unreadable => {}
                CacheSlotSnapshot::Occupied {
                    seq,
                    key_hash,
                    expiry_ns,
                    key_len,
                    key_words,
                    val_len,
                    arena_ticket,
                    ..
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

        if let Some((idx, expected_seq)) = existing_match {
            let slot = self.slot(idx);
            let odd_seq = expected_seq.wrapping_add(1);
            slot.seq
                .compare_exchange(expected_seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                .ok()?;
            let exp = slot.expiry_ns.load(Ordering::Relaxed);
            let flags = slot.clock_and_flags.load(Ordering::Relaxed);
            let is_arena = (flags & VAL_FLAG_ARENA) != 0;
            let vlen = slot.val_len.load(Ordering::Relaxed) as usize;
            let arena_ticket = is_arena.then(|| slot.value[0].load(Ordering::Relaxed));
            let live = self.is_snapshot_live(exp, now, vlen, arena_ticket);
            let (new_val, preserved_expiry) = if live {
                let cur = if !is_arena && vlen <= SHM_CACHE_MAX_VALUE_BYTES {
                    let mut val_words = [MaybeUninit::<u64>::uninit(); 107];
                    let num_vwords = vlen.div_ceil(8);
                    for (i, w) in val_words.iter_mut().enumerate().take(num_vwords) {
                        w.write(slot.value[i].load(Ordering::Relaxed));
                    }
                    // SAFETY: `vlen <= SHM_CACHE_MAX_VALUE_BYTES` (856) == `size_of_val(&val_words)`,
                    // and the first `vlen.div_ceil(8)` words (`>= vlen` bytes) were initialized above.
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
            Self::publish_invalidation_with_table(inv_guard.as_ref(), key);
            return Some(Ok(new_val));
        }

        let (target_idx, expected_seq, is_eviction) = if let Some((idx, seq)) = first_reusable {
            (idx, seq, false)
        } else {
            let chosen = self.select_clock_victim(start_idx, max_probes, mask)?;
            let seq = self.slot(chosen).seq.load(Ordering::Acquire);
            if (seq & 1) != 0 {
                return None;
            }
            (chosen, seq, true)
        };

        let slot = self.slot(target_idx);
        let odd_seq = expected_seq.wrapping_add(1);
        slot.seq
            .compare_exchange(expected_seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
            .ok()?;
        let encoded = delta.to_string();
        Self::write_entry_locked(slot, odd_seq, hash, key, encoded.as_bytes(), 0);
        if is_eviction {
            hdr.evictions.fetch_add(1, Ordering::Relaxed);
        }
        hdr.sets.fetch_add(1, Ordering::Relaxed);
        Self::publish_invalidation_with_table(inv_guard.as_ref(), key);
        Some(Ok(delta))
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
                        first_reusable.get_or_insert((idx, 0));
                        break;
                    }
                    CacheSlotSnapshot::Tombstone { seq } => {
                        first_reusable.get_or_insert((idx, seq));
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
                        ..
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
                            let mut val_words = [MaybeUninit::<u64>::uninit(); 107];
                            let num_vwords = vlen.div_ceil(8);
                            for (i, w) in val_words.iter_mut().enumerate().take(num_vwords) {
                                w.write(slot.value[i].load(Ordering::Relaxed));
                            }
                            // SAFETY: `vlen <= SHM_CACHE_MAX_VALUE_BYTES` (856) == `size_of_val(&val_words)`,
                            // and the first `vlen.div_ceil(8)` words (`>= vlen` bytes) were initialized above.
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

    /// Atomically increment an existing live inline integer entry in one non-blocking attempt.
    ///
    /// Returns `None` on slot/lock contention or when the existing entry resides in the overflow arena.
    pub fn try_incr_existing_inline(
        &self,
        key: &[u8],
        delta: i64,
    ) -> Option<Result<Option<i64>, BrokerError>> {
        if key.is_empty() || key.len() > SHM_CACHE_MAX_KEY_BYTES {
            return Some(Ok(None));
        }
        let inv_guard = match self.lease_table.try_read() {
            Ok(g) => g,
            Err(std::sync::TryLockError::WouldBlock) => return None,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
        };
        let hash = Self::compute_key_hash(key);
        let hdr = self.header();
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);
        let mut existing_match: Option<(usize, u64)> = None;

        for step in 0..max_probes {
            let idx = (start_idx + step) & mask;
            let slot = self.slot(idx);
            match self.read_slot_snapshot_inner(slot, false) {
                CacheSlotSnapshot::Empty => break,
                CacheSlotSnapshot::Busy => return None,
                CacheSlotSnapshot::Tombstone { .. } | CacheSlotSnapshot::Unreadable => {}
                CacheSlotSnapshot::Occupied {
                    seq,
                    key_hash,
                    key_len,
                    key_words,
                    arena_ticket,
                    ..
                } => {
                    if key_hash == hash && Self::key_words_eq(&key_words, key_len, key) {
                        if arena_ticket.is_some() {
                            return None;
                        }
                        existing_match = Some((idx, seq));
                        break;
                    }
                }
            }
        }

        let Some((idx, expected_seq)) = existing_match else {
            return Some(Ok(None));
        };
        let slot = self.slot(idx);
        let odd_seq = expected_seq.wrapping_add(1);
        slot.seq
            .compare_exchange(expected_seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
            .ok()?;

        let now = monotonic_now_ns();
        let exp = slot.expiry_ns.load(Ordering::Relaxed);
        let flags = slot.clock_and_flags.load(Ordering::Relaxed);
        let is_arena = (flags & VAL_FLAG_ARENA) != 0;
        if is_arena {
            Self::unlock_slot(slot, odd_seq);
            return None;
        }
        let vlen = slot.val_len.load(Ordering::Relaxed) as usize;
        if !self.is_snapshot_live(exp, now, vlen, None) || vlen > SHM_CACHE_MAX_VALUE_BYTES {
            Self::unlock_slot(slot, odd_seq);
            return Some(Ok(None));
        }

        let mut val_words = [MaybeUninit::<u64>::uninit(); 107];
        let num_vwords = vlen.div_ceil(8);
        for (i, w) in val_words.iter_mut().enumerate().take(num_vwords) {
            w.write(slot.value[i].load(Ordering::Relaxed));
        }
        // SAFETY: `vlen <= SHM_CACHE_MAX_VALUE_BYTES` (856) == `size_of_val(&val_words)`,
        // and the first `vlen.div_ceil(8)` words (`>= vlen` bytes) were initialized above.
        let val_bytes =
            unsafe { std::slice::from_raw_parts(val_words.as_ptr().cast::<u8>(), vlen) };
        let cur = match parse_strict_i64_bytes(val_bytes) {
            Ok(val) => val,
            Err(err) => {
                Self::unlock_slot(slot, odd_seq);
                return Some(Err(err));
            }
        };
        if delta == 0 {
            Self::unlock_slot(slot, odd_seq);
            return Some(Ok(Some(cur)));
        }
        let Some(new_val) = cur.checked_add(delta) else {
            Self::unlock_slot(slot, odd_seq);
            return Some(Err(BrokerError::InvalidValue(
                "cache integer value is out of range",
            )));
        };
        let encoded = new_val.to_string();
        Self::write_entry_locked(slot, odd_seq, hash, key, encoded.as_bytes(), exp);
        hdr.sets.fetch_add(1, Ordering::Relaxed);
        Self::publish_invalidation_with_table(inv_guard.as_ref(), key);
        Some(Ok(Some(new_val)))
    }

    /// Atomically increment an existing live integer entry without creating missing keys.
    ///
    /// Returns `Ok(None)` when the key is empty, overlong, missing, or expired, and returns
    /// `Err(BrokerError::InvalidValue(_))` without modifying the entry or its `expiry_ns` when
    /// the stored value is not a valid signed base-10 ASCII 64-bit integer or overflows `i64`.
    pub fn incr_existing(&self, key: &[u8], delta: i64) -> Result<Option<i64>, BrokerError> {
        if key.is_empty() || key.len() > SHM_CACHE_MAX_KEY_BYTES {
            return Ok(None);
        }
        let hash = Self::compute_key_hash(key);
        let hdr = self.header();
        let cap = self.capacity;
        let mask = cap - 1;
        let start_idx = (hash as usize) & mask;
        let max_probes = SHM_CACHE_PROBE_STEPS.min(cap);

        let mut busy_retries = 0u32;

        for _attempt in 0..65_536 {
            let mut existing_match: Option<(usize, u64)> = None;
            let mut saw_busy = false;

            for step in 0..max_probes {
                let idx = (start_idx + step) & mask;
                let slot = self.slot(idx);
                match self.read_slot_snapshot(slot) {
                    CacheSlotSnapshot::Empty => break,
                    CacheSlotSnapshot::Tombstone { .. } | CacheSlotSnapshot::Unreadable => {}
                    CacheSlotSnapshot::Busy => {
                        saw_busy = true;
                    }
                    CacheSlotSnapshot::Occupied {
                        seq,
                        key_hash,
                        key_len,
                        key_words,
                        ..
                    } => {
                        if key_hash == hash && Self::key_words_eq(&key_words, key_len, key) {
                            existing_match = Some((idx, seq));
                            break;
                        }
                    }
                }
            }

            let Some((idx, expected_seq)) = existing_match else {
                if saw_busy {
                    busy_retries += 1;
                    if busy_retries > SHM_CACHE_MAX_BUSY_RETRIES {
                        return Err(BrokerError::PoolExhausted);
                    }
                    Self::backoff_busy_writer(busy_retries);
                    continue;
                }
                return Ok(None);
            };
            busy_retries = 0;

            let slot = self.slot(idx);
            let odd_seq = expected_seq.wrapping_add(1);
            if slot
                .seq
                .compare_exchange(expected_seq, odd_seq, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                std::hint::spin_loop();
                continue;
            }

            let now = monotonic_now_ns();
            let exp = slot.expiry_ns.load(Ordering::Relaxed);
            let flags = slot.clock_and_flags.load(Ordering::Relaxed);
            let is_arena = (flags & VAL_FLAG_ARENA) != 0;
            let vlen = slot.val_len.load(Ordering::Relaxed) as usize;
            let arena_ticket = is_arena.then(|| slot.value[0].load(Ordering::Relaxed));
            if !self.is_snapshot_live(exp, now, vlen, arena_ticket) {
                Self::unlock_slot(slot, odd_seq);
                return Ok(None);
            }

            let parsed = if let Some(ticket) = arena_ticket {
                if vlen > self.max_value_bytes {
                    Self::unlock_slot(slot, odd_seq);
                    return Ok(None);
                }
                let digest = slot.value[1].load(Ordering::Relaxed);
                let num_vwords = vlen.div_ceil(8);
                let mut out = Vec::with_capacity(num_vwords * 8);
                let byte_off = (ticket & 0xFFFF_FFFF) as usize;
                let word_off = byte_off / 8;
                for i in 0..num_vwords {
                    // SAFETY: `is_snapshot_live` called `is_arena_entry_live`, which verified
                    // `self.arena` is non-null, `byte_off` is 8-byte aligned, and
                    // `byte_off + num_vwords * 8 <= self.arena_size`.
                    let word = unsafe { (*self.arena.add(word_off + i)).load(Ordering::Relaxed) };
                    out.extend_from_slice(&word.to_ne_bytes());
                }
                out.truncate(vlen);
                std::sync::atomic::fence(Ordering::Acquire);
                if Self::arena_payload_digest(ticket, &out) != digest {
                    Self::unlock_slot(slot, odd_seq);
                    return Ok(None);
                }
                parse_strict_i64_bytes(&out)
            } else if vlen <= SHM_CACHE_MAX_VALUE_BYTES {
                let mut val_words = [MaybeUninit::<u64>::uninit(); 107];
                let num_vwords = vlen.div_ceil(8);
                for (i, w) in val_words.iter_mut().enumerate().take(num_vwords) {
                    w.write(slot.value[i].load(Ordering::Relaxed));
                }
                // SAFETY: `vlen <= SHM_CACHE_MAX_VALUE_BYTES` (856) == `size_of_val(&val_words)`,
                // and the first `vlen.div_ceil(8)` words (`>= vlen` bytes) were initialized above.
                let val_bytes =
                    unsafe { std::slice::from_raw_parts(val_words.as_ptr().cast::<u8>(), vlen) };
                parse_strict_i64_bytes(val_bytes)
            } else {
                Self::unlock_slot(slot, odd_seq);
                return Ok(None);
            };

            let cur = match parsed {
                Ok(val) => val,
                Err(err) => {
                    Self::unlock_slot(slot, odd_seq);
                    return Err(err);
                }
            };
            if delta == 0 {
                Self::unlock_slot(slot, odd_seq);
                return Ok(Some(cur));
            }
            let Some(new_val) = cur.checked_add(delta) else {
                Self::unlock_slot(slot, odd_seq);
                return Err(BrokerError::InvalidValue(
                    "cache integer value is out of range",
                ));
            };
            let encoded = new_val.to_string();
            Self::write_entry_locked(slot, odd_seq, hash, key, encoded.as_bytes(), exp);
            hdr.sets.fetch_add(1, Ordering::Relaxed);
            self.publish_invalidation(key);
            return Ok(Some(new_val));
        }
        Err(BrokerError::PoolExhausted)
    }

    /// Decrement `key` in one non-blocking attempt, returning `None` on slot or lock contention.
    pub fn try_decr_inline(&self, key: &[u8], delta: i64) -> Option<Result<i64, BrokerError>> {
        self.try_incr_inline(key, delta.wrapping_neg())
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
        let max_prefix = CHAN_MAX_PAYLOAD_BYTES.saturating_sub(1);
        let prefix_len = prefix.len().min(max_prefix);
        let mut frame = [0u8; CHAN_MAX_PAYLOAD_BYTES];
        frame[0] = 0xFF;
        frame[1..=prefix_len].copy_from_slice(&prefix[..prefix_len]);
        self.publish_invalidation(&frame[..=prefix_len]);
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
}
