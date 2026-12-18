use super::ShmLeaseTable;
use crate::broker::{
    CHAN_MAX_LEASE_ID_BYTES, CHAN_MAX_NAME_BYTES, CHAN_MAX_PAYLOAD_BYTES, CHAN_SLOT_FREE,
    CHAN_SLOT_READY, CHAN_SLOT_WRITING, ChannelFrame, ShmChannelHeader, ShmChannelSlot,
    checked_aligned_section, monotonic_now_ns,
};
use std::sync::atomic::Ordering;

impl ShmLeaseTable {
    #[inline]
    pub(super) fn channel_header_and_slots(
        &self,
    ) -> Option<(&ShmChannelHeader, *const ShmChannelSlot, u32)> {
        let hdr = self.header();
        let cap = hdr.channel_capacity;
        let offset = usize::try_from(hdr.channel_offset).ok()?;
        if cap == 0 || offset == 0 {
            return None;
        }
        let slots_bytes = (cap as usize).checked_mul(std::mem::size_of::<ShmChannelSlot>())?;
        let section_bytes = std::mem::size_of::<ShmChannelHeader>()
            .checked_add(slots_bytes)
            .and_then(|raw| raw.checked_add(63))
            .map(|aligned| aligned & !63)?;
        let base = self.region.as_ptr() as *const u8;
        let region_len = self.region.len();
        let ch_hdr_ptr =
            checked_aligned_section::<ShmChannelHeader>(base, offset, section_bytes, region_len)
                .ok()?;
        let slots_offset = offset.checked_add(std::mem::size_of::<ShmChannelHeader>())?;
        let slots_ptr =
            checked_aligned_section::<ShmChannelSlot>(base, slots_offset, slots_bytes, region_len)
                .ok()?;
        // SAFETY: `ch_hdr_ptr` and `slots_ptr` were validated for bounds and alignment by `checked_aligned_section`.
        unsafe { Some((&*ch_hdr_ptr, slots_ptr as *const ShmChannelSlot, cap)) }
    }

    pub fn publish_channel(
        &self,
        channel: &[u8],
        payload: &[u8],
        timestamp_ns: u64,
        lease_id: Option<&[u8]>,
    ) -> bool {
        if channel.is_empty()
            || channel.len() > CHAN_MAX_NAME_BYTES
            || payload.len() > CHAN_MAX_PAYLOAD_BYTES
            || lease_id.is_some_and(|l| l.len() > CHAN_MAX_LEASE_ID_BYTES)
        {
            return false;
        }

        let Some((ch_hdr, slots_ptr, cap)) = self.channel_header_and_slots() else {
            return false;
        };

        let seq = ch_hdr.write_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let cap_usize = cap as usize;
        let start = ((seq as usize).wrapping_sub(1)) % cap_usize;

        let mut claimed_idx: Option<usize> = None;

        for offset in 0..cap_usize {
            let idx = (start + offset) % cap_usize;
            // SAFETY: `idx < cap_usize` and `slots_ptr` spans `cap_usize` `ShmChannelSlot` entries.
            let slot = unsafe { &*slots_ptr.add(idx) };
            if slot.state.load(Ordering::Acquire) == CHAN_SLOT_FREE
                && slot
                    .state
                    .compare_exchange(
                        CHAN_SLOT_FREE,
                        CHAN_SLOT_WRITING,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    )
                    .is_ok()
            {
                claimed_idx = Some(idx);
                break;
            }
        }

        if claimed_idx.is_none() {
            let mut oldest_idx = start;
            let mut oldest_seq = u64::MAX;
            for idx in 0..cap_usize {
                // SAFETY: `idx < cap_usize` and `slots_ptr` spans `cap_usize` `ShmChannelSlot` entries.
                let slot = unsafe { &*slots_ptr.add(idx) };
                if slot.state.load(Ordering::Acquire) == CHAN_SLOT_READY {
                    let s = slot.seq.load(Ordering::Relaxed);
                    if s < oldest_seq {
                        oldest_seq = s;
                        oldest_idx = idx;
                    }
                }
            }
            // SAFETY: `oldest_idx < cap_usize` and `slots_ptr` spans `cap_usize` `ShmChannelSlot` entries.
            let slot = unsafe { &*slots_ptr.add(oldest_idx) };
            if slot
                .state
                .compare_exchange(
                    CHAN_SLOT_READY,
                    CHAN_SLOT_WRITING,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                let evicted_len = slot.payload_len.load(Ordering::Relaxed) as usize;
                if evicted_len > 0 && evicted_len <= CHAN_MAX_PAYLOAD_BYTES {
                    let mut evicted_payload = [0u8; CHAN_MAX_PAYLOAD_BYTES];
                    for (i, chunk) in evicted_payload
                        .as_chunks_mut::<8>()
                        .0
                        .iter_mut()
                        .take(evicted_len.div_ceil(8))
                        .enumerate()
                    {
                        *chunk = slot.payload_words[i].load(Ordering::Relaxed).to_ne_bytes();
                    }
                    let evicted_slice = &evicted_payload[..evicted_len];
                    crate::ipc::unlink_shm_pubsub_overflow_frame(evicted_slice);
                    #[cfg(any(unix, windows))]
                    {
                        let evicted_ch_len = slot.channel_len.load(Ordering::Relaxed) as usize;
                        if evicted_ch_len == crate::bridge::SHM_DISCOVERY_CHANNEL.len() {
                            let mut ch_buf = [0u8; CHAN_MAX_NAME_BYTES];
                            for (i, chunk) in ch_buf
                                .as_chunks_mut::<8>()
                                .0
                                .iter_mut()
                                .take(evicted_ch_len.div_ceil(8))
                                .enumerate()
                            {
                                *chunk =
                                    slot.channel_words[i].load(Ordering::Relaxed).to_ne_bytes();
                            }
                            if &ch_buf[..evicted_ch_len] == crate::bridge::SHM_DISCOVERY_CHANNEL
                                && let Some(crate::bridge::ShmDiscoveryFrame::PublishOverflow {
                                    shm_name,
                                    ..
                                }) = crate::bridge::decode_shm_discovery_event(evicted_slice)
                            {
                                let _ = crate::shm::shm_unlink_named(&shm_name);
                            }
                        }
                    }
                }
                ch_hdr.total_dropped.fetch_add(1, Ordering::Relaxed);
                claimed_idx = Some(oldest_idx);
            }
        }

        let Some(idx) = claimed_idx else {
            return false;
        };

        // SAFETY: `idx < cap_usize` and `slots_ptr` spans `cap_usize` `ShmChannelSlot` entries.
        let slot = unsafe { &*slots_ptr.add(idx) };
        let ts = if timestamp_ns > 0 {
            timestamp_ns
        } else {
            monotonic_now_ns()
        };

        let mut ch_buf = [0u8; CHAN_MAX_NAME_BYTES];
        ch_buf[..channel.len()].copy_from_slice(channel);
        for (i, chunk) in ch_buf
            .as_chunks::<8>()
            .0
            .iter()
            .take(channel.len().div_ceil(8))
            .enumerate()
        {
            slot.channel_words[i].store(u64::from_ne_bytes(*chunk), Ordering::Relaxed);
        }

        let lid_len = if let Some(lid) = lease_id {
            let mut lid_buf = [0u8; CHAN_MAX_LEASE_ID_BYTES];
            lid_buf[..lid.len()].copy_from_slice(lid);
            for (i, chunk) in lid_buf
                .as_chunks::<8>()
                .0
                .iter()
                .take(lid.len().div_ceil(8))
                .enumerate()
            {
                slot.lease_id_words[i].store(u64::from_ne_bytes(*chunk), Ordering::Relaxed);
            }
            lid.len() as u16
        } else {
            0
        };

        if !payload.is_empty() {
            let mut pay_buf = [0u8; CHAN_MAX_PAYLOAD_BYTES];
            pay_buf[..payload.len()].copy_from_slice(payload);
            for (i, chunk) in pay_buf
                .as_chunks::<8>()
                .0
                .iter()
                .take(payload.len().div_ceil(8))
                .enumerate()
            {
                slot.payload_words[i].store(u64::from_ne_bytes(*chunk), Ordering::Relaxed);
            }
        }

        slot.channel_len
            .store(channel.len() as u16, Ordering::Relaxed);
        slot.payload_len
            .store(payload.len() as u16, Ordering::Relaxed);
        slot.lease_id_len.store(lid_len, Ordering::Relaxed);
        slot.timestamp_ns.store(ts, Ordering::Relaxed);
        slot.seq.store(seq, Ordering::Relaxed);

        slot.state.store(CHAN_SLOT_READY, Ordering::Release);
        ch_hdr.total_published.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// Return the cumulative count of unread channel frames overwritten due to ring overflow.
    pub fn channel_total_dropped(&self) -> u64 {
        self.channel_header_and_slots().map_or(0, |(ch_hdr, _, _)| {
            ch_hdr.total_dropped.load(Ordering::Acquire)
        })
    }

    pub fn drain_channel(&self, channel: &[u8]) -> Vec<ChannelFrame> {
        let Some((ch_hdr, slots_ptr, cap)) = self.channel_header_and_slots() else {
            return Vec::new();
        };

        let mut collected: Vec<(u64, ChannelFrame)> = Vec::new();

        for idx in 0..cap as usize {
            // SAFETY: `idx < cap as usize` and `slots_ptr` spans `cap` `ShmChannelSlot` entries.
            let slot = unsafe { &*slots_ptr.add(idx) };
            if slot.state.load(Ordering::Acquire) != CHAN_SLOT_READY {
                continue;
            }
            let ch_len = slot.channel_len.load(Ordering::Relaxed) as usize;
            if ch_len != channel.len() || ch_len > CHAN_MAX_NAME_BYTES {
                continue;
            }

            if slot
                .state
                .compare_exchange(
                    CHAN_SLOT_READY,
                    CHAN_SLOT_WRITING,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_err()
            {
                continue;
            }

            let ch_len2 = slot.channel_len.load(Ordering::Relaxed) as usize;
            if ch_len2 != channel.len() || ch_len2 > CHAN_MAX_NAME_BYTES {
                slot.state.store(CHAN_SLOT_READY, Ordering::Release);
                continue;
            }

            let mut ch_words = [0u64; 8];
            for (i, word) in ch_words.iter_mut().enumerate().take(ch_len2.div_ceil(8)) {
                *word = slot.channel_words[i].load(Ordering::Relaxed);
            }
            // SAFETY: `ch_len2 <= CHAN_MAX_NAME_BYTES` (64) == `size_of_val(&ch_words)`.
            let ch_slice =
                unsafe { std::slice::from_raw_parts(ch_words.as_ptr() as *const u8, ch_len2) };
            if ch_slice != channel {
                slot.state.store(CHAN_SLOT_READY, Ordering::Release);
                continue;
            }

            let pay_len =
                (slot.payload_len.load(Ordering::Relaxed) as usize).min(CHAN_MAX_PAYLOAD_BYTES);
            let mut pay_words = [0u64; 32];
            for (i, word) in pay_words.iter_mut().enumerate().take(pay_len.div_ceil(8)) {
                *word = slot.payload_words[i].load(Ordering::Relaxed);
            }
            // SAFETY: `pay_len <= CHAN_MAX_PAYLOAD_BYTES` (256) == `size_of_val(&pay_words)`.
            let payload_vec = unsafe {
                std::slice::from_raw_parts(pay_words.as_ptr() as *const u8, pay_len).to_vec()
            };

            let lid_len =
                (slot.lease_id_len.load(Ordering::Relaxed) as usize).min(CHAN_MAX_LEASE_ID_BYTES);
            let lease_id = if lid_len > 0 {
                let mut lid_words = [0u64; 4];
                for (i, word) in lid_words.iter_mut().enumerate().take(lid_len.div_ceil(8)) {
                    *word = slot.lease_id_words[i].load(Ordering::Relaxed);
                }
                // SAFETY: `lid_len <= CHAN_MAX_LEASE_ID_BYTES` (32) == `size_of_val(&lid_words)`.
                Some(unsafe {
                    std::slice::from_raw_parts(lid_words.as_ptr() as *const u8, lid_len).to_vec()
                })
            } else {
                None
            };

            let ts = slot.timestamp_ns.load(Ordering::Relaxed);
            let seq = slot.seq.load(Ordering::Relaxed);

            slot.state.store(CHAN_SLOT_FREE, Ordering::Release);
            ch_hdr.total_drained.fetch_add(1, Ordering::Relaxed);

            collected.push((
                seq,
                ChannelFrame {
                    channel: channel.to_vec(),
                    payload: payload_vec,
                    timestamp_ns: ts,
                    lease_id,
                },
            ));
        }

        collected.sort_unstable_by_key(|(seq, _)| *seq);
        collected.into_iter().map(|(_, f)| f).collect()
    }

    pub fn drain_all_channels(&self) -> Vec<ChannelFrame> {
        let Some((ch_hdr, slots_ptr, cap)) = self.channel_header_and_slots() else {
            return Vec::new();
        };

        let mut collected: Vec<(u64, ChannelFrame)> = Vec::new();

        for idx in 0..cap as usize {
            // SAFETY: `idx < cap as usize` and `slots_ptr` spans `cap` `ShmChannelSlot` entries.
            let slot = unsafe { &*slots_ptr.add(idx) };
            if slot.state.load(Ordering::Acquire) != CHAN_SLOT_READY {
                continue;
            }
            if slot
                .state
                .compare_exchange(
                    CHAN_SLOT_READY,
                    CHAN_SLOT_WRITING,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_err()
            {
                continue;
            }

            let ch_len =
                (slot.channel_len.load(Ordering::Relaxed) as usize).min(CHAN_MAX_NAME_BYTES);
            let mut ch_words = [0u64; 8];
            for (i, word) in ch_words.iter_mut().enumerate().take(ch_len.div_ceil(8)) {
                *word = slot.channel_words[i].load(Ordering::Relaxed);
            }
            // SAFETY: `ch_len <= CHAN_MAX_NAME_BYTES` (64) == `size_of_val(&ch_words)`.
            let channel_vec = unsafe {
                std::slice::from_raw_parts(ch_words.as_ptr() as *const u8, ch_len).to_vec()
            };

            let pay_len =
                (slot.payload_len.load(Ordering::Relaxed) as usize).min(CHAN_MAX_PAYLOAD_BYTES);
            let mut pay_words = [0u64; 32];
            for (i, word) in pay_words.iter_mut().enumerate().take(pay_len.div_ceil(8)) {
                *word = slot.payload_words[i].load(Ordering::Relaxed);
            }
            // SAFETY: `pay_len <= CHAN_MAX_PAYLOAD_BYTES` (256) == `size_of_val(&pay_words)`.
            let payload_vec = unsafe {
                std::slice::from_raw_parts(pay_words.as_ptr() as *const u8, pay_len).to_vec()
            };

            let lid_len =
                (slot.lease_id_len.load(Ordering::Relaxed) as usize).min(CHAN_MAX_LEASE_ID_BYTES);
            let lease_id = if lid_len > 0 {
                let mut lid_words = [0u64; 4];
                for (i, word) in lid_words.iter_mut().enumerate().take(lid_len.div_ceil(8)) {
                    *word = slot.lease_id_words[i].load(Ordering::Relaxed);
                }
                // SAFETY: `lid_len <= CHAN_MAX_LEASE_ID_BYTES` (32) == `size_of_val(&lid_words)`.
                Some(unsafe {
                    std::slice::from_raw_parts(lid_words.as_ptr() as *const u8, lid_len).to_vec()
                })
            } else {
                None
            };

            let ts = slot.timestamp_ns.load(Ordering::Relaxed);
            let seq = slot.seq.load(Ordering::Relaxed);

            slot.state.store(CHAN_SLOT_FREE, Ordering::Release);
            ch_hdr.total_drained.fetch_add(1, Ordering::Relaxed);

            collected.push((
                seq,
                ChannelFrame {
                    channel: channel_vec,
                    payload: payload_vec,
                    timestamp_ns: ts,
                    lease_id,
                },
            ));
        }

        collected.sort_unstable_by_key(|(seq, _)| *seq);
        collected.into_iter().map(|(_, f)| f).collect()
    }
}
