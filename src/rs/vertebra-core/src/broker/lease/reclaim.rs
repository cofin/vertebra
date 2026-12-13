use super::ShmLeaseTable;
use crate::broker::{
    BrokerError, LeaseTableStats, MAX_POOL_PARTITIONS, NO_PARTITION, ReclaimedLease, ReleaseKind,
    SLOT_STATE_CLAIMING, SLOT_STATE_OVERFLOW, SLOT_STATE_PRIMARY, SLOT_STATE_QUARANTINED,
    SLOT_STATE_RECLAIMING, pack_state_pid, unpack_state_pid,
};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

impl ShmLeaseTable {
    pub fn reap_expired(&self, now_ns: u64) -> u32 {
        let total = self.total_capacity();
        let hdr = self.header();
        let mut reaped = 0u32;

        for idx in 0..total {
            let slot = self.slot(idx);
            let cur_gen = slot.generation.load(Ordering::Acquire);
            let raw = slot.state_and_pid.load(Ordering::Acquire);
            let (state, _) = unpack_state_pid(raw);

            if state == SLOT_STATE_PRIMARY || state == SLOT_STATE_OVERFLOW {
                let ttl = slot.ttl_ns.load(Ordering::Relaxed);
                let last_hb = slot.last_heartbeat_ns.load(Ordering::Acquire);
                if slot.generation.load(Ordering::Acquire) == cur_gen
                    && ttl > 0
                    && now_ns.saturating_sub(last_hb) > ttl
                    && self
                        .release_claimed_slot(
                            slot,
                            raw,
                            Some(cur_gen),
                            true,
                            &hdr.total_expired,
                            ReleaseKind::Expire,
                        )
                        .unwrap_or(false)
                {
                    reaped += 1;
                }
            }
        }

        if reaped > 0 {
            self.wake_waiters_seqcst();
        }

        reaped
    }

    /// Transition a leased slot into [`crate::broker::LeaseState::Quarantined`] while keeping its capacity
    /// admission reserved until [`Self::dispose_quarantined`] completes.
    pub fn quarantine(&self, slot_index: u32, generation: u64) -> Result<(), BrokerError> {
        let total = self.total_capacity();
        if slot_index >= total {
            return Err(BrokerError::LeaseNotFound);
        }
        let slot = self.slot(slot_index);
        for _ in 0..1024 {
            if slot.generation.load(Ordering::Acquire) != generation {
                return Err(BrokerError::GenerationMismatch);
            }
            let raw = slot.state_and_pid.load(Ordering::Acquire);
            let (state, pid) = unpack_state_pid(raw);
            if state == SLOT_STATE_CLAIMING || state == SLOT_STATE_RECLAIMING {
                std::hint::spin_loop();
                continue;
            }
            if state != SLOT_STATE_PRIMARY && state != SLOT_STATE_OVERFLOW {
                return Err(BrokerError::InvalidState);
            }
            if slot.generation.load(Ordering::Acquire) != generation {
                return Err(BrokerError::GenerationMismatch);
            }
            let claim_state_pid = pack_state_pid(SLOT_STATE_CLAIMING, pid);
            if slot
                .state_and_pid
                .compare_exchange(raw, claim_state_pid, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                if slot.generation.load(Ordering::Acquire) != generation {
                    return Err(BrokerError::GenerationMismatch);
                }
                let (cur_state, _) = unpack_state_pid(slot.state_and_pid.load(Ordering::Acquire));
                if cur_state == SLOT_STATE_CLAIMING || cur_state == SLOT_STATE_RECLAIMING {
                    std::hint::spin_loop();
                    continue;
                }
                return Err(BrokerError::InvalidState);
            }
            if slot.generation.load(Ordering::Acquire) != generation {
                let _ = slot.state_and_pid.compare_exchange(
                    claim_state_pid,
                    raw,
                    Ordering::Release,
                    Ordering::Relaxed,
                );
                return Err(BrokerError::GenerationMismatch);
            }
            let reclaiming_raw = pack_state_pid(SLOT_STATE_RECLAIMING, pid);
            if slot
                .state_and_pid
                .compare_exchange(
                    claim_state_pid,
                    reclaiming_raw,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
            {
                return Err(BrokerError::GenerationMismatch);
            }
            let hdr = self.header();
            hdr.total_quarantined.fetch_add(1, Ordering::Relaxed);
            let part_id = slot.partition_id.load(Ordering::Acquire);
            if part_id < MAX_POOL_PARTITIONS as u32 {
                let entry = &hdr.partitions[part_id as usize];
                entry.quarantined.fetch_add(1, Ordering::AcqRel);
                entry.total_quarantined.fetch_add(1, Ordering::Relaxed);
            }
            slot.state_and_pid
                .compare_exchange(
                    reclaiming_raw,
                    pack_state_pid(SLOT_STATE_QUARANTINED, pid),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .expect("exclusive SLOT_STATE_RECLAIMING ownership during quarantine");
            return Ok(());
        }
        if slot.generation.load(Ordering::Acquire) != generation {
            Err(BrokerError::GenerationMismatch)
        } else {
            Err(BrokerError::InvalidState)
        }
    }

    /// Dispose a quarantined slot, returning it to [`crate::broker::LeaseState::Free`] and waking waiters.
    pub fn dispose_quarantined(&self, slot_index: u32, generation: u64) -> Result<(), BrokerError> {
        let total = self.total_capacity();
        if slot_index >= total {
            return Err(BrokerError::LeaseNotFound);
        }
        let slot = self.slot(slot_index);
        let hdr = self.header();
        for _ in 0..1024 {
            if slot.generation.load(Ordering::Acquire) != generation {
                return Err(BrokerError::GenerationMismatch);
            }
            let raw = slot.state_and_pid.load(Ordering::Acquire);
            let (state, _) = unpack_state_pid(raw);
            if state == SLOT_STATE_CLAIMING || state == SLOT_STATE_RECLAIMING {
                std::hint::spin_loop();
                continue;
            }
            if state != SLOT_STATE_QUARANTINED {
                return Err(BrokerError::InvalidState);
            }
            if slot.generation.load(Ordering::Acquire) != generation {
                return Err(BrokerError::GenerationMismatch);
            }
            match self.release_claimed_slot(
                slot,
                raw,
                Some(generation),
                false,
                &hdr.total_disposed,
                ReleaseKind::DisposeQuarantined,
            ) {
                Ok(true) => {
                    self.wake_one_waiter_seqcst();
                    return Ok(());
                }
                Ok(false) => {
                    if slot.generation.load(Ordering::Acquire) != generation {
                        return Err(BrokerError::GenerationMismatch);
                    }
                    let (cur_state, _) =
                        unpack_state_pid(slot.state_and_pid.load(Ordering::Acquire));
                    if cur_state == SLOT_STATE_CLAIMING {
                        std::hint::spin_loop();
                        continue;
                    }
                    return Err(BrokerError::InvalidState);
                }
                Err(err) => return Err(err),
            }
        }
        if slot.generation.load(Ordering::Acquire) != generation {
            Err(BrokerError::GenerationMismatch)
        } else {
            Err(BrokerError::InvalidState)
        }
    }

    /// Count slots currently in [`crate::broker::LeaseState::Quarantined`].
    #[must_use]
    pub fn quarantined_count(&self) -> u32 {
        let total = self.total_capacity();
        let mut count = 0u32;
        for idx in 0..total {
            let (state, _) = unpack_state_pid(self.slot(idx).state_and_pid.load(Ordering::Acquire));
            if state == SLOT_STATE_QUARANTINED {
                count += 1;
            }
        }
        count
    }

    /// Transition every live slot held by `worker_pid` into [`crate::broker::LeaseState::Quarantined`] with bumped
    /// generation counters so `BrokerHost` can execute server-side `ROLLBACK` before disposal.
    pub fn reclaim_worker_leases(&self, worker_pid: u32) -> Vec<ReclaimedLease> {
        let total = self.total_capacity();
        let hdr = self.header();
        let mut reclaimed = Vec::new();
        let reaper_raw = pack_state_pid(SLOT_STATE_RECLAIMING, worker_pid);

        for idx in 0..total {
            let slot = self.slot(idx);
            let mut claim_deadline: Option<Instant> = None;
            loop {
                let raw = slot.state_and_pid.load(Ordering::Acquire);
                let (state, pid) = unpack_state_pid(raw);
                if pid != worker_pid {
                    break;
                }
                if state == SLOT_STATE_CLAIMING {
                    let deadline = *claim_deadline
                        .get_or_insert_with(|| Instant::now() + Duration::from_millis(20));
                    if Instant::now() < deadline {
                        std::thread::yield_now();
                        continue;
                    }
                    if slot
                        .state_and_pid
                        .compare_exchange(raw, reaper_raw, Ordering::AcqRel, Ordering::Acquire)
                        .is_err()
                    {
                        continue;
                    }
                    let next_gen = slot.generation.fetch_add(1, Ordering::AcqRel) + 1;
                    let part = slot.partition_id.load(Ordering::Acquire);
                    let pool_id = if part < MAX_POOL_PARTITIONS as u32 {
                        let entry = &hdr.partitions[part as usize];
                        entry.quarantined.fetch_add(1, Ordering::AcqRel);
                        entry.total_quarantined.fetch_add(1, Ordering::Relaxed);
                        entry.total_reclaimed.fetch_add(1, Ordering::Relaxed);
                        Some(part as u16)
                    } else {
                        None
                    };
                    hdr.total_quarantined.fetch_add(1, Ordering::Relaxed);
                    hdr.total_reclaimed.fetch_add(1, Ordering::Relaxed);
                    slot.state_and_pid
                        .compare_exchange(
                            reaper_raw,
                            pack_state_pid(SLOT_STATE_QUARANTINED, worker_pid),
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .expect(
                            "exclusive SLOT_STATE_RECLAIMING ownership in reclaim_worker_leases",
                        );
                    reclaimed.push(ReclaimedLease {
                        slot_index: idx,
                        generation: next_gen,
                        pool_id,
                    });
                    break;
                }
                if state != SLOT_STATE_PRIMARY && state != SLOT_STATE_OVERFLOW {
                    break;
                }
                if slot
                    .state_and_pid
                    .compare_exchange(raw, reaper_raw, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    let next_gen = slot.generation.fetch_add(1, Ordering::AcqRel) + 1;
                    let part = slot.partition_id.load(Ordering::Acquire);
                    let pool_id = if part < MAX_POOL_PARTITIONS as u32 {
                        let entry = &hdr.partitions[part as usize];
                        entry.quarantined.fetch_add(1, Ordering::AcqRel);
                        entry.total_quarantined.fetch_add(1, Ordering::Relaxed);
                        entry.total_reclaimed.fetch_add(1, Ordering::Relaxed);
                        Some(part as u16)
                    } else {
                        None
                    };
                    hdr.total_quarantined.fetch_add(1, Ordering::Relaxed);
                    hdr.total_reclaimed.fetch_add(1, Ordering::Relaxed);
                    slot.state_and_pid
                        .compare_exchange(
                            reaper_raw,
                            pack_state_pid(SLOT_STATE_QUARANTINED, worker_pid),
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .expect(
                            "exclusive SLOT_STATE_RECLAIMING ownership in reclaim_worker_leases",
                        );
                    reclaimed.push(ReclaimedLease {
                        slot_index: idx,
                        generation: next_gen,
                        pool_id,
                    });
                    break;
                }
            }
        }

        reclaimed
    }

    pub fn reclaim_worker(&self, worker_pid: u32) -> u32 {
        let total = self.total_capacity();
        let hdr = self.header();
        let mut reclaimed = 0u32;
        let reaper_raw = pack_state_pid(SLOT_STATE_RECLAIMING, worker_pid);

        for idx in 0..total {
            let slot = self.slot(idx);
            let mut claim_deadline: Option<Instant> = None;
            loop {
                let raw = slot.state_and_pid.load(Ordering::Acquire);
                let (state, pid) = unpack_state_pid(raw);
                if pid != worker_pid {
                    break;
                }
                if state == SLOT_STATE_CLAIMING {
                    let deadline = *claim_deadline
                        .get_or_insert_with(|| Instant::now() + Duration::from_millis(20));
                    if Instant::now() < deadline {
                        std::thread::yield_now();
                        continue;
                    }
                    if slot
                        .state_and_pid
                        .compare_exchange(raw, reaper_raw, Ordering::AcqRel, Ordering::Acquire)
                        .is_err()
                    {
                        continue;
                    }
                    let part_id = slot.partition_id.load(Ordering::Acquire);
                    slot.generation.fetch_add(1, Ordering::AcqRel);
                    slot.partition_id.store(NO_PARTITION, Ordering::Relaxed);
                    slot.state_and_pid
                        .compare_exchange(reaper_raw, 0, Ordering::AcqRel, Ordering::Acquire)
                        .expect("exclusive SLOT_STATE_RECLAIMING ownership in reclaim_worker");
                    hdr.active_leases.0.fetch_sub(1, Ordering::SeqCst);
                    if part_id < MAX_POOL_PARTITIONS as u32 {
                        let entry = &hdr.partitions[part_id as usize];
                        entry.active_leases.fetch_sub(1, Ordering::SeqCst);
                        entry.total_reclaimed.fetch_add(1, Ordering::Relaxed);
                    }
                    hdr.total_reclaimed.fetch_add(1, Ordering::Relaxed);
                    reclaimed += 1;
                    break;
                }
                if state != SLOT_STATE_PRIMARY && state != SLOT_STATE_OVERFLOW {
                    break;
                }
                if self
                    .release_claimed_slot(
                        slot,
                        raw,
                        None,
                        true,
                        &hdr.total_reclaimed,
                        ReleaseKind::Reclaim,
                    )
                    .unwrap_or(false)
                {
                    reclaimed += 1;
                    break;
                }
            }
        }

        if reclaimed > 0 {
            self.wake_waiters_seqcst();
        }

        reclaimed
    }

    pub fn active_leases_for_worker(&self, worker_pid: u32) -> Vec<(u16, u32, u64)> {
        let total = self.total_capacity();
        let mut active = Vec::new();

        for idx in 0..total {
            let slot = self.slot(idx);
            let raw = slot.state_and_pid.load(Ordering::Acquire);
            let (state, pid) = unpack_state_pid(raw);
            if (state == SLOT_STATE_PRIMARY || state == SLOT_STATE_OVERFLOW) && pid == worker_pid {
                let generation = slot.generation.load(Ordering::Acquire);
                let bind_hash = slot.bind_key_hash.load(Ordering::Relaxed);
                let pool_id = if bind_hash <= u16::MAX as u64 {
                    bind_hash as u16
                } else {
                    0u16
                };
                active.push((pool_id, idx, generation));
            }
        }

        active
    }

    pub fn stats(&self) -> LeaseTableStats {
        let hdr = self.header();
        let pool_sz = self.pool_size();
        let total = self.total_capacity();
        let mut primary_in_use = 0u32;
        let mut overflow_in_use = 0u32;
        let mut quarantined = 0u32;

        for idx in 0..total {
            let slot = self.slot(idx);
            let (state, _) = unpack_state_pid(slot.state_and_pid.load(Ordering::Relaxed));
            match state {
                SLOT_STATE_PRIMARY => primary_in_use += 1,
                SLOT_STATE_OVERFLOW => overflow_in_use += 1,
                SLOT_STATE_QUARANTINED => quarantined += 1,
                _ => {}
            }
        }

        LeaseTableStats {
            pool_size: pool_sz,
            max_overflow: self.max_overflow(),
            active_leases: hdr
                .active_leases
                .0
                .load(Ordering::Relaxed)
                .saturating_sub(quarantined),
            primary_in_use,
            overflow_in_use,
            waiting_threads: hdr.waiters.0.load(Ordering::Relaxed),
            total_acquired: hdr.total_acquired.load(Ordering::Relaxed),
            total_released: hdr.total_released.load(Ordering::Relaxed),
            total_expired: hdr.total_expired.load(Ordering::Relaxed),
            total_timeouts: hdr.total_timeouts.load(Ordering::Relaxed),
            total_reclaimed: hdr.total_reclaimed.load(Ordering::Relaxed),
            quarantined,
            total_quarantined: hdr.total_quarantined.load(Ordering::Relaxed),
            total_disposed: hdr.total_disposed.load(Ordering::Relaxed),
        }
    }
}
