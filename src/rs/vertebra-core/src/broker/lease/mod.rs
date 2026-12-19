mod channels;
mod reclaim;

#[cfg(any(unix, windows))]
use super::map_shm_error;
use crate::broker::{
    BROKER_ABI_VERSION, BROKER_MAGIC, BrokerError, DEFAULT_CHANNEL_CAPACITY,
    DEFAULT_POOL_PARTITIONS, LeaseGrant, LeaseSlot, MAX_BROKER_SLOTS, MAX_CONFIGURABLE_PARTITIONS,
    MAX_STATEMENT_CAPACITY, NO_PARTITION, PARTITION_EMPTY, PARTITION_INIT, PARTITION_READY,
    PartitionStats, PoolPartitionSpec, ReleaseKind, SLOT_STATE_CLAIMING, SLOT_STATE_FREE,
    SLOT_STATE_OVERFLOW, SLOT_STATE_PRIMARY, SLOT_STATE_QUARANTINED, SLOT_STATE_RECLAIMING,
    ShmChannelHeader, ShmChannelSlot, ShmLeaseHeader, ShmPartitionEntry, ShmStatementCache,
    ShmStatementHeader, WaitGuard, checked_aligned_section, monotonic_now_ns, next_lease_region_id,
    pack_state_pid, unpack_state_pid,
};
use crate::shm::ShmRegion;
#[cfg(any(unix, windows))]
use crate::shm::{NamedAttach, ShmError};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub struct ShmLeaseTable {
    region: Arc<ShmRegion>,
    header: *mut ShmLeaseHeader,
    partitions: *mut ShmPartitionEntry,
    max_partitions: u32,
    slots: *mut LeaseSlot,
    #[cfg(windows)]
    wake_sem: Option<crate::notify::WinNamedSemaphore>,
}

// SAFETY: All fields accessed via ShmLeaseHeader and LeaseSlot are atomic or immutable.
unsafe impl Send for ShmLeaseTable {}
// SAFETY: Shared references only perform atomic operations or read immutable header metadata.
unsafe impl Sync for ShmLeaseTable {}

impl ShmLeaseTable {
    pub fn validate_capacities(
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        require_stmts: bool,
    ) -> Result<u32, BrokerError> {
        if pool_size == 0
            || pool_size
                .checked_add(max_overflow)
                .is_none_or(|total| total > MAX_BROKER_SLOTS)
        {
            return Err(BrokerError::InvalidCapacity);
        }
        if stmt_capacity == 0 && !require_stmts {
            return Ok(0);
        }
        let base = stmt_capacity.max(4);
        if base > MAX_STATEMENT_CAPACITY {
            return Err(BrokerError::InvalidCapacity);
        }
        base.checked_next_power_of_two()
            .ok_or(BrokerError::InvalidCapacity)
    }

    pub fn validate_capacities_with_partitions(
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
        require_stmts: bool,
    ) -> Result<u32, BrokerError> {
        if max_partitions == 0 || max_partitions > MAX_CONFIGURABLE_PARTITIONS {
            return Err(BrokerError::InvalidCapacity);
        }
        Self::validate_capacities(pool_size, max_overflow, stmt_capacity, require_stmts)
    }

    const fn lease_section_size_with_partitions(
        pool_size: u32,
        max_overflow: u32,
        max_partitions: u32,
    ) -> usize {
        let total = (pool_size as usize).saturating_add(max_overflow as usize);
        let raw = std::mem::size_of::<ShmLeaseHeader>()
            .saturating_add(
                (max_partitions as usize).saturating_mul(std::mem::size_of::<ShmPartitionEntry>()),
            )
            .saturating_add(total.saturating_mul(std::mem::size_of::<LeaseSlot>()));
        raw.saturating_add(63) & !63
    }

    const fn channel_section_size(capacity: u32) -> usize {
        let raw = std::mem::size_of::<ShmChannelHeader>().saturating_add(
            (capacity as usize).saturating_mul(std::mem::size_of::<ShmChannelSlot>()),
        );
        raw.saturating_add(63) & !63
    }

    pub const fn required_size_with_partitions(
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
    ) -> usize {
        let base =
            Self::lease_section_size_with_partitions(pool_size, max_overflow, max_partitions)
                .saturating_add(Self::channel_section_size(DEFAULT_CHANNEL_CAPACITY));
        if stmt_capacity == 0 {
            base
        } else {
            base.saturating_add(ShmStatementCache::required_size(stmt_capacity))
        }
    }

    pub const fn required_size_with_config(
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
    ) -> usize {
        Self::required_size_with_partitions(pool_size, max_overflow, stmt_capacity, max_partitions)
    }

    pub const fn required_size_with_statements(
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
    ) -> usize {
        Self::required_size_with_partitions(
            pool_size,
            max_overflow,
            stmt_capacity,
            DEFAULT_POOL_PARTITIONS,
        )
    }

    pub fn init_in_region_with_partitions(
        mut region: ShmRegion,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
    ) -> Result<Self, BrokerError> {
        Self::init_region_slice_with_partitions(
            &mut region,
            pool_size,
            max_overflow,
            stmt_capacity,
            max_partitions,
        )?;
        Self::attach_region(region)
    }

    pub fn init_in_region_with_config(
        region: ShmRegion,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
    ) -> Result<Self, BrokerError> {
        Self::init_in_region_with_partitions(
            region,
            pool_size,
            max_overflow,
            stmt_capacity,
            max_partitions,
        )
    }

    pub fn init_in_region_with_statements(
        region: ShmRegion,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
    ) -> Result<Self, BrokerError> {
        Self::init_in_region_with_partitions(
            region,
            pool_size,
            max_overflow,
            stmt_capacity,
            DEFAULT_POOL_PARTITIONS,
        )
    }

    fn init_region_slice_with_partitions(
        region: &mut ShmRegion,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
    ) -> Result<(), BrokerError> {
        let eff_stmt_cap_checked = Self::validate_capacities_with_partitions(
            pool_size,
            max_overflow,
            stmt_capacity,
            max_partitions,
            false,
        )?;
        let req_size = Self::required_size_with_partitions(
            pool_size,
            max_overflow,
            eff_stmt_cap_checked,
            max_partitions,
        );
        let region_len = region.len();
        if region_len < req_size {
            return Err(BrokerError::RegionTooSmall {
                expected: req_size,
                actual: region_len,
            });
        }

        let base = region.as_ptr() as *const u8;
        let lease_bytes =
            Self::lease_section_size_with_partitions(pool_size, max_overflow, max_partitions);
        let header_ptr =
            checked_aligned_section::<ShmLeaseHeader>(base, 0, lease_bytes, region_len)?;
        let partition_offset_usize = std::mem::size_of::<ShmLeaseHeader>();
        let partitions_bytes = (max_partitions as usize)
            .checked_mul(std::mem::size_of::<ShmPartitionEntry>())
            .ok_or(BrokerError::InvalidCapacity)?;
        let _partitions_ptr = checked_aligned_section::<ShmPartitionEntry>(
            base,
            partition_offset_usize,
            partitions_bytes,
            region_len,
        )?;
        let total_slots = (pool_size as usize)
            .checked_add(max_overflow as usize)
            .ok_or(BrokerError::InvalidCapacity)?;
        let slots_offset = partition_offset_usize
            .checked_add(partitions_bytes)
            .ok_or(BrokerError::InvalidCapacity)?;
        let slots_bytes = total_slots
            .checked_mul(std::mem::size_of::<LeaseSlot>())
            .ok_or(BrokerError::InvalidCapacity)?;
        let slots_ptr =
            checked_aligned_section::<LeaseSlot>(base, slots_offset, slots_bytes, region_len)?;

        let (eff_stmt_cap, stmt_offset_usize, stmt_bytes, stmt_hdr_ptr) =
            if eff_stmt_cap_checked > 0 {
                let cap = eff_stmt_cap_checked;
                let offset = lease_bytes;
                let bytes = ShmStatementCache::required_size(cap);
                let ptr =
                    checked_aligned_section::<ShmStatementHeader>(base, offset, bytes, region_len)?;
                (cap, offset, bytes, Some(ptr))
            } else {
                (0, 0, 0, None)
            };

        let channel_offset_usize = lease_bytes
            .checked_add(stmt_bytes)
            .ok_or(BrokerError::InvalidCapacity)?;
        let channel_bytes = Self::channel_section_size(DEFAULT_CHANNEL_CAPACITY);
        let chan_hdr_ptr = checked_aligned_section::<ShmChannelHeader>(
            base,
            channel_offset_usize,
            channel_bytes,
            region_len,
        )?;

        // SAFETY: `region` has exclusive access during initialization and spans at least `req_size` bytes.
        unsafe {
            let slice = region.as_mut_slice();
            slice[..req_size].fill(0);
        }

        if let Some(stmt_hdr_ptr) = stmt_hdr_ptr {
            // SAFETY: `stmt_hdr_ptr` was validated by `checked_aligned_section` and zero-initialized above.
            unsafe {
                let shdr = &mut *stmt_hdr_ptr;
                shdr.capacity = eff_stmt_cap;
                shdr.set_mask = (eff_stmt_cap / 4) - 1;
            }
        }

        // SAFETY: `chan_hdr_ptr` was validated by `checked_aligned_section` and zero-initialized above.
        unsafe {
            let chdr = &mut *chan_hdr_ptr;
            chdr.capacity = DEFAULT_CHANNEL_CAPACITY;
            chdr.write_seq.store(0, Ordering::Release);
            chdr.total_published.store(0, Ordering::Release);
            chdr.total_drained.store(0, Ordering::Release);
            chdr.total_dropped.store(0, Ordering::Release);
        }

        // SAFETY: `header_ptr` was validated by `checked_aligned_section` and zero-initialized above.
        unsafe {
            let hdr = &mut *header_ptr;
            hdr.magic = BROKER_MAGIC;
            hdr.abi_version = BROKER_ABI_VERSION;
            hdr.pool_size = pool_size;
            hdr.max_overflow = max_overflow;
            hdr.stmt_capacity = eff_stmt_cap;
            hdr.stmt_offset = stmt_offset_usize as u64;
            hdr.total_size = region_len as u64;
            hdr.channel_capacity = DEFAULT_CHANNEL_CAPACITY;
            hdr.max_partitions = max_partitions;
            hdr.channel_offset = channel_offset_usize as u64;
            hdr.partition_offset = partition_offset_usize as u64;
            hdr.region_id = next_lease_region_id();
            hdr.active_leases.0.store(0, Ordering::Release);
            hdr.waiters.0.store(0, Ordering::Release);
            hdr.wake_seq.0.store(0);
            hdr.rr_cursor.0.store(0, Ordering::Release);
            hdr.partition_count.0.store(0, Ordering::Release);
        }

        for idx in 0..total_slots {
            // SAFETY: `slots_ptr` was validated for `total_slots` `LeaseSlot` entries within `req_size`.
            unsafe {
                (&*slots_ptr.add(idx))
                    .partition_id
                    .store(NO_PARTITION, Ordering::Relaxed);
            }
        }

        Ok(())
    }

    pub fn attach_region(region: ShmRegion) -> Result<Self, BrokerError> {
        let region_len = region.len();
        let base = region.as_ptr() as *const u8;
        let header_ptr = checked_aligned_section::<ShmLeaseHeader>(
            base,
            0,
            std::mem::size_of::<ShmLeaseHeader>(),
            region_len,
        )?;
        let live_owner = region
            .owner_alive()
            .then(|| region.owner_pid().unwrap_or(0));
        // SAFETY: `header_ptr` was validated for bounds and alignment by `checked_aligned_section`.
        let (
            pool_size,
            max_overflow,
            stmt_capacity,
            max_partitions,
            partition_offset_u64,
            channel_offset_u64,
            channel_capacity,
        ) = unsafe {
            let hdr = &*header_ptr;
            if hdr.magic != BROKER_MAGIC {
                if let Some(owner_pid) = live_owner {
                    return Err(BrokerError::SegmentInUse { owner_pid });
                }
                return Err(BrokerError::InvalidMagic(hdr.magic));
            }
            if hdr.abi_version != BROKER_ABI_VERSION {
                if let Some(owner_pid) = live_owner {
                    return Err(BrokerError::SegmentInUse { owner_pid });
                }
                return Err(BrokerError::UnsupportedAbi(hdr.abi_version));
            }
            if Self::validate_capacities_with_partitions(
                hdr.pool_size,
                hdr.max_overflow,
                hdr.stmt_capacity,
                hdr.max_partitions,
                false,
            )
            .is_err()
            {
                if let Some(owner_pid) = live_owner {
                    return Err(BrokerError::SegmentInUse { owner_pid });
                }
                return Err(BrokerError::InvalidCapacity);
            }
            (
                hdr.pool_size,
                hdr.max_overflow,
                hdr.stmt_capacity,
                hdr.max_partitions,
                hdr.partition_offset,
                hdr.channel_offset,
                hdr.channel_capacity,
            )
        };

        let req_size = Self::required_size_with_partitions(
            pool_size,
            max_overflow,
            stmt_capacity,
            max_partitions,
        );
        if region_len < req_size {
            if let Some(owner_pid) = live_owner {
                return Err(BrokerError::SegmentInUse { owner_pid });
            }
            return Err(BrokerError::RegionTooSmall {
                expected: req_size,
                actual: region_len,
            });
        }

        let partition_offset =
            usize::try_from(partition_offset_u64).map_err(|_| BrokerError::InvalidCapacity)?;
        if partition_offset != std::mem::size_of::<ShmLeaseHeader>() {
            return Err(BrokerError::InvalidCapacity);
        }
        let partitions_bytes = (max_partitions as usize)
            .checked_mul(std::mem::size_of::<ShmPartitionEntry>())
            .ok_or(BrokerError::InvalidCapacity)?;
        let partitions_ptr = checked_aligned_section::<ShmPartitionEntry>(
            base,
            partition_offset,
            partitions_bytes,
            region_len,
        )?;

        let total_slots = (pool_size as usize)
            .checked_add(max_overflow as usize)
            .ok_or(BrokerError::InvalidCapacity)?;
        let slots_offset = partition_offset
            .checked_add(partitions_bytes)
            .ok_or(BrokerError::InvalidCapacity)?;
        let slots_bytes = total_slots
            .checked_mul(std::mem::size_of::<LeaseSlot>())
            .ok_or(BrokerError::InvalidCapacity)?;
        let slots_ptr =
            checked_aligned_section::<LeaseSlot>(base, slots_offset, slots_bytes, region_len)?;
        let slots_end = slots_offset
            .checked_add(slots_bytes)
            .ok_or(BrokerError::InvalidCapacity)?;
        let lease_bytes =
            Self::lease_section_size_with_partitions(pool_size, max_overflow, max_partitions);
        let min_channel_offset = if stmt_capacity > 0 {
            lease_bytes
                .checked_add(ShmStatementCache::required_size(stmt_capacity))
                .ok_or(BrokerError::InvalidCapacity)?
        } else {
            slots_end
        };
        let channel_offset =
            usize::try_from(channel_offset_u64).map_err(|_| BrokerError::InvalidCapacity)?;
        if channel_capacity == 0 || channel_offset < min_channel_offset {
            return Err(BrokerError::InvalidCapacity);
        }
        let channel_slots_bytes = (channel_capacity as usize)
            .checked_mul(std::mem::size_of::<ShmChannelSlot>())
            .ok_or(BrokerError::InvalidCapacity)?;
        let channel_section_bytes = std::mem::size_of::<ShmChannelHeader>()
            .checked_add(channel_slots_bytes)
            .and_then(|raw| raw.checked_add(63))
            .map(|aligned| aligned & !63)
            .ok_or(BrokerError::InvalidCapacity)?;
        if channel_offset
            .checked_add(channel_section_bytes)
            .is_none_or(|end| end > region_len)
        {
            return Err(BrokerError::InvalidCapacity);
        }
        let _chan_hdr_ptr = checked_aligned_section::<ShmChannelHeader>(
            base,
            channel_offset,
            channel_section_bytes,
            region_len,
        )?;

        #[cfg(windows)]
        let wake_sem = {
            // SAFETY: `header_ptr` was validated above and `region_id` is immutable after init.
            let region_id = unsafe { (*header_ptr).region_id };
            crate::notify::WinNamedSemaphore::open_or_create(
                &format!(r"Local\vtb-lease-wake-{region_id:016x}"),
                1024,
            )
            .ok()
        };

        Ok(Self {
            region: Arc::new(region),
            header: header_ptr,
            partitions: partitions_ptr,
            max_partitions,
            slots: slots_ptr,
            #[cfg(windows)]
            wake_sem,
        })
    }

    #[cfg(any(unix, windows))]
    pub fn create_with_partitions(
        name: &str,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
    ) -> Result<(Self, ShmStatementCache), BrokerError> {
        let eff_cap = Self::validate_capacities_with_partitions(
            pool_size,
            max_overflow,
            stmt_capacity,
            max_partitions,
            true,
        )?;
        let req_size =
            Self::required_size_with_partitions(pool_size, max_overflow, eff_cap, max_partitions);
        let region = ShmRegion::create_named_with(name, req_size, |region| {
            Self::init_region_slice_with_partitions(
                region,
                pool_size,
                max_overflow,
                eff_cap,
                max_partitions,
            )
            .map_err(|_| ShmError::InvalidSize)
        })
        .map_err(|e| map_shm_error(e, name))?;
        let table = Self::attach_region(region)?;
        let cache = table
            .statement_cache()
            .ok_or(BrokerError::InvalidCapacity)?;
        Ok((table, cache))
    }

    #[cfg(any(unix, windows))]
    pub fn create_with_config(
        name: &str,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
    ) -> Result<(Self, ShmStatementCache), BrokerError> {
        Self::create_with_partitions(name, pool_size, max_overflow, stmt_capacity, max_partitions)
    }

    #[cfg(any(unix, windows))]
    pub fn create_with_statements(
        name: &str,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
    ) -> Result<(Self, ShmStatementCache), BrokerError> {
        Self::create_with_partitions(
            name,
            pool_size,
            max_overflow,
            stmt_capacity,
            DEFAULT_POOL_PARTITIONS,
        )
    }

    #[cfg(any(unix, windows))]
    pub fn open_with_partitions(
        name: &str,
        pool_size: Option<u32>,
        max_overflow: Option<u32>,
        stmt_capacity: Option<u32>,
        max_partitions: Option<u32>,
    ) -> Result<(Self, ShmStatementCache), BrokerError> {
        let probe = ShmRegion::open_named(name, std::mem::size_of::<ShmLeaseHeader>())
            .map_err(|e| map_shm_error(e, name))?;
        let live_owner = probe.owner_alive().then(|| probe.owner_pid().unwrap_or(0));
        let header_ptr = checked_aligned_section::<ShmLeaseHeader>(
            probe.as_ptr() as *const u8,
            0,
            std::mem::size_of::<ShmLeaseHeader>(),
            probe.len(),
        )?;
        // SAFETY: `header_ptr` was validated for bounds and alignment by `checked_aligned_section`.
        let total_size = unsafe {
            let hdr = &*header_ptr;
            if hdr.magic != BROKER_MAGIC {
                if let Some(owner_pid) = live_owner {
                    return Err(BrokerError::SegmentInUse { owner_pid });
                }
                return Err(BrokerError::InvalidMagic(hdr.magic));
            }
            if hdr.abi_version != BROKER_ABI_VERSION {
                if let Some(owner_pid) = live_owner {
                    return Err(BrokerError::SegmentInUse { owner_pid });
                }
                return Err(BrokerError::UnsupportedAbi(hdr.abi_version));
            }
            if Self::validate_capacities_with_partitions(
                hdr.pool_size,
                hdr.max_overflow,
                hdr.stmt_capacity,
                hdr.max_partitions,
                false,
            )
            .is_err()
            {
                if let Some(owner_pid) = live_owner {
                    return Err(BrokerError::SegmentInUse { owner_pid });
                }
                return Err(BrokerError::InvalidCapacity);
            }
            let (exp_pool_opt, exp_ovf_opt, exp_stmt_opt, exp_part_opt) =
                (pool_size, max_overflow, stmt_capacity, max_partitions);
            if let Some(exp_pool) = exp_pool_opt {
                if exp_pool == 0 || exp_pool > MAX_BROKER_SLOTS {
                    return Err(BrokerError::InvalidCapacity);
                }
                if hdr.pool_size != exp_pool {
                    if let Some(owner_pid) = live_owner {
                        return Err(BrokerError::SegmentInUse { owner_pid });
                    }
                    return Err(BrokerError::InvalidCapacity);
                }
            }
            if let Some(exp_ovf) = exp_ovf_opt {
                if exp_pool_opt
                    .unwrap_or(hdr.pool_size)
                    .checked_add(exp_ovf)
                    .is_none_or(|t| t > MAX_BROKER_SLOTS)
                {
                    return Err(BrokerError::InvalidCapacity);
                }
                if hdr.max_overflow != exp_ovf {
                    if let Some(owner_pid) = live_owner {
                        return Err(BrokerError::SegmentInUse { owner_pid });
                    }
                    return Err(BrokerError::InvalidCapacity);
                }
            }
            if let Some(exp_stmt) = exp_stmt_opt {
                let eff_stmt = Self::validate_capacities(
                    exp_pool_opt.unwrap_or(hdr.pool_size),
                    exp_ovf_opt.unwrap_or(hdr.max_overflow),
                    exp_stmt,
                    false,
                )?;
                if eff_stmt > 0 && hdr.stmt_capacity != eff_stmt {
                    if let Some(owner_pid) = live_owner {
                        return Err(BrokerError::SegmentInUse { owner_pid });
                    }
                    return Err(BrokerError::InvalidCapacity);
                }
            }
            if let Some(exp_parts) = exp_part_opt {
                if exp_parts == 0 || exp_parts > MAX_CONFIGURABLE_PARTITIONS {
                    return Err(BrokerError::InvalidCapacity);
                }
                if hdr.max_partitions != exp_parts {
                    if let Some(owner_pid) = live_owner {
                        return Err(BrokerError::SegmentInUse { owner_pid });
                    }
                    return Err(BrokerError::InvalidCapacity);
                }
            }
            let min_total = Self::required_size_with_partitions(
                hdr.pool_size,
                hdr.max_overflow,
                hdr.stmt_capacity,
                hdr.max_partitions,
            );
            usize::try_from(hdr.total_size)
                .ok()
                .filter(|&sz| sz >= min_total)
                .ok_or(BrokerError::InvalidCapacity)?
        };
        drop(probe);
        let region = ShmRegion::open_named(name, total_size).map_err(|e| map_shm_error(e, name))?;
        let table = Self::attach_region(region)?;
        let cache = table
            .statement_cache()
            .ok_or(BrokerError::InvalidCapacity)?;
        Ok((table, cache))
    }

    #[cfg(any(unix, windows))]
    pub fn open_with_config(
        name: &str,
        pool_size: Option<u32>,
        max_overflow: Option<u32>,
        stmt_capacity: Option<u32>,
        max_partitions: Option<u32>,
    ) -> Result<(Self, ShmStatementCache), BrokerError> {
        Self::open_with_partitions(name, pool_size, max_overflow, stmt_capacity, max_partitions)
    }

    #[cfg(any(unix, windows))]
    pub fn open_with_statements(
        name: &str,
        pool_size: Option<u32>,
        max_overflow: Option<u32>,
        stmt_capacity: Option<u32>,
    ) -> Result<(Self, ShmStatementCache), BrokerError> {
        Self::open_with_partitions(name, pool_size, max_overflow, stmt_capacity, None)
    }

    #[cfg(any(unix, windows))]
    pub fn open_or_create_with_partitions(
        name: &str,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
    ) -> Result<(Self, ShmStatementCache, bool), BrokerError> {
        let eff_cap = Self::validate_capacities_with_partitions(
            pool_size,
            max_overflow,
            stmt_capacity,
            max_partitions,
            true,
        )?;
        let req_size =
            Self::required_size_with_partitions(pool_size, max_overflow, eff_cap, max_partitions);
        let attach = ShmRegion::open_or_create_named(name, req_size, |region| {
            Self::init_region_slice_with_partitions(
                region,
                pool_size,
                max_overflow,
                eff_cap,
                max_partitions,
            )
            .map_err(|_| ShmError::InvalidSize)
        })
        .map_err(|e| map_shm_error(e, name))?;

        let (region, created) = match attach {
            NamedAttach::Created(r) => (r, true),
            NamedAttach::Attached(r) => (r, false),
        };
        let table = Self::attach_region(region)?;
        if !created
            && (table.pool_size() != pool_size
                || table.max_overflow() != max_overflow
                || table.stmt_capacity() != eff_cap
                || table.max_partitions() != max_partitions)
        {
            return Err(BrokerError::SegmentInUse {
                owner_pid: table.owner_pid().unwrap_or(0),
            });
        }
        let cache = table
            .statement_cache()
            .ok_or(BrokerError::InvalidCapacity)?;
        Ok((table, cache, created))
    }

    #[cfg(any(unix, windows))]
    pub fn open_or_create_with_config(
        name: &str,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
    ) -> Result<(Self, ShmStatementCache, bool), BrokerError> {
        Self::open_or_create_with_partitions(
            name,
            pool_size,
            max_overflow,
            stmt_capacity,
            max_partitions,
        )
    }

    #[cfg(any(unix, windows))]
    pub fn open_or_create_with_statements(
        name: &str,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
    ) -> Result<(Self, ShmStatementCache, bool), BrokerError> {
        Self::open_or_create_with_partitions(
            name,
            pool_size,
            max_overflow,
            stmt_capacity,
            DEFAULT_POOL_PARTITIONS,
        )
    }

    pub fn statement_cache(&self) -> Option<ShmStatementCache> {
        let hdr = self.header();
        if hdr.stmt_capacity == 0 || hdr.stmt_offset == 0 {
            return None;
        }
        ShmStatementCache::from_region_at_offset(
            Arc::clone(&self.region),
            hdr.stmt_offset as usize,
            hdr.stmt_capacity,
            false,
        )
        .ok()
    }

    #[inline]
    pub fn stmt_capacity(&self) -> u32 {
        self.header().stmt_capacity
    }

    #[inline]
    pub fn stmt_offset(&self) -> u64 {
        self.header().stmt_offset
    }

    #[inline]
    fn header(&self) -> &ShmLeaseHeader {
        // SAFETY: self.header points to the valid shared-memory region initialized on creation/attach.
        unsafe { &*self.header }
    }

    #[inline]
    pub fn partitions_slice(&self) -> &[ShmPartitionEntry] {
        // SAFETY: `self.partitions` and `self.max_partitions` were validated in `attach_region`.
        unsafe { std::slice::from_raw_parts(self.partitions, self.max_partitions as usize) }
    }

    #[inline]
    pub fn max_partitions(&self) -> u32 {
        self.max_partitions
    }

    #[inline]
    fn slot(&self, index: u32) -> &LeaseSlot {
        // SAFETY: index is bounds-checked against total_capacity.
        unsafe { &*self.slots.add(index as usize) }
    }

    #[inline]
    pub fn pool_size(&self) -> u32 {
        self.header().pool_size
    }

    #[inline]
    pub fn max_overflow(&self) -> u32 {
        self.header().max_overflow
    }

    #[inline]
    pub fn total_capacity(&self) -> u32 {
        self.header().pool_size + self.header().max_overflow
    }

    #[inline]
    pub fn region_size(&self) -> usize {
        self.region.len()
    }

    #[inline]
    pub fn region_handle(&self) -> Option<crate::shm::ShmHandle> {
        self.region.handle()
    }

    #[inline]
    pub fn owner_pid(&self) -> Option<u32> {
        self.region.owner_pid()
    }

    /// Return the identity written into the header when the region was initialized.
    #[inline]
    pub fn region_id(&self) -> u64 {
        self.header().region_id
    }

    #[cfg(any(unix, windows))]
    pub fn unlink(&self) -> bool {
        self.region.unlink_now()
    }

    #[cfg(not(any(unix, windows)))]
    pub fn unlink(&self) -> bool {
        false
    }

    /// Idempotently register a pool partition keyed by `spec.pool_key_hash`.
    pub fn register_partition(&self, spec: PoolPartitionSpec) -> Result<u16, BrokerError> {
        if spec.pool_size == 0
            || spec.pool_size.saturating_add(spec.max_overflow) > MAX_BROKER_SLOTS
        {
            return Err(BrokerError::InvalidCapacity);
        }
        let hdr = self.header();
        let partitions = self.partitions_slice();
        let deadline = Instant::now() + Duration::from_millis(200);
        'outer: loop {
            let mut saw_init = false;
            for (idx, entry) in partitions.iter().enumerate() {
                match entry.state.load(Ordering::Acquire) {
                    PARTITION_READY => {
                        if entry.pool_key_hash.load(Ordering::Relaxed) == spec.pool_key_hash {
                            return Ok(idx as u16);
                        }
                    }
                    PARTITION_INIT => {
                        saw_init = true;
                    }
                    _ => {}
                }
            }
            if saw_init {
                if Instant::now() >= deadline {
                    return Err(BrokerError::InitTimeout);
                }
                std::thread::yield_now();
                continue;
            }

            let mut claimed = None;
            for (idx, entry) in partitions.iter().enumerate() {
                if entry
                    .state
                    .compare_exchange(
                        PARTITION_EMPTY,
                        PARTITION_INIT,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    )
                    .is_ok()
                {
                    claimed = Some((idx, entry));
                    break;
                }
            }

            let Some((idx, entry)) = claimed else {
                let pending = partitions
                    .iter()
                    .any(|e| e.state.load(Ordering::SeqCst) == PARTITION_INIT);
                if pending {
                    if Instant::now() >= deadline {
                        return Err(BrokerError::InitTimeout);
                    }
                    std::thread::yield_now();
                    continue;
                }
                return Err(BrokerError::PartitionsExhausted);
            };

            if (0..idx)
                .any(|other| partitions[other].state.load(Ordering::SeqCst) == PARTITION_INIT)
            {
                entry.state.store(PARTITION_EMPTY, Ordering::Release);
                if Instant::now() >= deadline {
                    return Err(BrokerError::InitTimeout);
                }
                std::thread::yield_now();
                continue 'outer;
            }

            while ((idx + 1)..partitions.len())
                .any(|other| partitions[other].state.load(Ordering::SeqCst) == PARTITION_INIT)
            {
                if Instant::now() >= deadline {
                    entry.state.store(PARTITION_EMPTY, Ordering::Release);
                    return Err(BrokerError::InitTimeout);
                }
                std::hint::spin_loop();
                std::thread::yield_now();
            }

            let duplicate = partitions
                .iter()
                .enumerate()
                .find_map(|(other_idx, other)| {
                    (other_idx != idx
                        && other.state.load(Ordering::Acquire) == PARTITION_READY
                        && other.pool_key_hash.load(Ordering::Relaxed) == spec.pool_key_hash)
                        .then_some(other_idx as u16)
                });
            if let Some(existing_id) = duplicate {
                entry.state.store(PARTITION_EMPTY, Ordering::Release);
                return Ok(existing_id);
            }

            entry
                .pool_key_hash
                .store(spec.pool_key_hash, Ordering::Relaxed);
            entry.pool_size.store(spec.pool_size, Ordering::Relaxed);
            entry
                .max_overflow
                .store(spec.max_overflow, Ordering::Relaxed);
            entry.active_leases.store(0, Ordering::Relaxed);
            entry.quarantined.store(0, Ordering::Relaxed);
            entry.total_acquired.store(0, Ordering::Relaxed);
            entry.total_released.store(0, Ordering::Relaxed);
            entry.total_reclaimed.store(0, Ordering::Relaxed);
            entry.total_quarantined.store(0, Ordering::Relaxed);
            entry.total_disposed.store(0, Ordering::Relaxed);
            entry.state.store(PARTITION_READY, Ordering::Release);
            hdr.partition_count.0.fetch_add(1, Ordering::Release);
            return Ok(idx as u16);
        }
    }

    /// Look up the partition slot matching `pool_key_hash` in the shared header.
    pub fn lookup_partition(&self, pool_key_hash: u64) -> Option<u16> {
        for (idx, entry) in self.partitions_slice().iter().enumerate() {
            if entry.state.load(Ordering::Acquire) == PARTITION_READY
                && entry.pool_key_hash.load(Ordering::Relaxed) == pool_key_hash
            {
                return Some(idx as u16);
            }
        }
        None
    }

    /// Read atomic cross-process counters for the registered partition matching `pool_key_hash`.
    pub fn partition_stats(&self, pool_key_hash: u64) -> Option<PartitionStats> {
        let pool_id = self.lookup_partition(pool_key_hash)?;
        let entry = &self.partitions_slice()[usize::from(pool_id)];
        let quarantined = entry.quarantined.load(Ordering::Acquire);
        let active_leases = entry
            .active_leases
            .load(Ordering::Acquire)
            .saturating_sub(quarantined);
        Some(PartitionStats {
            pool_id,
            pool_size: entry.pool_size.load(Ordering::Relaxed),
            max_overflow: entry.max_overflow.load(Ordering::Relaxed),
            active_leases,
            quarantined,
            total_acquired: u64::from(entry.total_acquired.load(Ordering::Relaxed)),
            total_released: u64::from(entry.total_released.load(Ordering::Relaxed)),
            total_reclaimed: u64::from(entry.total_reclaimed.load(Ordering::Relaxed)),
            total_quarantined: u64::from(entry.total_quarantined.load(Ordering::Relaxed)),
            total_disposed: u64::from(entry.total_disposed.load(Ordering::Relaxed)),
        })
    }

    fn try_acquire_slot(
        &self,
        partition: Option<u16>,
        worker_pid: u32,
        ttl_ns: u64,
        bind_key_hash: u64,
    ) -> Result<LeaseGrant, BrokerError> {
        let total = self.total_capacity();
        let hdr = self.header();

        let part_entry = if let Some(part_idx) = partition {
            let entry = self
                .partitions_slice()
                .get(part_idx as usize)
                .ok_or(BrokerError::InvalidPartition(part_idx))?;
            if entry.state.load(Ordering::Acquire) != PARTITION_READY {
                return Err(BrokerError::InvalidPartition(part_idx));
            }
            Some(entry)
        } else {
            None
        };

        let part_cap = part_entry
            .map(|p| p.pool_size.load(Ordering::Relaxed) + p.max_overflow.load(Ordering::Relaxed));
        if hdr.active_leases.0.load(Ordering::SeqCst) >= total
            || part_entry
                .zip(part_cap)
                .is_some_and(|(p, cap)| p.active_leases.load(Ordering::SeqCst) >= cap)
        {
            self.reap_expired(monotonic_now_ns());
        }

        let part_overflow = if let (Some(entry), Some(cap)) = (part_entry, part_cap) {
            let p_size = entry.pool_size.load(Ordering::Relaxed);
            let mut cur_part = entry.active_leases.load(Ordering::SeqCst);
            loop {
                if cur_part >= cap {
                    return Err(BrokerError::PoolExhausted);
                }
                match entry.active_leases.compare_exchange_weak(
                    cur_part,
                    cur_part + 1,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => break cur_part >= p_size,
                    Err(actual) => cur_part = actual,
                }
            }
        } else {
            false
        };

        let mut cur = hdr.active_leases.0.load(Ordering::SeqCst);
        loop {
            if cur >= total {
                if let Some(entry) = part_entry {
                    entry.active_leases.fetch_sub(1, Ordering::SeqCst);
                }
                return Err(BrokerError::PoolExhausted);
            }
            match hdr.active_leases.0.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }

        let pool_sz = self.pool_size();
        let start_idx = hdr.rr_cursor.0.fetch_add(1, Ordering::Relaxed) % total;

        let mut claim_retries = 0u32;
        loop {
            let mut saw_claiming = false;
            for offset in 0..total {
                let idx = (start_idx + offset) % total;
                let slot = self.slot(idx);
                let state_pid = slot.state_and_pid.load(Ordering::Acquire);
                let (state, _) = unpack_state_pid(state_pid);

                if state == SLOT_STATE_FREE {
                    let reclaiming_raw = pack_state_pid(SLOT_STATE_RECLAIMING, 0);
                    if slot
                        .state_and_pid
                        .compare_exchange(
                            state_pid,
                            reclaiming_raw,
                            Ordering::AcqRel,
                            Ordering::Relaxed,
                        )
                        .is_ok()
                    {
                        slot.partition_id
                            .store(partition.map_or(NO_PARTITION, u32::from), Ordering::Release);
                        let target_state = if partition.is_some() {
                            if part_overflow {
                                SLOT_STATE_OVERFLOW
                            } else {
                                SLOT_STATE_PRIMARY
                            }
                        } else if idx < pool_sz {
                            SLOT_STATE_PRIMARY
                        } else {
                            SLOT_STATE_OVERFLOW
                        };
                        let grant_gen = slot.generation.fetch_add(1, Ordering::AcqRel) + 1;
                        let now = monotonic_now_ns();
                        let expiry = if ttl_ns > 0 {
                            now.saturating_add(ttl_ns)
                        } else {
                            0
                        };

                        slot.acquired_ns.store(now, Ordering::Relaxed);
                        slot.expiry_ns.store(expiry, Ordering::Relaxed);
                        slot.ttl_ns.store(ttl_ns, Ordering::Relaxed);
                        slot.last_heartbeat_ns.store(now, Ordering::Relaxed);
                        slot.bind_key_hash.store(bind_key_hash, Ordering::Relaxed);
                        slot.state_and_pid
                            .compare_exchange(
                                reclaiming_raw,
                                pack_state_pid(target_state, worker_pid),
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            )
                            .expect("exclusive SLOT_STATE_RECLAIMING ownership during acquire");

                        hdr.total_acquired.fetch_add(1, Ordering::Relaxed);
                        if let Some(entry) = part_entry {
                            entry.total_acquired.fetch_add(1, Ordering::Relaxed);
                        }

                        return Ok(LeaseGrant {
                            slot_index: idx,
                            generation: grant_gen,
                            worker_pid,
                            is_overflow: target_state == SLOT_STATE_OVERFLOW,
                            acquired_ns: now,
                            expiry_ns: expiry,
                            bind_key_hash,
                        });
                    }
                    saw_claiming = true;
                } else if state == SLOT_STATE_CLAIMING || state == SLOT_STATE_RECLAIMING {
                    saw_claiming = true;
                }
            }

            if saw_claiming && claim_retries < 256 {
                claim_retries += 1;
                if claim_retries > 8 {
                    std::thread::yield_now();
                } else {
                    std::hint::spin_loop();
                }
                continue;
            }
            break;
        }

        hdr.active_leases.0.fetch_sub(1, Ordering::SeqCst);
        if let Some(entry) = part_entry {
            entry.active_leases.fetch_sub(1, Ordering::SeqCst);
        }
        Err(BrokerError::PoolExhausted)
    }

    pub fn try_acquire(
        &self,
        worker_pid: u32,
        ttl_ns: u64,
        bind_key_hash: u64,
    ) -> Result<LeaseGrant, BrokerError> {
        self.try_acquire_slot(None, worker_pid, ttl_ns, bind_key_hash)
    }

    pub fn try_acquire_in(
        &self,
        partition: u16,
        worker_pid: u32,
        ttl_ns: u64,
        bind_key_hash: u64,
    ) -> Result<Option<LeaseGrant>, BrokerError> {
        match self.try_acquire_slot(Some(partition), worker_pid, ttl_ns, bind_key_hash) {
            Ok(grant) => Ok(Some(grant)),
            Err(BrokerError::PoolExhausted) => Ok(None),
            Err(err) => Err(err),
        }
    }

    fn acquire_internal(
        &self,
        partition: Option<u16>,
        worker_pid: u32,
        ttl_ns: u64,
        timeout: Duration,
        bind_key_hash: u64,
    ) -> Result<LeaseGrant, BrokerError> {
        match self.try_acquire_slot(partition, worker_pid, ttl_ns, bind_key_hash) {
            Ok(grant) => return Ok(grant),
            Err(BrokerError::PoolExhausted) => {}
            Err(err) => return Err(err),
        }

        if timeout.is_zero() {
            self.header().total_timeouts.fetch_add(1, Ordering::Relaxed);
            return Err(BrokerError::PoolExhausted);
        }

        let hdr = self.header();
        let deadline = Instant::now() + timeout;

        hdr.waiters.0.fetch_add(1, Ordering::SeqCst);
        let _guard = WaitGuard(&hdr.waiters.0);

        loop {
            let seq = hdr.wake_seq.0.load_seqcst();

            match self.try_acquire_slot(partition, worker_pid, ttl_ns, bind_key_hash) {
                Ok(grant) => return Ok(grant),
                Err(BrokerError::PoolExhausted) => {}
                Err(err) => return Err(err),
            }

            let now = Instant::now();
            if now >= deadline {
                hdr.total_timeouts.fetch_add(1, Ordering::Relaxed);
                return Err(BrokerError::PoolExhausted);
            }

            let remaining = deadline - now;
            let sleep_dur = remaining.min(Duration::from_millis(25));
            self.wait_wake_slice(seq, sleep_dur);
        }
    }

    pub fn acquire(
        &self,
        worker_pid: u32,
        ttl_ns: u64,
        timeout: Duration,
        bind_key_hash: u64,
    ) -> Result<LeaseGrant, BrokerError> {
        self.acquire_internal(None, worker_pid, ttl_ns, timeout, bind_key_hash)
    }

    pub fn acquire_in(
        &self,
        partition: u16,
        worker_pid: u32,
        ttl_ns: u64,
        timeout: Duration,
        bind_key_hash: u64,
    ) -> Result<LeaseGrant, BrokerError> {
        self.acquire_internal(Some(partition), worker_pid, ttl_ns, timeout, bind_key_hash)
    }

    #[inline]
    pub fn wake_seq(&self) -> u32 {
        self.header().wake_seq.0.load_seqcst()
    }

    #[inline]
    pub fn partition_count(&self) -> u32 {
        self.header().partition_count.0.load(Ordering::Acquire)
    }

    #[inline]
    pub fn record_timeout(&self) {
        self.header().total_timeouts.fetch_add(1, Ordering::Relaxed);
    }

    /// Block until `wake_seq` differs from `expected_seq` or `timeout` elapses, returning the latest `wake_seq`.
    pub fn wait_for_wake(&self, expected_seq: u32, timeout: Duration) -> u32 {
        let hdr = self.header();
        if timeout.is_zero() {
            return hdr.wake_seq.0.load_seqcst();
        }
        let current = hdr.wake_seq.0.load_seqcst();
        if current != expected_seq {
            return current;
        }
        hdr.waiters.0.fetch_add(1, Ordering::SeqCst);
        let _guard = WaitGuard(&hdr.waiters.0);
        let after_reg = hdr.wake_seq.0.load_seqcst();
        if after_reg != expected_seq {
            return after_reg;
        }
        #[cfg(windows)]
        {
            let deadline = Instant::now() + timeout;
            loop {
                let latest = hdr.wake_seq.0.load_seqcst();
                if latest != expected_seq {
                    return latest;
                }
                let now = Instant::now();
                if now >= deadline {
                    return latest;
                }
                self.wait_wake_slice(expected_seq, deadline - now);
            }
        }
        #[cfg(not(windows))]
        {
            let _ = hdr.wake_seq.0.wait_timeout(expected_seq, timeout);
            hdr.wake_seq.0.load_seqcst()
        }
    }

    #[inline]
    fn wait_wake_slice(&self, expected_seq: u32, timeout: Duration) {
        let hdr = self.header();
        #[cfg(windows)]
        if let Some(sem) = &self.wake_sem {
            if hdr.wake_seq.0.load_seqcst() != expected_seq {
                return;
            }
            let slice = timeout
                .min(Duration::from_millis(25))
                .max(Duration::from_millis(1));
            let _ = sem.wait(slice);
            return;
        }
        let _ = hdr.wake_seq.0.wait_timeout(expected_seq, timeout);
    }

    /// Refresh `last_heartbeat_ns` for an active lease matching `(slot_index, generation)`.
    pub fn heartbeat(&self, slot_index: u32, generation: u64) -> Result<(), BrokerError> {
        let total = self.total_capacity();
        if slot_index >= total {
            return Err(BrokerError::LeaseNotFound);
        }
        let slot = self.slot(slot_index);
        for _ in 0..1024 {
            let cur_gen = slot.generation.load(Ordering::Acquire);
            if cur_gen != generation {
                return Err(BrokerError::StaleGeneration);
            }
            let raw = slot.state_and_pid.load(Ordering::Acquire);
            let (state, pid) = unpack_state_pid(raw);
            if state == SLOT_STATE_CLAIMING || state == SLOT_STATE_RECLAIMING {
                std::hint::spin_loop();
                continue;
            }
            if state != SLOT_STATE_PRIMARY && state != SLOT_STATE_OVERFLOW {
                return Err(BrokerError::StaleGeneration);
            }
            let claim_state_pid = pack_state_pid(SLOT_STATE_CLAIMING, pid);
            if slot
                .state_and_pid
                .compare_exchange(raw, claim_state_pid, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                continue;
            }
            if slot.generation.load(Ordering::Acquire) != generation {
                let _ = slot.state_and_pid.compare_exchange(
                    claim_state_pid,
                    raw,
                    Ordering::Release,
                    Ordering::Relaxed,
                );
                return Err(BrokerError::StaleGeneration);
            }
            let now = monotonic_now_ns();
            slot.last_heartbeat_ns.store(now, Ordering::Release);
            let ttl = slot.ttl_ns.load(Ordering::Relaxed);
            if ttl > 0 {
                slot.expiry_ns
                    .store(now.saturating_add(ttl), Ordering::Relaxed);
            }
            if slot
                .state_and_pid
                .compare_exchange(claim_state_pid, raw, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return Err(BrokerError::StaleGeneration);
            }
            return Ok(());
        }
        Err(BrokerError::StaleGeneration)
    }

    fn wake_waiters_seqcst(&self) {
        let hdr = self.header();
        hdr.wake_seq.0.fetch_add_seqcst(1);
        let waiters = hdr.waiters.0.load(Ordering::SeqCst);
        if waiters > 0 {
            #[cfg(windows)]
            if let Some(sem) = &self.wake_sem {
                let count = waiters.clamp(1, 1024) as i32;
                let _ = sem.release(count);
            }
            let _ = hdr.wake_seq.0.wake_all();
        }
    }

    fn wake_one_waiter_seqcst(&self) {
        let hdr = self.header();
        hdr.wake_seq.0.fetch_add_seqcst(1);
        let waiters = hdr.waiters.0.load(Ordering::SeqCst);
        if waiters > 0 {
            if hdr.partition_count.0.load(Ordering::Acquire) <= 1 {
                #[cfg(windows)]
                if let Some(sem) = &self.wake_sem {
                    let _ = sem.release(1);
                }
                let _ = hdr.wake_seq.0.wake_one();
            } else {
                #[cfg(windows)]
                if let Some(sem) = &self.wake_sem {
                    let count = waiters.clamp(1, 1024) as i32;
                    let _ = sem.release(count);
                }
                let _ = hdr.wake_seq.0.wake_all();
            }
        }
    }

    fn release_claimed_slot(
        &self,
        slot: &LeaseSlot,
        raw: u64,
        expected_gen: Option<u64>,
        bump_generation: bool,
        counter: &AtomicU64,
        kind: ReleaseKind,
    ) -> Result<bool, BrokerError> {
        let (_, pid) = unpack_state_pid(raw);
        let reclaiming_raw = pack_state_pid(SLOT_STATE_RECLAIMING, pid);
        let active_claim_raw = match kind {
            ReleaseKind::Release => {
                let claim_raw = pack_state_pid(SLOT_STATE_CLAIMING, pid);
                if slot
                    .state_and_pid
                    .compare_exchange(raw, claim_raw, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
                {
                    return Ok(false);
                }
                if let Some(exp_gen) = expected_gen
                    && slot.generation.load(Ordering::Acquire) != exp_gen
                {
                    let _ = slot.state_and_pid.compare_exchange(
                        claim_raw,
                        raw,
                        Ordering::Release,
                        Ordering::Relaxed,
                    );
                    return Err(BrokerError::GenerationMismatch);
                }
                if slot
                    .state_and_pid
                    .compare_exchange(
                        claim_raw,
                        reclaiming_raw,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_err()
                {
                    return Err(BrokerError::GenerationMismatch);
                }
                reclaiming_raw
            }
            ReleaseKind::Expire | ReleaseKind::Reclaim | ReleaseKind::DisposeQuarantined => {
                if slot
                    .state_and_pid
                    .compare_exchange(raw, reclaiming_raw, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
                {
                    return Ok(false);
                }
                if let Some(exp_gen) = expected_gen
                    && slot.generation.load(Ordering::Acquire) != exp_gen
                {
                    let _ = slot.state_and_pid.compare_exchange(
                        reclaiming_raw,
                        raw,
                        Ordering::Release,
                        Ordering::Relaxed,
                    );
                    return Err(BrokerError::GenerationMismatch);
                }
                reclaiming_raw
            }
        };

        let part_id = slot.partition_id.load(Ordering::Acquire);
        if bump_generation {
            slot.generation.fetch_add(1, Ordering::AcqRel);
        }
        slot.partition_id.store(NO_PARTITION, Ordering::Relaxed);
        slot.state_and_pid
            .compare_exchange(active_claim_raw, 0, Ordering::AcqRel, Ordering::Acquire)
            .expect("exclusive SLOT_STATE_RECLAIMING ownership during release");

        let hdr = self.header();
        hdr.active_leases.0.fetch_sub(1, Ordering::SeqCst);
        if part_id < hdr.max_partitions {
            let entry = &self.partitions_slice()[part_id as usize];
            entry.active_leases.fetch_sub(1, Ordering::SeqCst);
            match kind {
                ReleaseKind::DisposeQuarantined => {
                    entry.quarantined.fetch_sub(1, Ordering::AcqRel);
                    entry.total_disposed.fetch_add(1, Ordering::Relaxed);
                }
                ReleaseKind::Release => {
                    entry.total_released.fetch_add(1, Ordering::Relaxed);
                }
                ReleaseKind::Reclaim => {
                    entry.total_reclaimed.fetch_add(1, Ordering::Relaxed);
                }
                ReleaseKind::Expire => {}
            }
        }
        counter.fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    pub fn release(&self, slot_index: u32, generation: u64) -> Result<(), BrokerError> {
        let total = self.total_capacity();
        if slot_index >= total {
            return Err(BrokerError::LeaseNotFound);
        }

        let slot = self.slot(slot_index);
        let hdr = self.header();

        for _ in 0..1024 {
            let cur_gen = slot.generation.load(Ordering::Acquire);
            if cur_gen != generation {
                return Err(BrokerError::GenerationMismatch);
            }

            let raw = slot.state_and_pid.load(Ordering::Acquire);
            let (state, _) = unpack_state_pid(raw);
            if state == SLOT_STATE_CLAIMING || state == SLOT_STATE_RECLAIMING {
                std::hint::spin_loop();
                continue;
            }
            if state == SLOT_STATE_QUARANTINED {
                return Err(BrokerError::InvalidState);
            }
            if state != SLOT_STATE_PRIMARY && state != SLOT_STATE_OVERFLOW {
                return Err(BrokerError::LeaseNotFound);
            }

            if slot.generation.load(Ordering::Acquire) != generation {
                return Err(BrokerError::GenerationMismatch);
            }

            match self.release_claimed_slot(
                slot,
                raw,
                Some(generation),
                false,
                &hdr.total_released,
                ReleaseKind::Release,
            ) {
                Ok(true) => {
                    self.wake_one_waiter_seqcst();
                    return Ok(());
                }
                Ok(false) => {
                    let (cur_state, _) =
                        unpack_state_pid(slot.state_and_pid.load(Ordering::Acquire));
                    if cur_state == SLOT_STATE_CLAIMING {
                        std::hint::spin_loop();
                        continue;
                    }
                    return Err(BrokerError::GenerationMismatch);
                }
                Err(err) => return Err(err),
            }
        }

        Err(BrokerError::GenerationMismatch)
    }
}

#[cfg(test)]
mod tests;
