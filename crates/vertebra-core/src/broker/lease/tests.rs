use super::super::stable_hash64;
use super::*;

#[cfg(any(unix, windows))]
fn dup_shm_handle(handle: crate::shm::ShmHandle) -> crate::shm::ShmHandle {
    #[cfg(unix)]
    {
        // SAFETY: `handle` is a valid open shared-memory file descriptor owned by the caller.
        let dup_fd = unsafe { libc::dup(handle) };
        assert!(dup_fd >= 0);
        dup_fd
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::{DUPLICATE_SAME_ACCESS, DuplicateHandle};
        use windows_sys::Win32::System::Threading::GetCurrentProcess;

        let mut dup_handle: crate::shm::ShmHandle = std::ptr::null_mut();
        // SAFETY: `handle` is a valid open section handle owned by the caller in the current process.
        let ok = unsafe {
            let proc = GetCurrentProcess();
            DuplicateHandle(
                proc,
                handle,
                proc,
                &mut dup_handle,
                0,
                0,
                DUPLICATE_SAME_ACCESS,
            )
        };
        assert_ne!(ok, 0);
        dup_handle
    }
}

#[cfg(any(unix, windows))]
fn next_test_shm_name(tag: &str) -> String {
    static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let seq = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("/vtbl_{tag}_{}_{seq}", std::process::id())
}

#[cfg(any(unix, windows))]
#[test]
fn test_create_named_rejects_overlong_name_with_name_error() {
    let name = format!("/{}", "n".repeat(crate::shm::SHM_NAME_MAX_LEN));
    let Err(err) = ShmLeaseTable::create_with_statements(&name, 2, 1, 8) else {
        panic!("overlong shared memory name must be rejected");
    };
    assert_eq!(
        err,
        BrokerError::InvalidName {
            max_len: crate::shm::SHM_NAME_MAX_LEN
        }
    );
    let Err(err) = ShmLeaseTable::open_with_statements("missing-leading-slash", None, None, None)
    else {
        panic!("shared memory name without a leading slash must be rejected");
    };
    assert!(matches!(err, BrokerError::InvalidName { .. }));
}

#[test]
fn test_lease_table_basic_acquire_release() {
    let req_size = ShmLeaseTable::required_size_with_statements(4, 2, 0);
    let region = ShmRegion::create(req_size).unwrap();
    let table = ShmLeaseTable::init_in_region_with_statements(region, 4, 2, 0).unwrap();

    assert_eq!(table.pool_size(), 4);
    assert_eq!(table.max_overflow(), 2);
    assert_eq!(table.total_capacity(), 6);

    let grant1 = table.try_acquire(1001, 10_000_000_000, 42).unwrap();
    assert_eq!(grant1.worker_pid, 1001);
    assert!(!grant1.is_overflow);
    assert_eq!(grant1.slot_index, 0);

    let stats = table.stats();
    assert_eq!(stats.active_leases, 1);
    assert_eq!(stats.primary_in_use, 1);
    assert_eq!(stats.overflow_in_use, 0);

    table.release(grant1.slot_index, grant1.generation).unwrap();
    let stats_after = table.stats();
    assert_eq!(stats_after.active_leases, 0);
    assert_eq!(stats_after.primary_in_use, 0);
}

#[test]
fn test_lease_table_overflow_marking() {
    let req_size = ShmLeaseTable::required_size_with_statements(2, 2, 0);
    let region = ShmRegion::create(req_size).unwrap();
    let table = ShmLeaseTable::init_in_region_with_statements(region, 2, 2, 0).unwrap();

    let g0 = table.try_acquire(1001, 0, 0).unwrap();
    let g1 = table.try_acquire(1002, 0, 0).unwrap();
    assert!(!g0.is_overflow);
    assert!(!g1.is_overflow);

    let g2 = table.try_acquire(1003, 0, 0).unwrap();
    let g3 = table.try_acquire(1004, 0, 0).unwrap();
    assert!(g2.is_overflow);
    assert!(g3.is_overflow);

    assert_eq!(
        table.try_acquire(1005, 0, 0),
        Err(BrokerError::PoolExhausted)
    );

    let stats = table.stats();
    assert_eq!(stats.active_leases, 4);
    assert_eq!(stats.primary_in_use, 2);
    assert_eq!(stats.overflow_in_use, 2);
}

#[test]
fn test_lease_table_generation_mismatch() {
    let req_size = ShmLeaseTable::required_size_with_statements(2, 0, 0);
    let region = ShmRegion::create(req_size).unwrap();
    let table = ShmLeaseTable::init_in_region_with_statements(region, 2, 0, 0).unwrap();

    let g = table.try_acquire(1001, 0, 0).unwrap();
    // Stale generation release
    let err = table.release(g.slot_index, g.generation + 99);
    assert_eq!(err, Err(BrokerError::GenerationMismatch));

    table.release(g.slot_index, g.generation).unwrap();
    // Double release
    let err2 = table.release(g.slot_index, g.generation);
    assert!(err2.is_err());
}

#[test]
fn lease_region_id_is_unique_per_region_and_shared_by_attach() {
    let req_size = ShmLeaseTable::required_size_with_statements(2, 0, 0);
    let first = ShmLeaseTable::init_in_region_with_statements(
        ShmRegion::create(req_size).unwrap(),
        2,
        0,
        0,
    )
    .expect("first lease table");
    let second = ShmLeaseTable::init_in_region_with_statements(
        ShmRegion::create(req_size).unwrap(),
        2,
        0,
        0,
    )
    .expect("second lease table");
    assert_ne!(first.region_id(), 0);
    assert_ne!(first.region_id(), second.region_id());

    #[cfg(any(unix, windows))]
    if let Some(handle) = first.region_handle() {
        let dup_handle = dup_shm_handle(handle);
        let region = ShmRegion::from_fd(dup_handle, first.region_size()).unwrap();
        let attached = ShmLeaseTable::attach_region(region).unwrap();
        assert_eq!(attached.region_id(), first.region_id());
    }
}

#[test]
fn test_colocated_statement_cache_single_region_and_no_overlap() {
    let req_size = ShmLeaseTable::required_size_with_statements(4, 2, 32);
    let region = ShmRegion::create(req_size).unwrap();
    let table = ShmLeaseTable::init_in_region_with_statements(region, 4, 2, 32).unwrap();

    assert!(table.stmt_offset() > 0);
    assert_eq!(table.stmt_capacity(), 32);

    let cache = table.statement_cache().expect("co-located statement cache");
    assert_eq!(cache.capacity(), 32);

    let sql = b"SELECT * FROM orders WHERE tenant_id = $1";
    let compiled = b"SELECT * FROM orders WHERE tenant_id = :p0";
    let plan = b"\x91\xa2p0";

    assert!(cache.insert(1, sql, 1, compiled, plan));

    // Exhaust all leases while statement cache is populated
    let mut grants = Vec::new();
    for i in 0..6 {
        grants.push(table.try_acquire(2000 + i, 0, (i as u64) + 1).unwrap());
    }
    assert_eq!(table.stats().active_leases, 6);

    // Verify statement cache entry is completely unaffected by lease mutations
    let entry = cache.lookup(1, sql).expect("statement entry present");
    assert_eq!(entry.compiled_sql, compiled);
    assert_eq!(entry.param_plan, plan);

    // Attach a second handle from the same underlying FD/handle
    #[cfg(any(unix, windows))]
    if let Some(handle) = table.region_handle() {
        let dup_handle = dup_shm_handle(handle);
        let region2 = ShmRegion::from_fd(dup_handle, table.region_size()).unwrap();
        let table2 = ShmLeaseTable::attach_region(region2).unwrap();
        let cache2 = table2.statement_cache().expect("attached statement cache");
        let entry2 = cache2.lookup(1, sql).expect("shared across fd");
        assert_eq!(entry2.compiled_sql, compiled);
    }

    // Invalidate all statements and verify leases remain intact
    cache.invalidate_all();
    assert_eq!(cache.lookup(1, sql), None);
    assert_eq!(table.stats().active_leases, 6);

    for g in grants {
        table.release(g.slot_index, g.generation).unwrap();
    }
    assert_eq!(table.stats().active_leases, 0);
}

#[test]
fn test_active_leases_for_worker_and_reclaim_worker() {
    let req_size = ShmLeaseTable::required_size_with_statements(4, 2, 16);
    let region = ShmRegion::create(req_size).unwrap();
    let table = ShmLeaseTable::init_in_region_with_statements(region, 4, 2, 16).unwrap();

    let g1 = table.try_acquire(777, 0, 3).unwrap();
    let g2 = table.try_acquire(888, 0, 5).unwrap();
    let g3 = table.try_acquire(777, 0, 3).unwrap();

    let worker_777 = table.active_leases_for_worker(777);
    assert_eq!(worker_777.len(), 2);
    assert!(worker_777.contains(&(3, g1.slot_index, g1.generation)));
    assert!(worker_777.contains(&(3, g3.slot_index, g3.generation)));

    let worker_888 = table.active_leases_for_worker(888);
    assert_eq!(worker_888, vec![(5, g2.slot_index, g2.generation)]);

    let reclaimed = table.reclaim_worker(777);
    assert_eq!(reclaimed, 2);
    assert!(table.active_leases_for_worker(777).is_empty());
    assert_eq!(table.stats().active_leases, 1);

    table.release(g2.slot_index, g2.generation).unwrap();
    assert_eq!(table.stats().active_leases, 0);
}

#[test]
fn test_channel_ring_publish_drain_and_multi_channel_isolation() {
    let req_size = ShmLeaseTable::required_size_with_statements(4, 2, 16);
    let region = ShmRegion::create(req_size).unwrap();
    let table = ShmLeaseTable::init_in_region_with_statements(region, 4, 2, 16).unwrap();

    assert!(table.publish_channel(b"cache_invalidate", b"users:1", 100, Some(b"0:1")));
    assert!(table.publish_channel(b"tx_events", b"commit:99", 200, None));
    assert!(table.publish_channel(b"cache_invalidate", b"users:2", 300, Some(b"1:2")));

    let inv_frames = table.drain_channel(b"cache_invalidate");
    assert_eq!(inv_frames.len(), 2);
    assert_eq!(inv_frames[0].channel, b"cache_invalidate");
    assert_eq!(inv_frames[0].payload, b"users:1");
    assert_eq!(inv_frames[0].timestamp_ns, 100);
    assert_eq!(inv_frames[0].lease_id.as_deref(), Some(&b"0:1"[..]));
    assert_eq!(inv_frames[1].payload, b"users:2");
    assert_eq!(inv_frames[1].timestamp_ns, 300);
    assert_eq!(inv_frames[1].lease_id.as_deref(), Some(&b"1:2"[..]));

    // Second drain of cache_invalidate is empty
    assert!(table.drain_channel(b"cache_invalidate").is_empty());

    // tx_events was not disturbed by draining cache_invalidate
    let tx_frames = table.drain_channel(b"tx_events");
    assert_eq!(tx_frames.len(), 1);
    assert_eq!(tx_frames[0].payload, b"commit:99");
    assert_eq!(tx_frames[0].lease_id, None);
}

#[test]
fn test_invalid_huge_capacities_fail_loudly_without_overflow() {
    let region = ShmRegion::create(ShmLeaseTable::required_size_with_statements(2, 0, 0)).unwrap();
    assert_eq!(
        ShmLeaseTable::init_in_region_with_statements(region, u32::MAX, 1, 0).err(),
        Some(BrokerError::InvalidCapacity)
    );
    let region2 = ShmRegion::create(ShmLeaseTable::required_size_with_statements(2, 0, 0)).unwrap();
    assert_eq!(
        ShmLeaseTable::init_in_region_with_statements(region2, 2, 0, u32::MAX).err(),
        Some(BrokerError::InvalidCapacity)
    );
    assert!(ShmLeaseTable::required_size_with_statements(4096, 0, u32::MAX) > 0);
}

#[test]
fn test_reap_expired_does_not_reap_reacquired_same_pid_lease_aba() {
    let req_size = ShmLeaseTable::required_size_with_statements(1, 0, 0);
    let region = ShmRegion::create(req_size).unwrap();
    let table = Arc::new(ShmLeaseTable::init_in_region_with_statements(region, 1, 0, 0).unwrap());

    let old = table.try_acquire(4242, 10_000_000, 1).unwrap();
    table.release(old.slot_index, old.generation).unwrap();
    let fresh = table.try_acquire(4242, 60_000_000_000, 1).unwrap();
    assert_ne!(fresh.generation, old.generation);

    let future = fresh.acquired_ns.saturating_add(50_000_000);
    assert_eq!(table.reap_expired(future), 0);
    assert_eq!(table.stats().active_leases, 1);

    let slot = table.slot(old.slot_index);
    let stale_raw = pack_state_pid(SLOT_STATE_PRIMARY, 4242);
    assert_eq!(
        table.release_claimed_slot(
            slot,
            stale_raw,
            Some(old.generation),
            true,
            &table.header().total_expired,
            ReleaseKind::Expire,
        ),
        Err(BrokerError::GenerationMismatch)
    );
    assert_eq!(table.stats().active_leases, 1);
    table.release(fresh.slot_index, fresh.generation).unwrap();
}

#[test]
fn test_concurrent_register_partition_deduplicates_identical_keys() {
    let req_size = ShmLeaseTable::required_size_with_statements(8, 2, 0);
    let region = ShmRegion::create(req_size).unwrap();
    let table = Arc::new(ShmLeaseTable::init_in_region_with_statements(region, 8, 2, 0).unwrap());

    let key = stable_hash64(b"shared-partition-race");
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let ids: Vec<u16> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(8);
        for _ in 0..8 {
            let t = Arc::clone(&table);
            let b = Arc::clone(&barrier);
            handles.push(s.spawn(move || {
                b.wait();
                t.register_partition(PoolPartitionSpec {
                    pool_key_hash: key,
                    pool_size: 2,
                    max_overflow: 1,
                })
                .unwrap()
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let first = ids[0];
    assert!(ids.iter().all(|&id| id == first));
    assert_eq!(table.header().partition_count.0.load(Ordering::Acquire), 1);
}

#[test]
fn test_quarantine_and_dispose_never_underflows_partition_counter() {
    let req_size = ShmLeaseTable::required_size_with_statements(2, 0, 0);
    let region = ShmRegion::create(req_size).unwrap();
    let table = Arc::new(ShmLeaseTable::init_in_region_with_statements(region, 2, 0, 0).unwrap());

    let key = stable_hash64(b"quarantine-dispose-race");
    let part = table
        .register_partition(PoolPartitionSpec {
            pool_key_hash: key,
            pool_size: 1,
            max_overflow: 0,
        })
        .unwrap();
    let grant = table.try_acquire_in(part, 5150, 0, key).unwrap().unwrap();
    assert_eq!(
        table.dispose_quarantined(grant.slot_index, grant.generation),
        Err(BrokerError::InvalidState)
    );
    table
        .quarantine(grant.slot_index, grant.generation)
        .unwrap();
    let stats = table.partition_stats(key).unwrap();
    assert_eq!(stats.quarantined, 1);
    table
        .dispose_quarantined(grant.slot_index, grant.generation)
        .unwrap();
    let after = table.partition_stats(key).unwrap();
    assert_eq!(after.quarantined, 0);
    assert_eq!(after.total_disposed, 1);
}

#[test]
fn test_reclaim_worker_steals_stalled_claiming_slot_without_underflow() {
    let req_size = ShmLeaseTable::required_size_with_statements(2, 0, 0);
    let region = ShmRegion::create(req_size).unwrap();
    let table = Arc::new(ShmLeaseTable::init_in_region_with_statements(region, 2, 0, 0).unwrap());

    assert_eq!(
        table.slot(0).partition_id.load(Ordering::Acquire),
        NO_PARTITION
    );
    assert_eq!(
        table.slot(1).partition_id.load(Ordering::Acquire),
        NO_PARTITION
    );

    let key = stable_hash64(b"stalled-claim");
    let part = table
        .register_partition(PoolPartitionSpec {
            pool_key_hash: key,
            pool_size: 2,
            max_overflow: 0,
        })
        .unwrap();

    let grant = table
        .try_acquire_in(part, u32::MAX, 0, key)
        .unwrap()
        .unwrap();
    let slot = table.slot(grant.slot_index);
    let worker_raw = pack_state_pid(SLOT_STATE_PRIMARY, u32::MAX);
    let claiming_raw = pack_state_pid(SLOT_STATE_CLAIMING, u32::MAX);
    assert!(
        slot.state_and_pid
            .compare_exchange(
                worker_raw,
                claiming_raw,
                Ordering::AcqRel,
                Ordering::Acquire
            )
            .is_ok()
    );

    let barrier = Arc::new(std::sync::Barrier::new(2));
    let t_reclaim = Arc::clone(&table);
    let b_reclaim = Arc::clone(&barrier);
    let handle = std::thread::spawn(move || {
        b_reclaim.wait();
        t_reclaim.reclaim_worker_leases(u32::MAX)
    });

    barrier.wait();
    while slot.state_and_pid.load(Ordering::Acquire) == claiming_raw {
        std::thread::yield_now();
    }
    assert!(
        slot.state_and_pid
            .compare_exchange(
                claiming_raw,
                pack_state_pid(SLOT_STATE_RECLAIMING, u32::MAX),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
    );

    let reclaimed = handle.join().unwrap();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].slot_index, grant.slot_index);
    assert_eq!(reclaimed[0].generation, grant.generation + 1);
    assert_eq!(reclaimed[0].pool_id, Some(part));
    assert_eq!(table.partition_stats(key).unwrap().quarantined, 1);

    let g2 = table.try_acquire_in(part, 6262, 0, key).unwrap().unwrap();
    let slot2 = table.slot(g2.slot_index);
    let worker2_raw = pack_state_pid(SLOT_STATE_PRIMARY, 6262);
    let claiming2_raw = pack_state_pid(SLOT_STATE_CLAIMING, 6262);
    assert!(
        slot2
            .state_and_pid
            .compare_exchange(
                worker2_raw,
                claiming2_raw,
                Ordering::AcqRel,
                Ordering::Acquire
            )
            .is_ok()
    );
    assert_eq!(table.reclaim_worker(6262), 1);

    table
        .dispose_quarantined(reclaimed[0].slot_index, reclaimed[0].generation)
        .unwrap();
    assert_eq!(table.stats().active_leases, 0);
    assert_eq!(table.stats().quarantined, 0);
    let end_stats = table.partition_stats(key).unwrap();
    assert_eq!(end_stats.active_leases, 0);
    assert_eq!(end_stats.quarantined, 0);
    assert_eq!(end_stats.total_disposed, 1);
    assert_eq!(end_stats.total_reclaimed, 2);
}

#[test]
fn test_concurrent_reclaim_vs_heartbeat_release_and_quarantine_preserves_invariants() {
    let req_size = ShmLeaseTable::required_size_with_statements(4, 2, 0);
    let region = ShmRegion::create(req_size).unwrap();
    let table = Arc::new(ShmLeaseTable::init_in_region_with_statements(region, 4, 2, 0).unwrap());

    let key = stable_hash64(b"concurrent-reclaim-stress");
    let part = table
        .register_partition(PoolPartitionSpec {
            pool_key_hash: key,
            pool_size: 4,
            max_overflow: 2,
        })
        .unwrap();

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let barrier = Arc::new(std::sync::Barrier::new(3));
    std::thread::scope(|s| {
        let t1 = Arc::clone(&table);
        let b1 = Arc::clone(&barrier);
        let s1 = Arc::clone(&stop);
        let worker = s.spawn(move || {
            b1.wait();
            for iter in 0..400u64 {
                if let Ok(Some(g)) = t1.try_acquire_in(part, 8888, 0, key) {
                    let _ = t1.heartbeat(g.slot_index, g.generation);
                    if iter % 3 == 0 {
                        if t1.quarantine(g.slot_index, g.generation).is_ok() {
                            let _ = t1.dispose_quarantined(g.slot_index, g.generation);
                        }
                    } else {
                        let _ = t1.release(g.slot_index, g.generation);
                    }
                }
            }
            s1.store(true, Ordering::Release);
        });

        let t2 = Arc::clone(&table);
        let b2 = Arc::clone(&barrier);
        let s2 = Arc::clone(&stop);
        let reaper = s.spawn(move || {
            b2.wait();
            while !s2.load(Ordering::Acquire) {
                for r in t2.reclaim_worker_leases(8888) {
                    let _ = t2.dispose_quarantined(r.slot_index, r.generation);
                }
                std::thread::yield_now();
            }
        });

        barrier.wait();
        worker.join().unwrap();
        reaper.join().unwrap();
    });

    for r in table.reclaim_worker_leases(8888) {
        let _ = table.dispose_quarantined(r.slot_index, r.generation);
    }
    assert_eq!(table.stats().active_leases, 0);
    assert_eq!(table.stats().quarantined, 0);
    let pstats = table.partition_stats(key).unwrap();
    assert_eq!(pstats.active_leases, 0);
    assert_eq!(pstats.quarantined, 0);
}

#[test]
fn test_broker_section_offset_alignment_and_bounds_rejection() {
    let req_size = ShmStatementCache::required_size(16);
    let padded_region = Arc::new(ShmRegion::create(req_size + 64).unwrap());
    assert_eq!(
        ShmStatementCache::from_region_at_offset(Arc::clone(&padded_region), 1, 16, false).err(),
        Some(BrokerError::MisalignedRegion {
            offset: 1,
            align: std::mem::align_of::<ShmStatementHeader>(),
        })
    );

    let exact_region = Arc::new(ShmRegion::create(req_size).unwrap());
    let actual_len = exact_region.len();
    let oversized_offset = actual_len & !63;
    assert_eq!(
        ShmStatementCache::from_region_at_offset(Arc::clone(&exact_region), 1, 16, false).err(),
        Some(BrokerError::MisalignedRegion {
            offset: 1,
            align: std::mem::align_of::<ShmStatementHeader>(),
        })
    );
    assert_eq!(
        ShmStatementCache::from_region_at_offset(
            Arc::clone(&exact_region),
            oversized_offset,
            16,
            false,
        )
        .err(),
        Some(BrokerError::RegionTooSmall {
            expected: oversized_offset + req_size,
            actual: actual_len,
        })
    );
    assert_eq!(
        ShmStatementCache::from_region_at_offset(
            Arc::clone(&exact_region),
            usize::MAX - 63,
            16,
            false,
        )
        .err(),
        Some(BrokerError::RegionTooSmall {
            expected: usize::MAX,
            actual: actual_len,
        })
    );

    let lease_req = ShmLeaseTable::required_size_with_statements(2, 0, 0);
    let mut backing = vec![0u8; lease_req.max(req_size) + 128];
    let raw_ptr = backing.as_mut_ptr();
    let align_pad = (64 - (raw_ptr as usize % 64)) % 64;
    // SAFETY: `backing` is at least `lease_req.max(req_size) + 128` bytes, so `align_pad + 1`
    // leaves at least `lease_req.max(req_size)` valid bytes.
    let unaligned_ptr = unsafe { raw_ptr.add(align_pad + 1) };
    // SAFETY: `unaligned_ptr` points into `backing` and spans `req_size` valid bytes.
    let unaligned_stmt_region = unsafe { Arc::new(ShmRegion::from_raw(unaligned_ptr, req_size)) };
    assert_eq!(
        ShmStatementCache::from_region_at_offset(unaligned_stmt_region, 0, 16, false).err(),
        Some(BrokerError::MisalignedRegion {
            offset: 0,
            align: std::mem::align_of::<ShmStatementHeader>(),
        })
    );
    // SAFETY: `unaligned_ptr` points into `backing` and spans `lease_req` valid bytes.
    let unaligned_lease_region = unsafe { ShmRegion::from_raw(unaligned_ptr, lease_req) };
    assert_eq!(
        ShmLeaseTable::attach_region(unaligned_lease_region).err(),
        Some(BrokerError::MisalignedRegion {
            offset: 0,
            align: std::mem::align_of::<ShmLeaseHeader>(),
        })
    );

    let table_region = ShmRegion::create(lease_req).unwrap();
    let table = ShmLeaseTable::init_in_region_with_statements(table_region, 2, 0, 0).unwrap();
    let orig_channel_offset = table.header().channel_offset;
    assert!(table.channel_header_and_slots().is_some());

    // SAFETY: `table.header` is a valid initialized `ShmLeaseHeader` with exclusive access in this test.
    unsafe {
        (&mut *table.header).channel_offset = orig_channel_offset + 1;
    }
    assert!(table.channel_header_and_slots().is_none());

    // SAFETY: `table.header` is a valid initialized `ShmLeaseHeader` with exclusive access in this test.
    unsafe {
        (&mut *table.header).channel_offset = (usize::MAX - 63) as u64;
    }
    assert!(table.channel_header_and_slots().is_none());

    // SAFETY: `table.header` is a valid initialized `ShmLeaseHeader` with exclusive access in this test.
    unsafe {
        (&mut *table.header).channel_offset = table.region.len() as u64;
    }
    assert!(table.channel_header_and_slots().is_none());

    // SAFETY: `table.header` is a valid initialized `ShmLeaseHeader` with exclusive access in this test.
    unsafe {
        (&mut *table.header).channel_offset = orig_channel_offset;
    }
    assert!(table.channel_header_and_slots().is_some());
}

#[test]
fn test_wait_for_wake_immediate_timeout_and_release_modes() {
    let req = ShmLeaseTable::required_size_with_statements(2, 0, 0);
    let region = ShmRegion::create(req).unwrap();
    let table = Arc::new(ShmLeaseTable::init_in_region_with_statements(region, 2, 0, 0).unwrap());
    assert_eq!(table.partition_count(), 0);

    let initial_seq = table.wake_seq();
    assert_eq!(
        table.wait_for_wake(initial_seq, Duration::ZERO),
        initial_seq
    );
    assert_eq!(table.stats().waiting_threads, 0);

    let grant = table.try_acquire(1, 0, 0).unwrap();
    table.release(grant.slot_index, grant.generation).unwrap();
    let bumped_seq = table.wake_seq();
    assert_ne!(bumped_seq, initial_seq);
    assert_eq!(
        table.wait_for_wake(initial_seq, Duration::from_secs(1)),
        bumped_seq
    );
    assert_eq!(table.stats().waiting_threads, 0);

    let timed_out_seq = table.wait_for_wake(bumped_seq, Duration::from_millis(5));
    assert_eq!(timed_out_seq, bumped_seq);
    assert_eq!(table.stats().waiting_threads, 0);

    let held = table.try_acquire(1, 0, 0).unwrap();
    let wait_seq = table.wake_seq();
    let waiter_table = Arc::clone(&table);
    let waiter =
        std::thread::spawn(move || waiter_table.wait_for_wake(wait_seq, Duration::from_secs(2)));
    while table.stats().waiting_threads == 0 {
        std::thread::yield_now();
    }
    table.release(held.slot_index, held.generation).unwrap();
    let woken_seq = waiter.join().unwrap();
    assert_ne!(woken_seq, wait_seq);
    assert_eq!(table.stats().waiting_threads, 0);

    let p0 = table
        .register_partition(PoolPartitionSpec {
            pool_key_hash: 101,
            pool_size: 1,
            max_overflow: 0,
        })
        .unwrap();
    assert_eq!(table.partition_count(), 1);
    let held_p0 = table.try_acquire_in(p0, 1, 0, 101).unwrap().unwrap();
    let p0_seq = table.wake_seq();
    let p0_table = Arc::clone(&table);
    let p0_waiter =
        std::thread::spawn(move || p0_table.wait_for_wake(p0_seq, Duration::from_secs(2)));
    while table.stats().waiting_threads == 0 {
        std::thread::yield_now();
    }
    table
        .release(held_p0.slot_index, held_p0.generation)
        .unwrap();
    assert_ne!(p0_waiter.join().unwrap(), p0_seq);
    assert_eq!(table.stats().waiting_threads, 0);

    let p1 = table
        .register_partition(PoolPartitionSpec {
            pool_key_hash: 202,
            pool_size: 1,
            max_overflow: 0,
        })
        .unwrap();
    assert_eq!(table.partition_count(), 2);
    let held_p1 = table.try_acquire_in(p1, 1, 0, 202).unwrap().unwrap();
    let multi_seq = table.wake_seq();
    let w1_table = Arc::clone(&table);
    let w2_table = Arc::clone(&table);
    let w1 = std::thread::spawn(move || w1_table.wait_for_wake(multi_seq, Duration::from_secs(2)));
    let w2 = std::thread::spawn(move || w2_table.wait_for_wake(multi_seq, Duration::from_secs(2)));
    while table.stats().waiting_threads < 2 {
        std::thread::yield_now();
    }
    table
        .release(held_p1.slot_index, held_p1.generation)
        .unwrap();
    assert_ne!(w1.join().unwrap(), multi_seq);
    assert_ne!(w2.join().unwrap(), multi_seq);
    assert_eq!(table.stats().waiting_threads, 0);
}

#[cfg(unix)]
#[test]
fn test_publish_channel_evicting_ready_slot_unlinks_overflow_frame() {
    let req = ShmLeaseTable::required_size_with_statements(2, 0, 0);
    let region = ShmRegion::create(req).unwrap();
    let table = ShmLeaseTable::init_in_region_with_statements(region, 2, 0, 0).unwrap();

    let payload = vec![b'x'; 1024];
    let overflow_frame =
        crate::ipc::encode_shm_pubsub_channel_frame("events", &payload, None).unwrap();
    let (ovf_len, ovf_name) = crate::ipc::parse_shm_pubsub_overflow_frame(&overflow_frame).unwrap();
    let ovf_name = ovf_name.to_owned();
    assert!(ShmRegion::open_named(&ovf_name, ovf_len).is_ok());

    assert!(table.publish_channel(crate::bridge::SHM_PUBSUB_CHANNEL, &overflow_frame, 1, None));
    for seq in 2..=(DEFAULT_CHANNEL_CAPACITY as u64) {
        let inline = crate::ipc::encode_shm_pubsub_channel_frame("events", b"ok", None).unwrap();
        assert!(table.publish_channel(crate::bridge::SHM_PUBSUB_CHANNEL, &inline, seq, None));
    }
    assert!(ShmRegion::open_named(&ovf_name, ovf_len).is_ok());

    let evictor = crate::ipc::encode_shm_pubsub_channel_frame("events", b"evict", None).unwrap();
    assert!(table.publish_channel(
        crate::bridge::SHM_PUBSUB_CHANNEL,
        &evictor,
        DEFAULT_CHANNEL_CAPACITY as u64 + 1,
        None,
    ));

    assert!(ShmRegion::open_named(&ovf_name, ovf_len).is_err());
    let drained = table.drain_channel(crate::bridge::SHM_PUBSUB_CHANNEL);
    assert_eq!(drained.len(), DEFAULT_CHANNEL_CAPACITY as usize);
    assert_eq!(
        drained.last().unwrap().timestamp_ns,
        DEFAULT_CHANNEL_CAPACITY as u64 + 1
    );
}

#[test]
fn test_attach_region_validates_partition_and_channel_offsets() {
    let req = ShmLeaseTable::required_size_with_statements(2, 0, 8);
    let align = std::mem::align_of::<ShmLeaseHeader>();
    let mut backing = vec![0u8; req + align];
    let raw_ptr = backing.as_mut_ptr();
    let pad = (align - (raw_ptr as usize % align)) % align;
    // SAFETY: `backing` has `req + align` bytes, so `raw_ptr.add(pad)` is `align`-aligned and spans `req` bytes.
    let aligned_ptr = unsafe { raw_ptr.add(pad) };

    // SAFETY: `aligned_ptr` points into `backing` and spans `req` valid bytes.
    let init_region = unsafe { ShmRegion::from_raw(aligned_ptr, req) };
    let table = ShmLeaseTable::init_in_region_with_statements(init_region, 2, 0, 8).unwrap();
    drop(table);

    // SAFETY: No `ShmLeaseTable` is alive; `aligned_ptr` holds an initialized `ShmLeaseHeader`.
    let hdr = unsafe { &mut *(aligned_ptr as *mut ShmLeaseHeader) };
    let orig_part_off = hdr.partition_offset;
    let orig_chan_off = hdr.channel_offset;
    let orig_chan_cap = hdr.channel_capacity;

    hdr.partition_offset = orig_part_off - 8;
    // SAFETY: `aligned_ptr` spans `req` valid bytes in `backing`.
    let r1 = unsafe { ShmRegion::from_raw(aligned_ptr, req) };
    assert_eq!(
        ShmLeaseTable::attach_region(r1).err(),
        Some(BrokerError::InvalidCapacity)
    );

    // SAFETY: No `ShmLeaseTable` is alive; `aligned_ptr` holds `ShmLeaseHeader`.
    let hdr = unsafe { &mut *(aligned_ptr as *mut ShmLeaseHeader) };
    hdr.partition_offset = orig_part_off + 64;
    // SAFETY: `aligned_ptr` spans `req` valid bytes in `backing`.
    let r2 = unsafe { ShmRegion::from_raw(aligned_ptr, req) };
    assert_eq!(
        ShmLeaseTable::attach_region(r2).err(),
        Some(BrokerError::InvalidCapacity)
    );

    // SAFETY: No `ShmLeaseTable` is alive; `aligned_ptr` holds `ShmLeaseHeader`.
    let hdr = unsafe { &mut *(aligned_ptr as *mut ShmLeaseHeader) };
    hdr.partition_offset = orig_part_off;
    hdr.channel_offset = orig_chan_off - 64;
    // SAFETY: `aligned_ptr` spans `req` valid bytes in `backing`.
    let r3 = unsafe { ShmRegion::from_raw(aligned_ptr, req) };
    assert_eq!(
        ShmLeaseTable::attach_region(r3).err(),
        Some(BrokerError::InvalidCapacity)
    );

    // SAFETY: No `ShmLeaseTable` is alive; `aligned_ptr` holds `ShmLeaseHeader`.
    let hdr = unsafe { &mut *(aligned_ptr as *mut ShmLeaseHeader) };
    hdr.channel_offset = req as u64;
    // SAFETY: `aligned_ptr` spans `req` valid bytes in `backing`.
    let r4 = unsafe { ShmRegion::from_raw(aligned_ptr, req) };
    assert_eq!(
        ShmLeaseTable::attach_region(r4).err(),
        Some(BrokerError::InvalidCapacity)
    );

    // SAFETY: No `ShmLeaseTable` is alive; `aligned_ptr` holds `ShmLeaseHeader`.
    let hdr = unsafe { &mut *(aligned_ptr as *mut ShmLeaseHeader) };
    hdr.channel_offset = orig_chan_off;
    hdr.channel_capacity = 0;
    // SAFETY: `aligned_ptr` spans `req` valid bytes in `backing`.
    let r5 = unsafe { ShmRegion::from_raw(aligned_ptr, req) };
    assert_eq!(
        ShmLeaseTable::attach_region(r5).err(),
        Some(BrokerError::InvalidCapacity)
    );

    // SAFETY: No `ShmLeaseTable` is alive; `aligned_ptr` holds `ShmLeaseHeader`.
    let hdr = unsafe { &mut *(aligned_ptr as *mut ShmLeaseHeader) };
    hdr.channel_capacity = orig_chan_cap;
    // SAFETY: `aligned_ptr` spans `req` valid bytes in `backing`.
    let r6 = unsafe { ShmRegion::from_raw(aligned_ptr, req) };
    assert!(ShmLeaseTable::attach_region(r6).is_ok());
}

#[cfg(any(unix, windows))]
#[test]
fn test_named_lease_table_create_open_and_unlink() {
    let name = next_test_shm_name("lco");
    let (created, created_stmt) =
        ShmLeaseTable::create_with_partitions(&name, 3, 1, 16, 4).unwrap();
    assert_eq!(created.pool_size(), 3);
    assert_eq!(created.max_overflow(), 1);
    assert_eq!(created.max_partitions(), 4);
    assert!(created.region_handle().is_some());
    assert!(created_stmt.insert(1, b"SELECT 1", 0, b"SELECT 1", b""));

    let (opened, opened_stmt) =
        ShmLeaseTable::open_with_partitions(&name, Some(3), Some(1), Some(16), Some(4)).unwrap();
    assert_eq!(opened.region_id(), created.region_id());
    assert_eq!(opened.max_partitions(), 4);
    let entry = opened_stmt
        .lookup(1, b"SELECT 1")
        .expect("statement entry visible through opened table");
    assert_eq!(entry.compiled_sql, b"SELECT 1");

    let mismatch = ShmLeaseTable::open_with_partitions(&name, Some(4), None, None, None);
    assert!(matches!(mismatch, Err(BrokerError::SegmentInUse { .. })));

    drop(opened_stmt);
    drop(opened);
    drop(created_stmt);
    assert!(created.unlink());
    assert!(!created.unlink());
}

#[cfg(any(unix, windows))]
#[test]
fn test_named_lease_table_open_or_create_and_statement_cache_named() {
    let lease_name = next_test_shm_name("loc");
    let (first, first_stmt, was_created) = ShmLeaseTable::open_or_create_with_partitions(
        &lease_name,
        2,
        1,
        8,
        DEFAULT_POOL_PARTITIONS,
    )
    .unwrap();
    assert!(was_created);
    assert!(first_stmt.insert(2, b"SELECT 2", 0, b"SELECT 2", b""));

    let (second, second_stmt, was_created_2) = ShmLeaseTable::open_or_create_with_partitions(
        &lease_name,
        2,
        1,
        8,
        DEFAULT_POOL_PARTITIONS,
    )
    .unwrap();
    assert!(!was_created_2);
    assert_eq!(second.region_id(), first.region_id());
    assert!(second_stmt.lookup(2, b"SELECT 2").is_some());

    let mismatch = ShmLeaseTable::open_or_create_with_partitions(
        &lease_name,
        4,
        1,
        8,
        DEFAULT_POOL_PARTITIONS,
    );
    assert!(matches!(mismatch, Err(BrokerError::SegmentInUse { .. })));

    drop(second_stmt);
    drop(second);
    drop(first_stmt);
    assert!(first.unlink());

    let stmt_name = next_test_shm_name("stn");
    let (sc1, sc1_created) = ShmStatementCache::open_or_create_named(&stmt_name, 8).unwrap();
    assert!(sc1_created);
    assert!(sc1.insert(3, b"SELECT 3", 0, b"SELECT 3", b""));

    let (sc2, sc2_created) = ShmStatementCache::open_or_create_named(&stmt_name, 8).unwrap();
    assert!(!sc2_created);
    assert!(sc2.lookup(3, b"SELECT 3").is_some());

    let sc_mismatch = ShmStatementCache::open_or_create_named(&stmt_name, 16);
    assert!(matches!(sc_mismatch, Err(BrokerError::SegmentInUse { .. })));

    drop(sc2);
    assert!(sc1.unlink());
    assert!(!sc1.unlink());
}
