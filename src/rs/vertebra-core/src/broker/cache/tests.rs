use super::layout::{
    SHM_CACHE_DEFAULT_ARENA_MIN_BYTES, SHM_CACHE_MAX_ARENA_BYTES,
    SHM_CACHE_MAX_CONFIGURABLE_VALUE_BYTES, SHM_CACHE_PROBE_STEPS,
};
use super::*;
use crate::broker::monotonic_now_ns;

fn unique_test_shm_name(prefix: &str) -> String {
    static TEST_SHM_SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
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
    let cache =
        SharedCache::from_region_at_offset(Arc::new(region), 0, cap, max_val, arena_bytes, true)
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
    let cache =
        SharedCache::from_region_at_offset(Arc::new(region), 0, cap, max_val, arena_bytes, true)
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
    payload.extend((1..len).map(|i| ((key_idx * 31 + len * 7 + usize::from(tag) + i) % 251) as u8));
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
                    || (h.load(Ordering::Acquire) < MIN_READER_HITS && iter < MAX_WRITER_ITERATIONS)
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
    assert_eq!(SharedCache::unpack_arena_ticket(stalled_ticket), (1, 0));

    // Two more large writes lap the ring; the second lands on the stalled reservation.
    assert!(cache.set(b"filler", &vec![0xB1u8; 1024], None));
    assert!(cache.set(b"published", &published_payload, None));
    assert_eq!(
        cache.get(b"published").as_deref(),
        Some(&published_payload[..])
    );

    // The stalled writer resumes and copies over the newer, already published payload.
    cache.write_arena_payload(stalled_ticket, &stalled_payload);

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
        SharedCache::from_region_at_offset(Arc::clone(&region), 0, 16, 4096, 16_384, true).unwrap();
    let large = vec![0x5Au8; 2048];
    assert!(cache.set(b"large", &large, None));

    let attach_err = || {
        SharedCache::from_region_at_offset(Arc::clone(&region), 0, 16, 4096, 16_384, false).err()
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
    let cache =
        SharedCache::from_region_at_offset(Arc::new(region), 0, 16, 4096, 16_384, true).unwrap();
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

#[cfg(any(unix, windows))]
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
    let (attacher, attacher_created) =
        SharedCache::open_or_create_named(&name_large, 16_384, 16, SHM_CACHE_MAX_VALUE_BYTES, 0)
            .unwrap();
    assert!(!attacher_created);
    assert_eq!(attacher.max_value_bytes(), 65_536);
    assert_eq!(attacher.arena_bytes(), SHM_CACHE_DEFAULT_ARENA_MIN_BYTES);
    assert_eq!(
        attacher.get(b"shared:large").as_deref(),
        Some(&large_val[..])
    );
    drop(attacher);
    creator.unlink();

    // Reverse direction: inline-only creator, large-value attacher adopts creator's 856B limit.
    let name_inline = unique_test_shm_name("test-shm-inline");
    let (inline_creator, inline_created) =
        SharedCache::open_or_create_named(&name_inline, 16_384, 16, SHM_CACHE_MAX_VALUE_BYTES, 0)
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
    drop(large_attacher);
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

#[test]
fn test_shm_cache_invalidation_publishes_empty_prefix_and_collapses_ring_overflow() {
    use crate::broker::{DEFAULT_CHANNEL_CAPACITY, ShmLeaseTable};

    let req_size = SharedCache::required_size(128, 0);
    let region = Arc::new(ShmRegion::create(req_size).unwrap());
    let cache = SharedCache::from_region_at_offset(
        Arc::clone(&region),
        0,
        128,
        SHM_CACHE_MAX_VALUE_BYTES,
        0,
        true,
    )
    .unwrap();
    let table_req = ShmLeaseTable::required_size_with_statements(2, 0, 0);
    let table_region = ShmRegion::create(table_req).unwrap();
    let table =
        Arc::new(ShmLeaseTable::init_in_region_with_statements(table_region, 2, 0, 0).unwrap());
    cache.attach_lease_table(Arc::clone(&table));

    assert_eq!(cache.invalidate_prefix(b"ns:absent:"), 0);
    assert_eq!(
        cache.drain_invalidations(64),
        vec![b"\xffns:absent:".to_vec()]
    );

    for idx in 0..8u32 {
        let key = format!("ns:k{idx}");
        assert!(cache.set(key.as_bytes(), b"v", None));
    }
    assert_eq!(cache.drain_invalidations(4), vec![Vec::<u8>::new()]);

    for idx in 0..(DEFAULT_CHANNEL_CAPACITY + 8) {
        let key = format!("ns:ovf:{idx}");
        assert!(cache.set(key.as_bytes(), b"v", None));
    }
    assert_eq!(cache.drain_invalidations(64), vec![Vec::<u8>::new()]);

    assert!(cache.set(b"ns:single", b"v", None));
    for _ in 0..(DEFAULT_CHANNEL_CAPACITY + 4) {
        assert!(table.publish_channel(b"other:chan", b"x", 0, None));
    }
    assert_eq!(cache.drain_invalidations(64), vec![Vec::<u8>::new()]);
}

#[test]
fn test_shm_cache_arena_reclaims_expired_before_evicting_live_entries() {
    let cap = 64u32;
    let max_val = 4096usize;
    let arena_bytes = 16_384usize;
    let region = ShmRegion::create(SharedCache::required_size(cap, arena_bytes)).unwrap();
    let cache =
        SharedCache::from_region_at_offset(Arc::new(region), 0, cap, max_val, arena_bytes, true)
            .unwrap();

    let v_exp1 = vec![0x11u8; 4096];
    let v_keep1 = vec![0x22u8; 4096];
    let v_exp2 = vec![0x33u8; 4096];
    let v_keep2 = vec![0x44u8; 4096];
    assert!(cache.set(b"exp:1", &v_exp1, Some(60_000_000_000)));
    assert!(cache.set(b"keep:1", &v_keep1, None));
    assert!(cache.set(b"exp:2", &v_exp2, Some(60_000_000_000)));
    assert!(cache.set(b"keep:2", &v_keep2, Some(600_000_000_000)));

    for key in [b"exp:1".as_slice(), b"exp:2".as_slice()] {
        let hash = SharedCache::compute_key_hash(key);
        let idx = (0..cache.capacity() as usize)
            .find(|&i| cache.slot(i).key_hash.load(Ordering::Acquire) == hash)
            .unwrap();
        cache.set_slot_expiry_for_test(idx, 1);
    }

    let v_new1 = vec![0x55u8; 4096];
    let v_new2 = vec![0x66u8; 4096];
    assert!(cache.set(b"new:1", &v_new1, None));
    assert!(cache.set(b"new:2", &v_new2, None));

    let st = cache.stats();
    assert_eq!(st.evictions, 0);
    assert!(st.expirations >= 2);
    assert_eq!(cache.get(b"keep:1").as_deref(), Some(&v_keep1[..]));
    assert_eq!(cache.get(b"keep:2").as_deref(), Some(&v_keep2[..]));
    assert_eq!(cache.get(b"new:1").as_deref(), Some(&v_new1[..]));
    assert_eq!(cache.get(b"new:2").as_deref(), Some(&v_new2[..]));
    assert_eq!(cache.get(b"exp:1"), None);
    assert_eq!(cache.get(b"exp:2"), None);
}

#[test]
fn test_shm_cache_arena_clock_and_soonest_ttl_victim_selection() {
    let cap = 64u32;
    let max_val = 4096usize;
    let arena_bytes = 16_384usize;
    let region = ShmRegion::create(SharedCache::required_size(cap, arena_bytes)).unwrap();
    let cache =
        SharedCache::from_region_at_offset(Arc::new(region), 0, cap, max_val, arena_bytes, true)
            .unwrap();

    let v_short = vec![0xA1u8; 4096];
    let v_mid = vec![0xA2u8; 4096];
    let v_long = vec![0xA3u8; 4096];
    let v_immortal = vec![0xA4u8; 4096];
    assert!(cache.set(b"ttl:short", &v_short, Some(10_000_000_000)));
    assert!(cache.set(b"ttl:mid", &v_mid, Some(60_000_000_000)));
    assert!(cache.set(b"ttl:long", &v_long, Some(600_000_000_000)));
    assert!(cache.set(b"immortal", &v_immortal, None));

    let v_extra1 = vec![0xB1u8; 4096];
    assert!(cache.set(b"extra:1", &v_extra1, Some(600_000_000_000)));
    assert_eq!(cache.stats().evictions, 1);
    assert_eq!(cache.get(b"ttl:short"), None);

    // Refresh `ttl:mid` so it has CLOCK_REF_BIT set while `ttl:long` and `immortal` stay unreferenced.
    assert_eq!(cache.get(b"ttl:mid").as_deref(), Some(&v_mid[..]));

    let v_extra2 = vec![0xB2u8; 4096];
    assert!(cache.set(b"extra:2", &v_extra2, Some(600_000_000_000)));
    assert_eq!(cache.stats().evictions, 2);
    assert_eq!(cache.get(b"ttl:long"), None);
    assert_eq!(cache.get(b"ttl:mid").as_deref(), Some(&v_mid[..]));

    let v_extra3 = vec![0xB3u8; 4096];
    assert!(cache.set(b"extra:3", &v_extra3, Some(600_000_000_000)));
    assert_eq!(cache.stats().evictions, 3);
    assert_eq!(cache.get(b"extra:1"), None);

    let v_extra4 = vec![0xB4u8; 4096];
    assert!(cache.set(b"extra:4", &v_extra4, Some(600_000_000_000)));
    assert_eq!(cache.stats().evictions, 4);
    assert_eq!(cache.get(b"ttl:mid"), None);
    assert_eq!(cache.get(b"immortal").as_deref(), Some(&v_immortal[..]));
}

#[test]
fn test_shm_cache_arena_overwrite_same_key_and_add_no_evict_preserve_evictions() {
    let cap = 64u32;
    let max_val = 4096usize;
    let arena_bytes = 16_384usize;
    let region = ShmRegion::create(SharedCache::required_size(cap, arena_bytes)).unwrap();
    let cache =
        SharedCache::from_region_at_offset(Arc::new(region), 0, cap, max_val, arena_bytes, true)
            .unwrap();

    for i in 1..=4u8 {
        let key = format!("k:{i}");
        assert!(cache.set(key.as_bytes(), &vec![i; 4096], None));
    }
    assert_eq!(cache.stats().evictions, 0);

    // `add(..., evict = false)` must refuse when the arena is full of live entries.
    assert!(!cache.add(b"k:5", &vec![0x55u8; 4096], None, false));
    assert_eq!(cache.stats().evictions, 0);

    // Overwriting an existing key's own large payload reuses its extent with zero evictions.
    let updated_k2 = vec![0x2Au8; 4096];
    assert!(cache.set(b"k:2", &updated_k2, None));
    assert_eq!(cache.stats().evictions, 0);
    assert_eq!(cache.get(b"k:1").as_deref(), Some(&vec![1u8; 4096][..]));
    assert_eq!(cache.get(b"k:2").as_deref(), Some(&updated_k2[..]));
    assert_eq!(cache.get(b"k:3").as_deref(), Some(&vec![3u8; 4096][..]));
    assert_eq!(cache.get(b"k:4").as_deref(), Some(&vec![4u8; 4096][..]));

    // Direct `reserve_and_write_arena` helper also tracks live eviction on a full arena.
    let direct = cache
        .reserve_and_write_arena(&vec![0x99u8; 4096])
        .expect("direct arena reservation succeeds");
    assert!(cache.is_arena_entry_live(direct.ticket, 4096));
    assert_eq!(cache.stats().evictions, 1);
}

#[test]
fn test_shm_cache_concurrent_touch_and_arena_reclamation_no_corruption() {
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;

    let cap = 64u32;
    let max_val = 4096usize;
    let arena_bytes = 16_384usize;
    let region = ShmRegion::create(SharedCache::required_size(cap, arena_bytes)).unwrap();
    let cache = Arc::new(
        SharedCache::from_region_at_offset(Arc::new(region), 0, cap, max_val, arena_bytes, true)
            .unwrap(),
    );

    let hot0 = vec![0xA0u8; 4096];
    let hot1 = vec![0xA1u8; 4096];
    assert!(cache.set(b"hot:0", &hot0, Some(5_000_000)));
    assert!(cache.set(b"hot:1", &hot1, Some(5_000_000)));

    let done = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(4));

    let writer_cache = Arc::clone(&cache);
    let writer_done = Arc::clone(&done);
    let writer_barrier = Arc::clone(&barrier);
    let writer = std::thread::spawn(move || {
        writer_barrier.wait();
        for round in 0..400u32 {
            let slot_idx = round % 8;
            let key = format!("churn:{slot_idx}");
            let fill = ((round % 200) as u8).wrapping_add(1);
            let payload = vec![fill; 4096];
            let ttl = if round % 3 == 0 {
                Some(200_000)
            } else {
                Some(5_000_000)
            };
            let _ = writer_cache.set(key.as_bytes(), &payload, ttl);
            if round % 17 == 0 {
                let _ = writer_cache.set(b"hot:0", &vec![0xA0u8; 4096], Some(5_000_000));
            }
        }
        writer_done.store(true, Ordering::Release);
    });

    let mut touchers = Vec::new();
    for tid in 0..3usize {
        let t_cache = Arc::clone(&cache);
        let t_done = Arc::clone(&done);
        let t_barrier = Arc::clone(&barrier);
        touchers.push(std::thread::spawn(move || {
            t_barrier.wait();
            let mut step = 0usize;
            while !t_done.load(Ordering::Acquire) {
                let key = match (step + tid) % 4 {
                    0 => b"hot:0".to_vec(),
                    1 => b"hot:1".to_vec(),
                    n => format!("churn:{}", (step + n) % 8).into_bytes(),
                };
                let _ = t_cache.touch(&key, Some(50_000_000));
                if let Some(val) = t_cache.get(&key) {
                    assert_eq!(val.len(), 4096, "truncated arena payload");
                    let expected_byte = if key == b"hot:0" {
                        0xA0
                    } else if key == b"hot:1" {
                        0xA1
                    } else {
                        val[0]
                    };
                    assert!(
                        val.iter().all(|&b| b == expected_byte),
                        "corrupt arena payload for {:?}: expected uniform {expected_byte:#x}",
                        String::from_utf8_lossy(&key)
                    );
                }
                step += 1;
            }
        }));
    }

    writer.join().expect("writer thread panicked");
    for h in touchers {
        h.join().expect("toucher thread panicked");
    }
}

#[test]
fn test_shm_cache_arena_dead_owner_lock_recovery_and_seq_wrap() {
    let cap = 64u32;
    let max_val = 4096usize;
    let arena_bytes = 16_384usize;
    let region = ShmRegion::create(SharedCache::required_size(cap, arena_bytes)).unwrap();
    let cache =
        SharedCache::from_region_at_offset(Arc::new(region), 0, cap, max_val, arena_bytes, true)
            .unwrap();

    // Seed arena_lock with a dead PID and verify ArenaLockGuard steals it cleanly.
    let dead_pid: u32 = 0x3FFF_FFFE;
    assert!(!crate::shm::is_pid_alive(dead_pid));
    cache.header().arena_lock.store(dead_pid, Ordering::Release);
    let payload = vec![0x77u8; 4096];
    assert!(cache.set(b"recovered:key", &payload, None));
    assert_eq!(cache.get(b"recovered:key").as_deref(), Some(&payload[..]));

    // Simulate a persistently busy (crashed writer) unrelated slot and verify reclamation skips it.
    let busy_idx = (0..cache.capacity() as usize)
        .find(|&i| cache.slot(i).seq.load(Ordering::Acquire) == 0)
        .unwrap();
    cache.slot(busy_idx).seq.store(3, Ordering::Release);
    for i in 0..6u8 {
        let key = format!("skip-busy:{i}");
        assert!(cache.set(key.as_bytes(), &vec![i.wrapping_add(1); 4096], None));
    }
    cache.slot(busy_idx).seq.store(4, Ordering::Release);

    // Simulate arena_alloc_seq reaching u32::MAX and verify epoch wrap resets cleanly.
    cache
        .header()
        .arena_alloc_seq
        .store(u64::from(u32::MAX), Ordering::Release);
    let post_wrap = vec![0x9Au8; 4096];
    assert!(cache.set(b"post:wrap", &post_wrap, None));
    assert_eq!(cache.get(b"post:wrap").as_deref(), Some(&post_wrap[..]));
    assert_eq!(cache.header().arena_alloc_seq.load(Ordering::Acquire), 1);
}

#[test]
fn test_shm_cache_arena_concurrent_add_duplicate_no_spurious_eviction() {
    use std::sync::Barrier;

    let cap = 64u32;
    let max_val = 4096usize;
    let arena_bytes = 16_384usize;
    let region = ShmRegion::create(SharedCache::required_size(cap, arena_bytes)).unwrap();
    let cache = Arc::new(
        SharedCache::from_region_at_offset(Arc::new(region), 0, cap, max_val, arena_bytes, true)
            .unwrap(),
    );

    // Fill the 16 KiB arena with 4 live entries.
    for i in 0..4u8 {
        let k = format!("seed:{i}");
        assert!(cache.set(k.as_bytes(), &vec![i + 1; 4096], None));
    }
    assert_eq!(cache.stats().evictions, 0);

    // Four threads race to `add` the same large key with `evict = true`.
    // Only the single winner may evict one live entry; losers must observe the winner under
    // `arena_lock` and cause zero extra evictions.
    let barrier = Arc::new(Barrier::new(4));
    let mut handles = Vec::new();
    for tid in 0..4u8 {
        let c = Arc::clone(&cache);
        let b = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let val = vec![0xC0 + tid; 4096];
            b.wait();
            c.add(b"race:dup", &val, None, true)
        }));
    }
    let winners: usize = handles
        .into_iter()
        .map(|h| usize::from(h.join().unwrap()))
        .sum();
    assert_eq!(winners, 1);
    assert_eq!(cache.stats().evictions, 1);
    assert!(cache.get(b"race:dup").is_some());
}

#[test]
fn test_shm_cache_try_get_inline_with_inline_arena_miss_expired() {
    let cap = 32u32;
    let max_val = 4096usize;
    let arena_bytes = 16_384usize;
    let region = ShmRegion::create(SharedCache::required_size(cap, arena_bytes)).unwrap();
    let cache =
        SharedCache::from_region_at_offset(Arc::new(region), 0, cap, max_val, arena_bytes, true)
            .unwrap();

    let empty_val = b"";
    let inline_val: Vec<u8> = (0..SHM_CACHE_MAX_VALUE_BYTES)
        .map(|i| (i % 251) as u8)
        .collect();
    let arena_val: Vec<u8> = (0..2048usize).map(|i| ((i * 5 + 3) % 251) as u8).collect();

    assert!(cache.set(b"k:empty", empty_val, None));
    assert!(cache.set(b"k:inline", &inline_val, None));
    assert!(cache.set(b"k:arena", &arena_val, None));

    // Inline hits (0 bytes and max 856 bytes) return Some(Some(r)) from try_get_inline_with.
    assert_eq!(
        cache.try_get_inline_with(b"k:empty", |b| b.len()),
        Some(Some(0))
    );
    assert_eq!(
        cache.try_get_inline_with(b"k:inline", |b| b.to_vec()),
        Some(Some(inline_val.clone()))
    );
    assert_eq!(cache.get(b"k:inline"), Some(inline_val));

    // Miss and invalid keys return Some(None) from try_get_inline_with and None from get.
    assert_eq!(
        cache.try_get_inline_with(b"k:missing", |b| b.len()),
        Some(None)
    );
    assert_eq!(cache.get(b"k:missing"), None);
    assert_eq!(cache.try_get_inline_with(b"", |b| b.len()), Some(None));
    assert_eq!(cache.get(b""), None);

    // Live arena entry returns None from try_get_inline_with (without touching hits/misses)
    // and Some(val) from get.
    let stats_before = cache.stats();
    assert_eq!(cache.try_get_inline_with(b"k:arena", |b| b.len()), None);
    let stats_after = cache.stats();
    assert_eq!(stats_after.hits, stats_before.hits);
    assert_eq!(stats_after.misses, stats_before.misses);
    assert_eq!(cache.get(b"k:arena"), Some(arena_val));
    assert_eq!(cache.try_has_key(b"k:arena"), Some(true));
    assert_eq!(cache.try_has_key(b"k:missing"), Some(false));

    // Odd-length arena value exercises `get()` moving the 8-byte-padded buffer directly
    // (no second allocation/copy sized to `vlen`).
    let odd_arena_val = vec![0x5Au8; 2051];
    assert!(cache.set(b"k:arena_odd", &odd_arena_val, None));
    let fetched = cache.get(b"k:arena_odd").expect("odd arena hit");
    assert_eq!(fetched, odd_arena_val);
    assert_eq!(fetched.capacity(), 2051usize.div_ceil(8) * 8);

    // Non-yielding fast paths return None without modifying hits/misses on odd-sequence slots.
    let inline_hash = SharedCache::compute_key_hash(b"k:inline");
    let inline_idx = (0..cache.capacity() as usize)
        .find(|&i| cache.slot(i).key_hash.load(Ordering::Acquire) == inline_hash)
        .unwrap();
    let prev_seq = cache.slot(inline_idx).seq.load(Ordering::Acquire);
    cache
        .slot(inline_idx)
        .seq
        .store(prev_seq + 1, Ordering::Release);
    let contended_before = cache.stats();
    assert_eq!(cache.try_get_inline_with(b"k:inline", |b| b.len()), None);
    assert_eq!(cache.try_has_key(b"k:inline"), None);
    let contended_after = cache.stats();
    assert_eq!(contended_after.hits, contended_before.hits);
    assert_eq!(contended_after.misses, contended_before.misses);
    cache
        .slot(inline_idx)
        .seq
        .store(prev_seq + 2, Ordering::Release);
    assert_eq!(cache.try_has_key(b"k:inline"), Some(true));

    // Expired inline and expired arena entries both return Some(None) from try_get_inline_with.
    for key in [b"k:inline".as_slice(), b"k:arena".as_slice()] {
        let hash = SharedCache::compute_key_hash(key);
        let idx = (0..cache.capacity() as usize)
            .find(|&i| cache.slot(i).key_hash.load(Ordering::Acquire) == hash)
            .unwrap();
        cache.set_slot_expiry_for_test(idx, 1);
    }
    assert_eq!(
        cache.try_get_inline_with(b"k:inline", |b| b.len()),
        Some(None)
    );
    assert_eq!(cache.get(b"k:inline"), None);
    assert_eq!(
        cache.try_get_inline_with(b"k:arena", |b| b.len()),
        Some(None)
    );
    assert_eq!(cache.get(b"k:arena"), None);
}

#[test]
fn test_shm_cache_clock_ref_bit_resets_after_sweep_on_get_and_has_key() {
    let cap = 32u32;
    let max_val = 4096usize;
    let arena_bytes = 16_384usize;
    let region = ShmRegion::create(SharedCache::required_size(cap, arena_bytes)).unwrap();
    let cache =
        SharedCache::from_region_at_offset(Arc::new(region), 0, cap, max_val, arena_bytes, true)
            .unwrap();

    assert!(cache.set(b"clock:inline", b"val-inline", None));
    let arena_val = vec![0x42u8; 2048];
    assert!(cache.set(b"clock:arena", &arena_val, None));

    let find_slot = |key: &[u8]| {
        let hash = SharedCache::compute_key_hash(key);
        (0..cache.capacity() as usize)
            .find(|&i| cache.slot(i).key_hash.load(Ordering::Acquire) == hash)
            .unwrap()
    };

    let inline_idx = find_slot(b"clock:inline");
    let arena_idx = find_slot(b"clock:arena");

    // Bit starts set on insert.
    assert_ne!(
        cache
            .slot(inline_idx)
            .clock_and_flags
            .load(Ordering::Acquire)
            & CLOCK_REF_BIT,
        0
    );
    assert_ne!(
        cache
            .slot(arena_idx)
            .clock_and_flags
            .load(Ordering::Acquire)
            & CLOCK_REF_BIT,
        0
    );

    // Clear bit (simulating CLOCK hand sweep), then verify `get` re-sets it for inline & arena.
    cache
        .slot(inline_idx)
        .clock_and_flags
        .fetch_and(!CLOCK_REF_BIT, Ordering::AcqRel);
    cache
        .slot(arena_idx)
        .clock_and_flags
        .fetch_and(!CLOCK_REF_BIT, Ordering::AcqRel);

    assert_eq!(
        cache.get(b"clock:inline").as_deref(),
        Some(&b"val-inline"[..])
    );
    assert_eq!(cache.get(b"clock:arena").as_deref(), Some(&arena_val[..]));
    assert_ne!(
        cache
            .slot(inline_idx)
            .clock_and_flags
            .load(Ordering::Acquire)
            & CLOCK_REF_BIT,
        0
    );
    assert_ne!(
        cache
            .slot(arena_idx)
            .clock_and_flags
            .load(Ordering::Acquire)
            & CLOCK_REF_BIT,
        0
    );

    // Clear bit again and verify `has_key` re-sets it.
    cache
        .slot(inline_idx)
        .clock_and_flags
        .fetch_and(!CLOCK_REF_BIT, Ordering::AcqRel);
    assert!(cache.has_key(b"clock:inline"));
    assert_ne!(
        cache
            .slot(inline_idx)
            .clock_and_flags
            .load(Ordering::Acquire)
            & CLOCK_REF_BIT,
        0
    );
}

#[test]
fn test_shm_cache_incr_existing_semantics_and_concurrency() {
    use std::sync::Barrier;

    let cap = 64u32;
    let max_val = 4096usize;
    let arena_bytes = 16_384usize;
    let region = ShmRegion::create(SharedCache::required_size(cap, arena_bytes)).unwrap();
    let cache = Arc::new(
        SharedCache::from_region_at_offset(Arc::new(region), 0, cap, max_val, arena_bytes, true)
            .unwrap(),
    );

    let find_slot = |key: &[u8]| -> usize {
        let hash = SharedCache::compute_key_hash(key);
        (0..cache.capacity() as usize)
            .find(|&i| {
                matches!(
                    cache.read_slot_snapshot(cache.slot(i)),
                    CacheSlotSnapshot::Occupied {
                        key_hash,
                        key_len,
                        key_words,
                        ..
                    } if key_hash == hash && SharedCache::key_words_eq(&key_words, key_len, key)
                )
            })
            .expect("slot present")
    };

    // Missing, empty, and overlong keys return Ok(None) without inserting.
    assert_eq!(cache.incr_existing(b"missing", 1), Ok(None));
    assert_eq!(cache.incr_existing(b"missing", 0), Ok(None));
    assert_eq!(cache.get(b"missing"), None);
    assert_eq!(cache.incr_existing(b"", 1), Ok(None));
    let overlong = vec![b'k'; SHM_CACHE_MAX_KEY_BYTES + 1];
    assert_eq!(cache.incr_existing(&overlong, 1), Ok(None));
    assert_eq!(cache.stats().sets, 0);

    // Live entry preserves expiry_ns across delta == 0, positive, and negative deltas.
    let ttl_ns = 60_000_000_000u64;
    assert!(cache.set(b"cnt", b" 010 ", Some(ttl_ns)));
    let cnt_idx = find_slot(b"cnt");
    let orig_expiry = cache.slot(cnt_idx).expiry_ns.load(Ordering::Acquire);
    assert!(orig_expiry > 0);
    let sets_before = cache.stats().sets;
    assert_eq!(cache.incr_existing(b"cnt", 0), Ok(Some(10)));
    assert_eq!(cache.get(b"cnt").as_deref(), Some(&b" 010 "[..]));
    assert_eq!(cache.stats().sets, sets_before);
    assert_eq!(
        cache.slot(cnt_idx).expiry_ns.load(Ordering::Acquire),
        orig_expiry
    );

    assert_eq!(cache.incr_existing(b"cnt", 4), Ok(Some(14)));
    assert_eq!(cache.get(b"cnt").as_deref(), Some(&b"14"[..]));
    assert_eq!(cache.incr_existing(b"cnt", -20), Ok(Some(-6)));
    assert_eq!(cache.get(b"cnt").as_deref(), Some(&b"-6"[..]));
    assert_eq!(
        cache.slot(cnt_idx).expiry_ns.load(Ordering::Acquire),
        orig_expiry
    );
    assert_eq!(cache.slot(cnt_idx).seq.load(Ordering::Acquire) & 1, 0);

    // Expired entry returns Ok(None) without reviving or resetting expiry_ns.
    cache.slot(cnt_idx).expiry_ns.store(1, Ordering::Release);
    assert_eq!(cache.incr_existing(b"cnt", 1), Ok(None));
    assert_eq!(cache.incr_existing(b"cnt", 0), Ok(None));
    assert_eq!(cache.slot(cnt_idx).expiry_ns.load(Ordering::Acquire), 1);
    assert_eq!(cache.slot(cnt_idx).seq.load(Ordering::Acquire) & 1, 0);
    assert_eq!(cache.get(b"cnt"), None);

    // Non-integer inline values (including 8-byte non-UTF-8, underscores, and non-ASCII digits)
    // are rejected without altering the stored value or expiry_ns.
    let bad_values: [&[u8]; 6] = [
        b"xyz",
        b"",
        b"1_0",
        &[0xFF, 0, 0, 0, 0, 0, 0, 0],
        "\u{0661}\u{0662}".as_bytes(),
        b"99999999999999999999999",
    ];
    for (i, bad) in bad_values.iter().enumerate() {
        let key = format!("bad:{i}");
        assert!(cache.set(key.as_bytes(), bad, Some(ttl_ns)));
        let idx = find_slot(key.as_bytes());
        let exp = cache.slot(idx).expiry_ns.load(Ordering::Acquire);
        assert!(
            matches!(
                cache.incr_existing(key.as_bytes(), 0),
                Err(BrokerError::InvalidValue(_))
            ),
            "expected InvalidValue for {bad:?} with delta=0"
        );
        assert!(
            matches!(
                cache.incr_existing(key.as_bytes(), 1),
                Err(BrokerError::InvalidValue(_))
            ),
            "expected InvalidValue for {bad:?} with delta=1"
        );
        assert_eq!(cache.get(key.as_bytes()).as_deref(), Some(*bad));
        assert_eq!(cache.slot(idx).expiry_ns.load(Ordering::Acquire), exp);
        assert_eq!(cache.slot(idx).seq.load(Ordering::Acquire) & 1, 0);
    }

    // Overflow and underflow return InvalidValue and leave the entry untouched.
    let max_bytes = i64::MAX.to_string().into_bytes();
    assert!(cache.set(b"max", &max_bytes, Some(ttl_ns)));
    let max_idx = find_slot(b"max");
    let max_exp = cache.slot(max_idx).expiry_ns.load(Ordering::Acquire);
    assert!(matches!(
        cache.incr_existing(b"max", 1),
        Err(BrokerError::InvalidValue(_))
    ));
    assert_eq!(cache.get(b"max").as_deref(), Some(max_bytes.as_slice()));
    assert_eq!(
        cache.slot(max_idx).expiry_ns.load(Ordering::Acquire),
        max_exp
    );

    let min_bytes = i64::MIN.to_string().into_bytes();
    assert!(cache.set(b"min", &min_bytes, None));
    assert!(matches!(
        cache.incr_existing(b"min", -1),
        Err(BrokerError::InvalidValue(_))
    ));
    assert_eq!(cache.get(b"min").as_deref(), Some(min_bytes.as_slice()));

    // Arena non-integer entry is rejected and left untouched; padded arena integer works.
    let arena_bad = vec![b'x'; 2048];
    assert!(cache.set(b"arena:bad", &arena_bad, Some(ttl_ns)));
    let arena_bad_idx = find_slot(b"arena:bad");
    let arena_bad_exp = cache.slot(arena_bad_idx).expiry_ns.load(Ordering::Acquire);
    assert!(matches!(
        cache.incr_existing(b"arena:bad", 1),
        Err(BrokerError::InvalidValue(_))
    ));
    assert_eq!(
        cache.get(b"arena:bad").as_deref(),
        Some(arena_bad.as_slice())
    );
    assert_eq!(
        cache.slot(arena_bad_idx).expiry_ns.load(Ordering::Acquire),
        arena_bad_exp
    );
    assert_eq!(cache.slot(arena_bad_idx).seq.load(Ordering::Acquire) & 1, 0);

    let mut arena_int = vec![b' '; 900];
    arena_int.extend_from_slice(b"+42");
    assert!(cache.set(b"arena:int", &arena_int, Some(ttl_ns)));
    let arena_int_idx = find_slot(b"arena:int");
    let arena_int_exp = cache.slot(arena_int_idx).expiry_ns.load(Ordering::Acquire);
    assert_eq!(cache.incr_existing(b"arena:int", 1), Ok(Some(43)));
    assert_eq!(cache.get(b"arena:int").as_deref(), Some(&b"43"[..]));
    assert_eq!(
        cache.slot(arena_int_idx).expiry_ns.load(Ordering::Acquire),
        arena_int_exp
    );

    // Concurrent increments stay atomic and preserve TTL.
    assert!(cache.set(b"race", b"0", Some(ttl_ns)));
    let race_idx = find_slot(b"race");
    let race_exp = cache.slot(race_idx).expiry_ns.load(Ordering::Acquire);
    let barrier = Arc::new(Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let c = Arc::clone(&cache);
        let b = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            b.wait();
            for _ in 0..200 {
                assert!(c.incr_existing(b"race", 1).unwrap().is_some());
                assert_eq!(c.incr_existing(b"race:absent", 1).unwrap(), None);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(cache.get(b"race").as_deref(), Some(&b"800"[..]));
    assert_eq!(
        cache.slot(race_idx).expiry_ns.load(Ordering::Acquire),
        race_exp
    );
    assert_eq!(cache.get(b"race:absent"), None);
}

#[test]
fn test_shm_cache_try_inline_ops_never_block_on_arena_or_busy_slot() {
    let req_size = SharedCache::required_size(32, 65_536);
    let region = Arc::new(ShmRegion::create(req_size).unwrap());
    let cache =
        SharedCache::from_region_at_offset(Arc::clone(&region), 0, 32, 4096, 65_536, true).unwrap();

    let backoff_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let backoff_flag = Arc::clone(&backoff_called);
    let _hook = BusyBackoffHookGuard::install(move |_| {
        backoff_flag.store(true, Ordering::Release);
    });

    // Overflow values above `SHM_CACHE_MAX_VALUE_BYTES` must return `None` immediately.
    let overflow = vec![b'x'; SHM_CACHE_MAX_VALUE_BYTES + 1];
    assert_eq!(cache.try_set_inline(b"big", &overflow, None), None);
    assert_eq!(cache.try_add_inline(b"big", &overflow, None, true), None);

    // Uncontended inline operations succeed in one non-blocking attempt.
    let max_inline = vec![b'i'; SHM_CACHE_MAX_VALUE_BYTES];
    assert_eq!(cache.try_set_inline(b"k", &max_inline, None), Some(true));
    assert_eq!(
        cache.try_add_inline(b"k", b"other", None, true),
        Some(false)
    );
    assert_eq!(
        cache.try_touch_inline(b"k", Some(60_000_000_000)),
        Some(true)
    );
    assert_eq!(cache.try_delete_inline(b"k"), Some(true));
    assert_eq!(cache.try_add_inline(b"cnt", b"10", None, true), Some(true));
    assert_eq!(cache.try_incr_inline(b"cnt", 5), Some(Ok(15)));
    assert_eq!(cache.try_decr_inline(b"cnt", 3), Some(Ok(12)));
    assert_eq!(
        cache.try_incr_existing_inline(b"cnt", 8),
        Some(Ok(Some(20)))
    );

    // Lock the slot with an odd sequence number and verify every `try_*_inline` yields `None`.
    let bucket = (SharedCache::compute_key_hash(b"cnt") as usize) & 31;
    let slot = cache.slot(bucket);
    let even_seq = slot.seq.load(Ordering::Acquire);
    assert_eq!(even_seq & 1, 0);
    slot.seq.store(even_seq + 1, Ordering::Release);

    assert_eq!(cache.try_set_inline(b"cnt", b"1", None), None);
    assert_eq!(cache.try_add_inline(b"cnt", b"1", None, true), None);
    assert_eq!(cache.try_delete_inline(b"cnt"), None);
    assert_eq!(cache.try_touch_inline(b"cnt", None), None);
    assert_eq!(cache.try_incr_inline(b"cnt", 1), None);
    assert_eq!(cache.try_decr_inline(b"cnt", 1), None);
    assert_eq!(cache.try_incr_existing_inline(b"cnt", 1), None);
    assert!(!backoff_called.load(Ordering::Acquire));

    slot.seq.store(even_seq + 2, Ordering::Release);
    assert_eq!(cache.get(b"cnt").as_deref(), Some(&b"20"[..]));
}
