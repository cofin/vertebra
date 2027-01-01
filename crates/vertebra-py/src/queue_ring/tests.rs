use super::spill::{SPILL_FILE_SEQ, SpillLocation, SpillPointer, resolve_shm_spill_name};
use super::storage::SLOT_FLAG_SPILLED;
use super::*;
use core::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use vertebra_core::shm::ShmRegion;

fn unique_name(tag: &str) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!(
        "vertebra-queue-ring-test-{tag}-{pid}-{now}-long-suffix-over-31-bytes",
        pid = std::process::id()
    )
}

#[test]
fn shm_path_is_bounded_and_deterministic() {
    let long_name = format!("vertebra-long-ring-name-{}", "x".repeat(80));
    let path_a = derive_shm_path(&long_name).expect("derive");
    let path_b = derive_shm_path(&long_name).expect("derive");
    assert_eq!(path_a, path_b);
    assert!(path_a.starts_with("/vtbq_"));
    assert!(path_a.len() <= 31);
    assert!(derive_shm_path("").is_err());
}

#[cfg(any(unix, windows))]
#[test]
fn ring_persists_across_drop_and_supports_push_pop_records_and_wait_wake() {
    let name = unique_name("persist");
    {
        let ring = SharedQueue::new_inner(&name, 8, 64, None).expect("create");
        assert_eq!(ring.name(), name);
        assert_eq!(ring.capacity(), 8);
        assert_eq!(ring.slot_bytes(), 64);
        assert_eq!(ring.spill_dir(), None);
        assert_eq!(ring.pending_len_inner().expect("len"), 0);
        assert!(ring.push_inner(b"msg-1").expect("push") == 1);
        assert!(ring.put_record_inner("task:1", b"payload-1").expect("put"));
        assert!(ring.put_record_inner("other:2", b"payload-2").expect("put"));
        ring.close_inner();
    }

    {
        let ring = Arc::new(SharedQueue::new_inner(&name, 8, 64, None).expect("reattach"));
        assert_eq!(ring.pending_len_inner().expect("len"), 1);
        assert_eq!(
            ring.pop_inner().expect("pop").as_deref(),
            Some(b"msg-1".as_slice())
        );
        assert_eq!(ring.pending_len_inner().expect("len"), 0);
        assert_eq!(
            ring.get_record_inner("task:1").expect("get").as_deref(),
            Some(b"payload-1".as_slice())
        );
        let listed = ring.list_records_inner("task:").expect("list");
        assert_eq!(listed, vec![("task:1".to_owned(), b"payload-1".to_vec())]);
        assert!(
            !ring
                .cas_record_inner("task:1", Some(b"wrong"), Some(b"nope"))
                .expect("cas")
        );
        assert!(ring.delete_record_inner("task:1").expect("delete"));
        assert_eq!(ring.get_record_inner("task:1").expect("get"), None);
    }
    SharedQueue::unlink_inner(&name).expect("unlink");
}

#[cfg(any(unix, windows))]
#[test]
fn ring_cas_overflow_and_futex_wait_wake() {
    let name = unique_name("futex");
    let ring = Arc::new(SharedQueue::new_inner(&name, 2, 16, None).expect("create"));
    assert!(ring.push_inner(&[0u8; 17]).is_err());
    assert!(
        ring.cas_record_inner("k1", None, Some(b"v1"))
            .expect("insert")
    );
    assert!(!ring.cas_record_inner("k1", None, Some(b"v2")).expect("dup"));
    assert!(
        !ring
            .cas_record_inner("k1", Some(b"bad"), Some(b"v2"))
            .expect("bad")
    );
    assert!(
        ring.cas_record_inner("k1", Some(b"v1"), Some(b"v2"))
            .expect("ok")
    );
    assert_eq!(
        ring.get_record_inner("k1").expect("get").as_deref(),
        Some(b"v2".as_slice())
    );
    assert!(ring.cas_record_inner("k1", Some(b"v2"), None).expect("del"));
    assert_eq!(ring.get_record_inner("k1").expect("get"), None);

    assert_eq!(ring.push_inner(b"a").expect("p1"), 1);
    assert_eq!(ring.push_inner(b"b").expect("p2"), 2);
    assert!(ring.push_inner(b"c").is_err());
    assert_eq!(
        ring.pop_inner().expect("pop1").as_deref(),
        Some(b"a".as_slice())
    );
    assert_eq!(
        ring.pop_inner().expect("pop2").as_deref(),
        Some(b"b".as_slice())
    );

    assert!(
        !ring
            .wait_inner(&ring.ring().expect("mapped"), 20)
            .expect("idle wait")
    );

    let waiter_ring = Arc::clone(&ring);
    let handle = thread::spawn(move || {
        waiter_ring
            .wait_inner(&waiter_ring.ring().expect("mapped"), 1000)
            .expect("wait")
    });
    thread::sleep(Duration::from_millis(10));
    ring.push_inner(b"wake").expect("push wake");
    assert!(handle.join().expect("join"));

    drop(ring);
    SharedQueue::unlink_inner(&name).expect("unlink");
}

#[cfg(any(unix, windows))]
#[test]
fn ring_spill_shm_and_file_roundtrip_and_cleanup() {
    assert!(SharedQueue::new_inner("bad-cap", 0, 64, None).is_err());
    assert!(SharedQueue::new_inner("bad-neg", -1, 64, None).is_err());
    assert!(SharedQueue::new_inner("bad-slot", 4, 0, None).is_err());
    assert!(SharedQueue::new_inner("bad-spill-slot", 4, 32, Some("/tmp/vtb-unused")).is_err());

    let shm_name = unique_name("spill-shm");
    let shm_ring = SharedQueue::new_inner(&shm_name, 2, 64, None).expect("shm spill ring");
    let big_a = vec![0xAB; 24_576];
    let big_b = vec![0xCD; 32_768];
    let small = b"inline-ok";

    assert_eq!(shm_ring.push_inner(&big_a).expect("push spilled"), 1);
    assert_eq!(shm_ring.push_inner(small).expect("push inline"), 2);
    assert!(shm_ring.push_inner(&big_b).is_err());
    assert_eq!(
        shm_ring.pop_inner().expect("pop spilled"),
        Some(big_a.clone())
    );
    assert_eq!(
        shm_ring.pop_inner().expect("pop inline").as_deref(),
        Some(small.as_slice())
    );

    assert!(
        shm_ring
            .put_record_inner("rec:1", &big_a)
            .expect("put spilled")
    );
    assert_eq!(
        shm_ring.get_record_inner("rec:1").expect("get"),
        Some(big_a.clone())
    );
    assert!(
        shm_ring
            .cas_record_inner("rec:1", Some(&big_a), Some(&big_b))
            .expect("cas spill->spill")
    );
    assert_eq!(
        shm_ring.get_record_inner("rec:1").expect("get updated"),
        Some(big_b.clone())
    );
    let listed = shm_ring.list_records_inner("rec:").expect("list");
    assert_eq!(listed, vec![("rec:1".to_owned(), big_b.clone())]);
    assert!(
        shm_ring
            .cas_record_inner("rec:1", Some(&big_b), None)
            .expect("cas delete")
    );
    assert_eq!(shm_ring.get_record_inner("rec:1").expect("deleted"), None);
    drop(shm_ring);
    SharedQueue::unlink_inner(&shm_name).expect("unlink shm");

    let spill_root = std::env::temp_dir().join(format!(
        "vtb-q-spill-test-{}-{}",
        std::process::id(),
        SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let spill_dir_str = spill_root.to_string_lossy().into_owned();
    let file_name = unique_name("spill-file");
    let file_ring =
        SharedQueue::new_inner(&file_name, 2, 64, Some(&spill_dir_str)).expect("file spill ring");
    assert_eq!(file_ring.spill_dir(), Some(spill_dir_str.as_str()));

    assert_eq!(file_ring.push_inner(small).expect("inline push"), 1);
    assert!(!spill_root.exists());
    assert_eq!(
        file_ring.pop_inner().expect("inline pop").as_deref(),
        Some(small.as_slice())
    );

    assert_eq!(file_ring.push_inner(&big_a).expect("spilled push"), 1);
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 1);
    let spill_path = std::fs::read_dir(&spill_root)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    std::fs::write(&spill_path, b"short").unwrap();
    assert!(file_ring.pop_inner().is_err());
    assert_eq!(file_ring.pending_len_inner().unwrap(), 1);
    assert!(spill_path.exists());
    std::fs::write(&spill_path, &big_a).unwrap();
    assert_eq!(
        file_ring.pop_inner().expect("spilled pop"),
        Some(big_a.clone())
    );
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);

    assert!(file_ring.put_record_inner("r1", &big_a).expect("put big_a"));
    let pinned = {
        let ring = file_ring.ring().unwrap();
        let _guard = ShmMutex(&ring.header().record_lock).lock();
        let slot = ring
            .find_record_slot(b"r1", vertebra_core::broker::stable_hash64(b"r1"), 1)
            .unwrap();
        let DecodedPayload::Spilled(spill) = file_ring.decode_record_payload(&ring, slot).unwrap()
        else {
            panic!("expected spilled record")
        };
        spill
    };
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 1);
    assert!(
        file_ring
            .put_record_inner("r1", small)
            .expect("overwrite inline")
    );
    assert_eq!(pinned.read().unwrap(), big_a);
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);

    assert!(
        file_ring
            .cas_record_inner("r2", None, Some(&big_a))
            .expect("cas insert big_a")
    );
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 1);
    assert!(file_ring.delete_record_inner("r2").expect("delete r2"));
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);

    drop(file_ring);
    SharedQueue::unlink_inner(&file_name).expect("unlink file");
    let _ = std::fs::remove_dir_all(&spill_root);
}

#[cfg(any(unix, windows))]
#[test]
fn prepared_spill_guard_cleans_up_on_early_errors() {
    let spill_root = std::env::temp_dir().join(format!(
        "vtb-q-guard-test-{}-{}",
        std::process::id(),
        SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let spill_dir_str = spill_root.to_string_lossy().into_owned();
    let name = unique_name("spill-guard");
    let ring = SharedQueue::new_inner(&name, 1, 64, Some(&spill_dir_str)).expect("create");
    let big = vec![0x5A; 2048];

    assert_eq!(ring.push_inner(b"fill").expect("fill"), 1);
    assert!(ring.push_inner(&big).is_err());
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);

    assert!(ring.put_record_inner("r0", b"v0").expect("put r0"));
    assert!(ring.put_record_inner("r1", &big).is_err());
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);

    assert!(
        !ring
            .cas_record_inner("r0", Some(b"wrong"), Some(&big))
            .expect("cas mismatch")
    );
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);

    {
        let guard = ring.create_spill(64, &big).expect("create_spill");
        assert!(!guard.encoded().is_empty());
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 1);
    }
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);

    {
        let mapped = ring.ring().expect("mapped");
        let mut guard = ShmMutex(&mapped.header().record_lock).lock();
        // SAFETY: `record_lock` is held and no aliasing slot reference exists.
        unsafe {
            mapped.record_meta_mut(&mut guard, 0).flags = SLOT_FLAG_SPILLED;
            mapped.record_payload_mut(&mut guard, 0)[..4].copy_from_slice(b"BAD!");
        }
    }
    assert!(ring.put_record_inner("r0", &big).is_err());
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);
    assert!(
        ring.cas_record_inner("r0", Some(b"v0"), Some(&big))
            .is_err()
    );
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);

    drop(ring);
    SharedQueue::unlink_inner(&name).expect("unlink");
    let _ = std::fs::remove_dir_all(&spill_root);
}

#[cfg(any(unix, windows))]
#[test]
fn unlink_cleans_spills_without_touching_sibling_queues_in_shared_spill_dir() {
    let spill_root = std::env::temp_dir().join(format!(
        "vtb-q-unlink-shared-{}-{}",
        std::process::id(),
        SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let spill_dir_str = spill_root.to_string_lossy().into_owned();
    let name_a = unique_name("shared-a");
    let name_b = unique_name("shared-b");
    let big_a = vec![0x11; 2048];
    let big_b = vec![0x22; 2048];

    let qa = SharedQueue::new_inner(&name_a, 4, 64, Some(&spill_dir_str)).expect("qa");
    let qb = SharedQueue::new_inner(&name_b, 4, 64, Some(&spill_dir_str)).expect("qb");

    assert_eq!(qa.push_inner(&big_a).expect("push a"), 1);
    assert!(qa.put_record_inner("rec-a", &big_a).expect("put a"));
    assert_eq!(qb.push_inner(&big_b).expect("push b"), 1);
    assert!(qb.put_record_inner("rec-b", &big_b).expect("put b"));
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 4);

    qa.close_inner();
    drop(qa);
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 4);

    SharedQueue::unlink_inner(&name_a).expect("unlink a");
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 2);
    assert_eq!(qb.pop_inner().expect("pop b"), Some(big_b.clone()));
    assert_eq!(
        qb.get_record_inner("rec-b").expect("get b"),
        Some(big_b.clone())
    );
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 1);

    drop(qb);
    SharedQueue::unlink_inner(&name_b).expect("unlink b");
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);
    let _ = std::fs::remove_dir_all(&spill_root);

    let shm_name = unique_name("unlink-shm");
    let qshm = SharedQueue::new_inner(&shm_name, 4, 64, None).expect("qshm");
    assert_eq!(qshm.push_inner(&big_a).expect("push shm"), 1);
    assert!(qshm.put_record_inner("rec-s", &big_b).expect("put shm"));

    let (ring_resolved, rec_resolved) = {
        let mapped = qshm.ring().expect("mapped");
        let ring_meta = mapped.ring_meta(0);
        let ring_ptr =
            SpillPointer::decode(&mapped.ring_payload(0)[..(ring_meta.len as usize)]).expect("ptr");
        let rec_meta = mapped.record_meta(0);
        let rec_ptr =
            SpillPointer::decode(&mapped.record_payload(0)[..(rec_meta.data_len as usize)])
                .expect("rec ptr");
        let (SpillLocation::Shm(ring_shm_name), SpillLocation::Shm(rec_shm_name)) =
            (&ring_ptr.location, &rec_ptr.location)
        else {
            panic!("expected SHM spill locations");
        };
        (
            resolve_shm_spill_name(ring_shm_name).expect("resolve ring spill"),
            resolve_shm_spill_name(rec_shm_name).expect("resolve rec spill"),
        )
    };

    qshm.close_inner();
    drop(qshm);
    assert!(ShmRegion::open_named(&ring_resolved, big_a.len()).is_ok());
    assert!(ShmRegion::open_named(&rec_resolved, big_b.len()).is_ok());

    SharedQueue::unlink_inner(&shm_name).expect("unlink qshm");
    assert!(ShmRegion::open_named(&ring_resolved, big_a.len()).is_err());
    assert!(ShmRegion::open_named(&rec_resolved, big_b.len()).is_err());
}

#[test]
fn shm_mutex_multi_waiter_contention_never_stalls() {
    use core::sync::atomic::AtomicU32;
    use std::sync::Barrier;

    const THREADS: usize = 8;
    const ITERS: usize = 500;

    let lock_word = Arc::new(AtomicU32::new(0));
    let counter = Arc::new(AtomicU32::new(0));
    let barrier = Arc::new(Barrier::new(THREADS));

    let mut handles = Vec::with_capacity(THREADS);
    for _ in 0..THREADS {
        let lock_c = Arc::clone(&lock_word);
        let counter_c = Arc::clone(&counter);
        let barrier_c = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier_c.wait();
            for _ in 0..ITERS {
                let _guard = ShmMutex(&lock_c).lock();
                let cur = counter_c.load(Ordering::Relaxed);
                counter_c.store(cur + 1, Ordering::Relaxed);
            }
        }));
    }

    for h in handles {
        h.join().expect("ShmMutex contender thread panicked");
    }
    assert_eq!(counter.load(Ordering::Acquire), (THREADS * ITERS) as u32);
    assert_eq!(lock_word.load(Ordering::Acquire), 0);
}

#[cfg(any(unix, windows))]
#[test]
fn spilled_pop_get_and_cas_succeed_under_concurrency() {
    use std::sync::Barrier;

    let spill_root = std::env::temp_dir().join(format!(
        "vtb-q-spill-conc-{}-{}",
        std::process::id(),
        SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let spill_dir_str = spill_root.to_string_lossy().into_owned();
    let name = unique_name("spill-conc");
    let queue =
        Arc::new(SharedQueue::new_inner(&name, 32, 64, Some(&spill_dir_str)).expect("create"));

    let v0 = vec![0xA1; 2048];
    let v1 = vec![0xB2; 2048];
    assert!(queue.put_record_inner("cas-key", &v0).expect("seed cas"));
    for idx in 0..16u8 {
        let payload = vec![idx.wrapping_add(1); 1024];
        assert!(queue.push_inner(&payload).expect("push spilled") > 0);
    }

    let barrier = Arc::new(Barrier::new(4));
    let popped_count = Arc::new(core::sync::atomic::AtomicUsize::new(0));
    let cas_wins = Arc::new(core::sync::atomic::AtomicUsize::new(0));

    let mut handles = Vec::new();
    for _ in 0..4 {
        let q = Arc::clone(&queue);
        let b = Arc::clone(&barrier);
        let pc = Arc::clone(&popped_count);
        let cw = Arc::clone(&cas_wins);
        let v0_c = v0.clone();
        let v1_c = v1.clone();
        handles.push(thread::spawn(move || {
            b.wait();
            if q.cas_record_inner("cas-key", Some(&v0_c), Some(&v1_c))
                .expect("cas")
            {
                cw.fetch_add(1, Ordering::Relaxed);
            }
            let rec = q.get_record_inner("cas-key").expect("get");
            assert!(
                rec.as_deref() == Some(v0_c.as_slice()) || rec.as_deref() == Some(v1_c.as_slice())
            );
            while let Some(item) = q.pop_inner().expect("pop") {
                assert_eq!(item.len(), 1024);
                pc.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    for h in handles {
        h.join().expect("worker panicked");
    }
    assert_eq!(cas_wins.load(Ordering::Acquire), 1);
    assert_eq!(popped_count.load(Ordering::Acquire), 16);
    assert_eq!(queue.get_record_inner("cas-key").expect("final"), Some(v1));

    drop(queue);
    SharedQueue::unlink_inner(&name).expect("unlink");
    let _ = std::fs::remove_dir_all(&spill_root);
}

#[cfg(any(unix, windows))]
#[test]
fn close_wakes_blocked_waiter_without_blocking_wake_or_pending_len() {
    let name = unique_name("close-wake");
    let queue = Arc::new(SharedQueue::new_inner(&name, 4, 64, None).expect("create"));
    let weak = {
        let guard = queue.ring().expect("mapped");
        Arc::downgrade(&guard.state)
    };
    let waiter_q = Arc::clone(&queue);
    let waiter = thread::spawn(move || {
        let ring = waiter_q.ring().expect("mapped");
        waiter_q.wait_inner(&ring, 30_000).expect("wait")
    });

    let park_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let waiters = {
            let guard = queue.ring().expect("mapped");
            guard.active_waiters.load(Ordering::Acquire)
        };
        if waiters == 1 {
            break;
        }
        assert!(
            Instant::now() < park_deadline,
            "waiter did not enter wait loop in time"
        );
        thread::yield_now();
    }

    let start = Instant::now();
    queue.close_inner();
    assert!(
        weak.upgrade().is_none(),
        "close() must unmap state before returning"
    );
    assert!(queue.wake_inner(false).is_err());
    assert!(queue.pending_len_inner().is_err());
    let woke = waiter.join().expect("waiter join");
    assert!(!woke);
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "close() must promptly wake blocked waiter"
    );

    drop(queue);
    SharedQueue::unlink_inner(&name).expect("unlink");
}

#[cfg(any(unix, windows))]
#[test]
fn close_drains_inflight_holders_and_rejects_spilled_writes_without_orphans() {
    let spill_root = std::env::temp_dir().join(format!(
        "vtb-q-close-drain-{}-{}",
        std::process::id(),
        SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let spill_dir_str = spill_root.to_string_lossy().into_owned();
    let name = unique_name("close-drain");
    let big = vec![0x7E; 2048];

    // 1. close_inner drains an active holder before unmapping, while wake/pending_len fail fast.
    let queue =
        Arc::new(SharedQueue::new_inner(&name, 4, 64, Some(&spill_dir_str)).expect("create"));
    let held = queue.ring().expect("mapped");
    let weak = Arc::downgrade(&held.state);
    let close_done = Arc::new(AtomicBool::new(false));
    let close_done_c = Arc::clone(&close_done);
    let close_q = Arc::clone(&queue);
    let closer = thread::spawn(move || {
        close_q.close_inner();
        close_done_c.store(true, Ordering::Release);
    });

    let deadline = Instant::now() + Duration::from_secs(5);
    while !held.closed.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "close_inner did not mark closed");
        thread::yield_now();
    }
    assert!(queue.wake_inner(false).is_err());
    assert!(queue.pending_len_inner().is_err());
    assert!(!close_done.load(Ordering::Acquire));
    assert!(weak.upgrade().is_some());

    drop(held);
    closer.join().expect("closer join");
    assert!(close_done.load(Ordering::Acquire));
    assert!(weak.upgrade().is_none());
    drop(queue);

    // 2. Closing during push/put_record spill creation does not deadlock, commit, or leak spills.
    let q_push = SharedQueue::new_inner(&name, 4, 64, Some(&spill_dir_str)).expect("reopen push");
    let push_res = q_push.push_with_hook(&big, || {
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 1);
        q_push.close_inner();
    });
    assert!(push_res.is_err());
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);
    drop(q_push);

    let q_put = SharedQueue::new_inner(&name, 4, 64, Some(&spill_dir_str)).expect("reopen put");
    let put_res = q_put.put_record_with_hook("k", &big, || {
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 1);
        q_put.close_inner();
    });
    assert!(put_res.is_err());
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);
    drop(q_put);

    // 3. A writer that already re-acquired the ring before close aborts on ring.closed under lock.
    let q_race =
        Arc::new(SharedQueue::new_inner(&name, 4, 64, Some(&spill_dir_str)).expect("reopen race"));
    let lock_holder = q_race.ring().expect("holder");
    let ring_lock = ShmMutex(&lock_holder.header().ring_lock).lock();
    let writer_q = Arc::clone(&q_race);
    let writer = thread::spawn(move || writer_q.push_inner(b"late"));
    let deadline = Instant::now() + Duration::from_secs(5);
    while q_race.state.lock().unwrap().active_ops < 2 {
        assert!(Instant::now() < deadline, "writer did not acquire ring");
        thread::yield_now();
    }
    let closer_q = Arc::clone(&q_race);
    let closer = thread::spawn(move || closer_q.close_inner());
    let deadline = Instant::now() + Duration::from_secs(5);
    while !lock_holder.closed.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "closer did not mark closed");
        thread::yield_now();
    }
    drop(ring_lock);
    drop(lock_holder);
    assert!(writer.join().expect("writer join").is_err());
    closer.join().expect("closer join");
    drop(q_race);

    let check = SharedQueue::new_inner(&name, 4, 64, Some(&spill_dir_str)).expect("verify");
    assert_eq!(check.pending_len_inner().expect("len"), 0);
    assert_eq!(check.get_record_inner("k").expect("get"), None);
    drop(check);

    SharedQueue::unlink_inner(&name).expect("unlink");
    let _ = std::fs::remove_dir_all(&spill_root);
}

#[cfg(any(unix, windows))]
#[test]
fn cas_retries_when_spilled_record_replaced_with_identical_bytes() {
    let spill_root = std::env::temp_dir().join(format!(
        "vtb-q-cas-retry-{}-{}",
        std::process::id(),
        SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let spill_dir_str = spill_root.to_string_lossy().into_owned();
    let name = unique_name("cas-retry");
    let queue = SharedQueue::new_inner(&name, 8, 64, Some(&spill_dir_str)).expect("create");

    let exp = vec![0x33; 512];
    let next = vec![0x44; 512];
    let other = vec![0x55; 512];
    assert!(queue.put_record_inner("k", &exp).expect("seed"));

    let mut replaced = false;
    let ok = queue
        .cas_record_with_hook("k", Some(&exp), Some(&next), || {
            if !replaced {
                replaced = true;
                assert!(queue.put_record_inner("k", &exp).expect("replace same"));
            }
        })
        .expect("cas same");
    assert!(replaced);
    assert!(ok);
    assert_eq!(
        queue.get_record_inner("k").expect("get"),
        Some(next.clone())
    );

    let mut replaced_diff = false;
    let ok_diff = queue
        .cas_record_with_hook("k", Some(&next), Some(&exp), || {
            if !replaced_diff {
                replaced_diff = true;
                assert!(queue.put_record_inner("k", &other).expect("replace diff"));
            }
        })
        .expect("cas diff");
    assert!(!ok_diff);
    assert_eq!(queue.get_record_inner("k").expect("get"), Some(other));
    assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 1);

    drop(queue);
    SharedQueue::unlink_inner(&name).expect("unlink");
    let _ = std::fs::remove_dir_all(&spill_root);
}

#[cfg(any(unix, windows))]
#[test]
fn list_records_batches_spilled_records_past_pin_limit() {
    let spill_root = std::env::temp_dir().join(format!(
        "vtb-q-list-batch-{}-{}",
        std::process::id(),
        SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let spill_dir_str = spill_root.to_string_lossy().into_owned();
    let total = LIST_SPILL_PIN_BATCH * 2 + 5;
    let name = unique_name("list-batch");
    let queue = SharedQueue::new_inner(&name, (total + 4) as isize, 64, Some(&spill_dir_str))
        .expect("create");

    for idx in 0..total {
        let key = format!("item:{idx:03}");
        let val = vec![(idx % 251) as u8; 256];
        assert!(queue.put_record_inner(&key, &val).expect("put"));
    }
    assert!(
        queue
            .put_record_inner("item:inline", b"ok")
            .expect("inline")
    );
    assert!(queue.put_record_inner("other:0", b"skip").expect("other"));

    let mut listed = queue.list_records_inner("item:").expect("list");
    listed.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(listed.len(), total + 1);
    for (idx, (key, val)) in listed.iter().take(total).enumerate() {
        assert_eq!(key, &format!("item:{idx:03}"));
        assert_eq!(val, &vec![(idx % 251) as u8; 256]);
    }
    assert_eq!(listed[total], ("item:inline".to_owned(), b"ok".to_vec()));

    drop(queue);
    SharedQueue::unlink_inner(&name).expect("unlink");
    let _ = std::fs::remove_dir_all(&spill_root);
}
