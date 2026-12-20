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
        assert_eq!(ring.pending_len().expect("len"), 0);
        assert!(ring.push_inner(b"msg-1").expect("push") == 1);
        assert!(ring.put_record_inner("task:1", b"payload-1").expect("put"));
        assert!(ring.put_record_inner("other:2", b"payload-2").expect("put"));
        ring.close_inner();
    }

    {
        let ring = Arc::new(SharedQueue::new_inner(&name, 8, 64, None).expect("reattach"));
        assert_eq!(ring.pending_len().expect("len"), 1);
        assert_eq!(
            ring.pop_inner().expect("pop").as_deref(),
            Some(b"msg-1".as_slice())
        );
        assert_eq!(ring.pending_len().expect("len"), 0);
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
    assert_eq!(file_ring.pending_len().unwrap(), 1);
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
        mapped.record_meta_mut(0).flags = SLOT_FLAG_SPILLED;
        mapped.record_payload_mut(0)[..4].copy_from_slice(b"BAD!");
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
