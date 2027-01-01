use super::*;
use crate::buffer::{ChannelMode, RingLayout, ShmHeader, SlotHeader};
use crate::shm::ShmRegion;
use core::sync::atomic::Ordering;
use proptest::prelude::*;
use std::sync::Arc;

#[test]
fn spsc_round_trip() {
    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring = unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };
    let payload = b"hello";
    ring.send(payload, 0).unwrap();
    let mut out = [0u8; 32];
    let len = ring.recv(&mut out).unwrap();
    assert_eq!(&out[..len], payload);
    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn spsc_timeouts() {
    let layout = RingLayout::new(256, 2, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring = unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };
    let payload = [1u8; 8];
    ring.send(&payload, 0).unwrap();
    let sent = ring
        .send_timeout(&payload, 0, std::time::Duration::from_millis(1))
        .unwrap();
    assert!(!sent);
    let mut out = [0u8; 8];
    ring.recv(&mut out).unwrap();
    let recv = ring
        .recv_timeout(&mut out, std::time::Duration::from_millis(1))
        .unwrap();
    assert!(recv.is_none());
    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn spsc_full_empty_edges() {
    let layout = RingLayout::new(128, 2, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring = unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };
    let payload = [1u8; 8];
    ring.try_send(&payload, 0).unwrap();
    assert!(matches!(
        ring.try_send(&payload, 0),
        Err(ChannelError::Full)
    ));
    let mut out = [0u8; 8];
    ring.try_recv(&mut out).unwrap();
    assert!(matches!(ring.try_recv(&mut out), Err(ChannelError::Empty)));
    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn spsc_multi_threaded() {
    let layout = RingLayout::new(128, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring =
        Arc::new(unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() });
    let ring_tx = Arc::clone(&ring);
    let ring_rx = Arc::clone(&ring);
    std::thread::scope(|s| {
        s.spawn(|| {
            for i in 0u8..20 {
                ring_tx.send(&[i], 0).unwrap();
            }
        });
        s.spawn(|| {
            let mut out = [0u8; 8];
            for i in 0u8..20 {
                let len = ring_rx.recv(&mut out).unwrap();
                assert_eq!(len, 1);
                assert_eq!(out[0], i);
            }
        });
    });
    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn spsc_recv_hybrid_immediate() {
    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring = unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };

    // Pre-fill with data
    let payload = b"hello";
    ring.send(payload, 0).unwrap();

    // recv_hybrid should return immediately
    let mut out = [0u8; 32];
    let len = ring
        .recv_hybrid(&mut out, 5, std::time::Duration::from_millis(100))
        .unwrap()
        .expect("should receive immediately");
    assert_eq!(&out[..len], payload);

    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn spsc_recv_hybrid_wakeup() {
    use std::sync::atomic::AtomicBool;

    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring =
        Arc::new(unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() });

    let barrier = Arc::new(std::sync::Barrier::new(2));
    let done = Arc::new(AtomicBool::new(false));
    let ring_clone = Arc::clone(&ring);
    let barrier_clone = Arc::clone(&barrier);
    let done_clone = Arc::clone(&done);
    let handle = std::thread::spawn(move || {
        barrier_clone.wait();
        while ring_clone.recv_waiters().load(Ordering::Acquire) == 0
            && !done_clone.load(Ordering::Acquire)
        {
            std::thread::yield_now();
        }
        ring_clone.send(b"delayed", 0).unwrap();
    });

    // recv_hybrid should spin briefly then block, then wake on send
    barrier.wait();
    let mut out = [0u8; 32];
    let len = ring
        .recv_hybrid(&mut out, 5, std::time::Duration::from_millis(500))
        .unwrap()
        .expect("should wake up on send");
    done.store(true, Ordering::Release);
    assert_eq!(&out[..len], b"delayed");

    handle.join().unwrap();

    // SAFETY: `ring` and `region` are dropped after `handle.join()` or no longer accessed; wait:
    // `ring` and `region` are still in scope, so drop them before freeing `ptr`.
    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all references via `region`/`ring` are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn spsc_recv_hybrid_timeout() {
    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring = unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };

    // recv_hybrid should timeout with no data
    let mut out = [0u8; 32];
    let result = ring
        .recv_hybrid(&mut out, 5, std::time::Duration::from_millis(10))
        .unwrap();
    assert!(result.is_none());

    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn mpmc_multi_threaded() {
    let ring = Arc::new(MpmcRing::new(64, 64).unwrap());
    let total = 200u32;
    let received = Arc::new(std::sync::Mutex::new(vec![false; total as usize]));
    std::thread::scope(|s| {
        for producer in 0..2u32 {
            let ring = Arc::clone(&ring);
            s.spawn(move || {
                for i in 0..(total / 2) {
                    let value = producer * (total / 2) + i;
                    let payload = value.to_le_bytes();
                    ring.send(&payload, 0).unwrap();
                }
            });
        }
        for _ in 0..2 {
            let ring = Arc::clone(&ring);
            let received = Arc::clone(&received);
            s.spawn(move || {
                let mut out = [0u8; 8];
                for _ in 0..(total / 2) {
                    let len = ring.recv(&mut out).unwrap();
                    assert_eq!(len, 4);
                    let value = u32::from_le_bytes(out[0..4].try_into().unwrap());
                    received.lock().unwrap()[value as usize] = true;
                }
            });
        }
    });
    let received = received.lock().unwrap();
    assert!(received.iter().all(|&seen| seen));
}

proptest! {
    #[test]
    fn spsc_fifo_order(values in proptest::collection::vec(0u8..=255, 1..32)) {
        let layout = RingLayout::new(64, 64, ChannelMode::Spsc);
        let alloc_layout =
            std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
                .unwrap();
        // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
        let ptr = unsafe { std::alloc::alloc(alloc_layout) };
        assert!(!ptr.is_null());
        // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
        let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
        // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
        let ring = unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };
        for value in &values {
            ring.send(&[*value], 0).unwrap();
        }
        let mut out = [0u8; 8];
        for value in values {
            let len = ring.recv(&mut out).unwrap();
            prop_assert_eq!(len, 1);
            prop_assert_eq!(out[0], value);
        }
        drop(ring);
        drop(region);
        // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
        unsafe {
            std::alloc::dealloc(ptr, alloc_layout);
        }
    }

    #[test]
    fn spsc_lossless(values in proptest::collection::vec(0u8..=255, 1..32)) {
        let layout = RingLayout::new(64, 64, ChannelMode::Spsc);
        let alloc_layout =
            std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
                .unwrap();
        // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
        let ptr = unsafe { std::alloc::alloc(alloc_layout) };
        assert!(!ptr.is_null());
        // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
        let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
        // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
        let ring = unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };
        for value in &values {
            ring.send(&[*value], 0).unwrap();
        }
        let mut out = [0u8; 8];
        let mut received = Vec::new();
        for _ in 0..values.len() {
            let len = ring.recv(&mut out).unwrap();
            prop_assert_eq!(len, 1);
            received.push(out[0]);
        }
        prop_assert_eq!(received, values);
        drop(ring);
        drop(region);
        // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
        unsafe {
            std::alloc::dealloc(ptr, alloc_layout);
        }
    }
}

#[test]
fn slot_view_zero_copy() {
    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring =
        Arc::new(unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() });

    // Send a message
    let payload = b"hello zero-copy";
    ring.send(payload, 42).unwrap();

    // Receive as SlotView (zero-copy)
    let view = ring.try_recv_view().unwrap();
    assert_eq!(view.as_slice(), payload);
    assert_eq!(view.len(), payload.len());
    assert_eq!(view.flags(), 42);

    // While view is held, slot is borrowed
    assert!(matches!(
        ring.try_recv_view(),
        Err(ChannelError::SlotBorrowed)
    ));

    // Drop view to release slot
    drop(view);

    // Now ring is truly empty
    assert!(matches!(ring.try_recv_view(), Err(ChannelError::Empty)));

    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn spsc_copy_recv_while_slot_view_borrowed_returns_busy() {
    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring =
        Arc::new(unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() });

    ring.send(b"borrowed-slot", 7).unwrap();
    let view = ring.try_recv_view().unwrap();

    let mut buf = [0u8; 32];
    assert!(matches!(
        ring.try_recv(&mut buf),
        Err(ChannelError::SlotBorrowed)
    ));
    assert!(matches!(
        ring.try_recv_with_flags(&mut buf),
        Err(ChannelError::SlotBorrowed)
    ));
    assert!(ring.try_recv_batch(4).unwrap().is_empty());

    drop(view);
    assert!(matches!(ring.try_recv(&mut buf), Err(ChannelError::Empty)));

    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn slot_view_as_ref() {
    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring =
        Arc::new(unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() });

    ring.send(b"test", 0).unwrap();
    let view = ring.try_recv_view().unwrap();

    // Test AsRef<[u8]> implementation
    let slice: &[u8] = view.as_ref();
    assert_eq!(slice, b"test");

    drop(view);
    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn slot_view_explicit_release() {
    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring =
        Arc::new(unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() });

    ring.send(b"msg1", 0).unwrap();
    ring.send(b"msg2", 0).unwrap();

    let mut view1 = ring.try_recv_view().unwrap();
    assert_eq!(view1.as_slice(), b"msg1");

    // Explicitly release
    view1.release();

    // Now we can get the next message
    let view2 = ring.try_recv_view().unwrap();
    assert_eq!(view2.as_slice(), b"msg2");

    drop(view2);
    drop(view1);
    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn spsc_try_recv_batch_empty() {
    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring = unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };

    // Empty ring returns empty Vec
    let batch = ring.try_recv_batch(10).unwrap();
    assert!(batch.is_empty());

    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn spsc_try_recv_batch_partial() {
    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring = unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };

    // Send 3 messages
    ring.send(b"msg1", 1).unwrap();
    ring.send(b"msg2", 2).unwrap();
    ring.send(b"msg3", 3).unwrap();

    // Request max 2 - should get partial drain
    let batch = ring.try_recv_batch(2).unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].0, b"msg1");
    assert_eq!(batch[0].1, 1);
    assert_eq!(batch[1].0, b"msg2");
    assert_eq!(batch[1].1, 2);

    // Third message should still be available
    let batch = ring.try_recv_batch(10).unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].0, b"msg3");
    assert_eq!(batch[0].1, 3);

    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn spsc_try_recv_batch_full_drain() {
    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring = unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };

    // Send 5 messages
    for i in 0..5 {
        ring.send(&[i as u8], i as u32).unwrap();
    }

    // Request more than available - should drain all
    let batch = ring.try_recv_batch(100).unwrap();
    assert_eq!(batch.len(), 5);
    for (i, (payload, flags)) in batch.iter().enumerate() {
        assert_eq!(payload, &[i as u8]);
        assert_eq!(*flags, i as u32);
    }

    // Ring should now be empty
    assert!(ring.try_recv_batch(1).unwrap().is_empty());

    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn spsc_try_recv_batch_preserves_order() {
    let layout = RingLayout::new(256, 16, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring = unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };

    // Send messages with increasing values
    for i in 0u8..10 {
        ring.send(&[i], 0).unwrap();
    }

    // Batch receive should preserve FIFO order
    let batch = ring.try_recv_batch(10).unwrap();
    assert_eq!(batch.len(), 10);
    for (i, (payload, _)) in batch.iter().enumerate() {
        assert_eq!(payload, &[i as u8], "Message {} out of order", i);
    }

    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn mpmc_try_recv_batch_empty() {
    let ring = MpmcRing::new(64, 8).unwrap();

    // Empty ring returns empty Vec
    let batch = ring.try_recv_batch(10);
    assert!(batch.is_empty());
}

#[test]
fn mpmc_try_recv_batch_partial() {
    let ring = MpmcRing::new(64, 8).unwrap();

    // Send 3 messages
    ring.send(b"msg1", 1).unwrap();
    ring.send(b"msg2", 2).unwrap();
    ring.send(b"msg3", 3).unwrap();

    // Request max 2 - should get partial drain
    let batch = ring.try_recv_batch(2);
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].0, b"msg1");
    assert_eq!(batch[0].1, 1);
    assert_eq!(batch[1].0, b"msg2");
    assert_eq!(batch[1].1, 2);

    // Third message should still be available
    let batch = ring.try_recv_batch(10);
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].0, b"msg3");
    assert_eq!(batch[0].1, 3);
}

#[test]
fn mpmc_try_recv_batch_full_drain() {
    let ring = MpmcRing::new(64, 8).unwrap();

    // Send 5 messages
    for i in 0..5 {
        ring.send(&[i], i as u32).unwrap();
    }

    // Batch receive all messages
    let batch = ring.try_recv_batch(100);
    assert_eq!(batch.len(), 5);

    // Verify all messages received with correct flags
    for (i, (payload, flags)) in batch.iter().enumerate() {
        assert_eq!(payload, &[i as u8]);
        assert_eq!(*flags, i as u32);
    }

    // Ring should now be empty
    assert!(ring.try_recv_batch(1).is_empty());
}

#[test]
fn spsc_read_slot_to_vec_and_try_recv_batch_reject_corrupted_slot_without_advancing_head() {
    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc_zeroed(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` is valid for `layout.total_size` bytes and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring = unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };

    ring.send(b"valid-0", 1).unwrap();
    ring.send(b"valid-1", 2).unwrap();
    ring.send(b"to-corrupt", 3).unwrap();

    let bad_len = ring.payload_capacity() as u32 + 64;
    // SAFETY: slot 2 lies inside the initialized ring region and is aligned to `SlotHeader`.
    unsafe {
        let slot2 = ring.slot_ptr(2).cast::<SlotHeader>();
        (*slot2).len = bad_len;
    }

    assert!(matches!(
        ring.read_slot_to_vec(2),
        Err(ChannelError::CorruptedSlot)
    ));
    assert!(matches!(
        ring.try_recv_batch(4),
        Err(ChannelError::CorruptedSlot)
    ));
    assert_eq!(ring.read_head().load(Ordering::Acquire), 2);
    assert!(matches!(
        ring.try_recv_batch(4),
        Err(ChannelError::CorruptedSlot)
    ));
    assert_eq!(ring.read_head().load(Ordering::Acquire), 2);

    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn validate_region_rejects_invalid_layout_short_and_misaligned_segments() {
    let layout = RingLayout::new(256, 8, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size + 64, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size.
    let ptr = unsafe { std::alloc::alloc_zeroed(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` is valid for `layout.total_size` bytes and outlives `valid_region`.
    let valid_region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });

    let mut zero_slots = layout;
    zero_slots.slots = 0;
    assert!(matches!(
        validate_region_for_layout(&valid_region, &zero_slots, 1),
        Err(ChannelError::InvalidLayout)
    ));

    let mut non_pow2 = layout;
    non_pow2.slots = 3;
    assert!(matches!(
        validate_region_for_layout(&valid_region, &non_pow2, 1),
        Err(ChannelError::InvalidLayout)
    ));

    let mut total_lt_offset = layout;
    total_lt_offset.total_size = layout.ring_offset() - 1;
    assert!(matches!(
        validate_region_for_layout(&valid_region, &total_lt_offset, 1),
        Err(ChannelError::InvalidLayout)
    ));

    let mut overflow_ring = layout;
    overflow_ring.ring_size = usize::MAX;
    assert!(matches!(
        validate_region_for_layout(&valid_region, &overflow_ring, 1),
        Err(ChannelError::CorruptedSegment(_))
    ));

    // SAFETY: `ptr` is valid for `layout.total_size - 8` bytes and outlives `short_region`.
    let short_region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size - 8) });
    // SAFETY: `SpscRing::attach` rejects `short_region` before reading the header.
    assert!(matches!(
        unsafe { SpscRing::attach(Arc::clone(&short_region), layout) },
        Err(ChannelError::CorruptedSegment(_))
    ));
    // SAFETY: `SpscRing::from_region` rejects `short_region` before reading the header.
    assert!(matches!(
        unsafe { SpscRing::from_region(Arc::clone(&short_region), layout) },
        Err(ChannelError::CorruptedSegment(_))
    ));

    // SAFETY: `ptr.add(1)` is within the `layout.total_size + 64` allocation.
    let misaligned_region = Arc::new(unsafe { ShmRegion::from_raw(ptr.add(1), layout.total_size) });
    // SAFETY: `SpscRing::attach` rejects `misaligned_region` before reading the header.
    assert!(matches!(
        unsafe { SpscRing::attach(Arc::clone(&misaligned_region), layout) },
        Err(ChannelError::CorruptedSegment(_))
    ));
    // SAFETY: `SpscRing::from_region` rejects `misaligned_region` before reading the header.
    assert!(matches!(
        unsafe { SpscRing::from_region(Arc::clone(&misaligned_region), layout) },
        Err(ChannelError::CorruptedSegment(_))
    ));

    let mpmc_layout = RingLayout::new(256, 8, ChannelMode::Mpmc);
    let mpmc_alloc = std::alloc::Layout::from_size_align(
        mpmc_layout.total_size + 64,
        crate::buffer::CACHELINE_BYTES,
    )
    .unwrap();
    // SAFETY: `mpmc_alloc` has non-zero size.
    let mpmc_ptr = unsafe { std::alloc::alloc_zeroed(mpmc_alloc) };
    assert!(!mpmc_ptr.is_null());
    // SAFETY: `mpmc_ptr` is valid for `mpmc_layout.total_size - 8` bytes.
    let mpmc_short = Arc::new(unsafe { ShmRegion::from_raw(mpmc_ptr, mpmc_layout.total_size - 8) });
    // SAFETY: `MpmcRing::attach` rejects `mpmc_short` before reading the header.
    assert!(matches!(
        unsafe { MpmcRing::attach(Arc::clone(&mpmc_short), mpmc_layout) },
        Err(ChannelError::CorruptedSegment(_))
    ));
    // SAFETY: `MpmcRing::from_region` rejects `mpmc_short` before reading the header.
    assert!(matches!(
        unsafe { MpmcRing::from_region(Arc::clone(&mpmc_short), mpmc_layout) },
        Err(ChannelError::CorruptedSegment(_))
    ));

    // SAFETY: `mpmc_ptr.add(1)` is within the `mpmc_layout.total_size + 64` allocation.
    let mpmc_misaligned =
        Arc::new(unsafe { ShmRegion::from_raw(mpmc_ptr.add(1), mpmc_layout.total_size) });
    // SAFETY: `MpmcRing::attach` rejects `mpmc_misaligned` before reading the header.
    assert!(matches!(
        unsafe { MpmcRing::attach(Arc::clone(&mpmc_misaligned), mpmc_layout) },
        Err(ChannelError::CorruptedSegment(_))
    ));
    // SAFETY: `MpmcRing::from_region` rejects `mpmc_misaligned` before reading the header.
    assert!(matches!(
        unsafe { MpmcRing::from_region(Arc::clone(&mpmc_misaligned), mpmc_layout) },
        Err(ChannelError::CorruptedSegment(_))
    ));

    let mut bad_ring_offset_layout = mpmc_layout;
    bad_ring_offset_layout.header_size += 1;
    bad_ring_offset_layout.total_size += 1;
    // SAFETY: `mpmc_ptr` is valid for `bad_ring_offset_layout.total_size` bytes inside `mpmc_alloc`.
    let mpmc_bad_ring_region =
        Arc::new(unsafe { ShmRegion::from_raw(mpmc_ptr, bad_ring_offset_layout.total_size) });
    assert!(matches!(
        validate_region_for_layout(
            &mpmc_bad_ring_region,
            &bad_ring_offset_layout,
            core::mem::align_of::<ShmHeader>()
        ),
        Err(ChannelError::InvalidLayout)
    ));
    drop(mpmc_bad_ring_region);

    let mut bad_seq_offset_layout = mpmc_layout;
    let slot_align = core::mem::align_of::<SlotHeader>();
    bad_seq_offset_layout.header_size += slot_align;
    bad_seq_offset_layout.total_size += slot_align;
    // SAFETY: `mpmc_ptr` is valid for `bad_seq_offset_layout.total_size` bytes inside `mpmc_alloc`.
    let mpmc_bad_seq_region =
        Arc::new(unsafe { ShmRegion::from_raw(mpmc_ptr, bad_seq_offset_layout.total_size) });
    assert!(matches!(
        validate_region_for_layout(
            &mpmc_bad_seq_region,
            &bad_seq_offset_layout,
            core::mem::align_of::<ShmHeader>()
        ),
        Err(ChannelError::CorruptedSegment(_))
    ));

    drop(mpmc_bad_seq_region);
    drop(mpmc_misaligned);
    drop(mpmc_short);
    drop(misaligned_region);
    drop(short_region);
    drop(valid_region);
    // SAFETY: `ptr` and `mpmc_ptr` were allocated with `alloc_layout` and `mpmc_alloc`.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
        std::alloc::dealloc(mpmc_ptr, mpmc_alloc);
    }
}

#[test]
fn spsc_waiter_gated_blocking_ping_pong_10k() {
    let layout = RingLayout::new(64, 4, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring =
        Arc::new(unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() });

    // Verify should_notify_and_clear fast-path when consumer_sleeping == 0
    assert!(!ring.should_notify_and_clear());
    assert!(ring.prepare_sleep());
    assert!(ring.should_notify_and_clear());
    assert!(!ring.should_notify_and_clear());

    const ITERATIONS: u64 = 10_000;
    let ring_tx = Arc::clone(&ring);
    let ring_rx = Arc::clone(&ring);
    std::thread::scope(|s| {
        s.spawn(move || {
            for i in 0..ITERATIONS {
                ring_tx.send(&i.to_le_bytes(), 0).expect("blocking send");
            }
        });
        s.spawn(move || {
            let mut out = [0u8; 16];
            for expected in 0..ITERATIONS {
                let len = ring_rx.recv(&mut out).expect("blocking recv");
                assert_eq!(len, 8);
                let got = u64::from_le_bytes(out[..8].try_into().unwrap());
                assert_eq!(got, expected);
            }
        });
    });

    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn mpmc_try_recv_batch_zero_alloc_on_empty_and_exact_payloads() {
    let layout = RingLayout::new(4096, 8, ChannelMode::Mpmc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, crate::buffer::CACHELINE_BYTES)
            .unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring = unsafe { MpmcRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() };

    // Empty ring: zero heap allocation
    let empty = ring.try_recv_batch(16);
    assert!(empty.is_empty());
    assert_eq!(empty.capacity(), 0);

    // Zero max: zero heap allocation
    let zero_max = ring.try_recv_batch(0);
    assert!(zero_max.is_empty());
    assert_eq!(zero_max.capacity(), 0);

    // Verify should_notify_and_clear fast-path when consumer_sleeping == 0
    assert!(!ring.should_notify_and_clear());
    assert!(ring.prepare_sleep());
    assert!(ring.should_notify_and_clear());
    assert!(!ring.should_notify_and_clear());

    // Partial fill with varied payload sizes including empty payload
    ring.try_send(b"", 11).unwrap();
    ring.try_send(b"hello", 22).unwrap();
    ring.try_send(b"world-payload", 33).unwrap();

    let batch = ring.try_recv_batch(2);
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0], (Vec::new(), 11));
    assert_eq!(batch[0].0.capacity(), 0);
    assert_eq!(batch[1], (b"hello".to_vec(), 22));
    assert_eq!(batch[1].0.capacity(), 5);

    let rest = ring.try_recv_batch(8);
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0], (b"world-payload".to_vec(), 33));
    assert_eq!(rest[0].0.capacity(), 13);

    let empty_again = ring.try_recv_batch(8);
    assert!(empty_again.is_empty());
    assert_eq!(empty_again.capacity(), 0);

    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}

#[test]
fn slot_view_release_clears_slice_and_len() {
    let layout = RingLayout::new(128, 4, ChannelMode::Spsc);
    let alloc_layout = std::alloc::Layout::from_size_align(layout.total_size, 64).expect("align");
    // SAFETY: `alloc_layout` has non-zero size and 64-byte alignment; freed below.
    let ptr = unsafe { std::alloc::alloc_zeroed(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` spans `layout.total_size` bytes and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: Exclusive initialization of fresh `region` matching `layout`.
    let spsc =
        Arc::new(unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() });
    spsc.send(b"hello", 0).expect("send spsc");
    let mut view = spsc.try_recv_view().expect("recv spsc");
    assert_eq!(view.as_slice(), b"hello");
    view.release();
    assert_eq!(view.len(), 0);
    assert!(view.is_empty());
    assert!(view.as_slice().is_empty());
    drop(view);
    drop(spsc);
    drop(region);
    // SAFETY: All handles dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }

    let mpmc = Arc::new(MpmcRing::new(128, 4).expect("mpmc"));
    mpmc.try_send(b"world", 0).expect("send mpmc");
    let mut mview = mpmc.try_recv_view().expect("recv mpmc");
    assert_eq!(mview.as_slice(), b"world");
    mview.release();
    assert_eq!(mview.len(), 0);
    assert!(mview.is_empty());
    assert!(mview.as_slice().is_empty());
}
