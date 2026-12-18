use super::*;
use proptest::prelude::*;
#[cfg(any(unix, windows))]
use std::process::Command;

#[test]
fn create_region_and_write() {
    let mut region = ShmRegion::create(1024).unwrap();
    assert!(region.len() >= 1024);
    // SAFETY: `region` is exclusively owned in this test and mapped for at least 1024 bytes.
    unsafe {
        let slice = region.as_mut_slice();
        slice[0] = 42;
        assert_eq!(region.as_slice()[0], 42);
    }
}

#[cfg(any(unix, windows))]
#[test]
fn create_and_open_named() {
    let name = unique_test_shm_name("/vtb-test");
    let mut region = match ShmRegion::create_named(&name, 4096) {
        Ok(region) => region,
        Err(ShmError::Sys(err)) if err.kind() == io::ErrorKind::PermissionDenied => return,
        Err(err) => panic!("create_named failed: {err:?}"),
    };
    // SAFETY: `region` is exclusively owned prior to opening `opened`.
    unsafe {
        region.as_mut_slice()[0] = 7;
    }
    let opened = ShmRegion::open_named(&name, 4096).unwrap();
    // SAFETY: `opened` maps the same segment with no concurrent writes during this read.
    unsafe {
        assert_eq!(opened.as_slice()[0], 7);
    }
    drop(region);
    drop(opened);
}

#[cfg(any(unix, windows))]
#[test]
fn invalid_name_rejected() {
    for bad in ["vertebra", "/", "/bad/nested/seg", "/tmp/vtb-nested/seg"] {
        let err = ShmRegion::create_named(bad, 1024).unwrap_err();
        assert!(
            matches!(err, ShmError::InvalidName),
            "expected InvalidName for {bad:?}: {err:?}"
        );
        let open_err = ShmRegion::open_named(bad, 1024).unwrap_err();
        assert!(
            matches!(open_err, ShmError::InvalidName),
            "expected InvalidName for {bad:?}: {open_err:?}"
        );
    }
}

#[cfg(any(unix, windows))]
#[test]
fn shm_multi_process_roundtrip() {
    if std::env::var("VERTEBRA_SHM_CHILD").is_ok() {
        let name = std::env::var("VERTEBRA_SHM_NAME").unwrap();
        let size: usize = std::env::var("VERTEBRA_SHM_SIZE").unwrap().parse().unwrap();
        let region = ShmRegion::open_named(&name, size).unwrap();
        // SAFETY: parent wrote byte `0` before spawning children and makes no further writes.
        unsafe {
            assert_eq!(region.as_slice()[0], 42);
        }
        return;
    }
    let name = unique_test_shm_name("/vtb-mp");
    let mut region = match ShmRegion::create_named(&name, 4096) {
        Ok(region) => region,
        Err(ShmError::Sys(err)) if err.kind() == io::ErrorKind::PermissionDenied => return,
        Err(err) => panic!("create_named failed: {err:?}"),
    };
    // SAFETY: `region` is exclusively owned in the parent before spawning child processes.
    unsafe {
        region.as_mut_slice()[0] = 42;
    }
    let exe = std::env::current_exe().unwrap();
    let mut child1 = Command::new(&exe)
        .env("VERTEBRA_SHM_CHILD", "1")
        .env("VERTEBRA_SHM_NAME", &name)
        .env("VERTEBRA_SHM_SIZE", "4096")
        .arg("--exact")
        .arg("shm::tests::shm_multi_process_roundtrip")
        .arg("--nocapture")
        .spawn()
        .unwrap();
    let mut child2 = Command::new(&exe)
        .env("VERTEBRA_SHM_CHILD", "1")
        .env("VERTEBRA_SHM_NAME", &name)
        .env("VERTEBRA_SHM_SIZE", "4096")
        .arg("--exact")
        .arg("shm::tests::shm_multi_process_roundtrip")
        .arg("--nocapture")
        .spawn()
        .unwrap();
    assert!(child1.wait().unwrap().success());
    assert!(child2.wait().unwrap().success());
}

#[cfg(any(unix, windows))]
#[test]
fn unlink_now_removes_name_while_mapping_stays_readable() {
    let name = unique_test_shm_name("/vtb-ul");
    let mut region = match ShmRegion::create_named(&name, 4096) {
        Ok(region) => region,
        Err(ShmError::Sys(err)) if err.kind() == io::ErrorKind::PermissionDenied => return,
        Err(err) => panic!("create_named failed: {err:?}"),
    };
    // SAFETY: `region` is exclusively owned in this test.
    unsafe {
        region.as_mut_slice()[0..4].copy_from_slice(b"ABCD");
    }
    assert!(ShmRegion::open_named(&name, 4096).is_ok());
    assert!(region.unlink_now());
    assert!(!region.unlink_now());
    assert!(region.handle().is_none() || cfg!(unix));
    assert!(ShmRegion::open_named(&name, 4096).is_err());
    // SAFETY: `region` mapping remains valid until `region` drops.
    unsafe {
        assert_eq!(&region.as_slice()[0..4], b"ABCD");
    }
}

#[test]
fn shm_capsule_from_arc_preserves_mapping_and_drops_cleanly() {
    use std::sync::atomic::Ordering;

    let mut region = ShmRegion::create(4096).unwrap();
    // SAFETY: `region` is exclusively owned before wrapping in `Arc`.
    unsafe {
        region.as_mut_slice()[0..4].copy_from_slice(&[9, 8, 7, 6]);
    }
    let arc_region = Arc::new(region);
    let weak = Arc::downgrade(&arc_region);
    let capsule = ShmCapsule::from_arc(arc_region);
    assert!(!capsule.ptr.is_null());
    assert!(capsule.len >= 4096);
    assert!(weak.upgrade().is_some());
    // SAFETY: `capsule.ptr` points to at least `capsule.len` valid bytes while `ctx` is live.
    unsafe {
        let slice = core::slice::from_raw_parts(capsule.ptr, 4);
        assert_eq!(slice, &[9, 8, 7, 6]);
    }
    let ctx = capsule.ctx.swap(core::ptr::null_mut(), Ordering::AcqRel);
    assert!(!ctx.is_null());
    // SAFETY: `ctx` was claimed once via atomic swap and is surrendered once to `drop_fn`.
    unsafe {
        (capsule.drop_fn)(ctx);
    }
    assert!(weak.upgrade().is_none());
}

#[cfg(any(unix, windows))]
#[test]
fn shm_capsule_concurrent_atomic_swap_and_single_unlink() {
    use std::sync::Barrier;
    use std::sync::atomic::Ordering;

    let name = unique_test_shm_name("/vtb-cap");
    let region = match ShmRegion::create_named(&name, 4096) {
        Ok(region) => region,
        Err(ShmError::Sys(err)) if err.kind() == io::ErrorKind::PermissionDenied => return,
        Err(err) => panic!("create_named failed: {err:?}"),
    };
    let arc_region = Arc::new(region);
    let weak = Arc::downgrade(&arc_region);
    let capsule = Arc::new(ShmCapsule::from_arc(arc_region));

    let thread_count = 8usize;
    let barrier = Arc::new(Barrier::new(thread_count));
    let claimed: Vec<usize> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(thread_count);
        for _ in 0..thread_count {
            let cap = Arc::clone(&capsule);
            let bar = Arc::clone(&barrier);
            handles.push(s.spawn(move || {
                bar.wait();
                cap.ctx.swap(core::ptr::null_mut(), Ordering::AcqRel) as usize
            }));
        }
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .filter(|&p| p != 0)
            .collect()
    });

    assert_eq!(claimed.len(), 1);
    let ctx = claimed[0] as *mut c_void;
    let unlink_fn = capsule.unlink_fn.expect("unlink_fn present");
    // SAFETY: `ctx` is owned exclusively by this test after winning the atomic swap.
    assert!(unsafe { unlink_fn(ctx) });
    // SAFETY: `ctx` is still live; second unlink must be a no-op returning `false`.
    assert!(!unsafe { unlink_fn(ctx) });

    let replacement = ShmRegion::create_named(&name, 4096).unwrap();
    // SAFETY: `ctx` is surrendered once to `drop_fn`, whose disarmed `unlink_name` must not
    // unlink the newly created `replacement` segment at `name`.
    unsafe {
        (capsule.drop_fn)(ctx);
    }
    assert!(weak.upgrade().is_none());
    assert!(ShmRegion::open_named(&name, 4096).is_ok());
    drop(replacement);
}

#[cfg(unix)]
#[test]
fn open_named_rejects_under_page_truncated_backing() {
    let tmp_name = unique_test_shm_name("/tmp/vtb-trunc");
    let cname = CString::new(tmp_name.as_str()).unwrap();
    // SAFETY: `cname` is a valid NUL-terminated path under `/tmp/vtb-*`.
    unsafe {
        let _ = libc::unlink(cname.as_ptr());
        let fd = libc::open(
            cname.as_ptr(),
            libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
            0o600,
        );
        assert!(fd >= 0);
        assert_eq!(libc::ftruncate(fd, 64), 0);
        libc::close(fd);
    }
    let err = ShmRegion::open_named(&tmp_name, 64).unwrap_err();
    let _ = shm_unlink_named(&tmp_name);
    assert!(matches!(err, ShmError::InvalidSize));
}

#[cfg(unix)]
#[test]
fn open_named_waits_for_magic_publication_and_times_out_when_uninitialized() {
    struct HookReset;
    impl Drop for HookReset {
        fn drop(&mut self) {
            MAGIC_WAIT_HOOK.with(|hook| {
                *hook.borrow_mut() = None;
            });
        }
    }

    let page = os_page_size().unwrap();
    let ready_name = unique_test_shm_name("/vtb-wm");
    let cname_ready = CString::new(ready_name.as_str()).unwrap();
    let total_len = page * 2;
    // SAFETY: `cname_ready` is a valid POSIX SHM name under `/vtb-*`.
    let fd = unsafe {
        let _ = libc::shm_unlink(cname_ready.as_ptr());
        let fd = libc::shm_open(
            cname_ready.as_ptr(),
            libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
            0o600,
        );
        assert!(fd >= 0);
        assert_eq!(libc::ftruncate(fd, total_len as libc::off_t), 0);
        fd
    };
    // SAFETY: `fd` holds `total_len` zeroed bytes.
    let writer_region = unsafe { unix::map_fd_region(fd, total_len) }.unwrap();
    let wait_signal = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    MAGIC_WAIT_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Arc::clone(&wait_signal));
    });
    let _hook_reset = HookReset;
    let publisher_signal = Arc::clone(&wait_signal);
    let publisher = std::thread::spawn(move || {
        let mut reg = writer_region;
        let (lock, cvar) = &*publisher_signal;
        let guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let _guard = cvar
            .wait_while(guard, |waited| !*waited)
            .unwrap_or_else(|e| e.into_inner());
        // SAFETY: exclusive test writer before `SHM_OWNER_MAGIC` publication.
        unsafe {
            reg.as_mut_slice()[0..4].copy_from_slice(b"OKAY");
            let owner_page = &*(reg.as_ptr().add(page) as *const ShmOwnerPage);
            owner_page
                .header
                .init_state
                .store(SHM_INIT_READY, Ordering::Relaxed);
            owner_page
                .header
                .owner_pid
                .store(std::process::id(), Ordering::Relaxed);
            owner_page
                .header
                .owner_generation
                .store(1, Ordering::Relaxed);
            owner_page.user_len.store(page as u64, Ordering::Relaxed);
            owner_page.magic.store(SHM_OWNER_MAGIC, Ordering::Release);
        }
        reg
    });

    let opened = ShmRegion::open_named(&ready_name, page).unwrap();
    assert!(*wait_signal.0.lock().unwrap_or_else(|e| e.into_inner()));
    // SAFETY: writer published `b"OKAY"` before releasing `SHM_OWNER_MAGIC`.
    unsafe {
        assert_eq!(&opened.as_slice()[0..4], b"OKAY");
    }
    drop(opened);
    let _ = shm_unlink_named(&ready_name);
    drop(publisher.join().unwrap());

    let timeout_name = unique_test_shm_name("/vtb-mto");
    let cname_to = CString::new(timeout_name.as_str()).unwrap();
    // SAFETY: creating raw zeroed SHM segment without `SHM_OWNER_MAGIC`.
    unsafe {
        let _ = libc::shm_unlink(cname_to.as_ptr());
        let fd_to = libc::shm_open(
            cname_to.as_ptr(),
            libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
            0o600,
        );
        assert!(fd_to >= 0);
        assert_eq!(libc::ftruncate(fd_to, total_len as libc::off_t), 0);
        libc::close(fd_to);
    }
    let err = ShmRegion::open_named(&timeout_name, page).unwrap_err();
    let _ = shm_unlink_named(&timeout_name);
    assert!(matches!(err, ShmError::InitTimeout));
}

#[cfg(any(unix, windows))]
proptest! {
    #[test]
    fn long_names_are_rejected(len in 256usize..512) {
        let name = format!("/{}", "a".repeat(len));
        let err = ShmRegion::create_named(&name, 1024).unwrap_err();
        prop_assert!(matches!(err, ShmError::InvalidName | ShmError::Name(_)));
    }
}
