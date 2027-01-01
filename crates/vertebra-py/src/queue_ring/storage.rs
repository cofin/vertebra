use core::ptr::NonNull;
use core::sync::atomic::{AtomicU32, AtomicU64, Ordering};
#[cfg(unix)]
use std::ffi::CString;
#[cfg(windows)]
use std::os::windows::fs::OpenOptionsExt;
#[cfg(windows)]
use std::path::PathBuf;
use std::time::{Duration, Instant};

use pyo3::exceptions::{PyOSError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
#[cfg(windows)]
use vertebra_core::notify::WinNamedEvent;
#[cfg(windows)]
use vertebra_core::shm::ShmRegion;
use vertebra_core::shm::os_page_size;
use vertebra_core::sync::{wait_on_address_timeout, wake_one};

#[cfg(windows)]
pub(super) const WINDOWS_WAIT_SLICE_MS: u64 = 25;
#[cfg(windows)]
const WINDOWS_DELETE_PENDING_RETRY_MS: u64 = 50;

pub(super) const RING_MAGIC: u64 = u64::from_le_bytes(*b"VTBQRING");
pub(super) const RING_VERSION: u32 = 1;
pub(super) const INIT_PENDING: u32 = 0;
pub(super) const INIT_READY: u32 = 1;
pub(super) const MAX_RECORD_KEY_BYTES: usize = 256;
const ATTACH_TIMEOUT_MS: u64 = 2000;
pub(super) const SLOT_FLAG_INLINE: u8 = 0;
pub(super) const SLOT_FLAG_SPILLED: u8 = 1;
pub(super) const RING_FLAG_INLINE: u32 = 0;
pub(super) const RING_FLAG_SPILLED: u32 = 1;

#[repr(C, align(64))]
pub(super) struct RingHeader {
    pub(super) magic: AtomicU64,
    pub(super) init_state: AtomicU32,
    pub(super) version: u32,
    pub(super) capacity: u64,
    pub(super) slot_bytes: u64,
    pub(super) ring_lock: AtomicU32,
    pub(super) record_lock: AtomicU32,
    pub(super) notify_epoch: AtomicU32,
    #[cfg(windows)]
    pub(super) broadcast_epoch: AtomicU32,
    #[cfg(not(windows))]
    pub(super) _pad: u32,
    pub(super) head: AtomicU64,
    pub(super) tail: AtomicU64,
    pub(super) record_hwm: AtomicU64,
}

#[repr(C)]
pub(super) struct RingSlotMeta {
    pub(super) len: u32,
    pub(super) flags: u32,
}

#[repr(C)]
pub(super) struct RecordSlotMeta {
    pub(super) key_hash: u64,
    pub(super) data_len: u32,
    pub(super) key_len: u16,
    pub(super) occupied: u8,
    pub(super) flags: u8,
    pub(super) key: [u8; MAX_RECORD_KEY_BYTES],
}

#[derive(Clone, Copy)]
pub(super) struct RingLayout {
    pub(super) capacity: usize,
    pub(super) slot_bytes: usize,
    pub(super) aligned_slot_bytes: usize,
    pub(super) ring_meta_off: usize,
    pub(super) ring_payload_off: usize,
    pub(super) record_meta_off: usize,
    pub(super) record_payload_off: usize,
    pub(super) total_bytes: usize,
}

impl RingLayout {
    pub(super) fn compute(capacity: usize, slot_bytes: usize) -> PyResult<Self> {
        if capacity == 0 || slot_bytes == 0 {
            return Err(PyValueError::new_err(
                "capacity and slot_bytes must be positive",
            ));
        }
        let aligned_slot_bytes = slot_bytes
            .checked_next_multiple_of(8)
            .ok_or_else(|| PyValueError::new_err("slot_bytes overflow"))?;
        let ring_meta_off = core::mem::size_of::<RingHeader>();
        let ring_meta_bytes = capacity
            .checked_mul(core::mem::size_of::<RingSlotMeta>())
            .ok_or_else(|| PyValueError::new_err("ring metadata size overflow"))?;
        let ring_payload_off = ring_meta_off
            .checked_add(ring_meta_bytes)
            .ok_or_else(|| PyValueError::new_err("ring payload offset overflow"))?;
        let payload_area_bytes = capacity
            .checked_mul(aligned_slot_bytes)
            .ok_or_else(|| PyValueError::new_err("ring payload size overflow"))?;
        let record_meta_off = ring_payload_off
            .checked_add(payload_area_bytes)
            .ok_or_else(|| PyValueError::new_err("record metadata offset overflow"))?;
        let record_meta_bytes = capacity
            .checked_mul(core::mem::size_of::<RecordSlotMeta>())
            .ok_or_else(|| PyValueError::new_err("record metadata size overflow"))?;
        let record_payload_off = record_meta_off
            .checked_add(record_meta_bytes)
            .ok_or_else(|| PyValueError::new_err("record payload offset overflow"))?;
        let raw_total = record_payload_off
            .checked_add(payload_area_bytes)
            .ok_or_else(|| PyValueError::new_err("total segment size overflow"))?;
        let page = os_page_size().unwrap_or(4096);
        let total_bytes = raw_total
            .checked_next_multiple_of(page)
            .ok_or_else(|| PyValueError::new_err("page-aligned size overflow"))?;
        Ok(Self {
            capacity,
            slot_bytes,
            aligned_slot_bytes,
            ring_meta_off,
            ring_payload_off,
            record_meta_off,
            record_payload_off,
            total_bytes,
        })
    }
}

pub(crate) fn derive_shm_digest(name: &str) -> PyResult<u64> {
    if name.is_empty() || name.contains('\0') {
        return Err(PyValueError::new_err(
            "SharedQueue name must be non-empty and contain no NUL bytes",
        ));
    }
    Ok(vertebra_core::broker::stable_hash64(name.as_bytes()))
}

pub(crate) fn derive_shm_path_from_digest(digest: u64) -> String {
    format!("/vtbq_{digest:016x}")
}

#[cfg(test)]
pub(crate) fn derive_shm_path(name: &str) -> PyResult<String> {
    let digest = derive_shm_digest(name)?;
    Ok(derive_shm_path_from_digest(digest))
}

#[cfg(windows)]
pub(super) fn windows_shm_file_path(shm_path: &str) -> PathBuf {
    let file_stem = shm_path.trim_start_matches('/');
    std::env::temp_dir().join(format!("{file_stem}.shm"))
}

#[cfg(windows)]
pub(super) fn open_windows_notify_event(digest: u64) -> PyResult<WinNamedEvent> {
    let event_name = format!("Local\\vtbq_evt_{digest:016x}");
    WinNamedEvent::open_or_create_auto_reset(&event_name)
        .map_err(|err| PyOSError::new_err(err.to_string()))
}

pub(super) fn validate_record_key(task_id: &str) -> PyResult<&[u8]> {
    let key_bytes = task_id.as_bytes();
    if key_bytes.is_empty() || key_bytes.len() > MAX_RECORD_KEY_BYTES {
        return Err(PyValueError::new_err(format!(
            "Record key length must be 1..={MAX_RECORD_KEY_BYTES} bytes"
        )));
    }
    Ok(key_bytes)
}

pub(super) struct ShmMutex<'a>(pub(super) &'a AtomicU32);

impl<'a> ShmMutex<'a> {
    #[inline]
    pub(super) fn try_lock(&self) -> Option<ShmMutexGuard<'a>> {
        self.0
            .compare_exchange(0, 1, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| ShmMutexGuard(self.0))
    }

    pub(super) fn lock(&self) -> ShmMutexGuard<'a> {
        if self
            .0
            .compare_exchange(0, 1, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            return ShmMutexGuard(self.0);
        }
        let mut spins = 0u32;
        let mut contended = false;
        loop {
            if contended {
                if self.0.swap(2, Ordering::Acquire) == 0 {
                    return ShmMutexGuard(self.0);
                }
            } else if self
                .0
                .compare_exchange_weak(0, 1, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                return ShmMutexGuard(self.0);
            }
            if !contended && spins < 64 {
                spins += 1;
                core::hint::spin_loop();
                continue;
            }
            let cur = self.0.load(Ordering::Relaxed);
            if cur == 2
                || (cur == 1
                    && self
                        .0
                        .compare_exchange(1, 2, Ordering::Relaxed, Ordering::Relaxed)
                        .is_ok())
            {
                contended = true;
            } else {
                continue;
            }
            #[cfg(windows)]
            {
                // `WaitOnAddress` is intra-process only on Windows; bound the wait slice to
                // 1 ms and yield so cross-process lock releases are observed promptly.
                let _ = wait_on_address_timeout(self.0, 2, Duration::from_millis(1));
                std::thread::yield_now();
            }
            #[cfg(not(windows))]
            {
                let _ = wait_on_address_timeout(self.0, 2, Duration::from_millis(2));
            }
        }
    }
}

pub(super) struct ShmMutexGuard<'a>(&'a AtomicU32);

impl Drop for ShmMutexGuard<'_> {
    fn drop(&mut self) {
        if self.0.swap(0, Ordering::Release) == 2 {
            let _ = wake_one(self.0);
        }
    }
}

pub(super) struct MappedRing {
    ptr: NonNull<u8>,
    #[cfg(unix)]
    map_len: usize,
    #[cfg(windows)]
    _region: ShmRegion,
    pub(super) layout: RingLayout,
}

// SAFETY: `MappedRing` owns a process-wide shared mapping synchronized via atomics and futexes.
unsafe impl Send for MappedRing {}
// SAFETY: All interior mutations to the mapped SHM region are serialized via atomics and `ShmMutex`.
unsafe impl Sync for MappedRing {}

#[cfg(unix)]
impl Drop for MappedRing {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` and `self.map_len` were produced by a successful `libc::mmap`.
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast(), self.map_len);
        }
    }
}

impl MappedRing {
    pub(super) fn header(&self) -> &RingHeader {
        // SAFETY: offset 0 holds an aligned, initialized `RingHeader` within `0..self.map_len`.
        unsafe { &*self.ptr.as_ptr().cast::<RingHeader>() }
    }

    #[inline]
    fn assert_slot_in_bounds(&self, idx: usize) {
        assert!(
            idx < self.layout.capacity,
            "queue_ring slot index {idx} out of bounds (capacity {})",
            self.layout.capacity
        );
    }

    #[inline]
    fn assert_lock_guard(&self, guard: &ShmMutexGuard<'_>, expected: &AtomicU32, label: &str) {
        assert!(
            core::ptr::eq(guard.0, expected),
            "queue_ring guard does not match {label}"
        );
    }

    pub(super) fn ring_meta(&self, idx: usize) -> &RingSlotMeta {
        self.assert_slot_in_bounds(idx);
        let off = self.layout.ring_meta_off + idx * core::mem::size_of::<RingSlotMeta>();
        // SAFETY: `assert_slot_in_bounds` verified `idx < self.layout.capacity`, so `off` is
        // within the mapped region and 8-byte aligned.
        unsafe { &*(self.ptr.as_ptr().add(off).cast::<RingSlotMeta>()) }
    }

    /// Return an exclusive reference to ring slot `idx` metadata.
    ///
    /// # Safety
    /// Caller must not hold a concurrent shared reference to slot `idx` metadata.
    pub(super) unsafe fn ring_meta_mut<'g>(
        &'g self,
        guard: &'g mut ShmMutexGuard<'_>,
        idx: usize,
    ) -> &'g mut RingSlotMeta {
        self.assert_lock_guard(guard, &self.header().ring_lock, "ring_lock");
        self.assert_slot_in_bounds(idx);
        let off = self.layout.ring_meta_off + idx * core::mem::size_of::<RingSlotMeta>();
        // SAFETY: `ring_lock` is held via `guard`, `idx` is in bounds, and caller guarantees no aliasing ref.
        unsafe { &mut *(self.ptr.as_ptr().add(off).cast::<RingSlotMeta>()) }
    }

    pub(super) fn ring_payload(&self, idx: usize) -> &[u8] {
        self.assert_slot_in_bounds(idx);
        let off = self.layout.ring_payload_off + idx * self.layout.aligned_slot_bytes;
        // SAFETY: `assert_slot_in_bounds` verified `idx < self.layout.capacity`, and caller holds `ring_lock`.
        unsafe { core::slice::from_raw_parts(self.ptr.as_ptr().add(off), self.layout.slot_bytes) }
    }

    /// Return an exclusive reference to ring slot `idx` payload bytes.
    ///
    /// # Safety
    /// Caller must not hold a concurrent shared reference to slot `idx` payload.
    pub(super) unsafe fn ring_payload_mut<'g>(
        &'g self,
        guard: &'g mut ShmMutexGuard<'_>,
        idx: usize,
    ) -> &'g mut [u8] {
        self.assert_lock_guard(guard, &self.header().ring_lock, "ring_lock");
        self.assert_slot_in_bounds(idx);
        let off = self.layout.ring_payload_off + idx * self.layout.aligned_slot_bytes;
        // SAFETY: `ring_lock` is held via `guard`, `idx` is in bounds, and caller guarantees no aliasing ref.
        unsafe {
            core::slice::from_raw_parts_mut(self.ptr.as_ptr().add(off), self.layout.slot_bytes)
        }
    }

    pub(super) fn record_meta(&self, idx: usize) -> &RecordSlotMeta {
        self.assert_slot_in_bounds(idx);
        let off = self.layout.record_meta_off + idx * core::mem::size_of::<RecordSlotMeta>();
        // SAFETY: `assert_slot_in_bounds` verified `idx < self.layout.capacity`, so `off` is
        // within the mapped region and 8-byte aligned.
        unsafe { &*(self.ptr.as_ptr().add(off).cast::<RecordSlotMeta>()) }
    }

    /// Return an exclusive reference to record slot `idx` metadata.
    ///
    /// # Safety
    /// Caller must not hold a concurrent shared reference to slot `idx` metadata.
    pub(super) unsafe fn record_meta_mut<'g>(
        &'g self,
        guard: &'g mut ShmMutexGuard<'_>,
        idx: usize,
    ) -> &'g mut RecordSlotMeta {
        self.assert_lock_guard(guard, &self.header().record_lock, "record_lock");
        self.assert_slot_in_bounds(idx);
        let off = self.layout.record_meta_off + idx * core::mem::size_of::<RecordSlotMeta>();
        // SAFETY: `record_lock` is held via `guard`, `idx` is in bounds, and caller guarantees no aliasing ref.
        unsafe { &mut *(self.ptr.as_ptr().add(off).cast::<RecordSlotMeta>()) }
    }

    pub(super) fn record_payload(&self, idx: usize) -> &[u8] {
        self.assert_slot_in_bounds(idx);
        let off = self.layout.record_payload_off + idx * self.layout.aligned_slot_bytes;
        // SAFETY: `assert_slot_in_bounds` verified `idx < self.layout.capacity`, and caller holds `record_lock`.
        unsafe { core::slice::from_raw_parts(self.ptr.as_ptr().add(off), self.layout.slot_bytes) }
    }

    /// Return an exclusive reference to record slot `idx` payload bytes.
    ///
    /// # Safety
    /// Caller must not hold a concurrent shared reference to slot `idx` payload.
    pub(super) unsafe fn record_payload_mut<'g>(
        &'g self,
        guard: &'g mut ShmMutexGuard<'_>,
        idx: usize,
    ) -> &'g mut [u8] {
        self.assert_lock_guard(guard, &self.header().record_lock, "record_lock");
        self.assert_slot_in_bounds(idx);
        let off = self.layout.record_payload_off + idx * self.layout.aligned_slot_bytes;
        // SAFETY: `record_lock` is held via `guard`, `idx` is in bounds, and caller guarantees no aliasing ref.
        unsafe {
            core::slice::from_raw_parts_mut(self.ptr.as_ptr().add(off), self.layout.slot_bytes)
        }
    }

    pub(super) fn find_record_slot(
        &self,
        key_bytes: &[u8],
        key_hash: u64,
        hwm: usize,
    ) -> Option<usize> {
        let limit = hwm.min(self.layout.capacity);
        for idx in 0..limit {
            let meta = self.record_meta(idx);
            if meta.occupied == 1
                && meta.key_hash == key_hash
                && meta.key_len as usize == key_bytes.len()
                && &meta.key[..key_bytes.len()] == key_bytes
            {
                return Some(idx);
            }
        }
        None
    }

    pub(super) fn find_free_record_slot(&self) -> Option<usize> {
        (0..self.layout.capacity).find(|&idx| self.record_meta(idx).occupied == 0)
    }

    pub(super) fn shrink_record_hwm(&self) {
        let hdr = self.header();
        let mut hwm = (hdr.record_hwm.load(Ordering::Acquire) as usize).min(self.layout.capacity);
        while hwm > 0 && self.record_meta(hwm - 1).occupied == 0 {
            hwm -= 1;
        }
        hdr.record_hwm.store(hwm as u64, Ordering::Release);
    }

    pub(super) fn write_record_slot(
        &self,
        guard: &mut ShmMutexGuard<'_>,
        idx: usize,
        key_bytes: &[u8],
        key_hash: u64,
        data: &[u8],
        flags: u8,
    ) {
        // SAFETY: `record_lock` is held via `guard` and no aliasing slot references exist here.
        let meta = unsafe {
            self.record_payload_mut(guard, idx)[..data.len()].copy_from_slice(data);
            self.record_meta_mut(guard, idx)
        };
        meta.key_hash = key_hash;
        meta.key_len = key_bytes.len() as u16;
        meta.data_len = data.len() as u32;
        meta.key[..key_bytes.len()].copy_from_slice(key_bytes);
        meta.flags = flags;
        meta.occupied = 1;
    }
}

fn init_ring_header(hdr: &mut RingHeader, layout: RingLayout) {
    hdr.init_state.store(INIT_PENDING, Ordering::Relaxed);
    hdr.version = RING_VERSION;
    hdr.capacity = layout.capacity as u64;
    hdr.slot_bytes = layout.slot_bytes as u64;
    hdr.ring_lock.store(0, Ordering::Relaxed);
    hdr.record_lock.store(0, Ordering::Relaxed);
    hdr.notify_epoch.store(0, Ordering::Relaxed);
    #[cfg(windows)]
    hdr.broadcast_epoch.store(0, Ordering::Relaxed);
    hdr.head.store(0, Ordering::Relaxed);
    hdr.tail.store(0, Ordering::Relaxed);
    hdr.record_hwm.store(0, Ordering::Relaxed);
    hdr.magic.store(RING_MAGIC, Ordering::Release);
    hdr.init_state.store(INIT_READY, Ordering::Release);
}

#[cfg(unix)]
pub(super) fn open_or_create_ring(
    shm_path: &str,
    capacity: usize,
    slot_bytes: usize,
) -> PyResult<MappedRing> {
    let req_layout = RingLayout::compute(capacity, slot_bytes)?;
    let cname = CString::new(shm_path)
        .map_err(|e| PyValueError::new_err(format!("Invalid SHM path: {e}")))?;
    let start = Instant::now();
    let deadline = Duration::from_millis(ATTACH_TIMEOUT_MS);

    loop {
        // SAFETY: `cname` is a NUL-terminated CString; `O_CREAT | O_EXCL` atomically selects one creator.
        let fd = unsafe {
            libc::shm_open(
                cname.as_ptr(),
                libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
                0o600,
            )
        };
        if fd >= 0 {
            // SAFETY: `fd` is exclusively owned here and sized to `req_layout.total_bytes`.
            if unsafe { libc::ftruncate(fd, req_layout.total_bytes as libc::off_t) } != 0 {
                let err = std::io::Error::last_os_error();
                // SAFETY: clean up failed creator FD and SHM path.
                unsafe {
                    libc::close(fd);
                    let _ = libc::shm_unlink(cname.as_ptr());
                }
                return Err(PyOSError::new_err(err.to_string()));
            }
            // SAFETY: `fd` is truncated to `req_layout.total_bytes` bytes.
            let raw_ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    req_layout.total_bytes,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED,
                    fd,
                    0,
                )
            };
            // SAFETY: `fd` is no longer needed after `mmap`.
            unsafe {
                libc::close(fd);
            }
            if raw_ptr == libc::MAP_FAILED {
                let err = std::io::Error::last_os_error();
                // SAFETY: `cname` was created by this process; clean up on map failure.
                unsafe {
                    let _ = libc::shm_unlink(cname.as_ptr());
                }
                return Err(PyOSError::new_err(err.to_string()));
            }
            let ptr = NonNull::new(raw_ptr.cast::<u8>())
                .ok_or_else(|| PyRuntimeError::new_err("mmap returned null"))?;
            let mapped = MappedRing {
                ptr,
                map_len: req_layout.total_bytes,
                layout: req_layout,
            };
            // SAFETY: offset 0 in newly truncated SHM holds `RingHeader`.
            let hdr = unsafe { &mut *mapped.ptr.as_ptr().cast::<RingHeader>() };
            init_ring_header(hdr, req_layout);
            return Ok(mapped);
        }

        let create_err = std::io::Error::last_os_error();
        if create_err.raw_os_error() != Some(libc::EEXIST) {
            return Err(PyOSError::new_err(create_err.to_string()));
        }

        // SAFETY: `cname` is a NUL-terminated CString for opening an existing SHM segment.
        let attach_fd = unsafe { libc::shm_open(cname.as_ptr(), libc::O_RDWR, 0o600) };
        if attach_fd < 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ENOENT) {
                if start.elapsed() >= deadline {
                    return Err(PyRuntimeError::new_err(
                        "Timed out attaching to SharedQueue",
                    ));
                }
                continue;
            }
            return Err(PyOSError::new_err(err.to_string()));
        }

        // SAFETY: `st` is zero-initialized POD passed to `fstat`.
        let mut st: libc::stat = unsafe { core::mem::zeroed() };
        // SAFETY: `attach_fd` is an open SHM descriptor.
        if unsafe { libc::fstat(attach_fd, &mut st) } != 0 {
            let err = std::io::Error::last_os_error();
            // SAFETY: `attach_fd` is owned here.
            unsafe {
                libc::close(attach_fd);
            }
            return Err(PyOSError::new_err(err.to_string()));
        }
        let file_len = usize::try_from(st.st_size).unwrap_or(0);
        if file_len < core::mem::size_of::<RingHeader>() {
            // SAFETY: `attach_fd` is owned here; creator may still be calling `ftruncate`.
            unsafe {
                libc::close(attach_fd);
            }
            if start.elapsed() >= deadline {
                return Err(PyRuntimeError::new_err(
                    "Timed out waiting for SharedQueue initialization",
                ));
            }
            std::thread::sleep(Duration::from_millis(1));
            continue;
        }

        // SAFETY: `attach_fd` is verified to have at least `file_len` bytes.
        let raw_ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                file_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                attach_fd,
                0,
            )
        };
        // SAFETY: `attach_fd` is no longer needed after `mmap`.
        unsafe {
            libc::close(attach_fd);
        }
        if raw_ptr == libc::MAP_FAILED {
            return Err(PyOSError::new_err(
                std::io::Error::last_os_error().to_string(),
            ));
        }
        let ptr = NonNull::new(raw_ptr.cast::<u8>())
            .ok_or_else(|| PyRuntimeError::new_err("mmap returned null"))?;

        loop {
            // SAFETY: `file_len >= size_of::<RingHeader>()` and `ptr` is mapped for `file_len`.
            let hdr = unsafe { &*ptr.as_ptr().cast::<RingHeader>() };
            if hdr.magic.load(Ordering::Acquire) == RING_MAGIC
                && hdr.init_state.load(Ordering::Acquire) == INIT_READY
            {
                if hdr.version != RING_VERSION {
                    let found_version = hdr.version;
                    // SAFETY: `ptr` was mapped with `file_len`.
                    unsafe {
                        libc::munmap(ptr.as_ptr().cast(), file_len);
                    }
                    return Err(PyValueError::new_err(format!(
                        "Unsupported SharedQueue version {found_version}; expected {RING_VERSION}"
                    )));
                }
                let seg_cap = usize::try_from(hdr.capacity).unwrap_or(0);
                let seg_slot = usize::try_from(hdr.slot_bytes).unwrap_or(0);
                let seg_layout = match RingLayout::compute(seg_cap, seg_slot) {
                    Ok(layout) => layout,
                    Err(err) => {
                        // SAFETY: `ptr` was mapped with `file_len`.
                        unsafe {
                            libc::munmap(ptr.as_ptr().cast(), file_len);
                        }
                        return Err(err);
                    }
                };
                if file_len < seg_layout.total_bytes {
                    // SAFETY: `ptr` was mapped with `file_len`.
                    unsafe {
                        libc::munmap(ptr.as_ptr().cast(), file_len);
                    }
                    return Err(PyValueError::new_err(
                        "Existing SharedQueue segment is smaller than header layout",
                    ));
                }
                return Ok(MappedRing {
                    ptr,
                    map_len: file_len,
                    layout: seg_layout,
                });
            }
            if start.elapsed() >= deadline {
                // SAFETY: `ptr` was mapped with `file_len`.
                unsafe {
                    libc::munmap(ptr.as_ptr().cast(), file_len);
                }
                return Err(PyRuntimeError::new_err(
                    "Timed out waiting for SharedQueue header readiness",
                ));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

#[cfg(unix)]
pub(super) fn open_existing_ring_for_unlink(shm_path: &str) -> Option<MappedRing> {
    let cname = CString::new(shm_path).ok()?;
    // SAFETY: `cname` is a NUL-terminated CString for opening an existing SHM segment read-only.
    let fd = unsafe { libc::shm_open(cname.as_ptr(), libc::O_RDONLY, 0) };
    if fd < 0 {
        return None;
    }
    // SAFETY: `st` is zero-initialized POD passed to `fstat`.
    let mut st: libc::stat = unsafe { core::mem::zeroed() };
    // SAFETY: `fd` is an open SHM descriptor.
    let stat_ok = unsafe { libc::fstat(fd, &mut st) } == 0;
    if !stat_ok {
        // SAFETY: `fd` is owned here.
        unsafe {
            libc::close(fd);
        }
        return None;
    }
    let file_len = usize::try_from(st.st_size).unwrap_or(0);
    if file_len < core::mem::size_of::<RingHeader>() {
        // SAFETY: `fd` is owned here.
        unsafe {
            libc::close(fd);
        }
        return None;
    }
    // SAFETY: `fd` is verified to have at least `file_len` bytes.
    let raw_ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            file_len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            fd,
            0,
        )
    };
    // SAFETY: `fd` is no longer needed after `mmap`.
    unsafe {
        libc::close(fd);
    }
    if raw_ptr == libc::MAP_FAILED {
        return None;
    }
    let ptr = NonNull::new(raw_ptr.cast::<u8>())?;
    // SAFETY: `file_len >= size_of::<RingHeader>()` and `ptr` is mapped for `file_len`.
    let hdr = unsafe { &*ptr.as_ptr().cast::<RingHeader>() };
    if hdr.magic.load(Ordering::Acquire) != RING_MAGIC
        || hdr.init_state.load(Ordering::Acquire) != INIT_READY
        || hdr.version != RING_VERSION
    {
        // SAFETY: `ptr` was mapped with `file_len`.
        unsafe {
            libc::munmap(ptr.as_ptr().cast(), file_len);
        }
        return None;
    }
    let (Ok(seg_cap), Ok(seg_slot)) = (
        usize::try_from(hdr.capacity),
        usize::try_from(hdr.slot_bytes),
    ) else {
        // SAFETY: `ptr` was mapped with `file_len`.
        unsafe {
            libc::munmap(ptr.as_ptr().cast(), file_len);
        }
        return None;
    };
    let Ok(seg_layout) = RingLayout::compute(seg_cap, seg_slot) else {
        // SAFETY: `ptr` was mapped with `file_len`.
        unsafe {
            libc::munmap(ptr.as_ptr().cast(), file_len);
        }
        return None;
    };
    if file_len < seg_layout.total_bytes {
        // SAFETY: `ptr` was mapped with `file_len`.
        unsafe {
            libc::munmap(ptr.as_ptr().cast(), file_len);
        }
        return None;
    }
    Some(MappedRing {
        ptr,
        map_len: file_len,
        layout: seg_layout,
    })
}

#[cfg(windows)]
fn map_windows_file(
    file: &std::fs::File,
    map_len: usize,
) -> Result<(ShmRegion, NonNull<u8>), std::io::Error> {
    let region = ShmRegion::map_file_handle(file, map_len)
        .map_err(|err| std::io::Error::other(err.to_string()))?;
    let ptr = NonNull::new(region.as_ptr())
        .ok_or_else(|| std::io::Error::other("MapViewOfFile returned null"))?;
    Ok((region, ptr))
}

#[cfg(windows)]
pub(super) fn open_or_create_ring(
    shm_path: &str,
    capacity: usize,
    slot_bytes: usize,
) -> PyResult<MappedRing> {
    let req_layout = RingLayout::compute(capacity, slot_bytes)?;
    let file_path = windows_shm_file_path(shm_path);
    let start = Instant::now();
    let deadline = Duration::from_millis(ATTACH_TIMEOUT_MS);
    let delete_pending_deadline = Duration::from_millis(WINDOWS_DELETE_PENDING_RETRY_MS);
    let mut denied_since: Option<Instant> = None;

    loop {
        match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .share_mode(7)
            .open(&file_path)
        {
            Ok(file) => {
                if let Err(err) = file.set_len(req_layout.total_bytes as u64) {
                    drop(file);
                    let _ = std::fs::remove_file(&file_path);
                    return Err(PyOSError::new_err(err.to_string()));
                }
                let (region, ptr) = match map_windows_file(&file, req_layout.total_bytes) {
                    Ok(mapped) => mapped,
                    Err(err) => {
                        drop(file);
                        let _ = std::fs::remove_file(&file_path);
                        return Err(PyOSError::new_err(err.to_string()));
                    }
                };
                drop(file);
                let mapped = MappedRing {
                    ptr,
                    _region: region,
                    layout: req_layout,
                };
                // SAFETY: offset 0 in newly truncated SHM holds `RingHeader`.
                let hdr = unsafe { &mut *mapped.ptr.as_ptr().cast::<RingHeader>() };
                init_ring_header(hdr, req_layout);
                return Ok(mapped);
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                denied_since = None;
            }
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                let first_denied = *denied_since.get_or_insert_with(Instant::now);
                if first_denied.elapsed() < delete_pending_deadline && start.elapsed() < deadline {
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                }
                return Err(PyOSError::new_err(err.to_string()));
            }
            Err(err) => return Err(PyOSError::new_err(err.to_string())),
        }

        let attach_file = match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(7)
            .open(&file_path)
        {
            Ok(file) => {
                denied_since = None;
                file
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if start.elapsed() >= deadline {
                    return Err(PyRuntimeError::new_err(
                        "Timed out attaching to SharedQueue",
                    ));
                }
                continue;
            }
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                let first_denied = *denied_since.get_or_insert_with(Instant::now);
                if first_denied.elapsed() < delete_pending_deadline && start.elapsed() < deadline {
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                }
                return Err(PyOSError::new_err(err.to_string()));
            }
            Err(err) => return Err(PyOSError::new_err(err.to_string())),
        };

        let file_len = match attach_file.metadata() {
            Ok(meta) => usize::try_from(meta.len()).unwrap_or(0),
            Err(err) => return Err(PyOSError::new_err(err.to_string())),
        };
        if file_len < core::mem::size_of::<RingHeader>() {
            drop(attach_file);
            if start.elapsed() >= deadline {
                return Err(PyRuntimeError::new_err(
                    "Timed out waiting for SharedQueue initialization",
                ));
            }
            std::thread::sleep(Duration::from_millis(1));
            continue;
        }
        let page = os_page_size().unwrap_or(4096);
        if file_len < page || !file_len.is_multiple_of(page) {
            return Err(PyValueError::new_err(
                "Existing SharedQueue segment is smaller than header layout",
            ));
        }

        let (region, ptr) = map_windows_file(&attach_file, file_len)
            .map_err(|err| PyOSError::new_err(err.to_string()))?;
        drop(attach_file);

        loop {
            // SAFETY: `file_len >= size_of::<RingHeader>()` and `ptr` is mapped for `file_len`.
            let hdr = unsafe { &*ptr.as_ptr().cast::<RingHeader>() };
            if hdr.magic.load(Ordering::Acquire) == RING_MAGIC
                && hdr.init_state.load(Ordering::Acquire) == INIT_READY
            {
                if hdr.version != RING_VERSION {
                    return Err(PyValueError::new_err(format!(
                        "Unsupported SharedQueue version {}; expected {RING_VERSION}",
                        hdr.version
                    )));
                }
                let seg_cap = usize::try_from(hdr.capacity).unwrap_or(0);
                let seg_slot = usize::try_from(hdr.slot_bytes).unwrap_or(0);
                let seg_layout = RingLayout::compute(seg_cap, seg_slot)?;
                if file_len < seg_layout.total_bytes {
                    return Err(PyValueError::new_err(
                        "Existing SharedQueue segment is smaller than header layout",
                    ));
                }
                return Ok(MappedRing {
                    ptr,
                    _region: region,
                    layout: seg_layout,
                });
            }
            if start.elapsed() >= deadline {
                return Err(PyRuntimeError::new_err(
                    "Timed out waiting for SharedQueue header readiness",
                ));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

#[cfg(windows)]
pub(super) fn open_existing_ring_for_unlink(shm_path: &str) -> Option<MappedRing> {
    let file_path = windows_shm_file_path(shm_path);
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .share_mode(7)
        .open(&file_path)
        .ok()?;
    let file_len = usize::try_from(file.metadata().ok()?.len()).ok()?;
    let page = os_page_size().unwrap_or(4096);
    if file_len < core::mem::size_of::<RingHeader>()
        || file_len < page
        || !file_len.is_multiple_of(page)
    {
        return None;
    }
    let (region, ptr) = map_windows_file(&file, file_len).ok()?;
    drop(file);
    // SAFETY: `file_len >= size_of::<RingHeader>()` and `ptr` is mapped for `file_len`.
    let hdr = unsafe { &*ptr.as_ptr().cast::<RingHeader>() };
    if hdr.magic.load(Ordering::Acquire) != RING_MAGIC
        || hdr.init_state.load(Ordering::Acquire) != INIT_READY
        || hdr.version != RING_VERSION
    {
        return None;
    }
    let seg_cap = usize::try_from(hdr.capacity).ok()?;
    let seg_slot = usize::try_from(hdr.slot_bytes).ok()?;
    let seg_layout = RingLayout::compute(seg_cap, seg_slot).ok()?;
    if file_len < seg_layout.total_bytes {
        return None;
    }
    Some(MappedRing {
        ptr,
        _region: region,
        layout: seg_layout,
    })
}
