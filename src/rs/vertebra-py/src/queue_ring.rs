//! Cross-process POSIX shared-memory queue ring and record store.

#[cfg(unix)]
use core::ptr::NonNull;
#[cfg(unix)]
use core::sync::atomic::{AtomicU32, AtomicU64, Ordering};
#[cfg(unix)]
use std::collections::HashMap;
#[cfg(unix)]
use std::ffi::CString;
#[cfg(unix)]
use std::path::Path;
#[cfg(unix)]
use std::sync::{Mutex, OnceLock};
#[cfg(unix)]
use std::time::{Duration, Instant};

use pyo3::exceptions::PyValueError;
#[cfg(unix)]
use pyo3::exceptions::{PyOSError, PyOverflowError, PyRuntimeError};
use pyo3::prelude::*;
#[cfg(unix)]
use vertebra_core::shm::{ShmRegion, shm_unlink_named};
#[cfg(unix)]
use vertebra_core::sync::{wait_on_address_timeout, wake_all, wake_one};

#[cfg(unix)]
const RING_MAGIC: u64 = u64::from_le_bytes(*b"VTBQRING");
#[cfg(unix)]
const RING_VERSION: u32 = 1;
#[cfg(unix)]
const INIT_PENDING: u32 = 0;
#[cfg(unix)]
const INIT_READY: u32 = 1;
#[cfg(unix)]
const MAX_RECORD_KEY_BYTES: usize = 256;
#[cfg(unix)]
const ATTACH_TIMEOUT_MS: u64 = 2000;
#[cfg(unix)]
const SPILL_MIN_SLOT_BYTES: usize = 64;
#[cfg(unix)]
const SLOT_FLAG_INLINE: u8 = 0;
#[cfg(unix)]
const SLOT_FLAG_SPILLED: u8 = 1;
#[cfg(unix)]
const RING_FLAG_INLINE: u32 = 0;
#[cfg(unix)]
const RING_FLAG_SPILLED: u32 = 1;
#[cfg(unix)]
const SPILL_PTR_MAGIC: [u8; 4] = *b"VTBS";
#[cfg(unix)]
const SPILL_PTR_HEADER_LEN: usize = 16;
#[cfg(unix)]
const SPILL_KIND_SHM: u8 = 1;
#[cfg(unix)]
const SPILL_KIND_FILE: u8 = 2;
#[cfg(unix)]
static SPILL_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

#[cfg(unix)]
#[repr(C, align(64))]
struct RingHeader {
    magic: AtomicU64,
    init_state: AtomicU32,
    version: u32,
    capacity: u64,
    slot_bytes: u64,
    ring_lock: AtomicU32,
    record_lock: AtomicU32,
    notify_epoch: AtomicU32,
    _pad: u32,
    head: AtomicU64,
    tail: AtomicU64,
    record_hwm: AtomicU64,
}

#[cfg(unix)]
#[repr(C)]
struct RingSlotMeta {
    len: u32,
    flags: u32,
}

#[cfg(unix)]
#[repr(C)]
struct RecordSlotMeta {
    key_hash: u64,
    data_len: u32,
    key_len: u16,
    occupied: u8,
    flags: u8,
    key: [u8; MAX_RECORD_KEY_BYTES],
}

#[cfg(unix)]
#[derive(Clone, Debug, PartialEq, Eq)]
enum SpillLocation {
    Shm(String),
    File(String),
}

#[cfg(unix)]
#[derive(Clone, Debug, PartialEq, Eq)]
struct SpillPointer {
    location: SpillLocation,
    payload_len: usize,
}

#[cfg(unix)]
impl SpillPointer {
    fn encode(&self) -> PyResult<Vec<u8>> {
        let (kind, name) = match &self.location {
            SpillLocation::Shm(name) => (SPILL_KIND_SHM, name.as_str()),
            SpillLocation::File(name) => (SPILL_KIND_FILE, name.as_str()),
        };
        let name_bytes = name.as_bytes();
        if name_bytes.is_empty() || name_bytes.len() > u8::MAX as usize {
            return Err(PyValueError::new_err(
                "Spill pointer artifact name length is out of bounds",
            ));
        }
        let mut buf = Vec::with_capacity(SPILL_PTR_HEADER_LEN + name_bytes.len());
        buf.extend_from_slice(&SPILL_PTR_MAGIC);
        buf.push(kind);
        buf.push(name_bytes.len() as u8);
        buf.extend_from_slice(&[0u8; 2]);
        buf.extend_from_slice(&(self.payload_len as u64).to_le_bytes());
        buf.extend_from_slice(name_bytes);
        Ok(buf)
    }

    fn decode(raw: &[u8]) -> PyResult<Self> {
        if raw.len() < SPILL_PTR_HEADER_LEN || raw[..4] != SPILL_PTR_MAGIC {
            return Err(PyRuntimeError::new_err(
                "Corrupted SharedQueue spill pointer header",
            ));
        }
        let kind = raw[4];
        let name_len = raw[5] as usize;
        if name_len == 0 || raw.len() < SPILL_PTR_HEADER_LEN + name_len {
            return Err(PyRuntimeError::new_err(
                "Corrupted SharedQueue spill pointer length",
            ));
        }
        let payload_bytes: [u8; 8] = raw[8..16].try_into().map_err(|_| {
            PyRuntimeError::new_err("Corrupted SharedQueue spill pointer payload length")
        })?;
        let payload_len = usize::try_from(u64::from_le_bytes(payload_bytes)).map_err(|_| {
            PyRuntimeError::new_err("SharedQueue spill payload length overflows platform usize")
        })?;
        let name =
            core::str::from_utf8(&raw[SPILL_PTR_HEADER_LEN..SPILL_PTR_HEADER_LEN + name_len])
                .map_err(|_| PyRuntimeError::new_err("Invalid UTF-8 in SharedQueue spill pointer"))?
                .to_owned();
        let location = match kind {
            SPILL_KIND_SHM => SpillLocation::Shm(name),
            SPILL_KIND_FILE => {
                if name.contains('/')
                    || name.contains('\\')
                    || name.contains('\0')
                    || name == "."
                    || name == ".."
                {
                    return Err(PyRuntimeError::new_err(
                        "Invalid filename in SharedQueue spill pointer",
                    ));
                }
                SpillLocation::File(name)
            }
            _ => {
                return Err(PyRuntimeError::new_err(
                    "Unknown SharedQueue spill pointer kind",
                ));
            }
        };
        Ok(Self {
            location,
            payload_len,
        })
    }
}

#[cfg(unix)]
#[derive(Clone, Copy)]
struct RingLayout {
    capacity: usize,
    slot_bytes: usize,
    aligned_slot_bytes: usize,
    ring_meta_off: usize,
    ring_payload_off: usize,
    record_meta_off: usize,
    record_payload_off: usize,
    total_bytes: usize,
}

#[cfg(unix)]
impl RingLayout {
    fn compute(capacity: usize, slot_bytes: usize) -> PyResult<Self> {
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
        let page = os_page_size();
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

#[cfg(unix)]
fn os_page_size() -> usize {
    // SAFETY: `sysconf(_SC_PAGESIZE)` queries the OS page size without pointers.
    let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if raw > 0 {
        return raw as usize;
    }
    4096
}

pub(crate) fn derive_shm_digest(name: &str) -> PyResult<u64> {
    if name.is_empty() || name.contains('\0') {
        return Err(PyValueError::new_err(
            "SharedQueue name must be non-empty and contain no NUL bytes",
        ));
    }
    Ok(vertebra_core::broker::stable_hash64(name.as_bytes()))
}

#[cfg(test)]
pub(crate) fn derive_shm_path(name: &str) -> PyResult<String> {
    let digest = derive_shm_digest(name)?;
    Ok(format!("/vtbq_{digest:016x}"))
}

#[cfg(unix)]
static REGISTERED_SPILL_DIRS: OnceLock<Mutex<HashMap<String, Vec<String>>>> = OnceLock::new();

#[cfg(unix)]
fn register_spill_dir(shm_path: &str, spill_dir: &str) {
    let map = REGISTERED_SPILL_DIRS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    let dirs = guard.entry(shm_path.to_owned()).or_default();
    if !dirs.iter().any(|existing| existing == spill_dir) {
        dirs.push(spill_dir.to_owned());
    }
}

#[cfg(unix)]
fn take_registered_spill_dirs(shm_path: &str) -> Vec<String> {
    let Some(map) = REGISTERED_SPILL_DIRS.get() else {
        return Vec::new();
    };
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    guard.remove(shm_path).unwrap_or_default()
}

#[cfg(unix)]
fn validate_record_key(task_id: &str) -> PyResult<&[u8]> {
    let key_bytes = task_id.as_bytes();
    if key_bytes.is_empty() || key_bytes.len() > MAX_RECORD_KEY_BYTES {
        return Err(PyValueError::new_err(format!(
            "Record key length must be 1..={MAX_RECORD_KEY_BYTES} bytes"
        )));
    }
    Ok(key_bytes)
}

#[cfg(unix)]
struct ShmMutex<'a>(&'a AtomicU32);

#[cfg(unix)]
impl<'a> ShmMutex<'a> {
    fn lock(&self) -> ShmMutexGuard<'a> {
        let mut spins = 0u32;
        loop {
            if self
                .0
                .compare_exchange_weak(0, 1, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                return ShmMutexGuard(self.0);
            }
            if spins < 64 {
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
                let _ = wait_on_address_timeout(self.0, 2, Duration::from_millis(2));
            }
        }
    }
}

#[cfg(unix)]
struct ShmMutexGuard<'a>(&'a AtomicU32);

#[cfg(unix)]
impl Drop for ShmMutexGuard<'_> {
    fn drop(&mut self) {
        if self.0.swap(0, Ordering::Release) == 2 {
            let _ = wake_one(self.0);
        }
    }
}

#[cfg(unix)]
struct MappedRing {
    ptr: NonNull<u8>,
    map_len: usize,
    layout: RingLayout,
}

// SAFETY: `MappedRing` owns a process-wide `MAP_SHARED` mapping synchronized via atomics and futexes.
#[cfg(unix)]
unsafe impl Send for MappedRing {}
// SAFETY: All interior mutations to the mapped SHM region are serialized via atomics and `ShmMutex`.
#[cfg(unix)]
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

#[cfg(unix)]
impl MappedRing {
    fn header(&self) -> &RingHeader {
        // SAFETY: offset 0 holds an aligned, initialized `RingHeader` within `0..self.map_len`.
        unsafe { &*self.ptr.as_ptr().cast::<RingHeader>() }
    }

    fn ring_meta(&self, idx: usize) -> &RingSlotMeta {
        let off = self.layout.ring_meta_off + idx * core::mem::size_of::<RingSlotMeta>();
        // SAFETY: `idx < self.layout.capacity`, so `off` is within the mapped region and 8-byte aligned.
        unsafe { &*(self.ptr.as_ptr().add(off).cast::<RingSlotMeta>()) }
    }

    #[allow(
        clippy::mut_from_ref,
        reason = "shared-memory slot mutation is externally synchronized by ring_lock"
    )]
    fn ring_meta_mut(&self, idx: usize) -> &mut RingSlotMeta {
        let off = self.layout.ring_meta_off + idx * core::mem::size_of::<RingSlotMeta>();
        // SAFETY: Caller holds `ring_lock`, ensuring exclusive mutable access to ring slot metadata.
        unsafe { &mut *(self.ptr.as_ptr().add(off).cast::<RingSlotMeta>()) }
    }

    fn ring_payload(&self, idx: usize) -> &[u8] {
        let off = self.layout.ring_payload_off + idx * self.layout.aligned_slot_bytes;
        // SAFETY: `idx < self.layout.capacity`, and caller holds `ring_lock`.
        unsafe { core::slice::from_raw_parts(self.ptr.as_ptr().add(off), self.layout.slot_bytes) }
    }

    #[allow(
        clippy::mut_from_ref,
        reason = "shared-memory slot payload mutation is externally synchronized by ring_lock"
    )]
    fn ring_payload_mut(&self, idx: usize) -> &mut [u8] {
        let off = self.layout.ring_payload_off + idx * self.layout.aligned_slot_bytes;
        // SAFETY: `idx < self.layout.capacity`, and caller holds `ring_lock`.
        unsafe {
            core::slice::from_raw_parts_mut(self.ptr.as_ptr().add(off), self.layout.slot_bytes)
        }
    }

    fn record_meta(&self, idx: usize) -> &RecordSlotMeta {
        let off = self.layout.record_meta_off + idx * core::mem::size_of::<RecordSlotMeta>();
        // SAFETY: `idx < self.layout.capacity`, so `off` is within the mapped region and 8-byte aligned.
        unsafe { &*(self.ptr.as_ptr().add(off).cast::<RecordSlotMeta>()) }
    }

    #[allow(
        clippy::mut_from_ref,
        reason = "shared-memory record metadata mutation is externally synchronized by record_lock"
    )]
    fn record_meta_mut(&self, idx: usize) -> &mut RecordSlotMeta {
        let off = self.layout.record_meta_off + idx * core::mem::size_of::<RecordSlotMeta>();
        // SAFETY: Caller holds `record_lock`, ensuring exclusive mutable access to record slot metadata.
        unsafe { &mut *(self.ptr.as_ptr().add(off).cast::<RecordSlotMeta>()) }
    }

    fn record_payload(&self, idx: usize) -> &[u8] {
        let off = self.layout.record_payload_off + idx * self.layout.aligned_slot_bytes;
        // SAFETY: `idx < self.layout.capacity`, and caller holds `record_lock`.
        unsafe { core::slice::from_raw_parts(self.ptr.as_ptr().add(off), self.layout.slot_bytes) }
    }

    #[allow(
        clippy::mut_from_ref,
        reason = "shared-memory record payload mutation is externally synchronized by record_lock"
    )]
    fn record_payload_mut(&self, idx: usize) -> &mut [u8] {
        let off = self.layout.record_payload_off + idx * self.layout.aligned_slot_bytes;
        // SAFETY: `idx < self.layout.capacity`, and caller holds `record_lock`.
        unsafe {
            core::slice::from_raw_parts_mut(self.ptr.as_ptr().add(off), self.layout.slot_bytes)
        }
    }

    fn find_record_slot(&self, key_bytes: &[u8], key_hash: u64, hwm: usize) -> Option<usize> {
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

    fn find_free_record_slot(&self) -> Option<usize> {
        (0..self.layout.capacity).find(|&idx| self.record_meta(idx).occupied == 0)
    }

    fn write_record_slot(
        &self,
        idx: usize,
        key_bytes: &[u8],
        key_hash: u64,
        data: &[u8],
        flags: u8,
    ) {
        self.record_payload_mut(idx)[..data.len()].copy_from_slice(data);
        let meta = self.record_meta_mut(idx);
        meta.key_hash = key_hash;
        meta.key_len = key_bytes.len() as u16;
        meta.data_len = data.len() as u32;
        meta.key[..key_bytes.len()].copy_from_slice(key_bytes);
        meta.flags = flags;
        meta.occupied = 1;
    }
}

#[cfg(unix)]
fn open_or_create_ring(shm_path: &str, capacity: usize, slot_bytes: usize) -> PyResult<MappedRing> {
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
            hdr.init_state.store(INIT_PENDING, Ordering::Relaxed);
            hdr.version = RING_VERSION;
            hdr.capacity = req_layout.capacity as u64;
            hdr.slot_bytes = req_layout.slot_bytes as u64;
            hdr.ring_lock.store(0, Ordering::Relaxed);
            hdr.record_lock.store(0, Ordering::Relaxed);
            hdr.notify_epoch.store(0, Ordering::Relaxed);
            hdr.head.store(0, Ordering::Relaxed);
            hdr.tail.store(0, Ordering::Relaxed);
            hdr.record_hwm.store(0, Ordering::Relaxed);
            hdr.magic.store(RING_MAGIC, Ordering::Release);
            hdr.init_state.store(INIT_READY, Ordering::Release);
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
                let seg_cap = usize::try_from(hdr.capacity).unwrap_or(0);
                let seg_slot = usize::try_from(hdr.slot_bytes).unwrap_or(0);
                let seg_layout = RingLayout::compute(seg_cap, seg_slot)?;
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
fn open_existing_ring_for_unlink(shm_path: &str) -> Option<MappedRing> {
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

#[cfg(unix)]
fn cleanup_spill_at(spill_dir: Option<&str>, ptr: &SpillPointer) {
    match &ptr.location {
        SpillLocation::Shm(name) => {
            let _ = shm_unlink_named(name);
        }
        SpillLocation::File(filename) => {
            if let Some(dir) = spill_dir {
                let _ = std::fs::remove_file(Path::new(dir).join(filename));
            }
        }
    }
}

#[cfg(unix)]
struct PreparedSpillGuard<'a> {
    spill_dir: Option<&'a str>,
    prepared: Option<(SpillPointer, Vec<u8>)>,
}

#[cfg(unix)]
impl<'a> PreparedSpillGuard<'a> {
    fn new(spill_dir: Option<&'a str>, ptr: SpillPointer, encoded: Vec<u8>) -> Self {
        Self {
            spill_dir,
            prepared: Some((ptr, encoded)),
        }
    }

    fn encoded(&self) -> &[u8] {
        self.prepared
            .as_ref()
            .map(|(_, encoded)| encoded.as_slice())
            .unwrap_or(&[])
    }

    fn disarm(&mut self) {
        self.prepared = None;
    }
}

#[cfg(unix)]
impl Drop for PreparedSpillGuard<'_> {
    fn drop(&mut self) {
        if let Some((ptr, _)) = self.prepared.take() {
            cleanup_spill_at(self.spill_dir, &ptr);
        }
    }
}

#[cfg(unix)]
fn finalize_spill_guard<'a>(
    spill_dir: Option<&'a str>,
    ptr: SpillPointer,
    slot_bytes: usize,
) -> PyResult<PreparedSpillGuard<'a>> {
    let mut guard = PreparedSpillGuard::new(spill_dir, ptr.clone(), Vec::new());
    let encoded = ptr.encode()?;
    if encoded.len() > slot_bytes {
        return Err(PyValueError::new_err(format!(
            "Spill pointer length {} exceeds slot_bytes {}",
            encoded.len(),
            slot_bytes
        )));
    }
    guard.disarm();
    Ok(PreparedSpillGuard::new(spill_dir, ptr, encoded))
}

#[cfg(unix)]
fn cleanup_queue_spill_dir(dir: &str, digest: u64) {
    let prefix = format!("q-{digest:016x}-");
    let tmp_prefix = format!(".q-{digest:016x}-");
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(name_str) = file_name.to_str() else {
            continue;
        };
        if name_str.starts_with(&prefix) || name_str.starts_with(&tmp_prefix) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

#[cfg(unix)]
fn cleanup_ring_spills(ring: &MappedRing, spill_dirs: &[String]) {
    let hdr = ring.header();
    let head = hdr.head.load(Ordering::Acquire);
    let tail = hdr.tail.load(Ordering::Acquire);
    let pending = (tail.saturating_sub(head) as usize).min(ring.layout.capacity);
    for off in 0..pending {
        let idx = ((head as usize).wrapping_add(off)) % ring.layout.capacity;
        let meta = ring.ring_meta(idx);
        if meta.flags == RING_FLAG_SPILLED {
            let len = (meta.len as usize).min(ring.layout.slot_bytes);
            if let Ok(ptr) = SpillPointer::decode(&ring.ring_payload(idx)[..len]) {
                match &ptr.location {
                    SpillLocation::Shm(name) => {
                        let _ = shm_unlink_named(name);
                    }
                    SpillLocation::File(filename) => {
                        for dir in spill_dirs {
                            let _ = std::fs::remove_file(Path::new(dir).join(filename));
                        }
                    }
                }
            }
        }
    }

    let hwm = (hdr.record_hwm.load(Ordering::Acquire) as usize).min(ring.layout.capacity);
    for idx in 0..hwm {
        let meta = ring.record_meta(idx);
        if meta.occupied == 1 && meta.flags == SLOT_FLAG_SPILLED {
            let len = (meta.data_len as usize).min(ring.layout.slot_bytes);
            if let Ok(ptr) = SpillPointer::decode(&ring.record_payload(idx)[..len]) {
                match &ptr.location {
                    SpillLocation::Shm(name) => {
                        let _ = shm_unlink_named(name);
                    }
                    SpillLocation::File(filename) => {
                        for dir in spill_dirs {
                            let _ = std::fs::remove_file(Path::new(dir).join(filename));
                        }
                    }
                }
            }
        }
    }
}

/// Cross-process named shared-memory queue ring and record table with futex wakeups.
#[pyclass(module = "vertebra._vertebra")]
pub struct SharedQueue {
    name: String,
    #[cfg(unix)]
    digest: u64,
    capacity: usize,
    slot_bytes: usize,
    spill_dir: Option<String>,
    #[cfg(unix)]
    mapping: Option<MappedRing>,
}

impl SharedQueue {
    #[cfg(unix)]
    fn ring(&self) -> PyResult<&MappedRing> {
        self.mapping
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("SharedQueue is closed"))
    }

    #[cfg(unix)]
    fn create_spill(&self, slot_bytes: usize, payload: &[u8]) -> PyResult<PreparedSpillGuard<'_>> {
        if slot_bytes < SPILL_MIN_SLOT_BYTES {
            return Err(PyValueError::new_err(format!(
                "Payload length {} exceeds slot_bytes {} and slot_bytes < {} cannot store a spill pointer",
                payload.len(),
                slot_bytes,
                SPILL_MIN_SLOT_BYTES
            )));
        }
        if let Some(dir) = self.spill_dir.as_deref() {
            let dir_path = Path::new(dir);
            std::fs::create_dir_all(dir_path).map_err(|e| PyOSError::new_err(e.to_string()))?;
            let seq = SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
            let pid = std::process::id();
            let digest = self.digest;
            let filename = format!("q-{digest:016x}-{pid:x}-{seq:x}.bin");
            let tmp_filename = format!(".q-{digest:016x}-{pid:x}-{seq:x}.tmp");
            let tmp_path = dir_path.join(&tmp_filename);
            let final_path = dir_path.join(&filename);
            if let Err(err) = std::fs::write(&tmp_path, payload) {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(PyOSError::new_err(err.to_string()));
            }
            if let Err(err) = std::fs::rename(&tmp_path, &final_path) {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(PyOSError::new_err(err.to_string()));
            }
            let ptr = SpillPointer {
                location: SpillLocation::File(filename),
                payload_len: payload.len(),
            };
            return finalize_spill_guard(Some(dir), ptr, slot_bytes);
        }

        let (name, mut region) =
            ShmRegion::create_overflow_region("q", payload.len()).map_err(|err| {
                PyOSError::new_err(format!("SharedQueue SHM spill creation failed: {err}"))
            })?;
        // SAFETY: `region` was freshly created exclusively with at least `payload.len()` bytes.
        unsafe {
            region.as_mut_slice()[..payload.len()].copy_from_slice(payload);
        }
        drop(region);
        let ptr = SpillPointer {
            location: SpillLocation::Shm(name),
            payload_len: payload.len(),
        };
        finalize_spill_guard(None, ptr, slot_bytes)
    }

    #[cfg(unix)]
    fn read_spill(&self, ptr: &SpillPointer) -> PyResult<Vec<u8>> {
        match &ptr.location {
            SpillLocation::Shm(name) => {
                let region = ShmRegion::open_named(name, ptr.payload_len).map_err(|err| {
                    PyRuntimeError::new_err(format!(
                        "Failed to open SharedQueue spill SHM {name}: {err}"
                    ))
                })?;
                if region.len() < ptr.payload_len {
                    return Err(PyRuntimeError::new_err(
                        "SharedQueue spill SHM region smaller than payload_len",
                    ));
                }
                // SAFETY: `region` holds immutable spilled bytes published under queue/record lock.
                Ok(unsafe { region.as_slice()[..ptr.payload_len].to_vec() })
            }
            SpillLocation::File(filename) => {
                let dir = self.spill_dir.as_deref().ok_or_else(|| {
                    PyRuntimeError::new_err(
                        "SharedQueue spill_dir is required to read file-spilled payload",
                    )
                })?;
                let path = Path::new(dir).join(filename);
                let bytes = std::fs::read(&path).map_err(|err| {
                    PyRuntimeError::new_err(format!(
                        "Failed to read SharedQueue spill file {}: {err}",
                        path.display()
                    ))
                })?;
                if bytes.len() != ptr.payload_len {
                    return Err(PyRuntimeError::new_err(format!(
                        "SharedQueue spill file {} length {} != expected {}",
                        path.display(),
                        bytes.len(),
                        ptr.payload_len
                    )));
                }
                Ok(bytes)
            }
        }
    }

    #[cfg(unix)]
    fn cleanup_spill(&self, ptr: &SpillPointer) {
        cleanup_spill_at(self.spill_dir.as_deref(), ptr);
    }

    #[cfg(unix)]
    fn record_slot_spill(&self, ring: &MappedRing, idx: usize) -> PyResult<Option<SpillPointer>> {
        let meta = ring.record_meta(idx);
        if meta.occupied != 1 || meta.flags != SLOT_FLAG_SPILLED {
            return Ok(None);
        }
        let len = (meta.data_len as usize).min(ring.layout.slot_bytes);
        let ptr = SpillPointer::decode(&ring.record_payload(idx)[..len])?;
        Ok(Some(ptr))
    }

    #[cfg(unix)]
    fn read_record_bytes(&self, ring: &MappedRing, idx: usize) -> PyResult<Vec<u8>> {
        let meta = ring.record_meta(idx);
        let len = (meta.data_len as usize).min(ring.layout.slot_bytes);
        if meta.flags == SLOT_FLAG_SPILLED {
            let ptr = SpillPointer::decode(&ring.record_payload(idx)[..len])?;
            return self.read_spill(&ptr);
        }
        Ok(ring.record_payload(idx)[..len].to_vec())
    }

    #[cfg(unix)]
    fn wait_inner(&self, ring: &MappedRing, timeout_ms: u64) -> PyResult<bool> {
        let hdr = ring.header();
        let expected = hdr.notify_epoch.load(Ordering::Acquire);
        if hdr.tail.load(Ordering::Acquire) > hdr.head.load(Ordering::Acquire) {
            return Ok(true);
        }
        if timeout_ms == 0 {
            return Ok(false);
        }
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        loop {
            if hdr.notify_epoch.load(Ordering::Acquire) != expected
                || hdr.tail.load(Ordering::Acquire) > hdr.head.load(Ordering::Acquire)
            {
                return Ok(true);
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            let remaining = deadline - now;
            let woke = wait_on_address_timeout(&hdr.notify_epoch, expected, remaining)
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            if !woke {
                return Ok(hdr.notify_epoch.load(Ordering::Acquire) != expected
                    || hdr.tail.load(Ordering::Acquire) > hdr.head.load(Ordering::Acquire));
            }
        }
    }

    fn new_inner(
        name: &str,
        capacity: isize,
        slot_bytes: isize,
        spill_dir: Option<&str>,
    ) -> PyResult<Self> {
        if capacity <= 0 || slot_bytes <= 0 {
            return Err(PyValueError::new_err(
                "capacity and slot_bytes must be positive",
            ));
        }
        let capacity = capacity as usize;
        let slot_bytes = slot_bytes as usize;
        let digest = derive_shm_digest(name)?;
        let shm_path = format!("/vtbq_{digest:016x}");
        #[cfg(unix)]
        {
            let normalized_spill_dir = match spill_dir {
                Some(dir) => {
                    if dir.is_empty() || dir.contains('\0') {
                        return Err(PyValueError::new_err(
                            "spill_dir must be non-empty and contain no NUL bytes",
                        ));
                    }
                    if slot_bytes < SPILL_MIN_SLOT_BYTES {
                        return Err(PyValueError::new_err(format!(
                            "slot_bytes must be at least {SPILL_MIN_SLOT_BYTES} when spill_dir is set"
                        )));
                    }
                    Some(dir.to_owned())
                }
                None => None,
            };
            let mapping = open_or_create_ring(&shm_path, capacity, slot_bytes)?;
            let actual_cap = mapping.layout.capacity;
            let actual_slot = mapping.layout.slot_bytes;
            if normalized_spill_dir.is_some() && actual_slot < SPILL_MIN_SLOT_BYTES {
                return Err(PyValueError::new_err(format!(
                    "Existing SharedQueue slot_bytes {actual_slot} is smaller than {SPILL_MIN_SLOT_BYTES} required for spill_dir"
                )));
            }
            if let Some(ref dir) = normalized_spill_dir {
                register_spill_dir(&shm_path, dir);
            }
            Ok(Self {
                name: name.to_owned(),
                digest,
                capacity: actual_cap,
                slot_bytes: actual_slot,
                spill_dir: normalized_spill_dir,
                mapping: Some(mapping),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = (capacity, slot_bytes, spill_dir, digest, shm_path);
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "SharedQueue is only supported on Unix platforms",
            ))
        }
    }

    fn push_inner(&self, payload: &[u8]) -> PyResult<usize> {
        #[cfg(unix)]
        {
            let ring = self.ring()?;
            let mut prepared_spill = if payload.len() > ring.layout.slot_bytes {
                Some(self.create_spill(ring.layout.slot_bytes, payload)?)
            } else {
                None
            };
            let hdr = ring.header();
            let depth = {
                let _guard = ShmMutex(&hdr.ring_lock).lock();
                let head = hdr.head.load(Ordering::Acquire);
                let tail = hdr.tail.load(Ordering::Acquire);
                if tail.saturating_sub(head) as usize >= ring.layout.capacity {
                    return Err(PyOverflowError::new_err("SharedQueue is full"));
                }
                let idx = (tail as usize) % ring.layout.capacity;
                if let Some(ref guard) = prepared_spill {
                    let encoded = guard.encoded();
                    let meta = ring.ring_meta_mut(idx);
                    meta.len = encoded.len() as u32;
                    meta.flags = RING_FLAG_SPILLED;
                    ring.ring_payload_mut(idx)[..encoded.len()].copy_from_slice(encoded);
                } else {
                    let meta = ring.ring_meta_mut(idx);
                    meta.len = payload.len() as u32;
                    meta.flags = RING_FLAG_INLINE;
                    ring.ring_payload_mut(idx)[..payload.len()].copy_from_slice(payload);
                }
                let new_tail = tail + 1;
                hdr.tail.store(new_tail, Ordering::Release);
                if let Some(ref mut guard) = prepared_spill {
                    guard.disarm();
                }
                new_tail.saturating_sub(head) as usize
            };
            hdr.notify_epoch.fetch_add(1, Ordering::AcqRel);
            let _ = wake_one(&hdr.notify_epoch);
            Ok(depth)
        }
        #[cfg(not(unix))]
        {
            let _ = payload;
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "SharedQueue is only supported on Unix platforms",
            ))
        }
    }

    fn pop_inner(&self) -> PyResult<Option<Vec<u8>>> {
        #[cfg(unix)]
        {
            let ring = self.ring()?;
            let hdr = ring.header();
            let (out, spill_to_cleanup) = {
                let _guard = ShmMutex(&hdr.ring_lock).lock();
                let head = hdr.head.load(Ordering::Acquire);
                let tail = hdr.tail.load(Ordering::Acquire);
                if head >= tail {
                    return Ok(None);
                }
                let idx = (head as usize) % ring.layout.capacity;
                let meta = ring.ring_meta(idx);
                let len = (meta.len as usize).min(ring.layout.slot_bytes);
                let flags = meta.flags;
                let (out, spill) = if flags == RING_FLAG_SPILLED {
                    let ptr = SpillPointer::decode(&ring.ring_payload(idx)[..len])?;
                    let bytes = self.read_spill(&ptr)?;
                    (bytes, Some(ptr))
                } else {
                    (ring.ring_payload(idx)[..len].to_vec(), None)
                };
                hdr.head.store(head + 1, Ordering::Release);
                (out, spill)
            };
            if let Some(ptr) = spill_to_cleanup {
                self.cleanup_spill(&ptr);
            }
            Ok(Some(out))
        }
        #[cfg(not(unix))]
        {
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "SharedQueue is only supported on Unix platforms",
            ))
        }
    }

    fn put_record_inner(&self, task_id: &str, data: &[u8]) -> PyResult<bool> {
        #[cfg(unix)]
        {
            let key_bytes = validate_record_key(task_id)?;
            let ring = self.ring()?;
            let mut prepared_spill = if data.len() > ring.layout.slot_bytes {
                Some(self.create_spill(ring.layout.slot_bytes, data)?)
            } else {
                None
            };
            let key_hash = vertebra_core::broker::stable_hash64(key_bytes);
            let hdr = ring.header();
            let old_spill = {
                let _guard = ShmMutex(&hdr.record_lock).lock();
                let hwm = hdr.record_hwm.load(Ordering::Acquire) as usize;
                let (slot_idx, old_spill) =
                    if let Some(existing) = ring.find_record_slot(key_bytes, key_hash, hwm) {
                        let prev = self.record_slot_spill(ring, existing)?;
                        (existing, prev)
                    } else if let Some(free) = ring.find_free_record_slot() {
                        if free + 1 > hwm {
                            hdr.record_hwm.store((free + 1) as u64, Ordering::Release);
                        }
                        (free, None)
                    } else {
                        return Err(PyOverflowError::new_err("SharedQueue record table is full"));
                    };
                if let Some(ref mut guard) = prepared_spill {
                    ring.write_record_slot(
                        slot_idx,
                        key_bytes,
                        key_hash,
                        guard.encoded(),
                        SLOT_FLAG_SPILLED,
                    );
                    guard.disarm();
                } else {
                    ring.write_record_slot(slot_idx, key_bytes, key_hash, data, SLOT_FLAG_INLINE);
                }
                old_spill
            };
            if let Some(prev_ptr) = old_spill {
                self.cleanup_spill(&prev_ptr);
            }
            Ok(true)
        }
        #[cfg(not(unix))]
        {
            let _ = (task_id, data);
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "SharedQueue is only supported on Unix platforms",
            ))
        }
    }

    fn cas_record_inner(
        &self,
        task_id: &str,
        expected: Option<&[u8]>,
        data: Option<&[u8]>,
    ) -> PyResult<bool> {
        #[cfg(unix)]
        {
            let key_bytes = validate_record_key(task_id)?;
            let ring = self.ring()?;
            let mut prepared_spill = match data {
                Some(new_data) if new_data.len() > ring.layout.slot_bytes => {
                    Some(self.create_spill(ring.layout.slot_bytes, new_data)?)
                }
                _ => None,
            };
            let key_hash = vertebra_core::broker::stable_hash64(key_bytes);
            let hdr = ring.header();
            let (updated, old_spill) = {
                let _guard = ShmMutex(&hdr.record_lock).lock();
                let hwm = hdr.record_hwm.load(Ordering::Acquire) as usize;
                let existing = ring.find_record_slot(key_bytes, key_hash, hwm);

                match (existing, expected, data) {
                    (None, Some(_), _) | (None, None, None) | (Some(_), None, Some(_)) => {
                        (false, None)
                    }
                    (None, None, Some(new_data)) => {
                        let Some(free) = ring.find_free_record_slot() else {
                            return Err(PyOverflowError::new_err(
                                "SharedQueue record table is full",
                            ));
                        };
                        if free + 1 > hwm {
                            hdr.record_hwm.store((free + 1) as u64, Ordering::Release);
                        }
                        if let Some(ref mut guard) = prepared_spill {
                            ring.write_record_slot(
                                free,
                                key_bytes,
                                key_hash,
                                guard.encoded(),
                                SLOT_FLAG_SPILLED,
                            );
                            guard.disarm();
                        } else {
                            ring.write_record_slot(
                                free,
                                key_bytes,
                                key_hash,
                                new_data,
                                SLOT_FLAG_INLINE,
                            );
                        }
                        (true, None)
                    }
                    (Some(idx), None, None) => {
                        let prev = self.record_slot_spill(ring, idx)?;
                        let meta = ring.record_meta_mut(idx);
                        meta.occupied = 0;
                        meta.flags = SLOT_FLAG_INLINE;
                        (true, prev)
                    }
                    (Some(idx), Some(exp), maybe_new) => {
                        let meta = ring.record_meta(idx);
                        let cur_len = (meta.data_len as usize).min(ring.layout.slot_bytes);
                        let (matches, prev_spill) = if meta.flags == SLOT_FLAG_SPILLED {
                            let ptr = SpillPointer::decode(&ring.record_payload(idx)[..cur_len])?;
                            if ptr.payload_len != exp.len() {
                                (false, None)
                            } else {
                                let cur_bytes = self.read_spill(&ptr)?;
                                (cur_bytes.as_slice() == exp, Some(ptr))
                            }
                        } else {
                            (&ring.record_payload(idx)[..cur_len] == exp, None)
                        };
                        if !matches {
                            (false, None)
                        } else {
                            match maybe_new {
                                Some(new_data) => {
                                    if let Some(ref mut guard) = prepared_spill {
                                        let encoded = guard.encoded();
                                        ring.record_payload_mut(idx)[..encoded.len()]
                                            .copy_from_slice(encoded);
                                        let slot_meta = ring.record_meta_mut(idx);
                                        slot_meta.data_len = encoded.len() as u32;
                                        slot_meta.flags = SLOT_FLAG_SPILLED;
                                        guard.disarm();
                                    } else {
                                        ring.record_payload_mut(idx)[..new_data.len()]
                                            .copy_from_slice(new_data);
                                        let slot_meta = ring.record_meta_mut(idx);
                                        slot_meta.data_len = new_data.len() as u32;
                                        slot_meta.flags = SLOT_FLAG_INLINE;
                                    }
                                }
                                None => {
                                    let slot_meta = ring.record_meta_mut(idx);
                                    slot_meta.occupied = 0;
                                    slot_meta.flags = SLOT_FLAG_INLINE;
                                }
                            }
                            (true, prev_spill)
                        }
                    }
                }
            };
            drop(prepared_spill);
            if let Some(prev_ptr) = old_spill {
                self.cleanup_spill(&prev_ptr);
            }
            Ok(updated)
        }
        #[cfg(not(unix))]
        {
            let _ = (task_id, expected, data);
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "SharedQueue is only supported on Unix platforms",
            ))
        }
    }

    fn get_record_inner(&self, task_id: &str) -> PyResult<Option<Vec<u8>>> {
        #[cfg(unix)]
        {
            let key_bytes = task_id.as_bytes();
            if key_bytes.is_empty() || key_bytes.len() > MAX_RECORD_KEY_BYTES {
                return Ok(None);
            }
            let ring = self.ring()?;
            let key_hash = vertebra_core::broker::stable_hash64(key_bytes);
            let hdr = ring.header();
            let _guard = ShmMutex(&hdr.record_lock).lock();
            let hwm = hdr.record_hwm.load(Ordering::Acquire) as usize;
            let Some(idx) = ring.find_record_slot(key_bytes, key_hash, hwm) else {
                return Ok(None);
            };
            self.read_record_bytes(ring, idx).map(Some)
        }
        #[cfg(not(unix))]
        {
            let _ = task_id;
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "SharedQueue is only supported on Unix platforms",
            ))
        }
    }

    fn delete_record_inner(&self, task_id: &str) -> PyResult<bool> {
        #[cfg(unix)]
        {
            let key_bytes = task_id.as_bytes();
            if key_bytes.is_empty() || key_bytes.len() > MAX_RECORD_KEY_BYTES {
                return Ok(false);
            }
            let ring = self.ring()?;
            let key_hash = vertebra_core::broker::stable_hash64(key_bytes);
            let hdr = ring.header();
            let old_spill = {
                let _guard = ShmMutex(&hdr.record_lock).lock();
                let hwm = hdr.record_hwm.load(Ordering::Acquire) as usize;
                let Some(idx) = ring.find_record_slot(key_bytes, key_hash, hwm) else {
                    return Ok(false);
                };
                let prev = self.record_slot_spill(ring, idx)?;
                let meta = ring.record_meta_mut(idx);
                meta.occupied = 0;
                meta.flags = SLOT_FLAG_INLINE;
                prev
            };
            if let Some(prev_ptr) = old_spill {
                self.cleanup_spill(&prev_ptr);
            }
            Ok(true)
        }
        #[cfg(not(unix))]
        {
            let _ = task_id;
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "SharedQueue is only supported on Unix platforms",
            ))
        }
    }

    fn list_records_inner(&self, prefix: &str) -> PyResult<Vec<(String, Vec<u8>)>> {
        #[cfg(unix)]
        {
            let prefix_bytes = prefix.as_bytes();
            let ring = self.ring()?;
            let hdr = ring.header();
            let _guard = ShmMutex(&hdr.record_lock).lock();
            let hwm = (hdr.record_hwm.load(Ordering::Acquire) as usize).min(ring.layout.capacity);
            let mut out = Vec::new();
            for idx in 0..hwm {
                let meta = ring.record_meta(idx);
                if meta.occupied != 1 {
                    continue;
                }
                let klen = (meta.key_len as usize).min(MAX_RECORD_KEY_BYTES);
                let key_slice = &meta.key[..klen];
                if !prefix_bytes.is_empty() && !key_slice.starts_with(prefix_bytes) {
                    continue;
                }
                let Ok(key_str) = core::str::from_utf8(key_slice) else {
                    continue;
                };
                out.push((key_str.to_owned(), self.read_record_bytes(ring, idx)?));
            }
            Ok(out)
        }
        #[cfg(not(unix))]
        {
            let _ = prefix;
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "SharedQueue is only supported on Unix platforms",
            ))
        }
    }

    fn unlink_inner(name: &str) -> PyResult<()> {
        let digest = derive_shm_digest(name)?;
        let shm_path = format!("/vtbq_{digest:016x}");
        #[cfg(unix)]
        {
            let spill_dirs = take_registered_spill_dirs(&shm_path);
            if let Some(ring) = open_existing_ring_for_unlink(&shm_path) {
                cleanup_ring_spills(&ring, &spill_dirs);
                drop(ring);
            }
            for dir in &spill_dirs {
                cleanup_queue_spill_dir(dir, digest);
            }
            let cname = CString::new(shm_path)
                .map_err(|e| PyValueError::new_err(format!("Invalid SHM path: {e}")))?;
            // SAFETY: `cname` is a validated NUL-terminated POSIX SHM path `CString`.
            let rc = unsafe { libc::shm_unlink(cname.as_ptr()) };
            if rc != 0 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() != Some(libc::ENOENT) {
                    return Err(PyOSError::new_err(err.to_string()));
                }
            }
            Ok(())
        }
        #[cfg(not(unix))]
        {
            let _ = (digest, shm_path);
            Ok(())
        }
    }
}

#[pymethods]
impl SharedQueue {
    #[new]
    #[pyo3(signature = (name, capacity = 4096, slot_bytes = 8192, spill_dir = None))]
    fn new(
        py: Python<'_>,
        name: &str,
        capacity: isize,
        slot_bytes: isize,
        spill_dir: Option<&str>,
    ) -> PyResult<Self> {
        py.detach(|| Self::new_inner(name, capacity, slot_bytes, spill_dir))
    }

    #[getter]
    fn name(&self) -> &str {
        &self.name
    }

    #[getter]
    fn capacity(&self) -> usize {
        self.capacity
    }

    #[getter]
    fn slot_bytes(&self) -> usize {
        self.slot_bytes
    }

    #[getter]
    fn spill_dir(&self) -> Option<&str> {
        self.spill_dir.as_deref()
    }

    fn push(&self, py: Python<'_>, payload: &[u8]) -> PyResult<usize> {
        py.detach(|| self.push_inner(payload))
    }

    fn pop(&self, py: Python<'_>) -> PyResult<Option<Vec<u8>>> {
        py.detach(|| self.pop_inner())
    }

    fn put_record(&self, py: Python<'_>, task_id: &str, data: &[u8]) -> PyResult<bool> {
        py.detach(|| self.put_record_inner(task_id, data))
    }

    #[pyo3(signature = (task_id, expected = None, data = None))]
    fn cas_record(
        &self,
        py: Python<'_>,
        task_id: &str,
        expected: Option<&[u8]>,
        data: Option<&[u8]>,
    ) -> PyResult<bool> {
        py.detach(|| self.cas_record_inner(task_id, expected, data))
    }

    fn get_record(&self, py: Python<'_>, task_id: &str) -> PyResult<Option<Vec<u8>>> {
        py.detach(|| self.get_record_inner(task_id))
    }

    fn delete_record(&self, py: Python<'_>, task_id: &str) -> PyResult<bool> {
        py.detach(|| self.delete_record_inner(task_id))
    }

    #[pyo3(signature = (prefix = ""))]
    fn list_records(&self, py: Python<'_>, prefix: &str) -> PyResult<Vec<(String, Vec<u8>)>> {
        py.detach(|| self.list_records_inner(prefix))
    }

    #[pyo3(signature = (timeout_ms = 100))]
    fn wait(&self, py: Python<'_>, timeout_ms: u64) -> PyResult<bool> {
        #[cfg(unix)]
        {
            let ring = self.ring()?;
            py.detach(|| self.wait_inner(ring, timeout_ms))
        }
        #[cfg(not(unix))]
        {
            let _ = (py, timeout_ms);
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "SharedQueue is only supported on Unix platforms",
            ))
        }
    }

    #[pyo3(signature = (wake_all_waiters = false))]
    fn wake(&self, wake_all_waiters: bool) -> PyResult<()> {
        #[cfg(unix)]
        {
            let ring = self.ring()?;
            let hdr = ring.header();
            hdr.notify_epoch.fetch_add(1, Ordering::AcqRel);
            if wake_all_waiters {
                wake_all(&hdr.notify_epoch).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            } else {
                wake_one(&hdr.notify_epoch).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            }
            Ok(())
        }
        #[cfg(not(unix))]
        {
            let _ = wake_all_waiters;
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "SharedQueue is only supported on Unix platforms",
            ))
        }
    }

    fn pending_len(&self) -> PyResult<usize> {
        #[cfg(unix)]
        {
            let ring = self.ring()?;
            let hdr = ring.header();
            let head = hdr.head.load(Ordering::Acquire);
            let tail = hdr.tail.load(Ordering::Acquire);
            Ok(tail.saturating_sub(head) as usize)
        }
        #[cfg(not(unix))]
        {
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "SharedQueue is only supported on Unix platforms",
            ))
        }
    }

    fn close(&mut self) -> PyResult<()> {
        #[cfg(unix)]
        {
            self.mapping.take();
            Ok(())
        }
        #[cfg(not(unix))]
        {
            Ok(())
        }
    }

    #[staticmethod]
    fn unlink(py: Python<'_>, name: &str) -> PyResult<()> {
        py.detach(|| Self::unlink_inner(name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::sync::Arc;
    #[cfg(unix)]
    use std::thread;

    #[cfg(unix)]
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

    #[cfg(unix)]
    #[test]
    fn ring_persists_across_drop_and_supports_push_pop_records_and_wait_wake() {
        let name = unique_name("persist");
        {
            let mut ring = SharedQueue::new_inner(&name, 8, 64, None).expect("create");
            assert_eq!(ring.name(), name);
            assert_eq!(ring.capacity(), 8);
            assert_eq!(ring.slot_bytes(), 64);
            assert_eq!(ring.spill_dir(), None);
            assert_eq!(ring.pending_len().expect("len"), 0);
            assert!(ring.push_inner(b"msg-1").expect("push") == 1);
            assert!(ring.put_record_inner("task:1", b"payload-1").expect("put"));
            assert!(ring.put_record_inner("other:2", b"payload-2").expect("put"));
            ring.close().expect("close");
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

    #[cfg(unix)]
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
                .wait_inner(ring.ring().expect("mapped"), 20)
                .expect("idle wait")
        );

        let waiter_ring = Arc::clone(&ring);
        let handle = thread::spawn(move || {
            waiter_ring
                .wait_inner(waiter_ring.ring().expect("mapped"), 1000)
                .expect("wait")
        });
        thread::sleep(Duration::from_millis(10));
        ring.push_inner(b"wake").expect("push wake");
        assert!(handle.join().expect("join"));

        SharedQueue::unlink_inner(&name).expect("unlink");
    }

    #[cfg(unix)]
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
        SharedQueue::unlink_inner(&shm_name).expect("unlink shm");

        let spill_root = std::env::temp_dir().join(format!(
            "vtb-q-spill-test-{}-{}",
            std::process::id(),
            SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let spill_dir_str = spill_root.to_string_lossy().into_owned();
        let file_name = unique_name("spill-file");
        let file_ring = SharedQueue::new_inner(&file_name, 2, 64, Some(&spill_dir_str))
            .expect("file spill ring");
        assert_eq!(file_ring.spill_dir(), Some(spill_dir_str.as_str()));

        assert_eq!(file_ring.push_inner(small).expect("inline push"), 1);
        assert!(!spill_root.exists());
        assert_eq!(
            file_ring.pop_inner().expect("inline pop").as_deref(),
            Some(small.as_slice())
        );

        assert_eq!(file_ring.push_inner(&big_a).expect("spilled push"), 1);
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 1);
        assert_eq!(
            file_ring.pop_inner().expect("spilled pop"),
            Some(big_a.clone())
        );
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);

        assert!(file_ring.put_record_inner("r1", &big_a).expect("put big_a"));
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 1);
        assert!(
            file_ring
                .put_record_inner("r1", small)
                .expect("overwrite inline")
        );
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);

        assert!(
            file_ring
                .cas_record_inner("r2", None, Some(&big_a))
                .expect("cas insert big_a")
        );
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 1);
        assert!(file_ring.delete_record_inner("r2").expect("delete r2"));
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);

        SharedQueue::unlink_inner(&file_name).expect("unlink file");
        let _ = std::fs::remove_dir_all(&spill_root);
    }

    #[cfg(unix)]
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

        let mapped = ring.ring().expect("mapped");
        mapped.record_meta_mut(0).flags = SLOT_FLAG_SPILLED;
        mapped.record_payload_mut(0)[..4].copy_from_slice(b"BAD!");
        assert!(ring.put_record_inner("r0", &big).is_err());
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);
        assert!(
            ring.cas_record_inner("r0", Some(b"v0"), Some(&big))
                .is_err()
        );
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);

        SharedQueue::unlink_inner(&name).expect("unlink");
        let _ = std::fs::remove_dir_all(&spill_root);
    }

    #[cfg(unix)]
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

        let mut qa = SharedQueue::new_inner(&name_a, 4, 64, Some(&spill_dir_str)).expect("qa");
        let qb = SharedQueue::new_inner(&name_b, 4, 64, Some(&spill_dir_str)).expect("qb");

        assert_eq!(qa.push_inner(&big_a).expect("push a"), 1);
        assert!(qa.put_record_inner("rec-a", &big_a).expect("put a"));
        assert_eq!(qb.push_inner(&big_b).expect("push b"), 1);
        assert!(qb.put_record_inner("rec-b", &big_b).expect("put b"));
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 4);

        qa.close().expect("close qa");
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

        SharedQueue::unlink_inner(&name_b).expect("unlink b");
        assert_eq!(std::fs::read_dir(&spill_root).expect("dir").count(), 0);
        let _ = std::fs::remove_dir_all(&spill_root);

        let shm_name = unique_name("unlink-shm");
        let mut qshm = SharedQueue::new_inner(&shm_name, 4, 64, None).expect("qshm");
        assert_eq!(qshm.push_inner(&big_a).expect("push shm"), 1);
        assert!(qshm.put_record_inner("rec-s", &big_b).expect("put shm"));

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

        qshm.close().expect("close qshm");
        drop(qshm);
        assert!(ShmRegion::open_named(ring_shm_name, big_a.len()).is_ok());
        assert!(ShmRegion::open_named(rec_shm_name, big_b.len()).is_ok());

        SharedQueue::unlink_inner(&shm_name).expect("unlink qshm");
        assert!(ShmRegion::open_named(ring_shm_name, big_a.len()).is_err());
        assert!(ShmRegion::open_named(rec_shm_name, big_b.len()).is_err());
    }
}
