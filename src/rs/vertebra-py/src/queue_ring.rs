//! Cross-process shared-memory queue ring and record store.

mod spill;
mod storage;
#[cfg(test)]
mod tests;

use core::ops::Deref;
use core::sync::atomic::Ordering;
#[cfg(unix)]
use std::ffi::CString;
use std::io::Read;
use std::path::Path;
use std::sync::{RwLock, RwLockReadGuard};
use std::time::{Duration, Instant};

use pyo3::exceptions::{PyOSError, PyOverflowError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
#[cfg(windows)]
use vertebra_core::notify::WinNamedEvent;
use vertebra_core::shm::ShmRegion;
#[cfg(not(windows))]
use vertebra_core::sync::{wait_on_address_timeout, wake_all, wake_one};

use spill::{
    PreparedSpillGuard, SPILL_FILE_SEQ, SPILL_MIN_SLOT_BYTES, SpillLocation, SpillPointer,
    cleanup_queue_spill_dir, cleanup_ring_spills, cleanup_spill_at, encode_shm_spill_name,
    finalize_spill_guard, register_spill_dir, resolve_shm_spill_name, take_registered_spill_dirs,
};
use storage::{
    MAX_RECORD_KEY_BYTES, MappedRing, RING_FLAG_INLINE, RING_FLAG_SPILLED, SLOT_FLAG_INLINE,
    SLOT_FLAG_SPILLED, ShmMutex, open_existing_ring_for_unlink, open_or_create_ring,
    validate_record_key,
};
#[cfg(windows)]
use storage::{WINDOWS_WAIT_SLICE_MS, open_windows_notify_event, windows_shm_file_path};

pub(crate) use storage::{derive_shm_digest, derive_shm_path};

struct SharedQueueState {
    mapping: MappedRing,
    #[cfg(windows)]
    notify_event: WinNamedEvent,
}

struct RingReadGuard<'a>(RwLockReadGuard<'a, Option<SharedQueueState>>);

impl Deref for RingReadGuard<'_> {
    type Target = MappedRing;

    fn deref(&self) -> &Self::Target {
        &self
            .0
            .as_ref()
            .expect("RingReadGuard constructed only when SharedQueueState is Some")
            .mapping
    }
}

#[cfg(windows)]
impl RingReadGuard<'_> {
    fn notify_event(&self) -> &WinNamedEvent {
        &self
            .0
            .as_ref()
            .expect("RingReadGuard constructed only when SharedQueueState is Some")
            .notify_event
    }
}

enum DecodedPayload {
    Inline(Vec<u8>),
    Spilled(PinnedSpill),
}

enum PinnedSpill {
    Shm(ShmRegion, usize),
    File(std::fs::File, usize),
}

impl PinnedSpill {
    fn read(self) -> PyResult<Vec<u8>> {
        match self {
            Self::Shm(region, len) => {
                // SAFETY: pin_spill checks the length. The mapping remains live and
                // immutable after a concurrent replacement unlinks its name.
                Ok(unsafe { region.as_slice()[..len].to_vec() })
            }
            Self::File(file, len) => {
                let mut bytes = Vec::new();
                file.take((len as u64).saturating_add(1))
                    .read_to_end(&mut bytes)
                    .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
                if bytes.len() != len {
                    return Err(PyRuntimeError::new_err(format!(
                        "SharedQueue spill file length {} != expected {len}",
                        bytes.len()
                    )));
                }
                Ok(bytes)
            }
        }
    }
}

enum CasAction {
    Done(bool, Option<SpillPointer>),
    VerifySpill(SpillPointer, PinnedSpill),
}

/// Cross-process named shared-memory queue ring and record table with futex wakeups.
#[pyclass(module = "vertebra._vertebra", frozen, immutable_type)]
pub struct SharedQueue {
    name: String,
    digest: u64,
    capacity: usize,
    slot_bytes: usize,
    spill_dir: Option<String>,
    state: RwLock<Option<SharedQueueState>>,
}

impl SharedQueue {
    fn ring(&self) -> PyResult<RingReadGuard<'_>> {
        let guard = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.is_none() {
            return Err(PyRuntimeError::new_err("SharedQueue is closed"));
        }
        Ok(RingReadGuard(guard))
    }

    fn close_inner(&self) {
        let closed = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        drop(closed);
    }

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
        let stored_name = encode_shm_spill_name(name)?;
        let ptr = SpillPointer {
            location: SpillLocation::Shm(stored_name),
            payload_len: payload.len(),
        };
        finalize_spill_guard(None, ptr, slot_bytes)
    }

    fn pin_spill(&self, ptr: &SpillPointer) -> PyResult<PinnedSpill> {
        match &ptr.location {
            SpillLocation::Shm(name) => {
                let resolved = resolve_shm_spill_name(name)?;
                let region = ShmRegion::open_named(&resolved, ptr.payload_len).map_err(|err| {
                    PyRuntimeError::new_err(format!(
                        "Failed to open SharedQueue spill SHM {resolved}: {err}"
                    ))
                })?;
                if region.len() < ptr.payload_len {
                    return Err(PyRuntimeError::new_err(
                        "SharedQueue spill SHM region smaller than payload_len",
                    ));
                }
                Ok(PinnedSpill::Shm(region, ptr.payload_len))
            }
            SpillLocation::File(filename) => {
                let dir = self.spill_dir.as_deref().ok_or_else(|| {
                    PyRuntimeError::new_err(
                        "SharedQueue spill_dir is required to read file-spilled payload",
                    )
                })?;
                let path = Path::new(dir).join(filename);
                let file = std::fs::File::open(&path).map_err(|err| {
                    PyRuntimeError::new_err(format!(
                        "Failed to read SharedQueue spill file {}: {err}",
                        path.display()
                    ))
                })?;
                Ok(PinnedSpill::File(file, ptr.payload_len))
            }
        }
    }

    fn cleanup_spill(&self, ptr: &SpillPointer) {
        cleanup_spill_at(self.spill_dir.as_deref(), ptr);
    }

    fn record_slot_spill(&self, ring: &MappedRing, idx: usize) -> PyResult<Option<SpillPointer>> {
        let meta = ring.record_meta(idx);
        if meta.occupied != 1 || meta.flags != SLOT_FLAG_SPILLED {
            return Ok(None);
        }
        let len = (meta.data_len as usize).min(ring.layout.slot_bytes);
        let ptr = SpillPointer::decode(&ring.record_payload(idx)[..len])?;
        Ok(Some(ptr))
    }

    fn decode_record_payload(&self, ring: &MappedRing, idx: usize) -> PyResult<DecodedPayload> {
        let meta = ring.record_meta(idx);
        let len = (meta.data_len as usize).min(ring.layout.slot_bytes);
        if meta.flags == SLOT_FLAG_SPILLED {
            let ptr = SpillPointer::decode(&ring.record_payload(idx)[..len])?;
            return Ok(DecodedPayload::Spilled(self.pin_spill(&ptr)?));
        }
        Ok(DecodedPayload::Inline(
            ring.record_payload(idx)[..len].to_vec(),
        ))
    }

    fn wait_inner(&self, ring: &RingReadGuard<'_>, timeout_ms: u64) -> PyResult<bool> {
        let hdr = ring.header();
        #[cfg(windows)]
        let expected_broadcast = hdr.broadcast_epoch.load(Ordering::Acquire);
        let expected = hdr.notify_epoch.load(Ordering::Acquire);
        if hdr.tail.load(Ordering::Acquire) > hdr.head.load(Ordering::Acquire) {
            return Ok(true);
        }
        if timeout_ms == 0 {
            return Ok(false);
        }
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        #[cfg(windows)]
        {
            let event = ring.notify_event();
            loop {
                if hdr.notify_epoch.load(Ordering::Acquire) != expected
                    || hdr.tail.load(Ordering::Acquire) > hdr.head.load(Ordering::Acquire)
                {
                    if hdr.tail.load(Ordering::Acquire) > hdr.head.load(Ordering::Acquire)
                        || hdr.broadcast_epoch.load(Ordering::Acquire) != expected_broadcast
                    {
                        let _ = event.signal();
                    }
                    return Ok(true);
                }
                let now = Instant::now();
                if now >= deadline {
                    return Ok(false);
                }
                let remaining = deadline - now;
                let slice = remaining
                    .min(Duration::from_millis(WINDOWS_WAIT_SLICE_MS))
                    .max(Duration::from_millis(1));
                event
                    .wait(slice)
                    .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
            }
        }
        #[cfg(not(windows))]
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
        let shm_path = derive_shm_path(name)?;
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
        #[cfg(windows)]
        let notify_event = open_windows_notify_event(digest)?;
        if let Some(ref dir) = normalized_spill_dir {
            register_spill_dir(&shm_path, dir);
        }
        Ok(Self {
            name: name.to_owned(),
            digest,
            capacity: actual_cap,
            slot_bytes: actual_slot,
            spill_dir: normalized_spill_dir,
            state: RwLock::new(Some(SharedQueueState {
                mapping,
                #[cfg(windows)]
                notify_event,
            })),
        })
    }

    fn push_inner(&self, payload: &[u8]) -> PyResult<usize> {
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
        #[cfg(windows)]
        {
            let _ = ring.notify_event().signal();
        }
        #[cfg(not(windows))]
        {
            let _ = wake_one(&hdr.notify_epoch);
        }
        Ok(depth)
    }

    fn pop_inner(&self) -> PyResult<Option<Vec<u8>>> {
        let ring = self.ring()?;
        let hdr = ring.header();
        loop {
            let guard = ShmMutex(&hdr.ring_lock).lock();
            let head = hdr.head.load(Ordering::Acquire);
            if head >= hdr.tail.load(Ordering::Acquire) {
                return Ok(None);
            }
            let idx = (head as usize) % ring.layout.capacity;
            let meta = ring.ring_meta(idx);
            let len = (meta.len as usize).min(ring.layout.slot_bytes);
            let payload = &ring.ring_payload(idx)[..len];
            if meta.flags != RING_FLAG_SPILLED {
                let bytes = payload.to_vec();
                hdr.head.store(head + 1, Ordering::Release);
                return Ok(Some(bytes));
            }

            let ptr = SpillPointer::decode(payload)?;
            let spill = self.pin_spill(&ptr)?;
            drop(guard);
            let bytes = spill.read()?;
            // Commit only after a successful read. Another consumer may have
            // claimed this same head while we copied the pinned payload.
            let guard = ShmMutex(&hdr.ring_lock).lock();
            if hdr.head.load(Ordering::Acquire) != head {
                continue;
            }
            hdr.head.store(head + 1, Ordering::Release);
            drop(guard);
            self.cleanup_spill(&ptr);
            return Ok(Some(bytes));
        }
    }

    fn put_record_inner(&self, task_id: &str, data: &[u8]) -> PyResult<bool> {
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
                    let prev = self.record_slot_spill(&ring, existing)?;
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
        drop(ring);
        if let Some(prev_ptr) = old_spill {
            self.cleanup_spill(&prev_ptr);
        }
        Ok(true)
    }

    fn cas_record_inner(
        &self,
        task_id: &str,
        expected: Option<&[u8]>,
        data: Option<&[u8]>,
    ) -> PyResult<bool> {
        let key_bytes = validate_record_key(task_id)?;
        let slot_bytes = {
            let ring = self.ring()?;
            ring.layout.slot_bytes
        };
        let mut prepared_spill = match data {
            Some(new_data) if new_data.len() > slot_bytes => {
                Some(self.create_spill(slot_bytes, new_data)?)
            }
            _ => None,
        };
        let key_hash = vertebra_core::broker::stable_hash64(key_bytes);
        let action = {
            let ring = self.ring()?;
            let hdr = ring.header();
            let _guard = ShmMutex(&hdr.record_lock).lock();
            let hwm = hdr.record_hwm.load(Ordering::Acquire) as usize;
            let existing = ring.find_record_slot(key_bytes, key_hash, hwm);

            match (existing, expected, data) {
                (None, Some(_), _) | (None, None, None) | (Some(_), None, Some(_)) => {
                    CasAction::Done(false, None)
                }
                (None, None, Some(new_data)) => {
                    let Some(free) = ring.find_free_record_slot() else {
                        return Err(PyOverflowError::new_err("SharedQueue record table is full"));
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
                    CasAction::Done(true, None)
                }
                (Some(idx), None, None) => {
                    let prev = self.record_slot_spill(&ring, idx)?;
                    let meta = ring.record_meta_mut(idx);
                    meta.occupied = 0;
                    meta.flags = SLOT_FLAG_INLINE;
                    CasAction::Done(true, prev)
                }
                (Some(idx), Some(exp), maybe_new) => {
                    let meta = ring.record_meta(idx);
                    let cur_len = (meta.data_len as usize).min(ring.layout.slot_bytes);
                    if meta.flags == SLOT_FLAG_SPILLED {
                        let ptr = SpillPointer::decode(&ring.record_payload(idx)[..cur_len])?;
                        if ptr.payload_len != exp.len() {
                            CasAction::Done(false, None)
                        } else {
                            let spill = self.pin_spill(&ptr)?;
                            CasAction::VerifySpill(ptr, spill)
                        }
                    } else if &ring.record_payload(idx)[..cur_len] != exp {
                        CasAction::Done(false, None)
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
                        CasAction::Done(true, None)
                    }
                }
            }
        };
        let (updated, old_spill) = match action {
            CasAction::Done(updated, old_spill) => (updated, old_spill),
            CasAction::VerifySpill(ptr, spill) => {
                let exp = expected.expect("VerifySpill only produced when expected is Some");
                let cur_bytes = spill.read()?;
                if cur_bytes.as_slice() != exp {
                    (false, None)
                } else {
                    let ring = self.ring()?;
                    let hdr = ring.header();
                    let _guard = ShmMutex(&hdr.record_lock).lock();
                    let hwm = hdr.record_hwm.load(Ordering::Acquire) as usize;
                    if let Some(idx) = ring.find_record_slot(key_bytes, key_hash, hwm)
                        && self.record_slot_spill(&ring, idx)?.as_ref() == Some(&ptr)
                    {
                        match data {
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
                        (true, Some(ptr))
                    } else {
                        (false, None)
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

    fn get_record_inner(&self, task_id: &str) -> PyResult<Option<Vec<u8>>> {
        let key_bytes = task_id.as_bytes();
        if key_bytes.is_empty() || key_bytes.len() > MAX_RECORD_KEY_BYTES {
            return Ok(None);
        }
        let key_hash = vertebra_core::broker::stable_hash64(key_bytes);
        let decoded = {
            let ring = self.ring()?;
            let hdr = ring.header();
            let _guard = ShmMutex(&hdr.record_lock).lock();
            let hwm = hdr.record_hwm.load(Ordering::Acquire) as usize;
            let Some(idx) = ring.find_record_slot(key_bytes, key_hash, hwm) else {
                return Ok(None);
            };
            self.decode_record_payload(&ring, idx)?
        };
        match decoded {
            DecodedPayload::Inline(bytes) => Ok(Some(bytes)),
            DecodedPayload::Spilled(spill) => spill.read().map(Some),
        }
    }

    fn delete_record_inner(&self, task_id: &str) -> PyResult<bool> {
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
            let prev = self.record_slot_spill(&ring, idx)?;
            let meta = ring.record_meta_mut(idx);
            meta.occupied = 0;
            meta.flags = SLOT_FLAG_INLINE;
            prev
        };
        drop(ring);
        if let Some(prev_ptr) = old_spill {
            self.cleanup_spill(&prev_ptr);
        }
        Ok(true)
    }

    fn list_records_inner(&self, prefix: &str) -> PyResult<Vec<(String, Vec<u8>)>> {
        let prefix_bytes = prefix.as_bytes();
        let entries = {
            let ring = self.ring()?;
            let hdr = ring.header();
            let _guard = ShmMutex(&hdr.record_lock).lock();
            let hwm = (hdr.record_hwm.load(Ordering::Acquire) as usize).min(ring.layout.capacity);
            let mut entries = Vec::new();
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
                entries.push((key_str.to_owned(), self.decode_record_payload(&ring, idx)?));
            }
            entries
        };
        let mut out = Vec::with_capacity(entries.len());
        for (key, payload) in entries {
            let bytes = match payload {
                DecodedPayload::Inline(b) => b,
                DecodedPayload::Spilled(spill) => spill.read()?,
            };
            out.push((key, bytes));
        }
        Ok(out)
    }

    fn unlink_inner(name: &str) -> PyResult<()> {
        let digest = derive_shm_digest(name)?;
        let shm_path = derive_shm_path(name)?;
        let spill_dirs = take_registered_spill_dirs(&shm_path);
        if let Some(ring) = open_existing_ring_for_unlink(&shm_path) {
            cleanup_ring_spills(&ring, &spill_dirs);
            drop(ring);
        }
        for dir in &spill_dirs {
            cleanup_queue_spill_dir(dir, digest);
        }
        #[cfg(unix)]
        {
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
        }
        #[cfg(windows)]
        {
            let file_path = windows_shm_file_path(&shm_path);
            match std::fs::remove_file(&file_path) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(PyOSError::new_err(err.to_string())),
            }
        }
        Ok(())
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
        py.detach(|| {
            let ring = self.ring()?;
            self.wait_inner(&ring, timeout_ms)
        })
    }

    #[pyo3(signature = (wake_all_waiters = false))]
    fn wake(&self, wake_all_waiters: bool) -> PyResult<()> {
        let ring = self.ring()?;
        let hdr = ring.header();
        #[cfg(windows)]
        if wake_all_waiters {
            hdr.broadcast_epoch.fetch_add(1, Ordering::Release);
        }
        hdr.notify_epoch.fetch_add(1, Ordering::AcqRel);
        #[cfg(windows)]
        {
            ring.notify_event()
                .signal()
                .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
        }
        #[cfg(not(windows))]
        {
            if wake_all_waiters {
                wake_all(&hdr.notify_epoch).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            } else {
                wake_one(&hdr.notify_epoch).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            }
        }
        Ok(())
    }

    fn pending_len(&self) -> PyResult<usize> {
        let ring = self.ring()?;
        let hdr = ring.header();
        let head = hdr.head.load(Ordering::Acquire);
        let tail = hdr.tail.load(Ordering::Acquire);
        Ok(tail.saturating_sub(head) as usize)
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| {
            self.close_inner();
        });
        Ok(())
    }

    #[staticmethod]
    fn unlink(py: Python<'_>, name: &str) -> PyResult<()> {
        py.detach(|| Self::unlink_inner(name))
    }
}
