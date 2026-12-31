use core::sync::atomic::{AtomicU64, Ordering};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Mutex, OnceLock};

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use vertebra_core::shm::shm_unlink_named;

use super::storage::{MappedRing, RING_FLAG_SPILLED, SLOT_FLAG_SPILLED};

pub(super) const SPILL_MIN_SLOT_BYTES: usize = 64;
const SPILL_PTR_MAGIC: [u8; 4] = *b"VTBS";
const SPILL_PTR_HEADER_LEN: usize = 16;
const SPILL_KIND_SHM: u8 = 1;
const SPILL_KIND_FILE: u8 = 2;
pub(super) static SPILL_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum SpillLocation {
    Shm(String),
    File(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SpillPointer {
    pub(super) location: SpillLocation,
    pub(super) payload_len: usize,
}

impl SpillPointer {
    pub(super) fn encode(&self) -> PyResult<Vec<u8>> {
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

    pub(super) fn decode(raw: &[u8]) -> PyResult<Self> {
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

/// Compact a `%TEMP%\vtb-*` overflow path to its basename on Windows so it fits inside `slot_bytes = 64`.
pub(super) fn encode_shm_spill_name(full_name: String) -> PyResult<String> {
    #[cfg(windows)]
    {
        if vertebra_core::shm::is_windows_temp_vtb_path(&full_name) {
            let basename = Path::new(&full_name)
                .file_name()
                .and_then(|f| f.to_str())
                .ok_or_else(|| {
                    PyRuntimeError::new_err("Invalid Windows SharedQueue spill basename")
                })?;
            return Ok(basename.to_owned());
        }
    }
    Ok(full_name)
}

/// Resolve a stored SHM spill name back to the full platform path or POSIX SHM object name.
pub(super) fn resolve_shm_spill_name(stored: &str) -> PyResult<String> {
    #[cfg(windows)]
    {
        if stored.starts_with("vtb-")
            && !stored.contains('/')
            && !stored.contains('\\')
            && !stored.contains('\0')
            && stored != "."
            && stored != ".."
        {
            let full = std::env::temp_dir().join(stored);
            let full_str = full
                .to_str()
                .ok_or_else(|| PyRuntimeError::new_err("Invalid Windows temp spill path"))?
                .to_owned();
            if !vertebra_core::shm::is_windows_temp_vtb_path(&full_str) {
                return Err(PyRuntimeError::new_err(
                    "Invalid SharedQueue Windows spill path",
                ));
            }
            return Ok(full_str);
        }
        if stored.starts_with("/vtb-") || vertebra_core::shm::is_windows_temp_vtb_path(stored) {
            return Ok(stored.to_owned());
        }
        return Err(PyRuntimeError::new_err(
            "Invalid SharedQueue Windows SHM spill name",
        ));
    }
    #[cfg(not(windows))]
    {
        Ok(stored.to_owned())
    }
}

static REGISTERED_SPILL_DIRS: OnceLock<Mutex<HashMap<String, Vec<String>>>> = OnceLock::new();

pub(super) fn register_spill_dir(shm_path: &str, spill_dir: &str) {
    let map = REGISTERED_SPILL_DIRS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    let dirs = guard.entry(shm_path.to_owned()).or_default();
    if !dirs.iter().any(|existing| existing == spill_dir) {
        dirs.push(spill_dir.to_owned());
    }
}

pub(super) fn take_registered_spill_dirs(shm_path: &str) -> Vec<String> {
    let Some(map) = REGISTERED_SPILL_DIRS.get() else {
        return Vec::new();
    };
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    guard.remove(shm_path).unwrap_or_default()
}

pub(super) fn cleanup_spill_at(spill_dir: Option<&str>, ptr: &SpillPointer) {
    match &ptr.location {
        SpillLocation::Shm(name) => {
            if let Ok(resolved) = resolve_shm_spill_name(name) {
                let _ = shm_unlink_named(&resolved);
            }
        }
        SpillLocation::File(filename) => {
            if let Some(dir) = spill_dir {
                let _ = std::fs::remove_file(Path::new(dir).join(filename));
            }
        }
    }
}

pub(super) struct PreparedSpillGuard<'a> {
    spill_dir: Option<&'a str>,
    prepared: Option<(SpillPointer, Vec<u8>)>,
}

impl<'a> PreparedSpillGuard<'a> {
    fn new(spill_dir: Option<&'a str>, ptr: SpillPointer, encoded: Vec<u8>) -> Self {
        Self {
            spill_dir,
            prepared: Some((ptr, encoded)),
        }
    }

    pub(super) fn encoded(&self) -> &[u8] {
        self.prepared
            .as_ref()
            .map(|(_, encoded)| encoded.as_slice())
            .unwrap_or(&[])
    }

    pub(super) fn disarm(&mut self) {
        self.prepared = None;
    }
}

impl Drop for PreparedSpillGuard<'_> {
    fn drop(&mut self) {
        if let Some((ptr, _)) = self.prepared.take() {
            cleanup_spill_at(self.spill_dir, &ptr);
        }
    }
}

pub(super) fn finalize_spill_guard<'a>(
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

pub(super) fn cleanup_queue_spill_dir(dir: &str, digest: u64) {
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

pub(super) fn cleanup_ring_spills(ring: &MappedRing, spill_dirs: &[String]) {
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
                        if let Ok(resolved) = resolve_shm_spill_name(name) {
                            let _ = shm_unlink_named(&resolved);
                        }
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
                        if let Ok(resolved) = resolve_shm_spill_name(name) {
                            let _ = shm_unlink_named(&resolved);
                        }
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
