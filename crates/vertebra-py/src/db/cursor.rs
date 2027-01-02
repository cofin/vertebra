//! Shared-memory and in-memory `ArrowCursor` PyO3 bindings.

use std::ffi::{CStr, c_int, c_void};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

use crate::msgspec_bridge::RowVectorcallHydrator;
use crate::response::{RawJsonResponse, RawMsgPackResponse, copy_pybuffer_to_vec};
use arrow_array::RecordBatchReader;
use arrow_array::ffi::FFI_ArrowSchema;
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::{PyBufferError, PyNotImplementedError, PyRuntimeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyCapsule, PyDict, PyList, PyMemoryView, PyString, PyTuple};
use vertebra_core::shm::{ShmCapsule, ShmRegion};
use vertebra_db::arrow_shm::{
    ACTIVE_ARROW_SHM_REGIONS, ShmArrowFrameHeader, normalize_shm_name, open_shm_arrow_region,
    read_shm_arrow_frame, release_owned_shm_arrow_region, release_shm_arrow_frame,
    write_shm_arrow_region, write_shm_arrow_region_unregistered,
};
use vertebra_db::py_async::{SHM_CAPSULE_NAME, raw_status, wrap_shm_region_capsule};
use vertebra_db::wire_encode::WireOutputFormat;

use super::arrow_ipc::{
    GuardedIpcReader, OwnedArrowIpcSlice, open_lazy_arrow_ipc_stream, parse_ipc_schema_only,
    validate_and_summarize_ipc_bytes,
};
use super::arrow_py::{
    MAX_PYLIST_ROWS, PYLIST_BATCH_SIGNAL_CHECK_MASK, PyArrowDecodeHelpers,
    append_record_batch_to_pylist, append_record_batch_to_structs, pylist_from_vec,
};

pub(super) const ARROW_ARRAY_STREAM_CAPSULE_NAME: &CStr = c"arrow_array_stream";
pub(super) const ARROW_SCHEMA_CAPSULE_NAME: &CStr = c"arrow_schema";
const MAX_ARROW_CURSOR_BYTE_LEN: usize = (isize::MAX as usize) - ShmArrowFrameHeader::SIZE;

fn extract_ipc_buffer_arc(py: Python<'_>, payload: &Bound<'_, PyAny>) -> PyResult<Arc<[u8]>> {
    if let Ok(py_bytes) = payload.cast_exact::<PyBytes>() {
        return Ok(Arc::<[u8]>::from(py_bytes.as_bytes()));
    }
    if let Ok(py_buf) = PyBuffer::<u8>::get(payload) {
        if py_buf.item_count() == 0 {
            return Ok(Arc::<[u8]>::from(&[][..]));
        }
        let vec = copy_pybuffer_to_vec(py, payload, &py_buf)?;
        return Ok(Arc::<[u8]>::from(vec));
    }
    let mv = if let Ok(existing) = payload.cast::<PyMemoryView>() {
        existing.clone()
    } else {
        PyMemoryView::from(payload)?
    };
    let byte_mv = mv.call_method1(pyo3::intern!(py, "cast"), ("B",))?;
    let py_buf = PyBuffer::<u8>::get(&byte_mv)?;
    let vec = copy_pybuffer_to_vec(py, &byte_mv, &py_buf)?;
    Ok(Arc::<[u8]>::from(vec))
}

fn try_decode_requested_schema<'a, S>(ffi: &'a FFI_ArrowSchema) -> Result<S, S::Error>
where
    S: TryFrom<&'a FFI_ArrowSchema>,
{
    S::try_from(ffi)
}

#[inline]
fn checked_arrow_frame_end(byte_len: usize) -> Option<usize> {
    if byte_len > MAX_ARROW_CURSOR_BYTE_LEN {
        return None;
    }
    ShmArrowFrameHeader::SIZE.checked_add(byte_len)
}

#[inline]
fn normalize_optional_shm_name(shm_name: Option<String>) -> String {
    match shm_name {
        Some(name) if !name.is_empty() => {
            if name.starts_with('/') {
                name
            } else {
                format!("/{name}")
            }
        }
        _ => String::new(),
    }
}

#[derive(Debug)]
pub(super) struct CapsuleBacking {
    pub(super) ptr: *mut u8,
    len: usize,
    ctx: *mut c_void,
    drop_fn: unsafe extern "C" fn(*mut c_void),
    unlink_fn: Option<unsafe extern "C" fn(*mut c_void) -> bool>,
    disarm_unlink_fn: Option<unsafe extern "C" fn(*mut c_void) -> u8>,
    rearm_unlink_fn: Option<unsafe extern "C" fn(*mut c_void) -> u8>,
    is_named: bool,
}

// SAFETY: `CapsuleBacking` exclusively owns a thread-safe `ShmCapsule` context (`Arc<ShmRegion>`)
// claimed via atomic `AcqRel` swap, and releases it once in `Drop`.
unsafe impl Send for CapsuleBacking {}
// SAFETY: `ptr` references immutable published `VTBARROW` shared memory, `unlink_now`,
// `disarm_unlink`, and `rearm_unlink` delegate to `ShmRegion`'s internal `Mutex`, and `ctx` is
// only released in `Drop`.
unsafe impl Sync for CapsuleBacking {}

impl CapsuleBacking {
    #[inline]
    fn is_named(&self) -> bool {
        self.is_named
    }

    fn disarm_unlink(&self) -> bool {
        if self.ctx.is_null() {
            return false;
        }
        let Some(disarm_fn) = self.disarm_unlink_fn else {
            return false;
        };
        // SAFETY: `self.ctx` remains live for the lifetime of `self` because `drop_fn` is only
        // invoked in `CapsuleBacking::drop` when the last `Arc<CapsuleBacking>` reference drops.
        unsafe { disarm_fn(self.ctx) != 0 }
    }

    fn rearm_unlink(&self) -> bool {
        if self.ctx.is_null() {
            return false;
        }
        let Some(rearm_fn) = self.rearm_unlink_fn else {
            return false;
        };
        // SAFETY: `self.ctx` remains live for the lifetime of `self` because `drop_fn` is only
        // invoked in `CapsuleBacking::drop` when the last `Arc<CapsuleBacking>` reference drops.
        unsafe { rearm_fn(self.ctx) != 0 }
    }

    fn unlink_now(&self) -> bool {
        if self.ctx.is_null() {
            return false;
        }
        let Some(unlink_fn) = self.unlink_fn else {
            return false;
        };
        // SAFETY: `self.ctx` remains live for the lifetime of `self` because `drop_fn` is only
        // invoked in `CapsuleBacking::drop` when the last `Arc<CapsuleBacking>` reference drops.
        unsafe { unlink_fn(self.ctx) }
    }
}

impl Drop for CapsuleBacking {
    fn drop(&mut self) {
        if !self.ctx.is_null() {
            // SAFETY: `CapsuleBacking` exclusively owns `self.ctx` after `_from_shm_capsule`
            // atomically clears the `PyCapsule` slot, and drops it once when the last `Arc` drops.
            unsafe {
                (self.drop_fn)(self.ctx);
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(super) enum ArrowBacking {
    Region(Arc<ShmRegion>),
    Capsule(Arc<CapsuleBacking>),
    Bytes(Arc<[u8]>),
}

impl ArrowBacking {
    #[inline]
    pub(super) fn is_named(&self) -> bool {
        match self {
            Self::Region(r) => r.is_named(),
            Self::Capsule(c) => c.is_named(),
            Self::Bytes(_) => false,
        }
    }

    #[inline]
    pub(super) fn as_const_ptr_and_len(&self) -> (*const u8, usize) {
        match self {
            Self::Region(r) => (r.as_ptr().cast_const(), r.len()),
            Self::Capsule(c) => (c.ptr.cast_const(), c.len),
            Self::Bytes(b) => (b.as_ptr(), b.len()),
        }
    }

    #[inline]
    pub(super) fn checked_bounds(&self, byte_len: usize) -> Option<(usize, usize)> {
        match self {
            Self::Region(_) | Self::Capsule(_) => {
                checked_arrow_frame_end(byte_len).map(|end| (ShmArrowFrameHeader::SIZE, end))
            }
            Self::Bytes(_) => (byte_len <= isize::MAX as usize).then_some((0, byte_len)),
        }
    }
}

const STATE_ACTIVE: u8 = 0;
const STATE_HANDING_OFF: u8 = 1;
const STATE_HANDED_OFF: u8 = 2;
const STATE_RELEASED: u8 = 3;

/// Releases the segment behind an `ArrowCursor` once, on `release()` or when the last clone drops.
///
/// A guard either owns the segment it wrote or received, or is attached by name to a segment
/// some other cursor or process produced. Owners release their own region on drop. Attached
/// handles release only on an explicit `release()`, so dropping one never removes a segment
/// its producer still serves.
#[derive(Debug)]
pub(crate) struct ArrowCursorReleaseGuard {
    shm_name: String,
    backing: Option<ArrowBacking>,
    state: AtomicU8,
    release_requested: AtomicBool,
    was_registered_in_active: AtomicBool,
    attached_by_name: bool,
}

impl ArrowCursorReleaseGuard {
    fn owned(shm_name: String, backing: ArrowBacking) -> Self {
        Self {
            shm_name,
            backing: Some(backing),
            state: AtomicU8::new(STATE_ACTIVE),
            release_requested: AtomicBool::new(false),
            was_registered_in_active: AtomicBool::new(false),
            attached_by_name: false,
        }
    }

    fn attached(shm_name: String, backing: Option<ArrowBacking>) -> Self {
        Self {
            shm_name,
            backing,
            state: AtomicU8::new(STATE_ACTIVE),
            release_requested: AtomicBool::new(false),
            was_registered_in_active: AtomicBool::new(false),
            attached_by_name: true,
        }
    }

    #[inline]
    fn is_active(&self) -> bool {
        self.state.load(Ordering::Acquire) == STATE_ACTIVE
            && !self.release_requested.load(Ordering::Acquire)
    }

    #[inline]
    fn is_released(&self) -> bool {
        self.release_requested.load(Ordering::Acquire)
            || self.state.load(Ordering::Acquire) == STATE_RELEASED
    }

    #[inline]
    pub(crate) fn is_named(&self) -> bool {
        !self.shm_name.is_empty() && self.backing.as_ref().is_some_and(ArrowBacking::is_named)
    }

    fn perform_release_cleanup(&self) -> bool {
        let release_by_name =
            || !self.shm_name.is_empty() && release_shm_arrow_frame(&self.shm_name);
        match &self.backing {
            Some(ArrowBacking::Region(region)) if !self.attached_by_name => {
                let removed = release_owned_shm_arrow_region(&self.shm_name, region);
                #[cfg(windows)]
                let unlinked = region.unlink_now();
                #[cfg(not(windows))]
                let unlinked = false;
                removed || unlinked
            }
            Some(ArrowBacking::Region(region)) => {
                let removed = release_by_name();
                #[cfg(any(unix, windows))]
                let unlinked = region.unlink_now();
                #[cfg(not(any(unix, windows)))]
                let unlinked = {
                    let _ = region;
                    false
                };
                removed || unlinked
            }
            Some(ArrowBacking::Capsule(cap)) => {
                let removed = release_by_name();
                let unlinked = cap.unlink_now();
                removed || unlinked
            }
            Some(ArrowBacking::Bytes(_)) => true,
            None => release_by_name(),
        }
    }

    fn rearm_backing_unlink(&self) {
        match &self.backing {
            Some(ArrowBacking::Region(region)) => {
                #[cfg(any(unix, windows))]
                let _ = region.rearm_unlink();
                if self.was_registered_in_active.swap(false, Ordering::AcqRel)
                    && !self.shm_name.is_empty()
                {
                    let norm = normalize_shm_name(&self.shm_name);
                    ACTIVE_ARROW_SHM_REGIONS.insert(norm, Arc::clone(region));
                }
            }
            Some(ArrowBacking::Capsule(cap)) => {
                let _ = cap.rearm_unlink();
            }
            Some(ArrowBacking::Bytes(_)) | None => {}
        }
    }

    /// Atomically claim exclusive one-shot ownership for `FLAG_ARROW_SHM_REF` handoff and disarm
    /// worker-side unlink before publishing the `VASR` descriptor.
    pub(crate) fn try_claim_handoff(&self) -> bool {
        if self.attached_by_name || self.release_requested.load(Ordering::SeqCst) {
            return false;
        }
        #[cfg(windows)]
        if !vertebra_core::shm::is_windows_temp_vtb_path(&self.shm_name) {
            return false;
        }
        if self
            .state
            .compare_exchange(
                STATE_ACTIVE,
                STATE_HANDING_OFF,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            return false;
        }
        if self.release_requested.load(Ordering::SeqCst) {
            self.state.store(STATE_RELEASED, Ordering::SeqCst);
            let _ = self.perform_release_cleanup();
            return false;
        }
        let disarmed = match &self.backing {
            Some(ArrowBacking::Region(region)) => {
                let ok = {
                    #[cfg(any(unix, windows))]
                    {
                        region.disarm_unlink()
                    }
                    #[cfg(not(any(unix, windows)))]
                    {
                        let _ = region;
                        false
                    }
                };
                if ok && !self.shm_name.is_empty() {
                    let norm = normalize_shm_name(&self.shm_name);
                    let removed = ACTIVE_ARROW_SHM_REGIONS
                        .remove_if(&norm, |_, registered| Arc::ptr_eq(registered, region))
                        .is_some();
                    self.was_registered_in_active
                        .store(removed, Ordering::Release);
                }
                ok
            }
            Some(ArrowBacking::Capsule(cap)) => cap.disarm_unlink(),
            Some(ArrowBacking::Bytes(_)) | None => false,
        };
        if !disarmed {
            self.state.store(STATE_ACTIVE, Ordering::SeqCst);
            if self.release_requested.load(Ordering::SeqCst)
                && self
                    .state
                    .compare_exchange(
                        STATE_ACTIVE,
                        STATE_RELEASED,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    )
                    .is_ok()
            {
                let _ = self.perform_release_cleanup();
            }
            return false;
        }
        true
    }

    /// Finalize a claimed handoff after `send_arrow_shm_ref` succeeds.
    pub(crate) fn commit_handoff(&self) {
        self.was_registered_in_active
            .store(false, Ordering::Release);
        let prev = self.state.swap(STATE_HANDED_OFF, Ordering::AcqRel);
        debug_assert_eq!(prev, STATE_HANDING_OFF);
    }

    /// Roll back a claimed handoff after `send_arrow_shm_ref` fails, restoring worker-side unlink
    /// or completing any concurrent `release()` request.
    pub(crate) fn abort_handoff(&self) {
        self.rearm_backing_unlink();
        if self.release_requested.load(Ordering::SeqCst) {
            self.state.store(STATE_RELEASED, Ordering::SeqCst);
            let _ = self.perform_release_cleanup();
            return;
        }
        let _ = self.state.compare_exchange(
            STATE_HANDING_OFF,
            STATE_ACTIVE,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
        if self.release_requested.load(Ordering::SeqCst)
            && self
                .state
                .compare_exchange(
                    STATE_ACTIVE,
                    STATE_RELEASED,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
        {
            let _ = self.perform_release_cleanup();
        }
    }

    /// Release the segment at most once and report whether this call removed anything.
    fn release(&self) -> bool {
        self.release_requested.store(true, Ordering::SeqCst);
        loop {
            match self.state.load(Ordering::SeqCst) {
                STATE_ACTIVE => {
                    if self
                        .state
                        .compare_exchange(
                            STATE_ACTIVE,
                            STATE_RELEASED,
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                        )
                        .is_ok()
                    {
                        return self.perform_release_cleanup();
                    }
                }
                STATE_HANDING_OFF | STATE_HANDED_OFF | STATE_RELEASED => return false,
                _ => unreachable!(),
            }
        }
    }
}

impl Drop for ArrowCursorReleaseGuard {
    fn drop(&mut self) {
        let state = *self.state.get_mut();
        if state == STATE_HANDED_OFF {
            return;
        }
        if state == STATE_HANDING_OFF {
            self.rearm_backing_unlink();
        }
        let should_unlink_owner = !self.attached_by_name && state != STATE_RELEASED;
        if should_unlink_owner {
            *self.state.get_mut() = STATE_RELEASED;
            match &self.backing {
                Some(ArrowBacking::Region(region)) => {
                    let _ = release_owned_shm_arrow_region(&self.shm_name, region);
                    #[cfg(windows)]
                    let _ = region.unlink_now();
                }
                Some(ArrowBacking::Capsule(cap)) => {
                    let _ = cap.unlink_now();
                }
                Some(ArrowBacking::Bytes(_)) | None => {}
            }
        }
        #[cfg(windows)]
        if *self.state.get_mut() == STATE_RELEASED {
            self.backing.take();
            if vertebra_core::shm::is_windows_temp_vtb_path(&self.shm_name) {
                let _ = vertebra_core::shm::shm_unlink_named(&self.shm_name);
            }
        }
    }
}

/// Named shared-memory handoff metadata carried alongside zero-copy `ArrowCursor` response bytes.
#[derive(Clone, Debug)]
pub(crate) struct ArrowShmHandoff {
    pub shm_name: String,
    pub payload_offset: u64,
    pub payload_len: u64,
    guard: Arc<ArrowCursorReleaseGuard>,
}

impl ArrowShmHandoff {
    /// Atomically claim exclusive one-shot handoff ownership and disarm worker-side unlink
    /// before sending `FLAG_ARROW_SHM_REF`.
    pub(crate) fn try_claim_handoff(&self) -> bool {
        self.guard.try_claim_handoff()
    }

    /// Commit a claimed handoff once `send_arrow_shm_ref` succeeds.
    pub(crate) fn commit_handoff(&self) {
        self.guard.commit_handoff();
    }

    /// Roll back a claimed handoff when `send_arrow_shm_ref` fails.
    pub(crate) fn abort_handoff(&self) {
        self.guard.abort_handoff();
    }
}

/// Zero-copy `bytes::Bytes` owner pinning an `ArrowCursor` backing and its release guard.
///
/// Field declaration order is load-bearing on Windows: `backing` drops before `_guard` so
/// `MapViewOfFile` unmaps before `ArrowCursorReleaseGuard::drop` runs `shm_unlink_named`.
struct OwnedArrowBytes {
    backing: ArrowBacking,
    _guard: Arc<ArrowCursorReleaseGuard>,
    start: usize,
    end: usize,
}

impl AsRef<[u8]> for OwnedArrowBytes {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        match &self.backing {
            ArrowBacking::Bytes(bytes) => &bytes[self.start..self.end],
            ArrowBacking::Region(region) => {
                // SAFETY: `ArrowCursor::resolve_slice_coords` verified `start <= end <= region.len()`,
                // `end <= isize::MAX`, and a non-null `region.as_ptr()`; `backing` pins the mapping.
                let frame =
                    unsafe { core::slice::from_raw_parts(region.as_ptr().cast_const(), self.end) };
                &frame[self.start..self.end]
            }
            ArrowBacking::Capsule(cap) => {
                // SAFETY: `ArrowCursor::resolve_slice_coords` verified `start <= end <= cap.len`,
                // `end <= isize::MAX`, and a non-null `cap.ptr`; `backing` pins the mapping.
                let frame = unsafe { core::slice::from_raw_parts(cap.ptr.cast_const(), self.end) };
                &frame[self.start..self.end]
            }
        }
    }
}

/// Shared-memory or in-memory Arrow IPC cursor backed by `vertebra_core::shm::ShmRegion` or `Arc<[u8]>`.
#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct ArrowCursor {
    #[pyo3(get)]
    pub shm_name: String,
    #[pyo3(get)]
    pub byte_len: usize,
    #[pyo3(get)]
    pub row_count: usize,
    columns_cache: Option<Arc<[String]>>,
    cleanup: Arc<ArrowCursorReleaseGuard>,
    pub(super) validated: Arc<AtomicBool>,
}

impl ArrowCursor {
    pub fn from_shm_region(
        shm_name: String,
        byte_len: usize,
        row_count: usize,
        region: Arc<ShmRegion>,
    ) -> Self {
        let cleanup = Arc::new(ArrowCursorReleaseGuard::owned(
            shm_name.clone(),
            ArrowBacking::Region(region),
        ));
        Self {
            shm_name,
            byte_len,
            row_count,
            columns_cache: None,
            cleanup,
            validated: Arc::new(AtomicBool::new(false)),
        }
    }

    #[inline]
    fn backing(&self) -> Option<&ArrowBacking> {
        self.cleanup.backing.as_ref()
    }

    #[inline]
    fn is_released(&self) -> bool {
        self.cleanup.is_released()
    }

    fn resolve_slice_coords(
        &self,
        buf_ptr: *const u8,
        buf_len: usize,
    ) -> Option<(&ArrowBacking, usize, usize)> {
        if self.is_released() {
            return None;
        }
        let backing = self.backing()?;
        let (payload_offset, payload_end) = backing.checked_bounds(self.byte_len)?;
        let (base_ptr, region_len) = backing.as_const_ptr_and_len();
        if base_ptr.is_null() || region_len < payload_end {
            return None;
        }
        let payload_start_addr = (base_ptr as usize).checked_add(payload_offset)?;
        let rel_start = (buf_ptr as usize).checked_sub(payload_start_addr)?;
        let rel_end = rel_start.checked_add(buf_len)?;
        if rel_end > self.byte_len {
            return None;
        }
        let start = payload_offset.checked_add(rel_start)?;
        let end = payload_offset.checked_add(rel_end)?;
        Some((backing, start, end))
    }

    /// Share a verified subslice of this cursor's payload zero-copy via `bytes::Bytes::from_owner`.
    ///
    /// Returns `Some(Bytes::new())` for empty slices without pinning `ArrowCursorReleaseGuard`,
    /// and `None` if the cursor has been released or the slice falls outside the payload range.
    pub(crate) fn share_buffer_slice(
        &self,
        buf_ptr: *const u8,
        buf_len: usize,
    ) -> Option<bytes::Bytes> {
        let (backing, start, end) = self.resolve_slice_coords(buf_ptr, buf_len)?;
        if buf_len == 0 {
            return Some(bytes::Bytes::new());
        }
        Some(bytes::Bytes::from_owner(OwnedArrowBytes {
            backing: backing.clone(),
            _guard: Arc::clone(&self.cleanup),
            start,
            end,
        }))
    }

    /// Return named SHM handoff metadata for a verified non-empty subslice, or `None` for
    /// anonymous, `Bytes`-backed, attached, empty, already-handed-off, or released cursors.
    pub(crate) fn shm_handoff(
        &self,
        buf_ptr: *const u8,
        buf_len: usize,
    ) -> Option<ArrowShmHandoff> {
        if buf_len == 0
            || self.cleanup.attached_by_name
            || !self.cleanup.is_active()
            || !self.cleanup.is_named()
        {
            return None;
        }
        #[cfg(windows)]
        if !vertebra_core::shm::is_windows_temp_vtb_path(&self.shm_name) {
            return None;
        }
        let (_backing, start, end) = self.resolve_slice_coords(buf_ptr, buf_len)?;
        Some(ArrowShmHandoff {
            shm_name: self.shm_name.clone(),
            payload_offset: start as u64,
            payload_len: (end - start) as u64,
            guard: Arc::clone(&self.cleanup),
        })
    }

    pub fn write_ipc_to_shm(
        py: Python<'_>,
        shm_name: &str,
        payload: &[u8],
        row_count: usize,
    ) -> PyResult<Self> {
        let (norm_name, len, region) = py
            .detach(|| write_shm_arrow_region(shm_name, payload))
            .map_err(|err| {
                if vertebra_db::arrow_shm::is_shm_permission_error(&err) {
                    pyo3::exceptions::PyPermissionError::new_err(err)
                } else {
                    PyRuntimeError::new_err(err)
                }
            })?;
        let cleanup = Arc::new(ArrowCursorReleaseGuard::owned(
            norm_name.clone(),
            ArrowBacking::Region(region),
        ));
        Ok(Self {
            shm_name: norm_name,
            byte_len: len,
            row_count,
            columns_cache: None,
            cleanup,
            validated: Arc::new(AtomicBool::new(false)),
        })
    }

    fn ipc_reader(&self, py: Python<'_>) -> PyResult<GuardedIpcReader> {
        let carrier = self.resolve_arrow_backing()?;
        let skip_frame_scan = self.validated.load(Ordering::Acquire);
        let validated_flag =
            (!skip_frame_scan && self.backing().is_some()).then(|| Arc::clone(&self.validated));
        py.detach(move || open_lazy_arrow_ipc_stream(carrier, skip_frame_scan, validated_flag))
            .map_err(PyValueError::new_err)
    }

    fn encode_wire(&self, py: Python<'_>, format: WireOutputFormat) -> PyResult<bytes::Bytes> {
        let reader = self.ipc_reader(py)?;
        py.detach(move || super::arrow_wire::encode(reader, format))
            .map(bytes::Bytes::from)
            .map_err(PyValueError::new_err)
    }

    fn resolve_arrow_backing(&self) -> PyResult<OwnedArrowIpcSlice> {
        if self.is_released() {
            return Err(PyValueError::new_err("ArrowCursor has been released"));
        }
        if let Some(backing) = self.backing() {
            return OwnedArrowIpcSlice::try_new(backing.clone(), self.byte_len)
                .map_err(PyValueError::new_err);
        }
        let end = checked_arrow_frame_end(self.byte_len)
            .ok_or_else(|| PyValueError::new_err("ArrowCursor byte_len overflow"))?;
        if self.shm_name.is_empty() {
            return Err(PyValueError::new_err(
                "ArrowCursor has no shared-memory backing",
            ));
        }
        let (region, header_len) =
            open_shm_arrow_region(&self.shm_name).map_err(PyValueError::new_err)?;
        let required = checked_arrow_frame_end(header_len)
            .ok_or_else(|| PyValueError::new_err("ArrowCursor byte_len overflow"))?;
        if region.len() < required || region.len() < end {
            return Err(PyValueError::new_err(
                "ArrowCursor ShmRegion smaller than declared byte_len",
            ));
        }
        OwnedArrowIpcSlice::try_new(ArrowBacking::Region(region), self.byte_len)
            .map_err(PyValueError::new_err)
    }
}

#[pymethods]
impl ArrowCursor {
    #[new]
    #[pyo3(signature = (shm_name, byte_len, row_count=0))]
    pub fn new(shm_name: String, byte_len: usize, row_count: usize) -> PyResult<Self> {
        let required = checked_arrow_frame_end(byte_len)
            .ok_or_else(|| PyValueError::new_err("ArrowCursor byte_len overflow"))?;
        let norm_name = normalize_optional_shm_name(Some(shm_name));
        let backing = if norm_name.is_empty() {
            None
        } else {
            open_shm_arrow_region(&norm_name)
                .ok()
                .filter(|(r, _)| r.len() >= required)
                .map(|(r, _)| ArrowBacking::Region(r))
        };
        let cleanup = Arc::new(ArrowCursorReleaseGuard::attached(
            norm_name.clone(),
            backing,
        ));
        Ok(Self {
            shm_name: norm_name,
            byte_len,
            row_count,
            columns_cache: None,
            cleanup,
            validated: Arc::new(AtomicBool::new(false)),
        })
    }

    #[staticmethod]
    pub fn from_ipc_bytes(py: Python<'_>, payload: &Bound<'_, PyAny>) -> PyResult<Self> {
        let bytes = extract_ipc_buffer_arc(py, payload)?;
        if bytes.len() > isize::MAX as usize {
            return Err(PyValueError::new_err("ArrowCursor byte_len overflow"));
        }
        let byte_len = bytes.len();
        let bytes_for_scan = Arc::clone(&bytes);
        let (row_count, columns) = py
            .detach(move || validate_and_summarize_ipc_bytes(bytes_for_scan))
            .map_err(PyValueError::new_err)?;
        let cleanup = Arc::new(ArrowCursorReleaseGuard::owned(
            String::new(),
            ArrowBacking::Bytes(bytes),
        ));
        Ok(Self {
            shm_name: String::new(),
            byte_len,
            row_count,
            columns_cache: Some(columns),
            cleanup,
            validated: Arc::new(AtomicBool::new(true)),
        })
    }

    #[getter]
    pub fn columns(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        if self.is_released() {
            return Err(PyValueError::new_err("ArrowCursor has been released"));
        }
        if let Some(ref cols) = self.columns_cache {
            return Ok(cols.to_vec());
        }
        let carrier = self.resolve_arrow_backing()?;
        py.detach(move || -> Result<Vec<String>, String> {
            let schema = parse_ipc_schema_only(carrier.as_ref())?;
            Ok(schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>())
        })
        .map_err(PyValueError::new_err)
    }

    #[staticmethod]
    #[pyo3(name = "write_ipc_to_shm", signature = (shm_name, payload, row_count=0))]
    fn write_ipc_buffer(
        py: Python<'_>,
        shm_name: &str,
        payload: &Bound<'_, PyAny>,
        row_count: usize,
    ) -> PyResult<Self> {
        if let Ok(bytes) = payload.cast_exact::<PyBytes>() {
            return Self::write_ipc_to_shm(py, shm_name, bytes.as_bytes(), row_count);
        }
        let view = if let Ok(mv) = payload.cast::<PyMemoryView>() {
            mv.clone()
        } else {
            PyMemoryView::from(payload)?
        };
        if !view
            .getattr(pyo3::intern!(py, "c_contiguous"))?
            .is_truthy()?
        {
            return Err(PyBufferError::new_err(
                "Arrow IPC requires a C-contiguous buffer",
            ));
        }
        let bytes = view.call_method1(pyo3::intern!(py, "cast"), ("B",))?;
        let buffer = PyBuffer::<u8>::get(&bytes)?;
        let owner = view.getattr(pyo3::intern!(py, "obj"))?;
        if buffer.readonly()
            && (owner.is_exact_instance_of::<PyBytes>() || owner.is_exact_instance_of::<Self>())
        {
            let data = if buffer.len_bytes() == 0 {
                &[]
            } else {
                // SAFETY: `buffer` is C-contiguous with non-zero length and pins an exact
                // immutable `bytes` object (excluding subclasses that override `__buffer__`) or
                // a native `ArrowCursor` backing across the detached write.
                unsafe {
                    std::slice::from_raw_parts(buffer.buf_ptr().cast::<u8>(), buffer.len_bytes())
                }
            };
            return Self::write_ipc_to_shm(py, shm_name, data, row_count);
        }
        let snapshot = copy_pybuffer_to_vec(py, &bytes, &buffer)?;
        drop(buffer);
        Self::write_ipc_to_shm(py, shm_name, &snapshot, row_count)
    }

    #[staticmethod]
    pub fn _allocate_shm_capsule<'py>(
        py: Python<'py>,
        shm_name: &str,
        payload: &[u8],
    ) -> PyResult<(String, usize, Bound<'py, PyAny>)> {
        let (norm_name, len, region) = py
            .detach(|| write_shm_arrow_region_unregistered(shm_name, payload))
            .map_err(PyRuntimeError::new_err)?;
        let capsule = wrap_shm_region_capsule(py, region)?;
        Ok((norm_name, len, capsule))
    }

    #[staticmethod]
    #[pyo3(signature = (shm_name, byte_len, row_count, capsule))]
    pub fn _from_shm_capsule(
        py: Python<'_>,
        shm_name: Option<String>,
        byte_len: usize,
        row_count: usize,
        capsule: &Bound<'_, PyAny>,
    ) -> PyResult<Self> {
        if byte_len > MAX_ARROW_CURSOR_BYTE_LEN {
            return Err(PyValueError::new_err("ArrowCursor byte_len overflow"));
        }
        let required = ShmArrowFrameHeader::SIZE
            .checked_add(byte_len)
            .ok_or_else(|| PyValueError::new_err("ArrowCursor byte_len overflow"))?;

        // SAFETY: `capsule.as_ptr()` is a valid borrowed `PyObject*` and `SHM_CAPSULE_NAME` is a
        // static NUL-terminated C string; CPython checks exact `PyCapsule` type and name.
        let raw = unsafe { ffi::PyCapsule_GetPointer(capsule.as_ptr(), SHM_CAPSULE_NAME.as_ptr()) }
            .cast::<ShmCapsule>();
        if raw.is_null() {
            return Err(PyErr::fetch(py));
        }

        // SAFETY: `raw` points to a valid `#[repr(C)]` `ShmCapsule` kept alive by `capsule`;
        // shared immutable access avoids aliasing UB under concurrent free-threaded calls.
        let cap_ref: &ShmCapsule = unsafe { &*(raw as *const ShmCapsule) };
        if cap_ref.ptr.is_null() {
            return Err(PyValueError::new_err("ShmCapsule mapping pointer is null"));
        }
        if cap_ref.len < required {
            return Err(PyValueError::new_err(
                "ShmCapsule mapping smaller than declared VTBARROW frame length",
            ));
        }

        let ctx = cap_ref.ctx.swap(core::ptr::null_mut(), Ordering::AcqRel);
        if ctx.is_null() {
            return Err(PyValueError::new_err("ShmCapsule already consumed"));
        }

        let norm_name = normalize_optional_shm_name(shm_name);
        let cleanup = Arc::new(ArrowCursorReleaseGuard::owned(
            norm_name.clone(),
            ArrowBacking::Capsule(Arc::new(CapsuleBacking {
                ptr: cap_ref.ptr,
                len: cap_ref.len,
                ctx,
                drop_fn: cap_ref.drop_fn,
                unlink_fn: cap_ref.unlink_fn,
                disarm_unlink_fn: cap_ref.disarm_unlink_fn,
                rearm_unlink_fn: cap_ref.rearm_unlink_fn,
                is_named: cap_ref.is_named != 0,
            })),
        ));
        Ok(Self {
            shm_name: norm_name,
            byte_len,
            row_count,
            columns_cache: None,
            cleanup,
            validated: Arc::new(AtomicBool::new(false)),
        })
    }

    #[staticmethod]
    pub fn read_ipc_from_shm<'py>(
        py: Python<'py>,
        shm_name: &str,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let payload = py
            .detach(|| read_shm_arrow_frame(shm_name))
            .map_err(PyRuntimeError::new_err)?;
        Ok(PyBytes::new(py, &payload))
    }

    pub fn read_bytes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        if self.is_released() {
            return Err(PyValueError::new_err("ArrowCursor has been released"));
        }
        if let Some(backing) = self.backing() {
            let (start, end) = backing
                .checked_bounds(self.byte_len)
                .ok_or_else(|| PyValueError::new_err("ArrowCursor byte_len overflow"))?;
            let (ptr, len) = backing.as_const_ptr_and_len();
            if !ptr.is_null() && len >= end {
                return PyBytes::new_with(py, end - start, |buf| {
                    let carrier = OwnedArrowIpcSlice {
                        backing: backing.clone(),
                        start,
                        end,
                    };
                    buf.copy_from_slice(carrier.as_ref());
                    Ok(())
                });
            }
        }
        if self.shm_name.is_empty() {
            return Err(PyValueError::new_err(
                "ArrowCursor has no shared-memory backing",
            ));
        }
        let _ = checked_arrow_frame_end(self.byte_len)
            .ok_or_else(|| PyValueError::new_err("ArrowCursor byte_len overflow"))?;
        Self::read_ipc_from_shm(py, &self.shm_name)
    }

    pub fn buffer_view<'py>(slf: Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let py = slf.py();
        // SAFETY: `slf.as_ptr()` is a valid borrowed `PyObject*` implementing the buffer protocol.
        let ptr = unsafe { ffi::PyMemoryView_FromObject(slf.as_ptr()) };
        if ptr.is_null() {
            return Err(PyErr::fetch(py));
        }
        // SAFETY: `ptr` is a non-null owned `PyObject*` returned by `PyMemoryView_FromObject`.
        Ok(unsafe { Bound::from_owned_ptr(py, ptr) })
    }

    pub fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        let carrier = self.resolve_arrow_backing()?;
        let ffi_schema = py
            .detach(move || {
                let schema = parse_ipc_schema_only(carrier.as_ref())?;
                FFI_ArrowSchema::try_from(schema.as_ref())
                    .map_err(|e| format!("failed to export FFI_ArrowSchema: {e}"))
            })
            .map_err(PyValueError::new_err)?;
        PyCapsule::new_with_value(py, ffi_schema, ARROW_SCHEMA_CAPSULE_NAME)
    }

    #[pyo3(signature = (requested_schema=None))]
    pub fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let requested_ffi_schema = if let Some(req) = requested_schema {
            let cap = req.cast::<PyCapsule>().map_err(|_| {
                PyValueError::new_err("requested_schema must be an arrow_schema PyCapsule")
            })?;
            let ptr = cap
                .pointer_checked(Some(ARROW_SCHEMA_CAPSULE_NAME))
                .map_err(|_| {
                    PyValueError::new_err("requested_schema PyCapsule must be named arrow_schema")
                })?;
            // SAFETY: `pointer_checked` verified the `arrow_schema` capsule name and a
            // non-null `FFI_ArrowSchema*` kept alive by `cap` for this call.
            let ffi_schema = unsafe { &*ptr.as_ptr().cast::<FFI_ArrowSchema>() };
            if ffi_schema.release().is_none() {
                return Err(PyValueError::new_err(
                    "requested_schema arrow_schema PyCapsule has already been released",
                ));
            }
            Some(ffi_schema)
        } else {
            None
        };

        let carrier = self.resolve_arrow_backing()?;
        let skip_frame_scan = self.validated.load(Ordering::Acquire);
        let validated_flag =
            (!skip_frame_scan && self.backing().is_some()).then(|| Arc::clone(&self.validated));
        let batch_reader = py
            .detach(move || open_lazy_arrow_ipc_stream(carrier, skip_frame_scan, validated_flag))
            .map_err(PyValueError::new_err)?;

        if let Some(ffi_schema) = requested_ffi_schema {
            let stream_schema = batch_reader.schema();
            let requested = try_decode_requested_schema(ffi_schema).map_err(|e| {
                PyValueError::new_err(format!("invalid requested_schema FFI_ArrowSchema: {e}"))
            })?;
            if *stream_schema != requested {
                return Err(PyNotImplementedError::new_err(
                    "ArrowCursor.__arrow_c_stream__ does not support schema casting",
                ));
            }
        }

        let ffi_stream = FFI_ArrowArrayStream::new(Box::new(batch_reader));
        PyCapsule::new_with_value(py, ffi_stream, ARROW_ARRAY_STREAM_CAPSULE_NAME)
    }

    pub fn to_pyarrow<'py>(slf: Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let py = slf.py();
        let this = slf.get();
        if this.is_released() {
            return Err(PyValueError::new_err("ArrowCursor has been released"));
        }
        let pa = py.import(pyo3::intern!(py, "pyarrow"))?;
        let pa_buf = if let Some(backing) = this.backing() {
            let (start, end) = backing
                .checked_bounds(this.byte_len)
                .ok_or_else(|| PyBufferError::new_err("ArrowCursor byte_len overflow"))?;
            let (base_ptr, region_len) = backing.as_const_ptr_and_len();
            if base_ptr.is_null() || region_len < end {
                return Err(PyBufferError::new_err(
                    "ArrowCursor ShmRegion smaller than declared byte_len",
                ));
            }
            // SAFETY: `base_ptr` is non-null with `start <= end <= region_len` and
            // `end <= isize::MAX`; `base=slf` pins `this.backing` inside PyArrow's foreign buffer.
            let payload_ptr = unsafe { base_ptr.add(start) };
            let kwargs = PyDict::new(py);
            kwargs.set_item(pyo3::intern!(py, "base"), &slf)?;
            pa.call_method(
                pyo3::intern!(py, "foreign_buffer"),
                (payload_ptr as usize, this.byte_len),
                Some(&kwargs),
            )?
        } else {
            let mv = Self::buffer_view(slf)?;
            pa.call_method1(pyo3::intern!(py, "py_buffer"), (mv,))?
        };
        let reader = pa
            .getattr(pyo3::intern!(py, "ipc"))?
            .call_method1(pyo3::intern!(py, "open_stream"), (pa_buf,))?;
        reader.call_method0(pyo3::intern!(py, "read_all"))
    }

    pub fn to_arrow_table<'py>(slf: Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        Self::to_pyarrow(slf)
    }

    pub fn to_polars<'py>(slf: Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let py = slf.py();
        if slf.get().is_released() {
            return Err(PyValueError::new_err("ArrowCursor has been released"));
        }
        let pl = py.import(pyo3::intern!(py, "polars"))?;
        let out = pl.call_method1(pyo3::intern!(py, "from_arrow"), (slf,))?;
        if let Ok(series_cls) = pl.getattr(pyo3::intern!(py, "Series"))
            && out.is_instance(&series_cls)?
        {
            return out
                .getattr(pyo3::intern!(py, "struct"))?
                .call_method0(pyo3::intern!(py, "unnest"));
        }
        Ok(out)
    }

    pub fn to_pylist<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let mut reader = self.ipc_reader(py)?;
        let col_keys: Vec<Bound<'py, PyString>> = reader
            .schema()
            .fields()
            .iter()
            .map(|f| PyString::new(py, f.name()))
            .collect();
        let mut rows: Vec<Bound<'py, PyDict>> = Vec::with_capacity(self.row_count.min(65_536));
        let mut helpers = PyArrowDecodeHelpers::new();
        let mut total_rows = 0usize;
        let mut processed_rows = 0usize;
        let mut batch_count = 0usize;
        let detach_next =
            !matches!(self.backing(), Some(ArrowBacking::Bytes(_))) && self.byte_len > 65_536;
        loop {
            if batch_count > 0 && (batch_count & PYLIST_BATCH_SIGNAL_CHECK_MASK) == 0 {
                py.check_signals()?;
            }
            batch_count += 1;
            let next_res = if detach_next {
                py.detach(|| reader.next())
            } else {
                reader.next()
            };
            let Some(batch_res) = next_res else {
                break;
            };
            let batch = batch_res
                .map_err(|e| PyValueError::new_err(format!("corrupt Arrow IPC batch: {e}")))?;
            total_rows = total_rows
                .checked_add(batch.num_rows())
                .filter(|&count| count <= MAX_PYLIST_ROWS)
                .ok_or_else(|| {
                    PyValueError::new_err(format!(
                        "ArrowCursor.to_pylist row count exceeds maximum Python list size ({MAX_PYLIST_ROWS})"
                    ))
                })?;
            append_record_batch_to_pylist(
                py,
                &batch,
                &col_keys,
                &mut helpers,
                &mut rows,
                &mut processed_rows,
            )?;
        }
        pylist_from_vec(py, rows)
    }

    #[pyo3(signature = (status=200))]
    fn to_json_buffer(&self, py: Python<'_>, status: i64) -> PyResult<RawJsonResponse> {
        let status = raw_status(status)?;
        let payload = self.encode_wire(py, WireOutputFormat::JsonBytes)?;
        Ok(RawJsonResponse::from_bytes(payload, status, Vec::new()))
    }

    #[pyo3(signature = (status=200))]
    fn to_msgpack_buffer(&self, py: Python<'_>, status: i64) -> PyResult<RawMsgPackResponse> {
        let status = raw_status(status)?;
        let payload = self.encode_wire(py, WireOutputFormat::MsgPackBytes)?;
        Ok(RawMsgPackResponse::from_bytes(payload, status, Vec::new()))
    }

    fn to_structs<'py>(
        &self,
        py: Python<'py>,
        schema_type: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyList>> {
        let mut reader = self.ipc_reader(py)?;
        let schema = reader.schema();
        let names = PyTuple::new(py, schema.fields().iter().map(|field| field.name()))?;
        let mut helpers = PyArrowDecodeHelpers::new();
        let mut hydrator: Option<RowVectorcallHydrator<'py>> = None;
        let mut rows: Vec<Bound<'py, PyAny>> = Vec::new();
        let mut processed_rows = 0usize;
        let detach_next =
            !matches!(self.backing(), Some(ArrowBacking::Bytes(_))) && self.byte_len > 65_536;
        while let Some(batch) = if detach_next {
            py.detach(|| reader.next())
        } else {
            reader.next()
        } {
            let batch = batch.map_err(|err| PyValueError::new_err(err.to_string()))?;
            let hydrator = match hydrator {
                Some(ref mut h) => h,
                None => hydrator.insert(RowVectorcallHydrator::new(py, schema_type, &names)?),
            };
            if processed_rows
                .checked_add(batch.num_rows())
                .is_none_or(|total| total > MAX_PYLIST_ROWS)
            {
                return Err(PyValueError::new_err(
                    "Arrow result exceeds maximum Python list size",
                ));
            }
            append_record_batch_to_structs(
                py,
                &batch,
                hydrator,
                &mut helpers,
                &mut rows,
                &mut processed_rows,
            )?;
        }
        if rows.is_empty() {
            return Ok(PyList::empty(py));
        }
        pylist_from_vec(py, rows)
    }

    pub fn release(&self, py: Python<'_>) -> bool {
        let cleanup = Arc::clone(&self.cleanup);
        py.detach(move || cleanup.release())
    }

    pub fn close(&self, py: Python<'_>) -> bool {
        self.release(py)
    }

    pub fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (exc_type=None, exc_val=None, exc_tb=None))]
    pub fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) {
        let _ = (exc_type, exc_val, exc_tb);
        let _ = self.release(py);
    }

    // SAFETY: Called by CPython's buffer protocol with the GIL attached (`slf` is a live
    // `ArrowCursor`, `view` is checked non-null). `PyBuffer_FillInfo` sets `(*view).obj` to an
    // incremented owning reference to `slf`, pinning `this.backing` (`Arc<ShmRegion>`,
    // `Arc<CapsuleBacking>`, or `Arc<[u8]>`) for the lifetime of any exported `memoryview`.
    unsafe fn __getbuffer__(
        slf: Bound<'_, Self>,
        view: *mut ffi::Py_buffer,
        flags: c_int,
    ) -> PyResult<()> {
        let py = slf.py();
        if view.is_null() {
            return Err(PyBufferError::new_err("Py_buffer pointer is null"));
        }
        if (flags & ffi::PyBUF_WRITABLE) == ffi::PyBUF_WRITABLE {
            return Err(PyBufferError::new_err("ArrowCursor buffer is read-only"));
        }
        let this = slf.get();
        if this.is_released() {
            return Err(PyBufferError::new_err("ArrowCursor has been released"));
        }
        let Some(backing) = this.backing() else {
            return Err(PyBufferError::new_err(
                "ArrowCursor has no anchored ShmRegion",
            ));
        };
        let Some((start, end)) = backing.checked_bounds(this.byte_len) else {
            return Err(PyBufferError::new_err("ArrowCursor byte_len overflow"));
        };
        let (base_ptr, region_len) = backing.as_const_ptr_and_len();
        if base_ptr.is_null() || region_len < end {
            return Err(PyBufferError::new_err(
                "ArrowCursor ShmRegion smaller than declared byte_len",
            ));
        }
        // SAFETY: `base_ptr` is non-null with `start <= end <= region_len` and
        // `end <= isize::MAX as usize`, `view` is a valid non-null `Py_buffer*`, `readonly` is `1`,
        // and `slf.as_ptr()` is a borrowed reference whose refcount `PyBuffer_FillInfo` increments
        // to keep `this.backing` alive until the exported buffer is released.
        let ret = unsafe {
            let ptr = base_ptr.add(start).cast_mut().cast::<c_void>();
            ffi::PyBuffer_FillInfo(
                view,
                slf.as_ptr(),
                ptr,
                this.byte_len as ffi::Py_ssize_t,
                1,
                flags,
            )
        };
        if ret == -1 {
            return Err(PyErr::fetch(py));
        }
        Ok(())
    }

    // SAFETY: Paired PEP 3118 release hook invoked by CPython on `PyBuffer_Release`; `ArrowCursor`
    // allocates no per-view state and `(*view).obj` drop releases the pinned exporter reference.
    unsafe fn __releasebuffer__(&self, _view: *mut ffi::Py_buffer) {}
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_ipc::writer::StreamWriter;
    use pyo3::exceptions::PyTypeError;

    use super::*;

    fn sample_ipc_bytes(batches: &[RecordBatch]) -> Vec<u8> {
        let mut buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut buf, &batches[0].schema()).unwrap();
            for batch in batches {
                writer.write(batch).unwrap();
            }
            writer.finish().unwrap();
        }
        buf
    }

    #[test]
    fn extract_ipc_buffer_and_write_ipc_honor_bytes_subclass_buffer_protocol() {
        Python::attach(|py| {
            let batch = RecordBatch::try_from_iter(vec![(
                "id",
                Arc::new(Int64Array::from(vec![42])) as ArrayRef,
            )])
            .unwrap();
            let ipc = sample_ipc_bytes(&[batch]);
            let locals = PyDict::new(py);
            locals.set_item("ipc", PyBytes::new(py, &ipc)).unwrap();
            py.run(
                c"
class CustomBytes(bytes):
    def __new__(cls, raw, backing):
        obj = super().__new__(cls, raw)
        obj._backing = backing
        return obj
    def __buffer__(self, flags):
        return memoryview(self._backing).toreadonly()

backing = bytearray(ipc)
sub = CustomBytes(b'ignored', backing)
",
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            let sub = locals.get_item("sub").unwrap().unwrap();
            let backing = locals.get_item("backing").unwrap().unwrap();

            let extracted = extract_ipc_buffer_arc(py, &sub).unwrap();
            assert_eq!(&*extracted, ipc.as_slice());

            crate::transport::with_buffer_slice(py, &sub, |slice| {
                backing.set_item(0, 0x00)?;
                assert_eq!(slice, ipc.as_slice());
                Ok(())
            })
            .unwrap();
            backing.set_item(0, ipc[0]).unwrap();

            let shm_name = format!("/vtb-cur-sub-{}", std::process::id());
            let cursor = ArrowCursor::write_ipc_buffer(py, &shm_name, &sub, 1).unwrap();
            let rows = cursor
                .to_structs(py, py.get_type::<PyDict>().as_any())
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows.get_item(0)
                    .unwrap()
                    .get_item("id")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                42
            );
            cursor.release(py);
        });
    }

    #[test]
    fn to_structs_hydrates_multi_batch_structs_tuples_and_rejects_duplicate_columns() {
        Python::attach(|py| {
            let b1 = RecordBatch::try_from_iter(vec![
                ("c", Arc::new(Int64Array::from(vec![7])) as ArrayRef),
                ("a", Arc::new(StringArray::from(vec!["x"])) as ArrayRef),
            ])
            .unwrap();
            let b2 = RecordBatch::try_from_iter(vec![
                ("c", Arc::new(Int64Array::from(vec![9])) as ArrayRef),
                ("a", Arc::new(StringArray::from(vec!["y"])) as ArrayRef),
            ])
            .unwrap();
            let ipc = sample_ipc_bytes(&[b1, b2]);
            let cursor = ArrowCursor::from_ipc_bytes(py, PyBytes::new(py, &ipc).as_any()).unwrap();

            let locals = PyDict::new(py);
            py.run(
                c"
import msgspec

class Item(msgspec.Struct):
    a: str
    b: int = 2
    c: int = 3

class Named(msgspec.Struct, kw_only=True):
    a: str
    c: int
",
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            let item_cls = locals.get_item("Item").unwrap().unwrap();
            let named_cls = locals.get_item("Named").unwrap().unwrap();
            let items = cursor.to_structs(py, &item_cls).unwrap();
            let named = cursor.to_structs(py, &named_cls).unwrap();
            let tuples = cursor
                .to_structs(py, py.get_type::<PyTuple>().as_any())
                .unwrap();
            locals.set_item("items", items).unwrap();
            locals.set_item("named", named).unwrap();
            locals.set_item("tuples", tuples).unwrap();
            py.run(
                c"
assert items == [Item('x', 2, 7), Item('y', 2, 9)]
assert named == [Named(a='x', c=7), Named(a='y', c=9)]
assert tuples == [(7, 'x'), (9, 'y')]
",
                Some(&locals),
                Some(&locals),
            )
            .unwrap();

            let dup = RecordBatch::try_from_iter(vec![
                ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
                ("id", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
            ])
            .unwrap();
            let dup_ipc = sample_ipc_bytes(&[dup]);
            let dup_cursor =
                ArrowCursor::from_ipc_bytes(py, PyBytes::new(py, &dup_ipc).as_any()).unwrap();
            let err = dup_cursor
                .to_structs(py, py.get_type::<PyDict>().as_any())
                .unwrap_err();
            assert!(err.is_instance_of::<PyTypeError>(py));
        });
    }

    #[cfg(unix)]
    #[test]
    fn disarm_unlink_prevents_cleanup_for_region_and_capsule_backings() {
        let payload = b"VTBARROW-test-payload-0123456789";
        let frame_len = ShmArrowFrameHeader::SIZE + payload.len();
        let pid = std::process::id();

        let make_vtbarrow_file = |tag: &str| -> (String, Arc<ShmRegion>) {
            let path = format!("/tmp/vtb-cur-{tag}-{pid}");
            let _ = vertebra_core::shm::shm_unlink_named(&path);
            let mut region = ShmRegion::create_file_backed(&path, frame_len).unwrap();
            let hdr = ShmArrowFrameHeader {
                magic: *vertebra_db::arrow_shm::SHM_ARROW_MAGIC,
                byte_len: payload.len() as u64,
            }
            .to_bytes();
            // SAFETY: `region` is exclusively owned during test initialization.
            unsafe {
                let s = region.as_mut_slice();
                s[..ShmArrowFrameHeader::SIZE].copy_from_slice(&hdr);
                s[ShmArrowFrameHeader::SIZE..frame_len].copy_from_slice(payload);
            }
            (path, Arc::new(region))
        };

        Python::attach(|py| {
            // 1. Named Region backing: one-shot claim, commit, duplicate claim rejection
            let (reg_path, reg_arc) = make_vtbarrow_file("reg");
            let cursor = ArrowCursor::from_shm_region(
                reg_path.clone(),
                payload.len(),
                1,
                Arc::clone(&reg_arc),
            );
            // SAFETY: `reg_arc` maps at least `frame_len` bytes.
            let payload_ptr = unsafe { reg_arc.as_ptr().add(ShmArrowFrameHeader::SIZE) };
            let handoff = cursor
                .shm_handoff(payload_ptr.cast_const(), payload.len())
                .expect("named Region must produce handoff");
            let dup_handoff = cursor
                .shm_handoff(payload_ptr.cast_const(), payload.len())
                .expect("second handoff before claim still attaches");
            assert_eq!(handoff.shm_name, reg_path);
            assert_eq!(handoff.payload_offset, ShmArrowFrameHeader::SIZE as u64);
            assert_eq!(handoff.payload_len, payload.len() as u64);
            assert!(handoff.try_claim_handoff());
            assert!(
                !dup_handoff.try_claim_handoff(),
                "duplicate handoff claim must fail"
            );
            assert!(
                cursor
                    .shm_handoff(payload_ptr.cast_const(), payload.len())
                    .is_none(),
                "shm_handoff must return None while handing off"
            );
            handoff.commit_handoff();
            assert!(
                cursor
                    .shm_handoff(payload_ptr.cast_const(), payload.len())
                    .is_none(),
                "shm_handoff must return None after commit"
            );
            assert!(!cursor.release(py));
            drop(dup_handoff);
            drop(handoff);
            drop(cursor);
            drop(reg_arc);
            assert!(
                std::path::Path::new(&reg_path).exists(),
                "committed Region file must remain openable after cursor release and drop"
            );
            vertebra_core::shm::shm_unlink_named(&reg_path).unwrap();

            // 2. Abort & deferred release during STATE_HANDING_OFF
            let (abort_path, abort_arc) = make_vtbarrow_file("abort");
            let abort_cursor = ArrowCursor::from_shm_region(
                abort_path.clone(),
                payload.len(),
                1,
                Arc::clone(&abort_arc),
            );
            // SAFETY: `abort_arc` maps at least `frame_len` bytes.
            let abort_ptr = unsafe { abort_arc.as_ptr().add(ShmArrowFrameHeader::SIZE) };
            let abort_handoff = abort_cursor
                .shm_handoff(abort_ptr.cast_const(), payload.len())
                .expect("named Region must produce handoff");
            assert!(abort_handoff.try_claim_handoff());
            // Plain abort restores active state and unlink ownership
            abort_handoff.abort_handoff();
            assert!(std::path::Path::new(&abort_path).exists());
            assert!(abort_handoff.try_claim_handoff());
            // Concurrent release() during STATE_HANDING_OFF defers unlink until abort_handoff()
            assert!(!abort_cursor.release(py));
            assert!(std::path::Path::new(&abort_path).exists());
            abort_handoff.abort_handoff();
            assert!(
                !std::path::Path::new(&abort_path).exists(),
                "abort_handoff must perform deferred release cleanup"
            );
            assert!(!abort_handoff.try_claim_handoff());
            drop(abort_handoff);
            drop(abort_cursor);
            drop(abort_arc);

            // 3. Named Capsule backing: claim, abort (rearm), reclaim, commit
            let (cap_path, cap_arc) = make_vtbarrow_file("cap");
            let cap_payload_ptr =
                // SAFETY: `cap_arc` maps at least `frame_len` bytes.
                unsafe { cap_arc.as_ptr().add(ShmArrowFrameHeader::SIZE) };
            let py_cap = wrap_shm_region_capsule(py, cap_arc).unwrap();
            let cap_cursor = ArrowCursor::_from_shm_capsule(
                py,
                Some(cap_path.clone()),
                payload.len(),
                1,
                &py_cap,
            )
            .unwrap();
            let cap_handoff = cap_cursor
                .shm_handoff(cap_payload_ptr.cast_const(), payload.len())
                .expect("named Capsule must produce handoff");
            assert!(cap_handoff.try_claim_handoff());
            cap_handoff.abort_handoff();
            assert!(cap_handoff.try_claim_handoff());
            cap_handoff.commit_handoff();
            assert!(!cap_cursor.release(py));
            drop(cap_handoff);
            drop(cap_cursor);
            assert!(
                std::path::Path::new(&cap_path).exists(),
                "committed Capsule file must remain openable after cursor release and drop"
            );
            vertebra_core::shm::shm_unlink_named(&cap_path).unwrap();

            // 4. Attached cursor (`ArrowCursor::new`) never produces handoff and drop never unlinks
            let (att_path, att_owner_arc) = make_vtbarrow_file("att");
            let attached_cursor = ArrowCursor::new(att_path.clone(), payload.len(), 1).unwrap();
            // SAFETY: `att_owner_arc` maps at least `frame_len` bytes.
            let att_ptr = unsafe { att_owner_arc.as_ptr().add(ShmArrowFrameHeader::SIZE) };
            assert!(
                attached_cursor
                    .shm_handoff(att_ptr.cast_const(), payload.len())
                    .is_none(),
                "attached ArrowCursor must never produce named SHM handoff"
            );
            drop(attached_cursor);
            assert!(
                std::path::Path::new(&att_path).exists(),
                "dropping attached ArrowCursor must not unlink producer segment"
            );
            drop(att_owner_arc);
            assert!(!std::path::Path::new(&att_path).exists());

            // 5. Anonymous in-process Region produces no handoff
            let anon = Arc::new(ShmRegion::create_in_process(frame_len).unwrap());
            // SAFETY: `anon` maps at least `frame_len` bytes.
            let anon_ptr = unsafe { anon.as_ptr().add(ShmArrowFrameHeader::SIZE) };
            let anon_cursor =
                ArrowCursor::from_shm_region("/vtb-anon-only".to_owned(), payload.len(), 1, anon);
            assert!(
                anon_cursor
                    .shm_handoff(anon_ptr.cast_const(), payload.len())
                    .is_none(),
                "anonymous Region must not produce named SHM handoff"
            );
        });
    }
}
