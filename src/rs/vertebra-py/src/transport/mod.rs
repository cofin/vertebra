//! Vectorized batch FFI API and response submission.
//!
//! Connects Python workers to either:
//! - `BatchBridge` (in-process mode, default)
//! - `Transport::SharedMemory` (SHM mode, for forked workers)
//!
//! The transport mode is selected by the `mode` parameter of `init_transport()`.

mod capture;
mod stream;
mod submit;

pub use capture::TestResponseSink;
pub(crate) use stream::{StreamFramePart, closed_streams, submit_shm_stream_frames_detached};
pub use stream::{
    is_shm_transport, max_stream_frame_payload, set_stream_sink_py, stream_is_closed,
    stream_register_async, stream_unregister, stream_wait_credit, submit_stream_frame,
};
pub(crate) use submit::with_buffer_slice;
pub use submit::{ResponseSubmitter, submit_batch_raw};
#[cfg(test)]
pub(crate) use tests::lock_test_bridge;

use crate::request::RequestBatch;
use bytes::Bytes;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::cell::RefCell;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Condvar, Mutex, OnceLock};
use std::time::Duration;
use vertebra_core::bridge::{BatchBridge, ConsumerSlotGuard};
use vertebra_core::transport::Transport;

thread_local! {
    static CONSUMER_SLOT: RefCell<Option<ConsumerSlotGuard<'static>>> = const { RefCell::new(None) };
}

/// Global SHM transport, set once by `init_transport(mode="shm")`.
static SHM_TRANSPORT: OnceLock<Transport> = OnceLock::new();

const TRANSPORT_MODE_UNSET: u8 = 0;
const TRANSPORT_MODE_INPROCESS: u8 = 1;
const TRANSPORT_MODE_SHM: u8 = 2;

/// Cached transport mode set once by `init_transport` (`0 = Unset`, `1 = InProcess`, `2 = Shm`).
static TRANSPORT_MODE: AtomicU8 = AtomicU8::new(TRANSPORT_MODE_UNSET);
const SHM_LOCK_UNLOCKED: u8 = 0;
const SHM_LOCK_LOCKED: u8 = 1;
const SHM_LOCK_CONTENDED: u8 = 2;

/// Serializes multi-thread producer writes to the single-producer SHM response rings.
struct ShmResponseLock {
    state: AtomicU8,
    waiters: Mutex<usize>,
    cv: Condvar,
}

#[cfg(test)]
impl Default for ShmResponseLock {
    fn default() -> Self {
        Self {
            state: AtomicU8::new(SHM_LOCK_UNLOCKED),
            waiters: Mutex::new(0),
            cv: Condvar::new(),
        }
    }
}

static SHM_RESPONSE_LOCK: ShmResponseLock = ShmResponseLock {
    state: AtomicU8::new(SHM_LOCK_UNLOCKED),
    waiters: Mutex::new(0),
    cv: Condvar::new(),
};

struct ShmResponseGuard<'a>(&'a ShmResponseLock);

impl Drop for ShmResponseGuard<'_> {
    fn drop(&mut self) {
        if self.0.state.swap(SHM_LOCK_UNLOCKED, Ordering::Release) == SHM_LOCK_CONTENDED {
            let waiters = self
                .0
                .waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if *waiters != 0 {
                self.0.cv.notify_one();
            }
        }
    }
}

impl ShmResponseLock {
    #[inline]
    fn acquire(&self, py: Python<'_>) -> ShmResponseGuard<'_> {
        if self
            .state
            .compare_exchange(
                SHM_LOCK_UNLOCKED,
                SHM_LOCK_LOCKED,
                Ordering::Acquire,
                Ordering::Relaxed,
            )
            .is_ok()
        {
            return ShmResponseGuard(self);
        }
        py.detach(|| self.acquire_detached())
    }

    #[inline]
    fn acquire_detached(&self) -> ShmResponseGuard<'_> {
        if self
            .state
            .compare_exchange(
                SHM_LOCK_UNLOCKED,
                SHM_LOCK_LOCKED,
                Ordering::Acquire,
                Ordering::Relaxed,
            )
            .is_ok()
        {
            return ShmResponseGuard(self);
        }
        let mut waiters = self
            .waiters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            let target = if *waiters > 0 {
                SHM_LOCK_CONTENDED
            } else {
                SHM_LOCK_LOCKED
            };
            match self.state.compare_exchange(
                SHM_LOCK_UNLOCKED,
                target,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => return ShmResponseGuard(self),
                Err(SHM_LOCK_LOCKED) => {
                    if self
                        .state
                        .compare_exchange(
                            SHM_LOCK_LOCKED,
                            SHM_LOCK_CONTENDED,
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        )
                        .is_err()
                    {
                        continue;
                    }
                }
                Err(_) => {}
            }
            *waiters += 1;
            if self.state.load(Ordering::Acquire) == SHM_LOCK_CONTENDED {
                waiters = self
                    .cv
                    .wait(waiters)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
            *waiters -= 1;
        }
    }
}

/// Report whether `init_transport(mode="shm")` installed the SHM ring transport in this process.
#[inline]
pub(crate) fn shm_transport_initialized() -> bool {
    SHM_TRANSPORT.get().is_some()
}

/// Report whether the active transport mode is shared memory.
///
/// Fast-path returns immediately without touching process environment variables once
/// `init_transport` has pinned the mode. Falls back to `VERTEBRA_TRANSPORT_MODE` only
/// while the cached mode is unset.
#[inline]
pub(crate) fn transport_mode_is_shm() -> bool {
    if shm_transport_initialized() {
        return true;
    }
    match TRANSPORT_MODE.load(Ordering::Acquire) {
        TRANSPORT_MODE_SHM => true,
        TRANSPORT_MODE_INPROCESS => false,
        _ => std::env::var_os("VERTEBRA_TRANSPORT_MODE").is_some_and(|v| v == "shm"),
    }
}

#[cfg(test)]
pub(crate) fn set_transport_mode_for_test(mode: u8) -> u8 {
    TRANSPORT_MODE.swap(mode, Ordering::AcqRel)
}

/// Reset the cached transport mode back to unset so tests can exercise `VERTEBRA_TRANSPORT_MODE`
/// after an earlier test called `init_transport("inprocess")`.
#[pyfunction]
#[pyo3(name = "reset_transport_mode")]
pub fn reset_transport_mode() {
    TRANSPORT_MODE.store(TRANSPORT_MODE_UNSET, Ordering::Release);
}

/// Initialize the transport channel. Called once during worker startup.
///
/// # Modes
/// - `mode="inprocess"` (default): Uses the in-process `BatchBridge` (crossbeam channels).
/// - `mode="shm"`: Reads `VERTEBRA_*` env vars to reconstruct a `RingPair`
///   from inherited file descriptors. Used by forked worker processes.
#[pyfunction]
#[pyo3(name = "init_transport", signature = (mode="inprocess"))]
pub fn init_transport(mode: &str) -> PyResult<()> {
    match mode {
        "shm" => {
            #[cfg(any(unix, windows))]
            {
                use std::sync::Arc;
                use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

                let config = RingPairConfig::default();
                let ring_pair = RingPair::from_env(config).map_err(|e| {
                    PyRuntimeError::new_err(format!("failed to init SHM transport: {e}"))
                })?;

                let ring_pair = Arc::new(ring_pair);
                let transport = Transport::new_shared_memory(Arc::clone(&ring_pair));
                SHM_TRANSPORT
                    .set(transport)
                    .map_err(|_| PyRuntimeError::new_err("SHM transport already initialized"))?;
                TRANSPORT_MODE.store(TRANSPORT_MODE_SHM, Ordering::Release);
                closed_streams::start_shm_control_watcher(ring_pair);

                Ok(())
            }
            #[cfg(not(any(unix, windows)))]
            {
                Err(PyRuntimeError::new_err(
                    "SHM transport is not supported on this platform",
                ))
            }
        }
        _ => match BatchBridge::init(1) {
            Ok(()) | Err("bridge already initialized") => {
                TRANSPORT_MODE.store(TRANSPORT_MODE_INPROCESS, Ordering::Release);
                Ok(())
            }
            Err(e) => Err(PyRuntimeError::new_err(e.to_string())),
        },
    }
}

/// Fetch the next batch of requests as a vectorized object. GIL released.
#[pyfunction]
#[pyo3(name = "get_batch", signature = (timeout_ms=100))]
pub fn get_batch(py: Python<'_>, timeout_ms: u64) -> PyResult<Option<RequestBatch>> {
    // SHM path: poll from SPSC ring
    if let Some(transport) = SHM_TRANSPORT.get() {
        if let Some(s) = transport.poll_batch_async() {
            return Ok(Some(RequestBatch::new(s)));
        }
        let snapshot = py.detach(|| transport.poll_batch(Duration::from_millis(timeout_ms)));
        return Ok(snapshot.map(RequestBatch::new));
    }

    // In-process path: poll from BatchBridge
    let bridge = BatchBridge::get().ok_or_else(|| {
        PyRuntimeError::new_err("transport not initialized; call init_transport() first")
    })?;

    if let Some(s) = bridge.try_poll_batch() {
        return Ok(Some(RequestBatch::new(s)));
    }

    let snapshot = py.detach(|| bridge.poll_batch(Duration::from_millis(timeout_ms)));
    Ok(snapshot.map(RequestBatch::new))
}

/// Get the request notification FD for asyncio `loop.add_reader()`.
///
/// Available in SHM mode and per-consumer Embedded mode on Unix (each calling thread claims
/// its own `BatchBridge` wakeup entry and releases it on thread exit). Returns `-1` when
/// entries are exhausted, during TLS teardown, or on unsupported platforms.
#[pyfunction]
#[pyo3(name = "get_request_notify_fd")]
pub fn get_request_notify_fd() -> i32 {
    #[cfg(unix)]
    {
        if let Some(transport) = SHM_TRANSPORT.get()
            && let vertebra_core::transport::Backend::SharedMemory(rp) = transport.backend()
        {
            return rp.request_notifier.as_raw_fd();
        }
        let existing = CONSUMER_SLOT
            .try_with(|cell| {
                cell.try_borrow()
                    .ok()
                    .and_then(|guard| guard.as_ref().map(ConsumerSlotGuard::notify_fd))
            })
            .unwrap_or(None);
        if let Some(fd) = existing {
            return fd;
        }
        if let Some(bridge) = BatchBridge::get()
            && let Some(guard) = bridge.claim_consumer_slot()
        {
            let fd = guard.notify_fd();
            let stored = CONSUMER_SLOT
                .try_with(|cell| {
                    if let Ok(mut slot) = cell.try_borrow_mut() {
                        *slot = Some(guard);
                        true
                    } else {
                        false
                    }
                })
                .unwrap_or(false);
            if stored {
                return fd;
            }
        }
    }
    -1
}

#[pyfunction]
#[pyo3(name = "clear_request_notification")]
pub fn clear_request_notification() -> PyResult<()> {
    if let Some(transport) = SHM_TRANSPORT.get() {
        transport
            .clear_request()
            .map_err(|e| PyRuntimeError::new_err(format!("clear failed: {e}")))?;
        return Ok(());
    }
    let result = CONSUMER_SLOT.try_with(|cell| {
        if let Ok(guard) = cell.try_borrow()
            && let Some(entry) = guard.as_ref()
        {
            return entry.clear_request_notification();
        }
        Ok(())
    });
    if let Ok(Err(err)) = result {
        return Err(PyRuntimeError::new_err(format!("clear failed: {err}")));
    }
    Ok(())
}

#[pyfunction]
#[pyo3(name = "try_get_batch")]
pub fn try_get_batch() -> PyResult<Option<RequestBatch>> {
    if let Some(transport) = SHM_TRANSPORT.get() {
        let snapshot = transport.poll_batch_async();
        return Ok(snapshot.map(RequestBatch::new));
    }
    if let Some(bridge) = BatchBridge::get() {
        let snapshot = bridge.try_poll_batch();
        return Ok(snapshot.map(RequestBatch::new));
    }
    Ok(None)
}

/// Arm Dekker sleep on the request queue (`true` when empty and safe to park).
#[pyfunction]
#[pyo3(name = "prepare_request_sleep")]
pub fn prepare_request_sleep() -> bool {
    if let Some(transport) = SHM_TRANSPORT.get() {
        return transport.prepare_request_sleep();
    }
    CONSUMER_SLOT
        .try_with(|cell| {
            cell.try_borrow()
                .ok()
                .and_then(|guard| guard.as_ref().map(ConsumerSlotGuard::prepare_request_sleep))
                .unwrap_or(false)
        })
        .unwrap_or(false)
}

/// Cancel Dekker sleep on the request queue.
#[pyfunction]
#[pyo3(name = "cancel_request_sleep")]
pub fn cancel_request_sleep() {
    if let Some(transport) = SHM_TRANSPORT.get() {
        transport.cancel_request_sleep();
        return;
    }
    let _ = CONSUMER_SLOT.try_with(|cell| {
        if let Ok(guard) = cell.try_borrow()
            && let Some(entry) = guard.as_ref()
        {
            entry.cancel_request_sleep();
        }
    });
}

/// Cancel Dekker sleep and drain pending wakeup notifications in one call.
#[pyfunction]
#[pyo3(name = "cancel_and_clear_request_sleep")]
pub fn cancel_and_clear_request_sleep() -> PyResult<()> {
    if let Some(transport) = SHM_TRANSPORT.get() {
        transport.cancel_request_sleep();
        transport
            .clear_request()
            .map_err(|e| PyRuntimeError::new_err(format!("clear failed: {e}")))?;
        return Ok(());
    }
    let result = CONSUMER_SLOT.try_with(|cell| {
        if let Ok(guard) = cell.try_borrow()
            && let Some(entry) = guard.as_ref()
        {
            entry.cancel_request_sleep();
            return entry.clear_request_notification();
        }
        Ok(())
    });
    if let Ok(Err(err)) = result {
        return Err(PyRuntimeError::new_err(format!("clear failed: {err}")));
    }
    Ok(())
}

pub(crate) const ZERO_COPY_BYTES_THRESHOLD: usize = 65_536;

#[inline]
pub(crate) fn extract_pybytes_into_bytes(obj: &Bound<'_, PyBytes>) -> Bytes {
    if obj.as_bytes().len() >= ZERO_COPY_BYTES_THRESHOLD {
        Bytes::from_owner(pyo3::pybacked::PyBackedBytes::from(obj.clone()))
    } else {
        Bytes::copy_from_slice(obj.as_bytes())
    }
}

const INLINE_SUBMIT_THRESHOLD: usize = 65_536;

#[cfg(test)]
mod tests;
