//! PyO3 bindings for shared-memory connection broker and statement cache.

mod attach;
mod cache;
mod lease;
mod registry;

#[cfg(any(unix, windows))]
use std::sync::{Arc, Mutex};

use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyAnyMethods, PyBytes, PyString};
use vertebra_core::broker::BrokerError;
#[cfg(any(unix, windows))]
use vertebra_core::broker::ShmLeaseTable;

pub use attach::{BrokerAttachClient, BrokerAttachServer};
pub use cache::{
    SharedCache, SharedCacheStats, StatementCache, StatementCacheStats, StatementPlan,
};
pub use lease::{BrokerStats, LeaseBroker, LeaseGrant, PartitionStats, ReclaimedLease};
pub use registry::BrokerEngineRegistry;

type PyChannelFrame<'py> = (String, Bound<'py, PyBytes>, u64, Option<String>);

fn extract_bytes_or_str(obj: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(b) = obj.cast::<PyBytes>() {
        Ok(b.as_bytes().to_vec())
    } else if let Ok(s) = obj.extract::<&str>() {
        Ok(s.as_bytes().to_vec())
    } else {
        obj.extract::<Vec<u8>>()
    }
}

/// Compute a deterministic unseeded XXH3-64 digest across Python worker processes.
#[pyfunction]
pub fn stable_hash64(data: &Bound<'_, PyAny>) -> PyResult<u64> {
    if let Ok(b) = data.cast::<PyBytes>() {
        return Ok(vertebra_core::broker::stable_hash64(b.as_bytes()));
    }
    if let Ok(s) = data.cast::<PyString>() {
        let utf8 = s.to_str()?;
        return Ok(vertebra_core::broker::stable_hash64(utf8.as_bytes()));
    }
    if let Ok(buf) = PyBuffer::<u8>::get(data) {
        let py = data.py();
        if buf.is_c_contiguous() {
            let len = buf.len_bytes();
            if len == 0 {
                return Ok(vertebra_core::broker::stable_hash64(&[]));
            }
            if buf.readonly() {
                // SAFETY: `buf` is a C-contiguous read-only PEP 3118 buffer pinned for the
                // lifetime of `buf`, and `len > 0` ensures `buf.buf_ptr()` is non-null.
                let bytes = unsafe { std::slice::from_raw_parts(buf.buf_ptr().cast::<u8>(), len) };
                return Ok(vertebra_core::broker::stable_hash64(bytes));
            }
            #[cfg(not(Py_GIL_DISABLED))]
            {
                // SAFETY: Under GIL-enabled builds, `py` holds the GIL so no other Python thread
                // can mutate the buffer while `buf` pins its allocation; `len > 0` ensures
                // `buf.buf_ptr()` is non-null.
                let bytes = unsafe { std::slice::from_raw_parts(buf.buf_ptr().cast::<u8>(), len) };
                return Ok(vertebra_core::broker::stable_hash64(bytes));
            }
        }
        if let Ok(vec) = buf.to_vec(py) {
            return Ok(vertebra_core::broker::stable_hash64(&vec));
        }
    }
    Err(pyo3::exceptions::PyTypeError::new_err(
        "stable_hash64 expects bytes, bytearray, memoryview, or str",
    ))
}

#[cfg(any(unix, windows))]
struct CachedShmPubSubTable {
    fd: isize,
    size: usize,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    region_id: u64,
    table: Arc<ShmLeaseTable>,
}

#[cfg(any(unix, windows))]
static SHM_PUBSUB_TABLE_CACHE: Mutex<Option<CachedShmPubSubTable>> = Mutex::new(None);

/// Resolve the lease table named by `VERTEBRA_BROKER_SHM_FD` and `VERTEBRA_BROKER_SHM_SIZE`.
///
/// The cached mapping is reused while the descriptor or handle still names the same region. On
/// Unix, the cache entry holds a duplicate descriptor so a non-zero `(st_dev, st_ino)` pair stays
/// unique to that region for as long as the entry lives, while Darwin falls back to the
/// `region_id` in the lease header. On Windows, cache identity uses `(handle, size, region_id)`
/// from a read-only header view.
#[cfg(any(unix, windows))]
pub(crate) fn resolve_env_lease_table() -> PyResult<Option<Arc<ShmLeaseTable>>> {
    let fd_val = match std::env::var("VERTEBRA_BROKER_SHM_FD") {
        Ok(v) => v,
        Err(_) => return Ok(None),
    };
    let size: usize = match std::env::var("VERTEBRA_BROKER_SHM_SIZE") {
        Ok(v) => v
            .parse()
            .map_err(|e: std::num::ParseIntError| PyValueError::new_err(e.to_string()))?,
        Err(_) => 0,
    };
    #[cfg(unix)]
    {
        let fd: i32 = fd_val
            .parse()
            .map_err(|e: std::num::ParseIntError| PyValueError::new_err(e.to_string()))?;
        let fd_key = fd as isize;
        // SAFETY: `libc::stat` is a plain C struct safe to zero-initialize before `fstat`.
        let mut stat: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `stat` points to initialized stack memory for `fstat`.
        if unsafe { libc::fstat(fd, &mut stat) } != 0 {
            return Err(pyo3::exceptions::PyOSError::new_err(
                std::io::Error::last_os_error().to_string(),
            ));
        }
        let dev = stat.st_dev as u64;
        let ino = stat.st_ino as u64;
        let region_id = if ino == 0 {
            peek_lease_region_id(fd_key)
        } else {
            0
        };
        {
            let guard = SHM_PUBSUB_TABLE_CACHE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(ref cached) = *guard
                && cached.fd == fd_key
                && cached.size == size
                && cached.dev == dev
                && cached.ino == ino
                && (ino != 0 || (region_id != 0 && cached.region_id == region_id))
            {
                return Ok(Some(Arc::clone(&cached.table)));
            }
        }
        let broker = LeaseBroker::from_fd(fd_key, size)?;
        let table = broker.table();
        let mut guard = SHM_PUBSUB_TABLE_CACHE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(CachedShmPubSubTable {
            fd: fd_key,
            size,
            dev,
            ino,
            region_id: table.region_id(),
            table: Arc::clone(&table),
        });
        Ok(Some(table))
    }
    #[cfg(windows)]
    {
        let handle: isize = fd_val
            .parse()
            .map_err(|e: std::num::ParseIntError| PyValueError::new_err(e.to_string()))?;
        let region_id = peek_lease_region_id(handle);
        {
            let guard = SHM_PUBSUB_TABLE_CACHE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(ref cached) = *guard
                && cached.fd == handle
                && cached.size == size
                && region_id != 0
                && cached.region_id == region_id
            {
                return Ok(Some(Arc::clone(&cached.table)));
            }
        }
        let broker = LeaseBroker::from_fd(handle, size)?;
        let table = broker.table();
        let mut guard = SHM_PUBSUB_TABLE_CACHE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(CachedShmPubSubTable {
            fd: handle,
            size,
            region_id: table.region_id(),
            table: Arc::clone(&table),
        });
        Ok(Some(table))
    }
}

/// Read the `region_id` of the lease header that `fd` maps, or `0` when the header is not a broker header.
///
/// An object shorter than the header returns `0` without mapping it, because reading a
/// mapped page past the end of the object raises `SIGBUS`.
#[cfg(unix)]
fn peek_lease_region_id(fd: isize) -> u64 {
    let Ok(raw_fd) = std::os::fd::RawFd::try_from(fd) else {
        return 0;
    };
    let header_len = std::mem::size_of::<vertebra_core::broker::ShmLeaseHeader>();
    // SAFETY: `libc::stat` is a plain C struct safe to zero-initialize before `fstat`.
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `stat` points to initialized stack memory for `fstat`.
    if unsafe { libc::fstat(raw_fd, &mut stat) } != 0
        || u64::try_from(stat.st_size).map_or(true, |len| len < header_len as u64)
    {
        return 0;
    }
    // SAFETY: a read-only shared mapping of `header_len` bytes at offset 0; failure returns `MAP_FAILED`.
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            header_len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            raw_fd,
            0,
        )
    };
    if ptr == libc::MAP_FAILED {
        return 0;
    }
    let header = ptr.cast::<vertebra_core::broker::ShmLeaseHeader>();
    // SAFETY: `ptr` is a page-aligned mapping of at least `header_len` readable bytes.
    let (magic, region_id) = unsafe {
        (
            std::ptr::addr_of!((*header).magic).read_volatile(),
            std::ptr::addr_of!((*header).region_id).read_volatile(),
        )
    };
    // SAFETY: `ptr` and `header_len` are the exact values returned by and passed to `mmap` above.
    unsafe {
        libc::munmap(ptr, header_len);
    }
    if magic == vertebra_core::broker::BROKER_MAGIC {
        region_id
    } else {
        0
    }
}

/// Read the `region_id` of the lease header that `handle` maps, or `0` when invalid or too small.
#[cfg(windows)]
fn peek_lease_region_id(handle: isize) -> u64 {
    if handle <= 0 {
        return 0;
    }
    let header_len = std::mem::size_of::<vertebra_core::broker::ShmLeaseHeader>();
    // SAFETY: `handle` is a positive caller-supplied Windows file-mapping handle; `WinReadOnlyView::map`
    // returns `Err` for invalid handles and automatically unmaps on drop.
    let Ok(view) = (unsafe {
        vertebra_core::shm::WinReadOnlyView::map(handle as std::os::windows::io::RawHandle)
    }) else {
        return 0;
    };
    if view.len() < header_len {
        return 0;
    }
    let header = view
        .as_ptr()
        .cast::<vertebra_core::broker::ShmLeaseHeader>();
    // SAFETY: `view.as_ptr()` is a page-aligned mapping of at least `header_len` readable bytes.
    let (magic, region_id) = unsafe {
        (
            std::ptr::addr_of!((*header).magic).read_volatile(),
            std::ptr::addr_of!((*header).region_id).read_volatile(),
        )
    };
    if magic == vertebra_core::broker::BROKER_MAGIC {
        region_id
    } else {
        0
    }
}

/// Encode a worker publication for `PUBSUB_STREAM_ID`, refusing one the ingress reader would drop.
fn shm_pubsub_message(
    topic: &str,
    payload: &[u8],
    idempotency_key: Option<&str>,
) -> PyResult<Vec<u8>> {
    vertebra_core::ipc::encode_pubsub_message(
        topic,
        payload,
        idempotency_key,
        vertebra_core::ipc::MAX_PUBSUB_MESSAGE_BYTES,
    )
    .map_err(|err| PyValueError::new_err(err.to_string()))
}

/// Validate SHM pub/sub topic, key, and total encoded length against the ingress frame limits.
fn validate_shm_pubsub_limits(
    topic: &str,
    payload_len: usize,
    idempotency_key: Option<&str>,
) -> PyResult<()> {
    let topic_len = topic.len();
    let key_len = idempotency_key.map_or(0, str::len);
    if topic_len > usize::from(u16::MAX) {
        return Err(PyValueError::new_err(format!(
            "SHM {}",
            vertebra_core::ipc::PubSubMessageError::FieldTooLong(topic_len)
        )));
    }
    if key_len > usize::from(u16::MAX) {
        return Err(PyValueError::new_err(format!(
            "SHM {}",
            vertebra_core::ipc::PubSubMessageError::FieldTooLong(key_len)
        )));
    }
    let total = 4usize
        .saturating_add(topic_len)
        .saturating_add(key_len)
        .saturating_add(payload_len);
    if total > vertebra_core::ipc::MAX_PUBSUB_MESSAGE_BYTES {
        return Err(PyValueError::new_err(format!(
            "SHM {}",
            vertebra_core::ipc::PubSubMessageError::TooLarge {
                len: total,
                max: vertebra_core::ipc::MAX_PUBSUB_MESSAGE_BYTES,
            }
        )));
    }
    Ok(())
}

fn pubsub_publish_bytes(
    py: Python<'_>,
    topic: &str,
    payload: &[u8],
    idempotency_key: Option<&str>,
) -> PyResult<Option<u64>> {
    let is_shm = std::env::var("VERTEBRA_TRANSPORT_MODE").as_deref() == Ok("shm");
    if !is_shm && let Some(bridge) = vertebra_core::bridge::BatchBridge::get() {
        return Ok(bridge.publish_pubsub(topic, payload, idempotency_key));
    }

    if is_shm && crate::transport::shm_transport_initialized() {
        let message = shm_pubsub_message(topic, payload, idempotency_key)?;
        crate::transport::ResponseSubmitter::submit_stream_frame_inner(
            py,
            vertebra_core::ipc::PUBSUB_STREAM_ID,
            0,
            vertebra_core::ipc::FLAG_STREAMING | vertebra_core::ipc::FLAG_FINAL,
            b"",
            &message,
        )?;
        return Ok(None);
    }

    if is_shm || std::env::var_os("VERTEBRA_BROKER_SHM_FD").is_some() {
        #[cfg(any(unix, windows))]
        if let Some(table) = resolve_env_lease_table()? {
            let frame = vertebra_core::ipc::encode_shm_pubsub_channel_frame(
                topic,
                payload,
                idempotency_key,
            )
            .map_err(|err| PyValueError::new_err(format!("SHM {err}")))?;
            if !table.publish_channel(
                vertebra_core::bridge::SHM_PUBSUB_CHANNEL,
                &frame,
                vertebra_core::broker::monotonic_now_ns(),
                None,
            ) {
                vertebra_core::ipc::unlink_shm_pubsub_overflow_frame(&frame);
            }
            return Ok(None);
        }
        validate_shm_pubsub_limits(topic, payload.len(), idempotency_key)?;
        return Ok(None);
    }

    Ok(None)
}

/// Publish `payload` (`Buffer | str`) to `topic` across the active Embedded or SHM Pub/Sub bridge.
#[pyfunction]
#[pyo3(signature = (topic, payload, idempotency_key=None))]
pub fn pubsub_publish(
    py: Python<'_>,
    topic: &str,
    payload: &Bound<'_, PyAny>,
    idempotency_key: Option<&str>,
) -> PyResult<Option<u64>> {
    if let Ok(py_str) = payload.cast::<PyString>() {
        let utf8 = py_str.to_str()?;
        return pubsub_publish_bytes(py, topic, utf8.as_bytes(), idempotency_key);
    }
    crate::transport::with_buffer_slice(py, payload, |slice| {
        pubsub_publish_bytes(py, topic, slice, idempotency_key)
    })
}

fn broker_err_to_py(err: BrokerError) -> PyErr {
    match err {
        BrokerError::InvalidCapacity
        | BrokerError::InvalidName { .. }
        | BrokerError::InvalidPartition(_) => {
            pyo3::exceptions::PyValueError::new_err(err.to_string())
        }
        BrokerError::RegionTooSmall { .. } | BrokerError::MisalignedRegion { .. } => {
            pyo3::exceptions::PyValueError::new_err(err.to_string())
        }
        BrokerError::PoolExhausted | BrokerError::InitTimeout => {
            pyo3::exceptions::PyTimeoutError::new_err(err.to_string())
        }
        BrokerError::LeaseNotFound => pyo3::exceptions::PyKeyError::new_err(err.to_string()),
        BrokerError::SegmentInUse { owner_pid } => pyo3::exceptions::PyFileExistsError::new_err(
            format!("shared memory segment in use by owner_pid={owner_pid}"),
        ),
        BrokerError::NotFound => pyo3::exceptions::PyFileNotFoundError::new_err(err.to_string()),
        BrokerError::PermissionDenied => {
            pyo3::exceptions::PyPermissionError::new_err(err.to_string())
        }
        BrokerError::SystemError(errno) => PyErr::from(std::io::Error::from_raw_os_error(errno)),
        BrokerError::InvalidMagic(_)
        | BrokerError::UnsupportedAbi(_)
        | BrokerError::GenerationMismatch
        | BrokerError::StaleGeneration
        | BrokerError::InvalidState
        | BrokerError::PartitionsExhausted => {
            pyo3::exceptions::PyRuntimeError::new_err(err.to_string())
        }
    }
}

fn configure_max_tracked_segments(limit: Option<usize>) -> PyResult<()> {
    if let Some(limit) = limit {
        vertebra_core::cleanup::set_max_tracked_segments(limit).map_err(|max| {
            PyValueError::new_err(format!(
                "max_tracked_segments must be between 1 and {max}, got {limit}"
            ))
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shm_pubsub_message_over_reader_limit_raises_value_error() {
        Python::attach(|py| {
            let over = vec![0_u8; vertebra_core::ipc::MAX_PUBSUB_MESSAGE_BYTES];
            let err = shm_pubsub_message("t", &over, None).expect_err("over the reader limit");
            assert!(err.is_instance_of::<PyValueError>(py));
            assert!(err.to_string().contains("byte limit"), "{err}");
            assert!(shm_pubsub_message("t", b"x", Some("k")).is_ok());
        });
    }

    #[test]
    fn validate_shm_pubsub_limits_enforces_reader_and_field_bounds() {
        Python::attach(|py| {
            assert!(
                validate_shm_pubsub_limits(
                    "t",
                    vertebra_core::ipc::MAX_PUBSUB_MESSAGE_BYTES - 5,
                    None
                )
                .is_ok()
            );

            let over_msg = validate_shm_pubsub_limits(
                "t",
                vertebra_core::ipc::MAX_PUBSUB_MESSAGE_BYTES - 4,
                None,
            )
            .expect_err("over MAX_PUBSUB_MESSAGE_BYTES");
            assert!(over_msg.is_instance_of::<PyValueError>(py));
            assert!(over_msg.to_string().contains("byte limit"), "{over_msg}");

            let long_field = "x".repeat(usize::from(u16::MAX) + 1);
            let over_topic =
                validate_shm_pubsub_limits(&long_field, 1, None).expect_err("topic over u16::MAX");
            assert!(over_topic.is_instance_of::<PyValueError>(py));

            let over_key = validate_shm_pubsub_limits("t", 1, Some(&long_field))
                .expect_err("idempotency key over u16::MAX");
            assert!(over_key.is_instance_of::<PyValueError>(py));
        });
    }

    #[cfg(unix)]
    #[test]
    fn peek_lease_region_id_of_empty_object_is_zero() {
        let name = std::ffi::CString::new(format!("/vtb-peek-{}", std::process::id())).unwrap();
        // SAFETY: `name` is a NUL-terminated string; the object is unlinked right after opening.
        let fd = unsafe {
            libc::shm_open(
                name.as_ptr(),
                libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
                0o600,
            )
        };
        assert!(fd >= 0, "{}", std::io::Error::last_os_error());
        // SAFETY: `name` names the object created above.
        unsafe { libc::shm_unlink(name.as_ptr()) };
        assert_eq!(peek_lease_region_id(fd as isize), 0);
        // SAFETY: `fd` is the descriptor opened above and is closed once.
        unsafe { libc::close(fd) };

        use std::os::fd::AsRawFd;
        let path = std::env::temp_dir().join(format!("vtb-peek-{}.bin", std::process::id()));
        let empty = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(peek_lease_region_id(empty.as_raw_fd() as isize), 0);
    }
}
