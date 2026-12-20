use std::sync::Arc;
use std::time::Duration;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use vertebra_core::broker::{
    BrokerError, LeaseGrant as RsLeaseGrant, LeaseTableStats, MAX_CONFIGURABLE_PARTITIONS,
    PartitionStats as RsPartitionStats, PoolPartitionSpec, ShmLeaseTable,
};
use vertebra_core::shm::{ShmError, ShmRegion};

use super::cache::StatementCache;
use super::{
    PyChannelFrame, broker_err_to_py, configure_max_tracked_segments, extract_bytes_or_str,
};

#[cfg(windows)]
const WIN_ERROR_INVALID_HANDLE: i32 = 6;

#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseGrant {
    #[pyo3(get)]
    pub slot_index: u32,
    #[pyo3(get)]
    pub generation: u64,
    #[pyo3(get)]
    pub worker_pid: u32,
    #[pyo3(get)]
    pub is_overflow: bool,
    #[pyo3(get)]
    pub acquired_ns: u64,
    #[pyo3(get)]
    pub expiry_ns: u64,
    #[pyo3(get)]
    pub bind_key_hash: u64,
}

impl From<RsLeaseGrant> for LeaseGrant {
    fn from(g: RsLeaseGrant) -> Self {
        Self {
            slot_index: g.slot_index,
            generation: g.generation,
            worker_pid: g.worker_pid,
            is_overflow: g.is_overflow,
            acquired_ns: g.acquired_ns,
            expiry_ns: g.expiry_ns,
            bind_key_hash: g.bind_key_hash,
        }
    }
}

#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BrokerStats {
    #[pyo3(get)]
    pub pool_size: u32,
    #[pyo3(get)]
    pub max_overflow: u32,
    #[pyo3(get)]
    pub active_leases: u32,
    #[pyo3(get)]
    pub primary_in_use: u32,
    #[pyo3(get)]
    pub overflow_in_use: u32,
    #[pyo3(get)]
    pub waiting_threads: u32,
    #[pyo3(get)]
    pub quarantined: u32,
    #[pyo3(get)]
    pub total_acquired: u64,
    #[pyo3(get)]
    pub total_released: u64,
    #[pyo3(get)]
    pub total_expired: u64,
    #[pyo3(get)]
    pub total_timeouts: u64,
    #[pyo3(get)]
    pub total_reclaimed: u64,
    #[pyo3(get)]
    pub total_quarantined: u64,
    #[pyo3(get)]
    pub total_disposed: u64,
}

impl From<LeaseTableStats> for BrokerStats {
    fn from(s: LeaseTableStats) -> Self {
        Self {
            pool_size: s.pool_size,
            max_overflow: s.max_overflow,
            active_leases: s.active_leases,
            primary_in_use: s.primary_in_use,
            overflow_in_use: s.overflow_in_use,
            waiting_threads: s.waiting_threads,
            quarantined: s.quarantined,
            total_acquired: s.total_acquired,
            total_released: s.total_released,
            total_expired: s.total_expired,
            total_timeouts: s.total_timeouts,
            total_reclaimed: s.total_reclaimed,
            total_quarantined: s.total_quarantined,
            total_disposed: s.total_disposed,
        }
    }
}

#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionStats {
    #[pyo3(get)]
    pub pool_id: u16,
    #[pyo3(get)]
    pub pool_size: u32,
    #[pyo3(get)]
    pub max_overflow: u32,
    #[pyo3(get)]
    pub active_leases: u32,
    #[pyo3(get)]
    pub quarantined: u32,
    #[pyo3(get)]
    pub total_acquired: u64,
    #[pyo3(get)]
    pub total_released: u64,
    #[pyo3(get)]
    pub total_reclaimed: u64,
    #[pyo3(get)]
    pub total_quarantined: u64,
    #[pyo3(get)]
    pub total_disposed: u64,
}

impl From<RsPartitionStats> for PartitionStats {
    fn from(s: RsPartitionStats) -> Self {
        Self {
            pool_id: s.pool_id,
            pool_size: s.pool_size,
            max_overflow: s.max_overflow,
            active_leases: s.active_leases,
            quarantined: s.quarantined,
            total_acquired: s.total_acquired,
            total_released: s.total_released,
            total_reclaimed: s.total_reclaimed,
            total_quarantined: s.total_quarantined,
            total_disposed: s.total_disposed,
        }
    }
}

#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReclaimedLease {
    #[pyo3(get)]
    pub slot_index: u32,
    #[pyo3(get)]
    pub generation: u64,
    #[pyo3(get)]
    pub pool_id: Option<u16>,
}

impl From<vertebra_core::broker::ReclaimedLease> for ReclaimedLease {
    fn from(r: vertebra_core::broker::ReclaimedLease) -> Self {
        Self {
            slot_index: r.slot_index,
            generation: r.generation,
            pool_id: r.pool_id,
        }
    }
}

#[pymethods]
impl ReclaimedLease {
    fn __repr__(&self) -> String {
        let pool_id = self
            .pool_id
            .map_or_else(|| "None".to_string(), |id| id.to_string());
        format!(
            "ReclaimedLease(slot_index={}, generation={}, pool_id={pool_id})",
            self.slot_index, self.generation
        )
    }
}

fn lease_quarantined_error(py: Python<'_>, slot_index: u32, generation: u64, msg: String) -> PyErr {
    if let Ok(errors_mod) = py.import("vertebra.extensions.broker.errors")
        && let Ok(exc_cls) = errors_mod.getattr("LeaseQuarantinedError")
        && let Ok(inst) = exc_cls.call1((slot_index, generation, msg.as_str()))
    {
        return PyErr::from_value(inst);
    }
    pyo3::exceptions::PyRuntimeError::new_err(msg)
}

fn is_shm_permission_fallback(err: &ShmError) -> bool {
    let ShmError::Sys(io_err) = err else {
        return false;
    };
    if io_err.kind() == std::io::ErrorKind::PermissionDenied {
        return true;
    }
    #[cfg(unix)]
    {
        matches!(
            io_err.raw_os_error(),
            Some(libc::EPERM | libc::EACCES | libc::EROFS | libc::ENOSYS)
        )
    }
    #[cfg(not(unix))]
    {
        false
    }
}

#[pyclass(frozen, immutable_type)]
#[derive(Clone)]
pub struct LeaseBroker {
    table: Arc<ShmLeaseTable>,
}

impl LeaseBroker {
    pub fn table(&self) -> Arc<ShmLeaseTable> {
        Arc::clone(&self.table)
    }
}

#[pymethods]
impl LeaseBroker {
    #[new]
    #[pyo3(signature = (pool_size=20, max_overflow=10, stmt_capacity=512, max_partitions=64, max_tracked_segments=None))]
    pub fn new(
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
        max_tracked_segments: Option<usize>,
    ) -> PyResult<Self> {
        let eff_stmt = ShmLeaseTable::validate_capacities_with_partitions(
            pool_size,
            max_overflow,
            stmt_capacity,
            max_partitions,
            false,
        )
        .map_err(broker_err_to_py)?;
        configure_max_tracked_segments(max_tracked_segments)?;
        let req_size = ShmLeaseTable::required_size_with_partitions(
            pool_size,
            max_overflow,
            eff_stmt,
            max_partitions,
        );
        let region = match ShmRegion::create(req_size) {
            Ok(region) => region,
            Err(err) if is_shm_permission_fallback(&err) => ShmRegion::create_in_process(req_size)
                .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?,
            Err(e) => return Err(pyo3::exceptions::PyRuntimeError::new_err(e.to_string())),
        };
        let table = ShmLeaseTable::init_in_region_with_partitions(
            region,
            pool_size,
            max_overflow,
            eff_stmt,
            max_partitions,
        )
        .map_err(broker_err_to_py)?;
        Ok(Self {
            table: Arc::new(table),
        })
    }

    #[staticmethod]
    #[pyo3(signature = (name, pool_size=20, max_overflow=10, stmt_capacity=512, max_partitions=64, max_tracked_segments=None))]
    pub fn create_named(
        py: Python<'_>,
        name: &str,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
        max_tracked_segments: Option<usize>,
    ) -> PyResult<Self> {
        #[cfg(any(unix, windows))]
        {
            ShmLeaseTable::validate_capacities_with_partitions(
                pool_size,
                max_overflow,
                stmt_capacity,
                max_partitions,
                true,
            )
            .map_err(broker_err_to_py)?;
            configure_max_tracked_segments(max_tracked_segments)?;
            let table = py
                .detach(|| {
                    ShmLeaseTable::create_with_partitions(
                        name,
                        pool_size,
                        max_overflow,
                        stmt_capacity,
                        max_partitions,
                    )
                })
                .map_err(broker_err_to_py)?
                .0;
            Ok(Self {
                table: Arc::new(table),
            })
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (
                py,
                name,
                pool_size,
                max_overflow,
                stmt_capacity,
                max_partitions,
                max_tracked_segments,
            );
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "named SHM regions only supported on Unix and Windows",
            ))
        }
    }

    #[staticmethod]
    #[pyo3(signature = (name, pool_size=None, max_overflow=None, stmt_capacity=None, max_partitions=None))]
    pub fn open_named(
        py: Python<'_>,
        name: &str,
        pool_size: Option<u32>,
        max_overflow: Option<u32>,
        stmt_capacity: Option<u32>,
        max_partitions: Option<u32>,
    ) -> PyResult<Self> {
        #[cfg(any(unix, windows))]
        {
            if let Some(parts) = max_partitions
                && (parts == 0 || parts > MAX_CONFIGURABLE_PARTITIONS)
            {
                return Err(broker_err_to_py(BrokerError::InvalidCapacity));
            }
            let table = py
                .detach(|| {
                    ShmLeaseTable::open_with_partitions(
                        name,
                        pool_size,
                        max_overflow,
                        stmt_capacity,
                        max_partitions,
                    )
                })
                .map_err(broker_err_to_py)?
                .0;
            Ok(Self {
                table: Arc::new(table),
            })
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (
                py,
                name,
                pool_size,
                max_overflow,
                stmt_capacity,
                max_partitions,
            );
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "named SHM regions only supported on Unix and Windows",
            ))
        }
    }

    #[staticmethod]
    #[pyo3(signature = (name, pool_size=20, max_overflow=10, stmt_capacity=512, max_partitions=64, max_tracked_segments=None))]
    pub fn open_or_create_named(
        py: Python<'_>,
        name: &str,
        pool_size: u32,
        max_overflow: u32,
        stmt_capacity: u32,
        max_partitions: u32,
        max_tracked_segments: Option<usize>,
    ) -> PyResult<(Self, bool)> {
        #[cfg(any(unix, windows))]
        {
            ShmLeaseTable::validate_capacities_with_partitions(
                pool_size,
                max_overflow,
                stmt_capacity,
                max_partitions,
                true,
            )
            .map_err(broker_err_to_py)?;
            configure_max_tracked_segments(max_tracked_segments)?;
            let (table, _, created) = py
                .detach(|| {
                    ShmLeaseTable::open_or_create_with_partitions(
                        name,
                        pool_size,
                        max_overflow,
                        stmt_capacity,
                        max_partitions,
                    )
                })
                .map_err(broker_err_to_py)?;
            Ok((
                Self {
                    table: Arc::new(table),
                },
                created,
            ))
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (
                py,
                name,
                pool_size,
                max_overflow,
                stmt_capacity,
                max_partitions,
                max_tracked_segments,
            );
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "named SHM regions only supported on Unix and Windows",
            ))
        }
    }

    #[staticmethod]
    pub fn probe_owner_pid(name: &str) -> Option<u32> {
        vertebra_core::shm::probe_owner_pid(name)
    }

    pub fn unlink(&self) -> bool {
        self.table.unlink()
    }

    #[getter]
    pub fn owner_pid(&self) -> Option<u32> {
        self.table.owner_pid()
    }

    #[staticmethod]
    #[pyo3(signature = (fd, size=0))]
    pub fn from_fd(fd: isize, size: usize) -> PyResult<Self> {
        #[cfg(unix)]
        {
            let Ok(raw_fd) = std::os::fd::RawFd::try_from(fd) else {
                return Err(pyo3::exceptions::PyOSError::new_err(
                    std::io::Error::from_raw_os_error(libc::EBADF).to_string(),
                ));
            };
            // SAFETY: `libc::dup` accepts a raw integer descriptor and returns `-1` with `errno` if invalid.
            let dup_fd = unsafe { libc::dup(raw_fd) };
            if dup_fd < 0 {
                return Err(pyo3::exceptions::PyOSError::new_err(
                    std::io::Error::last_os_error().to_string(),
                ));
            }
            let effective_size = if size > 0 {
                size
            } else {
                // SAFETY: `libc::stat` is a plain C struct safe to zero-initialize before `fstat`.
                let mut stat: libc::stat = unsafe { std::mem::zeroed() };
                // SAFETY: `dup_fd` is a valid duplicated descriptor (`>= 0`) and `stat` is stack-allocated.
                if unsafe { libc::fstat(dup_fd, &mut stat) } != 0 || stat.st_size <= 0 {
                    // SAFETY: `dup_fd` is an open owned descriptor (`>= 0`) not yet transferred to `ShmRegion`.
                    unsafe {
                        libc::close(dup_fd);
                    }
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "unable to determine SHM region size from fd",
                    ));
                }
                stat.st_size as usize
            };
            let region = match ShmRegion::from_fd(dup_fd, effective_size) {
                Ok(region) => region,
                Err(e) => {
                    // SAFETY: `dup_fd` is an owned descriptor that `ShmRegion::from_fd` failed to map.
                    unsafe {
                        libc::close(dup_fd);
                    }
                    return Err(pyo3::exceptions::PyRuntimeError::new_err(e.to_string()));
                }
            };
            let table = ShmLeaseTable::attach_region(region).map_err(broker_err_to_py)?;
            Ok(Self {
                table: Arc::new(table),
            })
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::{AsRawHandle, IntoRawHandle, RawHandle};

            if fd <= 0 {
                return Err(pyo3::exceptions::PyOSError::new_err(
                    std::io::Error::from_raw_os_error(WIN_ERROR_INVALID_HANDLE).to_string(),
                ));
            }
            // SAFETY: `fd` is a positive caller-supplied Windows handle duplicated into the current process.
            let dup_owned = unsafe { vertebra_core::shm::win_duplicate_handle(fd as RawHandle) }
                .map_err(|err| pyo3::exceptions::PyOSError::new_err(err.to_string()))?;
            let effective_size = if size > 0 {
                size
            } else {
                // SAFETY: `dup_owned` is a valid duplicated file-mapping handle owned here.
                let view =
                    unsafe { vertebra_core::shm::WinReadOnlyView::map(dup_owned.as_raw_handle()) }
                        .map_err(|err| pyo3::exceptions::PyOSError::new_err(err.to_string()))?;
                let len = view.len();
                drop(view);
                if len == 0 {
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "unable to determine SHM region size from handle",
                    ));
                }
                len
            };
            let dup_raw = dup_owned.into_raw_handle();
            let region = match ShmRegion::from_fd(dup_raw, effective_size) {
                Ok(region) => region,
                Err(e) => {
                    // SAFETY: `dup_raw` is an owned handle that `ShmRegion::from_fd` failed to map.
                    let _ = unsafe { vertebra_core::shm::win_close_handle(dup_raw) };
                    return Err(pyo3::exceptions::PyRuntimeError::new_err(e.to_string()));
                }
            };
            let table = ShmLeaseTable::attach_region(region).map_err(broker_err_to_py)?;
            Ok(Self {
                table: Arc::new(table),
            })
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (fd, size);
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "from_fd only supported on Unix and Windows",
            ))
        }
    }

    #[staticmethod]
    pub fn from_env() -> PyResult<Option<Self>> {
        #[cfg(any(unix, windows))]
        {
            let fd_val = match std::env::var("VERTEBRA_BROKER_SHM_FD") {
                Ok(v) => v,
                Err(_) => return Ok(None),
            };
            let fd: isize = fd_val.parse().map_err(|e: std::num::ParseIntError| {
                pyo3::exceptions::PyValueError::new_err(e.to_string())
            })?;
            let size: usize = match std::env::var("VERTEBRA_BROKER_SHM_SIZE") {
                Ok(v) => v.parse().map_err(|e: std::num::ParseIntError| {
                    pyo3::exceptions::PyValueError::new_err(e.to_string())
                })?,
                Err(_) => 0,
            };
            Self::from_fd(fd, size).map(Some)
        }
        #[cfg(not(any(unix, windows)))]
        {
            Ok(None)
        }
    }

    pub fn statement_cache(&self) -> Option<StatementCache> {
        self.table.statement_cache().map(StatementCache::from_core)
    }

    pub fn active_leases_for_worker(
        &self,
        py: Python<'_>,
        worker_pid: u32,
    ) -> Vec<(u16, u32, u64)> {
        let table = Arc::clone(&self.table);
        py.detach(move || table.active_leases_for_worker(worker_pid))
    }

    #[pyo3(signature = (channel, payload, timestamp_ns=None, lease_id=None))]
    pub fn publish_channel(
        &self,
        channel: &Bound<'_, PyAny>,
        payload: &[u8],
        timestamp_ns: Option<u64>,
        lease_id: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let ch_bytes = extract_bytes_or_str(channel)?;
        let lid_bytes = match lease_id {
            Some(obj) => Some(extract_bytes_or_str(obj)?),
            None => None,
        };
        let ts = timestamp_ns.unwrap_or_else(vertebra_core::broker::monotonic_now_ns);
        Ok(self
            .table
            .publish_channel(&ch_bytes, payload, ts, lid_bytes.as_deref()))
    }

    pub fn drain_channel<'py>(
        &self,
        py: Python<'py>,
        channel: &Bound<'py, PyAny>,
    ) -> PyResult<Vec<PyChannelFrame<'py>>> {
        let ch_bytes = extract_bytes_or_str(channel)?;
        let frames = self.table.drain_channel(&ch_bytes);
        Ok(frames
            .into_iter()
            .map(|f| {
                let ch_str = String::from_utf8_lossy(&f.channel).into_owned();
                let py_payload = PyBytes::new(py, &f.payload);
                let lid_str = f.lease_id.map(|b| String::from_utf8_lossy(&b).into_owned());
                (ch_str, py_payload, f.timestamp_ns, lid_str)
            })
            .collect())
    }

    pub fn drain_all_channels<'py>(&self, py: Python<'py>) -> Vec<PyChannelFrame<'py>> {
        let frames = self.table.drain_all_channels();
        frames
            .into_iter()
            .map(|f| {
                let ch_str = String::from_utf8_lossy(&f.channel).into_owned();
                let py_payload = PyBytes::new(py, &f.payload);
                let lid_str = f.lease_id.map(|b| String::from_utf8_lossy(&b).into_owned());
                (ch_str, py_payload, f.timestamp_ns, lid_str)
            })
            .collect()
    }

    #[pyo3(signature = (worker_pid, ttl_ns=0, timeout_ms=5000, bind_key_hash=0))]
    pub fn acquire(
        &self,
        py: Python<'_>,
        worker_pid: u32,
        ttl_ns: u64,
        timeout_ms: u64,
        bind_key_hash: u64,
    ) -> PyResult<Option<LeaseGrant>> {
        match self.table.try_acquire(worker_pid, ttl_ns, bind_key_hash) {
            Ok(grant) => return Ok(Some(LeaseGrant::from(grant))),
            Err(BrokerError::PoolExhausted) => {}
            Err(err) => return Err(broker_err_to_py(err)),
        }
        let table = Arc::clone(&self.table);
        let result = py.detach(move || {
            table.acquire(
                worker_pid,
                ttl_ns,
                Duration::from_millis(timeout_ms),
                bind_key_hash,
            )
        });
        match result {
            Ok(grant) => Ok(Some(LeaseGrant::from(grant))),
            Err(BrokerError::PoolExhausted) => Ok(None),
            Err(err) => Err(broker_err_to_py(err)),
        }
    }

    #[pyo3(signature = (worker_pid, ttl_ns=0, bind_key_hash=0))]
    pub fn try_acquire(
        &self,
        worker_pid: u32,
        ttl_ns: u64,
        bind_key_hash: u64,
    ) -> PyResult<Option<LeaseGrant>> {
        match self.table.try_acquire(worker_pid, ttl_ns, bind_key_hash) {
            Ok(grant) => Ok(Some(LeaseGrant::from(grant))),
            Err(BrokerError::PoolExhausted) => Ok(None),
            Err(err) => Err(broker_err_to_py(err)),
        }
    }

    #[pyo3(signature = (pool_key_hash, pool_size, max_overflow=0))]
    pub fn register_partition(
        &self,
        pool_key_hash: u64,
        pool_size: u32,
        max_overflow: u32,
    ) -> PyResult<u16> {
        self.table
            .register_partition(PoolPartitionSpec {
                pool_key_hash,
                pool_size,
                max_overflow,
            })
            .map_err(broker_err_to_py)
    }

    pub fn lookup_partition(&self, pool_key_hash: u64) -> Option<u16> {
        self.table.lookup_partition(pool_key_hash)
    }

    pub fn partition_count(&self) -> u32 {
        self.table.partition_count()
    }

    pub fn wake_seq(&self) -> u32 {
        self.table.wake_seq()
    }

    pub fn record_timeout(&self) {
        self.table.record_timeout();
    }

    #[pyo3(signature = (expected_seq, timeout_ms=25))]
    pub fn wait_for_wake_async(
        &self,
        py: Python<'_>,
        expected_seq: u32,
        timeout_ms: u64,
    ) -> PyResult<crate::async_bridge::TaskAwaitable> {
        let table = Arc::clone(&self.table);
        let timeout = Duration::from_millis(timeout_ms);
        crate::async_bridge::spawn_rust_db_task(
            py,
            async move {
                tokio::task::spawn_blocking(move || table.wait_for_wake(expected_seq, timeout))
                    .await
                    .map_err(|err| format!("broker wait_for_wake task failed: {err}"))
            },
            |py, seq| Ok(seq.into_pyobject(py)?.into_any().unbind()),
            |_py, err| PyRuntimeError::new_err(err),
        )
    }

    pub fn partition_stats(&self, pool_key_hash: u64) -> Option<PartitionStats> {
        self.table
            .partition_stats(pool_key_hash)
            .map(PartitionStats::from)
    }

    #[pyo3(signature = (partition, worker_pid, ttl_ns=0, bind_key_hash=0))]
    pub fn try_acquire_in(
        &self,
        partition: u16,
        worker_pid: u32,
        ttl_ns: u64,
        bind_key_hash: u64,
    ) -> PyResult<Option<LeaseGrant>> {
        self.table
            .try_acquire_in(partition, worker_pid, ttl_ns, bind_key_hash)
            .map(|opt| opt.map(LeaseGrant::from))
            .map_err(broker_err_to_py)
    }

    #[pyo3(signature = (partition, worker_pid, ttl_ns=0, timeout_ms=5000, bind_key_hash=0))]
    pub fn acquire_in(
        &self,
        py: Python<'_>,
        partition: u16,
        worker_pid: u32,
        ttl_ns: u64,
        timeout_ms: u64,
        bind_key_hash: u64,
    ) -> PyResult<Option<LeaseGrant>> {
        match self
            .table
            .try_acquire_in(partition, worker_pid, ttl_ns, bind_key_hash)
        {
            Ok(Some(grant)) => return Ok(Some(LeaseGrant::from(grant))),
            Ok(None) => {}
            Err(err) => return Err(broker_err_to_py(err)),
        }
        let table = Arc::clone(&self.table);
        let result = py.detach(move || {
            table.acquire_in(
                partition,
                worker_pid,
                ttl_ns,
                Duration::from_millis(timeout_ms),
                bind_key_hash,
            )
        });
        match result {
            Ok(grant) => Ok(Some(LeaseGrant::from(grant))),
            Err(BrokerError::PoolExhausted) => Ok(None),
            Err(err) => Err(broker_err_to_py(err)),
        }
    }

    pub fn heartbeat(&self, slot_index: u32, generation: u64) -> PyResult<()> {
        self.table
            .heartbeat(slot_index, generation)
            .map_err(broker_err_to_py)
    }

    pub fn release(&self, py: Python<'_>, slot_index: u32, generation: u64) -> PyResult<bool> {
        match self.table.release(slot_index, generation) {
            Ok(()) => Ok(true),
            Err(BrokerError::LeaseNotFound) | Err(BrokerError::GenerationMismatch) => Ok(false),
            Err(BrokerError::InvalidState) => Err(lease_quarantined_error(
                py,
                slot_index,
                generation,
                BrokerError::InvalidState.to_string(),
            )),
            Err(err) => Err(broker_err_to_py(err)),
        }
    }

    pub fn quarantine(&self, slot_index: u32, generation: u64) -> PyResult<()> {
        self.table
            .quarantine(slot_index, generation)
            .map_err(broker_err_to_py)
    }

    pub fn dispose_quarantined(&self, slot_index: u32, generation: u64) -> PyResult<()> {
        self.table
            .dispose_quarantined(slot_index, generation)
            .map_err(broker_err_to_py)
    }

    pub fn quarantined_count(&self) -> u32 {
        self.table.quarantined_count()
    }

    pub fn reap_expired(&self) -> u32 {
        self.table
            .reap_expired(vertebra_core::broker::monotonic_now_ns())
    }

    pub fn reclaim_worker(&self, worker_pid: u32) -> u32 {
        self.table.reclaim_worker(worker_pid)
    }

    pub fn reclaim_worker_leases(&self, py: Python<'_>, worker_pid: u32) -> Vec<ReclaimedLease> {
        py.detach(|| {
            self.table
                .reclaim_worker_leases(worker_pid)
                .into_iter()
                .map(ReclaimedLease::from)
                .collect()
        })
    }

    pub fn stats(&self) -> BrokerStats {
        BrokerStats::from(self.table.stats())
    }

    #[getter]
    pub fn pool_size(&self) -> u32 {
        self.table.pool_size()
    }

    #[getter]
    pub fn max_overflow(&self) -> u32 {
        self.table.max_overflow()
    }

    #[getter]
    pub fn total_capacity(&self) -> u32 {
        self.table.total_capacity()
    }

    #[getter]
    pub fn max_partitions(&self) -> u32 {
        self.table.max_partitions()
    }

    #[staticmethod]
    pub fn max_tracked_segments() -> usize {
        vertebra_core::cleanup::max_tracked_segments()
    }

    #[getter]
    pub fn stmt_capacity(&self) -> u32 {
        self.table.stmt_capacity()
    }

    #[getter]
    pub fn stmt_offset(&self) -> u64 {
        self.table.stmt_offset()
    }

    #[getter]
    pub fn shm_size(&self) -> usize {
        self.table.region_size()
    }

    #[getter]
    pub fn shm_fd(&self) -> Option<isize> {
        #[cfg(unix)]
        {
            self.table.region_handle().map(|fd| fd as isize)
        }
        #[cfg(windows)]
        {
            self.table.region_handle().map(|handle| handle as isize)
        }
        #[cfg(not(any(unix, windows)))]
        {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::{Arc, Barrier};

    use super::*;

    #[test]
    fn shm_permission_fallback_classifier_matches_sandbox_errors() {
        assert!(is_shm_permission_fallback(&ShmError::Sys(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "denied",
        ))));
        #[cfg(unix)]
        {
            for code in [libc::EPERM, libc::EACCES, libc::EROFS, libc::ENOSYS] {
                assert!(is_shm_permission_fallback(&ShmError::Sys(
                    io::Error::from_raw_os_error(code)
                )));
            }
            assert!(!is_shm_permission_fallback(&ShmError::Sys(
                io::Error::from_raw_os_error(libc::ENOMEM)
            )));
        }
        assert!(!is_shm_permission_fallback(&ShmError::InvalidSize));
    }

    #[test]
    fn frozen_lease_broker_with_in_process_region_supports_concurrent_acquire_release() {
        Python::initialize();
        let req_size = ShmLeaseTable::required_size_with_partitions(8, 4, 64, 4);
        let region = ShmRegion::create_in_process(req_size).expect("in-process region");
        let table = ShmLeaseTable::init_in_region_with_partitions(region, 8, 4, 64, 4)
            .expect("init lease table");
        let py_broker: Py<LeaseBroker> = Python::attach(|py| {
            Py::new(
                py,
                LeaseBroker {
                    table: Arc::new(table),
                },
            )
            .expect("construct frozen LeaseBroker")
        });

        let threads = 4usize;
        let barrier = Arc::new(Barrier::new(threads));
        let mut handles = Vec::with_capacity(threads);
        for tid in 0..threads {
            let broker_ref = Python::attach(|py| py_broker.clone_ref(py));
            let b = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                for iter in 0..25u32 {
                    Python::attach(|py| {
                        let bound = broker_ref.bind(py);
                        let broker = bound.get();
                        let grant = broker
                            .acquire(py, 1000 + tid as u32, 0, 1000, u64::from(iter))
                            .expect("acquire must not raise BorrowMutError")
                            .expect("lease grant");
                        assert!(
                            broker
                                .release(py, grant.slot_index, grant.generation)
                                .expect("release")
                        );
                    });
                }
            }));
        }
        for handle in handles {
            handle.join().expect("worker thread join");
        }
        Python::attach(|py| {
            let stats = py_broker.bind(py).get().stats();
            assert_eq!(stats.active_leases, 0);
            assert_eq!(stats.total_acquired, (threads * 25) as u64);
            assert_eq!(stats.total_released, (threads * 25) as u64);
        });
    }
}
