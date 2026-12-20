use std::sync::Arc;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use vertebra_core::broker::{
    BrokerError, SHM_CACHE_MAX_KEY_BYTES, SharedCache as RsSharedCache,
    SharedCacheStats as RsSharedCacheStats, ShmStatementCache,
    StatementCacheStats as RsStatementCacheStats, StatementPlanEntry,
};
use vertebra_core::shm::ShmRegion;

use super::lease::LeaseBroker;
use super::{broker_err_to_py, extract_bytes_or_str};

#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatementPlan {
    #[pyo3(get)]
    pub sql_hash: u64,
    #[pyo3(get)]
    pub dialect_tag: u8,
    #[pyo3(get)]
    pub param_count: u16,
    #[pyo3(get)]
    pub compiled_sql: Vec<u8>,
    #[pyo3(get)]
    pub param_plan: Vec<u8>,
}

impl From<StatementPlanEntry> for StatementPlan {
    fn from(e: StatementPlanEntry) -> Self {
        Self {
            sql_hash: e.sql_hash,
            dialect_tag: e.dialect_tag,
            param_count: e.param_count,
            compiled_sql: e.compiled_sql,
            param_plan: e.param_plan,
        }
    }
}

#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatementCacheStats {
    #[pyo3(get)]
    pub capacity: u32,
    #[pyo3(get)]
    pub hits: u64,
    #[pyo3(get)]
    pub misses: u64,
    #[pyo3(get)]
    pub inserts: u64,
    #[pyo3(get)]
    pub evictions: u64,
}

impl From<RsStatementCacheStats> for StatementCacheStats {
    fn from(s: RsStatementCacheStats) -> Self {
        Self {
            capacity: s.capacity,
            hits: s.hits,
            misses: s.misses,
            inserts: s.inserts,
            evictions: s.evictions,
        }
    }
}

#[pyclass(frozen, immutable_type)]
#[derive(Clone)]
pub struct StatementCache {
    cache: Arc<ShmStatementCache>,
}

impl StatementCache {
    pub(super) fn from_core(cache: ShmStatementCache) -> Self {
        Self {
            cache: Arc::new(cache),
        }
    }
}

#[pymethods]
impl StatementCache {
    #[new]
    #[pyo3(signature = (capacity=512))]
    pub fn new(capacity: u32) -> PyResult<Self> {
        let req_size = ShmStatementCache::required_size(capacity);
        let region = ShmRegion::create(req_size)
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        let cache = ShmStatementCache::from_region_at_offset(Arc::new(region), 0, capacity, true)
            .map_err(broker_err_to_py)?;
        Ok(Self {
            cache: Arc::new(cache),
        })
    }

    #[staticmethod]
    #[pyo3(signature = (name, capacity=512))]
    pub fn create_named(py: Python<'_>, name: &str, capacity: u32) -> PyResult<Self> {
        let req_size = ShmStatementCache::required_size(capacity);
        #[cfg(any(unix, windows))]
        {
            let region = py
                .detach(|| ShmRegion::create_named(name, req_size))
                .map_err(|e| match e {
                    vertebra_core::shm::ShmError::InUse { owner_pid } => {
                        broker_err_to_py(BrokerError::SegmentInUse { owner_pid })
                    }
                    vertebra_core::shm::ShmError::InitTimeout => {
                        broker_err_to_py(BrokerError::InitTimeout)
                    }
                    vertebra_core::shm::ShmError::Sys(ref io_err)
                        if io_err.kind() == std::io::ErrorKind::PermissionDenied =>
                    {
                        broker_err_to_py(BrokerError::PermissionDenied)
                    }
                    other => pyo3::exceptions::PyRuntimeError::new_err(other.to_string()),
                })?;
            let cache =
                ShmStatementCache::from_region_at_offset(Arc::new(region), 0, capacity, true)
                    .map_err(broker_err_to_py)?;
            Ok(Self {
                cache: Arc::new(cache),
            })
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (py, name, capacity, req_size);
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "named SHM regions only supported on Unix and Windows",
            ))
        }
    }

    #[staticmethod]
    #[pyo3(signature = (name, capacity=512))]
    pub fn open_named(py: Python<'_>, name: &str, capacity: u32) -> PyResult<Self> {
        let req_size = ShmStatementCache::required_size(capacity);
        #[cfg(any(unix, windows))]
        {
            let region = py
                .detach(|| ShmRegion::open_named(name, req_size))
                .map_err(|e| match e {
                    vertebra_core::shm::ShmError::InUse { owner_pid } => {
                        broker_err_to_py(BrokerError::SegmentInUse { owner_pid })
                    }
                    vertebra_core::shm::ShmError::Sys(ref io_err)
                        if io_err.kind() == std::io::ErrorKind::NotFound =>
                    {
                        broker_err_to_py(BrokerError::NotFound)
                    }
                    vertebra_core::shm::ShmError::Sys(ref io_err)
                        if io_err.kind() == std::io::ErrorKind::PermissionDenied =>
                    {
                        broker_err_to_py(BrokerError::PermissionDenied)
                    }
                    other => pyo3::exceptions::PyRuntimeError::new_err(other.to_string()),
                })?;
            let cache =
                ShmStatementCache::from_region_at_offset(Arc::new(region), 0, capacity, false)
                    .map_err(broker_err_to_py)?;
            Ok(Self {
                cache: Arc::new(cache),
            })
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (py, name, capacity, req_size);
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "named SHM regions only supported on Unix and Windows",
            ))
        }
    }

    #[staticmethod]
    #[pyo3(signature = (name, capacity=512))]
    pub fn open_or_create_named(
        py: Python<'_>,
        name: &str,
        capacity: u32,
    ) -> PyResult<(Self, bool)> {
        #[cfg(any(unix, windows))]
        {
            let (cache, created) = py
                .detach(|| ShmStatementCache::open_or_create_named(name, capacity))
                .map_err(broker_err_to_py)?;
            Ok((
                Self {
                    cache: Arc::new(cache),
                },
                created,
            ))
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (py, name, capacity);
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "named SHM regions only supported on Unix and Windows",
            ))
        }
    }

    pub fn unlink(&self) -> bool {
        self.cache.unlink()
    }

    #[getter]
    pub fn owner_pid(&self) -> Option<u32> {
        self.cache.owner_pid()
    }

    pub fn lookup(&self, dialect_tag: u8, raw_sql: &[u8]) -> Option<StatementPlan> {
        self.cache
            .lookup(dialect_tag, raw_sql)
            .map(StatementPlan::from)
    }

    pub fn insert(
        &self,
        dialect_tag: u8,
        raw_sql: &[u8],
        param_count: u16,
        compiled_sql: &[u8],
        param_plan: &[u8],
    ) -> bool {
        self.cache
            .insert(dialect_tag, raw_sql, param_count, compiled_sql, param_plan)
    }

    pub fn stats(&self) -> StatementCacheStats {
        StatementCacheStats::from(self.cache.stats())
    }

    #[pyo3(signature = (dialect_tag, raw_sql=None))]
    pub fn invalidate(&self, dialect_tag: u8, raw_sql: Option<&[u8]>) -> u32 {
        self.cache.invalidate(dialect_tag, raw_sql)
    }

    pub fn invalidate_all(&self) {
        self.cache.invalidate_all();
    }

    #[getter]
    pub fn capacity(&self) -> u32 {
        self.cache.capacity()
    }
}

#[pyclass(frozen, immutable_type)]
#[derive(Debug, Clone, Copy)]
pub struct SharedCacheStats {
    #[pyo3(get)]
    pub capacity: u32,
    #[pyo3(get)]
    pub max_entries: u32,
    #[pyo3(get)]
    pub capacity_bytes: u64,
    #[pyo3(get)]
    pub hits: u64,
    #[pyo3(get)]
    pub misses: u64,
    #[pyo3(get)]
    pub sets: u64,
    #[pyo3(get)]
    pub evictions: u64,
    #[pyo3(get)]
    pub expirations: u64,
    #[pyo3(get)]
    pub max_value_bytes: u32,
    #[pyo3(get)]
    pub arena_bytes: u64,
}

impl From<RsSharedCacheStats> for SharedCacheStats {
    fn from(s: RsSharedCacheStats) -> Self {
        Self {
            capacity: s.capacity,
            max_entries: s.max_entries,
            capacity_bytes: s.capacity_bytes,
            hits: s.hits,
            misses: s.misses,
            sets: s.sets,
            evictions: s.evictions,
            expirations: s.expirations,
            max_value_bytes: s.max_value_bytes,
            arena_bytes: s.arena_bytes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedTtl {
    Immortal,
    ExpireNow,
    DurationNs(u64),
}

fn parse_py_ttl(ttl: Option<f64>) -> PyResult<ParsedTtl> {
    match ttl {
        None => Ok(ParsedTtl::Immortal),
        Some(t) if !t.is_finite() => Err(PyValueError::new_err("ttl must be a finite number")),
        Some(t) if t <= 0.0 => Ok(ParsedTtl::ExpireNow),
        Some(t) => {
            let scaled = t * 1_000_000_000.0;
            let ns = if scaled >= (u64::MAX as f64) {
                u64::MAX
            } else {
                (scaled.ceil() as u64).max(1)
            };
            Ok(ParsedTtl::DurationNs(ns))
        }
    }
}

#[pyclass(frozen, immutable_type)]
#[derive(Clone)]
pub struct SharedCache {
    cache: Arc<RsSharedCache>,
}

#[pymethods]
impl SharedCache {
    #[new]
    #[pyo3(signature = (name, capacity_bytes=1_048_576, max_entries=1024, max_value_bytes=856, arena_bytes=0))]
    pub fn new(
        py: Python<'_>,
        name: &str,
        capacity_bytes: usize,
        max_entries: u32,
        max_value_bytes: usize,
        arena_bytes: usize,
    ) -> PyResult<Self> {
        #[cfg(any(unix, windows))]
        {
            let (cache, _created) = py
                .detach(|| {
                    RsSharedCache::open_or_create_named(
                        name,
                        capacity_bytes,
                        max_entries,
                        max_value_bytes,
                        arena_bytes,
                    )
                })
                .map_err(broker_err_to_py)?;
            Ok(Self {
                cache: Arc::new(cache),
            })
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (
                py,
                name,
                capacity_bytes,
                max_entries,
                max_value_bytes,
                arena_bytes,
            );
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "SharedCache requires Unix or Windows shared memory",
            ))
        }
    }

    #[pyo3(signature = (key))]
    pub fn get<'py>(
        &self,
        py: Python<'py>,
        key: &Bound<'_, PyAny>,
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let key_bytes = extract_bytes_or_str(key)?;
        let val = py.detach(|| self.cache.get(&key_bytes));
        Ok(val.map(|b| PyBytes::new(py, &b)))
    }

    #[pyo3(signature = (key, value, ttl=None))]
    pub fn set(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        value: &Bound<'_, PyAny>,
        ttl: Option<f64>,
    ) -> PyResult<bool> {
        let key_bytes = extract_bytes_or_str(key)?;
        let val_bytes = extract_bytes_or_str(value)?;
        let parsed_ttl = parse_py_ttl(ttl)?;
        let ok = match parsed_ttl {
            ParsedTtl::Immortal => py.detach(|| self.cache.set(&key_bytes, &val_bytes, None)),
            ParsedTtl::DurationNs(ns) => {
                py.detach(|| self.cache.set(&key_bytes, &val_bytes, Some(ns)))
            }
            ParsedTtl::ExpireNow => {
                if key_bytes.is_empty()
                    || key_bytes.len() > SHM_CACHE_MAX_KEY_BYTES
                    || val_bytes.len() > self.cache.max_value_bytes()
                {
                    false
                } else {
                    py.detach(|| {
                        self.cache.delete(&key_bytes);
                        true
                    })
                }
            }
        };
        Ok(ok)
    }

    #[pyo3(signature = (key))]
    pub fn delete(&self, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<bool> {
        let key_bytes = extract_bytes_or_str(key)?;
        let ok = py.detach(|| self.cache.delete(&key_bytes));
        Ok(ok)
    }

    #[pyo3(signature = (key, value, ttl=None))]
    pub fn add(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        value: &Bound<'_, PyAny>,
        ttl: Option<f64>,
    ) -> PyResult<bool> {
        let key_bytes = extract_bytes_or_str(key)?;
        let val_bytes = extract_bytes_or_str(value)?;
        let parsed_ttl = parse_py_ttl(ttl)?;
        let ok = match parsed_ttl {
            ParsedTtl::Immortal => py.detach(|| self.cache.add(&key_bytes, &val_bytes, None, true)),
            ParsedTtl::DurationNs(ns) => {
                py.detach(|| self.cache.add(&key_bytes, &val_bytes, Some(ns), true))
            }
            ParsedTtl::ExpireNow => {
                if key_bytes.is_empty()
                    || key_bytes.len() > SHM_CACHE_MAX_KEY_BYTES
                    || val_bytes.len() > self.cache.max_value_bytes()
                {
                    false
                } else {
                    py.detach(|| !self.cache.has_key(&key_bytes))
                }
            }
        };
        Ok(ok)
    }

    #[pyo3(signature = (key, delta=1))]
    pub fn incr(&self, py: Python<'_>, key: &Bound<'_, PyAny>, delta: i64) -> PyResult<i64> {
        let key_bytes = extract_bytes_or_str(key)?;
        py.detach(|| self.cache.incr(&key_bytes, delta))
            .map_err(broker_err_to_py)
    }

    #[pyo3(signature = (key, delta=1))]
    pub fn decr(&self, py: Python<'_>, key: &Bound<'_, PyAny>, delta: i64) -> PyResult<i64> {
        let key_bytes = extract_bytes_or_str(key)?;
        py.detach(|| self.cache.decr(&key_bytes, delta))
            .map_err(broker_err_to_py)
    }

    #[pyo3(signature = (key, ttl=None))]
    pub fn touch(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        ttl: Option<f64>,
    ) -> PyResult<bool> {
        let key_bytes = extract_bytes_or_str(key)?;
        let parsed_ttl = parse_py_ttl(ttl)?;
        let ok = match parsed_ttl {
            ParsedTtl::Immortal => py.detach(|| self.cache.touch(&key_bytes, None)),
            ParsedTtl::DurationNs(ns) => py.detach(|| self.cache.touch(&key_bytes, Some(ns))),
            ParsedTtl::ExpireNow => py.detach(|| self.cache.delete(&key_bytes)),
        };
        Ok(ok)
    }

    #[pyo3(signature = (key))]
    pub fn has_key(&self, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<bool> {
        let key_bytes = extract_bytes_or_str(key)?;
        let ok = py.detach(|| self.cache.has_key(&key_bytes));
        Ok(ok)
    }

    #[pyo3(signature = (prefix))]
    pub fn invalidate_prefix(&self, py: Python<'_>, prefix: &Bound<'_, PyAny>) -> PyResult<u32> {
        let prefix_bytes = extract_bytes_or_str(prefix)?;
        let count = py.detach(|| self.cache.invalidate_prefix(&prefix_bytes));
        Ok(count)
    }

    pub fn clear(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.cache.clear());
        Ok(())
    }

    pub fn stats(&self, py: Python<'_>) -> PyResult<SharedCacheStats> {
        let s = py.detach(|| self.cache.stats());
        Ok(s.into())
    }

    pub fn close(&self) -> PyResult<()> {
        Ok(())
    }

    pub fn unlink(&self, py: Python<'_>) -> PyResult<bool> {
        let ok = py.detach(|| self.cache.unlink());
        Ok(ok)
    }

    #[pyo3(signature = (broker))]
    pub fn attach_lease_table(&self, broker: &LeaseBroker) -> PyResult<()> {
        self.cache.attach_lease_table(broker.table());
        Ok(())
    }

    #[pyo3(signature = (max_frames=64))]
    pub fn drain_invalidations<'py>(
        &self,
        py: Python<'py>,
        max_frames: usize,
    ) -> PyResult<Vec<Bound<'py, PyBytes>>> {
        let frames = py.detach(|| self.cache.drain_invalidations(max_frames));
        Ok(frames.into_iter().map(|b| PyBytes::new(py, &b)).collect())
    }

    #[getter]
    pub fn capacity(&self) -> u32 {
        self.cache.capacity()
    }

    #[getter]
    pub fn max_value_bytes(&self) -> usize {
        self.cache.max_value_bytes()
    }

    #[getter]
    pub fn arena_bytes(&self) -> usize {
        self.cache.arena_bytes()
    }
}
