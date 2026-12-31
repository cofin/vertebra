use std::sync::Arc;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyString};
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

    #[getter]
    pub fn invalidation_epoch(&self) -> u64 {
        self.cache.invalidation_epoch()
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

fn with_key_bytes<R>(key: &Bound<'_, PyAny>, f: impl FnOnce(&[u8]) -> PyResult<R>) -> PyResult<R> {
    if let Ok(b) = key.cast::<PyBytes>() {
        return f(b.as_bytes());
    }
    if let Ok(s) = key.cast::<PyString>() {
        return f(s.to_str()?.as_bytes());
    }
    let owned = key.extract::<Vec<u8>>()?;
    f(&owned)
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
        with_key_bytes(key, |key_bytes| {
            if let Some(inline_result) = self
                .cache
                .try_get_inline_with(key_bytes, |slice| PyBytes::new(py, slice))
            {
                return Ok(inline_result);
            }
            let val = py.detach(|| self.cache.get(key_bytes));
            Ok(val.map(|b| PyBytes::new(py, &b)))
        })
    }

    #[pyo3(signature = (key, value, ttl=None))]
    pub fn set(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        value: &Bound<'_, PyAny>,
        ttl: Option<f64>,
    ) -> PyResult<bool> {
        let parsed_ttl = parse_py_ttl(ttl)?;
        with_key_bytes(key, |key_bytes| {
            with_key_bytes(value, |val_bytes| {
                let ok = match parsed_ttl {
                    ParsedTtl::Immortal => self
                        .cache
                        .try_set_inline(key_bytes, val_bytes, None)
                        .unwrap_or_else(|| {
                            py.detach(|| self.cache.set(key_bytes, val_bytes, None))
                        }),
                    ParsedTtl::DurationNs(ns) => self
                        .cache
                        .try_set_inline(key_bytes, val_bytes, Some(ns))
                        .unwrap_or_else(|| {
                            py.detach(|| self.cache.set(key_bytes, val_bytes, Some(ns)))
                        }),
                    ParsedTtl::ExpireNow => {
                        if key_bytes.is_empty()
                            || key_bytes.len() > SHM_CACHE_MAX_KEY_BYTES
                            || val_bytes.len() > self.cache.max_value_bytes()
                        {
                            false
                        } else {
                            let _ = self
                                .cache
                                .try_delete_inline(key_bytes)
                                .unwrap_or_else(|| py.detach(|| self.cache.delete(key_bytes)));
                            true
                        }
                    }
                };
                Ok(ok)
            })
        })
    }

    #[pyo3(signature = (key))]
    pub fn delete(&self, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<bool> {
        with_key_bytes(key, |key_bytes| {
            Ok(self
                .cache
                .try_delete_inline(key_bytes)
                .unwrap_or_else(|| py.detach(|| self.cache.delete(key_bytes))))
        })
    }

    #[pyo3(signature = (key, value, ttl=None))]
    pub fn add(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        value: &Bound<'_, PyAny>,
        ttl: Option<f64>,
    ) -> PyResult<bool> {
        let parsed_ttl = parse_py_ttl(ttl)?;
        with_key_bytes(key, |key_bytes| {
            with_key_bytes(value, |val_bytes| {
                let ok = match parsed_ttl {
                    ParsedTtl::Immortal => self
                        .cache
                        .try_add_inline(key_bytes, val_bytes, None, true)
                        .unwrap_or_else(|| {
                            py.detach(|| self.cache.add(key_bytes, val_bytes, None, true))
                        }),
                    ParsedTtl::DurationNs(ns) => self
                        .cache
                        .try_add_inline(key_bytes, val_bytes, Some(ns), true)
                        .unwrap_or_else(|| {
                            py.detach(|| self.cache.add(key_bytes, val_bytes, Some(ns), true))
                        }),
                    ParsedTtl::ExpireNow => {
                        if key_bytes.is_empty()
                            || key_bytes.len() > SHM_CACHE_MAX_KEY_BYTES
                            || val_bytes.len() > self.cache.max_value_bytes()
                        {
                            false
                        } else if let Some(found) = self.cache.try_has_key(key_bytes) {
                            !found
                        } else {
                            py.detach(|| !self.cache.has_key(key_bytes))
                        }
                    }
                };
                Ok(ok)
            })
        })
    }

    #[pyo3(signature = (key, delta=1))]
    pub fn incr(&self, py: Python<'_>, key: &Bound<'_, PyAny>, delta: i64) -> PyResult<i64> {
        with_key_bytes(key, |key_bytes| {
            self.cache
                .try_incr_inline(key_bytes, delta)
                .unwrap_or_else(|| py.detach(|| self.cache.incr(key_bytes, delta)))
                .map_err(broker_err_to_py)
        })
    }

    #[pyo3(signature = (key, delta=1))]
    pub fn incr_existing(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        delta: i64,
    ) -> PyResult<Option<i64>> {
        with_key_bytes(key, |key_bytes| {
            self.cache
                .try_incr_existing_inline(key_bytes, delta)
                .unwrap_or_else(|| py.detach(|| self.cache.incr_existing(key_bytes, delta)))
                .map_err(broker_err_to_py)
        })
    }

    #[pyo3(signature = (key, delta=1))]
    pub fn decr(&self, py: Python<'_>, key: &Bound<'_, PyAny>, delta: i64) -> PyResult<i64> {
        with_key_bytes(key, |key_bytes| {
            self.cache
                .try_decr_inline(key_bytes, delta)
                .unwrap_or_else(|| py.detach(|| self.cache.decr(key_bytes, delta)))
                .map_err(broker_err_to_py)
        })
    }

    #[pyo3(signature = (key, ttl=None))]
    pub fn touch(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        ttl: Option<f64>,
    ) -> PyResult<bool> {
        let parsed_ttl = parse_py_ttl(ttl)?;
        with_key_bytes(key, |key_bytes| {
            let ok = match parsed_ttl {
                ParsedTtl::Immortal => self
                    .cache
                    .try_touch_inline(key_bytes, None)
                    .unwrap_or_else(|| py.detach(|| self.cache.touch(key_bytes, None))),
                ParsedTtl::DurationNs(ns) => self
                    .cache
                    .try_touch_inline(key_bytes, Some(ns))
                    .unwrap_or_else(|| py.detach(|| self.cache.touch(key_bytes, Some(ns)))),
                ParsedTtl::ExpireNow => self
                    .cache
                    .try_delete_inline(key_bytes)
                    .unwrap_or_else(|| py.detach(|| self.cache.delete(key_bytes))),
            };
            Ok(ok)
        })
    }

    #[pyo3(signature = (key))]
    pub fn has_key(&self, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<bool> {
        with_key_bytes(key, |key_bytes| {
            if let Some(found) = self.cache.try_has_key(key_bytes) {
                return Ok(found);
            }
            Ok(py.detach(|| self.cache.has_key(key_bytes)))
        })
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

    pub fn stats(&self) -> PyResult<SharedCacheStats> {
        Ok(self.cache.stats().into())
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    use super::*;

    static TEST_CACHE_SEQ: AtomicU64 = AtomicU64::new(0);

    struct UnlinkGuard(Arc<RsSharedCache>);

    impl Drop for UnlinkGuard {
        fn drop(&mut self) {
            let _ = self.0.unlink();
        }
    }

    #[test]
    fn shared_cache_py_inline_arena_miss_and_expired() {
        Python::attach(|py| {
            let seq = TEST_CACHE_SEQ.fetch_add(1, Ordering::Relaxed);
            let name = format!("vtb-pyc-{}-{seq}", std::process::id());
            let cache = SharedCache::new(py, &name, 262_144, 64, 8192, 131_072).unwrap();
            let guard = UnlinkGuard(Arc::clone(&cache.cache));
            let k_miss = PyString::new(py, "missing");
            assert!(cache.get(py, k_miss.as_any()).unwrap().is_none());
            assert!(!cache.has_key(py, k_miss.as_any()).unwrap());

            let k_inline = PyString::new(py, "inline");
            let v_inline = PyBytes::new(py, &vec![b'i'; 856]);
            assert!(
                cache
                    .set(py, k_inline.as_any(), v_inline.as_any(), None)
                    .unwrap()
            );
            assert!(cache.has_key(py, k_inline.as_any()).unwrap());
            let got_inline = cache.get(py, k_inline.as_any()).unwrap().unwrap();
            assert_eq!(got_inline.as_bytes(), v_inline.as_bytes());

            let k_arena = PyBytes::new(py, b"arena");
            let v_arena = PyBytes::new(py, &vec![b'a'; 2048]);
            assert!(
                cache
                    .set(py, k_arena.as_any(), v_arena.as_any(), None)
                    .unwrap()
            );
            assert!(cache.has_key(py, k_arena.as_any()).unwrap());
            let got_arena = cache.get(py, k_arena.as_any()).unwrap().unwrap();
            assert_eq!(got_arena.as_bytes(), v_arena.as_bytes());

            let k_exp = PyString::new(py, "exp");
            let v_exp = PyBytes::new(py, b"soon");
            assert!(
                cache
                    .set(py, k_exp.as_any(), v_exp.as_any(), Some(0.01))
                    .unwrap()
            );
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut expired = false;
            while Instant::now() < deadline {
                if cache.get(py, k_exp.as_any()).unwrap().is_none() {
                    expired = true;
                    break;
                }
                py.detach(|| std::thread::sleep(Duration::from_millis(5)));
            }
            assert!(expired, "expected cache entry to expire within deadline");
            assert!(!cache.has_key(py, k_exp.as_any()).unwrap());

            assert!(cache.unlink(py).unwrap());
            drop(guard);
        });
    }

    #[test]
    fn statement_cache_exposes_invalidation_epoch() {
        let req_size = ShmStatementCache::required_size(16);
        let region = ShmRegion::create_in_process(req_size).unwrap();
        let core = ShmStatementCache::from_region_at_offset(Arc::new(region), 0, 16, true).unwrap();
        let cache = StatementCache::from_core(core);
        assert_eq!(cache.invalidation_epoch(), 0);

        assert!(cache.insert(1, b"SELECT 1", 0, b"SELECT 1", b""));
        let after_insert = cache.invalidation_epoch();
        assert_eq!(cache.invalidate(1, Some(b"SELECT missing")), 0);
        let after_miss_invalidate = cache.invalidation_epoch();
        assert!(after_miss_invalidate > after_insert);

        assert!(cache.insert(1, b"SELECT 1", 0, b"SELECT 1 AS one", b""));
        let after_overwrite = cache.invalidation_epoch();
        assert!(after_overwrite > after_miss_invalidate);

        cache.invalidate_all();
        assert!(cache.invalidation_epoch() > after_overwrite);
    }
}
