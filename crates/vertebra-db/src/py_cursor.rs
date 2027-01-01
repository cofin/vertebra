//! Shared PEP 249 buffered cursor state, generic SQL plan LRU cache, and column-description helpers
//! for `vertebra-*` SQL PyO3 extensions.

use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

use pyo3::exceptions::{PyModuleNotFoundError, PyTypeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBytes, PyDict, PyList, PyString, PyTuple, PyWeakrefMethods, PyWeakrefReference,
};
use rustc_hash::FxHashMap;

use crate::py_errors::{cursor_interface_err, cursor_programming_err};

/// Convert a slice of column names into a Python tuple of `str` via `PyTuple_New` + `PyTuple_SET_ITEM`.
#[inline]
pub fn names_to_py_tuple<'py, S: AsRef<str>>(
    py: Python<'py>,
    names: &[S],
) -> PyResult<Bound<'py, PyTuple>> {
    let len = isize::try_from(names.len())
        .map_err(|_| PyValueError::new_err("column count exceeds Python tuple capacity"))?;
    // SAFETY: `py` proves the calling thread is attached; `PyTuple_New(len)` returns a new tuple
    // whose slots we populate before returning.
    let ptr = unsafe { ffi::PyTuple_New(len) };
    if ptr.is_null() {
        return Err(PyErr::fetch(py));
    }
    // SAFETY: `ptr` is a newly allocated owned `PyTuple` of length `len`.
    let tuple = unsafe { Bound::from_owned_ptr(py, ptr).cast_into_unchecked::<PyTuple>() };
    for (idx, name) in names.iter().enumerate() {
        let s = PyString::new(py, name.as_ref());
        // SAFETY: `idx < len` and `into_ptr` transfers one owned reference to slot `idx`.
        unsafe {
            ffi::PyTuple_SET_ITEM(tuple.as_ptr(), idx as ffi::Py_ssize_t, s.into_ptr());
        }
    }
    Ok(tuple)
}

/// Default per-process capacity for compiled SQL/parameter plan LRU caches.
pub const DEFAULT_PLAN_CACHE_CAPACITY: usize = 512;

/// JSON column decoding mode shared across buffered SQL drivers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JsonDecodeMode {
    /// Decode JSON text into Python objects.
    #[default]
    Decode,
    /// Return raw JSON strings without decoding.
    Raw,
}

impl JsonDecodeMode {
    /// Parse `'decode'` or `'raw'`, raising `ValueError` otherwise.
    pub fn parse(mode: &str) -> PyResult<Self> {
        match mode {
            "decode" => Ok(Self::Decode),
            "raw" => Ok(Self::Raw),
            _ => Err(PyValueError::new_err(
                "json_decode_mode must be 'decode' or 'raw'",
            )),
        }
    }

    /// Parse an optional mode, defaulting `None` to [`JsonDecodeMode::Decode`].
    pub fn parse_opt(mode: Option<&str>) -> PyResult<Self> {
        match mode {
            None => Ok(Self::Decode),
            Some(value) => Self::parse(value),
        }
    }
}

/// Reason a typed-row cursor rejects an operation based on its current state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorStateError {
    Closed,
    InvalidArraysize,
    NegativeFetchSize,
}

/// Shared PEP 249 row-queue state for drivers that buffer Rust-typed rows instead of `PyTuple`s.
#[derive(Debug)]
pub struct TypedCursorRows<R> {
    pub closed: bool,
    pub description: Option<Py<PyTuple>>,
    pub rows: VecDeque<R>,
    pub rowcount: i64,
    pub arraysize: usize,
}

impl<R> TypedCursorRows<R> {
    /// Construct an empty, open row buffer with `arraysize = 1`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            closed: false,
            description: None,
            rows: VecDeque::new(),
            rowcount: -1,
            arraysize: 1,
        }
    }

    /// Return `Err(CursorStateError::Closed)` when the cursor is closed.
    pub const fn require_open(&self) -> Result<(), CursorStateError> {
        if self.closed {
            Err(CursorStateError::Closed)
        } else {
            Ok(())
        }
    }

    /// Replace buffered rows and `rowcount`, clearing any cached `description`.
    pub fn install(&mut self, rows: Vec<R>, rowcount: i64) {
        self.description = None;
        self.rows = VecDeque::from(rows);
        self.rowcount = rowcount;
    }

    /// Drop buffered rows and reset statement metadata.
    pub fn clear(&mut self) {
        self.description = None;
        self.rows = VecDeque::new();
        self.rowcount = -1;
    }

    /// Pop the next buffered row if the cursor is open.
    pub fn take_one(&mut self) -> Result<Option<R>, CursorStateError> {
        self.require_open()?;
        Ok(self.rows.pop_front())
    }

    /// Drain up to `size` (or `arraysize` when `None`) buffered rows.
    pub fn take_many(&mut self, size: Option<i64>) -> Result<Vec<R>, CursorStateError> {
        self.require_open()?;
        let wanted = match size {
            None => self.arraysize,
            Some(n) => usize::try_from(n).map_err(|_| CursorStateError::NegativeFetchSize)?,
        };
        let count = wanted.min(self.rows.len());
        Ok(self.rows.drain(..count).collect())
    }

    /// Drain all remaining buffered rows.
    pub fn take_all(&mut self) -> Result<Vec<R>, CursorStateError> {
        self.require_open()?;
        Ok(std::mem::take(&mut self.rows).into())
    }

    /// Update `arraysize`, rejecting values below `1`.
    pub fn set_arraysize(&mut self, value: i64) -> Result<(), CursorStateError> {
        match usize::try_from(value) {
            Ok(size) if size >= 1 => {
                self.arraysize = size;
                Ok(())
            }
            _ => Err(CursorStateError::InvalidArraysize),
        }
    }

    /// Mark the cursor closed and drop buffered rows.
    pub fn close(&mut self) {
        self.closed = true;
        self.clear();
    }
}

impl<R> Default for TypedCursorRows<R> {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
struct LruNode<V> {
    entry: Option<(Arc<str>, V)>,
    prev: Option<usize>,
    next: Option<usize>,
    next_free: Option<usize>,
}

/// Bounded SQL plan cache. The head is most recently used. Eviction and removal reuse
/// slots via a free list so node indices remain stable until the cache is cleared.
#[derive(Debug)]
pub struct PlanLruCache<V> {
    capacity: usize,
    index: HashMap<Arc<str>, usize>,
    nodes: Vec<LruNode<V>>,
    head: Option<usize>,
    tail: Option<usize>,
    free: Option<usize>,
}

impl<V: Clone> PlanLruCache<V> {
    /// Construct a bounded LRU cache holding at most `capacity` entries (clamped to `>= 1`).
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        let initial = capacity.min(256);
        Self {
            capacity,
            index: HashMap::with_capacity(initial),
            nodes: Vec::with_capacity(initial),
            head: None,
            tail: None,
            free: None,
        }
    }

    fn detach(&mut self, idx: usize) {
        let LruNode { prev, next, .. } = self.nodes[idx];
        if let Some(prev) = prev {
            self.nodes[prev].next = next;
        } else {
            self.head = next;
        }
        if let Some(next) = next {
            self.nodes[next].prev = prev;
        } else {
            self.tail = prev;
        }
        self.nodes[idx].prev = None;
        self.nodes[idx].next = None;
    }

    fn push_front(&mut self, idx: usize) {
        self.nodes[idx].prev = None;
        self.nodes[idx].next = self.head;
        if let Some(head) = self.head {
            self.nodes[head].prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
    }

    /// Look up `key`, promoting it to most-recently-used on hit and returning a shared reference.
    pub fn get_ref(&mut self, key: &str) -> Option<&V> {
        let &idx = self.index.get(key)?;
        if self.head != Some(idx) {
            self.detach(idx);
            self.push_front(idx);
        }
        self.nodes[idx].entry.as_ref().map(|(_, v)| v)
    }

    /// Look up `key`, promoting it to most-recently-used on hit.
    pub fn get(&mut self, key: &str) -> Option<V> {
        self.get_ref(key).cloned()
    }

    /// Return the cached plan on a hit or insert `value`, returning `(stored, evicted)`.
    pub fn insert_with_evicted(&mut self, key: impl Into<Arc<str>>, value: V) -> (V, Option<V>) {
        let key: Arc<str> = key.into();
        if let Some(existing) = self.get(key.as_ref()) {
            return (existing, None);
        }
        let mut evicted = None;
        let idx = if let Some(free_idx) = self.free {
            self.free = self.nodes[free_idx].next_free;
            self.nodes[free_idx].next_free = None;
            free_idx
        } else if self.index.len() == self.capacity {
            let tail = self.tail.expect("a full cache has a tail");
            self.detach(tail);
            if let Some((old_key, old_val)) = self.nodes[tail].entry.take() {
                self.index.remove(old_key.as_ref());
                evicted = Some(old_val);
            }
            tail
        } else {
            self.nodes.push(LruNode {
                entry: None,
                prev: None,
                next: None,
                next_free: None,
            });
            self.nodes.len() - 1
        };
        self.nodes[idx].entry = Some((Arc::clone(&key), value.clone()));
        self.index.insert(key, idx);
        self.push_front(idx);
        (value, evicted)
    }

    /// Return the cached plan on a hit or insert `value`, evicting the oldest plan if full.
    pub fn insert(&mut self, key: Box<str>, value: V) -> V {
        self.insert_with_evicted(key, value).0
    }

    /// Remove `key` from the cache in O(1), returning its value if present.
    pub fn remove(&mut self, key: &str) -> Option<V> {
        let idx = self.index.remove(key)?;
        self.detach(idx);
        let removed = self.nodes[idx].entry.take().map(|(_, v)| v);
        self.nodes[idx].next_free = self.free;
        self.free = Some(idx);
        removed
    }

    /// Remove and return all cached values from least-recently-used to most-recently-used.
    pub fn drain_values(&mut self) -> Vec<V> {
        let mut out = Vec::with_capacity(self.index.len());
        let mut cursor = self.tail;
        while let Some(idx) = cursor {
            cursor = self.nodes[idx].prev;
            if let Some((_, val)) = self.nodes[idx].entry.take() {
                out.push(val);
            }
        }
        self.clear();
        out
    }

    /// Return the current number of cached entries.
    pub fn len(&self) -> usize {
        self.index.len()
    }

    /// Return `true` when the cache holds no entries.
    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    /// Remove all cached entries.
    pub fn clear(&mut self) {
        self.index.clear();
        self.nodes.clear();
        self.head = None;
        self.tail = None;
        self.free = None;
    }
}

const PLAN_CACHE_SHARDS: usize = 16;

/// 16-shard mutex-guarded [`PlanLruCache`] reducing contention under free-threaded Python.
pub struct ShardedPlanCache<V> {
    shards: [Mutex<PlanLruCache<V>>; PLAN_CACHE_SHARDS],
}

impl<V: Clone> ShardedPlanCache<V> {
    /// Construct a sharded cache with approximately `total_capacity` entries split across 16 shards.
    #[must_use]
    pub fn new(total_capacity: usize) -> Self {
        let per_shard = (total_capacity / PLAN_CACHE_SHARDS).max(1);
        Self {
            shards: std::array::from_fn(|_| Mutex::new(PlanLruCache::new(per_shard))),
        }
    }

    #[inline]
    fn shard_for(&self, key: &str) -> &Mutex<PlanLruCache<V>> {
        let hash = vertebra_core::util::fnv1a_64(key.as_bytes()) as usize;
        &self.shards[hash & (PLAN_CACHE_SHARDS - 1)]
    }

    /// Look up `key` inside its shard.
    pub fn get(&self, key: &str) -> Option<V> {
        lock_state(self.shard_for(key)).get(key)
    }

    /// Insert `value` for `key` inside its shard, returning the stored entry.
    pub fn insert(&self, key: impl Into<Arc<str>>, value: V) -> V {
        let key: Arc<str> = key.into();
        lock_state(self.shard_for(key.as_ref()))
            .insert_with_evicted(key, value)
            .0
    }

    /// Return the cached value for `key`, invoking `build` without holding any shard lock on miss.
    pub fn get_or_try_insert<E>(
        &self,
        key: &str,
        build: impl FnOnce() -> Result<V, E>,
    ) -> Result<V, E> {
        let shard = self.shard_for(key);
        if let Some(hit) = lock_state(shard).get(key) {
            return Ok(hit);
        }
        let built = build()?;
        Ok(lock_state(shard).insert_with_evicted(key, built).0)
    }

    /// Return the total entry count across all shards.
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| lock_state(s).len()).sum()
    }

    /// Return `true` when every shard is empty.
    pub fn is_empty(&self) -> bool {
        self.shards.iter().all(|s| lock_state(s).is_empty())
    }

    /// Clear every shard.
    pub fn clear(&self) {
        for shard in &self.shards {
            lock_state(shard).clear();
        }
    }
}

/// Buffered result and PEP 249 state shared by sync and async Python cursors.
pub struct BufferedCursorState {
    pub rows: Vec<Py<PyTuple>>,
    pub pos: usize,
    pub description: Option<Py<PyTuple>>,
    pub rowcount: i64,
    pub lastrowid: Option<Py<PyAny>>,
    pub arraysize: usize,
    pub executed: bool,
    pub closed: bool,
}

impl Default for BufferedCursorState {
    fn default() -> Self {
        Self::new()
    }
}

impl BufferedCursorState {
    /// Construct a fresh cursor state with `rowcount = -1` and `arraysize = 1`.
    pub const fn new() -> Self {
        Self {
            rows: Vec::new(),
            pos: 0,
            description: None,
            rowcount: -1,
            lastrowid: None,
            arraysize: 1,
            executed: false,
            closed: false,
        }
    }

    /// Return `InterfaceError` when the cursor has been closed.
    pub fn ensure_open(&self, py: Python<'_>) -> PyResult<()> {
        if self.closed {
            Err(cursor_interface_err(py, "cursor is closed"))
        } else {
            Ok(())
        }
    }

    /// Replace the buffered result with a new execution outcome.
    pub fn store(
        &mut self,
        description: Option<Py<PyTuple>>,
        rows: Vec<Py<PyTuple>>,
        rowcount: i64,
        lastrowid: Option<Py<PyAny>>,
    ) {
        self.rows = rows;
        self.pos = 0;
        self.description = description;
        self.rowcount = rowcount;
        self.lastrowid = lastrowid;
        self.executed = true;
    }

    /// Clear any buffered result and reset statement attributes after a failed execute or close.
    pub fn clear_result(&mut self) {
        self.rows.clear();
        self.pos = 0;
        self.description = None;
        self.rowcount = -1;
        self.lastrowid = None;
        self.executed = false;
    }

    /// Fetch the next buffered row, or `None` when no result set is active or rows are exhausted.
    pub fn fetchone(&mut self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        self.ensure_open(py)?;
        if self.description.is_none() || self.pos >= self.rows.len() {
            return Ok(None);
        }
        let row = self.rows[self.pos].clone_ref(py);
        self.pos += 1;
        Ok(Some(row))
    }

    /// Fetch up to `size` (or `self.arraysize`) buffered rows as a Python `list[tuple]`.
    pub fn fetchmany(&mut self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<PyList>> {
        self.ensure_open(py)?;
        let count = match size {
            Some(n) if n < 0 => {
                return Err(cursor_programming_err(
                    py,
                    "fetchmany size must be non-negative",
                ));
            }
            Some(n) => usize::try_from(n).unwrap_or(usize::MAX),
            None => self.arraysize,
        };
        if self.description.is_none() || count == 0 || self.pos >= self.rows.len() {
            return Ok(PyList::empty(py).unbind());
        }
        let end = self.pos.saturating_add(count).min(self.rows.len());
        let list = PyList::new(py, &self.rows[self.pos..end])?;
        self.pos = end;
        Ok(list.unbind())
    }

    /// Fetch all remaining buffered rows as a Python `list[tuple]`.
    pub fn fetchall(&mut self, py: Python<'_>) -> PyResult<Py<PyList>> {
        self.ensure_open(py)?;
        if self.description.is_none() || self.pos >= self.rows.len() {
            return Ok(PyList::empty(py).unbind());
        }
        let list = PyList::new(py, &self.rows[self.pos..])?;
        self.pos = self.rows.len();
        Ok(list.unbind())
    }

    /// Return a cloned reference to the active PEP 249 `description` tuple, if any.
    pub fn description(&self, py: Python<'_>) -> Option<Py<PyTuple>> {
        self.description.as_ref().map(|d| d.clone_ref(py))
    }

    /// Return the PEP 249 `rowcount` for the last executed statement (`-1` when unavailable).
    pub const fn rowcount(&self) -> i64 {
        self.rowcount
    }

    /// Return a cloned reference to the PEP 249 `lastrowid` value, if any.
    pub fn lastrowid(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.lastrowid.as_ref().map(|v| v.clone_ref(py))
    }

    /// Return the PEP 249 `arraysize` default row count for `fetchmany`.
    pub const fn arraysize(&self) -> usize {
        self.arraysize
    }

    /// Validate and update `arraysize` (`>= 1`).
    pub fn set_arraysize(&mut self, py: Python<'_>, value: i64) -> PyResult<()> {
        match usize::try_from(value) {
            Ok(size) if size >= 1 => {
                self.arraysize = size;
                Ok(())
            }
            _ => Err(cursor_programming_err(
                py,
                "arraysize must be a positive integer",
            )),
        }
    }

    /// Close the cursor and discard any buffered rows or metadata.
    pub fn close(&mut self) {
        self.closed = true;
        self.clear_result();
    }
}

/// Acquire a cursor state mutex, recovering the inner guard if a previous holder panicked.
pub fn lock_state<S>(state: &Mutex<S>) -> MutexGuard<'_, S> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Cursor state that can clear its buffered result set and reset statement attributes.
pub trait CursorResultState {
    /// Clear any buffered result and reset statement attributes after a failed call or close.
    fn clear_result(&mut self);
}

impl CursorResultState for BufferedCursorState {
    fn clear_result(&mut self) {
        BufferedCursorState::clear_result(self);
    }
}

/// Non-attaching in-flight statement guard for async cursors whose guard can drop on a Tokio
/// worker thread.
///
/// Clears buffered cursor state and releases `executing` without calling `Python::attach`,
/// keeping Tokio worker threads free from GIL contention when an async statement is cancelled
/// or fails before settling.
pub struct BufferedExecutingGuard<S: CursorResultState = BufferedCursorState> {
    state: Arc<Mutex<S>>,
    executing: Arc<AtomicBool>,
    settled: bool,
}

impl<S: CursorResultState> BufferedExecutingGuard<S> {
    /// Claim the cursor's `executing` flag or return `InterfaceError` when another statement is
    /// already in flight.
    pub fn try_acquire(
        py: Python<'_>,
        state: &Arc<Mutex<S>>,
        executing: &Arc<AtomicBool>,
    ) -> PyResult<Self> {
        if executing
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(cursor_interface_err(py, "cursor is already executing"));
        }
        Ok(Self {
            state: Arc::clone(state),
            executing: Arc::clone(executing),
            settled: false,
        })
    }

    /// Inspect the guarded cursor state under its mutex without settling the guard.
    pub fn with_state<R>(&self, inspect: impl FnOnce(&S) -> R) -> R {
        inspect(&lock_state(&self.state))
    }

    /// Apply `apply` under the state mutex, clearing the result if `apply` returns `Err`, and
    /// mark the guard settled before releasing `executing` on drop.
    pub fn settle_with<F>(mut self, apply: F) -> PyResult<()>
    where
        F: FnOnce(&mut S) -> PyResult<()>,
    {
        let mut state = lock_state(&self.state);
        let res = apply(&mut state);
        if res.is_err() {
            state.clear_result();
        }
        self.settled = true;
        drop(state);
        res
    }

    /// Clear the cursor result and mark the guard settled before releasing `executing` on drop.
    pub fn clear_and_settle(mut self) {
        let mut state = lock_state(&self.state);
        state.clear_result();
        self.settled = true;
    }
}

impl<S: CursorResultState> Drop for BufferedExecutingGuard<S> {
    fn drop(&mut self) {
        if !self.settled {
            let mut state = lock_state(&self.state);
            state.clear_result();
            self.settled = true;
        }
        self.executing.store(false, Ordering::Release);
    }
}

/// Build a PEP 249 `description` tuple of 7-tuples `(name, type_code, None, None, None, None, null_ok)`.
pub fn build_description_7tuple<'py, I, S>(py: Python<'py>, columns: I) -> PyResult<Py<PyTuple>>
where
    I: IntoIterator<Item = (S, Option<Py<PyAny>>, Option<bool>)>,
    S: AsRef<str>,
{
    let mut entries: Vec<Bound<'py, PyTuple>> = Vec::new();
    for (name, type_code, null_ok) in columns {
        let none = py.None();
        let tc = type_code.unwrap_or_else(|| py.None());
        let null_obj: Py<PyAny> = match null_ok {
            Some(flag) => flag.into_pyobject(py)?.to_owned().into_any().unbind(),
            None => py.None(),
        };
        let entry = PyTuple::new(
            py,
            [
                name.as_ref().into_pyobject(py)?.into_any().unbind(),
                tc,
                none.clone_ref(py),
                none.clone_ref(py),
                none.clone_ref(py),
                none,
                null_obj,
            ],
        )?;
        entries.push(entry);
    }
    Ok(PyTuple::new(py, entries)?.unbind())
}

/// Convert rows of cells into Python tuples using a monomorphized per-cell conversion closure.
pub fn rows_to_tuples<'py, Rows, Row, F>(
    py: Python<'py>,
    rows: Rows,
    mut convert_cell: F,
) -> PyResult<Vec<Py<PyTuple>>>
where
    Rows: IntoIterator<Item = Row>,
    Row: IntoIterator,
    F: FnMut(Python<'py>, Row::Item) -> PyResult<Py<PyAny>>,
{
    let iter = rows.into_iter();
    let (lower, _) = iter.size_hint();
    let mut out = Vec::with_capacity(lower);
    let mut cells: Vec<Py<PyAny>> = Vec::new();
    for row in iter {
        let row_iter = row.into_iter();
        let (cell_lower, _) = row_iter.size_hint();
        cells.clear();
        if cells.capacity() < cell_lower {
            cells.reserve(cell_lower - cells.capacity());
        }
        for cell in row_iter {
            cells.push(convert_cell(py, cell)?);
        }
        out.push(PyTuple::new(py, cells.drain(..))?.unbind());
    }
    Ok(out)
}

/// Convert rows of cells into a Python `list[dict[str, Any]]`, reusing key `PyString`s across rows.
pub fn rows_to_dicts<'py, Cols, Col, Rows, Row, F>(
    py: Python<'py>,
    columns: Cols,
    rows: Rows,
    mut convert_cell: F,
) -> PyResult<Bound<'py, PyList>>
where
    Cols: IntoIterator<Item = Col>,
    Col: AsRef<str>,
    Rows: IntoIterator<Item = Row>,
    Row: IntoIterator,
    F: FnMut(Python<'py>, usize, Row::Item) -> PyResult<Py<PyAny>>,
{
    let col_iter = columns.into_iter();
    let (col_lower, _) = col_iter.size_hint();
    let mut keys = Vec::with_capacity(col_lower);
    for col in col_iter {
        keys.push(PyString::new(py, col.as_ref()));
    }
    if keys.is_empty() {
        return Ok(PyList::empty(py));
    }
    let row_iter = rows.into_iter();
    let (row_lower, _) = row_iter.size_hint();
    let mut dicts = Vec::with_capacity(row_lower);
    for row in row_iter {
        let dict = PyDict::new(py);
        for (idx, (key, cell)) in keys.iter().zip(row).enumerate() {
            dict.set_item(key, convert_cell(py, idx, cell)?)?;
        }
        dicts.push(dict);
    }
    PyList::new(py, dicts)
}

/// Encode a structured bind parameter using the framework serializer when installed.
pub fn encode_json_param(obj: &Bound<'_, PyAny>) -> PyResult<String> {
    static ENCODER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    let py = obj.py();
    let encoder = ENCODER.get_or_try_init(py, || -> PyResult<_> {
        let function = match py.import("vertebra.utils.serializers") {
            Ok(module) => module.getattr("encode_json")?,
            Err(err) if err.is_instance_of::<PyModuleNotFoundError>(py) => {
                py.import("json")?.getattr("dumps")?
            }
            Err(err) => return Err(err),
        };
        Ok(function.unbind())
    })?;
    encoder.bind(py).call1((obj,))?.extract()
}

/// Encode a structured bind parameter into UTF-8 JSON bytes using the framework serializer when installed.
pub fn encode_json_bytes_param(obj: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    static ENCODER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    let py = obj.py();
    let encoder = ENCODER.get_or_try_init(py, || -> PyResult<_> {
        let function = match py.import("vertebra.utils.serializers") {
            Ok(module) => module.getattr("encode_json_bytes")?,
            Err(err) if err.is_instance_of::<PyModuleNotFoundError>(py) => {
                py.import("json")?.getattr("dumps")?
            }
            Err(err) => return Err(err),
        };
        Ok(function.unbind())
    })?;
    let encoded = encoder.bind(py).call1((obj,))?;
    if let Ok(raw) = encoded.cast::<PyBytes>() {
        return Ok(raw.as_bytes().to_vec());
    }
    Ok(encoded.extract::<String>()?.into_bytes())
}

/// Build a pre-allocated Python `list[str]` of column names for opt-in `list_names=True` paths.
pub fn names_to_py_list<'py, I, S>(py: Python<'py>, columns: I) -> PyResult<Bound<'py, PyList>>
where
    I: IntoIterator<Item = S>,
    I::IntoIter: ExactSizeIterator,
    S: AsRef<str>,
{
    let iter = columns.into_iter();
    let len = isize::try_from(iter.len())
        .map_err(|_| PyValueError::new_err("column count exceeds Python list capacity"))?;
    // SAFETY: `PyList_New(len)` allocates a fresh `list` of `len` NULL slots when `len >= 0`.
    let list_ptr = unsafe { ffi::PyList_New(len) };
    if list_ptr.is_null() {
        return Err(PyErr::fetch(py));
    }
    // SAFETY: `list_ptr` is a newly allocated owned `PyList` reference.
    let list = unsafe { Bound::from_owned_ptr(py, list_ptr).cast_into_unchecked::<PyList>() };
    for (idx, col) in iter.enumerate() {
        let item = PyString::new(py, col.as_ref()).into_ptr();
        // SAFETY: `idx < columns.len()` and `PyList_SET_ITEM` steals the owned `PyString` reference.
        unsafe {
            ffi::PyList_SET_ITEM(list.as_ptr(), idx as isize, item);
        }
    }
    Ok(list)
}

/// Generate PEP 249 buffered cursor `#[pymethods]` delegating to a [`BufferedCursorState`] mutex.
///
/// Supports either a struct field (`impl_sync_buffered_cursor_methods!(MyCursor, state, { ... })`)
/// or a state accessor closure (`impl_sync_buffered_cursor_methods!(MyCursor, state = |slf| &slf.core.state, { ... })`).
#[macro_export]
macro_rules! impl_sync_buffered_cursor_methods {
    ($ty:ty, $state:ident $(, { $($extra:tt)* })?) => {
        $crate::impl_sync_buffered_cursor_methods!($ty, state = |slf| &slf.$state $(, { $($extra)* })?);
    };
    ($ty:ty, state = |$slf:ident| $state_expr:expr $(, { $($extra:tt)* })?) => {
        #[::pyo3::pymethods]
        impl $ty {
            #[getter]
            pub fn description(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> Option<::pyo3::Py<::pyo3::types::PyTuple>> {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).description(py)
            }

            #[getter]
            pub fn rowcount(&self) -> i64 {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).rowcount()
            }

            #[getter]
            pub fn lastrowid(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> Option<::pyo3::Py<::pyo3::PyAny>> {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).lastrowid(py)
            }

            #[getter]
            pub fn arraysize(&self) -> usize {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).arraysize()
            }

            #[setter]
            pub fn set_arraysize(
                &self,
                py: ::pyo3::Python<'_>,
                value: i64,
            ) -> ::pyo3::PyResult<()> {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).set_arraysize(py, value)
            }

            pub fn fetchone(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> ::pyo3::PyResult<Option<::pyo3::Py<::pyo3::types::PyTuple>>> {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).fetchone(py)
            }

            #[pyo3(signature = (size = None))]
            pub fn fetchmany(
                &self,
                py: ::pyo3::Python<'_>,
                size: Option<i64>,
            ) -> ::pyo3::PyResult<::pyo3::Py<::pyo3::types::PyList>> {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).fetchmany(py, size)
            }

            pub fn fetchall(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> ::pyo3::PyResult<::pyo3::Py<::pyo3::types::PyList>> {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).fetchall(py)
            }

            pub fn close(&self) {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).close();
            }

            pub fn __enter__<'py>(
                slf: ::pyo3::PyRef<'py, Self>,
                py: ::pyo3::Python<'py>,
            ) -> ::pyo3::PyResult<::pyo3::PyRef<'py, Self>> {
                {
                    let $slf = &*slf;
                    $crate::py_cursor::lock_state($state_expr).ensure_open(py)?;
                }
                Ok(slf)
            }

            #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
            pub fn __exit__(
                &self,
                exc_type: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>,
                exc_val: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>,
                exc_tb: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>,
            ) -> bool {
                let _ = (exc_type, exc_val, exc_tb);
                self.close();
                false
            }

            pub fn __iter__<'py>(
                slf: ::pyo3::PyRef<'py, Self>,
                py: ::pyo3::Python<'py>,
            ) -> ::pyo3::PyResult<::pyo3::PyRef<'py, Self>> {
                {
                    let $slf = &*slf;
                    $crate::py_cursor::lock_state($state_expr).ensure_open(py)?;
                }
                Ok(slf)
            }

            pub fn __next__(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> ::pyo3::PyResult<Option<::pyo3::Py<::pyo3::types::PyTuple>>> {
                self.fetchone(py)
            }

            $($($extra)*)?
        }
    };
}

/// Generate async PEP 249 buffered cursor `#[pymethods]` delegating to a [`BufferedCursorState`]
/// mutex and returning [`crate::py_async::ReadyAwaitable`] futures for fetch/close/context ops.
#[macro_export]
macro_rules! impl_async_buffered_cursor_methods {
    ($ty:ty, $state:ident $(, { $($extra:tt)* })?) => {
        $crate::impl_async_buffered_cursor_methods!($ty, state = |slf| &slf.$state $(, { $($extra)* })?);
    };
    ($ty:ty, state = |$slf:ident| $state_expr:expr $(, { $($extra:tt)* })?) => {
        #[::pyo3::pymethods]
        impl $ty {
            #[getter]
            pub fn description(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> Option<::pyo3::Py<::pyo3::types::PyTuple>> {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).description(py)
            }

            #[getter]
            pub fn rowcount(&self) -> i64 {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).rowcount()
            }

            #[getter]
            pub fn lastrowid(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> Option<::pyo3::Py<::pyo3::PyAny>> {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).lastrowid(py)
            }

            #[getter]
            pub fn arraysize(&self) -> usize {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).arraysize()
            }

            #[setter]
            pub fn set_arraysize(
                &self,
                py: ::pyo3::Python<'_>,
                value: i64,
            ) -> ::pyo3::PyResult<()> {
                let $slf = self;
                $crate::py_cursor::lock_state($state_expr).set_arraysize(py, value)
            }

            pub fn fetchone(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> ::pyo3::PyResult<::pyo3::Py<$crate::py_async::ReadyAwaitable>> {
                let res = {
                    let $slf = self;
                    $crate::py_cursor::lock_state($state_expr).fetchone(py)
                };
                match res {
                    Ok(row) => $crate::py_async::ready_ok(
                        py,
                        row.map_or_else(|| py.None(), ::pyo3::Py::into_any),
                    ),
                    Err(err) => $crate::py_async::ready_err(py, err),
                }
            }

            #[pyo3(signature = (size = None))]
            pub fn fetchmany(
                &self,
                py: ::pyo3::Python<'_>,
                size: Option<i64>,
            ) -> ::pyo3::PyResult<::pyo3::Py<$crate::py_async::ReadyAwaitable>> {
                let res = {
                    let $slf = self;
                    $crate::py_cursor::lock_state($state_expr).fetchmany(py, size)
                };
                match res {
                    Ok(rows) => $crate::py_async::ready_ok(py, rows.into_any()),
                    Err(err) => $crate::py_async::ready_err(py, err),
                }
            }

            pub fn fetchall(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> ::pyo3::PyResult<::pyo3::Py<$crate::py_async::ReadyAwaitable>> {
                let res = {
                    let $slf = self;
                    $crate::py_cursor::lock_state($state_expr).fetchall(py)
                };
                match res {
                    Ok(rows) => $crate::py_async::ready_ok(py, rows.into_any()),
                    Err(err) => $crate::py_async::ready_err(py, err),
                }
            }

            pub fn close(
                &self,
                py: ::pyo3::Python<'_>,
            ) -> ::pyo3::PyResult<::pyo3::Py<$crate::py_async::ReadyAwaitable>> {
                {
                    let $slf = self;
                    $crate::py_cursor::lock_state($state_expr).close();
                }
                $crate::py_async::ready_ok(py, py.None())
            }

            pub fn __aenter__(
                slf: ::pyo3::Py<Self>,
                py: ::pyo3::Python<'_>,
            ) -> ::pyo3::PyResult<::pyo3::Py<$crate::py_async::ReadyAwaitable>> {
                $crate::py_async::ready_ok(py, slf.into_any())
            }

            #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
            pub fn __aexit__(
                &self,
                py: ::pyo3::Python<'_>,
                exc_type: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>,
                exc_val: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>,
                exc_tb: Option<&::pyo3::Bound<'_, ::pyo3::PyAny>>,
            ) -> ::pyo3::PyResult<::pyo3::Py<$crate::py_async::ReadyAwaitable>> {
                let _ = (exc_type, exc_val, exc_tb);
                {
                    let $slf = self;
                    $crate::py_cursor::lock_state($state_expr).close();
                }
                $crate::py_async::ready_ok(
                    py,
                    ::pyo3::types::PyBool::new(py, false)
                        .to_owned()
                        .into_any()
                        .unbind(),
                )
            }

            $($($extra)*)?
        }
    };
}

pub use crate::{impl_async_buffered_cursor_methods, impl_sync_buffered_cursor_methods};

/// Inline slot capacity of [`SmallPyArgs`] before spilling to the heap.
pub const SMALL_PY_ARGS_CAP: usize = 32;

/// Stack-or-heap vectorcall argument buffer reserving slot 0 for `PY_VECTORCALL_ARGUMENTS_OFFSET`.
#[allow(
    clippy::large_enum_variant,
    reason = "inline 33-slot stack buffer avoids heap allocation on calls with <= 32 arguments"
)]
pub enum SmallPyArgs {
    Stack {
        buf: [*mut ffi::PyObject; SMALL_PY_ARGS_CAP + 1],
        len: usize,
    },
    Heap(Vec<*mut ffi::PyObject>),
}

impl SmallPyArgs {
    #[inline]
    #[must_use]
    pub fn with_len(len: usize) -> Self {
        if len <= SMALL_PY_ARGS_CAP {
            Self::Stack {
                buf: [std::ptr::null_mut(); SMALL_PY_ARGS_CAP + 1],
                len,
            }
        } else {
            Self::Heap(vec![std::ptr::null_mut(); len + 1])
        }
    }

    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Stack { len, .. } => *len,
            Self::Heap(v) => v.len() - 1,
        }
    }

    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn set(&mut self, idx: usize, ptr_val: *mut ffi::PyObject) {
        match self {
            Self::Stack { buf, .. } => buf[idx + 1] = ptr_val,
            Self::Heap(v) => v[idx + 1] = ptr_val,
        }
    }

    #[inline]
    #[must_use]
    pub fn as_mut_buf_ptr(&mut self) -> *mut *mut ffi::PyObject {
        match self {
            Self::Stack { buf, .. } => buf.as_mut_ptr(),
            Self::Heap(v) => v.as_mut_ptr(),
        }
    }

    #[inline]
    #[must_use]
    pub fn as_items_slice(&self) -> &[*mut ffi::PyObject] {
        match self {
            Self::Stack { buf, len } => &buf[1..=*len],
            Self::Heap(v) => &v[1..],
        }
    }

    #[inline]
    #[must_use]
    pub fn as_items_mut_slice(&mut self) -> &mut [*mut ffi::PyObject] {
        match self {
            Self::Stack { buf, len } => &mut buf[1..=*len],
            Self::Heap(v) => &mut v[1..],
        }
    }

    /// Invoke `callable_ptr` via `PyObject_Vectorcall` with slot 0 reserved for the offset flag.
    ///
    /// # Safety
    /// `callable_ptr` must be a valid callable `PyObject*`, all active slots `1..=len` must hold
    /// valid `PyObject*` references kept alive across the call, and `kwnames_ptr` must be null or
    /// a valid `PyTuple*` of length `len - n_pos`.
    #[inline]
    pub unsafe fn invoke(
        &mut self,
        callable_ptr: *mut ffi::PyObject,
        n_pos: usize,
        kwnames_ptr: *mut ffi::PyObject,
    ) -> *mut ffi::PyObject {
        // SAFETY: Slot 0 is reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET`.
        unsafe {
            ffi::PyObject_Vectorcall(
                callable_ptr,
                self.as_mut_buf_ptr().add(1),
                n_pos | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                kwnames_ptr,
            )
        }
    }

    /// Invoke `callable_ptr` via `PyObject_VectorcallDict` with slot 0 reserved for the offset flag.
    ///
    /// # Safety
    /// `callable_ptr` must be a valid callable `PyObject*`, all active slots `1..=n_pos` must hold
    /// valid `PyObject*` references kept alive across the call, and `kwargs_ptr` must be a valid
    /// non-null `PyDict*`.
    #[inline]
    pub unsafe fn invoke_dict(
        &mut self,
        callable_ptr: *mut ffi::PyObject,
        n_pos: usize,
        kwargs_ptr: *mut ffi::PyObject,
    ) -> *mut ffi::PyObject {
        // SAFETY: Slot 0 is reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET`.
        unsafe {
            ffi::PyObject_VectorcallDict(
                callable_ptr,
                self.as_mut_buf_ptr().add(1),
                n_pos | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                kwargs_ptr,
            )
        }
    }
}

/// Invoke `callable_ptr` with zero arguments via `PyObject_Vectorcall`.
///
/// # Safety
/// `callable_ptr` must be a valid callable `PyObject*` under an attached thread state.
#[inline]
pub unsafe fn call_vectorcall_noargs(callable_ptr: *mut ffi::PyObject) -> *mut ffi::PyObject {
    let mut buf: [*mut ffi::PyObject; 1] = [std::ptr::null_mut()];
    // SAFETY: Slot 0 is reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET`.
    unsafe {
        ffi::PyObject_Vectorcall(
            callable_ptr,
            buf.as_mut_ptr().add(1),
            ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
            std::ptr::null_mut(),
        )
    }
}

/// Convert a nullable vectorcall result pointer into `PyResult`.
#[inline]
pub fn check_vectorcall_ptr(
    py: Python<'_>,
    res: *mut ffi::PyObject,
) -> PyResult<*mut ffi::PyObject> {
    if res.is_null() {
        Err(PyErr::fetch(py))
    } else {
        Ok(res)
    }
}

/// Compiled column-to-argument binding plan for invoking a struct constructor via vectorcall.
pub enum StructHydrationPlan {
    Identity,
    Permuted(Box<[usize]>),
    Keywords(Py<PyTuple>),
}

pub struct CachedStructPlan {
    type_ptr: usize,
    weakref: Py<PyWeakrefReference>,
    columns: Box<[Box<str>]>,
    plan: StructHydrationPlan,
}

const STRUCT_PLAN_SHARDS: usize = 16;
const STRUCT_PLAN_SHARD_CAPACITY: usize = 32;

struct StructPlanCache {
    entries: FxHashMap<u64, Arc<CachedStructPlan>>,
    order: VecDeque<u64>,
}

impl StructPlanCache {
    fn new() -> Self {
        Self {
            entries: FxHashMap::with_capacity_and_hasher(
                STRUCT_PLAN_SHARD_CAPACITY,
                Default::default(),
            ),
            order: VecDeque::with_capacity(STRUCT_PLAN_SHARD_CAPACITY),
        }
    }

    fn get(&self, key_hash: u64) -> Option<Arc<CachedStructPlan>> {
        self.entries.get(&key_hash).cloned()
    }

    /// Insert a plan and return any evicted entry so the caller can drop Python references
    /// after releasing the cache mutex.
    fn insert(
        &mut self,
        key_hash: u64,
        entry: Arc<CachedStructPlan>,
    ) -> Option<Arc<CachedStructPlan>> {
        if let Some(prev) = self.entries.insert(key_hash, entry) {
            return Some(prev);
        }
        self.order.push_back(key_hash);
        while self.entries.len() > STRUCT_PLAN_SHARD_CAPACITY {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(evicted) = self.entries.remove(&oldest) {
                return Some(evicted);
            }
        }
        None
    }
}

static STRUCT_PLAN_CACHE: LazyLock<[Mutex<StructPlanCache>; STRUCT_PLAN_SHARDS]> =
    LazyLock::new(|| std::array::from_fn(|_| Mutex::new(StructPlanCache::new())));

#[inline]
fn struct_plan_shard(type_ptr: usize) -> &'static Mutex<StructPlanCache> {
    &STRUCT_PLAN_CACHE[(type_ptr >> 4) & (STRUCT_PLAN_SHARDS - 1)]
}

fn hash_plan_key<S: AsRef<str>>(type_ptr: usize, columns: &[S]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    type_ptr.hash(&mut hasher);
    columns.len().hash(&mut hasher);
    for col in columns {
        col.as_ref().hash(&mut hasher);
    }
    hasher.finish()
}

fn columns_equal<S: AsRef<str>>(cached: &[Box<str>], columns: &[S]) -> bool {
    cached.len() == columns.len()
        && cached
            .iter()
            .zip(columns.iter())
            .all(|(lhs, rhs)| lhs.as_ref() == rhs.as_ref())
}

pub enum ResolvedStructPlan {
    Cached(Arc<CachedStructPlan>),
    Uncached(StructHydrationPlan),
}

impl ResolvedStructPlan {
    #[inline]
    #[must_use]
    pub fn as_plan(&self) -> &StructHydrationPlan {
        match self {
            Self::Cached(entry) => &entry.plan,
            Self::Uncached(plan) => plan,
        }
    }
}

impl StructHydrationPlan {
    fn compile<S: AsRef<str>>(
        py: Python<'_>,
        schema: &Bound<'_, PyAny>,
        columns: &[S],
    ) -> PyResult<Self> {
        let mut sources = HashMap::with_capacity(columns.len());
        for (index, name) in columns.iter().enumerate() {
            let name_str = name.as_ref();
            if sources.insert(name_str, index).is_some() {
                return Err(PyTypeError::new_err(format!(
                    "duplicate column name {name_str:?}"
                )));
            }
        }

        let keywords = || -> PyResult<Self> {
            let tuple = PyTuple::new(py, columns.iter().map(AsRef::as_ref))?;
            Ok(Self::Keywords(tuple.unbind()))
        };
        static IS_STRUCT: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
        // Import the parent `msgspec` package first so CPython's per-module import lock order
        // matches `import msgspec` (whose `__init__.py` imports `msgspec.inspect`).
        let is_struct = IS_STRUCT
            .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
                Ok(py
                    .import("msgspec")?
                    .getattr(pyo3::intern!(py, "inspect"))?
                    .getattr(pyo3::intern!(py, "is_struct_type"))?
                    .unbind())
            })?
            .bind(py);
        if columns.is_empty() || !is_struct.call1((schema,))?.is_truthy()? {
            return keywords();
        }
        let fields = schema.getattr(pyo3::intern!(py, "__struct_fields__"))?;
        let Some(positional) = schema.getattr_opt(pyo3::intern!(py, "__match_args__"))? else {
            return keywords();
        };
        let Ok(fields) = fields.cast::<PyTuple>() else {
            return keywords();
        };
        if fields.len() < columns.len() || !positional.eq(fields)? {
            return keywords();
        }

        // Only a complete prefix can bind positionally. A gap before a defaulted
        // field would shift the next selected column into the wrong parameter.
        let mut order = Vec::new();
        for (dst, field) in fields.as_slice()[..columns.len()].iter().enumerate() {
            let Ok(field) = field.cast::<PyString>() else {
                return keywords();
            };
            let Some(&src) = sources.get(field.to_str()?) else {
                return keywords();
            };
            if order.is_empty() {
                if src == dst {
                    continue;
                }
                order.reserve_exact(columns.len());
                order.extend(0..dst);
            }
            order.push(src);
        }
        Ok(if order.is_empty() {
            Self::Identity
        } else {
            Self::Permuted(order.into_boxed_slice())
        })
    }

    pub fn resolve<S: AsRef<str>>(
        py: Python<'_>,
        schema: &Bound<'_, PyAny>,
        columns: &[S],
    ) -> PyResult<ResolvedStructPlan> {
        let type_ptr = schema.as_ptr() as usize;
        let key_hash = hash_plan_key(type_ptr, columns);
        let shard = struct_plan_shard(type_ptr);

        let candidate = lock_state(shard).get(key_hash);
        if let Some(entry) = candidate
            && entry.type_ptr == type_ptr
            && columns_equal(&entry.columns, columns)
            && entry
                .weakref
                .bind(py)
                .upgrade()
                .is_some_and(|obj| obj.as_ptr() as usize == type_ptr)
        {
            return Ok(ResolvedStructPlan::Cached(entry));
        }

        let plan = Self::compile(py, schema, columns)?;
        let Ok(weakref) = PyWeakrefReference::new(schema) else {
            return Ok(ResolvedStructPlan::Uncached(plan));
        };
        let entry = Arc::new(CachedStructPlan {
            type_ptr,
            weakref: weakref.unbind(),
            columns: columns
                .iter()
                .map(|c| Box::<str>::from(c.as_ref()))
                .collect(),
            plan,
        });
        let evicted = lock_state(shard).insert(key_hash, Arc::clone(&entry));
        drop(evicted);
        Ok(ResolvedStructPlan::Cached(entry))
    }
}

enum StructHydrationFailure {
    Mismatch {
        row_idx: Option<usize>,
        converted_row: Vec<Py<PyAny>>,
    },
    Error(PyErr),
}

fn hydrate_rows_to_structs<'py, S, T, F>(
    py: Python<'py>,
    columns: &[S],
    rows: &[Vec<T>],
    schema_type: &Bound<'py, PyAny>,
    capture_mismatch: bool,
    convert_cell: &mut F,
) -> Result<Bound<'py, PyList>, StructHydrationFailure>
where
    S: AsRef<str>,
    F: FnMut(Python<'py>, usize, &T) -> PyResult<Py<PyAny>>,
{
    if rows.is_empty() {
        return Ok(PyList::empty(py));
    }
    let list_len = isize::try_from(rows.len()).map_err(|_| {
        StructHydrationFailure::Error(PyValueError::new_err(
            "row count exceeds Python list capacity",
        ))
    })?;
    let resolved = match StructHydrationPlan::resolve(py, schema_type, columns) {
        Ok(resolved) => resolved,
        Err(err) if capture_mismatch && err.is_instance_of::<PyTypeError>(py) => {
            return Err(StructHydrationFailure::Mismatch {
                row_idx: None,
                converted_row: Vec::new(),
            });
        }
        Err(err) => return Err(StructHydrationFailure::Error(err)),
    };
    let plan = resolved.as_plan();
    let width = columns.len();
    let (nargs, names) = match plan {
        StructHydrationPlan::Keywords(names) => (0, names.as_ptr()),
        _ => (width, std::ptr::null_mut()),
    };

    // Collect into a Rust Vec before allocating the GC-tracked PyList so callbacks or
    // concurrent free-threaded GC walks never observe NULL-initialized list elements.
    let mut instances: Vec<Py<PyAny>> = Vec::with_capacity(rows.len());
    let mut cells = Vec::with_capacity(width);
    let mut args = SmallPyArgs::with_len(width);

    for (row_idx, row) in rows.iter().enumerate() {
        if row.len() != width {
            return Err(StructHydrationFailure::Error(PyValueError::new_err(
                format!("expected {width} columns, got {}", row.len()),
            )));
        }
        cells.clear();
        for (index, cell) in row.iter().enumerate() {
            cells.push(convert_cell(py, index, cell).map_err(StructHydrationFailure::Error)?);
        }
        let items = args.as_items_mut_slice();
        if let StructHydrationPlan::Permuted(order) = plan {
            for (slot, &index) in items.iter_mut().zip(order.iter()) {
                *slot = cells[index].as_ptr();
            }
        } else {
            for (slot, value) in items.iter_mut().zip(&cells) {
                *slot = value.as_ptr();
            }
        }
        // SAFETY: The attached thread owns `cells` and `resolved` (keeping any `Keywords` tuple
        // alive) throughout the call. `args` reserves slot 0 and is private to this call.
        let instance_ptr = unsafe { args.invoke(schema_type.as_ptr(), nargs, names) };
        if instance_ptr.is_null() {
            let err = PyErr::fetch(py);
            if capture_mismatch && err.is_instance_of::<PyTypeError>(py) {
                return Err(StructHydrationFailure::Mismatch {
                    row_idx: Some(row_idx),
                    converted_row: cells,
                });
            }
            return Err(StructHydrationFailure::Error(err));
        }
        // SAFETY: `instance_ptr` is a non-null new reference returned by `PyObject_Vectorcall`.
        instances.push(unsafe { Bound::from_owned_ptr(py, instance_ptr).unbind() });
    }

    // SAFETY: `list_len == instances.len()` and every slot is populated immediately below with
    // no intervening Python calls or GC safepoints.
    let list_ptr = unsafe { ffi::PyList_New(list_len) };
    if list_ptr.is_null() {
        return Err(StructHydrationFailure::Error(PyErr::fetch(py)));
    }
    for (row_idx, instance) in instances.into_iter().enumerate() {
        // SAFETY: `row_idx < list_len`, `list_ptr` is a fresh unshared `PyList`, and
        // `PyList_SET_ITEM` steals the owned reference from `instance.into_ptr()`.
        unsafe {
            ffi::PyList_SET_ITEM(list_ptr, row_idx as isize, instance.into_ptr());
        }
    }
    // SAFETY: `list_ptr` is a fresh owned `PyList` with all `list_len` elements initialized.
    Ok(unsafe { Bound::from_owned_ptr(py, list_ptr).cast_into_unchecked::<PyList>() })
}

/// Hydrate `rows` into `schema_type` instances, or return `(rows, column_names)` when
/// `return_raw_on_mismatch` is `true` and struct plan resolution or `schema_type`
/// construction fails with `TypeError`.
///
/// Errors raised by `convert_cell` (including `TypeError`) and non-`TypeError` exceptions raised
/// by `schema_type` propagate unchanged.
pub fn rows_to_structs_or_raw<'py, S, T, F>(
    py: Python<'py>,
    columns: &[S],
    rows: &[Vec<T>],
    schema_type: &Bound<'py, PyAny>,
    return_raw_on_mismatch: bool,
    mut convert_cell: F,
) -> PyResult<Bound<'py, PyAny>>
where
    S: AsRef<str>,
    F: FnMut(Python<'py>, usize, &T) -> PyResult<Py<PyAny>>,
{
    match hydrate_rows_to_structs(
        py,
        columns,
        rows,
        schema_type,
        return_raw_on_mismatch,
        &mut convert_cell,
    ) {
        Ok(list) => Ok(list.into_any()),
        Err(StructHydrationFailure::Error(err)) => Err(err),
        Err(StructHydrationFailure::Mismatch {
            row_idx,
            mut converted_row,
        }) => {
            let width = columns.len();
            let mut raw_rows = Vec::with_capacity(rows.len());
            let mut items = Vec::with_capacity(width);
            for (idx, row) in rows.iter().enumerate() {
                if row_idx == Some(idx) {
                    raw_rows.push(PyTuple::new(py, converted_row.drain(..))?);
                    continue;
                }
                if row.len() != width {
                    return Err(PyValueError::new_err(format!(
                        "expected {width} columns, got {}",
                        row.len()
                    )));
                }
                for (col_idx, cell) in row.iter().enumerate() {
                    items.push(convert_cell(py, col_idx, cell)?);
                }
                raw_rows.push(PyTuple::new(py, items.drain(..))?);
            }
            let list = PyList::new(py, raw_rows)?;
            let names = PyTuple::new(py, columns.iter().map(AsRef::as_ref))?;
            Ok(PyTuple::new(py, [list.as_any(), names.as_any()])?.into_any())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
    use pyo3::prelude::*;
    use pyo3::types::{PyList, PyModule};

    use super::{
        BufferedCursorState, BufferedExecutingGuard, CursorResultState, PlanLruCache,
        build_description_7tuple, lock_state, rows_to_structs_or_raw, rows_to_tuples,
    };

    fn hydrate<'py>(
        py: Python<'py>,
        schema: &Bound<'py, PyAny>,
        names: &[&str],
        rows: &[Vec<usize>],
    ) -> PyResult<Bound<'py, PyList>> {
        let columns = names
            .iter()
            .map(|name| name.to_string())
            .collect::<Vec<_>>();
        rows_to_structs_or_raw(py, &columns, rows, schema, false, |py, _, value| {
            Ok(value.into_pyobject(py)?.into_any().unbind())
        })?
        .cast_into::<PyList>()
        .map_err(Into::into)
    }

    #[test]
    fn rows_to_structs_preserves_field_order_defaults_and_errors() {
        Python::initialize();
        Python::attach(|py| {
            let models = PyModule::from_code(
                py,
                pyo3::ffi::c_str!(
                    r#"
import msgspec

class Model(msgspec.Struct):
    a: int
    b: int = 0
    c: int = 0

class Keyword(msgspec.Struct, kw_only=True):
    a: int
    b: int

calls = []
def custom(**kwargs):
    calls.append(kwargs)
    return kwargs
"#
                ),
                c"models.py",
                c"models",
            )
            .unwrap();
            let model = models.getattr("Model").unwrap();
            for (columns, expected) in [
                (["a", "b"], (1, 2, 0)),
                (["b", "a"], (2, 1, 0)),
                (["c", "a"], (2, 0, 1)),
            ] {
                let rows = hydrate(py, &model, &columns, &[vec![1, 2], vec![3, 4]]).unwrap();
                assert_eq!(rows.len(), 2);
                assert!(
                    rows.get_item(0)
                        .unwrap()
                        .eq(model.call1(expected).unwrap())
                        .unwrap()
                );
            }
            let keyword = models.getattr("Keyword").unwrap();
            let rows = hydrate(py, &keyword, &["b", "a"], &[vec![2, 1]]).unwrap();
            assert_eq!(
                rows.get_item(0)
                    .unwrap()
                    .getattr("a")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            let custom = models.getattr("custom").unwrap();
            let err = hydrate(py, &custom, &["a", "a"], &[vec![1, 2]]).unwrap_err();
            assert!(err.is_instance_of::<PyTypeError>(py));
            assert!(models.getattr("calls").unwrap().is_empty().unwrap());
            let unknown = hydrate(py, &model, &["a", "unknown"], &[vec![1, 2]]).unwrap_err();
            assert!(unknown.is_instance_of::<PyTypeError>(py));
            assert!(
                hydrate(py, &custom, &["a"], &[vec![]])
                    .unwrap_err()
                    .is_instance_of::<PyValueError>(py)
            );
            assert!(hydrate(py, &model, &["a"], &[]).unwrap().is_empty());
            let result = hydrate(py, &custom, &["x"], &[vec![2], vec![3]]).unwrap();
            assert_eq!(
                result
                    .get_item(1)
                    .unwrap()
                    .get_item("x")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                3
            );
        });
    }

    #[test]
    fn rows_to_structs_wide_permutation_and_keywords() {
        Python::initialize();
        Python::attach(|py| {
            let names = (0..40).map(|i| format!("field_{i}")).collect::<Vec<_>>();
            let model = py
                .import("msgspec")
                .unwrap()
                .call_method1("defstruct", ("Wide", &names))
                .unwrap();
            let reversed = names.iter().rev().map(String::as_str).collect::<Vec<_>>();
            let rows = [(0..40).collect()];
            let result = hydrate(py, &model, &reversed, &rows).unwrap();
            let values = result.get_item(0).unwrap();
            let dict = hydrate(
                py,
                py.get_type::<pyo3::types::PyDict>().as_any(),
                &reversed,
                &rows,
            )
            .unwrap();
            let mapping = dict.get_item(0).unwrap();
            for (index, name) in reversed.iter().copied().enumerate() {
                assert_eq!(
                    values.getattr(name).unwrap().extract::<usize>().unwrap(),
                    index
                );
                assert_eq!(
                    mapping.get_item(name).unwrap().extract::<usize>().unwrap(),
                    index
                );
            }
        });
    }

    #[derive(Default)]
    struct DummyState {
        value: i64,
        cleared: bool,
    }

    impl CursorResultState for DummyState {
        fn clear_result(&mut self) {
            self.value = -1;
            self.cleared = true;
        }
    }

    #[test]
    fn lock_state_recovers_from_poison() {
        let mutex = Arc::new(Mutex::new(42_i64));
        let poisoned = Arc::clone(&mutex);
        let _ = std::thread::spawn(move || {
            let mut guard = poisoned.lock().expect("initial lock");
            *guard = 99;
            panic!("intentional poison");
        })
        .join();
        assert!(mutex.is_poisoned());
        assert_eq!(*lock_state(&mutex), 99);
    }

    #[test]
    fn buffered_executing_guard_settle_error_and_unsettled_drop() {
        Python::initialize();
        Python::attach(|py| {
            let state = Arc::new(Mutex::new(BufferedCursorState::new()));
            let executing = Arc::new(AtomicBool::new(false));

            lock_state(&state).store(None, Vec::new(), 5, None);
            let guard =
                BufferedExecutingGuard::try_acquire(py, &state, &executing).expect("first acquire");
            assert!(executing.load(Ordering::Acquire));

            let busy = BufferedExecutingGuard::try_acquire(py, &state, &executing);
            assert!(busy.is_err());

            let err = guard.settle_with(|_| Err(PyRuntimeError::new_err("boom")));
            assert!(err.is_err());
            assert!(!executing.load(Ordering::Acquire));
            assert_eq!(lock_state(&state).rowcount, -1);

            lock_state(&state).store(None, Vec::new(), 7, None);
            let guard2 = BufferedExecutingGuard::try_acquire(py, &state, &executing)
                .expect("second acquire");
            guard2.clear_and_settle();
            assert!(!executing.load(Ordering::Acquire));
            assert_eq!(lock_state(&state).rowcount, -1);

            lock_state(&state).store(None, Vec::new(), 9, None);
            let guard3 =
                BufferedExecutingGuard::try_acquire(py, &state, &executing).expect("third acquire");
            assert!(guard3.with_state(|s| s.rowcount == 9));
            let handle = std::thread::spawn(move || drop(guard3));
            handle.join().expect("non-attaching drop without deadlock");
            assert!(!executing.load(Ordering::Acquire));
            assert_eq!(lock_state(&state).rowcount, -1);
        });
    }

    #[test]
    fn buffered_executing_guard_custom_state_settle_and_cross_thread_drop() {
        Python::initialize();
        Python::attach(|py| {
            let state = Arc::new(Mutex::new(DummyState {
                value: 10,
                cleared: false,
            }));
            let executing = Arc::new(AtomicBool::new(false));

            let guard =
                BufferedExecutingGuard::try_acquire(py, &state, &executing).expect("first acquire");
            assert!(BufferedExecutingGuard::try_acquire(py, &state, &executing).is_err());

            guard
                .settle_with(|s| {
                    s.value = 20;
                    Ok(())
                })
                .expect("settle ok");
            assert!(!executing.load(Ordering::Acquire));
            assert!(!lock_state(&state).cleared);
            assert_eq!(lock_state(&state).value, 20);

            let guard2 = BufferedExecutingGuard::try_acquire(py, &state, &executing)
                .expect("second acquire");
            guard2.clear_and_settle();
            assert!(!executing.load(Ordering::Acquire));
            assert!(lock_state(&state).cleared);
            assert_eq!(lock_state(&state).value, -1);

            {
                let mut s = lock_state(&state);
                s.value = 30;
                s.cleared = false;
            }
            let guard3 =
                BufferedExecutingGuard::try_acquire(py, &state, &executing).expect("third acquire");
            let handle = std::thread::spawn(move || drop(guard3));
            handle
                .join()
                .expect("non-attaching custom state drop without deadlock");
            assert!(!executing.load(Ordering::Acquire));
            assert!(lock_state(&state).cleared);
            assert_eq!(lock_state(&state).value, -1);
        });
    }

    #[test]
    fn buffered_cursor_state_pep249_getters_reflect_lifecycle() {
        Python::initialize();
        Python::attach(|py| {
            let mut state = BufferedCursorState::new();
            assert!(state.description(py).is_none());
            assert_eq!(state.rowcount(), -1);
            assert!(state.lastrowid(py).is_none());
            assert_eq!(state.arraysize(), 1);

            state.set_arraysize(py, 10).expect("set_arraysize");
            assert_eq!(state.arraysize(), 10);

            let desc = build_description_7tuple(py, [("id", None, Some(false))])
                .expect("build_description_7tuple");
            let lastrowid = 77_i64.into_pyobject(py).expect("i64").into_any().unbind();
            let rows = rows_to_tuples(py, &[vec![1_i64]], |py, v| {
                Ok(v.into_pyobject(py)?.into_any().unbind())
            })
            .expect("rows_to_tuples");
            state.store(Some(desc), rows, 1, Some(lastrowid));

            assert_eq!(
                state.description(py).expect("description").bind(py).len(),
                1
            );
            assert_eq!(state.rowcount(), 1);
            assert_eq!(
                state
                    .lastrowid(py)
                    .expect("lastrowid")
                    .bind(py)
                    .extract::<i64>()
                    .expect("extract i64"),
                77
            );

            state.clear_result();
            assert!(state.description(py).is_none());
            assert_eq!(state.rowcount(), -1);
            assert!(state.lastrowid(py).is_none());
            assert_eq!(state.arraysize(), 10);
        });
    }

    #[test]
    fn rows_to_tuples_handles_borrowed_owned_empty_and_errors() {
        Python::initialize();
        Python::attach(|py| {
            let borrowed = vec![vec![1_i64, 2], vec![3, 4]];
            let tuples = rows_to_tuples(py, &borrowed, |py, &v| {
                Ok(v.into_pyobject(py)?.into_any().unbind())
            })
            .expect("borrowed rows");
            assert_eq!(tuples.len(), 2);
            assert_eq!(
                tuples[0].bind(py).extract::<(i64, i64)>().expect("row 0"),
                (1, 2)
            );
            assert_eq!(
                tuples[1].bind(py).extract::<(i64, i64)>().expect("row 1"),
                (3, 4)
            );

            let owned = vec![vec!["a".to_owned()], Vec::new()];
            let owned_tuples = rows_to_tuples(py, owned, |py, s| {
                Ok(s.into_pyobject(py)?.into_any().unbind())
            })
            .expect("owned rows");
            assert_eq!(owned_tuples.len(), 2);
            assert_eq!(
                owned_tuples[0]
                    .bind(py)
                    .get_item(0)
                    .expect("cell 0")
                    .extract::<String>()
                    .expect("str"),
                "a"
            );
            assert_eq!(owned_tuples[1].bind(py).len(), 0);

            let empty: Vec<Vec<i64>> = Vec::new();
            let empty_tuples = rows_to_tuples(py, &empty, |py, &v| {
                Ok(v.into_pyobject(py)?.into_any().unbind())
            })
            .expect("empty rows");
            assert!(empty_tuples.is_empty());

            let err = rows_to_tuples(py, &[vec![1_i64, -1]], |py, &v| {
                if v < 0 {
                    Err(PyRuntimeError::new_err("negative cell"))
                } else {
                    Ok(v.into_pyobject(py)?.into_any().unbind())
                }
            })
            .expect_err("error propagates");
            assert!(err.is_instance_of::<PyRuntimeError>(py));
        });
    }

    #[test]
    fn plan_lru_cache_mru_hit_promotion_and_eviction() {
        let mut cache = PlanLruCache::new(3);
        cache.insert("a".into(), 1);
        cache.insert("b".into(), 2);
        cache.insert("c".into(), 3);
        assert_eq!(cache.get("c"), Some(3));
        assert_eq!(cache.get("a"), Some(1));
        cache.insert("d".into(), 4);
        assert_eq!(cache.get("b"), None);
        assert_eq!(cache.get("a"), Some(1));
        assert_eq!(cache.get("c"), Some(3));
        assert_eq!(cache.get("d"), Some(4));
        assert_eq!(cache.len(), 3);
    }

    #[test]
    fn plan_lru_cache_insert_returns_existing_value() {
        let mut cache = PlanLruCache::new(2);
        cache.insert("k".into(), 1);
        cache.insert("j".into(), 3);
        assert_eq!(cache.insert("k".into(), 2), 1);
        cache.insert("a".into(), 4);
        assert_eq!(cache.get("k"), Some(1));
        assert_eq!(cache.get("j"), None);
    }

    #[test]
    fn plan_lru_cache_capacity_zero_and_one() {
        for capacity in [0, 1] {
            let mut cache = PlanLruCache::new(capacity);
            cache.insert("a".into(), 1);
            assert_eq!(cache.get("a"), Some(1));
            cache.insert("b".into(), 2);
            assert_eq!(cache.get("a"), None);
            assert_eq!(cache.get("b"), Some(2));
            assert_eq!(cache.len(), 1);
        }
    }

    #[test]
    fn plan_lru_cache_reuses_slots_and_clears() {
        let mut cache = PlanLruCache::new(4);
        for i in 0..1000 {
            cache.insert(i.to_string().into(), i);
        }
        assert_eq!(cache.len(), 4);
        assert_eq!(cache.nodes.len(), 4);
        assert_eq!(cache.get("995"), None);
        assert_eq!(cache.get("996"), Some(996));
        cache.clear();
        assert!(cache.is_empty());
        assert_eq!(cache.get("996"), None);
        cache.insert("a".into(), 1);
        assert_eq!(cache.get("a"), Some(1));
    }

    #[test]
    fn buffered_cursor_state_fetchmany_and_fetchall_advance_cursor() {
        Python::initialize();
        Python::attach(|py| {
            let mut state = BufferedCursorState::new();
            let desc = build_description_7tuple(py, [("id", None, Some(false))])
                .expect("build_description_7tuple");
            let rows = rows_to_tuples(py, &[vec![1_i64], vec![2], vec![3], vec![4]], |py, v| {
                Ok(v.into_pyobject(py)?.into_any().unbind())
            })
            .expect("rows_to_tuples");
            state.store(Some(desc), rows, 4, None);

            let first_two = state.fetchmany(py, Some(2)).expect("fetchmany(2)");
            assert_eq!(
                first_two
                    .bind(py)
                    .extract::<Vec<(i64,)>>()
                    .expect("extract first_two"),
                vec![(1,), (2,)]
            );
            let rest = state.fetchall(py).expect("fetchall");
            assert_eq!(
                rest.bind(py)
                    .extract::<Vec<(i64,)>>()
                    .expect("extract rest"),
                vec![(3,), (4,)]
            );
            assert!(
                state
                    .fetchall(py)
                    .expect("empty fetchall")
                    .bind(py)
                    .is_empty()
            );
        });
    }

    #[test]
    fn names_to_py_list_and_zero_one_wide_struct_hydration() {
        Python::initialize();
        Python::attach(|py| {
            let empty = super::names_to_py_list(py, &[] as &[&str]).unwrap();
            assert!(empty.is_empty());
            let list = super::names_to_py_list(py, &["id", "name", "email"]).unwrap();
            assert_eq!(
                list.extract::<Vec<String>>().unwrap(),
                vec!["id", "name", "email"]
            );

            // 0 columns with a callable accepting no args.
            let zero_factory = py.eval(c"lambda: 'zero'", None, None).expect("zero lambda");
            let zero_res = rows_to_structs_or_raw(
                py,
                &[] as &[&str],
                &[Vec::<usize>::new(), Vec::new()],
                &zero_factory,
                false,
                |py, _, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
            )
            .unwrap();
            assert_eq!(
                zero_res.extract::<Vec<String>>().unwrap(),
                vec!["zero", "zero"]
            );

            // 1 column with &[&str] directly (no Vec<String> allocation).
            let one_factory = py
                .eval(c"lambda *, x: x * 10", None, None)
                .expect("one lambda");
            let one_res = rows_to_structs_or_raw(
                py,
                &["x"],
                &[vec![2usize], vec![5usize]],
                &one_factory,
                false,
                |py, _, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
            )
            .unwrap();
            assert_eq!(one_res.extract::<Vec<usize>>().unwrap(), vec![20, 50]);
        });
    }

    #[test]
    fn struct_hydration_plan_cache_handles_gc_aba_and_non_weakrefable_callables() {
        Python::initialize();
        Python::attach(|py| {
            let gc = py.import("gc").unwrap();
            let msgspec = py.import("msgspec").unwrap();

            // Repeatedly define dynamic msgspec.Struct types with opposite field orders,
            // hydrate, drop, and run gc.collect() so CPython can recycle type addresses.
            for round in 0..16 {
                let fields: [&str; 2] = if round % 2 == 0 {
                    ["a", "b"]
                } else {
                    ["b", "a"]
                };
                let cls = msgspec
                    .call_method1("defstruct", (format!("DynStruct{round}"), fields))
                    .unwrap();
                let rows = rows_to_structs_or_raw(
                    py,
                    &["a", "b"],
                    &[vec![10usize, 20usize]],
                    &cls,
                    false,
                    |py, _, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                )
                .unwrap();
                let item = rows.get_item(0).unwrap();
                assert_eq!(item.getattr("a").unwrap().extract::<usize>().unwrap(), 10);
                assert_eq!(item.getattr("b").unwrap().extract::<usize>().unwrap(), 20);
                drop(item);
                drop(rows);
                drop(cls);
                gc.call_method0("collect").unwrap();
            }

            // Builtin C callable (`dict`) is not weakrefable in CPython; must fall back cleanly.
            let dict_cls = py.get_type::<pyo3::types::PyDict>();
            let dict_rows = rows_to_structs_or_raw(
                py,
                &["k1", "k2"],
                &[vec![1usize, 2usize]],
                dict_cls.as_any(),
                false,
                |py, _, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
            )
            .unwrap();
            let first = dict_rows.get_item(0).unwrap();
            assert_eq!(first.get_item("k1").unwrap().extract::<usize>().unwrap(), 1);
            assert_eq!(first.get_item("k2").unwrap().extract::<usize>().unwrap(), 2);
        });
    }

    #[test]
    fn rows_to_structs_does_not_expose_partial_list_to_gc_and_supports_raw_mismatch() {
        Python::initialize();
        Python::attach(|py| {
            let module = PyModule::from_code(
                py,
                pyo3::ffi::c_str!(
                    r#"
import gc
import msgspec

class Item(msgspec.Struct):
    a: int
    b: int

seen = []
observed_list_referrers = []

def probe(*, a):
    if seen:
        refs = [obj for obj in gc.get_referrers(seen[0]) if type(obj) is list and obj is not seen]
        observed_list_referrers.extend(refs)
    marker = {"a": a}
    seen.append(marker)
    return marker

def raise_value_error(*, a):
    raise ValueError("bad value")

def fail_second(*, a):
    if a == 2:
        raise TypeError("row 2 mismatch")
    return a
"#
                ),
                c"struct_gc_probe.py",
                c"struct_gc_probe",
            )
            .unwrap();

            let probe = module.getattr("probe").unwrap();
            let hydrated = rows_to_structs_or_raw(
                py,
                &["a"],
                &[vec![1usize], vec![2usize], vec![3usize]],
                &probe,
                false,
                |py, _, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
            )
            .unwrap()
            .cast_into::<PyList>()
            .unwrap();
            assert_eq!(hydrated.len(), 3);
            assert_eq!(
                module
                    .getattr("observed_list_referrers")
                    .unwrap()
                    .len()
                    .unwrap(),
                0
            );

            let item = module.getattr("Item").unwrap();
            let rows = vec![vec![10usize, 20usize], vec![30usize, 40usize]];

            let mut conversions = 0usize;
            let raw = super::rows_to_structs_or_raw(
                py,
                &["a", "unexpected"],
                &rows,
                &item,
                true,
                |py, _, v| {
                    conversions += 1;
                    Ok(v.into_pyobject(py)?.into_any().unbind())
                },
            )
            .unwrap();
            let (raw_rows, raw_cols): (Vec<(usize, usize)>, (String, String)) =
                raw.extract().unwrap();
            assert_eq!(raw_rows, vec![(10, 20), (30, 40)]);
            assert_eq!(raw_cols, ("a".to_string(), "unexpected".to_string()));
            assert_eq!(conversions, 4);

            let dup =
                super::rows_to_structs_or_raw(py, &["a", "a"], &rows, &item, true, |py, _, v| {
                    Ok(v.into_pyobject(py)?.into_any().unbind())
                })
                .unwrap();
            let (dup_rows, dup_cols): (Vec<(usize, usize)>, (String, String)) =
                dup.extract().unwrap();
            assert_eq!(dup_rows, vec![(10, 20), (30, 40)]);
            assert_eq!(dup_cols, ("a".to_string(), "a".to_string()));

            let fail_second = module.getattr("fail_second").unwrap();
            let second = super::rows_to_structs_or_raw(
                py,
                &["a"],
                &[vec![1usize], vec![2usize], vec![3usize]],
                &fail_second,
                true,
                |py, _, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
            )
            .unwrap();
            let (second_rows, second_cols): (Vec<(usize,)>, (String,)) = second.extract().unwrap();
            assert_eq!(second_rows, vec![(1,), (2,), (3,)]);
            assert_eq!(second_cols, ("a".to_string(),));

            let strict_err = super::rows_to_structs_or_raw(
                py,
                &["a", "unexpected"],
                &rows,
                &item,
                false,
                |py, _, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
            )
            .unwrap_err();
            assert!(strict_err.is_instance_of::<PyTypeError>(py));

            let raise_val = module.getattr("raise_value_error").unwrap();
            let val_err = super::rows_to_structs_or_raw(
                py,
                &["a"],
                &[vec![1usize]],
                &raise_val,
                true,
                |py, _, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
            )
            .unwrap_err();
            assert!(val_err.is_instance_of::<PyValueError>(py));

            let cell_err =
                super::rows_to_structs_or_raw(py, &["a", "b"], &rows, &item, true, |_py, _, _| {
                    Err(PyTypeError::new_err("cell conversion failed"))
                })
                .unwrap_err();
            assert!(cell_err.is_instance_of::<PyTypeError>(py));

            let ragged_plan_err = rows_to_structs_or_raw(
                py,
                &["a", "unexpected"],
                &[vec![1usize]],
                &item,
                true,
                |py, _, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
            )
            .unwrap_err();
            assert!(ragged_plan_err.is_instance_of::<PyValueError>(py));

            let ragged_tail_err = rows_to_structs_or_raw(
                py,
                &["a"],
                &[vec![2usize], vec![3usize, 4usize]],
                &fail_second,
                true,
                |py, _, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
            )
            .unwrap_err();
            assert!(ragged_tail_err.is_instance_of::<PyValueError>(py));
        });
    }
}
