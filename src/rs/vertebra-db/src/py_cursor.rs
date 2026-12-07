//! Shared PEP 249 buffered cursor state, generic SQL plan LRU cache, and column-description helpers
//! for `vertebra-*` SQL PyO3 extensions.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};

use crate::py_errors::{cursor_interface_err, cursor_programming_err};

/// Default per-process capacity for compiled SQL/parameter plan LRU caches.
pub const DEFAULT_PLAN_CACHE_CAPACITY: usize = 512;

/// Bounded LRU cache keyed by SQL text (`Box<str>`).
pub struct PlanLruCache<V> {
    capacity: usize,
    entries: HashMap<Box<str>, V>,
    order: VecDeque<Box<str>>,
}

impl<V: Clone> PlanLruCache<V> {
    /// Construct a bounded LRU cache holding at most `capacity` entries (clamped to `>= 1`).
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            capacity: cap,
            entries: HashMap::with_capacity(cap),
            order: VecDeque::with_capacity(cap),
        }
    }

    /// Look up `key`, promoting it to most-recently-used on hit.
    pub fn get(&mut self, key: &str) -> Option<V> {
        let val = self.entries.get(key).cloned()?;
        if self.order.back().map(AsRef::as_ref) != Some(key)
            && let Some(pos) = self.order.iter().rposition(|k| k.as_ref() == key)
            && let Some(entry_key) = self.order.remove(pos)
        {
            self.order.push_back(entry_key);
        }
        Some(val)
    }

    /// Insert `(key, value)` if absent, evicting the least-recently-used key when at capacity.
    pub fn insert(&mut self, key: Box<str>, value: V) -> V {
        if let Some(existing) = self.get(key.as_ref()) {
            return existing;
        }
        while self.entries.len() >= self.capacity {
            if let Some(evicted) = self.order.pop_front() {
                self.entries.remove(evicted.as_ref());
            } else {
                break;
            }
        }
        self.order.push_back(key.clone());
        self.entries.insert(key, value.clone());
        value
    }

    /// Return the current number of cached entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Return `true` when the cache holds no entries.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Remove all cached entries.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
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
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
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
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.clear_result();
        self.settled = true;
    }
}

impl<S: CursorResultState> Drop for BufferedExecutingGuard<S> {
    fn drop(&mut self) {
        if !self.settled {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.clear_result();
            self.settled = true;
        }
        self.executing.store(false, Ordering::Release);
    }
}

/// In-flight statement guard for async cursors that clears unsettled state under `Python::attach`
/// on drop.
///
/// # Threading Contract
///
/// `Drop` calls `Python::attach` whenever the guard is dropped unsettled. Never use this guard
/// where it can be dropped on a Tokio worker thread; use [`BufferedExecutingGuard`] instead so
/// worker threads never call `Python::attach`.
pub struct AttachingExecutingGuard<S: CursorResultState> {
    state: Arc<Mutex<S>>,
    executing: Arc<AtomicBool>,
    settled: bool,
}

impl<S: CursorResultState> AttachingExecutingGuard<S> {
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

    /// Apply `apply` under the state mutex and mark the guard settled before releasing
    /// `executing` on drop.
    pub fn settle_with<R>(mut self, apply: impl FnOnce(&mut S) -> R) -> R {
        let out = apply(&mut lock_state(&self.state));
        self.settled = true;
        out
    }
}

impl<S: CursorResultState> Drop for AttachingExecutingGuard<S> {
    fn drop(&mut self) {
        if !self.settled {
            Python::attach(|_| {
                lock_state(&self.state).clear_result();
            });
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
    for row in iter {
        let row_iter = row.into_iter();
        let (cell_lower, _) = row_iter.size_hint();
        let mut cells = Vec::with_capacity(cell_lower);
        for cell in row_iter {
            cells.push(convert_cell(py, cell)?);
        }
        out.push(PyTuple::new(py, cells)?.unbind());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use pyo3::exceptions::PyRuntimeError;
    use pyo3::prelude::*;

    use super::{
        AttachingExecutingGuard, BufferedCursorState, BufferedExecutingGuard, CursorResultState,
        PlanLruCache, build_description_7tuple, lock_state, rows_to_tuples,
    };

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
    fn attaching_executing_guard_settle_and_unsettled_drop() {
        Python::initialize();
        Python::attach(|py| {
            let state = Arc::new(Mutex::new(DummyState {
                value: 10,
                cleared: false,
            }));
            let executing = Arc::new(AtomicBool::new(false));

            let guard = AttachingExecutingGuard::try_acquire(py, &state, &executing)
                .expect("first acquire");
            assert!(AttachingExecutingGuard::try_acquire(py, &state, &executing).is_err());

            let out = guard.settle_with(|s| {
                s.value = 20;
                s.value
            });
            assert_eq!(out, 20);
            assert!(!executing.load(Ordering::Acquire));
            assert!(!lock_state(&state).cleared);

            let guard2 = AttachingExecutingGuard::try_acquire(py, &state, &executing)
                .expect("second acquire");
            drop(guard2);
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
        let mut cache = PlanLruCache::new(2);
        cache.insert("SELECT 1".into(), 1_u32);
        cache.insert("SELECT 2".into(), 2_u32);
        assert_eq!(cache.get("SELECT 2"), Some(2));
        assert_eq!(cache.get("SELECT 1"), Some(1));
        cache.insert("SELECT 3".into(), 3_u32);
        assert_eq!(cache.get("SELECT 2"), None);
        assert_eq!(cache.get("SELECT 1"), Some(1));
        assert_eq!(cache.get("SELECT 3"), Some(3));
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
}
