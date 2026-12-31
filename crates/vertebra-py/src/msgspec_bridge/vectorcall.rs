use std::ptr;

use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyTuple};
use vertebra_db::py_cursor::{SmallPyArgs, call_vectorcall_noargs, check_vectorcall_ptr};

use super::dispatch::ColumnPermutationPlan;

/// Instantiate a `msgspec.Struct`, `@dataclass`, `attrs`, or Python type via `PyObject_Vectorcall`.
#[pyfunction]
#[pyo3(signature = (cls, args=None, kwargs=None))]
pub fn instantiate_struct_vectorcall<'py>(
    py: Python<'py>,
    cls: &Bound<'py, PyAny>,
    args: Option<&Bound<'py, PyTuple>>,
    kwargs: Option<&Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyAny>> {
    call_vectorcall(py, cls, args, kwargs)
}

/// Invoke a Python callable via `PyObject_Vectorcall` / `PyObject_VectorcallDict` using a stack buffer.
#[pyfunction]
#[pyo3(signature = (callable, args=None, kwargs=None))]
pub fn call_vectorcall<'py>(
    py: Python<'py>,
    callable: &Bound<'py, PyAny>,
    args: Option<&Bound<'py, PyTuple>>,
    kwargs: Option<&Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyAny>> {
    // SAFETY: `py` witnesses the attached GIL; `callable`, `args`, and `kwargs` stay borrowed,
    // `PyTuple_GET_ITEM` reads in-bounds `0..nargs`, slot 0 is reserved for
    // `PY_VECTORCALL_ARGUMENTS_OFFSET`, and `Bound::from_owned_ptr` adopts the non-null result.
    unsafe {
        let nargs = args.map_or(0, |t| t.len());
        let kwargs_ptr = match kwargs {
            Some(d) if !d.is_empty() => d.as_ptr(),
            _ => ptr::null_mut(),
        };

        let res = if nargs == 0 && kwargs_ptr.is_null() {
            call_vectorcall_noargs(callable.as_ptr())
        } else {
            let mut arg_buf = SmallPyArgs::with_len(nargs);
            if let Some(t) = args {
                let tuple_ptr = t.as_ptr();
                for (i, slot) in arg_buf.as_items_mut_slice().iter_mut().enumerate() {
                    *slot = ffi::PyTuple_GET_ITEM(tuple_ptr, i as ffi::Py_ssize_t);
                }
            }
            if kwargs_ptr.is_null() {
                arg_buf.invoke(callable.as_ptr(), nargs, ptr::null_mut())
            } else {
                arg_buf.invoke_dict(callable.as_ptr(), nargs, kwargs_ptr)
            }
        };
        Ok(Bound::from_owned_ptr(py, check_vectorcall_ptr(py, res)?))
    }
}

/// Look up `key_ptr` in `dict_ptr` and return a fresh owned reference when present.
///
/// # Safety
/// `py` witnesses the attached thread state, `dict_ptr` must be a valid `PyDict*`, and
/// `key_ptr` must be a valid `PyObject*`. Callers own the returned `Some(ptr)` and must
/// `Py_DECREF` it.
#[inline]
pub(crate) unsafe fn dict_get_item_ref(
    py: Python<'_>,
    dict_ptr: *mut ffi::PyObject,
    key_ptr: *mut ffi::PyObject,
) -> PyResult<Option<*mut ffi::PyObject>> {
    #[cfg(Py_3_13)]
    {
        let mut out: *mut ffi::PyObject = ptr::null_mut();
        // SAFETY: `dict_ptr` is a `PyDict*` and `key_ptr` is a live `PyObject*` under `py`.
        let rc = unsafe { ffi::PyDict_GetItemRef(dict_ptr, key_ptr, &mut out) };
        match rc {
            1 => Ok(Some(out)),
            0 => Ok(None),
            _ => Err(PyErr::fetch(py)),
        }
    }
    #[cfg(not(Py_3_13))]
    {
        // SAFETY: `dict_ptr` is a `PyDict*` and `key_ptr` is a live `PyObject*` under `py`.
        let borrowed = unsafe { ffi::PyDict_GetItemWithError(dict_ptr, key_ptr) };
        if !borrowed.is_null() {
            // SAFETY: `borrowed` is a valid non-null `PyObject*` while attached to Python.
            return Ok(Some(unsafe { ffi::Py_NewRef(borrowed) }));
        }
        // SAFETY: `PyErr_Occurred` is safe while attached to Python.
        if unsafe { !ffi::PyErr_Occurred().is_null() } {
            Err(PyErr::fetch(py))
        } else {
            Ok(None)
        }
    }
}

pub(super) struct OwnedPyPtr(pub(super) *mut ffi::PyObject);

impl Drop for OwnedPyPtr {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` is an owned `PyObject*` under an active `Python<'_>` token.
            unsafe {
                ffi::Py_DECREF(self.0);
            }
        }
    }
}

/// Thin RAII decref wrapper over `SmallPyArgs` for owned `PyObject*` vectorcall arguments.
pub(super) struct OwnedPtrs {
    args: SmallPyArgs,
}

impl OwnedPtrs {
    #[inline]
    pub(super) fn with_capacity(n: usize) -> Self {
        Self {
            args: SmallPyArgs::with_len(n),
        }
    }

    #[inline]
    // SAFETY: `py` witnesses an attached thread state and `list_ptr` is a valid borrowed `PyList*`.
    pub(super) unsafe fn capture_pylist(py: Python<'_>, list_ptr: *mut ffi::PyObject) -> Self {
        // SAFETY: `list_ptr` is a valid borrowed `PyList*` kept alive by the caller under `py`.
        let list_bound = unsafe { Bound::from_borrowed_ptr(py, list_ptr) };
        pyo3::sync::critical_section::with_critical_section(&list_bound, || {
            // SAFETY: Inside the critical section on `list_ptr`, reading size and elements with
            // `Py_NewRef` is safe against concurrent list mutation on free-threaded Python.
            unsafe {
                let len = ffi::PyList_GET_SIZE(list_ptr) as usize;
                let mut owned = Self::with_capacity(len);
                for (i, slot) in owned.args.as_items_mut_slice().iter_mut().enumerate() {
                    *slot = ffi::Py_NewRef(ffi::PyList_GET_ITEM(list_ptr, i as ffi::Py_ssize_t));
                }
                owned
            }
        })
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.args.len()
    }

    #[inline]
    pub(super) fn set(&mut self, idx: usize, ptr_val: *mut ffi::PyObject) {
        self.args.set(idx, ptr_val);
    }

    #[inline]
    pub(super) fn as_items_slice(&self) -> &[*mut ffi::PyObject] {
        self.args.as_items_slice()
    }

    #[inline]
    // SAFETY: Caller guarantees valid `callable_ptr`, populated active slots, and valid optional
    // `kwnames_ptr`.
    pub(super) unsafe fn invoke(
        &mut self,
        callable_ptr: *mut ffi::PyObject,
        n_pos: usize,
        kwnames_ptr: *mut ffi::PyObject,
    ) -> *mut ffi::PyObject {
        // SAFETY: Caller guarantees valid `callable_ptr`, populated active slots, and valid
        // optional `kwnames_ptr`.
        unsafe { self.args.invoke(callable_ptr, n_pos, kwnames_ptr) }
    }

    #[inline]
    // SAFETY: Caller guarantees valid `callable_ptr`, populated slots matching `plan` / `kwnames_ptr`.
    pub(super) unsafe fn invoke_with_plan(
        &mut self,
        callable_ptr: *mut ffi::PyObject,
        kwnames_ptr: *mut ffi::PyObject,
        plan: &ColumnPermutationPlan,
    ) -> *mut ffi::PyObject {
        // SAFETY: Caller guarantees valid `callable_ptr`, populated active slots in `self.args`
        // matching `plan`, and a valid `kwnames_ptr` for the `Keywords` branch.
        unsafe {
            match plan {
                ColumnPermutationPlan::Identity(n) => {
                    self.args.invoke(callable_ptr, *n, ptr::null_mut())
                }
                ColumnPermutationPlan::Permuted(perm) => call_vectorcall_permuted_borrowed(
                    callable_ptr,
                    self.args.as_items_slice(),
                    perm,
                ),
                ColumnPermutationPlan::Keywords => self.args.invoke(callable_ptr, 0, kwnames_ptr),
            }
        }
    }
}

impl Drop for OwnedPtrs {
    fn drop(&mut self) {
        // SAFETY: Every non-null pointer in `self.args` is an owned reference under an active
        // `Python<'_>` token that outlives this guard.
        unsafe {
            for &ptr_val in self.args.as_items_slice() {
                if !ptr_val.is_null() {
                    ffi::Py_DECREF(ptr_val);
                }
            }
        }
    }
}

#[inline]
// SAFETY: `callable_ptr` is a valid callable `PyObject*` and every pointer in `items` at
// `indices` is a valid `PyObject*` kept alive across `PyObject_Vectorcall`.
unsafe fn call_vectorcall_permuted_borrowed(
    callable_ptr: *mut ffi::PyObject,
    items: &[*mut ffi::PyObject],
    indices: &[usize],
) -> *mut ffi::PyObject {
    let mut args = SmallPyArgs::with_len(indices.len());
    for (dst, &src) in indices.iter().enumerate() {
        args.set(dst, items[src]);
    }
    // SAFETY: Caller guarantees live `callable_ptr` and `items[src]` for every `src` in `indices`.
    unsafe { args.invoke(callable_ptr, indices.len(), ptr::null_mut()) }
}

#[inline]
// SAFETY: `callable_ptr`, `tuple_ptr` (an exact `PyTuple*` of length >= `count`), and optional
// `kwnames_ptr` are valid `PyObject*` references kept alive across `PyObject_Vectorcall`.
pub(super) unsafe fn call_vectorcall_slice_from_tuple(
    callable_ptr: *mut ffi::PyObject,
    tuple_ptr: *mut ffi::PyObject,
    count: usize,
    kwnames_ptr: *mut ffi::PyObject,
) -> *mut ffi::PyObject {
    let n_pos = if kwnames_ptr.is_null() { count } else { 0 };
    let mut args = SmallPyArgs::with_len(count);
    // SAFETY: `count <= PyTuple_GET_SIZE(tuple_ptr)` is verified by caller.
    unsafe {
        for (i, slot) in args.as_items_mut_slice().iter_mut().enumerate() {
            *slot = ffi::PyTuple_GET_ITEM(tuple_ptr, i as ffi::Py_ssize_t);
        }
        args.invoke(callable_ptr, n_pos, kwnames_ptr)
    }
}

#[inline]
// SAFETY: `callable_ptr`, `tuple_ptr` (an exact `PyTuple*` with `src < len` for all `src` in
// `indices`), and optional `kwnames_ptr` are valid `PyObject*` references kept alive across
// `PyObject_Vectorcall`.
pub(super) unsafe fn call_vectorcall_indices_from_tuple(
    callable_ptr: *mut ffi::PyObject,
    tuple_ptr: *mut ffi::PyObject,
    indices: &[usize],
    kwnames_ptr: *mut ffi::PyObject,
) -> *mut ffi::PyObject {
    let n_pos = if kwnames_ptr.is_null() {
        indices.len()
    } else {
        0
    };
    let mut args = SmallPyArgs::with_len(indices.len());
    // SAFETY: Caller verified all `src` in `indices` are in bounds of `tuple_ptr`.
    unsafe {
        for (dst, &src) in indices.iter().enumerate() {
            args.set(
                dst,
                ffi::PyTuple_GET_ITEM(tuple_ptr, src as ffi::Py_ssize_t),
            );
        }
        args.invoke(callable_ptr, n_pos, kwnames_ptr)
    }
}

/// Fetch one owned `PyObject*` per `kwnames` entry via `fetch` into `OwnedPtrs` and invoke `schema_type`.
#[inline]
// SAFETY: `py` witnesses the attached GIL, `schema_type` is callable, `kwnames` is a valid
// `PyTuple*` of string keys, and `fetch(key_ptr)` returns a fresh owned `PyObject*` on `Ok`.
pub(super) unsafe fn hydrate_by_kwnames<'py, F>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    kwnames: &Bound<'py, PyTuple>,
    mut fetch: F,
) -> PyResult<*mut ffi::PyObject>
where
    F: FnMut(*mut ffi::PyObject) -> PyResult<*mut ffi::PyObject>,
{
    let n = kwnames.len();
    let kwnames_ptr = kwnames.as_ptr();
    let mut owned = OwnedPtrs::with_capacity(n);
    // SAFETY: `kwnames_ptr` is a live `PyTuple*` of length `n`, `owned` decrefs every populated
    // slot on early error return or drop after `invoke`.
    unsafe {
        for i in 0..n {
            let key_ptr = ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t);
            owned.set(i, fetch(key_ptr)?);
        }
        let res = owned.invoke(schema_type.as_ptr(), 0, kwnames_ptr);
        drop(owned);
        check_vectorcall_ptr(py, res)
    }
}

/// Hydrate a `PyList`, `PyTuple`, or generic Python iterable into a new `PyList`.
///
/// The `hydrate_item` closure receives `(item_ptr, is_generic_iter)` and must return a freshly
/// owned `PyObject*`.
#[inline]
// SAFETY: `py` witnesses the attached GIL and `source` is a live Python sequence/iterable.
pub(super) unsafe fn map_batch_to_pylist<'py, F>(
    py: Python<'py>,
    source: &Bound<'py, PyAny>,
    mut hydrate_item: F,
) -> PyResult<Bound<'py, PyList>>
where
    F: FnMut(*mut ffi::PyObject, bool) -> PyResult<*mut ffi::PyObject>,
{
    let src_ptr = source.as_ptr();
    // SAFETY: `PyList` elements are snapshotted via `OwnedPtrs::capture_pylist` inside a critical
    // section before invoking `hydrate_item`, `PyTuple` elements stay borrowed, `PyList_SET_ITEM`
    // steals each freshly owned pointer at `i < len` (decref'ing `out_list` on error), and
    // `Bound::from_owned_ptr` adopts the populated `PyList*`.
    unsafe {
        if ffi::PyList_Check(src_ptr) != 0 {
            let snapshot = OwnedPtrs::capture_pylist(py, src_ptr);
            let out_list = ffi::PyList_New(snapshot.len() as ffi::Py_ssize_t);
            if out_list.is_null() {
                return Err(PyErr::fetch(py));
            }
            for (i, &item_ptr) in snapshot.as_items_slice().iter().enumerate() {
                match hydrate_item(item_ptr, false) {
                    Ok(hydrated) => ffi::PyList_SET_ITEM(out_list, i as ffi::Py_ssize_t, hydrated),
                    Err(err) => {
                        ffi::Py_DECREF(out_list);
                        return Err(err);
                    }
                }
            }
            return Ok(Bound::from_owned_ptr(py, out_list).cast_into_unchecked());
        }

        if ffi::PyTuple_Check(src_ptr) != 0 {
            let len = ffi::PyTuple_GET_SIZE(src_ptr);
            let out_list = ffi::PyList_New(len);
            if out_list.is_null() {
                return Err(PyErr::fetch(py));
            }
            for i in 0..len {
                let item_ptr = ffi::PyTuple_GET_ITEM(src_ptr, i);
                match hydrate_item(item_ptr, false) {
                    Ok(hydrated) => ffi::PyList_SET_ITEM(out_list, i, hydrated),
                    Err(err) => {
                        ffi::Py_DECREF(out_list);
                        return Err(err);
                    }
                }
            }
            return Ok(Bound::from_owned_ptr(py, out_list).cast_into_unchecked());
        }
    }

    let out = PyList::empty(py);
    for item_res in source.try_iter()? {
        let item = item_res?;
        let hydrated_ptr = hydrate_item(item.as_ptr(), true)?;
        // SAFETY: `hydrate_item` returned a non-null freshly owned `PyObject*` under `py`.
        let hydrated = unsafe { Bound::from_owned_ptr(py, hydrated_ptr) };
        out.append(hydrated)?;
    }
    Ok(out)
}
