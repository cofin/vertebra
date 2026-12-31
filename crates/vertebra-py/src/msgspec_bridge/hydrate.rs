use std::ptr;

use pyo3::ffi;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyList, PyString, PyTuple};
use vertebra_db::py_cursor::{
    SMALL_PY_ARGS_CAP, SmallPyArgs, call_vectorcall_noargs, check_vectorcall_ptr,
};

use super::dispatch::{
    ColumnPermutationPlan, DispatchKind, TypeDispatchEntry, build_column_permutation_plan,
    get_sqlalchemy_base_row_type, lookup_dispatch_entry, normalize_columns_tuple_with_entry,
    validate_unique_kwnames,
};
use super::vectorcall::{
    OwnedPtrs, call_vectorcall_indices_from_tuple, call_vectorcall_slice_from_tuple,
    dict_get_item_ref, hydrate_by_kwnames, map_batch_to_pylist,
};

enum BaseRowPlan {
    Identity(usize),
    Positional { src_indices: Vec<usize> },
    Keywords { src_indices: Vec<usize> },
    Fallback,
}

struct BaseRowBatchCache<'py> {
    parent_ptr: usize,
    _parent_pin: Option<Bound<'py, PyAny>>,
    plan: BaseRowPlan,
}

impl<'py> BaseRowBatchCache<'py> {
    #[inline]
    fn new() -> Self {
        Self {
            parent_ptr: 0,
            _parent_pin: None,
            plan: BaseRowPlan::Fallback,
        }
    }
}

fn extract_parent_keys<'py>(
    py: Python<'py>,
    parent: &Bound<'py, PyAny>,
) -> Option<Vec<Bound<'py, PyString>>> {
    if let Ok(keys_attr) = parent.getattr(intern!(py, "_keys")) {
        if let Ok(list) = keys_attr.cast::<PyList>() {
            let mut out = Vec::with_capacity(list.len());
            for item in list.iter() {
                out.push(item.cast_into::<PyString>().ok()?);
            }
            return Some(out);
        }
        if let Ok(tuple) = keys_attr.cast::<PyTuple>() {
            let mut out = Vec::with_capacity(tuple.len());
            for item in tuple.iter() {
                out.push(item.cast_into::<PyString>().ok()?);
            }
            return Some(out);
        }
    }

    let keys_view = parent.getattr(intern!(py, "keys")).ok()?;
    let iter = keys_view.try_iter().ok()?;
    let mut out = Vec::new();
    for item_res in iter {
        let item = item_res.ok()?;
        out.push(item.cast_into::<PyString>().ok()?);
    }
    Some(out)
}

fn build_base_row_plan(
    py: Python<'_>,
    parent: &Bound<'_, PyAny>,
    kwnames: &Bound<'_, PyTuple>,
    plan: &ColumnPermutationPlan,
) -> BaseRowPlan {
    if kwnames.is_empty() {
        return BaseRowPlan::Fallback;
    }
    let Some(parent_keys) = extract_parent_keys(py, parent) else {
        return BaseRowPlan::Fallback;
    };

    let kw_len = kwnames.len();
    let kwnames_ptr = kwnames.as_ptr();
    let mut data_indices = Vec::with_capacity(kw_len);

    for i in 0..kw_len {
        // SAFETY: `i < kw_len` is in bounds of live `PyTuple` `kwnames`.
        let kw_bound = unsafe {
            Bound::from_borrowed_ptr(py, ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t))
        };
        let Ok(kw_str_obj) = kw_bound.cast::<PyString>() else {
            return BaseRowPlan::Fallback;
        };
        let kw_ptr = kw_str_obj.as_ptr();
        let mut found = parent_keys.iter().position(|pk| pk.as_ptr() == kw_ptr);
        if found.is_none() {
            let Ok(kw_str) = kw_str_obj.to_str() else {
                return BaseRowPlan::Fallback;
            };
            found = parent_keys
                .iter()
                .position(|pk| pk.to_str().ok() == Some(kw_str));
        }
        let Some(idx) = found else {
            return BaseRowPlan::Fallback;
        };
        data_indices.push(idx);
    }

    match plan {
        ColumnPermutationPlan::Identity(n) => {
            if data_indices
                .iter()
                .enumerate()
                .all(|(dst, &src)| dst == src)
            {
                BaseRowPlan::Identity(*n)
            } else {
                BaseRowPlan::Positional {
                    src_indices: data_indices,
                }
            }
        }
        ColumnPermutationPlan::Permuted(perm) => {
            let combined: Vec<usize> = perm.iter().map(|&kw_idx| data_indices[kw_idx]).collect();
            if combined.iter().enumerate().all(|(dst, &src)| dst == src) {
                BaseRowPlan::Identity(combined.len())
            } else {
                BaseRowPlan::Positional {
                    src_indices: combined,
                }
            }
        }
        ColumnPermutationPlan::Keywords => BaseRowPlan::Keywords {
            src_indices: data_indices,
        },
    }
}

#[inline]
#[allow(
    clippy::too_many_arguments,
    reason = "Flat internal hot-path helper avoids allocating an options struct per row"
)]
// SAFETY: `py` witnesses the attached GIL and `item_ptr` is a valid non-null borrowed
// `PyObject*` kept alive by the caller for the hydration call; returns a fresh owned `PyObject*`.
unsafe fn hydrate_single_item<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    skip_container_isinstance: bool,
    pydantic_validate_python: Option<&Bound<'py, PyAny>>,
    item_ptr: *mut ffi::PyObject,
    kwnames: &Bound<'py, PyTuple>,
    plan: &ColumnPermutationPlan,
    explicit_columns: bool,
    base_row_cache: &mut BaseRowBatchCache<'py>,
) -> PyResult<*mut ffi::PyObject> {
    // SAFETY: `item_ptr` is a valid borrowed `PyObject*` under `py`; dict probes use owned
    // `dict_get_item_ref` guarded by `OwnedPtrs`, tuple and `BaseRow._data` elements remain
    // borrowed from live tuples across `PyObject_Vectorcall`, snapshotted list items and
    // mapping/ORM attributes are freed before returning, and `Ok` returns a fresh owned pointer.
    unsafe {
        let is_exact_container = ffi::PyTuple_CheckExact(item_ptr) != 0
            || ffi::PyDict_CheckExact(item_ptr) != 0
            || ffi::PyList_CheckExact(item_ptr) != 0;
        if !(skip_container_isinstance && is_exact_container) {
            match ffi::PyObject_IsInstance(item_ptr, schema_type.as_ptr()) {
                -1 => return Err(PyErr::fetch(py)),
                1 => return Ok(ffi::Py_NewRef(item_ptr)),
                _ => {}
            }
        }

        if ffi::PyDict_Check(item_ptr) != 0 {
            if let Some(val_fn) = pydantic_validate_python {
                let mut args = [ptr::null_mut(), item_ptr];
                let res = ffi::PyObject_Vectorcall(
                    val_fn.as_ptr(),
                    args.as_mut_ptr().add(1),
                    1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                    ptr::null_mut(),
                );
                return check_vectorcall_ptr(py, res);
            }

            let kw_len = kwnames.len();
            if kw_len > 0 {
                let kwnames_ptr = kwnames.as_ptr();
                if explicit_columns {
                    let mut owned = OwnedPtrs::with_capacity(kw_len);
                    let mut present_count = 0usize;
                    let mut present_mask_stack: [bool; SMALL_PY_ARGS_CAP] =
                        [false; SMALL_PY_ARGS_CAP];
                    let mut present_mask_heap: Vec<bool> = if kw_len > SMALL_PY_ARGS_CAP {
                        vec![false; kw_len]
                    } else {
                        Vec::new()
                    };
                    let present_mask: &mut [bool] = if kw_len <= SMALL_PY_ARGS_CAP {
                        &mut present_mask_stack[..kw_len]
                    } else {
                        &mut present_mask_heap[..]
                    };

                    for (i, is_present) in present_mask.iter_mut().enumerate() {
                        let key_ptr = ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t);
                        if let Some(val_ptr) = dict_get_item_ref(py, item_ptr, key_ptr)? {
                            owned.set(i, val_ptr);
                            *is_present = true;
                            present_count += 1;
                        }
                    }

                    let res = if present_count == kw_len {
                        owned.invoke_with_plan(schema_type.as_ptr(), kwnames_ptr, plan)
                    } else if present_count == 0 {
                        call_vectorcall_noargs(schema_type.as_ptr())
                    } else {
                        let subset_kwnames = ffi::PyTuple_New(present_count as ffi::Py_ssize_t);
                        if subset_kwnames.is_null() {
                            return Err(PyErr::fetch(py));
                        }
                        let subset_kwnames_guard = Bound::from_owned_ptr(py, subset_kwnames);
                        let items = owned.as_items_slice();
                        let mut sub_args = SmallPyArgs::with_len(present_count);
                        let mut sub_idx = 0usize;
                        for (i, &is_present) in present_mask.iter().enumerate() {
                            if is_present {
                                let key_ptr =
                                    ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t);
                                ffi::PyTuple_SET_ITEM(
                                    subset_kwnames_guard.as_ptr(),
                                    sub_idx as ffi::Py_ssize_t,
                                    ffi::Py_NewRef(key_ptr),
                                );
                                sub_args.set(sub_idx, items[i]);
                                sub_idx += 1;
                            }
                        }
                        sub_args.invoke(schema_type.as_ptr(), 0, subset_kwnames_guard.as_ptr())
                    };
                    drop(owned);
                    return check_vectorcall_ptr(py, res);
                } else if matches!(
                    plan,
                    ColumnPermutationPlan::Identity(_) | ColumnPermutationPlan::Permuted(_)
                ) {
                    let dict_len = ffi::PyDict_Size(item_ptr);
                    if dict_len >= 0 && (dict_len as usize) == kw_len {
                        let mut owned = OwnedPtrs::with_capacity(kw_len);
                        let mut all_hit = true;
                        for i in 0..kw_len {
                            let key_ptr = ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t);
                            match dict_get_item_ref(py, item_ptr, key_ptr)? {
                                Some(val_ptr) => owned.set(i, val_ptr),
                                None => {
                                    all_hit = false;
                                    break;
                                }
                            }
                        }
                        if all_hit {
                            let res =
                                owned.invoke_with_plan(schema_type.as_ptr(), kwnames_ptr, plan);
                            drop(owned);
                            return check_vectorcall_ptr(py, res);
                        }
                    }
                }
            }

            let res = ffi::PyObject_VectorcallDict(schema_type.as_ptr(), ptr::null(), 0, item_ptr);
            return check_vectorcall_ptr(py, res);
        }

        if ffi::PyTuple_Check(item_ptr) != 0 {
            let seq_len = ffi::PyTuple_GET_SIZE(item_ptr) as usize;
            let kw_len = kwnames.len();
            let res = if kw_len > 0 && kw_len == seq_len {
                match plan {
                    ColumnPermutationPlan::Identity(n) => call_vectorcall_slice_from_tuple(
                        schema_type.as_ptr(),
                        item_ptr,
                        *n,
                        ptr::null_mut(),
                    ),
                    ColumnPermutationPlan::Permuted(perm) => call_vectorcall_indices_from_tuple(
                        schema_type.as_ptr(),
                        item_ptr,
                        perm,
                        ptr::null_mut(),
                    ),
                    ColumnPermutationPlan::Keywords => call_vectorcall_slice_from_tuple(
                        schema_type.as_ptr(),
                        item_ptr,
                        seq_len,
                        kwnames.as_ptr(),
                    ),
                }
            } else {
                call_vectorcall_slice_from_tuple(
                    schema_type.as_ptr(),
                    item_ptr,
                    seq_len,
                    ptr::null_mut(),
                )
            };
            return check_vectorcall_ptr(py, res);
        }

        if ffi::PyList_Check(item_ptr) != 0 {
            let mut snapshot = OwnedPtrs::capture_pylist(py, item_ptr);
            let seq_len = snapshot.len();
            let kw_len = kwnames.len();
            let res = if kw_len > 0 && kw_len == seq_len {
                snapshot.invoke_with_plan(schema_type.as_ptr(), kwnames.as_ptr(), plan)
            } else {
                snapshot.invoke(schema_type.as_ptr(), seq_len, ptr::null_mut())
            };
            drop(snapshot);
            return check_vectorcall_ptr(py, res);
        }

        if pydantic_validate_python.is_none()
            && !kwnames.is_empty()
            && let Some(base_row_ty) = get_sqlalchemy_base_row_type(py)
            && ffi::PyObject_TypeCheck(item_ptr, base_row_ty.as_ptr() as *mut ffi::PyTypeObject)
                != 0
        {
            let item_bound = Bound::from_borrowed_ptr(py, item_ptr);
            let data_res = item_bound.getattr(intern!(py, "_data"));
            let parent_res = item_bound.getattr(intern!(py, "_parent"));
            if let (Ok(data_obj), Ok(parent_obj)) = (data_res, parent_res)
                && ffi::PyTuple_CheckExact(data_obj.as_ptr()) != 0
            {
                let parent_ptr = parent_obj.as_ptr() as usize;
                if parent_ptr != base_row_cache.parent_ptr {
                    base_row_cache.plan = build_base_row_plan(py, &parent_obj, kwnames, plan);
                    base_row_cache.parent_ptr = parent_ptr;
                    base_row_cache._parent_pin = Some(parent_obj);
                }
                let data_ptr = data_obj.as_ptr();
                let data_len = ffi::PyTuple_GET_SIZE(data_ptr) as usize;
                let maybe_res = match &base_row_cache.plan {
                    BaseRowPlan::Identity(n) if *n <= data_len => {
                        Some(call_vectorcall_slice_from_tuple(
                            schema_type.as_ptr(),
                            data_ptr,
                            *n,
                            ptr::null_mut(),
                        ))
                    }
                    BaseRowPlan::Positional { src_indices }
                        if src_indices.iter().all(|&s| s < data_len) =>
                    {
                        Some(call_vectorcall_indices_from_tuple(
                            schema_type.as_ptr(),
                            data_ptr,
                            src_indices,
                            ptr::null_mut(),
                        ))
                    }
                    BaseRowPlan::Keywords { src_indices }
                        if src_indices.iter().all(|&s| s < data_len) =>
                    {
                        Some(call_vectorcall_indices_from_tuple(
                            schema_type.as_ptr(),
                            data_ptr,
                            src_indices,
                            kwnames.as_ptr(),
                        ))
                    }
                    _ => None,
                };
                if let Some(res) = maybe_res {
                    return check_vectorcall_ptr(py, res);
                }
            }
        }

        if ffi::PyMapping_Check(item_ptr) != 0 && !kwnames.is_empty() {
            return hydrate_by_kwnames(py, schema_type, kwnames, |key_ptr| {
                let val_ptr = ffi::PyObject_GetItem(item_ptr, key_ptr);
                if !val_ptr.is_null() {
                    return Ok(val_ptr);
                }
                if ffi::PyErr_ExceptionMatches(ffi::PyExc_KeyError) == 0 {
                    return Err(PyErr::fetch(py));
                }
                ffi::PyErr_Clear();
                check_vectorcall_ptr(py, ffi::PyObject_GetAttr(item_ptr, key_ptr))
            });
        }

        hydrate_by_kwnames(py, schema_type, kwnames, |key_ptr| {
            check_vectorcall_ptr(py, ffi::PyObject_GetAttr(item_ptr, key_ptr))
        })
    }
}

/// Hydrate a single database row (`dict`, `tuple`, `list`, `Record`, or ORM object) into `schema_type`.
#[pyfunction]
#[pyo3(signature = (schema_type, row, columns=None))]
pub fn hydrate_one_vectorcall<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    row: &Bound<'py, PyAny>,
    columns: Option<&Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let entry = lookup_dispatch_entry(py, schema_type)?;
    let explicit_columns = columns.is_some_and(|c| !c.is_none());
    let kwnames = normalize_columns_tuple_with_entry(py, columns, schema_type, &entry)?;
    let plan = build_column_permutation_plan(py, &entry, schema_type, &kwnames);
    if explicit_columns && matches!(plan, ColumnPermutationPlan::Keywords) {
        validate_unique_kwnames(&kwnames)?;
    }
    let pydantic_val = entry
        .get_or_init_pydantic_validate_python(py, schema_type)?
        .map(|v| v.bind(py));
    let mut base_row_cache = BaseRowBatchCache::new();
    // SAFETY: `py` witnesses the attached GIL, `row.as_ptr()` is a valid borrowed `PyObject*` kept
    // alive by `row`, and `hydrate_single_item` returns a freshly owned `PyObject*` adopted by
    // `Bound::from_owned_ptr`.
    unsafe {
        let ptr = hydrate_single_item(
            py,
            schema_type,
            entry.skip_builtin_container_isinstance,
            pydantic_val,
            row.as_ptr(),
            &kwnames,
            &plan,
            explicit_columns,
            &mut base_row_cache,
        )?;
        Ok(Bound::from_owned_ptr(py, ptr))
    }
}

fn can_use_pydantic_list_shortcut<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    entry: &TypeDispatchEntry,
    rows_arg: &Bound<'py, PyAny>,
) -> PyResult<bool> {
    // SAFETY: `py` witnesses the attached GIL and `schema_type.as_ptr()` is a valid `PyObject*`.
    if unsafe { ffi::PyType_Check(schema_type.as_ptr()) == 0 } {
        return Ok(true);
    }
    let has_class_validator = entry
        .get_or_init_pydantic_validate_python(py, schema_type)?
        .is_some();
    for item_res in rows_arg.try_iter()? {
        let item = item_res?;
        let ptr = item.as_ptr();
        // SAFETY: `py` witnesses the attached GIL and `ptr` is a live `PyObject*` owned by `item`.
        if unsafe { ffi::PyDict_CheckExact(ptr) != 0 } {
            continue;
        }
        // SAFETY: `py` witnesses the attached GIL; `ptr` and `schema_type` are valid `PyObject*`s.
        let is_same = unsafe { ffi::PyObject_IsInstance(ptr, schema_type.as_ptr()) };
        if is_same < 0 {
            return Err(PyErr::fetch(py));
        }
        if is_same != 0 {
            continue;
        }
        // SAFETY: `py` witnesses the attached GIL and `ptr` is a valid borrowed `PyObject*`.
        let is_seq = unsafe { ffi::PyTuple_Check(ptr) != 0 || ffi::PyList_Check(ptr) != 0 };
        if is_seq {
            return Ok(false);
        }
        if !has_class_validator {
            // SAFETY: `py` witnesses the attached GIL and `ptr` is a valid borrowed `PyObject*`.
            let is_primitive = unsafe {
                ptr == ffi::Py_None()
                    || ffi::PyBool_Check(ptr) != 0
                    || ffi::PyLong_CheckExact(ptr) != 0
                    || ffi::PyFloat_CheckExact(ptr) != 0
                    || ffi::PyUnicode_CheckExact(ptr) != 0
                    || ffi::PyBytes_CheckExact(ptr) != 0
            };
            if is_primitive {
                continue;
            }
        }
        return Ok(false);
    }
    Ok(true)
}

/// Reusable per-schema vectorcall hydrator for callers that decode column values directly
/// without allocating intermediate `PyList<PyTuple>` rows.
pub(crate) struct RowVectorcallHydrator<'py> {
    schema_type: Bound<'py, PyAny>,
    kwnames: Bound<'py, PyTuple>,
    plan: ColumnPermutationPlan,
    tuple_is_instance: Option<bool>,
}

impl<'py> RowVectorcallHydrator<'py> {
    pub(crate) fn new(
        py: Python<'py>,
        schema_type: &Bound<'py, PyAny>,
        columns: &Bound<'py, PyTuple>,
    ) -> PyResult<Self> {
        let entry = lookup_dispatch_entry(py, schema_type)?;
        let kwnames =
            normalize_columns_tuple_with_entry(py, Some(columns.as_any()), schema_type, &entry)?;
        let plan = build_column_permutation_plan(py, &entry, schema_type, &kwnames);
        if matches!(plan, ColumnPermutationPlan::Keywords) {
            validate_unique_kwnames(&kwnames)?;
        }
        Ok(Self {
            schema_type: schema_type.clone(),
            kwnames,
            plan,
            tuple_is_instance: None,
        })
    }

    pub(crate) fn hydrate_row(
        &mut self,
        py: Python<'py>,
        col_count: usize,
        mut read_col: impl FnMut(usize) -> PyResult<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let as_tuple = match self.tuple_is_instance {
            Some(flag) => flag,
            None => {
                let flag = PyTuple::empty(py).is_instance(&self.schema_type)?;
                self.tuple_is_instance = Some(flag);
                flag
            }
        };
        if as_tuple {
            let mut items = Vec::with_capacity(col_count);
            for idx in 0..col_count {
                items.push(read_col(idx)?);
            }
            return Ok(PyTuple::new(py, items)?.into_any());
        }
        let mut owned = OwnedPtrs::with_capacity(col_count);
        for idx in 0..col_count {
            owned.set(idx, read_col(idx)?.into_ptr());
        }
        let kw_len = self.kwnames.len();
        // SAFETY: `py` witnesses the attached thread state, `self.schema_type` and `self.kwnames`
        // are live borrowed references, and all `0..col_count` slots of `owned` hold valid owned
        // `PyObject*` references kept alive across the vectorcall.
        let res = unsafe {
            if kw_len > 0 && kw_len == col_count {
                owned.invoke_with_plan(self.schema_type.as_ptr(), self.kwnames.as_ptr(), &self.plan)
            } else {
                owned.invoke(self.schema_type.as_ptr(), col_count, ptr::null_mut())
            }
        };
        let checked = check_vectorcall_ptr(py, res);
        drop(owned);
        let ptr = checked?;
        // SAFETY: `check_vectorcall_ptr` returns a non-null freshly owned `PyObject*`.
        Ok(unsafe { Bound::from_owned_ptr(py, ptr) })
    }
}

/// Hydrate a sequence of database rows (`list`/`tuple` of `dict`, `tuple`, `Record`, or ORM objects) into `list[schema_type]`.
#[pyfunction]
#[pyo3(signature = (schema_type, rows, columns=None))]
pub fn hydrate_rows_vectorcall<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    rows: &Bound<'py, PyAny>,
    columns: Option<&Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyList>> {
    let entry = lookup_dispatch_entry(py, schema_type)?;
    let mut rows_source = rows.clone();
    let explicit_columns = columns.is_some_and(|c| !c.is_none());
    if entry.kind == DispatchKind::Pydantic
        && !explicit_columns
        && let Some(list_val) = entry.get_or_init_pydantic_list_validate_python(py, schema_type)?
    {
        let rows_arg: Bound<'py, PyAny> = if let Ok(list) = rows_source.cast::<PyList>() {
            if list.is_empty() {
                return Ok(PyList::empty(py));
            }
            rows_source.clone()
        } else if let Ok(tuple) = rows_source.cast::<PyTuple>() {
            if tuple.is_empty() {
                return Ok(PyList::empty(py));
            }
            rows_source.clone()
        } else {
            let materialized = PyList::empty(py);
            for item_res in rows_source.try_iter()? {
                materialized.append(item_res?)?;
            }
            if materialized.is_empty() {
                return Ok(materialized);
            }
            materialized.into_any()
        };
        if can_use_pydantic_list_shortcut(py, schema_type, &entry, &rows_arg)? {
            let validated = list_val.bind(py).call1((rows_arg,))?;
            return Ok(validated.cast_into::<PyList>()?);
        }
        rows_source = rows_arg;
    }
    let kwnames = normalize_columns_tuple_with_entry(py, columns, schema_type, &entry)?;
    let plan = build_column_permutation_plan(py, &entry, schema_type, &kwnames);
    if explicit_columns && matches!(plan, ColumnPermutationPlan::Keywords) {
        validate_unique_kwnames(&kwnames)?;
    }
    let pydantic_val = entry
        .get_or_init_pydantic_validate_python(py, schema_type)?
        .map(|v| v.bind(py));
    let mut base_row_cache = BaseRowBatchCache::new();

    // SAFETY: `py` witnesses the attached GIL and `rows_source` is a live Python iterable.
    unsafe {
        map_batch_to_pylist(py, &rows_source, |item_ptr, _| {
            hydrate_single_item(
                py,
                schema_type,
                entry.skip_builtin_container_isinstance,
                pydantic_val,
                item_ptr,
                &kwnames,
                &plan,
                explicit_columns,
                &mut base_row_cache,
            )
        })
    }
}
