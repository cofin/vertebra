//! Free-threaded-safe `PyBuffer` snapshot helpers shared across PyO3 extensions.
//!
//! `PyObject_GetBuffer` pins a buffer's length (`ob_exports`), not its contents.
//! On free-threaded Python (`Py_GIL_DISABLED`), another thread may concurrently mutate
//! a `bytearray`, `array.array`, or writable `memoryview` while Rust copies bytes out.
//! Wrapping reads of mutable standard-library exporters in `with_critical_section`
//! prevents data races during extraction.

use pyo3::buffer::{Element, PyBuffer};
use pyo3::prelude::*;
#[cfg(Py_GIL_DISABLED)]
use pyo3::types::{PyByteArray, PyBytes, PyMemoryView, PyType};

#[cfg(Py_GIL_DISABLED)]
fn array_type(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static ARRAY_TYPE: pyo3::sync::PyOnceLock<Py<PyType>> = pyo3::sync::PyOnceLock::new();
    ARRAY_TYPE
        .get_or_try_init(py, || -> PyResult<Py<PyType>> {
            Ok(py
                .import(pyo3::intern!(py, "array"))?
                .getattr(pyo3::intern!(py, "array"))?
                .cast_into::<PyType>()?
                .unbind())
        })
        .map(|ty| ty.bind(py))
}

/// Return `true` when `obj` is a mutable standard-library buffer exporter (`bytearray` or `array.array`).
#[cfg(Py_GIL_DISABLED)]
pub fn is_mutable_stdlib_buffer(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<bool> {
    if obj.is_instance_of::<PyByteArray>() {
        return Ok(true);
    }
    obj.is_instance(array_type(py)?)
}

/// Run `f` under the critical section of `obj`'s underlying mutable buffer exporter on `Py_GIL_DISABLED`.
#[inline]
pub fn with_buffer_read_lock<R>(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    f: impl FnOnce() -> PyResult<R>,
) -> PyResult<R> {
    #[cfg(Py_GIL_DISABLED)]
    {
        if obj.is_none() || obj.is_exact_instance_of::<PyBytes>() {
            return f();
        }
        if is_mutable_stdlib_buffer(py, obj)? {
            return pyo3::sync::critical_section::with_critical_section(obj, f);
        }
        let mut cur = if obj.is_instance_of::<PyMemoryView>() {
            obj.clone()
        } else if let Ok(mv) = PyMemoryView::from(obj) {
            mv.into_any()
        } else {
            return f();
        };
        let obj_attr = pyo3::intern!(py, "obj");
        for _ in 0..16 {
            if !cur.is_instance_of::<PyMemoryView>() {
                break;
            }
            let owner = cur.getattr(obj_attr)?;
            if owner.is_none() || owner.is_exact_instance_of::<PyBytes>() {
                return f();
            }
            cur = owner;
        }
        if is_mutable_stdlib_buffer(py, &cur)? {
            return pyo3::sync::critical_section::with_critical_section(&cur, f);
        }
        f()
    }
    #[cfg(not(Py_GIL_DISABLED))]
    {
        let _ = (py, obj);
        f()
    }
}

/// Copy `buffer` into an owned `Vec<T>`, synchronizing against concurrent writes on `Py_GIL_DISABLED`.
#[inline]
pub fn copy_pybuffer_to_vec<T: Element + Copy>(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    buffer: &PyBuffer<T>,
) -> PyResult<Vec<T>> {
    with_buffer_read_lock(py, obj, || buffer.to_vec(py))
}

/// Copy `buffer` into `target`, synchronizing against concurrent writes on `Py_GIL_DISABLED`.
#[inline]
pub fn copy_pybuffer_to_slice<T: Element + Copy>(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    buffer: &PyBuffer<T>,
    target: &mut [T],
) -> PyResult<()> {
    with_buffer_read_lock(py, obj, || buffer.copy_to_slice(py, target))
}
