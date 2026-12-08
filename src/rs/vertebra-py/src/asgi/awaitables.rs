//! Zero-suspension Python awaitables (`EmptyAwaitable`, `ValueAwaitable`).

use pyo3::exceptions::PyStopIteration;
use pyo3::prelude::*;

use super::scope::mark_immortal_if_supported;

/// Immediately completed zero-suspension awaitable resolving to `None`.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "EmptyAwaitable", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "EmptyAwaitable", frozen, immutable_type)
)]
pub struct EmptyAwaitable;

#[pymethods]
impl EmptyAwaitable {
    #[new]
    pub fn py_new() -> Self {
        Self
    }

    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Err(PyStopIteration::new_err(py.None()))
    }
}

static EMPTY_AWAITABLE: pyo3::sync::PyOnceLock<Py<EmptyAwaitable>> = pyo3::sync::PyOnceLock::new();

#[inline]
pub fn get_empty_awaitable(py: Python<'_>) -> PyResult<Py<EmptyAwaitable>> {
    EMPTY_AWAITABLE
        .get_or_try_init(py, || {
            let empty = Py::new(py, EmptyAwaitable)?;
            mark_immortal_if_supported(empty.bind(py).as_any());
            Ok(empty)
        })
        .map(|p| p.clone_ref(py))
}

/// Immediately completed zero-suspension awaitable resolving to a stored Python value.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "ValueAwaitable", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "ValueAwaitable", frozen, immutable_type)
)]
pub struct ValueAwaitable {
    value: Py<PyAny>,
}

impl ValueAwaitable {
    #[inline]
    pub fn with_value(py: Python<'_>, value: Py<PyAny>) -> PyResult<Py<Self>> {
        Py::new(py, Self { value })
    }
}

#[pymethods]
impl ValueAwaitable {
    #[new]
    #[pyo3(signature = (value=None))]
    pub fn py_new(py: Python<'_>, value: Option<Py<PyAny>>) -> Self {
        Self {
            value: value.unwrap_or_else(|| py.None()),
        }
    }

    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Err(PyStopIteration::new_err(self.value.clone_ref(py)))
    }
}
