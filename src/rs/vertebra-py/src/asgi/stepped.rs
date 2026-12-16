//! Stepped coroutine continuation driver (`SteppedCoroutine`, `spawn_stepped_coroutine`).

use pyo3::exceptions::PyStopIteration;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};

use super::finalize::{AppExceptionContext, ProtocolFinalizer, log_app_exception};

/// Rust coroutine continuation resuming a coroutine that yielded on its initial `PyIter_Send`.
#[pyclass(name = "_SteppedCoroutine", immutable_type)]
pub struct SteppedCoroutine {
    coro: Option<Py<PyAny>>,
    first_yielded: Option<Py<PyAny>>,
    finalizer: Option<ProtocolFinalizer>,
    self_task: Option<Py<PyAny>>,
    protocol_label: &'static str,
}

impl SteppedCoroutine {
    fn step_ptr(&mut self, py: Python<'_>, mut arg_ptr: *mut ffi::PyObject) -> PyResult<Py<PyAny>> {
        if let Some(first) = self.first_yielded.take() {
            return Ok(first);
        }
        loop {
            let Some(ref coro) = self.coro else {
                return Err(PyStopIteration::new_err(py.None()));
            };
            let mut yielded: *mut ffi::PyObject = std::ptr::null_mut();
            // SAFETY: GIL is attached (`py`); `coro.as_ptr()` and `arg_ptr` stay borrowed for
            // `PyIter_Send`, which writes a fresh owned `PyObject*` to `yielded` on `PYGEN_NEXT`/`PYGEN_RETURN`.
            let send_res = unsafe { ffi::PyIter_Send(coro.as_ptr(), arg_ptr, &mut yielded) };
            match send_res {
                ffi::PySendResult::PYGEN_NEXT => {
                    // SAFETY: `PYGEN_NEXT` guarantees `yielded` is a non-null freshly owned
                    // `PyObject*` returned by `PyIter_Send` with the GIL attached.
                    return Ok(unsafe { Bound::from_owned_ptr(py, yielded) }.unbind());
                }
                ffi::PySendResult::PYGEN_RETURN => {
                    let ret_val = if yielded.is_null() {
                        py.None()
                    } else {
                        // SAFETY: `PYGEN_RETURN` with non-null `yielded` transfers a freshly owned
                        // `PyObject*` return value from `PyIter_Send` with the GIL attached.
                        unsafe { Bound::from_owned_ptr(py, yielded) }.unbind()
                    };
                    self.coro = None;
                    if let Some(fin) = self.finalizer.take()
                        && let Some(followup_coro) = fin.on_return(py, ret_val.bind(py))?
                    {
                        self.coro = Some(followup_coro);
                        self.finalizer = Some(fin.into_stream_done(py));
                        // SAFETY: GIL is attached (`py`); `Py_None()` returns a borrowed pointer to immortal `None`.
                        arg_ptr = unsafe { ffi::Py_None() };
                        continue;
                    }
                    self.self_task = None;
                    return Err(PyStopIteration::new_err(ret_val));
                }
                ffi::PySendResult::PYGEN_ERROR => {
                    let err = PyErr::fetch(py);
                    self.coro = None;
                    self.self_task = None;
                    match self.finalizer.as_ref() {
                        Some(fin) => fin.log_error(py, self.protocol_label, &err),
                        None => log_app_exception(
                            py,
                            self.protocol_label,
                            &err,
                            AppExceptionContext::default(),
                        ),
                    }
                    if let Some(fin) = self.finalizer.take() {
                        let _ = fin.on_error(py, &err);
                    }
                    return Err(PyStopIteration::new_err(py.None()));
                }
            }
        }
    }
}

#[pymethods]
impl SteppedCoroutine {
    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        // SAFETY: GIL is attached (`py`); `Py_None()` returns a borrowed pointer to immortal `None`
        // kept valid for the synchronous `step_ptr` call.
        self.step_ptr(py, unsafe { ffi::Py_None() })
    }

    fn send(&mut self, py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        self.step_ptr(py, value.as_ptr())
    }

    #[pyo3(signature = (typ, val=None, tb=None))]
    fn throw(
        &mut self,
        py: Python<'_>,
        typ: &Bound<'_, PyAny>,
        val: Option<&Bound<'_, PyAny>>,
        tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.first_yielded = None;
        let Some(ref coro) = self.coro else {
            return Err(PyStopIteration::new_err(py.None()));
        };
        let res = match (val, tb) {
            (None, None) => coro
                .bind(py)
                .call_method1(pyo3::intern!(py, "throw"), (typ,)),
            (Some(v), None) => coro
                .bind(py)
                .call_method1(pyo3::intern!(py, "throw"), (typ, v)),
            (v, t) => coro.bind(py).call_method1(
                pyo3::intern!(py, "throw"),
                (
                    typ,
                    v.map_or_else(|| py.None(), |x| x.clone().unbind()),
                    t.map_or_else(|| py.None(), |x| x.clone().unbind()),
                ),
            ),
        };
        match res {
            Ok(yielded) => Ok(yielded.unbind()),
            Err(err) => {
                self.coro = None;
                if err.is_instance_of::<PyStopIteration>(py) {
                    if let Some(fin) = self.finalizer.take() {
                        let val_bound = err
                            .value(py)
                            .getattr(pyo3::intern!(py, "value"))
                            .unwrap_or_else(|_| py.None().into_bound(py));
                        if let Some(followup_coro) = fin.on_return(py, &val_bound)? {
                            self.coro = Some(followup_coro);
                            self.finalizer = Some(fin.into_stream_done(py));
                            // SAFETY: GIL is attached (`py`); `Py_None()` returns a borrowed pointer to
                            // immortal `None` kept valid for the `step_ptr` call.
                            return self.step_ptr(py, unsafe { ffi::Py_None() });
                        }
                    }
                    self.self_task = None;
                    return Err(err);
                }
                self.self_task = None;
                if let Ok(asyncio) = py.import(pyo3::intern!(py, "asyncio"))
                    && let Ok(cancelled_cls) = asyncio.getattr(pyo3::intern!(py, "CancelledError"))
                    && err.value(py).is_instance(&cancelled_cls).unwrap_or(false)
                {
                    if let Some(ProtocolFinalizer::Asgi(proto)) = self.finalizer.take() {
                        let proto_ref = proto.bind(py).get();
                        if proto_ref.is_streaming_open() {
                            let _ = proto_ref.finalize_async_error(py);
                        }
                    }
                    return Err(err);
                }
                match self.finalizer.as_ref() {
                    Some(fin) => fin.log_error(py, self.protocol_label, &err),
                    None => log_app_exception(
                        py,
                        self.protocol_label,
                        &err,
                        AppExceptionContext::default(),
                    ),
                }
                if let Some(fin) = self.finalizer.take() {
                    let _ = fin.on_error(py, &err);
                }
                Err(PyStopIteration::new_err(py.None()))
            }
        }
    }

    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        self.first_yielded = None;
        self.self_task = None;
        self.finalizer = None;
        if let Some(coro) = self.coro.take() {
            let _ = coro.bind(py).call_method0(pyo3::intern!(py, "close"));
        }
        Ok(())
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.coro)?;
        visit.call(&self.first_yielded)?;
        visit.call(&self.self_task)?;
        match self.finalizer {
            Some(ProtocolFinalizer::Asgi(ref proto)) => visit.call(proto)?,
            Some(ProtocolFinalizer::Rsgi(ref proto)) => visit.call(proto)?,
            Some(ProtocolFinalizer::Native { .. } | ProtocolFinalizer::StreamDone { .. })
            | None => {}
        }
        Ok(())
    }

    fn __clear__(&mut self) {
        self.coro = None;
        self.first_yielded = None;
        self.finalizer = None;
        self.self_task = None;
    }
}

pub(crate) fn spawn_stepped_coroutine<'py>(
    py: Python<'py>,
    loop_bound: &Bound<'py, PyAny>,
    coro: Py<PyAny>,
    first_yielded: Py<PyAny>,
    finalizer: ProtocolFinalizer,
    protocol_label: &'static str,
) -> PyResult<Bound<'py, PyAny>> {
    let stepped = Py::new(
        py,
        SteppedCoroutine {
            coro: Some(coro),
            first_yielded: Some(first_yielded),
            finalizer: Some(finalizer),
            self_task: None,
            protocol_label,
        },
    )?;
    let task = loop_bound.call_method1(pyo3::intern!(py, "create_task"), (stepped.bind(py),))?;
    stepped.borrow_mut(py).self_task = Some(task.clone().unbind());
    Ok(task)
}
