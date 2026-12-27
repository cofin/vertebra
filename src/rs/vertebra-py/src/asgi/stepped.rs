//! Stepped coroutine continuation driver (`SteppedCoroutine`, `spawn_stepped_coroutine`).

use std::sync::{Mutex, MutexGuard};

use pyo3::exceptions::{PyStopIteration, PyTypeError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::sync::PyOnceLock;
use pyo3::types::PyTuple;

use super::batch::ContextEnterGuard;
use super::finalize::{AppExceptionContext, ProtocolFinalizer, log_app_exception};

struct SteppedCoroutineState {
    coro: Option<Py<PyAny>>,
    first_yielded: Option<Py<PyAny>>,
    finalizer: Option<ProtocolFinalizer>,
    self_task: Option<Py<PyAny>>,
}

/// Rust coroutine continuation resuming a coroutine that yielded on its initial `PyIter_Send`.
#[pyclass(name = "_SteppedCoroutine", frozen, immutable_type)]
pub struct SteppedCoroutine {
    state: Mutex<SteppedCoroutineState>,
    protocol_label: &'static str,
}

impl SteppedCoroutine {
    #[inline]
    fn lock_state(&self) -> MutexGuard<'_, SteppedCoroutineState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn set_self_task_if_active(&self, task: Py<PyAny>) {
        let prev = {
            let mut st = self.lock_state();
            if st.coro.is_some() || st.first_yielded.is_some() {
                st.self_task.replace(task)
            } else {
                Some(task)
            }
        };
        drop(prev);
    }

    fn step_ptr(&self, py: Python<'_>, mut arg_ptr: *mut ffi::PyObject) -> PyResult<Py<PyAny>> {
        let mut coro = {
            let mut st = self.lock_state();
            if let Some(first) = st.first_yielded.take() {
                return Ok(first);
            }
            match st.coro {
                Some(ref c) => c.clone_ref(py),
                None => {
                    let old_task = st.self_task.take();
                    drop(st);
                    drop(old_task);
                    return Err(PyStopIteration::new_err(py.None()));
                }
            }
        };
        loop {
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
                    let (old_coro, fin, mut old_task) = {
                        let mut st = self.lock_state();
                        (st.coro.take(), st.finalizer.take(), st.self_task.take())
                    };
                    drop(old_coro);
                    if let Some(fin) = fin
                        && let Some(followup_coro) = fin.on_return(py, ret_val.bind(py))?
                    {
                        let next_fin = fin.into_stream_done(py);
                        let next_coro = followup_coro.clone_ref(py);
                        {
                            let mut st = self.lock_state();
                            st.coro = Some(followup_coro);
                            st.finalizer = Some(next_fin);
                            if st.self_task.is_none() {
                                st.self_task = old_task.take();
                            }
                        }
                        drop(old_task);
                        coro = next_coro;
                        // SAFETY: GIL is attached (`py`); `Py_None()` returns a borrowed pointer to immortal `None`.
                        arg_ptr = unsafe { ffi::Py_None() };
                        continue;
                    }
                    drop(old_task);
                    return Err(PyStopIteration::new_err(ret_val));
                }
                ffi::PySendResult::PYGEN_ERROR => {
                    let err = PyErr::fetch(py);
                    let (old_coro, old_task, fin) = {
                        let mut st = self.lock_state();
                        (st.coro.take(), st.self_task.take(), st.finalizer.take())
                    };
                    drop((old_coro, old_task));
                    match fin.as_ref() {
                        Some(f) => f.log_error(py, self.protocol_label, &err),
                        None => log_app_exception(
                            py,
                            self.protocol_label,
                            &err,
                            AppExceptionContext::default(),
                        ),
                    }
                    if let Some(f) = fin {
                        let _ = f.on_error(py, &err);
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

    fn __next__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        // SAFETY: GIL is attached (`py`); `Py_None()` returns a borrowed pointer to immortal `None`
        // kept valid for the synchronous `step_ptr` call.
        self.step_ptr(py, unsafe { ffi::Py_None() })
    }

    fn send(&self, py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        self.step_ptr(py, value.as_ptr())
    }

    #[pyo3(signature = (typ, val=None, tb=None))]
    fn throw(
        &self,
        py: Python<'_>,
        typ: &Bound<'_, PyAny>,
        val: Option<&Bound<'_, PyAny>>,
        tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let (old_first, coro, old_task) = {
            let mut st = self.lock_state();
            let first = st.first_yielded.take();
            let coro = st.coro.as_ref().map(|c| c.clone_ref(py));
            let old_task = if coro.is_none() {
                st.self_task.take()
            } else {
                None
            };
            (first, coro, old_task)
        };
        drop((old_first, old_task));
        let Some(coro) = coro else {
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
                let (old_coro, fin, mut old_task) = {
                    let mut st = self.lock_state();
                    (st.coro.take(), st.finalizer.take(), st.self_task.take())
                };
                drop(old_coro);
                if err.is_instance_of::<PyStopIteration>(py) {
                    if let Some(fin) = fin {
                        let val_bound = err
                            .value(py)
                            .getattr(pyo3::intern!(py, "value"))
                            .unwrap_or_else(|_| py.None().into_bound(py));
                        if let Some(followup_coro) = fin.on_return(py, &val_bound)? {
                            let next_fin = fin.into_stream_done(py);
                            {
                                let mut st = self.lock_state();
                                st.coro = Some(followup_coro);
                                st.finalizer = Some(next_fin);
                                if st.self_task.is_none() {
                                    st.self_task = old_task.take();
                                }
                            }
                            drop(old_task);
                            // SAFETY: GIL is attached (`py`); `Py_None()` returns a borrowed pointer to
                            // immortal `None` kept valid for the `step_ptr` call.
                            return self.step_ptr(py, unsafe { ffi::Py_None() });
                        }
                    }
                    drop(old_task);
                    return Err(err);
                }
                drop(old_task);
                if let Ok(asyncio) = py.import(pyo3::intern!(py, "asyncio"))
                    && let Ok(cancelled_cls) = asyncio.getattr(pyo3::intern!(py, "CancelledError"))
                    && err.value(py).is_instance(&cancelled_cls).unwrap_or(false)
                {
                    if let Some(ProtocolFinalizer::Asgi(proto)) = fin {
                        let proto_ref = proto.bind(py).get();
                        if proto_ref.is_streaming_open() {
                            let _ = proto_ref.finalize_async_error(py);
                        }
                    }
                    return Err(err);
                }
                match fin.as_ref() {
                    Some(f) => f.log_error(py, self.protocol_label, &err),
                    None => log_app_exception(
                        py,
                        self.protocol_label,
                        &err,
                        AppExceptionContext::default(),
                    ),
                }
                if let Some(f) = fin {
                    let _ = f.on_error(py, &err);
                }
                Err(PyStopIteration::new_err(py.None()))
            }
        }
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let (first_yielded, self_task, finalizer, coro) = {
            let mut st = self.lock_state();
            (
                st.first_yielded.take(),
                st.self_task.take(),
                st.finalizer.take(),
                st.coro.take(),
            )
        };
        drop((first_yielded, self_task, finalizer));
        if let Some(coro) = coro {
            let _ = coro.bind(py).call_method0(pyo3::intern!(py, "close"));
        }
        Ok(())
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Ok(st) = self.state.try_lock() {
            visit.call(&st.coro)?;
            visit.call(&st.first_yielded)?;
            visit.call(&st.self_task)?;
            match st.finalizer {
                Some(ProtocolFinalizer::Asgi(ref proto)) => visit.call(proto)?,
                Some(ProtocolFinalizer::Rsgi(ref proto)) => visit.call(proto)?,
                Some(ProtocolFinalizer::Native { .. } | ProtocolFinalizer::StreamDone { .. })
                | None => {}
            }
        }
        Ok(())
    }

    fn __clear__(&self) {
        let (coro, first_yielded, finalizer, self_task) = {
            let mut st = self.lock_state();
            (
                st.coro.take(),
                st.first_yielded.take(),
                st.finalizer.take(),
                st.self_task.take(),
            )
        };
        drop((coro, first_yielded, finalizer, self_task));
    }
}

pub(crate) fn spawn_stepped_coroutine<'py>(
    py: Python<'py>,
    loop_bound: &Bound<'py, PyAny>,
    coro: Py<PyAny>,
    first_yielded: Py<PyAny>,
    finalizer: ProtocolFinalizer,
    protocol_label: &'static str,
    context: Py<PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let stepped = Py::new(
        py,
        SteppedCoroutine {
            state: Mutex::new(SteppedCoroutineState {
                coro: Some(coro),
                first_yielded: Some(first_yielded),
                finalizer: Some(finalizer),
                self_task: None,
            }),
            protocol_label,
        },
    )?;
    static CONTEXT_KWNAMES: PyOnceLock<Py<PyTuple>> = PyOnceLock::new();
    let kwnames = CONTEXT_KWNAMES.get_or_try_init(py, || -> PyResult<Py<PyTuple>> {
        Ok(PyTuple::new(py, [pyo3::intern!(py, "context")])?.unbind())
    })?;
    let method_name = pyo3::intern!(py, "create_task");
    let mut args: [*mut ffi::PyObject; 4] = [
        std::ptr::null_mut(),
        loop_bound.as_ptr(),
        stepped.as_ptr(),
        context.as_ptr(),
    ];
    // SAFETY: GIL is attached (`py`); `method_name` is an interned `PyString`, `args[0]` is
    // reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET` (with mutable provenance via `as_mut_ptr`),
    // `args[1..=3]` hold borrowed references kept alive across the call (`loop_bound`, `stepped`,
    // and `context`), `nargsf` specifies the 2 positional slots (`self` and `stepped`), and
    // `kwnames` is a live 1-tuple `("context",)` matching `args[3]`.
    let raw_task = unsafe {
        ffi::PyObject_VectorcallMethod(
            method_name.as_ptr(),
            args.as_mut_ptr().add(1),
            2 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
            kwnames.as_ptr(),
        )
    };
    let task_res: PyResult<Bound<'py, PyAny>> = if raw_task.is_null() {
        Err(PyErr::fetch(py))
    } else {
        // SAFETY: `raw_task` is a non-null freshly owned `PyObject*` returned by
        // `PyObject_VectorcallMethod` with the GIL attached.
        Ok(unsafe { Bound::from_owned_ptr(py, raw_task) })
    };
    let task = match task_res {
        Ok(task) => task,
        Err(err)
            if err.is_instance_of::<PyTypeError>(py) && err.to_string().contains("context") =>
        {
            let _guard = ContextEnterGuard::enter(py, &context)?;
            loop_bound.call_method1(method_name, (stepped.bind(py),))?
        }
        Err(err) => return Err(err),
    };
    stepped.get().set_self_task_if_active(task.clone().unbind());
    Ok(task)
}
