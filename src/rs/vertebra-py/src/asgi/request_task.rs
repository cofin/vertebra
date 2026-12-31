//! Native asyncio task that drives request coroutines (`RequestTask`, `RequestTaskScope`).

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use pyo3::exceptions::{PyBaseException, PyRuntimeError, PyStopIteration};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyDict, PyString};

use super::batch::{ContextEnterGuard, CoroStep, copy_current_context, step_coro_once};
use super::finalize::{AppExceptionContext, ProtocolFinalizer, log_app_exception};

struct TaskHooks {
    swap: Py<PyAny>,
    current_task: Py<PyAny>,
    register: Py<PyAny>,
    unregister: Py<PyAny>,
    cancelled_error: Py<PyAny>,
    invalid_state: Py<PyAny>,
    chain_future: Py<PyAny>,
}

static HOOKS: PyOnceLock<TaskHooks> = PyOnceLock::new();
static ACTIVE_REQUEST_TASKS: AtomicUsize = AtomicUsize::new(0);

#[inline]
pub(crate) fn increment_active_request_tasks() {
    ACTIVE_REQUEST_TASKS.fetch_add(1, Ordering::AcqRel);
}

#[inline]
pub(crate) fn decrement_active_request_tasks() {
    ACTIVE_REQUEST_TASKS.fetch_sub(1, Ordering::AcqRel);
}

/// Return the number of active suspended `RequestTask` instances and queued cross-thread batches.
#[pyfunction(name = "active_request_tasks")]
pub fn active_request_tasks() -> usize {
    ACTIVE_REQUEST_TASKS.load(Ordering::Acquire)
}

fn hooks(py: Python<'_>) -> PyResult<&'static TaskHooks> {
    HOOKS.get_or_try_init(py, || {
        let tasks = py.import(pyo3::intern!(py, "asyncio.tasks"))?;
        let exceptions = py.import(pyo3::intern!(py, "asyncio.exceptions"))?;
        let futures = py.import(pyo3::intern!(py, "asyncio.futures"))?;
        Ok(TaskHooks {
            swap: tasks
                .getattr(pyo3::intern!(py, "_swap_current_task"))?
                .unbind(),
            current_task: tasks.getattr(pyo3::intern!(py, "current_task"))?.unbind(),
            register: tasks.getattr(pyo3::intern!(py, "_register_task"))?.unbind(),
            unregister: tasks
                .getattr(pyo3::intern!(py, "_unregister_task"))?
                .unbind(),
            cancelled_error: exceptions
                .getattr(pyo3::intern!(py, "CancelledError"))?
                .unbind(),
            invalid_state: exceptions
                .getattr(pyo3::intern!(py, "InvalidStateError"))?
                .unbind(),
            chain_future: futures
                .getattr(pyo3::intern!(py, "_chain_future"))?
                .unbind(),
        })
    })
}

enum Outcome {
    Done(Py<PyAny>),
    Failed(Py<PyAny>),
    Cancelled(Py<PyAny>),
}

struct CurrentTaskGuard<'py> {
    swap: Bound<'py, PyAny>,
    lp: Bound<'py, PyAny>,
    prev: Option<Bound<'py, PyAny>>,
}

impl<'py> CurrentTaskGuard<'py> {
    fn enter(
        swap: Bound<'py, PyAny>,
        lp: Bound<'py, PyAny>,
        task: &Bound<'py, RequestTask>,
    ) -> PyResult<Self> {
        let prev = swap.call1((&lp, task))?;
        Ok(Self {
            swap,
            lp,
            prev: Some(prev),
        })
    }

    fn exit(mut self) -> PyResult<()> {
        if let Some(prev) = self.prev.take() {
            self.swap.call1((&self.lp, prev))?;
        }
        Ok(())
    }
}

impl Drop for CurrentTaskGuard<'_> {
    fn drop(&mut self) {
        if let Some(prev) = self.prev.take() {
            let _ = self.swap.call1((&self.lp, prev));
        }
    }
}

type Callback = (Py<PyAny>, Option<Py<PyAny>>);

#[derive(Default)]
struct TaskState {
    coro: Option<Py<PyAny>>,
    finalizer: Option<ProtocolFinalizer>,
    context: Option<Py<PyAny>>,
    waiter: Option<Py<PyAny>>,
    cancel_message: Option<Py<PyAny>>,
    outcome: Option<Outcome>,
    callbacks: Vec<Callback>,
    name: Option<Py<PyAny>>,
}

/// Task driving one request coroutine; visible through `asyncio.current_task()` on every step.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "RequestTask",
        module = "vertebra._vertebra",
        frozen,
        immutable_type,
        weakref,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "RequestTask",
        module = "vertebra._vertebra",
        frozen,
        immutable_type,
        weakref
    )
)]
pub struct RequestTask {
    state: Mutex<TaskState>,
    loop_obj: Py<PyAny>,
    label: &'static str,
    future_blocking: AtomicBool,
    must_cancel: AtomicBool,
    cancel_requests: AtomicI64,
    registered: AtomicBool,
    counted: AtomicBool,
    log_destroy_pending: AtomicBool,
}

impl RequestTask {
    fn new(loop_obj: Py<PyAny>, label: &'static str) -> Self {
        Self::new_with_state(loop_obj, label, TaskState::default())
    }

    fn new_with_state(loop_obj: Py<PyAny>, label: &'static str, state: TaskState) -> Self {
        Self {
            state: Mutex::new(state),
            loop_obj,
            label,
            future_blocking: AtomicBool::new(false),
            must_cancel: AtomicBool::new(false),
            cancel_requests: AtomicI64::new(0),
            registered: AtomicBool::new(false),
            counted: AtomicBool::new(false),
            log_destroy_pending: AtomicBool::new(true),
        }
    }

    #[inline]
    fn lock(&self) -> MutexGuard<'_, TaskState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[inline]
    fn acquire_active_count(&self) {
        if !self.counted.swap(true, Ordering::AcqRel) {
            increment_active_request_tasks();
        }
    }

    #[inline]
    fn release_active_count(&self) {
        if self.counted.swap(false, Ordering::AcqRel) {
            decrement_active_request_tasks();
        }
    }

    fn cancelled_error(&self, py: Python<'_>) -> PyResult<PyErr> {
        Ok(PyErr::from_value(
            self.make_cancelled_error_obj(py)?.into_bound(py),
        ))
    }

    fn make_cancelled_error_obj(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let msg = self.lock().cancel_message.as_ref().map(|m| m.clone_ref(py));
        let cls = hooks(py)?.cancelled_error.bind(py);
        let exc = match msg {
            Some(m) if !m.is_none(py) => cls.call1((m,))?,
            _ => cls.call0()?,
        };
        Ok(exc.unbind())
    }

    fn fail_soon(slf: &Bound<'_, Self>, message: String) -> PyResult<()> {
        let py = slf.py();
        let this = slf.get();
        let exc = PyRuntimeError::new_err(message).into_value(py);
        this.loop_obj
            .bind(py)
            .call_method1(pyo3::intern!(py, "call_soon"), (slf, exc))?;
        Ok(())
    }

    fn finalize_cancelled_stream(py: Python<'_>, fin: Option<ProtocolFinalizer>) {
        match fin {
            Some(ProtocolFinalizer::Asgi(proto)) => {
                let proto_ref = proto.bind(py).get();
                if proto_ref.is_streaming_open() {
                    let _ = proto_ref.finalize_async_error(py);
                }
            }
            Some(ProtocolFinalizer::Rsgi(proto)) => {
                let proto_ref = proto.bind(py).get();
                if proto_ref.is_streaming_open() {
                    let _ = proto_ref.finalize_async_error(py);
                }
            }
            _ => {}
        }
    }

    fn cancel_waiter(
        py: Python<'_>,
        waiter: &Bound<'_, PyAny>,
        msg: Option<Py<PyAny>>,
    ) -> PyResult<bool> {
        match msg {
            Some(m) if !m.is_none(py) => {
                let kw = PyDict::new(py);
                kw.set_item(pyo3::intern!(py, "msg"), m)?;
                waiter
                    .call_method(pyo3::intern!(py, "cancel"), (), Some(&kw))?
                    .is_truthy()
            }
            _ => waiter
                .call_method0(pyo3::intern!(py, "cancel"))?
                .is_truthy(),
        }
    }

    fn subscribe(slf: &Bound<'_, Self>, yielded: Py<PyAny>) -> PyResult<()> {
        let py = slf.py();
        let this = slf.get();
        let y = yielded.bind(py);
        if y.is_none() {
            this.loop_obj
                .bind(py)
                .call_method1(pyo3::intern!(py, "call_soon"), (slf,))?;
            return Ok(());
        }
        let blocking = match y.getattr_opt(pyo3::intern!(py, "_asyncio_future_blocking"))? {
            Some(v) if !v.is_none() => v.is_truthy()?,
            _ => return Self::fail_soon(slf, format!("Task got bad yield: {}", y.repr()?)),
        };
        if !blocking {
            return Self::fail_soon(
                slf,
                format!(
                    "yield was used instead of yield from in task with {}",
                    y.repr()?
                ),
            );
        }
        if y.is(slf.as_any()) {
            return Self::fail_soon(
                slf,
                format!("Task cannot await on itself: {}", Self::__repr__(slf)?),
            );
        }
        y.setattr(pyo3::intern!(py, "_asyncio_future_blocking"), false)?;
        y.call_method1(pyo3::intern!(py, "add_done_callback"), (slf,))?;
        {
            let mut st = this.lock();
            if st.outcome.is_some() {
                return Ok(());
            }
            st.waiter = Some(yielded.clone_ref(py));
        }
        if this.must_cancel.load(Ordering::Acquire) {
            let msg = this.lock().cancel_message.as_ref().map(|m| m.clone_ref(py));
            if Self::cancel_waiter(py, y, msg)? {
                let _st = this.lock();
                this.must_cancel.store(false, Ordering::Release);
            }
        }
        Ok(())
    }

    fn complete(slf: &Bound<'_, Self>, outcome: Outcome) -> PyResult<()> {
        let py = slf.py();
        let this = slf.get();
        let (callbacks, old) = {
            let mut st = this.lock();
            st.outcome = Some(outcome);
            (
                std::mem::take(&mut st.callbacks),
                (st.coro.take(), st.finalizer.take(), st.waiter.take()),
            )
        };
        drop(old);
        this.release_active_count();
        if this.registered.swap(false, Ordering::AcqRel) {
            hooks(py)?.unregister.bind(py).call1((slf,))?;
        }
        for (cb, ctx) in callbacks {
            this.schedule(py, slf, cb, ctx)?;
        }
        Ok(())
    }

    fn schedule(
        &self,
        py: Python<'_>,
        slf: &Bound<'_, Self>,
        cb: Py<PyAny>,
        ctx: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        let lp = self.loop_obj.bind(py);
        match ctx {
            Some(ctx) => {
                let kw = PyDict::new(py);
                kw.set_item(pyo3::intern!(py, "context"), ctx)?;
                lp.call_method(pyo3::intern!(py, "call_soon"), (cb, slf), Some(&kw))?;
            }
            None => {
                lp.call_method1(pyo3::intern!(py, "call_soon"), (cb, slf))?;
            }
        }
        Ok(())
    }

    fn throw_into<'py>(coro: &Bound<'py, PyAny>, err: PyErr) -> CoroStep<'py> {
        let py = coro.py();
        match coro.call_method1(pyo3::intern!(py, "throw"), (err.into_value(py),)) {
            Ok(y) => CoroStep::Yielded(y.unbind()),
            Err(e) if e.is_instance_of::<PyStopIteration>(py) => CoroStep::Return(
                e.value(py)
                    .getattr(pyo3::intern!(py, "value"))
                    .unwrap_or_else(|_| py.None().into_bound(py)),
            ),
            Err(e) => CoroStep::Error(e),
        }
    }

    fn advance(slf: &Bound<'_, Self>, mut throw: Option<PyErr>) -> PyResult<()> {
        let py = slf.py();
        let this = slf.get();
        let (mut coro, context) = {
            let mut st = this.lock();
            if st.outcome.is_some() {
                return Ok(());
            }
            st.waiter = None;
            let (Some(coro), Some(ctx)) = (st.coro.as_ref(), st.context.as_ref()) else {
                return Ok(());
            };
            (coro.clone_ref(py).into_bound(py), ctx.clone_ref(py))
        };
        let h = hooks(py)?;
        let swap = h.swap.bind(py);
        let lp = this.loop_obj.bind(py);
        let task_guard = CurrentTaskGuard::enter(swap.clone(), lp.clone(), slf)?;
        let guard = ContextEnterGuard::enter(py, &context)?;
        let result = loop {
            if this.must_cancel.swap(false, Ordering::AcqRel) {
                let already_cancel = throw.as_ref().is_some_and(|e| {
                    e.value(py)
                        .is_instance(h.cancelled_error.bind(py))
                        .unwrap_or(false)
                });
                if !already_cancel {
                    throw = Some(this.cancelled_error(py)?);
                }
            }
            let step = match throw.take() {
                Some(err) => Self::throw_into(&coro, err),
                None => step_coro_once(py, &coro),
            };
            match step {
                CoroStep::Yielded(y) => break Ok(Some(y)),
                CoroStep::Return(ret) => {
                    let fin = this.lock().finalizer.take();
                    if this.must_cancel.swap(false, Ordering::AcqRel) {
                        Self::finalize_cancelled_stream(py, fin);
                        break Err(Outcome::Cancelled(this.make_cancelled_error_obj(py)?));
                    }
                    let Some(fin) = fin else {
                        break Err(Outcome::Done(ret.unbind()));
                    };
                    match fin.on_return(py, &ret) {
                        Ok(Some(followup)) => {
                            let stream_req_id = match &fin {
                                ProtocolFinalizer::Native { request_id, .. } => Some(*request_id),
                                _ => None,
                            };
                            let next = fin.into_stream_done(py);
                            coro = followup.clone_ref(py).into_bound(py);
                            let mut st = this.lock();
                            let old = st.coro.replace(followup);
                            st.finalizer = Some(next);
                            drop(st);
                            drop(old);
                            if let Some(req_id) = stream_req_id
                                && crate::transport::shm_transport_initialized()
                                && crate::transport::closed_streams::register_async_stream(
                                    py,
                                    req_id,
                                    lp,
                                    Some(slf.as_any()),
                                )
                                .is_err()
                            {
                                let _ = slf.call_method0(pyo3::intern!(py, "cancel"));
                            }
                        }
                        Ok(None) => break Err(Outcome::Done(ret.unbind())),
                        Err(err) => {
                            break Err(Outcome::Failed(err.into_value(py).into_any()));
                        }
                    }
                }
                CoroStep::Error(err) => {
                    let fin = this.lock().finalizer.take();
                    let is_cancel = err
                        .value(py)
                        .is_instance(h.cancelled_error.bind(py))
                        .unwrap_or(false);
                    if is_cancel {
                        Self::finalize_cancelled_stream(py, fin);
                        break Err(Outcome::Cancelled(err.into_value(py).into_any()));
                    }
                    match fin.as_ref() {
                        Some(f) => f.log_error(py, this.label, &err),
                        None => {
                            log_app_exception(py, this.label, &err, AppExceptionContext::default());
                        }
                    }
                    if let Some(f) = fin {
                        let _ = f.on_error(py, &err);
                    }
                    break Err(Outcome::Done(py.None()));
                }
            }
        };
        drop(guard);
        task_guard.exit()?;
        match result {
            Ok(Some(y)) => Self::subscribe(slf, y),
            Ok(None) => Ok(()),
            Err(outcome) => Self::complete(slf, outcome),
        }
    }
}

impl Drop for RequestTask {
    fn drop(&mut self) {
        self.release_active_count();
    }
}

#[pymethods]
impl RequestTask {
    #[pyo3(signature = (fut=None))]
    fn __call__(slf: &Bound<'_, Self>, fut: Option<&Bound<'_, PyAny>>) -> PyResult<()> {
        let py = slf.py();
        let throw = match fut {
            Some(f) if f.is_instance_of::<PyBaseException>() => Some(PyErr::from_value(f.clone())),
            Some(f) => {
                if let Ok(ta) = f.cast::<crate::TaskAwaitable>() {
                    ta.get().result_err(py)
                } else {
                    f.call_method0(pyo3::intern!(py, "result")).err()
                }
            }
            None => None,
        };
        Self::advance(slf, throw)
    }

    #[pyo3(signature = (msg=None))]
    fn cancel(&self, py: Python<'_>, msg: Option<Py<PyAny>>) -> PyResult<bool> {
        let waiter = {
            let mut st = self.lock();
            if st.outcome.is_some() {
                return Ok(false);
            }
            self.cancel_requests.fetch_add(1, Ordering::AcqRel);
            if let Some(w) = st.waiter.as_ref() {
                Some(w.clone_ref(py))
            } else {
                self.must_cancel.store(true, Ordering::Release);
                let old = std::mem::replace(&mut st.cancel_message, msg);
                drop(st);
                drop(old);
                return Ok(true);
            }
        };
        if let Some(waiter) = waiter
            && Self::cancel_waiter(py, waiter.bind(py), msg.as_ref().map(|m| m.clone_ref(py)))?
        {
            return Ok(true);
        }
        let old = {
            let mut st = self.lock();
            if st.outcome.is_some() {
                return Ok(true);
            }
            self.must_cancel.store(true, Ordering::Release);
            std::mem::replace(&mut st.cancel_message, msg)
        };
        drop(old);
        Ok(true)
    }

    fn cancelling(&self) -> i64 {
        self.cancel_requests.load(Ordering::Acquire)
    }

    fn uncancel(&self) -> i64 {
        let _st = self.lock();
        let cur = self.cancel_requests.load(Ordering::Acquire);
        if cur > 0 {
            let next = cur - 1;
            self.cancel_requests.store(next, Ordering::Release);
            return next;
        }
        0
    }

    fn done(&self) -> bool {
        self.lock().outcome.is_some()
    }

    fn cancelled(&self) -> bool {
        matches!(self.lock().outcome, Some(Outcome::Cancelled(_)))
    }

    fn result(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match self.lock().outcome {
            Some(Outcome::Done(ref v)) => Ok(v.clone_ref(py)),
            Some(Outcome::Failed(ref e) | Outcome::Cancelled(ref e)) => {
                Err(PyErr::from_value(e.clone_ref(py).into_bound(py)))
            }
            None => Err(PyErr::from_value(
                hooks(py)?
                    .invalid_state
                    .bind(py)
                    .call1(("Result is not ready.",))?,
            )),
        }
    }

    fn exception(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        match self.lock().outcome {
            Some(Outcome::Failed(ref e)) => Ok(Some(e.clone_ref(py))),
            Some(Outcome::Done(_)) => Ok(None),
            Some(Outcome::Cancelled(ref e)) => {
                Err(PyErr::from_value(e.clone_ref(py).into_bound(py)))
            }
            None => Err(PyErr::from_value(
                hooks(py)?
                    .invalid_state
                    .bind(py)
                    .call1(("Exception is not set.",))?,
            )),
        }
    }

    /// Return `(done, cancelled, result, exception)`, which `asyncio.futures._chain_future`
    /// reads from its source on Python 3.15 and later.
    #[pyo3(name = "_get_snapshot")]
    fn snapshot(&self, py: Python<'_>) -> (bool, bool, Option<Py<PyAny>>, Option<Py<PyAny>>) {
        match self.lock().outcome {
            Some(Outcome::Done(ref v)) => (true, false, Some(v.clone_ref(py)), None),
            Some(Outcome::Failed(ref e)) => (true, false, None, Some(e.clone_ref(py))),
            Some(Outcome::Cancelled(_)) => (true, true, None, None),
            None => (false, false, None, None),
        }
    }

    #[pyo3(signature = (callback, *, context=None))]
    fn add_done_callback(
        slf: &Bound<'_, Self>,
        callback: Py<PyAny>,
        context: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        let py = slf.py();
        let this = slf.get();
        let ctx = match context {
            Some(c) => Some(c),
            None => Some(copy_current_context(py)?),
        };
        {
            let mut st = this.lock();
            if st.outcome.is_none() {
                st.callbacks.push((callback, ctx));
                return Ok(());
            }
        }
        this.schedule(py, slf, callback, ctx)
    }

    fn remove_done_callback(slf: &Bound<'_, Self>, callback: &Bound<'_, PyAny>) -> PyResult<usize> {
        let py = slf.py();
        let this = slf.get();
        let taken = std::mem::take(&mut this.lock().callbacks);
        if taken.is_empty() {
            return Ok(0);
        }
        let mut kept = Vec::with_capacity(taken.len());
        let mut removed = 0usize;
        let mut iter = taken.into_iter();
        while let Some((cb, ctx)) = iter.next() {
            match cb.bind(py).eq(callback) {
                Ok(true) => {
                    if this.lock().outcome.is_some() {
                        kept.push((cb, ctx));
                        kept.extend(iter);
                        break;
                    }
                    removed += 1;
                }
                Ok(false) => kept.push((cb, ctx)),
                Err(err) => {
                    kept.push((cb, ctx));
                    kept.extend(iter);
                    let to_schedule = {
                        let mut st = this.lock();
                        if st.outcome.is_none() {
                            kept.append(&mut st.callbacks);
                            st.callbacks = kept;
                            None
                        } else {
                            Some(kept)
                        }
                    };
                    if let Some(pending) = to_schedule {
                        for (p_cb, p_ctx) in pending {
                            if let Err(sched_err) = this.schedule(py, slf, p_cb, p_ctx) {
                                sched_err.write_unraisable(py, Some(slf.as_any()));
                            }
                        }
                    }
                    return Err(err);
                }
            }
        }
        let to_schedule = {
            let mut st = this.lock();
            if st.outcome.is_none() {
                kept.append(&mut st.callbacks);
                st.callbacks = kept;
                None
            } else {
                Some(kept)
            }
        };
        if let Some(pending) = to_schedule {
            let mut first_err: Option<PyErr> = None;
            for (p_cb, p_ctx) in pending {
                if let Err(sched_err) = this.schedule(py, slf, p_cb, p_ctx) {
                    if first_err.is_none() {
                        first_err = Some(sched_err);
                    } else {
                        sched_err.write_unraisable(py, Some(slf.as_any()));
                    }
                }
            }
            if let Some(err) = first_err {
                return Err(err);
            }
        }
        Ok(removed)
    }

    fn get_loop(&self, py: Python<'_>) -> Py<PyAny> {
        self.loop_obj.clone_ref(py)
    }

    fn get_coro(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.lock().coro.as_ref().map(|c| c.clone_ref(py))
    }

    fn get_context(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.lock().context.as_ref().map(|c| c.clone_ref(py))
    }

    fn get_name(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        let py = slf.py();
        if let Some(name) = slf.get().lock().name.as_ref() {
            return Ok(name.clone_ref(py));
        }
        Ok(
            PyString::new(py, &format!("vertebra.request.{:x}", slf.as_ptr() as usize))
                .into_any()
                .unbind(),
        )
    }

    fn set_name(&self, value: &Bound<'_, PyAny>) -> PyResult<()> {
        let coerced = if value.is_instance_of::<PyString>() {
            value.clone().unbind()
        } else {
            value.str()?.into_any().unbind()
        };
        let old = self.lock().name.replace(coerced);
        drop(old);
        Ok(())
    }

    #[pyo3(signature = (*, limit=None))]
    fn get_stack(slf: &Bound<'_, Self>, limit: Option<usize>) -> PyResult<Py<PyAny>> {
        let py = slf.py();
        let base = py.import(pyo3::intern!(py, "asyncio.base_tasks"))?;
        Ok(base
            .call_method1(pyo3::intern!(py, "_task_get_stack"), (slf, limit))?
            .unbind())
    }

    #[pyo3(signature = (*, limit=None, file=None))]
    fn print_stack(
        slf: &Bound<'_, Self>,
        limit: Option<usize>,
        file: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let py = slf.py();
        let base = py.import(pyo3::intern!(py, "asyncio.base_tasks"))?;
        base.call_method1(pyo3::intern!(py, "_task_print_stack"), (slf, limit, file))?;
        Ok(())
    }

    fn __repr__(slf: &Bound<'_, Self>) -> PyResult<String> {
        let py = slf.py();
        let this = slf.get();
        let name = Self::get_name(slf)?.bind(py).str()?.to_string();
        let state = match this.lock().outcome {
            None => "pending",
            Some(Outcome::Done(_) | Outcome::Failed(_)) => "finished",
            Some(Outcome::Cancelled(_)) => "cancelled",
        };
        Ok(format!("<RequestTask {state} name={name:?}>"))
    }

    #[getter(_coro)]
    fn coro_attr(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.lock().coro.as_ref().map(|c| c.clone_ref(py))
    }

    #[getter(_exception)]
    fn exception_attr(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        match self.lock().outcome {
            Some(Outcome::Failed(ref e)) => Some(e.clone_ref(py)),
            _ => None,
        }
    }

    #[getter(_state)]
    fn state_attr(&self) -> &'static str {
        match self.lock().outcome {
            None => "PENDING",
            Some(Outcome::Done(_) | Outcome::Failed(_)) => "FINISHED",
            Some(Outcome::Cancelled(_)) => "CANCELLED",
        }
    }

    #[getter(_asyncio_future_blocking)]
    fn blocking(&self) -> bool {
        self.future_blocking.load(Ordering::Acquire)
    }

    #[setter(_asyncio_future_blocking)]
    fn set_blocking(&self, value: bool) {
        self.future_blocking.store(value, Ordering::Release);
    }

    #[getter(_must_cancel)]
    fn must_cancel_flag(&self) -> bool {
        self.must_cancel.load(Ordering::Acquire)
    }

    #[setter(_must_cancel)]
    fn set_must_cancel_flag(&self, value: bool) {
        self.must_cancel.store(value, Ordering::Release);
    }

    #[getter(_fut_waiter)]
    fn fut_waiter(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.lock().waiter.as_ref().map(|w| w.clone_ref(py))
    }

    #[getter(_log_destroy_pending)]
    fn log_destroy_pending(&self) -> bool {
        self.log_destroy_pending.load(Ordering::Acquire)
    }

    #[setter(_log_destroy_pending)]
    fn set_log_destroy_pending(&self, value: bool) {
        self.log_destroy_pending.store(value, Ordering::Release);
    }

    #[getter(_log_traceback)]
    fn log_traceback(&self) -> bool {
        false
    }

    #[getter(_source_traceback)]
    fn source_traceback(&self) -> Option<()> {
        None
    }

    #[getter(_loop)]
    fn loop_attr(&self, py: Python<'_>) -> Py<PyAny> {
        self.loop_obj.clone_ref(py)
    }

    #[getter(_result)]
    fn result_attr(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        match self.lock().outcome {
            Some(Outcome::Done(ref v)) => Some(v.clone_ref(py)),
            _ => None,
        }
    }

    #[getter(_cancel_message)]
    fn cancel_message_attr(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.lock().cancel_message.as_ref().map(|m| m.clone_ref(py))
    }

    #[setter(_cancel_message)]
    fn set_cancel_message_attr(&self, value: Option<Py<PyAny>>) {
        let old = std::mem::replace(&mut self.lock().cancel_message, value);
        drop(old);
    }

    #[getter(_asyncio_awaited_by)]
    fn asyncio_awaited_by_attr(&self) -> Option<()> {
        None
    }

    fn _make_cancelled_error(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.make_cancelled_error_obj(py)
    }

    fn __await__<'py>(slf: Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let py = slf.py();
        let lp = slf.get().loop_obj.bind(py);
        let h = hooks(py)?;
        if h.current_task.bind(py).call1((lp,))?.is(slf.as_any()) {
            return Err(PyRuntimeError::new_err(format!(
                "Task cannot await on itself: {}",
                Self::__repr__(&slf)?
            )));
        }
        let fut = lp.call_method0(pyo3::intern!(py, "create_future"))?;
        h.chain_future.bind(py).call1((slf, &fut))?;
        fut.call_method0(pyo3::intern!(py, "__await__"))
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.loop_obj)?;
        if let Ok(st) = self.state.try_lock() {
            visit.call(&st.coro)?;
            visit.call(&st.context)?;
            visit.call(&st.waiter)?;
            visit.call(&st.cancel_message)?;
            visit.call(&st.name)?;
            match st.outcome {
                Some(Outcome::Done(ref v) | Outcome::Failed(ref v) | Outcome::Cancelled(ref v)) => {
                    visit.call(v)?;
                }
                None => {}
            }
            for (cb, ctx) in &st.callbacks {
                visit.call(cb)?;
                visit.call(ctx)?;
            }
            match st.finalizer {
                Some(ProtocolFinalizer::Asgi(ref proto)) => visit.call(proto)?,
                Some(ProtocolFinalizer::Rsgi(ref proto)) => visit.call(proto)?,
                Some(ProtocolFinalizer::Native {
                    ref raw_header,
                    ref content_type,
                    ..
                }) => {
                    visit.call(raw_header)?;
                    visit.call(content_type)?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn __clear__(&self) {
        self.release_active_count();
        let old = std::mem::take(&mut *self.lock());
        drop(old);
    }
}

/// Keeps one reusable task current while a batch of coroutines takes its first step.
pub(crate) struct RequestTaskScope<'py> {
    loop_obj: Option<Bound<'py, PyAny>>,
    label: &'static str,
    task: Option<Bound<'py, RequestTask>>,
    prev: Option<Bound<'py, PyAny>>,
}

impl<'py> RequestTaskScope<'py> {
    pub(crate) fn new(loop_obj: Option<&Bound<'py, PyAny>>, label: &'static str) -> Self {
        Self {
            loop_obj: loop_obj.cloned(),
            label,
            task: None,
            prev: None,
        }
    }

    /// Make a task current for the next coroutine.
    pub(crate) fn begin(&mut self, py: Python<'py>, context: &Py<PyAny>) -> PyResult<()> {
        self.begin_inner(py, context, None)
    }

    /// Make a task current and attach its coroutine in one state update.
    pub(crate) fn begin_with_coro(
        &mut self,
        py: Python<'py>,
        context: &Py<PyAny>,
        coro: &Bound<'py, PyAny>,
    ) -> PyResult<()> {
        self.begin_inner(py, context, Some(coro))
    }

    fn begin_inner(
        &mut self,
        py: Python<'py>,
        context: &Py<PyAny>,
        coro: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<()> {
        let Some(lp) = self.loop_obj.as_ref() else {
            return Ok(());
        };
        if let Some(task) = self.task.as_ref() {
            let old = {
                let mut st = task.get().lock();
                let old_ctx = st.context.replace(context.clone_ref(py));
                let old_coro = coro.and_then(|c| st.coro.replace(c.clone().unbind()));
                (old_ctx, old_coro)
            };
            drop(old);
            return Ok(());
        }
        let state = TaskState {
            context: Some(context.clone_ref(py)),
            coro: coro.map(|c| c.clone().unbind()),
            ..TaskState::default()
        };
        let task = crate::request::new_gc_tracked(
            py,
            RequestTask::new_with_state(lp.clone().unbind(), self.label, state),
        )?;
        let prev = hooks(py)?.swap.bind(py).call1((lp, &task))?;
        if self.prev.is_none() {
            self.prev = Some(prev);
        }
        self.task = Some(task);
        Ok(())
    }

    pub(crate) fn set_coro(&self, py: Python<'py>, coro: &Bound<'py, PyAny>) {
        if let Some(task) = self.task.as_ref() {
            let old = task.get().lock().coro.replace(coro.clone().unbind());
            drop(old);
        }
        let _ = py;
    }

    #[inline]
    fn has_exclusive_scope_refs(ptr: *mut ffi::PyObject) -> bool {
        #[cfg(Py_GIL_DISABLED)]
        {
            // Free-threaded CPython publishes the task in `asyncio._current_tasks[lp]` and allows
            // concurrent cross-thread reads (including lock-free optimistic dict lookups under
            // QSBR), so a refcount check cannot prove exclusivity without a TOCTOU race.
            let _ = ptr;
            false
        }
        #[cfg(not(Py_GIL_DISABLED))]
        {
            // SAFETY: Python is attached and `ptr` is a live `RequestTask`, whose type records
            // where its weak reference list head is stored.
            let (refs, has_weakrefs) = unsafe {
                let offset = (*ffi::Py_TYPE(ptr)).tp_weaklistoffset;
                let has = offset > 0
                    && !(*ptr.cast::<u8>().offset(offset).cast::<*mut ffi::PyObject>()).is_null();
                (ffi::Py_REFCNT(ptr), has)
            };
            refs == 2 && !has_weakrefs
        }
    }

    /// True when the finished request left nothing on the task that the next request could observe;
    /// clears `coro` and `context` under the same lock acquisition before returning `true`.
    fn try_reuse_if_untouched(task: &Bound<'py, RequestTask>) -> bool {
        if !Self::has_exclusive_scope_refs(task.as_ptr()) {
            return false;
        }
        let this = task.get();
        if this.cancel_requests.load(Ordering::Relaxed) != 0
            || this.must_cancel.load(Ordering::Relaxed)
            || this.future_blocking.load(Ordering::Relaxed)
            || !this.log_destroy_pending.load(Ordering::Relaxed)
        {
            return false;
        }
        let cleared = {
            let mut st = this.lock();
            if !st.callbacks.is_empty() || st.name.is_some() || st.cancel_message.is_some() {
                return false;
            }
            (st.coro.take(), st.context.take())
        };
        drop(cleared);
        true
    }

    /// Reuse the task when nothing kept a reference to it, otherwise restore the loop and finish it.
    pub(crate) fn finish(&mut self, py: Python<'py>) -> PyResult<()> {
        self.finish_inner(py, None)
    }

    /// Finish an inline request step that terminated with an exception, preserving cancellation state.
    pub(crate) fn finish_error(&mut self, py: Python<'py>, err: &PyErr) -> PyResult<()> {
        self.finish_inner(py, Some(err))
    }

    fn finish_inner(&mut self, py: Python<'py>, err: Option<&PyErr>) -> PyResult<()> {
        let Some(task) = self.task.as_ref() else {
            return Ok(());
        };
        if err.is_none() && Self::try_reuse_if_untouched(task) {
            return Ok(());
        }
        if let Some(task) = self.task.take() {
            if let Some(lp) = self.loop_obj.as_ref() {
                let prev = self.prev.take().unwrap_or_else(|| py.None().into_bound(py));
                hooks(py)?.swap.bind(py).call1((lp, prev))?;
            }
            let outcome = if let Some(err) = err
                && err
                    .value(py)
                    .is_instance(hooks(py)?.cancelled_error.bind(py))
                    .unwrap_or(false)
            {
                Outcome::Cancelled(err.value(py).clone().into_any().unbind())
            } else if task.get().must_cancel.swap(false, Ordering::AcqRel) {
                Outcome::Cancelled(task.get().make_cancelled_error_obj(py)?)
            } else {
                Outcome::Done(py.None())
            };
            RequestTask::complete(&task, outcome)?;
        }
        Ok(())
    }

    /// Hand the suspended coroutine to its task and wait for `yielded`.
    pub(crate) fn suspend(
        &mut self,
        py: Python<'py>,
        coro: Py<PyAny>,
        yielded: Py<PyAny>,
        finalizer: ProtocolFinalizer,
        context: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let task = match self.task.take() {
            Some(task) => task,
            None => {
                let lp = super::batch::resolve_inline_loop(py, None)?;
                crate::request::new_gc_tracked(py, RequestTask::new(lp.unbind(), self.label))?
            }
        };
        if let Some(lp) = self.loop_obj.as_ref() {
            let prev = self.prev.take().unwrap_or_else(|| py.None().into_bound(py));
            hooks(py)?.swap.bind(py).call1((lp, prev))?;
        }
        {
            let mut st = task.get().lock();
            let old = (
                st.coro.replace(coro),
                st.context.replace(context),
                st.finalizer.replace(finalizer),
            );
            drop(st);
            drop(old);
        }
        let h = hooks(py)?;
        h.register.bind(py).call1((&task,))?;
        task.get().registered.store(true, Ordering::Release);
        task.get().acquire_active_count();
        if let Err(err) = RequestTask::subscribe(&task, yielded) {
            task.get().release_active_count();
            if task.get().registered.swap(false, Ordering::AcqRel) {
                let _ = h.unregister.bind(py).call1((&task,));
            }
            return Err(err);
        }
        Ok(task.into_any())
    }
}

impl Drop for RequestTaskScope<'_> {
    fn drop(&mut self) {
        if let (Some(lp), Some(prev)) = (self.loop_obj.as_ref(), self.prev.take()) {
            let py = lp.py();
            if let Ok(h) = hooks(py) {
                let _ = h.swap.bind(py).call1((lp, prev));
            }
        }
    }
}
