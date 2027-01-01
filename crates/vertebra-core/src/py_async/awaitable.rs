use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;

use pyo3::exceptions::{PyRuntimeError, PyStopIteration};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyTuple, PyType};
use pyo3::{PyTraverseError, PyVisit};
use tokio::task::AbortHandle;

use super::{
    BoxedCancelCallback, copy_current_context, is_request_task, make_cancelled_error,
    make_invalid_state_error,
};

pub(super) enum CancelAction {
    Abort(AbortHandle),
    Custom(BoxedCancelCallback),
}

impl CancelAction {
    fn invoke(self) {
        match self {
            Self::Abort(handle) => handle.abort(),
            Self::Custom(callback) => callback(),
        }
    }
}

pub(super) enum AwaitableOutcome {
    Done(Py<PyAny>),
    Failed(Py<PyAny>),
    Cancelled(Option<Py<PyAny>>),
}

type DoneCallback = (Py<PyAny>, Option<Py<PyAny>>);

#[derive(Default)]
struct AwaitableState {
    outcome: Option<AwaitableOutcome>,
    callbacks: Vec<DoneCallback>,
    owner: Option<Py<TaskAwaitable>>,
}

pub(crate) struct AwaitableCore {
    loop_obj: Py<PyAny>,
    loop_thread: ThreadId,
    active_producers: AtomicUsize,
    awaited: AtomicBool,
    cancelled: AtomicBool,
    done: AtomicBool,
    cancel_action: Mutex<Option<CancelAction>>,
    state: Mutex<AwaitableState>,
}

/// RAII token tracking a live Rust-side producer so cyclic GC treats an in-flight
/// `TaskAwaitable`'s self-owner edge as externally rooted until completion or drop.
pub(crate) struct ProducerToken {
    core: Arc<AwaitableCore>,
}

impl ProducerToken {
    pub(super) fn acquire(core: &Arc<AwaitableCore>) -> Self {
        core.active_producers.fetch_add(1, Ordering::AcqRel);
        Self {
            core: Arc::clone(core),
        }
    }
}

impl Drop for ProducerToken {
    fn drop(&mut self) {
        self.core.active_producers.fetch_sub(1, Ordering::AcqRel);
    }
}

impl AwaitableCore {
    pub(super) fn new(loop_obj: Py<PyAny>, loop_thread: ThreadId) -> Arc<Self> {
        Arc::new(Self {
            loop_obj,
            loop_thread,
            active_producers: AtomicUsize::new(0),
            awaited: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            done: AtomicBool::new(false),
            cancel_action: Mutex::new(None),
            state: Mutex::new(AwaitableState::default()),
        })
    }

    #[inline]
    pub(super) fn is_done(&self) -> bool {
        self.done.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub(super) fn set_cancel_action(&self, action: CancelAction) {
        let immediate = {
            let mut guard = self.cancel_action.lock().unwrap_or_else(|e| e.into_inner());
            if self.cancelled.load(Ordering::Acquire) {
                Some(action)
            } else if self.done.load(Ordering::Acquire) {
                None
            } else {
                *guard = Some(action);
                None
            }
        };
        if let Some(action) = immediate {
            action.invoke();
        }
    }

    fn trigger_cancel_action(&self) {
        let action = self
            .cancel_action
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(action) = action {
            action.invoke();
        }
    }

    pub(super) fn clear_cancel_action(&self) {
        let action = self
            .cancel_action
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        drop(action);
    }

    fn schedule_callback(
        &self,
        py: Python<'_>,
        arg: &Bound<'_, PyAny>,
        cb: Py<PyAny>,
        ctx: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        let lp = self.loop_obj.bind(py);
        let method = if std::thread::current().id() == self.loop_thread {
            intern!(py, "call_soon")
        } else {
            intern!(py, "call_soon_threadsafe")
        };
        match ctx {
            Some(ctx) => {
                let kw = PyDict::new(py);
                kw.set_item(intern!(py, "context"), ctx)?;
                lp.call_method(method, (cb, arg), Some(&kw))?;
            }
            None => {
                lp.call_method1(method, (cb, arg))?;
            }
        }
        Ok(())
    }

    pub(super) fn complete(&self, py: Python<'_>, outcome: AwaitableOutcome, direct: bool) {
        let (callbacks, owner) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.outcome.is_some() {
                drop(st);
                drop(outcome);
                return;
            }
            st.outcome = Some(outcome);
            self.done.store(true, Ordering::Release);
            (std::mem::take(&mut st.callbacks), st.owner.take())
        };
        self.clear_cancel_action();
        if callbacks.is_empty() {
            drop(owner);
            return;
        }
        let Some(owner_py) = owner else {
            return;
        };
        let arg = owner_py.bind(py).as_any();
        // Direct synchronous resume preserves FIFO ordering only when the request task is the
        // sole callback and no explicit Context override was requested.
        if direct && callbacks.len() == 1 {
            if let Some((cb, ctx)) = callbacks.into_iter().next() {
                if ctx.is_none() && is_request_task(py, cb.bind(py)) {
                    if let Err(err) = cb.bind(py).call1((arg,)) {
                        err.write_unraisable(py, Some(cb.bind(py)));
                    }
                    return;
                }
                if let Err(err) = self.schedule_callback(py, arg, cb, ctx) {
                    err.write_unraisable(py, Some(arg));
                }
            }
            return;
        }
        for (cb, ctx) in callbacks {
            if let Err(err) = self.schedule_callback(py, arg, cb, ctx) {
                err.write_unraisable(py, Some(arg));
            }
        }
    }

    fn cancel_with_arg(
        &self,
        py: Python<'_>,
        arg: Option<&Bound<'_, PyAny>>,
        msg: Option<Py<PyAny>>,
    ) -> PyResult<bool> {
        let (callbacks, owner) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.outcome.is_some() {
                drop(st);
                drop(msg);
                return Ok(false);
            }
            self.cancelled.store(true, Ordering::Release);
            self.done.store(true, Ordering::Release);
            st.outcome = Some(AwaitableOutcome::Cancelled(msg));
            (std::mem::take(&mut st.callbacks), st.owner.take())
        };
        self.trigger_cancel_action();
        if !callbacks.is_empty() {
            let target_bound;
            let target = match arg {
                Some(a) => a,
                None => match owner.as_ref() {
                    Some(o) => {
                        target_bound = o.bind(py).as_any().clone();
                        &target_bound
                    }
                    None => {
                        drop(callbacks);
                        return Ok(true);
                    }
                },
            };
            for (cb, ctx) in callbacks {
                if let Err(err) = self.schedule_callback(py, target, cb, ctx) {
                    err.write_unraisable(py, Some(target));
                }
            }
        }
        drop(owner);
        Ok(true)
    }

    fn cancel_from_drop(&self) {
        let should_trigger = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.outcome.is_some() {
                false
            } else {
                self.cancelled.store(true, Ordering::Release);
                self.done.store(true, Ordering::Release);
                st.outcome = Some(AwaitableOutcome::Cancelled(None));
                true
            }
        };
        if should_trigger {
            self.trigger_cancel_action();
        }
    }

    fn result(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match st.outcome {
            Some(AwaitableOutcome::Done(ref val)) => Ok(val.clone_ref(py)),
            Some(AwaitableOutcome::Failed(ref exc)) => {
                Err(PyErr::from_value(exc.clone_ref(py).into_bound(py)))
            }
            Some(AwaitableOutcome::Cancelled(ref msg)) => {
                let cloned = msg.as_ref().map(|m| m.clone_ref(py));
                drop(st);
                Err(make_cancelled_error(py, cloned.as_ref()))
            }
            None => {
                drop(st);
                Err(make_invalid_state_error(py, "Result is not set."))
            }
        }
    }

    fn result_err(&self, py: Python<'_>) -> Option<PyErr> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match st.outcome {
            Some(AwaitableOutcome::Done(_)) => None,
            Some(AwaitableOutcome::Failed(ref exc)) => {
                Some(PyErr::from_value(exc.clone_ref(py).into_bound(py)))
            }
            Some(AwaitableOutcome::Cancelled(ref msg)) => {
                let cloned = msg.as_ref().map(|m| m.clone_ref(py));
                drop(st);
                Some(make_cancelled_error(py, cloned.as_ref()))
            }
            None => {
                drop(st);
                Some(make_invalid_state_error(py, "Result is not set."))
            }
        }
    }

    fn exception(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match st.outcome {
            Some(AwaitableOutcome::Done(_)) => Ok(None),
            Some(AwaitableOutcome::Failed(ref exc)) => Ok(Some(exc.clone_ref(py))),
            Some(AwaitableOutcome::Cancelled(ref msg)) => {
                let cloned = msg.as_ref().map(|m| m.clone_ref(py));
                drop(st);
                Err(make_cancelled_error(py, cloned.as_ref()))
            }
            None => {
                drop(st);
                Err(make_invalid_state_error(py, "Exception is not set."))
            }
        }
    }
}

/// Rust handle for inspecting or cancelling an in-flight [`TaskAwaitable`] without allocating a Python `Future`.
#[derive(Clone)]
pub struct TaskHandle {
    pub(super) core: Arc<AwaitableCore>,
}

impl TaskHandle {
    /// Return `true` once the associated task has completed or been cancelled.
    #[inline]
    pub fn is_done(&self) -> bool {
        self.core.is_done()
    }

    /// Return `true` when the associated task has been cancelled.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.core.is_cancelled()
    }

    /// Return `true` when two handles reference the same underlying task.
    #[inline]
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.core, &other.core)
    }

    /// Cancel the associated task if it is still pending.
    pub fn cancel(&self, py: Python<'_>) -> PyResult<bool> {
        self.core.cancel_with_arg(py, None, None)
    }
}

/// Event-loop-thread resolver for manually driven [`TaskAwaitable`] operations (such as loop-driven I/O).
pub struct ManualTaskCompletion {
    core: Arc<AwaitableCore>,
    released: AtomicBool,
}

impl ManualTaskCompletion {
    fn release_producer(&self) {
        if !self.released.swap(true, Ordering::AcqRel) {
            self.core.active_producers.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Return `true` once the operation has completed or been cancelled.
    #[inline]
    pub fn is_done(&self) -> bool {
        self.core.is_done()
    }

    /// Return `true` when the operation has been cancelled.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.core.is_cancelled()
    }

    /// Resolve the awaitable with `value`, resuming an awaiting `RequestTask` directly on the event loop.
    pub fn resolve_ok(&self, py: Python<'_>, value: Py<PyAny>) {
        self.core.complete(py, AwaitableOutcome::Done(value), true);
        self.release_producer();
    }

    /// Fail the awaitable with `err`, resuming an awaiting `RequestTask` directly on the event loop.
    pub fn resolve_err(&self, py: Python<'_>, err: PyErr) {
        self.core.complete(
            py,
            AwaitableOutcome::Failed(err.into_value(py).into_any()),
            true,
        );
        self.release_producer();
    }
}

impl Drop for ManualTaskCompletion {
    fn drop(&mut self) {
        self.release_producer();
    }
}

/// Create a [`TaskAwaitable`] and [`ManualTaskCompletion`] pair bound to `loop_obj` with a cancellation hook.
pub fn create_manual_task_awaitable<'py>(
    py: Python<'py>,
    loop_obj: &Bound<'py, PyAny>,
    on_cancel: impl FnOnce() + Send + 'static,
) -> PyResult<(Bound<'py, TaskAwaitable>, ManualTaskCompletion)> {
    let core = AwaitableCore::new(loop_obj.clone().unbind(), std::thread::current().id());
    core.active_producers.fetch_add(1, Ordering::AcqRel);
    core.set_cancel_action(CancelAction::Custom(Box::new(on_cancel)));
    let completion = ManualTaskCompletion {
        core: Arc::clone(&core),
        released: AtomicBool::new(false),
    };
    let awaitable = Bound::new(
        py,
        TaskAwaitable {
            core,
            blocking: AtomicBool::new(false),
            log_traceback: AtomicBool::new(false),
        },
    )?;
    Ok((awaitable, completion))
}

/// Boxed Python result converter invoked on the Python event-loop thread when a task finishes.
pub type OutcomeProducer =
    Box<dyn for<'py> FnOnce(Python<'py>, &TaskHandle) -> PyResult<Py<PyAny>> + Send>;

/// Completed background task queued into an [`AsyncCompletionQueue`].
pub struct CompletedTask {
    pub(super) core: Arc<AwaitableCore>,
    pub(super) produce: OutcomeProducer,
    pub(super) _producer: Option<ProducerToken>,
}

/// Ensure a freelist-recycled GC-capable PyO3 instance is tracked by CPython's cyclic GC.
#[inline]
pub fn ensure_gc_tracked<T: pyo3::PyClass>(obj: &Bound<'_, T>) {
    #[cfg(not(Py_GIL_DISABLED))]
    // SAFETY: `obj` is a live GC-capable `#[pyclass]` instance (`__traverse__` sets
    // `Py_TPFLAGS_HAVE_GC`) attached to the GIL. Checking `PyObject_GC_IsTracked` avoids
    // double-tracking already-tracked instances.
    unsafe {
        if pyo3::ffi::PyObject_GC_IsTracked(obj.as_ptr()) == 0 {
            pyo3::ffi::PyObject_GC_Track(obj.as_ptr().cast());
        }
    }
    #[cfg(Py_GIL_DISABLED)]
    let _ = obj;
}

#[inline]
pub fn new_gc_tracked<T>(py: Python<'_>, value: T) -> PyResult<Bound<'_, T>>
where
    T: pyo3::PyClass,
    pyo3::PyClassInitializer<T>: From<T>,
{
    let bound = Bound::new(py, value)?;
    ensure_gc_tracked(&bound);
    Ok(bound)
}

/// Iterator returned by [`TaskAwaitable::__await__`].
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "_TaskAwaitIter",
        module = "vertebra._vertebra",
        frozen,
        immutable_type,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "_TaskAwaitIter",
        module = "vertebra._vertebra",
        frozen,
        immutable_type
    )
)]
pub struct TaskAwaitIter {
    awaitable: Py<TaskAwaitable>,
    yielded: AtomicBool,
    closed: AtomicBool,
}

#[pymethods]
impl TaskAwaitIter {
    fn __iter__(slf: Bound<'_, Self>) -> Bound<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if self.closed.load(Ordering::Acquire) {
            return Err(PyStopIteration::new_err(py.None()));
        }
        let aw = self.awaitable.bind(py);
        if aw.get().core.is_done() {
            self.closed.store(true, Ordering::Release);
            return match aw.get().core.result(py) {
                Ok(val) => Err(PyStopIteration::new_err((val,))),
                Err(err) => Err(err),
            };
        }
        if self.yielded.swap(true, Ordering::AcqRel) {
            return Err(PyRuntimeError::new_err("await wasn't used with future"));
        }
        aw.get().blocking.store(true, Ordering::Release);
        Ok(self.awaitable.clone_ref(py).into_any())
    }

    fn send(&self, py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        if !self.yielded.load(Ordering::Acquire)
            && !self.closed.load(Ordering::Acquire)
            && !value.is_none()
        {
            return Err(pyo3::exceptions::PyTypeError::new_err(
                "can't send non-None value to a just-started generator",
            ));
        }
        self.__next__(py)
    }

    #[pyo3(signature = (typ, val=None, tb=None))]
    fn throw(
        &self,
        py: Python<'_>,
        typ: Bound<'_, PyAny>,
        val: Option<Bound<'_, PyAny>>,
        tb: Option<Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.closed.store(true, Ordering::Release);
        let exc = if typ.is_instance_of::<pyo3::exceptions::PyBaseException>() {
            if val.as_ref().is_some_and(|v| !v.is_none()) {
                return Err(pyo3::exceptions::PyTypeError::new_err(
                    "instance exception may not have a separate value",
                ));
            }
            typ
        } else {
            let base_exc = py.get_type::<pyo3::exceptions::PyBaseException>();
            let is_exc_type = typ
                .cast::<PyType>()
                .ok()
                .is_some_and(|t| t.is_subclass(&base_exc).unwrap_or(false));
            if !is_exc_type {
                return Err(pyo3::exceptions::PyTypeError::new_err(
                    "exceptions must be classes or instances deriving from BaseException",
                ));
            }
            match val {
                Some(v) if !v.is_none() => {
                    if v.is_instance_of::<pyo3::exceptions::PyBaseException>() {
                        v
                    } else if let Ok(tup) = v.cast::<PyTuple>() {
                        typ.call1(tup)?
                    } else {
                        typ.call1((v,))?
                    }
                }
                _ => typ.call0()?,
            }
        };
        let exc = match tb {
            Some(ref tb_obj) if !tb_obj.is_none() => {
                exc.call_method1(pyo3::intern!(py, "with_traceback"), (tb_obj,))?
            }
            _ => exc,
        };
        Err(PyErr::from_value(exc))
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.awaitable)
    }
}

/// Native Rust awaitable backed by the shared Tokio runtime and [`AsyncCompletionQueue`].
///
/// Implements the `asyncio` Future duck-type protocol directly in Rust so database, cache,
/// storage, and HTTP client calls never allocate an `asyncio.Future` or cancel callback wrapper.
#[pyclass(
    name = "TaskAwaitable",
    module = "vertebra._vertebra",
    frozen,
    immutable_type,
    weakref
)]
pub struct TaskAwaitable {
    pub(super) core: Arc<AwaitableCore>,
    pub(super) blocking: AtomicBool,
    pub(super) log_traceback: AtomicBool,
}

impl TaskAwaitable {
    /// Return a lightweight Rust handle for observing or cancelling this awaitable.
    pub fn task_handle(&self) -> TaskHandle {
        TaskHandle {
            core: Arc::clone(&self.core),
        }
    }

    /// Return `Some(PyErr)` when this awaitable failed, was cancelled, or is pending,
    /// without cloning a successful result value.
    #[inline]
    pub fn result_err(&self, py: Python<'_>) -> Option<PyErr> {
        self.core.result_err(py)
    }
}

#[pymethods]
impl TaskAwaitable {
    pub(super) fn __await__(slf: Bound<'_, Self>) -> PyResult<Bound<'_, TaskAwaitIter>> {
        let py = slf.py();
        slf.get().core.awaited.store(true, Ordering::Release);
        new_gc_tracked(
            py,
            TaskAwaitIter {
                awaitable: slf.unbind(),
                yielded: AtomicBool::new(false),
                closed: AtomicBool::new(false),
            },
        )
    }

    fn done(&self) -> bool {
        self.core.is_done()
    }

    fn cancelled(&self) -> bool {
        self.core.is_cancelled()
    }

    fn result(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.core.result(py)
    }

    fn exception(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        self.core.exception(py)
    }

    #[pyo3(signature = (msg=None))]
    fn cancel(slf: &Bound<'_, Self>, msg: Option<Py<PyAny>>) -> PyResult<bool> {
        let py = slf.py();
        slf.get().core.cancel_with_arg(py, Some(slf.as_any()), msg)
    }

    #[pyo3(signature = (callback, *, context=None))]
    fn add_done_callback(
        slf: &Bound<'_, Self>,
        callback: Py<PyAny>,
        context: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        let py = slf.py();
        let this = slf.get();
        this.core.awaited.store(true, Ordering::Release);
        let ctx = match context {
            Some(c) => Some(c),
            None if is_request_task(py, callback.bind(py)) => None,
            None => Some(copy_current_context(py)?),
        };
        {
            let mut st = this.core.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.outcome.is_none() {
                if st.owner.is_none() {
                    st.owner = Some(slf.clone().unbind());
                }
                st.callbacks.push((callback, ctx));
                return Ok(());
            }
        }
        this.core.schedule_callback(py, slf.as_any(), callback, ctx)
    }

    fn remove_done_callback(slf: &Bound<'_, Self>, callback: &Bound<'_, PyAny>) -> PyResult<usize> {
        let py = slf.py();
        let this = slf.get();
        let taken = {
            let mut st = this.core.state.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut st.callbacks)
        };
        if taken.is_empty() {
            return Ok(0);
        }
        let mut kept = Vec::with_capacity(taken.len());
        let mut removed = 0usize;
        let mut eq_err: Option<PyErr> = None;
        let mut iter = taken.into_iter();
        while let Some((cb, ctx)) = iter.next() {
            match cb.bind(py).eq(callback) {
                Ok(true) => {
                    if this.core.is_done() {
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
                    eq_err = Some(err);
                    break;
                }
            }
        }
        let (to_schedule, dropped_owner) = {
            let mut st = this.core.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.outcome.is_none() {
                kept.append(&mut st.callbacks);
                let owner_drop = if kept.is_empty() {
                    st.owner.take()
                } else {
                    if st.owner.is_none() {
                        st.owner = Some(slf.clone().unbind());
                    }
                    None
                };
                st.callbacks = kept;
                (None, owner_drop)
            } else {
                (Some(kept), st.owner.take())
            }
        };
        drop(dropped_owner);
        if let Some(pending) = to_schedule {
            let mut first_err = eq_err.take();
            for (p_cb, p_ctx) in pending {
                if let Err(sched_err) = this.core.schedule_callback(py, slf.as_any(), p_cb, p_ctx) {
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
        } else if let Some(err) = eq_err {
            return Err(err);
        }
        Ok(removed)
    }

    fn get_loop(&self, py: Python<'_>) -> Py<PyAny> {
        self.core.loop_obj.clone_ref(py)
    }

    fn __repr__(&self) -> &'static str {
        if self.core.is_cancelled() {
            "<TaskAwaitable cancelled>"
        } else if self.core.is_done() {
            "<TaskAwaitable finished>"
        } else {
            "<TaskAwaitable pending>"
        }
    }

    #[getter(_asyncio_future_blocking)]
    fn blocking(&self) -> bool {
        self.blocking.load(Ordering::Acquire)
    }

    #[setter(_asyncio_future_blocking)]
    fn set_blocking(&self, value: bool) {
        self.blocking.store(value, Ordering::Release);
    }

    #[getter(_loop)]
    fn loop_attr(&self, py: Python<'_>) -> Py<PyAny> {
        self.core.loop_obj.clone_ref(py)
    }

    #[getter(_log_traceback)]
    fn log_traceback(&self) -> bool {
        self.log_traceback.load(Ordering::Acquire)
    }

    #[setter(_log_traceback)]
    fn set_log_traceback(&self, value: bool) {
        self.log_traceback.store(value, Ordering::Release);
    }

    #[getter(_state)]
    fn state_attr(&self) -> &'static str {
        if self.core.is_cancelled() {
            "CANCELLED"
        } else if self.core.is_done() {
            "FINISHED"
        } else {
            "PENDING"
        }
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.core.loop_obj)?;
        let has_live_producer = self.core.active_producers.load(Ordering::Acquire) > 0;
        if let Ok(st) = self.core.state.try_lock() {
            if !has_live_producer {
                visit.call(&st.owner)?;
            }
            match st.outcome {
                Some(AwaitableOutcome::Done(ref v) | AwaitableOutcome::Failed(ref v)) => {
                    visit.call(v)?;
                }
                Some(AwaitableOutcome::Cancelled(ref msg)) => {
                    visit.call(msg)?;
                }
                None => {}
            }
            for (cb, ctx) in &st.callbacks {
                visit.call(cb)?;
                visit.call(ctx)?;
            }
        }
        Ok(())
    }

    fn __clear__(&self) {
        let (old, should_cancel) = {
            let mut st = self.core.state.lock().unwrap_or_else(|e| e.into_inner());
            let was_pending = st.outcome.is_none();
            let old = std::mem::take(&mut *st);
            st.outcome = Some(AwaitableOutcome::Cancelled(None));
            self.core.cancelled.store(true, Ordering::Release);
            self.core.done.store(true, Ordering::Release);
            (
                old,
                was_pending || !self.core.awaited.load(Ordering::Acquire),
            )
        };
        if should_cancel {
            self.core.trigger_cancel_action();
        } else {
            self.core.clear_cancel_action();
        }
        drop(old);
    }
}

impl Drop for TaskAwaitable {
    fn drop(&mut self) {
        if !self.core.awaited.load(Ordering::Acquire) {
            self.core.cancel_from_drop();
        }
    }
}

enum ReadyOutcome {
    Value(Py<PyAny>),
    Error(Py<PyAny>),
}

/// Awaitable that is already complete with a value or an error.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "ReadyAwaitable",
        module = "vertebra._vertebra",
        frozen,
        immutable_type,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "ReadyAwaitable",
        module = "vertebra._vertebra",
        frozen,
        immutable_type
    )
)]
pub struct ReadyAwaitable {
    outcome: Mutex<Option<ReadyOutcome>>,
}

#[pymethods]
impl ReadyAwaitable {
    fn __await__(slf: Bound<'_, Self>) -> Bound<'_, Self> {
        slf
    }

    fn __iter__(slf: Bound<'_, Self>) -> Bound<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let guard = self.outcome.lock().unwrap_or_else(|e| e.into_inner());
        match guard.as_ref() {
            Some(ReadyOutcome::Value(value)) => {
                Err(PyStopIteration::new_err((value.clone_ref(py),)))
            }
            Some(ReadyOutcome::Error(exc)) => Err(PyErr::from_value(exc.bind(py).clone())),
            None => Err(PyStopIteration::new_err(py.None())),
        }
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Ok(guard) = self.outcome.try_lock() {
            match guard.as_ref() {
                Some(ReadyOutcome::Value(value)) | Some(ReadyOutcome::Error(value)) => {
                    visit.call(value)?;
                }
                None => {}
            }
        }
        Ok(())
    }

    fn __clear__(&self) {
        let old = self
            .outcome
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        drop(old);
    }
}

/// Return an awaitable that completes with `value`.
pub fn ready_ok(py: Python<'_>, value: Py<PyAny>) -> PyResult<Py<ReadyAwaitable>> {
    new_gc_tracked(
        py,
        ReadyAwaitable {
            outcome: Mutex::new(Some(ReadyOutcome::Value(value))),
        },
    )
    .map(Bound::unbind)
}

/// Return an awaitable that raises `err` when awaited.
pub fn ready_err(py: Python<'_>, err: PyErr) -> PyResult<Py<ReadyAwaitable>> {
    let exc = err.into_value(py).into_any();
    new_gc_tracked(
        py,
        ReadyAwaitable {
            outcome: Mutex::new(Some(ReadyOutcome::Error(exc))),
        },
    )
    .map(Bound::unbind)
}
