//! Batch coroutine drivers (`drive_asgi_batch`, `drive_native_batch`) and loop callbacks.

use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use pyo3::exceptions::{PyIndexError, PyTypeError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyDict, PyTuple};

use vertebra_core::transport::BatchSnapshot;

use crate::headers::{concrete_root_path, is_parameterized_root};
use crate::request::{Request, RequestBatch};
use crate::transport::ResponseSubmitter;

use super::finalize::{
    AppExceptionContext, FlushedProtocolResponse, ProtocolFinalizer, SpecialOutcome,
    is_payload_too_large, log_app_exception, log_snapshot_exception, prepare_native_error_response,
    prepare_native_error_response_logged, prepare_native_flushed_response,
    try_submit_native_special,
};
use super::protocol::AsgiProtocol;
use super::request_task::{
    RequestTaskScope, decrement_active_request_tasks, increment_active_request_tasks,
};
use super::scope::AsgiScope;

#[derive(Clone)]
pub(crate) enum BatchTargets {
    Contiguous(Arc<BatchSnapshot>),
    Indexed(Arc<BatchSnapshot>, Vec<usize>),
    Requests(Vec<(Arc<BatchSnapshot>, usize)>),
}

impl BatchTargets {
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::Contiguous(snap) => snap.is_empty(),
            Self::Indexed(_, idxs) => idxs.is_empty(),
            Self::Requests(reqs) => reqs.is_empty(),
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Contiguous(snap) => snap.len(),
            Self::Indexed(_, idxs) => idxs.len(),
            Self::Requests(reqs) => reqs.len(),
        }
    }

    pub(crate) fn for_each(
        &self,
        mut f: impl FnMut(&Arc<BatchSnapshot>, usize) -> PyResult<()>,
    ) -> PyResult<()> {
        match self {
            Self::Contiguous(snap) => {
                for idx in 0..snap.len() {
                    f(snap, idx)?;
                }
            }
            Self::Indexed(snap, idxs) => {
                for &idx in idxs {
                    f(snap, idx)?;
                }
            }
            Self::Requests(reqs) => {
                for (snap, idx) in reqs {
                    f(snap, *idx)?;
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn collect_batch_targets(
    batch: &Bound<'_, PyAny>,
    indices: Option<Vec<usize>>,
) -> PyResult<BatchTargets> {
    if let Ok(rb) = batch.cast::<RequestBatch>() {
        let snap = Arc::clone(&rb.borrow().snapshot);
        if let Some(idxs) = indices {
            for &idx in &idxs {
                if idx >= snap.len() {
                    return Err(PyIndexError::new_err("batch index out of range"));
                }
            }
            return Ok(BatchTargets::Indexed(snap, idxs));
        }
        return Ok(BatchTargets::Contiguous(snap));
    }

    let mut pairs = Vec::with_capacity(batch.len().unwrap_or(8));
    for item in batch.try_iter()? {
        let item = item?;
        let req = item
            .cast::<Request>()
            .map_err(|_| PyTypeError::new_err("batch items must be RequestBatch or Request"))?;
        let req_ref = req.get();
        pairs.push((Arc::clone(&req_ref.batch), req_ref.index));
    }
    if let Some(idxs) = indices {
        let mut selected = Vec::with_capacity(idxs.len());
        for idx in idxs {
            let entry = pairs
                .get(idx)
                .ok_or_else(|| PyIndexError::new_err("batch index out of range"))?;
            selected.push((Arc::clone(&entry.0), entry.1));
        }
        return Ok(BatchTargets::Requests(selected));
    }
    Ok(BatchTargets::Requests(pairs))
}

static ASYNCIO_GET_RUNNING_LOOP: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static ASYNCIO_GET_RUNNING_LOOP_PUB: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static ASYNCIO_GATHER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

pub(crate) fn asyncio_get_running_loop<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
    let f = ASYNCIO_GET_RUNNING_LOOP_PUB.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        let asyncio = py.import(pyo3::intern!(py, "asyncio"))?;
        Ok(asyncio
            .getattr(pyo3::intern!(py, "get_running_loop"))?
            .unbind())
    })?;
    f.bind(py).call0()
}

pub(crate) fn asyncio_gather<'py>(py: Python<'py>) -> PyResult<&'py Bound<'py, PyAny>> {
    ASYNCIO_GATHER
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            let asyncio = py.import(pyo3::intern!(py, "asyncio"))?;
            Ok(asyncio.getattr(pyo3::intern!(py, "gather"))?.unbind())
        })
        .map(|f| f.bind(py))
}

pub(crate) fn current_running_loop(py: Python<'_>) -> Option<Bound<'_, PyAny>> {
    let get_loop = ASYNCIO_GET_RUNNING_LOOP
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            let asyncio = py.import(pyo3::intern!(py, "asyncio"))?;
            Ok(asyncio
                .getattr(pyo3::intern!(py, "_get_running_loop"))?
                .unbind())
        })
        .ok()?;
    let lp = get_loop.bind(py).call0().ok()?;
    if lp.is_none() { None } else { Some(lp) }
}

pub(crate) enum LoopExecutionMode<'py> {
    Inline {
        active_loop: Option<Bound<'py, PyAny>>,
        drive_until_complete: bool,
    },
    CrossThread(Bound<'py, PyAny>),
}

pub(crate) fn classify_loop_mode<'py>(
    py: Python<'py>,
    loop_obj: Option<&Bound<'py, PyAny>>,
) -> PyResult<LoopExecutionMode<'py>> {
    let running = current_running_loop(py);
    match loop_obj {
        None => Ok(LoopExecutionMode::Inline {
            active_loop: running,
            drive_until_complete: false,
        }),
        Some(lp) if lp.is_none() => Ok(LoopExecutionMode::Inline {
            active_loop: running,
            drive_until_complete: false,
        }),
        Some(lp) => {
            if let Some(ref cur) = running
                && cur.is(lp)
            {
                return Ok(LoopExecutionMode::Inline {
                    active_loop: Some(lp.clone()),
                    drive_until_complete: false,
                });
            }
            let is_running = lp
                .call_method0(pyo3::intern!(py, "is_running"))?
                .is_truthy()?;
            if is_running {
                Ok(LoopExecutionMode::CrossThread(lp.clone()))
            } else {
                Ok(LoopExecutionMode::Inline {
                    active_loop: Some(lp.clone()),
                    drive_until_complete: true,
                })
            }
        }
    }
}

pub(crate) struct QueuedBatchRelease<'a>(pub(crate) &'a AtomicBool);

impl Drop for QueuedBatchRelease<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.0.swap(false, Ordering::AcqRel) {
            decrement_active_request_tasks();
        }
    }
}

#[pyclass(name = "_GatherDoneCallback", frozen, immutable_type)]
struct GatherDoneCallback {
    done: Mutex<Option<Py<PyAny>>>,
    completed_inline: usize,
}

#[pymethods]
impl GatherDoneCallback {
    fn __call__(&self, py: Python<'_>, fut: &Bound<'_, PyAny>) -> PyResult<()> {
        let Some(done_py) = self
            .done
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        else {
            return Ok(());
        };
        let done = done_py.bind(py);
        if done.call_method0(pyo3::intern!(py, "done"))?.is_truthy()? {
            return Ok(());
        }
        if fut
            .call_method0(pyo3::intern!(py, "cancelled"))?
            .is_truthy()?
        {
            let _ = done.call_method0(pyo3::intern!(py, "cancel"));
            return Ok(());
        }
        match fut.call_method0(pyo3::intern!(py, "exception")) {
            Ok(exc) if !exc.is_none() => {
                let _ = done.call_method1(pyo3::intern!(py, "set_exception"), (exc,));
            }
            Ok(_) => {
                let _ =
                    done.call_method1(pyo3::intern!(py, "set_result"), (self.completed_inline,));
            }
            Err(err) => {
                let _ =
                    done.call_method1(pyo3::intern!(py, "set_exception"), (err.into_value(py),));
            }
        }
        Ok(())
    }

    fn __traverse__(
        &self,
        visit: pyo3::pyclass::PyVisit<'_>,
    ) -> Result<(), pyo3::pyclass::PyTraverseError> {
        if let Ok(guard) = self.done.try_lock() {
            visit.call(&*guard)?;
        }
        Ok(())
    }

    fn __clear__(&self) {
        let done = self
            .done
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        drop(done);
    }
}

pub(crate) fn complete_batch_future(
    py: Python<'_>,
    done: &Bound<'_, PyAny>,
    result: PyResult<(usize, Vec<Bound<'_, PyAny>>)>,
) -> PyResult<()> {
    match result {
        Err(err) => {
            if !done.call_method0(pyo3::intern!(py, "done"))?.is_truthy()? {
                done.call_method1(pyo3::intern!(py, "set_exception"), (err.into_value(py),))?;
            }
        }
        Ok((completed_inline, spawned_tasks)) => {
            if spawned_tasks.is_empty() {
                if !done.call_method0(pyo3::intern!(py, "done"))?.is_truthy()? {
                    done.call_method1(pyo3::intern!(py, "set_result"), (completed_inline,))?;
                }
            } else {
                let gather = asyncio_gather(py)?;
                let args = PyTuple::new(py, &spawned_tasks)?;
                let gathered = gather.call1(args)?;
                let cb = Py::new(
                    py,
                    GatherDoneCallback {
                        done: Mutex::new(Some(done.clone().unbind())),
                        completed_inline,
                    },
                )?;
                gathered.call_method1(pyo3::intern!(py, "add_done_callback"), (cb,))?;
            }
        }
    }
    Ok(())
}

pub(crate) fn run_callback_on_stopped_loop(
    py: Python<'_>,
    lp: &Bound<'_, PyAny>,
    done: &Bound<'_, PyAny>,
    callback: &Bound<'_, PyAny>,
) -> PyResult<usize> {
    lp.call_method1(pyo3::intern!(py, "call_soon"), (callback,))?;
    let res = lp.call_method1(pyo3::intern!(py, "run_until_complete"), (done,))?;
    res.extract::<usize>()
}

struct AsgiBatchLoopState {
    app: Py<PyAny>,
    loop_obj: Py<PyAny>,
    lifespan_state: Option<Py<PyDict>>,
    done: Option<Py<PyAny>>,
}

#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "_AsgiBatchLoopCallback", frozen, freelist = 64, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "_AsgiBatchLoopCallback", frozen, immutable_type)
)]
struct AsgiBatchLoopCallback {
    targets: BatchTargets,
    root_path: Arc<str>,
    state: Mutex<Option<AsgiBatchLoopState>>,
    pending_count: AtomicBool,
}

impl Drop for AsgiBatchLoopCallback {
    fn drop(&mut self) {
        if self.pending_count.swap(false, Ordering::AcqRel) {
            decrement_active_request_tasks();
        }
    }
}

#[pymethods]
impl AsgiBatchLoopCallback {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        let _release = QueuedBatchRelease(&self.pending_count);
        let Some(st) = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        else {
            return Ok(());
        };
        let collect_spawned = st.done.is_some();
        let res = drive_asgi_targets_inline(
            py,
            st.app.bind(py),
            &self.targets,
            Some(st.loop_obj.bind(py)),
            collect_spawned,
            &self.root_path,
            st.lifespan_state.as_ref().map(|d| d.bind(py)),
        );
        if let Some(ref done) = st.done {
            return complete_batch_future(py, done.bind(py), res);
        }
        let _ = res?;
        Ok(())
    }

    fn __traverse__(
        &self,
        visit: pyo3::pyclass::PyVisit<'_>,
    ) -> Result<(), pyo3::pyclass::PyTraverseError> {
        if let Ok(guard) = self.state.try_lock()
            && let Some(ref st) = *guard
        {
            visit.call(&st.app)?;
            visit.call(&st.loop_obj)?;
            visit.call(&st.lifespan_state)?;
            visit.call(&st.done)?;
        }
        Ok(())
    }

    fn __clear__(&self) {
        let st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        drop(st);
    }
}

pub(crate) fn copy_current_context(py: Python<'_>) -> PyResult<Py<PyAny>> {
    // SAFETY: Python is attached (`py`); `PyContext_CopyCurrent` returns a new strong
    // reference to a copied `contextvars.Context`, or NULL with an exception set.
    let ptr = unsafe { ffi::PyContext_CopyCurrent() };
    // SAFETY: `ptr` is either NULL (converted to `PyErr`) or a freshly owned `PyObject*`.
    unsafe { Bound::from_owned_ptr_or_err(py, ptr) }.map(Bound::unbind)
}

static ASGI_RECEIVE_DESCR: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

#[inline]
fn bind_asgi_receive<'py>(
    py: Python<'py>,
    proto_bound: &Bound<'py, AsgiProtocol>,
) -> PyResult<Bound<'py, PyAny>> {
    let descr = ASGI_RECEIVE_DESCR.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        Ok(py
            .get_type::<AsgiProtocol>()
            .getattr(pyo3::intern!(py, "receive"))?
            .unbind())
    })?;
    let descr_ptr = descr.as_ptr();
    // SAFETY: Python is attached (`py`), `descr_ptr` is a valid CPython descriptor on
    // `AsgiProtocol`, and `proto_bound` is a valid instance of `AsgiProtocol`.
    unsafe {
        let get_fn = (*ffi::Py_TYPE(descr_ptr)).tp_descr_get;
        if let Some(getter) = get_fn {
            let bound_ptr = getter(
                descr_ptr,
                proto_bound.as_ptr(),
                ffi::Py_TYPE(proto_bound.as_ptr()).cast(),
            );
            return Bound::from_owned_ptr_or_err(py, bound_ptr);
        }
    }
    proto_bound.getattr(pyo3::intern!(py, "receive"))
}

/// RAII guard calling `PyContext_Enter` on construction and `PyContext_Exit` on drop.
pub(crate) struct ContextEnterGuard<'py, 'ctx> {
    py: Python<'py>,
    ctx: &'ctx Py<PyAny>,
}

impl<'py, 'ctx> ContextEnterGuard<'py, 'ctx> {
    #[inline]
    pub(crate) fn enter(py: Python<'py>, ctx: &'ctx Py<PyAny>) -> PyResult<Self> {
        // SAFETY: Python is attached (`py`) and `ctx` is a valid `contextvars.Context`.
        if unsafe { ffi::PyContext_Enter(ctx.as_ptr()) } != 0 {
            return Err(PyErr::fetch(py));
        }
        Ok(Self { py, ctx })
    }
}

impl Drop for ContextEnterGuard<'_, '_> {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: Python is attached (`self.py`); `PyErr_Occurred` returns a borrowed pointer or NULL.
        let primary = if unsafe { ffi::PyErr_Occurred() }.is_null() {
            None
        } else {
            PyErr::take(self.py)
        };
        // SAFETY: Python is attached (`self.py`) and `enter` succeeded for `self.ctx`.
        if unsafe { ffi::PyContext_Exit(self.ctx.as_ptr()) } != 0 {
            let exit_err = PyErr::take(self.py);
            if primary.is_none()
                && let Some(err) = exit_err
            {
                err.write_unraisable(self.py, Some(self.ctx.bind(self.py)));
            }
        }
        if let Some(err) = primary {
            err.restore(self.py);
        }
    }
}

pub(crate) enum CoroStep<'py> {
    Return(Bound<'py, PyAny>),
    Error(PyErr),
    Yielded(Py<PyAny>),
}

pub(crate) fn step_coro_once<'py>(py: Python<'py>, coro: &Bound<'py, PyAny>) -> CoroStep<'py> {
    let mut yielded: *mut ffi::PyObject = std::ptr::null_mut();
    // SAFETY: GIL is attached (`py`); `coro.as_ptr()` and `Py_None()` stay borrowed for
    // `PyIter_Send`, which writes a fresh owned `PyObject*` into `yielded` on `PYGEN_NEXT`/`PYGEN_RETURN`.
    match unsafe { ffi::PyIter_Send(coro.as_ptr(), ffi::Py_None(), &mut yielded) } {
        ffi::PySendResult::PYGEN_RETURN => {
            let ret = if yielded.is_null() {
                py.None().into_bound(py)
            } else {
                // SAFETY: `PYGEN_RETURN` with non-null `yielded` transfers a freshly owned `PyObject*`.
                unsafe { Bound::from_owned_ptr(py, yielded) }
            };
            CoroStep::Return(ret)
        }
        ffi::PySendResult::PYGEN_ERROR => CoroStep::Error(PyErr::fetch(py)),
        ffi::PySendResult::PYGEN_NEXT => {
            // SAFETY: `PYGEN_NEXT` guarantees `yielded` is a non-null freshly owned `PyObject*`.
            CoroStep::Yielded(unsafe { Bound::from_owned_ptr(py, yielded) }.unbind())
        }
    }
}

pub(crate) fn resolve_inline_loop<'py>(
    py: Python<'py>,
    active_loop: Option<&Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    match active_loop {
        Some(l) => Ok(l.clone()),
        None => asyncio_get_running_loop(py),
    }
}

fn drive_asgi_targets_inline<'py>(
    py: Python<'py>,
    app: &Bound<'py, PyAny>,
    targets: &BatchTargets,
    active_loop: Option<&Bound<'py, PyAny>>,
    collect_spawned: bool,
    root_path: &Arc<str>,
    lifespan_state: Option<&Bound<'py, PyDict>>,
) -> PyResult<(usize, Vec<Bound<'py, PyAny>>)> {
    if targets.is_empty() {
        return Ok((0, Vec::new()));
    }

    let shared_root = (!is_parameterized_root(root_path)).then(|| Arc::clone(root_path));
    let shared_lifespan: Option<Py<PyDict>> = lifespan_state
        .filter(|d| !d.is_empty())
        .map(|d| d.clone().unbind());
    let loop_py_opt = active_loop.map(|l| l.clone().unbind());
    let mut ready_responses: Vec<FlushedProtocolResponse> = Vec::with_capacity(targets.len());
    let mut spawned_tasks: Vec<Bound<'py, PyAny>> = Vec::new();
    let mut completed_inline = 0usize;
    let mut tasks = RequestTaskScope::new(active_loop, "ASGI");

    targets.for_each(|snap, idx| {
        let root = match &shared_root {
            Some(root) => Arc::clone(root),
            None => Arc::from(concrete_root_path(snap.path(idx), root_path)),
        };
        let mut scope = AsgiScope::new_with_shared_root(Arc::clone(snap), idx, root);
        if let Some(ref ls) = shared_lifespan {
            scope.set_lifespan_state(ls.clone_ref(py));
        }
        let scope_py = crate::request::new_gc_tracked(py, scope)?.unbind();
        let proto = AsgiProtocol::from_batch(
            Arc::clone(snap),
            idx,
            loop_py_opt.as_ref().map(|l| l.clone_ref(py)),
        );
        let proto_py = crate::request::new_gc_tracked(py, proto)?.unbind();
        let proto_bound = proto_py.bind(py);
        let receive_fn = bind_asgi_receive(py, proto_bound)?;

        let ctx = copy_current_context(py)?;
        let ctx_guard = ContextEnterGuard::enter(py, &ctx)?;
        tasks.begin(py, &ctx)?;

        let coro = match app.call1((scope_py.bind(py), receive_fn, proto_bound)) {
            Ok(c) => {
                tasks.set_coro(py, &c);
                c
            }
            Err(err) => {
                tasks.finish_error(py, &err)?;
                if !is_payload_too_large(py, &err) {
                    log_snapshot_exception(py, "ASGI", &err, snap, idx);
                }
                if let Some(err_resp) = proto_bound.get().take_error_for_batch(py, &err) {
                    ready_responses.push(err_resp);
                }
                completed_inline += 1;
                return Ok(());
            }
        };

        let step = step_coro_once(py, &coro);
        match &step {
            CoroStep::Yielded(_) => {}
            CoroStep::Error(err) => tasks.finish_error(py, err)?,
            CoroStep::Return(_) => tasks.finish(py)?,
        }
        match step {
            CoroStep::Return(_) => {
                if let Some(resp) = proto_bound.get().take_completed_for_batch(py, true)? {
                    ready_responses.push(resp);
                }
                completed_inline += 1;
            }
            CoroStep::Error(err) => {
                if !is_payload_too_large(py, &err) {
                    log_snapshot_exception(py, "ASGI", &err, snap, idx);
                }
                if let Some(err_resp) = proto_bound.get().take_error_for_batch(py, &err) {
                    ready_responses.push(err_resp);
                }
                completed_inline += 1;
            }
            CoroStep::Yielded(first_yielded) => {
                if let Some(resp) = proto_bound.get().take_completed_for_batch(py, false)? {
                    ready_responses.push(resp);
                }
                drop(ctx_guard);
                let task = tasks.suspend(
                    py,
                    coro.unbind(),
                    first_yielded,
                    ProtocolFinalizer::Asgi(proto_py),
                    ctx,
                )?;
                if collect_spawned {
                    spawned_tasks.push(task);
                }
            }
        }
        Ok(())
    })?;

    drop(tasks);
    if !ready_responses.is_empty() {
        ResponseSubmitter::submit_batch_flushed(py, ready_responses)?;
    }

    Ok((completed_inline, spawned_tasks))
}

/// Drive a batch of ASGI 3.0 HTTP requests using C-API `PyIter_Send` single-step execution.
#[pyfunction]
#[pyo3(
    name = "drive_asgi_batch",
    signature = (app, batch, *, loop_obj=None, root_path="", lifespan_state=None, indices=None, is_current_loop=false)
)]
#[allow(
    clippy::too_many_arguments,
    reason = "PyO3 signature exposes flat keyword-only hot-path arguments without wrapper allocation"
)]
pub fn drive_asgi_batch(
    py: Python<'_>,
    app: &Bound<'_, PyAny>,
    batch: &Bound<'_, PyAny>,
    loop_obj: Option<&Bound<'_, PyAny>>,
    root_path: &str,
    lifespan_state: Option<&Bound<'_, PyDict>>,
    indices: Option<Vec<usize>>,
    is_current_loop: bool,
) -> PyResult<usize> {
    let targets = collect_batch_targets(batch, indices)?;
    if targets.is_empty() {
        return Ok(0);
    }

    let trimmed_root = root_path.trim_end_matches('/');
    let shared_root_path: Arc<str> = if trimmed_root.is_empty() {
        crate::asgi::scope::empty_root_path()
    } else {
        Arc::from(trimmed_root)
    };
    if is_current_loop
        && let Some(lp) = loop_obj
        && !lp.is_none()
    {
        let (completed, _) = drive_asgi_targets_inline(
            py,
            app,
            &targets,
            Some(lp),
            false,
            &shared_root_path,
            lifespan_state,
        )?;
        return Ok(completed);
    }

    match classify_loop_mode(py, loop_obj)? {
        LoopExecutionMode::Inline {
            active_loop: Some(lp),
            drive_until_complete: true,
        } => {
            let done = lp.call_method0(pyo3::intern!(py, "create_future"))?;
            let cb = crate::request::new_gc_tracked(
                py,
                AsgiBatchLoopCallback {
                    targets,
                    root_path: shared_root_path,
                    state: Mutex::new(Some(AsgiBatchLoopState {
                        app: app.clone().unbind(),
                        loop_obj: lp.clone().unbind(),
                        lifespan_state: lifespan_state.map(|d| d.clone().unbind()),
                        done: Some(done.clone().unbind()),
                    })),
                    pending_count: AtomicBool::new(false),
                },
            )?;
            run_callback_on_stopped_loop(py, &lp, &done, cb.as_any())
        }
        LoopExecutionMode::Inline { active_loop, .. } => {
            let (completed, _) = drive_asgi_targets_inline(
                py,
                app,
                &targets,
                active_loop.as_ref(),
                false,
                &shared_root_path,
                lifespan_state,
            )?;
            Ok(completed)
        }
        LoopExecutionMode::CrossThread(lp) => {
            increment_active_request_tasks();
            let cb = crate::request::new_gc_tracked(
                py,
                AsgiBatchLoopCallback {
                    targets,
                    root_path: shared_root_path,
                    state: Mutex::new(Some(AsgiBatchLoopState {
                        app: app.clone().unbind(),
                        loop_obj: lp.clone().unbind(),
                        lifespan_state: lifespan_state.map(|d| d.clone().unbind()),
                        done: None,
                    })),
                    pending_count: AtomicBool::new(true),
                },
            )?
            .unbind();
            lp.call_method1(pyo3::intern!(py, "call_soon_threadsafe"), (cb,))?;
            Ok(0)
        }
    }
}

struct BatchLoopState {
    items: Py<PyAny>,
    loop_obj: Py<PyAny>,
    done: Option<Py<PyAny>>,
}

#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "_BatchLoopCallback", frozen, freelist = 64, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "_BatchLoopCallback", frozen, immutable_type)
)]
struct BatchLoopCallback {
    state: Mutex<Option<BatchLoopState>>,
    pending_count: AtomicBool,
}

impl Drop for BatchLoopCallback {
    fn drop(&mut self) {
        if self.pending_count.swap(false, Ordering::AcqRel) {
            decrement_active_request_tasks();
        }
    }
}

#[pymethods]
impl BatchLoopCallback {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        let _release = QueuedBatchRelease(&self.pending_count);
        let Some(st) = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        else {
            return Ok(());
        };
        let collect_spawned = st.done.is_some();
        let res = drive_native_items_inline(
            py,
            st.items.bind(py),
            Some(st.loop_obj.bind(py)),
            collect_spawned,
        );
        if let Some(ref done) = st.done {
            return complete_batch_future(py, done.bind(py), res);
        }
        let _ = res?;
        Ok(())
    }

    fn __traverse__(
        &self,
        visit: pyo3::pyclass::PyVisit<'_>,
    ) -> Result<(), pyo3::pyclass::PyTraverseError> {
        if let Ok(guard) = self.state.try_lock()
            && let Some(ref st) = *guard
        {
            visit.call(&st.items)?;
            visit.call(&st.loop_obj)?;
            visit.call(&st.done)?;
        }
        Ok(())
    }

    fn __clear__(&self) {
        let st = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        drop(st);
    }
}

#[inline]
fn handle_inline_native_error(
    py: Python<'_>,
    request_id: u64,
    err: &PyErr,
    req_opt: Option<&Bound<'_, Request>>,
) -> FlushedProtocolResponse {
    if let Some(req_bound) = req_opt {
        let req = req_bound.get();
        let method = req.batch.method(req.index);
        let path = req.batch.path(req.index);
        prepare_native_error_response_logged(py, request_id, err, method, path)
    } else {
        log_app_exception(
            py,
            "Native",
            err,
            AppExceptionContext {
                request_id: Some(request_id),
                ..AppExceptionContext::default()
            },
        );
        prepare_native_error_response(py, request_id, err)
    }
}

#[inline]
fn extract_request_meta(
    req_opt: Option<&Bound<'_, Request>>,
) -> Option<(Cow<'static, str>, String)> {
    req_opt.map(|rb| {
        let r = rb.get();
        (
            r.batch.method_cow(r.index),
            r.batch.path(r.index).to_owned(),
        )
    })
}

fn drive_native_items_inline<'py>(
    py: Python<'py>,
    items: &Bound<'py, PyAny>,
    active_loop: Option<&Bound<'py, PyAny>>,
    collect_spawned: bool,
) -> PyResult<(usize, Vec<Bound<'py, PyAny>>)> {
    let cap = items.len().unwrap_or(8);
    if cap == 0 {
        return Ok((0, Vec::new()));
    }
    let mut ready_responses: Vec<FlushedProtocolResponse> = Vec::with_capacity(cap);
    let mut spawned_tasks: Vec<Bound<'py, PyAny>> = Vec::new();
    let mut completed_inline = 0usize;
    let mut tasks = RequestTaskScope::new(active_loop, "Native");

    for entry in items.try_iter()? {
        let entry = entry?;
        let tup = entry.cast::<PyTuple>()?;
        if tup.len() < 2 || tup.len() > 6 {
            return Err(PyTypeError::new_err(
                "drive_native_batch items must be (request_id, coro[, status_code[, request[, raw_header[, content_type]]]]) tuples",
            ));
        }
        let request_id = tup.get_item(0)?.extract::<u64>()?;
        let coro = tup.get_item(1)?;
        let default_status = if tup.len() >= 3 {
            tup.get_item(2)?.extract::<u16>().unwrap_or(200)
        } else {
            200
        };
        let req_item = if tup.len() >= 4 {
            Some(tup.get_item(3)?)
        } else {
            None
        };
        let req_opt: Option<&Bound<'_, Request>> = req_item
            .as_ref()
            .and_then(|item| item.cast::<Request>().ok());
        let raw_header_item = if tup.len() >= 5 {
            let item = tup.get_item(4)?;
            if item.is_none() {
                None
            } else {
                Some(item.cast_into::<PyBytes>().map_err(|_| {
                    PyTypeError::new_err("drive_native_batch raw_header must be bytes or None")
                })?)
            }
        } else {
            None
        };
        let content_type_item = if tup.len() >= 6 {
            let item = tup.get_item(5)?;
            if item.is_none() { None } else { Some(item) }
        } else {
            None
        };

        let ctx = copy_current_context(py)?;
        let ctx_guard = ContextEnterGuard::enter(py, &ctx)?;
        tasks.begin_with_coro(py, &ctx, &coro)?;
        let step = step_coro_once(py, &coro);
        match &step {
            CoroStep::Yielded(_) => {}
            CoroStep::Error(err) => tasks.finish_error(py, err)?,
            CoroStep::Return(_) => tasks.finish(py)?,
        }

        match step {
            CoroStep::Return(ret_bound) => {
                let special_meta = req_opt.map(|rb| {
                    let r = rb.get();
                    (r.batch.method(r.index), r.batch.path(r.index))
                });
                match try_submit_native_special(
                    py,
                    request_id,
                    default_status,
                    &ret_bound,
                    special_meta,
                ) {
                    Ok(SpecialOutcome::SubmittedInline) => {
                        completed_inline += 1;
                    }
                    Ok(SpecialOutcome::StreamCoro(stream_coro)) => {
                        let req_meta = extract_request_meta(req_opt);
                        tasks.begin_with_coro(py, &ctx, &stream_coro)?;
                        let stream_step = step_coro_once(py, &stream_coro);
                        match &stream_step {
                            CoroStep::Yielded(_) => {}
                            CoroStep::Error(err) => tasks.finish_error(py, err)?,
                            CoroStep::Return(_) => tasks.finish(py)?,
                        }
                        match stream_step {
                            CoroStep::Return(_) => {
                                completed_inline += 1;
                            }
                            CoroStep::Error(err) => {
                                let (method, path) =
                                    req_meta.as_ref().map_or((None, None), |(m, p)| {
                                        (Some(m.as_ref()), Some(p.as_str()))
                                    });
                                log_app_exception(
                                    py,
                                    "ResponseStream",
                                    &err,
                                    AppExceptionContext {
                                        method,
                                        path,
                                        request_id: Some(request_id),
                                    },
                                );
                                completed_inline += 1;
                            }
                            CoroStep::Yielded(first_yielded) => {
                                let (method, path) = match req_meta {
                                    Some((m, p)) => (Some(m), Some(p)),
                                    None => (None, None),
                                };
                                let lp = resolve_inline_loop(py, active_loop)?;
                                drop(ctx_guard);
                                let task = tasks.suspend(
                                    py,
                                    stream_coro.unbind(),
                                    first_yielded,
                                    ProtocolFinalizer::StreamDone {
                                        request_id: Some(request_id),
                                        method,
                                        path,
                                    },
                                    ctx,
                                )?;
                                if crate::transport::shm_transport_initialized()
                                    && crate::transport::closed_streams::register_async_stream(
                                        py,
                                        request_id,
                                        &lp,
                                        Some(&task),
                                    )
                                    .is_err()
                                {
                                    let _ = task.call_method0(pyo3::intern!(py, "cancel"));
                                }
                                if collect_spawned {
                                    spawned_tasks.push(task);
                                }
                            }
                        }
                    }
                    Ok(SpecialOutcome::NotSpecial) => {
                        match prepare_native_flushed_response(
                            py,
                            request_id,
                            default_status,
                            &ret_bound,
                            raw_header_item.as_ref(),
                            content_type_item.as_ref(),
                        ) {
                            Ok(flushed) => ready_responses.push(flushed),
                            Err(err) => {
                                ready_responses.push(handle_inline_native_error(
                                    py, request_id, &err, req_opt,
                                ));
                            }
                        }
                        completed_inline += 1;
                    }
                    Err(err) => {
                        ready_responses
                            .push(handle_inline_native_error(py, request_id, &err, req_opt));
                        completed_inline += 1;
                    }
                }
            }
            CoroStep::Error(err) => {
                ready_responses.push(handle_inline_native_error(py, request_id, &err, req_opt));
                completed_inline += 1;
            }
            CoroStep::Yielded(first_yielded) => {
                let error_meta = extract_request_meta(req_opt);
                drop(ctx_guard);
                let task = tasks.suspend(
                    py,
                    coro.unbind(),
                    first_yielded,
                    ProtocolFinalizer::Native {
                        request_id,
                        default_status,
                        error_meta,
                        raw_header: raw_header_item.map(Bound::unbind),
                        content_type: content_type_item.map(Bound::unbind),
                    },
                    ctx,
                )?;
                if collect_spawned {
                    spawned_tasks.push(task);
                }
            }
        }
    }

    drop(tasks);
    if !ready_responses.is_empty() {
        ResponseSubmitter::submit_batch_flushed(py, ready_responses)?;
    }

    Ok((completed_inline, spawned_tasks))
}

/// Step a batch of native `async def` handler coroutines in C via `PyIter_Send`.
#[pyfunction]
#[pyo3(name = "drive_native_batch", signature = (items, *, loop_obj=None, is_current_loop=false))]
pub fn drive_native_batch(
    py: Python<'_>,
    items: &Bound<'_, PyAny>,
    loop_obj: Option<&Bound<'_, PyAny>>,
    is_current_loop: bool,
) -> PyResult<usize> {
    if matches!(items.len(), Ok(0)) {
        return Ok(0);
    }
    if is_current_loop
        && let Some(lp) = loop_obj
        && !lp.is_none()
    {
        let (completed, _) = drive_native_items_inline(py, items, Some(lp), false)?;
        return Ok(completed);
    }
    match classify_loop_mode(py, loop_obj)? {
        LoopExecutionMode::Inline {
            active_loop: Some(lp),
            drive_until_complete: true,
        } => {
            let done = lp.call_method0(pyo3::intern!(py, "create_future"))?;
            let cb = crate::request::new_gc_tracked(
                py,
                BatchLoopCallback {
                    state: Mutex::new(Some(BatchLoopState {
                        items: items.clone().unbind(),
                        loop_obj: lp.clone().unbind(),
                        done: Some(done.clone().unbind()),
                    })),
                    pending_count: AtomicBool::new(false),
                },
            )?;
            run_callback_on_stopped_loop(py, &lp, &done, cb.as_any())
        }
        LoopExecutionMode::Inline { active_loop, .. } => {
            let (completed, _) = drive_native_items_inline(py, items, active_loop.as_ref(), false)?;
            Ok(completed)
        }
        LoopExecutionMode::CrossThread(lp) => {
            increment_active_request_tasks();
            let cb = crate::request::new_gc_tracked(
                py,
                BatchLoopCallback {
                    state: Mutex::new(Some(BatchLoopState {
                        items: items.clone().unbind(),
                        loop_obj: lp.clone().unbind(),
                        done: None,
                    })),
                    pending_count: AtomicBool::new(true),
                },
            )?
            .unbind();
            lp.call_method1(pyo3::intern!(py, "call_soon_threadsafe"), (cb,))?;
            Ok(0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_loop_callbacks_freelist_tracks_and_collects_cycles() {
        Python::attach(|py| {
            let gc = py.import("gc").unwrap();
            let weakref = py.import("weakref").unwrap();
            let snap =
                crate::request::SyntheticRequest::build("GET", "/", None, b"", b"", 1, 1, "1.1");
            let root: Arc<str> = Arc::from("");

            for _ in 0..72 {
                let d = PyDict::new(py).into_any().unbind();
                let cb = crate::request::new_gc_tracked(
                    py,
                    AsgiBatchLoopCallback {
                        targets: BatchTargets::Contiguous(Arc::clone(&snap)),
                        root_path: Arc::clone(&root),
                        state: Mutex::new(Some(AsgiBatchLoopState {
                            app: d.clone_ref(py),
                            loop_obj: d.clone_ref(py),
                            lifespan_state: None,
                            done: None,
                        })),
                        pending_count: AtomicBool::new(false),
                    },
                )
                .unwrap();
                drop(cb);

                let bcb = crate::request::new_gc_tracked(
                    py,
                    BatchLoopCallback {
                        state: Mutex::new(Some(BatchLoopState {
                            items: d.clone_ref(py),
                            loop_obj: d,
                            done: None,
                        })),
                        pending_count: AtomicBool::new(false),
                    },
                )
                .unwrap();
                drop(bcb);
            }

            let mut refs = Vec::new();
            let holder_cls = py.eval(c"type('Holder', (), {})", None, None).unwrap();
            for _ in 0..72 {
                let holder = holder_cls.call0().unwrap();
                let cb = crate::request::new_gc_tracked(
                    py,
                    AsgiBatchLoopCallback {
                        targets: BatchTargets::Contiguous(Arc::clone(&snap)),
                        root_path: Arc::clone(&root),
                        state: Mutex::new(Some(AsgiBatchLoopState {
                            app: holder.clone().unbind(),
                            loop_obj: holder.clone().unbind(),
                            lifespan_state: None,
                            done: None,
                        })),
                        pending_count: AtomicBool::new(false),
                    },
                )
                .unwrap();
                assert!(
                    gc.call_method1("is_tracked", (&cb,))
                        .unwrap()
                        .is_truthy()
                        .unwrap()
                );
                holder.setattr("cb", &cb).unwrap();
                refs.push(weakref.call_method1("ref", (&holder,)).unwrap().unbind());
                drop(cb);
                drop(holder);

                let holder2 = holder_cls.call0().unwrap();
                let bcb = crate::request::new_gc_tracked(
                    py,
                    BatchLoopCallback {
                        state: Mutex::new(Some(BatchLoopState {
                            items: holder2.clone().unbind(),
                            loop_obj: holder2.clone().unbind(),
                            done: None,
                        })),
                        pending_count: AtomicBool::new(false),
                    },
                )
                .unwrap();
                assert!(
                    gc.call_method1("is_tracked", (&bcb,))
                        .unwrap()
                        .is_truthy()
                        .unwrap()
                );
                holder2.setattr("cb", &bcb).unwrap();
                refs.push(weakref.call_method1("ref", (&holder2,)).unwrap().unbind());
                drop(bcb);
                drop(holder2);
            }

            gc.call_method0("collect").unwrap();
            for wr in refs {
                assert!(
                    wr.bind(py).call0().unwrap().is_none(),
                    "callback cycle leaked"
                );
            }
        });
    }
}
