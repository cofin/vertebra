//! Shared PyO3 Tokio completion bridge for Vertebra native extensions.
//!
//! Each native extension crate (`vertebra._vertebra`, `vertebra.storage._native`,
//! `vertebra.db.adapters.bigquery._native`, `vertebra.db.adapters.spanner._native`, and future wheels) compiles its own copy
//! of this module with an extension-specific `attr_name` (such as
//! `"_vertebra_core_completion_drainer"` or `"_vertebra_storage_drainer"`) so multiple
//! `.so` extensions attach independent [`AsyncCompletionQueue`] drainers to the same
//! Python `asyncio` event loop without `PyTypeObject` cast collisions.

mod awaitable;
mod drainer;
mod runtime;
#[cfg(test)]
mod tests;

use std::any::Any;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::task::{Context, Poll};

use pyo3::exceptions::PyRuntimeError;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyType;
#[cfg(test)]
use pyo3::types::PyWeakrefReference;

#[cfg(test)]
use awaitable::AwaitableOutcome;
use awaitable::{AwaitableCore, CancelAction, ProducerToken};
use drainer::{CompletionRing, ensure_completion_ring};
#[cfg(test)]
use runtime::{
    EMBEDDED_RUNTIME_HANDLE, format_runtime_thread_name, resolve_max_blocking_threads,
    resolve_runtime_worker_threads,
};

pub use awaitable::{
    CompletedTask, ManualTaskCompletion, OutcomeProducer, ReadyAwaitable, TaskAwaitIter,
    TaskAwaitable, TaskHandle, create_manual_task_awaitable, ensure_gc_tracked, new_gc_tracked,
    ready_err, ready_ok,
};
pub use drainer::CompletionDrainer;
pub use runtime::{
    RuntimeConfig, block_on_runtime, configure_runtime, runtime_handle, set_embedded_runtime_handle,
};

static GET_RUNNING_LOOP: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static COPY_CONTEXT: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static CANCELLED_ERROR: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static INVALID_STATE_ERROR: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static REQUEST_TASK_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();

fn get_running_loop<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
    let getter = GET_RUNNING_LOOP.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        Ok(py
            .import(intern!(py, "asyncio"))?
            .getattr(intern!(py, "get_running_loop"))?
            .unbind())
    })?;
    getter.bind(py).call0()
}

fn copy_current_context(py: Python<'_>) -> PyResult<Py<PyAny>> {
    let copier = COPY_CONTEXT.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        Ok(py
            .import(intern!(py, "contextvars"))?
            .getattr(intern!(py, "copy_context"))?
            .unbind())
    })?;
    Ok(copier.bind(py).call0()?.unbind())
}

fn make_cancelled_error(py: Python<'_>, msg: Option<&Py<PyAny>>) -> PyErr {
    let cls = match CANCELLED_ERROR.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        Ok(py
            .import(intern!(py, "asyncio.exceptions"))?
            .getattr(intern!(py, "CancelledError"))?
            .unbind())
    }) {
        Ok(cls) => cls.bind(py),
        Err(err) => return err,
    };
    let exc = match msg {
        Some(m) if !m.is_none(py) => cls.call1((m.bind(py),)),
        _ => cls.call0(),
    };
    match exc {
        Ok(val) => PyErr::from_value(val),
        Err(err) => err,
    }
}

fn make_invalid_state_error(py: Python<'_>, message: &str) -> PyErr {
    let cls = match INVALID_STATE_ERROR.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        Ok(py
            .import(intern!(py, "asyncio.exceptions"))?
            .getattr(intern!(py, "InvalidStateError"))?
            .unbind())
    }) {
        Ok(cls) => cls.bind(py),
        Err(err) => return err,
    };
    match cls.call1((message,)) {
        Ok(val) => PyErr::from_value(val),
        Err(err) => err,
    }
}

fn is_request_task(py: Python<'_>, cb: &Bound<'_, PyAny>) -> bool {
    if let Some(ty) = REQUEST_TASK_TYPE.get(py) {
        return cb.get_type().is(ty.bind(py));
    }
    // Fast C-string type-name check avoids probing sys.modules on standalone DB/storage wheels.
    let tp_ptr = unsafe { pyo3::ffi::Py_TYPE(cb.as_ptr()) };
    let tp_name = unsafe { (*tp_ptr).tp_name };
    if tp_name.is_null() {
        return false;
    }
    let name_bytes = unsafe { std::ffi::CStr::from_ptr(tp_name).to_bytes() };
    if !name_bytes.ends_with(b"RequestTask") {
        return false;
    }
    if let Ok(sys) = py.import(intern!(py, "sys"))
        && let Ok(modules) = sys.getattr(intern!(py, "modules"))
        && let Ok(core_mod) = modules.get_item(intern!(py, "vertebra._vertebra"))
        && let Ok(attr) = core_mod.getattr(intern!(py, "RequestTask"))
        && let Ok(ty) = attr.cast_into::<PyType>()
    {
        let matched = cb.get_type().is(&ty);
        let _ = REQUEST_TASK_TYPE.set(py, ty.unbind());
        return matched;
    }
    false
}

struct CatchUnwindFuture<F>(F);

impl<F: Future> Future for CatchUnwindFuture<F> {
    type Output = Result<F::Output, Box<dyn Any + Send>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `CatchUnwindFuture` only projects a structural pin to its single field `0`.
        let inner = unsafe { self.map_unchecked_mut(|s| &mut s.0) };
        match catch_unwind(AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(Poll::Ready(val)) => Poll::Ready(Ok(val)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        format!("Rust task panicked: {text}")
    } else if let Some(text) = payload.downcast_ref::<String>() {
        format!("Rust task panicked: {text}")
    } else {
        "Rust task panicked".to_string()
    }
}

fn make_task_panic_err(py: Python<'_>, message: String) -> PyErr {
    if let Ok(core_mod) = py.import("vertebra._vertebra")
        && let Ok(exc_attr) = core_mod.getattr("TaskPanicError")
        && let Ok(exc_ty) = exc_attr.cast_into::<PyType>()
    {
        return PyErr::from_type(exc_ty, (message,));
    }
    PyRuntimeError::new_err(message)
}

type BoxedCancelCallback = Box<dyn FnOnce() + Send + 'static>;

struct PendingCompletion {
    ring: Arc<CompletionRing>,
    core: Arc<AwaitableCore>,
    producer: ProducerToken,
}

impl PendingCompletion {
    fn new(py: Python<'_>, attr_name: &'static str) -> PyResult<Self> {
        let loop_obj = get_running_loop(py)?;
        let ring = ensure_completion_ring(py, &loop_obj, attr_name)?;
        let core = AwaitableCore::new(loop_obj.unbind(), std::thread::current().id());
        let producer = ProducerToken::acquire(&core);
        Ok(Self {
            ring,
            core,
            producer,
        })
    }

    fn spawn_abortable(
        self,
        spawn: impl FnOnce(Self) -> tokio::task::JoinHandle<()>,
    ) -> TaskAwaitable {
        let core_for_await = Arc::clone(&self.core);
        let worker = spawn(self);
        core_for_await.set_cancel_action(CancelAction::Abort(worker.abort_handle()));
        TaskAwaitable {
            core: core_for_await,
            blocking: AtomicBool::new(false),
            log_traceback: AtomicBool::new(false),
        }
    }

    fn with_cancel<'py>(
        &self,
        py: Python<'py>,
        on_cancel: impl FnOnce() + Send + 'static,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.core
            .set_cancel_action(CancelAction::Custom(Box::new(on_cancel)));
        Bound::new(
            py,
            TaskAwaitable {
                core: Arc::clone(&self.core),
                blocking: AtomicBool::new(false),
                log_traceback: AtomicBool::new(false),
            },
        )
    }

    fn finish<T, E>(
        self,
        outcome: std::thread::Result<Result<T, E>>,
        map_ok: impl for<'py> FnOnce(Python<'py>, &TaskHandle, T) -> PyResult<Py<PyAny>>
        + Send
        + 'static,
        map_err: impl FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
    ) where
        T: Send + 'static,
        E: Send + 'static,
    {
        if self.core.is_cancelled() {
            return;
        }
        let produce: OutcomeProducer = match outcome {
            Ok(Ok(value)) => Box::new(move |py, handle| map_ok(py, handle, value)),
            Ok(Err(err)) => Box::new(move |py, _| Err(map_err(py, err))),
            Err(payload) => {
                let message = panic_message(payload);
                Box::new(move |py, _| Err(make_task_panic_err(py, message)))
            }
        };
        if self.ring.completion.push(CompletedTask {
            core: self.core,
            produce,
            _producer: Some(self.producer),
        }) {
            self.ring.signal_fallback();
        }
    }
}

/// Spawn a background Tokio task and resolve its [`TaskAwaitable`] via an `attr_name`-keyed
/// [`AsyncCompletionQueue`] drainer attached to the running event loop, passing a [`TaskHandle`]
/// to `map_ok` so mappers can gate side effects on owning-loop cancellation.
pub fn spawn_rust_task_with_attr_and_future<F, T, E, M, EMap>(
    py: Python<'_>,
    fut: F,
    map_ok: M,
    map_err: EMap,
    attr_name: &'static str,
) -> PyResult<TaskAwaitable>
where
    F: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
    M: for<'py> FnOnce(Python<'py>, &TaskHandle, T) -> PyResult<Py<PyAny>> + Send + 'static,
    EMap: FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
{
    Ok(
        PendingCompletion::new(py, attr_name)?.spawn_abortable(|pending| {
            runtime_handle().spawn(async move {
                pending.finish(CatchUnwindFuture(fut).await, map_ok, map_err);
            })
        }),
    )
}

/// Spawn a background Tokio task and resolve its [`TaskAwaitable`] via an `attr_name`-keyed
/// [`AsyncCompletionQueue`] drainer attached to the running event loop.
pub fn spawn_rust_task_with_attr<F, T, E, M, EMap>(
    py: Python<'_>,
    fut: F,
    map_ok: M,
    map_err: EMap,
    attr_name: &'static str,
) -> PyResult<TaskAwaitable>
where
    F: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
    M: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    EMap: FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
{
    spawn_rust_task_with_attr_and_future(
        py,
        fut,
        move |py, _handle, value| map_ok(py, value),
        map_err,
        attr_name,
    )
}

/// Spawn a background Tokio task with a custom cancellation callback that triggers protocol-level
/// cancellation without aborting the cleanup-owning Tokio worker task.
pub fn spawn_rust_task_with_attr_and_cancel<'py, F, T, E, MapOk, MapErr, OnCancel>(
    py: Python<'py>,
    fut: F,
    map_ok: MapOk,
    map_err: MapErr,
    on_cancel: OnCancel,
    attr_name: &'static str,
) -> PyResult<Bound<'py, TaskAwaitable>>
where
    F: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
    MapOk: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    MapErr: FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
    OnCancel: FnOnce() + Send + 'static,
{
    let pending = PendingCompletion::new(py, attr_name)?;
    let awaitable = pending.with_cancel(py, on_cancel)?;
    runtime_handle().spawn(async move {
        pending.finish(
            CatchUnwindFuture(fut).await,
            move |py, _, value| map_ok(py, value),
            map_err,
        );
    });
    Ok(awaitable)
}

fn spawn_blocking_completion_on<F, T, E, M, EMap>(
    py: Python<'_>,
    lane: &Arc<crate::blocking_lane::BlockingLane>,
    work: F,
    map_ok: M,
    map_err: EMap,
    attr_name: &'static str,
) -> PyResult<TaskAwaitable>
where
    F: FnOnce() -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
    M: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    EMap: FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
{
    let pending = PendingCompletion::new(py, attr_name)?;
    let core_for_await = Arc::clone(&pending.core);
    lane.submit(Box::new(move || {
        if pending.core.is_cancelled() {
            return;
        }
        pending.finish(
            catch_unwind(AssertUnwindSafe(work)),
            move |py, _, value| map_ok(py, value),
            map_err,
        );
    }));
    Ok(TaskAwaitable {
        core: core_for_await,
        blocking: AtomicBool::new(false),
        log_traceback: AtomicBool::new(false),
    })
}

/// Dispatch blocking work onto the shared [`crate::blocking_lane`] pool.
/// Cancelled calls that have not started yet are skipped before executing `work`.
pub fn spawn_blocking_completion<F, T, E, M, EMap>(
    py: Python<'_>,
    work: F,
    map_ok: M,
    map_err: EMap,
    attr_name: &'static str,
) -> PyResult<TaskAwaitable>
where
    F: FnOnce() -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
    M: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    EMap: FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
{
    spawn_blocking_completion_on(
        py,
        crate::blocking_lane::default_lane(),
        work,
        map_ok,
        map_err,
        attr_name,
    )
}

fn spawn_blocking_completion_with_cancel_on<'py, F, T, E, MapOk, MapErr, OnCancel>(
    py: Python<'py>,
    lane: &Arc<crate::blocking_lane::BlockingLane>,
    work: F,
    map_ok: MapOk,
    map_err: MapErr,
    on_cancel: OnCancel,
    attr_name: &'static str,
) -> PyResult<Bound<'py, TaskAwaitable>>
where
    F: FnOnce() -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
    MapOk: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    MapErr: FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
    OnCancel: FnOnce() + Send + 'static,
{
    let pending = PendingCompletion::new(py, attr_name)?;
    let awaitable = pending.with_cancel(py, on_cancel)?;
    lane.submit(Box::new(move || {
        if pending.core.is_cancelled() {
            return;
        }
        pending.finish(
            catch_unwind(AssertUnwindSafe(work)),
            move |py, _, value| map_ok(py, value),
            map_err,
        );
    }));
    Ok(awaitable)
}

/// Dispatch blocking work onto the shared [`crate::blocking_lane`] pool with a driver interrupt
/// hook shared by cancellation and unawaited drop. Cancelled calls that have not started yet
/// are skipped before executing `work`.
pub fn spawn_blocking_completion_with_cancel<'py, F, T, E, MapOk, MapErr, OnCancel>(
    py: Python<'py>,
    work: F,
    map_ok: MapOk,
    map_err: MapErr,
    on_cancel: OnCancel,
    attr_name: &'static str,
) -> PyResult<Bound<'py, TaskAwaitable>>
where
    F: FnOnce() -> Result<T, E> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
    MapOk: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    MapErr: FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
    OnCancel: FnOnce() + Send + 'static,
{
    spawn_blocking_completion_with_cancel_on(
        py,
        crate::blocking_lane::default_lane(),
        work,
        map_ok,
        map_err,
        on_cancel,
        attr_name,
    )
}
