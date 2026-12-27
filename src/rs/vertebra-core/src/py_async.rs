//! Shared PyO3 Tokio completion bridge for Vertebra native extensions.
//!
//! Each native extension crate (`vertebra._vertebra`, `vertebra.storage._native`,
//! `vertebra.db.adapters.bigquery._native`, `vertebra.db.adapters.spanner._native`, and future wheels) compiles its own copy
//! of this module with an extension-specific `attr_name` (such as
//! `"_vertebra_core_completion_drainer"` or `"_vertebra_storage_drainer"`) so multiple
//! `.so` extensions attach independent [`AsyncCompletionQueue`] drainers to the same
//! Python `asyncio` event loop without `PyTypeObject` cast collisions.

use std::any::Any;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Weak;
#[cfg(unix)]
use std::sync::atomic::AtomicI32;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::thread::ThreadId;

use pyo3::exceptions::{PyRuntimeError, PyStopIteration};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyCFunction, PyDict, PyTuple};
use pyo3::types::{PyString, PyType, PyWeakref, PyWeakrefMethods, PyWeakrefReference};
use pyo3::{PyTraverseError, PyVisit};
use tokio::runtime::{Builder, Handle, Runtime, RuntimeFlavor};
use tokio::task::AbortHandle;

use crate::notify::AsyncCompletionQueue;
#[cfg(unix)]
use crate::notify::Notifier;

static GET_RUNNING_LOOP: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn get_running_loop<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
    let getter = GET_RUNNING_LOOP.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        Ok(py.import("asyncio")?.getattr("get_running_loop")?.unbind())
    })?;
    getter.bind(py).call0()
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

fn is_future_cancelled(py: Python<'_>, fut: &Bound<'_, PyAny>) -> bool {
    fut.call_method0(intern!(py, "cancelled"))
        .and_then(|v| v.extract())
        .unwrap_or(false)
}

type BoxedCancelCallback = Box<dyn FnOnce() + Send + 'static>;

enum CancelAction {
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

struct CancelState {
    awaited: AtomicBool,
    cancelled: AtomicBool,
    action: Mutex<Option<CancelAction>>,
}

impl CancelState {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            awaited: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            action: Mutex::new(None),
        })
    }

    fn set_action(&self, action: CancelAction) {
        let immediate = {
            let mut guard = self.action.lock().unwrap_or_else(|e| e.into_inner());
            if self.cancelled.load(Ordering::Acquire) {
                Some(action)
            } else {
                *guard = Some(action);
                None
            }
        };
        if let Some(action) = immediate {
            action.invoke();
        }
    }

    fn trigger(&self) {
        let action = {
            let mut guard = self.action.lock().unwrap_or_else(|e| e.into_inner());
            self.cancelled.store(true, Ordering::Release);
            guard.take()
        };
        if let Some(action) = action {
            action.invoke();
        }
    }
}

#[pyclass(
    name = "_TaskCanceller",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
struct TaskCanceller {
    state: Arc<CancelState>,
}

#[pymethods]
impl TaskCanceller {
    fn __call__(&self, py: Python<'_>, future: &Bound<'_, PyAny>) -> PyResult<()> {
        if future
            .call_method0(intern!(py, "cancelled"))?
            .extract::<bool>()?
        {
            self.state.trigger();
        }
        Ok(())
    }
}

/// Boxed Python result converter invoked on the Python event-loop thread when a task finishes.
pub type OutcomeProducer =
    Box<dyn for<'py> FnOnce(Python<'py>, Bound<'py, PyAny>) -> PyResult<Py<PyAny>> + Send>;

/// Completed background task queued into an [`AsyncCompletionQueue`].
pub struct CompletedTask {
    pub future: Py<PyAny>,
    pub produce: OutcomeProducer,
}

/// Per-extension Tokio runtime configuration registered during `#[pymodule]` init.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub label: &'static str,
    pub default_workers: Option<usize>,
    pub max_blocking_threads: Option<usize>,
}

static RUNTIME_CONFIG: OnceLock<RuntimeConfig> = OnceLock::new();
static EMBEDDED_RUNTIME_HANDLE: OnceLock<Handle> = OnceLock::new();
static SHARED_RUNTIME: OnceLock<Runtime> = OnceLock::new();

/// Register per-wheel runtime naming and worker sizing before [`runtime_handle`] runs.
pub fn configure_runtime(config: RuntimeConfig) {
    let _ = RUNTIME_CONFIG.set(config);
}

/// Register the enclosing `vertebra-server` multi-thread Tokio runtime handle for statically
/// linked workers before `SHARED_RUNTIME` initializes.
///
/// Ignores `current_thread` handles (which would deadlock if joined from the `block_on` thread)
/// and calls made after `SHARED_RUNTIME` has already been initialized. When accepted, this
/// handle takes precedence over `VERTEBRA_IO_THREADS` for statically linked `vertebra-py`.
pub fn set_embedded_runtime_handle(handle: Handle) {
    if handle.runtime_flavor() != RuntimeFlavor::MultiThread || SHARED_RUNTIME.get().is_some() {
        return;
    }
    let _ = EMBEDDED_RUNTIME_HANDLE.set(handle);
}

fn format_runtime_thread_name(label: Option<&str>) -> String {
    match label {
        Some(name) if !name.is_empty() => format!("vtb-{name}"),
        _ => String::from("vtb-core-rt"),
    }
}

fn resolve_runtime_worker_threads(
    config: Option<&RuntimeConfig>,
    env_override: Option<&str>,
    available_cpus: usize,
) -> usize {
    let default_threads = available_cpus.clamp(2, 4);
    env_override
        .and_then(|v| v.trim().parse::<usize>().ok())
        .or_else(|| config.and_then(|c| c.default_workers))
        .unwrap_or(default_threads)
        .clamp(1, 64)
}

fn resolve_max_blocking_threads(config: Option<&RuntimeConfig>) -> Option<usize> {
    config
        .and_then(|c| c.max_blocking_threads)
        .map(|n| n.max(1))
}

/// Return a handle to the shared multi-threaded Tokio runtime.
///
/// Returns the handle registered via [`set_embedded_runtime_handle`] first (taking precedence
/// over `VERTEBRA_IO_THREADS` for statically linked `vertebra-py`). Otherwise lazily builds a
/// per-extension runtime where `VERTEBRA_IO_THREADS` (`1..=64`) overrides the configured default.
pub fn runtime_handle() -> &'static Handle {
    if let Some(handle) = EMBEDDED_RUNTIME_HANDLE.get() {
        return handle;
    }
    SHARED_RUNTIME
        .get_or_init(|| {
            let config = RUNTIME_CONFIG.get();
            let available_cpus = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4);
            let env_override = std::env::var("VERTEBRA_IO_THREADS").ok();
            let worker_threads =
                resolve_runtime_worker_threads(config, env_override.as_deref(), available_cpus);
            let thread_name = format_runtime_thread_name(config.map(|c| c.label));
            let mut builder = Builder::new_multi_thread();
            builder
                .worker_threads(worker_threads)
                .enable_all()
                .thread_name(thread_name);
            if let Some(max_blocking) = resolve_max_blocking_threads(config) {
                builder.max_blocking_threads(max_blocking);
            }
            builder
                .build()
                .expect("failed to build vertebra-core tokio runtime")
        })
        .handle()
}

/// Drive a Rust future synchronously on the shared Tokio runtime, re-raising any panic
/// payload from the scoped helper thread when invoked inside an active Tokio runtime.
pub fn block_on_runtime<F>(fut: F) -> F::Output
where
    F: Future + Send,
    F::Output: Send,
{
    if Handle::try_current().is_ok() {
        std::thread::scope(
            |s| match s.spawn(|| runtime_handle().block_on(fut)).join() {
                Ok(output) => output,
                Err(payload) => std::panic::resume_unwind(payload),
            },
        )
    } else {
        runtime_handle().block_on(fut)
    }
}

struct CompletionRing {
    completion: AsyncCompletionQueue<CompletedTask>,
    fallback_wakeup: Mutex<Option<(Py<PyWeakref>, &'static str)>>,
}

impl CompletionRing {
    fn discard_pending(&self, _py: Python<'_>) {
        let mut batch = Vec::new();
        while self.completion.drain_into(&mut batch) {
            batch.clear();
        }
    }

    fn signal_fallback(&self) {
        if self.completion.notifier().is_some() {
            return;
        }
        Python::attach(|py| {
            let target = {
                let mut guard = self
                    .fallback_wakeup
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                match guard.as_ref() {
                    Some((weak_loop, attr_name)) => match weak_loop.bind(py).upgrade() {
                        Some(loop_bound) => Some((loop_bound, *attr_name)),
                        None => {
                            *guard = None;
                            None
                        }
                    },
                    None => None,
                }
            };
            let scheduled = if let Some((loop_bound, attr_name)) = target
                && let Ok(drainer) = loop_bound.getattr(attr_name)
            {
                loop_bound
                    .call_method1("call_soon_threadsafe", (drainer,))
                    .is_ok()
            } else {
                false
            };
            if !scheduled {
                self.discard_pending(py);
            }
        });
    }
}

#[pyclass(
    name = "_CompletionDrainer",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct CompletionDrainer {
    ring: Arc<CompletionRing>,
    batch: Mutex<Vec<CompletedTask>>,
    #[cfg(unix)]
    registered_fd: AtomicI32,
}

impl CompletionDrainer {
    fn unregister(&self, py: Python<'_>, loop_obj: &Bound<'_, PyAny>, attr_name: &'static str) {
        #[cfg(unix)]
        {
            let fd = self.registered_fd.swap(-1, Ordering::AcqRel);
            if fd >= 0 {
                let _ = loop_obj.call_method1(intern!(py, "remove_reader"), (fd,));
            }
        }
        let cleared_wakeup = self
            .ring
            .fallback_wakeup
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        drop(cleared_wakeup);
        if let Ok(existing) = loop_obj.getattr(attr_name)
            && existing
                .cast::<CompletionDrainer>()
                .is_ok_and(|d| Arc::ptr_eq(&d.get().ring, &self.ring))
        {
            let _ = loop_obj.delattr(attr_name);
        }
        self.ring.discard_pending(py);
        let cleared_batch =
            std::mem::take(&mut *self.batch.lock().unwrap_or_else(|e| e.into_inner()));
        drop(cleared_batch);
    }
}

#[pymethods]
impl CompletionDrainer {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        let mut batch = {
            let mut guard = self.batch.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard)
        };
        let set_result_name = intern!(py, "set_result");
        let set_exception_name = intern!(py, "set_exception");
        while self.ring.completion.drain_into(&mut batch) {
            for item in batch.drain(..) {
                let fut = item.future.bind(py);
                if is_future_cancelled(py, fut) {
                    continue;
                }
                let res = catch_unwind(AssertUnwindSafe(|| (item.produce)(py, fut.clone())));
                match res {
                    Ok(Ok(val)) => {
                        let _ = fut.call_method1(set_result_name, (val,));
                    }
                    Ok(Err(err)) => {
                        let _ = fut.call_method1(set_exception_name, (err.into_value(py),));
                    }
                    Err(payload) => {
                        let err = make_task_panic_err(py, panic_message(payload));
                        let _ = fut.call_method1(set_exception_name, (err.into_value(py),));
                    }
                }
            }
        }
        batch.clear();
        let mut guard = self.batch.lock().unwrap_or_else(|e| e.into_inner());
        if guard.capacity() < batch.capacity() {
            *guard = batch;
        }
        Ok(())
    }
}

#[pyclass(
    name = "_LoopCloseHook",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
struct LoopCloseHook {
    weak_loop: Py<PyWeakref>,
    orig_instance_close: Mutex<Option<Py<PyAny>>>,
    entries: Mutex<Vec<(&'static str, Py<CompletionDrainer>)>>,
}

fn call_type_close(
    py: Python<'_>,
    loop_obj: &Bound<'_, PyAny>,
    args: &Bound<'_, PyTuple>,
    kwargs: Option<&Bound<'_, PyDict>>,
) -> PyResult<Py<PyAny>> {
    let cls_close = loop_obj.get_type().getattr(intern!(py, "close"))?;
    let mut call_args = Vec::with_capacity(args.len() + 1);
    call_args.push(loop_obj.clone().unbind());
    for item in args.iter() {
        call_args.push(item.unbind());
    }
    let tuple = PyTuple::new(py, call_args)?;
    cls_close.call(&tuple, kwargs).map(Bound::unbind)
}

#[pymethods]
impl LoopCloseHook {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        // Use `try_lock` so GC traversal never blocks on a held mutex.
        if let Ok(guard) = self.orig_instance_close.try_lock()
            && let Some(orig) = guard.as_ref()
        {
            visit.call(orig)?;
        }
        if let Ok(guard) = self.entries.try_lock() {
            for (_, drainer) in guard.iter() {
                visit.call(drainer)?;
            }
        }
        Ok(())
    }

    fn __clear__(&self) {
        let orig = self
            .orig_instance_close
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let entries = std::mem::take(&mut *self.entries.lock().unwrap_or_else(|e| e.into_inner()));
        drop(orig);
        drop(entries);
    }

    #[pyo3(signature = (*args, **kwargs))]
    fn __call__(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        let this = slf.get();
        let Some(loop_obj) = this.weak_loop.bind(py).upgrade() else {
            this.__clear__();
            return Ok(py.None());
        };

        if let Ok(true) = loop_obj
            .call_method0(intern!(py, "is_running"))
            .and_then(|v| v.extract::<bool>())
        {
            let orig = this
                .orig_instance_close
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .map(|cb| cb.clone_ref(py));
            return match orig {
                Some(cb) => cb.bind(py).call(args, kwargs).map(Bound::unbind),
                None => call_type_close(py, &loop_obj, args, kwargs),
            };
        }

        let entries = std::mem::take(&mut *this.entries.lock().unwrap_or_else(|e| e.into_inner()));
        for (attr_name, drainer) in entries {
            drainer.get().unregister(py, &loop_obj, attr_name);
        }

        let close_attr = intern!(py, "close");
        let is_current_hook = loop_obj
            .getattr(close_attr)
            .is_ok_and(|existing| existing.is(slf));
        let orig = this
            .orig_instance_close
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|cb| cb.clone_ref(py));
        match orig {
            Some(cb) => {
                if is_current_hook && loop_obj.setattr(close_attr, cb.bind(py)).is_ok() {
                    let cleared = this
                        .orig_instance_close
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .take();
                    drop(cleared);
                }
                cb.bind(py).call(args, kwargs).map(Bound::unbind)
            }
            None => {
                if is_current_hook
                    && loop_obj.delattr(close_attr).is_ok()
                    && let Ok(next_close) = loop_obj.getattr(close_attr)
                    && !next_close.is(slf)
                {
                    return next_close.call(args, kwargs).map(Bound::unbind);
                }
                call_type_close(py, &loop_obj, args, kwargs)
            }
        }
    }
}

fn install_loop_close_finalizer(
    py: Python<'_>,
    loop_obj: &Bound<'_, PyAny>,
    weak_loop: Py<PyWeakref>,
    entries: Vec<(&'static str, Weak<CompletionRing>)>,
) {
    let entries_cell = Mutex::new(entries);
    let Ok(callback) =
        PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
            let py = args.py();
            let pending =
                std::mem::take(&mut *entries_cell.lock().unwrap_or_else(|e| e.into_inner()));
            if let Some(lp) = weak_loop.bind(py).upgrade() {
                let is_running = lp
                    .call_method0(intern!(py, "is_running"))
                    .and_then(|v| v.extract::<bool>())
                    .unwrap_or(false);
                for (attr_name, weak_ring) in pending {
                    if let Some(ring) = weak_ring.upgrade()
                        && let Ok(existing) = lp.getattr(attr_name)
                        && let Ok(drainer) = existing.cast::<CompletionDrainer>()
                        && Arc::ptr_eq(&drainer.get().ring, &ring)
                    {
                        if !is_running {
                            drainer.get().unregister(py, &lp, attr_name);
                        } else {
                            #[cfg(unix)]
                            drainer.get().registered_fd.store(-1, Ordering::Release);
                        }
                    }
                }
            }
            Ok::<_, PyErr>(())
        })
    else {
        return;
    };
    if let Ok(weakref_mod) = py.import(intern!(py, "weakref")) {
        let _ = weakref_mod.call_method1(intern!(py, "finalize"), (loop_obj, callback));
    }
}

fn install_loop_close_hook(
    py: Python<'_>,
    loop_obj: &Bound<'_, PyAny>,
    attr_name: &'static str,
    drainer: Py<CompletionDrainer>,
) {
    let close_attr = intern!(py, "close");
    if let Ok(existing) = loop_obj.getattr(close_attr)
        && let Ok(hook) = existing.cast::<LoopCloseHook>()
    {
        hook.get()
            .entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((attr_name, drainer));
        return;
    }

    let Ok(weak_ref) = PyWeakrefReference::new(loop_obj) else {
        return;
    };
    let Ok(weak_loop) = weak_ref.into_any().cast_into::<PyWeakref>() else {
        return;
    };

    let orig_instance_close = loop_obj
        .getattr(intern!(py, "__dict__"))
        .ok()
        .and_then(|d| d.cast_into::<PyDict>().ok())
        .and_then(|d| d.get_item(close_attr).ok().flatten())
        .map(Bound::unbind);

    if let Ok(hook) = Py::new(
        py,
        LoopCloseHook {
            weak_loop: weak_loop.unbind(),
            orig_instance_close: Mutex::new(orig_instance_close),
            entries: Mutex::new(vec![(attr_name, drainer)]),
        },
    ) && loop_obj.setattr(close_attr, hook.bind(py)).is_err()
    {
        // C-extension loops that reject `setattr("close", ...)` fall back to a
        // weakref finalizer so the drainer unregisters on collection or exit.
        let fallback_weak = hook.get().weak_loop.clone_ref(py);
        let raw_entries =
            std::mem::take(&mut *hook.get().entries.lock().unwrap_or_else(|e| e.into_inner()));
        let entries = raw_entries
            .into_iter()
            .map(|(name, drainer)| (name, Arc::downgrade(&drainer.get().ring)))
            .collect();
        hook.get().__clear__();
        install_loop_close_finalizer(py, loop_obj, fallback_weak, entries);
    }
}

fn ensure_completion_ring(
    py: Python<'_>,
    loop_obj: &Bound<'_, PyAny>,
    attr_name: &'static str,
) -> PyResult<Arc<CompletionRing>> {
    let attr = PyString::intern(py, attr_name);
    if let Ok(existing) = loop_obj.getattr(&attr)
        && let Ok(drainer) = existing.cast::<CompletionDrainer>()
    {
        return Ok(Arc::clone(&drainer.get().ring));
    }

    #[cfg(unix)]
    if let Ok(notifier) = Notifier::new() {
        let fd = notifier.as_raw_fd();
        let temp_ring = Arc::new(CompletionRing {
            completion: AsyncCompletionQueue::new(Some(notifier)),
            fallback_wakeup: Mutex::new(None),
        });
        let drainer_py = Py::new(
            py,
            CompletionDrainer {
                ring: Arc::clone(&temp_ring),
                batch: Mutex::new(Vec::with_capacity(16)),
                registered_fd: AtomicI32::new(fd),
            },
        )?;
        if loop_obj
            .call_method1("add_reader", (fd, drainer_py.bind(py)))
            .is_ok()
        {
            if let Err(err) = loop_obj.setattr(&attr, drainer_py.bind(py)) {
                drainer_py.get().registered_fd.store(-1, Ordering::Release);
                let _ = loop_obj.call_method1("remove_reader", (fd,));
                return Err(err);
            }
            install_loop_close_hook(py, loop_obj, attr_name, drainer_py);
            return Ok(temp_ring);
        }
    }

    let weak_loop = PyWeakrefReference::new(loop_obj)?
        .into_any()
        .cast_into::<PyWeakref>()?
        .unbind();
    let ring = Arc::new(CompletionRing {
        completion: AsyncCompletionQueue::new(None),
        fallback_wakeup: Mutex::new(Some((weak_loop, attr_name))),
    });
    let drainer_py = Py::new(
        py,
        CompletionDrainer {
            ring: Arc::clone(&ring),
            batch: Mutex::new(Vec::with_capacity(16)),
            #[cfg(unix)]
            registered_fd: AtomicI32::new(-1),
        },
    )?;
    loop_obj.setattr(&attr, drainer_py.bind(py))?;
    install_loop_close_hook(py, loop_obj, attr_name, drainer_py);
    Ok(ring)
}

/// Native Rust awaitable backed by the shared Tokio runtime and [`AsyncCompletionQueue`].
#[pyclass(
    name = "TaskAwaitable",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct TaskAwaitable {
    future: Py<PyAny>,
    loop_thread: ThreadId,
    state: Arc<CancelState>,
}

impl TaskAwaitable {
    /// Return a cloned Python reference to the underlying `asyncio.Future`.
    pub fn future_handle(&self, py: Python<'_>) -> Py<PyAny> {
        self.future.clone_ref(py)
    }
}

#[pymethods]
impl TaskAwaitable {
    fn __await__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.state.awaited.store(true, Ordering::Release);
        let iter = self
            .future
            .bind(py)
            .call_method0(intern!(py, "__await__"))?;
        Ok(iter.unbind())
    }
}

impl Drop for TaskAwaitable {
    fn drop(&mut self) {
        if !self.state.awaited.load(Ordering::Acquire) {
            self.state.trigger();
            let loop_thread = self.loop_thread;
            let _ = Python::try_attach(|py| {
                let fut = self.future.bind(py);
                if std::thread::current().id() == loop_thread {
                    if let Ok(false) = fut
                        .call_method0(intern!(py, "done"))
                        .and_then(|v| v.extract::<bool>())
                    {
                        let _ = fut.call_method0(intern!(py, "cancel"));
                    }
                } else if let Ok(loop_obj) = fut.call_method0(intern!(py, "get_loop"))
                    && let Ok(false) = loop_obj
                        .call_method0(intern!(py, "is_closed"))
                        .and_then(|v| v.extract::<bool>())
                    && let Ok(cancel_cb) = fut.getattr(intern!(py, "cancel"))
                {
                    let _ =
                        loop_obj.call_method1(intern!(py, "call_soon_threadsafe"), (cancel_cb,));
                }
            });
        }
    }
}

enum ReadyOutcome {
    Value(Py<PyAny>),
    Error(PyErr),
}

/// Awaitable that is already complete with a value or an error.
#[pyclass(
    name = "ReadyAwaitable",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct ReadyAwaitable {
    outcome: ReadyOutcome,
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
        match &self.outcome {
            ReadyOutcome::Value(value) => Err(PyStopIteration::new_err((value.clone_ref(py),))),
            ReadyOutcome::Error(err) => Err(err.clone_ref(py)),
        }
    }
}

/// Return an awaitable that completes with `value`.
pub fn ready_ok(py: Python<'_>, value: Py<PyAny>) -> PyResult<Py<ReadyAwaitable>> {
    Py::new(
        py,
        ReadyAwaitable {
            outcome: ReadyOutcome::Value(value),
        },
    )
}

/// Return an awaitable that raises `err` when awaited.
pub fn ready_err(py: Python<'_>, err: PyErr) -> PyResult<Py<ReadyAwaitable>> {
    Py::new(
        py,
        ReadyAwaitable {
            outcome: ReadyOutcome::Error(err),
        },
    )
}

struct PendingCompletion {
    ring: Arc<CompletionRing>,
    future: Py<PyAny>,
    loop_thread: ThreadId,
}

impl PendingCompletion {
    fn new(py: Python<'_>, attr_name: &'static str) -> PyResult<Self> {
        let loop_obj = get_running_loop(py)?;
        let future = loop_obj
            .call_method0(intern!(py, "create_future"))?
            .unbind();
        let ring = ensure_completion_ring(py, &loop_obj, attr_name)?;
        Ok(Self {
            ring,
            future,
            loop_thread: std::thread::current().id(),
        })
    }

    fn spawn_abortable(
        self,
        py: Python<'_>,
        spawn: impl FnOnce(Self) -> tokio::task::JoinHandle<()>,
    ) -> PyResult<TaskAwaitable> {
        let py_fut = self.future.bind(py);
        let state = CancelState::new();
        let canceller = Py::new(
            py,
            TaskCanceller {
                state: Arc::clone(&state),
            },
        )?;
        py_fut.call_method1(intern!(py, "add_done_callback"), (canceller.bind(py),))?;
        let fut_for_await = self.future.clone_ref(py);
        let loop_thread = self.loop_thread;

        let worker = spawn(self);
        state.set_action(CancelAction::Abort(worker.abort_handle()));

        Ok(TaskAwaitable {
            future: fut_for_await,
            loop_thread,
            state,
        })
    }

    fn with_cancel<'py>(
        &self,
        py: Python<'py>,
        on_cancel: impl FnOnce() + Send + 'static,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let py_fut = self.future.bind(py);
        let state = CancelState::new();
        let canceller = Py::new(
            py,
            TaskCanceller {
                state: Arc::clone(&state),
            },
        )?;
        py_fut.call_method1(intern!(py, "add_done_callback"), (canceller.bind(py),))?;
        let awaitable = Bound::new(
            py,
            TaskAwaitable {
                future: self.future.clone_ref(py),
                loop_thread: self.loop_thread,
                state: Arc::clone(&state),
            },
        )?;

        state.set_action(CancelAction::Custom(Box::new(on_cancel)));

        Ok(awaitable)
    }

    fn finish<T, E>(
        self,
        outcome: std::thread::Result<Result<T, E>>,
        map_ok: impl for<'py> FnOnce(Python<'py>, Bound<'py, PyAny>, T) -> PyResult<Py<PyAny>>
        + Send
        + 'static,
        map_err: impl FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
    ) where
        T: Send + 'static,
        E: Send + 'static,
    {
        let produce: OutcomeProducer = match outcome {
            Ok(Ok(value)) => Box::new(move |py, fut| map_ok(py, fut, value)),
            Ok(Err(err)) => Box::new(move |py, _| Err(map_err(py, err))),
            Err(payload) => {
                let message = panic_message(payload);
                Box::new(move |py, _| Err(make_task_panic_err(py, message)))
            }
        };
        if self.ring.completion.push(CompletedTask {
            future: self.future,
            produce,
        }) {
            self.ring.signal_fallback();
        }
    }
}

/// Spawn a background Tokio task and resolve its Python `asyncio.Future` via an `attr_name`-keyed
/// [`AsyncCompletionQueue`] drainer attached to the running event loop, passing the original Python
/// `Future` to `map_ok` so mappers can gate side effects on owning-loop cancellation.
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
    M: for<'py> FnOnce(Python<'py>, Bound<'py, PyAny>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    EMap: FnOnce(Python<'_>, E) -> PyErr + Send + 'static,
{
    PendingCompletion::new(py, attr_name)?.spawn_abortable(py, |pending| {
        runtime_handle().spawn(async move {
            pending.finish(CatchUnwindFuture(fut).await, map_ok, map_err);
        })
    })
}

/// Spawn a background Tokio task and resolve its Python `asyncio.Future` via an `attr_name`-keyed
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
        move |py, _py_fut, value| map_ok(py, value),
        map_err,
        attr_name,
    )
}

/// Spawn a background Tokio task with a custom Python-`Future` cancellation callback that triggers
/// protocol-level cancellation without aborting the cleanup-owning Tokio worker task.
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

/// Dispatch blocking work directly to Tokio's blocking pool. Cancellation aborts queued work.
/// Once running, the operation finishes and the drainer skips its cancelled result.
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
    PendingCompletion::new(py, attr_name)?.spawn_abortable(py, |pending| {
        runtime_handle().spawn_blocking(move || {
            pending.finish(
                catch_unwind(AssertUnwindSafe(work)),
                move |py, _, value| map_ok(py, value),
                map_err,
            );
        })
    })
}

/// Dispatch blocking work with a driver interrupt hook shared by cancellation and unawaited drop.
/// The worker retains its resources until the operation and its cleanup finish.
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
    let pending = PendingCompletion::new(py, attr_name)?;
    let awaitable = pending.with_cancel(py, on_cancel)?;
    runtime_handle().spawn_blocking(move || {
        pending.finish(
            catch_unwind(AssertUnwindSafe(work)),
            move |py, _, value| map_ok(py, value),
            map_err,
        );
    });
    Ok(awaitable)
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use pyo3::prelude::*;
    use pyo3::types::{PyCFunction, PyDict, PyModule, PyTuple};

    use super::{
        block_on_runtime, ensure_completion_ring, ready_err, ready_ok, spawn_blocking_completion,
        spawn_blocking_completion_with_cancel, spawn_rust_task_with_attr,
        spawn_rust_task_with_attr_and_cancel, spawn_rust_task_with_attr_and_future,
    };

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    pyo3::create_exception!(
        vertebra._vertebra,
        TestTaskPanicError,
        pyo3::exceptions::PyRuntimeError,
        "Test exception matching vertebra._vertebra.TaskPanicError."
    );

    fn run_blocking_case(body: &str) {
        Python::initialize();
        Python::attach(|py| {
            let globals = PyDict::new(py);
            let event_thread = std::thread::current().id();
            let spawn =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let value: i64 = args.get_item(0)?.extract()?;
                    spawn_blocking_completion(
                        args.py(),
                        move || {
                            assert_ne!(event_thread, std::thread::current().id());
                            match value {
                                -1 => Err("boom"),
                                -2 => panic!("worker panic"),
                                _ => Ok(value),
                            }
                        },
                        move |py, v| {
                            assert_eq!(event_thread, std::thread::current().id());
                            Ok(v.into_pyobject(py)?.into_any().unbind())
                        },
                        |_, e| pyo3::exceptions::PyValueError::new_err(e),
                        "_core_test_blocking",
                    )
                })
                .unwrap();
            let spawn_async =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    spawn_rust_task_with_attr(
                        args.py(),
                        async { Ok::<i64, String>(1) },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyValueError::new_err(e),
                        "_core_test_blocking",
                    )
                })
                .unwrap();
            globals.set_item("spawn", spawn).unwrap();
            globals.set_item("spawn_async", spawn_async).unwrap();
            let script = CString::new(format!(
                "import asyncio\nasync def main():{body}\nasyncio.run(asyncio.wait_for(main(), 5))"
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
        });
    }

    #[test]
    fn blocking_completion_resolves_ok_and_err() {
        run_blocking_case(
            r#"
    assert await spawn(41) == 41
    try:
        await spawn(-1)
    except ValueError as exc:
        assert str(exc) == "boom"
    else:
        raise AssertionError("expected ValueError")
"#,
        );
    }

    #[test]
    fn blocking_completion_panic_maps_to_task_panic_error() {
        run_blocking_case(
            r#"
    try:
        await spawn(-2)
    except RuntimeError as exc:
        assert str(exc) == "Rust task panicked: worker panic"
    else:
        raise AssertionError("expected panic error")
"#,
        );
    }

    #[test]
    fn drainer_delivers_back_to_back_completions() {
        run_blocking_case(
            r#"
    assert await asyncio.gather(*(spawn(i) for i in range(64))) == list(range(64))
"#,
        );
    }

    #[test]
    fn completion_ring_attr_is_shared_across_helpers() {
        run_blocking_case(
            r#"
    loop = asyncio.get_running_loop()
    a = spawn_async()
    drainer = loop._core_test_blocking
    b = spawn(41)
    assert loop._core_test_blocking is drainer
    assert await a + await b == 42
"#,
        );
    }

    fn check_blocking_cancel(body: &str, expected: usize) {
        use std::sync::mpsc::channel;
        Python::initialize();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        let (finished, cleanup) = channel();
        Python::attach(|py| {
            let spawn =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let py = args.py();
                    let count = Arc::clone(&count);
                    let finished = finished.clone();
                    let (release, worker) = channel();
                    let (started, ready) = channel();
                    let task = spawn_blocking_completion_with_cancel(
                        py,
                        move || {
                            started.send(()).unwrap();
                            if expected > 0 {
                                worker.recv_timeout(Duration::from_secs(5)).unwrap();
                            }
                            finished.send(()).unwrap();
                            Ok::<i64, String>(42)
                        },
                        |py, value| Ok(value.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyValueError::new_err(e),
                        move || {
                            count.fetch_add(1, Ordering::SeqCst);
                            let _ = release.send(());
                        },
                        "_core_test_blocking_cancel",
                    )?;
                    py.detach(move || ready.recv_timeout(Duration::from_secs(5)))
                        .unwrap();
                    Ok::<_, PyErr>((task.get().future_handle(py), task.unbind()))
                })
                .unwrap();
            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            let script = CString::new(format!(
                r#"
import asyncio

async def main():
    future, task = spawn(){body}
    await asyncio.sleep(0)

asyncio.run(asyncio.wait_for(main(), 5))
"#
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
        });
        cleanup.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), expected);
    }

    #[test]
    fn blocking_completion_cancel_callback_runs_once_on_future_cancel() {
        check_blocking_cancel(
            r#"
    assert future.cancel()
    try:
        await task
    except asyncio.CancelledError:
        assert future.cancelled()
    else:
        raise AssertionError("expected cancellation")
"#,
            1,
        );
    }

    #[test]
    fn blocking_completion_cancel_callback_runs_once_on_unawaited_drop() {
        check_blocking_cancel(
            r#"
    del task
    assert future.cancelled()
"#,
            1,
        );
    }

    #[test]
    fn blocking_completion_cancel_callback_skipped_on_normal_completion() {
        check_blocking_cancel(
            r#"
    assert await task == 42
    del task
"#,
            0,
        );
    }

    #[test]
    fn ok_and_err_resolution_work_across_event_loop() {
        Python::initialize();
        Python::attach(|py| {
            let spawn_ok =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    spawn_rust_task_with_attr(
                        args.py(),
                        async { Ok::<i64, String>(123) },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyValueError::new_err(e),
                        "_core_test_ok_err",
                    )
                })
                .expect("spawn_ok");
            let spawn_err =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    spawn_rust_task_with_attr(
                        args.py(),
                        async { Err::<i64, String>("boom".to_string()) },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyValueError::new_err(e),
                        "_core_test_ok_err",
                    )
                })
                .expect("spawn_err");

            let globals = PyDict::new(py);
            globals.set_item("spawn_ok", spawn_ok).unwrap();
            globals.set_item("spawn_err", spawn_err).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    val = await spawn_ok()\n",
                "    err_msg = None\n",
                "    try:\n",
                "        await spawn_err()\n",
                "    except ValueError as exc:\n",
                "        err_msg = str(exc)\n",
                "    return (val, err_msg)\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let res: (i64, String) = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(res, (123, "boom".to_string()));
        });
    }

    #[test]
    fn distinct_attr_names_coexist_on_single_event_loop() {
        Python::initialize();
        Python::attach(|py| {
            let spawn_a =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    spawn_rust_task_with_attr(
                        args.py(),
                        async { Ok::<i64, String>(10) },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_core_test_drainer_a",
                    )
                })
                .expect("spawn_a");
            let spawn_b =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    spawn_rust_task_with_attr(
                        args.py(),
                        async { Ok::<i64, String>(32) },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_core_test_drainer_b",
                    )
                })
                .expect("spawn_b");

            let globals = PyDict::new(py);
            globals.set_item("spawn_a", spawn_a).unwrap();
            globals.set_item("spawn_b", spawn_b).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    loop = asyncio.get_running_loop()\n",
                "    setattr(loop, '_foreign_drainer', object())\n",
                "    a, b = await asyncio.gather(spawn_a(), spawn_b())\n",
                "    same = getattr(loop, '_core_test_drainer_a') is getattr(loop, '_core_test_drainer_b')\n",
                "    return (a + b, hasattr(loop, '_core_test_drainer_a'), hasattr(loop, '_core_test_drainer_b'), same)\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let res: (i64, bool, bool, bool) = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(res, (42, true, true, false));
        });
    }

    #[test]
    fn unawaited_drop_aborts_spawned_task_and_cancels_future() {
        Python::initialize();
        let dropped = Arc::new(AtomicBool::new(false));
        let completed = Arc::new(AtomicBool::new(false));
        let dropped_clone = Arc::clone(&dropped);
        let completed_clone = Arc::clone(&completed);

        Python::attach(|py| {
            let captured_future: Arc<Mutex<Option<Py<PyAny>>>> = Arc::new(Mutex::new(None));
            let captured_for_spawn = Arc::clone(&captured_future);
            let spawn =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let guard = DropFlag(Arc::clone(&dropped_clone));
                    let done = Arc::clone(&completed_clone);
                    let aw = spawn_rust_task_with_attr(
                        args.py(),
                        async move {
                            let _guard = guard;
                            tokio::time::sleep(Duration::from_secs(5)).await;
                            done.store(true, Ordering::SeqCst);
                            Ok::<i64, String>(1)
                        },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_core_test_unawaited_drop",
                    )?;
                    *captured_for_spawn.lock().unwrap() = Some(aw.future_handle(args.py()));
                    Bound::new(args.py(), aw).map(Bound::unbind)
                })
                .expect("spawn");

            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    aw = spawn()\n",
                "    await asyncio.sleep(0.02)\n",
                "    del aw\n",
                "    await asyncio.sleep(0.02)\n",
                "asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();

            let fut_cancelled = captured_future
                .lock()
                .unwrap()
                .as_ref()
                .expect("future captured")
                .bind(py)
                .call_method0("cancelled")
                .unwrap()
                .extract::<bool>()
                .unwrap();
            assert!(fut_cancelled);

            py.detach(|| {
                let deadline = Instant::now() + Duration::from_secs(1);
                while !dropped.load(Ordering::SeqCst) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(10));
                }
            });
        });

        assert!(dropped.load(Ordering::SeqCst));
        assert!(!completed.load(Ordering::SeqCst));
    }

    #[test]
    fn in_flight_cancellation_aborts_spawned_tokio_task() {
        Python::initialize();
        let dropped = Arc::new(AtomicBool::new(false));
        let completed = Arc::new(AtomicBool::new(false));
        let dropped_clone = Arc::clone(&dropped);
        let completed_clone = Arc::clone(&completed);

        Python::attach(|py| {
            let spawn =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let guard = DropFlag(Arc::clone(&dropped_clone));
                    let done = Arc::clone(&completed_clone);
                    spawn_rust_task_with_attr(
                        args.py(),
                        async move {
                            let _guard = guard;
                            tokio::time::sleep(Duration::from_secs(5)).await;
                            done.store(true, Ordering::SeqCst);
                            Ok::<i64, String>(1)
                        },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_core_test_in_flight_cancel",
                    )
                })
                .expect("spawn");

            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    t = asyncio.ensure_future(spawn())\n",
                "    await asyncio.sleep(0.03)\n",
                "    t.cancel()\n",
                "    cancelled = False\n",
                "    try:\n",
                "        await t\n",
                "    except asyncio.CancelledError:\n",
                "        cancelled = True\n",
                "    return cancelled\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let cancelled: bool = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert!(cancelled);

            py.detach(|| {
                let deadline = Instant::now() + Duration::from_secs(1);
                while !dropped.load(Ordering::SeqCst) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(10));
                }
            });
        });

        assert!(dropped.load(Ordering::SeqCst));
        assert!(!completed.load(Ordering::SeqCst));
    }

    #[test]
    fn cancel_callback_runs_without_aborting_cleanup() {
        Python::initialize();
        let callback_count = Arc::new(AtomicUsize::new(0));
        let cleanup_completed = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(tokio::sync::Notify::new());

        let cb_count_spawn = Arc::clone(&callback_count);
        let cleanup_spawn = Arc::clone(&cleanup_completed);
        let notify_spawn = Arc::clone(&notify);

        Python::attach(|py| {
            let spawn =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let cb_count = Arc::clone(&cb_count_spawn);
                    let cleanup_flag = Arc::clone(&cleanup_spawn);
                    let notify_worker = Arc::clone(&notify_spawn);
                    let notify_cancel = Arc::clone(&notify_spawn);
                    spawn_rust_task_with_attr_and_cancel(
                        args.py(),
                        async move {
                            notify_worker.notified().await;
                            tokio::time::sleep(Duration::from_millis(30)).await;
                            cleanup_flag.store(true, Ordering::SeqCst);
                            Ok::<i64, String>(99)
                        },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        move || {
                            cb_count.fetch_add(1, Ordering::SeqCst);
                            notify_cancel.notify_waiters();
                        },
                        "_core_test_custom_cancel",
                    )
                    .map(Bound::unbind)
                })
                .expect("spawn");

            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    t = asyncio.ensure_future(spawn())\n",
                "    await asyncio.sleep(0.02)\n",
                "    t.cancel()\n",
                "    t.cancel()\n",
                "    cancelled = False\n",
                "    try:\n",
                "        await t\n",
                "    except asyncio.CancelledError:\n",
                "        cancelled = True\n",
                "    return cancelled\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let was_cancelled: bool = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert!(was_cancelled);
            py.detach(|| {
                let deadline = Instant::now() + Duration::from_secs(2);
                while !cleanup_completed.load(Ordering::SeqCst) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(10));
                }
            });
        });

        assert_eq!(callback_count.load(Ordering::SeqCst), 1);
        assert!(cleanup_completed.load(Ordering::SeqCst));
    }

    #[test]
    fn panicking_task_converts_to_task_panic_error_and_fallback_runtime_error() {
        Python::initialize();
        Python::attach(|py| {
            let spawn = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                spawn_rust_task_with_attr(
                    args.py(),
                    async {
                        if std::hint::black_box(true) {
                            panic!("ring panic");
                        }
                        Ok::<i64, String>(1)
                    },
                    |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                    |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                    "_core_test_drainer_panic",
                )
            })
            .expect("spawn");

            let sys_modules = py.import("sys").unwrap().getattr("modules").unwrap();
            let had_pkg = sys_modules.contains("vertebra").unwrap_or(false);
            let had_core = sys_modules.contains("vertebra._vertebra").unwrap_or(false);
            let prev_pkg = sys_modules.get_item("vertebra").ok();
            let prev_core = sys_modules.get_item("vertebra._vertebra").ok();
            sys_modules
                .set_item("vertebra._vertebra", py.None())
                .unwrap();

            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            let fallback_script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    try:\n",
                "        await spawn()\n",
                "    except RuntimeError as exc:\n",
                "        return (type(exc).__name__, str(exc))\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&fallback_script, Some(&globals), None).unwrap();
            let (ty_name, msg): (String, String) = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(ty_name, "RuntimeError");
            assert_eq!(msg, "Rust task panicked: ring panic");

            let pkg = PyModule::new(py, "vertebra").unwrap();
            let core = PyModule::new(py, "vertebra._vertebra").unwrap();
            core.add("TaskPanicError", py.get_type::<TestTaskPanicError>())
                .unwrap();
            pkg.add("_vertebra", &core).unwrap();
            sys_modules.set_item("vertebra", &pkg).unwrap();
            sys_modules.set_item("vertebra._vertebra", &core).unwrap();

            py.run(&fallback_script, Some(&globals), None).unwrap();
            let (panic_ty_name, panic_msg): (String, String) = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();

            if had_pkg {
                if let Some(p) = prev_pkg {
                    let _ = sys_modules.set_item("vertebra", p);
                }
            } else {
                let _ = sys_modules.del_item("vertebra");
            }
            if had_core {
                if let Some(c) = prev_core {
                    let _ = sys_modules.set_item("vertebra._vertebra", c);
                }
            } else {
                let _ = sys_modules.del_item("vertebra._vertebra");
            }

            assert_eq!(panic_ty_name, "TestTaskPanicError");
            assert_eq!(panic_msg, "Rust task panicked: ring panic");
        });
    }

    #[test]
    fn block_on_runtime_succeeds_inside_current_and_multi_thread_tokio_runtimes() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let out = rt.block_on(async {
            block_on_runtime(async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                42_u64
            })
        });
        assert_eq!(out, 42);

        let mt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let mt_out = mt.block_on(async {
            block_on_runtime(async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                99_u64
            })
        });
        assert_eq!(mt_out, 99);

        let _guard = mt.enter();
        assert_eq!(block_on_runtime(async { 7_u64 }), 7);
    }

    #[test]
    fn fallback_wakeup_uses_weakref_and_clears_when_loop_collected() {
        Python::initialize();
        Python::attach(|py| {
            let globals = PyDict::new(py);
            let script = CString::new(concat!(
                "import weakref\n",
                "class StubLoop:\n",
                "    def __init__(self):\n",
                "        self.scheduled = 0\n",
                "    def add_reader(self, fd, cb):\n",
                "        raise NotImplementedError('no selector')\n",
                "    def call_soon_threadsafe(self, cb):\n",
                "        self.scheduled += 1\n",
                "stub_loop = StubLoop()\n",
                "stub_weak = weakref.ref(stub_loop)\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();

            let ring = {
                let loop_obj = globals.get_item("stub_loop").unwrap().unwrap();
                let ring =
                    ensure_completion_ring(py, &loop_obj, "_core_test_fallback_drainer").unwrap();
                ring.signal_fallback();
                let scheduled: usize = loop_obj.getattr("scheduled").unwrap().extract().unwrap();
                assert_eq!(scheduled, 1);
                ring
            };

            globals.del_item("stub_loop").unwrap();
            let weak_collected: bool = globals
                .get_item("stub_weak")
                .unwrap()
                .unwrap()
                .call0()
                .unwrap()
                .is_none();
            assert!(weak_collected);

            ring.signal_fallback();
            assert!(ring.fallback_wakeup.lock().unwrap().is_none());
        });
    }

    #[test]
    fn fallback_drainer_close_discards_pending_future_and_releases_loop() {
        Python::initialize();
        Python::attach(|py| {
            let globals = PyDict::new(py);
            let script = CString::new(concat!(
                "import gc, weakref\n",
                "class StubFuture:\n",
                "    def __init__(self, loop):\n",
                "        self._loop = loop\n",
                "class StubProactorLoop:\n",
                "    def __init__(self):\n",
                "        self.closed = False\n",
                "        self.rejected = 0\n",
                "    def is_running(self):\n",
                "        return False\n",
                "    def add_reader(self, fd, cb):\n",
                "        raise NotImplementedError('no selector')\n",
                "    def call_soon_threadsafe(self, cb):\n",
                "        if self.closed:\n",
                "            self.rejected += 1\n",
                "            raise RuntimeError('Event loop is closed')\n",
                "    def close(self):\n",
                "        self.closed = True\n",
                "stub_loop = StubProactorLoop()\n",
                "stub_weak = weakref.ref(stub_loop)\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();

            let (ring, late_future) = {
                let loop_obj = globals.get_item("stub_loop").unwrap().unwrap();
                let fut_cls = globals.get_item("StubFuture").unwrap().unwrap();
                let ring =
                    ensure_completion_ring(py, &loop_obj, "_core_test_proactor_drainer").unwrap();
                let pending_fut = fut_cls.call1((&loop_obj,)).unwrap().unbind();
                let late_fut = fut_cls.call1((&loop_obj,)).unwrap().unbind();
                let _ = ring.completion.push(super::CompletedTask {
                    future: pending_fut,
                    produce: Box::new(|py, _| Ok(py.None())),
                });
                loop_obj.call_method0("close").unwrap();
                assert!(!loop_obj.hasattr("_core_test_proactor_drainer").unwrap());
                assert!(
                    loop_obj
                        .getattr("closed")
                        .unwrap()
                        .extract::<bool>()
                        .unwrap()
                );
                (ring, late_fut)
            };

            globals.del_item("stub_loop").unwrap();
            if ring.completion.push(super::CompletedTask {
                future: late_future,
                produce: Box::new(|py, _| Ok(py.None())),
            }) {
                ring.signal_fallback();
            }
            py.run(&CString::new("gc.collect()").unwrap(), Some(&globals), None)
                .unwrap();
            assert!(
                globals
                    .get_item("stub_weak")
                    .unwrap()
                    .unwrap()
                    .call0()
                    .unwrap()
                    .is_none()
            );
            drop(ring);

            let (reject_ring, reject_weak) = {
                let loop_cls = globals.get_item("StubProactorLoop").unwrap().unwrap();
                let fut_cls = globals.get_item("StubFuture").unwrap().unwrap();
                let loop_obj = loop_cls.call0().unwrap();
                let weak_ref = super::PyWeakrefReference::new(&loop_obj).unwrap().unbind();
                let ring =
                    ensure_completion_ring(py, &loop_obj, "_core_test_reject_drainer").unwrap();
                loop_obj.setattr("closed", true).unwrap();
                let pending_fut = fut_cls.call1((&loop_obj,)).unwrap().unbind();
                assert!(ring.fallback_wakeup.lock().unwrap().is_some());
                assert!(ring.completion.push(super::CompletedTask {
                    future: pending_fut,
                    produce: Box::new(|py, _| Ok(py.None())),
                }));
                ring.signal_fallback();
                assert_eq!(
                    loop_obj
                        .getattr("rejected")
                        .unwrap()
                        .extract::<usize>()
                        .unwrap(),
                    1
                );
                (ring, weak_ref)
            };
            py.run(&CString::new("gc.collect()").unwrap(), Some(&globals), None)
                .unwrap();
            assert!(reject_weak.bind(py).call0().unwrap().is_none());
            drop(reject_ring);
        });
    }

    #[test]
    fn registration_failure_drops_worker_without_starting() {
        Python::initialize();
        let dropped = Arc::new(AtomicBool::new(false));
        let started = Arc::new(AtomicBool::new(false));
        let callback_called = Arc::new(AtomicBool::new(false));
        let dropped_clone = Arc::clone(&dropped);
        let started_clone = Arc::clone(&started);
        let cb_clone = Arc::clone(&callback_called);

        Python::attach(|py| {
            let spawn =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let guard = DropFlag(Arc::clone(&dropped_clone));
                    let started_flag = Arc::clone(&started_clone);
                    let cb_flag = Arc::clone(&cb_clone);
                    spawn_rust_task_with_attr_and_cancel(
                        args.py(),
                        async move {
                            let _guard = guard;
                            started_flag.store(true, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_secs(5)).await;
                            Ok::<i64, String>(1)
                        },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        move || {
                            cb_flag.store(true, Ordering::SeqCst);
                        },
                        "_core_test_reg_fail",
                    )
                    .map(Bound::unbind)
                })
                .expect("spawn");

            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "class BrokenFuture:\n",
                "    def add_done_callback(self, cb):\n",
                "        raise RuntimeError('custom callback registration failed')\n",
                "async def main():\n",
                "    loop = asyncio.get_running_loop()\n",
                "    orig = loop.create_future\n",
                "    loop.create_future = lambda: BrokenFuture()\n",
                "    try:\n",
                "        spawn()\n",
                "    except RuntimeError as exc:\n",
                "        return str(exc)\n",
                "    finally:\n",
                "        loop.create_future = orig\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let msg: String = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(msg, "custom callback registration failed");
            assert!(dropped.load(Ordering::SeqCst));
            assert!(!started.load(Ordering::SeqCst));
        });

        assert!(dropped.load(Ordering::SeqCst));
        assert!(!started.load(Ordering::SeqCst));
        assert!(!callback_called.load(Ordering::SeqCst));
    }

    #[test]
    fn spawn_with_future_passes_original_future_and_observes_cancellation() {
        Python::initialize();
        let observed_future_match = Arc::new(AtomicBool::new(false));
        let observed_cancelled_in_mapper = Arc::new(AtomicBool::new(false));
        let dropped_after_cancel = Arc::new(AtomicBool::new(false));

        let flag_match = Arc::clone(&observed_future_match);
        let flag_cancelled = Arc::clone(&observed_cancelled_in_mapper);
        let flag_drop = Arc::clone(&dropped_after_cancel);

        Python::attach(|py| {
            let captured_future: Arc<Mutex<Option<Py<PyAny>>>> = Arc::new(Mutex::new(None));
            let captured_for_spawn = Arc::clone(&captured_future);
            let spawn_ok =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let flag_m = Arc::clone(&flag_match);
                    let cap = Arc::clone(&captured_for_spawn);
                    let aw = spawn_rust_task_with_attr_and_future(
                        args.py(),
                        async { Ok::<i64, String>(42) },
                        move |py, fut, val| {
                            let is_same = cap
                                .lock()
                                .unwrap()
                                .as_ref()
                                .is_some_and(|saved| saved.bind(py).is(&fut));
                            flag_m.store(is_same, Ordering::SeqCst);
                            Ok(val.into_pyobject(py)?.into_any().unbind())
                        },
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_core_test_with_future",
                    )?;
                    *captured_for_spawn.lock().unwrap() = Some(aw.future_handle(args.py()));
                    Bound::new(args.py(), aw).map(Bound::unbind)
                })
                .expect("spawn_ok");

            let spawn_cancel =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let guard = DropFlag(Arc::clone(&flag_drop));
                    let flag_c = Arc::clone(&flag_cancelled);
                    let aw = spawn_rust_task_with_attr_and_future(
                        args.py(),
                        async move { Ok::<DropFlag, String>(guard) },
                        move |py, fut, guard| {
                            let cancelled = fut.call_method0("cancelled")?.extract::<bool>()?;
                            flag_c.store(cancelled, Ordering::SeqCst);
                            drop(guard);
                            Ok(42_i64.into_pyobject(py)?.into_any().unbind())
                        },
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_core_test_with_future",
                    )?;
                    Bound::new(args.py(), aw).map(Bound::unbind)
                })
                .expect("spawn_cancel");

            let globals = PyDict::new(py);
            globals.set_item("spawn_ok", spawn_ok).unwrap();
            globals.set_item("spawn_cancel", spawn_cancel).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    val = await spawn_ok()\n",
                "    assert val == 42\n",
                "    aw = spawn_cancel()\n",
                "    await asyncio.sleep(0.05)\n",
                "    del aw\n",
                "    await asyncio.sleep(0.05)\n",
                "asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
        });

        assert!(observed_future_match.load(Ordering::SeqCst));
        assert!(dropped_after_cancel.load(Ordering::SeqCst));
        assert!(!observed_cancelled_in_mapper.load(Ordering::SeqCst));
    }

    #[test]
    fn ready_ok_returns_value_without_loop_iteration() {
        Python::initialize();
        Python::attach(|py| {
            let make_ok =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    let py = args.py();
                    ready_ok(py, 123_i64.into_pyobject(py)?.into_any().unbind())
                })
                .expect("make_ok");

            let globals = PyDict::new(py);
            globals.set_item("make_ok", make_ok).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    loop = asyncio.get_running_loop()\n",
                "    ran = []\n",
                "    loop.call_soon(ran.append, 1)\n",
                "    val = await make_ok()\n",
                "    after_await = list(ran)\n",
                "    await asyncio.sleep(0)\n",
                "    after_sleep = list(ran)\n",
                "    return (val, after_await, after_sleep)\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let res: (i64, Vec<i64>, Vec<i64>) = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(res, (123, vec![], vec![1]));
        });
    }

    #[test]
    fn ready_err_raises_stored_error_without_loop_iteration() {
        Python::initialize();
        Python::attach(|py| {
            let make_err =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    ready_err(args.py(), pyo3::exceptions::PyValueError::new_err("boom"))
                })
                .expect("make_err");

            let globals = PyDict::new(py);
            globals.set_item("make_err", make_err).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    loop = asyncio.get_running_loop()\n",
                "    ran = []\n",
                "    loop.call_soon(ran.append, 1)\n",
                "    err_msg = None\n",
                "    try:\n",
                "        await make_err()\n",
                "    except ValueError as exc:\n",
                "        err_msg = str(exc)\n",
                "    after_await = list(ran)\n",
                "    await asyncio.sleep(0)\n",
                "    after_sleep = list(ran)\n",
                "    return (err_msg, after_await, after_sleep)\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let res: (String, Vec<i64>, Vec<i64>) = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(res, ("boom".to_string(), vec![], vec![1]));
        });
    }

    #[test]
    fn ready_ok_keeps_tuple_value_intact() {
        Python::initialize();
        Python::attach(|py| {
            let make_tuple =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    let py = args.py();
                    ready_ok(py, (1_i64, 2_i64).into_pyobject(py)?.into_any().unbind())
                })
                .expect("make_tuple");

            let globals = PyDict::new(py);
            globals.set_item("make_tuple", make_tuple).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    val = await make_tuple()\n",
                "    return (val, type(val) is tuple)\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let res: ((i64, i64), bool) = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(res, ((1, 2), true));
        });
    }

    #[test]
    fn ready_awaitable_can_be_awaited_twice() {
        Python::initialize();
        Python::attach(|py| {
            let make_ok =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    let py = args.py();
                    ready_ok(py, 123_i64.into_pyobject(py)?.into_any().unbind())
                })
                .expect("make_ok");

            let globals = PyDict::new(py);
            globals.set_item("make_ok", make_ok).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    obj = make_ok()\n",
                "    a = await obj\n",
                "    b = await obj\n",
                "    return (a, b)\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let res: (i64, i64) = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(res, (123, 123));
        });
    }

    #[test]
    fn ready_ok_needs_no_running_loop() {
        Python::initialize();
        Python::attach(|py| {
            let make_ok =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    let py = args.py();
                    ready_ok(py, 123_i64.into_pyobject(py)?.into_any().unbind())
                })
                .expect("make_ok");

            let globals = PyDict::new(py);
            globals.set_item("make_ok", make_ok).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "obj = make_ok()\n",
                "async def main():\n",
                "    return await obj\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let res: i64 = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(res, 123);
        });
    }

    #[test]
    fn ready_awaitable_works_with_wait_for() {
        Python::initialize();
        Python::attach(|py| {
            let make_ok =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    let py = args.py();
                    ready_ok(py, 123_i64.into_pyobject(py)?.into_any().unbind())
                })
                .expect("make_ok");

            let globals = PyDict::new(py);
            globals.set_item("make_ok", make_ok).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    return await asyncio.wait_for(make_ok(), 1)\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let res: i64 = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(res, 123);
        });
    }

    #[test]
    fn unawaited_drop_on_separate_os_thread_uses_call_soon_threadsafe_and_aborts() {
        Python::initialize();
        let dropped = Arc::new(AtomicBool::new(false));
        let completed = Arc::new(AtomicBool::new(false));
        let dropped_clone = Arc::clone(&dropped);
        let completed_clone = Arc::clone(&completed);

        Python::attach(|py| {
            let captured_aw: Arc<Mutex<Option<super::TaskAwaitable>>> = Arc::new(Mutex::new(None));
            let captured_fut: Arc<Mutex<Option<Py<PyAny>>>> = Arc::new(Mutex::new(None));
            let aw_for_spawn = Arc::clone(&captured_aw);
            let fut_for_spawn = Arc::clone(&captured_fut);

            let spawn =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let guard = DropFlag(Arc::clone(&dropped_clone));
                    let done = Arc::clone(&completed_clone);
                    let aw = spawn_rust_task_with_attr(
                        args.py(),
                        async move {
                            let _guard = guard;
                            tokio::time::sleep(Duration::from_secs(5)).await;
                            done.store(true, Ordering::SeqCst);
                            Ok::<i64, String>(1)
                        },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_core_test_off_thread_drop",
                    )?;
                    let py_fut = aw.future_handle(args.py());
                    *fut_for_spawn.lock().unwrap() = Some(py_fut.clone_ref(args.py()));
                    *aw_for_spawn.lock().unwrap() = Some(aw);
                    Ok::<_, PyErr>(py_fut)
                })
                .expect("spawn");

            let aw_for_drop = Arc::clone(&captured_aw);
            let drop_off_thread =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let aw = aw_for_drop
                        .lock()
                        .unwrap()
                        .take()
                        .expect("awaitable captured");
                    args.py().detach(move || {
                        std::thread::spawn(move || {
                            drop(aw);
                        })
                        .join()
                        .expect("off-thread drop panicked");
                    });
                    Ok::<_, PyErr>(())
                })
                .expect("drop_off_thread");

            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            globals
                .set_item("drop_off_thread", drop_off_thread)
                .unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    loop = asyncio.get_running_loop()\n",
                "    threadsafe_calls = []\n",
                "    orig_cst = loop.call_soon_threadsafe\n",
                "    def spy_cst(cb, *args, **kwargs):\n",
                "        threadsafe_calls.append(cb)\n",
                "        return orig_cst(cb, *args, **kwargs)\n",
                "    loop.call_soon_threadsafe = spy_cst\n",
                "    fut = spawn()\n",
                "    await asyncio.sleep(0.02)\n",
                "    drop_off_thread()\n",
                "    await asyncio.sleep(0.05)\n",
                "    return (fut.cancelled(), len(threadsafe_calls))\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();

            let (cancelled, threadsafe_count): (bool, usize) = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert!(cancelled);
            assert!(threadsafe_count >= 1);

            py.detach(|| {
                let deadline = Instant::now() + Duration::from_secs(1);
                while !dropped.load(Ordering::SeqCst) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(10));
                }
            });
        });

        assert!(dropped.load(Ordering::SeqCst));
        assert!(!completed.load(Ordering::SeqCst));
    }

    #[test]
    fn unawaited_drop_on_separate_os_thread_after_loop_closed_exits_cleanly() {
        Python::initialize();
        let dropped = Arc::new(AtomicBool::new(false));
        let dropped_clone = Arc::clone(&dropped);

        let leaked_aw: super::TaskAwaitable = Python::attach(|py| {
            let captured_aw: Arc<Mutex<Option<super::TaskAwaitable>>> = Arc::new(Mutex::new(None));
            let aw_for_spawn = Arc::clone(&captured_aw);
            let spawn =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let guard = DropFlag(Arc::clone(&dropped_clone));
                    let aw = spawn_rust_task_with_attr(
                        args.py(),
                        async move {
                            let _guard = guard;
                            tokio::time::sleep(Duration::from_secs(5)).await;
                            Ok::<i64, String>(1)
                        },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_core_test_closed_loop_drop",
                    )?;
                    *aw_for_spawn.lock().unwrap() = Some(aw);
                    Ok::<_, PyErr>(())
                })
                .expect("spawn");

            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    spawn()\n",
                "asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            captured_aw
                .lock()
                .unwrap()
                .take()
                .expect("awaitable captured")
        });

        std::thread::spawn(move || {
            drop(leaked_aw);
        })
        .join()
        .expect("closed-loop off-thread drop panicked");

        let deadline = Instant::now() + Duration::from_secs(1);
        while !dropped.load(Ordering::SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn unawaited_drop_on_owning_loop_avoids_unretrieved_exception_warning() {
        Python::initialize();
        Python::attach(|py| {
            let spawn_err =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    spawn_rust_task_with_attr(
                        args.py(),
                        async {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            Err::<i64, String>("unretrieved boom".to_string())
                        },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyValueError::new_err(e),
                        "_core_test_no_unretrieved",
                    )
                })
                .expect("spawn_err");

            let globals = PyDict::new(py);
            globals.set_item("spawn_err", spawn_err).unwrap();
            let script = CString::new(concat!(
                "import asyncio, gc\n",
                "async def main():\n",
                "    loop = asyncio.get_running_loop()\n",
                "    unhandled = []\n",
                "    loop.set_exception_handler(lambda _l, ctx: unhandled.append(ctx))\n",
                "    aw = spawn_err()\n",
                "    del aw\n",
                "    gc.collect()\n",
                "    await asyncio.sleep(0.08)\n",
                "    gc.collect()\n",
                "    return len(unhandled)\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let unhandled: usize = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(unhandled, 0);
        });
    }

    #[cfg(unix)]
    type TrackedRings<K> = Arc<Mutex<Vec<(K, std::sync::Weak<super::CompletionRing>)>>>;

    #[cfg(unix)]
    fn assert_ring_dropped(weak: &std::sync::Weak<super::CompletionRing>, context: &str) {
        // The Tokio worker drops its `Arc<CompletionRing>` immediately after `completion.push`.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while weak.strong_count() > 0 && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert_eq!(
            weak.strong_count(),
            0,
            "CompletionRing (and its Notifier FD) leaked: {context}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn repeated_asyncio_run_closes_completion_ring_fds_without_leak() {
        Python::initialize();
        Python::attach(|py| {
            let spawn = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                spawn_rust_task_with_attr(
                    args.py(),
                    async { Ok::<i64, String>(7) },
                    |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                    |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                    "_core_test_fd_leak",
                )
            })
            .expect("spawn");

            let tracked: TrackedRings<i32> = Arc::new(Mutex::new(Vec::new()));
            let tracked_for_record = Arc::clone(&tracked);
            let record =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let drainer = args.get_item(0)?.cast_into::<super::CompletionDrainer>()?;
                    let fd = drainer.get().registered_fd.load(Ordering::Acquire);
                    tracked_for_record
                        .lock()
                        .unwrap()
                        .push((fd, Arc::downgrade(&drainer.get().ring)));
                    Ok::<_, PyErr>(())
                })
                .expect("record");

            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            globals.set_item("record", record).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def run_once():\n",
                "    assert await spawn() == 7\n",
                "    record(asyncio.get_running_loop()._core_test_fd_leak)\n",
                "for _ in range(50):\n",
                "    asyncio.run(run_once())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();

            let rings = std::mem::take(&mut *tracked.lock().unwrap());
            assert_eq!(rings.len(), 50);
            for (idx, (fd, weak)) in rings.iter().enumerate() {
                assert!(*fd >= 0, "iteration {idx} should register a notifier FD");
                assert_ring_dropped(weak, &format!("asyncio.run iteration {idx}"));
            }
        });
    }

    #[cfg(unix)]
    #[test]
    fn loop_close_unregisters_reader_clears_attr_and_closes_notifier_fd_synchronously() {
        Python::initialize();
        Python::attach(|py| {
            let spawn = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                spawn_rust_task_with_attr(
                    args.py(),
                    async { Ok::<i64, String>(11) },
                    |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                    |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                    "_core_test_close_sync",
                )
            })
            .expect("spawn");

            let captured_weak_ring: Arc<Mutex<Option<std::sync::Weak<super::CompletionRing>>>> =
                Arc::new(Mutex::new(None));
            let weak_ring_for_inspect = Arc::clone(&captured_weak_ring);
            let get_fd =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let drainer = args.get_item(0)?.cast_into::<super::CompletionDrainer>()?;
                    let fd = drainer.get().registered_fd.load(Ordering::Acquire);
                    *weak_ring_for_inspect.lock().unwrap() =
                        Some(Arc::downgrade(&drainer.get().ring));
                    Ok::<_, PyErr>(fd)
                })
                .expect("get_fd");

            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            globals.set_item("get_fd", get_fd).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "loop = asyncio.new_event_loop()\n",
                "removed_fds = []\n",
                "orig_remove = loop.remove_reader\n",
                "def spy_remove(fd):\n",
                "    removed_fds.append(fd)\n",
                "    return orig_remove(fd)\n",
                "loop.remove_reader = spy_remove\n",
                "orig_close = loop.close\n",
                "def custom_close():\n",
                "    orig_close()\n",
                "    return 'closed-ok'\n",
                "loop.close = custom_close\n",
                "running_close_error = False\n",
                "async def work():\n",
                "    global running_close_error\n",
                "    assert await spawn() == 11\n",
                "    try:\n",
                "        loop.close()\n",
                "    except RuntimeError:\n",
                "        running_close_error = True\n",
                "    assert await spawn() == 11\n",
                "loop.run_until_complete(work())\n",
                "registered_fd = get_fd(loop._core_test_close_sync)\n",
                "close_ret = loop.close()\n",
                "result = (running_close_error, registered_fd, removed_fds, hasattr(loop, '_core_test_close_sync'), loop.is_closed(), close_ret)\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();

            let (running_err, fd, removed_fds, has_attr, is_closed, close_ret): (
                bool,
                i32,
                Vec<i32>,
                bool,
                bool,
                String,
            ) = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();

            assert!(running_err);
            assert!(fd >= 0);
            assert_eq!(removed_fds, vec![fd]);
            assert!(!has_attr);
            assert!(is_closed);
            assert_eq!(close_ret, "closed-ok");
            let weak_ring = captured_weak_ring
                .lock()
                .unwrap()
                .take()
                .expect("weak ring captured");
            assert_ring_dropped(&weak_ring, "synchronous loop.close()");
        });
    }

    #[cfg(unix)]
    #[test]
    fn loop_close_hook_handles_gc_cycle_delattr_failure_wrapper_and_readonly_close() {
        Python::initialize();
        Python::attach(|py| {
            let spawn = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                spawn_rust_task_with_attr(
                    args.py(),
                    async { Ok::<i64, String>(19) },
                    |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                    |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                    "_core_test_hook_edge",
                )
            })
            .expect("spawn");

            let captured: TrackedRings<String> = Arc::new(Mutex::new(Vec::new()));
            let captured_ref = Arc::clone(&captured);
            let record =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let label: String = args.get_item(0)?.extract()?;
                    let drainer = args.get_item(1)?.cast_into::<super::CompletionDrainer>()?;
                    captured_ref
                        .lock()
                        .unwrap()
                        .push((label, Arc::downgrade(&drainer.get().ring)));
                    Ok::<_, PyErr>(())
                })
                .expect("record");

            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            globals.set_item("record", record).unwrap();
            let script = CString::new(concat!(
                "import asyncio, gc, importlib.util, warnings, weakref\n",
                "async def work():\n",
                "    assert await spawn() == 19\n",
                "\n",
                "def make_cyclic_loop():\n",
                "    lp = asyncio.new_event_loop()\n",
                "    def wrap():\n",
                "        return type(lp).close(lp)\n",
                "    lp.close = wrap\n",
                "    lp.run_until_complete(work())\n",
                "    record('gc_cycle', lp._core_test_hook_edge)\n",
                "    return weakref.ref(lp)\n",
                "with warnings.catch_warnings():\n",
                "    warnings.simplefilter('ignore', ResourceWarning)\n",
                "    wr_cycle = make_cyclic_loop()\n",
                "    gc.collect()\n",
                "assert wr_cycle() is None, 'cyclic loop was not collected by GC'\n",
                "\n",
                "_probe_loop = asyncio.new_event_loop()\n",
                "BaseLoop = type(_probe_loop)\n",
                "_probe_loop.close()\n",
                "class NoDelCloseLoop(BaseLoop):\n",
                "    def __delattr__(self, name):\n",
                "        if name == 'close':\n",
                "            raise AttributeError('cannot delete close')\n",
                "        super().__delattr__(name)\n",
                "lp_nodel = NoDelCloseLoop()\n",
                "lp_nodel.run_until_complete(work())\n",
                "record('no_del', lp_nodel._core_test_hook_edge)\n",
                "lp_nodel.close()\n",
                "assert lp_nodel.is_closed()\n",
                "assert not hasattr(lp_nodel, '_core_test_hook_edge')\n",
                "\n",
                "class SilentNoDelCloseLoop(BaseLoop):\n",
                "    def __delattr__(self, name):\n",
                "        if name == 'close':\n",
                "            return\n",
                "        super().__delattr__(name)\n",
                "lp_silent = SilentNoDelCloseLoop()\n",
                "lp_silent.run_until_complete(work())\n",
                "record('silent_no_del', lp_silent._core_test_hook_edge)\n",
                "lp_silent.close()\n",
                "assert lp_silent.is_closed()\n",
                "\n",
                "lp_wrap = asyncio.new_event_loop()\n",
                "lp_wrap.run_until_complete(work())\n",
                "record('wrapped', lp_wrap._core_test_hook_edge)\n",
                "saved_hook = lp_wrap.close\n",
                "outer_calls = []\n",
                "def outer_hook():\n",
                "    outer_calls.append(1)\n",
                "    return saved_hook()\n",
                "lp_wrap.close = outer_hook\n",
                "saved_hook()\n",
                "assert lp_wrap.close is outer_hook, 'saved hook clobbered outer wrapper'\n",
                "assert lp_wrap.is_closed()\n",
                "\n",
                "lp_wrap_orig = asyncio.new_event_loop()\n",
                "orig_wrap_calls = []\n",
                "def orig_wrap_close():\n",
                "    orig_wrap_calls.append(1)\n",
                "    return type(lp_wrap_orig).close(lp_wrap_orig)\n",
                "lp_wrap_orig.close = orig_wrap_close\n",
                "lp_wrap_orig.run_until_complete(work())\n",
                "record('wrapped_orig', lp_wrap_orig._core_test_hook_edge)\n",
                "saved_orig_hook = lp_wrap_orig.close\n",
                "def outer_orig_hook():\n",
                "    return saved_orig_hook()\n",
                "lp_wrap_orig.close = outer_orig_hook\n",
                "lp_wrap_orig.close()\n",
                "lp_wrap_orig.close()\n",
                "assert orig_wrap_calls == [1, 1], orig_wrap_calls\n",
                "assert lp_wrap_orig.close is outer_orig_hook\n",
                "\n",
                "class RejectRestoreCloseLoop(BaseLoop):\n",
                "    def __init__(self):\n",
                "        super().__init__()\n",
                "        self.block_close_set = False\n",
                "    def __setattr__(self, name, value):\n",
                "        if name == 'close' and getattr(self, 'block_close_set', False):\n",
                "            raise AttributeError('cannot restore close')\n",
                "        super().__setattr__(name, value)\n",
                "lp_reject = RejectRestoreCloseLoop()\n",
                "orig_reject_calls = []\n",
                "def orig_reject_close():\n",
                "    orig_reject_calls.append(1)\n",
                "    return BaseLoop.close(lp_reject)\n",
                "lp_reject.close = orig_reject_close\n",
                "lp_reject.run_until_complete(work())\n",
                "record('reject_restore', lp_reject._core_test_hook_edge)\n",
                "lp_reject.block_close_set = True\n",
                "lp_reject.close()\n",
                "lp_reject.close()\n",
                "assert orig_reject_calls == [1, 1], orig_reject_calls\n",
                "\n",
                "class ReadOnlyCloseLoop(BaseLoop):\n",
                "    def __setattr__(self, name, value):\n",
                "        if name == 'close':\n",
                "            raise AttributeError('close is read-only')\n",
                "        super().__setattr__(name, value)\n",
                "def run_readonly():\n",
                "    lp = ReadOnlyCloseLoop()\n",
                "    lp.run_until_complete(work())\n",
                "    record('readonly', lp._core_test_hook_edge)\n",
                "    lp.close()\n",
                "    return weakref.ref(lp)\n",
                "wr_ro = run_readonly()\n",
                "gc.collect()\n",
                "assert wr_ro() is None\n",
                "\n",
                "lp_ro_live = ReadOnlyCloseLoop()\n",
                "lp_ro_live.run_until_complete(work())\n",
                "record('readonly_live', lp_ro_live._core_test_hook_edge)\n",
                "lp_ro_live.close()\n",
                "delattr(lp_ro_live, '_core_test_hook_edge')\n",
                "gc.collect()\n",
                "\n",
                "for mod_name in ('uvloop', 'rloop', 'zuvloop'):\n",
                "    if importlib.util.find_spec(mod_name) is None:\n",
                "        continue\n",
                "    mod = __import__(mod_name)\n",
                "    lp_ext = mod.new_event_loop()\n",
                "    lp_ext.run_until_complete(work())\n",
                "    record(mod_name, lp_ext._core_test_hook_edge)\n",
                "    lp_ext.close()\n",
                "    assert lp_ext.is_closed()\n",
                "    if mod_name != 'zuvloop':\n",
                "        assert not hasattr(lp_ext, '_core_test_hook_edge')\n",
                "    del lp_ext\n",
                "    gc.collect()\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();

            let entries = std::mem::take(&mut *captured.lock().unwrap());
            assert!(entries.len() >= 8);
            for (label, weak) in &entries {
                assert_ring_dropped(weak, label);
            }
            assert!(globals.get_item("lp_ro_live").unwrap().is_some());
        });
    }

    #[test]
    fn format_runtime_thread_name_and_worker_resolution() {
        let labels = [
            "bigquery",
            "databricks",
            "db2",
            "duckdb",
            "mongodb",
            "mssql",
            "mysql",
            "oracle",
            "postgres",
            "py",
            "redis",
            "spanner",
            "sqlite",
            "storage",
            "sybase",
            "valkey",
        ];
        for label in labels {
            let formatted = super::format_runtime_thread_name(Some(label));
            assert_eq!(formatted, format!("vtb-{label}"));
            assert!(
                formatted.len() <= 15,
                "{formatted} exceeds 15-byte OS thread name limit"
            );
        }
        assert_eq!(super::format_runtime_thread_name(None), "vtb-core-rt");
        assert_eq!(super::format_runtime_thread_name(Some("")), "vtb-core-rt");

        let blocking = super::RuntimeConfig {
            label: "sqlite",
            default_workers: Some(1),
            max_blocking_threads: None,
        };
        let async_io = super::RuntimeConfig {
            label: "postgres",
            default_workers: None,
            max_blocking_threads: None,
        };
        assert_eq!(
            super::resolve_runtime_worker_threads(Some(&blocking), None, 48),
            1
        );
        assert_eq!(
            super::resolve_runtime_worker_threads(Some(&blocking), Some(" 3 "), 48),
            3
        );
        assert_eq!(
            super::resolve_runtime_worker_threads(None, Some(" 4\n"), 48),
            4
        );
        assert_eq!(super::resolve_max_blocking_threads(None), None);
        assert_eq!(super::resolve_max_blocking_threads(Some(&async_io)), None);
        let capped = super::RuntimeConfig {
            label: "sqlite",
            default_workers: Some(1),
            max_blocking_threads: Some(0),
        };
        assert_eq!(super::resolve_max_blocking_threads(Some(&capped)), Some(1));
        let capped_64 = super::RuntimeConfig {
            label: "sqlite",
            default_workers: Some(1),
            max_blocking_threads: Some(64),
        };
        assert_eq!(
            super::resolve_max_blocking_threads(Some(&capped_64)),
            Some(64)
        );
        let current_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        super::set_embedded_runtime_handle(current_rt.handle().clone());
        assert!(super::EMBEDDED_RUNTIME_HANDLE.get().is_none());
        assert_eq!(
            super::resolve_runtime_worker_threads(Some(&async_io), None, 48),
            4
        );
        assert_eq!(
            super::resolve_runtime_worker_threads(Some(&async_io), None, 3),
            3
        );
        assert_eq!(super::resolve_runtime_worker_threads(None, None, 1), 2);
        assert_eq!(super::resolve_runtime_worker_threads(None, Some("0"), 8), 1);
        assert_eq!(
            super::resolve_runtime_worker_threads(None, Some("128"), 8),
            64
        );
    }

    #[test]
    #[ignore = "profiling helper for native-completion-bridge ch01:t03"]
    fn bridge_stage_costs() {
        Python::initialize();
        Python::attach(|py| {
            let backends = ["asyncio", "uvloop", "rloop", "zuvloop"];
            let rounds: usize = 5;
            let ops_per_round: usize = 2_000;
            let burst_size: usize = 64;
            let attr_name: &'static str = "_vertebra_stage_profile_drainer";
            let attr_str = pyo3::types::PyString::intern(py, attr_name);

            let mut clock_samples = Vec::with_capacity(rounds);
            for _ in 0..rounds {
                let mut acc = 0_u128;
                for _ in 0..ops_per_round {
                    let t0 = Instant::now();
                    acc += t0.elapsed().as_nanos();
                }
                clock_samples.push(acc as f64 / ops_per_round as f64);
            }
            clock_samples.sort_by(f64::total_cmp);
            let clock_ns = clock_samples[rounds / 2];

            let median = |mut vals: Vec<f64>| -> f64 {
                vals.sort_by(f64::total_cmp);
                vals[vals.len() / 2]
            };

            let importlib = py.import("importlib.util").unwrap();
            let asyncio = py.import("asyncio").unwrap();

            for backend in backends {
                if backend != "asyncio"
                    && importlib
                        .call_method1("find_spec", (backend,))
                        .unwrap()
                        .is_none()
                {
                    println!("backend={backend} status=skipped");
                    continue;
                }
                let loop_obj = if backend == "asyncio" {
                    asyncio.call_method0("new_event_loop").unwrap()
                } else {
                    py.import(backend)
                        .unwrap()
                        .call_method0("new_event_loop")
                        .unwrap()
                };
                asyncio
                    .call_method1("set_event_loop", (&loop_obj,))
                    .unwrap();
                let ring = ensure_completion_ring(py, &loop_obj, attr_name).unwrap();
                let drainer = loop_obj
                    .getattr(&attr_str)
                    .unwrap()
                    .cast_into::<super::CompletionDrainer>()
                    .unwrap();
                let create_future = pyo3::intern!(py, "create_future");
                let add_done_cb = pyo3::intern!(py, "add_done_callback");
                let set_result = pyo3::intern!(py, "set_result");
                let loop_thread = std::thread::current().id();

                let mut lookup_rounds = Vec::with_capacity(rounds);
                let mut alloc_rounds = Vec::with_capacity(rounds);
                let mut enqueue_seq_rounds = Vec::with_capacity(rounds);
                let mut drain_seq_rounds = Vec::with_capacity(rounds);
                let mut enqueue_burst_rounds = Vec::with_capacity(rounds);
                let mut drain_burst_rounds = Vec::with_capacity(rounds);
                let mut get_loop_rounds = Vec::with_capacity(rounds);
                let run_get_loop = PyCFunction::new_closure(
                    py,
                    None,
                    None,
                    move |args: &Bound<'_, PyTuple>, _| -> PyResult<f64> {
                        let py = args.py();
                        let t0 = Instant::now();
                        for _ in 0..ops_per_round {
                            let lp = super::get_running_loop(py)?;
                            std::hint::black_box(lp);
                        }
                        Ok(t0.elapsed().as_nanos() as f64 / ops_per_round as f64)
                    },
                )
                .unwrap();
                let globals = PyDict::new(py);
                globals.set_item("measure_get_loop", run_get_loop).unwrap();
                let coro_script =
                    CString::new("async def _probe_gl():\n    return measure_get_loop()\n")
                        .unwrap();
                py.run(&coro_script, Some(&globals), None).unwrap();
                let probe_gl = globals.get_item("_probe_gl").unwrap().unwrap();

                for round in 0..=rounds {
                    for _ in 0..ops_per_round {
                        let r = ensure_completion_ring(py, &loop_obj, attr_name).unwrap();
                        std::hint::black_box(r);
                    }

                    let t_lookup = Instant::now();
                    for _ in 0..ops_per_round {
                        let r = ensure_completion_ring(py, &loop_obj, attr_name).unwrap();
                        std::hint::black_box(r);
                    }
                    let lookup_ns = t_lookup.elapsed().as_nanos() as f64 / ops_per_round as f64;

                    let mut get_loop_ns = f64::NAN;
                    if let Ok(coro) = probe_gl.call0()
                        && let Ok(val) = loop_obj.call_method1("run_until_complete", (coro,))
                    {
                        get_loop_ns = val.extract::<f64>().unwrap_or(f64::NAN);
                    }

                    let mut built_futs = Vec::with_capacity(ops_per_round);
                    let mut built_awaitables = Vec::with_capacity(ops_per_round);
                    let t_alloc = Instant::now();
                    for _ in 0..ops_per_round {
                        let fut = loop_obj.call_method0(create_future).unwrap();
                        let state = super::CancelState::new();
                        let canceller = Py::new(
                            py,
                            super::TaskCanceller {
                                state: Arc::clone(&state),
                            },
                        )
                        .unwrap();
                        fut.call_method1(add_done_cb, (canceller.bind(py),))
                            .unwrap();
                        let fut_unbound = fut.unbind();
                        let awaitable = Py::new(
                            py,
                            super::TaskAwaitable {
                                future: fut_unbound.clone_ref(py),
                                loop_thread,
                                state,
                            },
                        )
                        .unwrap();
                        built_futs.push(fut_unbound);
                        built_awaitables.push(awaitable);
                    }
                    let alloc_ns = t_alloc.elapsed().as_nanos() as f64 / ops_per_round as f64;
                    for fut in &built_futs {
                        let _ = fut.bind(py).call_method1(set_result, (py.None(),));
                    }
                    drop(built_awaitables);
                    drop(built_futs);
                    let stop_fn = loop_obj.getattr("stop").unwrap();
                    loop_obj.call_method1("call_soon", (&stop_fn,)).unwrap();
                    loop_obj.call_method0("run_forever").unwrap();

                    let mut seq_items: Vec<super::CompletedTask> =
                        Vec::with_capacity(ops_per_round);
                    for _ in 0..ops_per_round {
                        let fut = loop_obj.call_method0(create_future).unwrap().unbind();
                        seq_items.push(super::CompletedTask {
                            future: fut,
                            produce: Box::new(|py, _| Ok(py.None())),
                        });
                    }
                    let mut push_seq_total = 0_u128;
                    let mut drain_seq_total = 0_u128;
                    for item in seq_items {
                        let tp = Instant::now();
                        assert!(ring.completion.push(item));
                        push_seq_total += tp.elapsed().as_nanos();
                        let td = Instant::now();
                        drainer.get().__call__(py).unwrap();
                        drain_seq_total += td.elapsed().as_nanos();
                    }
                    let enqueue_seq_ns =
                        (push_seq_total as f64 / ops_per_round as f64 - clock_ns).max(0.0);
                    let drain_seq_ns =
                        (drain_seq_total as f64 / ops_per_round as f64 - clock_ns).max(0.0);

                    let bursts = ops_per_round / burst_size;
                    let total_burst_ops = bursts * burst_size;
                    let mut burst_batches: Vec<Vec<super::CompletedTask>> =
                        Vec::with_capacity(bursts);
                    for _ in 0..bursts {
                        let mut batch = Vec::with_capacity(burst_size);
                        for _ in 0..burst_size {
                            let fut = loop_obj.call_method0(create_future).unwrap().unbind();
                            batch.push(super::CompletedTask {
                                future: fut,
                                produce: Box::new(|py, _| Ok(py.None())),
                            });
                        }
                        burst_batches.push(batch);
                    }
                    let mut push_burst_total = 0_u128;
                    let mut drain_burst_total = 0_u128;
                    for batch in burst_batches {
                        let tp = Instant::now();
                        for (idx, item) in batch.into_iter().enumerate() {
                            assert_eq!(ring.completion.push(item), idx == 0);
                        }
                        push_burst_total += tp.elapsed().as_nanos();
                        let td = Instant::now();
                        drainer.get().__call__(py).unwrap();
                        drain_burst_total += td.elapsed().as_nanos();
                    }
                    let enqueue_burst_ns = (push_burst_total as f64 - bursts as f64 * clock_ns)
                        .max(0.0)
                        / total_burst_ops as f64;
                    let drain_burst_ns = (drain_burst_total as f64 - bursts as f64 * clock_ns)
                        .max(0.0)
                        / total_burst_ops as f64;

                    if round > 0 {
                        lookup_rounds.push(lookup_ns);
                        alloc_rounds.push(alloc_ns);
                        enqueue_seq_rounds.push(enqueue_seq_ns);
                        drain_seq_rounds.push(drain_seq_ns);
                        enqueue_burst_rounds.push(enqueue_burst_ns);
                        drain_burst_rounds.push(drain_burst_ns);
                        get_loop_rounds.push(get_loop_ns);
                    }
                }

                println!(
                    "backend={backend} clock_ns={clock_ns:.1} get_running_loop_ns={:.1} lookup_ns={:.1} alloc_ns={:.1} enqueue_seq_ns={:.1} drain_seq_ns={:.1} enqueue_burst64_ns={:.1} drain_burst64_ns={:.1}",
                    median(get_loop_rounds),
                    median(lookup_rounds),
                    median(alloc_rounds),
                    median(enqueue_seq_rounds),
                    median(drain_seq_rounds),
                    median(enqueue_burst_rounds),
                    median(drain_burst_rounds),
                );
                drop(drainer);
                drop(ring);
                loop_obj.call_method0("close").unwrap();
            }
            asyncio
                .call_method1("set_event_loop", (py.None(),))
                .unwrap();
        });
    }
}
