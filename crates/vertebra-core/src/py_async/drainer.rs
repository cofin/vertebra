use std::panic::{AssertUnwindSafe, catch_unwind};
#[cfg(unix)]
use std::sync::atomic::AtomicI32;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};

use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{
    PyCFunction, PyDict, PyString, PyTuple, PyWeakref, PyWeakrefMethods, PyWeakrefReference,
};
use pyo3::{PyTraverseError, PyVisit};

use super::awaitable::{AwaitableOutcome, CompletedTask, TaskHandle};
use super::{make_task_panic_err, panic_message};
use crate::notify::AsyncCompletionQueue;
#[cfg(unix)]
use crate::notify::Notifier;

pub(super) struct CompletionRing {
    pub(super) completion: AsyncCompletionQueue<CompletedTask>,
    pub(super) fallback_wakeup: Mutex<Option<(Py<PyWeakref>, &'static str)>>,
}

impl CompletionRing {
    pub(super) fn discard_pending(&self, _py: Python<'_>) {
        let mut batch = Vec::new();
        while self.completion.drain_into(&mut batch) {
            batch.clear();
        }
    }

    pub(super) fn signal_fallback(&self) {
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
    pub(super) ring: Arc<CompletionRing>,
    batch: Mutex<Vec<CompletedTask>>,
    #[cfg(unix)]
    pub(super) registered_fd: AtomicI32,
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
    pub(super) fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        const MAX_DRAIN_ROUNDS: usize = 4;
        let mut batch = {
            let mut guard = self.batch.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard)
        };
        let mut emptied = false;
        for _ in 0..MAX_DRAIN_ROUNDS {
            if !self.ring.completion.drain_into(&mut batch) {
                emptied = true;
                break;
            }
            for item in batch.drain(..) {
                if item.core.is_cancelled() {
                    continue;
                }
                let handle = TaskHandle {
                    core: Arc::clone(&item.core),
                };
                let res = catch_unwind(AssertUnwindSafe(|| (item.produce)(py, &handle)));
                let outcome = match res {
                    Ok(Ok(val)) => AwaitableOutcome::Done(val),
                    Ok(Err(err)) => AwaitableOutcome::Failed(err.into_value(py).into_any()),
                    Err(payload) => {
                        let err = make_task_panic_err(py, panic_message(payload));
                        AwaitableOutcome::Failed(err.into_value(py).into_any())
                    }
                };
                item.core.complete(py, outcome, true);
            }
        }
        batch.clear();
        let mut guard = self.batch.lock().unwrap_or_else(|e| e.into_inner());
        if guard.capacity() < batch.capacity() {
            *guard = batch;
        }
        drop(guard);
        if !emptied && self.ring.completion.notifier().is_none() {
            self.ring.signal_fallback();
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

pub(super) fn install_loop_close_hook(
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

pub(super) fn ensure_completion_ring(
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
