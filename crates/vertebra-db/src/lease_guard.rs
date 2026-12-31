//! RAII guard and thread-safe slot owning one Python broker lease release callable.

use std::sync::{Mutex, PoisonError};

use pyo3::prelude::*;

/// Owns a single Python release callable for a broker lease and invokes it at most once.
///
/// The callable is invoked explicitly via [`LeaseGuard::release`] or automatically when the
/// guard is dropped. Because `Py<PyAny>` is `Send`, the guard may be moved to and dropped on
/// worker threads.
#[derive(Debug)]
pub struct LeaseGuard {
    release: Option<Py<PyAny>>,
}

impl LeaseGuard {
    /// Wrap a zero-argument Python callable that releases a broker lease.
    #[must_use]
    pub fn new(release: Py<PyAny>) -> Self {
        Self {
            release: Some(release),
        }
    }

    /// Invoke the stored release callable at most once, reporting Python exceptions as unraisable.
    pub fn release(&mut self, py: Python<'_>) {
        if let Some(callable) = self.release.take()
            && let Err(err) = callable.call0(py)
        {
            err.write_unraisable(py, Some(callable.bind(py)));
        }
    }

    /// Return `true` while the guard still owns an unreleased callable.
    #[must_use]
    pub fn is_held(&self) -> bool {
        self.release.is_some()
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        if self.release.is_none() {
            return;
        }
        let _ = Python::try_attach(|py| self.release(py));
    }
}

/// Thread-safe slot holding at most one connection-scoped [`LeaseGuard`].
///
/// Replacing, releasing, or dropping the slot invokes any previously held guard's release
/// callable outside the internal mutex lock so Python callbacks can never deadlock against the
/// slot.
#[derive(Debug, Default)]
pub struct LeaseSlot {
    inner: Mutex<Option<LeaseGuard>>,
}

impl LeaseSlot {
    /// Create an empty lease slot.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            inner: Mutex::new(None),
        }
    }

    /// Store `guard` in this slot, releasing any previously held guard outside the mutex lock.
    pub fn attach(&self, py: Python<'_>, guard: LeaseGuard) {
        let prior = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .replace(guard);
        if let Some(mut prior) = prior {
            prior.release(py);
        }
    }

    /// Release any held guard outside the mutex lock; no-op when empty.
    pub fn release(&self, py: Python<'_>) {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(mut guard) = guard {
            guard.release(py);
        }
    }

    /// Return `true` while the slot holds an unreleased [`LeaseGuard`].
    #[must_use]
    pub fn is_held(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .is_some_and(LeaseGuard::is_held)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pyo3::exceptions::PyRuntimeError;
    use pyo3::prelude::*;
    use pyo3::types::{PyCFunction, PyTuple};

    use super::{LeaseGuard, LeaseSlot};

    fn assert_send<T: Send>() {}
    fn assert_send_sync<T: Send + Sync>() {}

    fn counting_callable(py: Python<'_>, counter: Arc<AtomicUsize>) -> Py<PyAny> {
        PyCFunction::new_closure(py, None, None, move |_args: &Bound<'_, PyTuple>, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok::<(), PyErr>(())
        })
        .expect("counting callable")
        .into_any()
        .unbind()
    }

    #[test]
    fn lease_guard_is_send() {
        assert_send::<LeaseGuard>();
    }

    #[test]
    fn lease_guard_release_once() {
        Python::initialize();
        let calls = Arc::new(AtomicUsize::new(0));
        Python::attach(|py| {
            let mut guard = LeaseGuard::new(counting_callable(py, Arc::clone(&calls)));
            assert!(guard.is_held());
            guard.release(py);
            assert!(!guard.is_held());
            guard.release(py);
            assert!(!guard.is_held());
        });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn lease_guard_drop_releases() {
        Python::initialize();
        let calls = Arc::new(AtomicUsize::new(0));
        Python::attach(|py| {
            let guard = LeaseGuard::new(counting_callable(py, Arc::clone(&calls)));
            assert!(guard.is_held());
            drop(guard);
        });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn lease_guard_drop_releases_from_worker_thread() {
        Python::initialize();
        let calls = Arc::new(AtomicUsize::new(0));
        let guard = Python::attach(|py| LeaseGuard::new(counting_callable(py, Arc::clone(&calls))));
        std::thread::spawn(move || {
            drop(guard);
        })
        .join()
        .expect("worker thread join");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn lease_guard_drop_after_release() {
        Python::initialize();
        let calls = Arc::new(AtomicUsize::new(0));
        Python::attach(|py| {
            let mut guard = LeaseGuard::new(counting_callable(py, Arc::clone(&calls)));
            guard.release(py);
            assert!(!guard.is_held());
            drop(guard);
        });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn lease_guard_error_in_callable_does_not_panic() {
        Python::initialize();
        Python::attach(|py| {
            let failing =
                PyCFunction::new_closure(py, None, None, |_args: &Bound<'_, PyTuple>, _| {
                    Err::<(), PyErr>(PyRuntimeError::new_err("broker release failed"))
                })
                .expect("failing callable")
                .into_any()
                .unbind();
            let mut guard = LeaseGuard::new(failing);
            assert!(guard.is_held());
            guard.release(py);
            assert!(!guard.is_held());
        });
    }

    #[test]
    fn lease_slot_is_send_and_sync() {
        assert_send_sync::<LeaseSlot>();
    }

    #[test]
    fn lease_slot_replacement_releases_previous_guard_once() {
        Python::initialize();
        let first_calls = Arc::new(AtomicUsize::new(0));
        let second_calls = Arc::new(AtomicUsize::new(0));
        Python::attach(|py| {
            let slot = LeaseSlot::new();
            assert!(!slot.is_held());

            slot.attach(
                py,
                LeaseGuard::new(counting_callable(py, Arc::clone(&first_calls))),
            );
            assert!(slot.is_held());
            assert_eq!(first_calls.load(Ordering::SeqCst), 0);

            slot.attach(
                py,
                LeaseGuard::new(counting_callable(py, Arc::clone(&second_calls))),
            );
            assert!(slot.is_held());
            assert_eq!(first_calls.load(Ordering::SeqCst), 1);
            assert_eq!(second_calls.load(Ordering::SeqCst), 0);

            slot.release(py);
            assert!(!slot.is_held());
        });
        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(second_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn lease_slot_release_runs_at_most_once() {
        Python::initialize();
        let calls = Arc::new(AtomicUsize::new(0));
        Python::attach(|py| {
            let slot = LeaseSlot::new();
            slot.release(py);
            assert!(!slot.is_held());

            slot.attach(
                py,
                LeaseGuard::new(counting_callable(py, Arc::clone(&calls))),
            );
            assert!(slot.is_held());
            slot.release(py);
            assert!(!slot.is_held());
            slot.release(py);
            assert!(!slot.is_held());
        });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn lease_slot_drop_releases_held_guard() {
        Python::initialize();
        let calls = Arc::new(AtomicUsize::new(0));
        let slot = Python::attach(|py| {
            let slot = LeaseSlot::new();
            slot.attach(
                py,
                LeaseGuard::new(counting_callable(py, Arc::clone(&calls))),
            );
            assert!(slot.is_held());
            slot
        });
        std::thread::spawn(move || {
            drop(slot);
        })
        .join()
        .expect("worker thread join");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn lease_slot_releases_outside_mutex_lock() {
        Python::initialize();
        let slot = Arc::new(LeaseSlot::new());
        let observed_held = Arc::new(AtomicUsize::new(0));
        Python::attach(|py| {
            let slot_for_cb = Arc::clone(&slot);
            let observed_for_cb = Arc::clone(&observed_held);
            let reentrant =
                PyCFunction::new_closure(py, None, None, move |_args: &Bound<'_, PyTuple>, _| {
                    if slot_for_cb.is_held() {
                        observed_for_cb.fetch_add(1, Ordering::SeqCst);
                    }
                    Ok::<(), PyErr>(())
                })
                .expect("reentrant callable")
                .into_any()
                .unbind();

            let replacement_calls = Arc::new(AtomicUsize::new(0));
            slot.attach(py, LeaseGuard::new(reentrant));
            slot.attach(
                py,
                LeaseGuard::new(counting_callable(py, Arc::clone(&replacement_calls))),
            );
            assert_eq!(observed_held.load(Ordering::SeqCst), 1);
            slot.release(py);
            assert_eq!(replacement_calls.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn lease_slot_recovers_from_poisoned_mutex() {
        Python::initialize();
        let calls = Arc::new(AtomicUsize::new(0));
        let slot = Arc::new(LeaseSlot::new());
        let slot_for_panic = Arc::clone(&slot);
        let _ = std::thread::spawn(move || {
            let _guard = slot_for_panic.inner.lock().unwrap();
            panic!("poison lease slot mutex");
        })
        .join();
        assert!(slot.inner.is_poisoned());

        Python::attach(|py| {
            assert!(!slot.is_held());
            slot.attach(
                py,
                LeaseGuard::new(counting_callable(py, Arc::clone(&calls))),
            );
            assert!(slot.is_held());
            slot.release(py);
            assert!(!slot.is_held());
        });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
