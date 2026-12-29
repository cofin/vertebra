//! Shared PyO3 Tokio completion bridge and cross-extension [`ShmCapsule`] `ArrowCursor` handoff.
//!
//! Re-exports the canonical [`vertebra_core::py_async`] completion bridge primitives so each
//! database extension wheel (`vertebra._vertebra`, `vertebra.db.adapters.bigquery._native`, `vertebra.db.adapters.spanner._native`, and
//! peer drivers) attaches its own extension-specific `attr_name` drainer to the Python `asyncio`
//! event loop without `PyTypeObject` cast collisions. Extension crates import the completed
//! awaitable from here.

use std::ffi::{CStr, c_void};
use std::sync::Arc;
use std::sync::atomic::{AtomicPtr, Ordering};

use crate::wire_encode::WireOutputFormat;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyCapsule;
pub use vertebra_core::blocking_lane;
pub use vertebra_core::py_async::{
    CompletedTask as CompletedDbTask, CompletionDrainer as DbCompletionDrainer,
    ManualTaskCompletion, OutcomeProducer as DbOutcomeProducer, ReadyAwaitable, RuntimeConfig,
    TaskAwaitable, TaskHandle, block_on_runtime as block_on_db, configure_runtime,
    create_manual_task_awaitable, ready_err, ready_ok, runtime_handle as db_runtime_handle,
    spawn_blocking_completion, spawn_blocking_completion_with_cancel,
    spawn_rust_task_with_attr as spawn_rust_db_task_with_attr,
    spawn_rust_task_with_attr_and_cancel as spawn_rust_db_task_with_attr_and_cancel,
    spawn_rust_task_with_attr_and_future as spawn_rust_db_task_with_attr_and_future,
};
use vertebra_core::shm::{ShmCapsule, ShmRegion};

/// Drive a Rust future synchronously while releasing the Python GIL via [`block_on_db`].
pub fn run_sync_with_completion_queue<F, T>(py: Python<'_>, fut: F) -> T
where
    F: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    py.detach(|| block_on_db(fut))
}

/// Cross-wheel transfer of immutable response bytes.
pub const RAW_BYTES_CAPSULE_NAME: &CStr = c"vertebra.RawBytesCapsule";

/// The producer owns the header. Swapping `ctx` to null transfers the payload
/// and its destructor to a single consumer. The producer must supply a non-null
/// data pointer even for an empty payload, and allow release from any thread.
#[repr(C)]
pub struct RawBytesCapsule {
    pub ptr: *const u8,
    pub len: usize,
    pub ctx: AtomicPtr<c_void>,
    pub drop_fn: unsafe extern "C" fn(*mut c_void),
}

/// Validate an HTTP status before a driver dispatches any query.
pub fn raw_status(status: i64) -> PyResult<u16> {
    match status {
        100..=599 => Ok(status as u16),
        _ => Err(pyo3::exceptions::PyValueError::new_err(
            "HTTP status must be between 100 and 599",
        )),
    }
}

unsafe extern "C" fn release_vec(ctx: *mut c_void) {
    // SAFETY: The capsule's single successful claimant returns this producer's Box.
    unsafe { drop(Box::from_raw(ctx.cast::<Vec<u8>>())) }
}

unsafe extern "C" fn destroy_raw_bytes_capsule(capsule: *mut ffi::PyObject) {
    // SAFETY: CPython invokes the destructor once with a live capsule.
    let raw = unsafe { ffi::PyCapsule_GetPointer(capsule, RAW_BYTES_CAPSULE_NAME.as_ptr()) };
    if raw.is_null() {
        // SAFETY: GetPointer set an exception on the attached thread.
        unsafe { ffi::PyErr_Clear() };
        return;
    }
    // SAFETY: wrap_raw_header transfers this allocation only on success.
    let header = unsafe { Box::from_raw(raw.cast::<RawBytesCapsule>()) };
    let ctx = header.ctx.swap(std::ptr::null_mut(), Ordering::AcqRel);
    if !ctx.is_null() {
        // SAFETY: The consumer never took ownership of the producer context.
        unsafe { (header.drop_fn)(ctx) };
    }
}

/// Transfer a Vec to another extension without crossing allocators when freeing it.
pub fn wrap_vec_as_raw_bytes_capsule(py: Python<'_>, data: Vec<u8>) -> PyResult<Bound<'_, PyAny>> {
    let data = Box::new(data);
    let header = RawBytesCapsule {
        ptr: data.as_ptr(),
        len: data.len(),
        ctx: AtomicPtr::new(Box::into_raw(data).cast()),
        drop_fn: release_vec,
    };
    // SAFETY: The Vec remains immutable and its allocation belongs to release_vec.
    unsafe { wrap_raw_header(py, header) }
}

// SAFETY: header must pin its immutable bytes until drop_fn releases ctx on any thread.
unsafe fn wrap_raw_header(py: Python<'_>, header: RawBytesCapsule) -> PyResult<Bound<'_, PyAny>> {
    let raw = std::ptr::NonNull::from(Box::leak(Box::new(header)));
    // SAFETY: The capsule owns the header on success and invokes our destructor once.
    let result = unsafe {
        PyCapsule::new_with_pointer_and_destructor(
            py,
            raw.cast(),
            RAW_BYTES_CAPSULE_NAME,
            Some(destroy_raw_bytes_capsule),
        )
    };
    match result {
        Ok(capsule) => Ok(capsule.into_any()),
        Err(error) => {
            // SAFETY: No capsule was published, so both allocations are still ours.
            unsafe {
                let mut header = Box::from_raw(raw.as_ptr());
                (header.drop_fn)(*header.ctx.get_mut());
            }
            Err(error)
        }
    }
}

pub use crate::wire_encode::WireResult;

/// Construct the core response type through its named capsule ABI.
pub fn vec_to_raw_response(
    py: Python<'_>,
    data: Vec<u8>,
    format: WireOutputFormat,
    status: u16,
    row_count: u64,
) -> PyResult<Bound<'_, PyAny>> {
    static JSON: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    static MSGPACK: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    let (slot, class) = match format {
        WireOutputFormat::JsonBytes => (&JSON, "RawJsonResponse"),
        WireOutputFormat::MsgPackBytes => (&MSGPACK, "RawMsgPackResponse"),
    };
    let constructor = slot.get_or_try_init(py, || -> PyResult<_> {
        Ok(py
            .import("vertebra._vertebra")?
            .getattr(class)?
            .getattr("_from_bytes_capsule")?
            .unbind())
    })?;
    let capsule = wrap_vec_as_raw_bytes_capsule(py, data)?;
    constructor
        .bind(py)
        .call1((capsule, status, py.None(), row_count))
}

/// Canonical `PyCapsule` name used for cross-extension [`ShmCapsule`] transfers.
pub const SHM_CAPSULE_NAME: &CStr = c"vertebra.ShmCapsule";

unsafe extern "C" fn shm_pycapsule_destructor(capsule_obj: *mut ffi::PyObject) {
    // SAFETY: `capsule_obj` is a valid `PyCapsule` being finalized by CPython.
    let raw = unsafe { ffi::PyCapsule_GetPointer(capsule_obj, SHM_CAPSULE_NAME.as_ptr()) }
        .cast::<ShmCapsule>();
    if raw.is_null() {
        // SAFETY: Clears any CPython error set by `PyCapsule_GetPointer` during finalization.
        unsafe {
            ffi::PyErr_Clear();
        }
        return;
    }
    // SAFETY: `raw` was allocated via `Box::into_raw` in `wrap_shm_region_capsule` and is
    // dereferenced immutably to atomically claim `ctx` before reclaiming the `Box`.
    let (ctx, drop_fn) = unsafe {
        let cap_ref = &*(raw as *const ShmCapsule);
        let ctx = cap_ref.ctx.swap(core::ptr::null_mut(), Ordering::AcqRel);
        (ctx, cap_ref.drop_fn)
    };
    if !ctx.is_null() {
        // SAFETY: `ctx` was atomically claimed once via `AcqRel` swap and was not consumed by
        // `ArrowCursor::_from_shm_capsule`.
        unsafe {
            (drop_fn)(ctx);
        }
    }
    // SAFETY: CPython invokes the `PyCapsule` destructor once at zero refcount; reclaim the
    // `Box<ShmCapsule>` allocation in this crate's allocator.
    unsafe {
        drop(Box::from_raw(raw));
    }
}

/// Wrap an [`Arc<ShmRegion>`] in a CPython `PyCapsule` (`c"vertebra.ShmCapsule"`) holding a
/// `#[repr(C)]` [`ShmCapsule`].
pub fn wrap_shm_region_capsule(
    py: Python<'_>,
    region: Arc<ShmRegion>,
) -> PyResult<Bound<'_, PyAny>> {
    let boxed = Box::new(ShmCapsule::from_arc(region));
    let raw = Box::into_raw(boxed).cast::<c_void>();
    // SAFETY: `raw` is non-null, `SHM_CAPSULE_NAME` is a static NUL-terminated C string, and
    // `shm_pycapsule_destructor` reclaims `raw` (and `ctx` if unconsumed) in this crate's allocator.
    let cap_ptr = unsafe {
        ffi::PyCapsule_New(
            raw,
            SHM_CAPSULE_NAME.as_ptr(),
            Some(shm_pycapsule_destructor),
        )
    };
    if cap_ptr.is_null() {
        // SAFETY: `PyCapsule_New` failed before taking ownership of `raw`, so reclaim the `Box` and `Arc`.
        let cap = unsafe { Box::from_raw(raw.cast::<ShmCapsule>()) };
        let ctx = cap.ctx.swap(core::ptr::null_mut(), Ordering::AcqRel);
        if !ctx.is_null() {
            // SAFETY: `ctx` came from `Arc::into_raw(region)` above and was not transferred.
            unsafe {
                (cap.drop_fn)(ctx);
            }
        }
        return Err(PyErr::fetch(py));
    }
    // SAFETY: `cap_ptr` is a fresh owned reference returned by `PyCapsule_New`.
    Ok(unsafe { Bound::from_owned_ptr(py, cap_ptr) })
}

/// Construct a `vertebra._vertebra.ArrowCursor` from an unregistered [`Arc<ShmRegion>`] via
/// `PyCapsule` (`c"vertebra.ShmCapsule"`) without cross-linking `cdylib` crates.
pub fn construct_py_arrow_cursor(
    py: Python<'_>,
    shm_name: &str,
    byte_len: usize,
    row_count: usize,
    region: Arc<ShmRegion>,
) -> PyResult<Py<PyAny>> {
    static FROM_SHM_CAPSULE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    let constructor = FROM_SHM_CAPSULE.get_or_try_init(py, || -> PyResult<_> {
        Ok(py
            .import("vertebra._vertebra")?
            .getattr("ArrowCursor")?
            .getattr("_from_shm_capsule")?
            .unbind())
    })?;
    let capsule = wrap_shm_region_capsule(py, region)?;
    let cursor = constructor
        .bind(py)
        .call1((shm_name, byte_len, row_count, capsule))?;
    Ok(cursor.unbind())
}

#[cfg(test)]
mod tests {
    use std::ffi::{CString, c_void};
    use std::sync::atomic::{AtomicBool, AtomicPtr, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use pyo3::prelude::*;
    use pyo3::types::{PyCFunction, PyCapsule, PyCapsuleMethods, PyDict, PyTuple};
    use vertebra_core::shm::ShmRegion;

    use super::{
        RAW_BYTES_CAPSULE_NAME, RawBytesCapsule, block_on_db, run_sync_with_completion_queue,
        spawn_rust_db_task_with_attr, spawn_rust_db_task_with_attr_and_cancel,
        spawn_rust_db_task_with_attr_and_future, wrap_raw_header, wrap_shm_region_capsule,
        wrap_vec_as_raw_bytes_capsule,
    };

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn raw_bytes_capsule_drops_only_unclaimed_payloads() {
        unsafe extern "C" fn release(ctx: *mut c_void) {
            // SAFETY: The test transfers a Box holding the drop flag below.
            unsafe { drop(Box::from_raw(ctx.cast::<DropFlag>())) };
        }

        Python::initialize();
        Python::attach(|py| {
            for consume in [false, true] {
                let dropped = Arc::new(AtomicBool::new(false));
                let ctx = Box::into_raw(Box::new(DropFlag(dropped.clone()))).cast();
                let header = RawBytesCapsule {
                    ptr: b"data".as_ptr(),
                    len: 4,
                    ctx: AtomicPtr::new(ctx),
                    drop_fn: release,
                };
                // SAFETY: The test payload is static and release owns the boxed flag.
                let capsule = unsafe { wrap_raw_header(py, header) }.unwrap();
                if consume {
                    let raw = capsule
                        .cast::<PyCapsule>()
                        .unwrap()
                        .pointer_checked(Some(RAW_BYTES_CAPSULE_NAME))
                        .unwrap();
                    // SAFETY: The capsule lives across this shared borrow of its header.
                    let header = unsafe { raw.cast::<RawBytesCapsule>().as_ref() };
                    assert_eq!(header.ctx.swap(std::ptr::null_mut(), Ordering::AcqRel), ctx);
                }
                drop(capsule);
                assert_eq!(dropped.load(Ordering::SeqCst), !consume);
                if consume {
                    // SAFETY: The test claimed the context before dropping the capsule.
                    unsafe { release(ctx) };
                    assert!(dropped.load(Ordering::SeqCst));
                }
            }
        });
    }

    #[test]
    fn raw_bytes_capsule_keeps_the_original_vec_allocation() {
        Python::initialize();
        Python::attach(|py| {
            for payload in [vec![], b"payload".to_vec()] {
                let ptr = payload.as_ptr();
                let len = payload.len();
                let capsule = wrap_vec_as_raw_bytes_capsule(py, payload).unwrap();
                let raw = capsule
                    .cast::<PyCapsule>()
                    .unwrap()
                    .pointer_checked(Some(RAW_BYTES_CAPSULE_NAME))
                    .unwrap();
                // SAFETY: The producer's header is pinned by the capsule.
                let header = unsafe { raw.cast::<RawBytesCapsule>().as_ref() };
                assert_eq!(header.ptr, ptr);
                assert_eq!(header.len, len);
            }
        });
    }

    #[test]
    fn distinct_attr_names_coexist_on_single_event_loop() {
        Python::initialize();
        Python::attach(|py| {
            let spawn_a =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    spawn_rust_db_task_with_attr(
                        args.py(),
                        async { Ok::<i64, String>(10) },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_test_drainer_a",
                    )
                })
                .expect("spawn_a");
            let spawn_b =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    spawn_rust_db_task_with_attr(
                        args.py(),
                        async { Ok::<i64, String>(32) },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_test_drainer_b",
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
                "    same = getattr(loop, '_test_drainer_a') is getattr(loop, '_test_drainer_b')\n",
                "    return (a + b, hasattr(loop, '_test_drainer_a'), hasattr(loop, '_test_drainer_b'), same)\n",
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
    fn panicking_task_raises_task_panic_or_runtime_error() {
        Python::initialize();
        Python::attach(|py| {
            let spawn = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                spawn_rust_db_task_with_attr(
                    args.py(),
                    async {
                        if std::hint::black_box(true) {
                            panic!("ring panic");
                        }
                        Ok::<i64, String>(1)
                    },
                    |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                    |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                    "_test_drainer_panic",
                )
            })
            .expect("spawn");
            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    try:\n",
                "        await spawn()\n",
                "    except RuntimeError as exc:\n",
                "        return (isinstance(exc, RuntimeError), str(exc))\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let (is_rt, msg): (bool, String) = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert!(is_rt);
            assert_eq!(msg, "Rust task panicked: ring panic");
        });
    }

    #[test]
    fn cancelled_future_aborts_spawned_tokio_task() {
        Python::initialize();
        let dropped = Arc::new(AtomicBool::new(false));
        let dropped_clone = Arc::clone(&dropped);

        Python::attach(|py| {
            let spawn =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let guard = DropFlag(Arc::clone(&dropped_clone));
                    spawn_rust_db_task_with_attr(
                        args.py(),
                        async move {
                            let _guard = guard;
                            tokio::time::sleep(Duration::from_secs(5)).await;
                            Ok::<i64, String>(1)
                        },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_test_drainer_cancel",
                    )
                })
                .expect("spawn");
            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    t = asyncio.ensure_future(spawn())\n",
                "    await asyncio.sleep(0.05)\n",
                "    t.cancel()\n",
                "    try:\n",
                "        await t\n",
                "    except asyncio.CancelledError:\n",
                "        pass\n",
                "asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            py.detach(|| {
                let deadline = Instant::now() + Duration::from_secs(1);
                while !dropped.load(Ordering::SeqCst) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(10));
                }
            });
        });

        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn unconsumed_shm_capsule_releases_arc_on_drop() {
        Python::initialize();
        let region = Arc::new(ShmRegion::create_in_process(4096).unwrap());
        let weak = Arc::downgrade(&region);
        Python::attach(|py| {
            let cap = wrap_shm_region_capsule(py, region).unwrap();
            assert!(weak.upgrade().is_some());
            drop(cap);
        });
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn block_on_db_succeeds_inside_current_and_multi_thread_tokio_runtimes() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let out = rt.block_on(async {
            block_on_db(async {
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
            block_on_db(async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                99_u64
            })
        });
        assert_eq!(mt_out, 99);

        let _guard = mt.enter();
        assert_eq!(block_on_db(async { 7_u64 }), 7);

        let panic_payload = std::panic::catch_unwind(|| {
            block_on_db(async {
                std::panic::panic_any(String::from("sentinel-db-panic"));
            })
        })
        .expect_err("panic inside nested block_on_db must unwind");
        assert_eq!(
            panic_payload.downcast_ref::<String>().map(String::as_str),
            Some("sentinel-db-panic")
        );
    }

    #[test]
    fn callback_registration_failure_aborts_worker() {
        Python::initialize();
        let dropped = Arc::new(AtomicBool::new(false));
        let started = Arc::new(AtomicBool::new(false));
        let dropped_clone = Arc::clone(&dropped);
        let started_clone = Arc::clone(&started);

        Python::attach(|py| {
            let spawn =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let guard = DropFlag(Arc::clone(&dropped_clone));
                    let started_flag = Arc::clone(&started_clone);
                    spawn_rust_db_task_with_attr(
                        args.py(),
                        async move {
                            let _guard = guard;
                            started_flag.store(true, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_secs(5)).await;
                            Ok::<i64, String>(1)
                        },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_test_drainer_cb_fail",
                    )
                })
                .expect("spawn");
            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "class ReadOnlyLoop(asyncio.SelectorEventLoop):\n",
                "    def __setattr__(self, name, value):\n",
                "        if name == '_test_drainer_cb_fail':\n",
                "            raise RuntimeError('callback registration failed')\n",
                "        super().__setattr__(name, value)\n",
                "async def main():\n",
                "    try:\n",
                "        spawn()\n",
                "    except RuntimeError as exc:\n",
                "        return str(exc)\n",
                "loop = ReadOnlyLoop()\n",
                "try:\n",
                "    result = loop.run_until_complete(main())\n",
                "finally:\n",
                "    loop.close()\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let msg: String = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(msg, "callback registration failed");
            assert!(dropped.load(Ordering::SeqCst));
            assert!(!started.load(Ordering::SeqCst));
        });

        assert!(dropped.load(Ordering::SeqCst));
        assert!(!started.load(Ordering::SeqCst));
    }

    #[test]
    fn cancel_callback_runs_without_aborting_cleanup() {
        Python::initialize();
        let callback_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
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
                    spawn_rust_db_task_with_attr_and_cancel(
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
                        "_test_drainer_custom_cancel",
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
    fn legacy_abort_cancels_worker() {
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
                    spawn_rust_db_task_with_attr(
                        args.py(),
                        async move {
                            let _guard = guard;
                            tokio::time::sleep(Duration::from_secs(5)).await;
                            done.store(true, Ordering::SeqCst);
                            Ok::<i64, String>(1)
                        },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_test_drainer_legacy_abort",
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
                "    try:\n",
                "        await t\n",
                "    except asyncio.CancelledError:\n",
                "        pass\n",
                "asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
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
    fn registration_failure_drops_worker() {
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
                    spawn_rust_db_task_with_attr_and_cancel(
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
                        "_test_drainer_custom_reg_fail",
                    )
                    .map(Bound::unbind)
                })
                .expect("spawn");
            let globals = PyDict::new(py);
            globals.set_item("spawn", spawn).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "class ReadOnlyLoop(asyncio.SelectorEventLoop):\n",
                "    def __setattr__(self, name, value):\n",
                "        if name == '_test_drainer_custom_reg_fail':\n",
                "            raise RuntimeError('custom callback registration failed')\n",
                "        super().__setattr__(name, value)\n",
                "async def main():\n",
                "    try:\n",
                "        spawn()\n",
                "    except RuntimeError as exc:\n",
                "        return str(exc)\n",
                "loop = ReadOnlyLoop()\n",
                "try:\n",
                "    result = loop.run_until_complete(main())\n",
                "finally:\n",
                "    loop.close()\n",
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
            let captured_handle: Arc<Mutex<Option<super::TaskHandle>>> = Arc::new(Mutex::new(None));
            let captured_for_spawn = Arc::clone(&captured_handle);
            let spawn_ok =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let flag_m = Arc::clone(&flag_match);
                    let cap = Arc::clone(&captured_for_spawn);
                    let aw = spawn_rust_db_task_with_attr_and_future(
                        args.py(),
                        async { Ok::<i64, String>(42) },
                        move |py, handle, val| {
                            let is_same = cap
                                .lock()
                                .unwrap()
                                .as_ref()
                                .is_some_and(|saved| saved.ptr_eq(handle));
                            flag_m.store(is_same, Ordering::SeqCst);
                            Ok(val.into_pyobject(py)?.into_any().unbind())
                        },
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_test_drainer_with_future",
                    )?;
                    *captured_for_spawn.lock().unwrap() = Some(aw.task_handle());
                    Bound::new(args.py(), aw).map(Bound::unbind)
                })
                .expect("spawn_ok");

            let spawn_cancel =
                PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                    let guard = DropFlag(Arc::clone(&flag_drop));
                    let flag_c = Arc::clone(&flag_cancelled);
                    let aw = spawn_rust_db_task_with_attr_and_future(
                        args.py(),
                        async move { Ok::<DropFlag, String>(guard) },
                        move |_py, handle, guard| {
                            let cancelled = handle.is_cancelled();
                            flag_c.store(cancelled, Ordering::SeqCst);
                            drop(guard);
                            Ok(42_i64.into_pyobject(_py)?.into_any().unbind())
                        },
                        |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                        "_test_drainer_with_future",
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
    fn run_sync_with_completion_queue_resolves_future_while_detaching_gil() {
        Python::initialize();
        let gil_acquired_on_worker = Arc::new(AtomicBool::new(false));
        let gil_flag = Arc::clone(&gil_acquired_on_worker);

        let value = Python::attach(|py| {
            run_sync_with_completion_queue(py, async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                tokio::task::spawn_blocking(move || {
                    Python::attach(|inner_py| {
                        let res: i64 = inner_py
                            .eval(c"40 + 2", None, None)
                            .expect("eval with detached caller GIL")
                            .extract()
                            .expect("extract i64");
                        gil_flag.store(true, Ordering::SeqCst);
                        res
                    })
                })
                .await
                .expect("spawn_blocking join")
            })
        });

        assert_eq!(value, 42);
        assert!(gil_acquired_on_worker.load(Ordering::SeqCst));
    }

    #[test]
    fn run_sync_with_completion_queue_propagates_panic_without_deadlock() {
        Python::initialize();
        let outcome = std::panic::catch_unwind(|| {
            Python::attach(|py| {
                run_sync_with_completion_queue(py, async {
                    if std::hint::black_box(true) {
                        panic!("sync bridge future panicked");
                    }
                    0_u8
                })
            })
        });
        let err = outcome.expect_err("panicking future must unwind instead of hanging");
        let msg = err
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| err.downcast_ref::<String>().map(String::as_str))
            .unwrap_or_default();
        assert!(
            msg.contains("sync bridge future panicked"),
            "unexpected panic payload: {msg}"
        );
    }
}
