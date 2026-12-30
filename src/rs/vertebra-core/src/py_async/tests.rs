use std::ffi::CString;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pyo3::prelude::*;
use pyo3::types::{PyCFunction, PyDict, PyModule, PyTuple};

use super::{
    ManualTaskCompletion, block_on_runtime, create_manual_task_awaitable, ensure_completion_ring,
    ready_err, ready_ok, spawn_blocking_completion, spawn_blocking_completion_with_cancel,
    spawn_rust_task_with_attr, spawn_rust_task_with_attr_and_cancel,
    spawn_rust_task_with_attr_and_future,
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
                Ok::<_, PyErr>(task.unbind())
            })
            .unwrap();
        let globals = PyDict::new(py);
        globals.set_item("spawn", spawn).unwrap();
        let script = CString::new(format!(
            r#"
import asyncio

async def main():
    task = spawn(){body}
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
    assert task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        assert task.cancelled()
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
fn blocking_completion_cancelled_before_start_skips_work() {
    use std::sync::mpsc::channel;

    Python::initialize();
    let lane = crate::blocking_lane::BlockingLane::new(
        "pre-cancel",
        1,
        Duration::ZERO,
        Duration::from_secs(5),
    );
    let ran_plain = Arc::new(AtomicBool::new(false));
    let ran_with_cancel = Arc::new(AtomicBool::new(false));
    let cancelled = Arc::new(AtomicBool::new(false));
    let (gate_started_tx, gate_started_rx) = channel();
    let (gate_release_tx, gate_release_rx) = channel();
    let (tail_done_tx, tail_done_rx) = channel();

    lane.submit(Box::new(move || {
        let _ = gate_started_tx.send(());
        let _ = gate_release_rx.recv_timeout(Duration::from_secs(5));
    }));
    gate_started_rx
        .recv_timeout(Duration::from_secs(5))
        .unwrap();

    let lane_py = Arc::clone(&lane);
    let ran_plain_w = Arc::clone(&ran_plain);
    let ran_with_cancel_w = Arc::clone(&ran_with_cancel);
    let cancelled_hook = Arc::clone(&cancelled);
    Python::attach(|py| {
        let spawn_pair =
            PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                let py = args.py();
                let ran_plain_w = Arc::clone(&ran_plain_w);
                let ran_with_cancel_w = Arc::clone(&ran_with_cancel_w);
                let cancelled_hook = Arc::clone(&cancelled_hook);
                let plain = super::spawn_blocking_completion_on(
                    py,
                    &lane_py,
                    move || {
                        ran_plain_w.store(true, Ordering::SeqCst);
                        Ok::<i64, String>(1)
                    },
                    |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                    |_, e| pyo3::exceptions::PyValueError::new_err(e),
                    "_core_test_pre_cancel",
                )?;
                let with_cancel = super::spawn_blocking_completion_with_cancel_on(
                    py,
                    &lane_py,
                    move || {
                        ran_with_cancel_w.store(true, Ordering::SeqCst);
                        Ok::<i64, String>(2)
                    },
                    |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                    |_, e| pyo3::exceptions::PyValueError::new_err(e),
                    move || {
                        cancelled_hook.store(true, Ordering::SeqCst);
                    },
                    "_core_test_pre_cancel",
                )?;
                Ok::<_, PyErr>((Py::new(py, plain)?, with_cancel.unbind()))
            })
            .unwrap();

        let globals = PyDict::new(py);
        globals.set_item("spawn_pair", spawn_pair).unwrap();
        let script = CString::new(
                "import asyncio\nasync def main():\n    a, b = spawn_pair()\n    assert a.cancel() and b.cancel()\n    assert a.cancelled() and b.cancelled()\nasyncio.run(main())\n",
            )
            .unwrap();
        py.run(&script, Some(&globals), None).unwrap();
    });

    lane.submit(Box::new(move || {
        let _ = tail_done_tx.send(());
    }));
    let _ = gate_release_tx.send(());
    tail_done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(cancelled.load(Ordering::SeqCst));
    assert!(!ran_plain.load(Ordering::SeqCst));
    assert!(!ran_with_cancel.load(Ordering::SeqCst));
}

#[test]
fn gc_collect_preserves_in_flight_task_awaitable_done_callbacks() {
    use std::sync::mpsc::channel;

    Python::initialize();
    let (release_tx, release_rx) = channel::<()>();
    let release_rx = Arc::new(Mutex::new(Some(release_rx)));
    Python::attach(|py| {
        let spawn_delayed =
            PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                let rx = release_rx
                    .lock()
                    .unwrap()
                    .take()
                    .expect("spawn_delayed called once");
                spawn_blocking_completion(
                    args.py(),
                    move || {
                        let _ = rx.recv_timeout(Duration::from_secs(5));
                        Ok::<i64, String>(99)
                    },
                    |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                    |_, e| pyo3::exceptions::PyValueError::new_err(e),
                    "_core_test_gc_in_flight",
                )
            })
            .unwrap();
        let release = PyCFunction::new_closure(py, None, None, move |_: &Bound<'_, PyTuple>, _| {
            let _ = release_tx.send(());
            Ok::<_, PyErr>(())
        })
        .unwrap();
        let globals = PyDict::new(py);
        globals.set_item("spawn_delayed", spawn_delayed).unwrap();
        globals.set_item("release", release).unwrap();
        let script = CString::new(concat!(
            "import asyncio, gc\n",
            "async def main():\n",
            "    loop = asyncio.get_running_loop()\n",
            "    done = loop.create_future()\n",
            "    aw = spawn_delayed()\n",
            "    aw.add_done_callback(lambda fut: done.set_result(fut.result()))\n",
            "    del aw\n",
            "    gc.collect()\n",
            "    gc.collect()\n",
            "    release()\n",
            "    assert await asyncio.wait_for(done, 5.0) == 99\n",
            "asyncio.run(main())\n",
        ))
        .unwrap();
        py.run(&script, Some(&globals), None).unwrap();
    });
}

#[test]
fn task_awaitable_future_protocol_gather_wait_for_shield_callbacks_and_gc() {
    Python::initialize();
    Python::attach(|py| {
        let spawn_val = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
            let val: i64 = args.get_item(0)?.extract()?;
            let delay_ms: u64 = args.get_item(1)?.extract()?;
            spawn_rust_task_with_attr(
                args.py(),
                async move {
                    if delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    }
                    if val < 0 { Err("boom") } else { Ok(val) }
                },
                |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                |_, e| pyo3::exceptions::PyValueError::new_err(e),
                "_core_test_future_proto",
            )
        })
        .unwrap();

        let globals = PyDict::new(py);
        globals.set_item("spawn_val", spawn_val).unwrap();
        let script = CString::new(concat!(
                "import asyncio, contextvars, gc, weakref\n",
                "var = contextvars.ContextVar('ta_cb_var', default='root')\n",
                "async def run_all():\n",
                "    loop = asyncio.get_running_loop()\n",
                "    a, b, c = spawn_val(1, 5), spawn_val(2, 5), spawn_val(3, 0)\n",
                "    assert asyncio.isfuture(a)\n",
                "    assert asyncio.ensure_future(a) is a\n",
                "    assert a.get_loop() is loop\n",
                "    assert await asyncio.gather(a, b, c) == [1, 2, 3]\n",
                "    assert a.done() and not a.cancelled() and a.result() == 1 and a.exception() is None\n",
                "    shared = spawn_val(9, 10)\n",
                "    async def waiter():\n",
                "        return await shared\n",
                "    assert await asyncio.gather(waiter(), waiter()) == [9, 9]\n",
                "    slow = spawn_val(4, 5000)\n",
                "    try:\n",
                "        await asyncio.wait_for(slow, timeout=0.01)\n",
                "    except TimeoutError:\n",
                "        assert slow.cancelled()\n",
                "    else:\n",
                "        raise AssertionError('expected TimeoutError')\n",
                "    sh = spawn_val(7, 5)\n",
                "    assert await asyncio.shield(sh) == 7\n",
                "    w = spawn_val(8, 5)\n",
                "    done, pending = await asyncio.wait([w])\n",
                "    assert w in done and not pending and w.result() == 8\n",
                "    cb_aw = spawn_val(11, 15)\n",
                "    seen = []\n",
                "    class BadEq:\n",
                "        def __call__(self, fut):\n",
                "            seen.append(('bad', var.get(), fut.result()))\n",
                "        def __eq__(self, other):\n",
                "            raise ValueError('eq fail')\n",
                "    tok = var.set('scoped')\n",
                "    try:\n",
                "        cb_aw.add_done_callback(lambda fut: seen.append(('first', var.get(), fut.result())))\n",
                "        cb_aw.add_done_callback(BadEq())\n",
                "        cb_aw.add_done_callback(lambda fut: seen.append(('last', var.get(), fut.result())))\n",
                "    finally:\n",
                "        var.reset(tok)\n",
                "    try:\n",
                "        cb_aw.remove_done_callback(object())\n",
                "    except ValueError:\n",
                "        pass\n",
                "    else:\n",
                "        raise AssertionError('expected ValueError from BadEq')\n",
                "    assert await cb_aw == 11\n",
                "    await asyncio.sleep(0)\n",
                "    assert seen == [('first', 'scoped', 11), ('bad', 'scoped', 11), ('last', 'scoped', 11)]\n",
                "    async def make_failed_cycle():\n",
                "        err_aw = spawn_val(-1, 5)\n",
                "        marker = type('M', (), {})()\n",
                "        ref = weakref.ref(marker)\n",
                "        try:\n",
                "            await err_aw\n",
                "        except ValueError:\n",
                "            _ = (marker, err_aw)\n",
                "        return ref\n",
                "    mref = await make_failed_cycle()\n",
                "    await asyncio.sleep(0)\n",
                "    gc.collect()\n",
                "    assert mref() is None\n",
                "asyncio.run(run_all())\n",
            ))
            .unwrap();
        py.run(&script, Some(&globals), None).unwrap();
    });
}

#[test]
fn remove_done_callback_reentrant_cancel_preserves_callbacks() {
    Python::initialize();
    Python::attach(|py| {
        let completions: Arc<Mutex<Vec<ManualTaskCompletion>>> = Arc::new(Mutex::new(Vec::new()));
        let completions_ref = Arc::clone(&completions);
        let make_aw =
            PyCFunction::new_closure(py, None, None, move |args: &Bound<'_, PyTuple>, _| {
                let loop_obj = args.get_item(0)?;
                let (aw, comp) = create_manual_task_awaitable(args.py(), &loop_obj, || {})?;
                completions_ref.lock().unwrap().push(comp);
                Ok::<_, PyErr>(aw.unbind())
            })
            .unwrap();

        let globals = PyDict::new(py);
        globals.set_item("make_aw", make_aw).unwrap();
        let script = CString::new(concat!(
                "import asyncio, sys\n",
                "async def run_all():\n",
                "    loop = asyncio.get_running_loop()\n",
                "    sentinel = object()\n",
                "    aw = make_aw(loop)\n",
                "    called = []\n",
                "    class MatchBefore:\n",
                "        def __call__(self, _f): called.append('c0')\n",
                "        def __eq__(self, other): return other is sentinel\n",
                "    class CancelAndMatch:\n",
                "        def __call__(self, _f): called.append('c1')\n",
                "        def __eq__(self, other):\n",
                "            assert aw.cancel() is True\n",
                "            return other is sentinel\n",
                "    aw.add_done_callback(MatchBefore())\n",
                "    aw.add_done_callback(CancelAndMatch())\n",
                "    aw.add_done_callback(lambda _f: called.append('c2'))\n",
                "    assert aw.remove_done_callback(sentinel) == 1\n",
                "    await asyncio.sleep(0)\n",
                "    assert called == ['c1', 'c2'], called\n",
                "    aw_err = make_aw(loop)\n",
                "    unraisable = []\n",
                "    prev_hook = sys.unraisablehook\n",
                "    sys.unraisablehook = lambda a: unraisable.append(a.exc_value)\n",
                "    orig_call_soon = loop.call_soon\n",
                "    calls = [0]\n",
                "    def flaky(*a, **kw):\n",
                "        calls[0] += 1\n",
                "        if calls[0] == 1:\n",
                "            raise RuntimeError('sched-err')\n",
                "        return orig_call_soon(*a, **kw)\n",
                "    err_called = []\n",
                "    class CancelAndRaise:\n",
                "        def __call__(self, _f): err_called.append('c1')\n",
                "        def __eq__(self, _other):\n",
                "            aw_err.cancel()\n",
                "            raise ValueError('eq-err')\n",
                "    aw_err.add_done_callback(CancelAndRaise())\n",
                "    aw_err.add_done_callback(lambda _f: err_called.append('c2'))\n",
                "    loop.call_soon = flaky\n",
                "    try:\n",
                "        try:\n",
                "            aw_err.remove_done_callback(sentinel)\n",
                "        except ValueError as exc:\n",
                "            assert str(exc) == 'eq-err'\n",
                "        else:\n",
                "            raise AssertionError('expected ValueError')\n",
                "    finally:\n",
                "        loop.call_soon = orig_call_soon\n",
                "        sys.unraisablehook = prev_hook\n",
                "    await asyncio.sleep(0)\n",
                "    assert any(isinstance(e, RuntimeError) and str(e) == 'sched-err' for e in unraisable), unraisable\n",
                "    assert err_called == ['c2'], err_called\n",
                "asyncio.run(run_all())\n",
            ))
            .unwrap();
        py.run(&script, Some(&globals), None).unwrap();
        completions.lock().unwrap().clear();
    });
}

#[test]
fn ok_and_err_resolution_work_across_event_loop() {
    Python::initialize();
    Python::attach(|py| {
        let spawn_ok = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
            spawn_rust_task_with_attr(
                args.py(),
                async { Ok::<i64, String>(123) },
                |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                |_, e| pyo3::exceptions::PyValueError::new_err(e),
                "_core_test_ok_err",
            )
        })
        .expect("spawn_ok");
        let spawn_err = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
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
        let spawn_a = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
            spawn_rust_task_with_attr(
                args.py(),
                async { Ok::<i64, String>(10) },
                |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                |_, e| pyo3::exceptions::PyRuntimeError::new_err(e),
                "_core_test_drainer_a",
            )
        })
        .expect("spawn_a");
        let spawn_b = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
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
        let captured_handle: Arc<Mutex<Option<super::TaskHandle>>> = Arc::new(Mutex::new(None));
        let captured_for_spawn = Arc::clone(&captured_handle);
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
                *captured_for_spawn.lock().unwrap() = Some(aw.task_handle());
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

        let fut_cancelled = captured_handle
            .lock()
            .unwrap()
            .as_ref()
            .expect("handle captured")
            .is_cancelled();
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

        let (ring, late_core) = {
            let loop_obj = globals.get_item("stub_loop").unwrap().unwrap();
            let ring =
                ensure_completion_ring(py, &loop_obj, "_core_test_proactor_drainer").unwrap();
            let tid = std::thread::current().id();
            let pending_core = super::AwaitableCore::new(loop_obj.clone().unbind(), tid);
            let late_core = super::AwaitableCore::new(loop_obj.clone().unbind(), tid);
            let _ = ring.completion.push(super::CompletedTask {
                core: pending_core,
                produce: Box::new(|py, _| Ok(py.None())),
                _producer: None,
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
            (ring, late_core)
        };

        globals.del_item("stub_loop").unwrap();
        if ring.completion.push(super::CompletedTask {
            core: late_core,
            produce: Box::new(|py, _| Ok(py.None())),
            _producer: None,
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
            let loop_obj = loop_cls.call0().unwrap();
            let weak_ref = super::PyWeakrefReference::new(&loop_obj).unwrap().unbind();
            let ring = ensure_completion_ring(py, &loop_obj, "_core_test_reject_drainer").unwrap();
            loop_obj.setattr("closed", true).unwrap();
            let pending_core =
                super::AwaitableCore::new(loop_obj.clone().unbind(), std::thread::current().id());
            assert!(ring.fallback_wakeup.lock().unwrap().is_some());
            assert!(ring.completion.push(super::CompletedTask {
                core: pending_core,
                produce: Box::new(|py, _| Ok(py.None())),
                _producer: None,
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
            "class ReadOnlyLoop(asyncio.SelectorEventLoop):\n",
            "    def __setattr__(self, name, value):\n",
            "        if name == '_core_test_reg_fail':\n",
            "            raise RuntimeError('custom drainer registration failed')\n",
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
        assert_eq!(msg, "custom drainer registration failed");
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
                let aw = spawn_rust_task_with_attr_and_future(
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
                    "_core_test_with_future",
                )?;
                *captured_for_spawn.lock().unwrap() = Some(aw.task_handle());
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
                    move |py, handle, guard| {
                        let cancelled = handle.is_cancelled();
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
        let make_ok = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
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
        let make_err = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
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
        let make_ok = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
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
        let make_ok = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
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
        let make_ok = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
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
        let captured_handle: Arc<Mutex<Option<super::TaskHandle>>> = Arc::new(Mutex::new(None));
        let aw_for_spawn = Arc::clone(&captured_aw);
        let handle_for_spawn = Arc::clone(&captured_handle);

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
                *handle_for_spawn.lock().unwrap() = Some(aw.task_handle());
                *aw_for_spawn.lock().unwrap() = Some(aw);
                Ok::<_, PyErr>(())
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
            "    spawn()\n",
            "    await asyncio.sleep(0.02)\n",
            "    drop_off_thread()\n",
            "    await asyncio.sleep(0.05)\n",
            "asyncio.run(main())\n",
        ))
        .unwrap();
        py.run(&script, Some(&globals), None).unwrap();

        assert!(
            captured_handle
                .lock()
                .unwrap()
                .as_ref()
                .expect("handle captured")
                .is_cancelled()
        );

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
        let spawn_err = PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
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
                *weak_ring_for_inspect.lock().unwrap() = Some(Arc::downgrade(&drainer.get().ring));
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
fn task_await_iter_close_and_throw_generator_protocol() {
    Python::initialize();
    Python::attach(|py| {
        let asyncio = py.import("asyncio").unwrap();
        let loop_obj = asyncio.call_method0("new_event_loop").unwrap();
        let loop_thread = std::thread::current().id();
        let make_aw = || {
            let core = super::AwaitableCore::new(loop_obj.clone().unbind(), loop_thread);
            Py::new(
                py,
                super::TaskAwaitable {
                    core,
                    blocking: AtomicBool::new(false),
                    log_traceback: AtomicBool::new(false),
                },
            )
            .unwrap()
        };

        let aw_close = make_aw();
        let iter_close = super::TaskAwaitable::__await__(aw_close.bind(py).clone()).unwrap();
        let non_none_err = iter_close
            .call_method1("send", (1i32,))
            .expect_err("non-None send before first yield must raise TypeError");
        assert!(non_none_err.is_instance_of::<pyo3::exceptions::PyTypeError>(py));
        let yielded = iter_close.call_method1("send", (py.None(),)).unwrap();
        assert!(yielded.is(aw_close.bind(py)));
        iter_close.call_method0("close").unwrap();
        let after_close = iter_close
            .call_method0("__next__")
            .expect_err("closed iterator must raise StopIteration");
        assert!(after_close.is_instance_of::<pyo3::exceptions::PyStopIteration>(py));

        let aw_throw = make_aw();
        let iter_throw = super::TaskAwaitable::__await__(aw_throw.bind(py).clone()).unwrap();
        let _ = iter_throw.call_method0("__next__").unwrap();
        let value_err_cls = py.get_type::<pyo3::exceptions::PyValueError>();
        let thrown = iter_throw
            .call_method1("throw", (value_err_cls, "boom"))
            .expect_err("throw must propagate the exception");
        assert!(thrown.is_instance_of::<pyo3::exceptions::PyValueError>(py));
        let after_throw = iter_throw
            .call_method0("__next__")
            .expect_err("iterator closed after throw must raise StopIteration");
        assert!(after_throw.is_instance_of::<pyo3::exceptions::PyStopIteration>(py));

        loop_obj.call_method0("close").unwrap();
    });
}

#[test]
#[ignore = "manual completion bridge stage-cost profiling helper"]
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
                CString::new("async def _probe_gl():\n    return measure_get_loop()\n").unwrap();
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

                let mut built_awaitables = Vec::with_capacity(ops_per_round);
                let t_alloc = Instant::now();
                for _ in 0..ops_per_round {
                    let core = super::AwaitableCore::new(loop_obj.clone().unbind(), loop_thread);
                    let awaitable = Py::new(
                        py,
                        super::TaskAwaitable {
                            core,
                            blocking: AtomicBool::new(false),
                            log_traceback: AtomicBool::new(false),
                        },
                    )
                    .unwrap();
                    built_awaitables.push(awaitable);
                }
                let alloc_ns = t_alloc.elapsed().as_nanos() as f64 / ops_per_round as f64;
                for aw in &built_awaitables {
                    aw.get()
                        .core
                        .complete(py, super::AwaitableOutcome::Done(py.None()), false);
                }
                drop(built_awaitables);
                let stop_fn = loop_obj.getattr("stop").unwrap();
                loop_obj.call_method1("call_soon", (&stop_fn,)).unwrap();
                loop_obj.call_method0("run_forever").unwrap();

                let mut seq_items: Vec<super::CompletedTask> = Vec::with_capacity(ops_per_round);
                for _ in 0..ops_per_round {
                    let core = super::AwaitableCore::new(loop_obj.clone().unbind(), loop_thread);
                    seq_items.push(super::CompletedTask {
                        core,
                        produce: Box::new(|py, _| Ok(py.None())),
                        _producer: None,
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
                let mut burst_batches: Vec<Vec<super::CompletedTask>> = Vec::with_capacity(bursts);
                for _ in 0..bursts {
                    let mut batch = Vec::with_capacity(burst_size);
                    for _ in 0..burst_size {
                        let core =
                            super::AwaitableCore::new(loop_obj.clone().unbind(), loop_thread);
                        batch.push(super::CompletedTask {
                            core,
                            produce: Box::new(|py, _| Ok(py.None())),
                            _producer: None,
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
                let drain_burst_ns = (drain_burst_total as f64 - bursts as f64 * clock_ns).max(0.0)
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

#[test]
fn freelist_recycled_ready_awaitable_and_iter_stay_gc_tracked() {
    Python::initialize();
    Python::attach(|py| {
        let locals = PyDict::new(py);
        let make_ready = PyCFunction::new_closure(
            py,
            Some(c"make_ready"),
            None,
            |args: &Bound<'_, PyTuple>,
             _kwargs: Option<&Bound<'_, PyDict>>|
             -> PyResult<Py<super::ReadyAwaitable>> {
                let val = args.get_item(0)?.unbind();
                ready_ok(args.py(), val)
            },
        )
        .unwrap();
        let make_pending = PyCFunction::new_closure(
            py,
            Some(c"make_pending"),
            None,
            |args: &Bound<'_, PyTuple>,
             _kwargs: Option<&Bound<'_, PyDict>>|
             -> PyResult<Py<super::TaskAwaitable>> {
                let loop_obj = args.get_item(0)?;
                let (aw, _comp) = create_manual_task_awaitable(args.py(), &loop_obj, || {})?;
                Ok(aw.unbind())
            },
        )
        .unwrap();
        locals.set_item("make_ready", make_ready).unwrap();
        locals.set_item("make_pending", make_pending).unwrap();

        py.run(
            c"
import asyncio, gc, weakref

class Node:
    pass

async def main():
    loop = asyncio.get_running_loop()
    warm_r = [make_ready(i) for i in range(140)]
    warm_i = [make_pending(loop).__await__() for _ in range(140)]
    del warm_r, warm_i

    refs = []
    for _ in range(140):
        n = Node()
        r = make_ready(n)
        assert gc.is_tracked(r)
        n.owner = r
        refs.append(weakref.ref(n))
        del r, n

        aw = make_pending(loop)
        it = aw.__await__()
        assert gc.is_tracked(it)
        n2 = Node()
        n2.it = it
        aw.add_done_callback(lambda _f, n2=n2: n2)
        refs.append(weakref.ref(n2))
        del aw, it, n2

    gc.collect()
    gc.collect()
    alive = sum(1 for ref in refs if ref() is not None)
    assert alive == 0, f'leaked {alive} cyclic freelist objects'

asyncio.run(main())
",
            Some(&locals),
            Some(&locals),
        )
        .unwrap();
    });
}
