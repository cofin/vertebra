"""Unit tests for vertebra.utils.concurrency loops, pools, portals, cancellation, task groups, and memory channels."""

import asyncio
import contextlib
import contextvars
import math
import os
import sys
import sysconfig
import threading
import types
from typing import TYPE_CHECKING, Any, cast

import pytest

from tests.async_helpers import wait_all_tasks_blocked
from vertebra.utils.concurrency import (
    AsyncLoopShardedResource,
    BrokenResourceError,
    CancelScope,
    CapacityLimiter,
    ClosedResourceError,
    EndOfStream,
    LoopBackend,
    LoopBackendSpec,
    MemoryReceiveStream,
    MemorySendStream,
    PortalProvider,
    SyncLoopShardedResource,
    SyncPool,
    TaskGroup,
    WouldBlock,
    async_,
    checkpoint,
    create_event_loop,
    create_memory_channel,
    create_runner,
    current_task_id,
    fail_after,
    move_on_after,
    register_loop_backend,
    resolve_loop_backend,
    run_,
    run_async,
    run_sync,
    shield_cleanup,
    unregister_loop_backend,
)
from vertebra.utils.concurrency import _loops as _loops_mod
from vertebra.utils.concurrency import _pool as _pool_mod
from vertebra.utils.module_loader import import_optional

if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture
def sync_pool() -> "Iterator[SyncPool]":
    """Provide a bounded SyncPool instance and shut it down after the test."""
    pool = SyncPool(max_workers=2)
    try:
        yield pool
    finally:
        pool.shutdown()


def test_sync_pool_and_run_and_async_wrappers(sync_pool: SyncPool) -> None:
    """Verify SyncPool, run_, and async_ execute synchronous and asynchronous callables."""
    assert sync_pool.max_workers == 2
    fut = sync_pool.submit(lambda x, y: x + y, 20, 22)
    assert fut.result(timeout=5.0) == 42

    async def _compute_async(val: int) -> int:
        await asyncio.sleep(0)
        return val * 2

    blocking_fn = run_(_compute_async)
    assert blocking_fn(21) == 42

    def _add_ten(val: int) -> int:
        return val + 10

    async def _run_wrapped() -> int:
        async_fn = async_(_add_ten)
        return await async_fn(32)

    assert asyncio.run(_run_wrapped()) == 42


def test_loop_sharded_resource_and_capacity_limiter() -> None:
    """Verify SyncLoopShardedResource and AsyncLoopShardedResource isolate state per loop and CapacityLimiter bounds concurrency."""
    sync_resource: SyncLoopShardedResource[list[str]] = SyncLoopShardedResource(lambda: ["init"])
    async_resource: AsyncLoopShardedResource[list[str]] = AsyncLoopShardedResource(
        lambda: asyncio.sleep(0, result=["async_init"])
    )
    limiter = CapacityLimiter(2)

    async def _append_and_count(item: str) -> tuple[int, int]:
        async with limiter:
            bucket = sync_resource.get()
            bucket.append(item)
            async_bucket = await async_resource.get()
            async_bucket.append(item)
            return len(bucket), len(async_bucket)

    assert asyncio.run(_append_and_count("a")) == (2, 2)
    assert asyncio.run(_append_and_count("b")) == (2, 2)

    async def _check_concurrency_bound() -> int:
        active = 0
        peak = 0
        gate = asyncio.Event()
        two_entered = asyncio.Event()

        async def _worker() -> None:
            nonlocal active, peak
            async with limiter:
                active += 1
                peak = max(peak, active)
                if active == 2:
                    two_entered.set()
                await gate.wait()
                active -= 1

        tasks = [asyncio.create_task(_worker()) for _ in range(4)]
        await two_entered.wait()
        await wait_all_tasks_blocked()
        assert active == 2
        gate.set()
        await asyncio.gather(*tasks)
        return peak

    assert run_async(_check_concurrency_bound(), backend=LoopBackend.ASYNCIO) == 2


def test_portal_provider_default_and_call() -> None:
    """Verify PortalProvider.default() creates a singleton portal and runs callables."""
    portal = PortalProvider.default()
    assert portal is not None
    assert PortalProvider.default() is portal

    async def _add(a: int, b: int) -> int:
        return a + b

    result = portal.call(_add, 10, 32)
    assert result == 42


@pytest.mark.parametrize(
    ("loop_env", "quarantined_env", "expected_prefix"),
    [
        ("asyncio", None, "asyncio"),
        ("auto", "uvloop,winloop,rloop,zuvloop", "asyncio"),
        ("uvloop", "uvloop==0.21.0", "asyncio"),
        (
            "uvloop",
            "",
            "uvloop" if sys.platform != "win32" and import_optional("uvloop") is not None else "asyncio",
        ),
    ],
    ids=["explicit-asyncio", "quarantined-all", "quarantined-uvloop", "uvloop-or-fallback"],
)
def test_run_wrapper_delegates_to_create_event_loop_and_honors_env(
    monkeypatch: pytest.MonkeyPatch,
    loop_env: str,
    quarantined_env: str | None,
    expected_prefix: str,
) -> None:
    """Verify run_() delegates to create_event_loop and honors VERTEBRA_LOOP and VERTEBRA_QUARANTINED_LOOPS."""
    monkeypatch.setenv("VERTEBRA_LOOP", loop_env)
    if quarantined_env is None:
        monkeypatch.delenv("VERTEBRA_QUARANTINED_LOOPS", raising=False)
    else:
        monkeypatch.setenv("VERTEBRA_QUARANTINED_LOOPS", quarantined_env)

    factory_calls: list[asyncio.AbstractEventLoop] = []

    def _spy_factory() -> asyncio.AbstractEventLoop:
        created = create_event_loop()
        factory_calls.append(created)
        return created

    monkeypatch.setattr("vertebra.utils.concurrency._pool.create_event_loop", _spy_factory)

    async def _inspect_loop(multiplier: int) -> tuple[str, list[str], int]:
        running = asyncio.get_running_loop()
        steps: list[str] = []

        async def _eager_probe() -> None:
            steps.append("eager_before_suspend")
            await asyncio.sleep(0)
            steps.append("resumed")

        probe_task = running.create_task(_eager_probe())
        steps.append("after_create_task")
        await probe_task
        return type(running).__module__, steps, 21 * multiplier

    blocking_inspect = run_(_inspect_loop)
    module_name, step_order, value = blocking_inspect(2)

    assert len(factory_calls) == 1
    assert factory_calls[0].is_closed()
    assert module_name.startswith(expected_prefix)
    assert step_order == ["eager_before_suspend", "after_create_task", "resumed"]
    assert value == 42

    async def _call_from_running_loop() -> int:
        _, _, nested_val = blocking_inspect(3)
        return nested_val

    assert asyncio.run(_call_from_running_loop(), loop_factory=create_event_loop) == 63
    assert len(factory_calls) == 1


@pytest.mark.parametrize("timeout_value", [0.01, 5, None, "custom", "never"])
def test_portal_call_preserves_timeout_kwarg_and_run_wrapper(timeout_value: Any) -> None:
    """Verify Portal.call and run_() forward timeout kwargs verbatim without popping."""

    async def _echo_timeout(*, timeout: Any) -> Any:
        await asyncio.sleep(0)
        return timeout

    with PortalProvider() as portal:
        assert portal.call(_echo_timeout, timeout=timeout_value) is timeout_value

    wrapped = run_(_echo_timeout)

    async def _invoke_inside_loop() -> Any:
        return wrapped(timeout=timeout_value)

    assert asyncio.run(_invoke_inside_loop()) is timeout_value


def test_portal_call_with_timeout_avoids_kwarg_collisions() -> None:
    """Verify call_with_timeout isolates positional func and timeout from callee kwargs."""

    async def _echo_kwargs(*, func: str, timeout: int) -> tuple[str, int]:
        await asyncio.sleep(0)
        return func, timeout

    async def _echo_timeout(*, timeout: int) -> int:
        await asyncio.sleep(0)
        return timeout

    provider = PortalProvider()
    with provider as portal:
        assert portal.call_with_timeout(_echo_timeout, 5.0, timeout=123) == 123
        assert provider.call_with_timeout(_echo_timeout, 2, timeout=99) == 99
        assert portal.call_with_timeout(_echo_kwargs, 5.0, func="ok", timeout=456) == ("ok", 456)


def test_portal_call_with_timeout_cancels_slow_coroutine() -> None:
    """Verify call_with_timeout cancels the scheduled task and raises RuntimeError on timeout."""
    cancelled = threading.Event()

    async def _slow_coro() -> None:
        try:
            await asyncio.sleep(5.0)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    with PortalProvider() as portal:
        with pytest.raises(RuntimeError, match="Portal call timed out after 0.05 seconds"):
            portal.call_with_timeout(_slow_coro, 0.05)
        assert cancelled.wait(timeout=2.0)


@pytest.mark.parametrize(
    "bad_timeout",
    [0, -0.5, float("nan"), float("inf"), float("-inf"), True, False, "1.0", None],
)
def test_portal_call_with_timeout_rejects_invalid_timeout(bad_timeout: Any) -> None:
    """Verify invalid timeouts raise ValueError before scheduling any coroutine."""
    scheduled = False

    async def _should_not_run() -> None:
        nonlocal scheduled
        scheduled = True

    provider = PortalProvider()
    with provider as portal:
        with pytest.raises(ValueError, match="Portal timeout must be a positive finite number"):
            portal.call_with_timeout(_should_not_run, bad_timeout)
        with pytest.raises(ValueError, match="Portal timeout must be a positive finite number"):
            provider.call_with_timeout(_should_not_run, bad_timeout)

    assert not scheduled


def test_portal_call_and_call_with_timeout_require_running_provider() -> None:
    """Verify call and call_with_timeout fail when PortalProvider is stopped or unstarted."""

    async def _echo_timeout(*, timeout: int) -> int:
        return timeout

    provider = PortalProvider()
    with pytest.raises(RuntimeError, match=r"Portal provider not running\. Call start\(\) first\."):
        provider.call_with_timeout(_echo_timeout, 1.0, timeout=1)
    with pytest.raises(RuntimeError, match=r"Portal provider not running\. Call start\(\) first\."):
        provider.call(_echo_timeout, timeout=1)

    provider.start()
    provider.stop()
    with pytest.raises(RuntimeError, match=r"Portal provider not running\. Call start\(\) first\."):
        provider.portal.call_with_timeout(_echo_timeout, 1.0, timeout=1)
    with pytest.raises(RuntimeError, match=r"Portal provider not running\. Call start\(\) first\."):
        provider.portal.call(_echo_timeout, timeout=1)


@pytest.mark.parametrize("backend", [LoopBackend.ASYNCIO, LoopBackend.AUTO], ids=["asyncio", "auto"])
def test_cancel_scope_edge_cases(backend: LoopBackend) -> None:
    """Verify CancelScope handles pre-cancel, no-await drain, sibling cancel, and outer cancel propagation."""

    async def _run() -> None:
        pre = CancelScope()
        pre.cancel()
        async with pre:
            await asyncio.sleep(10)
        assert pre.cancelled_caught is True

        no_await = CancelScope()
        no_await.cancel()
        async with no_await:
            value = 1 + 1
        assert value == 2
        await checkpoint()

        ready = asyncio.Event()
        holder: list[CancelScope] = []

        async def _sibling_target() -> bool:
            async with CancelScope() as scope:
                holder.append(scope)
                ready.set()
                await asyncio.sleep(10)
            await checkpoint()
            return scope.cancelled_caught

        target_task = asyncio.create_task(_sibling_target())
        await ready.wait()
        holder[0].cancel()
        assert await target_task is True

        outer_ready = asyncio.Event()
        outer_holder: list[CancelScope] = []

        async def _outer_cancel_target() -> None:
            async with CancelScope() as inner:
                outer_holder.append(inner)
                outer_ready.set()
                await asyncio.sleep(10)

        outer_task = asyncio.create_task(_outer_cancel_target())
        await outer_ready.wait()
        outer_holder[0].cancel()
        outer_task.cancel("outer")
        with pytest.raises(asyncio.CancelledError):
            await outer_task

    run_async(_run(), backend=backend)


@pytest.mark.parametrize("backend", [LoopBackend.ASYNCIO, LoopBackend.AUTO], ids=["asyncio", "auto"])
def test_shield_cleanup_completes_sequential_steps_under_cancellation(backend: LoopBackend) -> None:
    """Verify consecutive shield_cleanup calls finish even under repeated external cancellations."""

    async def _run() -> list[str]:
        events: list[str] = []
        started = asyncio.Event()
        in_rollback = asyncio.Event()
        release_rollback = asyncio.Event()

        async def _worker() -> None:
            try:
                started.set()
                await asyncio.sleep(10)
            finally:

                async def _rollback() -> None:
                    in_rollback.set()
                    await release_rollback.wait()
                    events.append("rollback")

                async def _close() -> None:
                    await checkpoint()
                    events.append("close")

                await shield_cleanup(_rollback())
                await shield_cleanup(_close())
                events.append("finally_exit")

        task = asyncio.create_task(_worker())
        await started.wait()
        task.cancel("first")
        await in_rollback.wait()
        task.cancel("second")
        await checkpoint()
        release_rollback.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        return events

    assert run_async(_run(), backend=backend) == ["rollback", "close", "finally_exit"]


@pytest.mark.parametrize("backend", [LoopBackend.ASYNCIO, LoopBackend.AUTO], ids=["asyncio", "auto"])
def test_shield_cleanup_propagates_contextvar_mutations(backend: LoopBackend) -> None:
    """Verify ContextVar mutations inside shield_cleanup propagate back to the caller context."""
    pinned: contextvars.ContextVar[str | None] = contextvars.ContextVar("pinned", default=None)

    async def _run() -> str | None:
        pinned.set("lease-1")

        async def _clear() -> None:
            await asyncio.sleep(0)
            pinned.set(None)

        await shield_cleanup(_clear())
        return pinned.get()

    assert run_async(_run(), backend=backend) is None


@pytest.mark.parametrize("backend", [LoopBackend.ASYNCIO, LoopBackend.AUTO], ids=["asyncio", "auto"])
def test_task_group_cancel_and_exception_group(backend: LoopBackend) -> None:
    """Verify TaskGroup supports sibling cancel() and surfaces ExceptionGroup on task failure."""

    async def _run() -> None:
        cleaned = False

        async def _background() -> None:
            nonlocal cleaned
            try:
                await asyncio.sleep(10)
            finally:
                cleaned = True

        async with TaskGroup() as tg:
            tg.start_soon(_background)
            await checkpoint()
            tg.cancel()
        assert tg.cancel_called is True
        assert cleaned is True

        async def _boom() -> None:
            await checkpoint()
            msg = "child failure"
            raise ValueError(msg)

        with pytest.raises(ExceptionGroup) as exc_info:
            async with TaskGroup() as failing_tg:
                failing_tg.start_soon(_boom)
                await asyncio.sleep(10)
        assert any(isinstance(err, ValueError) for err in exc_info.value.exceptions)

        spawned_results: list[str] = []

        async def _nested_child() -> None:
            await checkpoint()
            spawned_results.append("nested")

        async def _parent_child(group: TaskGroup) -> None:
            await checkpoint()
            group.start_soon(_nested_child)
            spawned_results.append("parent")

        async with TaskGroup() as nested_tg:
            nested_tg.start_soon(_parent_child, nested_tg)
        assert spawned_results == ["parent", "nested"]

    run_async(_run(), backend=backend)


@pytest.mark.parametrize("backend", [LoopBackend.ASYNCIO, LoopBackend.AUTO], ids=["asyncio", "auto"])
def test_memory_channel_rendezvous_bounded_unbounded_and_half_close(backend: LoopBackend) -> None:
    """Verify MemorySendStream/MemoryReceiveStream cover rendezvous, bounded, unbounded, timeout, and EOF."""

    async def _run() -> None:
        send_u: MemorySendStream[int]
        recv_u: MemoryReceiveStream[int]
        send_u, recv_u = create_memory_channel(math.inf)
        send_u.send_nowait(1)
        send_u.send_nowait(2)
        assert send_u.statistics().current_buffer_used == 2
        assert recv_u.receive_nowait() == 1
        assert await recv_u.receive(timeout=0.5) == 2
        with pytest.raises(WouldBlock):
            recv_u.receive_nowait()
        with pytest.raises(TimeoutError):
            await recv_u.receive(timeout=0.01)
        await send_u.aclose()
        assert recv_u.statistics().open_send_streams == 0
        with pytest.raises(EndOfStream):
            await recv_u.receive()
        with pytest.raises(ClosedResourceError):
            await send_u.send(3)

        send_r: MemorySendStream[str]
        recv_r: MemoryReceiveStream[str]
        send_r, recv_r = create_memory_channel(0)

        async def _producer() -> None:
            await send_r.send("ping")
            await send_r.aclose()

        received: list[str] = []
        async with TaskGroup() as tg:
            tg.start_soon(_producer)
            received = [item async for item in recv_r]
        assert received == ["ping"]

        send_b: MemorySendStream[int]
        recv_b: MemoryReceiveStream[int]
        send_b, recv_b = create_memory_channel(1)
        await recv_b.aclose()
        assert send_b.statistics().open_receive_streams == 0
        with pytest.raises(BrokenResourceError):
            send_b.send_nowait(10)

    run_async(_run(), backend=backend)


def test_fail_after_move_on_after_and_run_sync_no_abandon() -> None:
    """Verify fail_after, move_on_after, and run_sync(abandon_on_cancel=False) limiter discipline."""

    async def _run() -> None:
        with pytest.raises(TimeoutError):
            async with fail_after(0.01):
                await asyncio.sleep(1.0)

        async with move_on_after(0.01) as scope:
            await asyncio.sleep(1.0)
        assert scope.cancelled_caught is True

        limiter = CapacityLimiter(1)
        thread_started = threading.Event()
        release_thread = threading.Event()
        thread_finished = threading.Event()

        def _blocking() -> str:
            thread_started.set()
            release_thread.wait(timeout=2.0)
            thread_finished.set()
            return "done"

        task = asyncio.create_task(run_sync(_blocking, limiter=limiter, abandon_on_cancel=False))
        await asyncio.to_thread(thread_started.wait, 2.0)
        task.cancel()
        await wait_all_tasks_blocked()
        assert not task.done()
        release_thread.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert thread_finished.is_set()
        assert await run_sync(lambda x: x + 1, 41, limiter=limiter) == 42

    run_async(_run(), backend=LoopBackend.ASYNCIO)


def test_custom_loop_backend_registration_and_factory_spec(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify register_loop_backend, VERTEBRA_LOOP=module:factory, and create_runner integration."""
    created: list[asyncio.AbstractEventLoop] = []
    fake_mod = types.ModuleType("_fake_custom_loop_pkg")

    def _custom_factory() -> asyncio.AbstractEventLoop:
        loop = asyncio.new_event_loop()
        created.append(loop)
        return loop

    cast("Any", fake_mod).custom_loop = _custom_factory
    monkeypatch.setitem(sys.modules, "_fake_custom_loop_pkg", fake_mod)

    loop_from_spec = create_event_loop("_fake_custom_loop_pkg:custom_loop")
    try:
        assert len(created) == 1
        assert loop_from_spec is created[0]
    finally:
        loop_from_spec.close()

    spec = LoopBackendSpec(
        backend="custom_test_loop",
        module_name="_fake_custom_loop_pkg",
        platforms="all",
        factory_attr="custom_loop",
    )
    register_loop_backend(spec, priority=0)
    try:
        assert resolve_loop_backend("custom_test_loop") == LoopBackend.AUTO
        assert resolve_loop_backend("auto") == LoopBackend.AUTO
        with create_runner(backend="custom_test_loop") as runner:
            assert runner.run(asyncio.sleep(0, result="ok")) == "ok"
        assert len(created) == 2
    finally:
        assert unregister_loop_backend("custom_test_loop") is True
        assert unregister_loop_backend("custom_test_loop") is False


@pytest.mark.parametrize("backend", [LoopBackend.ASYNCIO, LoopBackend.AUTO], ids=["asyncio", "auto"])
def test_task_group_outer_cancel_during_aexit_and_eager_child_failure(backend: LoopBackend) -> None:
    """Verify TaskGroup propagates outer cancel during __aexit__, handles eager failures, and guards lifecycle."""

    async def _run() -> None:
        unentered = TaskGroup()
        with pytest.raises(RuntimeError, match="not active"):
            unentered.start_soon(checkpoint)

        sibling_started = asyncio.Event()
        cleanup_started = asyncio.Event()
        release_cleanup = asyncio.Event()

        async def _sibling_cancels_group(group: TaskGroup) -> None:
            sibling_started.set()
            await checkpoint()
            group.cancel()

        async def _slow_cleanup_child() -> None:
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                cleanup_started.set()
                await release_cleanup.wait()
                raise

        async def _host_cancelled_during_exit() -> None:
            async with TaskGroup() as tg:
                tg.start_soon(_slow_cleanup_child)
                tg.start_soon(_sibling_cancels_group, tg)
                await asyncio.sleep(10)

        outer_task = asyncio.create_task(_host_cancelled_during_exit())
        await cleanup_started.wait()
        outer_task.cancel("outer-timeout")
        await checkpoint()
        release_cleanup.set()
        with pytest.raises(asyncio.CancelledError):
            await outer_task

        eager_ran_after_abort = False

        async def _fail_immediately() -> None:
            msg = "eager-boom"
            raise ValueError(msg)

        async def _should_not_execute_eagerly() -> None:
            nonlocal eager_ran_after_abort
            eager_ran_after_abort = True

        with pytest.raises(ExceptionGroup) as exc_info:
            async with TaskGroup() as eager_tg:
                eager_tg.start_soon(_fail_immediately)
                skipped = eager_tg.start_soon(_should_not_execute_eagerly)
                assert skipped.cancelled()
                await asyncio.sleep(10)
        assert not eager_ran_after_abort
        assert [type(e) for e in exc_info.value.exceptions] == [ValueError]

        async with TaskGroup() as reusable_check:
            with pytest.raises(RuntimeError, match="already been entered"):
                await reusable_check.__aenter__()

    run_async(_run(), backend=backend)


@pytest.mark.parametrize("backend", [LoopBackend.ASYNCIO, LoopBackend.AUTO], ids=["asyncio", "auto"])
def test_shield_cleanup_timeout_same_tick_and_task_id_isolation(backend: LoopBackend) -> None:
    """Verify shield_cleanup enforces timeout, preserves owner task id without leaking to children, and handles same-tick races."""

    async def _run() -> None:
        owner_id = current_task_id()
        assert owner_id is not None

        async def _inspect_ids() -> tuple[int | None, int | None]:
            inside_id = current_task_id()

            async def _child() -> int | None:
                return current_task_id()

            child_id = await asyncio.create_task(_child())
            return inside_id, child_id

        inside_id, child_id = await shield_cleanup(_inspect_ids(), timeout=math.inf)
        assert inside_id == owner_id
        assert child_id is not None
        assert child_id != owner_id

        with pytest.raises(ValueError, match="NaN"):
            await shield_cleanup(checkpoint(), timeout=math.nan)

        with pytest.raises(TimeoutError):
            await shield_cleanup(asyncio.sleep(10), timeout=0.01)

        ready = asyncio.Event()
        release = asyncio.Event()
        step_results: list[str] = []

        async def _same_tick_worker() -> None:
            async def _step_one() -> str:
                ready.set()
                await release.wait()
                return "done-1"

            async def _step_two() -> str:
                await checkpoint()
                return "done-2"

            step_results.append(await shield_cleanup(_step_one()))
            step_results.append(await shield_cleanup(_step_two()))

        worker = asyncio.create_task(_same_tick_worker())
        await ready.wait()
        release.set()
        worker.cancel("same-tick")
        with pytest.raises(asyncio.CancelledError):
            await worker
        assert step_results == ["done-1", "done-2"]

    run_async(_run(), backend=backend)


@pytest.mark.parametrize("bad_size", [-1, True, False, 1.5, "1"])
def test_create_memory_channel_rejects_invalid_buffer_size(bad_size: Any) -> None:
    """Verify create_memory_channel rejects negative, boolean, float, or non-numeric buffer sizes."""
    with pytest.raises(ValueError, match="max_buffer_size"):
        create_memory_channel(bad_size)


@pytest.mark.parametrize("backend", [LoopBackend.ASYNCIO, LoopBackend.AUTO], ids=["asyncio", "auto"])
def test_memory_channel_waiter_cleanup_requeue_close_and_backpressure(backend: LoopBackend) -> None:
    """Verify memory channels clean up waiters, preserve items on cancel-vs-send, wake closed receivers, and bound buffers."""

    async def _run() -> None:
        send_s: MemorySendStream[str]
        recv_s: MemoryReceiveStream[str]
        send_s, recv_s = create_memory_channel(1)
        for _ in range(5):
            with pytest.raises(TimeoutError):
                await recv_s.receive(timeout=0.0)
        assert len(recv_s._state.receive_waiters) == 0

        recv_waiting = asyncio.Event()

        async def _cancellable_receiver() -> str:
            recv_waiting.set()
            return await recv_s.receive()

        recv_task = asyncio.create_task(_cancellable_receiver())
        await recv_waiting.wait()
        await wait_all_tasks_blocked()
        send_s.send_nowait("must-not-drop")
        recv_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await recv_task
        assert recv_s.receive_nowait() == "must-not-drop"

        send_s.send_nowait("first")
        sender_done = asyncio.Event()

        async def _blocked_sender() -> None:
            await send_s.send("second")
            sender_done.set()

        sender_task = asyncio.create_task(_blocked_sender())
        await wait_all_tasks_blocked()
        assert not sender_done.is_set()
        assert recv_s.receive_nowait() == "first"
        await sender_task
        assert sender_done.is_set()
        assert recv_s.receive_nowait() == "second"

        recv_clone = recv_s.clone()
        blocked_on_clone = asyncio.create_task(recv_clone.receive())
        await wait_all_tasks_blocked()
        recv_clone.close()
        with pytest.raises(ClosedResourceError):
            await blocked_on_clone
        assert send_s.statistics().open_receive_streams == 1

        send_clone = send_s.clone()
        send_clone.close()
        assert recv_s.statistics().open_send_streams == 1
        send_s.close()
        with pytest.raises(EndOfStream):
            await recv_s.receive()

        send_b: MemorySendStream[int]
        recv_b: MemoryReceiveStream[int]
        send_b, recv_b = create_memory_channel(0)
        blocked_send = asyncio.create_task(send_b.send(99))
        await wait_all_tasks_blocked()
        blocked_send.cancel()
        with pytest.raises(asyncio.CancelledError):
            await blocked_send
        assert len(send_b._state.send_waiters) == 0
        recv_b.close()
        with pytest.raises(BrokenResourceError):
            await send_b.send(100)

    run_async(_run(), backend=backend)


@pytest.mark.parametrize("backend", [LoopBackend.ASYNCIO, LoopBackend.AUTO], ids=["asyncio", "auto"])
def test_cancel_scope_deadline_cross_thread_and_swallowed_cancel(backend: LoopBackend) -> None:
    """Verify CancelScope handles deadline expiry, early timer cleanup, cross-thread cancel, and swallowed cancels."""

    async def _run() -> None:
        loop = asyncio.get_running_loop()
        async with CancelScope(deadline=loop.time() + 0.01) as timed:
            await asyncio.sleep(10)
        assert timed.cancelled_caught is True

        async with CancelScope(deadline=loop.time() + 60.0) as early:
            original_handle = early._handle
            assert original_handle is not None
            early.cancel()
            assert original_handle.cancelled()
            await asyncio.sleep(10)
        assert early.cancelled_caught is True

        ready = asyncio.Event()
        holder: list[CancelScope] = []

        async def _cross_thread_target() -> bool:
            async with CancelScope() as scope:
                holder.append(scope)
                ready.set()
                await asyncio.sleep(10)
            return scope.cancelled_caught

        target = asyncio.create_task(_cross_thread_target())
        await ready.wait()
        cancel_thread = threading.Thread(target=holder[0].cancel)
        cancel_thread.start()
        cancel_thread.join(timeout=2.0)
        assert await target is True

        current = asyncio.current_task()
        assert current is not None
        base_cancelling = current.cancelling()
        async with CancelScope() as swallowed:
            swallowed.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(10)
        assert current.cancelling() == base_cancelling

    run_async(_run(), backend=backend)


async def test_sync_pool_stop_iteration_does_not_deadlock(sync_pool: SyncPool) -> None:
    """Verify SyncPool translates StopIteration without leaving the completion queue deadlocked."""

    def _raise_stop_iteration() -> int:
        raise StopIteration("eof")

    with pytest.raises(RuntimeError, match="StopIteration"):
        await sync_pool.submit_async(_raise_stop_iteration)
    assert await sync_pool.submit_async(lambda x: x + 1, 41) == 42


def test_portal_provider_start_failure_raises_without_deadlock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PortalProvider.start() surfaces loop creation failures instead of hanging indefinitely."""

    def _broken_loop() -> asyncio.AbstractEventLoop:
        msg = "loop init failed"
        raise RuntimeError(msg)

    monkeypatch.setattr("vertebra.utils.concurrency._portal.create_event_loop", _broken_loop)
    provider = PortalProvider()
    with pytest.raises(RuntimeError, match="loop init failed"):
        provider.start()
    assert not provider.is_running


def test_loop_discovery_quarantine_min_python_and_unknown_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify strict free-threaded quarantine persists, min_python gates specs, and unknown names fall back consistently."""
    assert resolve_loop_backend("nonexistent_loop_name") == LoopBackend.ASYNCIO
    fallback_loop = create_event_loop("nonexistent_loop_name")
    try:
        assert type(fallback_loop).__module__.startswith("asyncio")
    finally:
        fallback_loop.close()

    bad_factory_loop = create_event_loop(":missing_module")
    try:
        assert type(bad_factory_loop).__module__.startswith("asyncio")
    finally:
        bad_factory_loop.close()

    future_mod = types.ModuleType("_future_py_loop_pkg")
    cast("Any", future_mod).new_event_loop = asyncio.new_event_loop
    monkeypatch.setitem(sys.modules, "_future_py_loop_pkg", future_mod)
    future_spec = LoopBackendSpec(
        backend="future_py_loop",
        module_name="_future_py_loop_pkg",
        min_python=(99, 0),
    )
    register_loop_backend(future_spec, priority=0)
    try:
        assert resolve_loop_backend("future_py_loop") == LoopBackend.ASYNCIO
    finally:
        unregister_loop_backend("future_py_loop")

    gil_state = [False]
    gil_mod = types.ModuleType("_gil_enabling_loop_pkg")
    cast("Any", gil_mod).new_event_loop = asyncio.new_event_loop

    def _fake_import_optional(name: str) -> Any:
        if name == "_gil_enabling_loop_pkg":
            gil_state[0] = True
            return gil_mod
        return None

    monkeypatch.setenv("VERTEBRA_STRICT_FREE_THREADING", "True")
    monkeypatch.setattr(sysconfig, "get_config_var", lambda key: 1 if key == "Py_GIL_DISABLED" else None)
    monkeypatch.setattr(_loops_mod, "is_free_threaded", lambda: not gil_state[0])
    monkeypatch.setattr(_loops_mod, "import_optional", _fake_import_optional)
    monkeypatch.setattr(_loops_mod, "_QUARANTINED_LOOP_MODULES", set())

    assert _loops_mod._load_loop_module("_gil_enabling_loop_pkg", set()) is None
    assert _loops_mod._load_loop_module("_gil_enabling_loop_pkg", set()) is None


@pytest.fixture(scope="module")
async def _shared_module_async_resource() -> asyncio.AbstractEventLoop:
    return asyncio.get_running_loop()


@pytest.fixture(scope="module", params=["p1", "p2"])
async def _parametrized_module_async_resource(
    request: pytest.FixtureRequest,
) -> tuple[str, asyncio.AbstractEventLoop]:
    return str(request.param), asyncio.get_running_loop()


async def test_conftest_shared_runner_survives_parametrized_module_fixture_teardown(
    _shared_module_async_resource: asyncio.AbstractEventLoop,
    _parametrized_module_async_resource: tuple[str, asyncio.AbstractEventLoop],
) -> None:
    """Verify parametrized module async fixtures do not close the shared module runner for sibling fixtures."""
    param, param_loop = _parametrized_module_async_resource
    assert param in {"p1", "p2"}
    assert param_loop is _shared_module_async_resource
    assert asyncio.get_running_loop() is _shared_module_async_resource


async def test_async_loop_sharded_resource_single_flight_and_error_recovery() -> None:
    """Concurrent cold-start get() calls invoke the async factory once and recover cleanly after errors."""
    calls = 0
    started = asyncio.Event()
    release = asyncio.Event()

    async def _factory() -> object:
        nonlocal calls
        calls += 1
        started.set()
        await asyncio.wait_for(release.wait(), timeout=5.0)
        return object()

    resource: AsyncLoopShardedResource[object] = AsyncLoopShardedResource(_factory)
    tasks = [asyncio.create_task(resource.get()) for _ in range(16)]
    try:
        await asyncio.wait_for(started.wait(), timeout=5.0)
        release.set()
        results = await asyncio.wait_for(asyncio.gather(*tasks), timeout=5.0)
    finally:
        release.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    assert calls == 1
    assert all(item is results[0] for item in results)
    assert resource.shard_count == 1

    attempts = 0

    async def _flaky_factory() -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            msg = "transient cold-start failure"
            raise RuntimeError(msg)
        return "recovered"

    flaky: AsyncLoopShardedResource[str] = AsyncLoopShardedResource(_flaky_factory)
    with pytest.raises(RuntimeError, match="transient cold-start failure"):
        await flaky.get()
    assert await flaky.get() == "recovered"
    assert attempts == 2


async def test_sync_pool_and_capacity_limiter_avoid_warm_getpid_and_reset_on_fork(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Warm SyncPool and CapacityLimiter paths skip os.getpid() and reset cleanly on fork-epoch bump."""
    pool = SyncPool(max_workers=2)
    limiter = CapacityLimiter(4)
    try:
        assert await pool.submit_async(lambda x: x + 1, 1) == 2
        async with limiter:
            pass

        pid_calls = 0
        real_getpid = os.getpid

        def _spy_getpid() -> int:
            nonlocal pid_calls
            pid_calls += 1
            return real_getpid()

        monkeypatch.setattr(os, "getpid", _spy_getpid)

        for idx in range(8):
            assert await pool.submit_async(lambda x: x * 2, idx) == idx * 2
            async with limiter:
                pass
        assert pid_calls == 0

        sem_before_resize = limiter._semaphore
        limiter.total_tokens = 2
        assert limiter.total_tokens == 2
        sem_after_resize = limiter._semaphore
        assert sem_after_resize is not sem_before_resize

        exec_before_fork = pool._ensure_executor()
        sem_before_fork = limiter._semaphore
        _pool_mod._bump_fork_epoch()
        exec_after_fork = pool._ensure_executor()
        sem_after_fork = limiter._semaphore
        assert exec_after_fork is not exec_before_fork
        assert sem_after_fork is not sem_before_fork
        assert await pool.submit_async(lambda x: x + 10, 5) == 15
        exec_before_fork.shutdown(wait=True)
    finally:
        pool.shutdown(wait=True)


@pytest.mark.parametrize(
    ("config_key", "expected_loaded"),
    [("Py_GIL_DISABLED", False), ("Py_GIL_Disabled", True)],
    ids=["canonical-key-quarantines", "wrong-case-ignored"],
)
def test_load_loop_module_queries_canonical_py_gil_disabled_key(
    monkeypatch: pytest.MonkeyPatch,
    config_key: str,
    expected_loaded: bool,
) -> None:
    """Verify _load_loop_module reads sysconfig key Py_GIL_DISABLED rather than mixed-case Py_GIL_Disabled."""
    queried_keys: list[str] = []
    gil_state = [False]
    gil_mod = types.ModuleType("_gil_case_probe_pkg")
    cast("Any", gil_mod).new_event_loop = asyncio.new_event_loop

    def _fake_get_config_var(key: str) -> Any:
        queried_keys.append(key)
        return 1 if key == config_key else None

    def _fake_import_optional(name: str) -> Any:
        if name == "_gil_case_probe_pkg":
            gil_state[0] = True
            return gil_mod
        return None

    monkeypatch.setenv("VERTEBRA_STRICT_FREE_THREADING", "True")
    monkeypatch.setattr(sysconfig, "get_config_var", _fake_get_config_var)
    monkeypatch.setattr(_loops_mod, "is_free_threaded", lambda: not gil_state[0])
    monkeypatch.setattr(_loops_mod, "import_optional", _fake_import_optional)
    monkeypatch.setattr(_loops_mod, "_QUARANTINED_LOOP_MODULES", set())

    loaded = _loops_mod._load_loop_module("_gil_case_probe_pkg", set())
    assert queried_keys == ["Py_GIL_DISABLED"]
    assert (loaded is not None) is expected_loaded


@pytest.mark.parametrize(
    ("anyio_present", "co_name", "co_filename", "eager_start", "expected_eager", "expected_cr_code_reads"),
    [
        (False, "_run_coro", "/fake/anyio/_core/_tasks.py", None, True, 0),
        (False, "_run_coro", "/fake/anyio/_core/_tasks.py", True, True, 0),
        (False, "_run_coro", "/fake/anyio/_core/_tasks.py", False, False, 0),
        (True, "_run_coro", "/fake/anyio/_core/_tasks.py", None, False, 1),
        (True, "_run_coro", "/fake/anyio/_core/_tasks.py", True, False, 1),
        (True, "_run_coro", "/fake/anyio/_core/_tasks.py", False, False, 0),
        (True, "_run_coro", "/fake/other/tasks.py", None, True, 1),
        (True, "user_handler", "/fake/anyio/_core/_tasks.py", None, True, 1),
        (True, None, "", None, True, 1),
    ],
    ids=[
        "absent-none-skips-cr-code",
        "absent-true-skips-cr-code",
        "absent-false-defers",
        "present-anyio-run-coro-none-defers",
        "present-anyio-run-coro-true-defers",
        "present-false-short-circuits",
        "present-other-file-eager",
        "present-other-func-eager",
        "present-no-cr-code-eager",
    ],
)
def test_should_start_eagerly_and_eager_task_factory_anyio_fast_path(
    monkeypatch: pytest.MonkeyPatch,
    anyio_present: bool,
    co_name: str | None,
    co_filename: str,
    eager_start: bool | None,
    expected_eager: bool,
    expected_cr_code_reads: int,
) -> None:
    """Verify should_start_eagerly and _eager_task_factory skip cr_code when anyio is absent from sys.modules."""
    if anyio_present:
        monkeypatch.setitem(sys.modules, "anyio", types.ModuleType("anyio"))
    else:
        monkeypatch.delitem(sys.modules, "anyio", raising=False)

    fake_code = (
        compile("pass", co_filename, "exec").replace(co_name=co_name, co_filename=co_filename)
        if co_name is not None
        else None
    )

    class _ProbeCoro:
        def __init__(self) -> None:
            self.reads = 0

        @property
        def cr_code(self) -> Any:
            self.reads += 1
            if fake_code is None:
                raise AttributeError("cr_code")
            return fake_code

    direct_probe = _ProbeCoro()
    assert _loops_mod.should_start_eagerly(direct_probe, eager_start) is expected_eager
    assert direct_probe.reads == expected_cr_code_reads

    captured: list[bool | None] = []

    def _spy_task(*_args: Any, **kwargs: Any) -> Any:
        captured.append(kwargs.get("eager_start"))
        return types.SimpleNamespace(done=lambda: True)

    monkeypatch.setattr(asyncio, "Task", _spy_task)
    factory_probe = _ProbeCoro()
    _loops_mod._eager_task_factory(cast("Any", object()), factory_probe, eager_start=eager_start)
    assert captured == [expected_eager]
    assert factory_probe.reads == expected_cr_code_reads
