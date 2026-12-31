"""Unit tests for the shared sync-to-async coroutine bridge."""

import asyncio
import atexit
import concurrent.futures
import contextvars
import inspect
from typing import Any

import pytest

from vertebra.extensions.web import sync_bridge as sync_bridge_mod
from vertebra.extensions.web.sync_bridge import run_coro_sync, shutdown_sync_bridge_pool


async def _yield_once() -> None:
    """Suspend for one event-loop turn without calling a wall-clock sleep."""
    loop = asyncio.get_running_loop()
    ready: asyncio.Future[None] = loop.create_future()
    loop.call_soon(ready.set_result, None)
    await ready


def test_sync_bridge_outside_and_inside_event_loop() -> None:
    """Verify run_coro_sync runs outside and inside a running loop while reusing one pool."""

    async def _double(value: int) -> int:
        await _yield_once()
        return value * 2

    assert run_coro_sync(_double(21)) == 42

    async def _run_nested() -> tuple[int, int, object, object]:
        first = run_coro_sync(_double(5))
        pool_first = sync_bridge_mod._bridge_pool
        second = run_coro_sync(_double(9))
        pool_second = sync_bridge_mod._bridge_pool
        return first, second, pool_first, pool_second

    first, second, pool_first, pool_second = asyncio.run(_run_nested())
    assert first == 10
    assert second == 18
    assert pool_first is not None
    assert pool_first is pool_second


async def test_sync_bridge_propagates_and_isolates_contextvars() -> None:
    """Verify caller contextvars propagate into bridge workers without leaking mutations back."""
    request_id: contextvars.ContextVar[str] = contextvars.ContextVar("vtb_bridge_req_id", default="unset")
    shutdown_sync_bridge_pool()

    async def _read_and_mutate(updated: str) -> str:
        observed = request_id.get()
        request_id.set(updated)
        return observed

    token = request_id.set("req-1")
    try:
        assert run_coro_sync(_read_and_mutate("mutated-1")) == "req-1"
        assert request_id.get() == "req-1"
    finally:
        request_id.reset(token)

    assert run_coro_sync(_read_and_mutate("mutated-2")) == "unset"
    assert request_id.get() == "unset"


async def test_sync_bridge_nested_depth_exceeding_pool_size_does_not_deadlock() -> None:
    """Verify re-entrant calls deeper than the 4-worker pool complete on dedicated threads."""
    trace_var: contextvars.ContextVar[int] = contextvars.ContextVar("vtb_bridge_depth", default=0)

    async def _recurse(depth: int) -> list[int]:
        await _yield_once()
        seen = trace_var.get()
        if depth == 0:
            return [seen]
        trace_var.set(seen + 1)
        return [seen, *run_coro_sync(_recurse(depth - 1))]

    token = trace_var.set(1)
    try:
        assert run_coro_sync(_recurse(6)) == [1, 2, 3, 4, 5, 6, 7]
        assert trace_var.get() == 1
    finally:
        trace_var.reset(token)


async def test_sync_bridge_closes_coroutine_on_submit_error_and_cancelled_future(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify unstarted coroutines are closed when pool submission fails or a future is cancelled."""

    async def _never_runs() -> int:
        return 7

    def _raise_submit(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("pool shut down")

    monkeypatch.setattr(sync_bridge_mod, "_submit_in_context", _raise_submit)
    failed_coro = _never_runs()
    with pytest.raises(RuntimeError, match="pool shut down"):
        run_coro_sync(failed_coro)
    assert inspect.getcoroutinestate(failed_coro) == inspect.CORO_CLOSED

    def _return_cancelled(*_args: Any, **_kwargs: Any) -> concurrent.futures.Future[int]:
        fut: concurrent.futures.Future[int] = concurrent.futures.Future()
        fut.cancel()
        return fut

    monkeypatch.setattr(sync_bridge_mod, "_submit_in_context", _return_cancelled)
    cancelled_coro = _never_runs()
    with pytest.raises(concurrent.futures.CancelledError):
        run_coro_sync(cancelled_coro)
    assert inspect.getcoroutinestate(cancelled_coro) == inspect.CORO_CLOSED


async def test_sync_bridge_atexit_resets_and_reregisters_across_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify shutdown_sync_bridge_pool unregisters atexit and the next call re-registers it."""
    shutdown_sync_bridge_pool()
    registered: list[Any] = []
    unregistered: list[Any] = []
    real_register = atexit.register
    real_unregister = atexit.unregister

    def _spy_register(func: Any, *args: Any, **kwargs: Any) -> Any:
        registered.append(func)
        return real_register(func, *args, **kwargs)

    def _spy_unregister(func: Any) -> None:
        unregistered.append(func)
        real_unregister(func)

    monkeypatch.setattr(atexit, "register", _spy_register)
    monkeypatch.setattr(atexit, "unregister", _spy_unregister)

    async def _value(item: int) -> int:
        return item

    def _is_registered() -> bool:
        return sync_bridge_mod._atexit_registered

    try:
        assert _is_registered() is False
        assert run_coro_sync(_value(1)) == 1
        assert _is_registered() is True
        assert registered == [shutdown_sync_bridge_pool]

        shutdown_sync_bridge_pool()
        assert _is_registered() is False
        assert sync_bridge_mod._bridge_pool is None
        assert unregistered == [shutdown_sync_bridge_pool]

        assert run_coro_sync(_value(2)) == 2
        assert _is_registered() is True
        assert registered == [shutdown_sync_bridge_pool, shutdown_sync_bridge_pool]
    finally:
        shutdown_sync_bridge_pool()
