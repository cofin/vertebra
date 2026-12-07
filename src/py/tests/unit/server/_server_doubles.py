"""Shared request and dispatch test doubles for server unit tests."""

import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from vertebra._vertebra import Request, Response
from vertebra.server._dispatch import BatchDispatchPlan, dispatch_batch
from vertebra.server._exception_policy import ExceptionDispatchContext
from vertebra.server._loops import EventLoopPool


def _make_request(
    handler_id: int = 1,
    request_id: int = 1,
    method: str = "GET",
    path: str = "/test",
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
    query: str | None = None,
) -> Request:
    """Build a native Request via Request.from_parts for dispatch and worker tests."""
    full_path = f"{path}?{query}" if query else path
    header_pairs = list(headers.items()) if headers else None
    return Request.from_parts(
        method,
        full_path,
        body=body,
        request_id=request_id,
        handler_id=handler_id,
        headers=header_pairs,
    )


class _SubmitCollector:
    """Thread-safe submission collector using a condition variable instead of polling."""

    def __init__(self) -> None:
        self.items: list[Response] = []
        self._cond = threading.Condition()

    def append(self, response: Response) -> None:
        with self._cond:
            self.items.append(response)
            self._cond.notify_all()

    def wait_for(self, count: int, timeout: float = 2.0) -> list[Response]:
        with self._cond:
            if not self._cond.wait_for(lambda: len(self.items) >= count, timeout=timeout):
                msg = f"Timed out waiting for {count} submissions; got {len(self.items)}"
                raise TimeoutError(msg)
            return self.items


def _dispatch_collect(
    plan: BatchDispatchPlan,
    mounts: list[tuple[str, Any, str]] | None = None,
    *,
    pool: EventLoopPool | None = None,
    executor: ThreadPoolExecutor | None = None,
    exception_context: ExceptionDispatchContext | None = None,
) -> list[Response]:
    """Dispatch a plan asynchronously and wait for every expected response via _SubmitCollector."""
    expected = (
        len(plan.sync_native)
        + len(plan.sync_thread)
        + len(plan.async_native)
        + sum(len(entries) for entries in plan.mounts.values())
        + len(plan.unmatched)
    )
    collector = _SubmitCollector()
    needs_pool = bool(plan.async_native) or any(
        proto == "rsgi" for prefix, _adapter, proto in (mounts or ()) if prefix in plan.mounts
    )
    owned_pool = EventLoopPool(size=1) if (pool is None and needs_pool) else None
    active_pool = pool if pool is not None else owned_pool
    try:
        dispatch_batch(
            plan,
            mounts or [],
            active_pool,
            submit=collector.append,
            executor=executor,
            exception_context=exception_context,
        )
        return collector.wait_for(expected) if expected else []
    finally:
        if owned_pool is not None:
            owned_pool.stop()
