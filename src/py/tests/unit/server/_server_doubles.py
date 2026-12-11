"""Shared request and dispatch test doubles for server unit tests."""

import asyncio
import threading
from collections.abc import Awaitable, Callable, Sequence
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


class AsgiWebSocketPeer:
    """Queue-backed client side of one ASGI WebSocket session, positioned before ``websocket.connect``."""

    def __init__(
        self,
        path: str = "/",
        *,
        root_path: str = "",
        query: bytes = b"",
        headers: Sequence[tuple[str, str]] = (),
        subprotocols: Sequence[str] = (),
        http_response: bool = True,
        scheme: str = "ws",
        client: tuple[str, int] = ("127.0.0.1", 50000),
    ) -> None:
        self.inbound: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.sent: list[dict[str, Any]] = []
        self._sent_event = asyncio.Event()
        self.scope: dict[str, Any] = {
            "type": "websocket",
            "asgi": {"version": "3.0", "spec_version": "2.4"},
            "http_version": "1.1",
            "scheme": scheme,
            "path": path,
            "raw_path": path.encode("latin-1"),
            "root_path": root_path,
            "query_string": query,
            "headers": [(name.lower().encode("latin-1"), value.encode("latin-1")) for name, value in headers],
            "client": client,
            "server": ("app.test", 80),
            "subprotocols": list(subprotocols),
            "state": {},
            "extensions": {"websocket.http.response": {}} if http_response else {},
        }
        self.inbound.put_nowait({"type": "websocket.connect"})

    async def receive(self) -> dict[str, Any]:
        """Return the next client event."""
        return await self.inbound.get()

    async def send(self, message: dict[str, Any]) -> None:
        """Record one server event."""
        self.sent.append(message)
        self._sent_event.set()

    def push_text(self, text: str) -> None:
        """Queue one client text message."""
        self.inbound.put_nowait({"type": "websocket.receive", "text": text})

    def disconnect(self, code: int = 1000) -> None:
        """Queue a client disconnect."""
        self.inbound.put_nowait({"type": "websocket.disconnect", "code": code, "reason": ""})

    async def run(self, app: Callable[..., Awaitable[None]]) -> None:
        """Run ``app`` until it returns."""
        await asyncio.wait_for(app(self.scope, self.receive, self.send), timeout=5)

    async def wait_for(self, event_type: str) -> dict[str, Any]:
        """Wait until the server sends an event of ``event_type`` and return it."""
        while True:
            for message in self.sent:
                if message["type"] == event_type:
                    return message
            self._sent_event.clear()
            await asyncio.wait_for(self._sent_event.wait(), timeout=5)

    def types(self) -> list[str]:
        """Return the types of the recorded server events."""
        return [message["type"] for message in self.sent]
