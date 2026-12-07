"""End-to-end tests for BackgroundResponse after-response execution and async on_direct_submit hooks."""

from __future__ import annotations

import asyncio
import functools
import logging
import warnings
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from advanced_alchemy.config import EngineConfig
from sqlalchemy import Integer, String, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.pool import StaticPool

from vertebra import Provider, TypeDependency, Vertebra, get, post
from vertebra._vertebra import Request, Response
from vertebra.extensions.alchemy import AlchemyAsyncConfig, AlchemyPlugin
from vertebra.framework.middleware._types import NextHandler
from vertebra.framework.queues import BackgroundResponse, QueueConfig, QueuePlugin, task
from vertebra.server._exception_policy import ExceptionDispatchContext
from vertebra.server._responses import (
    _await_async_item,
    _notify_direct_submit,
    _submit_coerced,
    _submit_with_before_send,
)
from vertebra.testing import AsyncTestClient, TestClient


class _MailerConfig:
    """App-scoped dependency injected into deferred queue tasks."""

    def __init__(self, sender: str) -> None:
        self.sender = sender


class _DirectSubmitBase(DeclarativeBase):
    """Declarative base for AlchemyPlugin direct-submit integration tests."""


class _AuditEntry(_DirectSubmitBase):
    """Simple SQLAlchemy ORM model used to assert AlchemyPlugin session commit behavior."""

    __tablename__ = "bg_direct_submit_audit_entries"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    label: Mapped[str] = mapped_column(String(120))


class _AsyncDirectSubmitHook:
    """``before_send`` hook implementing an async ``on_direct_submit`` completion callback."""

    def __init__(self, events: list[tuple[str, int, int]]) -> None:
        self._events = events

    def __call__(self, response: Response, request: Request) -> Response:
        self._events.append(("before_send", request.request_id, response.status))
        return response

    async def on_direct_submit(self, request: Request, status_code: int) -> None:
        await asyncio.sleep(0)
        self._events.append(("on_direct_submit", request.request_id, status_code))


def test_background_response_defer_sync_and_async_handlers_via_test_client() -> None:
    """Verify sync and async handlers returning BackgroundResponse enqueue deferred tasks and drain with DI."""
    delivered: list[str] = []

    @task(name="bg_test.sync_client.send_welcome", lane="io")
    async def send_welcome(email: str, mailer: TypeDependency[_MailerConfig]) -> str:
        msg = f"{mailer.sender}->{email}"
        delivered.append(msg)
        return msg

    queue_plugin = QueuePlugin(
        QueueConfig(backend_url="memory://"),
        tasks=[send_welcome],
        auto_register_tasks=False,
    )

    @post("/signup-sync")
    def signup_sync() -> BackgroundResponse:
        return BackgroundResponse(
            content={"created": True, "mode": "sync"},
            background=send_welcome.defer("sync@example.com"),
            status_code=201,
            headers={"X-Enqueue-Mode": "sync"},
        )

    @post("/signup-async")
    async def signup_async() -> BackgroundResponse:
        return BackgroundResponse(
            content={"created": True, "mode": "async"},
            background=send_welcome.defer("async@example.com"),
            status_code=201,
            headers={"X-Enqueue-Mode": "async"},
        )

    app = Vertebra(
        route_handlers=[signup_sync, signup_async],
        dependencies={
            _MailerConfig: Provider.value(_MailerConfig("noreply@vertebra.dev"), key=_MailerConfig, scope="app")
        },
        plugins=[queue_plugin],
    )

    with TestClient(app) as client:
        sync_res = client.post("/signup-sync")
        assert sync_res.status_code == 201
        assert sync_res.headers.get("x-enqueue-mode") == "sync"
        assert sync_res.json() == {"created": True, "mode": "sync"}

        async_res = client.post("/signup-async")
        assert async_res.status_code == 201
        assert async_res.headers.get("x-enqueue-mode") == "async"
        assert async_res.json() == {"created": True, "mode": "async"}

        assert delivered == []
        drained = client._run_coro(queue_plugin.service.drain_once(lanes=("io",)))
        assert drained == [
            "noreply@vertebra.dev->sync@example.com",
            "noreply@vertebra.dev->async@example.com",
        ]
        assert delivered == drained


@pytest.mark.anyio
async def test_background_response_defer_sync_and_async_handlers_via_async_test_client() -> None:
    """Verify AsyncTestClient executes BackgroundResponse deferred enqueue and drains tasks with DI."""
    delivered: list[str] = []

    @task(name="bg_test.async_client.send_receipt", lane="io")
    async def send_receipt(order_id: str, mailer: TypeDependency[_MailerConfig]) -> str:
        msg = f"{mailer.sender}:{order_id}"
        delivered.append(msg)
        return msg

    queue_plugin = QueuePlugin(
        QueueConfig(backend_url="memory://"),
        tasks=[send_receipt],
        auto_register_tasks=False,
    )

    async def add_trace_middleware(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-middleware", "applied")
        return response

    @post("/orders-sync")
    def create_order_sync() -> BackgroundResponse:
        return BackgroundResponse(
            content={"order_id": "ord-sync"},
            background=send_receipt.defer("ord-sync"),
            status_code=201,
            headers={"X-Order": "sync"},
        )

    @post("/orders-async")
    async def create_order_async() -> BackgroundResponse:
        return BackgroundResponse(
            content={"order_id": "ord-async"},
            background=send_receipt.defer("ord-async"),
            status_code=201,
            headers={"X-Order": "async"},
        )

    app = Vertebra(
        route_handlers=[create_order_sync, create_order_async],
        dependencies={
            _MailerConfig: Provider.value(_MailerConfig("billing@vertebra.dev"), key=_MailerConfig, scope="app")
        },
        plugins=[queue_plugin],
        middleware=[add_trace_middleware],
    )

    async with AsyncTestClient(app) as client:
        sync_res = await client.post("/orders-sync")
        assert sync_res.status_code == 201
        assert sync_res.headers.get("x-order") == "sync"
        assert sync_res.headers.get("x-middleware") == "applied"
        assert sync_res.json() == {"order_id": "ord-sync"}

        async_res = await client.post("/orders-async")
        assert async_res.status_code == 201
        assert async_res.headers.get("x-order") == "async"
        assert async_res.headers.get("x-middleware") == "applied"
        assert async_res.json() == {"order_id": "ord-async"}

        drained = await queue_plugin.service.drain_once(lanes=("io",))
        assert drained == [
            "billing@vertebra.dev:ord-sync",
            "billing@vertebra.dev:ord-async",
        ]
        assert delivered == drained


@pytest.mark.anyio
async def test_background_response_multiple_tasks_and_exception_isolation(caplog: pytest.LogCaptureFixture) -> None:
    """Verify multiple background tasks run in order and task failures log without breaking the HTTP response."""
    events: list[str] = []

    @task(name="bg_test.multi.audit", lane="io")
    async def record_audit(tag: str) -> str:
        events.append(f"drained:{tag}")
        return tag

    queue_plugin = QueuePlugin(
        QueueConfig(backend_url="memory://"),
        tasks=[record_audit],
        auto_register_tasks=False,
    )

    def sync_ok() -> None:
        events.append("sync_ok")

    def sync_boom() -> None:
        events.append("sync_boom")
        msg = "sync background task failed"
        raise RuntimeError(msg)

    async def async_boom() -> None:
        await asyncio.sleep(0)
        events.append("async_boom")
        msg = "async background task failed"
        raise ValueError(msg)

    async def async_after() -> None:
        await asyncio.sleep(0)
        events.append("async_after")

    @post("/multi-async")
    async def multi_async() -> BackgroundResponse:
        return BackgroundResponse(
            content={"accepted": True},
            background=[
                record_audit.defer("from-async"),
                sync_ok,
                sync_boom,
                async_boom,
                async_after,
            ],
            status_code=202,
            headers={"X-Multi": "yes"},
        )

    app = Vertebra(route_handlers=[multi_async], plugins=[queue_plugin])

    with caplog.at_level(logging.ERROR, logger="vertebra.server._responses"):
        async with AsyncTestClient(app) as client:
            res_async = await client.post("/multi-async")
            assert res_async.status_code == 202
            assert res_async.headers.get("x-multi") == "yes"
            assert res_async.json() == {"accepted": True}
            assert events == ["sync_ok", "sync_boom", "async_boom", "async_after"]

            drained = await queue_plugin.service.drain_once(lanes=("io",))
            assert drained == ["from-async"]

    assert "sync background task failed" in caplog.text
    assert "async background task failed" in caplog.text


def test_background_response_multiple_tasks_and_exception_isolation_sync(caplog: pytest.LogCaptureFixture) -> None:
    """Verify sync TestClient executes mixed background tasks in order and logs failures without breaking response."""
    events: list[str] = []

    @task(name="bg_test.multi.audit_sync", lane="io")
    async def record_audit_sync(tag: str) -> str:
        events.append(f"drained:{tag}")
        return tag

    queue_plugin = QueuePlugin(
        QueueConfig(backend_url="memory://"),
        tasks=[record_audit_sync],
        auto_register_tasks=False,
    )

    def sync_ok() -> None:
        events.append("sync_ok")

    def sync_boom() -> None:
        events.append("sync_boom")
        msg = "sync background task failed"
        raise RuntimeError(msg)

    async def async_boom() -> None:
        await asyncio.sleep(0)
        events.append("async_boom")
        msg = "async background task failed"
        raise ValueError(msg)

    async def async_after() -> None:
        await asyncio.sleep(0)
        events.append("async_after")

    @post("/multi-sync")
    def multi_sync() -> BackgroundResponse:
        return BackgroundResponse(
            content={"accepted": True},
            background=[
                record_audit_sync.defer("from-sync"),
                sync_ok,
                sync_boom,
                async_boom,
                async_after,
            ],
            status_code=202,
            headers={"X-Multi": "sync"},
        )

    app = Vertebra(route_handlers=[multi_sync], plugins=[queue_plugin])

    with caplog.at_level(logging.ERROR, logger="vertebra.server._responses"), TestClient(app) as sync_client:
        res_sync = sync_client.post("/multi-sync")
        assert res_sync.status_code == 202
        assert res_sync.headers.get("x-multi") == "sync"
        assert res_sync.json() == {"accepted": True}
        assert events == ["sync_ok", "sync_boom", "async_boom", "async_after"]
        drained_sync = sync_client._run_coro(queue_plugin.service.drain_once(lanes=("io",)))
        assert drained_sync == ["from-sync"]

    assert "sync background task failed" in caplog.text
    assert "async background task failed" in caplog.text


@pytest.mark.anyio
async def test_live_responses_submits_before_executing_background_tasks() -> None:
    """Verify _responses.py submits the HTTP response strictly before running BackgroundResponse tasks."""
    async_order: list[str] = []
    submitted_async: list[Response] = []

    def record_async_submit(resp: Response) -> None:
        async_order.append("submit")
        submitted_async.append(resp)

    async def async_bg() -> None:
        await asyncio.sleep(0)
        async_order.append("background")

    async def async_handler() -> BackgroundResponse:
        return BackgroundResponse(
            content={"ok": True},
            background=async_bg,
            status_code=201,
            headers={"X-Live": "async"},
        )

    def add_hook_header(response: Response, _request: Any) -> Response:
        async_order.append("before_send")
        response.append_header("x-hook", "ran")
        return response

    req = Request.from_parts("POST", "/jobs", request_id=101)
    ctx = ExceptionDispatchContext(before_send=(add_hook_header,))
    await _await_async_item(
        async_handler(),
        101,
        req,
        record_async_submit,
        None,
        status_code=200,
        exception_context=ctx,
    )

    assert async_order == ["before_send", "submit", "background"]
    assert len(submitted_async) == 1
    assert submitted_async[0].status == 201
    assert {k.lower(): v for k, v in submitted_async[0].headers} == {
        b"content-type": b"application/json",
        b"x-live": b"async",
        b"x-hook": b"ran",
    }

    sync_order: list[str] = []
    submitted_sync: list[Response] = []

    def record_sync_submit(resp: Response) -> None:
        sync_order.append("submit")
        submitted_sync.append(resp)

    def sync_bg() -> None:
        sync_order.append("background")

    bg_sync = BackgroundResponse(
        content=Response(200, b"payload", headers=[("x-orig", "1")]),
        background=sync_bg,
        status_code=202,
        headers={"X-Override": "2"},
    )
    _submit_coerced(bg_sync, 102, record_sync_submit, status_code=200)
    assert sync_order == ["submit", "background"]
    assert len(submitted_sync) == 1
    assert submitted_sync[0].status == 202
    assert submitted_sync[0].body == b"payload"
    assert {k.lower(): v for k, v in submitted_sync[0].headers} == {b"x-orig": b"1", b"x-override": b"2"}

    before_send_sync_order: list[str] = []
    submitted_bs_sync: list[Response] = []

    def record_bs_submit(resp: Response) -> None:
        before_send_sync_order.append("submit")
        submitted_bs_sync.append(resp)

    def sync_before_send(response: Response, _request: Any) -> Response:
        before_send_sync_order.append("before_send")
        response.append_header("x-bs", "ok")
        return response

    def sync_bg_after_bs() -> None:
        before_send_sync_order.append("background")

    req_bs = Request.from_parts("POST", "/jobs-sync", request_id=103)
    _submit_with_before_send(
        BackgroundResponse(content={"step": 3}, background=sync_bg_after_bs, status_code=201),
        req_bs,
        103,
        200,
        ExceptionDispatchContext(before_send=(sync_before_send,)),
        record_bs_submit,
        None,
    )
    assert before_send_sync_order == ["before_send", "submit", "background"]
    assert len(submitted_bs_sync) == 1
    assert submitted_bs_sync[0].status == 201


@pytest.mark.anyio
async def test_async_on_direct_submit_hook_awaited_without_runtime_warnings() -> None:
    """Verify _responses.py awaits async on_direct_submit hooks cleanly with zero RuntimeWarnings."""
    events: list[tuple[str, int, int]] = []
    hook = _AsyncDirectSubmitHook(events)
    ctx = ExceptionDispatchContext(before_send=(hook,))

    async def tuple_handler() -> tuple[int, list[tuple[str, str]], bytes]:
        return 201, [("x-kind", "tuple")], b"created"

    async def stream_handler() -> AsyncIterator[bytes]:
        async def _chunks() -> AsyncIterator[bytes]:
            yield b"chunk-1"
            yield b"chunk-2"

        return _chunks()

    submitted: list[Response] = []
    frames: list[tuple[int, int, int, Any, bytes]] = []

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)

        req_tuple = Request.from_parts("POST", "/direct-tuple", request_id=201)
        await _await_async_item(
            tuple_handler(),
            201,
            req_tuple,
            submitted.append,
            None,
            status_code=200,
            exception_context=ctx,
        )

        req_stream = Request.from_parts("GET", "/direct-stream", request_id=202)
        await _await_async_item(
            stream_handler(),
            202,
            req_stream,
            submitted.append,
            None,
            status_code=200,
            stream_submitter=lambda *args: frames.append(args),
            exception_context=ctx,
        )

        req_sync_partial = Request.from_parts("POST", "/direct-partial", request_id=203)
        partial_complete = functools.partial(_notify_direct_submit, ctx, req_sync_partial, 202)
        _submit_coerced(
            (202, [("x-kind", "partial")], b"accepted"),
            203,
            submitted.append,
            status_code=200,
            on_complete=partial_complete,
        )
        await asyncio.sleep(0)
        await asyncio.sleep(0)

    runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert runtime_warnings == []
    assert events == [
        ("on_direct_submit", 201, 201),
        ("on_direct_submit", 202, 200),
        ("on_direct_submit", 203, 202),
    ]
    assert len(submitted) == 2
    assert submitted[0].status == 201
    assert submitted[1].status == 202
    assert len(frames) >= 3


@pytest.mark.anyio
async def test_test_clients_await_async_on_direct_submit_hooks_cleanly() -> None:
    """Verify AsyncTestClient and TestClient await async on_direct_submit hooks with zero RuntimeWarnings."""
    async_events: list[tuple[str, int, int]] = []
    async_hook = _AsyncDirectSubmitHook(async_events)

    @get("/gen")
    def sync_gen() -> Iterator[bytes]:
        yield b"a"
        yield b"b"

    @get("/tuple")
    async def direct_tuple() -> tuple[int, list[tuple[str, str]], bytes]:
        return 202, [("x-mode", "tuple")], b"done"

    @get("/agen")
    async def async_gen() -> AsyncIterator[bytes]:
        yield b"x"
        yield b"y"

    app = Vertebra(
        route_handlers=[sync_gen, direct_tuple, async_gen],
        before_send=[async_hook],
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)
        async with AsyncTestClient(app) as client:
            r1 = await client.get("/gen")
            r2 = await client.get("/tuple")
            r3 = await client.get("/agen")

            assert r1.status_code == 200
            assert r1.content == b"ab"
            assert r2.status_code == 202
            assert r2.content == b"done"
            assert r3.status_code == 200
            assert r3.content == b"xy"

    runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert runtime_warnings == []
    assert [status for kind, _req_id, status in async_events if kind == "on_direct_submit"] == [200, 202, 200]


def test_sync_test_client_runs_async_on_direct_submit_hook_without_warnings() -> None:
    """Verify synchronous TestClient executes async on_direct_submit hooks via its runner with zero RuntimeWarnings."""
    sync_events: list[tuple[str, int, int]] = []
    hook = _AsyncDirectSubmitHook(sync_events)

    @get("/sync-gen")
    def sync_gen() -> Iterator[bytes]:
        yield b"part-1"
        yield b"part-2"

    @get("/sync-tuple")
    def sync_tuple() -> tuple[int, list[tuple[str, str]], bytes]:
        return 201, [("x-direct", "1")], b"ok"

    app = Vertebra(route_handlers=[sync_gen, sync_tuple], before_send=[hook])

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)
        with TestClient(app) as client:
            r1 = client.get("/sync-gen")
            r2 = client.get("/sync-tuple")
            assert r1.content == b"part-1part-2"
            assert r2.status_code == 201
            assert r2.content == b"ok"

    runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert runtime_warnings == []
    assert [status for kind, _req_id, status in sync_events if kind == "on_direct_submit"] == [200, 201]


@pytest.mark.anyio
async def test_alchemy_plugin_direct_response_and_background_response_commit_without_warnings() -> None:
    """Verify AlchemyPlugin finalizes async sessions cleanly for direct Response and BackgroundResponse handlers."""
    post_commit_counts: list[int] = []

    config = AlchemyAsyncConfig(
        connection_string="sqlite+aiosqlite:///:memory:",
        create_all=True,
        metadata=_DirectSubmitBase.metadata,
        commit_mode="autocommit",
        engine_config=EngineConfig(connect_args={"check_same_thread": False}, poolclass=StaticPool),
    )
    plugin = AlchemyPlugin(config=config)

    @post("/alchemy-direct-response")
    async def create_direct(db_session: TypeDependency[AsyncSession]) -> Response:
        db_session.add(_AuditEntry(label="direct-response"))
        await db_session.flush()
        return Response(201, b'{"saved":"direct"}', headers=[("content-type", "application/json")])

    @post("/alchemy-bg-response")
    async def create_with_bg(db_session: TypeDependency[AsyncSession]) -> BackgroundResponse:
        db_session.add(_AuditEntry(label="background-response"))
        await db_session.flush()

        async def verify_committed_after_response() -> None:
            async with config.get_session() as check_session:
                rows = (await check_session.execute(select(_AuditEntry))).scalars().all()
                post_commit_counts.append(len(rows))

        return BackgroundResponse(
            content=Response(201, b'{"saved":"background"}', headers=[("content-type", "application/json")]),
            background=verify_committed_after_response,
            headers={"X-Session-Finalized": "true"},
        )

    @get("/alchemy-count")
    async def count_entries(db_session: TypeDependency[AsyncSession]) -> dict[str, int]:
        rows = (await db_session.execute(select(_AuditEntry))).scalars().all()
        return {"count": len(rows)}

    app = Vertebra(
        route_handlers=[create_direct, create_with_bg, count_entries],
        plugins=[plugin],
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)
        async with AsyncTestClient(app) as client:
            direct_res = await client.post("/alchemy-direct-response")
            assert direct_res.status_code == 201
            assert direct_res.json() == {"saved": "direct"}

            bg_res = await client.post("/alchemy-bg-response")
            assert bg_res.status_code == 201
            assert bg_res.headers.get("x-session-finalized") == "true"
            assert bg_res.json() == {"saved": "background"}
            assert post_commit_counts == [2]

            count_res = await client.get("/alchemy-count")
            assert count_res.status_code == 200
            assert count_res.json() == {"count": 2}

    runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert runtime_warnings == []
