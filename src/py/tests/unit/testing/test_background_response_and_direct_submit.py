"""End-to-end tests for BackgroundResponse after-response execution and async on_direct_submit hooks."""

import asyncio
import functools
import inspect
import logging
import threading
import warnings
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from advanced_alchemy.config import EngineConfig
from sqlalchemy import Integer, String, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.pool import StaticPool

from vertebra import Provider, ProxyHeadersConfig, TypeDependency, Vertebra, get, post
from vertebra._vertebra import GrpcResponseStream, Request, Response, TopicSubscription
from vertebra._vertebra import TestResponseSink as NativeSink
from vertebra.extensions.alchemy import AlchemyPlugin, AsyncAlchemyConfig
from vertebra.framework.middleware.pipeline import NextHandler
from vertebra.framework.queues import BackgroundResponse, QueueConfig, QueuePlugin, task
from vertebra.server.dispatch.batch import (
    compile_worker_middleware_pipeline,
    dispatch_batch,
    partition_batch,
    run_worker_middleware_request,
)
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext
from vertebra.server.dispatch.handlers import compile_handler_spec, compile_handler_table
from vertebra.server.loops import EventLoopPool
from vertebra.server.responses.background import (
    _invoke_on_complete_async,
    invoke_on_complete,
    notify_direct_submit,
    notify_direct_submit_from_box,
    set_status_box,
)
from vertebra.server.responses.coercion import (
    await_async_item,
    dispatch_special_return,
    submit_coerced,
    submit_with_before_send,
)
from vertebra.server.responses.media import DIRECT_SUBMIT_TYPES
from vertebra.server.worker import Worker, resolve_app_middlewares
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.utils.serializers import decode_json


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

    def __init__(self, events: list[tuple[str, int, int]], done: threading.Event | None = None) -> None:
        self._events = events
        self._done = done

    def __call__(self, response: Response, request: Request) -> Response:
        self._events.append(("before_send", request.request_id, response.status))
        return response

    async def on_direct_submit(self, request: Request, status_code: int) -> None:
        await asyncio.sleep(0)
        self._events.append(("on_direct_submit", request.request_id, status_code))
        if self._done is not None:
            self._done.set()


def _build_background_defer_app(
    *,
    task_name: str,
    sender: str,
    with_middleware: bool = False,
) -> tuple[Vertebra, QueuePlugin, list[str]]:
    """Build a shared app with sync and async BackgroundResponse handlers deferring a DI-injected queue task."""
    delivered: list[str] = []

    @task(name=task_name, lane="io")
    async def send_notice(target: str, mailer: TypeDependency[_MailerConfig]) -> str:
        msg = f"{mailer.sender}->{target}"
        delivered.append(msg)
        return msg

    queue_plugin = QueuePlugin(
        QueueConfig(backend_url="memory://"),
        tasks=[send_notice],
        auto_register_tasks=False,
    )

    @post("/signup-sync")
    def signup_sync() -> BackgroundResponse:
        return BackgroundResponse(
            content={"created": True, "mode": "sync"},
            background=send_notice.defer("sync@example.com"),
            status_code=201,
            headers={"X-Enqueue-Mode": "sync"},
        )

    @post("/signup-async")
    async def signup_async() -> BackgroundResponse:
        return BackgroundResponse(
            content={"created": True, "mode": "async"},
            background=send_notice.defer("async@example.com"),
            status_code=201,
            headers={"X-Enqueue-Mode": "async"},
        )

    async def add_trace_middleware(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-middleware", "applied")
        return response

    app = Vertebra(
        route_handlers=[signup_sync, signup_async],
        dependencies={
            _MailerConfig: Provider.value(_MailerConfig(sender), key=_MailerConfig, scope="app"),
        },
        plugins=[queue_plugin],
        middleware=[add_trace_middleware] if with_middleware else None,
    )
    return app, queue_plugin, delivered


def _build_multi_task_app(
    *,
    task_name: str,
    async_handler: bool,
    tag: str,
) -> tuple[Vertebra, QueuePlugin, list[str]]:
    """Build a shared app returning a BackgroundResponse with mixed sync/async and failing background tasks."""
    events: list[str] = []

    @task(name=task_name, lane="io")
    async def record_audit(label: str) -> str:
        events.append(f"drained:{label}")
        return label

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

    def _make_response() -> BackgroundResponse:
        return BackgroundResponse(
            content={"accepted": True},
            background=[
                record_audit.defer(tag),
                sync_ok,
                sync_boom,
                async_boom,
                async_after,
            ],
            status_code=202,
            headers={"X-Multi": tag},
        )

    if async_handler:

        @post("/multi")
        async def multi_handler() -> BackgroundResponse:
            return _make_response()

    else:

        @post("/multi")
        def multi_handler() -> BackgroundResponse:
            return _make_response()

    app = Vertebra(route_handlers=[multi_handler], plugins=[queue_plugin])
    return app, queue_plugin, events


def test_background_response_defer_sync_and_async_handlers_via_test_client() -> None:
    """Verify sync SyncTestClient executes BackgroundResponse deferred enqueue and drains tasks with DI."""
    app, queue_plugin, delivered = _build_background_defer_app(
        task_name="bg_test.sync_client.send_welcome",
        sender="noreply@vertebra.dev",
    )

    with SyncTestClient(app) as client:
        sync_res = client.post("/signup-sync")
        assert sync_res.status_code == 201
        assert sync_res.headers.get("x-enqueue-mode") == "sync"
        assert sync_res.json() == {"created": True, "mode": "sync"}

        async_res = client.post("/signup-async")
        assert async_res.status_code == 201
        assert async_res.headers.get("x-enqueue-mode") == "async"
        assert async_res.json() == {"created": True, "mode": "async"}

        assert delivered == []
        drained = asyncio.run(queue_plugin.service.drain_once(lanes=("io",)))
        assert drained == [
            "noreply@vertebra.dev->sync@example.com",
            "noreply@vertebra.dev->async@example.com",
        ]
        assert delivered == drained


async def test_background_response_defer_sync_and_async_handlers_via_async_test_client() -> None:
    """Verify AsyncTestClient executes BackgroundResponse deferred enqueue with middleware and drains with DI."""
    app, queue_plugin, delivered = _build_background_defer_app(
        task_name="bg_test.async_client.send_receipt",
        sender="billing@vertebra.dev",
        with_middleware=True,
    )

    async with AsyncTestClient(app) as client:
        sync_res = await client.post("/signup-sync")
        assert sync_res.status_code == 201
        assert sync_res.headers.get("x-enqueue-mode") == "sync"
        assert sync_res.headers.get("x-middleware") == "applied"
        assert sync_res.json() == {"created": True, "mode": "sync"}

        async_res = await client.post("/signup-async")
        assert async_res.status_code == 201
        assert async_res.headers.get("x-enqueue-mode") == "async"
        assert async_res.headers.get("x-middleware") == "applied"
        assert async_res.json() == {"created": True, "mode": "async"}

        drained = await queue_plugin.service.drain_once(lanes=("io",))
        assert drained == [
            "billing@vertebra.dev->sync@example.com",
            "billing@vertebra.dev->async@example.com",
        ]
        assert delivered == drained


async def test_background_response_multiple_tasks_and_exception_isolation(caplog: pytest.LogCaptureFixture) -> None:
    """Verify AsyncTestClient runs multiple background tasks in order and logs failures without breaking response."""
    app, queue_plugin, events = _build_multi_task_app(
        task_name="bg_test.multi.audit",
        async_handler=True,
        tag="from-async",
    )

    with caplog.at_level(logging.ERROR, logger="vertebra.server.responses"):
        async with AsyncTestClient(app) as client:
            res_async = await client.post("/multi")
            assert res_async.status_code == 202
            assert res_async.headers.get("x-multi") == "from-async"
            assert res_async.json() == {"accepted": True}
            assert events == ["sync_ok", "sync_boom", "async_boom", "async_after"]

            drained = await queue_plugin.service.drain_once(lanes=("io",))
            assert drained == ["from-async"]

    assert "sync background task failed" in caplog.text
    assert "async background task failed" in caplog.text


def test_background_response_multiple_tasks_and_exception_isolation_sync(caplog: pytest.LogCaptureFixture) -> None:
    """Verify sync SyncTestClient runs mixed background tasks in order and logs failures without breaking response."""
    app, queue_plugin, events = _build_multi_task_app(
        task_name="bg_test.multi.audit_sync",
        async_handler=False,
        tag="from-sync",
    )

    with caplog.at_level(logging.ERROR, logger="vertebra.server.responses"), SyncTestClient(app) as sync_client:
        res_sync = sync_client.post("/multi")
        assert res_sync.status_code == 202
        assert res_sync.headers.get("x-multi") == "from-sync"
        assert res_sync.json() == {"accepted": True}
        assert events == ["sync_ok", "sync_boom", "async_boom", "async_after"]
        drained_sync = asyncio.run(queue_plugin.service.drain_once(lanes=("io",)))
        assert drained_sync == ["from-sync"]

    assert "sync background task failed" in caplog.text
    assert "async background task failed" in caplog.text


async def test_live_responses_submits_before_executing_background_tasks() -> None:
    """Verify the server submits the HTTP response strictly before running BackgroundResponse tasks."""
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
    await await_async_item(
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
    submit_coerced(bg_sync, 102, record_sync_submit, status_code=200)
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
    submit_with_before_send(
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


async def test_async_on_direct_submit_hook_awaited_without_runtime_warnings() -> None:
    """Verify the server awaits async on_direct_submit hooks cleanly with zero RuntimeWarnings."""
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
        await await_async_item(
            tuple_handler(),
            201,
            req_tuple,
            submitted.append,
            None,
            status_code=200,
            exception_context=ctx,
        )

        req_stream = Request.from_parts("GET", "/direct-stream", request_id=202)
        await await_async_item(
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
        partial_complete = functools.partial(notify_direct_submit, ctx, req_sync_partial, 202)
        submit_coerced(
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


async def test_test_clients_await_async_on_direct_submit_hooks_cleanly() -> None:
    """Verify AsyncTestClient and SyncTestClient await async on_direct_submit hooks with zero RuntimeWarnings."""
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
    """Verify synchronous SyncTestClient executes async on_direct_submit hooks via its runner with zero RuntimeWarnings."""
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
        with SyncTestClient(app) as client:
            r1 = client.get("/sync-gen")
            r2 = client.get("/sync-tuple")
            assert r1.content == b"part-1part-2"
            assert r2.status_code == 201
            assert r2.content == b"ok"

    runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert runtime_warnings == []
    assert [status for kind, _req_id, status in sync_events if kind == "on_direct_submit"] == [200, 201]


async def test_alchemy_plugin_direct_response_and_background_response_commit_without_warnings() -> None:
    """Verify AlchemyPlugin finalizes async sessions cleanly for direct Response and BackgroundResponse handlers."""
    post_commit_counts: list[int] = []

    config = AsyncAlchemyConfig(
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


async def test_background_response_submits_before_running_tasks() -> None:
    """Background tasks start only after native response submission."""
    events: list[str] = []
    submitted: list[Response] = []

    def fake_submit(response: Response) -> None:
        events.append(f"submit:{response.request_id}")
        submitted.append(response)

    def sync_task() -> None:
        events.append("sync_task")

    async def async_task() -> None:
        await asyncio.sleep(0)
        events.append("async_task")

    sync_outcome = dispatch_special_return(
        BackgroundResponse(
            content={"mode": "sync"},
            background=sync_task,
            status_code=201,
            headers={"X-Fastpath": "sync"},
        ),
        request_id=401,
        submit=fake_submit,
    )
    assert sync_outcome is True
    assert events == ["submit:401", "sync_task"]
    assert submitted[0].status == 201
    assert decode_json(submitted[0].body) == {"mode": "sync"}
    assert {k.lower(): v for k, v in submitted[0].headers}[b"x-fastpath"] == b"sync"

    async_outcome = dispatch_special_return(
        BackgroundResponse(
            content={"mode": "async"},
            background=async_task,
            status_code=202,
            headers={"X-Fastpath": "async"},
        ),
        request_id=402,
        submit=fake_submit,
    )
    assert inspect.iscoroutine(async_outcome)
    assert events == ["submit:401", "sync_task", "submit:402"]
    await async_outcome
    assert events == ["submit:401", "sync_task", "submit:402", "async_task"]
    assert submitted[1].status == 202
    assert decode_json(submitted[1].body) == {"mode": "async"}
    assert {k.lower(): v for k, v in submitted[1].headers}[b"x-fastpath"] == b"async"

    class _Box:
        def __init__(self, value: str) -> None:
            self.value = value

    encoded_outcome = dispatch_special_return(
        BackgroundResponse(
            content={"box": _Box("ok")},
            background=sync_task,
            status_code=200,
        ),
        request_id=403,
        submit=fake_submit,
        type_encoders={_Box: lambda item: item.value},
    )
    assert encoded_outcome is True
    assert decode_json(submitted[2].body) == {"box": "ok"}


async def test_background_response_worker_app_and_route_middleware_runs_after_submit(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify Worker middleware pipelines unwrap BackgroundResponse for outer middleware and run tasks after submit."""
    events: list[str] = []

    async def app_mw(request: Request, call_next: NextHandler) -> Response:
        events.append("app_mw:before")
        response = await call_next(request)
        response.append_header("x-app-mw", "ran")
        events.append("app_mw:after")
        return response

    async def route_mw(request: Request, call_next: NextHandler) -> Response:
        events.append("route_mw:before")
        response = await call_next(request)
        response.append_header("x-route-mw", "ran")
        events.append("route_mw:after")
        return response

    def failing_bg() -> None:
        events.append("bg:boom")
        msg = "worker middleware bg failure"
        raise RuntimeError(msg)

    async def async_bg() -> None:
        await asyncio.sleep(0)
        events.append("bg:async")

    @post("/stacked", middleware=[route_mw])
    async def stacked() -> BackgroundResponse:
        events.append("handler")
        return BackgroundResponse(
            content={"stacked": True},
            background=[failing_bg, async_bg],
            status_code=201,
            headers={"X-Bg": "yes"},
        )

    app = Vertebra(route_handlers=[stacked], middleware=[app_mw])
    worker = Worker(app)
    compiled = compile_handler_table(app._handlers, exception_context=worker._exception_context)
    app_mws = resolve_app_middlewares(app)
    pipeline = compile_worker_middleware_pipeline(app_mws, compiled, worker._exception_context, None)

    hid = next(iter(compiled))
    submitted: list[Response] = []

    def record_submit(response: Response) -> None:
        events.append("submit")
        submitted.append(response)

    with caplog.at_level(logging.ERROR, logger="vertebra.server.responses"):
        req = Request.from_parts("POST", "/stacked", request_id=501, handler_id=hid, app=app)
        await run_worker_middleware_request(pipeline, req, worker._exception_context, record_submit)

    assert events == [
        "app_mw:before",
        "route_mw:before",
        "handler",
        "route_mw:after",
        "app_mw:after",
        "submit",
        "bg:boom",
        "bg:async",
    ]
    assert len(submitted) == 1
    assert submitted[0].status == 201
    assert decode_json(submitted[0].body) == {"stacked": True}
    resp_headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in submitted[0].headers}
    assert resp_headers["x-bg"] == "yes"
    assert resp_headers["x-route-mw"] == "ran"
    assert resp_headers["x-app-mw"] == "ran"
    assert "worker middleware bg failure" in caplog.text

    batch_events: list[str] = []
    batch_done = threading.Event()

    async def batch_bg() -> None:
        await asyncio.sleep(0)
        assert len(sink.responses) == 1
        batch_events.append("batch_bg")
        batch_done.set()

    @post("/batch-bg", middleware=[route_mw])
    def batch_bg_handler() -> BackgroundResponse:
        batch_events.append("batch_handler")
        return BackgroundResponse(content={"batch": True}, background=batch_bg, status_code=202)

    batch_app = Vertebra(route_handlers=[batch_bg_handler], middleware=[app_mw])
    batch_worker = Worker(batch_app)
    batch_compiled = compile_handler_table(batch_app._handlers, exception_context=batch_worker._exception_context)
    batch_mws = resolve_app_middlewares(batch_app)
    batch_hid = next(iter(batch_compiled))

    loop_pool = EventLoopPool(size=1, inline_single_loop=False)
    try:
        batch_req = Request.from_parts("POST", "/batch-bg", request_id=502, handler_id=batch_hid, app=batch_app)
        plan = partition_batch([batch_req], batch_compiled, ())
        with NativeSink() as sink:
            dispatch_batch(
                plan,
                (),
                loop_pool,
                exception_context=batch_worker._exception_context,
                contexts_premerged=True,
                app_middleware=batch_mws,
            )
            assert batch_done.wait(timeout=2.0)
            batch_submitted = sink.responses
    finally:
        loop_pool.stop()

    assert batch_events == ["batch_handler", "batch_bg"]
    assert len(batch_submitted) == 1
    assert batch_submitted[0].status == 202


async def test_background_response_route_middleware_without_app_middleware() -> None:
    """Verify route-level middleware without app middleware preserves headers and runs tasks after submit."""
    events: list[str] = []

    async def route_mw(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-route-only", "yes")
        events.append("route_mw:after")
        return response

    async def bg_work() -> None:
        await asyncio.sleep(0)
        events.append("bg_work")

    @post("/route-only", middleware=[route_mw])
    def route_only() -> BackgroundResponse:
        events.append("handler")
        return BackgroundResponse(
            content={"route": "only"},
            background=bg_work,
            status_code=201,
            headers={"X-Bg": "1"},
        )

    app = Vertebra(route_handlers=[route_only])
    spec = compile_handler_spec(next(iter(app._handlers.values())))
    submitted: list[Response] = []

    def record_submit(response: Response) -> None:
        events.append("submit")
        submitted.append(response)

    req = Request.from_parts("POST", "/route-only", request_id=601, app=app)
    await await_async_item(spec.invoker(req), 601, req, record_submit, None, status_code=spec.status_code)

    assert events == ["handler", "route_mw:after", "submit", "bg_work"]
    assert len(submitted) == 1
    assert submitted[0].status == 201
    resp_headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in submitted[0].headers}
    assert resp_headers["x-route-only"] == "yes"
    assert resp_headers["x-bg"] == "1"

    events.clear()
    async with AsyncTestClient(app) as client:
        res = await client.post("/route-only")
        assert res.status_code == 201
        assert res.headers["x-route-only"] == "yes"
        assert res.headers["x-bg"] == "1"
        assert res.json() == {"route": "only"}
    assert events == ["handler", "route_mw:after", "bg_work"]


async def test_background_response_preserved_when_proxy_headers_middleware_rebuilds_request() -> None:
    """Verify ProxyHeadersMiddleware rebuilding Request preserves BackgroundResponse tasks in SyncTestClient and Worker."""
    executed: list[str] = []

    async def record_bg(label: str) -> None:
        await asyncio.sleep(0)
        executed.append(label)

    @post("/proxied-bg")
    def proxied_bg(request: Request) -> BackgroundResponse:
        client_ip = request.client[0] if request.client else ""
        label = f"{client_ip}:{request.scheme}:{request.host}"
        return BackgroundResponse(
            content={"seen": label},
            background=functools.partial(record_bg, label),
            status_code=201,
        )

    app = Vertebra(
        route_handlers=[proxied_bg],
        proxy_headers_config=ProxyHeadersConfig(trusted_hosts=("10.0.0.0/8",)),
    )
    proxy_headers = {
        "X-Forwarded-For": "203.0.113.42",
        "X-Forwarded-Proto": "https",
        "X-Forwarded-Host": "public.example.com",
    }

    async with AsyncTestClient(app, client=("10.0.0.5", 44321)) as client:
        res = await client.post("/proxied-bg", headers=proxy_headers)
        assert res.status_code == 201
        assert res.json() == {"seen": "203.0.113.42:https:public.example.com"}

    assert executed == ["203.0.113.42:https:public.example.com"]

    worker = Worker(app)
    compiled = compile_handler_table(app._handlers, exception_context=worker._exception_context)
    app_mws = resolve_app_middlewares(app)
    pipeline = compile_worker_middleware_pipeline(app_mws, compiled, worker._exception_context, None)
    hid = next(iter(compiled))
    worker_submitted: list[Response] = []
    req = Request.from_parts(
        "POST",
        "/proxied-bg",
        request_id=701,
        handler_id=hid,
        headers=list(proxy_headers.items()),
        client=("10.0.0.5", 44321),
        app=app,
    )
    await run_worker_middleware_request(pipeline, req, worker._exception_context, worker_submitted.append)
    assert len(worker_submitted) == 1
    assert decode_json(worker_submitted[0].body) == {"seen": "203.0.113.42:https:public.example.com"}
    assert executed == [
        "203.0.113.42:https:public.example.com",
        "203.0.113.42:https:public.example.com",
    ]


@pytest.mark.parametrize(
    "direct_type",
    [
        pytest.param(TopicSubscription, id="topic-subscription"),
        pytest.param(GrpcResponseStream, id="grpc-response-stream"),
    ],
)
def test_direct_submit_types_include_topic_and_grpc_streams(direct_type: type[Any]) -> None:
    """Verify native direct-submit stream types are registered in ``_DIRECT_SUBMIT_TYPES``."""
    assert direct_type in DIRECT_SUBMIT_TYPES


async def test_async_test_client_special_return_forwards_updated_status_box_to_before_send() -> None:
    """Verify AsyncTestClient passes on_status-updated status codes to before_send hooks."""
    async_events: list[tuple[str, int, int]] = []

    @get("/failing-agen")
    async def failing_agen() -> AsyncIterator[bytes]:
        if async_events:
            yield b""
        raise RuntimeError("boom before first chunk")

    app_async = Vertebra(route_handlers=[failing_agen], before_send=[_AsyncDirectSubmitHook(async_events)])
    async with AsyncTestClient(app_async) as client:
        resp = await client.get("/failing-agen")
        assert resp.status_code == 200

    assert [status for kind, _req_id, status in async_events if kind == "on_direct_submit"] == [500]


def test_sync_test_client_special_return_forwards_updated_status_box_to_before_send() -> None:
    """Verify SyncTestClient passes on_status-updated status codes to before_send hooks."""
    sync_events: list[tuple[str, int, int]] = []

    @get("/failing-agen")
    async def failing_agen() -> AsyncIterator[bytes]:
        if sync_events:
            yield b""
        raise RuntimeError("boom before first chunk")

    app_sync = Vertebra(route_handlers=[failing_agen], before_send=[_AsyncDirectSubmitHook(sync_events)])
    with SyncTestClient(app_sync) as client:
        resp_sync = client.get("/failing-agen")
        assert resp_sync.status_code == 200

    assert [status for kind, _req_id, status in sync_events if kind == "on_direct_submit"] == [500]


async def test_invoke_on_complete_async_and_sync_recognize_notify_direct_submit_from_box() -> None:
    """_invoke_on_complete and _invoke_on_complete_async recognize _notify_direct_submit_from_box partials."""
    async_events: list[tuple[str, int, int]] = []
    ctx_async = ExceptionDispatchContext(before_send=(_AsyncDirectSubmitHook(async_events),))
    req_async = Request.from_parts("GET", "/box-async", request_id=911)
    status_box = [200]
    on_complete = functools.partial(notify_direct_submit_from_box, ctx_async, req_async, status_box)
    set_status_box(status_box, 206)
    await _invoke_on_complete_async(on_complete)
    assert async_events == [("on_direct_submit", 911, 206)]

    sync_events: list[tuple[str, int, int]] = []
    sync_done = threading.Event()
    ctx_sync = ExceptionDispatchContext(before_send=(_AsyncDirectSubmitHook(sync_events, done=sync_done),))
    req_sync = Request.from_parts("GET", "/box-sync", request_id=912)
    sync_box = [200]
    sync_complete = functools.partial(notify_direct_submit_from_box, ctx_sync, req_sync, sync_box)
    set_status_box(sync_box, 502)
    pool = EventLoopPool(size=1, inline_single_loop=False)
    try:
        invoke_on_complete(sync_complete, scheduler=pool)
        assert sync_done.wait(timeout=5.0)
    finally:
        pool.stop()
    assert sync_events == [("on_direct_submit", 912, 502)]
