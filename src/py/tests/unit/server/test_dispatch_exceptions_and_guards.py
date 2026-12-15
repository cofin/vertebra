"""Tests for precompiled guard bindings and centralized exception handling in vertebra.server.dispatch.batch."""

import inspect
import logging
import threading
import warnings
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Annotated, Any

import pytest

from vertebra._vertebra import Request, Response, init_transport
from vertebra._vertebra import TestResponseSink as NativeSink
from vertebra.framework.app import Vertebra
from vertebra.framework.di import CaptiveDependencyError, Dependency, DependencyKey, DIContext, DIScopeError, Provider
from vertebra.framework.exceptions import HTTPException, NotFoundException
from vertebra.framework.frontend.htmx import HTMXResponse
from vertebra.framework.frontend.inertia import InertiaConfig, InertiaPlugin, InertiaResponse, inertia
from vertebra.framework.params import (
    FromHeader,
    HeaderParameter,
    JSONBody,
    ParamConflictError,
    QueryParameter,
)
from vertebra.framework.problem_details import ProblemDetailsConfig, ProblemDetailsPlugin
from vertebra.framework.routing.router import Route, get, post
from vertebra.framework.security import Principal, SecurityContext, SecurityPlugin
from vertebra.server import responses
from vertebra.server.dispatch import batch as _dispatch
from vertebra.server.dispatch import guards as _guards
from vertebra.server.dispatch import handlers as _handler_spec
from vertebra.server.dispatch.batch import BatchDispatchPlan, dispatch_batch
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext, handle_exception_sync
from vertebra.server.dispatch.handlers import HandlerSpec, compile_handler_spec
from vertebra.server.loops import EventLoopPool
from vertebra.utils.serializers import decode_json

EXCEPTION_LOGGER = "vertebra.server.exceptions"


def _req(
    request_id: int = 1,
    method: str = "GET",
    path: str = "/",
    headers: dict[str, str] | None = None,
    query: str | None = None,
    body: bytes | None = None,
    handler_id: int = 1,
) -> Request:
    """Build a native Request via Request.from_parts for dispatch tests."""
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


def _header_map(response: Any) -> dict[str, str]:
    raw = response.headers or []
    items = raw.items() if isinstance(raw, dict) else raw
    return {
        (k.decode() if isinstance(k, bytes) else k).lower(): (v.decode() if isinstance(v, bytes) else v)
        for k, v in items
    }


def _spec_for(app: Vertebra, path: str) -> HandlerSpec:
    hid = next(hid for hid, info in app.handler_index.items() if info.path == path)
    return compile_handler_spec(app._handlers[hid])


def _single_plan(req: Request, spec: HandlerSpec) -> BatchDispatchPlan:
    if spec.is_async:
        return BatchDispatchPlan(async_native=[(0, req, spec)])
    return BatchDispatchPlan(sync_native=[(0, req, spec)])


def _dispatch_async(
    plan: BatchDispatchPlan,
    *,
    exception_context: ExceptionDispatchContext | None = None,
    use_loop: bool = True,
) -> list[Any]:
    submitted: list[Any] = []
    expected = (
        len(plan.sync_native)
        + len(plan.sync_thread)
        + len(plan.async_native)
        + sum(len(entries) for entries in plan.mounts.values())
        + len(plan.unmatched)
    )

    pool = EventLoopPool(size=1) if use_loop else None
    executor = ThreadPoolExecutor(max_workers=1)
    try:
        with NativeSink() as sink:
            dispatch_batch(plan, [], pool, executor=executor, exception_context=exception_context)
            submitted = sink.wait_for(expected)
    finally:
        executor.shutdown(wait=True)
        if pool is not None:
            pool.stop()
    return submitted


def _add_hook_header(response: Any, _request: Any) -> Any:
    return Response(
        status=response.status,
        body=bytes(response.body),
        headers=[*_header_map(response).items(), ("x-hook", "1")],
        request_id=response.request_id,
    )


def _policy_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.name.startswith("vertebra")]


def _boom_sync() -> dict[str, bool]:
    msg = "boom"
    raise RuntimeError(msg)


async def _boom_async() -> dict[str, bool]:
    msg = "boom"
    raise RuntimeError(msg)


def _raising_invoker(_request: Any) -> Any:
    msg = "boom"
    raise RuntimeError(msg)


def test_guard_bindings_compile_once_without_per_request_inspection(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    def path_guard(request: Any) -> bool:
        seen.append(request.path)
        return True

    @get("/guarded", guards=(path_guard,))
    def guarded() -> dict[str, bool]:
        return {"ok": True}

    spec = _spec_for(Vertebra(route_handlers=[guarded]), "/guarded")

    def _forbidden(*_args: Any, **_kwargs: Any) -> Any:
        msg = "signature inspection ran per request"
        raise AssertionError(msg)

    monkeypatch.setattr(inspect, "signature", _forbidden)
    monkeypatch.setattr(_guards, "inspect_callable_bindings", _forbidden)
    monkeypatch.setattr(_handler_spec, "inspect_callable_bindings", _forbidden)

    plan = BatchDispatchPlan(sync_native=[(i, _req(request_id=i + 1, path="/guarded"), spec) for i in range(5)])
    results = _dispatch_async(plan, use_loop=False)

    assert [r.status for r in results] == [200] * 5
    assert seen == ["/guarded"] * 5


def test_guard_receives_request_route_and_shared_header_param() -> None:
    seen: dict[str, Any] = {}

    def record_positional(request: Any, route: Any) -> bool:
        seen["request"] = request
        seen["route"] = route
        return True

    def header_guard(x_tenant: FromHeader[int]) -> bool:
        seen["guard_tenant"] = x_tenant
        return True

    @get("/tenants", guards=(lambda request, route: record_positional(request, route), header_guard))
    def tenants(x_tenant: FromHeader[int]) -> dict[str, int]:
        return {"tenant": x_tenant}

    spec = _spec_for(Vertebra(route_handlers=[tenants]), "/tenants")
    request = _req(path="/tenants", headers={"x-tenant": "7"})
    results = _dispatch_async(BatchDispatchPlan(sync_native=[(0, request, spec)]), use_loop=False)

    assert results[0].status == 200
    assert decode_json(results[0].body) == {"tenant": 7}
    assert seen["request"] is request
    assert isinstance(seen["route"], Route)
    assert seen["route"].path == "/tenants"
    assert seen["guard_tenant"] == 7


def test_guard_header_conflicting_with_handler_raises_at_startup() -> None:
    def header_guard(x_tenant: FromHeader[int]) -> bool:
        return x_tenant > 0

    @get("/conflict", guards=(header_guard,))
    def conflict(x_tenant: FromHeader[str]) -> dict[str, str]:
        return {"tenant": x_tenant}

    with pytest.raises(ParamConflictError):
        _spec_for(Vertebra(route_handlers=[conflict]), "/conflict")


def test_guard_requesting_handler_scoped_dependency_is_rejected_at_compile() -> None:
    def provide_svc() -> str:
        return "svc"

    def svc_guard(svc: Annotated[str, Dependency("svc")]) -> bool:
        return bool(svc)

    @get("/scoped", guards=(svc_guard,))
    def scoped() -> dict[str, bool]:
        return {"ok": True}

    with pytest.raises((DIScopeError, CaptiveDependencyError)):
        _spec_for(
            Vertebra(
                route_handlers=[scoped],
                dependencies={"svc": Provider(provide_svc, scope="handler")},
            ),
            "/scoped",
        )


@pytest.mark.parametrize(
    ("allow", "expected_status", "expected_events"),
    [
        pytest.param("yes", 200, ["open", "guard:tx", "handler:tx", "close"], id="allowed"),
        pytest.param("no", 403, ["open", "guard:tx", "close"], id="rejected"),
    ],
)
def test_guard_and_handler_share_request_scoped_generator(
    allow: str,
    expected_status: int,
    expected_events: list[str],
) -> None:
    events: list[str] = []

    def provide_tx() -> Iterator[str]:
        events.append("open")
        try:
            yield "tx"
        finally:
            events.append("close")

    def tx_guard(request: Any, tx: Annotated[str, Dependency("tx")]) -> bool:
        events.append(f"guard:{tx}")
        return bool(request.headers.get("x-allow") == "yes")

    @get("/tx", guards=(tx_guard,))
    def use_tx(tx: Annotated[str, Dependency("tx")]) -> dict[str, str]:
        events.append(f"handler:{tx}")
        return {"tx": tx}

    app = Vertebra(route_handlers=[use_tx], dependencies={"tx": Provider(provide_tx, scope="request")})
    spec = _spec_for(app, "/tx")
    request = _req(path="/tx", headers={"x-allow": allow})
    results = _dispatch_async(BatchDispatchPlan(sync_native=[(0, request, spec)]), use_loop=False)

    assert results[0].status == expected_status
    assert events == expected_events


def test_native_batch_keeps_flat_invoker_and_maps_bare_async_http_exception(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    @get("/missing")
    async def missing() -> dict[str, bool]:
        raise NotFoundException("gone")

    spec = _spec_for(Vertebra(route_handlers=[missing]), "/missing")
    flat = spec.invoker(_req(path="/missing"))
    assert flat.__qualname__ == missing.__qualname__
    flat.close()

    driven: list[tuple[Any, ...]] = []

    def fake_drive_native_batch(items: Sequence[tuple[Any, ...]], *, loop_obj: Any = None) -> int:
        del loop_obj
        driven.extend(items)
        return len(items)

    monkeypatch.setattr(_dispatch, "drive_native_batch", fake_drive_native_batch)
    monkeypatch.setattr(_dispatch, "submit_batch_raw", lambda _batch: None)

    req = _req(request_id=41, path="/missing")
    plan = BatchDispatchPlan(async_native=[(0, req, spec)])
    dispatch_batch(plan, [], None)
    assert len(driven) == 1
    req_id, coro, status_code, driven_req, *rest = driven[0]
    assert req_id == 41
    assert status_code == 200
    assert driven_req is req
    assert coro.__qualname__ == missing.__qualname__
    assert rest[0] == b"\x0ccontent-type\x10\x00application/json"
    coro.close()

    monkeypatch.undo()
    init_transport()
    captured: list[Response] = []
    real_handle = handle_exception_sync

    def spy_handle_exception_sync(*args: Any, **kwargs: Any) -> Any:
        resp = real_handle(*args, **kwargs)
        if isinstance(resp, Response):
            captured.append(resp)
        return resp

    monkeypatch.setattr(responses.coercion, "handle_exception_sync", spy_handle_exception_sync)
    real_plan = BatchDispatchPlan(async_native=[(0, _req(request_id=41, path="/missing"), spec)])
    with caplog.at_level(logging.DEBUG):
        dispatch_batch(real_plan, [], None)

    assert len(captured) == 1
    result = captured[0]
    assert isinstance(result, Response)
    assert result.status == 404
    assert result.request_id == 41
    assert decode_json(result.body) == {"status_code": 404, "detail": "gone"}
    assert _header_map(result)["content-type"] == "application/json"
    assert _policy_records(caplog) == []


def test_static_async_route_skips_eager_error_stub_on_await_async_item(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Static single-verb routes cache error_method/error_path and avoid eager _AsyncErrorStub allocations."""

    @get("/static-ok")
    async def static_ok() -> dict[str, bool]:
        return {"ok": True}

    @get("/items/{item_id:int}")
    async def dynamic_item(item_id: int) -> dict[str, int]:
        return {"item_id": item_id}

    app = Vertebra(route_handlers=[static_ok, dynamic_item])
    static_spec = _spec_for(app, "/static-ok")
    dynamic_spec = _spec_for(app, "/items/{item_id:int}")
    assert static_spec.error_method == "GET"
    assert static_spec.error_path == "/static-ok"
    assert dynamic_spec.error_method is None
    assert dynamic_spec.error_path is None

    def fail_stub(*_args: Any, **_kwargs: Any) -> Any:
        msg = "_AsyncErrorStub must not be allocated eagerly for static routes"
        raise AssertionError(msg)

    monkeypatch.setattr(_dispatch, "_AsyncErrorStub", fail_stub)
    plan = BatchDispatchPlan(async_native=[(0, _req(request_id=71, path="/static-ok"), static_spec)])
    responses = _dispatch_async(plan)
    assert len(responses) == 1
    assert responses[0].status == 200
    assert decode_json(responses[0].body) == {"ok": True}


class _CustomTag:
    """Custom value serialized through route or app type_encoders."""

    def __init__(self, value: str) -> None:
        self.value = value


@pytest.mark.parametrize("scope", ["app", "route"], ids=["app-encoders", "route-encoders"])
def test_async_route_with_type_encoders_bypasses_drive_native_batch(
    scope: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Async routes with custom type_encoders bypass drive_native_batch and serialize HTTPException extra payloads."""
    encoders: dict[Any, Callable[[Any], Any]] = {_CustomTag: lambda tag: f"tag:{tag.value}"}

    if scope == "route":

        @get("/encoded", type_encoders=encoders)
        async def encoded() -> dict[str, bool]:
            raise HTTPException(status_code=422, detail="bad tag", extra={"tag": _CustomTag("alpha")})

        app = Vertebra(route_handlers=[encoded])
    else:

        @get("/encoded")
        async def encoded() -> dict[str, bool]:
            raise HTTPException(status_code=422, detail="bad tag", extra={"tag": _CustomTag("alpha")})

        app = Vertebra(route_handlers=[encoded], type_encoders=encoders)

    spec = _spec_for(app, "/encoded")
    dispatch_ctx = ExceptionDispatchContext(type_encoders=encoders if scope == "app" else None)
    assert not dispatch_ctx.has_custom_pipeline
    if spec.exception_context is not None:
        assert not spec.exception_context.has_custom_pipeline

    def _forbidden_drive(*_args: Any, **_kwargs: Any) -> int:
        msg = "type_encoders routes must not use drive_native_batch"
        raise AssertionError(msg)

    monkeypatch.setattr(_dispatch, "drive_native_batch", _forbidden_drive)

    plan = BatchDispatchPlan(async_native=[(0, _req(request_id=88, path="/encoded"), spec)])
    with pytest.raises(RuntimeError, match="EventLoopPool scheduler"):
        dispatch_batch(plan, [], None, exception_context=dispatch_ctx)

    pool = EventLoopPool(size=1)
    try:
        with NativeSink() as sink:
            dispatch_batch(plan, [], pool, exception_context=dispatch_ctx)
            submitted = sink.wait_for(1)
    finally:
        pool.stop()

    assert len(submitted) == 1
    assert submitted[0].status == 422
    assert submitted[0].request_id == 88
    assert decode_json(submitted[0].body) == {
        "status_code": 422,
        "detail": "bad tag",
        "extra": {"tag": "tag:alpha"},
    }


@pytest.mark.parametrize(
    ("plugins", "expected_content_type"),
    [
        pytest.param([], "application/json", id="default-context"),
        pytest.param(
            [ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True))],
            "application/problem+json",
            id="problem-details",
        ),
    ],
)
def test_param_validation_error_returns_400_without_logging(
    plugins: list[Any],
    expected_content_type: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    @get("/items")
    def items(limit: Annotated[int, QueryParameter("limit", le=10)] = 5) -> dict[str, int]:
        return {"limit": limit}

    spec = _spec_for(Vertebra(route_handlers=[items], plugins=plugins), "/items")
    plan = BatchDispatchPlan(sync_native=[(0, _req(path="/items", query="limit=99"), spec)])
    with caplog.at_level(logging.DEBUG):
        submitted = _dispatch_async(plan)

    assert len(submitted) == 1
    assert submitted[0].status == 400
    assert _header_map(submitted[0])["content-type"].startswith(expected_content_type)
    assert decode_json(submitted[0].body)["status" if plugins else "status_code"] == 400
    assert _policy_records(caplog) == []


def _plan_async_native() -> tuple[BatchDispatchPlan, bool]:
    spec = _spec_for(Vertebra(route_handlers=[get("/boom")(_boom_async)]), "/boom")
    return BatchDispatchPlan(async_native=[(0, _req(request_id=9, path="/boom"), spec)]), False


def _plan_sync_native() -> tuple[BatchDispatchPlan, bool]:
    spec = _spec_for(Vertebra(route_handlers=[get("/boom")(_boom_sync)]), "/boom")
    return BatchDispatchPlan(sync_native=[(0, _req(request_id=9, path="/boom"), spec)]), False


def _plan_sync_native_batch_submit() -> tuple[BatchDispatchPlan, bool]:
    plan, _ = _plan_sync_native()
    return plan, True


def _plan_sync_thread() -> tuple[BatchDispatchPlan, bool]:
    spec = _spec_for(Vertebra(route_handlers=[get("/boom", sync_to_thread=True)(_boom_sync)]), "/boom")
    return BatchDispatchPlan(sync_thread=[(0, _req(request_id=9, path="/boom"), spec)]), False


def _plan_async_pre_await() -> tuple[BatchDispatchPlan, bool]:
    spec = HandlerSpec(has_params=False, is_async=True, param_names=(), invoker=_raising_invoker)
    return BatchDispatchPlan(async_native=[(0, _req(request_id=9, path="/boom"), spec)]), False


@pytest.mark.parametrize(
    "build_plan",
    [
        pytest.param(_plan_async_native, id="await-async-item"),
        pytest.param(_plan_sync_native, id="sync-native-custom-submit"),
        pytest.param(_plan_sync_native_batch_submit, id="sync-native-batch-submit"),
        pytest.param(_plan_sync_thread, id="sync-thread"),
        pytest.param(_plan_async_pre_await, id="async-native-pre-await"),
    ],
)
def test_unmapped_crash_submits_500_and_logs_once_with_request_context(
    build_plan: Callable[[], tuple[BatchDispatchPlan, bool]],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    plan, native_submit = build_plan()
    with caplog.at_level(logging.DEBUG):
        if native_submit:
            submitted: list[Any] = []
            monkeypatch.setattr(_dispatch, "submit_response", submitted.append)
            monkeypatch.setattr(_dispatch, "submit_batch_raw", lambda _batch: None)
            dispatch_batch(plan, [], None)
        else:
            submitted = _dispatch_async(plan)

    assert len(submitted) == 1
    assert submitted[0].status == 500
    assert submitted[0].request_id == 9
    assert decode_json(bytes(submitted[0].body)) == {"status_code": 500, "detail": "Internal Server Error"}
    records = _policy_records(caplog)
    error_records = [r for r in records if r.levelno >= logging.ERROR]
    assert len(records) == 1
    assert len(error_records) == 1
    record = error_records[0]
    assert record.name == EXCEPTION_LOGGER
    assert record.exc_info is not None
    assert record.exc_info[0] is RuntimeError
    message = record.getMessage()
    assert "GET" in message
    assert "/boom" in message
    assert "request_id=9" in message


def _deny_guard() -> bool:
    return False


def _gone_sync() -> dict[str, bool]:
    raise NotFoundException("gone")


async def _gone_async() -> dict[str, bool]:
    raise NotFoundException("gone")


def _ok_sync() -> dict[str, bool]:
    return {"ok": True}


async def _ok_async() -> dict[str, bool]:
    return {"ok": True}


@pytest.mark.parametrize(
    ("handler", "guards", "bucket", "expected_status"),
    [
        pytest.param(_gone_sync, (), "sync_native", 404, id="sync-not-found"),
        pytest.param(_gone_async, (), "async_native", 404, id="async-not-found"),
        pytest.param(_ok_sync, (_deny_guard,), "sync_native", 403, id="sync-guard-rejection"),
        pytest.param(_ok_async, (_deny_guard,), "async_native", 403, id="async-guard-rejection"),
    ],
)
def test_client_errors_return_json_without_log_records(
    handler: Callable[..., Any],
    guards: tuple[Callable[..., Any], ...],
    bucket: str,
    expected_status: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    spec = _spec_for(Vertebra([Route(method="GET", path="/client", handler=handler, guards=guards)]), "/client")
    buckets: dict[str, Any] = {bucket: [(0, _req(request_id=3, path="/client"), spec)]}
    plan = BatchDispatchPlan(**buckets)
    with caplog.at_level(logging.DEBUG):
        responses = _dispatch_async(plan)

    assert len(responses) == 1
    assert responses[0].status == expected_status
    assert responses[0].request_id == 3
    assert decode_json(responses[0].body)["status_code"] == expected_status
    assert _policy_records(caplog) == []


def test_sync_before_send_runs_inline_on_success_and_error_without_event_loop() -> None:
    async def unrelated_handler(_request: Any, _exc: Exception) -> Any:
        return {"handled": True}

    app = Vertebra(
        route_handlers=[get("/ok")(_ok_sync), get("/gone")(_gone_sync)],
        before_send=[_add_hook_header],
        exception_handlers={KeyError: unrelated_handler},
    )
    plan = BatchDispatchPlan(
        sync_native=[
            (0, _req(request_id=1, path="/ok"), _spec_for(app, "/ok")),
            (1, _req(request_id=2, path="/gone"), _spec_for(app, "/gone")),
        ]
    )
    submitted = _dispatch_async(plan, use_loop=False)

    by_id = {r.request_id: r for r in submitted}
    assert by_id[1].status == 200
    assert decode_json(by_id[1].body) == {"ok": True}
    assert _header_map(by_id[1]) == {"content-type": "application/json", "x-hook": "1"}
    assert by_id[2].status == 404
    assert _header_map(by_id[2])["x-hook"] == "1"


def test_hook_free_route_keeps_raw_fast_path() -> None:
    spec = _spec_for(Vertebra(route_handlers=[get("/ok")(_ok_sync)]), "/ok")
    assert spec.exception_context is None
    with NativeSink() as sink:
        dispatch_batch(BatchDispatchPlan(sync_native=[(0, _req(request_id=5, path="/ok"), spec)]), [], None)
        raw_calls = sink.raw_responses

    assert len(raw_calls) == 1
    assert raw_calls[0][:2] == (5, 200)
    assert decode_json(raw_calls[0][3]) == {"ok": True}


def _sync_not_found_handler(_request: Any, exc: Exception) -> Any:
    return Response(status=404, body=b'{"custom":"sync"}', headers=[("content-type", "application/json")])


async def _async_not_found_handler(_request: Any, exc: Exception) -> Any:
    return Response(status=404, body=b'{"custom":"async"}', headers=[("content-type", "application/json")])


def _problem_details_handlers() -> dict[Any, Any]:
    app = Vertebra(plugins=[ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True))])
    return app.exception_handlers


@pytest.mark.parametrize(
    ("build_handlers", "expected_content_type", "expected_fragment"),
    [
        pytest.param(lambda: {404: _sync_not_found_handler}, "application/json", b'"sync"', id="sync-404-handler"),
        pytest.param(lambda: {404: _async_not_found_handler}, "application/json", b'"async"', id="async-404-handler"),
        pytest.param(_problem_details_handlers, "application/problem+json", b'"status":404', id="problem-details"),
    ],
)
def test_unmatched_requests_use_mapped_404_and_before_send(
    build_handlers: Callable[[], dict[Any, Any]],
    expected_content_type: str,
    expected_fragment: bytes,
    caplog: pytest.LogCaptureFixture,
) -> None:
    ctx = ExceptionDispatchContext(exception_handlers=build_handlers(), before_send=(_add_hook_header,))
    plan = BatchDispatchPlan(unmatched=[(0, _req(request_id=77, path="/nowhere"))])
    with caplog.at_level(logging.DEBUG):
        responses = _dispatch_async(plan, exception_context=ctx)

    assert len(responses) == 1
    assert responses[0].status == 404
    assert responses[0].request_id == 77
    headers = _header_map(responses[0])
    assert headers["x-hook"] == "1"
    assert headers["content-type"].startswith(expected_content_type)
    assert expected_fragment in bytes(responses[0].body).replace(b" ", b"")
    assert _policy_records(caplog) == []


def test_unmatched_requests_keep_plain_404_without_custom_pipeline() -> None:
    plan = BatchDispatchPlan(unmatched=[(0, _req(request_id=78, path="/nowhere"))])
    responses = _dispatch_async(plan)

    assert len(responses) == 1
    assert responses[0].status == 404
    assert responses[0].body == b"not found"


def test_debug_and_route_exception_handlers_receive_real_request(monkeypatch: pytest.MonkeyPatch) -> None:
    received: list[Any] = []

    def value_error_handler(request: Any, exc: Exception) -> Any:
        received.append(request)
        return Response(status=422, body=b'{"route":"override"}', headers=[("content-type", "application/json")])

    @get("/override", exception_handlers={ValueError: value_error_handler})
    async def override() -> dict[str, bool]:
        msg = "bad value"
        raise ValueError(msg)

    app = Vertebra(route_handlers=[override, get("/boom")(_boom_async)], debug=True)
    override_request = _req(request_id=1, path="/override")
    crash_request = _req(request_id=2, path="/boom", headers={"accept": "text/plain"})
    plan = BatchDispatchPlan(
        async_native=[
            (0, override_request, _spec_for(app, "/override")),
            (1, crash_request, _spec_for(app, "/boom")),
        ]
    )

    def _forbidden_drive(*_args: Any, **_kwargs: Any) -> int:
        msg = "custom pipeline routes must not use drive_native_batch"
        raise AssertionError(msg)

    submitted: list[Any] = []
    cond = threading.Condition()

    def on_submit(resp: Any) -> None:
        with cond:
            submitted.append(resp)
            cond.notify_all()

    monkeypatch.setattr(_dispatch, "drive_native_batch", _forbidden_drive)
    monkeypatch.setattr(_dispatch, "submit_response", on_submit)
    monkeypatch.setattr(_dispatch, "submit_response_raw", lambda *_args: None)
    monkeypatch.setattr(_dispatch, "submit_batch_raw", lambda _batch: None)

    pool = EventLoopPool(size=1)
    try:
        dispatch_batch(plan, [], pool)
        with cond:
            assert cond.wait_for(lambda: len(submitted) >= 2, timeout=2.0)
    finally:
        pool.stop()

    by_id = {r.request_id: r for r in submitted}
    assert received == [override_request]
    assert by_id[1].status == 422
    assert decode_json(by_id[1].body) == {"route": "override"}
    assert by_id[2].status == 500
    assert _header_map(by_id[2])["content-type"].startswith("text/plain")
    assert b"RuntimeError: boom" in by_id[2].body


def _provide_alice_context() -> SecurityContext:
    return SecurityContext(principal=Principal(subject="alice"))


def _context_guard(ctx: SecurityContext) -> bool:
    return ctx.principal is not None and ctx.principal.subject == "alice"


def _principal_guard(principal: Principal) -> bool:
    return principal.subject == "alice"


def _provide_tx() -> Iterator[str]:
    yield "tx"


def _ok_sync_with_tx(tx: Annotated[str, Dependency("tx")]) -> dict[str, str]:
    return {"tx": tx}


@pytest.mark.parametrize(
    ("handler", "dependencies"),
    [
        pytest.param(_ok_sync, None, id="sync-without-di"),
        pytest.param(_ok_sync_with_tx, {"tx": Provider(_provide_tx, scope="request")}, id="sync-request-generator"),
        pytest.param(_ok_async, None, id="async-without-di"),
    ],
)
@pytest.mark.parametrize("guard", [_context_guard, _principal_guard], ids=["security-context", "principal"])
def test_callable_guard_resolves_security_context_provider_on_every_handler_shape(
    handler: Callable[..., Any],
    dependencies: dict[DependencyKey, Provider] | None,
    guard: Callable[..., bool],
) -> None:
    app = Vertebra(
        route_handlers=[
            Route(method="GET", path="/secure", handler=handler, guards=(guard,), dependencies=dependencies or {})
        ],
        plugins=[SecurityPlugin(security_context_provider=_provide_alice_context)],
    )
    spec = _spec_for(app, "/secure")
    bucket = "async_native" if spec.is_async else "sync_native"
    buckets: dict[str, Any] = {bucket: [(0, _req(request_id=4, path="/secure"), spec)]}

    responses = _dispatch_async(BatchDispatchPlan(**buckets))

    assert len(responses) == 1
    assert responses[0].status == 200


@pytest.mark.parametrize("scope", ["request", "handler"])
@pytest.mark.parametrize("is_async", [False, True], ids=["sync-handler", "async-handler"])
def test_generator_provider_swallowing_handler_error_runs_guard_and_handler_once(
    scope: str,
    is_async: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    events: list[str] = []

    def counting_guard(request: Any) -> bool:
        events.append("guard")
        return True

    def swallowing_tx() -> Iterator[str]:
        try:
            yield "tx"
        except ValueError:
            events.append("swallowed")

    def fail_sync(tx: Annotated[str, Dependency("tx")]) -> dict[str, str]:
        events.append("handler")
        msg = "handler failed"
        raise ValueError(msg)

    async def fail_async(tx: Annotated[str, Dependency("tx")]) -> dict[str, str]:
        events.append("handler")
        msg = "handler failed"
        raise ValueError(msg)

    app = Vertebra(
        route_handlers=[get("/swallow", guards=(counting_guard,))(fail_async if is_async else fail_sync)],
        dependencies={"tx": Provider(swallowing_tx, scope=scope)},
    )
    spec = _spec_for(app, "/swallow")
    bucket = "async_native" if spec.is_async else "sync_native"
    buckets: dict[str, Any] = {bucket: [(0, _req(request_id=5, path="/swallow"), spec)]}

    with caplog.at_level(logging.DEBUG):
        responses = _dispatch_async(BatchDispatchPlan(**buckets))

    assert events == ["guard", "handler", "swallowed"]
    assert len(responses) == 1
    assert responses[0].status == 500
    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].exc_info is not None
    assert records[0].exc_info[0] is ValueError


def test_sync_guard_returning_awaitable_fails_closed_without_running_handler(
    caplog: pytest.LogCaptureFixture,
) -> None:
    calls: list[str] = []

    async def deny(request: Any) -> bool:
        return False

    def plain_wrapper(request: Any) -> Any:
        return deny(request)

    @get("/wrapped", guards=(plain_wrapper,))
    def wrapped() -> dict[str, bool]:
        calls.append("handler")
        return {"ok": True}

    spec = _spec_for(Vertebra(route_handlers=[wrapped]), "/wrapped")
    plan = BatchDispatchPlan(sync_native=[(0, _req(request_id=6, path="/wrapped"), spec)])

    with warnings.catch_warnings(record=True) as caught_warnings, caplog.at_level(logging.DEBUG):
        warnings.simplefilter("always")
        responses = _dispatch_async(plan)

    assert calls == []
    assert len(responses) == 1
    assert responses[0].status == 500
    assert not any(issubclass(w.category, RuntimeWarning) for w in caught_warnings)
    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].exc_info is not None
    assert records[0].exc_info[0] is TypeError


def _fragment_sync() -> HTMXResponse:
    return HTMXResponse(html="<p>saved</p>", status_code=201, reswap="outerHTML")


async def _fragment_async() -> HTMXResponse:
    return _fragment_sync()


def _page_sync() -> InertiaResponse:
    return inertia("Pages/Dashboard", {"count": 3})


async def _page_async() -> InertiaResponse:
    return _page_sync()


def _dispatch_plan(plan: BatchDispatchPlan, mode: str, monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Dispatch a plan through a caller submit callback or through the native batch submit."""
    if mode == "custom-submit":
        return _dispatch_async(plan)
    submitted: list[Any] = []
    monkeypatch.setattr(_dispatch, "submit_response", submitted.append)
    dispatch_batch(plan, [], None)
    return submitted


@pytest.mark.parametrize(
    ("route", "expected_status", "expected_body_fragment"),
    [
        pytest.param("/fragment", 201, b"<p>saved</p>", id="htmx-fragment"),
        pytest.param("/page", 200, b"Pages/Dashboard", id="inertia-page"),
    ],
)
@pytest.mark.parametrize(
    ("build_plan", "mode", "route_suffix"),
    [
        pytest.param(
            lambda entries: BatchDispatchPlan(sync_native=entries), "custom-submit", "", id="sync-custom-submit"
        ),
        pytest.param(
            lambda entries: BatchDispatchPlan(sync_native=entries),
            "native-batch-submit",
            "",
            id="sync-native-batch-submit",
        ),
        pytest.param(lambda entries: BatchDispatchPlan(sync_thread=entries), "custom-submit", "", id="sync-thread"),
        pytest.param(
            lambda entries: BatchDispatchPlan(async_native=entries), "custom-submit", "-async", id="async-scheduled"
        ),
    ],
)
def test_before_send_runs_for_buffered_frontend_responses_on_every_dispatch_path(
    build_plan: Callable[[list[tuple[int, Any, HandlerSpec]]], BatchDispatchPlan],
    mode: str,
    route_suffix: str,
    route: str,
    expected_status: int,
    expected_body_fragment: bytes,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A before_send hook receives an HTMX fragment or Inertia page response and its added header is sent."""
    app = Vertebra(
        plugins=[InertiaPlugin(InertiaConfig(version="v1"))],
        route_handlers=[
            get("/fragment")(_fragment_sync),
            get("/fragment-async")(_fragment_async),
            get("/page")(_page_sync),
            get("/page-async")(_page_async),
        ],
        before_send=[_add_hook_header],
    )
    path = f"{route}{route_suffix}"
    plan = build_plan([(0, _req(request_id=9, path=path), _spec_for(app, path))])

    responses = _dispatch_plan(plan, mode, monkeypatch)

    assert len(responses) == 1
    assert responses[0].status == expected_status
    assert responses[0].request_id == 9
    headers = _header_map(responses[0])
    assert headers["content-type"] == "text/html; charset=utf-8"
    assert headers["x-hook"] == "1"
    assert expected_body_fragment in bytes(responses[0].body)


@pytest.mark.parametrize("mode", ["sync-fast", "sync-scoped", "async"])
def test_guard_rejects_before_handler_body_or_param_validation(mode: str) -> None:
    """Unauthorized requests return 403 without parsing malformed handler bodies or returning 400."""
    events: list[str] = []

    def auth_guard(x_role: FromHeader[str]) -> bool:
        events.append(f"guard:{x_role}")
        return x_role == "admin"

    def provide_tx() -> Iterator[str]:
        events.append("open-tx")
        try:
            yield "tx"
        finally:
            events.append("close-tx")

    if mode == "sync-fast":

        @post("/items", guards=(auth_guard,))
        def handler(payload: JSONBody[dict[str, int]]) -> dict[str, Any]:
            events.append("handler")
            return payload

        app = Vertebra(route_handlers=[handler])
    elif mode == "sync-scoped":

        @post("/items", guards=(auth_guard,))
        def handler(payload: JSONBody[dict[str, int]], tx: Annotated[str, Dependency("tx")]) -> dict[str, Any]:
            events.append("handler")
            return {"tx": tx, **payload}

        app = Vertebra(route_handlers=[handler], dependencies={"tx": Provider(provide_tx, scope="request")})
    else:

        @post("/items", guards=(auth_guard,))
        async def handler(payload: JSONBody[dict[str, int]]) -> dict[str, Any]:
            events.append("handler")
            return payload

        app = Vertebra(route_handlers=[handler])

    spec = _spec_for(app, "/items")

    denied_req = _req(
        request_id=1,
        method="POST",
        path="/items",
        headers={"x-role": "guest"},
        body=b"{not-valid-json",
    )
    denied_responses = _dispatch_async(_single_plan(denied_req, spec))
    assert denied_responses[0].status == 403
    assert "handler" not in events

    events.clear()
    allowed_req = _req(
        request_id=2,
        method="POST",
        path="/items",
        headers={"x-role": "admin"},
        body=b"{not-valid-json",
    )
    allowed_responses = _dispatch_async(_single_plan(allowed_req, spec))
    assert allowed_responses[0].status == 400
    assert events[0] == "guard:admin"
    assert "handler" not in events


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
def test_di_context_direct_injection_in_guards_and_handlers(is_async: bool) -> None:
    """Guards and route handlers can inject DIContext directly by type annotation."""
    seen: list[str] = []

    def ctx_guard(di: DIContext) -> bool:
        seen.append(f"guard:{di.scope}")
        return di.scope == "request"

    if is_async:

        @get("/ctx", guards=(ctx_guard,))
        async def handler(di: DIContext) -> dict[str, str]:
            seen.append(f"handler:{di.scope}")
            return {"scope": di.scope}
    else:

        @get("/ctx", guards=(ctx_guard,))
        def handler(di: DIContext) -> dict[str, str]:
            seen.append(f"handler:{di.scope}")
            return {"scope": di.scope}

    spec = _spec_for(Vertebra(route_handlers=[handler]), "/ctx")
    responses = _dispatch_async(_single_plan(_req(request_id=10, path="/ctx"), spec))
    assert responses[0].status == 200
    assert decode_json(responses[0].body) == {"scope": "handler"}
    assert seen == ["guard:request", "handler:handler"]


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
def test_handler_security_context_parameter_uses_guard_plan_and_fails_closed(is_async: bool) -> None:
    """Handlers declaring SecurityContext receive it from the DI security plan and guards fail closed when missing."""
    if is_async:

        @get("/whoami", guards=(_context_guard,))
        async def whoami(ctx: SecurityContext) -> dict[str, str | None]:
            return {"subject": ctx.principal.subject if ctx.principal else None}
    else:

        @get("/whoami", guards=(_context_guard,))
        def whoami(ctx: SecurityContext) -> dict[str, str | None]:
            return {"subject": ctx.principal.subject if ctx.principal else None}

    authed_app = Vertebra(
        route_handlers=[whoami],
        plugins=[SecurityPlugin(security_context_provider=_provide_alice_context)],
    )
    authed_spec = _spec_for(authed_app, "/whoami")
    authed_responses = _dispatch_async(_single_plan(_req(request_id=11, path="/whoami"), authed_spec))
    assert authed_responses[0].status == 200
    assert decode_json(authed_responses[0].body) == {"subject": "alice"}

    unauth_app = Vertebra(route_handlers=[whoami])
    unauth_spec = _spec_for(unauth_app, "/whoami")
    unauth_responses = _dispatch_async(_single_plan(_req(request_id=12, path="/whoami"), unauth_spec))
    assert unauth_responses[0].status == 403


def test_layer_parameters_reject_untyped_orphan_and_allow_absent_optional() -> None:
    """Compile rejects untyped orphan layer params, validates required orphans on 0-arg handlers, skips absent optional."""

    @get("/untyped")
    def untyped() -> dict[str, bool]:
        return {"ok": True}

    with pytest.raises(ParamConflictError):
        _spec_for(Vertebra(route_handlers=[untyped], parameters=[HeaderParameter("X-Missing-Type")]), "/untyped")

    @get("/layered")
    def layered() -> dict[str, bool]:
        return {"ok": True}

    app = Vertebra(
        route_handlers=[layered],
        parameters=[
            HeaderParameter("X-Required", annotation=str),
            QueryParameter("optional_flag", annotation=str, required=False),
        ],
    )
    spec = _spec_for(app, "/layered")
    missing_resp = _dispatch_async(BatchDispatchPlan(sync_native=[(0, _req(request_id=1, path="/layered"), spec)]))
    assert missing_resp[0].status == 400

    ok_req = _req(request_id=2, path="/layered", headers={"x-required": "yes"})
    ok_resp = _dispatch_async(BatchDispatchPlan(sync_native=[(0, ok_req, spec)]))
    assert ok_resp[0].status == 200


@pytest.mark.parametrize("threaded", [False, True])
@pytest.mark.parametrize("background", [False, True])
def test_sync_route_preserves_type_encoders(threaded: bool, background: bool) -> None:
    from vertebra.framework.queues.background import BackgroundResponse

    @get("/encoded", sync_to_thread=threaded, type_encoders={_CustomTag: lambda tag: tag.value})
    def encoded() -> Any:
        payload = {"custom": _CustomTag("ok")}
        return BackgroundResponse(content=payload, background=()) if background else payload

    spec = _spec_for(Vertebra(route_handlers=[encoded]), "/encoded")
    plan = BatchDispatchPlan()
    group = plan.sync_thread if threaded else plan.sync_native
    group.append((0, _req(request_id=17, path="/encoded"), spec))
    (response,) = _dispatch_async(plan, use_loop=False)
    assert response.status == 200
    assert decode_json(response.body) == {"custom": "ok"}
