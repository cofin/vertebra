"""Unit tests for Vertebra TelemetryPlugin spans, traceparent propagation, eviction, OTel, and route naming."""

import logging
import subprocess
import sys
from collections.abc import AsyncIterator, Callable, Iterator
from types import SimpleNamespace
from typing import Annotated, Any

import msgspec
import pyarrow as pa
import pytest

import vertebra.framework.telemetry as telemetry_plugin_module
from vertebra._vertebra import STREAM_FLAG_ERROR, STREAM_FLAG_FINAL, STREAM_FLAG_HEADERS_SENT, STREAM_FLAG_STREAMING
from vertebra._vertebra import Request as NativeRequest
from vertebra._vertebra import Response as NativeResponse
from vertebra._vertebra import TestResponseSink as NativeSink
from vertebra.db.arrow import ArrowCursor
from vertebra.framework import HTTPException, Vertebra
from vertebra.framework.app import _make_handler_id
from vertebra.framework.di import Dependency, TypeDependency
from vertebra.framework.middleware import NextHandler
from vertebra.framework.telemetry import OpenSpanInfo, TelemetryConfig, TelemetryPlugin
from vertebra.server.dispatch.batch import (
    BatchDispatchPlan,
    _compile_worker_middleware_pipeline,
    _run_worker_middleware_request,
    dispatch_batch,
    partition_batch,
)
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext, apply_before_send_sync
from vertebra.server.dispatch.handlers import compile_handler_spec, compile_handler_table
from vertebra.server.platform import LameDuckController, ZPagesConfig, ZPagesPlugin, ZPagesRegistry
from vertebra.server.responses import _await_async_item, _materialize_response, _run_before_send_sync
from vertebra.server.responses import streaming as streaming_mod
from vertebra.server.worker import Worker
from vertebra.storage import AsyncObjectStore, SyncObjectStore
from vertebra.storage.streaming import StreamingStorageResponse
from vertebra.telemetry import (
    GenAiRecorder,
    LogHandler,
    SpanExporter,
    TraceContext,
)
from vertebra.telemetry.otel import DbPoolRecorder
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import reset_dependency_cache
from vertebra.utils.serializers import decode_json


async def test_zpages_plugin_and_telemetry_plugin_end_to_end_wiring() -> None:
    """ZPagesPlugin and TelemetryPlugin wire DI, automatic /rpcz & span recording, traceparent headers, and Worker adoption."""
    zpages_plugin = ZPagesPlugin(
        ZPagesConfig(
            service_name="billing-api",
            vars={"region": "us-central1"},
            mount_routes=True,
            discover_platform_adapters=False,
        )
    )
    telemetry_plugin = TelemetryPlugin(
        TelemetryConfig(
            service_name="billing-api",
            span_capacity=32,
        )
    )
    app = Vertebra(plugins=[zpages_plugin, telemetry_plugin])

    @app.get("/orders")
    def list_orders(
        trace: TypeDependency[TraceContext],
        zpages: TypeDependency[ZPagesRegistry],
        exporter: TypeDependency[SpanExporter],
    ) -> dict[str, Any]:
        zpages.set_var("last_trace", trace.trace_id)
        return {"trace_id": trace.trace_id, "span_id": trace.span_id, "capacity": exporter.capacity}

    assert app.plugins.get(ZPagesPlugin) is zpages_plugin
    assert app.plugins.get(TelemetryPlugin) is telemetry_plugin
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(ZPagesRegistry) is zpages_plugin.registry
    assert app.dependency_context.solve_sync(LameDuckController) is zpages_plugin.lame_duck
    assert app.dependency_context.solve_sync(SpanExporter) is telemetry_plugin.span_exporter
    assert app.dependency_context.solve_sync(GenAiRecorder) is telemetry_plugin.genai_recorder
    assert app.dependency_context.solve_sync(DbPoolRecorder) is telemetry_plugin.db_pool_recorder

    inbound_traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    orders_id = next(info.handler_id for info in app.handler_index.values() if info.path == "/orders")
    orders_spec = compile_handler_spec(app._handlers[orders_id])
    orders_req = NativeRequest.from_parts(
        "GET",
        "/orders",
        b"",
        handler_id=orders_id,
        headers=[("traceparent", inbound_traceparent)],
    )
    orders_raw = orders_spec.invoker(orders_req)
    assert orders_spec.exception_context is not None
    orders_resp = _run_before_send_sync(
        _materialize_response(orders_raw, 1, orders_spec.status_code),
        orders_req,
        orders_spec.exception_context,
    )
    header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in orders_resp.headers}
    assert orders_resp.status == 200
    assert "traceparent" in header_map
    assert "4bf92f3577b34da6a3ce929d0e0e4736" in header_map["traceparent"]
    payload = decode_json(bytes(orders_resp.body))
    assert payload["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert payload["span_id"] in header_map["traceparent"]
    assert TraceContext.current() is None

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert len(spans) == 1
    assert spans[0].name == "GET /orders"
    assert spans[0].span_id == payload["span_id"]
    assert spans[0].parent_span_id == "00f067aa0ba902b7"
    assert spans[0].status_code == 200
    assert spans[0].attributes["http.status_code"] == 200

    rpcz_id = next(info.handler_id for info in app.handler_index.values() if info.path == "/rpcz")
    rpcz_spec = compile_handler_spec(app._handlers[rpcz_id])
    rpcz_status, _, rpcz_body = rpcz_spec.invoker(NativeRequest.from_parts("GET", "/rpcz", b""))
    assert rpcz_status == 200
    rpcz_doc = decode_json(rpcz_body)
    assert "GET /orders" in rpcz_doc
    assert rpcz_doc["GET /orders"]["count"] == 1

    varz_id = next(info.handler_id for info in app.handler_index.values() if info.path == "/varz")
    varz_spec = compile_handler_spec(app._handlers[varz_id])
    _, _, varz_body = varz_spec.invoker(NativeRequest.from_parts("GET", "/varz", b""))
    varz_doc = decode_json(varz_body)
    assert varz_doc["region"] == "us-central1"
    assert varz_doc["last_trace"] == "4bf92f3577b34da6a3ce929d0e0e4736"

    worker = Worker(app)
    assert worker.zpages is zpages_plugin.registry
    assert worker.lame_duck is zpages_plugin.lame_duck
    await app.shutdown()


_INBOUND_TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
_INBOUND_SPAN_ID = "00f067aa0ba902b7"
_INBOUND_TRACEPARENT = f"00-{_INBOUND_TRACE_ID}-{_INBOUND_SPAN_ID}-01"
_SKIPPED_TRACEPARENT = f"00-{'a' * 32}-{'1' * 16}-01"
_LATER_TRACEPARENT = f"00-{'b' * 32}-{'2' * 16}-01"
_USER_ROUTE = "/users/{uid:int}"


class _OrderBody(msgspec.Struct):
    """Request body with one integer field, used to make validation reject a request."""

    quantity: int


class _ManualClock:
    """Nanosecond clock double that moves only when a test advances it."""

    def __init__(self, now_ns: int = 1_000_000_000) -> None:
        self.now_ns = now_ns

    def __call__(self) -> int:
        return self.now_ns

    def advance(self, delta_ns: int) -> None:
        self.now_ns += delta_ns


def _route_request(
    method: str,
    path: str,
    template: str | None = None,
    *,
    body: bytes = b"",
    request_id: int = 1,
    headers: list[tuple[str, str]] | None = None,
    path_params: dict[str, str] | None = None,
) -> NativeRequest:
    """Build the request the router hands to the handler registered for ``template``."""
    return NativeRequest.from_parts(
        method,
        path,
        body,
        request_id=request_id,
        handler_id=_make_handler_id(method, template or path),
        headers=headers,
        path_params=path_params,
    )


def _unrouted_request(
    path: str,
    *,
    request_id: int = 1,
    headers: list[tuple[str, str]] | None = None,
) -> NativeRequest:
    """Build a request that matched no route, as the router reports it with handler id zero."""
    return NativeRequest.from_parts("GET", path, b"", request_id=request_id, handler_id=0, headers=headers)


def _materialize(app: Vertebra, request: NativeRequest) -> NativeResponse:
    """Run guards and the handler ``request`` matched and return its response before any before_send hook."""
    spec = compile_handler_spec(app._handlers[request.handler_id])
    response: NativeResponse = _materialize_response(spec.invoker(request), request.request_id, spec.status_code)
    return response


def _run_hooks(app: Vertebra, request: NativeRequest, response: NativeResponse) -> NativeResponse:
    """Run the application before_send hooks for ``request`` and return the response to send."""
    sent: NativeResponse = apply_before_send_sync(response, request, app.before_send)
    return sent


def _serve(app: Vertebra, request: NativeRequest) -> NativeResponse:
    """Dispatch ``request`` through guards, its handler, the exception policy, and the before_send hooks."""
    spec = compile_handler_spec(app._handlers[request.handler_id])
    with NativeSink() as sink:
        dispatch_batch(BatchDispatchPlan(sync_native=[(0, request, spec)]), [])
        captured = sink.responses
    return captured[0]


def _leave_span_open_at(
    app: Vertebra,
    target: NativeRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Dispatch a GET /export request whose response skips before_send under ``id(target)``.

    Free-threaded Python disables the native ``Request`` freelist, so allocator reuse of a
    dropped request's address is not guaranteed. Aliasing ``id`` only for the skipped request
    inside ``vertebra.framework.telemetry`` reproduces the address collision deterministically.
    """
    skipped = _route_request("GET", "/export", request_id=7, headers=[("traceparent", _SKIPPED_TRACEPARENT)])
    target_address = id(target)
    real_id = id
    aliased = False

    def _aliased_id(obj: object) -> int:
        nonlocal aliased
        if obj is skipped:
            aliased = True
            return target_address
        return real_id(obj)

    with monkeypatch.context() as patch:
        patch.setattr(telemetry_plugin_module, "id", _aliased_id, raising=False)
        assert _materialize(app, skipped).status == 200
    assert aliased


def _header_values(response: NativeResponse, name: str) -> list[str]:
    """Return every value ``response`` carries for the header ``name``, compared case-insensitively."""
    return [value.decode("latin-1") for key, value in response.headers if key.decode("latin-1").lower() == name]


def _rpcz(plugin: ZPagesPlugin) -> dict[str, dict[str, int]]:
    """Return the decoded /rpcz document of ``plugin``."""
    status, body = plugin.registry.handle_zpage("/rpcz")
    assert status == 200
    document: dict[str, dict[str, int]] = decode_json(body)
    return document


@pytest.mark.parametrize(
    ("handler_status", "expected_errors"),
    [pytest.param(200, 0, id="success"), pytest.param(503, 1, id="server-error")],
)
def test_route_without_trace_dependency_gets_child_span_traceparent_and_rpcz_counts(
    handler_status: int, expected_errors: int
) -> None:
    """A route that never injects TraceContext gets a child span covering its handler, a traceparent header, and /rpcz counts."""
    clock = _ManualClock()
    zpages_plugin = ZPagesPlugin(ZPagesConfig(service_name="billing-api", discover_platform_adapters=False))
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(service_name="billing-api", span_capacity=8), clock_ns=clock)
    app = Vertebra(plugins=[zpages_plugin, telemetry_plugin])

    @app.get("/plain")
    def plain() -> NativeResponse:
        clock.advance(250_000_000)
        return NativeResponse(status=handler_status, body=b"body", headers=[("content-type", "text/plain")])

    started_ns = clock.now_ns
    response = _serve(app, _route_request("GET", "/plain", headers=[("traceparent", _INBOUND_TRACEPARENT)]))

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert [
        (span.name, span.trace_id, span.parent_span_id, span.status_code, span.start_ns, span.duration_ns)
        for span in spans
    ] == [("GET /plain", _INBOUND_TRACE_ID, _INBOUND_SPAN_ID, handler_status, started_ns, 250_000_000)]
    assert spans[0].span_id != _INBOUND_SPAN_ID
    assert response.status == handler_status
    assert _header_values(response, "traceparent") == [f"00-{_INBOUND_TRACE_ID}-{spans[0].span_id}-01"]
    assert _rpcz(zpages_plugin) == {"GET /plain": {"count": 1, "errors": expected_errors}}


@pytest.mark.parametrize(
    ("request_hooks", "expected_spans"),
    [pytest.param(True, 1, id="span-hooks-on"), pytest.param(False, 0, id="span-hooks-off")],
)
def test_named_trace_context_dependency_is_the_typed_trace_context(request_hooks: bool, expected_spans: int) -> None:
    """A handler taking TraceContext and the named trace_context key receives one object, the one its span records."""
    telemetry_plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=8, record_http_spans=request_hooks, propagate_trace_headers=request_hooks)
    )
    app = Vertebra(plugins=[telemetry_plugin])

    @app.get("/both")
    def both(
        typed: TypeDependency[TraceContext],
        named: Annotated[TraceContext, Dependency("trace_context")],
    ) -> dict[str, Any]:
        return {
            "same": typed is named,
            "current": TraceContext.current() is typed,
            "trace_id": named.trace_id,
            "span_id": named.span_id,
        }

    response = _serve(app, _route_request("GET", "/both", headers=[("traceparent", _INBOUND_TRACEPARENT)]))

    payload = decode_json(bytes(response.body))
    spans = telemetry_plugin.span_exporter.drain_spans()
    assert {key: payload[key] for key in ("same", "current", "trace_id")} == {
        "same": True,
        "current": True,
        "trace_id": _INBOUND_TRACE_ID,
    }
    assert [(span.span_id, span.parent_span_id) for span in spans] == [
        (payload["span_id"], _INBOUND_SPAN_ID)
    ] * expected_spans
    assert (
        _header_values(response, "traceparent") == [f"00-{_INBOUND_TRACE_ID}-{payload['span_id']}-01"] * expected_spans
    )
    assert TraceContext.current() is None


@pytest.mark.parametrize(
    ("exclude_paths", "path", "expected_spans"),
    [
        pytest.param((), "/healthz", 1, id="nothing-excluded"),
        pytest.param(("/healthz",), "/healthz", 0, id="exact-match"),
        pytest.param(("/healthz/",), "/healthz", 0, id="configured-trailing-slash"),
        pytest.param(("/healthz",), "/work", 1, id="other-path-still-traced"),
    ],
)
def test_excluded_paths_record_no_span_or_trace_header(
    exclude_paths: tuple[str, ...],
    path: str,
    expected_spans: int,
) -> None:
    """A request to a path in `TelemetryConfig.exclude_paths` opens no span and gets no `traceparent` header."""
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8, exclude_paths=exclude_paths))
    app = Vertebra(plugins=[telemetry_plugin])

    @app.get("/healthz")
    def healthz() -> bytes:
        return b"ok"

    @app.get("/work")
    def work() -> bytes:
        return b"done"

    response = _serve(app, _route_request("GET", path))

    assert response.status == 200
    assert len(telemetry_plugin.span_exporter.drain_spans()) == expected_spans
    assert len(_header_values(response, "traceparent")) == expected_spans
    assert len(telemetry_plugin._open_spans) == 0


def test_unmatched_request_ignores_span_left_open_at_a_reused_request_address(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A request whose response skipped before_send does not lend its trace to a later unmatched request at its address."""
    clock = _ManualClock()
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8), clock_ns=clock)
    app = Vertebra(plugins=[telemetry_plugin])

    @app.get("/export")
    def export() -> bytes:
        return b"chunk"

    later = _unrouted_request("/missing", request_id=7, headers=[("traceparent", _LATER_TRACEPARENT)])
    _leave_span_open_at(app, later, monkeypatch)
    clock.advance(5_000)

    sent = _run_hooks(app, later, NativeResponse(404, b"not found"))

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert [(span.name, span.trace_id, span.parent_span_id, span.status_code, span.duration_ns) for span in spans] == [
        ("GET", "b" * 32, "2" * 16, 404, 0)
    ]
    assert _header_values(sent, "traceparent") == [f"00-{'b' * 32}-{spans[0].span_id}-01"]


def test_request_rejected_before_guards_ignores_span_left_open_at_a_reused_request_address(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A matched request that fails validation before its guards run does not close a span another request left at its address."""
    clock = _ManualClock()
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8), clock_ns=clock)
    app = Vertebra(plugins=[telemetry_plugin])

    @app.get("/export")
    def export() -> bytes:
        return b"chunk"

    @app.post("/orders")
    def create_order(data: _OrderBody, trace: TypeDependency[TraceContext]) -> dict[str, Any]:
        return {"quantity": data.quantity, "trace_id": trace.trace_id}

    later = _route_request(
        "POST",
        "/orders",
        body=b'{"quantity": "many"}',
        request_id=8,
        headers=[("traceparent", _LATER_TRACEPARENT)],
    )
    _leave_span_open_at(app, later, monkeypatch)
    clock.advance(5_000)

    sent = _serve(app, later)

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert sent.status == 400
    assert [(span.name, span.trace_id, span.parent_span_id, span.status_code, span.duration_ns) for span in spans] == [
        ("POST /orders", "b" * 32, "2" * 16, 400, 0)
    ]
    assert _header_values(sent, "traceparent") == [f"00-{'b' * 32}-{spans[0].span_id}-01"]


@pytest.mark.parametrize(
    ("capacity", "opened", "expected_tracked"),
    [
        pytest.param(3, 3, [True, True, True], id="at-capacity"),
        pytest.param(2, 5, [False, False, False, True, True], id="oldest-dropped"),
        pytest.param(1, 2, [False, True], id="single-slot"),
    ],
)
def test_open_spans_beyond_capacity_drop_oldest_first(capacity: int, opened: int, expected_tracked: list[bool]) -> None:
    """Spans opened while every earlier response is still pending are kept only up to open_span_capacity."""
    clock = _ManualClock()
    telemetry_plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=16, open_span_capacity=capacity),
        clock_ns=clock,
    )
    app = Vertebra(plugins=[telemetry_plugin])

    @app.get("/export")
    def export() -> bytes:
        return b"chunk"

    requests = [_route_request("GET", "/export") for _ in range(opened)]
    pending = [_materialize(app, request) for request in requests]
    clock.advance(7_000)
    sent = [_run_hooks(app, request, response) for request, response in zip(requests, pending, strict=True)]

    assert [response.status for response in sent] == [200] * opened
    durations = [span.duration_ns for span in telemetry_plugin.span_exporter.drain_spans()]
    assert durations == [7_000 if tracked else 0 for tracked in expected_tracked]


@pytest.mark.parametrize(
    ("handler_headers", "keeps_handler_value"),
    [
        pytest.param({"content-type": "text/html"}, False, id="header-added"),
        pytest.param({"TraceParent": _INBOUND_TRACEPARENT}, True, id="existing-header-kept"),
    ],
)
def test_traceparent_propagation_keeps_response_object_and_existing_header(
    handler_headers: dict[str, str], keeps_handler_value: bool
) -> None:
    """Propagation adds traceparent to the response object it was given and never replaces one the handler set."""
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8))
    app = Vertebra(plugins=[telemetry_plugin])

    @app.get("/page")
    def page() -> tuple[int, dict[str, str], bytes]:
        return 200, handler_headers, b"<p>page</p>"

    request = _route_request("GET", "/page")
    materialized = _materialize(app, request)
    sent = _run_hooks(app, request, materialized)

    spans = telemetry_plugin.span_exporter.drain_spans()
    generated = f"00-{spans[0].trace_id}-{spans[0].span_id}-01"
    assert sent is materialized
    assert bytes(sent.body) == b"<p>page</p>"
    assert _header_values(sent, "traceparent") == [_INBOUND_TRACEPARENT if keeps_handler_value else generated]


@pytest.mark.parametrize(
    ("headers", "expected_names"),
    [
        pytest.param([("content-type", "text/plain")], ["content-type", "traceparent"], id="text-pairs"),
        pytest.param([(b"content-type", b"text/plain")], [b"content-type", b"traceparent"], id="byte-pairs"),
        pytest.param([("Traceparent", _INBOUND_TRACEPARENT)], ["Traceparent"], id="existing-header-kept"),
    ],
)
def test_traceparent_propagation_appends_to_mutable_header_list_of_non_native_response(
    headers: list[tuple[Any, Any]], expected_names: list[Any]
) -> None:
    """A response that is not the native type gets traceparent appended to its own header list, once."""
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8))
    app = Vertebra(plugins=[telemetry_plugin])
    response = SimpleNamespace(status=200, headers=headers)
    (hook,) = app.before_send

    assert hook(response, _unrouted_request("/missing")) is None

    assert response.headers is headers
    assert [name for name, _value in headers] == expected_names


def test_parameterised_route_yields_one_rpcz_key_and_one_span_name_for_many_urls() -> None:
    """Distinct URLs of one parameterised route share one /rpcz key and one span name; the URL stays in http.target."""
    zpages_plugin = ZPagesPlugin(ZPagesConfig(discover_platform_adapters=False))
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=64))
    app = Vertebra(plugins=[zpages_plugin, telemetry_plugin])

    @app.get(_USER_ROUTE)
    def read_user(uid: int) -> dict[str, int]:
        return {"uid": uid}

    user_ids = [str(uid) for uid in range(40)]
    responses = [
        _serve(app, _route_request("GET", f"/users/{uid}", _USER_ROUTE, path_params={"uid": uid})) for uid in user_ids
    ]

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert [decode_json(bytes(response.body)) for response in responses] == [{"uid": int(uid)} for uid in user_ids]
    assert {span.name for span in spans} == {f"GET {_USER_ROUTE}"}
    assert {span.attributes["http.route"] for span in spans} == {_USER_ROUTE}
    assert [span.attributes["http.target"] for span in spans] == [f"/users/{uid}" for uid in user_ids]
    assert _rpcz(zpages_plugin) == {f"GET {_USER_ROUTE}": {"count": 40, "errors": 0}}


def test_unmatched_requests_share_one_rpcz_key_and_method_span_name() -> None:
    """Requests that matched no route are counted under one /rpcz key and named by HTTP method alone."""
    zpages_plugin = ZPagesPlugin(ZPagesConfig(discover_platform_adapters=False))
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=64))
    app = Vertebra(plugins=[zpages_plugin, telemetry_plugin])
    paths = [f"/probe/{index}" for index in range(40)]

    sent = [_run_hooks(app, _unrouted_request(path), NativeResponse(404, b"not found")) for path in paths]

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert [response.status for response in sent] == [404] * 40
    assert {span.name for span in spans} == {"GET"}
    assert [span.attributes["http.target"] for span in spans] == paths
    assert [span for span in spans if "http.route" in span.attributes] == []
    assert _rpcz(zpages_plugin) == {"unmatched": {"count": 40, "errors": 0}}


def test_handler_id_counted_unmatched_is_labelled_once_its_route_is_registered() -> None:
    """A handler id seen before its route exists counts as unmatched, then takes the route label after registration."""
    zpages_plugin = ZPagesPlugin(ZPagesConfig(discover_platform_adapters=False))
    app = Vertebra(plugins=[zpages_plugin])
    early = [_run_hooks(app, _route_request("GET", "/late"), NativeResponse(200, b"early")) for _ in range(2)]

    @app.get("/late")
    def late() -> dict[str, str]:
        return {"status": "registered"}

    served = _serve(app, _route_request("GET", "/late"))

    assert [response.status for response in [*early, served]] == [200, 200, 200]
    assert _rpcz(zpages_plugin) == {
        "unmatched": {"count": 2, "errors": 0},
        "GET /late": {"count": 1, "errors": 0},
    }


def test_route_labels_cover_every_application_sharing_one_plugin() -> None:
    """Routes added to either of two applications built with one ZPagesPlugin keep their own /rpcz labels."""
    zpages_plugin = ZPagesPlugin(ZPagesConfig(discover_platform_adapters=False))
    first_app = Vertebra(plugins=[zpages_plugin])
    second_app = Vertebra(plugins=[zpages_plugin])

    @first_app.get("/first")
    def first() -> dict[str, str]:
        return {"app": "first"}

    @second_app.get("/second")
    def second() -> dict[str, str]:
        return {"app": "second"}

    served = [_serve(first_app, _route_request("GET", "/first")), _serve(second_app, _route_request("GET", "/second"))]

    assert [decode_json(bytes(response.body)) for response in served] == [{"app": "first"}, {"app": "second"}]
    assert _rpcz(zpages_plugin) == {
        "GET /first": {"count": 1, "errors": 0},
        "GET /second": {"count": 1, "errors": 0},
    }


def test_plugins_registered_on_a_built_application_cover_its_existing_routes() -> None:
    """Telemetry and Z-Pages plugins registered after a route exists still time, trace, and label that route."""
    clock = _ManualClock()
    app = Vertebra()

    @app.get("/early")
    def early() -> dict[str, str]:
        clock.advance(500)
        return {"status": "ok"}

    zpages_plugin = ZPagesPlugin(ZPagesConfig(discover_platform_adapters=False))
    telemetry_plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8), clock_ns=clock)
    app.register(zpages_plugin)
    app.register(telemetry_plugin)

    response = _serve(app, _route_request("GET", "/early"))

    spans = telemetry_plugin.span_exporter.drain_spans()
    assert [(span.name, span.duration_ns) for span in spans] == [("GET /early", 500)]
    assert _header_values(response, "traceparent") == [f"00-{spans[0].trace_id}-{spans[0].span_id}-01"]
    assert _rpcz(zpages_plugin) == {"GET /early": {"count": 1, "errors": 0}}


async def test_telemetry_logging_handler_follows_started_applications(monkeypatch: pytest.MonkeyPatch) -> None:
    """One LogHandler is attached while any application sharing the plugin is started, then removed and closed."""
    root = logging.getLogger()
    monkeypatch.setattr(root, "level", root.level)
    closed: list[LogHandler] = []
    close_handler = LogHandler.close

    def record_close(handler: LogHandler) -> None:
        closed.append(handler)
        close_handler(handler)

    monkeypatch.setattr(LogHandler, "close", record_close)
    preexisting = list(root.handlers)

    def attached() -> list[logging.Handler]:
        return [handler for handler in root.handlers if handler not in preexisting]

    telemetry_plugin = TelemetryPlugin(TelemetryConfig(configure_logging=True))
    first_app = Vertebra(plugins=[telemetry_plugin])
    second_app = Vertebra(plugins=[telemetry_plugin])
    never_started = Vertebra(plugins=[telemetry_plugin])
    assert attached() == []
    initial_handler = telemetry_plugin.log_handler
    assert initial_handler is None

    await first_app.startup()
    await second_app.startup()
    handler = telemetry_plugin.log_handler
    assert isinstance(handler, LogHandler)
    assert attached() == [handler]

    await never_started.shutdown()
    await first_app.shutdown()
    assert attached() == [handler]
    assert closed == []

    await second_app.shutdown()
    assert attached() == []
    assert closed == [handler]
    assert telemetry_plugin.log_handler is None


@pytest.mark.parametrize("mode", ["callback", "subclass"])
def test_open_span_eviction_hook_runs_outside_lock_before_new_span_insert(mode: str) -> None:
    """Capacity eviction invokes ``on_open_span_evicted`` outside the lock before inserting the new span."""
    clock = _ManualClock()
    events: list[tuple[int, OpenSpanInfo, bool, int]] = []
    plugin_ref: list[TelemetryPlugin] = []

    def record_eviction(key: int, span: OpenSpanInfo) -> None:
        plugin = plugin_ref[0]
        events.append((key, span, plugin._open_spans_lock.locked(), len(plugin._open_spans)))

    if mode == "callback":
        plugin = TelemetryPlugin(
            TelemetryConfig(span_capacity=8, open_span_capacity=1),
            clock_ns=clock,
            on_open_span_evicted=record_eviction,
        )
    else:

        class _RecordingPlugin(TelemetryPlugin):
            def on_open_span_evicted(self, key: int, span: OpenSpanInfo) -> None:
                record_eviction(key, span)

        plugin = _RecordingPlugin(
            TelemetryConfig(span_capacity=8, open_span_capacity=1),
            clock_ns=clock,
        )

    plugin_ref.append(plugin)
    app = Vertebra(plugins=[plugin])

    @app.get("/stream")
    def stream() -> bytes:
        return b"chunk"

    req1 = _route_request("GET", "/stream", request_id=101, headers=[("traceparent", _INBOUND_TRACEPARENT)])
    start1 = clock.now_ns
    assert _materialize(app, req1).status == 200
    assert events == []

    clock.advance(2_500)
    req2 = _route_request("GET", "/stream", request_id=102, headers=[("traceparent", _LATER_TRACEPARENT)])
    assert _materialize(app, req2).status == 200

    assert len(events) == 1
    evicted_key, evicted_info, lock_held, open_count_during_hook = events[0]
    assert evicted_key == id(req1)
    assert isinstance(evicted_info, OpenSpanInfo)
    assert evicted_info.request_id == 101
    assert evicted_info.context.trace_id == _INBOUND_TRACE_ID
    assert evicted_info.parent_span_id == _INBOUND_SPAN_ID
    assert evicted_info.start_ns == start1
    assert lock_held is False
    assert open_count_during_hook == 0
    assert list(plugin._open_spans.keys()) == [id(req2)]


def test_open_span_eviction_hook_fires_on_same_key_replacement_and_isolates_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Same-key replacement invokes the eviction hook before new span activation and isolates hook errors."""
    clock = _ManualClock()
    seen: list[tuple[int, int, bool, bool]] = []
    plugin_ref: list[TelemetryPlugin] = []

    def failing_hook(key: int, span: OpenSpanInfo) -> None:
        plugin = plugin_ref[0]
        seen.append((key, span.request_id, plugin._open_spans_lock.locked(), key in plugin._open_spans))
        raise RuntimeError("eviction hook error")

    plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=8, open_span_capacity=4),
        clock_ns=clock,
        on_open_span_evicted=failing_hook,
    )
    plugin_ref.append(plugin)
    app = Vertebra(plugins=[plugin])

    @app.get("/export")
    def export() -> bytes:
        return b"chunk"

    later = _route_request("GET", "/export", request_id=9, headers=[("traceparent", _LATER_TRACEPARENT)])
    _leave_span_open_at(app, later, monkeypatch)
    clock.advance(4_000)

    sent = _serve(app, later)

    assert sent.status == 200
    assert seen == [(id(later), 7, False, False)]
    spans = plugin.span_exporter.drain_spans()
    assert len(spans) == 1
    assert spans[0].trace_id == "b" * 32


async def test_open_span_eviction_hook_flushes_remaining_spans_on_shutdown() -> None:
    """Application shutdown evicts every remaining open span in FIFO order outside the lock."""
    clock = _ManualClock()
    evicted: list[tuple[int, int, bool]] = []
    plugin_ref: list[TelemetryPlugin] = []

    def on_evicted(key: int, span: OpenSpanInfo) -> None:
        evicted.append((key, span.request_id, plugin_ref[0]._open_spans_lock.locked()))

    plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=8, open_span_capacity=4),
        clock_ns=clock,
        on_open_span_evicted=on_evicted,
    )
    plugin_ref.append(plugin)
    app = Vertebra(plugins=[plugin])

    @app.get("/pending")
    def pending() -> bytes:
        return b"ok"

    req1 = _route_request("GET", "/pending", request_id=201)
    req2 = _route_request("GET", "/pending", request_id=202)
    assert _materialize(app, req1).status == 200
    assert _materialize(app, req2).status == 200
    assert evicted == []

    await app.shutdown()

    assert evicted == [(id(req1), 201, False), (id(req2), 202, False)]
    assert len(plugin._open_spans) == 0


def test_telemetry_plugin_default_does_not_import_opentelemetry() -> None:
    """Default ``TelemetryPlugin`` construction never imports ``opentelemetry``."""
    script = (
        "import sys; "
        "from vertebra.framework.telemetry import OpenSpanInfo, TelemetryConfig, TelemetryPlugin; "
        "p = TelemetryPlugin(TelemetryConfig()); "
        "assert 'opentelemetry' not in sys.modules; "
        "assert 'opentelemetry.trace' not in sys.modules; "
        "assert p.config.emit_otel is False"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


def test_telemetry_plugin_otel_raises_missing_dependency_when_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    """Enabling OpenTelemetry without ``opentelemetry-api`` installed raises ``MissingDependencyError``."""
    monkeypatch.setitem(sys.modules, "opentelemetry.trace", None)
    reset_dependency_cache()
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            TelemetryPlugin(emit_otel=True)
        assert exc_info.value.install_package == "opentelemetry-api"
    finally:
        monkeypatch.undo()
        reset_dependency_cache()


def _collect_otel_metrics(reader: Any) -> dict[str, list[Any]]:
    """Extract exported OpenTelemetry metric data points keyed by instrument name."""
    data = reader.get_metrics_data()
    if data is None:
        return {}
    by_name: dict[str, list[Any]] = {}
    for resource_metrics in data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                by_name.setdefault(metric.name, []).extend(metric.data.data_points)
    return by_name


def test_telemetry_plugin_otel_emits_correlated_server_spans_child_spans_and_metrics() -> None:
    """``TelemetryPlugin`` correlates OTel spans, child spans, ``traceparent``, ``SpanExporter``, and HTTP metrics."""
    otel_trace = pytest.importorskip("opentelemetry.trace")
    sdk_metrics = pytest.importorskip("opentelemetry.sdk.metrics")
    sdk_metrics_export = pytest.importorskip("opentelemetry.sdk.metrics.export")
    sdk_trace = pytest.importorskip("opentelemetry.sdk.trace")
    sdk_trace_export = pytest.importorskip("opentelemetry.sdk.trace.export")
    sdk_trace_in_mem = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")

    span_sink = sdk_trace_in_mem.InMemorySpanExporter()
    tracer_provider = sdk_trace.TracerProvider()
    tracer_provider.add_span_processor(sdk_trace_export.SimpleSpanProcessor(span_sink))
    metric_reader = sdk_metrics_export.InMemoryMetricReader()
    meter_provider = sdk_metrics.MeterProvider(metric_readers=[metric_reader])

    clock = _ManualClock()
    plugin = TelemetryPlugin(
        TelemetryConfig(service_name="orders-api", span_capacity=8),
        clock_ns=clock,
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
    )
    app = Vertebra(plugins=[plugin])
    observed_in_handler: dict[str, str] = {}

    @app.get("/items/{item_id}")
    def get_item(item_id: str, trace_ctx: TypeDependency[TraceContext]) -> dict[str, str]:
        current_otel = otel_trace.get_current_span().get_span_context()
        observed_in_handler["trace_id"] = f"{current_otel.trace_id:032x}"
        observed_in_handler["span_id"] = f"{current_otel.span_id:016x}"
        observed_in_handler["di_trace_id"] = trace_ctx.trace_id
        observed_in_handler["di_span_id"] = trace_ctx.span_id
        app_tracer = tracer_provider.get_tracer("orders.handler")
        with app_tracer.start_as_current_span("db.fetch_item"):
            clock.advance(150_000_000)
        return {"item_id": item_id}

    started_ns = clock.now_ns
    request = _route_request(
        "GET",
        "/items/42",
        template="/items/{item_id}",
        path_params={"item_id": "42"},
        headers=[("traceparent", _INBOUND_TRACEPARENT)],
    )
    response = _serve(app, request)

    assert response.status == 200
    assert not otel_trace.get_current_span().get_span_context().is_valid

    native_spans = plugin.span_exporter.drain_spans()
    assert len(native_spans) == 1
    native_span = native_spans[0]
    assert native_span.name == "GET /items/{item_id}"
    assert native_span.trace_id == _INBOUND_TRACE_ID
    assert native_span.parent_span_id == _INBOUND_SPAN_ID
    assert native_span.attributes == {
        "service.name": "orders-api",
        "http.method": "GET",
        "http.target": "/items/42",
        "http.status_code": 200,
        "http.route": "/items/{item_id}",
    }

    otel_spans = span_sink.get_finished_spans()
    assert [span.name for span in otel_spans] == ["db.fetch_item", "GET /items/{item_id}"]
    child_span, server_span = otel_spans
    assert server_span.kind == otel_trace.SpanKind.SERVER
    assert f"{server_span.context.trace_id:032x}" == native_span.trace_id
    assert f"{server_span.context.span_id:016x}" == native_span.span_id
    assert server_span.parent is not None
    assert f"{server_span.parent.span_id:016x}" == _INBOUND_SPAN_ID
    assert server_span.start_time == started_ns
    assert server_span.end_time == started_ns + 150_000_000
    assert dict(server_span.attributes) == {
        "http.request.method": "GET",
        "http.response.status_code": 200,
        "url.path": "/items/42",
        "http.route": "/items/{item_id}",
    }
    assert server_span.status.status_code == otel_trace.StatusCode.UNSET

    assert child_span.parent is not None
    assert child_span.parent.span_id == server_span.context.span_id
    assert child_span.context.trace_id == server_span.context.trace_id
    assert observed_in_handler == {
        "trace_id": native_span.trace_id,
        "span_id": native_span.span_id,
        "di_trace_id": native_span.trace_id,
        "di_span_id": native_span.span_id,
    }
    assert _header_values(response, "traceparent") == [f"00-{native_span.trace_id}-{native_span.span_id}-01"]

    exported_metrics = _collect_otel_metrics(metric_reader)
    active_points = exported_metrics["http.server.active_requests"]
    assert len(active_points) == 1
    assert active_points[0].value == 0
    assert dict(active_points[0].attributes) == {"http.request.method": "GET"}

    duration_points = exported_metrics["http.server.request.duration"]
    assert len(duration_points) == 1
    assert duration_points[0].count == 1
    assert duration_points[0].sum == pytest.approx(0.15)
    assert dict(duration_points[0].attributes) == {
        "http.request.method": "GET",
        "http.response.status_code": 200,
        "http.route": "/items/{item_id}",
    }


@pytest.mark.parametrize(
    ("exc_factory", "expected_status", "expected_error_status", "expected_error_type"),
    [
        pytest.param(
            lambda: RuntimeError("database offline"),
            500,
            True,
            "RuntimeError",
            id="unhandled-500",
        ),
        pytest.param(
            lambda: HTTPException(status_code=404, detail="missing"),
            404,
            False,
            "HTTPException",
            id="http-404",
        ),
    ],
)
def test_telemetry_plugin_otel_records_exceptions_and_error_status_for_5xx(
    exc_factory: Callable[[], Exception],
    expected_status: int,
    expected_error_status: bool,
    expected_error_type: str,
) -> None:
    """Unhandled exceptions record OTel exception events and set ``StatusCode.ERROR`` only on 5xx responses."""
    otel_trace = pytest.importorskip("opentelemetry.trace")
    sdk_trace = pytest.importorskip("opentelemetry.sdk.trace")
    sdk_trace_export = pytest.importorskip("opentelemetry.sdk.trace.export")
    sdk_trace_in_mem = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")

    span_sink = sdk_trace_in_mem.InMemorySpanExporter()
    tracer_provider = sdk_trace.TracerProvider()
    tracer_provider.add_span_processor(sdk_trace_export.SimpleSpanProcessor(span_sink))

    plugin = TelemetryPlugin(TelemetryConfig(span_capacity=8), tracer_provider=tracer_provider)
    app = Vertebra(plugins=[plugin])

    @app.get("/boom")
    def boom() -> dict[str, str]:
        raise exc_factory()

    response = _serve(app, _route_request("GET", "/boom"))

    assert response.status == expected_status
    otel_spans = span_sink.get_finished_spans()
    assert len(otel_spans) == 1
    server_span = otel_spans[0]
    expected_code = otel_trace.StatusCode.ERROR if expected_error_status else otel_trace.StatusCode.UNSET
    assert server_span.status.status_code == expected_code
    assert server_span.attributes["error.type"] == expected_error_type
    assert [event.name for event in server_span.events] == ["exception"]


async def test_telemetry_plugin_otel_eviction_and_shutdown_end_spans_and_decrement_active_requests() -> None:
    """Eviction and shutdown end OTel spans and decrement ``http.server.active_requests`` before starting the next span."""
    sdk_metrics = pytest.importorskip("opentelemetry.sdk.metrics")
    sdk_metrics_export = pytest.importorskip("opentelemetry.sdk.metrics.export")
    sdk_trace = pytest.importorskip("opentelemetry.sdk.trace")
    sdk_trace_export = pytest.importorskip("opentelemetry.sdk.trace.export")
    sdk_trace_in_mem = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")

    span_sink = sdk_trace_in_mem.InMemorySpanExporter()
    tracer_provider = sdk_trace.TracerProvider()
    tracer_provider.add_span_processor(sdk_trace_export.SimpleSpanProcessor(span_sink))
    metric_reader = sdk_metrics_export.InMemoryMetricReader()
    meter_provider = sdk_metrics.MeterProvider(metric_readers=[metric_reader])

    clock = _ManualClock()
    eviction_snapshots: list[tuple[int, int, int]] = []

    def on_evicted(_key: int, span: OpenSpanInfo) -> None:
        metrics_now = _collect_otel_metrics(metric_reader)
        active_val = metrics_now["http.server.active_requests"][0].value
        eviction_snapshots.append((span.request_id, len(span_sink.get_finished_spans()), active_val))

    plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=8, open_span_capacity=1),
        clock_ns=clock,
        on_open_span_evicted=on_evicted,
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
    )
    app = Vertebra(plugins=[plugin])

    @app.get("/sse")
    def sse() -> bytes:
        return b"event"

    req1 = _route_request("GET", "/sse", request_id=301)
    assert _materialize(app, req1).status == 200
    assert len(span_sink.get_finished_spans()) == 0
    assert _collect_otel_metrics(metric_reader)["http.server.active_requests"][0].value == 1

    clock.advance(5_000)
    evict_time = clock.now_ns
    req2 = _route_request("GET", "/sse", request_id=302)
    assert _materialize(app, req2).status == 200

    assert eviction_snapshots == [(301, 1, 0)]
    assert _collect_otel_metrics(metric_reader)["http.server.active_requests"][0].value == 1
    assert span_sink.get_finished_spans()[0].end_time == evict_time
    assert span_sink.get_finished_spans()[0].attributes.get("vertebra.span.evicted") is True

    clock.advance(3_000)
    shutdown_time = clock.now_ns
    await app.shutdown()

    assert eviction_snapshots == [(301, 1, 0), (302, 2, 0)]
    assert _collect_otel_metrics(metric_reader)["http.server.active_requests"][0].value == 0
    assert span_sink.get_finished_spans()[1].end_time == shutdown_time
    assert span_sink.get_finished_spans()[1].attributes.get("vertebra.span.evicted") is True


def test_telemetry_plugin_otel_skips_proxy_tracer_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    """Placeholder ``ProxyTracerProvider`` is skipped without failing native span recording or propagation."""
    otel_trace = pytest.importorskip("opentelemetry.trace")
    monkeypatch.setattr(otel_trace, "_TRACER_PROVIDER", None, raising=False)

    plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=8, emit_otel=True),
        tracer_provider=otel_trace.ProxyTracerProvider(),
    )
    assert plugin._otel is not None
    assert plugin._otel.provider_ready() is False

    app = Vertebra(plugins=[plugin])

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    response = _serve(app, _route_request("GET", "/health"))
    assert response.status == 200
    spans = plugin.span_exporter.drain_spans()
    assert len(spans) == 1
    assert _header_values(response, "traceparent") == [f"00-{spans[0].trace_id}-{spans[0].span_id}-01"]


async def test_telemetry_plugin_streaming_direct_submit_closes_span_and_active_requests() -> None:
    """Verify streaming direct-submit responses close open spans and decrement active_requests without eviction."""
    sdk_metrics = pytest.importorskip("opentelemetry.sdk.metrics")
    sdk_metrics_export = pytest.importorskip("opentelemetry.sdk.metrics.export")
    sdk_trace = pytest.importorskip("opentelemetry.sdk.trace")
    sdk_trace_export = pytest.importorskip("opentelemetry.sdk.trace.export")
    sdk_trace_in_mem = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")

    span_sink = sdk_trace_in_mem.InMemorySpanExporter()
    tracer_provider = sdk_trace.TracerProvider()
    tracer_provider.add_span_processor(sdk_trace_export.SimpleSpanProcessor(span_sink))
    metric_reader = sdk_metrics_export.InMemoryMetricReader()
    meter_provider = sdk_metrics.MeterProvider(metric_readers=[metric_reader])

    evictions: list[int] = []
    plugin = TelemetryPlugin(
        TelemetryConfig(span_capacity=16, open_span_capacity=4),
        on_open_span_evicted=lambda _k, info: evictions.append(info.request_id),
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
    )
    app = Vertebra(plugins=[plugin])

    @app.get("/stream-sync")
    def stream_sync() -> tuple[int, list[tuple[str, str]], bytes]:
        return (201, [("content-type", "text/plain")], b"sync-tuple")

    @app.get("/stream-async")
    async def stream_async() -> AsyncIterator[bytes]:
        async def _gen() -> AsyncIterator[bytes]:
            yield b"a"
            yield b"b"

        return _gen()

    compiled = {hid: compile_handler_spec(handler) for hid, handler in app._handlers.items()}
    submitted: list[Any] = []
    stream_frames: list[Any] = []

    req_sync = _route_request("GET", "/stream-sync", request_id=401)
    with NativeSink() as sink:
        dispatch_batch(partition_batch([req_sync], compiled, []), [])
        assert len(sink.raw_responses) == 1
        resp_id, resp_status, resp_headers, resp_body = sink.raw_responses[0]
        assert (resp_id, resp_status, resp_body) == (401, 201, b"sync-tuple")
        sync_hdr_map = {k.lower(): v for k, v in resp_headers}
        assert sync_hdr_map["content-type"] == "text/plain"
        assert "traceparent" in sync_hdr_map
    assert evictions == []
    assert len(plugin._open_spans) == 0
    assert _collect_otel_metrics(metric_reader)["http.server.active_requests"][0].value == 0

    req_async = _route_request("GET", "/stream-async", request_id=402)
    spec_async = compiled[req_async.handler_id]
    coro = spec_async.invoker(req_async)

    await _await_async_item(
        coro,
        req_async.request_id,
        req_async,
        submitted.append,
        None,
        spec_async.status_code,
        stream_submitter=lambda *args: stream_frames.append(args),
        exception_context=spec_async.exception_context,
    )

    assert evictions == []
    assert len(plugin._open_spans) == 0
    assert _collect_otel_metrics(metric_reader)["http.server.active_requests"][0].value == 0
    finished = span_sink.get_finished_spans()
    assert len(finished) == 2
    assert finished[0].attributes.get("vertebra.span.evicted") is None
    assert finished[1].attributes.get("vertebra.span.evicted") is None


@pytest.mark.parametrize(
    ("path", "expected_status"),
    [
        pytest.param("/tuple", 201, id="tuple"),
        pytest.param("/sync-stream", 200, id="sync-stream"),
        pytest.param("/async-stream", 200, id="async-stream"),
        pytest.param("/arrow", 200, id="arrow"),
        pytest.param("/storage-sync", 200, id="storage-sync"),
        pytest.param("/storage-async", 200, id="storage-async"),
    ],
)
async def test_telemetry_plugin_records_spans_and_traceparent_on_all_special_returns(
    path: str,
    expected_status: int,
) -> None:
    """TelemetryPlugin propagates traceparent and closes spans cleanly on tuple, stream, Arrow, and storage returns."""
    plugin = TelemetryPlugin(TelemetryConfig(service_name="special-telemetry", span_capacity=32))
    sync_store = SyncObjectStore("memory://")
    sync_store.put("item.txt", b"hello-sync")
    async_store = AsyncObjectStore("memory://")
    await async_store.put("item.txt", b"hello-async")

    def tag_header(response: NativeResponse, _request: NativeRequest) -> NativeResponse:
        response.append_header("x-hook-applied", "1")
        return response

    app = Vertebra(plugins=[plugin], before_send=[tag_header])

    @app.get("/tuple")
    def tuple_route() -> tuple[int, list[tuple[str, str]], bytes]:
        return (201, [("content-type", "text/plain")], b"ok")

    @app.get("/sync-stream")
    def sync_stream_route() -> Iterator[bytes]:
        yield b"part-1"
        yield b"part-2"

    @app.get("/async-stream")
    async def async_stream_route() -> AsyncIterator[bytes]:
        yield b"chunk-1"
        yield b"chunk-2"

    @app.get("/arrow")
    def arrow_route() -> ArrowCursor:
        table = pa.table({"x": [1, 2]})
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        return ArrowCursor(bytes(sink.getvalue()), columns=("x",), used_shm=False, row_count=2)

    @app.get("/storage-sync")
    def storage_sync_route() -> StreamingStorageResponse:
        return StreamingStorageResponse(store=sync_store, key="item.txt", content_type="text/plain")

    @app.get("/storage-async")
    async def storage_async_route() -> StreamingStorageResponse:
        return StreamingStorageResponse(store=async_store, key="item.txt", content_type="text/plain")

    async with AsyncTestClient(app) as client:
        resp = await client.get(path)
        assert resp.status_code == expected_status
        assert resp.headers.get("x-hook-applied") == "1"
        assert "traceparent" in resp.headers

    assert len(plugin._open_spans) == 0
    spans = plugin.span_exporter.drain_spans()
    assert len(spans) == 1
    assert spans[0].status_code == expected_status
    assert spans[0].attributes["http.status_code"] == expected_status


async def test_telemetry_plugin_closes_span_with_500_when_stream_errors_after_headers() -> None:
    """When an async stream raises after headers flush, TelemetryPlugin closes the span as 500 with zero leaks."""
    plugin = TelemetryPlugin(TelemetryConfig(service_name="stream-err", span_capacity=16))
    app = Vertebra(plugins=[plugin])

    @app.get("/broken-stream")
    async def broken_stream() -> AsyncIterator[bytes]:
        async def _gen() -> AsyncIterator[bytes]:
            yield b"first"
            msg = "mid-stream failure"
            raise RuntimeError(msg)

        return _gen()

    compiled = {hid: compile_handler_spec(handler) for hid, handler in app._handlers.items()}
    req = _route_request("GET", "/broken-stream", request_id=909)
    spec = compiled[req.handler_id]
    frames: list[Any] = []
    submitted: list[Any] = []
    await _await_async_item(
        spec.invoker(req),
        req.request_id,
        req,
        submitted.append,
        None,
        spec.status_code,
        stream_submitter=lambda *args: frames.append(args),
        exception_context=spec.exception_context,
    )
    assert any(f[2] & STREAM_FLAG_HEADERS_SENT for f in frames)
    assert len(plugin._open_spans) == 0
    spans = plugin.span_exporter.drain_spans()
    assert len(spans) == 1
    assert spans[0].status_code == 500


def test_sync_test_client_applies_before_send_and_telemetry_on_special_returns() -> None:
    """SyncTestClient propagates traceparent and user before_send headers on sync generators and tuples."""
    plugin = TelemetryPlugin(TelemetryConfig(service_name="sync-special", span_capacity=16))

    def tag_header(response: NativeResponse, _request: NativeRequest) -> NativeResponse:
        response.append_header("x-sync-hook", "yes")
        return response

    app = Vertebra(plugins=[plugin], before_send=[tag_header])

    @app.get("/gen")
    def sync_gen() -> Iterator[bytes]:
        yield b"alpha"
        yield b"beta"

    @app.get("/tup")
    def sync_tup() -> tuple[int, list[tuple[str, str]], bytes]:
        return (201, [("content-type", "text/plain")], b"done")

    with SyncTestClient(app) as client:
        r_gen = client.get("/gen")
        r_tup = client.get("/tup")
        assert r_gen.status_code == 200
        assert r_gen.content == b"alphabeta"
        assert r_gen.headers.get("x-sync-hook") == "yes"
        assert "traceparent" in r_gen.headers
        assert r_tup.status_code == 201
        assert r_tup.headers.get("x-sync-hook") == "yes"
        assert "traceparent" in r_tup.headers

    assert len(plugin._open_spans) == 0
    spans = plugin.span_exporter.drain_spans()
    assert [s.status_code for s in spans] == [200, 201]


@pytest.mark.parametrize("mode", ["stream-ok", "stream-error", "middleware-replaced"])
async def test_telemetry_plugin_streaming_through_middleware_lifecycle(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """Streaming through middleware keeps TelemetryPlugin spans open until stream completion, error, or replacement."""
    frames: list[tuple[int, int, int, Any, bytes]] = []
    submitted: list[NativeResponse] = []
    monkeypatch.setattr(
        streaming_mod,
        "submit_stream_frame",
        lambda req_id, status, flags, headers, body: frames.append((req_id, status, flags, headers, body)),
    )

    plugin = TelemetryPlugin(TelemetryConfig(service_name="mw-stream-telemetry", span_capacity=16))
    hook_calls = 0

    def header_hook(response: NativeResponse, _request: NativeRequest) -> NativeResponse:
        nonlocal hook_calls
        hook_calls += 1
        response.append_header("x-hook-applied", "1")
        return response

    app = Vertebra(plugins=[plugin], before_send=[header_hook])
    observed_open_spans_while_yielding: list[int] = []
    stream_closed = False

    class _TrackedStream:
        def __init__(self) -> None:
            self._step = 0

        def __aiter__(self) -> "_TrackedStream":
            return self

        async def __anext__(self) -> bytes:
            observed_open_spans_while_yielding.append(len(plugin._open_spans))
            if self._step == 0:
                self._step = 1
                return b"chunk-1"
            if mode == "stream-error":
                msg = "mid-stream boom"
                raise RuntimeError(msg)
            if self._step == 1:
                self._step = 2
                return b"chunk-2"
            raise StopAsyncIteration

        async def aclose(self) -> None:
            nonlocal stream_closed
            stream_closed = True

    @app.get("/stream")
    async def stream_route() -> Any:
        return (200, [("content-type", "text/plain")], _TrackedStream())

    compiled = compile_handler_table(app._handlers)

    async def mw_outer(request: NativeRequest, call_next: NextHandler) -> NativeResponse:
        resp = await call_next(request)
        if mode == "middleware-replaced":
            return NativeResponse(403, b"forbidden", [("content-type", "text/plain")], resp.request_id)
        resp.append_header("x-outer", "outer-ok")
        return resp

    telemetry_hook = plugin._make_before_send_hook()
    base_ctx = ExceptionDispatchContext(before_send=(header_hook, telemetry_hook))
    pipeline = _compile_worker_middleware_pipeline([mw_outer], compiled, base_ctx, None)
    req = _route_request("GET", "/stream", request_id=951)
    plugin._open_request_span(req)

    await _run_worker_middleware_request(pipeline, req, base_ctx, submitted.append)

    assert stream_closed is True
    assert hook_calls == 1
    assert len(plugin._open_spans) == 0
    spans = plugin.span_exporter.drain_spans()
    assert len(spans) == 1

    if mode == "middleware-replaced":
        assert frames == []
        assert observed_open_spans_while_yielding == []
        assert len(submitted) == 1
        assert submitted[0].status == 403
        assert bytes(submitted[0].body) == b"forbidden"
        assert spans[0].status_code == 403
        return

    assert submitted == []
    assert observed_open_spans_while_yielding
    assert all(count == 1 for count in observed_open_spans_while_yielding)
    assert frames[0][2] == (STREAM_FLAG_STREAMING | STREAM_FLAG_HEADERS_SENT)
    header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in (frames[0][3] or [])}
    assert header_map["x-hook-applied"] == "1"
    assert header_map["x-outer"] == "outer-ok"
    assert "traceparent" in header_map
    if mode == "stream-error":
        assert frames[-1][2] == (STREAM_FLAG_STREAMING | STREAM_FLAG_ERROR)
        assert spans[0].status_code == 500
        return
    assert frames[-1][2] == (STREAM_FLAG_STREAMING | STREAM_FLAG_FINAL)
    assert spans[0].status_code == 200


def test_telemetry_unindexed_route_does_not_leak_open_spans() -> None:
    """Finalizing an unindexed route pops its open span entry so capacity evictions stay at zero."""
    evictions: list[tuple[int, OpenSpanInfo]] = []
    capacity = 8
    plugin = TelemetryPlugin(
        TelemetryConfig(open_span_capacity=capacity, propagate_trace_headers=True),
        on_open_span_evicted=lambda key, info: evictions.append((key, info)),
    )
    hook: Any = plugin._make_before_send_hook()

    for idx in range(capacity + 10):
        req = _unrouted_request(f"/unindexed/{idx}", request_id=idx + 1)
        assert plugin._open_request_span(req) is True
        assert len(plugin._open_spans) == 1
        header_bytes = hook.on_direct_submit(req, 404)
        assert header_bytes is not None
        assert header_bytes.startswith(b"\x0btraceparent\x37\x00")
        assert len(plugin._open_spans) == 0

    assert evictions == []
    spans = plugin.span_exporter.drain_spans()
    assert len(spans) == capacity + 10


def test_telemetry_request_span_hook_direct_submit_matches_span_id_and_preserves_existing_header() -> None:
    """Unified on_direct_submit emits compact traceparent bytes matching the recorded span_id and preserves set_header_if_absent."""
    plugin = TelemetryPlugin(TelemetryConfig(propagate_trace_headers=True))
    app = Vertebra(plugins=[plugin])

    @app.get("/items")
    def items() -> dict[str, bool]:
        return {"ok": True}

    hook: Any = plugin._make_before_send_hook()
    req = _route_request("GET", "/items", request_id=101, headers=[("traceparent", _INBOUND_TRACEPARENT)])
    assert plugin._open_request_span(req) is True
    compact = hook.on_direct_submit(req, 200)
    assert compact is not None
    assert compact[:14] == b"\x0btraceparent\x37\x00"
    emitted_traceparent = compact[14:].decode("ascii")
    assert len(emitted_traceparent) == 55

    spans = plugin.span_exporter.drain_spans()
    assert len(spans) == 1
    assert emitted_traceparent == f"00-{spans[0].trace_id}-{spans[0].span_id}-01"
    assert spans[0].parent_span_id == _INBOUND_SPAN_ID
    assert len(plugin._open_spans) == 0

    custom_tp = f"00-{'c' * 32}-{'d' * 16}-01"
    req_buffered = _route_request("GET", "/items", request_id=102)
    assert plugin._open_request_span(req_buffered) is True
    resp = NativeResponse(200, b"ok", [("traceparent", custom_tp)], 102)
    hook(resp, req_buffered)
    header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in resp.headers}
    assert header_map["traceparent"] == custom_tp


@pytest.mark.parametrize(
    "traceparent",
    [
        "00-short-01",
        f"01-{'a' * 32}-{'b' * 16}-01-extra-vendor-suffix",
        f"01-{'a' * 32}-{'b' * 16}-01-{'x' * 260}",
    ],
    ids=["shorter-than-55", "longer-than-55", "multi-byte-length"],
)
def test_telemetry_direct_submit_encodes_non_55_byte_traceparent_length(
    monkeypatch: pytest.MonkeyPatch,
    traceparent: str,
) -> None:
    """Unified on_direct_submit encodes a 2-byte little-endian length for non-55-byte traceparent values."""
    plugin = TelemetryPlugin(TelemetryConfig(propagate_trace_headers=True))
    app = Vertebra(plugins=[plugin])

    @app.get("/items")
    def items() -> dict[str, bool]:
        return {"ok": True}

    monkeypatch.setattr(TraceContext, "format", lambda _self: traceparent)
    hook: Any = plugin._make_before_send_hook()
    req = _route_request("GET", "/items", request_id=205)
    assert plugin._open_request_span(req) is True
    compact = hook.on_direct_submit(req, 200)
    encoded = traceparent.encode("ascii")
    assert compact == b"\x0btraceparent" + len(encoded).to_bytes(2, "little") + encoded
