"""Response submission preserves serializers, hook order, and request identity."""

from collections.abc import AsyncIterator, Buffer, Iterator
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import msgspec
import pyarrow as pa
import pytest

from vertebra import _vertebra as native
from vertebra._vertebra import STREAM_FLAG_ERROR, STREAM_FLAG_HEADERS_SENT, Request, Response
from vertebra._vertebra._testing import TestResponseSink as _ResponseSink
from vertebra.db.arrow import ArrowCursor
from vertebra.framework import Vertebra
from vertebra.framework.telemetry import TelemetryConfig, TelemetryPlugin
from vertebra.server import responses
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext, mark_observation_before_send
from vertebra.server.responses import coercion as response_coercion
from vertebra.server.responses import media as response_media
from vertebra.server.responses.streaming import PendingStream
from vertebra.server.routing.paths import make_handler_id
from vertebra.storage import AsyncObjectStore, SyncObjectStore
from vertebra.storage.streaming import StreamingStorageResponse
from vertebra.utils.serializers import encode_json_bytes


@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize("container", [list, dict])
def test_json_containers_keep_serializer_and_completion(native: bool, container: type[Any]) -> None:
    values = [Decimal("1.20"), Path("file"), {1}, UUID(int=0), datetime(2026, 1, 1)]
    payload = values if container is list else {"items": values}
    events: list[Any] = []

    def submit_raw(request_id: int, status: int, body: bytes, headers: bytes) -> None:
        assert headers == response_media.JSON_CONTENT_TYPE_COMPACT
        events.append((request_id, status, body))

    def submit(response: Response) -> None:
        events.append((response.request_id, response.status, bytes(response.body)))

    response_coercion.submit_coerced(
        payload, 11, submit, submit_raw if native else None, status_code=201, on_complete=lambda: events.append("done")
    )
    assert events == [(11, 201, encode_json_bytes(payload)), "done"]


@pytest.mark.parametrize("hook", [False, True])
async def test_async_json_container_encoders_and_hooks(hook: bool) -> None:
    class Item:
        pass

    async def result() -> list[Item]:
        return [Item()]

    async def before_send(response: Response, request: Any) -> Response:
        assert request.request_id == 5
        return Response(202, bytes(response.body), None, request.request_id)

    ctx = ExceptionDispatchContext(before_send=(before_send,) if hook else (), type_encoders={Item: lambda _: "item"})
    submitted: list[Response] = []
    raw: list[Any] = []
    await response_coercion.await_async_item(
        result(), 5, None, submitted.append, lambda *args: raw.append(args), exception_context=ctx
    )
    if hook:
        assert not raw
        assert [(item.status, bytes(item.body)) for item in submitted] == [(202, b'["item"]')]
    else:
        assert not submitted
        assert raw == [(5, 200, b'["item"]', response_media.JSON_CONTENT_TYPE_COMPACT)]


async def test_async_custom_content_type_preserves_route_encoder() -> None:
    async def result() -> dict[str, int]:
        return {"n": 1}

    submitted: list[Response] = []
    content = response_media.build_response_content_type("application/custom", lambda value, _: bytes([value["n"]]))
    await response_coercion.await_async_item(result(), 7, None, submitted.append, None, content_type=content)
    assert bytes(submitted[0].body) == b"\x01"
    assert dict(submitted[0].headers)[b"content-type"] == b"application/custom"


def test_return_kind_memo_bounds_dynamic_types_and_preserves_subclasses(monkeypatch: pytest.MonkeyPatch) -> None:
    class CustomMeta(type):
        def __hash__(cls) -> int:
            msg = "response classification invoked a user-defined metaclass hash"
            raise AssertionError(msg)

        def __eq__(cls, other: object) -> bool:
            msg = "response classification invoked a user-defined metaclass eq"
            raise AssertionError(msg)

    class Custom(dict[str, int], metaclass=CustomMeta):
        pass

    class PayloadStruct(msgspec.Struct):
        value: int

    for index in range(600):
        assert (
            response_coercion._classify_return_type(type(f"Reply{index}", (dict,), {}))
            == response_coercion._RETURN_KIND_OTHER
        )
    assert len(responses.coercion._RETURN_KIND_CACHE) <= 512
    assert response_coercion._classify_return_type(Custom) == response_coercion._RETURN_KIND_OTHER
    assert response_coercion._classify_return_type(dict) == response_coercion._RETURN_KIND_PLAIN_JSON

    compute_calls = 0
    orig_compute = responses.coercion._compute_return_kind

    def counting_compute(raw_type: type[Any]) -> int:
        nonlocal compute_calls
        compute_calls += 1
        return orig_compute(raw_type)

    responses.coercion._RETURN_KIND_CACHE.clear()
    monkeypatch.setattr(responses.coercion, "_compute_return_kind", counting_compute)
    assert response_coercion._classify_return_type(PayloadStruct) == response_coercion._RETURN_KIND_OTHER
    assert response_coercion._classify_return_type(PayloadStruct) == response_coercion._RETURN_KIND_OTHER
    assert compute_calls == 1
    assert response_coercion._classify_return_type(Custom) == response_coercion._RETURN_KIND_OTHER
    assert compute_calls == 2


async def test_await_async_item_observation_before_send_skips_materialize_and_preserves_response_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Observation-only before_send skips _materialize_response on plain returns and calls hook(resp, req) on Response."""
    plugin = TelemetryPlugin(TelemetryConfig(service_name="obs-async", span_capacity=16))
    app = Vertebra(plugins=[plugin])

    @app.get("/plain")
    async def plain_route() -> dict[str, str]:
        return {"ok": "yes"}

    @app.get("/explicit")
    async def explicit_route() -> Response:
        return Response(200, b"explicit", [("traceparent", "00-11111111111111111111111111111111-2222222222222222-01")])

    hook = plugin._make_before_send_hook()
    assert getattr(hook, "__vertebra_observation_only__", False) is True
    ctx = ExceptionDispatchContext(before_send=(mark_observation_before_send(hook, emits_headers=True),))

    def fail_materialize(*_args: Any, **_kwargs: Any) -> Response:
        msg = "_materialize_response must not run for plain observation-only async returns"
        raise AssertionError(msg)

    monkeypatch.setattr(responses.coercion, "materialize_response", fail_materialize)

    raw_submitted: list[tuple[Any, ...]] = []
    resp_submitted: list[Response] = []

    req_plain = Request.from_parts("GET", "/plain", request_id=701, handler_id=0)
    plugin._open_request_span(req_plain)
    await response_coercion.await_async_item(
        plain_route(),
        701,
        req_plain,
        resp_submitted.append,
        lambda *args: raw_submitted.append(args),
        status_code=200,
        exception_context=ctx,
    )
    assert len(raw_submitted) == 1
    assert resp_submitted == []
    assert raw_submitted[0][0] == 701
    assert raw_submitted[0][1] == 200
    assert b"traceparent" in raw_submitted[0][3]
    spans = plugin.span_exporter.drain_spans()
    assert len(spans) == 1
    assert spans[0].span_id.encode("ascii") in raw_submitted[0][3]

    req_explicit = Request.from_parts("GET", "/explicit", request_id=702, handler_id=0)
    plugin._open_request_span(req_explicit)
    await response_coercion.await_async_item(
        explicit_route(),
        702,
        req_explicit,
        resp_submitted.append,
        lambda *args: raw_submitted.append(args),
        status_code=200,
        exception_context=ctx,
    )
    assert len(resp_submitted) == 1
    hdrs = {k.lower(): v for k, v in resp_submitted[0].headers}
    assert hdrs[b"traceparent"] == b"00-11111111111111111111111111111111-2222222222222222-01"


@pytest.mark.parametrize(
    ("kind", "expected_status"),
    [
        pytest.param("sync-stream", 202, id="sync-stream"),
        pytest.param("async-stream", 202, id="async-stream"),
        pytest.param("tuple", 201, id="unary-tuple"),
        pytest.param("arrow", 200, id="arrow-cursor"),
        pytest.param("sync-storage", 200, id="sync-storage"),
        pytest.param("async-storage", 200, id="async-storage"),
    ],
)
async def test_before_send_and_telemetry_propagate_headers_on_special_returns(
    kind: str,
    expected_status: int,
) -> None:
    """Verify before_send header mutations and TelemetryPlugin traceparent apply to streams, tuples, Arrow, and storage."""
    plugin = TelemetryPlugin(TelemetryConfig(service_name="fastpath-test", span_capacity=16))
    app = Vertebra(plugins=[plugin])
    route_path = f"/special/{kind}"

    @app.get(route_path)
    def _route_stub() -> str:
        return "ok"

    telemetry_hook = plugin._make_before_send_hook()

    def mutate_header(response: Response, request: Request) -> Response:
        response.append_header("x-before-send", f"ran-{request.request_id}")
        return response

    ctx = ExceptionDispatchContext(before_send=(mutate_header, telemetry_hook))
    req = Request.from_parts(
        "GET",
        route_path,
        handler_id=make_handler_id("GET", route_path),
        request_id=701,
    )
    plugin._open_request_span(req)

    sync_store = SyncObjectStore("memory://")
    sync_store.put("blob.txt", b"stored-sync")
    async_store = AsyncObjectStore("memory://")
    await async_store.put("blob.txt", b"stored-async")

    async def _handler() -> Any:
        if kind == "sync-stream":
            chunks: Iterator[bytes] = iter([b"one-", b"two"])
            return (202, [("content-type", "text/plain")], chunks)
        if kind == "async-stream":

            async def _gen() -> AsyncIterator[bytes]:
                yield b"a-"
                yield b"b"

            return (202, [("content-type", "text/plain")], _gen())
        if kind == "tuple":
            return (201, [("x-origin", "tuple")], b"created")
        if kind == "arrow":
            table = pa.table({"id": [1, 2], "name": ["a", "b"]})
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, table.schema) as writer:
                writer.write_table(table)
            return ArrowCursor(bytes(sink.getvalue()), columns=("id", "name"), used_shm=False, row_count=2)
        if kind == "sync-storage":
            return StreamingStorageResponse(store=sync_store, key="blob.txt", content_type="text/plain")
        return StreamingStorageResponse(store=async_store, key="blob.txt", content_type="text/plain")

    submitted: list[Response] = []
    frames: list[tuple[int, int, int, Any, bytes]] = []
    await response_coercion.await_async_item(
        _handler(),
        req.request_id,
        req,
        submitted.append,
        None,
        status_code=200,
        stream_submitter=lambda *args: frames.append(args),
        exception_context=ctx,
    )

    if kind in {"sync-stream", "async-stream"}:
        header_frames = [f for f in frames if f[2] & STREAM_FLAG_HEADERS_SENT]
        assert len(header_frames) == 1
        frame_status = header_frames[0][1]
        header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in header_frames[0][3]}
        assert frame_status == expected_status
    else:
        assert len(submitted) == 1
        assert submitted[0].status == expected_status
        header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in submitted[0].headers}

    assert header_map.get("x-before-send") == "ran-701"
    assert "traceparent" in header_map
    assert len(plugin._open_spans) == 0
    spans = plugin.span_exporter.drain_spans()
    assert len(spans) == 1
    assert spans[0].status_code == expected_status


async def test_sync_streaming_iterable_with_async_before_send_invokes_on_direct_error() -> None:
    """An exception inside a sync streaming iterable paired with an async before_send hook notifies on_direct_error."""
    events: list[tuple[str, Any]] = []

    class _AsyncDirectHook:
        async def __call__(self, response: Response, _request: Request) -> Response:
            events.append(("call", response.status))
            return response

        async def on_direct_headers(self, response: Response, _request: Request) -> Response:
            events.append(("headers", response.status))
            response.append_header("x-async-direct", "1")
            return response

        def on_direct_error(self, request: Request, exc: BaseException) -> None:
            events.append(("error", (request.request_id, type(exc), str(exc))))

        async def on_direct_submit(self, request: Request, status_code: int) -> None:
            events.append(("submit", (request.request_id, status_code)))

    def _failing_sync_gen() -> Iterator[bytes]:
        yield b"chunk-1"
        msg = "sync stream exploded"
        raise RuntimeError(msg)

    async def _handler() -> tuple[int, list[tuple[str, str]], Iterator[bytes]]:
        return (200, [("content-type", "text/plain")], _failing_sync_gen())

    req = Request.from_parts("GET", "/sync-err", handler_id=make_handler_id("GET", "/sync-err"), request_id=702)
    ctx = ExceptionDispatchContext(before_send=(_AsyncDirectHook(),))
    submitted: list[Response] = []
    frames: list[tuple[int, int, int, Any, bytes]] = []

    await response_coercion.await_async_item(
        _handler(),
        req.request_id,
        req,
        submitted.append,
        None,
        status_code=200,
        stream_submitter=lambda *args: frames.append(args),
        exception_context=ctx,
    )

    assert submitted == []
    assert any(f[2] & STREAM_FLAG_ERROR for f in frames)
    header_map = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in (frames[0][3] or [])}
    assert header_map["x-async-direct"] == "1"
    assert events == [
        ("headers", 200),
        ("error", (702, RuntimeError, "sync stream exploded")),
        ("submit", (702, 500)),
    ]


@pytest.mark.parametrize("size", [0, 4095, 4096, 65537])
def test_response_ownership(size: int) -> None:
    body = b"x" * size
    mutable = bytearray(body)
    with _ResponseSink() as sink:
        bodies: tuple[Buffer, ...] = (
            body,
            mutable,
            memoryview(mutable),
            memoryview(mutable).toreadonly(),
            memoryview(b"!" + body)[1:],
        )
        native.submit_batch_raw([(index, 200, value) for index, value in enumerate(bodies)])
        mutable[:] = b"z" * size
    assert sink.raw_responses == [(i, 200, [], body) for i in range(len(bodies))]


@pytest.mark.parametrize(("path", "query"), [("/items", "page=1"), ("/café", "q=茶"), ("/", None)])
def test_request_views(path: str, query: str | None) -> None:
    request = native.Request.from_parts("GET", f"{path}?{query}" if query else path, headers=[("x-custom", "value")])
    assert request.path == path
    assert request.query == query
    assert not hasattr(request, "cached_headers")
    first = request.headers
    second = request.headers
    del request
    assert first["x-custom"] == second["X-CUSTOM"] == "value"


def test_pending_stream_uses_opaque_sentinel_direct_cm_and_lazy_background_tasks() -> None:
    """PendingStream stamps opaque nonce markers, avoids generator activate(), and lazily allocates tasks."""
    pending = PendingStream()
    assert pending._background_tasks is None
    assert pending.has_background_tasks is False
    pending.clear_background_tasks()
    assert pending._background_tasks is None

    assert pending.activate() is pending
    assert PendingStream.current() is None
    with pending.activate() as active:
        assert active is pending
        assert PendingStream.current() is pending
        resp = Response(status=200, body=b"", request_id=9)
        pending.mark(iter((b"chunk",)), resp)
        marker_vals = [val for name, val in resp.headers if name.lower() == b"x-vertebra-stream-sentinel"]
        assert len(marker_vals) == 1
        marker = marker_vals[0]
        assert marker != f"{id(resp):x}".encode("ascii")
        assert b"-" in marker
        assert pending.matches(resp) is True
    assert PendingStream.current() is None
    assert pending._background_tasks is None


def test_pending_stream_rejects_nested_reentry_without_corrupting_outer_token() -> None:
    """Nested re-entry on the same PendingStream fails loudly while preserving outer restoration and distinct nesting."""
    outer = PendingStream()
    inner = PendingStream()
    assert PendingStream.current() is None

    with outer.activate():
        assert PendingStream.current() is outer
        with pytest.raises(RuntimeError, match="already active"), outer.activate():
            pass
        assert PendingStream.current() is outer
        with inner.activate():
            assert PendingStream.current() is inner
        assert PendingStream.current() is outer

    assert PendingStream.current() is None
    with outer.activate():
        assert PendingStream.current() is outer
    assert PendingStream.current() is None
