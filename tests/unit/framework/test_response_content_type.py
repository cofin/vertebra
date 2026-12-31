"""Default response content types match Litestar for every handler return shape."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

import litestar
import msgspec
import pytest
from litestar.enums import MediaType
from litestar.testing import TestClient

import vertebra
from vertebra._vertebra import Request, Response, init_transport
from vertebra.framework.exceptions import UnrenderableMediaTypeError, create_exception_response
from vertebra.framework.openapi import OpenAPISpecBuilder
from vertebra.framework.params import RequestBody
from vertebra.server import responses
from vertebra.server import worker as worker_mod
from vertebra.server.dispatch import batch as _dispatch
from vertebra.server.dispatch import handlers as _handler_spec
from vertebra.server.dispatch.batch import dispatch_batch, partition_batch
from vertebra.server.dispatch.exceptions import ExceptionDispatchContext, handle_exception_sync
from vertebra.server.dispatch.handlers import compile_handler_table
from vertebra.server.loops import EventLoopPool
from vertebra.server.responses import ResponseContentType
from vertebra.server.responses.coercion import await_async_item
from vertebra.server.responses.media import _encode_content_type_header, media_type_content_type
from vertebra.server.worker import Worker
from vertebra.testing import SyncTestClient
from vertebra.utils.serializers import decode_json, decode_msgpack, encode_msgpack_bytes_with_encoders

if TYPE_CHECKING:
    from vertebra.framework.realtime.streams import StreamBody

_CSV = "text/csv; charset=utf-8"


def _handler(value: Any, annotation: Any, *, is_async: bool) -> Callable[[], Any]:
    """Build a zero-argument handler returning ``value`` with ``annotation`` as its return type."""
    if is_async:

        async def async_handler() -> Any:
            return value

        handler: Callable[[], Any] = async_handler
    else:

        def sync_handler() -> Any:
            return value

        handler = sync_handler
    handler.__annotations__ = {"return": annotation}
    return handler


_CASES = [
    pytest.param("hello", "hello", str, None, id="str"),
    pytest.param(b"hello", b"hello", bytes, None, id="bytes"),
    pytest.param({"a": "b"}, {"a": "b"}, dict[str, str], None, id="dict"),
    pytest.param("hello", "hello", str, MediaType.TEXT, id="explicit-text"),
    pytest.param("hello", "hello", str, MediaType.JSON, id="explicit-json"),
    pytest.param("<p>hi</p>", "<p>hi</p>", str, MediaType.HTML, id="explicit-html"),
    pytest.param(
        litestar.Response(content="a,b", media_type="text/csv"),
        Response(status=200, body=b"a,b", headers=[("content-type", _CSV)]),
        Response,
        None,
        id="handler-sets-content-type",
    ),
]


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(("litestar_value", "vertebra_value", "annotation", "media_type"), _CASES)
def test_default_content_type_matches_litestar(
    litestar_value: Any,
    vertebra_value: Any,
    annotation: Any,
    media_type: MediaType | None,
    is_async: bool,
) -> None:
    """The same handler sends the same ``content-type`` and body from Litestar and Vertebra."""
    litestar_annotation = litestar.Response if annotation is Response else annotation
    litestar_handler = litestar.get("/", media_type=media_type, sync_to_thread=None if is_async else False)(
        _handler(litestar_value, litestar_annotation, is_async=is_async)
    )
    vertebra_handler = vertebra.get("/", media_type=media_type)(_handler(vertebra_value, annotation, is_async=is_async))

    with TestClient(app=litestar.Litestar([litestar_handler])) as client:
        expected = client.get("/")
    with SyncTestClient(vertebra.Vertebra(route_handlers=[vertebra_handler])) as client:
        actual = client.get("/")

    assert actual.status_code == expected.status_code == 200
    assert actual.headers.get("content-type") == expected.headers.get("content-type")
    assert actual.content == expected.content


_ENCODING_CASES = [
    pytest.param({"a": 1}, dict[str, int], MediaType.TEXT, 500, id="dict-text"),
    pytest.param({"a": 1}, dict[str, int], MediaType.HTML, 500, id="dict-html"),
    pytest.param({"a": 1}, dict[str, int], "application/xml", 500, id="dict-unsupported"),
    pytest.param({"a": 1}, str, None, 500, id="dict-under-str-annotation"),
    pytest.param({"a": 1}, dict[str, int], "application/vnd.api+json", 200, id="dict-vendor-json"),
    pytest.param({"a": 1}, dict[str, int], MediaType.MESSAGEPACK, 200, id="dict-msgpack"),
    pytest.param("", str, MediaType.TEXT, 200, id="empty-str-text"),
    pytest.param({}, dict[str, int], MediaType.TEXT, 200, id="empty-dict-text"),
    pytest.param(None, None, MediaType.TEXT, 200, id="none-text"),
    pytest.param(b"\x00\x01", bytes, "application/octet-stream", 200, id="bytes-octet-stream"),
    pytest.param(b"\x00\x01", bytes, MediaType.MESSAGEPACK, 200, id="bytes-msgpack"),
    pytest.param(b"<p>", bytes, MediaType.HTML, 200, id="bytes-html"),
]


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(("value", "annotation", "media_type", "status_code"), _ENCODING_CASES)
def test_body_encoding_by_media_type_matches_litestar(
    value: Any,
    annotation: Any,
    media_type: str | None,
    status_code: int,
    is_async: bool,
) -> None:
    """The route media type selects the body encoding, and unsupported results answer 500, as in Litestar.

    Vertebra keeps ``application/json`` on HTML/XML 500 responses so JSON error bodies are never served
    as HTML or XML, while ``text/plain`` 500 responses carry ``text/plain; charset=utf-8``.
    """
    litestar_handler = litestar.get("/", media_type=media_type, sync_to_thread=None if is_async else False)(
        _handler(value, annotation, is_async=is_async)
    )
    vertebra_handler = vertebra.get("/", media_type=media_type)(_handler(value, annotation, is_async=is_async))

    with TestClient(app=litestar.Litestar([litestar_handler])) as client:
        expected = client.get("/")
    with SyncTestClient(vertebra.Vertebra(route_handlers=[vertebra_handler])) as client:
        actual = client.get("/")

    assert actual.status_code == expected.status_code == status_code
    assert actual.content == expected.content
    if status_code == 200:
        assert actual.headers.get("content-type") == expected.headers.get("content-type")
    if media_type == MediaType.MESSAGEPACK and not isinstance(value, bytes):
        assert msgspec.msgpack.decode(actual.content) == value


@pytest.mark.parametrize(
    ("value", "annotation", "expected_type"),
    [
        pytest.param(b"x", None, None, id="unannotated"),
        pytest.param(
            (200, {"content-type": "image/png"}, b"x"),
            tuple[int, dict[str, str], bytes],
            "image/png",
            id="tuple-header",
        ),
    ],
)
def test_handler_without_annotation_or_with_own_header_keeps_its_content_type(
    value: Any,
    annotation: Any,
    expected_type: str | None,
) -> None:
    """Unannotated handlers send no default and a handler-set ``content-type`` wins."""

    def handler() -> Any:
        return value

    handler.__annotations__ = {} if annotation is None else {"return": annotation}
    route_handler = vertebra.get("/")(handler)

    with SyncTestClient(vertebra.Vertebra(route_handlers=[route_handler])) as client:
        response = client.get("/")

    assert response.headers.get("content-type") == expected_type
    assert response.content == b"x"


@pytest.mark.parametrize(
    ("value", "annotation", "media_type", "expected_header", "expected_body"),
    [
        pytest.param("hi", str, None, b"\x0ccontent-type\x19\x00text/plain; charset=utf-8", b"hi", id="str"),
        pytest.param(b"hi", bytes, None, b"\x0ccontent-type\x19\x00text/plain; charset=utf-8", b"hi", id="bytes"),
        pytest.param("a", Literal["a"], None, b"\x0ccontent-type\x19\x00text/plain; charset=utf-8", b"a", id="literal"),
        pytest.param("a", Literal["a", 1], None, b"\x0ccontent-type\x10\x00application/json", b"a", id="literal-mixed"),
        pytest.param(
            "<b>",
            str,
            "text/html",
            b"\x0ccontent-type\x18\x00text/html; charset=utf-8",
            b"<b>",
            id="explicit-html",
        ),
        pytest.param(
            {"a": 1},
            dict[str, int],
            None,
            b"\x0ccontent-type\x10\x00application/json",
            b'{"a":1}',
            id="dict",
        ),
        pytest.param(
            {"a": 1},
            dict[str, int],
            "application/vnd.api+json",
            b"\x0ccontent-type\x18\x00application/vnd.api+json",
            b'{"a":1}',
            id="explicit-json-vendor",
        ),
        pytest.param(
            {"a": 1},
            dict[str, int],
            "application/x-msgpack",
            b"\x0ccontent-type\x15\x00application/x-msgpack",
            b"\x81\xa1a\x01",
            id="explicit-msgpack",
        ),
        pytest.param(
            {}, dict[str, int], "text/plain", b"\x0ccontent-type\x19\x00text/plain; charset=utf-8", b"", id="empty-text"
        ),
        pytest.param(b"hi", None, None, None, b"hi", id="unannotated"),
    ],
)
@pytest.mark.parametrize("via_worker", [False, True], ids=["dispatch-batch", "worker-native-batch"])
def test_worker_sync_dispatch_sends_route_content_type(
    monkeypatch: pytest.MonkeyPatch,
    via_worker: bool,
    value: Any,
    annotation: Any,
    media_type: str | None,
    expected_header: bytes | None,
    expected_body: bytes,
) -> None:
    """The worker's batched raw submit path carries the route ``content-type`` header."""
    submitted: list[tuple[Any, ...]] = []
    monkeypatch.setattr(_dispatch, "submit_batch_raw", submitted.extend)
    monkeypatch.setattr(worker_mod.runner, "submit_batch_raw", submitted.extend)

    def handler() -> Any:
        return value

    handler.__annotations__ = {} if annotation is None else {"return": annotation}
    route_handler = vertebra.get("/", media_type=media_type)(handler)
    app = vertebra.Vertebra(route_handlers=[route_handler])
    worker = Worker(app)
    compiled = compile_handler_table(app._handlers, exception_context=worker._exception_context)
    hid = next(iter(compiled))
    request = Request.from_parts("GET", "/", request_id=11, handler_id=hid, app=app)

    if via_worker:
        loop_pool = EventLoopPool(size=1, inline_single_loop=True)
        try:
            worker._process_native_batch([request], compiled, True, None, loop_pool, True)
        finally:
            loop_pool.stop()
    else:
        dispatch_batch(partition_batch([request], compiled, ()), ())

    expected = (11, 200, expected_body) if expected_header is None else (11, 200, expected_body, expected_header)
    assert [(*item[:2], bytes(item[2]), *item[3:]) for item in submitted] == [expected]


@pytest.mark.parametrize(
    ("value", "annotation", "media_type", "expected_type"),
    [
        pytest.param("hi", str, None, "text/plain; charset=utf-8", id="str"),
        pytest.param(b"hi", bytes, None, "text/plain; charset=utf-8", id="bytes"),
        pytest.param("a", Literal["a"], None, "text/plain; charset=utf-8", id="literal"),
        pytest.param("<b>hi</b>", str, MediaType.HTML, "text/html; charset=utf-8", id="html"),
        pytest.param(None, None, MediaType.TEXT, "text/plain; charset=utf-8", id="none-text"),
        pytest.param({"a": 1}, dict[str, int], None, "application/json", id="dict"),
        pytest.param({"a": 1}, dict[str, int], MediaType.MESSAGEPACK, "application/x-msgpack", id="msgpack"),
    ],
)
@pytest.mark.parametrize("via_worker", [False, True], ids=["dispatch-batch", "worker-native-batch"])
def test_worker_async_dispatch_returns_route_content_type(
    monkeypatch: pytest.MonkeyPatch,
    via_worker: bool,
    value: Any,
    annotation: Any,
    media_type: MediaType | None,
    expected_type: str,
) -> None:
    """Async handlers emit 6-tuples with raw_header/content_type and zero Python wrapper coroutine frames."""
    captured_items: list[tuple[Any, ...]] = []

    def drive(items: list[tuple[Any, ...]], *, loop_obj: Any = None) -> int:
        del loop_obj
        captured_items.extend(items)
        return len(items)

    monkeypatch.setattr(_dispatch, "drive_native_batch", drive)
    monkeypatch.setattr(worker_mod.runner, "drive_native_batch", drive)

    async def handler() -> Any:
        return value

    handler.__annotations__ = {} if annotation is None else {"return": annotation}
    route_handler = vertebra.get("/", media_type=media_type)(handler)
    app = vertebra.Vertebra(route_handlers=[route_handler])
    worker = Worker(app)
    compiled = compile_handler_table(app._handlers, exception_context=worker._exception_context)
    hid = next(iter(compiled))
    request = Request.from_parts("GET", "/", request_id=12, handler_id=hid, app=app)

    if via_worker:
        loop_pool = EventLoopPool(size=1, inline_single_loop=True)
        try:
            worker._process_native_batch([request], compiled, False, True, loop_pool, True)
        finally:
            loop_pool.stop()
    else:
        dispatch_batch(partition_batch([request], compiled, ()), ())

    assert len(captured_items) == 1
    assert len(captured_items[0]) == 6
    req_id, coro, status_code, driven_req, raw_header, content_type = captured_items[0]
    assert req_id == 12
    assert status_code == 200
    assert driven_req is request
    assert coro.__qualname__ == handler.__qualname__
    assert asyncio.run(coro) == value
    assert raw_header == _encode_content_type_header(expected_type)
    assert content_type == compiled[hid].content_type

    monkeypatch.undo()
    init_transport()
    fresh_req = Request.from_parts("GET", "/", request_id=120, handler_id=hid, app=app)
    if via_worker:
        loop_pool = EventLoopPool(size=1, inline_single_loop=True)
        try:
            worker._process_native_batch([fresh_req], compiled, False, True, loop_pool, True)
        finally:
            loop_pool.stop()
    else:
        dispatch_batch(partition_batch([fresh_req], compiled, ()), ())


@pytest.mark.parametrize("media_type", ["text/plain", "text/html", "application/xml"])
@pytest.mark.parametrize("via_worker", [False, True], ids=["dispatch-batch", "worker-native-batch"])
def test_worker_sync_dispatch_answers_500_for_unsupported_media_type(
    monkeypatch: pytest.MonkeyPatch,
    via_worker: bool,
    media_type: str,
) -> None:
    """A result the route media type cannot encode becomes a 500 on the batched raw submit path."""
    raw_items: list[tuple[Any, ...]] = []
    responses: list[Any] = []
    for module in (_dispatch, worker_mod.runner):
        monkeypatch.setattr(module, "submit_batch_raw", raw_items.extend)
        monkeypatch.setattr(module, "submit_response", responses.append)

    @vertebra.get("/", media_type=media_type)
    def handler() -> dict[str, int]:
        return {"a": 1}

    app = vertebra.Vertebra(route_handlers=[handler])
    worker = Worker(app)
    compiled = compile_handler_table(app._handlers, exception_context=worker._exception_context)
    hid = next(iter(compiled))
    request = Request.from_parts("GET", "/", request_id=13, handler_id=hid, app=app)

    if via_worker:
        loop_pool = EventLoopPool(size=1, inline_single_loop=True)
        try:
            worker._process_native_batch([request], compiled, True, None, loop_pool, True)
        finally:
            loop_pool.stop()
    else:
        dispatch_batch(partition_batch([request], compiled, ()), ())

    assert raw_items == []
    assert [(response.request_id, response.status) for response in responses] == [(13, 500)]
    expected_ct = "text/plain; charset=utf-8" if media_type == "text/plain" else "application/json"
    assert [(k.decode(), v.decode()) for k, v in responses[0].headers] == [("content-type", expected_ct)]


class _CustomId:
    """Custom non-native type used to verify MsgPack ``type_encoders`` dispatch."""

    def __init__(self, value: str) -> None:
        self.value = value

    def __str__(self) -> str:
        return f"cid:{self.value}"


class _SubCustomId(_CustomId):
    """Subclass used to verify MRO lookup in ``_MsgPackTypeEncodersHook``."""


class _UnmatchedValue:
    """Custom non-native type without a registered encoder."""


@dataclass
class _UnhashableEncoder:
    """Callable encoder with ``__hash__ = None`` to exercise one-shot encoder fallback."""

    def __call__(self, value: _CustomId) -> str:
        return f"unhashable:{value.value}"


def test_response_content_type_retains_cyclic_gc() -> None:
    """Verify ``ResponseContentType`` keeps cyclic GC enabled because it holds callable encoders."""
    assert ResponseContentType.__struct_config__.gc is True


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("scope", ["route", "app"], ids=["route-encoders", "app-encoders"])
def test_msgpack_route_honors_custom_type_encoders(is_async: bool, scope: str) -> None:
    """MsgPack routes honor route-level and app-level ``type_encoders`` via the thread-local pool."""
    encoders: dict[Any, Callable[[Any], Any]] = {_CustomId: str}
    payload = {"id": _CustomId("42"), "sub": _SubCustomId("99")}

    route_handler = vertebra.get(
        "/",
        media_type=MediaType.MESSAGEPACK,
        type_encoders=encoders if scope == "route" else None,
    )(_handler(payload, dict[str, Any], is_async=is_async))
    app = vertebra.Vertebra(
        route_handlers=[route_handler],
        type_encoders=encoders if scope == "app" else None,
    )

    with SyncTestClient(app) as client:
        response = client.get("/")

    assert response.status_code == 200
    assert response.headers.get("content-type") == "application/x-msgpack"
    assert decode_msgpack(response.content) == {"id": "cid:42", "sub": "cid:99"}


def test_encode_msgpack_bytes_with_encoders_unmatched_and_unhashable() -> None:
    """Unmatched types raise ``TypeError`` and unhashable encoder callables fall back cleanly."""
    encoders: dict[Any, Callable[[Any], Any]] = {_CustomId: str}
    encoded = encode_msgpack_bytes_with_encoders({"id": _CustomId("7")}, encoders)
    assert decode_msgpack(encoded) == {"id": "cid:7"}

    unhashable_encoded = encode_msgpack_bytes_with_encoders(
        {"id": _CustomId("8")},
        {_CustomId: _UnhashableEncoder()},
    )
    assert decode_msgpack(unhashable_encoded) == {"id": "unhashable:8"}

    with pytest.raises(TypeError, match="unsupported MessagePack value"):
        encode_msgpack_bytes_with_encoders({"bad": _UnmatchedValue()}, encoders)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
def test_msgpack_route_unmatched_type_returns_500(is_async: bool) -> None:
    """An unmatched custom type on a MsgPack route with ``type_encoders`` fails instead of falling back."""
    encoders: dict[Any, Callable[[Any], Any]] = {_CustomId: str}
    route_handler = vertebra.get("/", media_type=MediaType.MESSAGEPACK, type_encoders=encoders)(
        _handler({"bad": _UnmatchedValue()}, dict[str, Any], is_async=is_async)
    )

    with SyncTestClient(vertebra.Vertebra(route_handlers=[route_handler])) as client:
        response = client.get("/")

    assert response.status_code == 500
    assert decode_json(response.content) == {"status_code": 500, "detail": "Internal Server Error"}


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("media_type", "expected_content_type"),
    [
        pytest.param(MediaType.TEXT, "text/plain; charset=utf-8", id="text-plain"),
        pytest.param(MediaType.HTML, "application/json", id="text-html"),
        pytest.param("application/xml", "application/json", id="application-xml"),
    ],
)
def test_unrenderable_500_media_type_header(
    is_async: bool,
    media_type: str,
    expected_content_type: str,
) -> None:
    """Unrenderable dicts return JSON 500 errors labeled ``text/plain`` only for plain text, never HTML/XML."""
    route_handler = vertebra.get("/", media_type=media_type)(_handler({"a": 1}, dict[str, int], is_async=is_async))

    with SyncTestClient(vertebra.Vertebra(route_handlers=[route_handler])) as client:
        response = client.get("/")

    assert response.status_code == 500
    assert decode_json(response.content) == {"status_code": 500, "detail": "Internal Server Error"}
    assert response.headers.get("content-type") == expected_content_type


@pytest.mark.parametrize(
    ("response_content_type", "expected_content_type"),
    [
        pytest.param("text/plain; charset=utf-8", "text/plain; charset=utf-8", id="text-plain"),
        pytest.param("application/json", "application/json", id="application-json"),
        pytest.param("application/vnd.api+json", "application/vnd.api+json", id="vendor-json"),
        pytest.param("text/html; charset=utf-8", "application/json", id="text-html"),
        pytest.param("application/xml", "application/json", id="application-xml"),
    ],
)
def test_create_exception_response_unrenderable_media_type_allowlist(
    response_content_type: str,
    expected_content_type: str,
) -> None:
    """``create_exception_response`` only echoes text/plain and JSON content types on 500 errors."""
    exc = UnrenderableMediaTypeError("cannot render", response_content_type=response_content_type)
    response = create_exception_response(None, exc, debug=False)

    assert response.status == 500
    assert decode_json(response.body) == {"status_code": 500, "detail": "Internal Server Error"}
    assert [(k.decode(), v.decode()) for k, v in response.headers] == [("content-type", expected_content_type)]


@pytest.mark.parametrize(
    ("value", "media_type", "type_encoders", "expected_status", "expected_ct", "expected_body"),
    [
        pytest.param("hello", "text/plain", None, 200, "text/plain; charset=utf-8", b"hello", id="str-text"),
        pytest.param(b"raw", "text/plain", None, 200, "text/plain; charset=utf-8", b"raw", id="bytes-text"),
        pytest.param(None, "text/plain", None, 200, "text/plain; charset=utf-8", b"", id="none-text"),
        pytest.param(
            {"id": _CustomId("5")},
            "application/x-msgpack",
            {_CustomId: str},
            200,
            "application/x-msgpack",
            encode_msgpack_bytes_with_encoders({"id": _CustomId("5")}, {_CustomId: str}),
            id="msgpack-encoders",
        ),
        pytest.param(
            {"a": 1},
            "text/plain",
            None,
            500,
            "text/plain; charset=utf-8",
            b'{"status_code":500,"detail":"Internal Server Error"}',
            id="dict-text-500",
        ),
        pytest.param(
            {"a": 1},
            "text/html",
            None,
            500,
            "application/json",
            b'{"status_code":500,"detail":"Internal Server Error"}',
            id="dict-html-500",
        ),
    ],
)
async def test_await_async_item_applies_explicit_content_type(
    value: Any,
    media_type: str,
    type_encoders: dict[Any, Callable[[Any], Any]] | None,
    expected_status: int,
    expected_ct: str,
    expected_body: bytes,
) -> None:
    """``_await_async_item`` applies ``ResponseContentType`` and ``ctx.type_encoders`` identically to sync routes."""
    submitted: list[Response] = []

    async def coro() -> Any:
        return value

    req = Request.from_parts("GET", "/async-ct", request_id=77)
    ctx = ExceptionDispatchContext(type_encoders=type_encoders)
    await await_async_item(
        coro(),
        77,
        req,
        submitted.append,
        None,
        status_code=200,
        exception_context=ctx,
        content_type=media_type_content_type(media_type),
    )

    assert len(submitted) == 1
    response = submitted[0]
    assert response.request_id == 77
    assert response.status == expected_status
    assert [(k.decode(), v.decode()) for k, v in response.headers] == [("content-type", expected_ct)]
    assert bytes(response.body) == expected_body


@pytest.mark.parametrize("use_raw", [True, False], ids=["raw-submit", "response-submit"])
async def test_await_async_item_without_content_type_uses_ctx_type_encoders(use_raw: bool) -> None:
    """Without explicit ``content_type``, ``_await_async_item`` still encodes JSON using ``ctx.type_encoders``."""
    submitted: list[Response] = []
    raw_submitted: list[tuple[Any, ...]] = []

    async def coro() -> dict[str, _CustomId]:
        return {"id": _CustomId("12")}

    req = Request.from_parts("GET", "/async-json", request_id=78)
    ctx = ExceptionDispatchContext(type_encoders={_CustomId: str})
    await await_async_item(
        coro(),
        78,
        req,
        submitted.append,
        (lambda *args: raw_submitted.append(args)) if use_raw else None,
        status_code=200,
        exception_context=ctx,
    )

    if use_raw:
        assert submitted == []
        assert len(raw_submitted) == 1
        assert decode_json(raw_submitted[0][2]) == {"id": "cid:12"}
    else:
        assert raw_submitted == []
        assert len(submitted) == 1
        assert decode_json(submitted[0].body) == {"id": "cid:12"}


type _UnresolvedAlias = tuple[int, StreamBody]
type _TextAlias = str
type _BytesAlias = bytes
type _LiteralStrAlias = Literal["ok", "ready"]
type _JsonAlias = dict[str, int]
type _ResponseAlias = Response


def test_openapi_omits_unresolved_return_alias() -> None:
    """An opaque return alias leaves the successful response without a guessed schema."""
    handler = vertebra.get("/")(_handler({"a": 1}, _UnresolvedAlias, is_async=False))
    app = vertebra.Vertebra(route_handlers=[handler])
    operation = OpenAPISpecBuilder.from_app(app).build()["paths"]["/"]["get"]
    assert "content" not in operation["responses"]["200"]


def test_with_route_content_type_removed() -> None:
    """``_with_route_content_type`` async wrapper helper is deleted from ``_handler_spec``."""
    assert not hasattr(_handler_spec, "_with_route_content_type")
    assert hasattr(_handler_spec, "_attach_route_content_type")


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("value", "annotation", "expected_ct", "expected_body"),
    [
        pytest.param("a", Literal["a", "b"], "text/plain; charset=utf-8", b"a", id="literal-str"),
        pytest.param(b"a", Literal[b"a", b"b"], "text/plain; charset=utf-8", b"a", id="literal-bytes"),
        pytest.param("a", Literal["a", 1], "application/json", b"a", id="literal-mixed"),
        pytest.param(1, Literal[1, 2], "application/json", b"1", id="literal-int"),
        pytest.param({"a": 1}, _UnresolvedAlias, "application/json", b'{"a":1}', id="type-only-alias"),
        pytest.param("hi", _TextAlias, "text/plain; charset=utf-8", b"hi", id="type-alias-str"),
        pytest.param(b"hi", _BytesAlias, "text/plain; charset=utf-8", b"hi", id="type-alias-bytes"),
        pytest.param("ok", _LiteralStrAlias, "text/plain; charset=utf-8", b"ok", id="type-alias-literal"),
        pytest.param({"a": 1}, _JsonAlias, "application/json", b'{"a":1}', id="type-alias-dict"),
        pytest.param(
            Response(status=200, body=b"custom", headers=[("content-type", _CSV)]),
            _ResponseAlias,
            _CSV,
            b"custom",
            id="type-alias-response",
        ),
    ],
)
def test_literal_and_type_alias_content_type(
    is_async: bool,
    value: Any,
    annotation: Any,
    expected_ct: str,
    expected_body: bytes,
) -> None:
    """PEP 695 ``TypeAliasType`` and all-``str``/``bytes`` ``Literal`` return types infer Litestar v3 media types."""
    route_handler = vertebra.get("/")(_handler(value, annotation, is_async=is_async))
    with SyncTestClient(vertebra.Vertebra(route_handlers=[route_handler])) as client:
        response = client.get("/")

    assert response.status_code == 200
    assert response.headers.get("content-type") == expected_ct
    assert response.content == expected_body


@pytest.mark.parametrize("via_worker", [False, True], ids=["dispatch-batch", "worker-native-batch"])
@pytest.mark.parametrize(
    ("annotation", "media_type", "expected_ct"),
    [
        pytest.param(str, None, "text/plain; charset=utf-8", id="str-annotation"),
        pytest.param(dict[str, int], MediaType.TEXT, "text/plain; charset=utf-8", id="explicit-text"),
        pytest.param(dict[str, int], MediaType.HTML, "application/json", id="explicit-html"),
    ],
)
def test_worker_async_unrenderable_500_via_real_drive_native_batch(
    monkeypatch: pytest.MonkeyPatch,
    via_worker: bool,
    annotation: Any,
    media_type: MediaType | None,
    expected_ct: str,
) -> None:
    """Real Rust ``drive_native_batch`` turns unrenderable async returns into 500 with policy ``content-type``."""
    init_transport()
    captured: list[Response] = []
    real_handle = handle_exception_sync

    def spy_handle_exception_sync(*args: Any, **kwargs: Any) -> Any:
        resp = real_handle(*args, **kwargs)
        if isinstance(resp, Response):
            captured.append(resp)
        return resp

    monkeypatch.setattr(responses.coercion, "handle_exception_sync", spy_handle_exception_sync)

    async def handler() -> Any:
        return {"a": 1}

    handler.__annotations__ = {"return": annotation}
    route_handler = vertebra.get("/", media_type=media_type)(handler)
    app = vertebra.Vertebra(route_handlers=[route_handler])
    worker = Worker(app)
    compiled = compile_handler_table(app._handlers, exception_context=worker._exception_context)
    hid = next(iter(compiled))
    request = Request.from_parts("GET", "/", request_id=14, handler_id=hid, app=app)

    if via_worker:
        loop_pool = EventLoopPool(size=1, inline_single_loop=True)
        try:
            worker._process_native_batch([request], compiled, False, True, loop_pool, True)
        finally:
            loop_pool.stop()
    else:
        dispatch_batch(partition_batch([request], compiled, ()), ())

    assert len(captured) == 1
    assert captured[0].request_id == 14
    assert captured[0].status == 500
    assert [(k.decode(), v.decode()) for k, v in captured[0].headers] == [("content-type", expected_ct)]
    assert decode_json(captured[0].body) == {"status_code": 500, "detail": "Internal Server Error"}


@pytest.mark.parametrize("via_worker", [False, True], ids=["dispatch-batch", "worker-native-batch"])
def test_worker_async_msgpack_with_type_encoders_via_await_async_item(
    monkeypatch: pytest.MonkeyPatch,
    via_worker: bool,
) -> None:
    """Async MsgPack routes with ``type_encoders`` bypass ``drive_native_batch`` and encode via ``_await_async_item``."""
    submitted: list[Response] = []
    submitted_raw: list[tuple[int, int, bytes, bytes | None]] = []

    def forbid_drive(*_args: Any, **_kwargs: Any) -> int:
        msg = "type_encoders routes must not use drive_native_batch"
        raise AssertionError(msg)

    def capture_raw(req_id: int, status: int, body: bytes, headers: bytes | None = None) -> None:
        submitted_raw.append((req_id, status, body, headers))

    for module in (_dispatch, worker_mod.runner):
        monkeypatch.setattr(module, "drive_native_batch", forbid_drive)
        monkeypatch.setattr(module, "submit_response", submitted.append)
        monkeypatch.setattr(module, "submit_response_raw", capture_raw)

    @vertebra.get("/", media_type=MediaType.MESSAGEPACK, type_encoders={_CustomId: str})
    async def handler() -> dict[str, _CustomId]:
        return {"id": _CustomId("88")}

    app = vertebra.Vertebra(route_handlers=[handler])
    worker = Worker(app)
    compiled = compile_handler_table(app._handlers, exception_context=worker._exception_context)
    hid = next(iter(compiled))
    request = Request.from_parts("GET", "/", request_id=15, handler_id=hid, app=app)
    loop_pool = EventLoopPool(size=1, inline_single_loop=True)
    try:
        if via_worker:
            worker._process_native_batch([request], compiled, False, True, loop_pool, True)
        else:
            dispatch_batch(partition_batch([request], compiled, ()), (), loop_pool)
        loop_pool.primary_loop.run_until_complete(asyncio.sleep(0))
    finally:
        loop_pool.stop()

    assert len(submitted) == 0
    assert len(submitted_raw) == 1
    raw_req_id, raw_status, raw_body, raw_headers = submitted_raw[0]
    assert raw_req_id == 15
    assert raw_status == 200
    assert raw_headers == _encode_content_type_header("application/x-msgpack")
    assert decode_msgpack(raw_body) == {"id": "cid:88"}


@pytest.mark.parametrize(
    ("value", "annotation", "media_type", "expected_status", "expected_ct", "expected_body"),
    [
        pytest.param("hello", str, None, 200, "text/plain; charset=utf-8", b"hello", id="async-str"),
        pytest.param("<p>ok</p>", str, MediaType.HTML, 200, "text/html; charset=utf-8", b"<p>ok</p>", id="async-html"),
        pytest.param(None, None, MediaType.TEXT, 200, "text/plain; charset=utf-8", b"", id="async-none-text"),
        pytest.param(
            {"a": 1},
            str,
            None,
            500,
            "text/plain; charset=utf-8",
            b'{"status_code":500,"detail":"Internal Server Error"}',
            id="async-unrenderable-500",
        ),
    ],
)
def test_async_route_with_route_middleware_applies_content_type(
    value: Any,
    annotation: Any,
    media_type: MediaType | None,
    expected_status: int,
    expected_ct: str,
    expected_body: bytes,
) -> None:
    """Async handlers wrapped in route middleware still apply ``ResponseContentType`` headers and encoders."""

    async def route_tag(request: Request, call_next: Callable[[Request], Any]) -> Response:
        response: Response = await call_next(request)
        response.append_header("x-route-mw", "1")
        return response

    async def handler() -> Any:
        return value

    handler.__annotations__ = {} if annotation is None else {"return": annotation}
    route_handler = vertebra.get("/", media_type=media_type, middleware=[route_tag])(handler)

    with SyncTestClient(vertebra.Vertebra(route_handlers=[route_handler])) as client:
        response = client.get("/")

    assert response.status_code == expected_status
    assert response.headers.get("content-type") == expected_ct
    assert response.headers.get("x-route-mw") == "1"
    assert response.content == expected_body


@pytest.mark.parametrize("media_type", ["application/x-msgpack", "application/vnd.msgpack"])
def test_msgpack_media_types_encode_response_body(media_type: str) -> None:
    """Both ``application/x-msgpack`` and ``application/vnd.msgpack`` encode dict responses as MessagePack."""
    content_type = media_type_content_type(media_type)
    assert content_type.raw == media_type
    assert content_type.encoded_header == _encode_content_type_header(media_type)
    assert decode_msgpack(content_type.encode_body({"ok": True}, None)) == {"ok": True}

    @vertebra.get("/", media_type=media_type)
    def handler() -> dict[str, bool]:
        return {"ok": True}

    with SyncTestClient(vertebra.Vertebra(route_handlers=[handler])) as client:
        response = client.get("/")

    assert response.status_code == 200
    assert response.headers.get("content-type") == media_type
    assert decode_msgpack(response.content) == {"ok": True}


class _MsgPackItem(msgspec.Struct):
    name: str
    count: int


@pytest.mark.parametrize(
    "content_type",
    [
        "application/x-msgpack",
        "application/vnd.msgpack",
        "APPLICATION/VND.MSGPACK",
        "APPLICATION/X-MSGPACK",
    ],
)
def test_inbound_msgpack_media_types_decode_request_body(content_type: str) -> None:
    """Inbound requests with ``x-msgpack`` or ``vnd.msgpack`` (any case) decode via ``RequestBody``."""
    payload = _MsgPackItem(name="widget", count=3)

    @vertebra.post("/items")
    def create_item(data: RequestBody[_MsgPackItem]) -> dict[str, Any]:
        return {"name": data.name, "count": data.count}

    with SyncTestClient(vertebra.Vertebra(route_handlers=[create_item])) as client:
        response = client.post(
            "/items",
            content=msgspec.msgpack.encode(payload),
            headers={"content-type": content_type},
        )

    assert response.status_code == 200
    assert response.json() == {"name": "widget", "count": 3}
