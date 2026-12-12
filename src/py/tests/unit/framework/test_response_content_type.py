"""Default response content types match Litestar for every handler return shape."""

import asyncio
from collections.abc import Callable
from typing import Any, Literal

import litestar
import msgspec
import pytest
from litestar.enums import MediaType
from litestar.testing import TestClient

import vertebra
from vertebra._vertebra import Request, Response
from vertebra.server import _dispatch
from vertebra.server import worker as worker_mod
from vertebra.server._dispatch import dispatch_batch, partition_batch
from vertebra.server._handler_spec import compile_handler_table
from vertebra.server._loops import EventLoopPool
from vertebra.server.worker import Worker
from vertebra.testing import SyncTestClient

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
    pytest.param("a", "a", Literal["a", "b"], None, id="literal"),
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

    Litestar labels its JSON error body with the route media type; Vertebra labels it ``application/json``,
    so error responses compare status and body only.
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
        pytest.param("a", Literal["a"], None, b"\x0ccontent-type\x10\x00application/json", b"a", id="literal"),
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
    monkeypatch.setattr(worker_mod, "submit_batch_raw", submitted.extend)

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
    ("value", "annotation", "expected_type"),
    [
        pytest.param("hi", str, "text/plain; charset=utf-8", id="str"),
        pytest.param(b"hi", bytes, "text/plain; charset=utf-8", id="bytes"),
        pytest.param("a", Literal["a"], "application/json", id="literal"),
    ],
)
def test_worker_async_dispatch_returns_route_content_type(
    monkeypatch: pytest.MonkeyPatch,
    value: Any,
    annotation: Any,
    expected_type: str,
) -> None:
    """Async handlers hand the native coroutine driver a ``Response`` carrying the route ``content-type``."""
    driven: list[Any] = []

    def drive(items: list[tuple[Any, ...]], *, loop_obj: Any = None) -> int:
        del loop_obj
        driven.extend(asyncio.run(item[1]) for item in items)
        return len(items)

    monkeypatch.setattr(_dispatch, "drive_native_batch", drive)

    async def handler() -> Any:
        return value

    handler.__annotations__ = {"return": annotation}
    route_handler = vertebra.get("/")(handler)
    app = vertebra.Vertebra(route_handlers=[route_handler])
    compiled = compile_handler_table(app._handlers)
    hid = next(iter(compiled))
    request = Request.from_parts("GET", "/", request_id=12, handler_id=hid, app=app)

    dispatch_batch(partition_batch([request], compiled, ()), ())

    assert len(driven) == 1
    response = driven[0]
    assert isinstance(response, Response)
    assert response.request_id == 12
    assert [(k.decode(), v.decode()) for k, v in response.headers] == [("content-type", expected_type)]
    assert bytes(response.body) == (value if isinstance(value, bytes) else value.encode())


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
    for module in (_dispatch, worker_mod):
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
