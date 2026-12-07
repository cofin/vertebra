"""Unit tests for agent core JSON-RPC parsing, classification, and routing."""

import inspect
from typing import Any

import msgspec
import pytest

from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
)
from vertebra.agent.core.jsonrpc import (
    FRAME_KIND_BATCH_REQUEST,
    FRAME_KIND_NOTIFICATION,
    FRAME_KIND_RESPONSE,
    FRAME_KIND_SINGLE_REQUEST,
    INTERNAL_ERROR,
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    PARSE_ERROR,
    CallableShape,
    JSONRPCException,
    JSONRPCRequest,
    JSONRPCRouter,
    callable_shape,
    parse_request,
    truncate_method_name,
)
from vertebra.agent.core.schema import (
    SchemaDigestCache,
)
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes

_vertebra = import_optional("vertebra._vertebra")


@pytest.mark.anyio
async def test_jsonrpc_single_batch_and_notification_silence() -> None:
    """Test JSON-RPC single, batch, notification silence, and sensitive error masking."""
    router = JSONRPCRouter()

    router.register("ping", lambda: "pong")
    router.register("echo", lambda message: message)

    def failing_handler() -> None:
        msg = "secret://db_password_123"
        raise RuntimeError(msg)

    router.register("fail", failing_handler)

    req = JSONRPCRequest(method="ping", id=1)
    res = await router.dispatch(req)
    assert res == {"jsonrpc": "2.0", "id": 1, "result": "pong"}

    notif = JSONRPCRequest(method="ping", id=None)
    res_notif = await router.dispatch(notif)
    assert res_notif is None

    fail_req = JSONRPCRequest(method="fail", id=2)
    res_fail = await router.dispatch(fail_req)
    assert res_fail is not None
    assert res_fail["jsonrpc"] == "2.0"
    assert res_fail["id"] == 2
    assert res_fail["error"]["code"] == INTERNAL_ERROR
    assert res_fail["error"]["message"] == "Internal error"
    assert res_fail["error"]["data"] == {"error": "RuntimeError"}
    assert "secret" not in str(res_fail)

    batch_payload = encode_json_bytes(
        [
            {"jsonrpc": "2.0", "method": "ping", "id": 10},
            {"jsonrpc": "2.0", "method": "ping"},
            {"jsonrpc": "2.0", "method": "echo", "params": {"message": "hello"}, "id": 11},
        ]
    )
    batch_res_bytes = await router.dispatch_payload(batch_payload)
    assert batch_res_bytes is not None
    batch_res = decode_json(batch_res_bytes)
    assert isinstance(batch_res, list)
    assert len(batch_res) == 2
    ids = {r["id"] for r in batch_res}
    assert ids == {10, 11}

    all_notif_payload = encode_json_bytes(
        [
            {"jsonrpc": "2.0", "method": "ping"},
            {"jsonrpc": "2.0", "method": "ping"},
        ]
    )
    all_notif_res = await router.dispatch_payload(all_notif_payload)
    assert all_notif_res is None

    malformed_res_bytes = await router.dispatch_payload(b"invalid json")
    assert malformed_res_bytes is not None
    malformed_res = decode_json(malformed_res_bytes)
    assert malformed_res["error"]["code"] == PARSE_ERROR

    invalid_res_bytes = await router.dispatch_payload(encode_json_bytes([]))
    assert invalid_res_bytes is not None
    invalid_res = decode_json(invalid_res_bytes)
    assert invalid_res["error"]["code"] == INVALID_REQUEST

    unknown_res = await router.dispatch(JSONRPCRequest(method="nonexistent", id=99))
    assert unknown_res is not None
    assert unknown_res["error"]["code"] == METHOD_NOT_FOUND

    assert JSONRPCRequest.__struct_config__.forbid_unknown_fields is True
    with pytest.raises(msgspec.ValidationError):
        msgspec.convert({"jsonrpc": "2.0", "method": "ping", "extra": True}, JSONRPCRequest)


def test_rust_agent_ffi_classifier_schema_cache_and_async_logger() -> None:
    """Test Rust PyO3 classify_jsonrpc_frame and SchemaDigestCache fastpaths."""
    if _vertebra is not None and hasattr(_vertebra, "classify_jsonrpc_frame"):
        kind, method, req_id = _vertebra.classify_jsonrpc_frame(
            b'{"jsonrpc":"2.0","method":"tools/call","id":"t1","params":{"name":"search"}}'
        )
        assert kind == FRAME_KIND_SINGLE_REQUEST
        assert method == "tools/call"
        assert req_id == "t1"

        kind_notif, method_notif, notif_id = _vertebra.classify_jsonrpc_frame(
            b'{"jsonrpc":"2.0","method":"notifications/initialized"}'
        )
        assert kind_notif == FRAME_KIND_NOTIFICATION
        assert method_notif == "notifications/initialized"
        assert notif_id is None

        kind_batch, _, _ = _vertebra.classify_jsonrpc_frame(b'[{"jsonrpc":"2.0","method":"ping"}]')
        assert kind_batch == FRAME_KIND_BATCH_REQUEST

        cache = _vertebra.SchemaDigestCache()
        digest, etag = cache.put("skill:search", b'{"properties":{"q":{"type":"string"}}}')
        assert digest > 0
        assert etag.startswith('"') and etag.endswith('"')
        assert cache.get_etag("skill:search") == etag
        cached_bytes = cache.get_bytes("skill:search")
        assert cached_bytes is not None
        assert bytes(cached_bytes) == b'{"properties":{"q":{"type":"string"}}}'
        assert cache.combined_etag().startswith('"W/')

    py_cache = SchemaDigestCache()
    d1, e1 = py_cache.put("tool:calc", b'{"type":"object"}')
    assert d1 > 0
    assert py_cache.get_etag("tool:calc") == e1
    assert py_cache.combined_etag().startswith('"W/')


_LARGE_PARAMS = b'"' + b"x" * (100 * 1024) + b'"'


@pytest.mark.skipif(_vertebra is None, reason="native extension is not built")
@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        pytest.param(b' [{"method":"ping"}', (FRAME_KIND_BATCH_REQUEST, None, None), id="batch-unparsed"),
        pytest.param(b'{"method":"m","id":"a"}', (FRAME_KIND_SINGLE_REQUEST, "m", "a"), id="string-id"),
        pytest.param(b'{"id":7,"method":"m"}', (FRAME_KIND_SINGLE_REQUEST, "m", "7"), id="integer-id"),
        pytest.param(b'{"method":"m","id":-2}', (FRAME_KIND_SINGLE_REQUEST, "m", "-2"), id="negative-id"),
        pytest.param(b'{"method":"m","id":1.5}', (FRAME_KIND_SINGLE_REQUEST, "m", "1.5"), id="float-id"),
        pytest.param(b'{"method":"m","id":1.0}', (FRAME_KIND_SINGLE_REQUEST, "m", "1.0"), id="whole-float-id"),
        pytest.param(b'{"method":"m","id":null}', (FRAME_KIND_SINGLE_REQUEST, "m", "null"), id="null-id"),
        pytest.param(b' {"method":"m"}\n', (FRAME_KIND_NOTIFICATION, "m", None), id="notification"),
        pytest.param(b'{"id":"r","result":null}', (FRAME_KIND_RESPONSE, None, "r"), id="null-result"),
        pytest.param(b'{"error":{"code":-32600},"id":3}', (FRAME_KIND_RESPONSE, None, "3"), id="error-response"),
        pytest.param(b'{"result":{"id":[1]}}', (FRAME_KIND_RESPONSE, None, None), id="response-without-id"),
        pytest.param(b'{"id":4}', (FRAME_KIND_SINGLE_REQUEST, None, "4"), id="id-only"),
        pytest.param(b"{}", (FRAME_KIND_SINGLE_REQUEST, None, None), id="empty-object"),
        pytest.param(
            b'{"params":{"method":"inner","id":[1]},"method":"m","id":9}',
            (FRAME_KIND_SINGLE_REQUEST, "m", "9"),
            id="nested-keys-ignored",
        ),
        pytest.param(
            b'{"jsonrpc":"2.0","id":5,"params":' + _LARGE_PARAMS + b',"method":"tools/call"}',
            (FRAME_KIND_SINGLE_REQUEST, "tools/call", "5"),
            id="large-params",
        ),
    ],
)
def test_classify_jsonrpc_frame_envelope_rows(payload: bytes, expected: tuple[int, str | None, str | None]) -> None:
    """The classifier reports the frame kind, method, and id text from the envelope alone."""
    assert _vertebra is not None
    assert _vertebra.classify_jsonrpc_frame(payload) == expected


@pytest.mark.skipif(_vertebra is None, reason="native extension is not built")
@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(b"", id="empty"),
        pytest.param(b'"text"', id="not-object-or-array"),
        pytest.param(b'{"method":"m"', id="truncated"),
        pytest.param(b'{"method":"m"} trailing', id="trailing-bytes"),
        pytest.param(b'{"method":"m","id":[1]}', id="array-id"),
        pytest.param(b'{"method":"m","id":{"a":1}}', id="object-id"),
        pytest.param(b'{"method":"m","id":true}', id="boolean-id"),
        pytest.param(b'{"method":"m","method":"n"}', id="duplicate-method"),
        pytest.param(b'{"id":1,"id":2}', id="duplicate-id"),
        pytest.param(b'{"result":1,"result":2}', id="duplicate-result"),
        pytest.param(b'{"error":null,"error":null}', id="duplicate-error"),
        pytest.param(b'{"method":"m","params":' + _LARGE_PARAMS + b"} trailing", id="large-trailing-bytes"),
    ],
)
def test_classify_jsonrpc_frame_rejects_invalid_envelopes(payload: bytes) -> None:
    """Malformed frames, composite ids, and repeated envelope keys raise ValueError."""
    assert _vertebra is not None
    with pytest.raises(ValueError, match="JSON-RPC"):
        _vertebra.classify_jsonrpc_frame(payload)


@pytest.mark.anyio
async def test_jsonrpc_router_passes_dict_params_without_unwrapping() -> None:
    """Handlers declaring ``params`` receive the request params dict as-is, nested keys included."""
    router = JSONRPCRouter()
    received: list[object] = []

    async def capture(params: object = None, context: object = None) -> str:
        received.append(params)
        return "ok"

    router.register("capture", capture)
    nested = {"params": {"name": "calc_add"}}
    response = await router.dispatch(JSONRPCRequest(method="capture", id=1, params=nested))
    assert response == {"jsonrpc": "2.0", "id": 1, "result": "ok"}
    assert received == [nested]


@pytest.mark.anyio
async def test_jsonrpc_router_does_not_retry_handler_type_errors() -> None:
    """A TypeError raised inside a sync params handler is reported once, with the params unchanged."""
    router = JSONRPCRouter()
    attempts: list[object] = []

    def broken(params: object = None, context: object = None) -> str:
        attempts.append(params)
        raise TypeError("handler bug")

    router.register("broken", broken)
    response = await router.dispatch(JSONRPCRequest(method="broken", id=2, params={"params": {"x": 1}}))
    assert response is not None
    assert response["error"]["code"] == INTERNAL_ERROR
    assert attempts == [{"params": {"x": 1}}]


async def _shape_context_handler(context: object = None) -> object:
    return context


async def _shape_typed_context_handler(ctx: AgentContext) -> object:
    return ctx


async def _shape_params_handler(params: object = None) -> object:
    return params


async def _shape_keyword_handler(a: int = 0, b: int = 0) -> object:
    return [a, b]


async def _shape_positional_handler(a: int, b: int) -> object:
    return [b, a]


class _UnsignedCallable:
    """Callable whose signature lookup fails, like some extension builtins."""

    @property
    def __signature__(self) -> inspect.Signature:
        raise ValueError("no signature")

    def __call__(self, *args: object) -> object:
        return list(args)


_SHAPE_CONTEXT = AgentContext(identity=CallerIdentity(tenant_id="shape"))


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("handler", "params", "expected"),
    [
        (_shape_context_handler, None, _SHAPE_CONTEXT),
        (_shape_typed_context_handler, None, _SHAPE_CONTEXT),
        (_shape_params_handler, {"a": 1}, {"a": 1}),
        (_shape_keyword_handler, {"a": 1, "b": 2}, [1, 2]),
        (_shape_positional_handler, [1, 2], [2, 1]),
        (len, ["abc"], 3),
        (_UnsignedCallable(), [1], [1]),
    ],
    ids=["context", "typed-context", "params", "keywords", "positional", "builtin", "no-signature"],
)
async def test_jsonrpc_router_dispatches_from_registered_shape(handler: Any, params: Any, expected: object) -> None:
    """The router injects context and passes params from the shape stored at registration."""
    router = JSONRPCRouter()
    router.register("m", handler)
    response = await router.dispatch(JSONRPCRequest(method="m", id=1, params=params), _SHAPE_CONTEXT)
    assert response == {"jsonrpc": "2.0", "id": 1, "result": expected}


@pytest.mark.anyio
async def test_jsonrpc_router_reregistration_uses_new_shape() -> None:
    """Registering a method again replaces both the handler and its stored shape."""
    router = JSONRPCRouter()
    router.register("m", _shape_keyword_handler)
    router.register("m", _shape_params_handler)
    response = await router.dispatch(JSONRPCRequest(method="m", id=1, params={"a": 1}))
    assert response == {"jsonrpc": "2.0", "id": 1, "result": {"a": 1}}


@pytest.mark.parametrize(
    ("fn", "expected"),
    [
        (
            lambda a, b=1, *rest, context=None, **extra: None,
            CallableShape(
                positional=("a", "b"),
                has_varargs=True,
                parameters=frozenset({"a", "b", "rest", "context", "extra"}),
                context_names=("context",),
            ),
        ),
        (
            _shape_typed_context_handler,
            CallableShape(positional=("ctx",), parameters=frozenset({"ctx"}), context_names=("ctx",)),
        ),
        (_UnsignedCallable(), CallableShape()),
    ],
    ids=["varargs", "annotated-context", "no-signature"],
)
def test_callable_shape_reads_signature_once(fn: Any, expected: CallableShape) -> None:
    """``callable_shape`` records positional names, varargs, parameters, and context names."""
    assert callable_shape(fn) == expected


@pytest.mark.parametrize("bad_params", [[1, 2], "abc", 42, True])
def test_parse_request_rejects_non_object_params(bad_params: Any) -> None:
    """JSON-RPC parse_request requires object params when present."""
    with pytest.raises(JSONRPCException) as exc_info:
        parse_request({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": bad_params})
    assert exc_info.value.error.code == INVALID_PARAMS


def test_parse_request_distinguishes_explicit_null_id_from_notification() -> None:
    """Explicit null id marks has_id=True so the message is not treated as a notification."""
    explicit_null = parse_request({"jsonrpc": "2.0", "id": None, "method": "ping"})
    omitted_id = parse_request({"jsonrpc": "2.0", "method": "ping"})
    assert explicit_null.has_id is True
    assert explicit_null.id is None
    assert explicit_null.is_notification is False
    assert omitted_id.has_id is False
    assert omitted_id.is_notification is True


def test_truncate_method_name_caps_at_128_chars() -> None:
    """Method names reflected in METHOD_NOT_FOUND responses are truncated to 128 characters."""
    long_method = "x" * 200
    assert len(truncate_method_name(long_method)) == 128
    assert truncate_method_name("ping") == "ping"
