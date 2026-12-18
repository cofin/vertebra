"""Unit tests for vertebra.extensions.grpc @grpc_method, GrpcServiceRegistry, ProtobufSchemaGenerator, and WASMPluginHost."""

import asyncio
import gc
import json
import struct
import time
import weakref
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any, cast

import jwt as pyjwt
import msgspec
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

import vertebra.wasm as wasm_mod
from tests.unit._wire import StubRequester
from vertebra._vertebra import HttpResponse, Request
from vertebra.agent.core.context import AgentContext
from vertebra.extensions.grpc import (
    GrpcContext,
    GrpcError,
    GrpcMethodKind,
    GrpcMethodSpec,
    GrpcPlugin,
    GrpcServiceRegistry,
    GrpcStatus,
    ProtobufSchemaGenerator,
    decode_lpm_frames,
    encode_lpm_frame,
    grpc_method,
)
from vertebra.extensions.grpc.routes import grpc_stream_route, grpc_unary_route
from vertebra.framework import Vertebra
from vertebra.framework.app import _make_handler_id
from vertebra.framework.di import TypeDependency
from vertebra.framework.security import JWKSConfig, JWKSVerifier
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_msgpack, encode_json_bytes, encode_msgpack_bytes
from vertebra.wasm import (
    WASM_MAGIC_HEADER,
    WASMExecutionError,
    WASMModuleConfig,
    WASMPluginHost,
    WASMSandboxPolicy,
)


class EchoRequest(msgspec.Struct, gc=False):
    """Input message for unary and streaming echo RPCs."""

    message: str
    count: int = 1
    tags: list[str] = []
    correlation_id: str | None = None


class EchoResponse(msgspec.Struct, gc=False):
    """Output message for unary and streaming echo RPCs."""

    reply: str
    sequence: int
    metadata: dict[str, str] = {}


@grpc_method(service="EchoService", package="vertebra.echo")
async def echo_unary(req: EchoRequest) -> EchoResponse:
    """Handle a unary Echo RPC."""
    if req.count < 0:
        raise GrpcError(GrpcStatus.INVALID_ARGUMENT, "count must be non-negative")
    return EchoResponse(reply=f"ack:{req.message}", sequence=req.count)


@grpc_method(service="EchoService", package="vertebra.echo")
async def echo_server_stream(req: EchoRequest) -> AsyncIterator[EchoResponse]:
    """Handle a server-streaming Echo RPC."""
    for idx in range(req.count):
        yield EchoResponse(reply=f"{req.message}-{idx}", sequence=idx)


@grpc_method(service="EchoService", package="vertebra.echo")
async def echo_client_stream(stream: AsyncIterator[EchoRequest]) -> EchoResponse:
    """Handle a client-streaming Echo RPC."""
    parts: list[str] = []
    total = 0
    async for item in stream:
        parts.append(item.message)
        total += item.count
    return EchoResponse(reply="|".join(parts), sequence=total)


@grpc_method(service="EchoService", package="vertebra.echo")
async def echo_bidi_stream(stream: AsyncIterator[EchoRequest]) -> AsyncIterator[EchoResponse]:
    """Handle a bidirectional-streaming Echo RPC."""
    seq = 0
    async for item in stream:
        seq += 1
        yield EchoResponse(reply=item.message.upper(), sequence=seq)


def test_grpc_method_introspects_all_four_streaming_kinds() -> None:
    """Verify @grpc_method classifies unary, server-streaming, client-streaming, and bidi-streaming signatures."""
    assert echo_unary.__grpc_method__.kind is GrpcMethodKind.UNARY
    assert echo_unary.__grpc_method__.full_path == "/vertebra.echo.EchoService/EchoUnary"
    assert echo_server_stream.__grpc_method__.kind is GrpcMethodKind.SERVER_STREAMING
    assert echo_client_stream.__grpc_method__.kind is GrpcMethodKind.CLIENT_STREAMING
    assert echo_bidi_stream.__grpc_method__.kind is GrpcMethodKind.BIDI_STREAMING
    ctx = GrpcContext(peer="127.0.0.1:50051", metadata={"x-request-id": "req-1"})
    assert ctx.peer == "127.0.0.1:50051"


@pytest.mark.anyio
async def test_grpc_service_registry_unary_and_streaming_asgi_dispatch() -> None:
    """Verify GrpcServiceRegistry dispatches unary, server-stream, client-stream, and bidi-stream over ASGI."""
    registry = GrpcServiceRegistry()
    registry.register(echo_unary)
    registry.register(echo_server_stream)
    registry.register(echo_client_stream)
    registry.register(echo_bidi_stream)

    unary_payload = encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="ping", count=7)))
    unary_events = await _invoke_asgi(
        registry,
        path="/vertebra.echo.EchoService/EchoUnary",
        body=unary_payload,
    )
    assert unary_events[0]["type"] == "http.response.start"
    assert unary_events[0]["status"] == 200
    body_frames = decode_lpm_frames(
        b"".join(e.get("body", b"") for e in unary_events if e["type"] == "http.response.body")
    )
    assert len(body_frames) == 1
    decoded_unary = decode_msgpack(body_frames[0], type=EchoResponse)
    assert decoded_unary.reply == "ack:ping"
    assert decoded_unary.sequence == 7
    trailer_event = unary_events[-1]
    assert trailer_event["type"] == "http.response.trailers"
    assert (b"grpc-status", b"0") in trailer_event["headers"]

    stream_payload = encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="item", count=3)))
    stream_events = await _invoke_asgi(
        registry,
        path="/vertebra.echo.EchoService/EchoServerStream",
        body=stream_payload,
    )
    stream_frames = decode_lpm_frames(
        b"".join(e.get("body", b"") for e in stream_events if e["type"] == "http.response.body")
    )
    assert [decode_msgpack(f, type=EchoResponse).reply for f in stream_frames] == [
        "item-0",
        "item-1",
        "item-2",
    ]

    client_stream_payload = b"".join(
        [
            encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="a", count=2))),
            encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="b", count=5))),
        ]
    )
    client_events = await _invoke_asgi(
        registry,
        path="/vertebra.echo.EchoService/EchoClientStream",
        body=client_stream_payload,
    )
    client_frames = decode_lpm_frames(
        b"".join(e.get("body", b"") for e in client_events if e["type"] == "http.response.body")
    )
    decoded_client = decode_msgpack(client_frames[0], type=EchoResponse)
    assert decoded_client.reply == "a|b"
    assert decoded_client.sequence == 7

    bidi_events = await _invoke_asgi(
        registry,
        path="/vertebra.echo.EchoService/EchoBidiStream",
        body=client_stream_payload,
    )
    bidi_frames = decode_lpm_frames(
        b"".join(e.get("body", b"") for e in bidi_events if e["type"] == "http.response.body")
    )
    assert [decode_msgpack(f, type=EchoResponse).reply for f in bidi_frames] == ["A", "B"]


@pytest.mark.anyio
async def test_grpc_error_maps_to_trailers_status_and_percent_encoded_message() -> None:
    """Verify GrpcError emits non-zero grpc-status and percent-encoded grpc-message trailers."""
    registry = GrpcServiceRegistry()
    registry.register(echo_unary)

    bad_payload = encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="bad", count=-1)))
    events = await _invoke_asgi(
        registry,
        path="/vertebra.echo.EchoService/EchoUnary",
        body=bad_payload,
    )
    trailers = dict(events[-1]["headers"])
    assert trailers[b"grpc-status"] == b"3"
    assert trailers[b"grpc-message"] == b"count%20must%20be%20non-negative"


def test_decode_lpm_frames_rejects_trailing_partial_header() -> None:
    """Verify decode_lpm_frames raises GrpcError(INTERNAL) on trailing incomplete header bytes."""
    valid_frame = encode_lpm_frame(b"abc")
    with pytest.raises(GrpcError) as exc_info:
        decode_lpm_frames(valid_frame + b"\x00\x00")
    assert exc_info.value.status is GrpcStatus.INTERNAL


@pytest.mark.anyio
async def test_grpc_method_injects_grpc_context() -> None:
    """Verify @grpc_method supports 2-parameter handlers receiving GrpcContext from ASGI scope."""

    @grpc_method(service="EchoService", package="vertebra.echo")
    async def echo_with_ctx(req: EchoRequest, ctx: GrpcContext) -> EchoResponse:
        return EchoResponse(
            reply=f"{req.message}:{ctx.metadata.get('x-tenant', '')}",
            sequence=int(ctx.timeout_seconds or 0),
            metadata={"peer": ctx.peer},
        )

    registry = GrpcServiceRegistry()
    registry.register(echo_with_ctx)

    payload = encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="hello")))
    events = await _invoke_asgi(
        registry,
        path="/vertebra.echo.EchoService/EchoWithCtx",
        body=payload,
        extra_headers=[(b"x-tenant", b"acme"), (b"grpc-timeout", b"5S")],
    )
    frames = decode_lpm_frames(b"".join(e.get("body", b"") for e in events if e["type"] == "http.response.body"))
    decoded = decode_msgpack(frames[0], type=EchoResponse)
    assert decoded.reply == "hello:acme"
    assert decoded.sequence == 5
    assert decoded.metadata["peer"] == "127.0.0.1:50051"


def test_protobuf_schema_generator_emits_proto3_definitions() -> None:
    """Verify ProtobufSchemaGenerator renders syntax = proto3 messages in declaration order and service RPCs."""
    registry = GrpcServiceRegistry()
    registry.register(echo_unary)
    registry.register(echo_server_stream)
    registry.register(echo_client_stream)
    registry.register(echo_bidi_stream)

    generator = ProtobufSchemaGenerator(package="vertebra.echo")
    proto_text = generator.generate_from_registry(registry)

    assert 'syntax = "proto3";' in proto_text
    assert "package vertebra.echo;" in proto_text
    assert "message EchoRequest {" in proto_text
    assert "string message = 1;" in proto_text
    assert "int64 count = 2;" in proto_text
    assert "repeated string tags = 3;" in proto_text
    assert "optional string correlation_id = 4;" in proto_text
    assert "message EchoResponse {" in proto_text
    assert "string reply = 1;" in proto_text
    assert "int64 sequence = 2;" in proto_text
    assert "map<string, string> metadata = 3;" in proto_text
    assert "rpc EchoUnary(EchoRequest) returns (EchoResponse);" in proto_text
    assert "rpc EchoServerStream(EchoRequest) returns (stream EchoResponse);" in proto_text
    assert "rpc EchoClientStream(stream EchoRequest) returns (EchoResponse);" in proto_text
    assert "rpc EchoBidiStream(stream EchoRequest) returns (stream EchoResponse);" in proto_text


def test_wasm_plugin_host_execution_and_missing_dependency(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify WASMPluginHost executes modules with fuel/memory limits and raises MissingDependencyError when wasmtime is absent."""
    wasm_add_bytes = bytes.fromhex("0061736d0100000001070160027f7f017f030201000707010361646400000a09010700200020016a0b")
    assert WASMModuleConfig.validate_binary(wasm_add_bytes) is True
    assert wasm_add_bytes.startswith(WASM_MAGIC_HEADER)

    host = WASMPluginHost()
    host.register_module(
        WASMModuleConfig(
            name="host_math",
            wasm_source=wasm_add_bytes,
            policy=WASMSandboxPolicy(max_fuel=50),
        ),
        exports={"add": lambda a, b: a + b},
    )
    assert host.call_export("host_math", "add", 20, 22, fuel_cost=10) == 42
    with pytest.raises(WASMExecutionError, match="exceeded max_fuel"):
        host.call_export("host_math", "add", 1, 2, fuel_cost=100)

    monkeypatch.setattr(wasm_mod, "_wasmtime", None)
    with pytest.raises(MissingDependencyError, match="wasmtime") as wasm_exc:
        host.register_module(WASMModuleConfig(name="guest_missing", wasm_source=wasm_add_bytes))
    assert wasm_exc.value.package == "wasmtime"
    assert wasm_exc.value.install_package == "vertebra-core[wasmtime]"
    assert wasm_exc.value.hint == "Install it with: uv add vertebra-core[wasmtime]"

    class _FakeStore:
        def __init__(self, _engine: Any) -> None:
            self.fuel = 0
            self.memory_size = 0

        def set_fuel(self, fuel: int) -> None:
            self.fuel = fuel

        def set_limits(self, *, memory_size: int) -> None:
            self.memory_size = memory_size

    class _FakeInstance:
        def __init__(self, _store: _FakeStore, _module: Any, _imports: list[Any]) -> None:
            pass

        def exports(self, _store: _FakeStore) -> dict[str, Any]:
            def _add(st: _FakeStore, a: int, b: int) -> int:
                if st.fuel <= 1:
                    msg = "all fuel consumed by WebAssembly"
                    raise RuntimeError(msg)
                return a + b

            return {"add": _add}

    fake_wasmtime = SimpleNamespace(
        Config=lambda: SimpleNamespace(consume_fuel=False),
        Engine=lambda cfg: SimpleNamespace(config=cfg),
        Module=lambda engine, raw: SimpleNamespace(engine=engine, raw=raw, imports=()),
        Store=_FakeStore,
        Instance=_FakeInstance,
    )
    monkeypatch.setattr(wasm_mod, "_wasmtime", fake_wasmtime)
    host.register_module(WASMModuleConfig(name="math", wasm_source=wasm_add_bytes))
    assert host.call_export("math", "add", 20, 22) == 42

    host.register_module(
        WASMModuleConfig(
            name="starved",
            wasm_source=wasm_add_bytes,
            policy=WASMSandboxPolicy(max_fuel=1),
        )
    )
    with pytest.raises(WASMExecutionError, match="all fuel consumed"):
        host.call_export("starved", "add", 1, 2)


class _ProtoStringValue:
    """Protobuf wire message backed by google.protobuf.wrappers_pb2.StringValue."""

    _pb_cls: Any = ensure_module("google.protobuf.wrappers_pb2").StringValue

    def __init__(self, value: str = "") -> None:
        self._inner = self._pb_cls(value=value)

    @property
    def value(self) -> str:
        return str(self._inner.value)

    def SerializeToString(self) -> bytes:
        return bytes(self._inner.SerializeToString())

    @classmethod
    def FromString(cls, data: bytes) -> "_ProtoStringValue":
        parsed = cls._pb_cls.FromString(data)
        return cls(value=str(parsed.value))


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("inbound_ct", "expected_response_ct"),
    [
        (b"application/grpc+proto", b"application/grpc+proto"),
        (b"application/grpc", b"application/grpc+proto"),
    ],
    ids=["explicit-proto", "default-grpc-on-proto"],
)
async def test_grpc_protobuf_codec_unary_and_streaming(
    inbound_ct: bytes,
    expected_response_ct: bytes,
) -> None:
    """Verify GrpcServiceRegistry dispatches protobuf-typed unary and streaming RPCs with +proto content-type."""

    @grpc_method(service="ProtoService", package="vertebra.proto")
    async def proto_unary(req: _ProtoStringValue) -> _ProtoStringValue:
        return _ProtoStringValue(value=f"proto:{req.value}")

    @grpc_method(service="ProtoService", package="vertebra.proto")
    async def proto_bidi(
        stream: AsyncIterator[_ProtoStringValue],
    ) -> AsyncIterator[_ProtoStringValue]:
        async for item in stream:
            yield _ProtoStringValue(value=item.value.upper())

    registry = GrpcServiceRegistry()
    registry.register(proto_unary)
    registry.register(proto_bidi)

    req_wire = _ProtoStringValue(value="hello").SerializeToString()
    unary_events = await _invoke_asgi(
        registry,
        path="/vertebra.proto.ProtoService/ProtoUnary",
        body=encode_lpm_frame(req_wire),
        content_type=inbound_ct,
    )
    start_headers = dict(unary_events[0]["headers"])
    assert start_headers[b"content-type"] == expected_response_ct
    assert dict(unary_events[-1]["headers"])[b"grpc-status"] == b"0"
    unary_frames = decode_lpm_frames(
        b"".join(e.get("body", b"") for e in unary_events if e["type"] == "http.response.body")
    )
    assert _ProtoStringValue.FromString(unary_frames[0]).value == "proto:hello"

    bidi_body = b"".join(
        [
            encode_lpm_frame(_ProtoStringValue(value="one").SerializeToString()),
            encode_lpm_frame(_ProtoStringValue(value="two").SerializeToString()),
        ]
    )
    bidi_events = await _invoke_asgi(
        registry,
        path="/vertebra.proto.ProtoService/ProtoBidi",
        body=bidi_body,
        content_type=inbound_ct,
    )
    assert dict(bidi_events[0]["headers"])[b"content-type"] == expected_response_ct
    assert dict(bidi_events[-1]["headers"])[b"grpc-status"] == b"0"
    bidi_frames = decode_lpm_frames(
        b"".join(e.get("body", b"") for e in bidi_events if e["type"] == "http.response.body")
    )
    assert [_ProtoStringValue.FromString(f).value for f in bidi_frames] == ["ONE", "TWO"]


@pytest.mark.anyio
async def test_grpc_content_type_alignment_and_unimplemented_proto_on_msgpack() -> None:
    """Verify MsgPack handlers emit +msgpack on default application/grpc and return UNIMPLEMENTED for +proto."""
    called = False

    @grpc_method(service="EchoService", package="vertebra.echo")
    async def guarded_echo(req: EchoRequest) -> EchoResponse:
        nonlocal called
        called = True
        return EchoResponse(reply=req.message, sequence=req.count)

    registry = GrpcServiceRegistry()
    registry.register(guarded_echo)

    payload = encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="hi", count=1)))

    default_events = await _invoke_asgi(
        registry,
        path="/vertebra.echo.EchoService/GuardedEcho",
        body=payload,
        content_type=b"application/grpc",
    )
    assert dict(default_events[0]["headers"])[b"content-type"] == b"application/grpc+msgpack"
    assert dict(default_events[-1]["headers"])[b"grpc-status"] == b"0"
    assert called is True

    called = False
    proto_events = await _invoke_asgi(
        registry,
        path="/vertebra.echo.EchoService/GuardedEcho",
        body=payload,
        content_type=b"application/grpc+proto",
    )
    assert dict(proto_events[-1]["headers"])[b"grpc-status"] == b"12"
    assert called is False


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("method_path", "oversized_body", "expect_handler_called"),
    [
        (
            "/vertebra.echo.EchoService/StreamClient",
            encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="x" * 200, count=1))),
            False,
        ),
        (
            "/vertebra.echo.EchoService/StreamBidi",
            encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="x" * 200, count=1))),
            False,
        ),
        (
            "/vertebra.echo.EchoService/StreamClient",
            struct.pack(">BI", 0, 10_000_000) + b"tiny",
            False,
        ),
        (
            "/vertebra.echo.EchoService/StreamBidi",
            encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="ok", count=1)))
            + encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="x" * 200, count=1))),
            True,
        ),
    ],
    ids=["client-oversized", "bidi-oversized", "client-declared-huge-header", "bidi-second-frame-oversized"],
)
async def test_grpc_streaming_frame_size_cap_returns_resource_exhausted(
    method_path: str,
    oversized_body: bytes,
    expect_handler_called: bool,
) -> None:
    """Verify streaming LPM frames exceeding max_message_bytes reject with grpc-status 8."""
    invoked = False

    @grpc_method(service="EchoService", package="vertebra.echo")
    async def stream_client(stream: AsyncIterator[EchoRequest]) -> EchoResponse:
        nonlocal invoked
        invoked = True
        total = 0
        async for item in stream:
            total += item.count
        return EchoResponse(reply="ok", sequence=total)

    @grpc_method(service="EchoService", package="vertebra.echo")
    async def stream_bidi(stream: AsyncIterator[EchoRequest]) -> AsyncIterator[EchoResponse]:
        nonlocal invoked
        invoked = True
        async for item in stream:
            yield EchoResponse(reply=item.message, sequence=item.count)

    registry = GrpcServiceRegistry(max_message_bytes=128)
    registry.register(stream_client)
    registry.register(stream_bidi)

    events = await _invoke_asgi(
        registry,
        path=method_path,
        body=oversized_body,
        content_type=b"application/grpc+msgpack",
    )
    assert dict(events[-1]["headers"])[b"grpc-status"] == b"8"
    assert invoked is expect_handler_called


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("token_case", "expected_status"),
    [
        ("valid", b"0"),
        ("missing", b"16"),
        ("expired", b"16"),
        ("tampered", b"16"),
        ("wrong_audience", b"16"),
    ],
)
async def test_grpc_jwks_bearer_enforcement_and_agent_context_propagation(
    token_case: str,
    expected_status: bytes,
) -> None:
    """Verify GrpcServiceRegistry validates RSA JWKS Bearer JWTs and propagates claims to AgentContext."""
    rsa_priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    other_priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk_doc = json.loads(RSAAlgorithm.to_jwk(rsa_priv.public_key()))
    jwk_doc["kid"] = "grpc-rsa-1"
    jwk_doc["alg"] = "RS256"
    jwk_doc["use"] = "sig"

    async_client = StubRequester(lambda *_: HttpResponse(200, content=encode_json_bytes({"keys": [jwk_doc]})))
    verifier = JWKSVerifier(
        JWKSConfig(
            jwks_url="https://idp.example.com/.well-known/jwks.json",
            issuer="https://idp.example.com",
            audience="grpc-api",
        ),
        async_client=async_client,
    )
    observed_identities: list[tuple[str | None, str, tuple[str, ...]]] = []

    @grpc_method(service="AuthEchoService", package="vertebra.auth")
    async def auth_echo(req: EchoRequest, ctx: GrpcContext) -> EchoResponse:
        current = AgentContext.current()
        assert current is not None
        assert ctx.agent_context is current
        observed_identities.append((current.identity.user_id, current.identity.tenant_id, current.identity.scopes))
        return EchoResponse(
            reply=f"{req.message}:{current.identity.user_id}",
            sequence=req.count,
            metadata={"tenant": current.identity.tenant_id},
        )

    registry = GrpcServiceRegistry(jwks_verifier=verifier)
    registry.register(auth_echo)

    try:
        now = int(time.time())
        extra_headers: list[tuple[bytes, bytes]] = []
        if token_case != "missing":
            signing_key = other_priv if token_case == "tampered" else rsa_priv
            exp = now - 60 if token_case == "expired" else now + 300
            aud = "wrong-aud" if token_case == "wrong_audience" else "grpc-api"
            jwt_token = pyjwt.encode(
                {
                    "sub": "svc-user-9",
                    "tenant_id": "tenant-z",
                    "scope": "rpc:read rpc:write",
                    "iss": "https://idp.example.com",
                    "aud": aud,
                    "exp": exp,
                },
                signing_key,
                algorithm="RS256",
                headers={"kid": "grpc-rsa-1"},
            )
            extra_headers.append((b"authorization", f"Bearer {jwt_token}".encode("ascii")))

        events = await _invoke_asgi(
            registry,
            path="/vertebra.auth.AuthEchoService/AuthEcho",
            body=encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="ping", count=3))),
            extra_headers=extra_headers,
        )
        assert dict(events[-1]["headers"])[b"grpc-status"] == expected_status
        if expected_status == b"0":
            assert observed_identities == [("svc-user-9", "tenant-z", ("rpc:read", "rpc:write"))]
            frames = decode_lpm_frames(
                b"".join(e.get("body", b"") for e in events if e["type"] == "http.response.body")
            )
            decoded = decode_msgpack(frames[0], type=EchoResponse)
            assert decoded.reply == "ping:svc-user-9"
            assert decoded.metadata["tenant"] == "tenant-z"
        else:
            assert observed_identities == []
    finally:
        await verifier.aclose()


async def _invoke_asgi(
    registry: GrpcServiceRegistry,
    *,
    path: str,
    body: bytes,
    method: str = "POST",
    extra_headers: list[tuple[bytes, bytes]] | None = None,
    content_type: bytes | None = b"application/grpc+msgpack",
) -> list[dict[str, Any]]:
    """Invoke GrpcServiceRegistry as an ASGI app and collect emitted send events."""
    headers: list[tuple[bytes, bytes]] = []
    if content_type is not None:
        headers.append((b"content-type", content_type))
    if extra_headers:
        headers.extend(extra_headers)
    scope: dict[str, Any] = {
        "type": "http",
        "method": method,
        "path": path,
        "client": ("127.0.0.1", 50051),
        "headers": headers,
        "extensions": {"http.response.trailers": {}},
    }
    sent: list[dict[str, Any]] = []
    consumed = False

    async def receive() -> dict[str, Any]:
        nonlocal consumed
        if not consumed:
            consumed = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(event: dict[str, Any]) -> None:
        sent.append(event)

    await registry.handle_asgi(scope, receive, send)
    return sent


class _FrameCapture:
    """Embedded stream sink recording ``(flags, headers, body)`` per frame."""

    def __init__(self) -> None:
        self.frames: list[tuple[int, dict[bytes, bytes], bytes]] = []
        self.accept = True

    def __call__(self, _req_id: int, _status: int, flags: int, headers: list[tuple[bytes, bytes]], body: bytes) -> bool:
        self.frames.append((flags, dict(headers), body))
        return self.accept

    @property
    def messages(self) -> list[bytes]:
        return [frame[2][5:] for frame in self.frames if frame[2]]

    @property
    def trailers(self) -> dict[bytes, bytes] | None:
        from vertebra._vertebra import STREAM_FLAG_TRAILERS

        ends = [frame[1] for frame in self.frames if frame[0] & STREAM_FLAG_TRAILERS]
        return ends[-1] if ends else None


@pytest.fixture
def frame_capture() -> Any:
    """Install a recording embedded stream sink."""
    from vertebra._vertebra import _set_stream_sink, init_transport

    init_transport()
    capture = _FrameCapture()
    _set_stream_sink(capture)
    yield capture
    _set_stream_sink(None)


def _grpc_request(body: bytes | None, *, timeout: str | None = None, request_id: int = 31) -> Any:
    from vertebra._vertebra import Request

    headers = [("content-type", "application/grpc"), ("te", "trailers")]
    if timeout is not None:
        headers.append(("grpc-timeout", timeout))
    framed = None if body is None else b"\x00" + struct.pack(">I", len(body)) + body
    return Request.from_parts("POST", "/echo.Echo/Say", framed, request_id, 1, headers)


def _string_value(text: str) -> bytes:
    from google.protobuf import wrappers_pb2

    payload = wrappers_pb2.StringValue(value=text).SerializeToString()
    assert isinstance(payload, bytes)
    return payload


@pytest.mark.anyio
async def test_grpc_unary_route_replies_with_ok_trailers(frame_capture: _FrameCapture) -> None:
    """A unary route decodes the request, replies with one message, and sends OK trailers."""
    from google.protobuf import wrappers_pb2

    from vertebra.extensions.grpc.routes import grpc_unary_route

    async def say(message: wrappers_pb2.StringValue, _request: Any) -> bytes:
        payload = wrappers_pb2.StringValue(value=message.value.upper()).SerializeToString()
        assert isinstance(payload, bytes)
        return payload

    route = grpc_unary_route("/echo.Echo/Say", wrappers_pb2.StringValue, say)
    assert (route.method, route.path, route.tags) == ("POST", "/echo.Echo/Say", ("grpc",))
    stream = await route.handler(_grpc_request(_string_value("hi")))
    assert stream.finished
    assert [wrappers_pb2.StringValue.FromString(m).value for m in frame_capture.messages] == ["HI"]
    assert frame_capture.frames[0][1] == {b"content-type": b"application/grpc+proto"}
    assert frame_capture.trailers == {b"grpc-status": b"0"}


@pytest.mark.anyio
async def test_grpc_unary_route_maps_grpc_error_with_details(frame_capture: _FrameCapture) -> None:
    """``GrpcError`` becomes status, percent-encoded message, and status details trailers."""
    from google.protobuf import wrappers_pb2

    from vertebra.extensions.grpc.routes import grpc_unary_route

    async def fail(_message: Any, _request: Any) -> bytes:
        raise GrpcError(GrpcStatus.NOT_FOUND, "no such task", status_details=b"\x08\x05")

    route = grpc_unary_route("/echo.Echo/Say", wrappers_pb2.StringValue, fail)
    await route.handler(_grpc_request(_string_value("x")))
    assert frame_capture.messages == []
    assert frame_capture.trailers == {
        b"grpc-status": b"5",
        b"grpc-message": b"no%20such%20task",
        b"grpc-status-details-bin": b"CAU",
    }


@pytest.mark.anyio
async def test_grpc_unary_route_reports_unknown_for_unexpected_error(frame_capture: _FrameCapture) -> None:
    """Unexpected exceptions end with status 2 and the exception type name only."""
    from google.protobuf import wrappers_pb2

    from vertebra.extensions.grpc.routes import grpc_unary_route

    async def boom(_message: Any, _request: Any) -> bytes:
        raise KeyError("secret-internal-detail")

    route = grpc_unary_route("/echo.Echo/Say", wrappers_pb2.StringValue, boom)
    await route.handler(_grpc_request(_string_value("x")))
    assert frame_capture.trailers == {b"grpc-status": b"2", b"grpc-message": b"KeyError"}
    assert b"secret" not in b"".join(frame[2] for frame in frame_capture.frames)


@pytest.mark.anyio
async def test_grpc_unary_route_enforces_grpc_timeout(frame_capture: _FrameCapture) -> None:
    """A call that outlives ``grpc-timeout`` ends with status 4."""
    import asyncio

    from google.protobuf import wrappers_pb2

    from vertebra.extensions.grpc.routes import grpc_unary_route

    async def slow(_message: Any, _request: Any) -> bytes:
        await asyncio.sleep(5)
        return b""

    route = grpc_unary_route("/echo.Echo/Say", wrappers_pb2.StringValue, slow)
    await asyncio.wait_for(route.handler(_grpc_request(_string_value("x"), timeout="50m")), 2)
    assert frame_capture.trailers == {b"grpc-status": b"4", b"grpc-message": b"deadline%20exceeded"}


@pytest.mark.anyio
@pytest.mark.parametrize("body", [None, b"\xff\xff\xff"])
async def test_grpc_unary_route_rejects_undecodable_request(frame_capture: _FrameCapture, body: bytes | None) -> None:
    """A missing or malformed request message ends with status 3."""
    from google.protobuf import wrappers_pb2

    from vertebra.extensions.grpc.routes import grpc_unary_route

    async def never(_message: Any, _request: Any) -> bytes:
        raise AssertionError

    route = grpc_unary_route("/echo.Echo/Say", wrappers_pb2.StringValue, never)
    await route.handler(_grpc_request(body))
    assert frame_capture.trailers is not None
    assert frame_capture.trailers[b"grpc-status"] == b"3"


@pytest.mark.anyio
async def test_grpc_unary_route_maps_oversize_reply_to_resource_exhausted(frame_capture: _FrameCapture) -> None:
    """A reply over ``max_message_bytes`` ends with status 8 and sends no message."""
    from google.protobuf import wrappers_pb2

    from vertebra.extensions.grpc.routes import grpc_unary_route

    async def big(_message: Any, _request: Any) -> bytes:
        return b"x" * 32

    route = grpc_unary_route("/echo.Echo/Say", wrappers_pb2.StringValue, big, max_message_bytes=8)
    await route.handler(_grpc_request(_string_value("x")))
    assert frame_capture.messages == []
    assert frame_capture.trailers is not None
    assert frame_capture.trailers[b"grpc-status"] == b"8"


@pytest.mark.anyio
async def test_grpc_stream_route_sends_each_item_then_ok(frame_capture: _FrameCapture) -> None:
    """A streaming route sends one headers frame, one frame per item, and OK trailers."""
    from google.protobuf import wrappers_pb2

    from vertebra._vertebra import STREAM_FLAG_HEADERS_SENT
    from vertebra.extensions.grpc.routes import grpc_stream_route

    async def count(message: wrappers_pb2.StringValue, _request: Any) -> AsyncIterator[bytes]:
        for index in range(3):
            yield _string_value(f"{message.value}-{index}")

    route = grpc_stream_route("/echo.Echo/Count", wrappers_pb2.StringValue, count)
    await route.handler(_grpc_request(_string_value("n")))
    assert [wrappers_pb2.StringValue.FromString(m).value for m in frame_capture.messages] == ["n-0", "n-1", "n-2"]
    assert sum(1 for frame in frame_capture.frames if frame[0] & STREAM_FLAG_HEADERS_SENT) == 1
    assert frame_capture.trailers == {b"grpc-status": b"0"}


@pytest.mark.anyio
async def test_grpc_stream_route_error_after_items_sets_trailers(frame_capture: _FrameCapture) -> None:
    """Items sent before a ``GrpcError`` are delivered, then the trailers carry its status."""
    from google.protobuf import wrappers_pb2

    from vertebra.extensions.grpc.routes import grpc_stream_route

    async def partial(_message: Any, _request: Any) -> AsyncIterator[bytes]:
        yield _string_value("one")
        raise GrpcError(GrpcStatus.FAILED_PRECONDITION, "stopped")

    route = grpc_stream_route("/echo.Echo/Count", wrappers_pb2.StringValue, partial)
    await route.handler(_grpc_request(_string_value("n")))
    assert len(frame_capture.messages) == 1
    assert frame_capture.trailers == {b"grpc-status": b"9", b"grpc-message": b"stopped"}


@pytest.mark.anyio
async def test_grpc_stream_route_stops_when_peer_closes(frame_capture: _FrameCapture) -> None:
    """A closed delivery closes the source iterator and writes no trailers."""
    from google.protobuf import wrappers_pb2

    from vertebra.extensions.grpc.routes import grpc_stream_route

    finalized: list[bool] = []

    async def endless(_message: Any, _request: Any) -> AsyncIterator[bytes]:
        try:
            while True:
                yield b"tick"
                frame_capture.accept = False
        finally:
            finalized.append(True)

    route = grpc_stream_route("/echo.Echo/Count", wrappers_pb2.StringValue, endless)
    stream = await route.handler(_grpc_request(_string_value("n")))
    assert finalized == [True]
    assert stream.closed
    assert frame_capture.trailers is None


@pytest.mark.anyio
async def test_grpc_stream_route_polls_close_while_idle(frame_capture: _FrameCapture) -> None:
    """An idle source is cancelled once the close poll sees the peer gone."""
    import asyncio

    from google.protobuf import wrappers_pb2

    from vertebra.extensions.grpc.routes import grpc_stream_route

    finalized: list[bool] = []

    async def idle(_message: Any, _request: Any) -> AsyncIterator[bytes]:
        try:
            yield b"first"
            frame_capture.accept = False
            await asyncio.sleep(30)
            yield b"never"
        finally:
            finalized.append(True)

    route = grpc_stream_route("/echo.Echo/Count", wrappers_pb2.StringValue, idle, close_poll_seconds=0.01)
    task = asyncio.ensure_future(route.handler(_grpc_request(_string_value("n"))))
    stream = await asyncio.wait_for(task, 2)
    assert not task.cancelled()
    assert finalized == [True]
    assert stream.closed
    assert frame_capture.trailers is None


@pytest.mark.anyio
async def test_grpc_stream_route_deadline_mid_stream_sets_deadline_status(frame_capture: _FrameCapture) -> None:
    """A deadline that passes while the source waits ends with status 4 and closes the source."""
    import asyncio

    from google.protobuf import wrappers_pb2

    from vertebra.extensions.grpc.routes import grpc_stream_route

    finalized: list[bool] = []

    async def slow(_message: Any, _request: Any) -> AsyncIterator[bytes]:
        try:
            yield b"first"
            await asyncio.sleep(30)
        finally:
            finalized.append(True)

    route = grpc_stream_route("/echo.Echo/Count", wrappers_pb2.StringValue, slow)
    await asyncio.wait_for(route.handler(_grpc_request(_string_value("n"), timeout="50m")), 2)
    assert finalized == [True]
    assert frame_capture.trailers == {b"grpc-status": b"4", b"grpc-message": b"deadline%20exceeded"}


@pytest.mark.anyio
async def test_grpc_plugin_registers_methods_routes_di_and_mount(frame_capture: _FrameCapture) -> None:
    """GrpcPlugin serves @grpc_method handlers over one ASGI mount, registers native routes, and wires DI."""

    async def say_pb(message: Any, _request: Any) -> bytes:
        payload = _ProtoStringValue._pb_cls(value=f"hi:{message.value}").SerializeToString()
        assert isinstance(payload, bytes)
        return payload

    pb_route = grpc_unary_route("/echo.Echo/Say", _ProtoStringValue._pb_cls, say_pb)
    plugin = GrpcPlugin(handlers=[echo_unary], routes=[pb_route], mount_prefix="/grpc")
    app = Vertebra(plugins=[plugin])

    @app.get("/grpc-services")
    def list_services(reg: TypeDependency[GrpcServiceRegistry]) -> list[str]:
        return list(reg.methods.keys())

    assert app.plugins.get(GrpcPlugin) is plugin
    assert app.state["grpc_registry"] is plugin.registry
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("grpc_registry") is plugin.registry
    services_spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/grpc-services")])
    assert services_spec.invoker(Request.from_parts("GET", "/grpc-services", b"")) == [
        "/vertebra.echo.EchoService/EchoUnary"
    ]

    assert [(prefix, protocol) for prefix, _, protocol in app.mounts] == [("/grpc", "asgi")]
    assert app.mounts[0][1] == plugin.registry.handle_asgi
    events = await _invoke_asgi(
        plugin.registry,
        path="/vertebra.echo.EchoService/EchoUnary",
        body=encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="ping", count=7))),
    )
    body_frames = decode_lpm_frames(
        b"".join(event.get("body", b"") for event in events if event["type"] == "http.response.body")
    )
    assert events[0]["status"] == 200
    assert decode_msgpack(body_frames[0], type=EchoResponse) == EchoResponse(reply="ack:ping", sequence=7)

    (registered,) = [route for route in app.routes if route.path == "/echo.Echo/Say"]
    assert (registered.method, registered.handler) == ("POST", pb_route.handler)
    stream = await registered.handler(_grpc_request(_string_value("n")))
    assert stream.finished
    assert [_ProtoStringValue._pb_cls.FromString(m).value for m in frame_capture.messages] == ["hi:n"]
    assert frame_capture.trailers == {b"grpc-status": b"0"}
    await app.shutdown()


@pytest.mark.parametrize(
    "options",
    [
        pytest.param({"auth_required": True}, id="auth-required"),
        pytest.param({"max_message_bytes": 1024}, id="max-message-bytes"),
        pytest.param({"jwks": JWKSConfig(jwks_url="https://idp.example.test/keys")}, id="jwks"),
    ],
)
def test_grpc_plugin_rejects_registry_options_beside_a_supplied_registry(options: dict[str, Any]) -> None:
    """Options that configure the plugin's own registry are refused when the caller supplies one."""
    with pytest.raises(ValueError, match="not both"):
        GrpcPlugin(GrpcServiceRegistry(), **options)


class _CycleAnchor:
    """Weak-referenceable helper holding a back-reference to a cyclic struct instance."""

    owner: Any = None


@pytest.mark.parametrize(
    ("struct_cls", "build_cycle"),
    [
        pytest.param(
            GrpcContext,
            lambda anchor: GrpcContext(peer="127.0.0.1:50051", metadata=cast("Any", {"anchor": anchor})),
            id="grpc-context",
        ),
        pytest.param(
            GrpcMethodSpec,
            lambda anchor: GrpcMethodSpec(
                service="EchoService",
                package="vertebra.echo",
                method_name="EchoUnary",
                full_path="/vertebra.echo.EchoService/EchoUnary",
                kind=GrpcMethodKind.UNARY,
                input_type=EchoRequest,
                output_type=EchoResponse,
                handler=cast("Any", anchor),
            ),
            id="grpc-method-spec",
        ),
    ],
)
def test_grpc_structs_enable_gc_and_collect_cyclic_references(
    struct_cls: type[msgspec.Struct],
    build_cycle: Any,
) -> None:
    """GrpcContext and GrpcMethodSpec enable cyclic GC and reclaim reference cycles."""
    assert struct_cls.__struct_config__.gc is True

    anchor = _CycleAnchor()
    anchor_ref = weakref.ref(anchor)
    instance = build_cycle(anchor)
    anchor.owner = instance

    del instance
    del anchor
    gc.collect()

    assert anchor_ref() is None


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(b"", id="empty"),
        pytest.param(b"hello-grpc-gzip", id="short"),
        pytest.param(b"repetitive-" * 200, id="compressible"),
    ],
)
def test_encode_and_decode_lpm_frames_gzip_roundtrip(payload: bytes) -> None:
    """Verify encode_lpm_frame(compressed=True) packs flag=1 gzip data and decode_lpm_frames restores it."""
    framed = encode_lpm_frame(payload, compressed=True)
    assert framed[0] == 1
    assert struct.unpack_from(">I", framed, 1)[0] == len(framed) - 5
    assert decode_lpm_frames(framed) == [payload]


@pytest.mark.parametrize(
    ("raw_frame", "max_bytes", "expected_status"),
    [
        pytest.param(
            encode_lpm_frame(b"a" * 512, compressed=True),
            64,
            GrpcStatus.RESOURCE_EXHAUSTED,
            id="zip-bomb-decompressed-exceeds-limit",
        ),
        pytest.param(
            struct.pack(">BI", 1, 9) + b"not-gzip!",
            1024,
            GrpcStatus.INTERNAL,
            id="corrupt-gzip-payload",
        ),
        pytest.param(
            struct.pack(">BI", 1, 0),
            1024,
            GrpcStatus.INTERNAL,
            id="empty-compressed-payload",
        ),
    ],
)
def test_decode_lpm_frames_compressed_validation(
    raw_frame: bytes,
    max_bytes: int,
    expected_status: GrpcStatus,
) -> None:
    """Verify decode_lpm_frames enforces max_message_bytes after decompression and maps corrupt gzip to INTERNAL."""
    with pytest.raises(GrpcError) as exc_info:
        decode_lpm_frames(raw_frame, max_message_bytes=max_bytes)
    assert exc_info.value.status is expected_status


@pytest.mark.anyio
async def test_grpc_registry_gzip_compression_negotiation_and_rejection() -> None:
    """Verify GrpcServiceRegistry negotiates inbound/outbound gzip framing and rejects bad encodings."""

    @grpc_method(service="ZipService", package="vertebra.zip")
    async def zip_echo(req: EchoRequest) -> EchoResponse:
        return EchoResponse(reply=req.message, sequence=req.count)

    registry = GrpcServiceRegistry(max_message_bytes=256)
    registry.register(zip_echo)

    req_body = encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="compressed-ok", count=4)), compressed=True)
    ok_events = await _invoke_asgi(
        registry,
        path="/vertebra.zip.ZipService/ZipEcho",
        body=req_body,
        extra_headers=[(b"grpc-encoding", b"gzip"), (b"grpc-accept-encoding", b"identity, gzip")],
    )
    assert dict(ok_events[0]["headers"])[b"grpc-encoding"] == b"gzip"
    assert dict(ok_events[-1]["headers"])[b"grpc-status"] == b"0"
    raw_resp_body = b"".join(e.get("body", b"") for e in ok_events if e["type"] == "http.response.body")
    assert raw_resp_body[0] == 1
    decoded = decode_msgpack(decode_lpm_frames(raw_resp_body)[0], type=EchoResponse)
    assert decoded == EchoResponse(reply="compressed-ok", sequence=4)

    unsupported_events = await _invoke_asgi(
        registry,
        path="/vertebra.zip.ZipService/ZipEcho",
        body=req_body,
        extra_headers=[(b"grpc-encoding", b"snappy")],
    )
    assert dict(unsupported_events[-1]["headers"])[b"grpc-status"] == b"12"
    assert [e for e in unsupported_events if e["type"] == "http.response.body"] == []

    missing_enc_events = await _invoke_asgi(
        registry,
        path="/vertebra.zip.ZipService/ZipEcho",
        body=req_body,
    )
    assert dict(missing_enc_events[-1]["headers"])[b"grpc-status"] == b"12"

    bomb_body = encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="z" * 1024, count=1)), compressed=True)
    assert len(bomb_body) - 5 < 256
    bomb_events = await _invoke_asgi(
        registry,
        path="/vertebra.zip.ZipService/ZipEcho",
        body=bomb_body,
        extra_headers=[(b"grpc-encoding", b"gzip")],
    )
    assert dict(bomb_events[-1]["headers"])[b"grpc-status"] == b"8"


@pytest.mark.anyio
async def test_grpc_registry_deadline_details_redaction_and_pre_dispatch_checks() -> None:
    """Verify timeout enforcement, status_details trailers, INTERNAL redaction, and pre-dispatch rejection."""
    invoked = False

    @grpc_method(service="OpsService", package="vertebra.ops")
    async def slow_op(req: EchoRequest) -> EchoResponse:
        await asyncio.sleep(5)
        return EchoResponse(reply=req.message, sequence=1)

    @grpc_method(service="OpsService", package="vertebra.ops")
    async def detail_op(_req: EchoRequest) -> EchoResponse:
        raise GrpcError(GrpcStatus.NOT_FOUND, "missing item", status_details=b"\x08\x05")

    @grpc_method(service="OpsService", package="vertebra.ops")
    async def crash_op(_req: EchoRequest) -> EchoResponse:
        raise RuntimeError("sensitive-database-secret")

    @grpc_method(service="OpsService", package="vertebra.ops")
    async def ok_op(req: EchoRequest) -> EchoResponse:
        nonlocal invoked
        invoked = True
        return EchoResponse(reply=req.message, sequence=1)

    registry = GrpcServiceRegistry()
    registry.register(slow_op)
    registry.register(detail_op)
    registry.register(crash_op)
    registry.register(ok_op)

    req_body = encode_lpm_frame(encode_msgpack_bytes(EchoRequest(message="ping", count=1)))

    timeout_events = await asyncio.wait_for(
        _invoke_asgi(
            registry,
            path="/vertebra.ops.OpsService/SlowOp",
            body=req_body,
            extra_headers=[(b"grpc-timeout", b"30m")],
        ),
        2,
    )
    assert dict(timeout_events[-1]["headers"])[b"grpc-status"] == b"4"

    detail_events = await _invoke_asgi(
        registry,
        path="/vertebra.ops.OpsService/DetailOp",
        body=req_body,
    )
    detail_trailers = dict(detail_events[-1]["headers"])
    assert detail_trailers[b"grpc-status"] == b"5"
    assert detail_trailers[b"grpc-status-details-bin"] == b"CAU"

    crash_events = await _invoke_asgi(
        registry,
        path="/vertebra.ops.OpsService/CrashOp",
        body=req_body,
    )
    crash_trailers = dict(crash_events[-1]["headers"])
    assert crash_trailers[b"grpc-status"] == b"13"
    assert crash_trailers[b"grpc-message"] == b"internal%20server%20error"
    assert b"sensitive-database-secret" not in crash_trailers[b"grpc-message"]

    get_events = await _invoke_asgi(
        registry,
        path="/vertebra.ops.OpsService/OkOp",
        body=req_body,
        method="GET",
    )
    assert invoked is False
    assert [e["type"] for e in get_events] == ["http.response.start", "http.response.trailers"]
    assert dict(get_events[-1]["headers"])[b"grpc-status"] in (b"3", b"12")


@pytest.mark.anyio
@pytest.mark.parametrize("route_kind", ["unary", "stream"])
async def test_native_grpc_routes_inbound_limits_bad_timeout_and_cancellation(
    frame_capture: _FrameCapture,
    route_kind: str,
) -> None:
    """Verify native unary and stream routes enforce inbound max_message_bytes, bad timeout, and cancellation."""
    from google.protobuf import wrappers_pb2

    started = asyncio.Event()

    async def unary_call(_message: Any, _request: Any) -> bytes:
        started.set()
        await asyncio.sleep(5)
        return b""

    async def stream_call(_message: Any, _request: Any) -> AsyncIterator[bytes]:
        started.set()
        await asyncio.sleep(5)
        yield b""

    route = (
        grpc_unary_route("/echo.Echo/Test", wrappers_pb2.StringValue, unary_call, max_message_bytes=8)
        if route_kind == "unary"
        else grpc_stream_route("/echo.Echo/Test", wrappers_pb2.StringValue, stream_call, max_message_bytes=8)
    )

    await route.handler(_grpc_request(_string_value("x" * 32)))
    assert frame_capture.trailers is not None
    assert frame_capture.trailers[b"grpc-status"] == b"8"

    frame_capture.frames.clear()
    await route.handler(_grpc_request(_string_value("ok"), timeout="bad-unit"))
    assert frame_capture.trailers is not None
    assert frame_capture.trailers[b"grpc-status"] == b"3"

    frame_capture.frames.clear()
    task = asyncio.create_task(route.handler(_grpc_request(_string_value("ok"))))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert frame_capture.trailers is not None
    assert frame_capture.trailers[b"grpc-status"] == b"1"
