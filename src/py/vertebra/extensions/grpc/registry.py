"""gRPC method decorator, service registry, and ASGI dispatcher."""

import asyncio
import base64
import collections.abc
import inspect
import logging
from typing import TYPE_CHECKING, Any, cast, get_args, get_origin, get_type_hints

import msgspec
from msgspec.inspect import is_struct_type

from vertebra.agent.core.context import AgentContext, bind_agent_context, reset_agent_context
from vertebra.agent.core.identity import caller_identity_from_principal, extract_bearer_token
from vertebra.extensions.grpc.framing import (
    _DEFAULT_MAX_MESSAGE_BYTES,
    _LPM_HEADER_STRUCT,
    encode_lpm_frame,
    percent_encode_grpc_message,
)
from vertebra.extensions.grpc.status import (
    GrpcContext,
    GrpcError,
    GrpcMethodKind,
    GrpcMethodSpec,
    GrpcStatus,
)
from vertebra.utils.grpc import _decompress_gzip_frame
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes
from vertebra.utils.text import pascalize

if TYPE_CHECKING:
    from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable

    from vertebra.extensions.grpc.status import GrpcDecoratedCallable
    from vertebra.framework.security import AuthenticatedPrincipal, JWKSVerifier

__all__ = (
    "GrpcServiceRegistry",
    "grpc_method",
)

_logger = logging.getLogger(__name__)


def grpc_method(
    *,
    service: str,
    package: str = "vertebra",
    name: str | None = None,
) -> "Callable[[Callable[..., Any]], GrpcDecoratedCallable]":
    """Decorate an async function as a typed gRPC method over msgspec.Struct request and response types.

    Supports all four gRPC streaming cardinalities and an optional second ``GrpcContext`` parameter:
    - Unary: ``async def fn(req: Req[, ctx: GrpcContext]) -> Resp``
    - Server-streaming: ``async def fn(req: Req[, ctx: GrpcContext]) -> AsyncIterator[Resp]``
    - Client-streaming: ``async def fn(stream: AsyncIterator[Req][, ctx: GrpcContext]) -> Resp``
    - Bidirectional-streaming: ``async def fn(stream: AsyncIterator[Req][, ctx: GrpcContext]) -> AsyncIterator[Resp]``
    """

    def decorator(fn: "Callable[..., Any]") -> "GrpcDecoratedCallable":
        hints = get_type_hints(fn)
        params = [p for p in inspect.signature(fn).parameters.values() if p.name != "self"]
        if len(params) not in (1, 2):
            raise TypeError(
                f"@grpc_method handler {fn.__name__!r} must accept 1 request parameter (plus optional GrpcContext)"
            )

        raw_input = hints.get(params[0].name)
        raw_output = hints.get("return")
        if raw_input is None or raw_output is None:
            raise TypeError(f"@grpc_method handler {fn.__name__!r} requires input and return type annotations")

        accepts_context = len(params) == 2
        client_streaming, input_struct = _unwrap_stream_type(raw_input)
        server_streaming, output_struct = _unwrap_stream_type(raw_output)

        if client_streaming and server_streaming:
            kind = GrpcMethodKind.BIDI_STREAMING
        elif client_streaming:
            kind = GrpcMethodKind.CLIENT_STREAMING
        elif server_streaming:
            kind = GrpcMethodKind.SERVER_STREAMING
        else:
            kind = GrpcMethodKind.UNARY

        rpc_name = name or pascalize(fn.__name__)
        qualified_service = f"{package}.{service}" if package else service
        full_path = f"/{qualified_service}/{rpc_name}"

        spec = GrpcMethodSpec(
            service=service,
            package=package,
            method_name=rpc_name,
            full_path=full_path,
            kind=kind,
            input_type=input_struct,
            output_type=output_struct,
            handler=fn,
            accepts_context=accepts_context,
        )
        fn.__dict__["__grpc_method__"] = spec
        return cast("GrpcDecoratedCallable", fn)

    return decorator


class GrpcServiceRegistry:
    """Registry and ASGI dispatcher for @grpc_method handlers."""

    __slots__ = (
        "_auth_required",
        "_compression",
        "_jwks_verifier",
        "_max_message_bytes",
        "_methods",
        "_proto_codecs",
    )

    def __init__(
        self,
        *,
        max_message_bytes: int = _DEFAULT_MAX_MESSAGE_BYTES,
        jwks_verifier: "JWKSVerifier | None" = None,
        auth_required: bool = False,
        compression: bool = True,
    ) -> None:
        if max_message_bytes < 1:
            msg = "max_message_bytes must be at least 1"
            raise ValueError(msg)
        self._max_message_bytes = int(max_message_bytes)
        self._jwks_verifier = jwks_verifier
        self._auth_required = auth_required
        self._compression = compression
        self._methods: dict[str, GrpcMethodSpec] = {}
        self._proto_codecs: dict[type[Any], tuple[Callable[[Any], bytes], Callable[[bytes], Any]]] = {}

    @property
    def methods(self) -> dict[str, GrpcMethodSpec]:
        """Mapping of full gRPC HTTP/2 paths to ``GrpcMethodSpec`` definitions."""
        return dict(self._methods)

    def register_proto_codec(
        self,
        message_type: type[Any],
        encoder: "Callable[[Any], bytes]",
        decoder: "Callable[[bytes], Any]",
    ) -> None:
        """Register explicit Protobuf wire encoder/decoder callables for a message class."""
        self._proto_codecs[message_type] = (encoder, decoder)

    def register(self, handler: "Callable[..., Any]") -> GrpcMethodSpec:
        """Register a @grpc_method-decorated callable and return its GrpcMethodSpec."""
        spec: GrpcMethodSpec | None = getattr(handler, "__grpc_method__", None)
        if spec is None:
            raise ValueError(f"Handler {handler!r} is not decorated with @grpc_method")
        self._methods[spec.full_path] = spec
        return spec

    async def handle_asgi(
        self,
        scope: dict[str, Any],
        receive: "Callable[[], Awaitable[dict[str, Any]]]",
        send: "Callable[[dict[str, Any]], Awaitable[None]]",
    ) -> None:
        """Dispatch an inbound ASGI HTTP/2 gRPC request and emit LPM frames plus trailers."""
        method = str(scope.get("method", "POST")).upper()
        path: str = scope.get("path", "")
        raw_headers: list[tuple[bytes, bytes]] = list(scope.get("headers", []))
        spec = self._methods.get(path)
        inbound_ct = self._extract_content_type(raw_headers)
        codec, response_ct, codec_error = self._resolve_codec(inbound_ct, spec)
        inbound_encoding, accept_encodings = self._extract_encodings(raw_headers)

        agent_ctx: AgentContext | None = None
        principal: AuthenticatedPrincipal | None = None
        pre_dispatch_error: GrpcError | None = None

        if method != "POST":
            pre_dispatch_error = GrpcError(GrpcStatus.UNIMPLEMENTED, f"unsupported HTTP method {method}")
        elif self._jwks_verifier is not None or self._auth_required:
            try:
                agent_ctx, principal = await self._authenticate_request(raw_headers)
            except GrpcError as exc:
                pre_dispatch_error = exc

        if pre_dispatch_error is None:
            if spec is None:
                pre_dispatch_error = GrpcError(GrpcStatus.UNIMPLEMENTED, f"unknown method {path}")
            elif codec_error is not None or codec is None:
                pre_dispatch_error = codec_error or GrpcError(
                    GrpcStatus.UNIMPLEMENTED,
                    f"unsupported codec for {path}",
                )
            elif inbound_encoding not in _SUPPORTED_ENCODINGS:
                pre_dispatch_error = GrpcError(
                    GrpcStatus.UNIMPLEMENTED,
                    f"unsupported grpc-encoding: {inbound_encoding}",
                )

        if pre_dispatch_error is not None or spec is None or codec is None:
            err = pre_dispatch_error or GrpcError(GrpcStatus.UNIMPLEMENTED, f"unknown method {path}")
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-type", response_ct)],
                    "trailers": True,
                }
            )
            await self._send_trailers(
                send,
                err.status,
                err.details,
                status_details=err.status_details,
            )
            return

        compress_response = self._compression and "gzip" in accept_encodings
        response_headers: list[tuple[bytes, bytes]] = [(b"content-type", response_ct)]
        if compress_response:
            response_headers.append((b"grpc-encoding", b"gzip"))

        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": response_headers,
                "trailers": True,
            }
        )

        ctx = self._build_context(scope, raw_headers, agent_context=agent_ctx, principal=principal)
        ctx_token = bind_agent_context(agent_ctx) if agent_ctx is not None else None
        try:
            if ctx.timeout_seconds is None:
                await self._dispatch_spec(
                    spec,
                    receive,
                    codec,
                    ctx,
                    send,
                    inbound_encoding=inbound_encoding,
                    compress_response=compress_response,
                )
            else:
                deadline_scope = asyncio.timeout(ctx.timeout_seconds)
                try:
                    async with deadline_scope:
                        await self._dispatch_spec(
                            spec,
                            receive,
                            codec,
                            ctx,
                            send,
                            inbound_encoding=inbound_encoding,
                            compress_response=compress_response,
                        )
                except TimeoutError:
                    if not deadline_scope.expired():
                        raise
                    await self._send_trailers(send, GrpcStatus.DEADLINE_EXCEEDED, "deadline exceeded")
                    return
        except GrpcError as exc:
            await self._send_trailers(send, exc.status, exc.details, status_details=exc.status_details)
        except msgspec.DecodeError as exc:
            await self._send_trailers(send, GrpcStatus.INVALID_ARGUMENT, str(exc))
        except Exception:
            _logger.exception("gRPC handler raised unhandled exception")
            await self._send_trailers(send, GrpcStatus.INTERNAL, "internal server error")
        else:
            await self._send_trailers(send, GrpcStatus.OK, "")
        finally:
            if ctx_token is not None:
                reset_agent_context(ctx_token)

    async def _authenticate_request(
        self,
        raw_headers: list[tuple[bytes, bytes]],
    ) -> "tuple[AgentContext, AuthenticatedPrincipal | None]":
        token = extract_bearer_token(raw_headers)
        if not token:
            raise GrpcError(GrpcStatus.UNAUTHENTICATED, "missing or invalid Bearer token")
        if self._jwks_verifier is None:
            raise GrpcError(GrpcStatus.UNAUTHENTICATED, "no JWKS verifier configured for bearer authentication")
        try:
            principal = await self._jwks_verifier.verify_token(token)
        except (ValueError, RuntimeError) as exc:
            raise GrpcError(GrpcStatus.UNAUTHENTICATED, f"bearer token verification failed: {exc}") from exc
        identity = caller_identity_from_principal(principal)
        agent_ctx = AgentContext(
            identity=identity,
            metadata={"claims": dict(principal.claims), "principal": principal},
        )
        return agent_ctx, principal

    async def _dispatch_spec(
        self,
        spec: GrpcMethodSpec,
        receive: "Callable[[], Awaitable[dict[str, Any]]]",
        codec: str,
        ctx: GrpcContext,
        send: "Callable[[dict[str, Any]], Awaitable[None]]",
        *,
        inbound_encoding: str = "identity",
        compress_response: bool = False,
    ) -> None:
        """Execute a GrpcMethodSpec across unary, server-streaming, client-streaming, or bidi-streaming modes."""
        buf = bytearray()
        eof_state = [False]
        await self._prime_frame_header(receive, buf, eof_state, inbound_encoding=inbound_encoding)

        if spec.kind is GrpcMethodKind.UNARY:
            raw_frames = await self._collect_single_request_frames(
                receive,
                buf,
                eof_state,
                "unary RPC",
                inbound_encoding=inbound_encoding,
            )
            req_obj = self._decode_message(raw_frames[0], spec.input_type, codec)
            resp_obj = await (spec.handler(req_obj, ctx) if spec.accepts_context else spec.handler(req_obj))
            encoded = encode_lpm_frame(
                self._encode_message(resp_obj, spec.output_type, codec),
                compressed=compress_response,
            )
            await send({"type": "http.response.body", "body": encoded, "more_body": False})
            return

        if spec.kind is GrpcMethodKind.SERVER_STREAMING:
            raw_frames = await self._collect_single_request_frames(
                receive,
                buf,
                eof_state,
                "server-streaming RPC",
                inbound_encoding=inbound_encoding,
            )
            req_obj = self._decode_message(raw_frames[0], spec.input_type, codec)
            raw_stream = spec.handler(req_obj, ctx) if spec.accepts_context else spec.handler(req_obj)
            stream_out: AsyncIterable[Any] = await self._resolve_async_iterable(raw_stream)
            async for item in stream_out:
                chunk = encode_lpm_frame(
                    self._encode_message(item, spec.output_type, codec),
                    compressed=compress_response,
                )
                await send({"type": "http.response.body", "body": chunk, "more_body": True})
            await send({"type": "http.response.body", "body": b"", "more_body": False})
            return

        frame_iter = self._iter_lpm_frames(receive, buf, eof_state, inbound_encoding=inbound_encoding)
        if spec.kind is GrpcMethodKind.CLIENT_STREAMING:
            req_stream = self._iter_decoded_requests(frame_iter, spec.input_type, codec)
            resp_obj = await (spec.handler(req_stream, ctx) if spec.accepts_context else spec.handler(req_stream))
            encoded = encode_lpm_frame(
                self._encode_message(resp_obj, spec.output_type, codec),
                compressed=compress_response,
            )
            await send({"type": "http.response.body", "body": encoded, "more_body": False})
            return

        req_stream = self._iter_decoded_requests(frame_iter, spec.input_type, codec)
        raw_bidi = spec.handler(req_stream, ctx) if spec.accepts_context else spec.handler(req_stream)
        bidi_out: AsyncIterable[Any] = await self._resolve_async_iterable(raw_bidi)
        async for item in bidi_out:
            chunk = encode_lpm_frame(
                self._encode_message(item, spec.output_type, codec),
                compressed=compress_response,
            )
            await send({"type": "http.response.body", "body": chunk, "more_body": True})
        await send({"type": "http.response.body", "body": b"", "more_body": False})

    async def _collect_single_request_frames(
        self,
        receive: "Callable[[], Awaitable[dict[str, Any]]]",
        buf: bytearray,
        eof_state: list[bool],
        rpc_label: str,
        *,
        inbound_encoding: str = "identity",
    ) -> list[bytes]:
        frames: list[bytes] = []
        async for frame in self._iter_lpm_frames(receive, buf, eof_state, inbound_encoding=inbound_encoding):
            frames.append(frame)
            if len(frames) > 1:
                raise GrpcError(GrpcStatus.INVALID_ARGUMENT, f"{rpc_label} requires exactly one request frame")
        if len(frames) != 1:
            raise GrpcError(GrpcStatus.INVALID_ARGUMENT, f"{rpc_label} requires exactly one request frame")
        return frames

    async def _prime_frame_header(
        self,
        receive: "Callable[[], Awaitable[dict[str, Any]]]",
        buf: bytearray,
        eof_state: list[bool],
        *,
        inbound_encoding: str = "identity",
    ) -> None:
        while len(buf) < 5 and not eof_state[0]:
            message = await receive()
            if message.get("type") == "http.disconnect":
                eof_state[0] = True
                break
            chunk = message.get("body", b"")
            if chunk:
                buf.extend(chunk)
            if not message.get("more_body", False):
                eof_state[0] = True
                break
        if len(buf) >= 5:
            compressed, length = _LPM_HEADER_STRUCT.unpack_from(buf, 0)
            if compressed not in (0, 1):
                raise GrpcError(GrpcStatus.INTERNAL, f"invalid gRPC LPM compression flag: {compressed}")
            if compressed == 1 and inbound_encoding != "gzip":
                raise GrpcError(
                    GrpcStatus.UNIMPLEMENTED,
                    f"compressed frame received with grpc-encoding: {inbound_encoding}",
                )
            if length > self._max_message_bytes:
                raise GrpcError(
                    GrpcStatus.RESOURCE_EXHAUSTED,
                    f"gRPC frame length {length} exceeds max_message_bytes {self._max_message_bytes}",
                )

    async def _iter_lpm_frames(
        self,
        receive: "Callable[[], Awaitable[dict[str, Any]]]",
        buf: bytearray,
        eof_state: list[bool],
        *,
        inbound_encoding: str = "identity",
    ) -> "AsyncIterator[bytes]":
        while True:
            await self._prime_frame_header(receive, buf, eof_state, inbound_encoding=inbound_encoding)
            if not buf:
                if eof_state[0]:
                    return
                continue
            if len(buf) < 5:
                raise GrpcError(GrpcStatus.INTERNAL, "incomplete gRPC LPM header")
            compressed, length = _LPM_HEADER_STRUCT.unpack_from(buf, 0)
            if compressed not in (0, 1):
                raise GrpcError(GrpcStatus.INTERNAL, f"invalid gRPC LPM compression flag: {compressed}")
            if compressed == 1 and inbound_encoding != "gzip":
                raise GrpcError(
                    GrpcStatus.UNIMPLEMENTED,
                    f"compressed frame received with grpc-encoding: {inbound_encoding}",
                )
            if length > self._max_message_bytes:
                raise GrpcError(
                    GrpcStatus.RESOURCE_EXHAUSTED,
                    f"gRPC frame length {length} exceeds max_message_bytes {self._max_message_bytes}",
                )
            while len(buf) < 5 + length and not eof_state[0]:
                message = await receive()
                if message.get("type") == "http.disconnect":
                    eof_state[0] = True
                    break
                chunk = message.get("body", b"")
                if chunk:
                    buf.extend(chunk)
                if not message.get("more_body", False):
                    eof_state[0] = True
                    break
            if len(buf) < 5 + length:
                raise GrpcError(GrpcStatus.INTERNAL, "truncated gRPC LPM frame")
            frame = bytes(buf[5 : 5 + length])
            del buf[: 5 + length]
            if compressed == 1:
                frame = _decompress_gzip_frame(frame, self._max_message_bytes)
            yield frame

    async def _resolve_async_iterable(self, result: Any) -> "AsyncIterable[Any]":
        """Await coroutine wrappers when a streaming handler returns an awaitable async iterable."""
        if inspect.isawaitable(result):
            resolved: AsyncIterable[Any] = await result
            return resolved
        out: AsyncIterable[Any] = result
        return out

    async def _iter_decoded_requests(
        self,
        raw_frames: "AsyncIterator[bytes]",
        input_type: type[Any],
        codec: str,
    ) -> "AsyncIterator[Any]":
        """Yield decoded request instances from an async stream of LPM frame payloads."""
        async for frame in raw_frames:
            yield self._decode_message(frame, input_type, codec)

    def _decode_message(self, payload: bytes, msg_cls: type[Any], codec: str) -> Any:
        if codec == "proto":
            registered = self._proto_codecs.get(msg_cls)
            if registered is not None:
                try:
                    return registered[1](payload)
                except Exception as exc:
                    raise GrpcError(GrpcStatus.INVALID_ARGUMENT, str(exc)) from exc
            try:
                return msg_cls.FromString(payload)
            except Exception as exc:
                raise GrpcError(GrpcStatus.INVALID_ARGUMENT, str(exc)) from exc
        return decode_msgpack(payload, type=msg_cls)

    def _encode_message(self, obj: Any, msg_cls: type[Any], codec: str) -> bytes:
        if codec == "proto":
            registered = self._proto_codecs.get(msg_cls)
            if registered is not None:
                return bytes(registered[0](obj))
            return bytes(obj.SerializeToString())
        return encode_msgpack_bytes(obj)

    def _supports_protobuf(self, msg_cls: type[Any]) -> bool:
        return msg_cls in self._proto_codecs or _is_protobuf_type(msg_cls)

    @staticmethod
    def _supports_msgpack(msg_cls: object) -> bool:
        return is_struct_type(msg_cls)

    def _resolve_codec(
        self,
        inbound_ct: bytes,
        spec: GrpcMethodSpec | None,
    ) -> tuple[str | None, bytes, GrpcError | None]:
        if spec is None:
            response_ct = inbound_ct if inbound_ct.startswith(b"application/grpc+") else b"application/grpc+msgpack"
            return None, response_ct, None

        spec_proto = self._supports_protobuf(spec.input_type) and self._supports_protobuf(spec.output_type)
        spec_msgpack = self._supports_msgpack(spec.input_type) and self._supports_msgpack(spec.output_type)
        native_proto = _is_protobuf_type(spec.input_type) and _is_protobuf_type(spec.output_type)

        if inbound_ct == b"application/grpc+proto":
            if spec_proto:
                return "proto", b"application/grpc+proto", None
            return (
                None,
                b"application/grpc+proto",
                GrpcError(GrpcStatus.UNIMPLEMENTED, f"method {spec.full_path} does not support protobuf"),
            )

        if inbound_ct == b"application/grpc+msgpack":
            if spec_msgpack:
                return "msgpack", b"application/grpc+msgpack", None
            return (
                None,
                b"application/grpc+msgpack",
                GrpcError(GrpcStatus.UNIMPLEMENTED, f"method {spec.full_path} does not support msgpack"),
            )

        if inbound_ct == b"application/grpc":
            if native_proto:
                return "proto", b"application/grpc+proto", None
            if spec_msgpack:
                return "msgpack", b"application/grpc+msgpack", None
            if spec_proto:
                return "proto", b"application/grpc+proto", None
            return (
                None,
                b"application/grpc",
                GrpcError(GrpcStatus.UNIMPLEMENTED, f"no supported codec for {spec.full_path}"),
            )

        return (
            None,
            b"application/grpc+msgpack" if spec_msgpack else b"application/grpc",
            GrpcError(
                GrpcStatus.UNIMPLEMENTED,
                f"unsupported gRPC content-type: {inbound_ct.decode('latin-1')}",
            ),
        )

    async def _send_trailers(
        self,
        send: "Callable[[dict[str, Any]], Awaitable[None]]",
        status: GrpcStatus,
        details: str,
        *,
        status_details: bytes | None = None,
    ) -> None:
        """Emit the ASGI http.response.trailers event with grpc-status, grpc-message, and optional details."""
        headers: list[tuple[bytes, bytes]] = [(b"grpc-status", str(int(status)).encode("ascii"))]
        if details:
            headers.append((b"grpc-message", percent_encode_grpc_message(details)))
        if status_details is not None:
            headers.append((b"grpc-status-details-bin", base64.b64encode(status_details).rstrip(b"=")))
        await send({"type": "http.response.trailers", "headers": headers, "more_trailers": False})

    def _extract_encodings(self, headers: list[tuple[bytes, bytes]]) -> tuple[str, set[str]]:
        """Extract normalized inbound grpc-encoding and client grpc-accept-encoding tokens."""
        inbound_encoding = "identity"
        accept_encodings: set[str] = set()
        for name, value in headers:
            lowered = name.lower()
            if lowered == b"grpc-encoding":
                inbound_encoding = value.decode("latin-1").strip().lower()
            elif lowered == b"grpc-accept-encoding":
                for token in value.decode("latin-1").split(","):
                    cleaned = token.strip().lower()
                    if cleaned:
                        accept_encodings.add(cleaned)
        return inbound_encoding, accept_encodings

    def _extract_content_type(self, headers: list[tuple[bytes, bytes]]) -> bytes:
        """Extract and normalize the inbound gRPC content-type header or default to application/grpc."""
        for name, value in headers:
            if name.lower() == b"content-type":
                normalized = value.split(b";", 1)[0].strip().lower()
                if normalized.startswith(b"application/grpc"):
                    return normalized
                if normalized:
                    return normalized
        return b"application/grpc"

    def _build_context(
        self,
        scope: dict[str, Any],
        raw_headers: list[tuple[bytes, bytes]],
        *,
        agent_context: AgentContext | None = None,
        principal: "AuthenticatedPrincipal | None" = None,
    ) -> GrpcContext:
        """Build a GrpcContext from ASGI scope client info, request metadata headers, and grpc-timeout."""
        client = scope.get("client")
        peer = f"{client[0]}:{client[1]}" if isinstance(client, tuple | list) and len(client) >= 2 else ""
        metadata: dict[str, str] = {}
        timeout_seconds: float | None = None
        for raw_k, raw_v in raw_headers:
            key = raw_k.decode("latin-1").lower()
            val = raw_v.decode("latin-1")
            metadata[key] = val
            if key == "grpc-timeout" and len(val) >= 2:
                unit_scale = _GRPC_TIMEOUT_UNITS.get(val[-1])
                if unit_scale is not None and val[:-1].isdigit():
                    timeout_seconds = int(val[:-1]) * unit_scale
        return GrpcContext(
            peer=peer,
            metadata=metadata,
            timeout_seconds=timeout_seconds,
            agent_context=agent_context,
            principal=principal,
        )


_ASYNC_STREAM_ORIGINS = (
    collections.abc.AsyncIterator,
    collections.abc.AsyncIterable,
    collections.abc.AsyncGenerator,
)
_SUPPORTED_ENCODINGS = ("identity", "gzip")
_GRPC_TIMEOUT_UNITS: dict[str, float] = {
    "H": 3600.0,
    "M": 60.0,
    "S": 1.0,
    "m": 1e-3,
    "u": 1e-6,
    "n": 1e-9,
}


def _is_protobuf_type(candidate: Any) -> bool:
    """Return True if candidate is a Protobuf message class exposing SerializeToString and FromString."""
    return (
        isinstance(candidate, type)
        and callable(getattr(candidate, "SerializeToString", None))
        and callable(getattr(candidate, "FromString", None))
    )


def _is_supported_message_type(candidate: Any) -> bool:
    """Return True if candidate is a msgspec.Struct subclass or a Protobuf message class."""
    return is_struct_type(candidate) or _is_protobuf_type(candidate)


def _unwrap_stream_type(annotation: Any) -> tuple[bool, type[Any]]:
    """Unwrap an annotation into (is_streaming, message_cls)."""
    origin = get_origin(annotation)
    if origin in _ASYNC_STREAM_ORIGINS:
        args = get_args(annotation)
        if not args:
            raise TypeError(
                f"Streaming gRPC annotation {annotation!r} must specify a msgspec.Struct or Protobuf item type"
            )
        inner = args[0]
        if _is_supported_message_type(inner):
            return True, inner
        raise TypeError(f"Streaming gRPC item type {inner!r} must be a msgspec.Struct or Protobuf message class")

    if _is_supported_message_type(annotation):
        return False, annotation

    raise TypeError(
        f"gRPC message annotation {annotation!r} must be a msgspec.Struct, Protobuf message, or AsyncIterator[Message]"
    )
