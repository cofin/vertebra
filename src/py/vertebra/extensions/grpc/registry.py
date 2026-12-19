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
from vertebra.extensions.grpc.status import (
    GrpcContext,
    GrpcError,
    GrpcInterceptor,
    GrpcMethodKind,
    GrpcMethodSpec,
    GrpcStatus,
)
from vertebra.extensions.grpc.web_wire import (
    WebTextDecoder,
    parse_media_type,
    web_trailers,
)
from vertebra.server.routing.direct import resolve_relative_path
from vertebra.utils.grpc import (
    DEFAULT_MAX_MESSAGE_BYTES,
    SUPPORTED_GRPC_ENCODINGS,
    LpmDecoder,
    encode_grpc_metadata_pair,
    encode_lpm_frame,
    extract_grpc_encodings,
    parse_grpc_metadata,
    percent_encode_grpc_message,
)
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import (
    decode_json,
    decode_msgpack,
    encode_json_bytes,
    encode_msgpack_bytes,
)
from vertebra.utils.text import pascalize

if TYPE_CHECKING:
    from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Sequence

    from vertebra.extensions.grpc.status import GrpcDecoratedCallable
    from vertebra.framework.security import AuthenticatedPrincipal, JWKSVerifier

__all__ = (
    "GrpcInterceptor",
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
    """Decorate an async function as a typed gRPC method over msgspec.Struct or Protobuf types.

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
    """Registry and ASGI dispatcher for ``@grpc_method`` handlers over native gRPC and gRPC-Web."""

    __slots__ = (
        "_auth_required",
        "_compression",
        "_interceptors",
        "_jwks_verifier",
        "_max_message_bytes",
        "_methods",
        "_mount_prefix",
        "_proto_codecs",
    )

    def __init__(
        self,
        *,
        max_message_bytes: int | None = DEFAULT_MAX_MESSAGE_BYTES,
        jwks_verifier: "JWKSVerifier | None" = None,
        auth_required: bool = False,
        compression: bool = True,
        interceptors: "Sequence[GrpcInterceptor]" = (),
        mount_prefix: str = "",
    ) -> None:
        if max_message_bytes is not None and (isinstance(max_message_bytes, bool) or max_message_bytes < 1):
            msg = "max_message_bytes must be a positive integer or None"
            raise ValueError(msg)
        self._max_message_bytes = None if max_message_bytes is None else int(max_message_bytes)
        self._jwks_verifier = jwks_verifier
        self._auth_required = auth_required
        self._compression = compression
        self._interceptors: tuple[GrpcInterceptor, ...] = tuple(interceptors)
        self._mount_prefix = mount_prefix.rstrip("/")
        self._methods: dict[str, GrpcMethodSpec] = {}
        self._proto_codecs: dict[type[Any], tuple[Callable[[Any], bytes], Callable[[bytes], Any]]] = {}

    @property
    def methods(self) -> dict[str, GrpcMethodSpec]:
        """Mapping of full gRPC HTTP/2 paths to ``GrpcMethodSpec`` definitions."""
        return dict(self._methods)

    @property
    def max_message_bytes(self) -> int | None:
        """Configured per-message byte limit, or ``None`` when unbounded."""
        return self._max_message_bytes

    @property
    def compression(self) -> bool:
        """Whether negotiated outbound gzip response compression is enabled."""
        return self._compression

    @property
    def interceptors(self) -> tuple[GrpcInterceptor, ...]:
        """Frozen sequence of async dispatch interceptors in registration order."""
        return self._interceptors

    def set_mount_prefix(self, mount_prefix: str) -> None:
        """Record the normalized mount prefix used when ASGI ``root_path`` is absent."""
        self._mount_prefix = mount_prefix.rstrip("/")

    def register_proto_codec(
        self,
        message_type: type[Any],
        encoder: "Callable[[Any], bytes]",
        decoder: "Callable[[bytes], Any]",
    ) -> None:
        """Register explicit Protobuf wire encoder/decoder callables for a message class."""
        self._proto_codecs[message_type] = (encoder, decoder)

    def register(self, handler: "Callable[..., Any]") -> GrpcMethodSpec:
        """Register a ``@grpc_method``-decorated callable and return its ``GrpcMethodSpec``."""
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
        """Dispatch an inbound ASGI native gRPC or gRPC-Web request with frames and trailers."""
        method = str(scope.get("method", "POST")).upper()
        fallback_prefix = "" if str(scope.get("root_path", "") or "").rstrip("/") else self._mount_prefix
        path = resolve_relative_path(scope, fallback_prefix)
        raw_headers: list[tuple[bytes, bytes]] = list(scope.get("headers", []))
        inbound_ct = self._extract_content_type(raw_headers)

        envelope = "native"
        requested_codec = "auto"
        media_error: GrpcError | None = None
        try:
            envelope, requested_codec = parse_media_type(inbound_ct)
        except GrpcError as exc:
            media_error = exc

        inbound_encoding, accept_encodings = extract_grpc_encodings(raw_headers)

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

        if pre_dispatch_error is not None:
            error_ct = self._pre_auth_error_content_type(envelope, requested_codec)
            responder = _CallResponder(
                send,
                envelope=envelope,
                response_ct=error_ct,
                compress_response=False,
                ctx=None,
            )
            await responder.finish(
                pre_dispatch_error.status,
                pre_dispatch_error.details,
                status_details=pre_dispatch_error.status_details,
            )
            return

        spec = self._methods.get(path)
        codec: str | None
        response_ct: bytes
        codec_error: GrpcError | None
        if media_error is not None:
            codec, response_ct, codec_error = None, b"application/grpc", media_error
        else:
            codec, response_ct, codec_error = self._resolve_codec(envelope, requested_codec, spec)

        if media_error is not None:
            pre_dispatch_error = media_error
        elif spec is None:
            pre_dispatch_error = GrpcError(GrpcStatus.UNIMPLEMENTED, f"unknown method {path}")
        elif envelope != "native" and spec.kind in (GrpcMethodKind.CLIENT_STREAMING, GrpcMethodKind.BIDI_STREAMING):
            pre_dispatch_error = GrpcError(
                GrpcStatus.UNIMPLEMENTED,
                f"gRPC-Web does not support {spec.kind.value} RPCs",
            )
        elif codec_error is not None:
            pre_dispatch_error = codec_error
        elif codec is None:
            pre_dispatch_error = GrpcError(
                GrpcStatus.UNIMPLEMENTED,
                f"unsupported codec for {path}",
            )
        elif inbound_encoding not in SUPPORTED_GRPC_ENCODINGS:
            pre_dispatch_error = GrpcError(
                GrpcStatus.UNIMPLEMENTED,
                f"unsupported grpc-encoding: {inbound_encoding}",
            )

        ctx: GrpcContext | None = None
        if pre_dispatch_error is None:
            try:
                ctx = self._build_context(scope, raw_headers, agent_context=agent_ctx, principal=principal)
            except GrpcError as exc:
                pre_dispatch_error = exc

        if pre_dispatch_error is not None or spec is None or codec is None or ctx is None:
            err = (
                pre_dispatch_error
                if pre_dispatch_error is not None
                else GrpcError(GrpcStatus.UNIMPLEMENTED, f"unknown method {path}")
            )
            responder = _CallResponder(
                send,
                envelope=envelope,
                response_ct=response_ct,
                compress_response=False,
                ctx=ctx,
            )
            await responder.finish(err.status, err.details, status_details=err.status_details)
            return

        compress_response = self._compression and "gzip" in accept_encodings
        responder = _CallResponder(
            send,
            envelope=envelope,
            response_ct=response_ct,
            compress_response=compress_response,
            ctx=ctx,
        )

        ctx_token = bind_agent_context(agent_ctx) if agent_ctx is not None else None
        try:
            await self._execute_with_lifecycle(
                spec=spec,
                receive=receive,
                envelope=envelope,
                codec=codec,
                ctx=ctx,
                responder=responder,
                inbound_encoding=inbound_encoding,
                compress_response=compress_response,
            )
        finally:
            if ctx_token is not None:
                reset_agent_context(ctx_token)

    async def _execute_with_lifecycle(
        self,
        *,
        spec: GrpcMethodSpec,
        receive: "Callable[[], Awaitable[dict[str, Any]]]",
        envelope: str,
        codec: str,
        ctx: GrpcContext,
        responder: "_CallResponder",
        inbound_encoding: str,
        compress_response: bool,
    ) -> None:
        """Coordinate disconnect watching, deadlines, interceptors, and single terminal completion."""
        is_input_stream = spec.kind in (GrpcMethodKind.CLIENT_STREAMING, GrpcMethodKind.BIDI_STREAMING)
        deadline_at: float | None = (
            asyncio.get_running_loop().time() + ctx.timeout_seconds if ctx.timeout_seconds is not None else None
        )
        unary_payload: bytes | None = None
        if not is_input_stream:
            try:
                if deadline_at is None:
                    unary_payload = await self._read_single_request_payload(
                        receive,
                        envelope=envelope,
                        inbound_encoding=inbound_encoding,
                        rpc_label="unary RPC" if spec.kind is GrpcMethodKind.UNARY else "server-streaming RPC",
                        responder=responder,
                    )
                else:
                    if asyncio.current_task() is None:
                        await asyncio.sleep(0)
                    read_deadline = asyncio.timeout_at(deadline_at)
                    try:
                        async with read_deadline:
                            unary_payload = await self._read_single_request_payload(
                                receive,
                                envelope=envelope,
                                inbound_encoding=inbound_encoding,
                                rpc_label="unary RPC" if spec.kind is GrpcMethodKind.UNARY else "server-streaming RPC",
                                responder=responder,
                            )
                    except TimeoutError:
                        if not read_deadline.expired():
                            raise
                        if not responder.disconnected:
                            await responder.finish(GrpcStatus.DEADLINE_EXCEEDED, "deadline exceeded")
                        return
            except GrpcError as exc:
                if not responder.disconnected:
                    await responder.finish(exc.status, exc.details, status_details=exc.status_details)
                return
            if responder.disconnected or unary_payload is None:
                return

        chunk_queue: asyncio.Queue[tuple[bytes, bool]] | None = asyncio.Queue(maxsize=1) if is_input_stream else None

        async def _dispatch_inner() -> None:
            async def _terminal() -> None:
                if is_input_stream:
                    assert chunk_queue is not None
                    await self._dispatch_input_stream(
                        spec=spec,
                        chunk_queue=chunk_queue,
                        envelope=envelope,
                        codec=codec,
                        ctx=ctx,
                        responder=responder,
                        inbound_encoding=inbound_encoding,
                        compress_response=compress_response,
                    )
                else:
                    assert unary_payload is not None
                    await self._dispatch_single_input(
                        spec=spec,
                        payload=unary_payload,
                        codec=codec,
                        ctx=ctx,
                        responder=responder,
                        compress_response=compress_response,
                    )

            await self._run_interceptors(spec, ctx, _terminal)

        async def _work() -> None:
            if deadline_at is None:
                await _dispatch_inner()
                return
            deadline_scope = asyncio.timeout_at(deadline_at)
            try:
                async with deadline_scope:
                    await _dispatch_inner()
            except TimeoutError:
                if not deadline_scope.expired():
                    raise
                raise _DeadlineExceededSignal from None

        work_task: asyncio.Task[None] = asyncio.create_task(_work())

        async def _watch_unary_disconnect() -> None:
            if work_task.done():
                return
            try:
                message = await receive()
            except Exception:
                _logger.exception("gRPC ASGI receive failed while watching disconnect")
                if not work_task.done():
                    responder.disconnected = True
                    work_task.cancel()
                return
            if message.get("type") == "http.disconnect" and not work_task.done():
                responder.disconnected = True
                work_task.cancel()

        async def _own_stream_receive() -> None:
            assert chunk_queue is not None
            try:
                while True:
                    if work_task.done():
                        return
                    message = await receive()
                    msg_type = message.get("type")
                    if msg_type == "http.disconnect":
                        if not work_task.done():
                            responder.disconnected = True
                            work_task.cancel()
                        return
                    raw_chunk = message.get("body", b"")
                    chunk_bytes = raw_chunk if isinstance(raw_chunk, bytes) else bytes(raw_chunk)
                    more_body = bool(message.get("more_body", False))
                    await chunk_queue.put((chunk_bytes, more_body))
                    if not more_body:
                        break
                if work_task.done():
                    return
                message = await receive()
                if message.get("type") == "http.disconnect" and not work_task.done():
                    responder.disconnected = True
                    work_task.cancel()
            except Exception:
                _logger.exception("gRPC ASGI receive failed during stream dispatch")
                if not work_task.done():
                    responder.disconnected = True
                    work_task.cancel()

        receive_task: asyncio.Task[None] = asyncio.create_task(
            _own_stream_receive() if is_input_stream else _watch_unary_disconnect()
        )

        try:
            await work_task
        except _DeadlineExceededSignal:
            if not responder.disconnected:
                await responder.finish(GrpcStatus.DEADLINE_EXCEEDED, "deadline exceeded")
        except GrpcError as exc:
            if not responder.disconnected:
                await responder.finish(exc.status, exc.details, status_details=exc.status_details)
        except msgspec.DecodeError as exc:
            if not responder.disconnected:
                await responder.finish(GrpcStatus.INVALID_ARGUMENT, str(exc))
        except asyncio.CancelledError:
            if responder.disconnected:
                return
            raise
        except Exception:
            _logger.exception("gRPC handler raised unhandled exception")
            if not responder.disconnected:
                await responder.finish(GrpcStatus.INTERNAL, "internal server error")
        else:
            if not responder.disconnected:
                await responder.finish(GrpcStatus.OK, "")
        finally:
            await _cancel_and_await(receive_task)
            if not work_task.done():
                await _cancel_and_await(work_task)

    async def _run_interceptors(
        self,
        spec: GrpcMethodSpec,
        ctx: GrpcContext,
        terminal: "Callable[[], Awaitable[None]]",
    ) -> None:
        """Invoke registered interceptors in registration order and unwind in reverse."""
        if not self._interceptors:
            await terminal()
            return

        async def _invoke(index: int) -> None:
            if index == len(self._interceptors):
                await terminal()
                return
            interceptor = self._interceptors[index]
            called = False

            async def _call_next() -> None:
                nonlocal called
                if called:
                    raise GrpcError(
                        GrpcStatus.INTERNAL,
                        "gRPC interceptor invoked call_next more than once",
                    )
                called = True
                await _invoke(index + 1)

            await interceptor(spec, ctx, _call_next)
            if not called:
                raise GrpcError(
                    GrpcStatus.INTERNAL,
                    "gRPC interceptor returned without invoking call_next",
                )

        await _invoke(0)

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

    async def _read_single_request_payload(
        self,
        receive: "Callable[[], Awaitable[dict[str, Any]]]",
        *,
        envelope: str,
        inbound_encoding: str,
        rpc_label: str,
        responder: "_CallResponder",
    ) -> bytes | None:
        """Read and LPM-decode a complete single-request body before invoking unary or server-stream handlers."""
        web_text = WebTextDecoder() if envelope == "web-text" else None
        lpm = LpmDecoder(max_message_bytes=self._max_message_bytes, inbound_encoding=inbound_encoding)
        frames: list[bytes] = []
        while True:
            message = await receive()
            if message.get("type") == "http.disconnect":
                responder.disconnected = True
                return None
            raw_chunk = message.get("body", b"")
            if raw_chunk:
                chunk_bytes = raw_chunk if isinstance(raw_chunk, bytes) else bytes(raw_chunk)
                wire_bytes = web_text.feed(chunk_bytes) if web_text is not None else chunk_bytes
                if wire_bytes:
                    frames.extend(lpm.feed(wire_bytes))
                    if len(frames) > 1:
                        raise GrpcError(GrpcStatus.INVALID_ARGUMENT, f"{rpc_label} requires exactly one request frame")
            if not message.get("more_body", False):
                break
        if web_text is not None:
            web_text.finish()
        lpm.finish()
        if len(frames) != 1:
            raise GrpcError(GrpcStatus.INVALID_ARGUMENT, f"{rpc_label} requires exactly one request frame")
        return frames[0]

    async def _dispatch_single_input(
        self,
        *,
        spec: GrpcMethodSpec,
        payload: bytes,
        codec: str,
        ctx: GrpcContext,
        responder: "_CallResponder",
        compress_response: bool,
    ) -> None:
        """Dispatch a unary or server-streaming method from its decoded single request payload."""
        req_obj = self._decode_message(payload, spec.input_type, codec)
        if spec.kind is GrpcMethodKind.UNARY:
            resp_obj = await (spec.handler(req_obj, ctx) if spec.accepts_context else spec.handler(req_obj))
            encoded = self._encode_response_frame(
                resp_obj,
                spec.output_type,
                codec,
                compress_response=compress_response,
            )
            await responder.send_frame(encoded, final_body=True)
            return

        raw_stream = spec.handler(req_obj, ctx) if spec.accepts_context else spec.handler(req_obj)
        stream_out: AsyncIterable[Any] = await self._resolve_async_iterable(raw_stream)
        await self._pump_output_stream(
            stream_out=stream_out,
            output_type=spec.output_type,
            codec=codec,
            responder=responder,
            compress_response=compress_response,
        )

    async def _dispatch_input_stream(
        self,
        *,
        spec: GrpcMethodSpec,
        chunk_queue: asyncio.Queue[tuple[bytes, bool]],
        envelope: str,
        codec: str,
        ctx: GrpcContext,
        responder: "_CallResponder",
        inbound_encoding: str,
        compress_response: bool,
    ) -> None:
        """Dispatch a client-streaming or bidi-streaming method via the single-owner chunk queue."""
        web_text = WebTextDecoder() if envelope == "web-text" else None
        lpm = LpmDecoder(max_message_bytes=self._max_message_bytes, inbound_encoding=inbound_encoding)
        eof = False

        async def _next_raw_frame() -> bytes | None:
            nonlocal eof
            while True:
                frame = lpm.pop_frame()
                if frame is not None:
                    return frame
                if eof:
                    if web_text is not None:
                        web_text.finish()
                    lpm.finish()
                    return None
                chunk, more_body = await chunk_queue.get()
                if chunk:
                    wire_bytes = web_text.feed(chunk) if web_text is not None else chunk
                    if wire_bytes:
                        lpm.push(wire_bytes)
                if not more_body:
                    eof = True

        async def _iter_requests() -> "AsyncIterator[Any]":
            while (nxt := await _next_raw_frame()) is not None:
                yield self._decode_message(nxt, spec.input_type, codec)

        req_stream = _iter_requests()
        try:
            if spec.kind is GrpcMethodKind.CLIENT_STREAMING:
                resp_obj = await (spec.handler(req_stream, ctx) if spec.accepts_context else spec.handler(req_stream))
                encoded = self._encode_response_frame(
                    resp_obj,
                    spec.output_type,
                    codec,
                    compress_response=compress_response,
                )
                await responder.send_frame(encoded, final_body=True)
                return

            raw_bidi = spec.handler(req_stream, ctx) if spec.accepts_context else spec.handler(req_stream)
            bidi_out: AsyncIterable[Any] = await self._resolve_async_iterable(raw_bidi)
            await self._pump_output_stream(
                stream_out=bidi_out,
                output_type=spec.output_type,
                codec=codec,
                responder=responder,
                compress_response=compress_response,
            )
        finally:
            await _aclose_once(req_stream)

    async def _pump_output_stream(
        self,
        *,
        stream_out: "AsyncIterable[Any]",
        output_type: type[Any],
        codec: str,
        responder: "_CallResponder",
        compress_response: bool,
    ) -> None:
        """Iterate a server or bidi output stream, closing the generator exactly once in ``finally``."""
        try:
            async for item in stream_out:
                chunk = self._encode_response_frame(
                    item,
                    output_type,
                    codec,
                    compress_response=compress_response,
                )
                await responder.send_frame(chunk, final_body=False)
                if responder.disconnected:
                    return
        finally:
            await _aclose_once(stream_out)

    async def _resolve_async_iterable(self, result: Any) -> "AsyncIterable[Any]":
        """Await coroutine wrappers when a streaming handler returns an awaitable async iterable."""
        if inspect.isawaitable(result):
            resolved: AsyncIterable[Any] = await result
            return resolved
        out: AsyncIterable[Any] = result
        return out

    def _encode_response_frame(
        self,
        obj: Any,
        msg_cls: type[Any],
        codec: str,
        *,
        compress_response: bool,
    ) -> bytes:
        """Serialize ``obj``, enforce ``max_message_bytes`` before compression, and wrap in an LPM frame."""
        raw_payload = self._encode_message(obj, msg_cls, codec)
        if self._max_message_bytes is not None and len(raw_payload) > self._max_message_bytes:
            raise GrpcError(
                GrpcStatus.RESOURCE_EXHAUSTED,
                f"gRPC response message length {len(raw_payload)} exceeds max_message_bytes {self._max_message_bytes}",
            )
        return encode_lpm_frame(raw_payload, compressed=compress_response)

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
        if codec == "json":
            if is_struct_type(msg_cls):
                try:
                    return decode_json(payload, type=msg_cls)
                except (msgspec.DecodeError, msgspec.ValidationError, ValueError) as exc:
                    raise GrpcError(GrpcStatus.INVALID_ARGUMENT, str(exc)) from exc
            if _is_google_protobuf_type(msg_cls):
                json_format = import_optional("google.protobuf.json_format")
                if json_format is None:
                    raise GrpcError(GrpcStatus.UNIMPLEMENTED, "google.protobuf.json_format is not available")
                try:
                    text = payload.decode("utf-8")
                    instance = msg_cls()
                    json_format.Parse(text, instance)
                except Exception as exc:
                    raise GrpcError(GrpcStatus.INVALID_ARGUMENT, str(exc)) from exc
                else:
                    return instance
            raise GrpcError(GrpcStatus.UNIMPLEMENTED, f"type {msg_cls.__name__} does not support JSON codec")
        try:
            return decode_msgpack(payload, type=msg_cls)
        except (msgspec.DecodeError, msgspec.ValidationError, ValueError) as exc:
            raise GrpcError(GrpcStatus.INVALID_ARGUMENT, str(exc)) from exc

    def _encode_message(self, obj: Any, msg_cls: type[Any], codec: str) -> bytes:
        if codec == "proto":
            registered = self._proto_codecs.get(msg_cls)
            if registered is not None:
                return bytes(registered[0](obj))
            return bytes(obj.SerializeToString())
        if codec == "json":
            if is_struct_type(msg_cls):
                return encode_json_bytes(obj)
            if _is_google_protobuf_type(msg_cls):
                json_format = import_optional("google.protobuf.json_format")
                if json_format is None:
                    raise GrpcError(GrpcStatus.UNIMPLEMENTED, "google.protobuf.json_format is not available")
                rendered: str = json_format.MessageToJson(obj, indent=None)
                return rendered.encode("utf-8")
            raise GrpcError(GrpcStatus.UNIMPLEMENTED, f"type {msg_cls.__name__} does not support JSON codec")
        return encode_msgpack_bytes(obj)

    def _supports_protobuf(self, msg_cls: type[Any]) -> bool:
        return msg_cls in self._proto_codecs or _is_protobuf_type(msg_cls)

    @staticmethod
    def _supports_msgpack(msg_cls: object) -> bool:
        return is_struct_type(msg_cls)

    @staticmethod
    def _supports_json(msg_cls: object) -> bool:
        return is_struct_type(msg_cls) or _is_google_protobuf_type(msg_cls)

    @staticmethod
    def _format_response_ct(envelope: str, codec: str | None) -> bytes:
        base = _ENVELOPE_MEDIA_PREFIX.get(envelope, b"application/grpc")
        if codec is None:
            return base
        return base + b"+" + codec.encode("ascii")

    def _pre_auth_error_content_type(self, envelope: str, requested_codec: str) -> bytes:
        if requested_codec in _KNOWN_CODECS:
            return self._format_response_ct(envelope, requested_codec)
        if envelope == "native":
            return b"application/grpc"
        return self._format_response_ct(envelope, "proto")

    def _resolve_codec(
        self,
        envelope: str,
        requested_codec: str,
        spec: GrpcMethodSpec | None,
    ) -> tuple[str | None, bytes, GrpcError | None]:
        if spec is None:
            if requested_codec in _KNOWN_CODECS:
                return None, self._format_response_ct(envelope, requested_codec), None
            if envelope == "native":
                return None, b"application/grpc+msgpack", None
            return None, self._format_response_ct(envelope, None), None

        spec_proto = self._supports_protobuf(spec.input_type) and self._supports_protobuf(spec.output_type)
        spec_msgpack = self._supports_msgpack(spec.input_type) and self._supports_msgpack(spec.output_type)
        spec_json = self._supports_json(spec.input_type) and self._supports_json(spec.output_type)
        native_proto = _is_protobuf_type(spec.input_type) and _is_protobuf_type(spec.output_type)

        if requested_codec == "proto":
            if spec_proto:
                return "proto", self._format_response_ct(envelope, "proto"), None
            return (
                None,
                self._format_response_ct(envelope, "proto"),
                GrpcError(GrpcStatus.UNIMPLEMENTED, f"method {spec.full_path} does not support protobuf"),
            )

        if requested_codec == "msgpack":
            if spec_msgpack:
                return "msgpack", self._format_response_ct(envelope, "msgpack"), None
            return (
                None,
                self._format_response_ct(envelope, "msgpack"),
                GrpcError(GrpcStatus.UNIMPLEMENTED, f"method {spec.full_path} does not support msgpack"),
            )

        if requested_codec == "json":
            if spec_json:
                return "json", self._format_response_ct(envelope, "json"), None
            return (
                None,
                self._format_response_ct(envelope, "json"),
                GrpcError(GrpcStatus.UNIMPLEMENTED, f"method {spec.full_path} does not support json"),
            )

        if requested_codec == "auto":
            if native_proto:
                return "proto", self._format_response_ct(envelope, "proto"), None
            if spec_msgpack:
                return "msgpack", self._format_response_ct(envelope, "msgpack"), None
            if spec_proto:
                return "proto", self._format_response_ct(envelope, "proto"), None
            if spec_json:
                return "json", self._format_response_ct(envelope, "json"), None
            return (
                None,
                self._format_response_ct(envelope, None),
                GrpcError(GrpcStatus.UNIMPLEMENTED, f"no supported codec for {spec.full_path}"),
            )

        return (
            None,
            self._format_response_ct(envelope, None),
            GrpcError(
                GrpcStatus.UNIMPLEMENTED,
                f"unsupported gRPC codec: {requested_codec}",
            ),
        )

    def _extract_content_type(self, headers: list[tuple[bytes, bytes]]) -> str:
        """Extract the raw inbound ``content-type`` header or default to ``application/grpc``."""
        for name, value in headers:
            if name.lower() == b"content-type":
                text = value.decode("latin-1").strip()
                if text:
                    return text
        return "application/grpc"

    def _build_context(
        self,
        scope: dict[str, Any],
        raw_headers: list[tuple[bytes, bytes]],
        *,
        agent_context: AgentContext | None = None,
        principal: "AuthenticatedPrincipal | None" = None,
    ) -> GrpcContext:
        """Build a ``GrpcContext`` with repeated and decoded binary metadata and validated timeout."""
        client = scope.get("client")
        peer = f"{client[0]}:{client[1]}" if isinstance(client, tuple | list) and len(client) >= 2 else ""
        metadata, metadata_items, timeout_seconds = parse_grpc_metadata(raw_headers)
        return GrpcContext(
            peer=peer,
            metadata=metadata,
            timeout_seconds=timeout_seconds,
            agent_context=agent_context,
            principal=principal,
            metadata_items=metadata_items,
        )


class _DeadlineExceededSignal(Exception):
    """Internal control-flow signal raised when an active call deadline expires."""


class _CallResponder:
    """Per-call ASGI response writer delaying start until first output or terminal finish."""

    __slots__ = (
        "_body_streamed",
        "_compress_response",
        "_ctx",
        "_envelope",
        "_finished",
        "_response_ct",
        "_send",
        "_started",
        "disconnected",
    )

    def __init__(
        self,
        send: "Callable[[dict[str, Any]], Awaitable[None]]",
        *,
        envelope: str,
        response_ct: bytes,
        compress_response: bool,
        ctx: GrpcContext | None,
    ) -> None:
        self._send = send
        self._envelope = envelope
        self._response_ct = response_ct
        self._compress_response = compress_response
        self._ctx = ctx
        self._started = False
        self._finished = False
        self._body_streamed = False
        self.disconnected = False

    async def ensure_started(self) -> bool:
        """Emit ``http.response.start`` once with initial metadata and return whether the stream remains open."""
        if self.disconnected:
            return False
        if self._started:
            return True
        self._started = True
        headers: list[tuple[bytes, bytes]] = [(b"content-type", self._response_ct)]
        if self._compress_response:
            headers.append((b"grpc-encoding", b"gzip"))
        if self._ctx is not None:
            self._ctx._mark_initial_metadata_sent()
            for name, value in self._ctx.initial_metadata:
                headers.append(encode_grpc_metadata_pair(name, value))
        event: dict[str, Any] = {
            "type": "http.response.start",
            "status": 200,
            "headers": headers,
        }
        if self._envelope == "native":
            event["trailers"] = True
        return await self._safe_send(event)

    async def send_frame(self, lpm_frame: bytes, *, final_body: bool = False) -> None:
        """Emit one encoded data frame using the negotiated native or gRPC-Web wire envelope."""
        if self.disconnected or self._finished:
            return
        if not await self.ensure_started():
            return
        if self._envelope == "native":
            self._body_streamed = not final_body
            await self._safe_send(
                {
                    "type": "http.response.body",
                    "body": lpm_frame,
                    "more_body": not final_body,
                }
            )
            return
        wire_chunk = base64.b64encode(lpm_frame) if self._envelope == "web-text" else lpm_frame
        self._body_streamed = True
        await self._safe_send(
            {
                "type": "http.response.body",
                "body": wire_chunk,
                "more_body": True,
            }
        )

    async def finish(
        self,
        status: GrpcStatus,
        details: str,
        *,
        status_details: bytes | None = None,
    ) -> None:
        """Emit terminal status and trailing metadata exactly once unless the peer disconnected."""
        if self._finished or self.disconnected:
            return
        self._finished = True
        if not await self.ensure_started():
            return
        trailer_headers: list[tuple[bytes, bytes]] = [(b"grpc-status", str(int(status)).encode("ascii"))]
        if details:
            trailer_headers.append((b"grpc-message", percent_encode_grpc_message(details)))
        if status_details is not None:
            trailer_headers.append((b"grpc-status-details-bin", base64.b64encode(status_details).rstrip(b"=")))
        if self._ctx is not None:
            for name, value in self._ctx.trailing_metadata:
                trailer_headers.append(encode_grpc_metadata_pair(name, value))
        if self._envelope == "native":
            if self._body_streamed:
                self._body_streamed = False
                if not await self._safe_send({"type": "http.response.body", "body": b"", "more_body": False}):
                    return
            await self._safe_send(
                {
                    "type": "http.response.trailers",
                    "headers": trailer_headers,
                    "more_trailers": False,
                }
            )
            return
        trailer_frame = web_trailers(trailer_headers)
        wire_trailer = base64.b64encode(trailer_frame) if self._envelope == "web-text" else trailer_frame
        await self._safe_send(
            {
                "type": "http.response.body",
                "body": wire_trailer,
                "more_body": False,
            }
        )

    async def _safe_send(self, event: dict[str, Any]) -> bool:
        try:
            await self._send(event)
        except ConnectionResetError:
            self.disconnected = True
            return False
        else:
            return not self.disconnected


async def _cancel_and_await(task: asyncio.Task[Any]) -> None:
    """Cancel an owned task if incomplete and await its completion cleanly."""
    if not task.done():
        task.cancel()
    current = asyncio.current_task()
    cancelling_before = current.cancelling() if current is not None else 0
    try:
        await task
    except asyncio.CancelledError:
        if current is not None and current.cancelling() > cancelling_before:
            raise
    except Exception:
        _logger.exception("gRPC background task raised unexpected exception during cleanup")


async def _aclose_once(stream: Any) -> None:
    """Close an async generator or async iterator if it exposes ``aclose``."""
    aclose = getattr(stream, "aclose", None)
    if callable(aclose):
        result = aclose()
        if inspect.isawaitable(result):
            await result


_ASYNC_STREAM_ORIGINS = (
    collections.abc.AsyncIterator,
    collections.abc.AsyncIterable,
    collections.abc.AsyncGenerator,
)
_KNOWN_CODECS = frozenset({"proto", "msgpack", "json"})
_ENVELOPE_MEDIA_PREFIX: dict[str, bytes] = {
    "native": b"application/grpc",
    "web-binary": b"application/grpc-web",
    "web-text": b"application/grpc-web-text",
}


def _is_protobuf_type(candidate: Any) -> bool:
    """Return True if candidate is a Protobuf message class exposing SerializeToString and FromString."""
    return (
        isinstance(candidate, type)
        and callable(getattr(candidate, "SerializeToString", None))
        and callable(getattr(candidate, "FromString", None))
    )


def _is_google_protobuf_type(candidate: Any) -> bool:
    """Return True if candidate is a ``google.protobuf`` message class with a ``DESCRIPTOR``."""
    return _is_protobuf_type(candidate) and getattr(candidate, "DESCRIPTOR", None) is not None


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
