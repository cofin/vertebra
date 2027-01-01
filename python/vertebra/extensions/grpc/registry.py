"""gRPC method decorator, service registry, and ASGI dispatcher."""

import asyncio
import base64
import collections.abc
import inspect
import logging
from typing import TYPE_CHECKING, Any, cast, get_args, get_origin, get_type_hints

import msgspec

from vertebra._vertebra import encode_gemini_embed_grpc_response_frame
from vertebra.agent.core.context import AgentContext, bind_agent_context, reset_agent_context
from vertebra.agent.core.identity import caller_identity_from_principal, extract_bearer_token
from vertebra.di import Provider
from vertebra.embeddings import Embedder, RemoteEmbedRequest, RemoteEmbedResponse
from vertebra.extensions.grpc.discovery import (
    GrpcHealthService,
    GrpcReflectionService,
    register_health_service,
    register_reflection_service,
)
from vertebra.extensions.grpc.framing import WebTextDecoder, parse_media_type, web_trailers
from vertebra.extensions.grpc.status import (
    GrpcContext,
    GrpcError,
    GrpcInterceptor,
    GrpcMethodKind,
    GrpcMethodSpec,
    GrpcStatus,
)
from vertebra.framework.plugins import InitPlugin
from vertebra.framework.security import JWKSConfig, JWKSVerifier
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
from vertebra.utils.type_guards import is_msgspec_struct_type

if TYPE_CHECKING:
    from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Coroutine, Generator, Sequence

    from vertebra.extensions.grpc.status import GrpcDecoratedCallable
    from vertebra.framework.app import Vertebra
    from vertebra.framework.config import AppConfig
    from vertebra.framework.security import AuthenticatedPrincipal

__all__ = (
    "GrpcInterceptor",
    "GrpcPlugin",
    "GrpcServiceRegistry",
    "create_embedding_grpc_service",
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
        raw_input, raw_output = hints.get(params[0].name), hints.get("return")
        if raw_input is None or raw_output is None:
            raise TypeError(f"@grpc_method handler {fn.__name__!r} requires input and return type annotations")

        client_streaming, input_struct = _unwrap_stream_type(raw_input)
        server_streaming, output_struct = _unwrap_stream_type(raw_output)
        rpc_name = name or pascalize(fn.__name__)
        qualified_service = f"{package}.{service}" if package else service

        fn.__dict__["__grpc_method__"] = GrpcMethodSpec(
            service=service,
            package=package,
            method_name=rpc_name,
            full_path=f"/{qualified_service}/{rpc_name}",
            kind=_KIND_BY_STREAM_FLAGS[(client_streaming, server_streaming)],
            input_type=input_struct,
            output_type=output_struct,
            handler=fn,
            accepts_context=len(params) == 2,
        )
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
        "_supported_codecs",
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
            raise ValueError("max_message_bytes must be a positive integer or None")
        self._max_message_bytes = None if max_message_bytes is None else int(max_message_bytes)
        self._jwks_verifier = jwks_verifier
        self._auth_required = auth_required
        self._compression = compression
        self._interceptors: tuple[GrpcInterceptor, ...] = tuple(interceptors)
        self._mount_prefix = mount_prefix.rstrip("/")
        self._methods: dict[str, GrpcMethodSpec] = {}
        self._proto_codecs: dict[type[Any], tuple[Callable[[Any], bytes], Callable[[bytes], Any]]] = {}
        self._supported_codecs: dict[str, dict[str, bool]] = {}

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
        self._supported_codecs.clear()

    def register(self, handler: "Callable[..., Any]") -> GrpcMethodSpec:
        """Register a ``@grpc_method``-decorated callable and return its ``GrpcMethodSpec``."""
        spec: GrpcMethodSpec | None = getattr(handler, "__grpc_method__", None)
        if spec is None:
            raise ValueError(f"Handler {handler!r} is not decorated with @grpc_method")
        self._methods[spec.full_path] = spec
        self._supported_codecs.pop(spec.full_path, None)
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

        envelope, requested_codec = "native", "auto"
        media_error: GrpcError | None = None
        try:
            envelope, requested_codec = parse_media_type(self._extract_content_type(raw_headers))
        except GrpcError as exc:
            media_error = exc

        inbound_encoding, accept_encodings = extract_grpc_encodings(raw_headers)
        agent_ctx: AgentContext | None = None
        principal: AuthenticatedPrincipal | None = None
        pre_error: GrpcError | None = None

        if method != "POST":
            pre_error = GrpcError(GrpcStatus.UNIMPLEMENTED, f"unsupported HTTP method {method}")
        elif self._jwks_verifier is not None or self._auth_required:
            try:
                agent_ctx, principal = await self._authenticate_request(raw_headers)
            except GrpcError as exc:
                pre_error = exc

        if pre_error is not None:
            await _finish_immediate_error(
                send, envelope, self._pre_auth_error_content_type(envelope, requested_codec), pre_error
            )
            return

        spec = self._methods.get(path)
        codec, response_ct, codec_error = (
            (None, b"application/grpc", media_error)
            if media_error is not None
            else self._resolve_codec(envelope, requested_codec, spec)
        )
        pre_error = self._check_dispatch_errors(path, envelope, inbound_encoding, spec, codec, media_error, codec_error)

        ctx: GrpcContext | None = None
        if pre_error is None:
            try:
                ctx = self._build_context(scope, raw_headers, agent_context=agent_ctx, principal=principal)
            except GrpcError as exc:
                pre_error = exc

        if pre_error is not None or spec is None or codec is None or ctx is None:
            err = pre_error or GrpcError(GrpcStatus.UNIMPLEMENTED, f"unknown method {path}")
            await _finish_immediate_error(send, envelope, response_ct, err, ctx=ctx)
            return

        compress_response = self._compression and "gzip" in accept_encodings
        responder = _CallResponder(
            send, envelope=envelope, response_ct=response_ct, compress_response=compress_response, ctx=ctx
        )
        ctx_token = bind_agent_context(agent_ctx) if agent_ctx is not None else None
        try:
            await self._execute_with_lifecycle(
                spec, receive, envelope, codec, ctx, responder, inbound_encoding, compress_response
            )
        finally:
            if ctx_token is not None:
                reset_agent_context(ctx_token)

    @staticmethod
    def _check_dispatch_errors(
        path: str,
        envelope: str,
        inbound_encoding: str,
        spec: GrpcMethodSpec | None,
        codec: str | None,
        media_error: GrpcError | None,
        codec_error: GrpcError | None,
    ) -> GrpcError | None:
        if media_error is not None:
            return media_error
        if spec is None:
            return GrpcError(GrpcStatus.UNIMPLEMENTED, f"unknown method {path}")
        if envelope != "native" and spec.kind in _CLIENT_STREAM_KINDS:
            return GrpcError(GrpcStatus.UNIMPLEMENTED, f"gRPC-Web does not support {spec.kind.value} RPCs")
        if codec_error is not None:
            return codec_error
        if codec is None:
            return GrpcError(GrpcStatus.UNIMPLEMENTED, f"unsupported codec for {path}")
        if inbound_encoding not in SUPPORTED_GRPC_ENCODINGS:
            return GrpcError(GrpcStatus.UNIMPLEMENTED, f"unsupported grpc-encoding: {inbound_encoding}")
        return None

    async def _execute_with_lifecycle(
        self,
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
        is_input_stream = spec.kind in _CLIENT_STREAM_KINDS
        deadline_at = (
            asyncio.get_running_loop().time() + ctx.timeout_seconds if ctx.timeout_seconds is not None else None
        )
        outer_task = asyncio.current_task()
        outer_cancelling_before = outer_task.cancelling() if outer_task is not None else 0
        try:
            unary_payload: bytes | None = None
            if not is_input_stream:
                rpc_label = "unary RPC" if spec.kind is GrpcMethodKind.UNARY else "server-streaming RPC"
                unary_payload = await _run_with_deadline(
                    self._read_single_request_payload(receive, envelope, inbound_encoding, rpc_label, responder),
                    deadline_at,
                )
                if responder.disconnected or unary_payload is None:
                    return

            unary_task: asyncio.Task[Any] | None = None
            if spec.kind is GrpcMethodKind.UNARY:
                unary_task = asyncio.current_task()

            if spec.kind is GrpcMethodKind.UNARY and unary_task is not None:
                await self._execute_unary_direct(
                    spec,
                    _require_value(unary_payload, "Unary gRPC dispatch requires a request payload"),
                    codec,
                    ctx,
                    responder,
                    compress_response,
                    receive,
                    deadline_at,
                    unary_task,
                )
            else:
                await self._execute_streaming_lifecycle(
                    spec,
                    is_input_stream,
                    unary_payload,
                    receive,
                    envelope,
                    codec,
                    ctx,
                    responder,
                    inbound_encoding,
                    compress_response,
                    deadline_at,
                )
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
            task = asyncio.current_task()
            if responder.disconnected and (task is None or task.cancelling() <= outer_cancelling_before):
                return
            raise
        except Exception:
            _logger.exception("gRPC handler raised unhandled exception")
            if not responder.disconnected:
                await responder.finish(GrpcStatus.INTERNAL, "internal server error")
        else:
            if not responder.disconnected:
                await responder.finish(GrpcStatus.OK, "")

    async def _execute_unary_direct(
        self,
        spec: GrpcMethodSpec,
        payload: bytes,
        codec: str,
        ctx: GrpcContext,
        responder: "_CallResponder",
        compress_response: bool,
        receive: "Callable[[], Awaitable[dict[str, Any]]]",
        deadline_at: float | None,
        current_task: asyncio.Task[Any],
    ) -> None:
        """Execute a unary RPC in ``current_task``, spawning a disconnect watcher only on suspension."""
        if deadline_at is not None and asyncio.get_running_loop().time() >= deadline_at:
            raise _DeadlineExceededSignal

        if not self._interceptors:
            coro: Coroutine[Any, Any, None] = self._dispatch_single_input(
                spec, payload, codec, ctx, responder, compress_response
            )
        else:
            coro = self._run_interceptors(
                spec,
                ctx,
                lambda: self._dispatch_single_input(spec, payload, codec, ctx, responder, compress_response),
            )

        receive_task: asyncio.Task[None] | None = None
        cancelling_before = current_task.cancelling()
        disconnect_cancelled = False
        disconnect_uncancelled = False
        work_done = False

        try:
            try:
                first_yield = coro.send(None)
            except StopIteration:
                work_done = True
                return

            def _is_work_done() -> bool:
                return work_done

            async def _watch_disconnect() -> None:
                nonlocal disconnect_cancelled
                if _is_work_done():
                    return
                try:
                    message = await receive()
                except Exception:
                    _logger.exception("gRPC ASGI receive failed while watching disconnect")
                    disconnected = True
                else:
                    disconnected = message.get("type") == "http.disconnect"
                if disconnected and not _is_work_done() and not current_task.done():
                    responder.disconnected = True
                    disconnect_cancelled = True
                    current_task.cancel()

            receive_task = asyncio.create_task(_watch_disconnect())

            await _run_with_deadline(_ResumedCoroutine(coro, first_yield), deadline_at)
            work_done = True
        except asyncio.CancelledError:
            work_done = True
            if disconnect_cancelled:
                if current_task.cancelling() > cancelling_before:
                    current_task.uncancel()
                    disconnect_uncancelled = True
                if current_task.cancelling() > cancelling_before:
                    raise
                return
            raise
        finally:
            work_done = True
            if disconnect_cancelled and not disconnect_uncancelled and current_task.cancelling() > cancelling_before:
                current_task.uncancel()
            coro.close()
            if receive_task is not None:
                await _cancel_and_await(receive_task)

    async def _execute_streaming_lifecycle(
        self,
        spec: GrpcMethodSpec,
        is_input_stream: bool,
        unary_payload: bytes | None,
        receive: "Callable[[], Awaitable[dict[str, Any]]]",
        envelope: str,
        codec: str,
        ctx: GrpcContext,
        responder: "_CallResponder",
        inbound_encoding: str,
        compress_response: bool,
        deadline_at: float | None,
    ) -> None:
        chunk_queue: asyncio.Queue[tuple[bytes, bool]] | None = asyncio.Queue(maxsize=1) if is_input_stream else None

        async def _terminal() -> None:
            if is_input_stream:
                await self._dispatch_input_stream(
                    spec,
                    _require_value(chunk_queue, "Streaming gRPC input requires a chunk queue"),
                    envelope,
                    codec,
                    ctx,
                    responder,
                    inbound_encoding,
                    compress_response,
                )
            else:
                await self._dispatch_single_input(
                    spec,
                    _require_value(unary_payload, "Single-input gRPC dispatch requires a request payload"),
                    codec,
                    ctx,
                    responder,
                    compress_response,
                )

        async def _work() -> None:
            run_coro = self._run_interceptors(spec, ctx, _terminal) if self._interceptors else _terminal()
            await _run_with_deadline(run_coro, deadline_at)

        work_task: asyncio.Task[None] = asyncio.create_task(_work())

        async def _receive_loop() -> None:
            try:
                if is_input_stream:
                    active_queue = _require_value(chunk_queue, "Streaming gRPC receive loop requires a chunk queue")
                    while not work_task.done():
                        message = await receive()
                        if message.get("type") == "http.disconnect":
                            _cancel_on_disconnect(work_task, responder)
                            return
                        raw_chunk = message.get("body", b"")
                        chunk_bytes = raw_chunk if isinstance(raw_chunk, bytes) else bytes(raw_chunk)
                        more_body = bool(message.get("more_body", False))
                        await active_queue.put((chunk_bytes, more_body))
                        if not more_body:
                            break
                if not work_task.done():
                    message = await receive()
                    if message.get("type") == "http.disconnect":
                        _cancel_on_disconnect(work_task, responder)
            except Exception:
                _logger.exception("gRPC ASGI receive failed during stream dispatch")
                _cancel_on_disconnect(work_task, responder)

        receive_task: asyncio.Task[None] = asyncio.create_task(_receive_loop())
        try:
            await work_task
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
            called = False

            async def _call_next() -> None:
                nonlocal called
                if called:
                    raise GrpcError(GrpcStatus.INTERNAL, "gRPC interceptor invoked call_next more than once")
                called = True
                await _invoke(index + 1)

            await self._interceptors[index](spec, ctx, _call_next)
            if not called:
                raise GrpcError(GrpcStatus.INTERNAL, "gRPC interceptor returned without invoking call_next")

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
        return (
            AgentContext(
                identity=caller_identity_from_principal(principal),
                metadata={"claims": dict(principal.claims), "principal": principal},
            ),
            principal,
        )

    async def _read_single_request_payload(
        self,
        receive: "Callable[[], Awaitable[dict[str, Any]]]",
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

    async def _invoke_and_respond(
        self,
        spec: GrpcMethodSpec,
        arg: Any,
        codec: str,
        ctx: GrpcContext,
        responder: "_CallResponder",
        compress_response: bool,
    ) -> None:
        raw_result = spec.handler(arg, ctx) if spec.accepts_context else spec.handler(arg)
        if spec.kind in _SERVER_STREAM_KINDS:
            stream_out: AsyncIterable[Any] = await raw_result if inspect.isawaitable(raw_result) else raw_result
            try:
                async for item in stream_out:
                    chunk = self._encode_response_frame(
                        item, spec.output_type, codec, compress_response=compress_response
                    )
                    await responder.send_frame(chunk, final_body=False)
                    if responder.disconnected:
                        return
            finally:
                await _aclose_once(stream_out)
            return

        resp_obj = await raw_result
        encoded = self._encode_response_frame(resp_obj, spec.output_type, codec, compress_response=compress_response)
        await responder.send_frame(encoded, final_body=True)

    async def _dispatch_single_input(
        self,
        spec: GrpcMethodSpec,
        payload: bytes,
        codec: str,
        ctx: GrpcContext,
        responder: "_CallResponder",
        compress_response: bool,
    ) -> None:
        req_obj = self._decode_message(payload, spec.input_type, codec)
        await self._invoke_and_respond(spec, req_obj, codec, ctx, responder, compress_response)

    async def _dispatch_input_stream(
        self,
        spec: GrpcMethodSpec,
        chunk_queue: asyncio.Queue[tuple[bytes, bool]],
        envelope: str,
        codec: str,
        ctx: GrpcContext,
        responder: "_CallResponder",
        inbound_encoding: str,
        compress_response: bool,
    ) -> None:
        web_text = WebTextDecoder() if envelope == "web-text" else None
        lpm = LpmDecoder(max_message_bytes=self._max_message_bytes, inbound_encoding=inbound_encoding)
        eof = False

        async def _iter_requests() -> "AsyncIterator[Any]":
            nonlocal eof
            while True:
                frame = lpm.pop_frame()
                if frame is not None:
                    yield self._decode_message(frame, spec.input_type, codec)
                    continue
                if eof:
                    if web_text is not None:
                        web_text.finish()
                    lpm.finish()
                    return
                chunk, more_body = await chunk_queue.get()
                if chunk:
                    wire_bytes = web_text.feed(chunk) if web_text is not None else chunk
                    if wire_bytes:
                        lpm.push(wire_bytes)
                if not more_body:
                    eof = True

        req_stream = _iter_requests()
        try:
            await self._invoke_and_respond(spec, req_stream, codec, ctx, responder, compress_response)
        finally:
            await _aclose_once(req_stream)

    def _encode_response_frame(
        self,
        obj: Any,
        msg_cls: type[Any],
        codec: str,
        *,
        compress_response: bool,
    ) -> bytes:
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
            decoder = registered[1] if registered is not None else msg_cls.FromString
            try:
                return decoder(payload)
            except Exception as exc:
                raise GrpcError(GrpcStatus.INVALID_ARGUMENT, str(exc)) from exc
        if codec == "json":
            if is_msgspec_struct_type(msg_cls):
                try:
                    return decode_json(payload, type=msg_cls)
                except (msgspec.DecodeError, msgspec.ValidationError, ValueError) as exc:
                    raise GrpcError(GrpcStatus.INVALID_ARGUMENT, str(exc)) from exc
            if _is_google_protobuf_type(msg_cls):
                json_format = _require_protobuf_json_format()
                try:
                    instance = msg_cls()
                    json_format.Parse(payload.decode("utf-8"), instance)
                except Exception as exc:
                    raise GrpcError(GrpcStatus.INVALID_ARGUMENT, str(exc)) from exc
                return instance
            raise GrpcError(GrpcStatus.UNIMPLEMENTED, f"type {msg_cls.__name__} does not support JSON codec")
        try:
            return decode_msgpack(payload, type=msg_cls)
        except (msgspec.DecodeError, msgspec.ValidationError, ValueError) as exc:
            raise GrpcError(GrpcStatus.INVALID_ARGUMENT, str(exc)) from exc

    def _encode_message(self, obj: Any, msg_cls: type[Any], codec: str) -> bytes:
        if codec == "proto":
            registered = self._proto_codecs.get(msg_cls)
            return bytes(registered[0](obj) if registered is not None else obj.SerializeToString())
        if codec == "json":
            if is_msgspec_struct_type(msg_cls):
                return encode_json_bytes(obj)
            if _is_google_protobuf_type(msg_cls):
                rendered: str = _require_protobuf_json_format().MessageToJson(obj, indent=None)
                return rendered.encode("utf-8")
            raise GrpcError(GrpcStatus.UNIMPLEMENTED, f"type {msg_cls.__name__} does not support JSON codec")
        return encode_msgpack_bytes(obj)

    def _supports_protobuf(self, msg_cls: type[Any]) -> bool:
        return msg_cls in self._proto_codecs or _is_protobuf_type(msg_cls)

    @staticmethod
    def _format_response_ct(envelope: str, codec: str | None) -> bytes:
        base = _ENVELOPE_MEDIA_PREFIX.get(envelope, b"application/grpc")
        return base if codec is None else base + b"+" + codec.encode("ascii")

    def _pre_auth_error_content_type(self, envelope: str, requested_codec: str) -> bytes:
        if requested_codec in _KNOWN_CODECS:
            return self._format_response_ct(envelope, requested_codec)
        return b"application/grpc" if envelope == "native" else self._format_response_ct(envelope, "proto")

    def _resolve_codec(
        self,
        envelope: str,
        requested_codec: str,
        spec: GrpcMethodSpec | None,
    ) -> tuple[str | None, bytes, GrpcError | None]:
        if spec is None:
            if requested_codec in _KNOWN_CODECS:
                return None, self._format_response_ct(envelope, requested_codec), None
            return (
                None,
                b"application/grpc+msgpack" if envelope == "native" else self._format_response_ct(envelope, None),
                None,
            )

        supported = self._supported_codecs.get(spec.full_path)
        if supported is None:
            supported = {
                "proto": self._supports_protobuf(spec.input_type) and self._supports_protobuf(spec.output_type),
                "msgpack": is_msgspec_struct_type(spec.input_type) and is_msgspec_struct_type(spec.output_type),
                "json": (is_msgspec_struct_type(spec.input_type) or _is_google_protobuf_type(spec.input_type))
                and (is_msgspec_struct_type(spec.output_type) or _is_google_protobuf_type(spec.output_type)),
            }
            self._supported_codecs[spec.full_path] = supported
        if requested_codec in supported:
            ct = self._format_response_ct(envelope, requested_codec)
            if supported[requested_codec]:
                return requested_codec, ct, None
            label = "protobuf" if requested_codec == "proto" else requested_codec
            return None, ct, GrpcError(GrpcStatus.UNIMPLEMENTED, f"method {spec.full_path} does not support {label}")

        if requested_codec == "auto":
            if _is_protobuf_type(spec.input_type) and _is_protobuf_type(spec.output_type):
                return "proto", self._format_response_ct(envelope, "proto"), None
            for candidate in ("msgpack", "proto", "json"):
                if supported[candidate]:
                    return candidate, self._format_response_ct(envelope, candidate), None
            return (
                None,
                self._format_response_ct(envelope, None),
                GrpcError(GrpcStatus.UNIMPLEMENTED, f"no supported codec for {spec.full_path}"),
            )

        return (
            None,
            self._format_response_ct(envelope, None),
            GrpcError(GrpcStatus.UNIMPLEMENTED, f"unsupported gRPC codec: {requested_codec}"),
        )

    @staticmethod
    def _extract_content_type(headers: list[tuple[bytes, bytes]]) -> str:
        for name, value in headers:
            if name.lower() == b"content-type":
                text = value.decode("latin-1").strip()
                if text:
                    return text
        return "application/grpc"

    @staticmethod
    def _build_context(
        scope: dict[str, Any],
        raw_headers: list[tuple[bytes, bytes]],
        *,
        agent_context: AgentContext | None = None,
        principal: "AuthenticatedPrincipal | None" = None,
    ) -> GrpcContext:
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
            headers.extend(encode_grpc_metadata_pair(name, value) for name, value in self._ctx.initial_metadata)
        event: dict[str, Any] = {"type": "http.response.start", "status": 200, "headers": headers}
        if self._envelope == "native":
            event["trailers"] = True
        return await self._safe_send(event)

    async def send_frame(self, lpm_frame: bytes, *, final_body: bool = False) -> None:
        """Emit one encoded data frame using the negotiated native or gRPC-Web wire envelope."""
        if self.disconnected or self._finished or not await self.ensure_started():
            return
        if self._envelope == "native":
            self._body_streamed = not final_body
            await self._safe_send({"type": "http.response.body", "body": lpm_frame, "more_body": not final_body})
            return
        wire_chunk = base64.b64encode(lpm_frame) if self._envelope == "web-text" else lpm_frame
        self._body_streamed = True
        await self._safe_send({"type": "http.response.body", "body": wire_chunk, "more_body": True})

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
            trailer_headers.extend(
                encode_grpc_metadata_pair(name, value) for name, value in self._ctx.trailing_metadata
            )
        if self._envelope == "native":
            if self._body_streamed:
                self._body_streamed = False
                if not await self._safe_send({"type": "http.response.body", "body": b"", "more_body": False}):
                    return
            await self._safe_send(
                {"type": "http.response.trailers", "headers": trailer_headers, "more_trailers": False}
            )
            return
        trailer_frame = web_trailers(trailer_headers)
        wire_trailer = base64.b64encode(trailer_frame) if self._envelope == "web-text" else trailer_frame
        await self._safe_send({"type": "http.response.body", "body": wire_trailer, "more_body": False})

    async def _safe_send(self, event: dict[str, Any]) -> bool:
        try:
            await self._send(event)
        except ConnectionResetError:
            self.disconnected = True
            return False
        else:
            return not self.disconnected


async def _run_with_deadline[T](awaitable: "Awaitable[T]", deadline_at: float | None) -> T:
    if deadline_at is None:
        return await awaitable
    try:
        return await _await_with_deadline_scope(awaitable, deadline_at)
    finally:
        _close_awaitable(awaitable)


async def _await_with_deadline_scope[T](awaitable: "Awaitable[T]", deadline_at: float) -> T:
    scope = asyncio.timeout_at(deadline_at)
    try:
        async with scope:
            return await awaitable
    except TimeoutError:
        if not scope.expired():
            raise
        raise _DeadlineExceededSignal from None


def _close_awaitable(awaitable: object) -> None:
    if inspect.iscoroutine(awaitable) or isinstance(awaitable, _ResumedCoroutine):
        awaitable.close()


async def _finish_immediate_error(
    send: "Callable[[dict[str, Any]], Awaitable[None]]",
    envelope: str,
    response_ct: bytes,
    err: GrpcError,
    *,
    ctx: GrpcContext | None = None,
) -> None:
    responder = _CallResponder(send, envelope=envelope, response_ct=response_ct, compress_response=False, ctx=ctx)
    await responder.finish(err.status, err.details, status_details=err.status_details)


def _cancel_on_disconnect(work_task: asyncio.Task[None], responder: _CallResponder) -> None:
    if not work_task.done():
        responder.disconnected = True
        work_task.cancel()


class _ResumedCoroutine:
    """Awaitable iterator resuming a coroutine that already yielded ``first_yield``."""

    __slots__ = ("_coro", "_first", "_primed")

    def __init__(self, coro: "Coroutine[Any, Any, None]", first_yield: Any) -> None:
        self._coro = coro
        self._first = first_yield
        self._primed = False

    def __await__(self) -> "Generator[Any, Any, None]":
        return cast("Generator[Any, Any, None]", self)

    def __iter__(self) -> "_ResumedCoroutine":
        return self

    def __next__(self) -> Any:
        return self.send(None)

    def send(self, value: Any) -> Any:
        if not self._primed:
            self._primed = True
            first = self._first
            self._first = None
            return first
        return self._coro.send(value)

    def throw(self, *args: Any) -> Any:
        return self._coro.throw(*args)

    def close(self) -> None:
        self._coro.close()


def _require_protobuf_json_format() -> Any:
    json_format = import_optional("google.protobuf.json_format")
    if json_format is None:
        raise GrpcError(GrpcStatus.UNIMPLEMENTED, "google.protobuf.json_format is not available")
    return json_format


async def _cancel_and_await(task: asyncio.Task[Any]) -> None:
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
_KIND_BY_STREAM_FLAGS = {
    (False, False): GrpcMethodKind.UNARY,
    (False, True): GrpcMethodKind.SERVER_STREAMING,
    (True, False): GrpcMethodKind.CLIENT_STREAMING,
    (True, True): GrpcMethodKind.BIDI_STREAMING,
}
_CLIENT_STREAM_KINDS = (GrpcMethodKind.CLIENT_STREAMING, GrpcMethodKind.BIDI_STREAMING)
_SERVER_STREAM_KINDS = (GrpcMethodKind.SERVER_STREAMING, GrpcMethodKind.BIDI_STREAMING)
_KNOWN_CODECS = frozenset({"proto", "msgpack", "json"})
_ENVELOPE_MEDIA_PREFIX: dict[str, bytes] = {
    "native": b"application/grpc",
    "web-binary": b"application/grpc-web",
    "web-text": b"application/grpc-web-text",
}


def _is_protobuf_type(candidate: Any) -> bool:
    return (
        isinstance(candidate, type)
        and callable(getattr(candidate, "SerializeToString", None))
        and callable(getattr(candidate, "FromString", None))
    )


def _is_google_protobuf_type(candidate: Any) -> bool:
    return _is_protobuf_type(candidate) and getattr(candidate, "DESCRIPTOR", None) is not None


def _unwrap_stream_type(annotation: Any) -> tuple[bool, type[Any]]:
    if get_origin(annotation) in _ASYNC_STREAM_ORIGINS:
        args = get_args(annotation)
        if not args:
            raise TypeError(
                f"Streaming gRPC annotation {annotation!r} must specify a msgspec.Struct or Protobuf item type"
            )
        inner = args[0]
        if is_msgspec_struct_type(inner) or _is_protobuf_type(inner):
            return True, inner
        raise TypeError(f"Streaming gRPC item type {inner!r} must be a msgspec.Struct or Protobuf message class")

    if is_msgspec_struct_type(annotation) or _is_protobuf_type(annotation):
        return False, annotation

    raise TypeError(
        f"gRPC message annotation {annotation!r} must be a msgspec.Struct, Protobuf message, or AsyncIterator[Message]"
    )


def create_embedding_grpc_service(embedder: Embedder) -> GrpcServiceRegistry:
    """Create a ``GrpcServiceRegistry`` exposing ``/vertebra.EmbeddingService/BatchEmbed``."""
    registry = GrpcServiceRegistry()

    @grpc_method(service="EmbeddingService", package="vertebra", name="BatchEmbed")
    async def batch_embed(req: RemoteEmbedRequest) -> RemoteEmbedResponse:
        batch = await embedder.embed_many(req.texts, task=req.task, titles=req.titles)
        if req.dimensions > 0 and req.dimensions < batch.dimensions:
            batch = batch.truncate(req.dimensions, normalize=True)
        packed_frame = encode_gemini_embed_grpc_response_frame(batch)
        return RemoteEmbedResponse(
            packed_frame=packed_frame,
            count=batch.count,
            dimensions=batch.dimensions,
        )

    registry.register(batch_embed)
    return registry


class GrpcPlugin(InitPlugin):
    """Init plugin registering gRPC handlers, discovery services, native routes, ASGI mounts, and DI providers."""

    __slots__ = (
        "_health_service",
        "_jwks_verifier",
        "_mount_prefix",
        "_owns_jwks",
        "_reflection_service",
        "_registry",
        "_routes",
        "_state_key",
    )

    def __init__(
        self,
        registry: GrpcServiceRegistry | None = None,
        *,
        handlers: "Sequence[Callable[..., Any]]" = (),
        routes: "Sequence[Any]" = (),
        mount_prefix: str | None = None,
        max_message_bytes: int | None = DEFAULT_MAX_MESSAGE_BYTES,
        jwks: JWKSConfig | JWKSVerifier | None = None,
        auth_required: bool = False,
        compression: bool = True,
        interceptors: "Sequence[GrpcInterceptor]" = (),
        health: bool = False,
        reflection: bool = False,
        state_key: str = "grpc_registry",
    ) -> None:
        """Initialize the gRPC plugin with a service registry, decorated handlers, or native routes.

        ``max_message_bytes``, ``jwks``, ``auth_required``, ``compression``, and ``interceptors``
        configure the registry the plugin builds, so nondefault values are refused together with a
        caller-supplied registry.
        """
        if registry is not None and (
            jwks is not None
            or auth_required
            or max_message_bytes != DEFAULT_MAX_MESSAGE_BYTES
            or not compression
            or bool(interceptors)
        ):
            raise ValueError(
                "GrpcPlugin accepts either a GrpcServiceRegistry or "
                "(max_message_bytes, jwks, auth_required, compression, interceptors), not both"
            )
        self._owns_jwks = isinstance(jwks, JWKSConfig)
        self._jwks_verifier: JWKSVerifier | None = JWKSVerifier(jwks) if isinstance(jwks, JWKSConfig) else jwks
        if registry is not None:
            self._registry = registry
            if mount_prefix:
                self._registry.set_mount_prefix(mount_prefix)
        else:
            self._registry = GrpcServiceRegistry(
                max_message_bytes=max_message_bytes,
                jwks_verifier=self._jwks_verifier,
                auth_required=auth_required,
                compression=compression,
                interceptors=interceptors,
                mount_prefix=mount_prefix or "",
            )
        for handler in handlers:
            self._registry.register(handler)
        self._health_service: GrpcHealthService | None = register_health_service(self._registry) if health else None
        self._reflection_service: GrpcReflectionService | None = (
            register_reflection_service(self._registry) if reflection else None
        )
        self._routes = tuple(routes)
        self._mount_prefix = mount_prefix
        self._state_key = state_key

    @property
    def registry(self) -> GrpcServiceRegistry:
        """Managed ``GrpcServiceRegistry``."""
        return self._registry

    @property
    def health_service(self) -> GrpcHealthService | None:
        """Registered ``grpc.health.v1.Health`` controller when ``health=True``."""
        return self._health_service

    @property
    def reflection_service(self) -> GrpcReflectionService | None:
        """Registered ``grpc.reflection.v1alpha.ServerReflection`` controller when ``reflection=True``."""
        return self._reflection_service

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register ``GrpcServiceRegistry`` in state/DI, attach native routes, and schedule mounts."""
        app_config.state[self._state_key] = self._registry
        app_config.state["grpc_plugin"] = self
        for key in (GrpcServiceRegistry, self._state_key):
            app_config.dependencies.setdefault(key, Provider.value(self._registry, key=key, scope="app"))
        app_config.route_handlers.extend(self._routes)
        if self._mount_prefix is not None:
            app_config.on_app_ready.append(self._mount_on_app)
        if self._health_service is not None:
            app_config.on_shutdown.append(self._shutdown_health)
        if self._owns_jwks and self._jwks_verifier is not None:
            app_config.on_shutdown.append(self._close_jwks)
        return app_config

    def _mount_on_app(self, app: "Vertebra") -> None:
        if self._mount_prefix is not None:
            app.mount(self._mount_prefix, self._registry.handle_asgi, protocol="asgi")

    async def _shutdown_health(self) -> None:
        if self._health_service is not None:
            self._health_service.shutdown()

    async def _close_jwks(self) -> None:
        if self._jwks_verifier is not None:
            self._jwks_verifier.close()
            await self._jwks_verifier.aclose()


def _require_value[T](value: T | None, message: str) -> T:
    """Return ``value`` or raise ``RuntimeError`` when an internal invariant is violated."""
    if value is None:
        raise RuntimeError(message)
    return value
