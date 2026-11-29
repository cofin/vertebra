"""Native Agent Card discovery, JSON-RPC, and HTTP+JSON bindings for A2A 1.0."""

import asyncio
import hashlib
import logging
import re
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Awaitable, Callable, KeysView, Mapping
from functools import cache
from types import ModuleType
from typing import TYPE_CHECKING, Any, NamedTuple, Protocol, cast
from urllib.parse import parse_qs, unquote

import anyio
import msgspec

from vertebra._vertebra import Request
from vertebra.agent.a2a.models import AgentCard
from vertebra.agent.a2a.service import A2AConfig, A2AService
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.identity import IdentityRequest
from vertebra.agent.core.sse import SseFrame
from vertebra.framework._router import Route
from vertebra.server._discovery import DiscoveryDocument
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from a2a.server.context import ServerCallContext
    from a2a.types import a2a_pb2 as wire
    from a2a.utils.errors import A2AError
    from google.protobuf.message import Message as ProtobufMessage
    from starlette.datastructures import QueryParams

    from vertebra.agent.a2a.sdk import A2ABindingsConfig, A2ARequestHandler, WireEvent
    from vertebra.agent.core.identity import IdentitySource
    from vertebra.framework import App

__all__ = ("A2AHttpHandler",)

_logger = logging.getLogger(__name__)
_VERSION_HEADER = {"A2A-Version": "1.0"}
_CARD_VARY = "Host, X-Forwarded-Host, X-Forwarded-Proto, Forwarded"
_SSE_HEADERS = {"Content-Type": "text/event-stream", "Cache-Control": "no-cache", **_VERSION_HEADER}
_NOT_FOUND = (404, {"Content-Type": "text/plain"}, b"Not Found")


class _ResponseStream(AsyncIterable[bytes], Protocol):
    def aclose(self) -> Awaitable[None]: ...


HttpResponse = tuple[int, dict[str, str], bytes | _ResponseStream]


class _Operation(NamedTuple):
    handler: str
    request_type: str
    stream: bool = False


class _HttpSdk(NamedTuple):
    adapter: ModuleType
    context: ModuleType
    proto: ModuleType
    errors: ModuleType
    responses: ModuleType
    rest_errors: ModuleType
    proto_utils: ModuleType
    json: ModuleType


@cache
def _load_http_sdk() -> _HttpSdk:
    """Resolve the optional SDK once for official HTTP bindings."""
    return _HttpSdk(
        adapter=ensure_module("vertebra.agent.a2a.sdk", package="a2a-sdk", extra="a2a"),
        context=ensure_module("a2a.server.context", package="a2a-sdk", extra="a2a"),
        proto=ensure_module("a2a.types.a2a_pb2", package="a2a-sdk", extra="a2a"),
        errors=ensure_module("a2a.utils.errors", package="a2a-sdk", extra="a2a"),
        responses=ensure_module("a2a.server.request_handlers.response_helpers", package="a2a-sdk", extra="a2a"),
        rest_errors=ensure_module("a2a.utils.error_handlers", package="a2a-sdk", extra="a2a"),
        proto_utils=ensure_module("a2a.utils.proto_utils", package="a2a-sdk", extra="a2a"),
        json=ensure_module("google.protobuf.json_format", package="a2a-sdk", extra="a2a"),
    )


_OPERATIONS = {
    "SendMessage": _Operation("on_message_send", "SendMessageRequest"),
    "SendStreamingMessage": _Operation("on_message_send_stream", "SendMessageRequest", True),
    "GetTask": _Operation("on_get_task", "GetTaskRequest"),
    "ListTasks": _Operation("on_list_tasks", "ListTasksRequest"),
    "CancelTask": _Operation("on_cancel_task", "CancelTaskRequest"),
    "SubscribeToTask": _Operation("on_subscribe_to_task", "SubscribeToTaskRequest", True),
    "CreateTaskPushNotificationConfig": _Operation(
        "on_create_task_push_notification_config", "TaskPushNotificationConfig"
    ),
    "GetTaskPushNotificationConfig": _Operation(
        "on_get_task_push_notification_config", "GetTaskPushNotificationConfigRequest"
    ),
    "ListTaskPushNotificationConfigs": _Operation(
        "on_list_task_push_notification_configs", "ListTaskPushNotificationConfigsRequest"
    ),
    "DeleteTaskPushNotificationConfig": _Operation(
        "on_delete_task_push_notification_config", "DeleteTaskPushNotificationConfigRequest"
    ),
    "GetExtendedAgentCard": _Operation("on_get_extended_agent_card", "GetExtendedAgentCardRequest"),
}

_TASK = r"/tasks/(?P<id>[^/:]+)"
_CONFIGS = r"/tasks/(?P<taskId>[^/:]+)/pushNotificationConfigs"
_REST_OPERATIONS = (
    ("POST", r"/message:send", "SendMessage"),
    ("POST", r"/message:stream", "SendStreamingMessage"),
    ("POST", _TASK + r":cancel", "CancelTask"),
    ("POST", _TASK + r":subscribe", "SubscribeToTask"),
    ("GET", _TASK + r":subscribe", "SubscribeToTask"),
    ("GET", _TASK, "GetTask"),
    ("GET", r"/tasks", "ListTasks"),
    ("POST", _CONFIGS, "CreateTaskPushNotificationConfig"),
    ("GET", _CONFIGS, "ListTaskPushNotificationConfigs"),
    ("GET", _CONFIGS + r"/(?P<id>[^/]+)", "GetTaskPushNotificationConfig"),
    ("DELETE", _CONFIGS + r"/(?P<id>[^/]+)", "DeleteTaskPushNotificationConfig"),
    ("GET", r"/extendedAgentCard", "GetExtendedAgentCard"),
)
_REST_MOUNTS = (
    ("POST", "/message:send"),
    ("POST", "/message:stream"),
    ("GET", "/tasks"),
    ("GET", "/tasks/{task_segment}"),
    ("POST", "/tasks/{task_segment}"),
    ("POST", "/tasks/{task_id}/pushNotificationConfigs"),
    ("GET", "/tasks/{task_id}/pushNotificationConfigs"),
    ("GET", "/tasks/{task_id}/pushNotificationConfigs/{config_id}"),
    ("DELETE", "/tasks/{task_id}/pushNotificationConfigs/{config_id}"),
    ("GET", "/extendedAgentCard"),
)


class _QueryParameters:
    def __init__(self, query: str) -> None:
        self._values = parse_qs(query, keep_blank_values=True)

    def keys(self) -> KeysView[str]:
        return self._values.keys()

    def getlist(self, key: str) -> list[str]:
        return self._values[key]


class _ResolvedIdentitySource:
    def __init__(self, source: CallerIdentity | None) -> None:
        self._identity = source

    def resolve(self, request: IdentityRequest) -> CallerIdentity | None:
        return self._identity


def _route_path(path: str) -> str:
    return "/" + path.strip("/")


async def _enter_request_task() -> None:
    """Yield eager native dispatch when the remaining work needs a running task."""
    try:
        if asyncio.current_task() is not None:
            return
    except RuntimeError:
        pass
    await asyncio.sleep(0)


def _content_type(headers: Mapping[str, str]) -> str:
    return headers.get("content-type", "").partition(";")[0].strip().lower()


def _event_frame(payload: dict[str, Any], event: str = "message") -> bytes:
    return SseFrame(data=encode_json_bytes(payload).decode(), event=event).encode()


def _card_etag(card_bytes: bytes) -> str:
    return '"' + hashlib.sha256(card_bytes).hexdigest()[:16] + '"'


def _card_document(
    card: "wire.AgentCard", message_to_dict: Callable[["ProtobufMessage"], dict[str, Any]]
) -> dict[str, Any]:
    payload = message_to_dict(card)
    for key in ("name", "description", "version"):
        payload.setdefault(key, getattr(card, key))
    for key in ("supportedInterfaces", "defaultInputModes", "defaultOutputModes", "skills"):
        payload.setdefault(key, [])
    for skill in payload["skills"]:
        skill.setdefault("description", "")
        skill.setdefault("tags", [])
    payload.setdefault("capabilities", {})
    return payload


class _PrimedStream(AsyncIterator[bytes]):
    """Own the subscription even if native ingress disconnects before reading the first frame."""

    def __init__(
        self,
        source: AsyncGenerator["WireEvent"],
        first: bytes,
        encode: Callable[["WireEvent"], bytes],
        encode_error: Callable[[Exception], bytes],
    ) -> None:
        self._source = source
        self._first: bytes | None = first
        self._encode = encode
        self._encode_error = encode_error
        self._closed = False

    async def __anext__(self) -> bytes:
        if self._closed:
            raise StopAsyncIteration
        if self._first is not None:
            first, self._first = self._first, None
            return first
        try:
            return self._encode(await anext(self._source))
        except StopAsyncIteration:
            await self.aclose()
            raise
        except Exception as exc:
            await self.aclose()
            return self._encode_error(exc)

    async def aclose(self) -> None:
        """Release the subscription independently of how far the stream progressed."""
        if not self._closed:
            self._closed = True
            await self._source.aclose()


class A2AHttpHandler:
    """Streamable HTTP route handler coordinating validation, caching, and dispatch for A2A 1.0."""

    def __init__(
        self,
        service: A2AService,
        *,
        registry: Any | None = None,
        bindings: "A2ABindingsConfig | None" = None,
    ) -> None:
        self.service = service
        self.config: A2AConfig = service.config
        self.registry = registry if registry is not None else getattr(service, "tool_registry", None)
        self.bindings = bindings
        self.request_handler: A2ARequestHandler | None = None
        self._http_sdk: _HttpSdk | None = None
        self._rpc_path = _route_path(self.config.path)
        self._card_path = _route_path(self.config.agent_card_path)
        self._v03_path = (
            self._rpc_path
            if bindings is None
            else (_route_path(bindings.v03_path) if bindings.v03_path is not None else None)
        )
        self._rest_prefix = (
            None
            if bindings is None or bindings.http_json_path is None
            else (_route_path(bindings.http_json_path).rstrip("/"))
        )
        self._rest_routes: tuple[tuple[str, re.Pattern[str], str], ...] = ()
        v03_card = self.config.agent_card
        if (
            bindings is None
            and v03_card is not None
            and (self.config.card_secret or v03_card.signatures)
            and not (self.config.base_url or "").strip()
            and not v03_card.has_explicit_interfaces()
        ):
            raise ValueError("A2A card signing requires a configured public base URL or absolute interfaces")
        if bindings is not None:
            if bindings.card_signer is not None and not (self.config.base_url or "").strip():
                raise ValueError("A2A card signing requires a configured public base URL")
            if self._v03_path == self._rpc_path:
                raise ValueError("The A2A 0.3 path must differ from the JSON-RPC path")
            if self._rest_prefix is not None:
                prefix = re.escape(self._rest_prefix)
                prefixes = (prefix, prefix + r"/(?P<tenant>[^/]+)")
                self._rest_routes = tuple(
                    (method, re.compile(mount_prefix + pattern), name)
                    for mount_prefix in prefixes
                    for method, pattern, name in _REST_OPERATIONS
                )
            self._http_sdk = _load_http_sdk()
            self.request_handler = self._http_sdk.adapter.A2ARequestHandler(
                service, bindings, resolve_interfaces=self._interfaces
            )

    @property
    def _sdk(self) -> _HttpSdk:
        assert self._http_sdk is not None
        return self._http_sdk

    def _interfaces(self, headers: Mapping[str, str]) -> tuple["wire.AgentInterface", ...]:
        proto = self._sdk.proto
        origin = AgentCard._resolve_origin(base_url=self.config.base_url, headers=headers)
        interfaces = [
            proto.AgentInterface(url=origin + self._rpc_path, protocol_binding="JSONRPC", protocol_version="1.0")
        ]
        if self._rest_prefix is not None:
            interfaces.append(
                proto.AgentInterface(
                    url=origin + self._rest_prefix, protocol_binding="HTTP+JSON", protocol_version="1.0"
                )
            )
        if self.bindings is not None and self.bindings.grpc_target is not None:
            interfaces.append(
                proto.AgentInterface(url=self.bindings.grpc_target, protocol_binding="GRPC", protocol_version="1.0")
            )
        return tuple(interfaces)

    def mount(self, app: "App", *, identity_source: "IdentitySource | None" = None) -> None:
        """Register native discovery, JSON-RPC, HTTP+JSON, and explicit 0.3 routes."""

        async def endpoint(request: Request) -> HttpResponse:
            method, path = request.method, request.path
            has_call_context = method != "OPTIONS" and (method != "GET" or path != self._card_path)
            if has_call_context:
                await _enter_request_task()
            scope = cast("Mapping[str, Any]", request.asgi_scope())
            headers = {name.lower(): value for name, value in request.headers.as_dict().items()}
            if scope.get("scheme") == "https":
                headers.setdefault("x-forwarded-proto", "https")
            context = (
                await self.request_context(scope, headers, identity_source)
                if has_call_context
                else AgentContext.current()
            )
            return await self.handle_request(
                method, path, headers, request.body or b"", context, query=request.query or ""
            )

        for method, path in self.route_bindings():
            app._route(method, path)(endpoint)
        if self.request_handler is not None and self._rpc_path != "/":
            for method in ("POST", "OPTIONS"):
                app.add_route(
                    Route(method=method, path=self._rpc_path + "/", handler=endpoint, preserve_trailing_slash=True)
                )
        if (document := self.discovery_document()) is not None:
            app.publish_discovery_document(document)

    def route_bindings(self) -> tuple[tuple[str, str], ...]:
        """Return the configured route methods and paths for an HTTP framework mount."""
        mounts = {("GET", self._card_path)}
        if self.request_handler is not None:
            mounts.add(("POST", self._rpc_path))
        if self._v03_path is not None:
            mounts.add(("POST", self._v03_path))
        if self._rest_prefix is not None:
            for method, path in _REST_MOUNTS:
                mounts.add((method, self._rest_prefix + path))
                mounts.add((method, self._rest_prefix + "/{tenant}" + path))
        mounts.update(("OPTIONS", path) for _, path in tuple(mounts))
        return tuple(sorted(mounts))

    async def request_context(
        self,
        scope: Mapping[str, Any],
        headers: Mapping[str, str],
        identity_source: "IdentitySource | None" = None,
    ) -> AgentContext:
        """Resolve trusted connection identity with the same policy on every HTTP mount."""
        if (current := AgentContext.current()) is not None:
            return current
        client = scope.get("client")
        peer = client[0] if client else None
        resolved_source = None
        if identity_source is not None:
            identity_request = IdentityRequest(headers=headers, peer=peer)
            resolve_async = cast(
                "Callable[[IdentityRequest], Awaitable[CallerIdentity | None]] | None",
                getattr(identity_source, "resolve_async", None),
            )
            identity = (
                await resolve_async(identity_request)
                if callable(resolve_async)
                else await anyio.to_thread.run_sync(identity_source.resolve, identity_request)
            )
            resolved_source = _ResolvedIdentitySource(identity)
        return AgentContext.from_headers(
            headers, peer=peer, identity_source=resolved_source, user=scope.get("user"), auth=scope.get("auth")
        )

    def discovery_document(self) -> DiscoveryDocument | None:
        """Return the agent card as a discovery document when its origin is fixed.

        The origin is fixed when a public base URL is configured, or when a v0.3-only card
        declares absolute interfaces. Cards whose URLs follow request headers return `None`.
        """
        if self.request_handler is not None:
            fixed = self.config.base_url is not None
        else:
            card = self.config.agent_card
            fixed = card is not None and (self.config.base_url is not None or card.has_explicit_interfaces())
        if not fixed or (card_bytes := self._card_bytes({})) is None:
            return None
        return DiscoveryDocument(
            path=self._card_path,
            body=card_bytes,
            etag=_card_etag(card_bytes),
            headers=(
                ("Cache-Control", "public, max-age=300"),
                ("Vary", _CARD_VARY),
                *_VERSION_HEADER.items(),
            ),
        )

    def _card_bytes(self, headers: Mapping[str, str]) -> bytes | None:
        if self.request_handler is not None:
            card = self.request_handler.card(headers)
            return encode_json_bytes(_card_document(card, self._sdk.json.MessageToDict)) if card is not None else None
        v03_card = self.service.resolve_agent_card(headers=headers, registry=self.registry)
        return v03_card.to_json_bytes() if v03_card is not None else None

    async def handle_request(
        self,
        method: str,
        path: str,
        headers: Mapping[str, str],
        body: bytes,
        context: AgentContext | None = None,
        *,
        query: str = "",
    ) -> HttpResponse:
        """Process native discovery, JSON-RPC, and HTTP+JSON requests."""
        lower = {key.lower(): value for key, value in headers.items()}
        raw_path, separator, raw_query = path.partition("?")
        path = _route_path(raw_path)
        if separator and not query:
            query = raw_query
        if method == "OPTIONS":
            origin = lower.get("origin")
            if self.request_handler is not None and origin:
                expected = AgentCard._resolve_origin(base_url=self.config.base_url, headers=lower)
                if origin != expected:
                    return 403, {"Vary": "Origin"}, b""
            return (
                204,
                {
                    "Access-Control-Allow-Origin": origin or "*",
                    "Access-Control-Allow-Methods": "GET, POST, DELETE, OPTIONS",
                    "Access-Control-Allow-Headers": (
                        "Content-Type, A2A-Version, A2A-Extensions, If-None-Match, Authorization, Last-Event-ID"
                    ),
                    "Vary": "Origin",
                },
                b"",
            )
        if method == "GET" and (
            path == self._card_path or (self.request_handler is None and path == "/.well-known/agent-card.json")
        ):
            card_bytes = self._card_bytes(lower)
            if card_bytes is None:
                return 404, {"Content-Type": "text/plain"}, b"AgentCard not configured"
            etag = _card_etag(card_bytes)
            metadata = {
                "ETag": etag,
                "Cache-Control": "public, max-age=300",
                "Vary": _CARD_VARY,
                **_VERSION_HEADER,
            }
            if self._match_etag(lower.get("if-none-match"), etag):
                return 304, metadata, b""
            return 200, {"Content-Type": "application/json", **metadata}, card_bytes
        if method == "POST" and path == self._v03_path:
            return await self._handle_v03(lower, body, context)
        if self.request_handler is None:
            return _NOT_FOUND
        if method == "POST" and path == self._rpc_path:
            return await self._handle_rpc(lower, body, context)
        for http_method, pattern, name in self._rest_routes:
            if http_method == method and (match := pattern.fullmatch(path)) is not None:
                fields = {field: unquote(value) for field, value in match.groupdict().items() if value is not None}
                tenant = fields.pop("tenant", "")
                return await self._handle_rest(name, lower, body, query, fields, tenant, context)
        return _NOT_FOUND

    async def _handle_v03(
        self,
        lower_headers: Mapping[str, str],
        body: bytes,
        context: AgentContext | None,
    ) -> HttpResponse:
        try:
            parsed = decode_json(body)
        except Exception:
            resp_bytes = await self.service.handle_payload(body, context)
            return 200, {"Content-Type": "application/json", "A2A-Version": "1.0"}, resp_bytes

        if isinstance(parsed, dict) and parsed.get("method") == "message/stream":
            params = parsed.get("params") or {}

            async def _stream_message_bytes() -> AsyncGenerator[bytes]:
                async for frame in self.service.stream_message(params, context):
                    yield frame.encode()

            sse_headers = {
                "Content-Type": "text/event-stream",
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "A2A-Version": "1.0",
            }
            return 200, sse_headers, _stream_message_bytes()

        if isinstance(parsed, dict) and parsed.get("method") == "tasks/resubscribe":
            params = parsed.get("params") or {}
            if "lastEventId" not in params and "last-event-id" in lower_headers:
                params["lastEventId"] = lower_headers["last-event-id"]

            async def _stream_resubscribe_bytes() -> AsyncGenerator[bytes]:
                async for frame in self.service.stream_resubscribe(params, context):
                    yield frame.encode()

            sse_headers = {
                "Content-Type": "text/event-stream",
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "A2A-Version": "1.0",
            }
            return 200, sse_headers, _stream_resubscribe_bytes()

        resp_bytes = await self.service.handle_payload(body, context)
        return 200, {"Content-Type": "application/json", "A2A-Version": "1.0"}, resp_bytes

    def _call_context(
        self,
        headers: Mapping[str, str],
        context: AgentContext | None,
        transport: str,
        tenant: str = "",
    ) -> "ServerCallContext":
        sdk = self._sdk
        call_context: ServerCallContext = sdk.context.ServerCallContext(
            state={
                "headers": headers,
                sdk.adapter.AGENT_CONTEXT: context or AgentContext.current(),
                sdk.adapter.TRANSPORT: transport,
            },
            tenant=tenant,
            requested_extensions={
                value.strip() for value in headers.get("a2a-extensions", "").split(",") if value.strip()
            },
        )
        return call_context

    async def _handle_rpc(
        self,
        headers: Mapping[str, str],
        body: bytes,
        context: AgentContext | None,
    ) -> HttpResponse:
        sdk = self._sdk
        errors = sdk.errors
        request_id: str | int | None = None
        notification = False
        response_headers = {"Content-Type": "application/json", **_VERSION_HEADER}
        try:
            try:
                obj = decode_json(body)
            except msgspec.DecodeError:
                raise errors.JSONParseError from None
            if not isinstance(obj, dict) or obj.get("jsonrpc") != "2.0" or not isinstance(obj.get("method"), str):
                raise errors.InvalidRequestError
            identifier = obj.get("id")
            if identifier is not None and (isinstance(identifier, bool) or not isinstance(identifier, (str, int))):
                raise errors.InvalidRequestError
            request_id = identifier
            notification = "id" not in obj
            if _content_type(headers) not in {"", "application/json"}:
                raise errors.ContentTypeNotSupportedError("JSON-RPC requires application/json")
            name = obj["method"]
            operation = _OPERATIONS.get(name)
            if operation is None:
                raise errors.MethodNotFoundError
            params = obj.get("params", {})
            if not isinstance(params, dict):
                raise errors.InvalidParamsError
            request = sdk.json.ParseDict(
                params, getattr(sdk.proto, operation.request_type)(), ignore_unknown_fields=True
            )
            call_context = self._call_context(headers, context, "JSONRPC")
            response = await self._execute(operation, request, call_context, response_headers, request_id, rpc=True)
            if not notification:
                return response
            if not isinstance(response[2], bytes):
                await response[2].aclose()
            return 204, dict(_VERSION_HEADER), b""
        except sdk.json.ParseError:
            error: A2AError = errors.InvalidParamsError("Invalid A2A request fields")
        except errors.A2AError as exc:
            error = exc
        except Exception:
            _logger.exception("A2A JSON-RPC dispatch failed")
            error = errors.InternalError()
        if notification:
            return 204, dict(_VERSION_HEADER), b""
        return 200, response_headers, encode_json_bytes(sdk.responses.build_error_response(request_id, error))

    async def _handle_rest(
        self,
        name: str,
        headers: Mapping[str, str],
        body: bytes,
        query: str,
        fields: dict[str, str],
        tenant: str,
        context: AgentContext | None,
    ) -> HttpResponse:
        sdk = self._sdk
        errors = sdk.errors
        response_headers = {"Content-Type": "application/a2a+json", **_VERSION_HEADER}
        operation = _OPERATIONS[name]
        try:
            request = getattr(sdk.proto, operation.request_type)()
            if query:
                sdk.proto_utils.parse_params(cast("QueryParams", _QueryParameters(query)), request)
            if body:
                if _content_type(headers) not in {"", "application/a2a+json", "application/json"}:
                    raise errors.ContentTypeNotSupportedError("HTTP+JSON requires an A2A JSON request")
                obj = decode_json(body)
                if not isinstance(obj, dict):
                    raise errors.InvalidParamsError
                sdk.json.ParseDict(obj, request, ignore_unknown_fields=True)
            for field, value in fields.items():
                descriptor = request.DESCRIPTOR.fields_by_camelcase_name[field]
                existing = getattr(request, descriptor.name)
                if existing and existing != value:
                    raise errors.InvalidParamsError("Conflicting parameter selectors")
                setattr(request, descriptor.name, value)
            call_context = self._call_context(headers, context, "HTTP+JSON", tenant)
            return await self._execute(operation, request, call_context, response_headers)
        except (msgspec.DecodeError, sdk.json.ParseError):
            error: A2AError = errors.InvalidParamsError("Invalid A2A request fields")
        except errors.A2AError as exc:
            error = exc
        except Exception:
            _logger.exception("A2A HTTP+JSON dispatch failed")
            error = errors.InternalError()
        payload = sdk.rest_errors.build_rest_error_payload(error)
        return cast("int", payload["error"]["code"]), response_headers, encode_json_bytes(payload)

    async def _execute(
        self,
        operation: _Operation,
        request: "ProtobufMessage",
        call_context: "ServerCallContext",
        headers: dict[str, str],
        request_id: str | int | None = None,
        *,
        rpc: bool = False,
    ) -> HttpResponse:
        sdk = self._sdk
        proto = sdk.proto
        errors = sdk.errors
        invoke = getattr(self.request_handler, operation.handler)

        def serialize(response: "ProtobufMessage | None") -> dict[str, Any]:
            if isinstance(response, proto.AgentCard):
                payload = _card_document(cast("wire.AgentCard", response), sdk.json.MessageToDict)
            else:
                payload = sdk.json.MessageToDict(response) if response is not None else {}
            return {"jsonrpc": "2.0", "id": request_id, "result": payload} if rpc else payload

        if not operation.stream:
            response = await invoke(request, call_context)
            if operation.handler == "on_message_send":
                response = (
                    proto.SendMessageResponse(task=response)
                    if isinstance(response, proto.Task)
                    else proto.SendMessageResponse(message=response)
                )
            return 200, headers, encode_json_bytes(serialize(response))

        source = invoke(request, call_context)

        def encode(event: "WireEvent") -> bytes:
            return _event_frame(serialize(sdk.proto_utils.to_stream_response(event)))

        try:
            first_event = await anext(source)
        except StopAsyncIteration:
            raise errors.InvalidAgentResponseError("A2A stream returned no events") from None
        try:
            first = encode(first_event)
        except BaseException:
            await source.aclose()
            raise

        def error_frame(error: Exception) -> bytes:
            if isinstance(error, errors.A2AError):
                safe = error
            else:
                _logger.exception("A2A stream failed")
                safe = errors.InternalError()
            payload = (
                sdk.responses.build_error_response(request_id, safe)
                if rpc
                else sdk.rest_errors.build_rest_error_payload(safe)
            )
            return _event_frame(payload, "message" if rpc else "error")

        return 200, dict(_SSE_HEADERS), _PrimedStream(source, first, encode, error_frame)

    def _match_etag(self, if_none_match: str | None, current_etag: str) -> bool:
        if not if_none_match:
            return False
        tokens = [t.strip() for t in if_none_match.split(",")]
        normalized_current = current_etag.strip('"')
        for token in tokens:
            if token == "*":
                return True
            raw = token.removeprefix("W/").removeprefix("w/").strip('"')
            if raw == normalized_current:
                return True
        return False
