"""Circular-import-safe ``a2a.compat.v0_3`` JSON-RPC and HTTP+JSON dispatcher."""

import logging
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Mapping
from typing import TYPE_CHECKING, Any, Final, cast

from a2a.compat.v0_3 import types as types_v03
from a2a.compat.v0_3.request_handler import RequestHandler03
from a2a.compat.v0_3.rest_handler import REST03Handler
from a2a.server.context import ServerCallContext
from a2a.utils.error_handlers import build_rest_error_payload
from a2a.utils.errors import (
    JSON_RPC_ERROR_CODE_MAP,
    A2AError,
    ContentTypeNotSupportedError,
    InternalError,
    InvalidParamsError,
    MethodNotFoundError,
)
from google.protobuf.json_format import ParseError
from pydantic import BaseModel, ValidationError

from vertebra.agent.a2a.sdk import AGENT_CONTEXT, PROTOCOL_VERSION, TRANSPORT, A2ARequestHandler
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.sse import SseFrame
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.core.sse_hub import StreamBody

__all__ = ("V03_REST_OPERATIONS", "V03_RPC_METHODS", "V03CompatDispatcher")

type HttpResponse = tuple[int, dict[str, str], bytes | StreamBody]
type _RpcUnaryFn = Callable[[Any, ServerCallContext], Awaitable[Any]]
type _RpcStreamFn = Callable[[Any, ServerCallContext], AsyncIterable[types_v03.SendStreamingMessageSuccessResponse]]
type _RestUnaryFn = Callable[[Any, ServerCallContext], Awaitable[dict[str, Any]]]
type _RestStreamFn = Callable[[Any, ServerCallContext], AsyncIterator[dict[str, Any]]]

_logger = logging.getLogger(__name__)
_VERSION_HEADERS: Final[dict[str, str]] = {"A2A-Version": "0.3"}
_ALLOWED_REST_CONTENT_TYPES: Final[frozenset[str]] = frozenset({"", "application/json", "application/a2a+json"})

V03_RPC_METHODS: frozenset[str] = frozenset(
    {
        "message/send",
        "message/stream",
        "tasks/get",
        "tasks/cancel",
        "tasks/resubscribe",
        "tasks/pushNotificationConfig/set",
        "tasks/pushNotificationConfig/get",
        "tasks/pushNotificationConfig/list",
        "tasks/pushNotificationConfig/delete",
        "agent/getAuthenticatedExtendedCard",
        "agent/authenticatedExtendedCard",
    }
)

V03_REST_OPERATIONS: frozenset[str] = frozenset(
    {
        "SendMessage",
        "SendStreamingMessage",
        "GetTask",
        "CancelTask",
        "SubscribeToTask",
        "CreateTaskPushNotificationConfig",
        "GetTaskPushNotificationConfig",
        "ListTaskPushNotificationConfigs",
        "DeleteTaskPushNotificationConfig",
        "GetExtendedAgentCard",
    }
)

_RPC_REQUEST_MODELS: Final[dict[str, type[BaseModel]]] = {
    "message/send": types_v03.SendMessageRequest,
    "message/stream": types_v03.SendStreamingMessageRequest,
    "tasks/get": types_v03.GetTaskRequest,
    "tasks/cancel": types_v03.CancelTaskRequest,
    "tasks/resubscribe": types_v03.TaskResubscriptionRequest,
    "tasks/pushNotificationConfig/set": types_v03.SetTaskPushNotificationConfigRequest,
    "tasks/pushNotificationConfig/get": types_v03.GetTaskPushNotificationConfigRequest,
    "tasks/pushNotificationConfig/list": types_v03.ListTaskPushNotificationConfigRequest,
    "tasks/pushNotificationConfig/delete": types_v03.DeleteTaskPushNotificationConfigRequest,
    "agent/getAuthenticatedExtendedCard": types_v03.GetAuthenticatedExtendedCardRequest,
}

_RPC_STREAM_METHODS: Final[frozenset[str]] = frozenset({"message/stream", "tasks/resubscribe"})
_REST_STREAM_OPERATIONS: Final[frozenset[str]] = frozenset({"SendStreamingMessage", "SubscribeToTask"})


class _Rest03Request:
    """Minimal request shim satisfying ``REST03Handler`` without importing Starlette."""

    __slots__ = ("_body", "path_params", "query_params")

    def __init__(
        self,
        body: bytes,
        path_params: Mapping[str, str],
        query_params: Mapping[str, str],
    ) -> None:
        self._body = body
        self.path_params = path_params
        self.query_params = query_params

    async def body(self) -> bytes:
        return self._body


class _PrimedV03Stream(AsyncIterator[bytes]):
    """Own an underlying v0.3 async iterator even if the client disconnects before reading."""

    def __init__(
        self,
        source: AsyncIterator[Any],
        first: bytes | None,
        encode: Callable[[Any], bytes],
        encode_error: Callable[[Exception], bytes],
    ) -> None:
        self._source = source
        self._first = first
        self._encode = encode
        self._encode_error = encode_error
        self._closed = first is None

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
            _logger.debug("A2A 0.3 stream source raised exception", exc_info=True)
            await self.aclose()
            return self._encode_error(exc)

    async def aclose(self) -> None:
        """Close the underlying stream generator regardless of consumption state."""
        if not self._closed:
            self._closed = True
            await _aclose_iterator(self._source)


async def _aclose_iterator(source: AsyncIterator[Any]) -> None:
    aclose: Any = getattr(source, "aclose", None)
    if callable(aclose):
        await cast("Callable[[], Awaitable[Any]]", aclose)()


def _header_value(headers: Mapping[str, str], name: str) -> str:
    if name in headers:
        return headers[name]
    lower = name.lower()
    if lower in headers:
        return headers[lower]
    for key, value in headers.items():
        if key.lower() == lower:
            return value
    return ""


def _v03_error_payload(request_id: str | int | None, exc: A2AError) -> dict[str, Any]:
    code = JSON_RPC_ERROR_CODE_MAP.get(type(exc), -32603)
    error: dict[str, Any] = {"code": code, "message": exc.message}
    if exc.data is not None:
        error["data"] = exc.data
    return {"jsonrpc": "2.0", "id": request_id, "error": error}


def _serialize_v03_result(result: Any) -> Any:
    if result is None:
        return None
    if isinstance(result, list):
        return [item.model_dump(mode="json", by_alias=True, exclude_none=True) for item in result]
    return result.model_dump(mode="json", by_alias=True, exclude_none=True)


def _extract_param_tenant(raw_body: Mapping[str, Any], tenant: str) -> str:
    if tenant:
        return tenant
    raw_params = raw_body.get("params")
    if isinstance(raw_params, Mapping):
        raw_tenant = raw_params.get("tenant")
        if isinstance(raw_tenant, str) and raw_tenant:
            return raw_tenant
    return ""


class V03CompatDispatcher:
    """Dispatch A2A 0.3 JSON-RPC and HTTP+JSON operations through ``A2ARequestHandler``."""

    def __init__(self, request_handler: A2ARequestHandler) -> None:
        """Initialize v0.3 RPC and REST compatibility handlers over a shared handler."""
        self._request_handler = request_handler
        self._rpc = RequestHandler03(request_handler)
        self._rest = REST03Handler(request_handler)
        self._rpc_unary: dict[str, _RpcUnaryFn] = {
            "message/send": self._rpc.on_message_send,
            "tasks/get": self._rpc.on_get_task,
            "tasks/cancel": self._rpc.on_cancel_task,
            "tasks/pushNotificationConfig/set": self._rpc.on_create_task_push_notification_config,
            "tasks/pushNotificationConfig/get": self._rpc.on_get_task_push_notification_config,
            "tasks/pushNotificationConfig/list": self._rpc.on_list_task_push_notification_configs,
            "tasks/pushNotificationConfig/delete": self._rpc.on_delete_task_push_notification_config,
            "agent/getAuthenticatedExtendedCard": self._rpc.on_get_extended_agent_card,
            "agent/authenticatedExtendedCard": self._rpc.on_get_extended_agent_card,
        }
        self._rpc_streams: dict[str, _RpcStreamFn] = {
            "message/stream": self._rpc.on_message_send_stream,
            "tasks/resubscribe": self._rpc.on_subscribe_to_task,
        }
        self._rest_unary: dict[str, _RestUnaryFn] = {
            "SendMessage": self._rest.on_message_send,
            "GetTask": self._rest.on_get_task,
            "CancelTask": self._rest.on_cancel_task,
            "CreateTaskPushNotificationConfig": self._rest.set_push_notification,
            "GetTaskPushNotificationConfig": self._rest.get_push_notification,
            "ListTaskPushNotificationConfigs": self._rest.list_push_notifications,
            "DeleteTaskPushNotificationConfig": self._rest.delete_push_notification,
            "GetExtendedAgentCard": self._rest.on_get_extended_agent_card,
        }
        self._rest_streams: dict[str, _RestStreamFn] = {
            "SendStreamingMessage": self._rest.on_message_send_stream,
            "SubscribeToTask": self._rest.on_subscribe_to_task,
        }

    def build_server_context(
        self,
        headers: Mapping[str, str],
        context: AgentContext | None,
        transport: str,
        tenant: str,
        requested_extensions: frozenset[str],
    ) -> ServerCallContext:
        """Build a ``ServerCallContext`` tagged with protocol version ``0.3``."""
        return ServerCallContext.model_construct(
            state={
                "headers": dict(headers),
                AGENT_CONTEXT: context,
                TRANSPORT: transport,
                PROTOCOL_VERSION: "0.3",
            },
            tenant=tenant,
            requested_extensions=set(requested_extensions),
        )

    async def handle_rpc(
        self,
        request_id: str | int | None,
        notification: bool,
        method: str,
        raw_body: dict[str, Any],
        headers: Mapping[str, str],
        context: AgentContext | None,
        tenant: str,
        requested_extensions: frozenset[str],
        extra_headers: Mapping[str, str],
    ) -> HttpResponse:
        """Dispatch an A2A 0.3 JSON-RPC request or notification and return an HTTP response tuple."""
        notify_headers = {**_VERSION_HEADERS, **extra_headers}
        base_headers = {"Content-Type": "application/json", **notify_headers}
        sse_headers = {"Content-Type": "text/event-stream", "Cache-Control": "no-cache", **notify_headers}
        if method not in V03_RPC_METHODS:
            if notification:
                return 204, notify_headers, b""
            return (
                200,
                base_headers,
                encode_json_bytes(
                    _v03_error_payload(request_id, MethodNotFoundError(message=f"Method not found: {method}"))
                ),
            )
        try:
            rpc_request = self._parse_rpc_request(request_id, method, raw_body)
            effective_tenant = _extract_param_tenant(raw_body, tenant)
            server_context = self.build_server_context(
                headers, context, "JSONRPC", effective_tenant, requested_extensions
            )
            if method in _RPC_STREAM_METHODS:
                iterator = self._rpc_streams[method](rpc_request, server_context).__aiter__()
                if notification:
                    await _aclose_iterator(iterator)
                    return 204, notify_headers, b""
                stream = await self._prime_stream(
                    iterator,
                    encode=lambda item: SseFrame(data=encode_json_bytes(_serialize_v03_result(item))).encode(),
                    encode_error=lambda exc: SseFrame(
                        data=encode_json_bytes(
                            _v03_error_payload(request_id, exc if isinstance(exc, A2AError) else InternalError())
                        )
                    ).encode(),
                )
                return 200, sse_headers, stream
            result = await self._rpc_unary[method](rpc_request, server_context)
            if notification:
                return 204, notify_headers, b""
            envelope = {"jsonrpc": "2.0", "id": request_id, "result": _serialize_v03_result(result)}
            return 200, base_headers, encode_json_bytes(envelope)
        except ValidationError as exc:
            error: A2AError = InvalidParamsError(message=f"Invalid A2A 0.3 request fields: {exc}")
        except A2AError as exc:
            error = exc
        except Exception:
            _logger.exception("A2A 0.3 JSON-RPC dispatch failed")
            error = InternalError()
        if notification:
            return 204, notify_headers, b""
        return 200, base_headers, encode_json_bytes(_v03_error_payload(request_id, error))

    async def handle_rest(
        self,
        operation: str,
        headers: Mapping[str, str],
        body: bytes,
        path_params: Mapping[str, str],
        query_params: Mapping[str, str],
        context: AgentContext | None,
        tenant: str,
        requested_extensions: frozenset[str],
        extra_headers: Mapping[str, str],
    ) -> HttpResponse:
        """Dispatch an A2A 0.3 HTTP+JSON operation and return an HTTP response tuple."""
        version_headers = {**_VERSION_HEADERS, **extra_headers}
        base_headers = {"Content-Type": "application/json", **version_headers}
        sse_headers = {"Content-Type": "text/event-stream", "Cache-Control": "no-cache", **version_headers}
        if operation not in V03_REST_OPERATIONS:
            return self._rest_error_response(
                MethodNotFoundError(message=f"Unknown A2A 0.3 REST operation: {operation}"),
                base_headers,
            )
        content_type = _header_value(headers, "content-type").partition(";")[0].strip().lower()
        if body and content_type not in _ALLOWED_REST_CONTENT_TYPES:
            return self._rest_error_response(
                ContentTypeNotSupportedError(message="HTTP+JSON requires an A2A JSON request"),
                base_headers,
            )
        try:
            rest_request = cast("Any", _Rest03Request(body, path_params, query_params))
            server_context = self.build_server_context(headers, context, "HTTP+JSON", tenant, requested_extensions)
            if operation in _REST_STREAM_OPERATIONS:
                iterator = self._rest_streams[operation](rest_request, server_context).__aiter__()
                stream = await self._prime_stream(
                    iterator,
                    encode=lambda item: SseFrame(data=encode_json_bytes(item)).encode(),
                    encode_error=lambda exc: SseFrame(
                        event="error",
                        data=encode_json_bytes(
                            build_rest_error_payload(
                                exc if isinstance(exc, (A2AError, ParseError)) else InternalError()
                            )
                        ),
                    ).encode(),
                )
                return 200, sse_headers, stream
            result_dict = await self._rest_unary[operation](rest_request, server_context)
            return 200, base_headers, encode_json_bytes(result_dict)
        except ValidationError as exc:
            rest_error: A2AError | ParseError = InvalidParamsError(message=f"Invalid A2A 0.3 request fields: {exc}")
        except (A2AError, ParseError) as exc:
            rest_error = exc
        except Exception:
            _logger.exception("A2A 0.3 HTTP+JSON dispatch failed")
            rest_error = InternalError()
        return self._rest_error_response(rest_error, base_headers)

    @staticmethod
    def _rest_error_response(error: A2AError | ParseError, headers: dict[str, str]) -> HttpResponse:
        payload = build_rest_error_payload(error)
        http_code = int(payload.get("error", {}).get("code", 500))
        return http_code, headers, encode_json_bytes(payload)

    @staticmethod
    def _parse_rpc_request(request_id: str | int | None, method: str, raw_body: dict[str, Any]) -> Any:
        if method == "agent/authenticatedExtendedCard":
            return types_v03.GetAuthenticatedExtendedCardRequest(id=request_id if request_id is not None else "")
        return _RPC_REQUEST_MODELS[method].model_validate(raw_body)

    @staticmethod
    async def _prime_stream(
        iterator: AsyncIterator[Any],
        *,
        encode: Callable[[Any], bytes],
        encode_error: Callable[[Exception], bytes],
    ) -> _PrimedV03Stream:
        try:
            first_item = await anext(iterator)
        except StopAsyncIteration:
            await _aclose_iterator(iterator)
            return _PrimedV03Stream(iterator, None, encode, encode_error)
        except BaseException:
            await _aclose_iterator(iterator)
            raise
        try:
            first_frame = encode(first_item)
        except BaseException:
            await _aclose_iterator(iterator)
            raise
        return _PrimedV03Stream(iterator, first_frame, encode, encode_error)
