"""JSON-RPC 2.0 router, envelope structures, and dispatch logic.

This module provides single and batch JSON-RPC 2.0 processing, strict notification
suppression, standardized error handling, and sensitive error masking for agentic protocols.
"""

import inspect
import logging
from collections.abc import Callable, Coroutine, Mapping
from typing import Any

import anyio
import msgspec

from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = [
    "FRAME_KIND_BATCH_REQUEST",
    "FRAME_KIND_NOTIFICATION",
    "FRAME_KIND_RESPONSE",
    "FRAME_KIND_SINGLE_REQUEST",
    "INTERNAL_ERROR",
    "INVALID_PARAMS",
    "INVALID_REQUEST",
    "MAX_REFLECTED_METHOD_LENGTH",
    "METHOD_NOT_FOUND",
    "PARSE_ERROR",
    "UNKNOWN_CALL_SHAPE",
    "CallableShape",
    "JSONRPCError",
    "JSONRPCException",
    "JSONRPCRequest",
    "JSONRPCResponse",
    "JSONRPCRouter",
    "callable_shape",
    "parse_request",
    "truncate_method_name",
]

logger = logging.getLogger(__name__)

PARSE_ERROR: int = -32700
INVALID_REQUEST: int = -32600
METHOD_NOT_FOUND: int = -32601
INVALID_PARAMS: int = -32602
INTERNAL_ERROR: int = -32603

FRAME_KIND_NOTIFICATION: int = 0
FRAME_KIND_SINGLE_REQUEST: int = 1
FRAME_KIND_BATCH_REQUEST: int = 2
FRAME_KIND_RESPONSE: int = 3
MAX_REFLECTED_METHOD_LENGTH: int = 128


def truncate_method_name(method: str, limit: int = MAX_REFLECTED_METHOD_LENGTH) -> str:
    """Truncate a JSON-RPC method name reflected in error messages to ``limit`` characters."""
    return method[:limit] if len(method) > limit else method


class JSONRPCError(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """JSON-RPC 2.0 error object."""

    code: int
    message: str
    data: Any = None

    def to_dict(self) -> dict[str, Any]:
        """Convert the error payload to a serializable dictionary."""
        payload: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.data is not None:
            payload["data"] = self.data
        return payload


class JSONRPCRequest(msgspec.Struct, frozen=True, gc=False, kw_only=True, forbid_unknown_fields=True):
    """JSON-RPC 2.0 request or notification envelope."""

    method: str
    """JSON-RPC method name to invoke."""
    jsonrpc: str = "2.0"
    """Protocol version marker (``"2.0"``)."""
    params: Any = None
    """Optional structured request parameters."""
    id: str | int | None = None
    """Request identifier, or ``None`` for notifications and explicit null IDs."""
    has_id: bool = False
    """Whether the ``id`` member was explicitly present in the incoming envelope."""

    def __post_init__(self) -> None:
        if self.id is not None and not self.has_id:
            msgspec.structs.force_setattr(self, "has_id", True)

    @property
    def is_notification(self) -> bool:
        """Return True when the envelope represents a notification without an ``id`` member."""
        return not self.has_id


class JSONRPCResponse(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """JSON-RPC 2.0 response envelope."""

    jsonrpc: str = "2.0"
    id: str | int | None = None
    result: Any = None
    error: JSONRPCError | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convert the response payload to a serializable dictionary."""
        payload: dict[str, Any] = {"jsonrpc": self.jsonrpc, "id": self.id}
        if self.error is not None:
            payload["error"] = self.error.to_dict()
        else:
            payload["result"] = self.result
        return payload


class JSONRPCException(Exception):
    """Exception indicating a structured JSON-RPC error response."""

    def __init__(
        self,
        error: JSONRPCError,
        request_id: str | int | None = None,
    ) -> None:
        super().__init__(error.message)
        self.error = error
        self.request_id = request_id


def parse_request(data: Any, *, require_object_params: bool = True) -> JSONRPCRequest:
    """Parse and validate a decoded JSON-RPC 2.0 request object.

    Tracks explicit ``has_id`` so envelopes carrying ``"id": null`` are treated as
    requests rather than notifications.

    Args:
        data: Decoded JSON value expected to be a mapping.
        require_object_params: When True, reject non-object ``params`` values with
            ``INVALID_PARAMS`` (``-32602``).

    Returns:
        A validated :class:`JSONRPCRequest`.

    Raises:
        JSONRPCException: With ``INVALID_REQUEST`` (``-32600``) for malformed envelopes
            or ``INVALID_PARAMS`` (``-32602``) when ``params`` is not a JSON object.
    """
    if not isinstance(data, Mapping):
        raise JSONRPCException(JSONRPCError(code=INVALID_REQUEST, message="Invalid request envelope"))
    has_id = "id" in data
    raw_id = data.get("id")
    if has_id and raw_id is not None and (isinstance(raw_id, bool) or not isinstance(raw_id, (str, int))):
        raise JSONRPCException(JSONRPCError(code=INVALID_REQUEST, message="Invalid request envelope"))
    req_id: str | int | None = raw_id if has_id else None
    method = data.get("method")
    if data.get("jsonrpc") != "2.0" or not isinstance(method, str) or not method:
        raise JSONRPCException(
            JSONRPCError(code=INVALID_REQUEST, message="Invalid request envelope"),
            request_id=req_id,
        )
    params = data.get("params")
    if require_object_params and params is not None and not isinstance(params, dict):
        raise JSONRPCException(
            JSONRPCError(code=INVALID_PARAMS, message="Invalid params: expected JSON object"),
            request_id=req_id,
        )
    return JSONRPCRequest(
        method=method,
        jsonrpc="2.0",
        params=params,
        id=req_id,
        has_id=has_id,
    )


type HandlerCallable = Callable[..., Coroutine[Any, Any, Any] | Any]


class CallableShape(msgspec.Struct, frozen=True, gc=False):
    """Call shape of a handler or callback, computed once at registration."""

    positional: tuple[str, ...] = ()
    """Names of parameters that accept a positional argument, in order."""
    has_varargs: bool = False
    """Whether the callable declares ``*args``."""
    parameters: frozenset[str] = frozenset()
    """Names of every declared parameter."""
    context_names: tuple[str, ...] = ()
    """Parameters named ``context`` or annotated with a class named ``AgentContext``."""


UNKNOWN_CALL_SHAPE = CallableShape()
"""Shape ``callable_shape`` returns when the signature is unavailable; compare with ``is``."""


def callable_shape(fn: Callable[..., Any]) -> CallableShape:
    """Return the call shape of ``fn`` from one ``inspect.signature`` call.

    Args:
        fn: Handler or callback to inspect.

    Returns:
        The call shape, or ``UNKNOWN_CALL_SHAPE`` itself when the signature is unavailable.
    """
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return UNKNOWN_CALL_SHAPE
    params = sig.parameters
    return CallableShape(
        positional=tuple(name for name, p in params.items() if p.kind in _POSITIONAL_KINDS),
        has_varargs=any(p.kind is inspect.Parameter.VAR_POSITIONAL for p in params.values()),
        parameters=frozenset(params),
        context_names=tuple(
            name
            for name, p in params.items()
            if name == "context" or getattr(p.annotation, "__name__", None) == "AgentContext"
        ),
    )


class JSONRPCRouter:
    """Dispatches JSON-RPC 2.0 single and batch requests to registered handlers."""

    def __init__(self) -> None:
        self._handlers: dict[str, tuple[HandlerCallable, CallableShape]] = {}

    def register(self, method: str, handler: HandlerCallable) -> None:
        """Register a handler function for a JSON-RPC method and store its call shape."""
        self._handlers[method] = (handler, callable_shape(handler))

    def has_method(self, method: str) -> bool:
        """Return True when a handler is registered for the specified method."""
        return method in self._handlers

    async def dispatch(
        self,
        request: JSONRPCRequest,
        context: Any = None,
    ) -> dict[str, Any] | None:
        """Dispatch a single JSON-RPC request and return the response dictionary or None."""
        entry = self._handlers.get(request.method)
        if entry is None:
            if request.is_notification:
                return None
            return {
                "jsonrpc": "2.0",
                "id": request.id,
                "error": {
                    "code": METHOD_NOT_FOUND,
                    "message": f"Method not found: {truncate_method_name(request.method)}",
                },
            }

        try:
            result = await self._invoke_handler(entry[0], entry[1], request.params, context)
        except JSONRPCException as exc:
            if request.is_notification:
                return None
            return {
                "jsonrpc": "2.0",
                "id": request.id if exc.request_id is None else exc.request_id,
                "error": exc.error.to_dict(),
            }
        except Exception as exc:
            logger.exception("JSON-RPC handler raised unhandled exception for method %s", request.method)
            if request.is_notification:
                return None
            return {
                "jsonrpc": "2.0",
                "id": request.id,
                "error": {
                    "code": INTERNAL_ERROR,
                    "message": "Internal error",
                    "data": {"error": type(exc).__name__},
                },
            }
        else:
            if request.is_notification:
                return None
            return {"jsonrpc": "2.0", "id": request.id, "result": result}

    async def dispatch_payload(
        self,
        raw_bytes: bytes,
        context: Any = None,
    ) -> bytes | None:
        """Parse raw payload bytes, dispatch requests, and return encoded response bytes."""
        if not raw_bytes or not raw_bytes.strip():
            error_resp = {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": PARSE_ERROR, "message": "Parse error: empty payload"},
            }
            return encode_json_bytes(error_resp)

        try:
            parsed = decode_json(raw_bytes)
        except msgspec.DecodeError:
            error_resp = {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": PARSE_ERROR, "message": "Parse error: invalid JSON"},
            }
            return encode_json_bytes(error_resp)

        if isinstance(parsed, list):
            if not parsed:
                error_resp = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": INVALID_REQUEST, "message": "Invalid request: empty batch"},
                }
                return encode_json_bytes(error_resp)

            batch_results: list[dict[str, Any] | None] = [None] * len(parsed)

            async def process_entry(index: int, item: Any) -> None:
                try:
                    req = parse_request(item, require_object_params=True)
                except JSONRPCException as exc:
                    batch_results[index] = {
                        "jsonrpc": "2.0",
                        "id": exc.request_id,
                        "error": exc.error.to_dict(),
                    }
                    return
                batch_results[index] = await self.dispatch(req, context)

            async with anyio.create_task_group() as tg:
                for idx, entry in enumerate(parsed):
                    tg.start_soon(process_entry, idx, entry)

            valid_responses = [res for res in batch_results if res is not None]
            if not valid_responses:
                return None
            return encode_json_bytes(valid_responses)

        if isinstance(parsed, dict):
            try:
                req = parse_request(parsed, require_object_params=True)
            except JSONRPCException as exc:
                err_payload: dict[str, Any] = {
                    "jsonrpc": "2.0",
                    "id": exc.request_id,
                    "error": exc.error.to_dict(),
                }
                return encode_json_bytes(err_payload)
            resp = await self.dispatch(req, context)
            if resp is None:
                return None
            return encode_json_bytes(resp)

        error_resp = {
            "jsonrpc": "2.0",
            "id": None,
            "error": {"code": INVALID_REQUEST, "message": "Invalid request: expected object or array"},
        }
        return encode_json_bytes(error_resp)

    async def _invoke_handler(
        self,
        handler: HandlerCallable,
        shape: CallableShape,
        params: Any,
        context: Any,
    ) -> Any:
        """Invoke a handler with params and optional context injection.

        A dict ``params`` is passed as ``params=<dict>`` to handlers that declare a ``params``
        parameter and unpacked as keyword arguments otherwise. Nested ``params`` keys are never
        unwrapped.
        """
        kwargs: dict[str, Any] = (
            dict.fromkeys(shape.context_names, context) if context is not None and shape.context_names else {}
        )

        if params is None:
            result = handler(**kwargs) if kwargs else handler()
        elif isinstance(params, dict):
            if "params" in shape.parameters:
                result = handler(params=params, **kwargs)
            else:
                call_kwargs = dict(params)
                call_kwargs.update(kwargs)
                result = handler(**call_kwargs)
        elif isinstance(params, (list, tuple)):
            result = handler(*params, **kwargs) if kwargs else handler(*params)
        else:
            result = handler(params, **kwargs) if kwargs else handler(params)

        if inspect.isawaitable(result):
            return await result
        return result


_POSITIONAL_KINDS = frozenset({inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD})
