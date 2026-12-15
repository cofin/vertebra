"""HTTP and WebSocket exception hierarchy, handler lookup, and error response builders."""

import http
import traceback
from collections.abc import Callable, Mapping
from typing import Any, Final

import msgspec

from vertebra._vertebra import Headers, Request, Response
from vertebra.framework.routing.negotiation import negotiate_media_type
from vertebra.typing import ImproperConfigurationError, VertebraError
from vertebra.utils.serializers import encode_json_bytes, encode_json_bytes_with_encoders

__all__ = (
    "AfterExceptionHookHandler",
    "BadGatewayException",
    "BadRequestException",
    "BeforeSendHookHandler",
    "ClientException",
    "ConflictException",
    "ExceptionHandler",
    "ExceptionHandlersMap",
    "GatewayTimeoutException",
    "GoneException",
    "HTTPException",
    "InternalServerException",
    "LengthRequiredException",
    "MethodNotAllowedException",
    "NoRouteMatchFoundException",
    "NotAcceptableException",
    "NotAuthorizedException",
    "NotFoundException",
    "NotImplementedException",
    "PayloadTooLargeException",
    "PermissionDeniedException",
    "PreconditionFailedException",
    "RouteNameCollisionError",
    "ServerException",
    "ServiceUnavailableException",
    "TooManyRequestsException",
    "UnprocessableEntityException",
    "UnsupportedMediaTypeException",
    "ValidationException",
    "WebSocketDisconnect",
    "WebSocketException",
    "_AsyncErrorStub",
    "create_debug_response",
    "create_exception_response",
    "get_exception_handler",
    "log_traceback_opt_in",
)

type ExceptionHandler = Callable[[Any, Any], Any]
type ExceptionHandlersMap = dict[int | type[Exception], ExceptionHandler]
type AfterExceptionHookHandler = Callable[[Exception, Any], Any]
type BeforeSendHookHandler = Callable[[Any, Any], Any]


class _AsyncErrorStub(msgspec.Struct, frozen=True, gc=False):
    """Lightweight request metadata carrier avoiding BatchSnapshot retention across await."""

    request_id: int
    method: str = "-"
    path: str = "-"


class HTTPException(VertebraError):
    """Base HTTP exception carrying a status code, detail message, headers, and optional extra data."""

    status_code: int = 500

    def __init__(
        self,
        *args: Any,
        detail: str | None = None,
        status_code: int | None = None,
        headers: dict[str, str] | None = None,
        extra: dict[str, Any] | list[Any] | None = None,
    ) -> None:
        resolved_status = self.status_code if status_code is None else int(status_code)
        if detail is not None:
            resolved_detail = detail
        elif args:
            resolved_detail = str(args[0])
        else:
            resolved_detail = _default_status_phrase(resolved_status)

        self.status_code = resolved_status
        self.detail = resolved_detail
        self.headers: dict[str, str] | None = dict(headers) if headers is not None else None
        self.extra: dict[str, Any] | list[Any] | None = extra
        if detail is None and args:
            super().__init__(resolved_detail, *args[1:])
        else:
            super().__init__(resolved_detail)

    def __repr__(self) -> str:
        """Return a developer-readable representation of the HTTP exception."""
        return f"{type(self).__name__}(status_code={self.status_code}, detail={self.detail!r})"


class ClientException(HTTPException):
    """Base exception for 4xx client error responses."""

    status_code: int = 400


class BadRequestException(ClientException):
    """HTTP 400 Bad Request exception."""

    status_code: int = 400


class ValidationException(BadRequestException):
    """HTTP 400 validation error exception."""

    status_code: int = 400


class NotAuthorizedException(ClientException):
    """HTTP 401 Unauthorized exception."""

    status_code: int = 401


class PermissionDeniedException(ClientException):
    """HTTP 403 Forbidden exception."""

    status_code: int = 403


class NotFoundException(ClientException):
    """HTTP 404 Not Found exception."""

    status_code: int = 404


class MethodNotAllowedException(ClientException):
    """HTTP 405 Method Not Allowed exception."""

    status_code: int = 405


class NotAcceptableException(ClientException):
    """HTTP 406 Not Acceptable exception."""

    status_code: int = 406


class ConflictException(ClientException):
    """HTTP 409 Conflict exception."""

    status_code: int = 409


class GoneException(ClientException):
    """HTTP 410 Gone exception."""

    status_code: int = 410


class LengthRequiredException(ClientException):
    """HTTP 411 Length Required exception."""

    status_code: int = 411


class PreconditionFailedException(ClientException):
    """HTTP 412 Precondition Failed exception."""

    status_code: int = 412


class PayloadTooLargeException(ClientException):
    """HTTP 413 Payload Too Large exception."""

    status_code: int = 413


class UnsupportedMediaTypeException(ClientException):
    """HTTP 415 Unsupported Media Type exception."""

    status_code: int = 415


class UnprocessableEntityException(ClientException):
    """HTTP 422 Unprocessable Content exception."""

    status_code: int = 422


class TooManyRequestsException(ClientException):
    """HTTP 429 Too Many Requests exception."""

    status_code: int = 429


class ServerException(HTTPException):
    """Base exception for 5xx server error responses."""

    status_code: int = 500


class InternalServerException(ServerException):
    """HTTP 500 Internal Server Error exception."""

    status_code: int = 500


class NotImplementedException(ServerException):
    """HTTP 501 Not Implemented exception."""

    status_code: int = 501


class BadGatewayException(ServerException):
    """HTTP 502 Bad Gateway exception."""

    status_code: int = 502


class ServiceUnavailableException(ServerException):
    """HTTP 503 Service Unavailable exception."""

    status_code: int = 503


class GatewayTimeoutException(ServerException):
    """HTTP 504 Gateway Timeout exception."""

    status_code: int = 504


class WebSocketException(VertebraError):
    """WebSocket exception carrying a close code and human-readable reason."""

    code: int = 1000
    reason: str = ""

    def __init__(
        self,
        code: int = 1000,
        reason: str = "",
        *,
        detail: str | None = None,
    ) -> None:
        self.code = int(code)
        self.reason = detail if detail is not None else reason
        super().__init__(self.reason)

    @property
    def detail(self) -> str:
        """Human-readable WebSocket close reason string."""
        return self.reason

    def __repr__(self) -> str:
        """Return a developer-readable representation of the WebSocket exception."""
        return f"{type(self).__name__}(code={self.code}, reason={self.reason!r})"


class WebSocketDisconnect(WebSocketException):
    """Raised when a WebSocket connection disconnects."""

    code: int = 1000
    reason: str = ""


class RouteNameCollisionError(ImproperConfigurationError):
    """Raised when two routes are registered with the same explicit route name."""


class _UnrenderableMediaTypeError(ImproperConfigurationError):
    """Raised when a handler result cannot be encoded under the route's declared media type."""

    response_content_type: str

    def __init__(self, detail: str, *, response_content_type: str) -> None:
        super().__init__(detail)
        self.response_content_type = response_content_type


class NoRouteMatchFoundException(VertebraError):
    """Raised when reverse URL resolution fails for an unknown route name or invalid path parameters."""


def log_traceback_opt_in[F: ExceptionHandler](handler: F, *, log_traceback: bool = True) -> F:
    """Mark an exception handler to opt in or out of server traceback logging."""
    setattr(handler, _LOG_TRACEBACK_ATTR, bool(log_traceback))
    return handler


def get_exception_handler(
    exception_handlers: Mapping[int | type[Exception], ExceptionHandler],
    exc: Exception,
) -> ExceptionHandler | None:
    """Resolve the matching exception handler by HTTP status code then exception MRO."""
    if not exception_handlers:
        return None
    if isinstance(exc, HTTPException) and exc.status_code in exception_handlers:
        return exception_handlers[exc.status_code]
    for cls in type(exc).__mro__:
        if issubclass(cls, Exception) and cls in exception_handlers:
            return exception_handlers[cls]
    return None


def create_exception_response(
    request: "Request | _AsyncErrorStub | None",
    exc: Exception,
    *,
    debug: bool = False,
    type_encoders: Mapping[Any, Callable[[Any], Any]] | None = None,
) -> Response:
    """Convert an exception into an HTTP response with optional custom JSON type encoders."""
    req_id = _extract_request_id(request)
    if isinstance(exc, HTTPException):
        payload: dict[str, Any] = {
            "status_code": exc.status_code,
            "detail": exc.detail,
        }
        if exc.extra is not None:
            payload["extra"] = exc.extra
        body = encode_json_bytes_with_encoders(payload, type_encoders)
        headers: list[tuple[str, str]] = list(exc.headers.items()) if exc.headers else []
        if not any(name.lower() == "content-type" for name, _ in headers):
            headers.append(("content-type", "application/json"))
        return Response(
            status=exc.status_code,
            body=body,
            headers=headers,
            request_id=req_id,
        )
    if debug:
        return create_debug_response(request, exc)
    content_type = "application/json"
    if isinstance(exc, _UnrenderableMediaTypeError):
        base_media_type = exc.response_content_type.split(";", 1)[0].strip().lower()
        if base_media_type in {"text/plain", "application/json"} or base_media_type.endswith("+json"):
            content_type = exc.response_content_type
    body = encode_json_bytes({"status_code": 500, "detail": "Internal Server Error"})
    return Response(
        status=500,
        body=body,
        headers=[("content-type", content_type)],
        request_id=req_id,
    )


def create_debug_response(
    request: "Request | _AsyncErrorStub | None",
    exc: Exception,
) -> Response:
    """Build a plain-traceback debug response formatted as text/plain or application/json."""
    status = exc.status_code if isinstance(exc, HTTPException) else 500
    method = (request.method or "-") if request is not None else "-"
    path = (request.path or "-") if request is not None else "-"
    req_id = _extract_request_id(request)
    lines = traceback.format_exception(type(exc), exc, exc.__traceback__)
    accept = _extract_header(request.headers, "accept") if isinstance(request, Request) else ""
    media_type = negotiate_media_type(
        accept,
        ("application/json", "text/plain"),
        default="application/json",
    )

    if media_type == "text/plain":
        text_body = f"{method} {path} -> {status} {type(exc).__qualname__}: {exc}\n\n{''.join(lines)}"
        return Response(
            status=status,
            body=text_body.encode("utf-8"),
            headers=[("content-type", "text/plain; charset=utf-8")],
            request_id=req_id,
        )

    payload = {
        "status_code": status,
        "detail": str(exc) or type(exc).__name__,
        "exception_type": type(exc).__qualname__,
        "traceback": lines,
        "request": {
            "method": method,
            "path": path,
            "request_id": req_id,
        },
    }
    return Response(
        status=status,
        body=encode_json_bytes(payload),
        headers=[("content-type", "application/json")],
        request_id=req_id,
    )


_LOG_TRACEBACK_ATTR: Final[str] = "__vertebra_log_traceback__"


def _default_status_phrase(status_code: int) -> str:
    """Return the standard HTTP reason phrase for status_code or an empty string if non-standard."""
    try:
        return http.HTTPStatus(status_code).phrase
    except ValueError:
        return ""


def _extract_request_id(request: "Request | _AsyncErrorStub | None") -> int:
    """Extract an integer request identifier from request, defaulting to 0 when absent."""
    return request.request_id if request is not None else 0


def _extract_header(headers: Headers | None, name: str) -> str:
    """Extract a header value case-insensitively from a native Headers collection."""
    if headers is None:
        return ""
    return ", ".join(headers.get_all(name))
