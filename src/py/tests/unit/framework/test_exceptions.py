"""Unit tests for HTTPException hierarchy, WebSocketException, handler lookup, and debug responses."""

import datetime
from http import HTTPStatus
from typing import Any
from uuid import UUID

import pytest

import vertebra
import vertebra.framework as framework_pkg
from vertebra._vertebra import Request, Response
from vertebra.framework.exceptions import (
    AsyncErrorStub,
    BadGatewayException,
    BadRequestException,
    ClientException,
    ConflictException,
    ExceptionHandlersMap,
    GatewayTimeoutException,
    GoneException,
    HTTPException,
    InternalServerException,
    LengthRequiredException,
    MethodNotAllowedException,
    NoRouteMatchFoundException,
    NotAcceptableException,
    NotAuthorizedException,
    NotFoundException,
    NotImplementedException,
    PayloadTooLargeException,
    PermissionDeniedException,
    PreconditionFailedException,
    RouteNameCollisionError,
    ServerException,
    ServiceUnavailableException,
    TooManyRequestsException,
    UnprocessableEntityException,
    UnsupportedMediaTypeException,
    ValidationException,
    WebSocketDisconnect,
    WebSocketException,
    create_debug_response,
    create_exception_response,
    get_exception_handler,
    log_traceback_opt_in,
)
from vertebra.framework.security import PermissionDeniedError, SecurityContext
from vertebra.typing import ImproperConfigurationError, VertebraError
from vertebra.utils.serializers import decode_json, encode_json_bytes_with_encoders


class _BaseDomainToken:
    """Base domain value used to verify MRO encoder fallback."""

    def __init__(self, label: str) -> None:
        self.label = label


class _ExactDomainToken(_BaseDomainToken):
    """Subclass domain value used to verify exact-type encoder precedence."""


def _header_map(response: Response) -> dict[str, str]:
    """Decode response headers into a lowercase-keyed dictionary."""
    return {key.decode("latin-1").lower(): value.decode("latin-1") for key, value in response.headers}


def _header_list_for(response: Response, name: str) -> list[str]:
    """Return all header values matching name case-insensitively."""
    target = name.lower()
    return [value.decode("latin-1") for key, value in response.headers if key.decode("latin-1").lower() == target]


def _raise_runtime_error(message: str) -> RuntimeError:
    """Raise and capture a RuntimeError with an active traceback."""

    def _boom() -> None:
        raise RuntimeError(message)

    try:
        _boom()
    except RuntimeError as exc:
        return exc
    raise AssertionError("unreachable")


@pytest.mark.parametrize(
    ("exc_cls", "expected_status", "expected_parent"),
    [
        (BadRequestException, 400, ClientException),
        (ValidationException, 400, BadRequestException),
        (NotAuthorizedException, 401, ClientException),
        (PermissionDeniedException, 403, ClientException),
        (NotFoundException, 404, ClientException),
        (MethodNotAllowedException, 405, ClientException),
        (NotAcceptableException, 406, ClientException),
        (ConflictException, 409, ClientException),
        (GoneException, 410, ClientException),
        (LengthRequiredException, 411, ClientException),
        (PreconditionFailedException, 412, ClientException),
        (PayloadTooLargeException, 413, ClientException),
        (UnsupportedMediaTypeException, 415, ClientException),
        (UnprocessableEntityException, 422, ClientException),
        (TooManyRequestsException, 429, ClientException),
        (InternalServerException, 500, ServerException),
        (NotImplementedException, 501, ServerException),
        (BadGatewayException, 502, ServerException),
        (ServiceUnavailableException, 503, ServerException),
        (GatewayTimeoutException, 504, ServerException),
    ],
)
def test_http_exception_subclasses_defaults(
    exc_cls: type[HTTPException],
    expected_status: int,
    expected_parent: type[HTTPException],
) -> None:
    """All 20 standard 4xx/5xx subclasses expose exact status codes and HTTP phrase details."""
    exc = exc_cls()
    assert isinstance(exc, expected_parent)
    assert isinstance(exc, HTTPException)
    assert isinstance(exc, VertebraError)
    assert exc.status_code == expected_status
    assert exc.detail == HTTPStatus(expected_status).phrase
    assert exc.headers is None
    assert exc.extra is None
    assert repr(exc) == f"{exc_cls.__name__}(status_code={expected_status}, detail={exc.detail!r})"


def test_http_exception_custom_fields_and_edge_cases() -> None:
    """HTTPException preserves custom attributes, isolates headers, handles non-standard codes, and keeps empty detail."""
    caller_headers = {"X-A": "1"}
    custom = HTTPException(
        detail="teapot",
        status_code=499,
        headers=caller_headers,
        extra={"k": "v"},
    )
    caller_headers["X-A"] = "mutated"

    assert custom.status_code == 499
    assert custom.detail == "teapot"
    assert custom.headers == {"X-A": "1"}
    assert custom.extra == {"k": "v"}

    non_standard_default = HTTPException(status_code=499)
    assert non_standard_default.status_code == 499
    assert non_standard_default.detail == ""

    empty_detail = HTTPException(detail="", status_code=404)
    assert empty_detail.status_code == 404
    assert empty_detail.detail == ""

    positional = NotFoundException("item missing", "ctx")
    assert positional.status_code == 404
    assert positional.detail == "item missing"
    assert positional.args == ("item missing", "ctx")


def test_encode_json_bytes_with_encoders_and_exception_response() -> None:
    """Custom type_encoders prioritize exact types over base MRO classes and preserve built-in UUID/datetime encoding."""
    sample_uuid = UUID("12345678-1234-5678-1234-567812345678")
    sample_dt = datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.UTC)
    encoders: dict[Any, Any] = {
        _BaseDomainToken: lambda value: f"base:{value.label}",
        _ExactDomainToken: lambda value: f"exact:{value.label}",
    }

    plain_bytes = encode_json_bytes_with_encoders({"ok": True})
    assert decode_json(plain_bytes) == {"ok": True}

    request = Request.from_parts("GET", "/items/1", request_id=42)
    exc = BadRequestException(
        "invalid payload",
        extra={
            "exact": _ExactDomainToken("alpha"),
            "base": _BaseDomainToken("beta"),
            "id": sample_uuid,
            "at": sample_dt,
        },
    )
    response = create_exception_response(request, exc, type_encoders=encoders)
    assert response.status == 400
    assert response.request_id == 42
    assert decode_json(response.body) == {
        "status_code": 400,
        "detail": "invalid payload",
        "extra": {
            "exact": "exact:alpha",
            "base": "base:beta",
            "id": str(sample_uuid),
            "at": "2026-01-02T03:04:05Z",
        },
    }


@pytest.mark.parametrize(
    ("exc", "expected_code", "expected_reason"),
    [
        (WebSocketException(), 1000, ""),
        (WebSocketException(code=4403, reason="forbidden"), 4403, "forbidden"),
        (WebSocketException(code=4403, detail="forbidden"), 4403, "forbidden"),
        (WebSocketDisconnect(), 1000, ""),
        (WebSocketDisconnect(code=1001, reason="going away"), 1001, "going away"),
    ],
)
def test_websocket_exceptions(
    exc: WebSocketException,
    expected_code: int,
    expected_reason: str,
) -> None:
    """WebSocketException and WebSocketDisconnect expose code, reason, and read-only detail."""
    assert isinstance(exc, WebSocketException)
    assert isinstance(exc, VertebraError)
    assert exc.code == expected_code
    assert exc.reason == expected_reason
    assert exc.detail == expected_reason


def test_permission_denied_error_dual_inheritance() -> None:
    """PermissionDeniedError inherits from both PermissionDeniedException and PermissionError with kwargs support."""
    positional = PermissionDeniedError("blocked")
    assert isinstance(positional, PermissionError)
    assert isinstance(positional, PermissionDeniedException)
    assert isinstance(positional, HTTPException)
    assert positional.status_code == 403
    assert positional.detail == "blocked"
    assert str(positional) == "blocked"

    keyword = PermissionDeniedError(detail="rbac", headers={"X-G": "1"}, extra={"scope": "admin"})
    assert isinstance(keyword, PermissionError)
    assert isinstance(keyword, PermissionDeniedException)
    assert isinstance(keyword, HTTPException)
    assert keyword.status_code == 403
    assert keyword.detail == "rbac"
    assert keyword.headers == {"X-G": "1"}
    assert keyword.extra == {"scope": "admin"}

    default_err = PermissionDeniedError()
    assert default_err.status_code == 403
    assert default_err.detail == "Forbidden"

    with pytest.raises(PermissionError) as caught:
        SecurityContext(principal=None).enforce()
    assert isinstance(caught.value, HTTPException)
    assert caught.value.status_code == 403


def test_get_exception_handler_precedence() -> None:
    """get_exception_handler resolves HTTP status code before exception class and walks MRO in order."""

    def h_code(request: Any, exc: Any) -> str:
        return "code"

    def h_cls(request: Any, exc: Any) -> str:
        return "cls"

    def h_base(request: Any, exc: Any) -> str:
        return "base"

    def h_all(request: Any, exc: Any) -> str:
        return "all"

    handlers: ExceptionHandlersMap = {
        404: h_code,
        NotFoundException: h_cls,
        ClientException: h_base,
        Exception: h_all,
    }

    assert get_exception_handler(handlers, NotFoundException()) is h_code
    assert get_exception_handler(handlers, BadRequestException()) is h_base
    assert get_exception_handler(handlers, ValueError("bad")) is h_all
    assert get_exception_handler({}, NotFoundException()) is None
    assert get_exception_handler({404: h_code}, ValueError("unmatched")) is None


def test_create_exception_response_json_and_headers() -> None:
    """create_exception_response encodes HTTPException payload, merges headers, and handles non-HTTP exceptions."""
    request = Request.from_parts("GET", "/widgets/7", request_id=7)
    exc = NotFoundException("missing", headers={"X-Id": "7"}, extra={"id": 7})
    response = create_exception_response(request, exc)

    assert response.status == 404
    assert response.request_id == 7
    headers = _header_map(response)
    assert headers["content-type"] == "application/json"
    assert headers["x-id"] == "7"
    assert decode_json(response.body) == {
        "status_code": 404,
        "detail": "missing",
        "extra": {"id": 7},
    }

    minimal = create_exception_response(request, NotFoundException("missing"))
    assert decode_json(minimal.body) == {"status_code": 404, "detail": "missing"}

    custom_ct = create_exception_response(
        request,
        BadRequestException("problem", headers={"Content-Type": "application/problem+json"}),
    )
    assert _header_list_for(custom_ct, "content-type") == ["application/problem+json"]

    unhandled = create_exception_response(request, RuntimeError("boom"), debug=False)
    assert unhandled.status == 500
    assert _header_map(unhandled)["content-type"] == "application/json"
    assert decode_json(unhandled.body) == {"status_code": 500, "detail": "Internal Server Error"}

    debug_resp = create_exception_response(request, _raise_runtime_error("boom"), debug=True)
    assert debug_resp.status == 500
    debug_payload = decode_json(debug_resp.body)
    assert debug_payload["exception_type"] == "RuntimeError"
    assert any("RuntimeError: boom" in line for line in debug_payload["traceback"])


@pytest.mark.parametrize(
    ("accept_header", "expect_plain"),
    [
        ("application/json", False),
        ("text/plain", True),
        ("text/plain, application/json", False),
    ],
)
def test_create_debug_response_content_negotiation(accept_header: str, expect_plain: bool) -> None:
    """create_debug_response renders plain Python tracebacks in JSON or text/plain without Rich box chars."""
    request = Request.from_parts(
        "POST",
        "/boom",
        request_id=99,
        headers=[("Accept", accept_header)],
    )
    exc = _raise_runtime_error("boom")
    response = create_debug_response(request, exc)
    headers = _header_map(response)
    assert response.status == 500
    assert response.request_id == 99

    box_chars = ("╭", "╰", "│")
    if expect_plain:
        assert headers["content-type"] == "text/plain; charset=utf-8"
        text = response.body.decode("utf-8")
        assert text.startswith("POST /boom -> 500 RuntimeError: boom\n\n")
        assert "Traceback (most recent call last):" in text
        assert "RuntimeError: boom" in text
        assert not any(ch in text for ch in box_chars)
    else:
        assert headers["content-type"] == "application/json"
        payload = decode_json(response.body)
        assert payload["status_code"] == 500
        assert payload["detail"] == "boom"
        assert payload["exception_type"] == "RuntimeError"
        assert payload["request"] == {"method": "POST", "path": "/boom", "request_id": 99}
        joined = "".join(payload["traceback"])
        assert "Traceback (most recent call last):" in joined
        assert "RuntimeError: boom" in joined
        assert not any(ch in joined for ch in box_chars)


@pytest.mark.parametrize(
    ("accept", "expected_content_type"),
    [
        ("", "application/json"),
        ("*/*", "application/json"),
        ("text/plain", "text/plain; charset=utf-8"),
        ("text/plain, */*;q=0.5", "text/plain; charset=utf-8"),
        ("text/plain;q=0.9, application/json;q=0.2", "text/plain; charset=utf-8"),
        ("text/plain;q=0.2, application/json;q=0.9", "application/json"),
        ("application/json;q=0, text/plain", "text/plain; charset=utf-8"),
        ("text/plain;q=0", "application/json"),
        ("text/*", "text/plain; charset=utf-8"),
        ("text/html, application/xml;q=0.9, */*;q=0.8", "application/json"),
    ],
)
def test_create_debug_response_accept_negotiation(accept: str, expected_content_type: str) -> None:
    """create_debug_response negotiates Accept quality values, q=0 exclusions, and wildcards."""
    request = Request.from_parts("GET", "/boom", b"", headers=[("accept", accept)])
    response = create_debug_response(request, RuntimeError("boom"))
    assert response.status == 500
    assert _header_map(response)["content-type"] == expected_content_type


def test_create_debug_response_none_and_async_error_stub() -> None:
    """create_debug_response handles None and _AsyncErrorStub request carriers."""
    exc = _raise_runtime_error("stub-boom")
    none_response = create_debug_response(None, exc)
    assert none_response.status == 500
    assert none_response.request_id == 0
    assert decode_json(none_response.body)["request"] == {"method": "-", "path": "-", "request_id": 0}

    stub_response = create_debug_response(AsyncErrorStub(request_id=12, method="DELETE", path="/items/1"), exc)
    assert stub_response.status == 500
    assert stub_response.request_id == 12
    assert decode_json(stub_response.body)["request"] == {"method": "DELETE", "path": "/items/1", "request_id": 12}


def test_log_traceback_opt_in_marker() -> None:
    """log_traceback_opt_in sets __vertebra_log_traceback__ boolean on handler and returns it."""

    def handler(request: Any, exc: Any) -> Any:
        return None

    marked_true = log_traceback_opt_in(handler)
    assert marked_true is handler
    assert getattr(handler, "__vertebra_log_traceback__", None) is True

    marked_false = log_traceback_opt_in(handler, log_traceback=False)
    assert marked_false is handler
    assert getattr(handler, "__vertebra_log_traceback__", None) is False


def test_route_name_collision_and_no_route_match_exceptions() -> None:
    """RouteNameCollisionError and NoRouteMatchFoundException expose expected hierarchy, exports, and 500 behavior."""
    collision = RouteNameCollisionError("duplicate name")
    assert isinstance(collision, ImproperConfigurationError)
    assert isinstance(collision, VertebraError)
    assert not isinstance(collision, HTTPException)

    no_match = NoRouteMatchFoundException("missing route")
    assert isinstance(no_match, VertebraError)
    assert not isinstance(no_match, HTTPException)

    request = Request.from_parts("GET", "/redirect", request_id=19)
    response = create_exception_response(request, no_match)
    assert response.status == 500
    assert decode_json(response.body) == {"status_code": 500, "detail": "Internal Server Error"}

    assert vertebra.HTTPException is HTTPException
    assert vertebra.NotFoundException is NotFoundException
    assert vertebra.ValidationException is ValidationException
    assert framework_pkg.HTTPException is HTTPException
    assert not hasattr(vertebra, "RouteNameCollisionError")
    assert not hasattr(vertebra, "NoRouteMatchFoundException")
    assert not hasattr(framework_pkg, "RouteNameCollisionError")
    assert not hasattr(framework_pkg, "NoRouteMatchFoundException")
