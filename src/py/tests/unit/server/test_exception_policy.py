"""Unit tests for the centralized exception logging policy and hook execution engine."""

import functools
import gc
import inspect
import io
import logging
import warnings
import weakref
from typing import Any, cast
from unittest.mock import MagicMock

import msgspec
import pytest

from vertebra import di as _framework_di
from vertebra._vertebra import Request, Response
from vertebra.agent.sessions.object_store import _object_store_supports_cas
from vertebra.extensions.alchemy.storage import AlchemyObjectStoreBackend
from vertebra.framework.app import Vertebra
from vertebra.framework.config import AppConfig
from vertebra.framework.exceptions import (
    AsyncErrorStub,
    ConflictException,
    HTTPException,
    NotFoundException,
    ServerException,
    ServiceUnavailableException,
    ValidationException,
    WebSocketDisconnect,
    WebSocketException,
    log_traceback_opt_in,
)
from vertebra.framework.params import ParamValidationError
from vertebra.framework.problem_details import (
    PROBLEM_DETAILS_MEDIA_TYPE,
    ProblemDetailsConfig,
    ProblemDetailsPlugin,
)
from vertebra.framework.queues.base import TaskEnvelope
from vertebra.framework.queues.runner import _invoke_backend_heartbeat
from vertebra.framework.security import PermissionDeniedError
from vertebra.framework.security.guards import GuardPlan
from vertebra.framework.telemetry import TelemetryConfig, TelemetryPlugin
from vertebra.server import responses as _responses_mod
from vertebra.server.dispatch import handlers as _handler_spec
from vertebra.server.dispatch.batch import compile_flattened_mount_spec, compile_worker_middleware_pipeline
from vertebra.server.dispatch.exceptions import (
    _DIRECT_COERCER_CACHE,
    _PREPARED_COERCERS,
    ExceptionDispatchContext,
    ExceptionLogMode,
    _collapse_exception_group,
    _normalize_validation_error,
    apply_before_send_async,
    apply_before_send_sync,
    apply_observation_before_send_async,
    apply_observation_before_send_sync,
    classify_exception_logging,
    handle_exception_async,
    handle_exception_sync,
    is_observation_before_send,
    log_exception_event,
    mark_observation_before_send,
    prepare_response_coercer,
)
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.server.mounts.runners import MountedAppRunner
from vertebra.server.platform import ZPagesConfig, ZPagesPlugin
from vertebra.server.responses.coercion import coerce_middleware_response, coerce_response, format_default_native_error
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.serializers import decode_json

_TEST_LOGGER_NAME = "vertebra.server.exceptions.test"
_DI_MODULE = _framework_di


class UpstreamTimeoutError(RuntimeError):
    """Domain error representing a 503 upstream failure."""


def _make_request(
    *,
    method: str = "GET",
    path: str = "/orders",
    request_id: int = 42,
    headers: list[tuple[str, str]] | None = None,
) -> Request:
    """Create a native Request for policy tests."""
    return Request.from_parts(
        method,
        path,
        request_id=request_id,
        headers=headers,
    )


def _header_map(response: Response) -> dict[str, str]:
    """Decode response headers into a lowercase-keyed dictionary."""
    return {key.decode("latin-1").lower(): value.decode("latin-1") for key, value in response.headers}


def _raised_error[E: Exception](exc: E) -> E:
    """Raise and capture an exception so its __traceback__ is populated."""
    try:
        raise exc
    except type(exc) as caught:
        return caught


def _dummy_handler(request: Any, exc: Any) -> Response:
    """No-op handler used to verify classification rules."""
    return Response(status=500, body=b"handled")


def _opted_in_handler(request: Any, exc: Any) -> Response:
    """Handler opted in to traceback logging."""
    return Response(status=503, body=b"upstream down")


log_traceback_opt_in(_opted_in_handler, log_traceback=True)


def _opted_out_handler(request: Any, exc: Any) -> Response:
    """Handler explicitly opted out of traceback logging."""
    return Response(status=503, body=b"upstream down")


log_traceback_opt_in(_opted_out_handler, log_traceback=False)


@pytest.mark.parametrize(
    ("exc", "status_code", "matched_handler", "expected_mode"),
    [
        (WebSocketException(code=4403, reason="denied"), 4403, None, "none"),
        (WebSocketException(code=1011, reason="boom"), 500, _opted_in_handler, "none"),
        (WebSocketDisconnect(code=1001, reason="away"), 1001, None, "none"),
        (NotFoundException("missing"), 404, None, "none"),
        (PermissionDeniedError("forbidden"), 403, None, "none"),
        (ValidationException("invalid"), 400, None, "none"),
        (ValueError("bad input"), 422, _dummy_handler, "none"),
        (UpstreamTimeoutError("timeout"), 503, _dummy_handler, "summary"),
        (UpstreamTimeoutError("timeout"), 503, _opted_out_handler, "summary"),
        (UpstreamTimeoutError("timeout"), 503, _opted_in_handler, "traceback"),
        (ServerException("internal"), 500, None, "traceback"),
        (ServiceUnavailableException("down"), 503, None, "traceback"),
        (RuntimeError("crash"), 500, None, "traceback"),
    ],
)
def test_classify_exception_logging_matrix(
    exc: Exception,
    status_code: int,
    matched_handler: Any,
    expected_mode: ExceptionLogMode,
) -> None:
    """Single-source-of-truth classification matches all five rows of the logging matrix."""
    mode = classify_exception_logging(
        exc,
        status_code=status_code,
        matched_handler=matched_handler,
    )
    assert mode == expected_mode


@pytest.mark.parametrize(
    ("exc", "handlers", "expected_status"),
    [
        (NotFoundException("missing"), {}, 404),
        (PermissionDeniedError("denied"), {}, 403),
        (
            ValueError("invalid"),
            {ValueError: lambda req, err: Response(status=422, body=b'{"error":"invalid"}')},
            422,
        ),
    ],
)
def test_mapped_client_errors_emit_zero_logs(
    exc: Exception,
    handlers: dict[int | type[Exception], Any],
    expected_status: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Mapped < 500 client errors and default ClientExceptions return responses with 0 log records."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.client")
    req = _make_request(request_id=7)
    ctx = ExceptionDispatchContext(exception_handlers=handlers)

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        resp = handle_exception_sync(exc, req, ctx, logger=logger)

    assert resp.status == expected_status
    assert resp.request_id == 7
    assert caplog.records == []


def test_websocket_exception_logs_nothing(caplog: pytest.LogCaptureFixture) -> None:
    """WebSocketException classifies as none and produces zero log records."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.ws")
    req = _make_request(path="/ws", request_id=9)
    exc = WebSocketException(code=4403, reason="denied")

    assert classify_exception_logging(exc, status_code=500, matched_handler=None) == "none"

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        log_exception_event(exc, req, status_code=500, mode="none", logger=logger)
        handle_exception_sync(exc, req, ExceptionDispatchContext(), logger=logger)

    assert caplog.records == []


@pytest.mark.parametrize("opt_in", [False, True])
def test_mapped_server_domain_error_summary_vs_opt_in(
    opt_in: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Mapped >= 500 domain errors emit a summary by default and full traceback only when opted in."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.mapped500.{opt_in}")
    req = _make_request(method="POST", path="/checkout", request_id=88)
    exc = _raised_error(UpstreamTimeoutError("upstream timed out"))

    def _handle_timeout(request: Any, error: UpstreamTimeoutError) -> Response:
        return Response(status=503, body=b'{"detail":"upstream"}', headers=[("content-type", "application/json")])

    handler = log_traceback_opt_in(_handle_timeout, log_traceback=opt_in)
    ctx = ExceptionDispatchContext(exception_handlers={UpstreamTimeoutError: handler})

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        resp = handle_exception_sync(exc, req, ctx, logger=logger)

    assert resp.status == 503
    assert resp.request_id == 88
    assert len(caplog.records) == 1
    record = caplog.records[0]
    assert record.levelno == logging.ERROR
    msg = record.getMessage()
    assert "POST" in msg
    assert "/checkout" in msg
    assert "503" in msg
    assert "request_id=88" in msg
    if opt_in:
        assert isinstance(record.exc_info, tuple)
        assert record.exc_info[0] is UpstreamTimeoutError
    else:
        assert "UpstreamTimeoutError" in msg
        assert record.exc_info is None


@pytest.mark.parametrize(
    ("debug", "trace_source"),
    [
        (False, "otel"),
        (True, "header"),
        (False, "traceparent"),
    ],
)
def test_unmapped_500_crash_logs_traceback_with_context(
    debug: bool,
    trace_source: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Unmapped 500 crashes log one ERROR traceback with method, path, request_id, and trace_id."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.unmapped.{debug}.{trace_source}")
    expected_trace = "0123456789abcdef0123456789abcdef"
    headers: list[tuple[str, str]] | None = None
    token = None
    if trace_source == "otel":
        token = TraceContext.set_current(TraceContext(trace_id=expected_trace, span_id="0123456789abcdef"))
    elif trace_source == "header":
        headers = [("x-trace-id", expected_trace)]
    elif trace_source == "traceparent":
        headers = [("traceparent", f"00-{expected_trace}-0123456789abcdef-01")]

    try:
        req = _make_request(method="DELETE", path="/items/9", request_id=55, headers=headers)
        exc = _raised_error(RuntimeError("db down"))
        ctx = ExceptionDispatchContext(debug=debug)

        with caplog.at_level(logging.DEBUG, logger=logger.name):
            resp = handle_exception_sync(exc, req, ctx, logger=logger)
    finally:
        if token is not None:
            TraceContext.set_current(None)

    assert resp.status == 500
    assert resp.request_id == 55
    payload = decode_json(resp.body)
    assert payload["status_code"] == 500
    if debug:
        assert payload["exception_type"] == "RuntimeError"
        assert any("db down" in line for line in payload["traceback"])
    else:
        assert payload["detail"] == "Internal Server Error"
        assert "traceback" not in payload

    assert len(caplog.records) == 1
    record = caplog.records[0]
    assert record.levelno == logging.ERROR
    assert isinstance(record.exc_info, tuple)
    assert record.exc_info[0] is RuntimeError
    msg = record.getMessage()
    assert "DELETE" in msg
    assert "/items/9" in msg
    assert "500" in msg
    assert "request_id=55" in msg
    assert f"trace_id={expected_trace}" in msg


def test_param_validation_error_default_and_problem_details(caplog: pytest.LogCaptureFixture) -> None:
    """Unmapped ParamValidationError wraps to 400 JSON or RFC 9457 Problem Details with zero logs."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.param_validation")
    req = _make_request(path="/search", request_id=12)
    errors = ({"key": "limit", "message": "Expected `int` <= 100", "source": "query"},)
    exc = ParamValidationError("Expected `int` <= 100", errors=errors)

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        default_resp = handle_exception_sync(exc, req, ExceptionDispatchContext(), logger=logger)

    assert default_resp.status == 400
    assert default_resp.request_id == 12
    default_payload = decode_json(default_resp.body)
    assert default_payload["status_code"] == 400
    assert default_payload["detail"] == "Validation failed for GET /search"
    assert default_payload["extra"] == [{"key": "limit", "message": "Expected `int` <= 100", "source": "query"}]
    assert caplog.records == []

    plugin = ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True))
    app_config = plugin.on_app_init(AppConfig())
    pd_ctx = ExceptionDispatchContext(exception_handlers=app_config.exception_handlers)

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        pd_resp = handle_exception_sync(exc, req, pd_ctx, logger=logger)

    assert pd_resp.status == 400
    assert _header_map(pd_resp)["content-type"] == PROBLEM_DETAILS_MEDIA_TYPE
    pd_payload = decode_json(pd_resp.body)
    assert pd_payload["status"] == 400
    assert pd_payload["detail"] == "Validation failed for GET /search"
    assert pd_payload["extra"] == [{"key": "limit", "message": "Expected `int` <= 100", "source": "query"}]
    assert caplog.records == []

    custom_status_exc = ParamValidationError("unprocessable", errors=errors, status_code=422)
    normalized_no_req = _normalize_validation_error(custom_status_exc, {})
    assert isinstance(normalized_no_req, ValidationException)
    assert normalized_no_req.status_code == 422
    assert normalized_no_req.detail == "Validation failed"
    assert normalized_no_req.extra == [{"key": "limit", "message": "Expected `int` <= 100", "source": "query"}]

    seen: list[type[Exception]] = []

    def _explicit_param_handler(request: Any, error: ParamValidationError) -> Response:
        seen.append(type(error))
        return Response(status=422, body=b'{"custom":true}')

    explicit_ctx = ExceptionDispatchContext(exception_handlers={ParamValidationError: _explicit_param_handler})
    with caplog.at_level(logging.DEBUG, logger=logger.name):
        explicit_resp = handle_exception_sync(exc, req, explicit_ctx, logger=logger)

    assert explicit_resp.status == 422
    assert seen == [ParamValidationError]
    assert caplog.records == []


def test_msgspec_validation_error_default_and_explicit_handler(caplog: pytest.LogCaptureFixture) -> None:
    """Unmapped msgspec.ValidationError wraps to 400 JSON with zero logs; explicit handler matches directly."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.msgspec_validation")
    req = _make_request(path="/users", request_id=19)
    exc = msgspec.ValidationError("bad int")

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        resp = handle_exception_sync(exc, req, ExceptionDispatchContext(), logger=logger)

    assert resp.status == 400
    assert resp.request_id == 19
    payload = decode_json(resp.body)
    assert payload == {
        "status_code": 400,
        "detail": "Validation failed for GET /users",
        "extra": [{"message": "bad int"}],
    }
    assert caplog.records == []

    nested_req = _make_request(method="POST", path="/orders", request_id=20)
    nested_exc = msgspec.ValidationError("Expected `int`, got `str` - at `$.items[0].qty`")
    with caplog.at_level(logging.DEBUG, logger=logger.name):
        nested_resp = handle_exception_sync(nested_exc, nested_req, ExceptionDispatchContext(), logger=logger)

    assert nested_resp.status == 400
    assert decode_json(nested_resp.body) == {
        "status_code": 400,
        "detail": "Validation failed for POST /orders",
        "extra": [{"message": "Expected `int`, got `str`", "key": "items[0].qty"}],
    }
    assert caplog.records == []

    captured: list[type[Exception]] = []

    def _explicit_handler(request: Any, error: msgspec.ValidationError) -> Response:
        captured.append(type(error))
        return Response(status=422, body=b"custom-msgspec")

    explicit_ctx = ExceptionDispatchContext(exception_handlers={msgspec.ValidationError: _explicit_handler})
    with caplog.at_level(logging.DEBUG, logger=logger.name):
        explicit_resp = handle_exception_sync(exc, req, explicit_ctx, logger=logger)

    assert explicit_resp.status == 422
    assert explicit_resp.body == b"custom-msgspec"
    assert captured == [msgspec.ValidationError]
    assert caplog.records == []


def test_exception_dispatch_context_flags_overrides_and_merge_route() -> None:
    """ExceptionDispatchContext precomputes async/custom flags and merges overrides and route contexts."""

    async def _async_handler(request: Any, exc: Exception) -> Response:
        return Response(status=500, body=b"async")

    def _sync_before_send(response: Response, request: Any) -> Response | None:
        return None

    async def _async_before_send(response: Response, request: Any) -> Response | None:
        return response

    def _worker_error_handler(request: Any, exc: Exception) -> Response:
        return Response(status=500, body=b"worker-error")

    empty = ExceptionDispatchContext()
    assert empty.has_async_before_send is False
    assert empty.has_async_exception_hooks is False
    assert empty.has_custom_pipeline is False
    assert ExceptionDispatchContext(error_handler=_worker_error_handler).has_custom_pipeline is True

    ctx = ExceptionDispatchContext(
        exception_handlers={500: _async_handler},
        before_send=(_sync_before_send,),
    )
    assert ctx.has_async_before_send is False
    assert ctx.has_async_exception_hooks is True
    assert ctx.has_custom_pipeline is True

    with_error_handler = ExceptionDispatchContext(
        exception_handlers={500: _async_handler}, before_send=(_sync_before_send,), error_handler=_worker_error_handler
    )
    assert with_error_handler.error_handler is _worker_error_handler

    assert with_error_handler.merge_route(None) is with_error_handler

    route_ctx = ExceptionDispatchContext(
        exception_handlers={404: _dummy_handler},
        before_send=(_async_before_send,),
        debug=True,
    )
    merged = with_error_handler.merge_route(route_ctx)
    assert 500 in merged.exception_handlers
    assert 404 in merged.exception_handlers
    assert merged.before_send == (_async_before_send,)
    assert merged.debug is True
    assert merged.error_handler is _worker_error_handler
    assert merged.has_async_before_send is True
    assert merged.has_async_exception_hooks is True
    assert merged.has_custom_pipeline is True


def test_after_exception_ordering_and_isolation(caplog: pytest.LogCaptureFixture) -> None:
    """Failing after_exception hook is logged without skipping later hooks or altering the client response."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.after_exc")
    req = _make_request(path="/hooks", request_id=31)
    events: list[str] = []

    def _first_hook(exc: Exception, request: Any) -> None:
        events.append("first")
        raise RuntimeError("hook boom")

    def _second_hook(exc: Exception, request: Any) -> None:
        events.append(f"second:{type(exc).__name__}")

    ctx = ExceptionDispatchContext(
        exception_handlers={NotFoundException: lambda r, e: Response(status=404, body=b"not-here")},
        after_exception=(_first_hook, _second_hook),
    )

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        resp = handle_exception_sync(NotFoundException("gone"), req, ctx, logger=logger)

    assert resp.status == 404
    assert resp.body == b"not-here"
    assert resp.request_id == 31
    assert events == ["first", "second:NotFoundException"]
    assert len(caplog.records) == 1
    assert isinstance(caplog.records[0].exc_info, tuple)
    assert caplog.records[0].exc_info[0] is RuntimeError


def test_before_send_mutation_chaining_and_request_id_preservation(caplog: pytest.LogCaptureFixture) -> None:
    """before_send hooks chain mutations, ignore None returns, preserve request_id, and isolate error failures."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.before_send")
    req = _make_request(path="/mutate", request_id=77)
    initial = Response(status=200, body=b"orig", headers=[("x-init", "1")], request_id=77)

    def _noop_hook(response: Response, request: Any) -> None:
        return None

    def _add_header_hook(response: Response, request: Any) -> Response:
        headers = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in response.headers]
        headers.append(("x-trace-hook", "added"))
        return Response(status=response.status, body=response.body, headers=headers)

    def _replace_body_hook(response: Response, request: Any) -> Response:
        headers = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in response.headers]
        return Response(status=response.status, body=b"replaced", headers=headers)

    final = apply_before_send_sync(initial, req, (_noop_hook, _add_header_hook, _replace_body_hook))
    assert final.body == b"replaced"
    assert final.request_id == 77
    hdrs = _header_map(final)
    assert hdrs["x-init"] == "1"
    assert hdrs["x-trace-hook"] == "added"

    def _failing_before_send(response: Response, request: Any) -> Response:
        raise ValueError("before_send crash")

    err_ctx = ExceptionDispatchContext(before_send=(_add_header_hook, _failing_before_send))
    with caplog.at_level(logging.DEBUG, logger=logger.name):
        err_resp = handle_exception_sync(NotFoundException("missing"), req, err_ctx, logger=logger)

    assert err_resp.status == 404
    assert err_resp.request_id == 77
    assert _header_map(err_resp)["x-trace-hook"] == "added"
    assert len(caplog.records) == 1
    assert isinstance(caplog.records[0].exc_info, tuple)
    assert caplog.records[0].exc_info[0] is ValueError


async def test_handle_exception_async_and_apply_before_send_async(caplog: pytest.LogCaptureFixture) -> None:
    """Async exception handlers, after_exception hooks, and before_send hooks execute cleanly in order."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.async_pipeline")
    req = _make_request(method="POST", path="/async", request_id=91)
    order: list[str] = []

    async def _async_handler(request: Any, exc: ValueError) -> Response:
        order.append("handler")
        return Response(status=422, body=b'{"bad":"value"}', headers=[("content-type", "application/json")])

    async def _async_after_bad(exc: Exception, request: Any) -> None:
        order.append("after_bad")
        raise RuntimeError("after hook failed")

    async def _async_after_ok(exc: Exception, request: Any) -> None:
        order.append("after_ok")

    async def _async_before(response: Response, request: Any) -> Response:
        order.append("before_send")
        headers = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in response.headers]
        headers.append(("x-async-hook", "yes"))
        return Response(status=response.status, body=response.body, headers=headers)

    ctx = ExceptionDispatchContext(
        exception_handlers={ValueError: _async_handler},
        after_exception=(_async_after_bad, _async_after_ok),
        before_send=(_async_before,),
    )
    assert ctx.has_async_before_send is True
    assert ctx.has_async_exception_hooks is True

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        resp = await handle_exception_async(ValueError("bad"), req, ctx, logger=logger)

    assert resp.status == 422
    assert resp.request_id == 91
    assert _header_map(resp)["x-async-hook"] == "yes"
    assert order == ["handler", "after_bad", "after_ok", "before_send"]
    assert len(caplog.records) == 1

    direct = await apply_before_send_async(Response(status=200, body=b"ok", request_id=91), req, (_async_before,))
    assert direct.request_id == 91
    assert _header_map(direct)["x-async-hook"] == "yes"


@pytest.mark.parametrize("debug", [False, True])
def test_secondary_failure_inside_exception_handler_sync(
    debug: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Secondary failure inside an exception handler logs exc_info, returns 500/debug, and runs after_exception."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.secondary.sync.{debug}")
    req = _make_request(path="/boom", request_id=61)
    after_seen: list[type[Exception]] = []

    def _broken_handler(request: Any, exc: KeyError) -> Response:
        _ = 1 / 0
        return Response(status=400, body=b"unreachable")

    ctx = ExceptionDispatchContext(
        exception_handlers={KeyError: _broken_handler},
        after_exception=(lambda exc, r: after_seen.append(type(exc)),),
        debug=debug,
    )

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        resp = handle_exception_sync(KeyError("missing"), req, ctx, logger=logger)

    assert resp.status == 500
    assert resp.request_id == 61
    payload = decode_json(resp.body)
    assert payload["status_code"] == 500
    if debug:
        assert payload["exception_type"] == "ZeroDivisionError"
    else:
        assert payload["detail"] == "Internal Server Error"
    assert after_seen == [KeyError]
    assert len(caplog.records) == 1
    assert isinstance(caplog.records[0].exc_info, tuple)
    assert caplog.records[0].exc_info[0] is ZeroDivisionError


async def test_secondary_failure_inside_exception_handler_async(caplog: pytest.LogCaptureFixture) -> None:
    """Secondary failure inside an async exception handler logs exc_info once and still runs after_exception."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.secondary.async")
    req = _make_request(path="/boom-async", request_id=62)
    after_seen: list[str] = []

    async def _broken_async_handler(request: Any, exc: KeyError) -> Response:
        _ = 1 / 0
        return Response(status=400, body=b"unreachable")

    async def _after(exc: Exception, request: Any) -> None:
        after_seen.append(type(exc).__name__)

    ctx = ExceptionDispatchContext(
        exception_handlers={KeyError: _broken_async_handler},
        after_exception=(_after,),
        debug=True,
    )

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        resp = await handle_exception_async(KeyError("missing"), req, ctx, logger=logger)

    assert resp.status == 500
    assert resp.request_id == 62
    assert decode_json(resp.body)["exception_type"] == "ZeroDivisionError"
    assert after_seen == ["KeyError"]
    assert len(caplog.records) == 1
    assert isinstance(caplog.records[0].exc_info, tuple)
    assert caplog.records[0].exc_info[0] is ZeroDivisionError


def test_handle_exception_sync_runs_coroutine_without_event_loop() -> None:
    """handle_exception_sync executes an async exception handler via asyncio.run when no loop is active."""
    req = _make_request(path="/sync-async", request_id=14)

    async def _async_422(request: Any, exc: ValueError) -> Response:
        return Response(status=422, body=b"via-asyncio-run")

    ctx = ExceptionDispatchContext(exception_handlers={ValueError: _async_422})
    resp = handle_exception_sync(ValueError("bad"), req, ctx)
    assert resp.status == 422
    assert resp.body == b"via-asyncio-run"
    assert resp.request_id == 14


async def test_handle_exception_sync_closes_coroutine_when_loop_running(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Receiving a coroutine in handle_exception_sync inside a running loop closes it and returns 500."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.running_loop")
    req = _make_request(path="/in-loop", request_id=15)
    created_coros: list[Any] = []

    async def _async_body() -> Response:
        return Response(status=422, body=b"never")

    def _returning_coro_handler(request: Any, exc: ValueError) -> Any:
        coro = _async_body()
        created_coros.append(coro)
        return coro

    ctx = ExceptionDispatchContext(exception_handlers={ValueError: _returning_coro_handler})

    with warnings.catch_warnings(record=True) as caught_warnings:
        warnings.simplefilter("always")
        with caplog.at_level(logging.DEBUG, logger=logger.name):
            resp = handle_exception_sync(ValueError("bad"), req, ctx, logger=logger)

    assert resp.status == 500
    assert resp.request_id == 15
    assert len(created_coros) == 1
    assert created_coros[0].cr_frame is None
    assert not any(issubclass(w.category, RuntimeWarning) for w in caught_warnings)
    assert len(caplog.records) == 1
    assert isinstance(caplog.records[0].exc_info, tuple)
    assert caplog.records[0].exc_info[0] is RuntimeError


def test_worker_error_handler_receives_request_then_exception_and_classifies_as_matched(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Worker error_handler is called once as (request, exc) and its response classifies as matched."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.worker_error")
    req = _make_request(path="/worker-error", request_id=23)
    received: list[tuple[Any, Any]] = []

    def _on_error(request: Any, exc: Exception) -> Response:
        received.append((request, exc))
        return Response(status=503, body=b"worker-503")

    error = UpstreamTimeoutError("slow")
    ctx = ExceptionDispatchContext(error_handler=_on_error)
    with caplog.at_level(logging.DEBUG, logger=logger.name):
        resp = handle_exception_sync(error, req, ctx, logger=logger)

    assert received == [(req, error)]
    assert resp.status == 503
    assert resp.body == b"worker-503"
    assert resp.request_id == 23
    assert len(caplog.records) == 1
    assert caplog.records[0].exc_info is None
    assert "UpstreamTimeoutError" in caplog.records[0].getMessage()


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_type_error_inside_worker_error_handler_is_reported_without_a_second_call(
    use_async: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A TypeError raised by the worker error_handler body surfaces as one secondary failure, never a retry."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.worker_error.type_error.{use_async}")
    req = _make_request(path="/worker-error-bug", request_id=24)
    received: list[tuple[Any, Any]] = []

    def _buggy_sync(request: Any, exc: Exception) -> Response:
        received.append((request, exc))
        raise TypeError("handler bug")

    async def _buggy_async(request: Any, exc: Exception) -> Response:
        received.append((request, exc))
        raise TypeError("handler bug")

    error = UpstreamTimeoutError("slow")
    with caplog.at_level(logging.DEBUG, logger=logger.name):
        if use_async:
            ctx = ExceptionDispatchContext(error_handler=_buggy_async)
            resp = await handle_exception_async(error, req, ctx, logger=logger)
        else:
            ctx = ExceptionDispatchContext(error_handler=_buggy_sync)
            resp = handle_exception_sync(error, req, ctx, logger=logger)

    assert received == [(req, error)]
    assert resp.status == 500
    assert resp.request_id == 24
    assert len(caplog.records) == 1
    assert isinstance(caplog.records[0].exc_info, tuple)
    assert caplog.records[0].exc_info[0] is TypeError


def test_run_before_send_flag_coercion_and_default_context() -> None:
    """run_before_send=False skips before_send, raw handler payloads coerce cleanly, and ctx=None works."""
    req = _make_request(path="/coerce", request_id=44)
    called: list[str] = []

    def _skip_me(response: Response, request: Any) -> Response:
        called.append("before_send")
        return response

    ctx = ExceptionDispatchContext(
        exception_handlers={NotFoundException: lambda r, e: {"missing": e.detail}},
        before_send=(_skip_me,),
    )
    resp = handle_exception_sync(NotFoundException("item"), req, ctx, run_before_send=False)
    assert resp.status == 404
    assert resp.request_id == 44
    assert decode_json(resp.body) == {"missing": "item"}
    assert called == []

    default_resp = handle_exception_sync(NotFoundException("default"), req, None)
    assert default_resp.status == 404
    assert default_resp.request_id == 44

    def _custom_coerce(raw: Any, request_id: int) -> Response:
        return Response(status=418, body=str(raw).encode("utf-8"), request_id=request_id)

    custom_ctx = ExceptionDispatchContext(exception_handlers={ValueError: lambda r, e: "teapot"})
    coerced = handle_exception_sync(ValueError("brew"), req, custom_ctx, coerce_response=_custom_coerce)
    assert coerced.status == 418
    assert coerced.body == b"teapot"
    assert coerced.request_id == 44


def test_async_callable_object_detected_in_context_flags() -> None:
    """Callable instances implementing async def __call__ set async hook flags on ExceptionDispatchContext."""

    class _AsyncCallableHook:
        async def __call__(self, response: Response, request: Any) -> Response | None:
            return response

    ctx = ExceptionDispatchContext(before_send=(_AsyncCallableHook(),))
    assert ctx.has_async_before_send is True
    assert ctx.has_async_exception_hooks is True
    assert ctx.has_custom_pipeline is True


def test_collapse_exception_group_unwraps_single_and_preserves_multi() -> None:
    """Nested single-exception groups unwrap to the leaf; multi-exception groups remain intact."""
    leaf = ValueError("leaf")
    nested = BaseExceptionGroup("outer", [ExceptionGroup("inner", [leaf])])
    assert _collapse_exception_group(nested) is leaf

    multi = ExceptionGroup("multi", [ValueError("a"), RuntimeError("b")])
    assert _collapse_exception_group(multi) is multi

    class _RawBase(BaseException):
        pass

    base_leaf = _RawBase("stop")
    assert _collapse_exception_group(BaseExceptionGroup("base", [base_leaf])) is base_leaf


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_after_exception_deduplicates_same_instance_across_layers(use_async: bool) -> None:
    """after_exception fires once per exception instance even across re-raises and single-exception groups."""
    req = _make_request(path="/dedup", request_id=99)
    seen: list[Exception] = []

    def _record(exc: Exception, request: Any) -> None:
        seen.append(exc)

    no_hook_ctx = ExceptionDispatchContext()
    hook_ctx = ExceptionDispatchContext(after_exception=(_record,))
    exc = NotFoundException("once")
    wrapped = ExceptionGroup("teardown", [exc])

    if use_async:
        await handle_exception_async(exc, req, no_hook_ctx)
        await handle_exception_async(exc, req, hook_ctx)
        await handle_exception_async(exc, req, hook_ctx)
        await handle_exception_async(wrapped, req, hook_ctx)
    else:
        handle_exception_sync(exc, req, no_hook_ctx)
        handle_exception_sync(exc, req, hook_ctx)
        handle_exception_sync(exc, req, hook_ctx)
        handle_exception_sync(wrapped, req, hook_ctx)

    assert seen == [exc]


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_single_base_exception_group_reraises_non_exception(use_async: bool) -> None:
    """Unwrapping a single-leaf BaseExceptionGroup containing a non-Exception BaseException re-raises it."""

    class _FatalSignal(BaseException):
        pass

    req = _make_request(path="/fatal", request_id=100)
    fatal: Any = cast("Any", BaseExceptionGroup("fatal", [_FatalSignal("abort")]))
    with pytest.raises(_FatalSignal, match="abort"):
        if use_async:
            await handle_exception_async(fatal, req, ExceptionDispatchContext())
        else:
            handle_exception_sync(fatal, req, ExceptionDispatchContext())


async def test_async_error_stub_logs_method_path_and_request_id(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """_AsyncErrorStub carries method, path, and request_id directly on the async error path."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.async_stub")
    stub = AsyncErrorStub(request_id=303, method="PATCH", path="/orders/303")
    exc = _raised_error(RuntimeError("stub boom"))

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        resp = await handle_exception_async(exc, stub, ExceptionDispatchContext(), logger=logger)

    assert resp.status == 500
    assert resp.request_id == 303
    assert len(caplog.records) == 1
    record = caplog.records[0]
    assert record.levelno == logging.ERROR
    assert isinstance(record.exc_info, tuple)
    assert record.exc_info[0] is RuntimeError
    msg = record.getMessage()
    assert "PATCH" in msg
    assert "/orders/303" in msg
    assert "request_id=303" in msg


@pytest.mark.parametrize(
    ("exc_factory", "method", "path", "expect_error_log"),
    [
        pytest.param(lambda: HTTPException(status_code=418, detail="teapot"), "POST", "/brew", False, id="http"),
        pytest.param(
            lambda: ParamValidationError("too large", errors=[{"key": "limit", "message": "too large"}]),
            "GET",
            "/items",
            False,
            id="param-validation",
        ),
        pytest.param(lambda: PermissionDeniedError("forbidden"), "DELETE", "/admin", False, id="permission-denied"),
        pytest.param(lambda: RuntimeError("unexpected crash"), "PUT", "/crash", True, id="generic-exception"),
    ],
)
def testformat_default_native_error_matches_handle_exception_sync(
    exc_factory: Any,
    method: str,
    path: str,
    expect_error_log: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """format_default_native_error produces identical responses and logging to handle_exception_sync."""
    req = _make_request(method=method, path=path, request_id=404)
    exc_a = _raised_error(exc_factory())
    exc_b = _raised_error(exc_factory())

    with caplog.at_level(logging.DEBUG, logger="vertebra.server.exceptions"):
        expected = handle_exception_sync(exc_a, req, ExceptionDispatchContext())
        expected_records = [r for r in caplog.records if r.name == "vertebra.server.exceptions"]
        caplog.clear()
        actual = format_default_native_error(exc_b, req.request_id, method, path)
        actual_records = [r for r in caplog.records if r.name == "vertebra.server.exceptions"]

    assert actual.status == expected.status
    assert actual.request_id == expected.request_id
    assert actual.headers == expected.headers
    assert decode_json(bytes(actual.body)) == decode_json(bytes(expected.body))
    if expect_error_log:
        assert len(actual_records) == len(expected_records) == 1
        assert actual_records[0].levelno == expected_records[0].levelno == logging.ERROR
        assert method in actual_records[0].getMessage()
        assert path in actual_records[0].getMessage()
        assert f"request_id={req.request_id}" in actual_records[0].getMessage()
    else:
        assert actual_records == expected_records == []


@pytest.mark.parametrize(
    ("method", "path", "expected_detail"),
    [
        pytest.param("-", "-", "Validation failed", id="both-placeholder"),
        pytest.param("GET", "-", "Validation failed", id="path-placeholder"),
        pytest.param("-", "/items", "Validation failed", id="method-placeholder"),
        pytest.param("GET", "/items", "Validation failed for GET /items", id="concrete-stub"),
    ],
)
def test_normalize_validation_error_placeholder_stub_detail(
    method: str,
    path: str,
    expected_detail: str,
) -> None:
    """_normalize_validation_error omits method/path from detail when given placeholder '-' metadata."""
    stub = AsyncErrorStub(request_id=505, method=method, path=path)
    normalized = _normalize_validation_error(ParamValidationError("bad input"), {}, request=stub)
    assert isinstance(normalized, ValidationException)
    assert normalized.detail == expected_detail


def _block_signature_inspection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Force any runtime ``inspect.signature`` call to fail immediately."""

    def _forbidden(*args: Any, **kwargs: Any) -> Any:
        msg = "inspect.signature must not be called on hot path"
        raise AssertionError(msg)

    monkeypatch.setattr(inspect, "signature", _forbidden)


class _SlottedStatusCoercer:
    """Non-weakrefable slotted callable accepting required keyword-only ``status_code``."""

    __slots__ = ("calls",)

    def __init__(self) -> None:
        self.calls: list[tuple[Any, int, int]] = []

    def __call__(self, raw: Any, request_id: int, *, status_code: int) -> Response:
        self.calls.append((raw, request_id, status_code))
        return Response(status=status_code, body=str(raw).encode("utf-8"), request_id=0)


class _BoundCoercerHost:
    """Host exposing bound-method response coercers for legacy and status-aware shapes."""

    def __init__(self, tag: str) -> None:
        self.tag = tag
        self.calls: list[tuple[Any, int, int | None]] = []

    def coerce_with_status(self, raw: Any, request_id: int, *, status_code: int = 200) -> Response:
        self.calls.append((raw, request_id, status_code))
        return Response(status=status_code, body=f"{self.tag}:{raw}".encode(), request_id=0)

    def coerce_legacy(self, raw: Any, request_id: int) -> Response:
        self.calls.append((raw, request_id, None))
        return Response(status=418, body=f"{self.tag}:{raw}".encode(), request_id=0)


class _CustomToken:
    """Domain payload serialized via custom ``type_encoders``."""

    def __init__(self, label: str) -> None:
        self.label = label


def _make_coercer_variant(kind: str) -> tuple[Any, list[tuple[Any, int, int | None]], int]:
    """Build a fresh coercer callable, its call log, and its expected response status."""
    calls: list[tuple[Any, int, int | None]] = []

    if kind == "legacy":

        def _legacy(raw: Any, request_id: int) -> Response:
            calls.append((raw, request_id, None))
            return Response(status=418, body=str(raw).encode("utf-8"), request_id=0)

        return _legacy, calls, 418

    if kind == "keyword":

        def _keyword(raw: Any, request_id: int, status_code: int = 200) -> Response:
            calls.append((raw, request_id, status_code))
            return Response(status=status_code, body=str(raw).encode("utf-8"), request_id=0)

        return _keyword, calls, 409

    if kind == "required_kwonly":

        def _req_kwonly(raw: Any, request_id: int, *, status_code: int) -> Response:
            calls.append((raw, request_id, status_code))
            return Response(status=status_code, body=str(raw).encode("utf-8"), request_id=0)

        return _req_kwonly, calls, 409

    if kind == "kwargs":

        def _kwargs(raw: Any, request_id: int, **kwargs: Any) -> Response:
            status_code = int(kwargs.get("status_code", 200))
            calls.append((raw, request_id, status_code))
            return Response(status=status_code, body=str(raw).encode("utf-8"), request_id=0)

        return _kwargs, calls, 409

    if kind == "bound":

        class _FreshBoundHost:
            def __init__(self, tag: str) -> None:
                self.tag = tag

            def coerce_with_status(self, raw: Any, request_id: int, *, status_code: int = 200) -> Response:
                calls.append((raw, request_id, status_code))
                return Response(status=status_code, body=f"{self.tag}:{raw}".encode(), request_id=0)

        return _FreshBoundHost("bound").coerce_with_status, calls, 409

    if kind == "partial":

        def _base(raw: Any, request_id: int, *, status_code: int = 200, prefix: str = "") -> Response:
            calls.append((raw, request_id, status_code))
            return Response(status=status_code, body=f"{prefix}{raw}".encode(), request_id=0)

        return functools.partial(_base, prefix="p:"), calls, 409

    msg = f"Unknown coercer kind: {kind}"
    raise AssertionError(msg)


def test_prepare_response_coercer_validates_and_rejects_unsupported_shapes() -> None:
    """prepare_response_coercer validates callback arity upfront and rejects incompatible shapes."""

    def _legacy(raw: Any, request_id: int) -> Response:
        return Response(status=200, body=b"ok", request_id=request_id)

    def _optional_status(raw: Any, request_id: int, status_code: int = 200) -> Response:
        return Response(status=status_code, body=b"ok", request_id=request_id)

    def _required_kwonly_status(raw: Any, request_id: int, *, status_code: int) -> Response:
        return Response(status=status_code, body=b"ok", request_id=request_id)

    def _kwargs_coercer(raw: Any, request_id: int, **kwargs: Any) -> Response:
        return Response(status=int(kwargs.get("status_code", 200)), body=b"ok", request_id=request_id)

    assert prepare_response_coercer(_legacy) is _legacy
    assert prepare_response_coercer(_optional_status) is _optional_status
    assert prepare_response_coercer(_required_kwonly_status) is _required_kwonly_status
    assert prepare_response_coercer(_kwargs_coercer) is _kwargs_coercer

    slotted = _SlottedStatusCoercer()
    wrapped = prepare_response_coercer(slotted)
    assert prepare_response_coercer(wrapped) is wrapped

    def _one_arg(raw: Any) -> Response:
        return Response(status=200, body=b"bad")

    def _three_required(raw: Any, request_id: int, extra: str) -> Response:
        return Response(status=200, body=b"bad", request_id=request_id)

    def _extra_required_kw(raw: Any, request_id: int, *, extra: str, status_code: int = 200) -> Response:
        return Response(status=status_code, body=b"bad", request_id=request_id)

    def _positional_status_collision(raw: Any, status_code: int) -> Response:
        return Response(status=status_code, body=b"bad")

    def _posonly_required_status(raw: Any, request_id: int, status_code: int, /) -> Response:
        return Response(status=status_code, body=b"bad", request_id=request_id)

    invalid_candidates: list[Any] = [
        123,
        _one_arg,
        _three_required,
        _extra_required_kw,
        _positional_status_collision,
        _posonly_required_status,
        functools.partial(cast("Any", _legacy), status_code=418),
    ]
    for candidate in invalid_candidates:
        with pytest.raises(TypeError):
            prepare_response_coercer(candidate)


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "kind",
    ["legacy", "keyword", "required_kwonly", "kwargs", "bound", "partial"],
)
async def test_prepared_response_coercers_dispatch_without_runtime_signature_inspection(
    use_async: bool,
    kind: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Prepared coercers dispatch with zero runtime inspect.signature calls and preserve request_id."""
    coercer, calls, expected_status = _make_coercer_variant(kind)
    prepared = prepare_response_coercer(coercer)
    _block_signature_inspection(monkeypatch)

    req = _make_request(path=f"/prepared/{kind}", request_id=610)
    ctx = ExceptionDispatchContext(exception_handlers={ConflictException: lambda r, e: "conflict-payload"})
    exc = ConflictException("duplicate")

    if use_async:
        resp = await handle_exception_async(exc, req, ctx, coerce_response=prepared)
    else:
        resp = handle_exception_sync(exc, req, ctx, coerce_response=prepared)

    assert resp.status == expected_status
    assert resp.request_id == 610
    assert len(calls) == 1
    assert calls[0][1] == 610
    assert calls[0][2] == (None if kind == "legacy" else 409)


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "kind",
    ["legacy", "keyword", "required_kwonly", "kwargs", "bound", "partial"],
)
async def test_direct_custom_coercers_inspect_once_then_cache_by_identity(
    use_async: bool,
    kind: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct custom callbacks inspect once on first use, then reuse cached calling convention."""
    coercer, calls, expected_status = _make_coercer_variant(kind)
    sig_calls = 0
    orig_signature = inspect.signature

    def _counting_signature(obj: Any, *args: Any, **kwargs: Any) -> inspect.Signature:
        nonlocal sig_calls
        sig_calls += 1
        return orig_signature(obj, *args, **kwargs)

    monkeypatch.setattr(inspect, "signature", _counting_signature)

    req_one = _make_request(path=f"/direct/{kind}/1", request_id=711)
    req_two = _make_request(path=f"/direct/{kind}/2", request_id=712)
    ctx = ExceptionDispatchContext(exception_handlers={ConflictException: lambda r, e: "conflict-payload"})

    if use_async:
        resp_one = await handle_exception_async(ConflictException("one"), req_one, ctx, coerce_response=coercer)
    else:
        resp_one = handle_exception_sync(ConflictException("one"), req_one, ctx, coerce_response=coercer)

    assert resp_one.status == expected_status
    assert resp_one.request_id == 711
    assert sig_calls == 1

    _block_signature_inspection(monkeypatch)
    if use_async:
        resp_two = await handle_exception_async(ConflictException("two"), req_two, ctx, coerce_response=coercer)
    else:
        resp_two = handle_exception_sync(ConflictException("two"), req_two, ctx, coerce_response=coercer)

    assert resp_two.status == expected_status
    assert resp_two.request_id == 712
    assert len(calls) == 2


def test_bound_method_coercer_caches_by_func_and_weakref_evicts_custom_callbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bound methods share cached ``__func__`` entries across instances and custom callbacks evict on GC."""
    host_a = _BoundCoercerHost("a")
    host_b = _BoundCoercerHost("b")
    ctx = ExceptionDispatchContext(exception_handlers={ConflictException: lambda r, e: "payload"})

    resp_a = handle_exception_sync(
        ConflictException("a"),
        _make_request(request_id=801),
        ctx,
        coerce_response=host_a.coerce_legacy,
    )
    assert resp_a.status == 418
    assert resp_a.body == b"a:payload"
    assert resp_a.request_id == 801

    _block_signature_inspection(monkeypatch)
    resp_b = handle_exception_sync(
        ConflictException("b"),
        _make_request(request_id=802),
        ctx,
        coerce_response=host_b.coerce_legacy,
    )
    assert resp_b.status == 418
    assert resp_b.body == b"b:payload"
    assert resp_b.request_id == 802

    monkeypatch.undo()

    def _ephemeral(raw: Any, request_id: int, *, status_code: int = 200) -> Response:
        return Response(status=status_code, body=b"ephemeral", request_id=request_id)

    ephemeral_key = (id(_ephemeral), False)
    ephemeral_ref = weakref.ref(_ephemeral)
    resp_e = handle_exception_sync(
        ConflictException("e"),
        _make_request(request_id=803),
        ctx,
        coerce_response=_ephemeral,
    )
    assert resp_e.status == 409
    assert ephemeral_key in _DIRECT_COERCER_CACHE

    del _ephemeral
    gc.collect()
    assert ephemeral_ref() is None
    assert ephemeral_key not in _DIRECT_COERCER_CACHE


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_uncachable_slotted_coercer_preserves_status_without_retention(use_async: bool) -> None:
    """Uncachable direct callables preserve status_code via direct inspection without leaking references."""
    before_direct = len(_DIRECT_COERCER_CACHE)
    slotted = _SlottedStatusCoercer()
    req = _make_request(path="/slotted", request_id=810)
    ctx = ExceptionDispatchContext(exception_handlers={ConflictException: lambda r, e: "slotted"})

    if use_async:
        resp = await handle_exception_async(ConflictException("c"), req, ctx, coerce_response=slotted)
    else:
        resp = handle_exception_sync(ConflictException("c"), req, ctx, coerce_response=slotted)

    assert resp.status == 409
    assert resp.body == b"slotted"
    assert resp.request_id == 810
    assert slotted.calls == [("slotted", 810, 409)]
    assert len(_DIRECT_COERCER_CACHE) == before_direct

    prepared_slotted = prepare_response_coercer(_SlottedStatusCoercer())
    if use_async:
        resp_p = await handle_exception_async(ConflictException("p"), req, ctx, coerce_response=prepared_slotted)
    else:
        resp_p = handle_exception_sync(ConflictException("p"), req, ctx, coerce_response=prepared_slotted)
    assert resp_p.status == 409
    assert resp_p.request_id == 810


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_prepared_middleware_partials_skip_inspection_and_do_not_retain_request_state(
    use_async: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Partials of prepared internal coercers skip inspect.signature and retain no per-request objects."""
    _block_signature_inspection(monkeypatch)
    before_prepared = len(_PREPARED_COERCERS)
    before_direct = len(_DIRECT_COERCER_CACHE)

    class _RequestTaskBag(list[Any]):
        pass

    bag = _RequestTaskBag()
    bag_ref = weakref.ref(bag)
    req = _make_request(path="/partial-mw", request_id=820)
    ctx = ExceptionDispatchContext(exception_handlers={ConflictException: lambda r, e: {"ok": False}})
    coercer = functools.partial(coerce_middleware_response, type_encoders=None, background_tasks=bag)
    nested_coercer = functools.partial(coercer, type_encoders=None)

    if use_async:
        resp_one = await handle_exception_async(ConflictException("m1"), req, ctx, coerce_response=coercer)
        resp_two = await handle_exception_async(ConflictException("m2"), req, ctx, coerce_response=nested_coercer)
        resp_core = await handle_exception_async(ConflictException("m3"), req, ctx, coerce_response=coerce_response)
    else:
        resp_one = handle_exception_sync(ConflictException("m1"), req, ctx, coerce_response=coercer)
        resp_two = handle_exception_sync(ConflictException("m2"), req, ctx, coerce_response=nested_coercer)
        resp_core = handle_exception_sync(ConflictException("m3"), req, ctx, coerce_response=coerce_response)

    for resp in (resp_one, resp_two, resp_core):
        assert resp.status == 409
        assert resp.request_id == 820
        assert decode_json(resp.body) == {"ok": False}

    assert len(_PREPARED_COERCERS) == before_prepared
    assert len(_DIRECT_COERCER_CACHE) == before_direct

    del coercer, nested_coercer, bag
    gc.collect()
    assert bag_ref() is None


def test_prepared_partial_shortcut_guards_positional_args_and_status_code_keyword(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Partials binding positional args or status_code bypass the prepared-partial shortcut."""

    @prepare_response_coercer
    def _coercer(raw: Any, request_id: int, status_code: int = 200, *, tag: str = "") -> Response:
        return Response(status=status_code, body=f"{tag}:{raw}".encode(), request_id=request_id)

    sig_calls = 0
    orig_signature = inspect.signature

    def _counting_signature(obj: Any, *args: Any, **kwargs: Any) -> inspect.Signature:
        nonlocal sig_calls
        sig_calls += 1
        return orig_signature(obj, *args, **kwargs)

    monkeypatch.setattr(inspect, "signature", _counting_signature)
    req = _make_request(path="/partial-guard", request_id=825)
    ctx = ExceptionDispatchContext(exception_handlers={ConflictException: lambda r, e: "body"})

    safe_partial = functools.partial(_coercer, tag="safe")
    resp_safe = handle_exception_sync(ConflictException("safe"), req, ctx, coerce_response=safe_partial)
    assert resp_safe.status == 409
    assert resp_safe.body == b"safe:body"
    assert sig_calls == 0

    status_bound_partial = functools.partial(_coercer, status_code=418)
    resp_status = handle_exception_sync(ConflictException("override"), req, ctx, coerce_response=status_bound_partial)
    assert resp_status.status == 409
    assert sig_calls == 1

    args_bound_partial = functools.partial(_coercer, "prefilled")
    resp_args = handle_exception_sync(ConflictException("args"), req, ctx, coerce_response=args_bound_partial)
    assert resp_args.status == 500
    assert resp_args.request_id == 825
    assert sig_calls == 2


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("prepared", [False, True], ids=["direct", "prepared"])
async def test_coercer_type_error_is_never_retried_and_preserves_request_id(
    use_async: bool,
    prepared: bool,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A TypeError raised inside a coercer invokes it exactly once and falls back to 500 with request_id."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.coercer_type_error.{use_async}.{prepared}")
    calls: list[tuple[Any, int, int]] = []

    def _buggy_coercer(raw: Any, request_id: int, *, status_code: int = 200) -> Response:
        calls.append((raw, request_id, status_code))
        raise TypeError("coercer internal failure")

    coercer = prepare_response_coercer(_buggy_coercer) if prepared else _buggy_coercer
    if prepared:
        _block_signature_inspection(monkeypatch)

    req = _make_request(path="/coercer-bug", request_id=830)
    ctx = ExceptionDispatchContext(exception_handlers={ConflictException: lambda r, e: "payload"})

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        if use_async:
            resp = await handle_exception_async(
                ConflictException("boom"),
                req,
                ctx,
                coerce_response=coercer,
                logger=logger,
            )
        else:
            resp = handle_exception_sync(
                ConflictException("boom"),
                req,
                ctx,
                coerce_response=coercer,
                logger=logger,
            )

    assert calls == [("payload", 830, 409)]
    assert resp.status == 500
    assert resp.request_id == 830
    assert len(caplog.records) == 1
    assert isinstance(caplog.records[0].exc_info, tuple)
    assert caplog.records[0].exc_info[0] is TypeError


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
async def test_response_passthrough_and_default_type_encoder_without_inspection(
    use_async: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Response instances bypass coerce_response and default encoding honors type_encoders without inspection."""
    _block_signature_inspection(monkeypatch)
    calls: list[Any] = []

    def _never_called(raw: Any, request_id: int, *, status_code: int = 200) -> Response:
        calls.append((raw, request_id, status_code))
        return Response(status=500, body=b"unexpected", request_id=request_id)

    req_pass = _make_request(path="/passthrough", request_id=840)
    pass_ctx = ExceptionDispatchContext(
        exception_handlers={ConflictException: lambda r, e: Response(status=409, body=b"raw-response", request_id=0)}
    )
    if use_async:
        pass_resp = await handle_exception_async(
            ConflictException("pass"),
            req_pass,
            pass_ctx,
            coerce_response=_never_called,
        )
    else:
        pass_resp = handle_exception_sync(
            ConflictException("pass"),
            req_pass,
            pass_ctx,
            coerce_response=_never_called,
        )

    assert calls == []
    assert pass_resp.status == 409
    assert pass_resp.body == b"raw-response"
    assert pass_resp.request_id == 840

    req_enc = _make_request(path="/default-encoder", request_id=841)
    enc_ctx = ExceptionDispatchContext(
        exception_handlers={ConflictException: lambda r, e: _CustomToken("encoded-conflict")},
        type_encoders={_CustomToken: lambda token: {"token": token.label}},
    )
    if use_async:
        enc_resp = await handle_exception_async(ConflictException("enc"), req_enc, enc_ctx)
    else:
        enc_resp = handle_exception_sync(ConflictException("enc"), req_enc, enc_ctx)

    assert enc_resp.status == 409
    assert enc_resp.request_id == 841
    assert decode_json(enc_resp.body) == {"token": "encoded-conflict"}


async def test_mixed_batch_and_mounted_child_statuses_dispatch_without_inspection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Worker middleware pipelines, flattened mount specs, and MountedAppRunner preserve mixed child statuses."""
    child = Vertebra(
        exception_handlers={
            ConflictException: lambda req, exc: {"child_conflict": exc.detail},
        }
    )

    @child.get("/ok")
    async def _ok() -> dict[str, str]:
        return {"ok": "yes"}

    @child.get("/conflict")
    async def _conflict() -> dict[str, str]:
        raise ConflictException("taken")

    @child.get("/crash")
    async def _crash() -> dict[str, str]:
        raise RuntimeError("boom")

    parent = Vertebra()

    @parent.get("/root-error")
    async def _root_error() -> dict[str, str]:
        raise ValidationException("bad root")

    parent.mount("/child", child)

    _routes, _ws, flattened_mounts = parent.ingress_route_table()
    child_specs: dict[int, Any] = {}
    path_to_hid: dict[str, int] = {}
    for _method, full_path, hid in _routes:
        if hid in flattened_mounts:
            child_specs[hid] = compile_flattened_mount_spec(
                flattened_mounts[hid],
                resolve_middlewares=lambda _app: (),
                build_exception_context=lambda app: ExceptionDispatchContext(
                    exception_handlers=dict(app.exception_handlers),
                ),
            )
            path_to_hid[full_path] = hid
        else:
            handler = parent._handlers[hid]
            child_specs[hid] = compile_handler_spec(handler)
            path_to_hid[full_path] = hid

    worker_pipeline = compile_worker_middleware_pipeline((), child_specs, ExceptionDispatchContext(), None)
    mounted_runner = MountedAppRunner(
        child,
        prefix="/child",
        joined_prefix="/child",
        context=ExceptionDispatchContext(exception_handlers=dict(child.exception_handlers)),
        middlewares=(),
        children=(),
        parent_middlewares=(),
        parent_context=ExceptionDispatchContext(),
    )

    _block_signature_inspection(monkeypatch)

    req_ok = Request.from_parts("GET", "/child/ok", request_id=901, handler_id=path_to_hid["/child/ok"])
    req_conflict = Request.from_parts(
        "GET",
        "/child/conflict",
        request_id=902,
        handler_id=path_to_hid["/child/conflict"],
    )
    req_crash = Request.from_parts("GET", "/child/crash", request_id=903, handler_id=path_to_hid["/child/crash"])
    req_missing = Request.from_parts("GET", "/child/missing", request_id=904, handler_id=999_999)
    req_root_err = Request.from_parts("GET", "/root-error", request_id=907, handler_id=path_to_hid["/root-error"])

    resp_ok = await worker_pipeline(req_ok)
    resp_conflict = await worker_pipeline(req_conflict)
    resp_crash = await worker_pipeline(req_crash)
    resp_missing = await worker_pipeline(req_missing)
    resp_root_err = await worker_pipeline(req_root_err)

    assert resp_ok.status == 200
    assert resp_ok.request_id == 901
    assert decode_json(resp_ok.body) == {"ok": "yes"}

    assert resp_conflict.status == 409
    assert resp_conflict.request_id == 902
    assert decode_json(resp_conflict.body) == {"child_conflict": "taken"}

    assert resp_crash.status == 500
    assert resp_crash.request_id == 903

    assert resp_missing.status == 404
    assert resp_missing.request_id == 904

    assert resp_root_err.status == 400
    assert resp_root_err.request_id == 907

    nested_conflict = await mounted_runner.handle(Request.from_parts("GET", "/child/conflict", request_id=905))
    nested_missing = await mounted_runner.handle(Request.from_parts("GET", "/child/unknown", request_id=906))
    assert nested_conflict.status == 409
    assert nested_conflict.request_id == 905
    assert decode_json(nested_conflict.body) == {"child_conflict": "taken"}
    assert nested_missing.status == 404
    assert nested_missing.request_id == 906


async def test_hot_path_signature_caches_and_guard_plan_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    """Queue heartbeats, alchemy async readers, and object-store CAS cache signatures; dead _GuardPlan fields are gone."""
    assert "security_ctx_di_key" not in GuardPlan.__struct_fields__
    assert "principal_di_key" not in GuardPlan.__struct_fields__

    class _TaskIdsBackend:
        def __init__(self) -> None:
            self.seen: list[Any] = []

        def heartbeat(self, task_ids: list[str], *, worker_id: str, lease_seconds: float) -> bool:
            self.seen.append((task_ids, worker_id, lease_seconds))
            return True

    class _EnvelopeWorkerBackend:
        def __init__(self) -> None:
            self.seen: list[Any] = []

        def heartbeat(self, envelope_or_ids: Any, *, worker_id: str, lease_seconds: float) -> bool:
            self.seen.append((envelope_or_ids.task_id, worker_id, lease_seconds))
            return True

    class _LegacyAsyncReader:
        def __init__(self, data: bytes) -> None:
            self._data = data

        async def read(self) -> bytes:
            return self._data

    class _CasStore:
        async def head(self, key: str) -> Any:
            return None

        async def put(
            self,
            key: str,
            data: bytes,
            *,
            if_not_exists: bool = False,
            if_match: str | None = None,
        ) -> Any:
            return None

    class _NonCasStore:
        async def head(self, key: str) -> Any:
            return None

        async def put(self, key: str, data: bytes) -> Any:
            return None

    env = TaskEnvelope(task_id="t-1", task_name="demo", lane="io")
    backend_a = _TaskIdsBackend()
    backend_b = _TaskIdsBackend()
    worker_backend = _EnvelopeWorkerBackend()

    assert _invoke_backend_heartbeat(backend_a.heartbeat, env, worker_id="w-1", lease_seconds=10.0) is True
    assert _invoke_backend_heartbeat(worker_backend.heartbeat, env, worker_id="w-1", lease_seconds=10.0) is True
    chunks_legacy_1 = [
        c async for c in AlchemyObjectStoreBackend._iter_async_data(cast("Any", _LegacyAsyncReader(b"one")), 4)
    ]
    chunks_bytes_1 = [c async for c in AlchemyObjectStoreBackend._iter_async_data(io.BytesIO(b"abcdef"), 4)]
    assert chunks_legacy_1 == [b"one"]
    assert chunks_bytes_1 == [b"abcd", b"ef"]
    assert _object_store_supports_cas(_CasStore()) is True
    assert _object_store_supports_cas(_NonCasStore()) is False

    _block_signature_inspection(monkeypatch)

    assert _invoke_backend_heartbeat(backend_b.heartbeat, env, worker_id="w-2", lease_seconds=20.0) is True
    assert backend_b.seen == [(["t-1"], "w-2", 20.0)]
    assert _invoke_backend_heartbeat(worker_backend.heartbeat, env, worker_id="w-2", lease_seconds=20.0) is True
    assert worker_backend.seen[-1] == ("t-1", "w-2", 20.0)
    chunks_legacy_2 = [
        c async for c in AlchemyObjectStoreBackend._iter_async_data(cast("Any", _LegacyAsyncReader(b"two")), 4)
    ]
    chunks_bytes_2 = [c async for c in AlchemyObjectStoreBackend._iter_async_data(io.BytesIO(b"ghijkl"), 4)]
    assert chunks_legacy_2 == [b"two"]
    assert chunks_bytes_2 == [b"ghij", b"kl"]
    assert _object_store_supports_cas(_CasStore()) is True
    assert _object_store_supports_cas(_NonCasStore()) is False


def _add_hook_header(response: Any, _request: Any) -> Any:
    return Response(
        status=response.status,
        body=bytes(response.body),
        headers=[*_header_map(response).items(), ("x-hook", "1")],
        request_id=response.request_id,
    )


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "failure_mode",
    ["raise-mapped-other", "reentrant-call", "coercion-failure"],
    ids=["raise-mapped-other", "reentrant-call", "coercion-failure"],
)
async def test_secondary_exception_and_reentrant_handler_fallback_to_500_with_hooks(
    use_async: bool,
    failure_mode: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Secondary handler failures, re-entrant dispatches, and coercion failures fall back to 500 safely."""
    calls: list[str] = []
    after_calls: list[str] = []

    def other_handler(_request: Any, _exc: KeyError) -> Response:
        calls.append("other")
        return Response(status=418, body=b"should-not-run")

    def primary_sync(request: Any, exc: ValueError) -> Any:
        calls.append("primary")
        if failure_mode == "raise-mapped-other":
            msg = "secondary-key"
            raise KeyError(msg)
        if failure_mode == "reentrant-call":
            return handle_exception_sync(exc, request, ctx)
        return object()

    async def primary_async(request: Any, exc: ValueError) -> Any:
        calls.append("primary")
        if failure_mode == "raise-mapped-other":
            msg = "secondary-key"
            raise KeyError(msg)
        if failure_mode == "reentrant-call":
            return await handle_exception_async(exc, request, ctx)
        return object()

    def after_hook(exc: Exception, _request: Any) -> None:
        after_calls.append(type(exc).__name__)

    ctx = ExceptionDispatchContext(
        exception_handlers={
            ValueError: primary_async if use_async else primary_sync,
            KeyError: other_handler,
        },
        after_exception=(after_hook,),
        before_send=(_add_hook_header,),
    )
    req = _make_request(request_id=41, path="/nested-exc")
    with caplog.at_level(logging.ERROR, logger="vertebra.server.exceptions"):
        if use_async:
            resp = await handle_exception_async(ValueError("boom"), req, ctx)
        else:
            resp = handle_exception_sync(ValueError("boom"), req, ctx)

    assert resp.status == 500
    assert resp.request_id == 41
    assert _header_map(resp)["x-hook"] == "1"
    assert decode_json(resp.body) == {"status_code": 500, "detail": "Internal Server Error"}
    assert calls == ["primary"]
    assert after_calls == ["ValueError"]
    error_records = [r for r in caplog.records if r.name.startswith("vertebra") and r.levelno >= logging.ERROR]
    if failure_mode == "reentrant-call":
        assert 1 <= len(error_records) <= 2
        assert any("Re-entrant exception" in r.getMessage() for r in error_records)
    else:
        assert len(error_records) == 1


def test_observation_before_send_split_preserves_fast_path_merge_and_mixed_ordering() -> None:
    """Observation-only before_send hooks keep has_custom_pipeline False, survive merge_route, and preserve order."""
    zpages_plugin = ZPagesPlugin(ZPagesConfig(discover_platform_adapters=False))
    zpages_hook = zpages_plugin._make_rpc_tracker()
    assert is_observation_before_send(zpages_hook) is True

    zpages_ctx = ExceptionDispatchContext(before_send=(zpages_hook,))
    assert zpages_ctx.has_custom_pipeline is False
    assert zpages_ctx.has_mutating_before_send is False
    assert zpages_ctx.has_observation_before_send is True
    assert zpages_ctx.has_header_emitting_observation_before_send is False
    assert zpages_ctx.has_async_observation_before_send is False
    assert zpages_ctx.mutating_before_send == ()
    assert zpages_ctx.observation_before_send == (zpages_hook,)

    default_telemetry = TelemetryPlugin()
    default_telemetry_hook = default_telemetry._make_before_send_hook()
    assert mark_observation_before_send(default_telemetry_hook, emits_headers=True) is default_telemetry_hook
    assert is_observation_before_send(default_telemetry_hook) is True

    default_telemetry_ctx = ExceptionDispatchContext(before_send=(default_telemetry_hook,))
    assert default_telemetry_ctx.has_custom_pipeline is False
    assert default_telemetry_ctx.has_mutating_before_send is False
    assert default_telemetry_ctx.has_observation_before_send is True
    assert default_telemetry_ctx.has_header_emitting_observation_before_send is True
    assert default_telemetry_ctx.has_async_observation_before_send is False

    no_prop_telemetry = TelemetryPlugin(TelemetryConfig(propagate_trace_headers=False))
    no_prop_hook = no_prop_telemetry._make_before_send_hook()
    no_prop_ctx = ExceptionDispatchContext(before_send=(no_prop_hook,))
    assert no_prop_ctx.has_custom_pipeline is False
    assert no_prop_ctx.has_mutating_before_send is False
    assert no_prop_ctx.has_observation_before_send is True
    assert no_prop_ctx.has_header_emitting_observation_before_send is False

    route_ctx = ExceptionDispatchContext(
        exception_handlers={ValueError: lambda _req, _exc: Response(status=400, body=b"bad")},
        type_encoders={int: str},
    )
    merged = default_telemetry_ctx.merge_route(route_ctx)
    assert merged.before_send == (default_telemetry_hook,)
    assert merged.observation_before_send == (default_telemetry_hook,)
    assert merged.has_observation_before_send is True
    assert merged.has_header_emitting_observation_before_send is True
    assert merged.has_custom_pipeline is True
    assert ValueError in merged.exception_handlers
    assert merged.type_encoders == {int: str}

    def user_mutating(response: Any, _request: Any) -> Any:
        return response

    mixed_ctx = ExceptionDispatchContext(before_send=(zpages_hook, user_mutating, default_telemetry_hook))
    assert mixed_ctx.has_mutating_before_send is True
    assert mixed_ctx.has_observation_before_send is True
    assert mixed_ctx.has_custom_pipeline is True
    assert mixed_ctx.before_send == (zpages_hook, user_mutating, default_telemetry_hook)
    assert mixed_ctx.mutating_before_send == (user_mutating,)
    assert mixed_ctx.observation_before_send == (zpages_hook, default_telemetry_hook)


async def test_apply_observation_before_send_concatenates_compact_headers_and_supports_async() -> None:
    """Observation-only direct-submit helpers invoke on_direct_submit and concatenate returned compact header bytes."""
    calls: list[tuple[str, int]] = []

    class _SyncObsHook:
        __slots__ = ("__vertebra_observation_only__", "_header")

        def __init__(self, header: bytes | None) -> None:
            self._header = header
            self.__vertebra_observation_only__ = True

        def __call__(self, response: Any, _request: Any) -> Any:
            return response

        def on_direct_submit(self, _request: Any, status: int) -> bytes | None:
            calls.append(("sync", status))
            return self._header

    class _AsyncObsHook:
        __slots__ = ("__vertebra_observation_only__", "_header")

        def __init__(self, header: bytes | None) -> None:
            self._header = header
            self.__vertebra_observation_only__ = True

        async def __call__(self, response: Any, _request: Any) -> Any:
            return response

        async def on_direct_submit(self, _request: Any, status: int) -> bytes | None:
            calls.append(("async", status))
            return self._header

    req = _make_request(request_id=42, path="/obs")
    h1 = b"\x05x-one\x01\x001"
    h2 = b"\x05x-two\x01\x002"
    sync_one = _SyncObsHook(h1)
    sync_none = _SyncObsHook(None)
    sync_two = _SyncObsHook(h2)
    async_two = _AsyncObsHook(h2)

    assert apply_observation_before_send_sync(req, 201, (sync_none,)) is None
    assert apply_observation_before_send_sync(req, 201, (sync_one, sync_none)) == h1
    assert apply_observation_before_send_sync(req, 201, (sync_one, sync_none, sync_two)) == h1 + h2

    async_ctx = ExceptionDispatchContext(before_send=(async_two,))
    assert async_ctx.has_async_observation_before_send is True
    assert async_ctx.has_custom_pipeline is True
    assert await apply_observation_before_send_async(req, 202, (sync_one, async_two)) == h1 + h2
    assert calls == [
        ("sync", 201),
        ("sync", 201),
        ("sync", 201),
        ("sync", 201),
        ("sync", 201),
        ("sync", 201),
        ("sync", 202),
        ("async", 202),
    ]


def test_mark_observation_before_send_requires_on_direct_submit_and_teardown_ignores_magic_mock() -> None:
    """mark_observation_before_send rejects hooks lacking on_direct_submit and teardown scan skips MagicMock."""

    def _plain_hook(resp: Response, _req: Request) -> Response:
        return resp

    with pytest.raises(TypeError, match="on_direct_submit"):
        mark_observation_before_send(_plain_hook)

    class _RealPlugin:
        def route_requires_session_teardown(self, _route: Any) -> bool:
            return True

    mock_obj = MagicMock()
    real_plugin = _RealPlugin()
    checkers = _handler_spec._iter_session_teardown_checkers(
        {"mock": mock_obj, "real": real_plugin, "session_teardown_plugins": [MagicMock(), real_plugin]}
    )
    assert checkers == [real_plugin.route_requires_session_teardown]
    assert mock_obj.mock_calls == []


async def test_observe_native_coro_reports_400_on_msgspec_validation_error() -> None:
    """_observe_native_coro records status 400 on msgspec.ValidationError and preserves the original exception."""
    observed: list[int] = []

    class _Recorder:
        def __call__(self, resp: Response, _req: Request) -> Response:
            return resp

        def on_direct_submit(self, _req: Request, status: int) -> None:
            observed.append(status)

    async def _invalid() -> dict[str, Any]:
        raise msgspec.ValidationError("bad payload")

    hook = mark_observation_before_send(_Recorder())
    req = Request.from_parts("POST", "/items", request_id=404)
    with pytest.raises(msgspec.ValidationError, match="bad payload"):
        await _responses_mod.coercion.observe_native_coro(_invalid(), req, 200, (hook,))
    assert observed == [400]
