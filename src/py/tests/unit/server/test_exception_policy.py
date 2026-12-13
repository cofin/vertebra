"""Unit tests for the centralized exception logging policy and hook execution engine."""

from __future__ import annotations

import logging
import warnings
from typing import Any, cast

import msgspec
import pytest

from vertebra._vertebra import Request, Response
from vertebra.framework import di as _framework_di
from vertebra.framework._config import AppConfig
from vertebra.framework._exceptions import (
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
from vertebra.framework.security import PermissionDeniedError
from vertebra.server._exception_policy import (
    ExceptionDispatchContext,
    ExceptionLogMode,
    _collapse_exception_group,
    _normalize_validation_error,
    apply_before_send_async,
    apply_before_send_sync,
    classify_exception_logging,
    handle_exception_async,
    handle_exception_sync,
    log_exception_event,
)
from vertebra.server._responses import _AsyncErrorStub, _format_default_native_error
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
        assert record.exc_info is not None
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
    assert record.exc_info is not None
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
    assert caplog.records[0].exc_info is not None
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
    assert caplog.records[0].exc_info is not None
    assert caplog.records[0].exc_info[0] is ValueError


@pytest.mark.anyio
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
    assert caplog.records[0].exc_info is not None
    assert caplog.records[0].exc_info[0] is ZeroDivisionError


@pytest.mark.anyio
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
    assert caplog.records[0].exc_info is not None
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


@pytest.mark.anyio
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
    assert caplog.records[0].exc_info is not None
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
@pytest.mark.anyio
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
    assert caplog.records[0].exc_info is not None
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
@pytest.mark.anyio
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
@pytest.mark.anyio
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


@pytest.mark.anyio
async def test_async_error_stub_logs_method_path_and_request_id(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """_AsyncErrorStub carries method, path, and request_id directly on the async error path."""
    logger = logging.getLogger(f"{_TEST_LOGGER_NAME}.async_stub")
    stub = _AsyncErrorStub(request_id=303, method="PATCH", path="/orders/303")
    exc = _raised_error(RuntimeError("stub boom"))

    with caplog.at_level(logging.DEBUG, logger=logger.name):
        resp = await handle_exception_async(exc, stub, ExceptionDispatchContext(), logger=logger)

    assert resp.status == 500
    assert resp.request_id == 303
    assert len(caplog.records) == 1
    record = caplog.records[0]
    assert record.levelno == logging.ERROR
    assert record.exc_info is not None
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
def test_format_default_native_error_matches_handle_exception_sync(
    exc_factory: Any,
    method: str,
    path: str,
    expect_error_log: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """_format_default_native_error produces identical responses and logging to handle_exception_sync."""
    req = _make_request(method=method, path=path, request_id=404)
    exc_a = _raised_error(exc_factory())
    exc_b = _raised_error(exc_factory())

    with caplog.at_level(logging.DEBUG, logger="vertebra.server.exceptions"):
        expected = handle_exception_sync(exc_a, req, ExceptionDispatchContext())
        expected_records = [r for r in caplog.records if r.name == "vertebra.server.exceptions"]
        caplog.clear()
        actual = _format_default_native_error(exc_b, req.request_id, method, path)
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
    stub = _AsyncErrorStub(request_id=505, method=method, path=path)
    normalized = _normalize_validation_error(ParamValidationError("bad input"), {}, request=stub)
    assert isinstance(normalized, ValidationException)
    assert normalized.detail == expected_detail
