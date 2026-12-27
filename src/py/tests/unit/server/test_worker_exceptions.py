"""Tests for Worker exception context wiring and exception policy routing in Worker._process_batch."""

import asyncio
import logging
from collections.abc import Callable, Sequence
from typing import Any

import msgspec
import pytest

import vertebra.server.worker as worker_mod
from vertebra._vertebra import Request, Response, init_transport
from vertebra.framework.app import Vertebra
from vertebra.framework.exceptions import HTTPException, NotFoundException
from vertebra.framework.frontend.htmx import HTMXResponse
from vertebra.framework.problem_details import ProblemDetailsConfig, ProblemDetailsException, ProblemDetailsPlugin
from vertebra.framework.routing.router import get
from vertebra.server.dispatch.exceptions import handle_exception_sync
from vertebra.server.dispatch.handlers import HandlerSpec, compile_handler_table
from vertebra.server.loops import EventLoopPool
from vertebra.server.responses import _format_default_native_error
from vertebra.server.responses import coercion as responses_mod
from vertebra.server.worker import Worker
from vertebra.utils.serializers import decode_json

EXCEPTION_LOGGER = "vertebra.server.exceptions"
UNKNOWN_HANDLER_ID = 0xDEAD
RICH_BOX_CHARACTERS = "╭╮╰╯│─"


class DomainOutage(Exception):
    """Domain failure mapped to a 503 Problem Details response."""


class _Harness:
    """Captured Worker._process_batch output for one or more batches."""

    def __init__(self) -> None:
        self.responses: list[Any] = []
        self.raw: list[tuple[Any, ...]] = []
        self.driven: list[int] = []

    def response_for(self, request_id: int) -> Any:
        matches = [resp for resp in self.responses if resp.request_id == request_id]
        assert len(matches) == 1, f"expected one response for request {request_id}, got {len(matches)}"
        return matches[0]

    def raw_for(self, request_id: int) -> tuple[Any, ...]:
        matches = [item for item in self.raw if item[0] == request_id]
        assert len(matches) == 1, f"expected one raw item for request {request_id}, got {len(matches)}"
        return matches[0]


def _header_map(response: Any) -> dict[str, str]:
    raw = response.headers or []
    items = raw.items() if isinstance(raw, dict) else raw
    return {
        (k.decode() if isinstance(k, bytes) else k).lower(): (v.decode() if isinstance(v, bytes) else v)
        for k, v in items
    }


def _policy_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.name == EXCEPTION_LOGGER]


def _handler_id(app: Vertebra, path: str) -> int:
    return next(hid for hid, info in app.handler_index.items() if info.path == path)


def _request(
    app: Vertebra,
    path: str,
    request_id: int,
    headers: list[tuple[str, str]] | None = None,
) -> Request:
    return Request.from_parts("GET", path, b"", request_id, _handler_id(app, path), headers)


def _has_running_loop() -> bool:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


async def _drain_scheduled() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


def _process(
    monkeypatch: pytest.MonkeyPatch,
    worker: Worker,
    batch: list[Any],
    *,
    compiled: dict[int, HandlerSpec] | None = None,
    all_sync_native: bool = False,
    native_only: bool = True,
    allow_drive_native: bool = True,
) -> _Harness:
    """Run one batch through Worker._process_batch with submission seams captured."""
    harness = _Harness()
    loop_pool = EventLoopPool(size=1, inline_single_loop=True)

    def fake_submit_response_raw(request_id: int, status: int, body: Any, *rest: Any) -> None:
        harness.raw.append((request_id, status, bytes(body), *rest))

    def fake_submit_batch_raw(items: list[tuple[Any, ...]]) -> None:
        harness.raw.extend((item[0], item[1], bytes(item[2]), *item[3:]) for item in items)

    def fake_drive_native_batch(items: Sequence[tuple[Any, ...]], *, loop_obj: Any = None) -> int:
        if not allow_drive_native:
            for item in items:
                _req_id, coro, _status, _req, *_ = item
                coro.close()
            msg = "custom pipeline routes must not use drive_native_batch"
            raise AssertionError(msg)
        for item in items:
            req_id, coro, status, req, *_ = item
            harness.driven.append(req_id)
            try:
                result = loop_obj.run_until_complete(coro)
            except (HTTPException, RuntimeError, ValueError, DomainOutage) as exc:
                result = _format_default_native_error(exc, req_id, req.method, req.path)
            if isinstance(result, Response):
                if result.request_id == 0:
                    result.request_id = req_id
                harness.responses.append(result)
            else:
                harness.raw.append((req_id, status, result))
        return len(items)

    monkeypatch.setattr(worker_mod.runner, "submit_response", harness.responses.append)
    monkeypatch.setattr(worker_mod.runner, "submit_response_raw", fake_submit_response_raw)
    monkeypatch.setattr(worker_mod.runner, "submit_batch_raw", fake_submit_batch_raw)
    monkeypatch.setattr(worker_mod.runner, "drive_native_batch", fake_drive_native_batch)

    try:
        worker._process_batch(
            batch,
            compiled_handlers=compiled if compiled is not None else compile_handler_table(worker._handlers),
            mount_runners=[],
            mount_lookup={},
            all_sync_native=all_sync_native,
            native_only=native_only,
            loop_pool=loop_pool,
        )
        loop_pool.primary_loop.run_until_complete(_drain_scheduled())
    finally:
        loop_pool.stop()
    return harness


def _raising_invoker(_request: Any) -> Any:
    msg = "pre-invoke boom"
    raise RuntimeError(msg)


@pytest.mark.parametrize("all_sync_native", [True, False], ids=["all-sync-native", "native-only"])
def test_sync_crash_submits_500_and_logs_traceback_without_dropping_batch_items(
    all_sync_native: bool,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    @get("/ok")
    def ok() -> dict[str, bool]:
        return {"ok": True}

    @get("/boom")
    def boom() -> dict[str, bool]:
        msg = "worker boom"
        raise RuntimeError(msg)

    app = Vertebra(route_handlers=[ok, boom])
    batch = [_request(app, "/ok", 11), _request(app, "/boom", 12), _request(app, "/ok", 13)]
    with caplog.at_level(logging.DEBUG):
        harness = _process(monkeypatch, Worker(app), batch, all_sync_native=all_sync_native)

    assert sorted(item[0] for item in harness.raw) == [11, 13]
    assert decode_json(harness.raw_for(11)[2]) == {"ok": True}
    error = harness.response_for(12)
    assert error.status == 500
    assert _header_map(error)["content-type"].startswith("application/json")
    assert decode_json(error.body)["status_code"] == 500
    assert b"worker boom" not in bytes(error.body)

    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].levelno == logging.ERROR
    assert isinstance(records[0].exc_info, tuple)
    assert records[0].exc_info[0] is RuntimeError
    message = records[0].getMessage()
    assert "GET" in message
    assert "/boom" in message
    assert "request_id=12" in message


def test_async_pre_invoke_crash_submits_500_and_logs_traceback(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    @get("/ok")
    def ok() -> bytes:
        return b"fine"

    @get("/guarded")
    async def guarded() -> dict[str, bool]:
        return {"ok": True}

    app = Vertebra(route_handlers=[ok, guarded])
    compiled = compile_handler_table(app._handlers)
    guarded_id = _handler_id(app, "/guarded")
    assert compiled[guarded_id].is_async
    compiled[guarded_id] = msgspec.structs.replace(compiled[guarded_id], invoker=_raising_invoker)

    batch = [_request(app, "/ok", 21), _request(app, "/guarded", 22)]
    with caplog.at_level(logging.DEBUG):
        harness = _process(monkeypatch, Worker(app), batch, compiled=compiled)

    assert harness.raw_for(21)[:3] == (21, 200, b"fine")
    assert harness.driven == []
    error = harness.response_for(22)
    assert error.status == 500
    assert decode_json(error.body)["status_code"] == 500

    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].levelno == logging.ERROR
    assert records[0].exc_info is not None
    assert "/guarded" in records[0].getMessage()


def test_hook_free_async_crash_is_guarded_inside_drive_native_batch(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def async_ok() -> bytes:
        return b"async-ok"

    async def async_missing() -> bytes:
        raise NotFoundException(detail="gone")

    async def async_boom() -> bytes:
        msg = "native boom"
        raise RuntimeError(msg)

    worker = Worker({1: async_ok, 2: async_missing, 3: async_boom})
    batch = [
        Request.from_parts("GET", "/ok", b"", 31, 1),
        Request.from_parts("GET", "/missing", b"", 32, 2),
        Request.from_parts("GET", "/boom", b"", 33, 3),
        Request.from_parts("GET", "/nowhere", b"", 34, UNKNOWN_HANDLER_ID),
    ]
    with caplog.at_level(logging.DEBUG):
        harness = _process(monkeypatch, worker, batch)

    assert harness.driven == [31, 32, 33]
    assert harness.raw_for(31) == (31, 200, b"async-ok")
    assert harness.raw_for(34) == (34, 404, b"not found")
    missing = harness.response_for(32)
    assert missing.status == 404
    assert decode_json(missing.body) == {"status_code": 404, "detail": "gone"}
    assert harness.response_for(33).status == 500

    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].exc_info is not None
    message = records[0].getMessage()
    assert "/boom" in message
    assert "request_id=33" in message


def test_worker_real_drive_native_batch_maps_default_async_errors(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Real drive_native_batch maps default async 404/500 exceptions lazily without monkeypatching drive_native_batch."""
    init_transport()
    captured: list[Response] = []
    real_handle = handle_exception_sync

    def spy_handle_exception_sync(*args: Any, **kwargs: Any) -> Any:
        resp = real_handle(*args, **kwargs)
        if isinstance(resp, Response):
            captured.append(resp)
        return resp

    monkeypatch.setattr(responses_mod, "handle_exception_sync", spy_handle_exception_sync)

    async def async_ok() -> bytes:
        return b"async-ok"

    async def async_missing() -> bytes:
        raise NotFoundException(detail="gone")

    async def async_boom() -> bytes:
        msg = "real native boom"
        raise RuntimeError(msg)

    worker = Worker({1: async_ok, 2: async_missing, 3: async_boom})
    compiled = compile_handler_table(worker._handlers)
    batch = [
        Request.from_parts("GET", "/ok", b"", 41, 1),
        Request.from_parts("GET", "/missing", b"", 42, 2),
        Request.from_parts("GET", "/boom", b"", 43, 3),
    ]
    loop_pool = EventLoopPool(size=1, inline_single_loop=True)
    try:
        with caplog.at_level(logging.DEBUG):
            worker._process_batch(
                batch,
                compiled_handlers=compiled,
                mount_runners=[],
                mount_lookup={},
                all_sync_native=False,
                native_only=True,
                loop_pool=loop_pool,
            )
            loop_pool.primary_loop.run_until_complete(_drain_scheduled())
    finally:
        loop_pool.stop()

    by_id = {resp.request_id: resp for resp in captured}
    assert sorted(by_id) == [42, 43]
    assert by_id[42].status == 404
    assert decode_json(by_id[42].body) == {"status_code": 404, "detail": "gone"}
    assert by_id[43].status == 500
    assert decode_json(by_id[43].body) == {"status_code": 500, "detail": "Internal Server Error"}

    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].exc_info is not None
    message = records[0].getMessage()
    assert "GET" in message
    assert "/boom" in message
    assert "request_id=43" in message


class _WorkerTag:
    """Custom payload value serialized via Worker type_encoders."""

    def __init__(self, label: str) -> None:
        self.label = label


def test_worker_async_route_with_type_encoders_bypasses_drive_native_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Worker routes with custom type_encoders bypass drive_native_batch so HTTPException extra uses custom encoders."""
    encoders: dict[Any, Callable[[Any], Any]] = {_WorkerTag: lambda tag: f"worker:{tag.label}"}

    @get("/tagged", type_encoders=encoders)
    async def tagged() -> dict[str, bool]:
        raise HTTPException(status_code=422, detail="invalid tag", extra={"tag": _WorkerTag("beta")})

    app = Vertebra(route_handlers=[tagged])
    harness = _process(
        monkeypatch,
        Worker(app),
        [_request(app, "/tagged", 55)],
        allow_drive_native=False,
    )
    assert harness.driven == []
    resp = harness.response_for(55)
    assert resp.status == 422
    assert decode_json(resp.body) == {
        "status_code": 422,
        "detail": "invalid tag",
        "extra": {"tag": "worker:beta"},
    }


@pytest.mark.parametrize("is_async", [False, True], ids=["sync-route", "async-route"])
def test_problem_details_plugin_end_to_end(
    is_async: bool,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def _raise_missing() -> dict[str, bool]:
        raise NotFoundException(detail="no such widget")

    def _raise_outage() -> dict[str, bool]:
        msg = "database offline"
        raise DomainOutage(msg)

    async def _raise_missing_async() -> dict[str, bool]:
        raise NotFoundException(detail="no such widget")

    async def _raise_outage_async() -> dict[str, bool]:
        msg = "database offline"
        raise DomainOutage(msg)

    def _to_problem(exc: Any) -> ProblemDetailsException:
        return ProblemDetailsException(detail=str(exc), status_code=503, title="Outage")

    missing_fn: Callable[..., Any] = _raise_missing_async if is_async else _raise_missing
    outage_fn: Callable[..., Any] = _raise_outage_async if is_async else _raise_outage
    app = Vertebra(
        route_handlers=[get("/missing")(missing_fn), get("/outage")(outage_fn)],
        plugins=[
            ProblemDetailsPlugin(
                ProblemDetailsConfig(
                    enable_for_all_http_exceptions=True,
                    exception_to_problem_detail_map={DomainOutage: _to_problem},
                )
            )
        ],
    )
    worker = Worker(app)

    with caplog.at_level(logging.DEBUG):
        missing_run = _process(monkeypatch, worker, [_request(app, "/missing", 41)], allow_drive_native=False)
    missing = missing_run.response_for(41)
    assert missing.status == 404
    assert _header_map(missing)["content-type"].startswith("application/problem+json")
    assert decode_json(missing.body)["status"] == 404
    assert decode_json(missing.body)["detail"] == "no such widget"
    assert _policy_records(caplog) == []

    caplog.clear()
    with caplog.at_level(logging.DEBUG):
        outage_run = _process(monkeypatch, worker, [_request(app, "/outage", 42)], allow_drive_native=False)
    outage = outage_run.response_for(42)
    assert outage.status == 503
    assert _header_map(outage)["content-type"].startswith("application/problem+json")
    assert decode_json(outage.body)["status"] == 503
    assert decode_json(outage.body)["detail"] == "database offline"
    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].exc_info is None
    assert "/outage" in records[0].getMessage()
    assert "503" in records[0].getMessage()


def test_sync_before_send_runs_inline_alongside_async_exception_handler(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    before_send_calls: list[tuple[int, bool]] = []
    after_exception_calls: list[tuple[str, str]] = []
    handler_calls: list[str] = []

    def add_hook_header(response: Any, _request: Any) -> Any:
        before_send_calls.append((response.status, _has_running_loop()))
        return Response(
            status=response.status,
            body=bytes(response.body),
            headers=[*_header_map(response).items(), ("x-hook", "1")],
            request_id=response.request_id,
        )

    def record_exception(exc: Exception, request: Any) -> None:
        after_exception_calls.append((type(exc).__name__, request.path))

    async def bad_request_handler(request: Any, exc: Exception) -> Any:
        await asyncio.sleep(0)
        handler_calls.append(request.path)
        return Response(status=400, body=b'{"custom":"bad"}', headers=[("content-type", "application/json")])

    @get("/ok")
    def ok() -> dict[str, bool]:
        return {"ok": True}

    @get("/bad")
    def bad() -> dict[str, bool]:
        raise HTTPException(detail="nope", status_code=400)

    app = Vertebra(
        route_handlers=[ok, bad],
        exception_handlers={400: bad_request_handler},
        after_exception=[record_exception],
        before_send=[add_hook_header],
    )
    batch = [_request(app, "/ok", 51), _request(app, "/bad", 52)]
    with caplog.at_level(logging.DEBUG):
        harness = _process(monkeypatch, Worker(app), batch, all_sync_native=True)

    assert harness.raw == []
    ok_response = harness.response_for(51)
    assert ok_response.status == 200
    assert decode_json(ok_response.body) == {"ok": True}
    assert _header_map(ok_response)["x-hook"] == "1"
    bad_response = harness.response_for(52)
    assert bad_response.status == 400
    assert bytes(bad_response.body) == b'{"custom":"bad"}'
    assert _header_map(bad_response)["x-hook"] == "1"

    assert before_send_calls == [(200, False), (400, True)]
    assert handler_calls == ["/bad"]
    assert after_exception_calls == [("HTTPException", "/bad")]
    assert _policy_records(caplog) == []


def test_debug_async_crash_negotiates_plain_text_traceback_with_real_request(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    @get("/bad-state")
    async def bad_state() -> dict[str, bool]:
        msg = "bad state"
        raise ValueError(msg)

    app = Vertebra(route_handlers=[bad_state], debug=True)
    batch = [_request(app, "/bad-state", 61, [("accept", "text/plain")])]
    with caplog.at_level(logging.DEBUG):
        harness = _process(monkeypatch, Worker(app), batch, allow_drive_native=False)

    assert harness.driven == []
    response = harness.response_for(61)
    assert response.status == 500
    assert _header_map(response)["content-type"].startswith("text/plain")
    text = bytes(response.body).decode("utf-8")
    assert "Traceback (most recent call last)" in text
    assert "ValueError: bad state" in text
    assert not any(char in text for char in RICH_BOX_CHARACTERS)
    assert len(_policy_records(caplog)) == 1


async def _async_not_found_handler(_request: Any, _exc: Exception) -> Any:
    await asyncio.sleep(0)
    return Response(status=404, body=b'{"custom":"async"}', headers=[("content-type", "application/json")])


def _sync_not_found_handler(_request: Any, _exc: Exception) -> Any:
    return Response(status=404, body=b'{"custom":"sync"}', headers=[("content-type", "application/json")])


@pytest.mark.parametrize(
    ("app_kwargs", "expected_content_type", "expected_fragment"),
    [
        pytest.param(
            {"plugins": [ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True))]},
            "application/problem+json",
            b'"status":404',
            id="problem-details",
        ),
        pytest.param(
            {"exception_handlers": {404: _sync_not_found_handler}},
            "application/json",
            b'"sync"',
            id="sync-404-handler",
        ),
        pytest.param(
            {"exception_handlers": {404: _async_not_found_handler}},
            "application/json",
            b'"async"',
            id="async-404-handler",
        ),
    ],
)
@pytest.mark.parametrize("all_sync_native", [True, False], ids=["all-sync-native", "native-only"])
def test_unmatched_handler_id_uses_mapped_404_handler(
    app_kwargs: dict[str, Any],
    expected_content_type: str,
    expected_fragment: bytes,
    all_sync_native: bool,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    @get("/ok")
    def ok() -> bytes:
        return b"fine"

    app = Vertebra(route_handlers=[ok], **app_kwargs)
    batch = [
        _request(app, "/ok", 71),
        Request.from_parts("GET", "/nowhere", b"", 72, UNKNOWN_HANDLER_ID),
    ]
    with caplog.at_level(logging.DEBUG):
        harness = _process(monkeypatch, Worker(app), batch, all_sync_native=all_sync_native)

    assert harness.raw_for(71)[:3] == (71, 200, b"fine")
    response = harness.response_for(72)
    assert response.status == 404
    assert _header_map(response)["content-type"].startswith(expected_content_type)
    assert expected_fragment in bytes(response.body).replace(b" ", b"")
    assert _policy_records(caplog) == []


class _ForeignApp:
    """Non-Vertebra application exposing same-named hook attributes with incompatible signatures."""

    debug = True

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.exception_handlers = {404: self._record("exception_handler")}
        self.after_exception = [self._record("after_exception")]
        self.before_send = [self._record("before_send")]

    def _record(self, name: str) -> Callable[..., Any]:
        def _hook(*_args: Any, **_kwargs: Any) -> None:
            self.calls.append(name)

        return _hook


@pytest.mark.parametrize(
    "build_app_obj",
    [pytest.param(lambda: None, id="no-app"), pytest.param(_ForeignApp, id="foreign-app")],
)
def test_handler_map_worker_keeps_raw_fast_path_and_default_policy(
    build_app_obj: Callable[[], Any],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def ok() -> bytes:
        return b"fine"

    def teapot() -> bytes:
        raise HTTPException(detail="short and stout", status_code=418)

    def boom() -> bytes:
        msg = "dict boom"
        raise RuntimeError(msg)

    app_obj = build_app_obj()
    worker = Worker({1: ok, 2: teapot, 3: boom}, app_obj=app_obj)
    batch = [
        Request.from_parts("GET", "/ok", b"", 81, 1),
        Request.from_parts("GET", "/teapot", b"", 82, 2),
        Request.from_parts("GET", "/boom", b"", 83, 3),
        Request.from_parts("GET", "/nowhere", b"", 84, UNKNOWN_HANDLER_ID),
    ]
    with caplog.at_level(logging.DEBUG):
        harness = _process(monkeypatch, worker, batch, all_sync_native=True)

    assert harness.raw_for(81) == (81, 200, b"fine")
    assert harness.raw_for(84) == (84, 404, b"not found")
    teapot_response = harness.response_for(82)
    assert teapot_response.status == 418
    assert decode_json(teapot_response.body) == {"status_code": 418, "detail": "short and stout"}
    crash = harness.response_for(83)
    assert crash.status == 500
    assert _header_map(crash)["content-type"].startswith("application/json")
    assert b"dict boom" not in bytes(crash.body)

    records = _policy_records(caplog)
    assert len(records) == 1
    assert records[0].exc_info is not None
    assert "request_id=83" in records[0].getMessage()
    if app_obj is not None:
        assert app_obj.calls == []


def test_worker_error_handler_receives_real_request_on_sync_crash(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[str, str]] = []

    def boom() -> bytes:
        msg = "worker boom"
        raise RuntimeError(msg)

    def worker_error_handler(request: Any, exc: Exception) -> Any:
        seen.append((request.path, str(exc)))
        return Response(status=418, body=b"handled", request_id=request.request_id)

    worker = Worker({1: boom}, error_handler=worker_error_handler)
    assert not hasattr(worker, "_error_handler")
    assert worker._exception_context.has_custom_pipeline is True
    batch = [Request.from_parts("GET", "/worker-error", b"", 91, 1)]
    harness = _process(monkeypatch, worker, batch, all_sync_native=True)

    assert seen == [("/worker-error", "worker boom")]
    response = harness.response_for(91)
    assert response.status == 418
    assert bytes(response.body) == b"handled"


@pytest.mark.parametrize("all_sync_native", [True, False], ids=["all-sync-batch", "mixed-batch"])
def test_before_send_hook_sees_htmx_fragment_in_worker_batch(
    monkeypatch: pytest.MonkeyPatch, all_sync_native: bool
) -> None:
    """A buffered HTMX fragment returned from a worker batch passes through before_send like a JSON reply."""
    seen: list[tuple[str, int]] = []

    def record(response: Any, request: Any) -> None:
        seen.append((request.path, response.status))

    @get("/fragment")
    def fragment() -> HTMXResponse:
        return HTMXResponse(html="<p>saved</p>", status_code=201)

    app = Vertebra(route_handlers=[fragment], before_send=[record])
    harness = _process(monkeypatch, Worker(app), [_request(app, "/fragment", 61)], all_sync_native=all_sync_native)

    response = harness.response_for(61)
    assert response.status == 201
    assert bytes(response.body) == b"<p>saved</p>"
    assert _header_map(response)["content-type"] == "text/html; charset=utf-8"
    assert seen == [("/fragment", 201)]
