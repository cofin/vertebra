"""Unit tests for the WSGI 1.0 (PEP 3333) server adapter."""

import io
import json
import logging
import os
import subprocess
import sys
import threading
import traceback
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any, cast

import pytest

from vertebra._vertebra import Request, WsgiEnviron, WsgiInput, drive_wsgi_batch, init_transport
from vertebra.server.protocols.wsgi._frameworks import (
    FlaskWsgiApp,
    LargeBodyBypass,
    resolve_wsgi_file_wrapper,
    wrap_with_error_handler,
)
from vertebra.server.protocols.wsgi.adapter import WsgiAdapter, WsgiError


def test_wsgi_input_read_all() -> None:
    stream = WsgiInput(b"hello world")
    assert stream.read() == b"hello world"
    assert stream.read() == b""


def test_wsgi_input_read_chunked() -> None:
    stream = WsgiInput(b"abcdefgh")
    assert stream.read(3) == b"abc"
    assert stream.read(3) == b"def"
    assert stream.read(3) == b"gh"
    assert stream.read(3) == b""


def test_wsgi_input_readline() -> None:
    stream = WsgiInput(b"line1\nline2\nline3")
    assert stream.readline() == b"line1\n"
    assert stream.readline() == b"line2\n"
    assert stream.readline() == b"line3"
    assert stream.readline() == b""


def test_wsgi_input_readline_with_size() -> None:
    stream = WsgiInput(b"longline\n")
    assert stream.readline(4) == b"long"
    assert stream.readline(10) == b"line\n"


def test_wsgi_input_readlines() -> None:
    stream = WsgiInput(b"a\nb\nc")
    assert stream.readlines() == [b"a\n", b"b\n", b"c"]


def test_wsgi_input_iteration() -> None:
    stream = WsgiInput(b"x\ny\n")
    assert list(stream) == [b"x\n", b"y\n"]


def test_wsgi_input_empty() -> None:
    stream = WsgiInput()
    assert stream.read() == b""
    assert stream.readline() == b""
    assert stream.readlines() == []


def test_wsgi_environ_mandatory_pep3333_keys() -> None:
    env = WsgiEnviron.from_parts(
        method="POST",
        path="/users/42",
        query_string="active=1",
        headers=[
            (b"content-type", b"application/json"),
            (b"content-length", b"13"),
            (b"x-custom-header", b"val"),
        ],
        body=b'{"name":"Jo"}',
        server_name="example.com",
        server_port=8080,
        url_scheme="https",
    )
    assert env["REQUEST_METHOD"] == "POST"
    assert env["SCRIPT_NAME"] == ""
    assert env["PATH_INFO"] == "/users/42"
    assert env["QUERY_STRING"] == "active=1"
    assert env["CONTENT_TYPE"] == "application/json"
    assert env["CONTENT_LENGTH"] == "13"
    assert env["SERVER_NAME"] == "example.com"
    assert env["SERVER_PORT"] == "8080"
    assert env["SERVER_PROTOCOL"] == "HTTP/1.1"
    assert env["HTTP_X_CUSTOM_HEADER"] == "val"
    assert env["wsgi.version"] == (1, 0)
    assert env["wsgi.url_scheme"] == "https"
    assert env["wsgi.multithread"] is True
    assert env["wsgi.multiprocess"] is False
    assert env["wsgi.run_once"] is False
    assert cast("Any", env["wsgi.input"]).read() == b'{"name":"Jo"}'


def test_wsgi_environ_dict_mutation_and_iteration() -> None:
    env = WsgiEnviron.from_parts(method="GET", path="/")
    env["custom.key"] = "hello"
    assert "custom.key" in env
    assert env["custom.key"] == "hello"
    assert env.get("missing", "fallback") == "fallback"

    env.setdefault("custom.key", "ignored")
    assert env["custom.key"] == "hello"

    env.setdefault("new.key", "set")
    assert env["new.key"] == "set"

    assert env.pop("new.key") == "set"
    assert "new.key" not in env

    copied = env.copy()
    assert copied["REQUEST_METHOD"] == "GET"
    assert copied["custom.key"] == "hello"
    assert len(env) >= 13
    assert "REQUEST_METHOD" in list(env.keys())


def test_wsgi_environ_from_request() -> None:
    req = Request.from_parts(
        "PUT",
        "/items",
        body=b"data",
        headers=[("content-type", "text/plain"), ("authorization", "Bearer tok")],
    )
    env = req.wsgi_environ(server_name="api.local", server_port=9000)
    assert env["REQUEST_METHOD"] == "PUT"
    assert env["PATH_INFO"] == "/items"
    assert env["CONTENT_TYPE"] == "text/plain"
    assert env["HTTP_AUTHORIZATION"] == "Bearer tok"
    assert env["SERVER_NAME"] == "api.local"
    assert env["SERVER_PORT"] == "9000"
    assert cast("Any", env["wsgi.input"]).read() == b"data"


def test_wsgi_adapter_200_ok() -> None:
    def simple_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        body = environ["wsgi.input"].read()
        start_response("200 OK", [("Content-Type", "text/plain")])
        return [b"echo: " + body]

    adapter = WsgiAdapter(simple_app)
    resp = adapter.handle_request(Request.from_parts("GET", "/hello", body=b"hello", request_id=7))
    assert resp.status == 200
    assert resp.body == b"echo: hello"
    assert resp.request_id == 7


def test_wsgi_adapter_custom_status_and_headers() -> None:
    def created_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("201 Created", [("X-Custom", "val")])
        return [b"created"]

    adapter = WsgiAdapter(created_app)
    resp = adapter.handle_request(Request.from_parts("GET", "/hello", request_id=7))
    assert resp.status == 201
    assert (b"X-Custom", b"val") in resp.headers


def test_wsgi_adapter_native_headers_mapped_to_http_environ_keys() -> None:
    seen_env: dict[str, Any] = {}

    def header_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        seen_env["CONTENT_TYPE"] = environ["CONTENT_TYPE"]
        seen_env["HTTP_X_CUSTOM_HEADER"] = environ["HTTP_X_CUSTOM_HEADER"]
        seen_env["HTTP_AUTHORIZATION"] = environ["HTTP_AUTHORIZATION"]
        seen_env["QUERY_STRING"] = environ["QUERY_STRING"]
        start_response("200 OK", [("Content-Type", "text/plain")])
        return [b"ok"]

    adapter = WsgiAdapter(header_app)
    req = Request.from_parts(
        "POST",
        "/items?active=1",
        body=b"payload",
        request_id=19,
        headers=[
            ("Content-Type", "application/json"),
            ("X-Custom-Header", "val"),
            ("Authorization", "Bearer tok"),
        ],
    )
    resp = adapter.handle_request(req)
    assert resp.status == 200
    assert resp.request_id == 19
    assert seen_env == {
        "CONTENT_TYPE": "application/json",
        "HTTP_X_CUSTOM_HEADER": "val",
        "HTTP_AUTHORIZATION": "Bearer tok",
        "QUERY_STRING": "active=1",
    }


def test_wsgi_adapter_write_callable() -> None:
    def write_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        write = start_response("200 OK", [("Content-Type", "text/plain")])
        write(b"part1-")
        write(b"part2")
        return [b"-part3"]

    adapter = WsgiAdapter(write_app)
    resp = adapter.handle_request(Request.from_parts("GET", "/hello", request_id=7))
    assert resp.body == b"part1-part2-part3"


def test_wsgi_adapter_missing_start_response_raises() -> None:
    def broken_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        return [b"oops"]

    adapter = WsgiAdapter(broken_app)
    with pytest.raises(WsgiError, match="start_response"):
        adapter.handle_request(Request.from_parts("GET", "/hello", request_id=7))


def test_wsgi_adapter_invalid_status_string_raises() -> None:
    def bad_status_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("not_a_code", [])
        return [b""]

    adapter = WsgiAdapter(bad_status_app)
    with pytest.raises(WsgiError):
        adapter.handle_request(Request.from_parts("GET", "/hello", request_id=7))


def _raise_value_error(message: str) -> None:
    raise ValueError(message)


def test_wsgi_adapter_exc_info_before_headers_sent() -> None:
    def recovery_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("200 OK", [("Content-Type", "text/plain")])
        try:
            _raise_value_error("changed mind")
        except ValueError:
            start_response("503 Service Unavailable", [], sys.exc_info())
        return [b"maintenance"]

    adapter = WsgiAdapter(recovery_app)
    resp = adapter.handle_request(Request.from_parts("GET", "/hello", request_id=7))
    assert resp.status == 503
    assert resp.body == b"maintenance"


def test_wsgi_adapter_exc_info_after_headers_sent_reraises() -> None:
    def late_error_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("200 OK", [])
        yield b"partial"
        try:
            _raise_value_error("too late")
        except ValueError:
            start_response("500 Error", [], sys.exc_info())

    adapter = WsgiAdapter(late_error_app)
    with pytest.raises(ValueError, match="too late"):
        adapter.handle_request(Request.from_parts("GET", "/hello", request_id=7))


def test_wsgi_adapter_iterator_close_called() -> None:
    class ClosableIter:
        def __init__(self) -> None:
            self.closed = False

        def __iter__(self) -> Any:
            yield b"body"

        def close(self) -> None:
            self.closed = True

    it = ClosableIter()

    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("200 OK", [])
        return it

    adapter = WsgiAdapter(app)
    resp = adapter.handle_request(Request.from_parts("GET", "/hello", request_id=7))
    assert resp.body == b"body"
    assert it.closed


def test_wsgi_adapter_file_wrapper_fast_path() -> None:
    f = io.BytesIO(b"file content here")

    def file_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("200 OK", [("Content-Type", "application/octet-stream")])
        wrapper = environ["wsgi.file_wrapper"]
        return cast("Iterable[bytes]", wrapper(f, 16))

    adapter = WsgiAdapter(file_app)
    resp = adapter.handle_request(Request.from_parts("GET", "/hello", request_id=7))
    assert resp.body == b"file content here"
    assert f.closed


def test_wsgi_extensions_large_body_bypass() -> None:
    environ = {
        "CONTENT_LENGTH": str(2 * 1024 * 1024),
        "wsgi.input": WsgiInput(b"x" * 100),
    }
    with LargeBodyBypass(environ) as e:
        assert e["vertebra.large_body"] is True
        assert isinstance(e["wsgi.input"], WsgiInput)


def test_large_body_bypass_streams_from_slab_without_full_read() -> None:
    """Verify LargeBodyBypass keeps wsgi.input bound to the zero-copy WsgiInput stream without pre-reading."""
    payload = bytes(range(256))
    captured_chunks: list[bytes] = []
    captured_stream: list[Any] = []

    def streaming_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        stream = environ["wsgi.input"]
        captured_stream.append(stream)
        captured_chunks.append(stream.read(32))
        captured_chunks.append(stream.read(32))
        start_response("200 OK", [("Content-Type", "application/octet-stream")])
        return captured_chunks

    wrapped = LargeBodyBypass(streaming_app, threshold=64)
    req = Request.from_parts(
        "POST",
        "/upload",
        body=payload,
        headers=[("content-length", str(len(payload)))],
    )
    environ = req.wsgi_environ()
    status_holder: list[str] = []

    def start_response(status: str, headers: list[tuple[str, str]], exc_info: Any = None) -> Callable[[bytes], None]:
        del headers, exc_info
        status_holder.append(status)
        return lambda _b: None

    body_iter = wrapped(environ, start_response)
    assert status_holder == ["200 OK"]
    assert environ["vertebra.large_body"] is True
    assert len(captured_stream) == 1
    stream_obj = captured_stream[0]
    assert isinstance(stream_obj, WsgiInput)
    assert b"".join(body_iter) == payload[:64]
    assert stream_obj.read(32) == payload[64:96]


def test_wsgi_file_wrapper_uses_from_file_without_header_injection(tmp_path: Path) -> None:
    """Verify WsgiAdapter serves WsgiFileWrapper via Response.from_file without x-vertebra-sendfile headers."""
    asset = tmp_path / "payload.bin"
    expected = b"zero-copy-file-wrapper-payload"
    asset.write_bytes(expected)

    def file_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("200 OK", [("Content-Type", "application/octet-stream")])
        fh = asset.open("rb")
        wrapper = environ.get("wsgi.file_wrapper", resolve_wsgi_file_wrapper)
        return cast("Iterable[bytes]", wrapper(fh, 4096))

    adapter = WsgiAdapter(file_app)
    req = Request.from_parts("GET", "/download", request_id=42)
    resp = adapter.handle_request(req)
    assert resp.status == 200
    assert resp.body == expected
    assert resp.request_id == 42
    header_names = {name.lower() for name, _ in resp.headers}
    assert b"x-vertebra-sendfile" not in header_names


def test_wsgi_extensions_error_handler_catches_unhandled() -> None:
    def crashing_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        raise RuntimeError("boom")

    safe_app = wrap_with_error_handler(crashing_app, debug=True)
    adapter = WsgiAdapter(safe_app)
    resp = adapter.handle_request(Request.from_parts("GET", "/hello", request_id=7))
    assert resp.status == 500
    assert b"RuntimeError: boom" in resp.body


def test_wsgi_extensions_flask_wrapper() -> None:
    class FakeFlask:
        def wsgi_app(self, environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
            start_response("200 OK", [("Content-Type", "text/plain")])
            return [b"from flask"]

    wrapped = FlaskWsgiApp(FakeFlask())
    adapter = WsgiAdapter(wrapped)
    resp = adapter.handle_request(Request.from_parts("GET", "/hello", request_id=7))
    assert resp.status == 200
    assert resp.body == b"from flask"


def test_wsgi_mount_prefix_stripping() -> None:
    seen_env: dict[str, Any] = {}

    def sub_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        seen_env["SCRIPT_NAME"] = environ["SCRIPT_NAME"]
        seen_env["PATH_INFO"] = environ["PATH_INFO"]
        start_response("200 OK", [])
        return [b"ok"]

    adapter = WsgiAdapter(sub_app, mount_prefix="/legacy")
    resp = adapter.handle_request(Request.from_parts("GET", "/legacy/orders"))
    assert resp.status == 200
    assert seen_env["SCRIPT_NAME"] == "/legacy"
    assert seen_env["PATH_INFO"] == "/orders"


def test_wsgi_environ_combines_duplicate_headers_consistently() -> None:
    """Verify WsgiEnviron combines duplicate HTTP headers with ', ' both before and after key iteration."""
    req = Request.from_parts(
        "GET",
        "/items",
        headers=[
            ("accept", "text/html"),
            ("accept", "application/json"),
            ("x-custom", "first"),
            ("x-custom", "second"),
        ],
    )
    env = req.wsgi_environ()
    assert env["HTTP_ACCEPT"] == "text/html, application/json"
    assert env["HTTP_X_CUSTOM"] == "first, second"
    assert len(env) >= 2
    keys = list(env.keys())
    assert "HTTP_ACCEPT" in keys
    assert "HTTP_X_CUSTOM" in keys
    assert env["HTTP_ACCEPT"] == "text/html, application/json"
    assert env["HTTP_X_CUSTOM"] == "first, second"


def test_wsgi_errors_reflects_reassigned_stderr(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify wsgi.errors dynamically looks up sys.stderr on each access."""
    req = Request.from_parts("GET", "/log")
    env = req.wsgi_environ()
    buf = io.StringIO()
    monkeypatch.setattr(sys, "stderr", buf)
    errors_stream = cast("Any", env["wsgi.errors"])
    errors_stream.write("wsgi error line\n")
    assert buf.getvalue() == "wsgi error line\n"


def test_wsgi_spawn_batch_drives_multiple_requests_and_root_path() -> None:
    """Verify WsgiAdapter.spawn_batch drives single-chunk, multi-chunk, and write() apps with root_path."""
    init_transport()
    seen: list[tuple[str, str, bytes]] = []
    seen_lock = threading.Lock()
    all_seen = threading.Event()
    expected = [
        ("/legacy", "/single", b"abc"),
        ("/legacy", "/write", b"def"),
        ("/legacy", "/multi", b""),
    ]

    def batch_wsgi_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        script_name = environ["SCRIPT_NAME"]
        path_info = environ["PATH_INFO"]
        body = environ["wsgi.input"].read()
        with seen_lock:
            seen.append((script_name, path_info, body))
            if len(seen) == len(expected):
                all_seen.set()
        if path_info == "/write":
            writer = start_response("201 Created", [("X-Mode", "write")])
            writer(b"via-")
            writer(b"writer")
            return []
        if path_info == "/multi":
            start_response("200 OK", [("X-Mode", "multi")])
            return (chunk for chunk in [b"part1-", b"part2"])
        start_response("200 OK", [("Content-Type", "text/plain")])
        return [b"single-chunk"]

    requests = [
        Request.from_parts("POST", "/legacy/single", body=b"abc"),
        Request.from_parts("POST", "/legacy/write", body=b"def"),
        Request.from_parts("GET", "/legacy/multi"),
    ]
    adapter = WsgiAdapter(batch_wsgi_app, mount_prefix="/legacy")
    assert adapter.spawn_batch(requests) == len(expected)
    assert all_seen.wait(timeout=5.0)

    assert sorted(seen) == sorted(expected)


def test_native_wsgi_batch_resolves_each_mount_root() -> None:
    """Concurrent requests share server metadata and retain independent WSGI paths."""
    init_transport()
    seen: list[tuple[str, str]] = []
    lock = threading.Lock()
    complete = threading.Event()

    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> list[bytes]:
        with lock:
            seen.append((environ["SCRIPT_NAME"], environ["PATH_INFO"]))
            if len(seen) == 2:
                complete.set()
        start_response("200 OK", [])
        return [b"ok"]

    requests = [
        Request.from_parts("GET", "/tenants//42/api//a%20b/", request_id=722),
        Request.from_parts("GET", "/tenants/7//api", request_id=723),
    ]
    assert drive_wsgi_batch(app, requests, root_path="/tenants/{id:int}/api") == 2
    assert complete.wait(timeout=5)
    assert sorted(seen) == [("/tenants/42/api", "//a b/"), ("/tenants/7/api", "/")]


def test_wsgi_environ_request_and_scan_in_place_headers() -> None:
    """Verify WsgiEnviron.request() and scan-in-place HTTP_* header lookup without smuggling."""
    env = WsgiEnviron.from_parts(
        method="POST",
        path="/items",
        headers=[
            (b"Content-Type", b"application/json"),
            (b"X-Custom-Token", b"tok-1"),
            (b"X-Custom-Token", b"tok-2"),
            (b"X_Spoofed_Token", b"bad"),
        ],
        body=b'{"id": 7}',
    )
    assert "CONTENT_TYPE" in env
    assert env["CONTENT_TYPE"] == "application/json"
    assert "HTTP_X_CUSTOM_TOKEN" in env
    assert env["HTTP_X_CUSTOM_TOKEN"] == "tok-1, tok-2"
    assert "HTTP_X_SPOOFED_TOKEN" not in env
    req = env.request()
    assert req.method == "POST"
    assert req.path == "/items"
    assert req.decode_msgspec() == {"id": 7}


def test_wsgi_start_response_send_raw_response_in_batch() -> None:
    """Verify _WsgiStartResponse.send_raw_response writes status, raw headers, and body in a single call."""
    init_transport()
    seen_methods: list[bool] = []

    def raw_wsgi_app(environ: dict[str, Any], start_response: Any) -> Iterable[bytes]:
        del environ
        has_raw = hasattr(start_response, "send_raw_response")
        seen_methods.append(has_raw)
        return cast(
            "Iterable[bytes]",
            start_response.send_raw_response(
                201,
                [(b"content-type", b"application/json"), (b"x-wsgi-fast", b"1")],
                b'{"wsgi":true}',
            ),
        )

    adapter = WsgiAdapter(raw_wsgi_app)
    resp = adapter.handle_request(Request.from_parts("GET", "/raw", request_id=88))
    assert seen_methods == [True]
    assert resp.status == 201
    assert resp.body == b'{"wsgi":true}'
    assert (b"content-type", b"application/json") in resp.headers
    assert (b"x-wsgi-fast", b"1") in resp.headers


@pytest.mark.parametrize(
    ("method", "path", "request_id"),
    [("GET", "/wsgi-fail", 9301), ("POST", "/wsgi-fail/nested", 9302)],
)
def test_wsgi_spawn_batch_exception_logs_exc_info_and_request_context(
    caplog: pytest.LogCaptureFixture, method: str, path: str, request_id: int
) -> None:
    """Verify unhandled WSGI exceptions log a full exc_info tuple with method, path, and request_id.

    The record is emitted on a pool thread, so the test reads it from the handler that signals completion
    instead of from a handler further along the propagation chain.
    """
    init_transport()
    logged = threading.Event()
    captured: list[logging.LogRecord] = []

    class _SignalHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            captured.append(record)
            logged.set()

    def failing_wsgi_handler(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        raise KeyError("wsgi boom")

    server_logger = logging.getLogger("vertebra.server")
    signal_handler = _SignalHandler(level=logging.ERROR)
    server_logger.addHandler(signal_handler)
    try:
        with caplog.at_level(logging.ERROR, logger="vertebra.server"):
            adapter = WsgiAdapter(failing_wsgi_handler)
            assert adapter.spawn_batch([Request.from_parts(method, path, request_id=request_id)]) == 1
            assert logged.wait(timeout=5.0)
    finally:
        server_logger.removeHandler(signal_handler)

    records = [r for r in captured if r.name == "vertebra.server" and r.levelno == logging.ERROR]
    assert len(records) == 1
    record = records[0]
    assert isinstance(record.exc_info, tuple)
    assert record.exc_info[0] is KeyError
    assert record.exc_info[2] is not None
    rendered = "".join(traceback.format_exception(*record.exc_info))
    assert "failing_wsgi_handler" in rendered
    assert "wsgi boom" in rendered
    message = record.getMessage()
    assert f"{method} {path}" in message
    assert f"request_id={request_id}" in message
    extra = record.__dict__
    assert extra["protocol"] == "WSGI"
    assert extra["method"] == method
    assert extra["path"] == path
    assert extra["request_id"] == request_id


@pytest.mark.parametrize(
    ("request_path", "expected_script", "expected_path_info"),
    [
        ("/api", "/api", "/"),
        ("/api/orders", "/api", "/orders"),
        ("/apiv2", "", "/apiv2"),
        ("/apiv2/orders", "", "/apiv2/orders"),
    ],
)
def test_wsgi_mount_prefix_respects_segment_boundary(
    request_path: str,
    expected_script: str,
    expected_path_info: str,
) -> None:
    """WsgiAdapter only strips mount_prefix on exact match or '/' segment boundary."""
    seen: dict[str, str] = {}

    def sub_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        seen["SCRIPT_NAME"] = environ["SCRIPT_NAME"]
        seen["PATH_INFO"] = environ["PATH_INFO"]
        start_response("200 OK", [])
        return [b"ok"]

    adapter = WsgiAdapter(sub_app, mount_prefix="/api")
    resp = adapter.handle_request(Request.from_parts("GET", request_path))
    assert resp.status == 200
    assert seen["SCRIPT_NAME"] == expected_script
    assert seen["PATH_INFO"] == expected_path_info


def test_wrap_with_error_handler_streams_lazily_closes_and_recovers_before_first_byte(tmp_path: Path) -> None:
    """wrap_with_error_handler preserves lazy streaming, WsgiFileWrapper, close(), and pre-body 500 recovery."""
    yielded: list[bytes] = []
    closed_flags: list[bool] = []

    class _LazyIter:
        def __init__(self) -> None:
            self._items = iter([b"one", b"two"])

        def __iter__(self) -> Any:
            return self

        def __next__(self) -> bytes:
            chunk = next(self._items)
            yielded.append(chunk)
            return chunk

        def close(self) -> None:
            closed_flags.append(True)

    def streaming_app(_environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("200 OK", [("Content-Type", "text/plain")])
        return _LazyIter()

    wrapped_stream = wrap_with_error_handler(streaming_app)
    stream_iter = wrapped_stream({}, lambda _s, _h, _e=None: lambda _b: None)
    assert yielded == []
    it = iter(stream_iter)
    assert next(it) == b"one"
    assert yielded == [b"one"]
    cast("Any", stream_iter).close()
    assert closed_flags == [True]

    asset = tmp_path / "f.bin"
    asset.write_bytes(b"abc")

    def file_app(_environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("200 OK", [])
        return cast("Iterable[bytes]", resolve_wsgi_file_wrapper(asset.open("rb")))

    file_result = wrap_with_error_handler(file_app)({}, lambda _s, _h, _e=None: lambda _b: None)
    assert resolve_wsgi_file_wrapper(file_result) == str(asset)
    cast("Any", file_result).close()

    def empty_then_fail(_environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("200 OK", [])
        yield b""
        raise RuntimeError("pre-byte failure")

    adapter_recover = WsgiAdapter(wrap_with_error_handler(empty_then_fail, debug=False))
    recovered = adapter_recover.handle_request(Request.from_parts("GET", "/hello", request_id=7))
    assert recovered.status == 500
    assert recovered.body == b"Internal Server Error"

    def data_then_fail(_environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        start_response("200 OK", [])
        yield b"started"
        raise RuntimeError("mid-stream failure")

    adapter_reraise = WsgiAdapter(wrap_with_error_handler(data_then_fail, debug=False))
    with pytest.raises(RuntimeError, match="mid-stream failure"):
        adapter_reraise.handle_request(Request.from_parts("GET", "/hello", request_id=7))


@pytest.mark.parametrize("missing_key", ["HTTP_X_MISSING", "custom.missing"])
def test_wsgi_environ_missing_key_get_pop_setdefault(missing_key: str) -> None:
    """Verify get, pop, and setdefault handle missing header and extra keys cleanly."""
    env = WsgiEnviron.from_parts(method="GET", path="/items", headers=[(b"host", b"example.com")])

    assert env.get(missing_key) is None
    assert env.get(missing_key, "fallback") == "fallback"
    assert env.pop(missing_key, "fallback") == "fallback"
    with pytest.raises(KeyError, match=missing_key):
        env.pop(missing_key)

    assert env.setdefault(missing_key, "inserted") == "inserted"
    assert env[missing_key] == "inserted"
    assert env.setdefault(missing_key, "ignored") == "inserted"
    assert env.pop(missing_key) == "inserted"
    assert missing_key not in env


def test_wsgi_environ_deleted_static_key_and_reinsertion() -> None:
    """Verify deleting and re-inserting static WSGI keys avoids duplicates and preserves values."""
    env = WsgiEnviron.from_parts(method="GET", path="/orig")
    del env["PATH_INFO"]
    assert "PATH_INFO" not in env
    assert env.get("PATH_INFO") is None
    assert env.get("PATH_INFO", "fallback") == "fallback"
    assert env.pop("PATH_INFO", "fallback") == "fallback"
    with pytest.raises(KeyError, match="PATH_INFO"):
        env.pop("PATH_INFO")

    assert env.setdefault("PATH_INFO", "/restored") == "/restored"
    env["PATH_INFO"] = "/new"

    items = env.items()
    item_keys = [k for k, _ in items]
    assert item_keys.count("PATH_INFO") == 1
    assert env.copy()["PATH_INFO"] == "/new"


def test_wsgi_environ_single_pass_materialization_shadowing_and_non_canonical_extras() -> None:
    """Verify items, values, copy, and dict handle headers, body length, shadowing, deletions, and non-canonical extras."""
    env = WsgiEnviron.from_parts(
        method="POST",
        path="/upload",
        headers=[
            (b"host", b"example.com"),
            (b"x-foo", b"bar"),
            (b"x-trace", b"trace-1"),
            (b"content-type", b"application/json"),
        ],
        body=b"hello",
    )

    assert env["HTTP_HOST"] == "example.com"
    env["REQUEST_METHOD"] = "HEAD"
    env["HTTP_HOST"] = "override"
    del env["PATH_INFO"]
    env["PATH_INFO"] = "/new"
    del env["HTTP_X_TRACE"]
    del env["REMOTE_PORT"]
    env["HTTP_host"] = "custom-host"
    env["HTTP_X-FOO"] = "custom-hyphen"
    env["HTTP_CONTENT_TYPE"] = "custom-ct"
    env["HTTP_CONTENT_LENGTH"] = "custom-cl"
    env["custom.extra"] = "extra-val"

    keys = env.keys()
    items = env.items()
    values = env.values()
    copied = env.copy()
    as_dict = dict(env)

    item_keys = [k for k, _ in items]
    item_values = [v for _, v in items]
    assert len(item_keys) == len(set(item_keys))
    assert len(keys) == len(set(keys))
    assert len(env) == len(keys) == len(items) == len(values) == len(copied) == len(as_dict)
    assert dict(items) == copied == as_dict
    assert item_values == values

    assert copied["REQUEST_METHOD"] == "HEAD"
    assert copied["PATH_INFO"] == "/new"
    assert copied["CONTENT_TYPE"] == "application/json"
    assert copied["CONTENT_LENGTH"] == "5"
    assert copied["HTTP_HOST"] == "override"
    assert copied["HTTP_X_FOO"] == "bar"
    assert copied["HTTP_host"] == "custom-host"
    assert copied["HTTP_X-FOO"] == "custom-hyphen"
    assert copied["HTTP_CONTENT_TYPE"] == "custom-ct"
    assert copied["HTTP_CONTENT_LENGTH"] == "custom-cl"
    assert copied["custom.extra"] == "extra-val"
    assert "HTTP_X_TRACE" not in copied
    assert "REMOTE_PORT" not in copied


@pytest.mark.parametrize("method", ["PROPFIND", "PURGE", "TRACE"])
def test_wsgi_custom_method_round_trip(method: str) -> None:
    """Custom HTTP methods round-trip through WsgiEnviron and WsgiAdapter."""
    seen: list[str] = []

    def echo_method_app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        seen.append(environ["REQUEST_METHOD"])
        start_response("207 Multi-Status", [("Content-Type", "text/plain")])
        return [environ["REQUEST_METHOD"].encode("ascii")]

    env = WsgiEnviron.from_parts(method=method, path="/dav/root")
    assert env["REQUEST_METHOD"] == method

    adapter = WsgiAdapter(echo_method_app)
    resp = adapter.handle_request(Request.from_parts(method, "/dav/root", request_id=77))
    assert resp.status == 207
    assert bytes(resp.body) == method.encode("ascii")
    assert seen == [method]


@pytest.mark.parametrize(
    ("method", "path", "request_id"),
    [
        pytest.param("POST", "/pool/submit-error", 9301, id="post"),
        pytest.param("PUT", "/items/42", 9302, id="put"),
    ],
)
def test_wsgi_pool_submit_error_logs_request_context(
    method: str,
    path: str,
    request_id: int,
) -> None:
    """Verify WSGI pool response submission errors log protocol, method, path, request_id, and exc_info."""
    script = (
        "import json, logging\n"
        "from vertebra._vertebra import Request, drive_wsgi_batch, shutdown_wsgi_executor\n"
        "records = []\n"
        "class _Capture(logging.Handler):\n"
        "    def emit(self, record):\n"
        "        records.append({\n"
        "            'protocol': getattr(record, 'protocol', None),\n"
        "            'method': getattr(record, 'method', None),\n"
        "            'path': getattr(record, 'path', None),\n"
        "            'request_id': getattr(record, 'request_id', None),\n"
        "            'has_exc_info': record.exc_info is not None,\n"
        "            'exc_type': record.exc_info[0].__name__ if record.exc_info and record.exc_info[0] else None,\n"
        "            'message': record.getMessage(),\n"
        "        })\n"
        "logger = logging.getLogger('vertebra.server')\n"
        "logger.handlers = [_Capture()]\n"
        "logger.propagate = False\n"
        "logger.setLevel(logging.ERROR)\n"
        "def app(environ, start_response):\n"
        "    start_response('200 OK', [('Content-Type', 'text/plain')])\n"
        "    return [b'ok']\n"
        f"req = Request.from_parts({method!r}, {path!r}, request_id={request_id})\n"
        "drive_wsgi_batch(app, [req])\n"
        "shutdown_wsgi_executor()\n"
        "print(json.dumps(records))\n"
    )
    env = os.environ.copy()
    env["VERTEBRA_WSGI_MODE"] = "concurrent"
    env["VERTEBRA_WSGI_THREADS"] = "2"
    result = subprocess.run(
        [sys.executable, "-c", script],
        env=env,
        capture_output=True,
        text=True,
        check=True,
        timeout=15,
    )
    records = json.loads(result.stdout.strip())
    assert len(records) == 1
    entry = records[0]
    assert entry["protocol"] == "WSGI"
    assert entry["method"] == method
    assert entry["path"] == path
    assert entry["request_id"] == request_id
    assert entry["has_exc_info"] is True
    assert entry["exc_type"] == "RuntimeError"
    assert f"{method} {path}" in entry["message"]
    assert f"request_id={request_id}" in entry["message"]
