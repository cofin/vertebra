"""Offline unit tests for framework baseline data benchmark apps."""

import asyncio
import importlib
import io
from collections.abc import Callable
from typing import Any

import pytest
from tools.benchmarks.apps import data_frameworks
from tools.benchmarks.apps._data_backend import (
    WORLD_ROW_COUNT,
    DataBackend,
    DataBackendConfig,
)
from tools.benchmarks.apps.data_frameworks import (
    SUPPORTED_FRAMEWORK_BASELINES,
    create_django_app,
    create_django_wsgi_app,
    create_fastapi_app,
    create_flask_app,
    create_litestar_app,
)

from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json

_FRAMEWORK_FACTORIES: dict[str, Callable[[DataBackend | None], Any]] = {
    "litestar": create_litestar_app,
    "fastapi": create_fastapi_app,
    "django": create_django_app,
    "django_wsgi": create_django_wsgi_app,
    "flask": create_flask_app,
}


async def _call_asgi(
    app: Any,
    method: str,
    path: str,
    *,
    query_string: bytes = b"",
    body: bytes = b"",
) -> tuple[int, bytes]:
    """Invoke an ASGI 3.0 HTTP application in-process and collect status and body."""
    headers: list[tuple[bytes, bytes]] = [(b"host", b"testserver")]
    if body:
        headers.append((b"content-length", str(len(body)).encode("ascii")))
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "root_path": "",
        "headers": headers,
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    sent_body = False
    response_done = asyncio.Event()
    status_code = 500
    chunks: list[bytes] = []

    async def receive() -> dict[str, Any]:
        nonlocal sent_body
        if not sent_body:
            sent_body = True
            return {"type": "http.request", "body": body, "more_body": False}
        await response_done.wait()
        return {"type": "http.disconnect"}

    async def send(message: dict[str, Any]) -> None:
        nonlocal status_code
        if message["type"] == "http.response.start":
            status_code = int(message["status"])
        elif message["type"] == "http.response.body":
            chunk = message.get("body", b"")
            if chunk:
                chunks.append(bytes(chunk))
            if not message.get("more_body", False):
                response_done.set()

    await app(scope, receive, send)
    return status_code, b"".join(chunks)


def _assert_standardized_responses(
    invoke: Callable[[str, str, bytes, bytes], tuple[int, bytes]],
) -> None:
    """Assert TechEmpower and object-storage routes via a framework-neutral invoker."""
    status, body = invoke("GET", "/json", b"", b"")
    assert status == 200
    assert body == b'{"message":"Hello, World!"}'

    status, body = invoke("GET", "/db", b"", b"")
    assert status == 200
    row = decode_json(body)
    assert isinstance(row, dict)
    assert 1 <= row["id"] <= WORLD_ROW_COUNT
    assert 1 <= row["randomNumber"] <= WORLD_ROW_COUNT

    status, body = invoke("GET", "/queries", b"queries=3", b"")
    assert status == 200
    rows = decode_json(body)
    assert isinstance(rows, list)
    assert len(rows) == 3

    status, body = invoke("GET", "/updates", b"queries=2", b"")
    assert status == 200
    updated = decode_json(body)
    assert isinstance(updated, list)
    assert len(updated) == 2

    status, body = invoke("GET", "/cached-queries", b"count=4", b"")
    assert status == 200
    cached = decode_json(body)
    assert isinstance(cached, list)
    assert len(cached) == 4

    status, _ = invoke("GET", "/object/missing-key", b"", b"")
    assert status == 404

    payload = b"framework-object-payload"
    status, body = invoke("PUT", "/object/k1", b"", payload)
    assert status == 200
    assert decode_json(body) == {"key": "k1", "size": len(payload)}

    status, body = invoke("GET", "/object/k1", b"", b"")
    assert status == 200
    assert body == payload

    status, body = invoke("GET", "/health", b"", b"")
    assert status == 200
    assert body == b"ok"


def test_module_imports_cleanly_without_optional_frameworks() -> None:
    """Verify data_frameworks imports cleanly and exposes all 5 baseline identifiers."""
    reloaded = importlib.reload(data_frameworks)
    assert reloaded.SUPPORTED_FRAMEWORK_BASELINES == (
        "litestar",
        "fastapi",
        "django",
        "django_wsgi",
        "flask",
    )
    assert SUPPORTED_FRAMEWORK_BASELINES == reloaded.SUPPORTED_FRAMEWORK_BASELINES
    for name in SUPPORTED_FRAMEWORK_BASELINES:
        assert callable(_FRAMEWORK_FACTORIES[name])


@pytest.mark.parametrize(
    ("framework", "expected_package", "expected_group"),
    [
        ("litestar", "litestar", "bench-comparators"),
        ("fastapi", "fastapi", "bench-comparators"),
        ("django", "django", "bench-comparators"),
        ("django_wsgi", "django", "bench-comparators"),
        ("flask", "flask", "bench-comparators"),
    ],
)
def test_missing_framework_raises_actionable_import_error(
    monkeypatch: pytest.MonkeyPatch,
    framework: str,
    expected_package: str,
    expected_group: str,
) -> None:
    """Verify each factory raises ImportError naming the package and uv group when absent."""
    monkeypatch.setattr(data_frameworks, "import_optional", lambda _name: None)
    factory = _FRAMEWORK_FACTORIES[framework]
    with pytest.raises(ImportError) as exc_info:
        factory(None)
    message = str(exc_info.value)
    assert expected_package in message
    assert f"uv sync --group {expected_group}" in message


@pytest.mark.parametrize("framework", SUPPORTED_FRAMEWORK_BASELINES)
def test_installed_framework_factories_serve_standardized_routes(framework: str) -> None:
    """Verify every installed framework factory serves standardized benchmark routes offline."""
    module_name = "django" if framework == "django_wsgi" else framework
    if import_optional(module_name) is None:
        pytest.skip(f"Optional framework {framework!r} is not installed in this environment")

    backend = DataBackend(DataBackendConfig(db_backend="memory", storage_backend="memory"))
    try:
        app = _FRAMEWORK_FACTORIES[framework](backend)
        if framework in {"litestar", "fastapi", "django"}:

            def _invoke_asgi(method: str, path: str, query: bytes, body: bytes) -> tuple[int, bytes]:
                return asyncio.run(_call_asgi(app, method, path, query_string=query, body=body))

            _assert_standardized_responses(_invoke_asgi)
        elif framework == "django_wsgi":

            def _invoke_django_wsgi(method: str, path: str, query: bytes, body: bytes) -> tuple[int, bytes]:
                captured_status = "500 Error"

                def _start_response(status: str, _headers: list[tuple[str, str]], _exc_info: Any = None) -> None:
                    nonlocal captured_status
                    captured_status = status

                environ = {
                    "REQUEST_METHOD": method,
                    "PATH_INFO": path,
                    "QUERY_STRING": query.decode("ascii"),
                    "SERVER_NAME": "127.0.0.1",
                    "SERVER_PORT": "8151",
                    "wsgi.version": (1, 0),
                    "wsgi.url_scheme": "http",
                    "wsgi.input": io.BytesIO(body),
                    "wsgi.errors": io.StringIO(),
                    "wsgi.multithread": False,
                    "wsgi.multiprocess": False,
                    "wsgi.run_once": False,
                    "CONTENT_LENGTH": str(len(body)),
                }
                chunks = list(app(environ, _start_response))
                return int(captured_status.split(" ", 1)[0]), b"".join(chunks)

            _assert_standardized_responses(_invoke_django_wsgi)
        elif framework == "flask":
            client = app.test_client()

            def _invoke_wsgi(method: str, path: str, query: bytes, body: bytes) -> tuple[int, bytes]:
                target = f"{path}?{query.decode('ascii')}" if query else path
                resp = client.open(target, method=method, data=body)
                return resp.status_code, resp.get_data()

            _assert_standardized_responses(_invoke_wsgi)
    finally:
        backend.close()


def test_lazy_module_app_attributes_resolve_and_reject_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PEP 562 lazy attributes delegate to framework factories and reject unknown names."""
    sentinel = object()
    monkeypatch.setitem(data_frameworks._LAZY_APP_FACTORIES, "litestar_app", lambda: sentinel)
    assert data_frameworks.litestar_app is sentinel
    with pytest.raises(AttributeError):
        _ = data_frameworks.nonexistent_app_attr


@pytest.mark.parametrize("framework", ["litestar", "fastapi", "django", "django_wsgi", "flask"])
def test_framework_baselines_call_encode_json_hello_dynamically(
    framework: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify framework baseline /json handlers invoke encode_json_hello() per request."""
    backend = DataBackend(DataBackendConfig(db_backend="memory", storage_backend="memory"))
    calls = 0

    def fake_encode_json_hello() -> bytes:
        nonlocal calls
        calls += 1
        return f'{{"message":"{framework}-{calls}"}}'.encode()

    monkeypatch.setattr(data_frameworks, "encode_json_hello", fake_encode_json_hello)
    try:
        app = _FRAMEWORK_FACTORIES[framework](backend)
        if framework in {"litestar", "fastapi", "django"}:
            status1, body1 = asyncio.run(_call_asgi(app, "GET", "/json"))
            status2, body2 = asyncio.run(_call_asgi(app, "GET", "/json"))
        elif framework == "django_wsgi":

            def _call_django_wsgi() -> tuple[int, bytes]:
                captured_status = "500 Error"

                def _start_response(status: str, _headers: list[tuple[str, str]], _exc_info: Any = None) -> None:
                    nonlocal captured_status
                    captured_status = status

                environ = {
                    "REQUEST_METHOD": "GET",
                    "PATH_INFO": "/json",
                    "QUERY_STRING": "",
                    "SERVER_NAME": "127.0.0.1",
                    "SERVER_PORT": "8151",
                    "wsgi.version": (1, 0),
                    "wsgi.url_scheme": "http",
                    "wsgi.input": io.BytesIO(b""),
                    "wsgi.errors": io.StringIO(),
                    "wsgi.multithread": False,
                    "wsgi.multiprocess": False,
                    "wsgi.run_once": False,
                    "CONTENT_LENGTH": "0",
                }
                chunks = list(app(environ, _start_response))
                return int(captured_status.split(" ", 1)[0]), b"".join(chunks)

            status1, body1 = _call_django_wsgi()
            status2, body2 = _call_django_wsgi()
        else:
            client = app.test_client()
            resp1 = client.open("/json", method="GET")
            resp2 = client.open("/json", method="GET")
            status1, body1 = resp1.status_code, resp1.get_data()
            status2, body2 = resp2.status_code, resp2.get_data()

        assert status1 == 200
        assert status2 == 200
        assert calls == 2
        assert body1 == f'{{"message":"{framework}-1"}}'.encode()
        assert body2 == f'{{"message":"{framework}-2"}}'.encode()
    finally:
        backend.close()
