"""Offline contract tests for external benchmark submission packages."""

import ast
import asyncio
import hashlib
import importlib.util
import re
import sys
import tomllib
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import yaml

from vertebra.extensions.grpc import GrpcServiceRegistry, decode_lpm_frames, encode_lpm_frame
from vertebra.testing import SyncTestClient
from vertebra.utils.serializers import decode_json, encode_json_bytes

_REPO_ROOT = Path(__file__).resolve().parents[5]
_EXTERNAL_ROOT = _REPO_ROOT / "tools" / "benchmarks" / "external"
_HTTP_ARENA_ROOT = _EXTERNAL_ROOT / "http_arena"
_HTTP_ARENA_FRAMEWORKS = _HTTP_ARENA_ROOT / "frameworks"
_BENCHMARKER_ROOT = _EXTERNAL_ROOT / "the_benchmarker" / "python" / "vertebra"
_TECHEMPOWER_ROOT = _EXTERNAL_ROOT / "techempower" / "frameworks" / "Python" / "vertebra"

_EXTERNAL_PY_FILES: tuple[Path, ...] = tuple(sorted(_EXTERNAL_ROOT.rglob("*.py")))

_FORBIDDEN_HTTP_ARENA_META_KEYS: frozenset[str] = frozenset({"league", "name", "profiles"})
_REQUIRED_HTTP_ARENA_BASE_KEYS: frozenset[str] = frozenset(
    {
        "display_name",
        "language",
        "engine",
        "type",
        "description",
        "repo",
        "enabled",
        "spec",
        "maintainers",
        "tests",
    }
)
_VALID_HTTP_ARENA_PROFILES: frozenset[str] = frozenset(
    {
        "baseline",
        "limited-conn",
        "async",
        "latency-1m",
        "latency-10k",
        "json",
        "json-comp",
        "json-tls",
        "8gbit",
        "static-tls",
        "async-db",
        "fortunes",
        "baseline-h2",
        "static-h2",
        "baseline-h2c",
        "json-h2c",
        "baseline-h3",
        "static-h3",
        "echo-ws",
        "echo-ws-pipeline",
        "echo-ws-limited",
        "unary-grpc",
        "unary-grpc-tls",
    }
)

_FORTUNE_ROW_RE = re.compile(r"<tr><td>\d+</td>")


def _load_external_module(module_name: str, file_path: Path) -> ModuleType:
    """Load a standalone external benchmark module from disk without package imports."""
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _multipart_payload(
    boundary: str,
    parts: list[tuple[str, str | None, bytes, str]],
) -> bytes:
    """Build a raw RFC 7578 multipart/form-data payload preserving empty filenames."""
    chunks: list[bytes] = []
    boundary_bytes = boundary.encode("ascii")
    for field_name, filename, content, content_type in parts:
        chunks.append(b"--" + boundary_bytes + b"\r\n")
        if filename is None:
            disposition = f'form-data; name="{field_name}"'
        else:
            disposition = f'form-data; name="{field_name}"; filename="{filename}"'
        chunks.append(f"Content-Disposition: {disposition}\r\n".encode())
        chunks.append(f"Content-Type: {content_type}\r\n\r\n".encode())
        chunks.append(content)
        chunks.append(b"\r\n")
    chunks.append(b"--" + boundary_bytes + b"--\r\n")
    return b"".join(chunks)


async def _invoke_asgi_http(
    asgi_app: Callable[
        [dict[str, Any], Callable[[], Awaitable[dict[str, Any]]], Callable[[dict[str, Any]], Awaitable[None]]],
        Awaitable[None],
    ],
    method: str,
    path: str,
    *,
    query_string: bytes = b"",
    headers: list[tuple[bytes, bytes]] | None = None,
    body: bytes = b"",
) -> tuple[int, dict[bytes, bytes], bytes]:
    """Invoke a raw ASGI 3.0 HTTP application and return status, headers, and body."""
    sent: list[dict[str, Any]] = []
    delivered = False

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string,
        "headers": headers or [],
    }
    await asgi_app(scope, receive, send)
    start_msg = next(msg for msg in sent if msg["type"] == "http.response.start")
    resp_headers = {bytes(k).lower(): bytes(v) for k, v in start_msg.get("headers", [])}
    resp_body = b"".join(bytes(msg.get("body", b"")) for msg in sent if msg["type"] == "http.response.body")
    return int(start_msg["status"]), resp_headers, resp_body


async def _invoke_asgi_lifespan(
    asgi_app: Callable[
        [dict[str, Any], Callable[[], Awaitable[dict[str, Any]]], Callable[[dict[str, Any]], Awaitable[None]]],
        Awaitable[None],
    ],
) -> list[str]:
    """Exercise ASGI lifespan startup and shutdown against an application."""
    incoming = iter(
        [
            {"type": "lifespan.startup"},
            {"type": "lifespan.shutdown"},
        ]
    )
    sent_types: list[str] = []

    async def receive() -> dict[str, Any]:
        return next(incoming)

    async def send(message: dict[str, Any]) -> None:
        sent_types.append(str(message["type"]))

    await asgi_app({"type": "lifespan", "asgi": {"version": "3.0"}}, receive, send)
    return sent_types


async def _invoke_grpc_sum(
    registry: GrpcServiceRegistry,
    framed_request: bytes,
) -> tuple[int, bytes, dict[bytes, bytes]]:
    """Dispatch an LPM-framed unary gRPC call via ``GrpcServiceRegistry.handle_asgi``."""
    sent: list[dict[str, Any]] = []
    delivered = False

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": framed_request, "more_body": False}
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    scope: dict[str, Any] = {
        "type": "http",
        "http_version": "2",
        "method": "POST",
        "path": "/benchmark.BenchmarkService/GetSum",
        "headers": [(b"content-type", b"application/grpc")],
    }
    await registry.handle_asgi(scope, receive, send)
    start_msg = next(msg for msg in sent if msg["type"] == "http.response.start")
    body_bytes = b"".join(bytes(msg.get("body", b"")) for msg in sent if msg["type"] == "http.response.body")
    trailer_msg = next(msg for msg in sent if msg["type"] == "http.response.trailers")
    trailers = {bytes(k).lower(): bytes(v) for k, v in trailer_msg.get("headers", [])}
    return int(start_msg["status"]), body_bytes, trailers


class _FakeLauncherProcess:
    """Minimal subprocess.Popen stand-in returning immediately for launcher unit tests."""

    def __init__(self, *, exit_code: int = 0) -> None:
        self._exit_code = exit_code

    def poll(self) -> int:
        return self._exit_code

    def wait(self, timeout: float | None = None) -> int:
        _ = timeout
        return self._exit_code

    def terminate(self) -> None:
        return None

    def kill(self) -> None:
        return None


@pytest.fixture(scope="module")
def http_arena_vertebra_mod() -> ModuleType:
    """Load the flagship HttpArena Vertebra submission module once per module."""
    return _load_external_module(
        "ext_http_arena_vertebra_app",
        _HTTP_ARENA_FRAMEWORKS / "vertebra" / "app.py",
    )


@pytest.fixture(scope="module")
def http_arena_asgi_mod() -> ModuleType:
    """Load the HttpArena raw ASGI submission module once per module."""
    return _load_external_module(
        "ext_http_arena_vertebra_asgi_app",
        _HTTP_ARENA_FRAMEWORKS / "vertebra-asgi" / "app.py",
    )


@pytest.fixture(scope="module")
def http_arena_grpc_mod() -> ModuleType:
    """Load the HttpArena gRPC submission module once per module."""
    return _load_external_module(
        "ext_http_arena_vertebra_grpc_app",
        _HTTP_ARENA_FRAMEWORKS / "vertebra-grpc" / "app.py",
    )


@pytest.fixture(scope="module")
def benchmarker_server_mod() -> ModuleType:
    """Load The Benchmarker v2 server module once per module."""
    return _load_external_module("ext_the_benchmarker_server", _BENCHMARKER_ROOT / "server.py")


@pytest.fixture(scope="module")
def techempower_app_mod() -> ModuleType:
    """Load the TechEmpower app module once per module."""
    return _load_external_module("ext_techempower_app", _TECHEMPOWER_ROOT / "app.py")


@pytest.mark.parametrize(
    "py_path",
    _EXTERNAL_PY_FILES,
    ids=[path.relative_to(_EXTERNAL_ROOT).as_posix() for path in _EXTERNAL_PY_FILES],
)
def test_external_apps_have_no_tools_imports(py_path: Path) -> None:
    """AST-scan every external benchmark Python file and forbid ``tools.*`` or relative imports."""
    assert len(_EXTERNAL_PY_FILES) >= 8
    tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name != "tools"
                assert not alias.name.startswith("tools.")
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0
            if node.module is not None:
                assert node.module != "tools"
                assert not node.module.startswith("tools.")


@pytest.mark.parametrize(
    ("entry", "expected_type", "expected_extra_keys", "expected_mode", "expected_completeness"),
    [
        (
            "vertebra",
            "emerging",
            {"mode", "completeness"},
            "standard",
            {"routing": True, "middleware": True, "request": True, "response": True},
        ),
        ("vertebra-asgi", "engine", set(), None, None),
        ("vertebra-grpc", "emerging", {"mode"}, "standard", None),
    ],
)
def test_http_arena_meta_schemas(
    entry: str,
    expected_type: str,
    expected_extra_keys: set[str],
    expected_mode: str | None,
    expected_completeness: dict[str, bool] | None,
) -> None:
    """Verify HttpArena meta.json schemas and profile allow-lists for all three entries."""
    meta = decode_json((_HTTP_ARENA_FRAMEWORKS / entry / "meta.json").read_bytes())
    assert isinstance(meta, dict)
    assert not (_FORBIDDEN_HTTP_ARENA_META_KEYS & set(meta))
    assert _REQUIRED_HTTP_ARENA_BASE_KEYS.issubset(meta)
    assert set(meta) == _REQUIRED_HTTP_ARENA_BASE_KEYS | expected_extra_keys
    assert meta["type"] == expected_type
    assert meta.get("mode") == expected_mode
    assert meta.get("completeness") == expected_completeness

    tests_list = meta["tests"]
    assert isinstance(tests_list, list) and len(tests_list) > 0
    assert len(tests_list) == len(set(tests_list))
    assert set(tests_list).issubset(_VALID_HTTP_ARENA_PROFILES)


@pytest.mark.parametrize(
    ("entry", "expected_tokens"),
    [
        (
            "vertebra",
            (
                '"vertebra-core[cli,postgres]" jinja2',
                '"${SRC_DIR}/src/rs/vertebra-http"',
                '"${SRC_DIR}/src/rs/vertebra-postgres"',
                "EXPOSE 8080 8081 8082 8443",
            ),
        ),
        (
            "vertebra-asgi",
            (
                '"vertebra-core[cli]" asyncpg brotli',
                '"${SRC_DIR}/src/rs/vertebra-http"',
                "EXPOSE 8080 8081",
            ),
        ),
        (
            "vertebra-grpc",
            (
                '"vertebra-core[cli]"',
                '"${SRC_DIR}/src/rs/vertebra-http"',
                "EXPOSE 8080 8443",
            ),
        ),
    ],
)
def test_http_arena_dockerfiles_and_templates(entry: str, expected_tokens: tuple[str, ...]) -> None:
    """Verify HttpArena Dockerfiles support pypi/source installs and flagships include templates."""
    entry_dir = _HTTP_ARENA_FRAMEWORKS / entry
    dockerfile_text = (entry_dir / "Dockerfile").read_text(encoding="utf-8")
    assert "FROM scratch AS repo" in dockerfile_text
    assert "ARG INSTALL_SOURCE=pypi" in dockerfile_text
    assert "ARG VERTEBRA_SOURCE_URL=https://github.com/cofin/vertebra.git" in dockerfile_text
    assert 'ARG VERTEBRA_SOURCE_REF=""' in dockerfile_text
    assert "VERTEBRA_ACCESS_LOG=0" in dockerfile_text
    assert "cmake" in dockerfile_text
    assert "perl" in dockerfile_text
    assert "pypi)" in dockerfile_text
    assert "source)" in dockerfile_text
    assert "*)" in dockerfile_text
    assert 'git init "${SRC_DIR}"' in dockerfile_text
    assert 'git -C "${SRC_DIR}" fetch --depth 1 origin "${VERTEBRA_SOURCE_REF}"' in dockerfile_text
    assert 'git -C "${SRC_DIR}" checkout FETCH_HEAD' in dockerfile_text
    assert "--branch" not in dockerfile_text
    assert 'CMD ["python", "launcher.py"]' in dockerfile_text
    assert (entry_dir / ".dockerignore").is_file()
    for token in expected_tokens:
        assert token in dockerfile_text

    if entry == "vertebra":
        template_path = entry_dir / "templates" / "fortunes.html"
        assert template_path.is_file()
        assert "{% for item in fortunes %}" in template_path.read_text(encoding="utf-8")
        assert (_HTTP_ARENA_FRAMEWORKS / "vertebra" / "../../../../../..").resolve() == _REPO_ROOT


@pytest.mark.parametrize(
    ("env_overrides", "expected_pool_size", "expected_workers"),
    [
        ({"WORKERS": "3", "DATABASE_MAX_CONN": "128"}, "128", "3"),
        ({"WORKERS": "2"}, "256", "2"),
    ],
)
def test_http_arena_vertebra_launcher(
    env_overrides: dict[str, str],
    expected_pool_size: str,
    expected_workers: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify flagship HttpArena launcher sets VERTEBRA_BROKER_POOL_SIZE, workers, and TLS listeners."""
    launcher_mod = _load_external_module(
        "ext_http_arena_vertebra_launcher",
        _HTTP_ARENA_FRAMEWORKS / "vertebra" / "launcher.py",
    )
    cert_file = tmp_path / "server.crt"
    key_file = tmp_path / "server.key"
    cert_file.write_text("cert", encoding="utf-8")
    key_file.write_text("key", encoding="utf-8")

    for var in (
        "WORKERS",
        "VERTEBRA_WORKERS",
        "DATABASE_MAX_CONN",
        "VERTEBRA_BROKER_POOL_SIZE",
        "TLS_CERT_FILE",
        "TLS_CERT_PATH",
        "TLS_KEY_FILE",
        "TLS_KEY_PATH",
    ):
        monkeypatch.delenv(var, raising=False)
    for var, value in env_overrides.items():
        monkeypatch.setenv(var, value)
    monkeypatch.setenv("TLS_CERT_FILE", str(cert_file))
    monkeypatch.setenv("TLS_KEY_FILE", str(key_file))

    spawned: list[tuple[list[str], dict[str, str]]] = []

    def _fake_popen(cmd: list[str], *, cwd: Path, env: dict[str, str]) -> _FakeLauncherProcess:
        _ = cwd
        spawned.append((cmd, env))
        return _FakeLauncherProcess(exit_code=0)

    monkeypatch.setattr(launcher_mod.subprocess, "Popen", _fake_popen)
    monkeypatch.setattr(launcher_mod.signal, "signal", lambda *_args: None)

    exit_code = launcher_mod.main()
    assert exit_code == 1
    assert len(spawned) == 4
    ports = [cmd[cmd.index("--port") + 1] for cmd, _ in spawned]
    assert ports == ["8080", "8082", "8081", "8443"]
    assert all(cmd[cmd.index("--workers") + 1] == expected_workers for cmd, _ in spawned)
    assert all(env["VERTEBRA_BROKER_POOL_SIZE"] == expected_pool_size for _, env in spawned)
    assert spawned[1][1]["VERTEBRA_H2C"] == "1"
    assert spawned[3][1]["VERTEBRA_HTTP3"] == "1"
    assert "--tls-cert" in spawned[2][0] and str(cert_file) in spawned[2][0]
    assert "--tls-key" in spawned[3][0] and str(key_file) in spawned[3][0]


@pytest.mark.parametrize(
    ("entry", "worker_var", "cert_var", "key_var", "expected_workers", "expected_tls_port"),
    [
        ("vertebra-asgi", "WORKERS", "TLS_CERT_FILE", "TLS_KEY_FILE", "3", "8081"),
        ("vertebra-asgi", "VERTEBRA_WORKERS", "TLS_CERT_PATH", "TLS_KEY_PATH", "4", "8081"),
        ("vertebra-grpc", "WORKERS", "TLS_CERT_FILE", "TLS_KEY_FILE", "2", "8443"),
        ("vertebra-grpc", "VERTEBRA_WORKERS", "TLS_CERT_PATH", "TLS_KEY_PATH", "5", "8443"),
    ],
)
def test_http_arena_asgi_and_grpc_launchers(
    entry: str,
    worker_var: str,
    cert_var: str,
    key_var: str,
    expected_workers: str,
    expected_tls_port: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify ASGI and gRPC launchers honor WORKERS/TLS_*_FILE and VERTEBRA_WORKERS/TLS_*_PATH fallbacks."""
    launcher_mod = _load_external_module(
        f"ext_http_arena_{entry.replace('-', '_')}_launcher",
        _HTTP_ARENA_FRAMEWORKS / entry / "launcher.py",
    )
    cert_file = tmp_path / "server.crt"
    key_file = tmp_path / "server.key"
    cert_file.write_text("cert", encoding="utf-8")
    key_file.write_text("key", encoding="utf-8")

    for var in ("WORKERS", "VERTEBRA_WORKERS", "TLS_CERT_FILE", "TLS_CERT_PATH", "TLS_KEY_FILE", "TLS_KEY_PATH"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv(worker_var, expected_workers)
    monkeypatch.setenv(cert_var, str(cert_file))
    monkeypatch.setenv(key_var, str(key_file))

    spawned: list[tuple[list[str], dict[str, str]]] = []

    def _fake_popen(cmd: list[str], *, cwd: str, env: dict[str, str]) -> _FakeLauncherProcess:
        _ = cwd
        spawned.append((cmd, env))
        return _FakeLauncherProcess(exit_code=0)

    monkeypatch.setattr(launcher_mod.subprocess, "Popen", _fake_popen)
    monkeypatch.setattr(launcher_mod.signal, "signal", lambda *_args: None)

    assert launcher_mod.main() == 1
    assert len(spawned) == 2
    ports = [cmd[cmd.index("--port") + 1] for cmd, _ in spawned]
    assert ports == ["8080", expected_tls_port]
    assert all(cmd[cmd.index("--workers") + 1] == expected_workers for cmd, _ in spawned)
    assert "--tls-cert" in spawned[1][0] and str(cert_file) in spawned[1][0]
    assert "--tls-key" in spawned[1][0] and str(key_file) in spawned[1][0]


def test_http_arena_vertebra_baseline_and_delay(http_arena_vertebra_mod: ModuleType) -> None:
    """Verify flagship HttpArena /baseline11, /baseline2, /pipeline, and /delay routes."""
    app = http_arena_vertebra_mod.create_app(database_url="")
    with SyncTestClient(app) as client:
        baseline11_get = client.get("/baseline11?a=10&b=25")
        assert baseline11_get.status_code == 200
        assert baseline11_get.content == b"35"

        baseline11_post = client.post("/baseline11?a=10&b=25", content=b"7")
        assert baseline11_post.status_code == 200
        assert baseline11_post.content == b"42"

        assert client.get("/baseline11?a=nope").status_code == 400
        assert client.post("/baseline11", content=b"not-an-int").status_code == 400

        baseline2 = client.get("/baseline2?a=15&b=27")
        assert baseline2.status_code == 200
        assert baseline2.content == b"42"

        pipeline = client.get("/pipeline")
        assert pipeline.status_code == 200
        assert pipeline.content == b"ok"

        delay = client.get("/delay/0")
        assert delay.status_code == 200
        assert delay.content == b"0"

        assert client.get("/delay/-1").status_code == 400
        assert client.get("/json/-1").status_code == 400


def test_http_arena_vertebra_json_and_echo(http_arena_vertebra_mod: ModuleType) -> None:
    """Verify flagship HttpArena /json/{count}, POST /json, and POST /echo routes."""
    app = http_arena_vertebra_mod.create_app(database_url="")
    with SyncTestClient(app) as client:
        json_get = client.get("/json/5?m=3")
        assert json_get.status_code == 200
        catalog = json_get.json()
        assert catalog["count"] == 5
        assert len(catalog["items"]) == 5
        assert all(item["total"] == item["price"] * item["quantity"] * 3 for item in catalog["items"])

        json_post = client.post(
            "/json?k=1",
            content=encode_json_bytes({"items": [1, 2, 3, 4], "flag": True, "nested": [10, 20]}),
            headers={"content-type": "application/json"},
        )
        assert json_post.status_code == 200
        assert json_post.json() == {"items": [1, 4, 3, 2], "flag": True, "nested": [10, 20]}

        raw_bytes = bytes(range(256))
        echo_bytes = client.post("/echo", content=raw_bytes)
        assert echo_bytes.status_code == 200
        assert echo_bytes.content == raw_bytes
        assert echo_bytes.headers["content-type"].startswith("application/octet-stream")

        echo_empty = client.post("/echo", content=b"")
        assert echo_empty.status_code == 200
        assert echo_empty.content == b""


@pytest.mark.parametrize(
    ("payload", "expected_status"),
    [
        (b"", 400),
        (b"{bad", 400),
        (b"[1,]", 400),
        (b'{"x": NaN}', 400),
        (b'"' + b"a" * 1_048_577 + b'"', 413),
    ],
)
def test_http_arena_vertebra_post_json_negative_paths(
    http_arena_vertebra_mod: ModuleType,
    payload: bytes,
    expected_status: int,
) -> None:
    """Verify flagship HttpArena POST /json returns 400 on invalid JSON and 413 above 1 MiB."""
    app = http_arena_vertebra_mod.create_app(database_url="")
    with SyncTestClient(app) as client:
        resp = client.post("/json?k=1", content=payload, headers={"content-type": "application/json"})
        assert resp.status_code == expected_status


def test_http_arena_vertebra_async_db_and_fortunes(http_arena_vertebra_mod: ModuleType) -> None:
    """Verify flagship HttpArena /async-db and /fortunes offline fallback routes."""
    app = http_arena_vertebra_mod.create_app(database_url="")
    with SyncTestClient(app) as client:
        db_resp = client.get("/async-db?min=10&max=50&limit=5")
        assert db_resp.status_code == 200
        db_payload = db_resp.json()
        assert db_payload["count"] == len(db_payload["items"])
        assert 1 <= db_payload["count"] <= 5
        for db_item in db_payload["items"]:
            assert set(db_item) == {"id", "name", "category", "price", "quantity", "active", "tags", "rating"}
            assert set(db_item["rating"]) == {"score", "count"}
            assert 10 <= db_item["price"] <= 50

        empty_db = client.get("/async-db?min=500&max=100&limit=5")
        assert empty_db.status_code == 200
        assert empty_db.json() == {"items": [], "count": 0}

        fortunes = client.get("/fortunes")
        assert fortunes.status_code == 200
        assert fortunes.headers["content-type"].startswith("text/html")
        assert 18432 <= len(fortunes.content) <= 65536
        fortunes_html = fortunes.text
        assert len(_FORTUNE_ROW_RE.findall(fortunes_html)) == 201
        assert "Additional fortune added at request time." in fortunes_html
        assert "&lt;script&gt;" in fortunes_html
        assert "<script>" not in fortunes_html


def test_http_arena_asgi_lifespan_and_core_routes(http_arena_asgi_mod: ModuleType) -> None:
    """Exercise HttpArena vertebra-asgi lifespan and core HTTP/1.1 routes via ASGI 3.0."""
    asgi_app = http_arena_asgi_mod.create_app(database_url="")

    async def _run() -> None:
        lifespan_events = await _invoke_asgi_lifespan(asgi_app)
        assert lifespan_events == ["lifespan.startup.complete", "lifespan.shutdown.complete"]

        status, _, body = await _invoke_asgi_http(asgi_app, "GET", "/baseline11", query_string=b"a=4&b=6")
        assert status == 200
        assert body == b"10"

        status, _, body = await _invoke_asgi_http(asgi_app, "POST", "/baseline11", query_string=b"a=4", body=b"5")
        assert status == 200
        assert body == b"9"

        status, _, body = await _invoke_asgi_http(asgi_app, "GET", "/pipeline")
        assert status == 200
        assert body == b"ok"

        status, _, body = await _invoke_asgi_http(asgi_app, "GET", "/delay/0")
        assert status == 200
        assert body == b"0"

        status, _, body = await _invoke_asgi_http(asgi_app, "GET", "/json/3", query_string=b"m=2")
        assert status == 200
        catalog = decode_json(body)
        assert catalog["count"] == 3
        assert all(item["total"] == item["price"] * item["quantity"] * 2 for item in catalog["items"])

        status, _, body = await _invoke_asgi_http(
            asgi_app,
            "POST",
            "/json",
            query_string=b"k=1",
            body=encode_json_bytes([1, 2, 3]),
        )
        assert status == 200
        assert decode_json(body) == [1, 3, 2]

        status, headers, body = await _invoke_asgi_http(asgi_app, "POST", "/echo", body=b"\x00\x01\xff")
        assert status == 200
        assert headers[b"content-type"] == b"application/octet-stream"
        assert body == b"\x00\x01\xff"

        status, _, body = await _invoke_asgi_http(asgi_app, "POST", "/echo", body=b"")
        assert status == 200
        assert body == b""

    asyncio.run(_run())


def test_http_arena_asgi_async_db_and_fortunes(http_arena_asgi_mod: ModuleType) -> None:
    """Exercise HttpArena vertebra-asgi /async-db and /fortunes routes via ASGI 3.0."""
    asgi_app = http_arena_asgi_mod.create_app(database_url="")

    async def _run() -> None:
        status, _, body = await _invoke_asgi_http(asgi_app, "GET", "/async-db", query_string=b"min=1&max=100&limit=4")
        assert status == 200
        db_data = decode_json(body)
        assert db_data["count"] == len(db_data["items"])
        assert 1 <= db_data["count"] <= 4

        status, headers, body = await _invoke_asgi_http(asgi_app, "GET", "/fortunes")
        assert status == 200
        assert headers[b"content-type"].startswith(b"text/html")
        fortunes_html = body.decode("utf-8")
        assert len(_FORTUNE_ROW_RE.findall(fortunes_html)) == 201
        assert "&lt;script&gt;" in fortunes_html
        assert "<script>" not in fortunes_html

    asyncio.run(_run())


@pytest.mark.parametrize(
    ("method", "path", "query", "body", "expected_status"),
    [
        ("POST", "/json", b"k=1", b"{bad", 400),
        ("POST", "/json", b"k=1", b'"' + b"a" * 1_048_577 + b'"', 413),
        ("GET", "/delay/-1", b"", b"", 400),
        ("GET", "/delay/abc", b"", b"", 400),
        ("GET", "/delay/", b"", b"", 400),
        ("GET", "/json/-1", b"", b"", 400),
        ("GET", "/json/abc", b"", b"", 400),
        ("GET", "/json/", b"", b"", 400),
    ],
)
def test_http_arena_asgi_negative_paths(
    http_arena_asgi_mod: ModuleType,
    method: str,
    path: str,
    query: bytes,
    body: bytes,
    expected_status: int,
) -> None:
    """Verify HttpArena vertebra-asgi rejects negative parameters, invalid JSON, and > 1 MiB bodies."""
    asgi_app = http_arena_asgi_mod.create_app(database_url="")

    async def _run() -> None:
        status, _, _ = await _invoke_asgi_http(asgi_app, method, path, query_string=query, body=body)
        assert status == expected_status

    asyncio.run(_run())


@pytest.mark.parametrize(
    ("request_path", "expected_status", "expected_body"),
    [
        ("/static/hello.txt", 200, b"hello"),
        ("/static/../secret.txt", 404, b"Not Found"),
        ("/static/../../etc/passwd", 404, b"Not Found"),
        ("/static/hello.txt\x00.png", 404, b"Not Found"),
        ("/static/", 404, b"Not Found"),
    ],
)
def test_http_arena_asgi_static_traversal_and_nul_rejection(
    http_arena_asgi_mod: ModuleType,
    tmp_path: Path,
    request_path: str,
    expected_status: int,
    expected_body: bytes,
) -> None:
    """Verify HttpArena vertebra-asgi serves valid static assets and rejects path traversal or NUL bytes."""
    static_dir = tmp_path / "static"
    static_dir.mkdir()
    (static_dir / "hello.txt").write_bytes(b"hello")
    (tmp_path / "secret.txt").write_bytes(b"secret")
    asgi_app = http_arena_asgi_mod.create_app(static_dir=str(static_dir), database_url="")

    async def _run() -> None:
        sent: list[dict[str, Any]] = []

        async def receive() -> dict[str, Any]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message: dict[str, Any]) -> None:
            sent.append(message)

        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "path": request_path,
            "query_string": b"",
            "headers": [],
        }
        await asgi_app(scope, receive, send)
        start_msg = next(msg for msg in sent if msg["type"] == "http.response.start")
        body = b"".join(bytes(msg.get("body", b"")) for msg in sent if msg["type"] == "http.response.body")
        assert int(start_msg["status"]) == expected_status
        assert body == expected_body

    asyncio.run(_run())


def test_http_arena_grpc_exports(http_arena_grpc_mod: ModuleType) -> None:
    """Verify vertebra-grpc/app.py exports only the public gRPC service and protobuf symbols."""
    assert set(http_arena_grpc_mod.__all__) == {
        "GRPC_PACKAGE",
        "GRPC_SERVICE",
        "SumReply",
        "SumRequest",
        "app",
        "create_app",
        "create_registry",
        "registry",
    }
    assert isinstance(http_arena_grpc_mod.registry, GrpcServiceRegistry)
    for removed in (
        "grpc_registry",
        "encode_sum_request",
        "decode_sum_request",
        "encode_sum_reply",
        "decode_sum_reply",
    ):
        assert not hasattr(http_arena_grpc_mod, removed)


@pytest.mark.parametrize(
    ("a_val", "b_val", "expected_sum"),
    [
        (15, 27, 42),
        (-12, 5, -7),
        (-100, -250, -350),
        (0, 0, 0),
        (2_147_483_647, 1, -2_147_483_648),
    ],
)
def test_http_arena_grpc_get_sum(
    http_arena_grpc_mod: ModuleType,
    a_val: int,
    b_val: int,
    expected_sum: int,
) -> None:
    """Exercise HttpArena vertebra-grpc unary GetSum across positive, negative, and int32 overflow values."""
    registry: GrpcServiceRegistry = http_arena_grpc_mod.registry

    async def _run() -> None:
        req = http_arena_grpc_mod.SumRequest(a=a_val, b=b_val)
        framed = encode_lpm_frame(req.SerializeToString())
        status, body_bytes, trailers = await _invoke_grpc_sum(registry, framed)
        assert status == 200
        assert trailers[b"grpc-status"] == b"0"
        frames = decode_lpm_frames(body_bytes)
        assert len(frames) == 1
        reply = http_arena_grpc_mod.SumReply.FromString(frames[0])
        assert reply.result == expected_sum

    asyncio.run(_run())


@pytest.mark.parametrize(
    "bad_frame",
    [
        b"\x00\x00\x00",
        b"\x00\x00\x00\x05\x08\x01",
        encode_lpm_frame(b"\x80"),
        encode_lpm_frame(b"\x08\x80"),
        encode_lpm_frame(b"\x09\x01"),
    ],
)
def test_http_arena_grpc_truncated_or_invalid_frames(
    http_arena_grpc_mod: ModuleType,
    bad_frame: bytes,
) -> None:
    """Verify truncated LPM frames and malformed protobuf varints return non-zero grpc-status trailers."""
    registry: GrpcServiceRegistry = http_arena_grpc_mod.registry

    async def _run() -> None:
        status, _, trailers = await _invoke_grpc_sum(registry, bad_frame)
        assert status == 200
        assert trailers[b"grpc-status"] != b"0"

    asyncio.run(_run())


def test_the_benchmarker_v2_manifests() -> None:
    """Verify The Benchmarker v2 config.yaml and pyproject.toml metadata."""
    config_data = yaml.safe_load((_BENCHMARKER_ROOT / "config.yaml").read_text(encoding="utf-8"))
    assert isinstance(config_data, Mapping)
    assert config_data["specs"] == "v2"
    assert config_data["reviewers"] == ["cofin"]
    assert config_data["framework"]["github"] == "cofin/vertebra"
    assert "vertebra" in config_data["framework"]["engines"]
    engine_cmd = str(config_data["language"]["engines"]["vertebra"]["command"])
    assert "--port 3000" in engine_cmd
    assert "server:app" in engine_cmd

    pyproject_data = tomllib.loads((_BENCHMARKER_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    deps = pyproject_data["project"]["dependencies"]
    assert "vertebra-core[cli]>=0.12.0" in deps


def test_the_benchmarker_v2_user_and_root_routes(benchmarker_server_mod: ModuleType) -> None:
    """Verify The Benchmarker v2 root and /user routes and strict ID validation."""
    app = benchmarker_server_mod.create_app()
    with SyncTestClient(app) as client:
        root_resp = client.get("/")
        assert root_resp.status_code == 200
        assert root_resp.content == b""

        assert client.get("/user").status_code == 404
        user_ok = client.get("/user/12345678")
        assert user_ok.status_code == 200
        assert user_ok.json() == {"id": "12345678"}
        assert client.get("/user/%31%32%33%34%35%36%37%38").status_code == 200
        assert client.get("/user/1234567").status_code == 400
        assert client.get("/user/123456789").status_code == 400
        assert client.get("/user/abcdefgh").status_code == 400
        assert client.get("/user/%D9%A1%D9%A2%D9%A3%D9%A4%D9%A5%D9%A6%D9%A7%D9%A8").status_code == 400

        user_post = client.post("/user")
        assert user_post.status_code == 200
        assert user_post.content == b""


def test_the_benchmarker_v2_serialization_valid(benchmarker_server_mod: ModuleType) -> None:
    """Verify The Benchmarker v2 GET /serialization valid seed response."""
    app = benchmarker_server_mod.create_app()
    with SyncTestClient(app) as client:
        ser_ok = client.get("/serialization?seed=abcdefgh")
        assert ser_ok.status_code == 200
        ser_items = ser_ok.json()
        assert len(ser_items) == 100
        assert all(item == {"seed": "abcdefgh"} for item in ser_items)


@pytest.mark.parametrize(
    "bad_query",
    [
        "/serialization",
        "/serialization?seed=ABCDEFGH",
        "/serialization?seed=abcdefg",
        "/serialization?seed=abcdefg1",
        "/serialization?seed=abcdefgh&seed=ijklmnop",
        "/serialization?seed=abcdefgh&%73eed=ijklmnop",
    ],
)
def test_the_benchmarker_v2_serialization_invalid(benchmarker_server_mod: ModuleType, bad_query: str) -> None:
    """Verify The Benchmarker v2 GET /serialization rejects missing, malformed, or duplicate seeds."""
    app = benchmarker_server_mod.create_app()
    with SyncTestClient(app) as client:
        assert client.get(bad_query).status_code == 400


def test_the_benchmarker_v2_deserialization_valid_and_boundary_errors(benchmarker_server_mod: ModuleType) -> None:
    """Verify The Benchmarker v2 POST /deserialization media types, query checks, and valid payload."""
    app = benchmarker_server_mod.create_app()
    with SyncTestClient(app) as client:
        assert (
            client.post(
                "/deserialization",
                content=b"{not-json",
                headers={"content-type": "text/plain"},
            ).status_code
            == 415
        )
        assert client.post("/deserialization", content=b'{"items": []}').status_code == 415

        valid_items = [{"id": i if i % 2 == 0 else float(i)} for i in range(100)]
        assert (
            client.post(
                "/deserialization?extra=1",
                content=encode_json_bytes({"items": valid_items}),
                headers={"content-type": "application/json"},
            ).status_code
            == 400
        )

        deser_ok = client.post(
            "/deserialization",
            content=encode_json_bytes({"items": valid_items}),
            headers={"content-type": "application/problem+json; charset=utf-8"},
        )
        assert deser_ok.status_code == 200
        assert deser_ok.json() == {"count": 100, "checksum": 4950}

        assert (
            client.post(
                "/deserialization",
                content=encode_json_bytes({"items": [{"id": i} for i in range(99)]}),
                headers={"content-type": "application/json"},
            ).status_code
            == 400
        )


@pytest.mark.parametrize("bad_item", [True, False, 1.5, -1, 1_000_001, "1"])
def test_the_benchmarker_v2_deserialization_invalid_item(
    benchmarker_server_mod: ModuleType,
    bad_item: Any,
) -> None:
    """Verify The Benchmarker v2 POST /deserialization rejects non-integer or out-of-range item IDs."""
    app = benchmarker_server_mod.create_app()
    bad_items = [{"id": i} for i in range(99)] + [{"id": bad_item}]
    with SyncTestClient(app) as client:
        resp = client.post(
            "/deserialization",
            content=encode_json_bytes({"items": bad_items}),
            headers={"content-type": "application/json"},
        )
        assert resp.status_code == 400


def test_the_benchmarker_v2_upload_route(benchmarker_server_mod: ModuleType) -> None:
    """Verify The Benchmarker v2 POST /upload multipart parsing, SHA-256 digest, and validation."""
    app = benchmarker_server_mod.create_app()
    with SyncTestClient(app) as client:
        assert (
            client.post(
                "/upload",
                content=b"not-multipart",
                headers={"content-type": "application/json"},
            ).status_code
            == 415
        )
        assert (
            client.post(
                "/upload",
                content=b"--b\r\n",
                headers={"content-type": "multipart/form-data"},
            ).status_code
            == 400
        )

        boundary = "----VertebraBoundary"
        empty_body = _multipart_payload(boundary, [("file", "empty.bin", b"", "application/octet-stream")])
        empty_resp = client.post(
            "/upload",
            content=empty_body,
            headers={"content-type": f"multipart/form-data; boundary={boundary}"},
        )
        assert empty_resp.status_code == 200
        assert empty_resp.json() == {
            "first_byte": None,
            "last_byte": None,
            "checksum": hashlib.sha256(b"").hexdigest(),
        }

        binary_payload = bytes(range(256)) * 1024
        mixed_body = _multipart_payload(
            boundary,
            [
                ("file", "", b"ignored-empty-filename", "application/octet-stream"),
                ("file", "payload.bin", binary_payload, "application/octet-stream"),
            ],
        )
        binary_resp = client.post(
            "/upload",
            content=mixed_body,
            headers={"content-type": f"multipart/form-data; boundary={boundary}"},
        )
        assert binary_resp.status_code == 200
        assert binary_resp.json() == {
            "first_byte": 0,
            "last_byte": 255,
            "checksum": hashlib.sha256(binary_payload).hexdigest(),
        }

        dup_body = _multipart_payload(
            boundary,
            [
                ("file", "a.bin", b"a", "application/octet-stream"),
                ("file", "b.bin", b"b", "application/octet-stream"),
            ],
        )
        assert (
            client.post(
                "/upload",
                content=dup_body,
                headers={"content-type": f"multipart/form-data; boundary={boundary}"},
            ).status_code
            == 400
        )


@pytest.mark.parametrize(
    ("test_key", "dockerfile_name", "expected_tokens"),
    [
        (
            "default",
            "vertebra.dockerfile",
            (
                "VERTEBRA_BROKER_POOL_SIZE=40",
                "VERTEBRA_BROKER_MAX_OVERFLOW=0",
                "VTB_BENCH_DB_ADAPTER=native",
                "VTB_BENCH_BROKER_MODE=shm_broker",
            ),
        ),
        (
            "vertebra-ft",
            "vertebra-ft.dockerfile",
            (
                "ghcr.io/astral-sh/uv:debian-slim",
                "PYTHON_GIL=0",
                "VERTEBRA_STRICT_FREE_THREADING=1",
                "VTB_BENCH_BROKER_MODE=none",
            ),
        ),
        (
            "vertebra-sqlspec",
            "vertebra-sqlspec.dockerfile",
            (
                "VERTEBRA_BROKER_POOL_SIZE=40",
                "VERTEBRA_BROKER_MAX_OVERFLOW=0",
                "VTB_BENCH_DB_ADAPTER=sqlspec",
                "VTB_BENCH_BROKER_MODE=shm_broker",
                "sqlspec>=0.76.2",
            ),
        ),
    ],
)
def test_techempower_config_and_dockerfiles(
    test_key: str,
    dockerfile_name: str,
    expected_tokens: tuple[str, ...],
) -> None:
    """Verify local TFB benchmark_config.json entries and all three Dockerfiles."""
    config = decode_json((_TECHEMPOWER_ROOT / "benchmark_config.json").read_bytes())
    assert config["framework"] == "vertebra"
    tests_entries = config["tests"]
    assert isinstance(tests_entries, list)
    assert len(tests_entries) == 3

    keyed_configs = {next(iter(entry)): next(iter(entry.values())) for entry in tests_entries}
    assert list(keyed_configs) == ["default", "vertebra-ft", "vertebra-sqlspec"]

    cfg = keyed_configs[test_key]
    assert cfg["port"] == 8080
    assert cfg["approach"] == "Realistic"
    assert cfg["classification"] == "Micro"
    assert cfg["database"] == "Postgres"
    assert cfg["webserver"] == "None"
    assert cfg["json_url"] == "/json"
    assert cfg["plaintext_url"] == "/plaintext"
    assert cfg["db_url"] == "/db"
    assert cfg["query_url"] == "/queries?queries="
    assert cfg["fortune_url"] == "/fortunes"
    assert cfg["update_url"] == "/updates?queries="
    assert cfg["cached_query_url"] == "/cached-queries?count="

    df_text = (_TECHEMPOWER_ROOT / dockerfile_name).read_text(encoding="utf-8")
    assert "PGHOST=tfb-database" in df_text
    assert "VERTEBRA_SERVER_HEADER=vertebra" in df_text
    assert "VERTEBRA_H1_PIPELINE_FLUSH=1" in df_text
    assert "ARG INSTALL_SOURCE=pypi" in df_text
    assert 'ARG VERTEBRA_SOURCE_REF=""' in df_text
    assert "pypi)" in df_text
    assert "source)" in df_text
    assert "*)" in df_text
    assert (_TECHEMPOWER_ROOT / ".dockerignore").is_file()
    for token in expected_tokens:
        assert token in df_text


def test_techempower_readme_build_context() -> None:
    """Verify TechEmpower README.md documents the 7-level repo build context resolving to root."""
    readme_text = (_TECHEMPOWER_ROOT / "README.md").read_text(encoding="utf-8")
    assert "--build-context repo=../../../../../../.." in readme_text
    assert (_TECHEMPOWER_ROOT / "../../../../../../..").resolve() == _REPO_ROOT


def test_techempower_routes_core(techempower_app_mod: ModuleType) -> None:
    """Verify local TFB /json, /plaintext, /db, /fortunes, /updates, and /cached-queries offline."""
    app = techempower_app_mod.create_app(
        techempower_app_mod.TfbConfig(
            dsn="",
            db_adapter="native",
            broker_mode="none",
            strict_free_threading=False,
            server_header="vertebra",
        )
    )
    with SyncTestClient(app) as client:
        json_resp = client.get("/json")
        assert json_resp.status_code == 200
        assert json_resp.headers["server"] == "vertebra"
        assert json_resp.json() == {"message": "Hello, World!"}

        plaintext_resp = client.get("/plaintext")
        assert plaintext_resp.status_code == 200
        assert plaintext_resp.headers["server"] == "vertebra"
        assert plaintext_resp.headers["content-type"].startswith("text/plain")
        assert plaintext_resp.content == b"Hello, World!"

        db_resp = client.get("/db")
        assert db_resp.status_code == 200
        db_row = db_resp.json()
        assert 1 <= db_row["id"] <= 10_000
        assert 1 <= db_row["randomNumber"] <= 10_000

        fortunes_resp = client.get("/fortunes")
        assert fortunes_resp.status_code == 200
        assert fortunes_resp.headers["content-type"].startswith("text/html")
        fortunes_html = fortunes_resp.text
        assert len(_FORTUNE_ROW_RE.findall(fortunes_html)) == 13
        assert "Additional fortune added at request time." in fortunes_html
        assert "&lt;script&gt;" in fortunes_html
        assert "<script>" not in fortunes_html

        updates_resp = client.get("/updates?queries=4")
        assert updates_resp.status_code == 200
        updated_rows = updates_resp.json()
        assert len(updated_rows) == 4
        assert all(1 <= row["id"] <= 10_000 and 1 <= row["randomNumber"] <= 10_000 for row in updated_rows)

        cached_resp = client.get("/cached-queries?count=7")
        assert cached_resp.status_code == 200
        assert len(cached_resp.json()) == 7


@pytest.mark.parametrize(
    ("query_param", "expected_len"),
    [
        ("5", 5),
        ("0", 1),
        ("999", 500),
        ("abc", 1),
    ],
)
def test_techempower_queries_clamping(
    techempower_app_mod: ModuleType,
    query_param: str,
    expected_len: int,
) -> None:
    """Verify local TFB /queries clamps query count parameters to [1, 500]."""
    app = techempower_app_mod.create_app(
        techempower_app_mod.TfbConfig(
            dsn="",
            db_adapter="native",
            broker_mode="none",
            strict_free_threading=False,
            server_header="vertebra",
        )
    )
    with SyncTestClient(app) as client:
        q_resp = client.get(f"/queries?queries={query_param}")
        assert q_resp.status_code == 200
        rows = q_resp.json()
        assert isinstance(rows, list)
        assert len(rows) == expected_len


@pytest.mark.parametrize(
    ("env_overrides", "expected_shm_name", "expected_overflow", "expected_socket", "expected_secret"),
    [
        (
            {
                "VERTEBRA_BROKER_SHM_NAME": "/vtb_tfb_primary",
                "VERTEBRA_BROKER_SHM": "vtb_tfb_legacy",
                "VERTEBRA_BROKER_MAX_OVERFLOW": "3",
                "VERTEBRA_BROKER_SOCKET": "/tmp/tfb-broker.sock",
                "VERTEBRA_BROKER_SECRET": "test-token-placeholder",
            },
            "/vtb_tfb_primary",
            3,
            "/tmp/tfb-broker.sock",
            "test-token-placeholder",
        ),
        (
            {
                "VERTEBRA_BROKER_SHM": "vtb_tfb_fallback",
                "VERTEBRA_BROKER_MAX_OVERFLOW": "0",
            },
            "/vtb_tfb_fallback",
            0,
            None,
            None,
        ),
    ],
)
def test_techempower_resolve_async_broker_env_wiring(
    techempower_app_mod: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    env_overrides: dict[str, str],
    expected_shm_name: str,
    expected_overflow: int,
    expected_socket: str | None,
    expected_secret: str | None,
) -> None:
    """Verify TechEmpower _resolve_async_broker honors SHM_NAME/SHM fallback, socket, and secret env vars."""
    for var in (
        "VERTEBRA_BROKER_SHM_NAME",
        "VERTEBRA_BROKER_SHM",
        "VERTEBRA_BROKER_SHM_FD",
        "VERTEBRA_BROKER_MAX_OVERFLOW",
        "VERTEBRA_BROKER_SOCKET",
        "VERTEBRA_BROKER_SECRET",
    ):
        monkeypatch.delenv(var, raising=False)
    for var, value in env_overrides.items():
        monkeypatch.setenv(var, value)

    captured: list[Any] = []

    class _FakeTransport:
        def __init__(self, broker_cfg: Any = None, *, native: Any = None) -> None:
            captured.append((broker_cfg, native))

    monkeypatch.setattr(techempower_app_mod, "AsyncBrokerTransport", _FakeTransport)
    transport = techempower_app_mod._resolve_async_broker("shm_broker", pool_size=16)
    assert isinstance(transport, _FakeTransport)
    assert len(captured) == 1
    broker_cfg, native = captured[0]
    assert native is None
    assert broker_cfg.shm_name == expected_shm_name
    assert broker_cfg.role == "worker"
    assert broker_cfg.pool_size == 16
    assert broker_cfg.max_overflow == expected_overflow
    assert broker_cfg.socket_path == expected_socket
    assert broker_cfg.attach_secret == expected_secret


def test_techempower_sqlspec_positional_parameters(
    techempower_app_mod: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify TechEmpower SQLSpec adapter unpacks scalar positional parameters rather than tuples."""
    calls: list[tuple[str, str, tuple[Any, ...]]] = []

    class _FakeSession:
        async def __aenter__(self) -> "_FakeSession":
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

        async def select_one(self, sql: str, *params: Any) -> dict[str, int]:
            calls.append(("select_one", sql, params))
            row_id = params[0]
            assert isinstance(row_id, int)
            return {"id": row_id, "randomnumber": 42}

        async def execute(self, sql: str, *params: Any) -> None:
            calls.append(("execute", sql, params))
            new_value, row_id = params
            assert isinstance(new_value, int)
            assert isinstance(row_id, int)

        async def commit(self) -> None:
            calls.append(("commit", "", ()))

    class _FakeConfig:
        def provide_session(self) -> _FakeSession:
            return _FakeSession()

        async def close_pool(self) -> None:
            return None

    app = techempower_app_mod.create_app(
        techempower_app_mod.TfbConfig(
            dsn="postgresql://user:test-token-placeholder@127.0.0.1:5432/tfb",
            db_adapter="sqlspec",
            broker_mode="none",
            strict_free_threading=False,
            server_header="vertebra",
        )
    )

    async def _fake_ensure_sqlspec_config(_self: Any) -> _FakeConfig:
        return _FakeConfig()

    monkeypatch.setattr(techempower_app_mod._TfbRepository, "_ensure_sqlspec_config", _fake_ensure_sqlspec_config)

    with SyncTestClient(app) as client:
        assert client.get("/db").status_code == 200
        assert client.get("/queries?queries=2").status_code == 200
        assert client.get("/updates?queries=2").status_code == 200
        assert client.get("/cached-queries?count=2").status_code == 200

    select_calls = [item for item in calls if item[0] == "select_one"]
    execute_calls = [item for item in calls if item[0] == "execute"]
    assert len(select_calls) >= 6
    assert all(len(params) == 1 and isinstance(params[0], int) for _, _, params in select_calls)
    assert len(execute_calls) == 2
    assert all(len(params) == 2 and all(isinstance(v, int) for v in params) for _, _, params in execute_calls)
