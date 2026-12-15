"""Offline contract tests for external benchmark submission packages."""

import ast
import asyncio
import hashlib
import importlib.util
import json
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


def test_http_arena_manifests_dockerfiles_and_routes() -> None:
    """Verify HttpArena meta.json schemas, Dockerfiles, and flagship Vertebra routes offline."""
    entries = ("vertebra", "vertebra-asgi", "vertebra-grpc")
    metas: dict[str, dict[str, Any]] = {}
    for entry in entries:
        entry_dir = _HTTP_ARENA_FRAMEWORKS / entry
        meta = json.loads((entry_dir / "meta.json").read_text(encoding="utf-8"))
        assert isinstance(meta, dict)
        assert not (_FORBIDDEN_HTTP_ARENA_META_KEYS & set(meta))
        assert _REQUIRED_HTTP_ARENA_BASE_KEYS.issubset(meta)
        tests_list = meta["tests"]
        assert isinstance(tests_list, list) and len(tests_list) > 0
        assert len(tests_list) == len(set(tests_list))
        assert set(tests_list).issubset(_VALID_HTTP_ARENA_PROFILES)

        dockerfile_text = (entry_dir / "Dockerfile").read_text(encoding="utf-8")
        assert "ARG INSTALL_SOURCE=pypi" in dockerfile_text
        assert "pypi)" in dockerfile_text
        assert "source)" in dockerfile_text
        assert "*)" in dockerfile_text
        metas[entry] = meta

    assert set(metas["vertebra"]) == _REQUIRED_HTTP_ARENA_BASE_KEYS | {"mode", "completeness"}
    assert metas["vertebra"]["type"] == "emerging"
    assert metas["vertebra"]["mode"] == "standard"
    assert metas["vertebra"]["completeness"] == {
        "routing": True,
        "middleware": True,
        "request": True,
        "response": True,
    }

    assert set(metas["vertebra-asgi"]) == _REQUIRED_HTTP_ARENA_BASE_KEYS
    assert metas["vertebra-asgi"]["type"] == "engine"
    assert "mode" not in metas["vertebra-asgi"]
    assert "completeness" not in metas["vertebra-asgi"]

    assert set(metas["vertebra-grpc"]) == _REQUIRED_HTTP_ARENA_BASE_KEYS | {"mode"}
    assert metas["vertebra-grpc"]["type"] == "emerging"
    assert metas["vertebra-grpc"]["mode"] == "standard"
    assert "completeness" not in metas["vertebra-grpc"]

    vertebra_dir = _HTTP_ARENA_FRAMEWORKS / "vertebra"
    template_path = vertebra_dir / "templates" / "fortunes.html"
    assert template_path.is_file()
    assert "{% for item in fortunes %}" in template_path.read_text(encoding="utf-8")

    app_mod = _load_external_module("ext_http_arena_vertebra_app", vertebra_dir / "app.py")
    app = app_mod.create_app(database_url="")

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

        json_get = client.get("/json/5?m=3")
        assert json_get.status_code == 200
        catalog = json_get.json()
        assert catalog["count"] == 5
        assert len(catalog["items"]) == 5
        for item in catalog["items"]:
            assert item["total"] == item["price"] * item["quantity"] * 3

        json_post = client.post(
            "/json?k=1",
            content=encode_json_bytes({"items": [1, 2, 3, 4], "flag": True, "nested": [10, 20]}),
            headers={"content-type": "application/json"},
        )
        assert json_post.status_code == 200
        assert json_post.json() == {"items": [1, 4, 3, 2], "flag": True, "nested": [10, 20]}

        for bad_json in (b"", b"{bad", b"[1,]", b'{"x": NaN}'):
            bad_resp = client.post("/json?k=1", content=bad_json, headers={"content-type": "application/json"})
            assert bad_resp.status_code == 400

        raw_bytes = bytes(range(256))
        echo_bytes = client.post("/echo", content=raw_bytes)
        assert echo_bytes.status_code == 200
        assert echo_bytes.content == raw_bytes
        assert echo_bytes.headers["content-type"].startswith("application/octet-stream")

        echo_empty = client.post("/echo", content=b"")
        assert echo_empty.status_code == 200
        assert echo_empty.content == b""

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


def test_http_arena_asgi_and_grpc_entries() -> None:
    """Exercise HttpArena vertebra-asgi via ASGI 3.0 and vertebra-grpc via GrpcServiceRegistry."""
    asgi_mod = _load_external_module(
        "ext_http_arena_vertebra_asgi_app",
        _HTTP_ARENA_FRAMEWORKS / "vertebra-asgi" / "app.py",
    )
    asgi_app = asgi_mod.create_app(database_url="")

    async def _run_asgi_checks() -> None:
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
        for item in catalog["items"]:
            assert item["total"] == item["price"] * item["quantity"] * 2

        status, _, body = await _invoke_asgi_http(
            asgi_app,
            "POST",
            "/json",
            query_string=b"k=1",
            body=encode_json_bytes([1, 2, 3]),
        )
        assert status == 200
        assert decode_json(body) == [1, 3, 2]

        status, _, _ = await _invoke_asgi_http(asgi_app, "POST", "/json", query_string=b"k=1", body=b"{bad")
        assert status == 400

        status, headers, body = await _invoke_asgi_http(asgi_app, "POST", "/echo", body=b"\x00\x01\xff")
        assert status == 200
        assert headers[b"content-type"] == b"application/octet-stream"
        assert body == b"\x00\x01\xff"

        status, _, body = await _invoke_asgi_http(asgi_app, "POST", "/echo", body=b"")
        assert status == 200
        assert body == b""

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

    asyncio.run(_run_asgi_checks())

    grpc_mod = _load_external_module(
        "ext_http_arena_vertebra_grpc_app",
        _HTTP_ARENA_FRAMEWORKS / "vertebra-grpc" / "app.py",
    )
    registry: GrpcServiceRegistry = grpc_mod.registry

    async def _run_grpc_checks() -> None:
        cases = (
            (15, 27, 42),
            (-12, 5, -7),
            (-100, -250, -350),
            (0, 0, 0),
            (2_147_483_647, 1, -2_147_483_648),
        )
        for a_val, b_val, expected_sum in cases:
            req = grpc_mod.SumRequest(a=a_val, b=b_val)
            framed = encode_lpm_frame(req.SerializeToString())
            status, body_bytes, trailers = await _invoke_grpc_sum(registry, framed)
            assert status == 200
            assert trailers[b"grpc-status"] == b"0"
            frames = decode_lpm_frames(body_bytes)
            assert len(frames) == 1
            reply = grpc_mod.SumReply.FromString(frames[0])
            assert reply.result == expected_sum

    asyncio.run(_run_grpc_checks())


def test_the_benchmarker_v2_config_and_gherkin_contracts() -> None:
    """Verify The Benchmarker v2 manifests and all 6 .spec/v2 routes and edge cases."""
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
    assert any(str(dep).startswith("vertebra-core") for dep in deps)

    server_mod = _load_external_module("ext_the_benchmarker_server", _BENCHMARKER_ROOT / "server.py")
    app = server_mod.create_app()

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

        ser_ok = client.get("/serialization?seed=abcdefgh")
        assert ser_ok.status_code == 200
        ser_items = ser_ok.json()
        assert len(ser_items) == 100
        assert all(item == {"seed": "abcdefgh"} for item in ser_items)

        for bad_ser in (
            "/serialization",
            "/serialization?seed=ABCDEFGH",
            "/serialization?seed=abcdefg",
            "/serialization?seed=abcdefg1",
            "/serialization?seed=abcdefgh&seed=ijklmnop",
            "/serialization?seed=abcdefgh&%73eed=ijklmnop",
        ):
            assert client.get(bad_ser).status_code == 400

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

        for bad_item in (True, False, 1.5, -1, 1_000_001, "1"):
            bad_items = [{"id": i} for i in range(99)] + [{"id": bad_item}]
            assert (
                client.post(
                    "/deserialization",
                    content=encode_json_bytes({"items": bad_items}),
                    headers={"content-type": "application/json"},
                ).status_code
                == 400
            )
        assert (
            client.post(
                "/deserialization",
                content=encode_json_bytes({"items": [{"id": i} for i in range(99)]}),
                headers={"content-type": "application/json"},
            ).status_code
            == 400
        )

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


def test_techempower_config_dockerfiles_and_routes() -> None:
    """Verify local TFB benchmark_config.json, 3 Dockerfiles, and all 7 routes offline."""
    config = json.loads((_TECHEMPOWER_ROOT / "benchmark_config.json").read_text(encoding="utf-8"))
    assert config["framework"] == "vertebra"
    tests_entries = config["tests"]
    assert isinstance(tests_entries, list)
    assert len(tests_entries) == 3

    keyed_configs: dict[str, dict[str, Any]] = {}
    for entry in tests_entries:
        assert isinstance(entry, dict) and len(entry) == 1
        key, value = next(iter(entry.items()))
        keyed_configs[key] = value

    expected_dockerfiles = {
        "default": "vertebra.dockerfile",
        "vertebra-ft": "vertebra-ft.dockerfile",
        "vertebra-sqlspec": "vertebra-sqlspec.dockerfile",
    }
    assert list(keyed_configs) == list(expected_dockerfiles)

    expected_urls = {
        "json_url": "/json",
        "plaintext_url": "/plaintext",
        "db_url": "/db",
        "query_url": "/queries?queries=",
        "fortune_url": "/fortunes",
        "update_url": "/updates?queries=",
        "cached_query_url": "/cached-queries?count=",
    }
    for test_key, dockerfile_name in expected_dockerfiles.items():
        cfg = keyed_configs[test_key]
        assert cfg["port"] == 8080
        assert cfg["approach"] == "Realistic"
        assert cfg["classification"] == "Micro"
        assert cfg["database"] == "Postgres"
        assert cfg["webserver"] == "None"
        for url_key, expected_url in expected_urls.items():
            assert cfg[url_key] == expected_url

        df_text = (_TECHEMPOWER_ROOT / dockerfile_name).read_text(encoding="utf-8")
        assert "VERTEBRA_SERVER_HEADER=vertebra" in df_text
        assert "VERTEBRA_H1_PIPELINE_FLUSH=1" in df_text
        assert "ARG INSTALL_SOURCE=pypi" in df_text
        assert "pypi)" in df_text
        assert "source)" in df_text
        assert "*)" in df_text

    tfb_mod = _load_external_module("ext_techempower_app", _TECHEMPOWER_ROOT / "app.py")
    app = tfb_mod.create_app(
        tfb_mod.TfbConfig(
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

        for query_param, expected_len in (("5", 5), ("0", 1), ("999", 500), ("abc", 1)):
            q_resp = client.get(f"/queries?queries={query_param}")
            assert q_resp.status_code == 200
            rows = q_resp.json()
            assert isinstance(rows, list)
            assert len(rows) == expected_len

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
        for row in updated_rows:
            assert 1 <= row["id"] <= 10_000
            assert 1 <= row["randomNumber"] <= 10_000

        cached_resp = client.get("/cached-queries?count=7")
        assert cached_resp.status_code == 200
        assert len(cached_resp.json()) == 7
