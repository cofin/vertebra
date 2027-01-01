"""Unit tests for native Vertebra middleware chains, offload configs, RequestLoggingConfig, and SyncTestClient parity."""

import gzip
import logging
import threading
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any, cast

import pytest

import vertebra
import vertebra.framework as framework_mod
import vertebra.framework.middleware as middleware_mod
import vertebra.telemetry.logger as logger_mod
from vertebra import Controller, HTTPException, Router, Vertebra, get, post
from vertebra._testing import TestResponseSink as NativeSink
from vertebra._vertebra import STREAM_FLAG_FINAL, Request, Response
from vertebra.framework.frontend.static import StaticFilesConfig, StaticFilesPlugin
from vertebra.framework.middleware import (
    AllowedHostsConfig,
    CompressionConfig,
    CORSConfig,
    CORSMiddleware,
    MiddlewareProtocol,
    NextHandler,
    ProxyHeadersConfig,
    build_builtin_middlewares,
    compile_middleware_chain,
)
from vertebra.framework.middleware import builtin as _builtin
from vertebra.framework.telemetry import TelemetryConfig, TelemetryPlugin
from vertebra.server import responses
from vertebra.server.dispatch.batch import compile_worker_middleware_pipeline, dispatch_batch, partition_batch
from vertebra.server.dispatch.handlers import compile_handler_spec, compile_handler_table
from vertebra.server.loops import EventLoopPool
from vertebra.server.worker import Worker, resolve_app_middlewares
from vertebra.supervisor.integration import extract_offload_config_json
from vertebra.telemetry import TraceContext
from vertebra.telemetry.logger import RequestLoggingConfig
from vertebra.testing import AsyncTestClient, SyncTestClient
from vertebra.utils.serializers import decode_json


def test_top_level_and_submodule_exports() -> None:
    """Verify middleware configs, protocol, compiler, and RequestLoggingConfig resolve from their owning modules."""
    assert framework_mod.CORSConfig is CORSConfig
    assert framework_mod.CompressionConfig is CompressionConfig
    assert framework_mod.ProxyHeadersConfig is ProxyHeadersConfig
    assert framework_mod.AllowedHostsConfig is AllowedHostsConfig
    assert middleware_mod.MiddlewareProtocol is MiddlewareProtocol
    assert middleware_mod.compile_middleware_chain is compile_middleware_chain
    assert logger_mod.RequestLoggingConfig is RequestLoggingConfig
    for removed in (
        "CORSConfig",
        "CompressionConfig",
        "ProxyHeadersConfig",
        "AllowedHostsConfig",
        "RequestLoggingConfig",
        "MiddlewareProtocol",
        "compile_middleware_chain",
    ):
        assert not hasattr(vertebra, removed)


def test_middleware_outer_to_inner_ordering_across_layers() -> None:
    """Verify app -> router -> controller -> route middleware runs strictly outer-to-inner."""
    events: list[str] = []

    def _make_recorder(label: str) -> Any:
        async def _mw(request: Request, call_next: NextHandler) -> Response:
            events.append(f"{label}:before")
            response = await call_next(request)
            response.append_header("x-order", label)
            events.append(f"{label}:after")
            return response

        return _mw

    class ItemController(Controller):
        path = "/items"
        middleware = (_make_recorder("controller"),)

        @get("/{item_id:int}", middleware=[_make_recorder("route")])
        def get_item(self, item_id: int) -> dict[str, int]:
            events.append("handler")
            return {"id": item_id}

    router = Router(
        "/api",
        route_handlers=[ItemController],
        middleware=[_make_recorder("router")],
    )
    app = Vertebra(
        route_handlers=[router],
        middleware=[_make_recorder("app_outer"), _make_recorder("app_inner")],
    )

    with SyncTestClient(app) as client:
        resp = client.get("/api/items/42")

    assert resp.status_code == 200
    assert resp.json() == {"id": 42}
    assert events == [
        "app_outer:before",
        "app_inner:before",
        "router:before",
        "controller:before",
        "route:before",
        "handler",
        "route:after",
        "controller:after",
        "router:after",
        "app_inner:after",
        "app_outer:after",
    ]
    assert resp.get_headers("x-order") == ["route", "controller", "router", "app_inner", "app_outer"]


def test_sync_short_circuit_and_protocol_middleware() -> None:
    """Verify sync short-circuiting middleware and MiddlewareProtocol objects work uniformly."""
    handler_called = False

    class HeaderTagMiddleware:
        def __init__(self, header_name: str, header_value: str) -> None:
            self._name = header_name
            self._value = header_value

        async def __call__(self, request: Request, call_next: NextHandler) -> Response:
            response = await call_next(request)
            response.append_header(self._name, self._value)
            return response

    def block_without_token(request: Request, call_next: NextHandler) -> Response | Any:
        if request.headers.get("x-token") != "secret":
            return Response(401, b"unauthorized", [("content-type", "text/plain")], request.request_id)
        return call_next(request)

    tagger = HeaderTagMiddleware("x-mw", "tagged")
    assert isinstance(tagger, MiddlewareProtocol)

    @get("/protected")
    def protected() -> dict[str, bool]:
        nonlocal handler_called
        handler_called = True
        return {"ok": True}

    app = Vertebra(route_handlers=[protected], middleware=[tagger, block_without_token])

    with SyncTestClient(app) as client:
        denied = client.get("/protected")
        assert denied.status_code == 401
        assert denied.text == "unauthorized"
        assert denied.headers["x-mw"] == "tagged"
        assert handler_called is False

        allowed = client.get("/protected", headers={"x-token": "secret"})
        assert allowed.status_code == 200
        assert allowed.json() == {"ok": True}
        assert allowed.headers["x-mw"] == "tagged"
        assert handler_called is True


def test_middleware_modifies_404_405_and_error_responses() -> None:
    """Verify app and route middleware inspect and mutate headers on 404, 405, HTTPException, and 500."""
    seen_statuses: list[int] = []

    async def app_mw(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        seen_statuses.append(response.status)
        response.append_header("x-app-seen", str(response.status))
        return response

    async def route_mw(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-route-seen", str(response.status))
        return response

    @get("/only-get", middleware=[route_mw])
    def only_get() -> str:
        return "ok"

    @get("/http-err", middleware=[route_mw])
    def http_err() -> str:
        raise HTTPException(status_code=418, detail="teapot")

    @get("/boom", middleware=[route_mw])
    def boom() -> str:
        msg = "boom"
        raise RuntimeError(msg)

    app = Vertebra(route_handlers=[only_get, http_err, boom], middleware=[app_mw])

    with SyncTestClient(app) as client:
        r404 = client.get("/missing")
        assert r404.status_code == 404
        assert r404.headers["x-app-seen"] == "404"

        r405 = client.post("/only-get")
        assert r405.status_code == 405
        assert r405.headers["x-app-seen"] == "405"
        assert "GET" in r405.headers["allow"]

        r418 = client.get("/http-err")
        assert r418.status_code == 418
        assert r418.headers["x-route-seen"] == "418"
        assert r418.headers["x-app-seen"] == "418"

        r500 = client.get("/boom")
        assert r500.status_code == 500
        assert r500.headers["x-route-seen"] == "500"
        assert r500.headers["x-app-seen"] == "500"

    assert seen_statuses == [404, 405, 418, 500]

    with SyncTestClient(app, raise_server_exceptions=True) as strict_client, pytest.raises(RuntimeError, match="boom"):
        strict_client.get("/boom")


def test_zero_overhead_fast_path_when_middleware_unused() -> None:
    """Verify empty middleware produces zero wrapper closures and preserves sync/native fast paths."""

    async def endpoint(request: Request) -> Response:
        return Response(200, b"ok", None, request.request_id)

    assert compile_middleware_chain((), endpoint) is endpoint

    @get("/fast")
    def fast_sync() -> str:
        return "fast"

    app = Vertebra(route_handlers=[fast_sync])
    handler_fn = next(iter(app._handlers.values()))
    spec = compile_handler_spec(handler_fn)
    assert spec.is_async is False
    assert resolve_app_middlewares(app) == ()

    client = SyncTestClient(app, run_lifespan=False)
    assert client._app_middleware_pipeline is None
    assert client.get("/fast").text == "fast"


def test_cors_config_validation_preflight_and_response_headers() -> None:
    """Verify CORSConfig fails closed on wildcard+credentials and handles preflight and CORS responses."""
    with pytest.raises(ValueError, match="allow_credentials"):
        CORSConfig(allow_origins=("*",), allow_credentials=True)

    with pytest.raises(ValueError, match="max_age"):
        CORSConfig(max_age=-1)

    @get("/data")
    def data() -> dict[str, str]:
        return {"hello": "cors"}

    app = Vertebra(
        route_handlers=[data],
        cors_config=CORSConfig(
            allow_origins=("https://app.example.com",),
            allow_methods=("GET", "POST"),
            allow_headers=("Authorization", "X-Custom"),
            allow_credentials=True,
            expose_headers=("X-Request-Id",),
            max_age=300,
        ),
    )

    with SyncTestClient(app) as client:
        preflight = client.options(
            "/data",
            headers={
                "Origin": "https://app.example.com",
                "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "Authorization, X-Custom",
            },
        )
        assert preflight.status_code == 204
        assert preflight.headers["access-control-allow-origin"] == "https://app.example.com"
        assert preflight.headers["access-control-allow-credentials"] == "true"
        assert preflight.headers["access-control-allow-methods"] == "GET, POST"
        assert preflight.headers["access-control-allow-headers"] == "Authorization, X-Custom"
        assert preflight.headers["access-control-max-age"] == "300"
        assert "Origin" in preflight.headers["vary"]

        denied_origin = client.options(
            "/data",
            headers={
                "Origin": "https://evil.example.com",
                "Access-Control-Request-Method": "GET",
            },
        )
        assert denied_origin.status_code == 403

        denied_method = client.options(
            "/data",
            headers={
                "Origin": "https://app.example.com",
                "Access-Control-Request-Method": "DELETE",
            },
        )
        assert denied_method.status_code == 400

        actual = client.get("/data", headers={"Origin": "https://app.example.com"})
        assert actual.status_code == 200
        assert actual.headers["access-control-allow-origin"] == "https://app.example.com"
        assert actual.headers["access-control-allow-credentials"] == "true"
        assert actual.headers["access-control-expose-headers"] == "X-Request-Id"
        assert "Origin" in actual.headers["vary"]


def test_compression_config_gzip_threshold_vary_and_exclusions() -> None:
    """Verify CompressionConfig compresses eligible payloads, respects minimum_size, and weakens strong ETags."""

    @get("/large")
    def large() -> Response:
        payload = ('{"message":"' + ("vertebra" * 100) + '"}').encode("utf-8")
        return Response(200, payload, [("content-type", "application/json"), ("etag", '"abc123"')])

    @get("/small")
    def small() -> dict[str, str]:
        return {"ok": "tiny"}

    @get("/raw")
    def excluded_path() -> dict[str, str]:
        return {"blob": "x" * 1000}

    app = Vertebra(
        route_handlers=[large, small, excluded_path],
        compression_config=CompressionConfig(
            backend="gzip",
            minimum_size=128,
            gzip_compression_level=6,
            exclude_paths=("/raw",),
        ),
    )

    with SyncTestClient(app) as client:
        compressed = client.get("/large", headers={"Accept-Encoding": "gzip"})
        assert compressed.status_code == 200
        assert compressed.headers["content-encoding"] == "gzip"
        assert "Accept-Encoding" in compressed.headers["vary"]
        assert compressed.headers["etag"] == 'W/"abc123"'
        assert decode_json(gzip.decompress(compressed.content))["message"] == "vertebra" * 100

        rejected = client.get("/large", headers={"Accept-Encoding": "gzip;q=0"})
        assert rejected.status_code == 200
        assert "content-encoding" not in rejected.headers
        assert "Accept-Encoding" in rejected.headers["vary"]

        tiny = client.get("/small", headers={"Accept-Encoding": "gzip"})
        assert tiny.status_code == 200
        assert "content-encoding" not in tiny.headers

        skipped = client.get("/raw", headers={"Accept-Encoding": "gzip"})
        assert skipped.status_code == 200
        assert "content-encoding" not in skipped.headers


def test_proxy_headers_trusted_vs_untrusted_and_hop_walk() -> None:
    """Verify ProxyHeadersConfig walks XFF/Forwarded right-to-left for trusted peers and strips untrusted headers."""

    @get("/whoami")
    def whoami(request: Request) -> dict[str, Any]:
        return {
            "client": list(request.client) if request.client else None,
            "scheme": request.scheme,
            "host": request.host,
            "xff": request.headers.get("x-forwarded-for"),
            "xfcc": request.headers.get("x-forwarded-client-cert"),
            "proxy_client": list(request.state["proxy_client"]) if "proxy_client" in request.state else None,
            "proxy_scheme": request.state.get("proxy_scheme"),
            "proxy_host": request.state.get("proxy_host"),
        }

    app = Vertebra(
        route_handlers=[whoami],
        proxy_headers_config=ProxyHeadersConfig(
            trusted_hosts=("10.0.0.0/8", "127.0.0.1"),
            trusted_proxy_hops=2,
            strip_untrusted=True,
        ),
    )

    with SyncTestClient(app, client=("10.0.0.5", 44321)) as client:
        trusted_resp = client.get(
            "/whoami",
            headers={
                "X-Forwarded-For": "198.51.100.7, 203.0.113.9, 10.0.0.2",
                "X-Forwarded-Proto": "https, http",
                "X-Forwarded-Host": "public.example.com, internal.local",
            },
        )
        assert trusted_resp.status_code == 200
        body = trusted_resp.json()
        assert body["client"] == ["203.0.113.9", 0]
        assert body["scheme"] == "https"
        assert body["host"] == "public.example.com"
        assert body["proxy_client"] == ["203.0.113.9", 0]
        assert body["proxy_scheme"] == "https"
        assert body["proxy_host"] == "public.example.com"

        rfc7239 = client.get(
            "/whoami",
            headers={
                "Forwarded": 'for=203.0.113.44;proto=https;host="api.example.com", for=10.0.0.3;proto=http;host="edge.local"',
            },
        )
        assert rfc7239.status_code == 200
        rfc_body = rfc7239.json()
        assert rfc_body["client"] == ["203.0.113.44", 0]
        assert rfc_body["scheme"] == "https"
        assert rfc_body["host"] == "api.example.com"

        untrusted_resp = client.get(
            "/whoami",
            client=("198.51.100.99", 55555),
            headers={
                "X-Forwarded-For": "203.0.113.1",
                "X-Forwarded-Proto": "https",
                "X-Forwarded-Host": "spoofed.example.com",
                "X-Forwarded-Client-Cert": "Hash=abc",
            },
        )
        assert untrusted_resp.status_code == 200
        untrusted_body = untrusted_resp.json()
        assert untrusted_body["client"] == ["198.51.100.99", 55555]
        assert untrusted_body["scheme"] == "http"
        assert untrusted_body["host"] == "testserver"
        assert untrusted_body["xff"] is None
        assert untrusted_body["xfcc"] is None

        malformed_resp = client.get(
            "/whoami",
            headers={
                "X-Forwarded-For": "garbage, 10.0.0.1",
                "X-Forwarded-Proto": "https, http",
                "X-Forwarded-Host": "spoof.example.com, edge.example.com",
            },
        )
        assert malformed_resp.status_code == 200
        malformed_body = malformed_resp.json()
        assert malformed_body["client"] == ["10.0.0.1", 0]
        assert malformed_body["scheme"] == "http"
        assert malformed_body["host"] == "edge.example.com"


async def test_async_test_client_peer_override() -> None:
    """Verify AsyncTestClient propagates default and per-request client peer tuples into Request.client."""

    @get("/peer")
    async def peer(request: Request) -> list[Any] | None:
        return list(request.client) if request.client else None

    app = Vertebra(route_handlers=[peer])
    async with AsyncTestClient(app, client=("10.1.2.3", 9000)) as client:
        default_resp = await client.get("/peer")
        assert default_resp.json() == ["10.1.2.3", 9000]
        override_resp = await client.get("/peer", client=("192.0.2.55", 12345))
        assert override_resp.json() == ["192.0.2.55", 12345]


def test_allowed_hosts_exact_wildcard_ipv6_exclusions_and_www_redirect() -> None:
    """Verify AllowedHostsConfig handles exact, wildcard, IPv6, exclude_paths, www_redirect, and 400 rejection."""

    @get("/ping")
    def ping() -> str:
        return "pong"

    @get("/health/live")
    def health() -> str:
        return "alive"

    app = Vertebra(
        route_handlers=[ping, health],
        allowed_hosts_config=AllowedHostsConfig(
            allowed_hosts=("example.com", "*.api.example.com", "[::1]"),
            exclude_paths=("/health/*",),
            www_redirect=True,
        ),
    )

    with SyncTestClient(app) as client:
        assert client.get("/ping", headers={"Host": "example.com:8080"}).status_code == 200
        assert client.get("/ping", headers={"Host": "v1.api.example.com"}).status_code == 200
        assert client.get("/ping", headers={"Host": "[::1]:8000"}).status_code == 200
        assert client.get("/health/live", headers={"Host": "untrusted.invalid"}).status_code == 200

        redir = client.get("/ping?a=1", headers={"Host": "www.example.com:8080"})
        assert redir.status_code == 301
        assert redir.headers["location"] == "http://example.com:8080/ping?a=1"

        rejected = client.get("/ping", headers={"Host": "evil.com"})
        assert rejected.status_code == 400

    no_redir_app = Vertebra(
        route_handlers=[ping],
        allowed_hosts_config=AllowedHostsConfig(
            allowed_hosts=("example.com",),
            www_redirect=False,
        ),
    )
    with SyncTestClient(no_redir_app) as client:
        assert client.get("/ping", headers={"Host": "www.example.com"}).status_code == 400


def test_request_logging_config_fields_redaction_trace_and_sink(caplog: pytest.LogCaptureFixture) -> None:
    """Verify RequestLoggingConfig selects fields, redacts headers/cookies/body, extracts W3C trace, and emits."""
    captured: list[dict[str, Any]] = []
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    span_id = "00f067aa0ba902b7"

    @post("/login")
    def login() -> Response:
        return Response(
            200,
            b'{"ok":true}',
            [
                ("content-type", "application/json"),
                ("set-cookie", "session=supersecret; HttpOnly"),
                ("set-cookie", "theme=dark"),
            ],
        )

    @get("/healthz")
    def healthz() -> str:
        return "ok"

    app = Vertebra(
        route_handlers=[login, healthz],
        request_logging_config=RequestLoggingConfig(
            request_fields=(
                "method",
                "path",
                "client_ip",
                "request_id",
                "trace_id",
                "span_id",
                "headers",
                "cookies",
                "body",
            ),
            response_fields=("status", "body_size", "duration_ms", "response_headers", "response_cookies"),
            obfuscate_headers=("Authorization", "X-Api-Key"),
            obfuscate_cookies=("Session",),
            obfuscate_body_fields=("Password",),
            redacted_value="[REDACTED]",
            exclude_paths=("/healthz",),
            sink=captured.append,
        ),
    )

    with SyncTestClient(app, client=("203.0.113.10", 51000)) as client:
        resp = client.post(
            "/login",
            headers={
                "Authorization": "Bearer top-secret",
                "X-API-KEY": "key-123",
                "X-Safe": "visible",
                "X-Request-Id": "req-abc-1",
                "traceparent": f"00-{trace_id}-{span_id}-01",
                "Cookie": "session=abc123; prefs=compact",
            },
            json={"username": "alice", "password": "hunter2"},
        )
        assert resp.status_code == 200
        assert client.get("/healthz").status_code == 200

    assert len(captured) == 1
    rec = captured[0]
    assert rec["method"] == "POST"
    assert rec["path"] == "/login"
    assert rec["client_ip"] == "203.0.113.10"
    assert rec["request_id"] == "req-abc-1"
    assert rec["trace_id"] == trace_id
    assert rec["span_id"] == span_id
    assert rec["status"] == 200
    assert rec["body_size"] == len(b'{"ok":true}')
    assert isinstance(rec["duration_ms"], float)
    assert rec["headers"]["authorization"] == "[REDACTED]"
    assert rec["headers"]["x-api-key"] == "[REDACTED]"
    assert rec["headers"]["x-safe"] == "visible"
    assert rec["cookies"] == {"session": "[REDACTED]", "prefs": "compact"}
    assert rec["body"] == {"username": "alice", "password": "[REDACTED]"}
    assert rec["response_cookies"] == {"session": "[REDACTED]", "theme": "dark"}

    logger_name = "vertebra.test.request_logging"
    text_app = Vertebra(
        route_handlers=[healthz],
        request_logging_config=RequestLoggingConfig(
            request_fields=("method", "path", "trace_id", "span_id"),
            response_fields=("status",),
            logger_name=logger_name,
            format="json",
        ),
    )
    ctx = TraceContext(trace_id=trace_id, span_id=span_id, trace_flags=1)
    token = TraceContext.set_current(ctx)
    try:
        with caplog.at_level(logging.INFO, logger=logger_name), SyncTestClient(text_app) as client:
            assert client.get("/healthz").status_code == 200
    finally:
        TraceContext.reset_current(token)

    assert len(caplog.records) == 1
    parsed = decode_json(caplog.records[0].getMessage())
    assert parsed == {
        "method": "GET",
        "path": "/healthz",
        "trace_id": trace_id,
        "span_id": span_id,
        "status": 200,
    }


def test_telemetry_plugin_wires_request_logging_config() -> None:
    """Verify TelemetryConfig.request_logging_config propagates onto Vertebra via TelemetryPlugin."""
    records: list[dict[str, Any]] = []

    @get("/ping")
    def ping() -> str:
        return "pong"

    plugin = TelemetryPlugin(
        TelemetryConfig(
            request_logging_config=RequestLoggingConfig(
                request_fields=("method", "path", "trace_id", "span_id"),
                response_fields=("status",),
                sink=records.append,
            )
        )
    )
    app = Vertebra(route_handlers=[ping], plugins=[plugin])
    assert app.request_logging_config is not None

    with SyncTestClient(app) as client:
        resp = client.get("/ping")
        assert resp.status_code == 200

    assert len(records) == 1
    assert records[0]["method"] == "GET"
    assert records[0]["path"] == "/ping"
    assert records[0]["status"] == 200
    assert len(records[0]["trace_id"]) == 32
    assert len(records[0]["span_id"]) == 16


def test_offload_plan_json_matches_rust_schema_and_avoids_double_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify build_offload_plan and extract_offload_config_json emit exact Rust keys and skip Python fallbacks when active."""
    sink_records: list[dict[str, Any]] = []

    @get("/hello")
    def hello() -> dict[str, str]:
        return {"payload": "x" * 600}

    plain_app = Vertebra(route_handlers=[hello])
    assert plain_app.build_offload_plan() is None
    assert plain_app._vertebra_offload_config_json is None
    assert extract_offload_config_json(plain_app) is None

    app = Vertebra(
        route_handlers=[hello],
        cors_config=CORSConfig(
            allow_origins=("https://app.example.com",),
            allow_methods=("GET",),
            allow_headers=("Authorization",),
            allow_credentials=True,
            expose_headers=("X-Trace-Id",),
            max_age=900,
        ),
        compression_config=CompressionConfig(
            backend="zstd",
            minimum_size=256,
            zstd_compression_level=5,
            exclude_content_types=("application/json", "text/csv"),
            exclude_paths=("/raw", "/static/*"),
        ),
        proxy_headers_config=ProxyHeadersConfig(
            trusted_hosts=("10.0.0.0/8",),
            trusted_proxy_hops=2,
            strip_untrusted=True,
        ),
        allowed_hosts_config=AllowedHostsConfig(
            allowed_hosts=("example.com", "*.api.example.com"),
            exclude_paths=("/healthz",),
            www_redirect=True,
            redirect_domains=("www.example.com",),
        ),
        request_logging_config=RequestLoggingConfig(
            request_fields=("method", "path", "trace_id"),
            response_fields=("status", "duration_ms"),
            obfuscate_headers=("authorization",),
            obfuscate_cookies=("session",),
            redacted_value="***",
            exclude_paths=("/metrics",),
            format="json",
        ),
    )

    plan = app.build_offload_plan()
    assert plan is not None
    raw_json = extract_offload_config_json(app)
    assert raw_json is not None
    decoded = decode_json(raw_json)
    assert decoded == plan.to_server_config()

    assert decoded["cors"] == {
        "allow_origins": ["https://app.example.com"],
        "allow_methods": ["GET"],
        "allow_headers": ["Authorization"],
        "allow_credentials": True,
        "expose_headers": ["X-Trace-Id"],
        "max_age": 900,
        "allow_origin_regex": None,
    }
    assert decoded["compression"] == {
        "backend": "zstd",
        "minimum_size": 256,
        "gzip_compress_level": 6,
        "brotli_quality": 4,
        "zstd_level": 5,
        "exclude_patterns": ["/static/"],
        "excluded_paths": ["/raw"],
        "exclude_content_types": ["application/json", "text/csv"],
    }
    assert decoded["proxy_headers"] == {
        "trusted_hosts": ["10.0.0.0/8"],
        "trusted_proxy_hops": 2,
        "strip_untrusted": True,
    }
    assert decoded["allowed_hosts"] == {
        "allowed_hosts": ["example.com", "*.api.example.com"],
        "exclude_paths": ["/healthz"],
        "www_redirect": True,
        "redirect_domains": ["www.example.com"],
    }
    assert decoded["request_logging"] == {
        "enabled": True,
        "request_fields": ["method", "path", "trace_id"],
        "response_fields": ["status", "duration_ms"],
        "obfuscate_headers": ["authorization"],
        "obfuscate_cookies": ["session"],
        "redacted_value": "***",
        "exclude_paths": ["/metrics"],
        "format": "json",
    }

    sink_app = Vertebra(
        route_handlers=[hello],
        cors_config=app.cors_config,
        compression_config=app.compression_config,
        proxy_headers_config=app.proxy_headers_config,
        allowed_hosts_config=app.allowed_hosts_config,
        request_logging_config=RequestLoggingConfig(
            request_fields=("method", "path"),
            response_fields=("status",),
            sink=sink_records.append,
        ),
    )
    sink_plan = sink_app.build_offload_plan()
    assert sink_plan is not None
    assert sink_plan.request_logging is None

    body_log_app = Vertebra(
        route_handlers=[hello],
        request_logging_config=RequestLoggingConfig(
            request_fields=("method", "path", "body"),
            response_fields=("status",),
        ),
    )
    assert body_log_app.build_offload_plan() is None

    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")
    active_without_sink = build_builtin_middlewares(
        proxy_headers_config=app.proxy_headers_config,
        allowed_hosts_config=app.allowed_hosts_config,
        cors_config=app.cors_config,
        compression_config=app.compression_config,
        request_logging_config=RequestLoggingConfig(),
    )
    assert active_without_sink == ()

    active_with_body_logging = build_builtin_middlewares(
        request_logging_config=body_log_app.request_logging_config,
    )
    assert len(active_with_body_logging) == 1

    with SyncTestClient(sink_app) as client:
        resp = client.get(
            "/hello",
            headers={
                "Host": "untrusted.invalid",
                "Origin": "https://app.example.com",
                "Accept-Encoding": "gzip",
            },
        )
        assert resp.status_code == 200
        assert "access-control-allow-origin" not in resp.headers
        assert "content-encoding" not in resp.headers
    assert len(sink_records) == 1


async def test_worker_middleware_pipeline_and_dispatch_batch() -> None:
    """Verify Worker middleware pipeline and dispatch_batch run app and route middleware uniformly."""

    async def app_mw(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-worker-app", "yes")
        return response

    async def route_mw(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        response.append_header("x-worker-route", "yes")
        return response

    @get("/work", middleware=[route_mw])
    def work() -> dict[str, str]:
        return {"status": "done"}

    app = Vertebra(route_handlers=[work], middleware=[app_mw])
    worker = Worker(app)
    compiled = compile_handler_table(app._handlers, exception_context=worker._exception_context)
    app_mws = resolve_app_middlewares(app)
    pipeline = compile_worker_middleware_pipeline(app_mws, compiled, worker._exception_context, None)

    hid = next(iter(compiled))
    req = Request.from_parts("GET", "/work", request_id=7, handler_id=hid, app=app)
    resp = await pipeline(req)
    headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in resp.headers}
    assert resp.status == 200
    assert decode_json(resp.body) == {"status": "done"}
    assert headers["x-worker-route"] == "yes"
    assert headers["x-worker-app"] == "yes"

    missing_req = Request.from_parts("GET", "/missing", request_id=8, handler_id=999999, app=app)
    missing_resp = await pipeline(missing_req)
    missing_headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in missing_resp.headers}
    assert missing_resp.status == 404
    assert missing_headers["x-worker-app"] == "yes"

    loop_pool = EventLoopPool(size=1, inline_single_loop=False)
    try:
        batch_plan = partition_batch([req, missing_req], compiled, ())
        with NativeSink() as sink:
            dispatch_batch(
                batch_plan,
                (),
                loop_pool,
                exception_context=worker._exception_context,
                contexts_premerged=True,
                app_middleware=app_mws,
            )
            submitted = sink.wait_for(2)
    finally:
        loop_pool.stop()

    assert len(submitted) == 2
    statuses = {r.request_id: r.status for r in submitted}
    assert statuses == {7: 200, 8: 404}


def test_static_files_plugin_populates_offload_plan_and_suppresses_welcome_route(tmp_path: Path) -> None:
    """Verify StaticFilesPlugin populates app.static_mounts, emits Rust offload keys, and claims root."""
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    (dist_dir / "index.html").write_bytes(b"<html>ok</html>")

    app = Vertebra(
        debug=True,
        plugins=[
            StaticFilesPlugin(
                StaticFilesConfig(
                    path="/",
                    directories=(dist_dir,),
                    html_mode=True,
                    send_as_attachment=False,
                    headers={"X-Static-Mount": "root"},
                    follow_symlinks=True,
                    exclude_prefixes=("/api", "/health/"),
                    precompressed=False,
                    immutable_max_age=86_400,
                    default_max_age=60,
                )
            )
        ],
    )

    assert len(app.static_mounts) == 1
    assert app.routes == ()
    assert app.ensure_dev_welcome_route(force_dev=True) is False

    plan = app.build_offload_plan()
    assert plan is not None
    raw_json = extract_offload_config_json(app)
    assert raw_json is not None
    decoded = decode_json(raw_json)
    assert decoded == plan.to_server_config()
    assert decoded["static_mounts"] == [
        {
            "path_prefix": "/",
            "directories": [str(dist_dir.resolve())],
            "html_mode": True,
            "send_as_attachment": False,
            "headers": {"X-Static-Mount": "root"},
            "follow_symlinks": True,
            "allow_dotfiles": False,
            "exclude_prefixes": ["/api", "/health"],
            "precompressed": False,
            "immutable_max_age_secs": 86_400,
            "default_max_age_secs": 60,
        }
    ]


class _OffloadedMarker:
    """Pass-through middleware whose class marks it as served by Rust under offload."""

    rust_offloaded = True

    async def __call__(self, request: Request, call_next: NextHandler) -> Response:
        return await call_next(request)


class _PythonOnlyMarker:
    """Pass-through middleware without the Rust offload marker."""

    async def __call__(self, request: Request, call_next: NextHandler) -> Response:
        return await call_next(request)


@pytest.mark.parametrize(
    ("rust_offload_active", "expected_types"),
    [
        (True, (_PythonOnlyMarker,)),
        (False, (_OffloadedMarker, _PythonOnlyMarker, _OffloadedMarker)),
    ],
)
def test_resolve_app_middlewares_drops_only_marked_entries_under_offload(
    rust_offload_active: bool,
    expected_types: tuple[type, ...],
) -> None:
    """Offload drops entries whose class sets ``rust_offloaded`` and keeps every other entry in order."""
    app = Vertebra(middleware=[_OffloadedMarker(), _PythonOnlyMarker(), _OffloadedMarker()])
    resolved = resolve_app_middlewares(app, rust_offload_active=rust_offload_active)
    assert tuple(type(mw) for mw in resolved) == expected_types


@pytest.mark.parametrize(("env_flag", "expected_len"), [("1", 0), ("0", 1)])
def test_resolve_app_middlewares_reads_process_flag_by_default(
    monkeypatch: pytest.MonkeyPatch,
    env_flag: str,
    expected_len: int,
) -> None:
    """Without an explicit flag, the process offload flag decides whether marked entries run."""
    monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", env_flag)
    app = Vertebra(middleware=[_OffloadedMarker()])
    assert len(resolve_app_middlewares(app)) == expected_len


@pytest.mark.parametrize(("rust_offload_active", "has_cors"), [(False, True), (True, False), (None, False)])
def test_resolve_app_middlewares_builtins_follow_explicit_flag(
    monkeypatch: pytest.MonkeyPatch,
    rust_offload_active: bool | None,
    has_cors: bool,
) -> None:
    """An explicit ``rust_offload_active=False`` keeps an app's CORS fallback under the server flag."""
    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")
    app = Vertebra(cors_config=CORSConfig(allow_origins=("https://app.example.com",)))
    resolved = resolve_app_middlewares(app, rust_offload_active=rust_offload_active)
    assert any(isinstance(mw, CORSMiddleware) for mw in resolved) is has_cors


def test_test_client_runs_mounted_app_builtins_under_server_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    """A mounted app answers with its own CORS headers while the root's CORS is offloaded."""

    @get("/ping")
    def ping() -> str:
        return "pong"

    sub = Vertebra(
        route_handlers=[ping],
        cors_config=CORSConfig(allow_origins=("https://app.example.com",)),
    )
    root = Vertebra(
        route_handlers=[ping],
        cors_config=CORSConfig(allow_origins=("https://app.example.com",)),
    )
    root.mount("/sub", sub)
    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")
    with SyncTestClient(root) as client:
        mounted = client.get("/sub/ping", headers={"Origin": "https://app.example.com"})
        assert mounted.status_code == 200
        assert mounted.headers["access-control-allow-origin"] == "https://app.example.com"
        offloaded = client.get("/ping", headers={"Origin": "https://app.example.com"})
        assert offloaded.status_code == 200
        assert "access-control-allow-origin" not in offloaded.headers


async def _stream_chunks() -> AsyncIterator[bytes]:
    for chunk in (b"one", b"two", b"three"):
        yield chunk


@pytest.mark.parametrize(
    ("app_kwargs", "request_headers", "expected_headers", "absent_headers"),
    [
        pytest.param(
            {"cors_config": CORSConfig(allow_origins=("https://app.example.com",))},
            {"Origin": "https://app.example.com"},
            {"access-control-allow-origin": "https://app.example.com", "vary": "Origin"},
            (),
            id="cors",
        ),
        pytest.param(
            {"compression_config": CompressionConfig(backend="gzip", minimum_size=0)},
            {"Accept-Encoding": "gzip"},
            {"content-type": "text/plain"},
            ("content-encoding",),
            id="compression",
        ),
    ],
)
def test_worker_builtin_middleware_keeps_streamed_route_streaming(
    monkeypatch: pytest.MonkeyPatch,
    app_kwargs: dict[str, Any],
    request_headers: dict[str, str],
    expected_headers: dict[str, str],
    absent_headers: tuple[str, ...],
) -> None:
    """A streamed route behind a Python built-in streams its full body with the built-in's headers."""
    frames: list[tuple[int, int, list[tuple[str, str]] | None, bytes]] = []
    finished = threading.Event()

    def _capture_frame(request_id: int, status: int, flags: int, headers: Any, chunk: bytes) -> None:
        decoded = (
            None
            if headers is None
            else [
                (
                    k.decode("latin-1") if isinstance(k, bytes) else k,
                    v.decode("latin-1") if isinstance(v, bytes) else v,
                )
                for k, v in headers
            ]
        )
        frames.append((request_id, status, decoded, bytes(chunk)))
        if flags & STREAM_FLAG_FINAL:
            finished.set()

    monkeypatch.setattr(responses.streaming, "submit_stream_frame", _capture_frame)

    @get("/stream")
    async def stream() -> tuple[int, list[tuple[str, str]], AsyncIterator[bytes]]:
        return 200, [("content-type", "text/plain")], _stream_chunks()

    app = Vertebra(route_handlers=[stream], **app_kwargs)
    worker = Worker(app)
    compiled = compile_handler_table(app._handlers, exception_context=worker._exception_context)
    request = Request.from_parts(
        "GET",
        "/stream",
        request_id=41,
        handler_id=next(iter(compiled)),
        headers=list(request_headers.items()),
        app=app,
    )

    loop_pool = EventLoopPool(size=1, inline_single_loop=False)
    try:
        with NativeSink() as sink:
            dispatch_batch(
                partition_batch([request], compiled, ()),
                (),
                loop_pool,
                exception_context=worker._exception_context,
                contexts_premerged=True,
                app_middleware=resolve_app_middlewares(app, rust_offload_active=False),
            )
            assert finished.wait(timeout=2.0)
            submitted = sink.responses
    finally:
        loop_pool.stop()

    assert submitted == []
    assert {request_id for request_id, _, _, _ in frames} == {41}
    assert b"".join(chunk for _, _, _, chunk in frames) == b"onetwothree"
    first_headers = frames[0][2] or []
    header_map = {name.lower(): value for name, value in first_headers}
    assert frames[0][1] == 200
    assert {name: header_map.get(name) for name in expected_headers} == expected_headers
    assert [name for name in absent_headers if name in header_map] == []


@pytest.mark.parametrize(("backend", "encoding"), [("gzip", "gzip"), ("brotli", "br"), ("zstd", "zstd")])
async def test_compression_binds_codec_once(backend: Any, encoding: str, monkeypatch: pytest.MonkeyPatch) -> None:
    if backend == "gzip":
        decompress = gzip.decompress
    elif backend == "brotli":
        decompress = pytest.importorskip("brotli").decompress
    else:
        decompress = pytest.importorskip("zstandard").decompress
    middleware = _builtin.CompressionMiddleware(CompressionConfig(backend=backend, minimum_size=10))
    monkeypatch.setattr(_builtin, "_resolve_compression_backend", lambda *_: pytest.fail("codec lookup during request"))
    body = b"compress me" * 200

    async def respond(request: Request) -> Response:
        return Response(200, body, [("content-type", "text/plain")], request.request_id)

    for accepted in [encoding, encoding, "identity"]:
        req = Request.from_parts("GET", "/", b"", headers=[("accept-encoding", accepted)])
        response = await middleware(req, respond)
        if accepted == encoding:
            assert decompress(bytes(response.body)) == body
        else:
            assert bytes(response.body) == body
    body = b"tiny"
    assert (
        bytes(
            (
                await middleware(Request.from_parts("GET", "/", b"", headers=[("accept-encoding", encoding)]), respond)
            ).body
        )
        == body
    )


@pytest.mark.parametrize(
    ("backend", "expected_encoding", "accept_encoding", "should_compress"),
    [
        ("gzip", "gzip", "x-gzip", True),
        ("gzip", "gzip", "x-gzip;q=0.7", True),
        ("gzip", "gzip", "*", True),
        ("gzip", "gzip", "gzip;q=0, *", False),
        ("gzip", "gzip", "*;q=0", False),
        ("gzip", "gzip", "gzip;q=2.0", False),
        ("gzip", "gzip", "gzip;q=nan", False),
        ("zstd", "zstd", "*", True),
        ("zstd", "zstd", "zstd;q=0, *", False),
        ("zstd", "zstd", "*;q=0", False),
        ("zstd", "zstd", "zstd;q=2.0", False),
        ("zstd", "zstd", "zstd;q=nan", False),
        ("brotli", "br", "*", True),
        ("brotli", "br", "br;q=0, *", False),
        ("brotli", "br", "*;q=0", False),
        ("brotli", "br", "br;q=2.0", False),
        ("brotli", "br", "br;q=nan", False),
    ],
)
async def test_compression_middleware_rfc9110_negotiation(
    backend: Any,
    expected_encoding: str,
    accept_encoding: str,
    should_compress: bool,
) -> None:
    """Verify CompressionMiddleware enforces RFC 9110 negotiation and preserves Vary: Accept-Encoding."""
    if backend == "gzip":
        decompress = gzip.decompress
    elif backend == "brotli":
        decompress = pytest.importorskip("brotli").decompress
    else:
        decompress = pytest.importorskip("zstandard").decompress
    middleware = _builtin.CompressionMiddleware(CompressionConfig(backend=backend, minimum_size=10))
    body = b"compress me" * 200

    async def respond(request: Request) -> Response:
        return Response(200, body, [("content-type", "text/plain")], request.request_id)

    req = Request.from_parts("GET", "/", b"", headers=[("accept-encoding", accept_encoding)])
    response = await middleware(req, respond)
    decoded_headers = [(name.decode("latin-1").lower(), value.decode("latin-1")) for name, value in response.headers]
    vary_headers = [value for name, value in decoded_headers if name == "vary"]
    assert any("Accept-Encoding" in value for value in vary_headers)

    content_encodings = [value for name, value in decoded_headers if name == "content-encoding"]
    if should_compress:
        assert content_encodings == [expected_encoding]
        assert decompress(bytes(response.body)) == body
    else:
        assert content_encodings == []
        assert bytes(response.body) == body


class _SpyHeaders:
    """Header mapping proxy that counts calls to ``items()``."""

    def __init__(self, pairs: list[tuple[str, str]]) -> None:
        self._pairs = pairs
        self.items_calls = 0

    def __len__(self) -> int:
        return len(self._pairs)

    def __bool__(self) -> bool:
        return bool(self._pairs)

    def get(self, name: str, default: str | None = None) -> str | None:
        target = name.lower()
        for key, value in self._pairs:
            if key.lower() == target:
                return value
        return default

    def items(self) -> list[tuple[str, str]]:
        self.items_calls += 1
        return list(self._pairs)


class _SpyRequest:
    """Minimal request double for testing lazy middleware header access."""

    def __init__(
        self,
        method: str,
        path: str,
        headers: _SpyHeaders,
        *,
        client: tuple[str, int] | None = ("198.51.100.10", 54321),
        scheme: str = "http",
        request_id: int = 1,
    ) -> None:
        self.method = method
        self.path = path
        self.headers = headers
        self.client = client
        self.scheme = scheme
        self.request_id = request_id
        self.state: dict[str, Any] = {}


async def test_cors_middleware_skips_items_without_origin_header() -> None:
    """Verify CORSMiddleware skips headers.items() on same-origin requests while preserving Vary and preflight."""
    wildcard_mw = CORSMiddleware(CORSConfig(allow_origins=("*",)))
    restricted_mw = CORSMiddleware(CORSConfig(allow_origins=("https://app.example.com",), allow_credentials=True))

    async def ok_next(request: Any) -> Response:
        return Response(200, b"ok", [("content-type", "text/plain")], request.request_id)

    same_origin_headers = _SpyHeaders([("host", "api.example.com")])
    same_origin_req = cast("Request", _SpyRequest("GET", "/items", same_origin_headers))
    wildcard_resp = await wildcard_mw(same_origin_req, ok_next)
    assert same_origin_headers.items_calls == 0
    assert all(k.lower() != b"vary" for k, _ in wildcard_resp.headers)

    restricted_resp = await restricted_mw(same_origin_req, ok_next)
    assert same_origin_headers.items_calls == 0
    assert any(k.lower() == b"vary" and b"Origin" in v for k, v in restricted_resp.headers)

    cross_headers = _SpyHeaders([("origin", "https://app.example.com")])
    cross_req = cast("Request", _SpyRequest("GET", "/items", cross_headers))
    cross_resp = await restricted_mw(cross_req, ok_next)
    assert cross_headers.items_calls == 1
    assert any(
        k.lower() == b"access-control-allow-origin" and v == b"https://app.example.com" for k, v in cross_resp.headers
    )

    preflight_headers = _SpyHeaders([("origin", "https://app.example.com"), ("access-control-request-method", "GET")])
    preflight_req = cast("Request", _SpyRequest("OPTIONS", "/items", preflight_headers))
    preflight_resp = await restricted_mw(preflight_req, ok_next)
    assert preflight_headers.items_calls == 1
    assert preflight_resp.status == 204


def test_proxy_headers_middleware_skips_items_when_untrusted_has_no_proxy_headers() -> None:
    """Verify ProxyHeadersMiddleware skips headers.items() for clean untrusted peers and still strips spoofed headers."""
    mw = _builtin.ProxyHeadersMiddleware(ProxyHeadersConfig(trusted_hosts=("10.0.0.0/8",), strip_untrusted=True))

    clean_headers = _SpyHeaders([("host", "example.com"), ("user-agent", "test")])
    clean_req = cast("Request", _SpyRequest("GET", "/", clean_headers, client=("198.51.100.7", 40000)))
    assert mw.resolve(clean_req) is None
    assert clean_headers.items_calls == 0

    spoofed_headers = _SpyHeaders(
        [("host", "example.com"), ("x-forwarded-for", "203.0.113.5"), ("x-forwarded-client-cert", "Hash=abc")]
    )
    spoofed_req = cast("Request", _SpyRequest("GET", "/", spoofed_headers, client=("198.51.100.7", 40000)))
    resolved = mw.resolve(spoofed_req)
    assert resolved is not None
    assert spoofed_headers.items_calls == 1
    assert resolved[0] == [("host", "example.com")]


async def test_compression_middleware_skips_body_copy_on_noop_paths() -> None:
    """Verify CompressionMiddleware skips bytes(response.body) on below-threshold bodies and excluded paths."""

    class _NoCopyBody:
        def __init__(self, size: int) -> None:
            self._size = size
            self.copied = False

        def __len__(self) -> int:
            return self._size

        def __bytes__(self) -> bytes:
            self.copied = True
            return b"x" * self._size

    class _SpyResponse:
        def __init__(self, body: _NoCopyBody, headers: list[tuple[bytes, bytes]]) -> None:
            self.status = 200
            self.body = body
            self.headers = headers
            self.request_id = 1
            self.set_headers: list[tuple[str, str]] = []

        def set_header(self, name: str, value: str) -> None:
            self.set_headers.append((name, value))

    mw = _builtin.CompressionMiddleware(
        CompressionConfig(backend="gzip", minimum_size=128, exclude_paths=("/excluded",))
    )

    small_body = _NoCopyBody(16)
    small_resp = _SpyResponse(small_body, [(b"content-type", b"text/plain")])

    async def return_small(_request: Request) -> Any:
        return small_resp

    req = Request.from_parts("GET", "/small", headers=[("accept-encoding", "gzip")])
    assert cast("object", await mw(req, return_small)) is small_resp
    assert small_body.copied is False

    excluded_body = _NoCopyBody(1024)
    excluded_resp = _SpyResponse(excluded_body, [(b"content-type", b"text/plain")])

    async def return_excluded(_request: Request) -> Any:
        return excluded_resp

    excl_req = Request.from_parts("GET", "/excluded", headers=[("accept-encoding", "gzip")])
    assert cast("object", await mw(excl_req, return_excluded)) is excluded_resp
    assert excluded_body.copied is False

    unaccepted_body = _NoCopyBody(1024)
    unaccepted_resp = _SpyResponse(unaccepted_body, [(b"content-type", b"text/plain")])

    async def return_unaccepted(_request: Request) -> Any:
        return unaccepted_resp

    no_enc_req = Request.from_parts("GET", "/big", headers=[("accept-encoding", "identity")])
    assert cast("object", await mw(no_enc_req, return_unaccepted)) is unaccepted_resp
    assert unaccepted_body.copied is False
    assert unaccepted_resp.set_headers == [("vary", "Accept-Encoding")]


async def test_request_logging_middleware_skips_build_record_when_level_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify RequestLoggingMiddleware bypasses _build_record when sink is None and log level is disabled."""
    logger_name = "vertebra.test.disabled_level"
    test_logger = logging.getLogger(logger_name)
    prev_level = test_logger.level
    test_logger.setLevel(logging.ERROR)
    try:
        mw = _builtin.RequestLoggingMiddleware(RequestLoggingConfig(logger_name=logger_name, log_level=logging.INFO))
        monkeypatch.setattr(
            _builtin.RequestLoggingMiddleware,
            "_build_record",
            lambda *_args, **_kwargs: pytest.fail("_build_record called"),
        )

        async def ok_next(request: Request) -> Response:
            return Response(200, b"ok", None, request.request_id)

        resp = await mw(Request.from_parts("GET", "/quiet"), ok_next)
        assert resp.status == 200
    finally:
        test_logger.setLevel(prev_level)


@pytest.mark.parametrize(
    ("raw_value", "expected_substr"),
    [
        ("/ok\r\nstatus=200 fake=1", r"\r\n"),
        ("val\x00with\x1bctrl\x7f", r"\x00"),
    ],
)
def test_format_text_record_escapes_crlf_and_control_characters(raw_value: str, expected_substr: str) -> None:
    """_format_text_record neutralizes CR, LF, and control characters to prevent log line injection."""
    formatted = _builtin._format_text_record({"method": "GET", "path": raw_value, "status": 200})
    assert "\r" not in formatted
    assert "\n" not in formatted
    assert "\x00" not in formatted
    assert "\x1b" not in formatted
    assert "\x7f" not in formatted
    assert expected_substr in formatted


def test_telemetry_logs_otel_and_eviction_failures_without_breaking_response(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """TelemetryPlugin logs failing OTel finalization and eviction callbacks without breaking responses."""

    class _FailingSpan:
        def set_attribute(self, _key: str, _value: Any) -> None:
            raise RuntimeError("set_attribute boom")

        def end(self, *, end_time: int | None = None) -> None:
            del end_time
            raise RuntimeError("span end boom")

    class _FailingOtel:
        def provider_ready(self) -> bool:
            return True

        def meter_ready(self) -> bool:
            return False

        def start_server_span(self, _name: str, _parent: Any, _start_ns: int) -> Any:
            return _FailingSpan()

        def to_native_context(self, _span_context: Any) -> Any:
            return None

        def finish_server_span(self, span: Any, **_kwargs: Any) -> None:
            span.end()

        def dec_active_requests(self, _method: str) -> None:
            raise RuntimeError("dec_active boom")

    def _bad_evicted(_key: int, _info: Any) -> None:
        raise RuntimeError("eviction hook boom")

    plugin = TelemetryPlugin(
        TelemetryConfig(record_http_spans=True, propagate_trace_headers=True),
        on_open_span_evicted=_bad_evicted,
    )
    plugin._otel = cast("Any", _FailingOtel())

    app = Vertebra(plugins=[plugin])

    @app.get("/boom")
    def boom() -> str:
        return "ok"

    handler_id = next(info.handler_id for info in app.handler_index.values() if info.path == "/boom")
    spec = compile_handler_spec(app._handlers[handler_id])
    req = Request.from_parts("GET", "/boom", b"", handler_id=handler_id)
    stale_req = Request.from_parts("GET", "/boom", b"", handler_id=handler_id)
    plugin._open_request_span(stale_req)
    plugin._open_spans[id(stale_req)].sdk_span = _FailingSpan()
    plugin._open_spans[id(stale_req)].active_counted = True

    with caplog.at_level(logging.DEBUG, logger="vertebra.framework.telemetry"):
        raw = spec.invoker(req)
        plugin._open_spans[id(req)].sdk_span = _FailingSpan()
        plugin._open_spans[id(req)].active_counted = True
        assert spec.exception_context is not None
        resp = Response(200, str(raw).encode("utf-8"), [], req.request_id)
        for hook in spec.exception_context.observation_before_send:
            hook(resp, req)
        plugin._flush_open_spans()

    assert resp.status == 200
    assert resp.body == b"ok"
    messages = [record.getMessage() for record in caplog.records]
    assert any("Failed to finish OpenTelemetry server span" in msg for msg in messages)
    assert any("Failed to decrement active request counter" in msg for msg in messages)
    assert any("Failed to end evicted OpenTelemetry span" in msg for msg in messages)
    assert any("Open-span eviction callback failed" in msg for msg in messages)
    eviction_records = [r for r in caplog.records if "Open-span eviction callback failed" in r.getMessage()]
    assert eviction_records
    assert eviction_records[0].levelno == logging.WARNING
    assert eviction_records[0].exc_info is not None
