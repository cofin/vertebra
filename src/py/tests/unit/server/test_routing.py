"""Tests for routing decorators and path parameter extraction."""

from collections.abc import Callable
from typing import Any
from uuid import UUID

import pytest

from vertebra._vertebra import Response as NativeResponse
from vertebra._vertebra import Router as NativeRouter
from vertebra._vertebra import normalize_request_path
from vertebra.db.arrow import ArrowCursor
from vertebra.framework.exceptions import NotFoundException
from vertebra.framework.routing.router import (
    ParamSpec,
    Router,
    compile_path_extractor,
    delete,
    extract_path_params,
    get,
    handler_id,
    patch,
    post,
    put,
)
from vertebra.server.offload import (
    CompressionOffloadSpec,
    CorsOffloadSpec,
    OffloadPlan,
    OpenApiOffloadSpec,
    StaticMountOffloadSpec,
    evaluate_cors_preflight,
    evaluate_cors_response_headers,
    evaluate_openapi_cache_request,
    is_rust_offload_active,
)
from vertebra.server.routing.compiled import (
    serialize_buffered_response,
    serialize_fastpath_special_result,
)
from vertebra.server.routing.paths import (
    BaseRouteCompiler,
    make_handler_id,
)
from vertebra.utils.serializers import decode_json

_DECORATOR_CASES = [
    (get, "GET", "/items"),
    (post, "POST", "/items"),
    (put, "PUT", "/items/{item_id:int}"),
    (delete, "DELETE", "/items/{item_id:int}"),
    (patch, "PATCH", "/items/{item_id:int}"),
]


@pytest.mark.parametrize(
    ("decorator", "expected_method", "path"),
    _DECORATOR_CASES,
    ids=[c[1] for c in _DECORATOR_CASES],
)
def test_decorators_attaches_metadata(
    decorator: Callable[[str], Callable[[Callable[[], None]], Callable[[], None]]],
    expected_method: str,
    path: str,
) -> None:
    @decorator(path)
    def handler() -> None:
        pass

    routes = getattr(handler, "__vertebra_routes__", [])
    assert len(routes) == 1
    assert routes[0].method == expected_method
    assert routes[0].path == path


def test_decorators_stacked_decorators_add_multiple_routes() -> None:
    @get("/things")
    @post("/things")
    def things() -> list[Any]:
        return []

    routes = getattr(things, "__vertebra_routes__", [])
    methods = [r.method for r in routes]
    assert "GET" in methods
    assert "POST" in methods


def test_decorators_handler_returns_original_callable() -> None:
    @get("/noop")
    def noop() -> None:
        pass

    assert callable(noop)
    assert noop() is None


@pytest.mark.parametrize(
    ("prefix", "expected_path"),
    [
        ("/api/v1", "/api/v1/users"),
        ("/api/", "/api/users"),
    ],
    ids=["applies_prefix", "strips_trailing_slash"],
)
def test_router_prefix(prefix: str, expected_path: str) -> None:
    router = Router(prefix)

    @get("/users")
    def list_users() -> list[Any]:
        return []

    router.register(list_users)
    assert router.routes[0].path == expected_path


def test_router_empty_prefix_is_identity() -> None:
    router = Router("")

    @get("/x")
    def x() -> None:
        pass

    router.register(x)
    assert router.routes[0].path == "/x"


def test_path_param_extraction_integer_param() -> None:
    params = extract_path_params("/users/{user_id:int}", "/users/42")
    assert params == {"user_id": 42}


def test_path_param_extraction_string_param() -> None:
    params = extract_path_params("/users/{username}", "/users/alice")
    assert params == {"username": "alice"}


def test_path_param_extraction_uuid_param() -> None:
    uuid_str = "550e8400-e29b-41d4-a716-446655440000"
    params = extract_path_params("/items/{item_id:uuid}", f"/items/{uuid_str}")
    assert params == {"item_id": UUID(uuid_str)}


@pytest.mark.parametrize(
    ("path_value", "expected"),
    [
        ("true", True),
        ("false", False),
    ],
    ids=["true", "false"],
)
def test_path_param_extraction_bool_param(path_value: str, expected: bool) -> None:
    params = extract_path_params("/flag/{active:bool}", f"/flag/{path_value}")
    assert params == {"active": expected}


def test_path_param_extraction_float_param() -> None:
    params = extract_path_params("/scale/{factor:float}", "/scale/3.14")
    assert params["factor"] == pytest.approx(3.14)


def test_path_param_extraction_multiple_params() -> None:
    params = extract_path_params(
        "/users/{user_id:int}/posts/{post_id:int}",
        "/users/1/posts/99",
    )
    assert params == {"user_id": 1, "post_id": 99}


def test_path_param_extraction_path_mismatch_raises() -> None:
    with pytest.raises(ValueError):
        extract_path_params("/items/{item_id:int}", "/items/abc")


def test_path_param_extraction_too_many_segments_raises() -> None:
    with pytest.raises(ValueError):
        extract_path_params("/items/{item_id:int}", "/items/1/extra")


def test_handler_id_public_api_is_int() -> None:
    result = handler_id("GET", "/ping")
    assert isinstance(result, int)


def test_handler_id_public_api_is_stable() -> None:
    assert handler_id("GET", "/ping") == handler_id("GET", "/ping")


def test_handler_id_public_api_fits_uint64() -> None:
    assert 0 <= handler_id("DELETE", "/everything") < 2**64


def test_base_route_compiler_and_router_table_static_before_typed_lookup() -> None:
    compiler = BaseRouteCompiler()
    r_typed = compiler.compile_route("GET", "/users/{user_id:int}", name="user-detail")
    r_slug = compiler.compile_route("GET", "/users/{username}", name="user-slug")
    r_static = compiler.compile_route("GET", "/users/me", name="user-me")
    r_catchall = compiler.compile_route("GET", "/files/{*filepath}", name="files")
    assert r_typed.handler_id < r_slug.handler_id < r_static.handler_id < r_catchall.handler_id
    assert len({r_typed.handler_id, r_slug.handler_id, r_static.handler_id, r_catchall.handler_id}) == 4

    table = compiler.build_table([r_typed, r_slug, r_static, r_catchall])
    r_post = table.add_route("POST", "/users/me")
    assert r_post.handler_id > r_catchall.handler_id
    assert table.get_by_handler_id(r_static.handler_id) == r_static

    static_match = table.match_with_params("GET", "/users/me")
    assert static_match == (r_static, {})

    int_match = table.match_with_params("GET", "/users/42")
    assert int_match == (r_typed, {"user_id": 42})

    slug_match = table.match_with_params("GET", "/users/alice")
    assert slug_match == (r_slug, {"username": "alice"})

    catchall_match = table.match_with_params("GET", "/files/assets/app.js")
    assert catchall_match == (r_catchall, {"filepath": "assets/app.js"})

    assert table.allowed_methods("/users/me") == ["GET", "POST"]
    assert make_handler_id("GET", "/items", name="a") != make_handler_id("GET", "/items", name="b")


@pytest.mark.parametrize(
    ("method", "headers", "allow_origins", "allow_credentials", "expected_status", "expected_origin"),
    [
        (
            "GET",
            [("Origin", "https://app.example.com"), ("Access-Control-Request-Method", "POST")],
            ("https://app.example.com",),
            False,
            None,
            None,
        ),
        (
            "OPTIONS",
            [("Origin", "https://app.example.com")],
            ("https://app.example.com",),
            False,
            None,
            None,
        ),
        (
            "OPTIONS",
            [("Access-Control-Request-Method", "POST")],
            ("https://app.example.com",),
            False,
            None,
            None,
        ),
        (
            "OPTIONS",
            [("OrIgIn", "https://evil.example.com"), ("AcCeSs-CoNtRoL-rEqUeSt-MeThOd", "POST")],
            ("https://app.example.com",),
            False,
            403,
            None,
        ),
        (
            "OPTIONS",
            [("OrIgIn", "https://app.example.com"), ("Access-Control-Request-Method", "POST")],
            ("*",),
            False,
            204,
            "*",
        ),
        (
            "OPTIONS",
            [("Origin", "https://app.example.com"), ("Access-Control-Request-Method", "POST")],
            ("*",),
            True,
            None,
            None,
        ),
        (
            "OPTIONS",
            [("Origin", "https://app.example.com"), ("Access-Control-Request-Method", "DELETE")],
            ("https://app.example.com",),
            False,
            400,
            None,
        ),
    ],
    ids=[
        "non-options-returns-none",
        "missing-acrm-returns-none",
        "missing-origin-returns-none",
        "disallowed-origin-403",
        "wildcard-no-credentials",
        "wildcard-with-credentials-fails-closed",
        "disallowed-method-400",
    ],
)
def test_evaluate_cors_preflight_and_response_headers(
    method: str,
    headers: list[tuple[str, str]],
    allow_origins: tuple[str, ...],
    allow_credentials: bool,
    expected_status: int | None,
    expected_origin: str | None,
) -> None:
    spec = CorsOffloadSpec(
        allow_origins=allow_origins,
        allow_methods=("GET", "POST"),
        allow_headers=("Authorization",),
        allow_credentials=allow_credentials,
        expose_headers=("X-Request-Id",),
        max_age=600,
    )
    snapshot = list(headers)
    result = evaluate_cors_preflight(spec, headers, method=method)
    assert headers == snapshot
    if expected_status is None:
        assert result is None
    else:
        assert result is not None
        status, resp_headers = result
        assert status == expected_status
        header_map = dict(resp_headers)
        if expected_origin is not None:
            assert header_map["access-control-allow-origin"] == expected_origin
            if allow_credentials:
                assert header_map["access-control-allow-credentials"] == "true"

    resp_cors = evaluate_cors_response_headers(spec, headers)
    assert headers == snapshot
    if expected_status == 204 and expected_origin is not None:
        assert dict(resp_cors)["access-control-allow-origin"] == expected_origin
    elif allow_credentials and "*" in allow_origins:
        assert resp_cors == []
    elif expected_status == 403:
        assert resp_cors == [("vary", "Origin")]


@pytest.mark.parametrize(
    ("headers", "expected_status", "expected_body_empty"),
    [
        (None, 200, False),
        ([("If-None-Match", '"deadbeef"')], 304, True),
        ([("IF-NONE-MATCH", 'W/"deadbeef"')], 304, True),
        ([("if-none-match", 'w/"deadbeef"')], 304, True),
        ([("If-None-Match", '"other", "deadbeef"')], 304, True),
        ([("If-None-Match", "*")], 304, True),
        ([("If-None-Match", '"mismatch"')], 200, False),
    ],
    ids=["absent", "strong", "weak-upper", "weak-lower", "list-match", "wildcard", "mismatch"],
)
def test_evaluate_openapi_cache_request_etag_matching(
    headers: list[tuple[str, str]] | None,
    expected_status: int,
    expected_body_empty: bool,
) -> None:
    spec = OpenApiOffloadSpec(schema_path="/openapi.json", body=b'{"openapi":"3.1.0"}', etag='"deadbeef"')
    status, resp_headers, body = evaluate_openapi_cache_request(spec, headers)
    assert status == expected_status
    header_map = dict(resp_headers)
    assert header_map["etag"] == '"deadbeef"'
    assert "cache-control" in header_map
    assert (body == b"") is expected_body_empty


def test_offload_plan_serialization_and_rust_offload_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    plan = OffloadPlan(
        compression=CompressionOffloadSpec(
            backend="gzip",
            minimum_size=500,
            gzip_compress_level=6,
            brotli_quality=4,
            zstd_level=3,
            exclude_patterns=("^/health$",),
            exclude_opt_key=None,
            excluded_paths=("/metrics",),
        ),
        cors=CorsOffloadSpec(
            allow_origins=("https://app.example.com",),
            allow_methods=("GET",),
            allow_headers=("Authorization",),
            allow_credentials=False,
            expose_headers=(),
            max_age=60,
        ),
        static_mounts=(
            StaticMountOffloadSpec(
                path_prefix="/static",
                directories=("/tmp/static",),
                html_mode=False,
                send_as_attachment=False,
                headers={"cache-control": "max-age=3600"},
            ),
        ),
        openapi=OpenApiOffloadSpec(schema_path="/openapi.json", body=b"{}", etag='"1"'),
    )
    decoded = decode_json(plan.to_server_config_json())
    assert decoded["compression"]["backend"] == "gzip"
    assert decoded["cors"]["allow_origins"] == ["https://app.example.com"]
    assert decoded["static_mounts"][0]["path_prefix"] == "/static"
    assert decoded["openapi"]["etag"] == '"1"'

    monkeypatch.delenv("VERTEBRA_SERVER_ACTIVE", raising=False)
    monkeypatch.delenv("VERTEBRA_RUST_OFFLOAD", raising=False)
    assert is_rust_offload_active() is False
    assert is_rust_offload_active({"rust_offload_active": True}) is True
    monkeypatch.setenv("VERTEBRA_RUST_OFFLOAD", "true")
    assert is_rust_offload_active() is True


def test_fastpath_core_serializers() -> None:
    cursor = ArrowCursor(bytearray(b"ARROW1\x00\x00test"), rows=[(1,)], columns=["id"])
    special = serialize_fastpath_special_result(cursor, default_status=200)
    assert special is not None and special[0] == 200

    native_resp = NativeResponse(status=201, headers=[("content-type", "text/plain")], body=b"ok")
    buffered = serialize_buffered_response(native_resp)
    assert buffered == (201, [(b"content-type", b"text/plain")], b"ok")


def _typed_route_app(seen: list[tuple[Any, ...]]) -> Any:
    from vertebra.framework import Vertebra

    app = Vertebra()

    @app.get("/orgs/{org_id:int}/items/{item_id:uuid}")
    def item(org_id: int, item_id: UUID) -> bytes:
        seen.append((org_id, item_id))
        return b"ok"

    @app.get("/flags/{name}/{on:bool}/{scale:float}")
    def flag(name: str, on: bool, scale: float) -> bytes:
        seen.append((name, on, scale))
        return b"ok"

    @app.get("/files/{org}/{rest:path}")
    def files(org: str, rest: str) -> bytes:
        seen.append((org, rest))
        return b"ok"

    return app


@pytest.mark.parametrize(
    ("template", "path", "params"),
    [
        (
            "/orgs/{org_id:int}/items/{item_id:uuid}",
            "/orgs/42/items/12345678-1234-5678-1234-567812345678",
            {"org_id": "42", "item_id": "12345678-1234-5678-1234-567812345678"},
        ),
        (
            "/flags/{name}/{on:bool}/{scale:float}",
            "/flags/a%20b/yes/2.5",
            {"name": "a%20b", "on": "yes", "scale": "2.5"},
        ),
        ("/files/{org}/{rest:path}", "/files/acme/a/b/c.txt", {"org": "acme", "rest": "a/b/c.txt"}),
        ("/files/{org}/{rest:path}", "/files/acme/a//b/", {"org": "acme", "rest": "a//b/"}),
        (
            "/orgs/{org_id:int}/items/{item_id:uuid}",
            "/orgs/7/items/12345678-1234-5678-1234-567812345678",
            {"org_id": "7"},
        ),
    ],
)
def test_router_path_params_bind_like_the_python_split(template: str, path: str, params: dict[str, str]) -> None:
    """Handlers receive the same converted values from `Request.path_params` as from splitting `path`."""
    from vertebra._vertebra import Request
    from vertebra.server.dispatch.handlers import compile_handler_spec

    seen: list[tuple[Any, ...]] = []
    app = _typed_route_app(seen)
    route_id = next(row.handler_id for row in app.handler_index.values() if row.path == template)
    invoker = compile_handler_spec(app._handlers[route_id]).invoker
    invoker(Request.from_parts("GET", path, None, 1, route_id))
    invoker(Request.from_parts("GET", path, None, 1, route_id, path_params=params))
    assert len(seen) == 2 and seen[0] == seen[1]


def test_router_path_params_raise_the_same_conversion_error() -> None:
    """A value the converter rejects raises 404 NotFoundException whether it came from the router or the path."""
    from vertebra._vertebra import Request
    from vertebra.framework import Vertebra
    from vertebra.server.dispatch.handlers import compile_handler_spec

    app = Vertebra()

    @app.get("/items/{item_id:int}")
    def item(item_id: int) -> bytes:
        return b"ok"

    route_id = next(row.handler_id for row in app.handler_index.values() if row.path == "/items/{item_id:int}")
    invoker = compile_handler_spec(app._handlers[route_id]).invoker
    errors: list[tuple[int, str]] = []
    for params in (None, {"item_id": "abc"}):
        with pytest.raises(NotFoundException) as caught:
            invoker(Request.from_parts("GET", "/items/abc", None, 1, route_id, path_params=params))
        errors.append((caught.value.status_code, caught.value.detail))
    assert errors == [(404, "Not Found"), (404, "Not Found")]


@pytest.mark.parametrize(
    ("template", "segments", "path", "raw_params"),
    [
        ("/items/{item_id:int}", ("items", ParamSpec("item_id", "int")), "/items/abc", {"item_id": "abc"}),
        (
            "/items/{item_id:uuid}",
            ("items", ParamSpec("item_id", "uuid")),
            "/items/not-a-uuid",
            {"item_id": "not-a-uuid"},
        ),
        ("/flags/{flag:bool}", ("flags", ParamSpec("flag", "bool")), "/flags/maybe", {"flag": "maybe"}),
    ],
    ids=["int", "uuid", "bool"],
)
def test_compile_path_extractor_converter_mismatch_raises_not_found(
    template: str,
    segments: tuple[str | ParamSpec, ...],
    path: str,
    raw_params: dict[str, str],
) -> None:
    """_compile_path_extractor maps path converter ValueError to 404 while extract_path_params raises ValueError."""
    from vertebra._vertebra import Request

    extractor = compile_path_extractor(segments)
    for path_params in (None, raw_params):
        with pytest.raises(NotFoundException) as exc_info:
            extractor(Request.from_parts("GET", path, None, 1, path_params=path_params))
        assert exc_info.value.status_code == 404
        assert exc_info.value.detail == "Not Found"

    with pytest.raises(ValueError):
        extract_path_params(template, path)


@pytest.mark.parametrize(
    ("converter_type", "raw_value"),
    [
        ("int", "-1"),
        ("int", "1_000"),
        ("int", "+5"),
        ("float", "-1.5"),
        ("float", "1_0.5"),
        ("float", "nan"),
        ("float", "inf"),
        ("float", "-inf"),
    ],
)
def test_router_table_rejects_invalid_int_and_float_path_params(converter_type: str, raw_value: str) -> None:
    """Strict int and float converters reject negative, underscored, and non-finite segments."""
    compiler = BaseRouteCompiler()
    route = compiler.compile_route("GET", f"/values/{{val:{converter_type}}}")
    table = compiler.build_table([route])
    assert table.match_with_params("GET", f"/values/{raw_value}") is None


@pytest.mark.parametrize(
    ("template", "path", "expected_params"),
    [
        ("/files/{name}.{ext}", "/files/report.pdf", {"name": "report", "ext": "pdf"}),
        ("/items/v{version:int}-{slug}", "/items/v3-alpha", {"version": 3, "slug": "alpha"}),
        ("/items/v{version:int}-{slug}", "/items/v-1-alpha", None),
    ],
)
def test_router_table_supports_partial_segment_parameters(
    template: str,
    path: str,
    expected_params: dict[str, Any] | None,
) -> None:
    """RouterTable extracts and converts partial-segment path parameters via fallback regex."""
    compiler = BaseRouteCompiler()
    route = compiler.compile_route("GET", template)
    table = compiler.build_table([route])
    matched = table.match_with_params("GET", path)
    if expected_params is None:
        assert matched is None
    else:
        assert matched == (route, expected_params)


def test_cors_preflight_validates_requested_headers_and_static_follow_symlinks() -> None:
    """Preflight rejects disallowed request headers with full Vary, and StaticMountOffloadSpec exports follow_symlinks."""
    spec = CorsOffloadSpec(
        allow_origins=("https://app.example.com",),
        allow_methods=("GET", "POST"),
        allow_headers=("Authorization", "Content-Type"),
        allow_credentials=True,
        expose_headers=(),
        max_age=600,
    )
    bad = evaluate_cors_preflight(
        spec,
        [
            ("Origin", "https://app.example.com"),
            ("Access-Control-Request-Method", "POST"),
            ("Access-Control-Request-Headers", "Authorization, X-Forbidden"),
        ],
    )
    assert bad is not None
    assert bad[0] == 400
    assert dict(bad[1])["vary"] == "Origin, Access-Control-Request-Method, Access-Control-Request-Headers"
    assert evaluate_cors_response_headers(spec, []) == [("vary", "Origin")]

    plan = OffloadPlan(
        compression=None,
        cors=None,
        static_mounts=(
            StaticMountOffloadSpec(
                path_prefix="/assets",
                directories=("/tmp/assets",),
                html_mode=False,
                send_as_attachment=False,
                headers={},
                follow_symlinks=True,
            ),
        ),
        openapi=None,
    )
    assert plan.to_server_config()["static_mounts"][0]["follow_symlinks"] is True
    assert plan.to_server_config()["static_mounts"][0]["allow_dotfiles"] is False


def test_fastpath_core_delete_body_quart_exclusion_converters_and_http_exception() -> None:
    """DELETE allows bodies, Quart is excluded from Flask detection, query converters expand, and HTTPException is exact."""
    import enum
    from datetime import date, datetime
    from decimal import Decimal

    from starlette.exceptions import HTTPException as StarletteHTTPException

    from vertebra.server.routing.compiled import (
        BODYLESS_HTTP_METHODS,
        resolve_fastpath_provider,
        resolve_scalar_query_converter,
        serialize_starlette_http_exception,
    )

    assert "DELETE" not in BODYLESS_HTTP_METHODS

    quart_stub_cls = type("Quart", (), {"__module__": "quart.app"})
    quart_app = quart_stub_cls()
    quart_app.url_map = {}
    quart_app.view_functions = {}
    assert resolve_fastpath_provider(quart_app) is None

    class _Mode(enum.Enum):
        FAST = "fast"

    class _Level(enum.IntEnum):
        HIGH = 2

    opt_int = resolve_scalar_query_converter(int | None)
    assert opt_int is not None and opt_int("42") == 42
    uuid_conv = resolve_scalar_query_converter(UUID)
    assert uuid_conv is not None and uuid_conv("550e8400-e29b-41d4-a716-446655440000") == UUID(
        "550e8400-e29b-41d4-a716-446655440000"
    )
    dec_conv = resolve_scalar_query_converter(Decimal)
    assert dec_conv is not None and dec_conv("12.34") == Decimal("12.34")
    with pytest.raises(ValueError, match="decimal"):
        dec_conv("not-a-decimal")
    date_conv = resolve_scalar_query_converter(date)
    assert date_conv is not None and date_conv("2026-01-15") == date(2026, 1, 15)
    dt_conv = resolve_scalar_query_converter(datetime)
    assert dt_conv is not None and dt_conv("2026-01-15T10:30:00") == datetime(2026, 1, 15, 10, 30, 0)
    mode_conv = resolve_scalar_query_converter(_Mode)
    assert mode_conv is not None and mode_conv("fast") is _Mode.FAST
    level_conv = resolve_scalar_query_converter(_Level)
    assert level_conv is not None and level_conv("2") is _Level.HIGH

    class _DomainError(Exception):
        status_code = 422
        detail = "not an http exception"

    assert serialize_starlette_http_exception(_DomainError()) is None

    exc_204 = StarletteHTTPException(status_code=204, headers={"X-Custom": "1"})
    status_204, hdrs_204, body_204 = serialize_starlette_http_exception(exc_204) or (0, [], b"x")
    assert (status_204, body_204) == (204, b"")
    assert all(k not in {b"content-type", b"content-length"} for k, _ in hdrs_204)

    exc_ct = StarletteHTTPException(status_code=400, detail="bad", headers={"Content-Type": "application/problem+json"})
    _, hdrs_ct, _ = serialize_starlette_http_exception(exc_ct) or (0, [], b"")
    assert [v for k, v in hdrs_ct if k == b"content-type"] == [b"application/problem+json"]


@pytest.mark.parametrize(
    ("method", "path", "expected"),
    [
        ("GET", "/hello", 13629070520106334972),
        ("POST", "/api/users", 5612694501581302581),
        ("GET", "/", 14915177997962173262),
        ("DELETE", "/items/{id}", 9853804240848949641),
    ],
)
def test_handler_id_cross_language(method: str, path: str, expected: int) -> None:
    """Verify Python handler IDs match Rust reference values."""
    assert make_handler_id(method, path) == expected


def test_handler_id_cross_language_routing_module_matches() -> None:
    assert handler_id("GET", "/hello") == make_handler_id("GET", "/hello")


def _build_native_router() -> NativeRouter:
    """Create a native router with static, typed-param, catch-all, and custom-method routes."""
    router = NativeRouter()
    router.add_route("GET", "/items/new", 1)
    router.add_route("GET", "/items/{id:int}", 2)
    router.add_route("GET", "/files/{rest:path}", 3)
    router.add_route("GET", "/ping", 4)
    router.add_route("POST", "/echo", 5)
    router.add_route("PROPFIND", "/dav/{rest:path}", 6)
    return router


def _trailing_slash_native_router() -> NativeRouter:
    """Create a native router with plain, parameter, catch-all, method-specific, and exact-slash routes."""
    router = NativeRouter()
    router.add_route("GET", "/users", 1)
    router.add_route("GET", "/p/{x:int}", 2)
    router.add_route("GET", "/files/{rest:path}", 3)
    router.add_route("GET", "/files/readme", 4)
    router.add_route("POST", "/postonly", 5)
    router.add_route("GET", "/strict/", 6)
    router.add_route("GET", "/strict", 7)
    router.add_route("GET", "/onlyslash/", 8)
    router.add_route("GET", "/only", 9)
    return router


@pytest.mark.parametrize(
    ("method", "path", "expected_handler_id", "params"),
    [
        ("GET", "/items/new", 1, []),
        ("GET", "/items/3", 2, [("id", "3")]),
        ("GET", "/files/a/b", 3, [("rest", "a/b")]),
        ("get", "/ping", 4, []),
        ("PROPFIND", "/dav/folder/doc.xml", 6, [("rest", "folder/doc.xml")]),
        ("propfind", "/dav/root.xml", 6, [("rest", "root.xml")]),
    ],
)
def test_resolve_matches_static_param_catchall_and_custom_method_routes(
    method: str,
    path: str,
    expected_handler_id: int,
    params: list[tuple[str, str]],
) -> None:
    """Static segments beat parameters, captures preserve raw text, and custom methods resolve."""
    router = _build_native_router()
    assert router.route_count == 6
    assert router.mount_count == 0
    matched = router.resolve(method, path)
    assert matched.kind == "found"
    assert matched.is_mount is False
    assert matched.mount_index is None
    assert matched.matched_prefix_len is None
    assert matched.handler_id == expected_handler_id
    assert matched.params == params
    assert matched.allowed_methods == []


@pytest.mark.parametrize(
    ("method", "path", "allowed"),
    [
        ("POST", "/ping", ["GET"]),
        ("GET", "/echo", ["POST"]),
        ("HEAD", "/ping", ["GET"]),
        ("HEAD", "/items/3", ["GET"]),
        ("DELETE", "/dav/a/b", ["PROPFIND"]),
    ],
)
def test_resolve_reports_method_not_allowed_without_head_fallback(
    method: str,
    path: str,
    allowed: list[str],
) -> None:
    """Unregistered methods including ``HEAD`` on ``GET``-only routes resolve to 405."""
    router = _build_native_router()
    result = router.resolve(method, path)
    assert result.kind == "method_not_allowed"
    assert result.handler_id is None
    assert result.is_mount is False
    assert result.allowed_methods == allowed
    assert router.allowed_methods(path) == allowed


@pytest.mark.parametrize("path", ["/missing", "/files", "/items/3/extra"])
def test_resolve_reports_not_found(path: str) -> None:
    """Paths served by no route or mount resolve to ``not_found``."""
    result = _build_native_router().resolve("GET", path)
    assert result.kind == "not_found"
    assert result.handler_id is None
    assert result.is_mount is False
    assert result.allowed_methods == []


@pytest.mark.parametrize(
    ("route_path", "mount_prefix", "request_path", "expect_mount"),
    [
        ("/files/{rest:path}", "/files", "/files/x", True),
        ("/files/{rest:path}", "/files/static", "/files/static/x", True),
        ("/files/{rest:path}", "/files/static", "/files/other", False),
        ("/{rest:path}", "/asgi", "/asgi/x", True),
        ("/a/b/{rest:path}", "/a", "/a/b/c", False),
        ("/asgi/x", "/asgi", "/asgi/x", False),
    ],
)
def test_mount_precedence_respects_catch_all_depth(
    route_path: str,
    mount_prefix: str,
    request_path: str,
    expect_mount: bool,
) -> None:
    """A mount wins when ``catch_all_depth <= mount.depth`` and loses to deeper catch-alls or plain routes."""
    router = NativeRouter()
    router.add_route("GET", route_path, 10)
    router.add_mount(mount_prefix, 0)
    result = router.resolve("GET", request_path)
    assert result.kind == "found"
    assert result.is_mount is expect_mount
    if expect_mount:
        assert result.mount_index == 0
    else:
        assert result.handler_id == 10
        assert result.mount_index is None


def test_head_hits_mount_without_falling_back_to_get_route() -> None:
    """``HEAD`` on a ``GET``-only path falls through to a matching mount rather than ``GET``."""
    router = NativeRouter()
    router.add_route("GET", "/sub/ping", 10)
    router.add_mount("/sub", 2)
    head_hit = router.resolve("HEAD", "/sub/ping")
    assert head_hit.kind == "found"
    assert head_hit.is_mount is True
    assert head_hit.mount_index == 2
    assert head_hit.matched_prefix_len == len("/sub")


@pytest.mark.parametrize(
    ("method", "path", "expected_kind", "expected_mount_index", "expected_prefix_len", "expected_params"),
    [
        ("GET", "/admin/dashboard", "found", 0, len("/admin"), []),
        ("POST", "//tenants//9876/orders/1", "found", 3, len("/tenants/9876"), [("tenant_id", "9876")]),
        ("GET", "/tenants/42", "found", 3, len("/tenants/42"), [("tenant_id", "42")]),
        ("GET", "/tenants/abc/orders", "not_found", None, None, []),
        ("GET", "/adminish/panel", "not_found", None, None, []),
    ],
)
def test_parameterized_and_static_mounts_enforce_segment_boundaries_and_types(
    method: str,
    path: str,
    expected_kind: str,
    expected_mount_index: int | None,
    expected_prefix_len: int | None,
    expected_params: list[tuple[str, str]],
) -> None:
    """Static and typed parameterized mounts match whole segments, enforce types, and report prefix lengths."""
    router = NativeRouter()
    router.add_mount("/admin", 0)
    router.add_mount("/tenants/{tenant_id:int}", 3)
    assert router.mount_count == 2
    result = router.resolve(method, path)
    assert result.kind == expected_kind
    assert result.is_mount is (expected_kind == "found")
    assert result.mount_index == expected_mount_index
    assert result.matched_prefix_len == expected_prefix_len
    assert result.params == expected_params


@pytest.mark.parametrize(
    ("method", "path", "expected_kind", "expected_handler_id", "expected_allowed"),
    [
        ("GET", "/users/", "found", 1, []),
        ("GET", "/users//", "found", 1, []),
        ("GET", "/users///", "found", 1, []),
        ("GET", "/p/1/", "found", 2, []),
        ("GET", "/files/a/b/", "found", 3, []),
        ("GET", "/files/readme/", "found", 4, []),
        ("POST", "/postonly/", "found", 5, []),
        ("GET", "/strict", "found", 7, []),
        ("GET", "/strict/", "found", 6, []),
        ("GET", "/strict//", "found", 6, []),
        ("GET", "/only/", "found", 9, []),
        ("GET", "/onlyslash//", "found", 8, []),
        ("GET", "/files/", "not_found", None, []),
        ("GET", "/files//", "not_found", None, []),
        ("GET", "/", "not_found", None, []),
        ("GET", "//", "not_found", None, []),
        ("GET", "/onlyslash", "not_found", None, []),
        ("POST", "/users/", "method_not_allowed", None, ["GET"]),
        ("GET", "/postonly/", "method_not_allowed", None, ["POST"]),
    ],
)
def test_resolve_folds_trailing_and_repeated_slashes(
    method: str,
    path: str,
    expected_kind: str,
    expected_handler_id: int | None,
    expected_allowed: list[str],
) -> None:
    """Trailing and repeated slashes fold onto canonical routes unless an explicit slash route exists."""
    result = _trailing_slash_native_router().resolve(method, path)
    assert result.kind == expected_kind
    assert result.handler_id == expected_handler_id
    assert result.allowed_methods == expected_allowed


def test_resolve_drops_trailing_slashes_from_catch_all_capture() -> None:
    """A catch-all route captures the trailing segment path without trailing slashes."""
    result = _trailing_slash_native_router().resolve("GET", "/files/a/b//")
    assert result.kind == "found"
    assert result.handler_id == 3
    assert result.params == [("rest", "a/b")]


@pytest.mark.parametrize(
    ("raw_path", "expected"),
    [
        ("", "/"),
        ("/", "/"),
        ("///", "/"),
        ("/users//42/", "/users/42"),
        ("/strict/", "/strict"),
        ("//api///v1//items///", "/api/v1/items"),
    ],
)
def test_normalize_request_path_edge_cases(raw_path: str, expected: str) -> None:
    """``normalize_request_path`` collapses repeated slashes and strips non-root trailing slashes."""
    assert normalize_request_path(raw_path) == expected


@pytest.mark.parametrize(
    ("action", "target"),
    [
        ("route", "/items/{id:}"),
        ("route", "/items/{id:bad type}"),
        ("mount", "/tenants/{*rest}"),
    ],
)
def test_router_rejects_invalid_route_and_mount_syntax(action: str, target: str) -> None:
    """Malformed parameter types and catch-all mount prefixes raise ``ValueError``."""
    router = NativeRouter()
    with pytest.raises(ValueError):
        if action == "route":
            router.add_route("GET", target, 1)
        else:
            router.add_mount(target, 0)
