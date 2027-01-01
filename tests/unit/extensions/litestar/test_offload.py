"""Unit tests for zero-GIL Rust offload of Litestar v2/v3 Compression, CORS, StaticFiles, and OpenAPI."""

import inspect
import warnings
from collections.abc import Callable, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import msgspec
import pytest

from vertebra.extensions.litestar.offload import (
    CorsOffloadSpec,
    OffloadPlan,
    OpenApiOffloadSpec,
    evaluate_cors_preflight,
    evaluate_cors_response_headers,
    evaluate_openapi_cache_request,
    get_handler_guards,
    get_handler_middleware,
    get_handler_opt,
    offload_middlewares,
)
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json


def _load_litestar_offload_primitives() -> tuple[
    Any, Callable[..., Callable[[Callable[..., Any]], Any]], Any, Any, Any
]:
    """Load Litestar offload classes or fallback stubs when optional extra is absent."""
    litestar_mod = import_optional("litestar")
    comp_mod = import_optional("litestar.config.compression")
    cors_mod = import_optional("litestar.config.cors")
    static_mod = import_optional("litestar.static_files")
    if litestar_mod is not None and comp_mod is not None and cors_mod is not None and static_mod is not None:
        return (
            litestar_mod.Litestar,
            litestar_mod.get,
            comp_mod.CompressionConfig,
            cors_mod.CORSConfig,
            static_mod.create_static_files_router,
        )

    class CompressionConfigStub(msgspec.Struct, frozen=True, gc=False):
        backend: str = "gzip"
        minimum_size: int = 500
        gzip_compress_level: int = 6
        brotli_quality: int = 4
        zstd_compress_level: int = 3
        exclude: Sequence[str] | str | None = None
        exclude_opt_key: str | None = None

    class CORSConfigStub(msgspec.Struct, frozen=True, gc=False):
        allow_origins: Sequence[str] = ("*",)
        allow_methods: Sequence[str] = ("*",)
        allow_headers: Sequence[str] = ("*",)
        allow_credentials: bool = False
        expose_headers: Sequence[str] = ()
        max_age: int = 600
        allow_origin_regex: str | None = None

    def get_stub(
        path: str, *, opt: dict[str, Any] | None = None, **_kwargs: Any
    ) -> Callable[[Callable[..., Any]], Any]:
        def wrap(fn: Callable[..., Any]) -> Any:
            return SimpleNamespace(
                paths={path},
                http_methods={"GET"},
                fn=fn,
                guards=(),
                middleware=(),
                opt=dict(opt or {}),
            )

        return wrap

    def create_static_files_router_stub(
        *,
        path: str,
        directories: Sequence[str | Path],
        html_mode: bool = False,
        send_as_attachment: bool = False,
        headers: dict[str, str] | None = None,
        file_system: Any = None,
    ) -> Any:
        resolved_directories = [Path(d) for d in directories]

        async def _handle() -> bytes:
            _ = (resolved_directories, file_system, html_mode, send_as_attachment, headers)
            return b""

        normalized = "/" + path.strip("/") + "/{file_path:path}"
        return SimpleNamespace(
            paths={normalized},
            http_methods={"GET"},
            fn=_handle,
            guards=(),
            middleware=(),
            opt={},
        )

    class _AsgiRouterStub:
        def __init__(self, app: Any) -> None:
            self._app = app
            self._registered_routes: set[Any] = set()
            self._plain_routes: set[str] = set()
            self._mount_routes: dict[str, Any] = {}
            self._trie_initialized = True
            self.root_route_map_node = SimpleNamespace(asgi_handlers={}, children={}, path_param_node=None)
            self.construct_routing_trie()

        def construct_routing_trie(self) -> None:
            has_comp = getattr(self._app, "compression_config", None) is not None
            handlers: dict[str, Any] = {}
            for route in self._app.routes:
                label = "CompressionMiddleware(handler)" if has_comp else "RouteHandler(handler)"
                handlers[route.path] = SimpleNamespace(asgi_handler=label)
            self.root_route_map_node = SimpleNamespace(
                asgi_handlers=handlers,
                children={},
                path_param_node=None,
            )

    class LitestarStub:
        def __init__(
            self,
            route_handlers: Sequence[Any] | None = None,
            *,
            compression_config: Any = None,
            cors_config: Any = None,
            **_kwargs: Any,
        ) -> None:
            self.compression_config = compression_config
            self.cors_config = cors_config
            self.before_send = None
            self.state: dict[str, Any] = {}
            by_path: dict[str, dict[str, Any]] = {}
            for handler in route_handlers or ():
                for path in getattr(handler, "paths", ("/",)):
                    method_map = by_path.setdefault(path, {})
                    for method in getattr(handler, "http_methods", ("GET",)):
                        method_map[method] = handler
            self.routes = [
                SimpleNamespace(path=path, route_handler_map=method_map, path_parameters=())
                for path, method_map in by_path.items()
            ]
            self.openapi_config = SimpleNamespace(path="/schema")
            self.openapi_schema = SimpleNamespace(
                to_schema=lambda: {
                    "openapi": "3.1.0",
                    "paths": {r.path: {} for r in self.routes},
                }
            )
            self.asgi_router = _AsgiRouterStub(self)
            self.asgi_handler = self._create_asgi_handler()

        def _create_asgi_handler(self) -> Any:
            return self.asgi_router

    return (
        LitestarStub,
        get_stub,
        CompressionConfigStub,
        CORSConfigStub,
        create_static_files_router_stub,
    )


Litestar, get, CompressionConfig, CORSConfig, create_static_files_router = _load_litestar_offload_primitives()


def _collect_trie_handler_reprs(app: Any) -> list[str]:
    """Collect string representations of all compiled ASGI handlers in the routing trie."""
    seen: list[str] = []
    stack = [app.asgi_router.root_route_map_node]
    while stack:
        node = stack.pop()
        for entry in getattr(node, "asgi_handlers", {}).values():
            asgi_fn = entry[0] if isinstance(entry, tuple) else getattr(entry, "asgi_handler", entry)
            seen.append(repr(asgi_fn))
        children = getattr(node, "children", None) or {}
        stack.extend(children.values())
        child = getattr(node, "path_param_node", None)
        if child is not None:
            stack.append(child)
    return seen


def test_offload_compression_strips_python_middleware_across_v2_and_v3() -> None:
    """Verify offload_litestar_middlewares extracts CompressionConfig and rebuilds the trie without CompressionMiddleware."""

    @get("/payload", sync_to_thread=False)
    def get_payload() -> dict[str, str]:
        return {"message": "x" * 1024}

    @get("/uncompressed", opt={"exclude_from_compression": True}, sync_to_thread=False)
    def get_uncompressed() -> dict[str, str]:
        return {"message": "raw"}

    app = Litestar(
        route_handlers=[get_payload, get_uncompressed],
        compression_config=CompressionConfig(
            backend="gzip",
            minimum_size=256,
            gzip_compress_level=6,
            exclude=["/healthz"],
            exclude_opt_key="exclude_from_compression",
        ),
    )

    plan: OffloadPlan = offload_middlewares(app)
    assert plan.compression is not None
    assert plan.compression.backend == "gzip"
    assert plan.compression.minimum_size == 256
    assert plan.compression.gzip_compress_level == 6
    assert "/healthz" in plan.compression.exclude_patterns
    assert "/uncompressed" in plan.compression.excluded_paths
    assert app.compression_config is None

    trie_reprs = _collect_trie_handler_reprs(app)
    assert not any("CompressionMiddleware" in item for item in trie_reprs)


def test_offload_cors_preflight_and_response_headers() -> None:
    """Verify CORSConfig extraction and Rust-equivalent preflight/response header evaluation."""

    @get("/items", sync_to_thread=False)
    def list_items() -> list[str]:
        return ["a", "b"]

    app = Litestar(
        route_handlers=[list_items],
        cors_config=CORSConfig(
            allow_origins=["https://app.example.com"],
            allow_methods=["GET", "POST"],
            allow_headers=["Authorization", "Content-Type"],
            allow_credentials=True,
            expose_headers=["X-Request-Id"],
            max_age=600,
        ),
    )

    plan = offload_middlewares(app)
    assert isinstance(plan.cors, CorsOffloadSpec)
    assert plan.cors.allow_origins == ("https://app.example.com",)
    assert plan.cors.allow_credentials is True

    status, preflight_headers = evaluate_cors_preflight(
        plan.cors,
        origin="https://app.example.com",
        access_control_request_method="POST",
        access_control_request_headers="Authorization",
    )
    assert status == 204
    header_map = dict(preflight_headers)
    assert header_map["access-control-allow-origin"] == "https://app.example.com"
    assert header_map["access-control-allow-credentials"] == "true"
    assert header_map["access-control-max-age"] == "600"

    resp_headers = dict(evaluate_cors_response_headers(plan.cors, origin="https://app.example.com"))
    assert resp_headers["access-control-allow-origin"] == "https://app.example.com"
    assert resp_headers["access-control-expose-headers"] == "X-Request-Id"

    bad_method_status, bad_method_headers = evaluate_cors_preflight(
        plan.cors,
        origin="https://app.example.com",
        access_control_request_method="DELETE",
    )
    assert bad_method_status == 400
    assert dict(bad_method_headers)["vary"] == "Origin, Access-Control-Request-Method, Access-Control-Request-Headers"

    regex_spec = CorsOffloadSpec(
        allow_origins=(),
        allow_methods=("GET", "POST"),
        allow_headers=("Authorization",),
        allow_credentials=True,
        expose_headers=(),
        max_age=300,
        allow_origin_regex=r"https://[a-z0-9-]+\.example\.com",
    )
    regex_status, regex_preflight_headers = evaluate_cors_preflight(
        regex_spec,
        origin="https://tenant-1.example.com",
        access_control_request_method="GET",
    )
    assert regex_status == 204
    assert dict(regex_preflight_headers)["access-control-allow-origin"] == "https://tenant-1.example.com"
    assert evaluate_cors_response_headers(regex_spec, origin="https://evil.other.org") == [("vary", "Origin")]


def test_offload_static_files_from_create_static_files_router(tmp_path: Path) -> None:
    """Verify static mount extraction from create_static_files_router handler closures."""
    assets_dir = tmp_path / "public"
    assets_dir.mkdir()
    (assets_dir / "app.js").write_text("console.log('ok');", encoding="utf-8")

    static_router = create_static_files_router(
        path="/static",
        directories=[assets_dir],
        html_mode=True,
    )
    app = Litestar(route_handlers=[static_router])

    plan = offload_middlewares(app)
    assert len(plan.static_mounts) == 1
    mount = plan.static_mounts[0]
    assert mount.path_prefix == "/static"
    assert str(assets_dir.resolve()) in mount.directories
    assert mount.html_mode is True


def test_offload_openapi_schema_etag_and_304() -> None:
    """Verify OpenAPI schema is pre-rendered once at startup with ETag and 304 Not Modified support."""

    @get("/widgets", sync_to_thread=False)
    def get_widgets() -> list[dict[str, Any]]:
        return [{"id": 1}]

    app = Litestar(route_handlers=[get_widgets])
    plan = offload_middlewares(app)

    assert isinstance(plan.openapi, OpenApiOffloadSpec)
    assert plan.openapi.schema_path == "/schema/openapi.json"
    assert plan.openapi.etag.startswith('"')
    assert b'"/widgets"' in plan.openapi.body

    status_200, headers_200, body_200 = evaluate_openapi_cache_request(plan.openapi, if_none_match=None)
    assert status_200 == 200
    assert body_200 == plan.openapi.body
    assert dict(headers_200)["etag"] == plan.openapi.etag

    status_304, _headers_304, body_304 = evaluate_openapi_cache_request(
        plan.openapi,
        if_none_match=plan.openapi.etag,
    )
    assert status_304 == 304
    assert body_304 == b""


def test_offload_plan_to_server_config_matches_rust_offload_schema(tmp_path: Path) -> None:
    """Verify LitestarOffloadPlan.to_server_config exports JSON matching vertebra-http OffloadPlanPayload."""
    assets_dir = tmp_path / "assets"
    assets_dir.mkdir()
    (assets_dir / "bundle.js").write_text("export default 1;", encoding="utf-8")

    @get("/items", sync_to_thread=False)
    def get_items() -> list[str]:
        return ["a"]

    @get("/raw", opt={"exclude_from_compression": True}, sync_to_thread=False)
    def get_raw() -> str:
        return "raw"

    static_router = create_static_files_router(
        path="/static",
        directories=[assets_dir],
        html_mode=True,
    )
    comp_kwargs: dict[str, Any] = {
        "backend": "zstd",
        "minimum_size": 256,
        "exclude": ["/healthz"],
        "exclude_opt_key": "exclude_from_compression",
    }
    if "zstd_compress_level" in inspect.signature(CompressionConfig).parameters:
        comp_kwargs["zstd_compress_level"] = 5

    app = Litestar(
        route_handlers=[get_items, get_raw, static_router],
        compression_config=CompressionConfig(**comp_kwargs),
        cors_config=CORSConfig(
            allow_origins=["https://app.example.com"],
            allow_methods=["GET", "POST"],
            allow_headers=["Authorization"],
            allow_credentials=True,
            expose_headers=["X-Trace-Id"],
            max_age=600,
        ),
    )

    plan = offload_middlewares(app)
    cfg = plan.to_server_config()
    raw_json = plan.to_server_config_json()
    assert decode_json(raw_json) == cfg

    assert cfg["compression"]["backend"] == "zstd"
    assert cfg["compression"]["minimum_size"] == 256
    expected_zstd = 5 if "zstd_compress_level" in comp_kwargs else 3
    assert cfg["compression"]["zstd_level"] == expected_zstd
    assert "/healthz" in cfg["compression"]["exclude_patterns"]
    assert "/raw" in cfg["compression"]["excluded_paths"]

    assert cfg["cors"]["allow_origins"] == ["https://app.example.com"]
    assert cfg["cors"]["allow_methods"] == ["GET", "POST"]
    assert cfg["cors"]["allow_credentials"] is True
    assert cfg["cors"]["max_age"] == 600

    assert len(cfg["static_mounts"]) == 1
    assert cfg["static_mounts"][0]["path_prefix"] == "/static"
    assert str(assets_dir.resolve()) in cfg["static_mounts"][0]["directories"]
    assert cfg["static_mounts"][0]["html_mode"] is True

    assert cfg["openapi"]["schema_path"] == "/schema/openapi.json"
    assert isinstance(cfg["openapi"]["body"], str)
    assert '"/items"' in cfg["openapi"]["body"]


def test_v3_flattened_handler_skips_deprecated_resolve_methods_and_filters_compression_backends() -> None:
    """Verify v3 flattened handlers without ownership_layers skip deprecated resolve_* calls and reject unknown codecs."""

    class _FlattenedV3Handler:
        def __init__(self) -> None:
            self.guards = ("g1",)
            self.middleware = ("m1",)
            self.opt = {"fast": True}

        def resolve_guards(self) -> tuple[str, ...]:
            warnings.warn("resolve_guards is deprecated in Litestar v3", DeprecationWarning, stacklevel=2)
            raise AssertionError("v3 flattened handler must not call deprecated resolve_guards")

        def resolve_middleware(self) -> tuple[str, ...]:
            warnings.warn("resolve_middleware is deprecated in Litestar v3", DeprecationWarning, stacklevel=2)
            raise AssertionError("v3 flattened handler must not call deprecated resolve_middleware")

        def resolve_opts(self) -> dict[str, Any]:
            warnings.warn("resolve_opts is deprecated in Litestar v3", DeprecationWarning, stacklevel=2)
            raise AssertionError("v3 flattened handler must not call deprecated resolve_opts")

    v3_handler = _FlattenedV3Handler()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert get_handler_guards(v3_handler) == ("g1",)
        assert get_handler_middleware(v3_handler) == ("m1",)
        assert get_handler_opt(v3_handler) == {"fast": True}
    assert caught == []

    @get("/custom-codec", sync_to_thread=False)
    def custom_codec_route() -> dict[str, str]:
        return {"ok": "custom"}

    unsupported_app = Litestar(
        route_handlers=[custom_codec_route],
        compression_config=CompressionConfig(backend="lz4", minimum_size=128),
    )
    unsupported_plan = offload_middlewares(unsupported_app)
    assert unsupported_plan.compression is None
    assert unsupported_app.compression_config is not None

    br_app = Litestar(
        route_handlers=[custom_codec_route],
        compression_config=CompressionConfig(backend="br", minimum_size=128),
    )
    br_plan = offload_middlewares(br_app)
    assert br_plan.compression is not None
    assert br_plan.compression.backend == "brotli"


def test_v2_inplace_resolve_opts_and_v3_zstd_compress_level_extraction() -> None:
    """Verify _get_handler_opt handles Litestar v2 resolve_opts() -> None and zstd_compress_level extraction."""

    class _V2InPlaceOptsHandler:
        def __init__(self) -> None:
            self.ownership_layers = (SimpleNamespace(opt={"exclude_from_compression": True}),)
            self.opt: dict[str, Any] = {}
            self.guards = ()
            self.middleware = ()

        def resolve_opts(self) -> None:
            merged: dict[str, Any] = {}
            for layer in self.ownership_layers:
                merged.update(getattr(layer, "opt", None) or {})
            self.opt = merged

    v2_handler = _V2InPlaceOptsHandler()
    assert get_handler_opt(v2_handler) == {"exclude_from_compression": True}

    v2_app = SimpleNamespace(
        compression_config=SimpleNamespace(
            backend="zstd",
            minimum_size=128,
            zstd_compress_level=7,
            exclude=None,
            exclude_opt_key="exclude_from_compression",
        ),
        cors_config=None,
        before_send=None,
        state={},
        routes=[SimpleNamespace(path="/v2-opt-skip", route_handler_map={"GET": v2_handler}, path_parameters=())],
        asgi_router=None,
    )
    v2_plan = offload_middlewares(v2_app)
    assert v2_plan.compression is not None
    assert v2_plan.compression.zstd_level == 7
    assert v2_plan.compression.excluded_paths == ("/v2-opt-skip",)

    legacy_zstd_app = SimpleNamespace(
        compression_config=SimpleNamespace(
            backend="zstd",
            minimum_size=128,
            zstd_level=4,
            exclude=None,
            exclude_opt_key=None,
        ),
        cors_config=None,
        before_send=None,
        state={},
        routes=[],
        asgi_router=None,
    )
    legacy_plan = offload_middlewares(legacy_zstd_app)
    assert legacy_plan.compression is not None
    assert legacy_plan.compression.zstd_level == 4


def test_is_default_local_filesystem_rejects_non_local_adapters() -> None:
    """FileSystemAdapter wrapping non-local filesystems must never be treated as a default local filesystem."""
    from litestar import file_system as fs_mod
    from litestar.file_system import BaseLocalFileSystem

    from vertebra.extensions.litestar.offload import is_default_local_filesystem
    from vertebra.extensions.litestar.store import ObjectStoreFileSystemAdapter

    fs_adapter_cls: Any = getattr(fs_mod, "FileSystemAdapter", None)

    assert is_default_local_filesystem(None) is True
    assert is_default_local_filesystem(BaseLocalFileSystem()) is True
    if fs_adapter_cls is not None:
        assert is_default_local_filesystem(fs_adapter_cls(BaseLocalFileSystem())) is True

    obj_fs = ObjectStoreFileSystemAdapter("memory://")
    assert is_default_local_filesystem(obj_fs) is False
    if fs_adapter_cls is not None:
        assert is_default_local_filesystem(fs_adapter_cls(cast("Any", obj_fs))) is False

    class _CustomSubFS(BaseLocalFileSystem):
        pass

    assert is_default_local_filesystem(_CustomSubFS()) is False
    if fs_adapter_cls is not None:
        assert is_default_local_filesystem(fs_adapter_cls(_CustomSubFS())) is False


def test_static_and_openapi_offload_skip_hooks_disabled_endpoints_and_guards(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    """Static offload skips app hooks; OpenAPI offload checks enabled_endpoints and guards; CORS strips when active."""
    from litestar.openapi.config import OpenAPIConfig

    from vertebra.extensions.litestar.plugin import VertebraPlugin

    assets_dir = tmp_path / "assets"
    assets_dir.mkdir()
    (assets_dir / "a.txt").write_text("ok", encoding="utf-8")
    static_router = create_static_files_router(path="/static", directories=[assets_dir])

    app_with_hook = Litestar(route_handlers=[static_router], before_request=lambda _req: None)
    assert offload_middlewares(app_with_hook).static_mounts == ()

    @get("/ping", sync_to_thread=False)
    def ping() -> str:
        return "pong"

    if "enabled_endpoints" in inspect.signature(OpenAPIConfig).parameters:
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message=r".*enabled_endpoints.*", category=DeprecationWarning)
            app_no_json = Litestar(
                route_handlers=[ping],
                openapi_config=OpenAPIConfig(title="T", version="1", enabled_endpoints={"swagger"}),
            )
    else:
        from litestar import Router

        app_no_json = Litestar(
            route_handlers=[ping],
            openapi_config=OpenAPIConfig(
                title="T",
                version="1",
                openapi_router=Router(path="/schema", route_handlers=[], guards=[lambda _conn, _handler: None]),
            ),
        )
    assert offload_middlewares(app_no_json).openapi is None

    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")

    class AutowirePlugin:
        __slots__ = ("called",)

        def __init__(self) -> None:
            self.called = 0

        def on_app_init(self, app_config: Any) -> Any:
            self.called += 1
            return app_config

    slotted_aw = AutowirePlugin()
    vtb_plugin = VertebraPlugin()
    app_cors = Litestar(
        route_handlers=[ping],
        cors_config=CORSConfig(allow_origins=["https://app.example.com"], allow_credentials=True),
        plugins=[vtb_plugin, slotted_aw],
    )
    assert app_cors.cors_config is None
    assert vtb_plugin.offload_plan is not None and vtb_plugin.offload_plan.cors is not None
    assert slotted_aw.called >= 1


@pytest.mark.parametrize(
    ("fs_kind", "expected"),
    [
        ("registry_key", False),
        ("sync_wrapper_local", True),
        ("async_wrapper_base_local", True),
        ("sync_wrapper_custom", False),
        ("async_wrapper_none", False),
        ("wrapper_cycle", False),
    ],
)
def test_is_default_local_filesystem_v3_wrappers_and_keys(fs_kind: str, expected: bool) -> None:
    """String registry keys fail closed and Litestar 3 Fsspec wrappers unwrap cleanly with cycle protection."""
    from vertebra.extensions.litestar.offload import is_default_local_filesystem

    class FsspecSyncWrapper:
        __module__ = "litestar.file_system"

        def __init__(self, wrapped_fs: Any) -> None:
            self.wrapped_fs = wrapped_fs

    class FsspecAsyncWrapper:
        __module__ = "litestar.file_system"

        def __init__(self, wrapped_fs: Any) -> None:
            self.wrapped_fs = wrapped_fs

    class LocalFileSystem:
        __module__ = "fsspec.implementations.local"

    class BaseLocalFileSystem:
        __module__ = "litestar.file_system"

    class CustomFS:
        __module__ = "custom.fs"

    fs: Any
    if fs_kind == "registry_key":
        fs = "default"
    elif fs_kind == "sync_wrapper_local":
        fs = FsspecSyncWrapper(LocalFileSystem())
    elif fs_kind == "async_wrapper_base_local":
        fs = FsspecAsyncWrapper(BaseLocalFileSystem())
    elif fs_kind == "sync_wrapper_custom":
        fs = FsspecSyncWrapper(CustomFS())
    elif fs_kind == "async_wrapper_none":
        fs = FsspecAsyncWrapper(None)
    else:
        first = FsspecSyncWrapper(None)
        second = FsspecAsyncWrapper(first)
        first.wrapped_fs = second
        fs = first

    assert is_default_local_filesystem(fs) is expected


@pytest.mark.parametrize(
    ("source", "allow_symlinks", "expected_follow"),
    [
        ("v2_config", None, False),
        ("v2_config", True, True),
        ("router_sf", False, False),
        ("router_sf", True, True),
        ("router_freevars", None, False),
        ("router_freevars", True, True),
    ],
)
def test_extract_static_mounts_propagates_allow_symlinks_and_bare_handler(
    tmp_path: Path,
    source: str,
    allow_symlinks: bool | None,
    expected_follow: bool,
) -> None:
    """Static offload propagates allow_symlinks_outside_directory and supports bare HTTPRouteHandler map entries."""
    from vertebra.extensions.litestar.offload import _extract_static_mounts

    assets_dir = tmp_path / "assets"
    assets_dir.mkdir()
    static_files_config: tuple[Any, ...] = ()
    routes: list[Any] = []

    if source == "v2_config":
        attrs: dict[str, Any] = {"path": "/static", "directories": [assets_dir], "file_system": None}
        if allow_symlinks is not None:
            attrs["allow_symlinks_outside_directory"] = allow_symlinks
        static_files_config = (SimpleNamespace(**attrs),)
    elif source == "router_sf":
        static_files = SimpleNamespace(
            directories=[assets_dir],
            is_html_mode=False,
            send_as_attachment=False,
            headers={},
            file_system=None,
            allow_symlinks_outside_directory=bool(allow_symlinks),
        )

        async def _handle() -> bytes:
            _ = static_files
            return b""

        bare_handler = SimpleNamespace(fn=_handle, guards=(), middleware=(), before_request=None, after_request=None)
        routes.append(SimpleNamespace(path="/static/{file_path:path}", route_handler_map={"GET": bare_handler}))
    else:
        resolved_directories = [assets_dir]
        allow_symlinks_outside_directory = bool(allow_symlinks)

        async def _handle() -> bytes:
            _ = (resolved_directories, allow_symlinks_outside_directory)
            return b""

        bare_handler = SimpleNamespace(fn=_handle, guards=(), middleware=(), before_request=None, after_request=None)
        routes.append(SimpleNamespace(path="/static/{file_path:path}", route_handler_map={"GET": bare_handler}))

    app = SimpleNamespace(
        before_request=None,
        after_request=None,
        before_send=None,
        static_files_config=static_files_config,
        routes=routes,
    )
    mounts = _extract_static_mounts(app)
    assert len(mounts) == 1
    assert mounts[0].follow_symlinks is expected_follow


@pytest.mark.parametrize("scope_mode", ["http", "websocket_only", "define_middleware"])
def test_asgi_middleware_guards_compression_cors_and_static_offload(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    scope_mode: str,
) -> None:
    """HTTP app middleware (including ASGIMiddleware) prevents offload from bypassing it."""
    from litestar.enums import ScopeType
    from litestar.middleware import ASGIMiddleware, DefineMiddleware

    from vertebra.extensions.litestar.plugin import VertebraPlugin

    class _HttpGuardMiddleware(ASGIMiddleware):
        scopes = (ScopeType.HTTP,)

        async def handle(self, scope: Any, receive: Any, send: Any, next_app: Any) -> None:
            _ = scope
            await next_app(scope, receive, send)

    class _WsOnlyMiddleware(ASGIMiddleware):
        scopes = (ScopeType.WEBSOCKET,)

        async def handle(self, scope: Any, receive: Any, send: Any, next_app: Any) -> None:
            _ = scope
            await next_app(scope, receive, send)

    class _RawFactoryMiddleware:
        def __init__(self, app: Any) -> None:
            self.app = app

        async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
            await self.app(scope, receive, send)

    assets_dir = tmp_path / "static"
    assets_dir.mkdir()
    (assets_dir / "file.txt").write_text("hi", encoding="utf-8")

    @get("/data", sync_to_thread=False)
    def data_route() -> dict[str, str]:
        return {"ok": "yes"}

    mw: Any
    if scope_mode == "http":
        mw = _HttpGuardMiddleware()
    elif scope_mode == "websocket_only":
        mw = _WsOnlyMiddleware()
    else:
        mw = DefineMiddleware(_RawFactoryMiddleware)

    monkeypatch.setenv("VERTEBRA_SERVER_ACTIVE", "1")
    plugin = VertebraPlugin()
    app = Litestar(
        route_handlers=[data_route, create_static_files_router(path="/static", directories=[assets_dir])],
        compression_config=CompressionConfig(backend="gzip", minimum_size=128),
        cors_config=CORSConfig(allow_origins=["https://app.example.com"]),
        middleware=[mw],
        plugins=[plugin],
    )

    plan = offload_middlewares(app)
    if scope_mode == "websocket_only":
        assert plan.compression is not None
        assert plan.cors is not None
        assert len(plan.static_mounts) == 1
        assert app.compression_config is None
        assert app.cors_config is None
    else:
        assert plan.compression is None
        assert plan.cors is None
        assert plan.static_mounts == ()
        assert app.compression_config is not None
        assert app.cors_config is not None
