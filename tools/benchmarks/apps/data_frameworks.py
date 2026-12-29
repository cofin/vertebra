"""Framework baseline benchmark applications backed by the shared ``DataBackend``.

Provides lazy-loaded factories for Litestar, FastAPI, Django, and Flask
exposing identical TechEmpower (``/json``, ``/db``, ``/queries``, ``/updates``,
``/cached-queries``, ``/health``) and object-storage (``GET``/``PUT /object/{key}``)
endpoints. Every optional framework dependency is resolved via ``import_optional``
inside its factory so importing this module never fails when comparator packages
are absent.
"""

import sys
import types
from typing import Annotated, Any, Final

from tools.benchmarks.apps._data_backend import (
    OBJECT_ROUTE_PREFIX,
    DataBackend,
    DataEndpointBundle,
    dispatch_http_async,
    dispatch_http_sync,
    get_default_backend,
)
from vertebra.utils.module_loader import import_optional

__all__ = (
    "SUPPORTED_FRAMEWORK_BASELINES",
    "create_django_app",
    "create_django_wsgi_app",
    "create_fastapi_app",
    "create_flask_app",
    "create_litestar_app",
)

SUPPORTED_FRAMEWORK_BASELINES: Final[tuple[str, ...]] = (
    "litestar",
    "fastapi",
    "django",
    "django_wsgi",
    "flask",
)

_DJANGO_URLCONF_NAME: Final[str] = "_vertebra_bench_django_urls"
_DJANGO_WSGI_URLCONF_NAME: Final[str] = "_vertebra_bench_django_wsgi_urls"
_DJANGO_SETTINGS_KEY: Final[str] = "test-token-placeholder"
_DJANGO_ROUTE_PATHS: Final[tuple[str, ...]] = (
    "json",
    "db",
    "queries",
    "updates",
    "cached-queries",
    "object/<str:key>",
    "health",
)


def create_litestar_app(backend: DataBackend | None = None) -> Any:
    """Create a Litestar ASGI application backed by ``DataBackend``."""
    litestar_mod = _require_framework("litestar", "litestar", "bench-comparators")
    litestar_params = import_optional("litestar.params")
    response_cls = litestar_mod.Response
    request_cls = litestar_mod.Request
    bundle = DataEndpointBundle(
        _resolve_backend(backend),
        lambda content, status_code, media_type: response_cls(
            content=content, status_code=status_code, media_type=media_type
        ),
    )
    handlers = bundle.make_async_core()

    async def put_object_endpoint(key: str, request: Any) -> Any:
        return await bundle.put_payload_async(key, await request.body())

    parameter_cls: Any = getattr(litestar_params, "QueryParameter", None) if litestar_params is not None else None
    path_parameter_cls: Any = getattr(litestar_params, "PathParameter", None) if litestar_params is not None else None
    if parameter_cls is not None:
        handlers["queries"].__annotations__ = {
            "queries": Annotated[str | None, parameter_cls(name="queries", required=False)],
            "return": Any,
        }
        handlers["updates"].__annotations__ = {
            "queries": Annotated[str | None, parameter_cls(name="queries", required=False)],
            "return": Any,
        }
        handlers["cached"].__annotations__ = {
            "count": Annotated[str | None, parameter_cls(name="count", required=False)],
            "return": Any,
        }
    key_annotation: Any = Annotated[str, path_parameter_cls()] if path_parameter_cls is not None else str
    handlers["get_object"].__annotations__ = {"key": key_annotation, "return": Any}
    put_object_endpoint.__annotations__ = {"key": key_annotation, "request": request_cls, "return": Any}

    return litestar_mod.Litestar(
        route_handlers=[
            litestar_mod.get("/json")(handlers["json"]),
            litestar_mod.get("/db")(handlers["db"]),
            litestar_mod.get("/queries")(handlers["queries"]),
            litestar_mod.get("/updates")(handlers["updates"]),
            litestar_mod.get("/cached-queries")(handlers["cached"]),
            litestar_mod.get("/object/{key:str}")(handlers["get_object"]),
            litestar_mod.put("/object/{key:str}")(put_object_endpoint),
            litestar_mod.get("/health")(handlers["health"]),
        ],
        openapi_config=None,
    )


def create_fastapi_app(backend: DataBackend | None = None) -> Any:
    """Create a FastAPI ASGI application backed by ``DataBackend``."""
    fastapi_mod = _require_framework("fastapi", "fastapi", "bench-comparators")
    app = fastapi_mod.FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    response_cls = fastapi_mod.Response
    bundle = DataEndpointBundle(
        _resolve_backend(backend),
        lambda content, status_code, media_type: response_cls(
            content=content, status_code=status_code, media_type=media_type
        ),
    )
    handlers = bundle.make_async_core()

    async def put_object_endpoint(key: str, request: Any) -> Any:
        return await bundle.put_payload_async(key, await request.body())

    put_object_endpoint.__annotations__ = {"key": str, "request": fastapi_mod.Request, "return": Any}
    app.get("/json")(handlers["json"])
    app.get("/db")(handlers["db"])
    app.get("/queries")(handlers["queries"])
    app.get("/updates")(handlers["updates"])
    app.get("/cached-queries")(handlers["cached"])
    app.get("/object/{key}")(handlers["get_object"])
    app.put("/object/{key}")(put_object_endpoint)
    app.get("/health")(handlers["health"])
    return app


def create_django_app(backend: DataBackend | None = None) -> Any:
    """Create a standard Django ASGI application backed by ``DataBackend``."""
    return _create_django_interface_app(backend, is_async=True)


def create_django_wsgi_app(backend: DataBackend | None = None) -> Any:
    """Create a standard sync Django WSGI application backed by ``DataBackend``."""
    return _create_django_interface_app(backend, is_async=False)


def create_flask_app(backend: DataBackend | None = None) -> Any:
    """Create a Flask WSGI application backed by ``DataBackend`` sync methods."""
    flask_mod = _require_framework("flask", "flask", "bench-comparators")
    app = flask_mod.Flask("vertebra_bench_flask")
    response_cls = flask_mod.Response
    flask_request = flask_mod.request
    bundle = DataEndpointBundle(
        _resolve_backend(backend),
        lambda content, status_code, media_type: response_cls(content, status=status_code, mimetype=media_type),
    )
    handlers = bundle.make_sync_core()

    app.add_url_rule("/json", "json_endpoint", handlers["json"])
    app.add_url_rule("/db", "db_endpoint", handlers["db"])
    app.add_url_rule("/queries", "queries_endpoint", lambda: handlers["queries"](flask_request.args.get("queries")))
    app.add_url_rule("/updates", "updates_endpoint", lambda: handlers["updates"](flask_request.args.get("queries")))
    app.add_url_rule(
        "/cached-queries", "cached_queries_endpoint", lambda: handlers["cached"](flask_request.args.get("count"))
    )
    app.add_url_rule("/object/<key>", "get_object_endpoint", handlers["get_object"], methods=["GET"])
    app.add_url_rule(
        "/object/<key>",
        "put_object_endpoint",
        lambda key: bundle.put_payload_sync(key, flask_request.get_data()),
        methods=["PUT"],
    )
    app.add_url_rule("/health", "health_endpoint", handlers["health"])
    return app


def _make_django_view(backend: DataBackend, http_response: Any, *, is_async: bool) -> Any:
    def _route_path(request: Any, key: str | None) -> str:
        return f"{OBJECT_ROUTE_PREFIX}{key}" if key is not None else str(request.path_info)

    if is_async:

        async def _read_body_async(request: Any) -> bytes:
            return bytes(request.body)

        async def _async_view(request: Any, key: str | None = None) -> Any:
            result = await dispatch_http_async(
                backend,
                _route_path(request, key),
                str(request.method),
                str(request.META.get("QUERY_STRING", "")),
                lambda: _read_body_async(request),
            )
            return http_response(result.body, status=result.status, content_type=result.media_type)

        return _async_view

    def _sync_view(request: Any, key: str | None = None) -> Any:
        result = dispatch_http_sync(
            backend,
            _route_path(request, key),
            str(request.method),
            str(request.META.get("QUERY_STRING", "")),
            lambda: bytes(request.body),
        )
        return http_response(result.body, status=result.status, content_type=result.media_type)

    return _sync_view


def _create_django_interface_app(backend: DataBackend | None, *, is_async: bool) -> Any:
    django_mod = _require_framework("django", "django", "bench-comparators")
    django_http = _require_framework("django.http", "django", "bench-comparators")
    django_urls = _require_framework("django.urls", "django", "bench-comparators")
    interface_mod = "django.core.asgi" if is_async else "django.core.wsgi"
    django_iface = _require_framework(interface_mod, "django", "bench-comparators")
    urlconf_name = _DJANGO_URLCONF_NAME if is_async else _DJANGO_WSGI_URLCONF_NAME

    view = _make_django_view(_resolve_backend(backend), django_http.HttpResponse, is_async=is_async)

    class _DjangoURLConfModule(types.ModuleType):
        urlpatterns: list[Any]

    urlconf_module = _DjangoURLConfModule(urlconf_name)
    urlconf_module.urlpatterns = [django_urls.path(route_path, view) for route_path in _DJANGO_ROUTE_PATHS]
    sys.modules[urlconf_name] = urlconf_module

    _ensure_django_settings(root_urlconf=urlconf_name)
    django_apps = _require_framework("django.apps", "django", "bench-comparators")
    if not django_apps.apps.ready:
        django_mod.setup()
    django_urls.clear_url_caches()
    return django_iface.get_asgi_application() if is_async else django_iface.get_wsgi_application()


def _require_framework(module_name: str, package_name: str, dependency_group: str) -> Any:
    module = import_optional(module_name)
    if module is None:
        msg = (
            f"Optional benchmark framework {package_name!r} ({module_name}) is not installed. "
            f"Install it with: uv sync --group {dependency_group}"
        )
        raise ImportError(msg)
    return module


def _resolve_backend(backend: DataBackend | None) -> DataBackend:
    return get_default_backend() if backend is None else backend


def _ensure_django_settings(
    *,
    installed_apps: list[str] | None = None,
    root_urlconf: str | None = None,
) -> Any:
    django_conf = _require_framework("django.conf", "django", "bench-comparators")
    settings = django_conf.settings
    if not settings.configured:
        settings.configure(
            DEBUG=False,
            SECRET_KEY=_DJANGO_SETTINGS_KEY,
            ALLOWED_HOSTS=["*"],
            MIDDLEWARE=[],
            INSTALLED_APPS=installed_apps or [],
            ROOT_URLCONF=root_urlconf or _DJANGO_URLCONF_NAME,
            DATABASES={},
            DEFAULT_CHARSET="utf-8",
        )
    elif root_urlconf is not None:
        settings.ROOT_URLCONF = root_urlconf
    return settings


_LAZY_APP_FACTORIES: Final[dict[str, Any]] = {
    "litestar_app": create_litestar_app,
    "fastapi_app": create_fastapi_app,
    "django_app": create_django_app,
    "django_wsgi_app": create_django_wsgi_app,
    "flask_app": create_flask_app,
}


def __getattr__(name: str) -> Any:
    """Lazily build framework ASGI/WSGI app instances on attribute access."""
    factory = _LAZY_APP_FACTORIES.get(name)
    if factory is not None:
        return factory()
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)
