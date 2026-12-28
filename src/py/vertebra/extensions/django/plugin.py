"""VertebraPlugin, VertebraConfig, Vite bridge attachment, and template bridge for Django."""

import contextlib
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra._vertebra import Request, Response, WsgiEnviron, run_wsgi_callable
from vertebra.extensions.django.drf import apply_drf_acceleration
from vertebra.extensions.django.fastpath import DirectRouteDispatcher, dispatch_django_direct, http_status_line
from vertebra.extensions.django.mcp import ToolRegistry, WsgiMCPApp, attach_mcp_routes
from vertebra.extensions.django.ninja import apply_ninja_acceleration
from vertebra.extensions.django.offload import offload_middlewares
from vertebra.extensions.django.openapi import attach_openapi_docs, extract_openapi_schema
from vertebra.extensions.django.router import RouteCompiler
from vertebra.framework.frontend.vite import (
    ViteBridge,
    ViteConfig,
    get_active_vite_bridge,
    register_vite_bridge,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_optional

if TYPE_CHECKING:
    from vertebra.extensions.django.mcp import MCPConfig
    from vertebra.extensions.django.offload import OffloadPlan
    from vertebra.extensions.django.openapi import OpenAPIConfig
    from vertebra.extensions.django.router import CompiledRouter

__all__ = (
    "TemplateBridge",
    "VertebraConfig",
    "VertebraPlugin",
    "attach_vite",
)

_UNSUPPORTED_VERTEBRA_BACKENDS: tuple[str, ...] = ()


class VertebraConfig(msgspec.Struct, frozen=True):
    """Configuration for the Vertebra Django extension."""

    root_urlconf: str | None = None
    compile_routes: bool = True
    enable_fastpath: bool = True
    offload_middlewares: bool = True
    accelerate_ninja: bool = True
    accelerate_drf: bool = True
    openapi: "OpenAPIConfig | None" = None
    mcp: "MCPConfig | None" = None
    vite: ViteConfig | None = None


def attach_vite(
    target: Any = None,
    config: ViteConfig | None = None,
    *,
    attribute: str = "vite",
    bridge_name: str = "default",
) -> ViteBridge:
    """Create, register, and attach a ``ViteBridge`` to a Django settings or plugin object."""
    bridge = ViteBridge(config or ViteConfig())
    register_vite_bridge(bridge, name=bridge_name)
    if target is not None:
        with contextlib.suppress(AttributeError, TypeError):
            setattr(target, attribute, bridge)
    return bridge


class TemplateBridge:
    """Renders templates via Django's template loader or an explicit Jinja2 environment."""

    __slots__ = ("_default_context", "_jinja_env")

    def __init__(
        self,
        *,
        jinja_env: Any = None,
        default_context: dict[str, Any] | None = None,
    ) -> None:
        self._jinja_env = jinja_env
        self._default_context = dict(default_context or {})

    def build_context(self, context: dict[str, Any] | None = None) -> dict[str, Any]:
        """Merge ``default_context``, Vite helpers, and caller ``context``."""
        bridge = get_active_vite_bridge()
        merged: dict[str, Any] = {
            "vite_hmr_client": bridge.hmr_client_tag,
            "vite_asset": bridge.asset_tags,
            **self._default_context,
        }
        if context:
            merged.update(context)
        return merged

    def render_to_string(
        self,
        template_name: str,
        context: dict[str, Any] | None = None,
        *,
        request: Any = None,
    ) -> str:
        """Render ``template_name`` to an HTML string."""
        ctx = self.build_context(context)
        if self._jinja_env is not None:
            tmpl = self._jinja_env.get_template(template_name)
            return str(tmpl.render(**ctx))
        django_loader = import_optional("django.template.loader")
        if django_loader is not None and hasattr(django_loader, "render_to_string"):
            return str(django_loader.render_to_string(template_name, ctx, request=request))
        msg = "Neither a Jinja2 environment nor django.template.loader is available"
        raise RuntimeError(msg)

    def render_to_response(
        self,
        template_name: str,
        context: dict[str, Any] | None = None,
        *,
        status: int = 200,
        content_type: str = "text/html; charset=utf-8",
        request: Any = None,
    ) -> Response:
        """Render ``template_name`` directly into a Vertebra ``Response``."""
        html = self.render_to_string(template_name, context, request=request)
        return Response(
            status=status,
            headers=[("content-type", content_type)],
            body=html.encode("utf-8"),
        )


class VertebraPlugin:
    """Vertebra integration plugin for Django applications."""

    __slots__ = (
        "_compiler",
        "_config",
        "_fastpath",
        "_mcp_app",
        "_mcp_registry",
        "_offload_bundle",
        "_openapi_schema",
        "_settings",
        "_static_responses",
        "_urlpatterns",
        "_vite_bridge",
        "_wsgi_app",
    )

    def __init__(
        self,
        urlpatterns: list[Any] | None = None,
        config: VertebraConfig | None = None,
        *,
        settings: Any = None,
        wsgi_app: Callable[..., Iterable[bytes]] | None = None,
    ) -> None:
        self._config = config or VertebraConfig()
        self._urlpatterns = urlpatterns
        self._settings = settings
        self._wsgi_app = wsgi_app
        self._compiler: RouteCompiler | None = None
        self._fastpath: DirectRouteDispatcher | None = None
        self._offload_bundle: OffloadPlan | None = None
        self._openapi_schema: dict[str, Any] | None = None
        self._mcp_registry: ToolRegistry | None = None
        self._mcp_app: WsgiMCPApp | None = None
        self._vite_bridge: ViteBridge | None = None
        self._static_responses: dict[str, Response] = {}
        if urlpatterns is not None or settings is not None:
            self.setup(urlpatterns=urlpatterns, settings=settings, wsgi_app=wsgi_app)

    @property
    def config(self) -> VertebraConfig:
        """Active ``VertebraConfig``."""
        return self._config

    @property
    def compiler(self) -> RouteCompiler | None:
        """``RouteCompiler`` instance."""
        return self._compiler

    @property
    def compiled_router(self) -> "CompiledRouter | None":
        """Compiled ``CompiledRouter``."""
        return self._compiler.router if self._compiler is not None else None

    @property
    def fastpath(self) -> DirectRouteDispatcher | None:
        """``DirectRouteDispatcher`` dispatcher."""
        return self._fastpath

    @property
    def __vertebra_fastpath__(self) -> DirectRouteDispatcher | None:
        """``DirectRouteDispatcher`` dispatcher exposed via the canonical attachment attribute."""
        return self._fastpath

    @property
    def offload_bundle(self) -> "OffloadPlan | None":
        """Active ``OffloadPlan``."""
        return self._offload_bundle

    @property
    def openapi_schema(self) -> dict[str, Any] | None:
        """Generated OpenAPI 3.1.0 schema dictionary."""
        return self._openapi_schema

    @property
    def mcp_registry(self) -> ToolRegistry | None:
        """``ToolRegistry`` when MCP is configured."""
        return self._mcp_registry

    @property
    def vite_bridge(self) -> ViteBridge | None:
        """``ViteBridge`` when Vite is configured."""
        return self._vite_bridge

    def setup(
        self,
        urlpatterns: list[Any] | None = None,
        *,
        settings: Any = None,
        wsgi_app: Callable[..., Iterable[bytes]] | None = None,
    ) -> "VertebraPlugin":
        """Compile Django ``urlpatterns``, configure OpenAPI/MCP/Vite, and extract middleware offloads."""
        if urlpatterns is not None:
            self._urlpatterns = urlpatterns
        if settings is not None:
            self._settings = settings
        if wsgi_app is not None:
            self._wsgi_app = wsgi_app

        active_settings = self._settings
        if active_settings is None:
            django_conf = import_optional("django.conf")
            django_settings = getattr(django_conf, "settings", None) if django_conf is not None else None
            if django_settings is not None and getattr(django_settings, "configured", False):
                active_settings = django_settings
        if active_settings is not None:
            self._validate_settings(active_settings)

        if self._config.vite is not None:
            self._vite_bridge = attach_vite(self, self._config.vite)

        if self._config.compile_routes:
            compiler = RouteCompiler()
            if self._urlpatterns is not None:
                compiler.compile_urlpatterns(self._urlpatterns)
            elif self._config.root_urlconf is not None:
                compiler.compile_urlconf(self._config.root_urlconf)
            self._compiler = compiler
            if self._config.enable_fastpath:
                self._fastpath = DirectRouteDispatcher(compiler)

        if self._config.accelerate_drf and active_settings is not None:
            apply_drf_acceleration(active_settings)
        if self._config.accelerate_ninja:
            apply_ninja_acceleration(urlpatterns=self._urlpatterns, settings=active_settings)

        if self._config.mcp is not None:
            mcp_reg, mcp_static = attach_mcp_routes(self._compiler or self._urlpatterns, self._config.mcp)
            self._mcp_registry = mcp_reg
            self._mcp_app = getattr(mcp_reg, "_mcp_app", None)
            self._static_responses.update(mcp_static)

        if self._config.openapi is not None:
            schema, docs_static = attach_openapi_docs(
                self._urlpatterns,
                self._config.openapi,
                compiler=self._compiler,
            )
            self._openapi_schema = schema
            self._static_responses.update(docs_static)
        elif self._compiler is not None:
            self._openapi_schema = extract_openapi_schema(self._compiler)

        if self._config.offload_middlewares:
            openapi_path = self._config.openapi.schema_path if self._config.openapi is not None else "/openapi.json"
            self._offload_bundle = offload_middlewares(
                active_settings,
                openapi_schema=self._openapi_schema,
                openapi_path=openapi_path,
            )

        if active_settings is not None and not isinstance(active_settings, dict):
            with contextlib.suppress(AttributeError, TypeError):
                active_settings._vertebra_plugin = self

        return self

    def wrap_wsgi_application(
        self,
        wsgi_app: Callable[..., Iterable[bytes]],
    ) -> Callable[..., Iterable[bytes]]:
        """Wrap a Django WSGI callable with zero-copy fastpath and static doc/MCP routes."""
        self._wsgi_app = wsgi_app

        def _entry(
            environ: WsgiEnviron | dict[str, Any],
            start_response: Callable[..., Any],
        ) -> Iterable[bytes]:
            path = str(environ.get("PATH_INFO", "/") or "/")
            method = str(environ.get("REQUEST_METHOD", "GET") or "GET").upper()
            if method == "GET" and path in self._static_responses:
                resp = self._static_responses[path]
                headers = [(k.decode("latin-1"), v.decode("latin-1")) for k, v in resp.headers]
                start_response(http_status_line(int(resp.status)), headers)
                return [bytes(resp.body)]
            if self._mcp_app is not None and self._config.mcp is not None and path == self._config.mcp.path:
                return self._mcp_app(environ, start_response)
            if self._fastpath is not None:
                chunks = self._fastpath.dispatch_wsgi(environ, start_response)
                if chunks is not None:
                    return chunks
            return wsgi_app(environ, start_response)

        dyn_entry = cast("Any", _entry)
        dyn_entry.__vertebra_django_plugin__ = self
        return _entry

    def handle_request(self, request: Request) -> Response:
        """Dispatch a Vertebra ``Request`` via static docs/MCP, fastpath, or WSGI fallback."""
        method = request.method.upper()
        path = request.path
        if method == "GET" and path in self._static_responses:
            return self._static_responses[path]
        if self._mcp_app is not None and self._config.mcp is not None and path == self._config.mcp.path:
            return self._mcp_app.handle_vertebra_request(request)
        if self._fastpath is not None:
            matched = self._fastpath.match(method, request.raw_path.decode("latin-1"))
            if matched is not None:
                compiled, params = matched
                if compiled.is_fastpath_eligible and getattr(compiled.callback, "__vertebra_fastpath__", False):
                    fast_resp = dispatch_django_direct(compiled, request, params)
                    if fast_resp is not None:
                        return fast_resp
        if self._wsgi_app is not None:
            environ = request.wsgi_environ()
            return run_wsgi_callable(self._wsgi_app, environ, int(request.request_id))
        return Response(status=404, headers=[("content-type", "text/plain")], body=b"Not Found")

    def _validate_settings(self, settings: Any) -> None:
        """Reject removed Vertebra Django database backends while allowing third-party backends."""
        databases = getattr(settings, "DATABASES", None)
        if databases is None and isinstance(settings, dict):
            databases = settings.get("DATABASES")
        if isinstance(databases, dict):
            for db_cfg in databases.values():
                if isinstance(db_cfg, dict):
                    raw_engine = db_cfg.get("ENGINE", "")
                    engine = str(raw_engine).strip().lower()
                    if not engine.startswith("vertebra."):
                        continue
                    for unsup in _UNSUPPORTED_VERTEBRA_BACKENDS:
                        if unsup in engine:
                            msg = f"Django database backend '{raw_engine}' is unsupported by Vertebra"
                            raise ImproperConfigurationError(msg)
