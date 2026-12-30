"""OpenAPI 3.1/3.2 specification generator and configurable multi-backend documentation portal."""

import dataclasses
import enum
import html
import inspect
import types
import typing
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

import msgspec
from msgspec.inspect import is_struct_type, type_info

from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse, Request, Response
from vertebra.di import (
    DEFAULT_SCOPES,
    DependencyKey,
    DIContext,
    DIGraphError,
    DIRegistry,
    Provider,
    coerce_dependencies,
    inspect_callable_bindings,
)
from vertebra.framework._openapi_pydantic import (
    SchemaMode,
    build_pydantic_json_schemas,
    is_pydantic_schema_type,
)
from vertebra.framework.app import State, Vertebra
from vertebra.framework.app.routing import join_mount_prefix, join_route_path, normalize_mount_prefix
from vertebra.framework.frontend.assets import escape_html_json
from vertebra.framework.params import (
    BodyKwarg,
    ParamDeclaration,
    ParameterKwarg,
    RawBody,
    apply_layer_parameters,
    extract_param_declaration,
    merge_parameter_kwargs,
)
from vertebra.framework.params.declaration import attach_merged_meta
from vertebra.framework.plugins import (
    DIPlugin,
    FieldDefinition,
    InitPlugin,
    MsgspecDIPlugin,
    OpenAPISchemaPlugin,
    ReceiveRoutePlugin,
)
from vertebra.framework.routing.router import (
    WEBSOCKET_METHOD,
    Controller,
    ParamSpec,
    PathParamConverter,
    ResponseSpec,
    Route,
    Router,
    compile_path_template,
    get_path_converter,
    normalize_path,
)
from vertebra.framework.security import AuthorizationSnapshot, Principal, SecurityContext
from vertebra.framework.security.guards import compile_guard_plans
from vertebra.framework.security.policy import (
    RUNTIME_PLAN_OPT_KEY,
    AuthenticationMechanism,
    SecurityRuntimePlan,
)
from vertebra.server.routing.paths import make_handler_id
from vertebra.typing import Empty
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json, format_json, schema_components
from vertebra.utils.type_guards import unwrap_type_alias

if TYPE_CHECKING:
    from vertebra.framework.config import AppConfig
    from vertebra.framework.params import ParamKey

__all__ = (
    "AsyncAPIDocsConfig",
    "DocsBackendType",
    "ElementsDocsConfig",
    "OpenAPIConfig",
    "OpenAPIPlugin",
    "OpenAPISpecBuilder",
    "RapiDocDocsConfig",
    "RedocDocsConfig",
    "ResponseSpec",
    "ScalarDocsConfig",
    "ScalarSpecSource",
    "SwaggerDocsConfig",
    "render_asyncapi_html",
    "render_elements_html",
    "render_rapidoc_html",
    "render_redoc_html",
    "render_scalar_html",
    "render_swagger_html",
)

DocsBackendType = Literal["scalar", "swagger", "redoc", "elements", "rapidoc", "asyncapi"]


class ScalarSpecSource(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Single OpenAPI or AsyncAPI specification source in a Scalar multi-spec portal."""

    title: str
    slug: str
    url: str
    default: bool = False
    spec_type: Literal["openapi", "asyncapi"] = "openapi"


class ScalarDocsConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Scalar interactive API documentation UI configuration (default backend)."""

    path: str = "/docs"
    theme: str = "kepler"
    dark_mode: bool = True
    layout: Literal["modern", "classic"] = "modern"
    show_sidebar: bool = True
    default_http_client: tuple[str, str] = ("typescript", "fetch")
    sources: tuple[ScalarSpecSource, ...] = ()
    offline: bool = False
    bundle_path: str = "/_vertebra/scalar/standalone.js"
    mcp_endpoint: str | None = "/mcp"

    def to_scalar_options(self, default_schema_url: str = "/openapi.json") -> dict[str, Any]:
        """Build the Scalar configuration dictionary serialized into data-configuration."""
        opts: dict[str, Any] = {
            "theme": self.theme,
            "darkMode": self.dark_mode,
            "layout": self.layout,
            "showSidebar": self.show_sidebar,
            "defaultHttpClient": {
                "targetKey": self.default_http_client[0],
                "clientKey": self.default_http_client[1],
            },
        }
        if self.sources:
            opts["sources"] = [
                {
                    "title": src.title,
                    "slug": src.slug,
                    "url": src.url,
                    "default": src.default,
                }
                for src in self.sources
            ]
        else:
            opts["url"] = default_schema_url
        if self.mcp_endpoint:
            opts["mcp"] = {"endpoint": self.mcp_endpoint}
        return opts

    def render_html(self, title: str = "Vertebra API", default_schema_url: str = "/openapi.json") -> str:
        """Render the HTML document for the Scalar API reference portal."""
        return render_scalar_html(self, title=title, schema_url=default_schema_url)


class SwaggerDocsConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Standard Swagger UI documentation configuration (available at /swagger)."""

    path: str = "/swagger"
    deep_linking: bool = True
    persist_authorization: bool = True
    display_request_duration: bool = True
    filter: bool = True
    try_it_out_enabled: bool = True
    offline: bool = False
    bundle_js_path: str = "/_vertebra/swagger/swagger-ui-bundle.js"
    bundle_css_path: str = "/_vertebra/swagger/swagger-ui.css"

    def render_html(self, title: str = "Vertebra API", schema_url: str = "/openapi.json") -> str:
        """Render the HTML document for Swagger UI."""
        return render_swagger_html(self, title=title, schema_url=schema_url)


class RedocDocsConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Redoc documentation UI configuration."""

    path: str = "/redoc"
    expand_responses: str = "200,201"
    hide_download_button: bool = False
    offline: bool = False
    bundle_js_path: str = "/_vertebra/redoc/redoc.standalone.js"

    def render_html(self, title: str = "Vertebra API", schema_url: str = "/openapi.json") -> str:
        """Render the HTML document for Redoc."""
        return render_redoc_html(self, title=title, schema_url=schema_url)


class ElementsDocsConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Stoplight Elements documentation UI configuration."""

    path: str = "/elements"
    """Route path serving the Stoplight Elements documentation portal."""
    router: Literal["hash", "memory", "history"] = "hash"
    """Client-side routing mode used by the Elements web component."""
    layout: Literal["sidebar", "stacked"] = "sidebar"
    """Visual layout mode rendered by Elements."""
    offline: bool = False
    """Load local bundled assets instead of external CDN URLs when True."""
    bundle_js_path: str = "/_vertebra/elements/web-components.min.js"
    """Local script path used when ``offline`` is True."""
    bundle_css_path: str = "/_vertebra/elements/styles.min.css"
    """Local stylesheet path used when ``offline`` is True."""

    def render_html(self, title: str = "Vertebra API", schema_url: str = "/openapi.json") -> str:
        """Render the HTML document for Stoplight Elements."""
        return render_elements_html(self, title=title, schema_url=schema_url)


class RapiDocDocsConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """RapiDoc documentation UI configuration."""

    path: str = "/rapidoc"
    """Route path serving the RapiDoc documentation portal."""
    render_style: Literal["read", "view", "focused"] = "read"
    """RapiDoc operation presentation mode."""
    theme: Literal["light", "dark"] = "dark"
    """Color theme applied to the RapiDoc web component."""
    offline: bool = False
    """Load local bundled assets instead of external CDN URLs when True."""
    bundle_js_path: str = "/_vertebra/rapidoc/rapidoc-min.js"
    """Local script path used when ``offline`` is True."""

    def render_html(self, title: str = "Vertebra API", schema_url: str = "/openapi.json") -> str:
        """Render the HTML document for RapiDoc."""
        return render_rapidoc_html(self, title=title, schema_url=schema_url)


class AsyncAPIDocsConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """AsyncAPI 3.0 interactive documentation portal and WebSocket playground configuration."""

    path: str = "/asyncapi"
    schema_path: str = "/asyncapi.json"
    renderer: Literal["scalar", "asyncapi-react"] = "scalar"
    sidebar_show_operations: str = "byDefault"
    expand_message_examples: bool = True
    offline: bool = False
    bundle_js_path: str = "/_vertebra/asyncapi/asyncapi-standalone.js"
    bundle_css_path: str = "/_vertebra/asyncapi/default.min.css"
    ws_playground: bool = True

    def render_html(self, title: str = "Vertebra Realtime API", schema_url: str | None = None) -> str:
        """Render the HTML document for the AsyncAPI 3.0 documentation viewer."""
        return render_asyncapi_html(self, title=title, schema_url=schema_url)


def render_scalar_html(
    config: ScalarDocsConfig | None = None,
    title: str = "Vertebra API",
    schema_url: str = "/openapi.json",
    *,
    default_schema_url: str | None = None,
) -> str:
    """Render the HTML document for the Scalar API reference portal."""
    cfg = config or ScalarDocsConfig()
    resolved_url = default_schema_url if default_schema_url is not None else schema_url
    script_src = cfg.bundle_path if cfg.offline else "https://cdn.jsdelivr.net/npm/@scalar/api-reference"
    config_json = escape_html_json(encode_json(cfg.to_scalar_options(resolved_url)))
    safe_title = html.escape(title)
    safe_url = html.escape(resolved_url, quote=True)
    return (
        f"<!doctype html><html><head><title>{safe_title}</title><meta charset='utf-8' />"
        f"<meta name='viewport' content='width=device-width, initial-scale=1' /></head>"
        f"<body><script id='api-reference' data-url='{safe_url}' "
        f"data-configuration='{html.escape(config_json, quote=True)}'></script>"
        f"<script src='{html.escape(script_src, quote=True)}'></script></body></html>"
    )


def render_swagger_html(
    config: SwaggerDocsConfig | None = None,
    title: str = "Vertebra API",
    schema_url: str = "/openapi.json",
) -> str:
    """Render the HTML document for Swagger UI."""
    cfg = config or SwaggerDocsConfig()
    js_src = (
        cfg.bundle_js_path if cfg.offline else "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"
    )
    css_src = cfg.bundle_css_path if cfg.offline else "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css"
    safe_title = html.escape(title)
    opts = {
        "url": schema_url,
        "dom_id": "#swagger-ui",
        "deepLinking": cfg.deep_linking,
        "persistAuthorization": cfg.persist_authorization,
        "displayRequestDuration": cfg.display_request_duration,
        "filter": cfg.filter,
        "tryItOutEnabled": cfg.try_it_out_enabled,
    }
    opts_json = escape_html_json(encode_json(opts))
    return (
        f"<!doctype html><html><head><title>{safe_title} - Swagger UI</title>"
        f"<meta charset='utf-8' /><meta name='viewport' content='width=device-width, initial-scale=1' />"
        f"<link rel='stylesheet' href='{html.escape(css_src, quote=True)}' /></head>"
        f"<body><div id='swagger-ui'></div>"
        f"<script src='{html.escape(js_src, quote=True)}'></script>"
        f"<script>window.ui = SwaggerUIBundle({opts_json});</script></body></html>"
    )


def render_redoc_html(
    config: RedocDocsConfig | None = None,
    title: str = "Vertebra API",
    schema_url: str = "/openapi.json",
) -> str:
    """Render the HTML document for Redoc."""
    cfg = config or RedocDocsConfig()
    js_src = (
        cfg.bundle_js_path if cfg.offline else "https://cdn.jsdelivr.net/npm/redoc@v2.x/bundles/redoc.standalone.js"
    )
    safe_title = html.escape(title)
    return (
        f"<!doctype html><html><head><title>{safe_title} - Redoc</title>"
        f"<meta charset='utf-8' /><meta name='viewport' content='width=device-width, initial-scale=1' /></head>"
        f"<body><redoc spec-url='{html.escape(schema_url, quote=True)}' "
        f"expand-responses='{html.escape(cfg.expand_responses, quote=True)}' "
        f"hide-download-button='{str(cfg.hide_download_button).lower()}'></redoc>"
        f"<script src='{html.escape(js_src, quote=True)}'></script></body></html>"
    )


def render_elements_html(
    config: ElementsDocsConfig | None = None,
    title: str = "Vertebra API",
    schema_url: str = "/openapi.json",
) -> str:
    """Render the HTML document for Stoplight Elements."""
    cfg = config or ElementsDocsConfig()
    js_src = cfg.bundle_js_path if cfg.offline else "https://unpkg.com/@stoplight/elements/web-components.min.js"
    css_src = cfg.bundle_css_path if cfg.offline else "https://unpkg.com/@stoplight/elements/styles.min.css"
    safe_title = html.escape(title)
    return (
        f"<!doctype html><html><head><title>{safe_title} - Elements</title>"
        f"<meta charset='utf-8' /><meta name='viewport' content='width=device-width, initial-scale=1' />"
        f"<link rel='stylesheet' href='{html.escape(css_src, quote=True)}' />"
        f"<script src='{html.escape(js_src, quote=True)}'></script></head>"
        f"<body><elements-api apiDescriptionUrl='{html.escape(schema_url, quote=True)}' "
        f"router='{html.escape(cfg.router, quote=True)}' layout='{html.escape(cfg.layout, quote=True)}' /></body></html>"
    )


def render_rapidoc_html(
    config: RapiDocDocsConfig | None = None,
    title: str = "Vertebra API",
    schema_url: str = "/openapi.json",
) -> str:
    """Render the HTML document for RapiDoc."""
    cfg = config or RapiDocDocsConfig()
    js_src = cfg.bundle_js_path if cfg.offline else "https://unpkg.com/rapidoc/dist/rapidoc-min.js"
    safe_title = html.escape(title)
    return (
        f"<!doctype html><html><head><title>{safe_title} - RapiDoc</title>"
        f"<meta charset='utf-8' /><meta name='viewport' content='width=device-width, initial-scale=1' />"
        f"<script type='module' src='{html.escape(js_src, quote=True)}'></script></head>"
        f"<body><rapi-doc spec-url='{html.escape(schema_url, quote=True)}' "
        f"render-style='{html.escape(cfg.render_style, quote=True)}' "
        f"theme='{html.escape(cfg.theme, quote=True)}'></rapi-doc></body></html>"
    )


def render_asyncapi_html(
    config: AsyncAPIDocsConfig | None = None,
    title: str = "Vertebra Realtime API",
    schema_url: str | None = None,
) -> str:
    """Render the HTML document for the AsyncAPI 3.0 documentation viewer."""
    cfg = config or AsyncAPIDocsConfig()
    resolved_schema = schema_url if schema_url is not None else cfg.schema_path
    safe_title = html.escape(title)
    safe_schema = html.escape(resolved_schema, quote=True)
    if cfg.renderer == "scalar":
        script_src = (
            "/_vertebra/scalar/standalone.js" if cfg.offline else "https://cdn.jsdelivr.net/npm/@scalar/api-reference"
        )
        cfg_json = escape_html_json(
            encode_json(
                {
                    "url": resolved_schema,
                    "specType": "asyncapi",
                    "wsPlayground": cfg.ws_playground,
                }
            )
        )
        return (
            f"<!doctype html><html><head><title>{safe_title} - AsyncAPI</title>"
            f"<meta charset='utf-8' /><meta name='viewport' content='width=device-width, initial-scale=1' /></head>"
            f"<body><script id='api-reference' data-url='{safe_schema}' "
            f"data-configuration='{html.escape(cfg_json, quote=True)}'></script>"
            f"<script src='{html.escape(script_src, quote=True)}'></script></body></html>"
        )
    js_src = (
        cfg.bundle_js_path
        if cfg.offline
        else "https://unpkg.com/@asyncapi/react-component@latest/browser/standalone/index.js"
    )
    css_src = (
        cfg.bundle_css_path
        if cfg.offline
        else "https://unpkg.com/@asyncapi/react-component@latest/styles/default.min.css"
    )
    cfg_json = escape_html_json(
        encode_json(
            {
                "schema": {"url": resolved_schema},
                "config": {
                    "show": {"sidebar": True, "operations": cfg.sidebar_show_operations},
                    "expand": {"messageExamples": cfg.expand_message_examples},
                },
            }
        )
    )
    return (
        f"<!doctype html><html><head><title>{safe_title} - AsyncAPI</title>"
        f"<meta charset='utf-8' /><link rel='stylesheet' href='{html.escape(css_src, quote=True)}' /></head>"
        f"<body><div id='asyncapi'></div>"
        f"<script src='{html.escape(js_src, quote=True)}'></script>"
        f"<script>AsyncApiStandalone.render({cfg_json}, document.getElementById('asyncapi'));</script></body></html>"
    )


class OpenAPIConfig(msgspec.Struct, frozen=True, kw_only=True):
    """OpenAPI 3.1/3.2 document and multi-backend interactive UI configuration."""

    title: str = "Vertebra API"
    version: str = "0.1.0"
    description: str = ""
    openapi_version: str = "3.1.0"
    schema_path: str = "/openapi.json"
    servers: Sequence[Mapping[str, Any] | str] = ()
    root_path: str = ""
    default_docs: DocsBackendType = "scalar"
    enabled_docs: tuple[DocsBackendType, ...] = ("scalar", "swagger", "asyncapi")
    scalar: ScalarDocsConfig = msgspec.field(default_factory=ScalarDocsConfig)
    swagger: SwaggerDocsConfig = msgspec.field(default_factory=SwaggerDocsConfig)
    redoc: RedocDocsConfig = msgspec.field(default_factory=RedocDocsConfig)
    elements: ElementsDocsConfig = msgspec.field(default_factory=ElementsDocsConfig)
    rapidoc: RapiDocDocsConfig = msgspec.field(default_factory=RapiDocDocsConfig)
    asyncapi: AsyncAPIDocsConfig = msgspec.field(default_factory=AsyncAPIDocsConfig)

    def __post_init__(self) -> None:
        """Validate docs backends and normalize servers and root_path."""
        if self.default_docs not in _VALID_DOCS_BACKENDS:
            msg = f"Unsupported docs backend {self.default_docs!r}; expected one of {sorted(_VALID_DOCS_BACKENDS)}"
            raise ValueError(msg)
        for backend in self.enabled_docs:
            if backend not in _VALID_DOCS_BACKENDS:
                msg = f"Unsupported docs backend {backend!r}; expected one of {sorted(_VALID_DOCS_BACKENDS)}"
                raise ValueError(msg)
        raw_servers: Any = self.servers
        if isinstance(raw_servers, (str, bytes, bytearray, Mapping)) or not isinstance(raw_servers, Iterable):
            msg = "OpenAPIConfig servers must be a sequence of URL strings or server mappings"
            raise ValueError(msg)
        normalized_servers: list[dict[str, Any]] = []
        for item in raw_servers:
            raw_item: Any = item
            if isinstance(raw_item, str):
                if not raw_item.strip():
                    msg = "OpenAPIConfig server URL must be a non-empty string"
                    raise ValueError(msg)
                normalized_servers.append({"url": raw_item})
            elif isinstance(raw_item, Mapping):
                server_dict = {str(k): v for k, v in raw_item.items()}
                url = server_dict.get("url")
                if not isinstance(url, str) or not url.strip():
                    msg = "OpenAPIConfig server mapping must include a non-empty 'url' string"
                    raise ValueError(msg)
                normalized_servers.append(server_dict)
            else:
                msg = f"OpenAPIConfig server entries must be str or Mapping, got {type(raw_item).__name__}"
                raise ValueError(msg)
        msgspec.structs.force_setattr(self, "servers", tuple(normalized_servers))

        raw_root: Any = self.root_path
        if not isinstance(raw_root, str):
            msg = f"OpenAPIConfig root_path must be a string, got {type(raw_root).__name__}"
            raise ValueError(msg)
        stripped_root = raw_root.strip().strip("/")
        normalized_root = f"/{stripped_root}" if stripped_root else ""
        if normalized_root != self.root_path:
            msgspec.structs.force_setattr(self, "root_path", normalized_root)

    def render_docs_routes(self) -> dict[str, str]:
        """Return a mapping of route path to rendered HTML for all enabled documentation backends."""
        rendered: dict[str, str] = {}
        active = set(self.enabled_docs) | {self.default_docs}
        effective_schema_url = _prefix_root_path(self.root_path, self.schema_path)
        effective_asyncapi_url = _prefix_root_path(self.root_path, self.asyncapi.schema_path)
        if "scalar" in active:
            rendered[self.scalar.path] = self.scalar.render_html(
                title=self.title,
                default_schema_url=effective_schema_url,
            )
        if "swagger" in active:
            rendered[self.swagger.path] = self.swagger.render_html(
                title=self.title,
                schema_url=effective_schema_url,
            )
        if "redoc" in active:
            rendered[self.redoc.path] = self.redoc.render_html(
                title=self.title,
                schema_url=effective_schema_url,
            )
        if "elements" in active:
            rendered[self.elements.path] = self.elements.render_html(
                title=self.title,
                schema_url=effective_schema_url,
            )
        if "rapidoc" in active:
            rendered[self.rapidoc.path] = self.rapidoc.render_html(
                title=self.title,
                schema_url=effective_schema_url,
            )
        if "asyncapi" in active:
            rendered[self.asyncapi.path] = self.asyncapi.render_html(
                title=self.title,
                schema_url=effective_asyncapi_url,
            )
        return rendered


class _PendingRouteSpec(msgspec.Struct, frozen=True, kw_only=True):
    """Inspected route metadata awaiting OpenAPI schema prewarming and operation registration."""

    path: str
    method: str
    summary: str
    operation_id: str | None
    response_schema: Any
    status_code: int
    request_body_schema: Any
    param_decls: tuple[ParamDeclaration, ...]
    tags: tuple[str, ...]
    security: list[dict[str, list[str]]] | None
    request_body_kwarg: BodyKwarg | None = None
    request_body_required: bool = True
    media_type: str | None = None
    responses: dict[str, ResponseSpec] = msgspec.field(default_factory=dict)
    path_converter_schemas: dict[str, dict[str, Any]] = msgspec.field(default_factory=dict)


class OpenAPISpecBuilder:
    """Constructs OpenAPI 3.1/3.2 documents from route metadata, Pydantic models, and msgspec.Struct types."""

    __slots__ = (
        "_app",
        "_config",
        "_paths",
        "_pydantic_dirty",
        "_pydantic_entries",
        "_resolved_batch_schemas",
        "_schemas",
        "_security_schemes",
    )

    def __init__(self, config: OpenAPIConfig | None = None) -> None:
        """Initialize builder with OpenAPI configuration."""
        self._app: Vertebra | None = None
        self._config = config or OpenAPIConfig()
        self._paths: dict[str, dict[str, Any]] = {}
        self._schemas: dict[str, dict[str, Any]] = {}
        self._security_schemes: dict[str, dict[str, Any]] = {}
        self._resolved_batch_schemas: dict[Any, dict[str, Any]] = {}
        self._pydantic_dirty = False
        self._pydantic_entries: list[tuple[str, SchemaMode, Any, dict[str, Any], dict[str, Any]]] = []

    @property
    def config(self) -> OpenAPIConfig:
        """Active OpenAPI 3.1/3.2 document and portal configuration."""
        return self._config

    def _bind_app(self, app: Vertebra) -> None:
        """Bind the live ``Vertebra`` instance so schema builds inspect current mounts."""
        self._app = app

    @classmethod
    def from_app(cls, app: Vertebra, config: OpenAPIConfig | None = None) -> "OpenAPISpecBuilder":
        """Build an OpenAPISpecBuilder by inspecting routes on a Vertebra instance."""
        cfg = config or OpenAPIConfig()
        builder = cls(config=cfg)
        builder._app = app
        excluded_paths = _excluded_paths_for_config(cfg)
        schema_plugins = app.plugins.openapi
        di_plugins = app.plugins.di
        scheme_names = _register_security_schemes(builder, app.state.get("security_plugin"))
        builder._collect_app_routes(
            app,
            excluded_paths=excluded_paths,
            schema_plugins=schema_plugins,
            di_plugins=di_plugins,
            security_scheme_names=scheme_names,
        )
        return builder

    def _collect_app_routes(
        self,
        app: Vertebra,
        *,
        excluded_paths: frozenset[str],
        schema_plugins: Sequence[OpenAPISchemaPlugin],
        di_plugins: Sequence[DIPlugin],
        security_scheme_names: Mapping[str, str],
        path_prefix: str = "",
        prefix_segments: tuple[str | ParamSpec, ...] = (),
        extra_tags: tuple[str, ...] = (),
        skip_websocket: bool = False,
    ) -> None:
        """Inspect and register all HTTP routes from ``app`` under an optional mount prefix."""
        pending_specs: list[_PendingRouteSpec] = []
        schema_targets: list[Any] = []
        for route in app.routes:
            if skip_websocket and route.method == WEBSOCKET_METHOD:
                continue
            route_registry = _resolve_app_route_registry(app, route)
            spec = self._inspect_route(
                route,
                excluded_paths=excluded_paths,
                schema_plugins=schema_plugins,
                di_plugins=di_plugins,
                di_registry=route_registry,
                security_scheme_names=security_scheme_names,
                path_prefix=path_prefix,
                prefix_segments=prefix_segments,
                extra_tags=extra_tags,
            )
            if spec is None:
                continue
            pending_specs.append(spec)
            if spec.request_body_schema is not None:
                body_meta = spec.request_body_kwarg._msgspec_meta() if spec.request_body_kwarg is not None else None
                schema_targets.append(
                    attach_merged_meta(spec.request_body_schema, body_meta)
                    if body_meta is not None
                    else spec.request_body_schema
                )
            if spec.response_schema is not None:
                schema_targets.append(spec.response_schema)
            schema_targets.extend(
                resp_spec.data_container
                for resp_spec in spec.responses.values()
                if resp_spec.data_container is not None
            )
            schema_targets.extend(
                self._parameter_schema_target(decl)
                for decl in spec.param_decls
                if not (decl.location == "path" and decl.wire_name in spec.path_converter_schemas)
            )
        self._prewarm_schemas(schema_targets, schema_plugins=schema_plugins)
        for spec in pending_specs:
            self._register_route_spec(spec, schema_plugins=schema_plugins)

    def add_security_scheme(self, name: str, scheme: dict[str, Any]) -> None:
        """Register an OpenAPI Security Scheme Object under ``components.securitySchemes``."""
        self._security_schemes[name] = dict(scheme)

    def add_route(
        self,
        route: Route,
        *,
        excluded_paths: frozenset[str] | None = None,
        schema_plugins: Sequence[OpenAPISchemaPlugin] = (),
        di_plugins: Sequence[DIPlugin] = (),
        di_registry: DIRegistry | None = None,
        security_scheme_names: Mapping[str, str] | None = None,
    ) -> None:
        """Inspect a single Route and register its OpenAPI operation, parameters, and schemas."""
        spec = self._inspect_route(
            route,
            excluded_paths=excluded_paths,
            schema_plugins=schema_plugins,
            di_plugins=di_plugins,
            di_registry=di_registry,
            security_scheme_names=security_scheme_names,
        )
        if spec is None:
            return
        self._register_route_spec(spec, schema_plugins=schema_plugins)

    def _inspect_route(
        self,
        route: Route,
        *,
        excluded_paths: frozenset[str] | None = None,
        schema_plugins: Sequence[OpenAPISchemaPlugin] = (),
        di_plugins: Sequence[DIPlugin] = (),
        di_registry: DIRegistry | None = None,
        security_scheme_names: Mapping[str, str] | None = None,
        path_prefix: str = "",
        prefix_segments: tuple[str | ParamSpec, ...] = (),
        extra_tags: tuple[str, ...] = (),
    ) -> _PendingRouteSpec | None:
        """Inspect a single Route into pending operation metadata without resolving schemas yet."""
        if not route.include_in_schema or route.opt.get("exclude_from_schema"):
            return None
        if route.method.upper() == "QUERY" and _openapi_version_tuple(self._config.openapi_version) < (3, 2):
            return None
        effective_path = join_route_path(path_prefix, route.path) if path_prefix else route.path
        effective_excluded = _excluded_paths_for_config(self._config) if excluded_paths is None else excluded_paths
        if normalize_path(effective_path) in effective_excluded:
            return None

        handler = route.handler
        resp_schema: Any = None
        try:
            type_hints = typing.get_type_hints(handler, include_extras=True)
            resp_schema = type_hints.get("return")
        except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
            sig = inspect.signature(handler)
            if sig.return_annotation is not inspect.Signature.empty and not isinstance(sig.return_annotation, str):
                resp_schema = sig.return_annotation

        if resp_schema is type(None):
            resp_schema = None

        effective_registry = self._resolve_effective_di_registry(route, di_registry=di_registry, di_plugins=di_plugins)
        combined_segments = (*prefix_segments, *route.segments)
        path_spec_types = {seg.name: seg.param_type for seg in combined_segments if isinstance(seg, ParamSpec)}
        path_converter_schemas: dict[str, dict[str, Any]] = {}
        path_fallback_types: dict[str, type[Any]] = {}
        for seg in combined_segments:
            if not isinstance(seg, ParamSpec):
                continue
            conv = _resolve_path_param_converter(seg, route=route, app=self._app)
            path_fallback_types[seg.name] = _resolve_path_param_type(seg, converter=conv)
            if conv is not None:
                conv_schema = conv.to_openapi_schema()
                if conv_schema is not None:
                    path_converter_schemas[seg.name] = conv_schema
        path_param_names = frozenset(path_spec_types)
        custom_schema_plugins = tuple(p for p in schema_plugins if not isinstance(p, MsgspecDIPlugin))
        request_body_schema: Any = None
        request_body_kwarg: BodyKwarg | None = None
        request_body_required = True
        body_seen = False
        handler_param_decls: list[ParamDeclaration] = []
        di_keys: list[DependencyKey] = []

        for binding in inspect_callable_bindings(handler, di_plugins=di_plugins):
            if binding.is_variadic:
                continue
            if binding.marker is not None:
                if binding.dependency_key is not None:
                    di_keys.append(binding.dependency_key)
                continue
            seed_type = self._match_framework_seed_type(binding.annotation)
            if seed_type is not None:
                if effective_registry is not None:
                    seed_provider = effective_registry.providers.get(seed_type)
                    if seed_provider is not None and not seed_provider.is_seed:
                        di_keys.append(seed_type)
                continue
            param_decl = extract_param_declaration(
                binding.name,
                binding.raw_annotation,
                has_default=binding.has_default,
                default=binding.default,
                default_factory=binding.default_factory,
                path_param_names=path_param_names,
            )
            if param_decl is not None:
                if param_decl.location == "body":
                    if not body_seen and request_body_schema is None:
                        body_seen = True
                        if param_decl.body_kwarg is not None and param_decl.body_kwarg.include_in_schema is False:
                            request_body_schema = None
                        else:
                            request_body_schema = param_decl.annotation
                            request_body_kwarg = param_decl.body_kwarg
                            if (
                                request_body_kwarg is None
                                and param_decl.media_type is not None
                                and param_decl.media_type != "application/json"
                            ):
                                request_body_kwarg = BodyKwarg(media_type=param_decl.media_type)
                            request_body_required = not param_decl.has_default
                    continue
                if (
                    param_decl.location == "path"
                    and param_decl.annotation is Any
                    and param_decl.wire_name in path_spec_types
                ):
                    param_decl = msgspec.structs.replace(
                        param_decl,
                        annotation=path_fallback_types.get(param_decl.wire_name, str),
                    )
                handler_param_decls.append(param_decl)
                continue
            if not body_seen and request_body_schema is None:
                if is_struct_type(binding.annotation):
                    body_seen = True
                    request_body_schema = binding.annotation
                    request_body_required = not binding.has_default
                    continue
                if custom_schema_plugins and binding.annotation is not inspect.Parameter.empty:
                    candidate = binding.raw_annotation if binding.raw_annotation is not Any else binding.annotation
                    field_def = FieldDefinition.from_annotation(candidate, name=binding.name)
                    if any(plugin.is_plugin_supported_field(field_def) for plugin in custom_schema_plugins):
                        body_seen = True
                        request_body_schema = candidate
                        request_body_required = not binding.has_default
                        continue
                candidate_body = binding.raw_annotation if binding.raw_annotation is not Any else binding.annotation
                if is_pydantic_schema_type(binding.annotation) or is_pydantic_schema_type(candidate_body):
                    body_seen = True
                    request_body_schema = candidate_body
                    request_body_required = not binding.has_default
                    continue
                if self._is_structured_generic_body_type(binding.annotation):
                    body_seen = True
                    request_body_schema = binding.annotation
                    request_body_required = not binding.has_default

        if route.guards:
            _, guard_decls, guard_keys = compile_guard_plans(
                route.guards,
                bound_route=route,
                route_registry=effective_registry,
                path_param_names=path_param_names,
            )
            handler_param_decls.extend(guard_decls)
            di_keys.extend(guard_keys)

        provider_param_decls: tuple[ParamDeclaration, ...] = ()
        if effective_registry is not None and di_keys:
            valid_di_keys = [key for key in di_keys if key in effective_registry.providers]
            if valid_di_keys:
                provider_param_decls = effective_registry.collect_request_param_declarations(valid_di_keys)

        merged_decls = self._collect_route_param_declarations(
            route,
            handler_param_decls,
            provider_param_decls,
            prefix_segments=prefix_segments,
            path_fallback_types=path_fallback_types,
        )
        visible_decls = tuple(
            decl
            for decl in merged_decls
            if decl.location != "body" and (decl.constraints is None or decl.constraints.include_in_schema is not False)
        )

        raw_plan = route.opt.get(RUNTIME_PLAN_OPT_KEY)
        effective_scheme_names = (
            security_scheme_names
            if security_scheme_names is not None
            else {name: name for name in self._security_schemes}
        )
        security = _build_operation_security(
            raw_plan if isinstance(raw_plan, SecurityRuntimePlan) else None,
            effective_scheme_names,
        )
        merged_tags = tuple(dict.fromkeys((*extra_tags, *route.tags)))

        return _PendingRouteSpec(
            path=effective_path,
            method=route.method,
            summary=inspect.getdoc(handler) or "",
            operation_id=route.name or getattr(handler, "__name__", None),
            response_schema=resp_schema,
            status_code=route.status_code,
            request_body_schema=request_body_schema,
            param_decls=visible_decls,
            tags=merged_tags,
            security=security,
            request_body_kwarg=request_body_kwarg,
            request_body_required=request_body_required,
            media_type=route.media_type,
            responses={str(k): v for k, v in route.responses.items()},
            path_converter_schemas=path_converter_schemas,
        )

    def _register_route_spec(
        self,
        spec: _PendingRouteSpec,
        *,
        schema_plugins: Sequence[OpenAPISchemaPlugin] = (),
    ) -> None:
        """Build parameter objects and register an inspected route specification."""
        parameters = [
            self._build_parameter_object(
                decl,
                schema_plugins=schema_plugins,
                path_schema_override=spec.path_converter_schemas.get(decl.wire_name)
                if decl.location == "path"
                else None,
            )
            for decl in spec.param_decls
        ]
        self.add_operation(
            path=spec.path,
            method=spec.method,
            summary=spec.summary,
            operation_id=spec.operation_id,
            response_schema=spec.response_schema,
            status_code=spec.status_code,
            request_body_schema=spec.request_body_schema,
            parameters=parameters or None,
            tags=spec.tags,
            schema_plugins=schema_plugins,
            security=spec.security,
            request_body_kwarg=spec.request_body_kwarg,
            request_body_required=spec.request_body_required,
            media_type=spec.media_type,
            responses=spec.responses,
        )

    def add_operation(
        self,
        path: str,
        method: str,
        *,
        summary: str = "",
        operation_id: str | None = None,
        response_schema: Any = None,
        status_code: int = 200,
        request_body_schema: Any = None,
        parameters: list[dict[str, Any]] | None = None,
        tags: tuple[str, ...] = (),
        schema_plugins: Sequence[OpenAPISchemaPlugin] = (),
        security: list[dict[str, list[str]]] | None = None,
        request_body_kwarg: BodyKwarg | None = None,
        request_body_required: bool = True,
        media_type: str | None = None,
        responses: Mapping[int | str, ResponseSpec]
        | Mapping[str, ResponseSpec]
        | Mapping[int, ResponseSpec]
        | None = None,
    ) -> None:
        """Register an HTTP operation in the OpenAPI path map."""
        method_lower = method.lower()
        if method_lower == "query" and _openapi_version_tuple(self._config.openapi_version) < (3, 2):
            return
        response: dict[str, Any] = {"description": "Successful Response"}
        primary_key = str(status_code)
        op: dict[str, Any] = {
            "summary": summary,
            "operationId": operation_id or f"{method_lower}_{path.strip('/').replace('/', '_') or 'root'}",
            "responses": {primary_key: response},
        }
        if tags:
            op["tags"] = list(tags)
        if parameters:
            op["parameters"] = list(parameters)
        if security is not None:
            op["security"] = [
                {scheme_name: list(scopes) for scheme_name, scopes in entry.items()} for entry in security
            ]

        request_body_obj = self._build_request_body_object(
            request_body_schema,
            schema_plugins=schema_plugins,
            request_body_kwarg=request_body_kwarg,
            request_body_required=request_body_required,
        )
        if request_body_obj is not None:
            op["requestBody"] = request_body_obj

        primary_media_type = media_type or "application/json"
        if response_schema is RawJsonResponse:
            response["content"] = {media_type or "application/json": {}}
        elif response_schema is RawMsgPackResponse:
            response["content"] = {media_type or "application/x-msgpack": {}}
        else:
            resolved_response = self._resolve_schema_object(
                response_schema,
                schema_plugins=schema_plugins,
                default_name="ResponseModel",
                mode="serialization",
            )
            if resolved_response is not None:
                response["content"] = {primary_media_type: {"schema": resolved_response}}

        if responses:
            self._apply_response_specs(
                op["responses"],
                primary_key=primary_key,
                primary_response=response,
                primary_media_type=primary_media_type,
                default_media_type=media_type,
                responses=responses,
                schema_plugins=schema_plugins,
            )

        self._paths.setdefault(path, {})[method_lower] = op

    def build(self) -> dict[str, Any]:
        """Build and return the complete OpenAPI specification dictionary."""
        self._finalize_pydantic_schemas()
        paths: dict[str, dict[str, Any]] = {path: dict(methods) for path, methods in self._paths.items()}
        schemas: dict[str, dict[str, Any]] = dict(self._schemas)
        security_schemes: dict[str, dict[str, Any]] = dict(self._security_schemes)
        if self._app is not None and self._app.mounts:
            self._merge_mounted_apps(paths, schemas, security_schemes)
        doc: dict[str, Any] = {
            "openapi": self._config.openapi_version,
            "info": {
                "title": self._config.title,
                "version": self._config.version,
                "description": self._config.description,
            },
            "paths": paths,
        }
        if self._config.servers:
            doc["servers"] = [
                dict(server) if isinstance(server, Mapping) else {"url": server} for server in self._config.servers
            ]
        elif self._config.root_path:
            doc["servers"] = [{"url": self._config.root_path}]
        components: dict[str, Any] = {}
        if schemas:
            components["schemas"] = schemas
        if security_schemes:
            components["securitySchemes"] = security_schemes
        if components:
            doc["components"] = components
        return doc

    def _merge_mounted_apps(
        self,
        paths: dict[str, dict[str, Any]],
        schemas: dict[str, dict[str, Any]],
        security_schemes: dict[str, dict[str, Any]],
    ) -> None:
        """Merge OpenAPI paths, schemas, and security schemes from enabled mounted ``Vertebra`` sub-apps."""
        app = self._app
        if app is None:
            return
        excluded_paths = _excluded_paths_for_config(self._config)
        used_operation_ids: set[str] = {
            op_id
            for methods in paths.values()
            for op in methods.values()
            if isinstance(op, Mapping) and isinstance((op_id := op.get("operationId")), str)
        }
        overlay = OpenAPISpecBuilder(config=OpenAPIConfig(openapi_version=self._config.openapi_version))
        overlay._bind_app(app)
        self._collect_mounted_apps(
            app,
            overlay=overlay,
            excluded_paths=excluded_paths,
            prefix="",
            prefix_segments=(),
            tags=(),
            ancestor_ids=frozenset({id(app)}),
        )
        overlay._finalize_pydantic_schemas()
        for mount_path, mount_methods in overlay._paths.items():
            target_methods = paths.setdefault(mount_path, {})
            for method_lower, raw_op in mount_methods.items():
                if method_lower in target_methods:
                    continue
                op = dict(raw_op)
                op_id = op.get("operationId")
                if isinstance(op_id, str) and op_id in used_operation_ids:
                    base_id = f"{method_lower}_{mount_path.strip('/').replace('/', '_') or 'root'}"
                    candidate_id = base_id
                    suffix = 2
                    while candidate_id in used_operation_ids:
                        candidate_id = f"{base_id}_{suffix}"
                        suffix += 1
                    op["operationId"] = candidate_id
                    op_id = candidate_id
                if isinstance(op_id, str):
                    used_operation_ids.add(op_id)
                target_methods[method_lower] = op
        for name, schema_obj in overlay._schemas.items():
            schemas.setdefault(name, dict(schema_obj))
        for name, scheme_obj in overlay._security_schemes.items():
            security_schemes.setdefault(name, dict(scheme_obj))

    @classmethod
    def _collect_mounted_apps(
        cls,
        parent: Vertebra,
        *,
        overlay: "OpenAPISpecBuilder",
        excluded_paths: frozenset[str],
        prefix: str,
        prefix_segments: tuple[str | ParamSpec, ...],
        tags: tuple[str, ...],
        ancestor_ids: frozenset[int],
    ) -> None:
        """Recursively collect routes from mounted ``Vertebra`` sub-apps under their joined prefix."""
        for index, (raw_prefix, target, _kind) in enumerate(parent.mounts):
            mount_opts = parent.mount_options_at(index)
            if not mount_opts.include_in_schema:
                continue
            sub_app = _resolve_mounted_vertebra(target)
            if sub_app is None or id(sub_app) in ancestor_ids:
                continue
            normalized_rel = normalize_mount_prefix(raw_prefix)
            joined_prefix = join_mount_prefix(prefix, normalized_rel)
            mount_converters = {**parent.path_converters, **sub_app.path_converters}
            rel_segments = compile_path_template(normalized_rel, converters=mount_converters) if normalized_rel else ()
            joined_segments = (*prefix_segments, *rel_segments)
            joined_tags = tuple(dict.fromkeys((*tags, *mount_opts.tags)))
            scheme_names = _register_security_schemes(overlay, sub_app.state.get("security_plugin"))
            overlay._collect_app_routes(
                sub_app,
                excluded_paths=excluded_paths,
                schema_plugins=sub_app.plugins.openapi,
                di_plugins=sub_app.plugins.di,
                security_scheme_names=scheme_names,
                path_prefix=joined_prefix,
                prefix_segments=joined_segments,
                extra_tags=joined_tags,
                skip_websocket=True,
            )
            cls._collect_mounted_apps(
                sub_app,
                overlay=overlay,
                excluded_paths=excluded_paths,
                prefix=joined_prefix,
                prefix_segments=joined_segments,
                tags=joined_tags,
                ancestor_ids=ancestor_ids | {id(sub_app)},
            )

    def to_json(self) -> str:
        """Serialize the complete OpenAPI specification dictionary to formatted JSON."""
        return format_json(self.build())

    def _set_operation_security(
        self,
        path: str,
        method: str,
        security: list[dict[str, list[str]]] | None,
    ) -> None:
        """Set or remove the OpenAPI ``security`` array on an existing operation."""
        path_item = self._paths.get(path)
        if path_item is None:
            return
        op = path_item.get(method.lower())
        if op is None:
            return
        if security is None:
            op.pop("security", None)
        else:
            op["security"] = [
                {scheme_name: list(scopes) for scheme_name, scopes in entry.items()} for entry in security
            ]

    def _extract_msgspec_target(
        self,
        schema_type: Any,
        field_def: FieldDefinition,
    ) -> tuple[Any, Any] | None:
        """Return ``(target, unwrapped)`` for msgspec schema resolution, or ``None`` if unrepresentable."""
        unwrapped = unwrap_type_alias(field_def.annotation)
        if isinstance(unwrapped, typing.TypeAliasType) or self._is_unrepresentable_schema_type(unwrapped):
            return None
        has_msgspec_meta = any(isinstance(meta, msgspec.Meta) for meta in field_def.metadata)
        target = schema_type if has_msgspec_meta else field_def.annotation
        return target, unwrapped

    def _prewarm_schemas(
        self,
        targets: Iterable[Any],
        *,
        schema_plugins: Sequence[OpenAPISchemaPlugin] = (),
    ) -> None:
        """Pre-resolve unique non-plugin schema types in a single batched ``schema_components`` call."""
        custom_plugins = tuple(plugin for plugin in schema_plugins if not isinstance(plugin, MsgspecDIPlugin))
        seen: set[Any] = set()
        unique_targets: list[Any] = []
        for schema_type in targets:
            if schema_type is None or schema_type is type(None):
                continue
            field_def = FieldDefinition.from_annotation(schema_type)
            if custom_plugins and any(plugin.is_plugin_supported_field(field_def) for plugin in custom_plugins):
                continue
            if is_pydantic_schema_type(schema_type):
                continue
            extracted = self._extract_msgspec_target(schema_type, field_def)
            if extracted is None:
                continue
            target, _ = extracted
            try:
                if target in self._resolved_batch_schemas or target in seen:
                    continue
                seen.add(target)
            except TypeError:
                continue
            unique_targets.append(target)

        if not unique_targets:
            return

        try:
            schemas, components = schema_components(
                unique_targets,
                ref_template="#/components/schemas/{name}",
            )
        except TypeError:
            if len(unique_targets) > 1:
                self._prewarm_partitioned_schemas(unique_targets)
            return

        self._record_batch_schemas(unique_targets, schemas, components)

    def _record_batch_schemas(
        self,
        targets: Sequence[Any],
        schemas: Sequence[dict[str, Any]],
        components: Mapping[str, dict[str, Any]],
    ) -> None:
        """Store batched component definitions and per-target schema results on this builder."""
        self._schemas.update(components)
        for target, schema in zip(targets, schemas, strict=True):
            self._resolved_batch_schemas[target] = dict(schema)

    def _prewarm_partitioned_schemas(self, targets: Sequence[Any]) -> None:
        """Partition batch-failing targets into batch-safe types and fallback types, batching the safe set."""
        safe_targets: list[Any] = []
        for target in targets:
            try:
                type_info(target)
            except TypeError:
                continue
            safe_targets.append(target)
        if not safe_targets:
            return
        if len(safe_targets) == len(targets):
            mid = len(safe_targets) // 2
            self._resolve_batch_or_split(safe_targets[:mid])
            self._resolve_batch_or_split(safe_targets[mid:])
            return
        self._resolve_batch_or_split(safe_targets)

    def _resolve_batch_or_split(self, targets: Sequence[Any]) -> None:
        """Resolve ``targets`` in one batch, splitting only if an opaque custom type still raises ``TypeError``."""
        if not targets:
            return
        try:
            schemas, components = schema_components(
                targets,
                ref_template="#/components/schemas/{name}",
            )
        except TypeError:
            if len(targets) == 1:
                return
            mid = len(targets) // 2
            self._resolve_batch_or_split(targets[:mid])
            self._resolve_batch_or_split(targets[mid:])
            return
        self._record_batch_schemas(targets, schemas, components)

    def _build_request_body_object(
        self,
        request_body_schema: Any,
        *,
        schema_plugins: Sequence[OpenAPISchemaPlugin],
        request_body_kwarg: BodyKwarg | None,
        request_body_required: bool,
    ) -> dict[str, Any] | None:
        """Build an OpenAPI RequestBody Object preserving ``BodyKwarg`` metadata and constraints."""
        if request_body_schema is None:
            return None
        if request_body_kwarg is not None and request_body_kwarg.include_in_schema is False:
            return None

        body_meta = request_body_kwarg._msgspec_meta() if request_body_kwarg is not None else None
        body_target = (
            attach_merged_meta(request_body_schema, body_meta) if body_meta is not None else request_body_schema
        )
        resolved_body = self._resolve_schema_object(
            body_target,
            schema_plugins=schema_plugins,
            default_name="RequestModel",
            mode="validation",
        )
        if resolved_body is None and body_meta is not None:
            resolved_body = self._resolve_schema_object(
                request_body_schema,
                schema_plugins=schema_plugins,
                default_name="RequestModel",
                mode="validation",
            )
        if resolved_body is None:
            return None

        use_site_meta: dict[str, Any] = {}
        if request_body_kwarg is not None:
            if request_body_kwarg.title:
                use_site_meta["title"] = request_body_kwarg.title
            if request_body_kwarg.read_only is True:
                use_site_meta["readOnly"] = True
            if request_body_kwarg.const is not None:
                use_site_meta["const"] = request_body_kwarg.const
            if request_body_kwarg.deprecated is True:
                use_site_meta["deprecated"] = True
            if request_body_kwarg.description:
                use_site_meta["description"] = request_body_kwarg.description

        if not self._attach_pydantic_use_site_meta(resolved_body, use_site_meta):
            resolved_body = _apply_use_site_metadata(resolved_body, use_site_meta)

        body_media_type = (
            request_body_kwarg.media_type
            if request_body_kwarg is not None and request_body_kwarg.media_type
            else "application/json"
        )
        media_obj: dict[str, Any] = {"schema": resolved_body}
        if request_body_kwarg is not None and request_body_kwarg.examples:
            self._attach_parameter_examples(media_obj, request_body_kwarg.examples)
        request_body_obj: dict[str, Any] = {
            "required": request_body_required,
            "content": {body_media_type: media_obj},
        }
        if request_body_kwarg is not None and request_body_kwarg.description:
            request_body_obj["description"] = request_body_kwarg.description
        return request_body_obj

    def _apply_response_specs(
        self,
        op_responses: dict[str, Any],
        *,
        primary_key: str,
        primary_response: dict[str, Any],
        primary_media_type: str,
        default_media_type: str | None,
        responses: Mapping[int | str, ResponseSpec] | Mapping[str, ResponseSpec] | Mapping[int, ResponseSpec],
        schema_plugins: Sequence[OpenAPISchemaPlugin],
    ) -> None:
        """Apply declared ``ResponseSpec`` entries onto an operation's ``responses`` map."""
        for code_key, resp_spec in responses.items():
            key = str(code_key)
            resp_obj: dict[str, Any] = {"description": resp_spec.description}
            if resp_spec.headers:
                resp_obj["headers"] = {
                    name: dict(val) if isinstance(val, Mapping) else {"description": str(val)}
                    for name, val in resp_spec.headers.items()
                }
            if resp_spec.data_container is RawJsonResponse:
                spec_media_type = resp_spec.media_type or default_media_type or "application/json"
                media_obj: dict[str, Any] = {}
                if resp_spec.examples:
                    self._attach_parameter_examples(media_obj, resp_spec.examples)
                resp_obj["content"] = {spec_media_type: media_obj}
            elif resp_spec.data_container is RawMsgPackResponse:
                spec_media_type = resp_spec.media_type or default_media_type or "application/x-msgpack"
                media_obj = {}
                if resp_spec.examples:
                    self._attach_parameter_examples(media_obj, resp_spec.examples)
                resp_obj["content"] = {spec_media_type: media_obj}
            elif resp_spec.data_container is not None:
                resolved_spec = self._resolve_schema_object(
                    resp_spec.data_container,
                    schema_plugins=schema_plugins,
                    default_name="ResponseModel",
                    mode="serialization",
                )
                if resolved_spec is not None:
                    spec_media_type = resp_spec.media_type or default_media_type or "application/json"
                    media_obj = {"schema": resolved_spec}
                    if resp_spec.examples:
                        self._attach_parameter_examples(media_obj, resp_spec.examples)
                    resp_obj["content"] = {spec_media_type: media_obj}

            if key == primary_key:
                primary_response["description"] = resp_obj["description"]
                if "headers" in resp_obj:
                    primary_response["headers"] = resp_obj["headers"]
                if "content" in resp_obj:
                    primary_response["content"] = resp_obj["content"]
                else:
                    existing_content = primary_response.get("content")
                    if isinstance(existing_content, dict):
                        if (
                            resp_spec.media_type
                            and primary_media_type in existing_content
                            and resp_spec.media_type != primary_media_type
                        ):
                            existing_content[resp_spec.media_type] = existing_content.pop(primary_media_type)
                        if resp_spec.examples:
                            for media_entry in existing_content.values():
                                self._attach_parameter_examples(media_entry, resp_spec.examples)
            else:
                op_responses[key] = resp_obj

    def _attach_pydantic_use_site_meta(
        self,
        target_schema: dict[str, Any],
        use_site_meta: Mapping[str, Any],
    ) -> bool:
        """Attach ``use_site_meta`` to the deferred Pydantic entry owning ``target_schema``."""
        for idx in range(len(self._pydantic_entries) - 1, -1, -1):
            key, mode, annotation, placeholder, existing_meta = self._pydantic_entries[idx]
            if placeholder is target_schema:
                if use_site_meta:
                    merged_meta = dict(existing_meta)
                    merged_meta.update(use_site_meta)
                    self._pydantic_entries[idx] = (key, mode, annotation, placeholder, merged_meta)
                    self._pydantic_dirty = True
                return True
        return False

    def _finalize_pydantic_schemas(self) -> None:
        """Resolve deferred Pydantic schema targets in a single batched pass when dirty."""
        if not self._pydantic_dirty:
            return
        if self._pydantic_entries:
            keyed, definitions = build_pydantic_json_schemas(
                [(key, mode, annotation) for key, mode, annotation, _, _ in self._pydantic_entries]
            )
            self._schemas.update(definitions)
            for key, _, _, placeholder, use_site_meta in self._pydantic_entries:
                resolved = dict(keyed.get(key, {}))
                final_schema = _apply_use_site_metadata(resolved, use_site_meta)
                placeholder.clear()
                placeholder.update(final_schema)
        self._pydantic_dirty = False

    def _resolve_schema_object(
        self,
        schema_type: Any,
        *,
        schema_plugins: Sequence[OpenAPISchemaPlugin],
        default_name: str,
        mode: SchemaMode = "validation",
    ) -> dict[str, Any] | None:
        """Resolve an OpenAPI JSON Schema dict for ``schema_type`` using custom plugins, Pydantic, or msgspec."""
        if schema_type is None or schema_type is type(None):
            return None

        field_def = FieldDefinition.from_annotation(schema_type)
        for plugin in schema_plugins:
            if isinstance(plugin, MsgspecDIPlugin):
                continue
            if plugin.is_plugin_supported_field(field_def):
                return dict(plugin.to_openapi_schema(field_def, schema_creator=self))

        if is_pydantic_schema_type(schema_type):
            placeholder: dict[str, Any] = {}
            entry_key = f"p_{len(self._pydantic_entries)}"
            self._pydantic_entries.append((entry_key, mode, schema_type, placeholder, {}))
            self._pydantic_dirty = True
            return placeholder

        extracted = self._extract_msgspec_target(schema_type, field_def)
        if extracted is None:
            return None
        target, unwrapped = extracted

        try:
            cached = self._resolved_batch_schemas.get(target)
        except TypeError:
            cached = None
        if cached is not None:
            return dict(cached)

        try:
            schemas, components = schema_components(
                (target,),
                ref_template="#/components/schemas/{name}",
            )
        except TypeError:
            return self._resolve_union_fallback(
                unwrapped,
                schema_plugins=schema_plugins,
                default_name=default_name,
            )

        self._schemas.update(components)
        if schemas:
            return dict(schemas[0])
        schema_name = getattr(unwrapped, "__name__", default_name)
        return {"$ref": f"#/components/schemas/{schema_name}"}

    def _resolve_union_fallback(
        self,
        annotation: Any,
        *,
        schema_plugins: Sequence[OpenAPISchemaPlugin],
        default_name: str,
    ) -> dict[str, Any] | None:
        """Resolve a union whose combined msgspec schema failed (such as untagged struct unions)."""
        origin = typing.get_origin(annotation)
        if origin is not typing.Union and origin is not types.UnionType:
            return None
        arm_schemas: list[dict[str, Any]] = []
        for arm in typing.get_args(annotation):
            if arm is type(None):
                arm_schemas.append({"type": "null"})
                continue
            resolved_arm = self._resolve_schema_object(
                arm,
                schema_plugins=schema_plugins,
                default_name=default_name,
            )
            if resolved_arm is None:
                return None
            arm_schemas.append(resolved_arm)
        return {"anyOf": arm_schemas} if arm_schemas else None

    def _build_parameter_object(
        self,
        decl: ParamDeclaration,
        *,
        schema_plugins: Sequence[OpenAPISchemaPlugin],
        path_schema_override: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Build an OpenAPI 3.1 Parameter Object dictionary from a normalized ``ParamDeclaration``."""
        constraints = decl.constraints
        if decl.location == "path":
            required = True
        elif constraints is not None and constraints.required is not None:
            required = constraints.required
        else:
            required = not decl.has_default

        param_schema = self._resolve_parameter_schema(
            decl,
            schema_plugins=schema_plugins,
            path_schema_override=path_schema_override,
        )
        param_obj: dict[str, Any] = {
            "name": decl.wire_name,
            "in": decl.location,
            "required": required,
            "schema": param_schema,
        }
        if constraints is not None:
            if constraints.description:
                param_obj["description"] = constraints.description
            if constraints.deprecated is True:
                param_obj["deprecated"] = True
            if constraints.examples:
                self._attach_parameter_examples(param_obj, constraints.examples)
        return param_obj

    @classmethod
    def _parameter_schema_target(cls, decl: ParamDeclaration) -> Any:
        """Return the effective parameter annotation with ``msgspec.Meta`` constraints applied."""
        constraints = decl.constraints
        meta = constraints._msgspec_meta() if constraints is not None else None
        return attach_merged_meta(decl.annotation, meta) if meta is not None else decl.annotation

    def _resolve_parameter_schema(
        self,
        decl: ParamDeclaration,
        *,
        schema_plugins: Sequence[OpenAPISchemaPlugin],
        path_schema_override: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Build the JSON Schema object for a request parameter, applying ``msgspec.Meta`` constraints."""
        constraints = decl.constraints
        meta = constraints._msgspec_meta() if constraints is not None else None
        resolved: dict[str, Any] | None
        if path_schema_override is not None:
            resolved = dict(path_schema_override)
            if meta is not None:
                override_type = resolved.get("type")
                base_py_type: type[Any] = (
                    int
                    if override_type == "integer"
                    else float
                    if override_type == "number"
                    else bool
                    if override_type == "boolean"
                    else str
                )
                meta_schema = self._resolve_schema_object(
                    attach_merged_meta(base_py_type, meta),
                    schema_plugins=schema_plugins,
                    default_name=decl.wire_name,
                    mode="validation",
                )
                if meta_schema is not None:
                    for key, val in meta_schema.items():
                        if key == "type" and "type" in resolved:
                            continue
                        if key == "pattern" and "pattern" in resolved:
                            continue
                        resolved[key] = val
        else:
            constrained_type = attach_merged_meta(decl.annotation, meta) if meta is not None else decl.annotation
            resolved = self._resolve_schema_object(
                constrained_type,
                schema_plugins=schema_plugins,
                default_name=decl.wire_name,
                mode="validation",
            )
            if resolved is None and meta is not None:
                resolved = self._resolve_schema_object(
                    decl.annotation,
                    schema_plugins=schema_plugins,
                    default_name=decl.wire_name,
                    mode="validation",
                )
        if resolved is None:
            return {}

        use_site_meta: dict[str, Any] = {}
        if constraints is not None:
            if constraints.title:
                use_site_meta["title"] = constraints.title
            if constraints.read_only is True:
                use_site_meta["readOnly"] = True
            if constraints.const is not None:
                use_site_meta["const"] = constraints.const
        if decl.location != "path" and decl.has_default and decl.default_factory is None and decl.default is not None:
            if isinstance(decl.default, enum.Enum):
                use_site_meta["default"] = decl.default.value
            elif isinstance(decl.default, (str, int, float, bool)):
                use_site_meta["default"] = decl.default

        if self._attach_pydantic_use_site_meta(resolved, use_site_meta):
            return resolved
        return _apply_use_site_metadata(resolved, use_site_meta)

    @classmethod
    def _collect_route_param_declarations(
        cls,
        route: Route,
        handler_param_decls: Sequence[ParamDeclaration],
        provider_param_decls: Sequence[ParamDeclaration],
        *,
        prefix_segments: tuple[str | ParamSpec, ...] = (),
        path_fallback_types: Mapping[str, type[Any]] | None = None,
    ) -> tuple[ParamDeclaration, ...]:
        """Deduplicate consumer params, synthesize missing path template params, and overlay layer params."""
        deduped: dict[ParamKey, ParamDeclaration] = {}
        for decl in (*handler_param_decls, *provider_param_decls):
            if decl.location == "body":
                continue
            key = decl.param_key
            existing = deduped.get(key)
            if existing is None:
                deduped[key] = decl
            else:
                deduped[key] = cls._merge_duplicate_declaration(existing, decl)

        for seg in (*prefix_segments, *route.segments):
            if not isinstance(seg, ParamSpec):
                continue
            path_key: ParamKey = ("path", seg.name)
            if path_key not in deduped:
                fallback_type = (
                    path_fallback_types.get(seg.name) if path_fallback_types is not None else None
                ) or _PATH_PARAM_TYPES.get(seg.param_type, str)
                deduped[path_key] = ParamDeclaration(
                    param_name=seg.name,
                    location="path",
                    wire_name=seg.name,
                    annotation=fallback_type,
                )

        consumer_decls = list(deduped.values())
        if not route.parameters:
            return tuple(consumer_decls)

        applied = list(apply_layer_parameters(consumer_decls, route.parameters))
        seen_keys: set[ParamKey] = {decl.param_key for decl in applied if decl.location != "body"}
        for layer_kw in route.parameters:
            if not layer_kw.documentation_only:
                continue
            layer_key = layer_kw.param_key
            if layer_key is None or layer_key in seen_keys:
                continue
            seen_keys.add(layer_key)
            applied.append(cls._declaration_from_doc_only_layer_param(layer_kw, layer_key))
        return tuple(applied)

    @staticmethod
    def _merge_duplicate_declaration(
        existing: ParamDeclaration,
        incoming: ParamDeclaration,
    ) -> ParamDeclaration:
        """Merge constraint and OpenAPI metadata across duplicate consumer declarations for one key."""
        if incoming.constraints is None:
            return existing
        if existing.constraints is None:
            return msgspec.structs.replace(existing, constraints=incoming.constraints)
        merged_constraints = merge_parameter_kwargs(incoming.constraints, existing.constraints)
        return msgspec.structs.replace(existing, constraints=merged_constraints)

    @staticmethod
    def _declaration_from_doc_only_layer_param(
        layer_kw: ParameterKwarg,
        layer_key: "ParamKey",
    ) -> ParamDeclaration:
        """Build a synthetic ``ParamDeclaration`` for a ``documentation_only=True`` layer parameter."""
        doc_annotation = layer_kw.annotation
        if doc_annotation is Empty:
            if layer_kw.default is not Empty and layer_kw.default is not None:
                doc_annotation = type(layer_kw.default)
            else:
                doc_annotation = str
        has_default = layer_kw.default is not Empty or layer_kw.required is False
        default_val = layer_kw.default if layer_kw.default is not Empty else None
        return ParamDeclaration(
            param_name=layer_kw.name or layer_key[1],
            location=layer_key[0],
            wire_name=layer_key[1],
            annotation=doc_annotation,
            constraints=layer_kw,
            has_default=has_default,
            default=default_val,
        )

    @staticmethod
    def _attach_parameter_examples(param_obj: dict[str, Any], examples: Any) -> None:
        """Attach OpenAPI 3.1 ``example`` or ``examples`` onto a Parameter Object dictionary."""
        if isinstance(examples, Mapping):
            param_obj["examples"] = dict(examples)
            return
        if len(examples) == 1:
            single = examples[0]
            if isinstance(single, Mapping) and "value" in single:
                param_obj["examples"] = {"example_0": dict(single)}
            else:
                param_obj["example"] = single
            return
        param_obj["examples"] = {
            f"example_{idx}": (dict(item) if isinstance(item, Mapping) and "value" in item else {"value": item})
            for idx, item in enumerate(examples)
        }

    @staticmethod
    def _resolve_effective_di_registry(
        route: Route,
        *,
        di_registry: DIRegistry | None,
        di_plugins: Sequence[DIPlugin],
    ) -> DIRegistry | None:
        """Return a frozen ``DIRegistry`` for inspecting transitive route provider parameters."""
        if di_registry is not None:
            return di_registry if di_registry.is_frozen else di_registry.freeze()
        if not route.dependencies:
            return None
        try:
            return _build_seed_di_registry(route.dependencies, di_plugins=di_plugins)
        except DIGraphError:
            return None

    @staticmethod
    def _is_unrepresentable_schema_type(annotation: Any) -> bool:
        """Return True when ``annotation`` should not emit a JSON Schema in OpenAPI operations."""
        if (
            annotation is None
            or annotation is type(None)
            or annotation is Any
            or annotation is object
            or annotation is inspect.Parameter.empty
            or annotation is Empty
        ):
            return True
        return annotation in _NON_JSON_SCHEMA_TYPES

    @classmethod
    def _is_structured_generic_body_type(cls, annotation: Any) -> bool:
        """Return True when ``annotation`` is a parameterized structured generic or collection of structs."""
        origin = typing.get_origin(annotation)
        if origin is None:
            return False
        if is_struct_type(origin) or (
            inspect.isclass(origin)
            and (
                dataclasses.is_dataclass(origin)
                or hasattr(origin, "__pydantic_validator__")
                or hasattr(origin, "__attrs_attrs__")
            )
        ):
            return True
        if origin in (list, tuple, set, frozenset, Sequence, dict, Mapping):
            args = typing.get_args(annotation)
            return any(
                is_struct_type(arg)
                or (inspect.isclass(arg) and dataclasses.is_dataclass(arg))
                or cls._is_structured_generic_body_type(arg)
                for arg in args
                if arg is not Ellipsis
            )
        return False

    @staticmethod
    def _match_framework_seed_type(annotation: Any) -> type[Any] | None:
        """Return the matching framework seed type when ``annotation`` is a seed or Optional seed."""
        candidate: Any = annotation
        origin = typing.get_origin(candidate)
        if origin is typing.Union or origin is types.UnionType:
            non_none = [arg for arg in typing.get_args(candidate) if arg is not type(None)]
            if len(non_none) != 1:
                return None
            candidate = non_none[0]
        unwrapped_origin = typing.get_origin(candidate)
        if unwrapped_origin is not None:
            candidate = unwrapped_origin
        if inspect.isclass(candidate) and issubclass(candidate, _FRAMEWORK_SEED_TYPES):
            return candidate
        return None

    @classmethod
    def _is_framework_seed_type(cls, annotation: Any) -> bool:
        """Return True when ``annotation`` matches a framework seed type or its Optional union."""
        return cls._match_framework_seed_type(annotation) is not None


class OpenAPIPlugin(InitPlugin, ReceiveRoutePlugin):
    """First-party plugin managing OpenAPI 3.1/3.2 schema assembly and documentation portals."""

    __slots__ = (
        "_app",
        "_app_config",
        "_app_plugins",
        "_base_di_registry",
        "_builder",
        "_config",
        "_di_plugins",
        "_excluded_paths",
        "_pending_security_routes",
        "_plugins_resolved",
        "_schema_plugins",
        "_security_scheme_names",
    )

    def __init__(self, config: OpenAPIConfig | None = None) -> None:
        """Initialize the OpenAPI plugin with optional configuration."""
        self._config = config or OpenAPIConfig()
        self._builder = OpenAPISpecBuilder(config=self._config)
        self._excluded_paths = _excluded_paths_for_config(self._config)
        self._app: Vertebra | None = None
        self._app_config: AppConfig | None = None
        self._app_plugins: Sequence[Any] | None = None
        self._base_di_registry: DIRegistry | None = None
        self._pending_security_routes: list[Route] = []
        self._plugins_resolved = False
        self._di_plugins: tuple[DIPlugin, ...] = ()
        self._schema_plugins: tuple[OpenAPISchemaPlugin, ...] = ()
        self._security_scheme_names: dict[str, str] = {}

    @property
    def config(self) -> OpenAPIConfig:
        """Active OpenAPI 3.1/3.2 document and portal configuration."""
        return self._config

    @property
    def builder(self) -> OpenAPISpecBuilder:
        """Incremental OpenAPISpecBuilder accumulated across app init and route registration."""
        self._sync_pending_security()
        return self._builder

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Attach OpenAPI config/state, retain DI and schema plugins, and mount schema and portal routes."""
        app_config.openapi_config = self._config
        app_config.state["openapi_plugin"] = self
        app_config.state["openapi_builder"] = self._builder
        app_config.dependencies.setdefault(
            OpenAPIConfig,
            Provider.value(self._config, key=OpenAPIConfig, scope="app"),
        )
        app_config.dependencies.setdefault(
            OpenAPISpecBuilder,
            Provider.value(self._builder, key=OpenAPISpecBuilder, scope="app"),
        )
        self._app = None
        self._app_config = app_config
        self._app_plugins = app_config.plugins
        self._base_di_registry = None
        self._pending_security_routes = []
        self._plugins_resolved = False
        self._di_plugins = tuple(plugin for plugin in app_config.plugins if isinstance(plugin, DIPlugin))
        self._schema_plugins = tuple(plugin for plugin in app_config.plugins if isinstance(plugin, OpenAPISchemaPlugin))
        self._security_scheme_names = {}
        if self._bind_app not in app_config.on_app_ready:
            app_config.on_app_ready.append(self._bind_app)

        occupied = self._collect_occupied_get_paths(app_config.route_handlers)
        schema_path = normalize_path(self._config.schema_path)
        if schema_path not in occupied:
            app_config.route_handlers.append(
                Route(
                    method="GET",
                    path=self._config.schema_path,
                    handler=self._make_openapi_schema_handler(
                        self._builder,
                        sync_security=self._sync_pending_security,
                    ),
                    tags=(),
                    include_in_schema=False,
                )
            )
            occupied.add(schema_path)

        for docs_path, docs_html in self._config.render_docs_routes().items():
            norm_docs_path = normalize_path(docs_path)
            if norm_docs_path not in occupied:
                app_config.route_handlers.append(
                    Route(
                        method="GET",
                        path=docs_path,
                        handler=self._make_docs_handler(docs_html, docs_path),
                        tags=(),
                        include_in_schema=False,
                    )
                )
                occupied.add(norm_docs_path)

        return app_config

    def receive_route(self, route: Route) -> None:
        """Observe a registered route and incrementally record its OpenAPI operation; WebSocket routes are skipped."""
        if route.method == WEBSOCKET_METHOD or not route.include_in_schema or route.opt.get("exclude_from_schema"):
            return
        if normalize_path(route.path) in self._excluded_paths:
            return
        if not self._plugins_resolved and self._app_plugins is not None:
            self._di_plugins = tuple(plugin for plugin in self._app_plugins if isinstance(plugin, DIPlugin))
            self._schema_plugins = tuple(
                plugin for plugin in self._app_plugins if isinstance(plugin, OpenAPISchemaPlugin)
            )
            if self._app_config is not None:
                scopes = self._app_config.dependency_scopes or DEFAULT_SCOPES
                try:
                    self._base_di_registry = _build_seed_di_registry(
                        coerce_dependencies(self._app_config.dependencies),
                        scopes=scopes,
                        di_plugins=self._di_plugins,
                    )
                except DIGraphError:
                    self._base_di_registry = None
            self._plugins_resolved = True
        self._sync_security_schemes()
        route_registry = self._resolve_route_di_registry(route)
        self._builder.add_route(
            route,
            excluded_paths=self._excluded_paths,
            schema_plugins=self._schema_plugins,
            di_plugins=self._di_plugins,
            di_registry=route_registry,
            security_scheme_names=self._security_scheme_names,
        )
        if RUNTIME_PLAN_OPT_KEY not in route.opt and self._resolve_security_plugin() is not None:
            self._pending_security_routes.append(route)

    def _bind_app(self, app: Vertebra) -> None:
        """Retain the live ``Vertebra`` instance once initialization completes."""
        self._app = app
        self._builder._bind_app(app)
        self._sync_security_schemes()
        self._sync_pending_security()

    def _resolve_security_plugin(self) -> Any | None:
        """Return the active ``SecurityPlugin`` registered in app state, if present."""
        if self._app is not None:
            plugin = self._app.state.get("security_plugin")
            if plugin is not None:
                return plugin
        if self._app_config is not None:
            return self._app_config.state.get("security_plugin")
        return None

    def _sync_security_schemes(self) -> None:
        """Extract security schemes from the active ``SecurityPlugin`` into the builder."""
        security_plugin = self._resolve_security_plugin()
        if security_plugin is None:
            return
        self._security_scheme_names = _register_security_schemes(self._builder, security_plugin)

    def _sync_pending_security(self) -> None:
        """Apply compiled route security plans for routes observed before ``SecurityPlugin.receive_route``."""
        if not self._pending_security_routes:
            return
        self._sync_security_schemes()
        remaining: list[Route] = []
        for route in self._pending_security_routes:
            raw_plan = route.opt.get(RUNTIME_PLAN_OPT_KEY)
            if isinstance(raw_plan, SecurityRuntimePlan):
                security = _build_operation_security(raw_plan, self._security_scheme_names)
                self._builder._set_operation_security(route.path, route.method, security)
            else:
                remaining.append(route)
        self._pending_security_routes = remaining

    def _resolve_route_di_registry(self, route: Route) -> DIRegistry | None:
        """Resolve the frozen ``DIRegistry`` applicable to ``route`` for transitive parameter discovery."""
        if self._app is not None:
            return _resolve_app_route_registry(self._app, route)
        base = self._base_di_registry
        if base is None:
            return None
        if not route.dependencies:
            return base
        base_providers = base.providers
        if all(base_providers.get(key) is provider for key, provider in route.dependencies.items()):
            return base
        try:
            return base.merge(route.dependencies).freeze()
        except DIGraphError:
            return base

    @staticmethod
    def _collect_occupied_get_paths(route_handlers: Sequence[Any]) -> set[str]:
        """Collect normalized GET/ANY route paths already present in ``route_handlers``."""
        occupied: set[str] = set()
        for item in route_handlers:
            routes: Sequence[Route] = ()
            if isinstance(item, Route):
                routes = (item,)
            elif isinstance(item, Router):
                routes = item.routes
            elif isinstance(item, Controller):
                routes = type(item).get_routes(item)
            elif isinstance(item, type) and issubclass(item, Controller):
                routes = item.get_routes(None)
            elif callable(item):
                attached = getattr(item, "__vertebra_routes__", None)
                if attached:
                    routes = attached
            for route in routes:
                if route.method.upper() in {"GET", "ANY"}:
                    occupied.add(normalize_path(route.path))
        return occupied

    @staticmethod
    def _make_openapi_schema_handler(
        builder: OpenAPISpecBuilder,
        *,
        sync_security: Callable[[], None] | None = None,
    ) -> Callable[[], dict[str, Any]]:
        """Build the GET handler serving the live OpenAPI specification dictionary."""

        def _openapi_schema() -> dict[str, Any]:
            if sync_security is not None:
                sync_security()
            return builder.build()

        _openapi_schema.__name__ = "openapi_schema"
        _openapi_schema.__qualname__ = "Vertebra.openapi_schema"
        return _openapi_schema

    @staticmethod
    def _make_docs_handler(html_payload: str, route_label: str) -> Callable[[], Response]:
        """Build a GET handler serving pre-encoded UTF-8 HTML for a documentation portal route."""
        html_bytes = html_payload.encode("utf-8")

        def _docs_handler() -> Response:
            return Response(200, html_bytes, [("content-type", "text/html; charset=utf-8")])

        slug = route_label.strip("/").replace("/", "_") or "docs"
        _docs_handler.__name__ = f"docs_{slug}"
        _docs_handler.__qualname__ = f"Vertebra.docs_{slug}"
        return _docs_handler


_VALID_DOCS_BACKENDS: frozenset[str] = frozenset({"scalar", "swagger", "redoc", "elements", "rapidoc", "asyncapi"})
_FRAMEWORK_SEED_TYPES: tuple[type[Any], ...] = (
    Request,
    Vertebra,
    State,
    Route,
    SecurityContext,
    Principal,
    AuthorizationSnapshot,
    DIContext,
)
_NON_JSON_SCHEMA_TYPES: frozenset[Any] = frozenset(
    {
        bytes,
        bytearray,
        memoryview,
        RawBody,
        RawJsonResponse,
        RawMsgPackResponse,
        Response,
    }
)
_PATH_PARAM_TYPES: dict[str, type[Any]] = {
    "int": int,
    "i64": int,
    "u64": int,
    "float": float,
    "f64": float,
    "bool": bool,
    "uuid": UUID,
    "str": str,
    "string": str,
    "path": str,
}


def _resolve_path_param_converter(
    seg: ParamSpec,
    *,
    route: Route,
    app: Vertebra | None,
) -> PathParamConverter | None:
    """Resolve a custom ``PathParamConverter`` for ``seg`` across segment, route, app, and global scopes."""
    if seg.converter is not None:
        return seg.converter
    conv = route.path_converters.get(seg.param_type)
    if conv is not None:
        return conv
    if app is not None:
        conv = app.path_converters.get(seg.param_type)
        if conv is not None:
            return conv
    return get_path_converter(seg.param_type)


def _resolve_path_param_type(
    seg: ParamSpec,
    *,
    converter: PathParamConverter | None,
) -> type[Any]:
    """Return the fallback Python annotation for a path parameter segment."""
    builtin = _PATH_PARAM_TYPES.get(seg.param_type)
    if builtin is not None:
        return builtin
    if converter is not None and converter.openapi_schema is not None:
        schema_type = converter.openapi_schema.get("type")
        if schema_type == "integer":
            return int
        if schema_type == "number":
            return float
        if schema_type == "boolean":
            return bool
    return str


def _prefix_root_path(root_path: str, path: str) -> str:
    """Prefix a relative schema path with ``root_path`` unless it is empty or an HTTP(S) URL."""
    if not root_path or path.startswith(("http://", "https://")):
        return path
    return f"{root_path}/{path.lstrip('/')}"


def _openapi_version_tuple(version: str) -> tuple[int, int]:
    """Parse ``major.minor`` from an OpenAPI version string, defaulting to ``(3, 1)``."""
    parts = version.strip().split(".")
    if not parts or not parts[0].isdigit():
        return (3, 1)
    major = int(parts[0])
    if len(parts) < 2:
        return (major, 0)
    if not parts[1].isdigit():
        return (3, 1)
    return (major, int(parts[1]))


def _apply_use_site_metadata(schema: dict[str, Any], metadata: Mapping[str, Any]) -> dict[str, Any]:
    """Apply use-site schema metadata, wrapping ``$ref`` schemas in ``allOf`` when non-empty."""
    is_ref = "$ref" in schema
    filtered: dict[str, Any] = {}
    for key, value in metadata.items():
        if value is None:
            continue
        if key in ("title", "description") and value == "":
            continue
        if not is_ref and key in schema and schema[key] == value:
            continue
        filtered[key] = value
    if not filtered:
        return dict(schema)
    if is_ref:
        return {"allOf": [dict(schema)], **filtered}
    merged = dict(schema)
    for key, value in filtered.items():
        if key in ("title", "default"):
            merged.setdefault(key, value)
        else:
            merged[key] = value
    return merged


def _excluded_paths_for_config(cfg: OpenAPIConfig) -> frozenset[str]:
    """Return normalized OpenAPI schema and documentation portal paths excluded from operations."""
    return frozenset(
        normalize_path(path)
        for path in (
            cfg.schema_path,
            cfg.scalar.path,
            cfg.swagger.path,
            cfg.redoc.path,
            cfg.elements.path,
            cfg.rapidoc.path,
            cfg.asyncapi.path,
            cfg.asyncapi.schema_path,
        )
    )


def _build_seed_di_registry(
    dependencies: Mapping[DependencyKey, Provider],
    *,
    scopes: Sequence[str] = DEFAULT_SCOPES,
    di_plugins: Sequence[DIPlugin] = (),
) -> DIRegistry:
    """Build and freeze a ``DIRegistry`` seeded with framework types and ``dependencies``."""
    registry = DIRegistry(name="openapi", providers=(), scopes=scopes, di_plugins=di_plugins)
    if "app" in registry.scopes:
        registry.register_seed(Vertebra, scope="app")
        registry.register_seed(State, scope="app")
    if "request" in registry.scopes:
        registry.register_seed(Request, scope="request")
        registry.register_seed(Route, scope="request")
        registry.register_seed(SecurityContext, scope="request")
        registry.register_seed(Principal, scope="request")
        registry.register_seed(AuthorizationSnapshot, scope="request")
    if dependencies:
        registry.register_many(dependencies)
    return registry.freeze()


def _resolve_mounted_vertebra(target: Any) -> Vertebra | None:
    """Resolve a live or lazy string mount target to a ``Vertebra`` instance if applicable."""
    if isinstance(target, Vertebra):
        return target
    if not isinstance(target, str):
        return None
    try:
        spec_mod = ensure_module("vertebra.server.mounts.spec")
        resolved = spec_mod.resolve_mount_target(target)
    except (ImportError, AttributeError, TypeError, ValueError, RuntimeError):
        return None
    return resolved if isinstance(resolved, Vertebra) else None


def _resolve_app_route_registry(app: Vertebra, route: Route) -> DIRegistry:
    """Return the effective frozen ``DIRegistry`` for a route registered on ``app``."""
    handler_fn = app._handlers.get(make_handler_id(route.method, route.path))
    attached: DIRegistry | None = getattr(handler_fn, "__vertebra_di_registry__", None)
    if attached is not None:
        return attached
    if route.dependencies:
        return app.dependency_registry.merge(route.dependencies).freeze()
    return app.dependency_registry


def _register_security_schemes(
    builder: OpenAPISpecBuilder,
    security_plugin: Any,
) -> dict[str, str]:
    """Extract OpenAPI security schemes from ``security_plugin`` and return mechanism-to-scheme names."""
    if security_plugin is None:
        return {}
    mechanisms: Sequence[Any] = getattr(security_plugin, "_mechanisms", ())
    if not mechanisms:
        return {}
    has_jwt_bearer = (
        getattr(security_plugin, "jwt_auth", None) is not None
        or getattr(security_plugin, "jwks_verifier", None) is not None
    )
    iap_sources: Sequence[Any] = getattr(security_plugin, "_iap_sources", ())
    iap_headers: dict[str, str] = {}
    for entry in iap_sources:
        if isinstance(entry, tuple) and len(entry) >= 2 and isinstance(entry[0], str) and isinstance(entry[1], str):
            iap_headers[entry[0]] = entry[1]
    resolved_cookie = getattr(security_plugin, "_resolved_session_cookie", None)
    if not isinstance(resolved_cookie, str) or not resolved_cookie:
        cfg = getattr(security_plugin, "config", None)
        cfg_cookie = getattr(cfg, "session_cookie", None)
        resolved_cookie = cfg_cookie if isinstance(cfg_cookie, str) and cfg_cookie else "__Host-session"

    scheme_name_by_mech: dict[str, str] = {}
    for mech in mechanisms:
        if not isinstance(mech, AuthenticationMechanism):
            continue
        scheme_name = mech.security_scheme_name or mech.name
        scheme: dict[str, Any] | None = None
        if isinstance(mech.security_scheme, Mapping) and mech.security_scheme:
            scheme = dict(mech.security_scheme)
        elif mech.name == "bearer" and (has_jwt_bearer or mech.header_credential):
            scheme = {"type": "http", "scheme": "bearer", "bearerFormat": "JWT"}
        elif mech.name in iap_headers:
            scheme = {"type": "apiKey", "in": "header", "name": iap_headers[mech.name]}
        elif mech.session_capable or mech.security_scheme_in == "cookie":
            scheme = {"type": "apiKey", "in": "cookie", "name": resolved_cookie}
        if scheme is not None:
            builder.add_security_scheme(scheme_name, scheme)
            scheme_name_by_mech[mech.name] = scheme_name
    return scheme_name_by_mech


def _build_operation_security(
    plan: SecurityRuntimePlan | None,
    scheme_name_by_mech: Mapping[str, str],
) -> list[dict[str, list[str]]] | None:
    """Convert a compiled ``SecurityRuntimePlan`` into an OpenAPI per-operation ``security`` list."""
    if plan is None or plan.is_public or plan.is_excluded or not plan.alternatives:
        return None
    requirements: list[dict[str, list[str]]] = []
    for alternative in plan.alternatives:
        entry: dict[str, list[str]] = {}
        for req in alternative:
            scheme_name = scheme_name_by_mech.get(req.name)
            if scheme_name is None:
                continue
            existing = entry.get(scheme_name)
            if existing is None:
                entry[scheme_name] = list(req.scopes)
            elif req.scopes:
                entry[scheme_name] = list(dict.fromkeys((*existing, *req.scopes)))
        if entry and entry not in requirements:
            requirements.append(entry)
    if not requirements:
        return None
    if plan.is_optional:
        requirements.append({})
    return requirements
