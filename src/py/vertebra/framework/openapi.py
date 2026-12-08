"""OpenAPI 3.1/3.2 specification generator and configurable multi-backend documentation portal."""

from __future__ import annotations

import html
import inspect
import types
import typing
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Literal

import msgspec

from vertebra._vertebra import Request, Response
from vertebra.build._assets import escape_html_json
from vertebra.framework._app import State, Vertebra
from vertebra.framework._plugins import (
    DIPlugin,
    FieldDefinition,
    InitPlugin,
    MsgspecDIPlugin,
    OpenAPISchemaPlugin,
    ReceiveRoutePlugin,
)
from vertebra.framework._router import Controller, ParamSpec, Route, Router, normalize_path
from vertebra.framework.di import Provider, inspect_callable_bindings
from vertebra.framework.params import extract_param_declaration
from vertebra.framework.security import Principal, SecurityContext
from vertebra.utils.serializers import encode_json, format_json, schema_components

if TYPE_CHECKING:
    from vertebra.framework._config import AppConfig

__all__ = (
    "AsyncAPIDocsConfig",
    "DocsBackendType",
    "ElementsDocsConfig",
    "OpenAPIConfig",
    "OpenAPIPlugin",
    "OpenAPISpecBuilder",
    "RapiDocDocsConfig",
    "RedocDocsConfig",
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

    def render_html(self, title: str = "Vertebra Realtime API") -> str:
        """Render the HTML document for the AsyncAPI 3.0 documentation viewer."""
        return render_asyncapi_html(self, title=title)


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
        cfg.bundle_js_path if cfg.offline else "https://cdn.jsdelivr.net/npm/redoc@next/bundles/redoc.standalone.js"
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


class OpenAPIConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """OpenAPI 3.1/3.2 document and multi-backend interactive UI configuration."""

    title: str = "Vertebra API"
    version: str = "0.1.0"
    description: str = ""
    openapi_version: str = "3.1.0"
    schema_path: str = "/openapi.json"
    default_docs: DocsBackendType = "scalar"
    enabled_docs: tuple[DocsBackendType, ...] = ("scalar", "swagger", "asyncapi")
    scalar: ScalarDocsConfig = msgspec.field(default_factory=ScalarDocsConfig)
    swagger: SwaggerDocsConfig = msgspec.field(default_factory=SwaggerDocsConfig)
    redoc: RedocDocsConfig = msgspec.field(default_factory=RedocDocsConfig)
    elements: ElementsDocsConfig = msgspec.field(default_factory=ElementsDocsConfig)
    rapidoc: RapiDocDocsConfig = msgspec.field(default_factory=RapiDocDocsConfig)
    asyncapi: AsyncAPIDocsConfig = msgspec.field(default_factory=AsyncAPIDocsConfig)

    def __post_init__(self) -> None:
        """Validate default_docs and enabled_docs backend identifiers."""
        if self.default_docs not in _VALID_DOCS_BACKENDS:
            msg = f"Unsupported docs backend {self.default_docs!r}; expected one of {sorted(_VALID_DOCS_BACKENDS)}"
            raise ValueError(msg)
        for backend in self.enabled_docs:
            if backend not in _VALID_DOCS_BACKENDS:
                msg = f"Unsupported docs backend {backend!r}; expected one of {sorted(_VALID_DOCS_BACKENDS)}"
                raise ValueError(msg)

    def render_docs_routes(self) -> dict[str, str]:
        """Return a mapping of route path to rendered HTML for all enabled documentation backends."""
        rendered: dict[str, str] = {}
        active = set(self.enabled_docs) | {self.default_docs}
        if "scalar" in active:
            rendered[self.scalar.path] = self.scalar.render_html(
                title=self.title,
                default_schema_url=self.schema_path,
            )
        if "swagger" in active:
            rendered[self.swagger.path] = self.swagger.render_html(
                title=self.title,
                schema_url=self.schema_path,
            )
        if "redoc" in active:
            rendered[self.redoc.path] = self.redoc.render_html(
                title=self.title,
                schema_url=self.schema_path,
            )
        if "elements" in active:
            rendered[self.elements.path] = self.elements.render_html(
                title=self.title,
                schema_url=self.schema_path,
            )
        if "rapidoc" in active:
            rendered[self.rapidoc.path] = self.rapidoc.render_html(
                title=self.title,
                schema_url=self.schema_path,
            )
        if "asyncapi" in active:
            rendered[self.asyncapi.path] = self.asyncapi.render_html(title=self.title)
        return rendered


class OpenAPISpecBuilder:
    """Constructs OpenAPI 3.1/3.2 documents from route metadata and msgspec.Struct types."""

    __slots__ = ("_config", "_paths", "_schemas")

    def __init__(self, config: OpenAPIConfig | None = None) -> None:
        """Initialize builder with OpenAPI configuration."""
        self._config = config or OpenAPIConfig()
        self._paths: dict[str, dict[str, Any]] = {}
        self._schemas: dict[str, dict[str, Any]] = {}

    @property
    def config(self) -> OpenAPIConfig:
        """Active OpenAPI 3.1/3.2 document and portal configuration."""
        return self._config

    @classmethod
    def from_app(cls, app: Vertebra, config: OpenAPIConfig | None = None) -> OpenAPISpecBuilder:
        """Build an OpenAPISpecBuilder by inspecting routes on a Vertebra instance."""
        cfg = config or OpenAPIConfig()
        builder = cls(config=cfg)
        excluded_paths = _excluded_paths_for_config(cfg)
        schema_plugins = app.plugins.openapi
        di_plugins = app.plugins.di
        for route in app.routes:
            builder.add_route(
                route,
                excluded_paths=excluded_paths,
                schema_plugins=schema_plugins,
                di_plugins=di_plugins,
            )
        return builder

    def add_route(
        self,
        route: Route,
        *,
        excluded_paths: frozenset[str] | None = None,
        schema_plugins: Sequence[OpenAPISchemaPlugin] = (),
        di_plugins: Sequence[DIPlugin] = (),
    ) -> None:
        """Inspect a single Route and register its OpenAPI operation with DI parameter exclusion."""
        if not route.include_in_schema or route.opt.get("exclude_from_schema"):
            return
        effective_excluded = _excluded_paths_for_config(self._config) if excluded_paths is None else excluded_paths
        if normalize_path(route.path) in effective_excluded:
            return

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

        path_param_names = frozenset(seg.name for seg in route.segments if isinstance(seg, ParamSpec))
        custom_schema_plugins = tuple(p for p in schema_plugins if not isinstance(p, MsgspecDIPlugin))
        request_body_schema: Any = None
        for binding in inspect_callable_bindings(handler, di_plugins=di_plugins):
            if binding.marker is not None or self._is_framework_seed_type(binding.annotation):
                continue
            param_decl = extract_param_declaration(
                binding.name,
                binding.raw_annotation,
                has_default=binding.has_default,
                default=binding.default,
                path_param_names=path_param_names,
            )
            if param_decl is not None and param_decl.location == "body":
                request_body_schema = param_decl.annotation
                break
            if inspect.isclass(binding.annotation) and issubclass(binding.annotation, msgspec.Struct):
                request_body_schema = binding.annotation
                break
            if custom_schema_plugins and binding.annotation is not inspect.Parameter.empty:
                candidate = binding.raw_annotation if binding.raw_annotation is not Any else binding.annotation
                field_def = FieldDefinition.from_annotation(candidate, name=binding.name)
                if any(plugin.is_plugin_supported_field(field_def) for plugin in custom_schema_plugins):
                    request_body_schema = candidate
                    break

        self.add_operation(
            path=route.path,
            method=route.method,
            summary=inspect.getdoc(handler) or "",
            operation_id=route.name or getattr(handler, "__name__", None),
            response_schema=resp_schema,
            request_body_schema=request_body_schema,
            tags=route.tags,
            schema_plugins=schema_plugins,
        )

    def add_operation(
        self,
        path: str,
        method: str,
        *,
        summary: str = "",
        operation_id: str | None = None,
        response_schema: Any = None,
        request_body_schema: Any = None,
        tags: tuple[str, ...] = (),
        schema_plugins: Sequence[OpenAPISchemaPlugin] = (),
    ) -> None:
        """Register an HTTP operation in the OpenAPI path map."""
        method_lower = method.lower()
        op: dict[str, Any] = {
            "summary": summary,
            "operationId": operation_id or f"{method_lower}_{path.strip('/').replace('/', '_') or 'root'}",
            "responses": {"200": {"description": "Successful Response"}},
        }
        if tags:
            op["tags"] = list(tags)
        resolved_body = self._resolve_schema_object(
            request_body_schema,
            schema_plugins=schema_plugins,
            default_name="RequestModel",
        )
        if resolved_body is not None:
            op["requestBody"] = {
                "required": True,
                "content": {"application/json": {"schema": resolved_body}},
            }
        resolved_response = self._resolve_schema_object(
            response_schema,
            schema_plugins=schema_plugins,
            default_name="ResponseModel",
        )
        if resolved_response is not None:
            op["responses"]["200"]["content"] = {
                "application/json": {"schema": resolved_response},
            }
        self._paths.setdefault(path, {})[method_lower] = op

    def build(self) -> dict[str, Any]:
        """Build and return the complete OpenAPI specification dictionary."""
        doc: dict[str, Any] = {
            "openapi": self._config.openapi_version,
            "info": {
                "title": self._config.title,
                "version": self._config.version,
                "description": self._config.description,
            },
            "paths": dict(self._paths),
        }
        if self._schemas:
            doc["components"] = {"schemas": dict(self._schemas)}
        return doc

    def to_json(self) -> str:
        """Serialize the complete OpenAPI specification dictionary to formatted JSON."""
        return format_json(self.build())

    def _resolve_schema_object(
        self,
        schema_type: Any,
        *,
        schema_plugins: Sequence[OpenAPISchemaPlugin],
        default_name: str,
    ) -> dict[str, Any] | None:
        """Resolve an OpenAPI JSON Schema dict for ``schema_type`` using custom plugins or msgspec."""
        if schema_type is None or schema_type is type(None):
            return None

        field_def = FieldDefinition.from_annotation(schema_type)
        for plugin in schema_plugins:
            if isinstance(plugin, MsgspecDIPlugin):
                continue
            if plugin.is_plugin_supported_field(field_def):
                return dict(plugin.to_openapi_schema(field_def, schema_creator=self))

        target = field_def.annotation
        if not inspect.isclass(target):
            return None

        try:
            schemas, components = schema_components(
                (target,),
                ref_template="#/components/schemas/{name}",
            )
        except TypeError:
            return None

        self._schemas.update(components)
        if schemas:
            return dict(schemas[0])
        schema_name = getattr(target, "__name__", default_name)
        return {"$ref": f"#/components/schemas/{schema_name}"}

    @staticmethod
    def _is_framework_seed_type(annotation: Any) -> bool:
        """Return True when ``annotation`` matches a framework seed type or its Optional union."""
        candidate = annotation
        origin = typing.get_origin(candidate)
        if origin is typing.Union or origin is types.UnionType:
            non_none = [arg for arg in typing.get_args(candidate) if arg is not type(None)]
            if len(non_none) == 1:
                candidate = non_none[0]
        return inspect.isclass(candidate) and issubclass(candidate, _FRAMEWORK_SEED_TYPES)


class OpenAPIPlugin(InitPlugin, ReceiveRoutePlugin):
    """First-party plugin managing OpenAPI 3.1/3.2 schema assembly and documentation portals."""

    __slots__ = (
        "_app_plugins",
        "_builder",
        "_config",
        "_di_plugins",
        "_excluded_paths",
        "_plugins_resolved",
        "_schema_plugins",
    )

    def __init__(self, config: OpenAPIConfig | None = None) -> None:
        """Initialize the OpenAPI plugin with optional configuration."""
        self._config = config or OpenAPIConfig()
        self._builder = OpenAPISpecBuilder(config=self._config)
        self._excluded_paths = _excluded_paths_for_config(self._config)
        self._app_plugins: Sequence[Any] | None = None
        self._plugins_resolved = False
        self._di_plugins: tuple[DIPlugin, ...] = ()
        self._schema_plugins: tuple[OpenAPISchemaPlugin, ...] = ()

    @property
    def config(self) -> OpenAPIConfig:
        """Active OpenAPI 3.1/3.2 document and portal configuration."""
        return self._config

    @property
    def builder(self) -> OpenAPISpecBuilder:
        """Incremental OpenAPISpecBuilder accumulated across app init and route registration."""
        return self._builder

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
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
        self._app_plugins = app_config.plugins
        self._plugins_resolved = False
        self._di_plugins = tuple(plugin for plugin in app_config.plugins if isinstance(plugin, DIPlugin))
        self._schema_plugins = tuple(plugin for plugin in app_config.plugins if isinstance(plugin, OpenAPISchemaPlugin))

        occupied = self._collect_occupied_get_paths(app_config.route_handlers)
        schema_path = normalize_path(self._config.schema_path)
        if schema_path not in occupied:
            app_config.route_handlers.append(
                Route(
                    method="GET",
                    path=self._config.schema_path,
                    handler=self._make_openapi_schema_handler(self._builder),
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
        """Observe a registered route and incrementally record its OpenAPI operation."""
        if not route.include_in_schema or route.opt.get("exclude_from_schema"):
            return
        if normalize_path(route.path) in self._excluded_paths:
            return
        if not self._plugins_resolved and self._app_plugins is not None:
            self._di_plugins = tuple(plugin for plugin in self._app_plugins if isinstance(plugin, DIPlugin))
            self._schema_plugins = tuple(
                plugin for plugin in self._app_plugins if isinstance(plugin, OpenAPISchemaPlugin)
            )
            self._plugins_resolved = True
        self._builder.add_route(
            route,
            excluded_paths=self._excluded_paths,
            schema_plugins=self._schema_plugins,
            di_plugins=self._di_plugins,
        )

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
    def _make_openapi_schema_handler(builder: OpenAPISpecBuilder) -> Callable[[], dict[str, Any]]:
        """Build the GET handler serving the live OpenAPI specification dictionary."""

        def _openapi_schema() -> dict[str, Any]:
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
    SecurityContext,
    Principal,
)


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
