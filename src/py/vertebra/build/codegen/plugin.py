"""Codegen extension plugin for Vertebra and Litestar applications."""

import asyncio
import inspect
import types
import typing
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

import msgspec
from msgspec.inspect import is_struct_type

from vertebra.agent.core.schema import Tool
from vertebra.build.codegen._manifest import ManifestGenerator
from vertebra.build.codegen.asyncapi import AsyncAPIGenerator, render_channels_ts
from vertebra.build.codegen.inertia import (
    _build_inertia_pages_payload,
    _extract_shared_props_from_app,
    _resolve_inertia_config,
    extract_inertia_pages,
    render_inertia_dts,
    render_page_props_ts,
)
from vertebra.build.codegen.metadata import RouteMetadata, _filter_routes
from vertebra.build.codegen.openapi import OpenAPIGenerator
from vertebra.build.codegen.procedures import (
    ProcedureClientGenerator,
    ProcedureInfo,
    ProcedureRegistry,
    get_procedure_registry,
)
from vertebra.build.codegen.protobuf import ProtobufGenerator
from vertebra.build.codegen.typescript import TypeScriptGenerator, render_routes_ts
from vertebra.build.codegen.valibot import ValibotGenerator
from vertebra.build.codegen.zod import ZodGenerator
from vertebra.build.config import (
    BuildConfig,
    normalize_codegen_targets,
    validate_nonblank_str,
    validate_protobuf_package,
    validate_protobuf_service,
    validate_route_patterns,
)
from vertebra.extensions.grpc.registry import grpc_method
from vertebra.framework.plugins import InitPlugin
from vertebra.utils.serializers import format_json

if TYPE_CHECKING:
    from vertebra.agent.mcp.registry import ToolRegistry
    from vertebra.extensions.grpc.registry import GrpcServiceRegistry

__all__ = (
    "CODEGEN_STATE_KEY",
    "CodegenConfig",
    "CodegenPlugin",
)

CODEGEN_STATE_KEY: str = "codegen"


class CodegenConfig(msgspec.Struct, frozen=True, gc=False):
    """Configuration controlling multi-target schema and RPC client emission."""

    output_dir: Path = Path("src/generated")
    """Target directory where generated schema and TypeScript files are written."""
    enable_valibot: bool = True
    """Emit Valibot runtime validator definitions (``schemas.valibot.ts``)."""
    enable_zod: bool = True
    """Emit Zod runtime validator definitions (``schemas.zod.ts``)."""
    enable_openapi: bool = True
    """Emit an OpenAPI 3.1.0 specification (``openapi.json``)."""
    enable_protobuf: bool = False
    """Emit a Protobuf v3 service definition (``service.proto``)."""
    enable_procedures: bool = False
    """Emit typed RPC procedure client definitions (``procedures.client.ts``)."""
    openapi_title: str = "Vertebra API"
    """Document title placed in generated OpenAPI and fallback AsyncAPI metadata."""
    openapi_version: str = "1.0.0"
    """Document version placed in generated OpenAPI and fallback AsyncAPI metadata."""
    protobuf_package: str = "vertebra.v1"
    """Protobuf package identifier used when ``enable_protobuf`` is True."""
    protobuf_service: str = "VertebraService"
    """Protobuf service name used when ``enable_protobuf`` is True."""
    enable_typescript: bool = False
    """Emit ambient TypeScript declarations (``types.d.ts``)."""
    enable_routes: bool = False
    """Emit self-contained typed route helpers (``routes.ts``)."""
    enable_manifest: bool = False
    """Emit a JSON route manifest (``manifest.json``)."""
    enable_inertia_types: bool = False
    """Emit Inertia page prop definitions (``inertia-pages.json``, ``page-props.ts``, and ``inertia.d.ts``)."""
    enable_asyncapi: bool = False
    """Emit a normalized AsyncAPI 3.0.0 specification (``asyncapi.json``)."""
    enable_channels: bool = False
    """Emit typed AsyncAPI channel helpers (``channels.ts``)."""
    only_routes: tuple[str, ...] = ()
    """Optional glob or substring patterns restricting emitted routes to matching operation IDs or paths."""
    exclude_routes: tuple[str, ...] = ()
    """Optional glob or substring patterns excluding matching operation IDs or paths from emission."""
    csrf_cookie_name: str = "vtb_csrf"
    """Default CSRF cookie name emitted into ``routes.ts`` when no ``CsrfConfig`` is attached to the app."""
    csrf_header_name: str = "x-csrf-token"
    """Default CSRF header name emitted into ``routes.ts`` when no ``CsrfConfig`` is attached to the app."""

    def __post_init__(self) -> None:
        """Validate document metadata, CSRF names, route filter patterns, and Protobuf identifiers."""
        msgspec.structs.force_setattr(
            self,
            "openapi_title",
            validate_nonblank_str(self.openapi_title, field_name="openapi_title"),
        )
        msgspec.structs.force_setattr(
            self,
            "openapi_version",
            validate_nonblank_str(self.openapi_version, field_name="openapi_version"),
        )
        msgspec.structs.force_setattr(
            self,
            "protobuf_package",
            validate_protobuf_package(self.protobuf_package, field_name="protobuf_package"),
        )
        msgspec.structs.force_setattr(
            self,
            "protobuf_service",
            validate_protobuf_service(self.protobuf_service, field_name="protobuf_service"),
        )
        msgspec.structs.force_setattr(
            self,
            "csrf_cookie_name",
            validate_nonblank_str(self.csrf_cookie_name, field_name="csrf_cookie_name"),
        )
        msgspec.structs.force_setattr(
            self,
            "csrf_header_name",
            validate_nonblank_str(self.csrf_header_name, field_name="csrf_header_name"),
        )
        msgspec.structs.force_setattr(
            self,
            "only_routes",
            validate_route_patterns(self.only_routes, field_name="only_routes"),
        )
        msgspec.structs.force_setattr(
            self,
            "exclude_routes",
            validate_route_patterns(self.exclude_routes, field_name="exclude_routes"),
        )

    @classmethod
    def from_build(
        cls,
        config: BuildConfig,
        *,
        project_dir: Path | str | None = None,
        output_dir: Path | None = None,
        targets: str | Sequence[str] | None = None,
    ) -> "CodegenConfig":
        """Build a CodegenConfig from a validated BuildConfig with optional output and schema target overrides."""
        resolved_output = (
            output_dir
            if output_dir is not None
            else (Path(project_dir) / config.codegen_output if project_dir is not None else Path(config.codegen_output))
        )
        explicit_targets = targets is not None
        selected_targets: str | Sequence[str] = targets if targets is not None else config.codegen_targets
        base = cls.from_targets(
            selected_targets,
            output_dir=resolved_output,
            only_routes=config.codegen_only_routes,
            exclude_routes=config.codegen_exclude_routes,
            csrf_cookie_name=config.codegen_csrf_cookie_name,
            csrf_header_name=config.codegen_csrf_header_name,
            openapi_title=config.codegen_openapi_title,
            openapi_version=config.codegen_openapi_version,
            protobuf_package=config.codegen_protobuf_package,
            protobuf_service=config.codegen_protobuf_service,
        )
        non_schema_toggles = (
            ("enable_typescript", config.codegen_enable_typescript),
            ("enable_routes", config.codegen_enable_routes),
            ("enable_manifest", config.codegen_enable_manifest),
            ("enable_procedures", config.codegen_enable_procedures),
        )
        overrides: dict[str, Any] = {field_name: value for field_name, value in non_schema_toggles if value is not None}
        if not explicit_targets:
            schema_toggles = (
                ("enable_inertia_types", config.codegen_enable_inertia_types),
                ("enable_asyncapi", config.codegen_enable_asyncapi),
                ("enable_channels", config.codegen_enable_channels),
                ("enable_zod", config.codegen_enable_zod),
                ("enable_valibot", config.codegen_enable_valibot),
                ("enable_openapi", config.codegen_enable_openapi),
                ("enable_protobuf", config.codegen_enable_protobuf),
            )
            overrides.update({field_name: value for field_name, value in schema_toggles if value is not None})
        return msgspec.structs.replace(base, **overrides) if overrides else base

    @classmethod
    def from_targets(
        cls,
        targets: str | Sequence[str],
        *,
        output_dir: Path = Path(".vertebra/generated"),
        enable_typescript: bool = True,
        enable_routes: bool = True,
        enable_manifest: bool = True,
        enable_procedures: bool = False,
        enable_inertia_types: bool = False,
        enable_asyncapi: bool = False,
        enable_channels: bool = False,
        only_routes: tuple[str, ...] = (),
        exclude_routes: tuple[str, ...] = (),
        csrf_cookie_name: str = "vtb_csrf",
        csrf_header_name: str = "x-csrf-token",
        openapi_title: str = "Vertebra API",
        openapi_version: str = "1.0.0",
        protobuf_package: str = "vertebra.v1",
        protobuf_service: str = "VertebraService",
    ) -> "CodegenConfig":
        """Build a CodegenConfig from canonical schema target names."""
        selected = set(normalize_codegen_targets(targets))
        return cls(
            output_dir=output_dir,
            enable_valibot="valibot" in selected,
            enable_zod="zod" in selected,
            enable_openapi="openapi" in selected,
            enable_protobuf="protobuf" in selected,
            enable_procedures=enable_procedures,
            openapi_title=openapi_title,
            openapi_version=openapi_version,
            protobuf_package=protobuf_package,
            protobuf_service=protobuf_service,
            enable_typescript=enable_typescript,
            enable_routes=enable_routes,
            enable_manifest=enable_manifest,
            enable_inertia_types=enable_inertia_types or ("inertia" in selected),
            enable_asyncapi=enable_asyncapi or ("asyncapi" in selected),
            enable_channels=enable_channels or ("asyncapi" in selected),
            only_routes=only_routes,
            exclude_routes=exclude_routes,
            csrf_cookie_name=csrf_cookie_name,
            csrf_header_name=csrf_header_name,
        )

    @classmethod
    def load(cls, pyproject_path: Path | str) -> "CodegenConfig":
        """Load codegen configuration from ``[tool.vertebra]`` in *pyproject.toml*."""
        path = Path(pyproject_path)
        project_dir = path.parent if (path.is_file() or path.suffix == ".toml") else path
        build_cfg = BuildConfig.load(path)
        return cls.from_build(build_cfg, project_dir=project_dir)


class CodegenPlugin(InitPlugin):
    """Plugin orchestrating TypeScript, routes, manifest, Valibot, Zod, OpenAPI 3.1.0, Protobuf v3, and @procedure output."""

    __slots__ = ("config", "grpc_registry", "mcp_registry", "procedures", "registry")

    def __init__(
        self,
        config: CodegenConfig | None = None,
        registry: ProcedureRegistry | None = None,
        *,
        procedures: tuple[Callable[..., Any], ...] = (),
        mcp_registry: "ToolRegistry | None" = None,
        grpc_registry: "GrpcServiceRegistry | None" = None,
    ) -> None:
        self.config = config if config is not None else CodegenConfig()
        self.registry = registry if registry is not None else get_procedure_registry()
        self.procedures: tuple[Callable[..., Any], ...] = tuple(procedures)
        self.mcp_registry = mcp_registry
        self.grpc_registry = grpc_registry

    def install_state(self, state_mapping: dict[str, Any]) -> CodegenConfig:
        """Register the CodegenConfig in application state."""
        state_mapping[CODEGEN_STATE_KEY] = self.config
        return self.config

    def on_app_init(self, app_config: Any) -> Any:
        """Configure Vertebra or Litestar AppConfig with codegen state and bind explicitly supplied procedures."""
        self._bind_procedures()
        target_state = getattr(app_config, "state", None)
        if isinstance(target_state, dict):
            self.install_state(target_state)
        elif target_state is not None and hasattr(target_state, "update"):
            holder: dict[str, Any] = {}
            self.install_state(holder)
            target_state.update(holder)
        return app_config

    def _bind_procedures(self) -> None:
        """Prevalidate and register explicitly supplied @procedure callables into app-owned MCP and gRPC registries."""
        if not self.procedures:
            return
        if self.mcp_registry is not None and not callable(getattr(self.mcp_registry, "register_tool", None)):
            msg = "mcp_registry must provide a callable register_tool method"
            raise ValueError(msg)
        if self.grpc_registry is not None and not callable(getattr(self.grpc_registry, "register", None)):
            msg = "grpc_registry must provide a callable register method"
            raise ValueError(msg)

        infos: list[ProcedureInfo] = []
        seen_names: set[str] = set()
        for item in self.procedures:
            info = getattr(item, "__procedure_info__", None)
            if not isinstance(info, ProcedureInfo):
                msg = f"Supplied procedure {item!r} is not decorated with @procedure"
                raise ValueError(msg)
            if info.name in seen_names:
                msg = f"Duplicate procedure name {info.name!r} supplied to CodegenPlugin"
                raise ValueError(msg)
            seen_names.add(info.name)
            infos.append(info)

        prepared_mcp_tools: list[Any] = []
        prepared_grpc_handlers: list[Callable[..., Any]] = []

        if self.mcp_registry is not None:
            existing_tools = self.mcp_registry.list_tools() if hasattr(self.mcp_registry, "list_tools") else []
            existing_tool_names = {t.name for t in existing_tools}
            for info in infos:
                if not info.mcp_enabled:
                    continue
                if info.name in existing_tool_names:
                    msg = f"MCP tool {info.name!r} is already registered in mcp_registry"
                    raise ValueError(msg)
                prepared_mcp_tools.append(
                    Tool(
                        info.func,
                        name=info.name,
                        description=info.mcp_description,
                        annotations=info.mcp_hints,
                    )
                )

        if self.grpc_registry is not None:
            existing_methods = getattr(self.grpc_registry, "methods", {})
            package = self.config.protobuf_package
            service = self.config.protobuf_service
            qualified_service = f"{package}.{service}" if package else service

            for info in infos:
                if not info.grpc_enabled:
                    continue
                full_path = f"/{qualified_service}/{info.name}"
                if full_path in existing_methods:
                    msg = f"gRPC method {full_path!r} is already registered in grpc_registry"
                    raise ValueError(msg)
                adapted = _adapt_procedure_for_grpc(info)
                decorated = grpc_method(service=service, package=package, name=info.name)(adapted)
                prepared_grpc_handlers.append(decorated)

        if self.mcp_registry is not None:
            for tool_obj in prepared_mcp_tools:
                self.mcp_registry.register_tool(tool_obj)
        if self.grpc_registry is not None:
            for handler in prepared_grpc_handlers:
                self.grpc_registry.register(handler)

    def emit_all(
        self,
        routes: Sequence[RouteMetadata],
        *,
        output_dir: Path | None = None,
        app: Any = None,
    ) -> dict[str, Path]:
        """Write all enabled targets to output_dir and return a map of target to file path."""
        out = output_dir or self.config.output_dir
        out.mkdir(parents=True, exist_ok=True)
        written: dict[str, Path] = {}
        effective_routes = (
            _filter_routes(
                routes,
                only_routes=self.config.only_routes,
                exclude_routes=self.config.exclude_routes,
            )
            if (self.config.only_routes or self.config.exclude_routes)
            else routes
        )

        if self.config.enable_typescript:
            ts_path = out / "types.d.ts"
            ts_path.write_text(TypeScriptGenerator().generate(effective_routes), encoding="utf-8")
            written["typescript"] = ts_path

        if self.config.enable_routes:
            csrf_cookie_name, csrf_header_name = _resolve_csrf_names(app, self.config)
            routes_path = out / "routes.ts"
            routes_path.write_text(
                render_routes_ts(
                    effective_routes,
                    csrf_cookie_name=csrf_cookie_name,
                    csrf_header_name=csrf_header_name,
                ),
                encoding="utf-8",
            )
            written["routes"] = routes_path

        if self.config.enable_manifest:
            manifest_path = out / "manifest.json"
            manifest_path.write_text(ManifestGenerator().generate(effective_routes), encoding="utf-8")
            written["manifest"] = manifest_path

        if self.config.enable_valibot:
            valibot_path = out / "schemas.valibot.ts"
            valibot_path.write_text(ValibotGenerator().generate(effective_routes), encoding="utf-8")
            written["valibot"] = valibot_path

        if self.config.enable_zod:
            zod_path = out / "schemas.zod.ts"
            zod_path.write_text(ZodGenerator().generate(effective_routes), encoding="utf-8")
            written["zod"] = zod_path

        if self.config.enable_openapi:
            openapi_path = out / "openapi.json"
            openapi_path.write_text(
                OpenAPIGenerator().generate_json(
                    effective_routes,
                    title=self.config.openapi_title,
                    version=self.config.openapi_version,
                ),
                encoding="utf-8",
            )
            written["openapi"] = openapi_path

        if self.config.enable_protobuf:
            proto_path = out / "service.proto"
            proto_path.write_text(
                ProtobufGenerator(
                    package=self.config.protobuf_package,
                    service_name=self.config.protobuf_service,
                ).generate(effective_routes),
                encoding="utf-8",
            )
            written["protobuf"] = proto_path

        if self.config.enable_procedures:
            proc_path = out / "procedures.client.ts"
            proc_path.write_text(
                ProcedureClientGenerator(self.registry).generate_typescript_client(),
                encoding="utf-8",
            )
            written["procedures"] = proc_path

        if self.config.enable_inertia_types:
            pages = extract_inertia_pages(
                app if app is not None else effective_routes,
                only_routes=self.config.only_routes,
                exclude_routes=self.config.exclude_routes,
            )
            shared_props = _extract_shared_props_from_app(app)
            inertia_cfg = _resolve_inertia_config(app)
            include_auth = inertia_cfg.type_gen.include_default_auth if (inertia_cfg and inertia_cfg.type_gen) else True
            include_flash = (
                inertia_cfg.type_gen.include_default_flash if (inertia_cfg and inertia_cfg.type_gen) else True
            )

            inertia_pages_path = out / "inertia-pages.json"
            inertia_pages_path.write_text(
                format_json(_build_inertia_pages_payload(pages, shared_props), indent=2),
                encoding="utf-8",
            )
            written["inertia_pages"] = inertia_pages_path

            page_props_path = out / "page-props.ts"
            page_props_path.write_text(
                render_page_props_ts(
                    pages,
                    shared_props=shared_props,
                    include_default_auth=include_auth,
                    include_default_flash=include_flash,
                ),
                encoding="utf-8",
            )
            written["page_props"] = page_props_path

            inertia_dts_path = out / "inertia.d.ts"
            inertia_dts_path.write_text(render_inertia_dts(), encoding="utf-8")
            written["inertia_dts"] = inertia_dts_path

        if self.config.enable_asyncapi or self.config.enable_channels:
            asyncapi_doc = AsyncAPIGenerator().generate(
                effective_routes,
                app=app,
                title=self.config.openapi_title,
                version=self.config.openapi_version,
            )
            if self.config.enable_asyncapi:
                asyncapi_path = out / "asyncapi.json"
                asyncapi_path.write_text(format_json(asyncapi_doc, indent=2), encoding="utf-8")
                written["asyncapi"] = asyncapi_path
            if self.config.enable_channels:
                channels_path = out / "channels.ts"
                channels_path.write_text(render_channels_ts(asyncapi_doc), encoding="utf-8")
                written["channels"] = channels_path

        return written


def _resolve_csrf_names(app: Any, config: CodegenConfig) -> tuple[str, str]:
    """Extract ``(cookie_name, header_name)`` from ``CsrfConfig`` on ``app``, falling back to ``config``."""
    csrf_cfg = _find_csrf_config(app)
    if csrf_cfg is not None:
        cookie_name = getattr(csrf_cfg, "cookie_name", None)
        header_name = getattr(csrf_cfg, "header_name", None)
        resolved_cookie = cookie_name if isinstance(cookie_name, str) and cookie_name else config.csrf_cookie_name
        resolved_header = header_name if isinstance(header_name, str) and header_name else config.csrf_header_name
        return resolved_cookie, resolved_header
    return config.csrf_cookie_name, config.csrf_header_name


def _find_csrf_config(app: Any) -> Any:
    """Locate an active ``CsrfConfig``-like object on ``app`` state, attributes, or plugins."""
    if app is None:
        return None
    direct = getattr(app, "csrf_config", None)
    if _looks_like_csrf_config(direct):
        return direct

    state = getattr(app, "state", None)
    if isinstance(state, Mapping) or (state is not None and hasattr(state, "get")):
        csrf_mw = state.get("csrf_middleware")
        mw_cfg = getattr(csrf_mw, "config", None)
        if _looks_like_csrf_config(mw_cfg):
            return mw_cfg
        sec_cfg = state.get("security_config")
        sec_csrf = getattr(sec_cfg, "csrf", None)
        if _looks_like_csrf_config(sec_csrf):
            return sec_csrf
        sec_plugin = state.get("security_plugin")
        plugin_csrf = getattr(getattr(sec_plugin, "config", None), "csrf", None)
        if _looks_like_csrf_config(plugin_csrf):
            return plugin_csrf

    plugins = getattr(app, "plugins", None)
    if plugins is not None:
        raw_plugins = getattr(plugins, "plugins", plugins)
        if isinstance(raw_plugins, (list, tuple, set)):
            for item in raw_plugins:
                item_csrf = getattr(getattr(item, "config", None), "csrf", None)
                if _looks_like_csrf_config(item_csrf):
                    return item_csrf
    return None


def _looks_like_csrf_config(candidate: Any) -> bool:
    """Return True when ``candidate`` exposes string ``cookie_name`` and ``header_name`` attributes."""
    if candidate is None:
        return False
    return isinstance(getattr(candidate, "cookie_name", None), str) and isinstance(
        getattr(candidate, "header_name", None), str
    )


_STREAM_ORIGINS: frozenset[Any] = frozenset(
    {
        AsyncIterator,
        AsyncIterable,
        AsyncGenerator,
        typing.AsyncIterator,
        typing.AsyncIterable,
        typing.AsyncGenerator,
    }
)


def _unwrap_annotated_hint(hint: Any) -> Any:
    cursor = hint
    while typing.get_origin(cursor) is typing.Annotated:
        args = typing.get_args(cursor)
        cursor = args[0] if args else Any
    return cursor


def _adapt_procedure_for_grpc(info: ProcedureInfo) -> Callable[..., Any]:
    """Validate and adapt a ``@procedure`` callable for ``@grpc_method`` registration."""
    fn = info.func
    sig = inspect.signature(fn)
    params = [p for p in sig.parameters.values() if p.name != "self"]
    if len(params) != 1 or params[0].kind in (
        inspect.Parameter.VAR_POSITIONAL,
        inspect.Parameter.VAR_KEYWORD,
    ):
        msg = (
            f"gRPC procedure {info.name!r} must accept exactly one typed msgspec.Struct request parameter; "
            f"got {len(params)} parameter(s)"
        )
        raise ValueError(msg)

    try:
        hints = typing.get_type_hints(fn, include_extras=True)
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError) as exc:
        msg = f"Failed to resolve type hints for gRPC procedure {info.name!r}: {exc}"
        raise ValueError(msg) from exc

    param_name = params[0].name
    raw_req = hints.get(param_name)
    raw_ret = hints.get("return")
    if raw_req is None or raw_ret is None:
        msg = f"gRPC procedure {info.name!r} requires typed request and return annotations"
        raise ValueError(msg)

    req_type = _unwrap_annotated_hint(raw_req)
    if typing.get_origin(req_type) in _STREAM_ORIGINS or not (isinstance(req_type, type) and is_struct_type(req_type)):
        msg = f"gRPC procedure {info.name!r} request parameter {param_name!r} must be a msgspec.Struct type"
        raise ValueError(msg)

    ret_type = _unwrap_annotated_hint(raw_ret)
    ret_origin = typing.get_origin(ret_type)
    is_async_gen = inspect.isasyncgenfunction(fn)
    is_sync_gen = inspect.isgeneratorfunction(fn)
    if is_sync_gen:
        msg = f"gRPC procedure {info.name!r} cannot be a synchronous generator; use an async generator for server streaming"
        raise ValueError(msg)

    if ret_origin in _STREAM_ORIGINS:
        ret_args = typing.get_args(ret_type)
        item_type = _unwrap_annotated_hint(ret_args[0]) if ret_args else None
        if not (isinstance(item_type, type) and is_struct_type(item_type)):
            msg = f"gRPC streaming procedure {info.name!r} must yield a msgspec.Struct type"
            raise ValueError(msg)
        if not is_async_gen and not inspect.iscoroutinefunction(fn):
            msg = f"gRPC streaming procedure {info.name!r} must be an async generator function"
            raise ValueError(msg)

        async def _stream_adapter(request: Any) -> AsyncIterator[Any]:
            async for item in fn(request):
                yield item

        _stream_adapter.__name__ = fn.__name__
        _stream_adapter.__qualname__ = fn.__qualname__
        _stream_adapter.__doc__ = fn.__doc__
        _stream_adapter.__annotations__ = {
            "request": req_type,
            "return": types.GenericAlias(AsyncIterator, (item_type,)),
        }
        return _stream_adapter

    if is_async_gen:
        msg = f"gRPC async generator procedure {info.name!r} must annotate an AsyncIterator[Struct] return type"
        raise ValueError(msg)

    if not (isinstance(ret_type, type) and is_struct_type(ret_type)):
        msg = f"gRPC unary procedure {info.name!r} must return a msgspec.Struct type"
        raise ValueError(msg)

    if inspect.iscoroutinefunction(fn):

        async def _async_unary_adapter(request: Any) -> Any:
            return await fn(request)

        _async_unary_adapter.__name__ = fn.__name__
        _async_unary_adapter.__qualname__ = fn.__qualname__
        _async_unary_adapter.__doc__ = fn.__doc__
        _async_unary_adapter.__annotations__ = {"request": req_type, "return": ret_type}
        return _async_unary_adapter

    async def _sync_unary_adapter(request: Any) -> Any:
        return await asyncio.to_thread(fn, request)

    _sync_unary_adapter.__name__ = fn.__name__
    _sync_unary_adapter.__qualname__ = fn.__qualname__
    _sync_unary_adapter.__doc__ = fn.__doc__
    _sync_unary_adapter.__annotations__ = {"request": req_type, "return": ret_type}
    return _sync_unary_adapter
