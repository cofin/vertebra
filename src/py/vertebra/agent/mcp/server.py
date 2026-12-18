"""Standalone ``MCPServer`` facade over ``ToolRegistry``, ``MCPCore``, and ``MCPHttpHandler``."""

import functools
import inspect
import logging
from collections.abc import AsyncIterable, Awaitable, Callable, Collection, Hashable, Iterable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from typing import TYPE_CHECKING, Any, Literal, cast, overload
from wsgiref.simple_server import make_server

import anyio
import anyio.to_thread
import msgspec

from vertebra.agent.core.jsonrpc import callable_shape
from vertebra.agent.core.schema import (
    ConfirmationPredicate,
    IconDescriptor,
    Tool,
    ToolAnnotations,
    ToolExposure,
    coerce_icons,
    strip_docstring_sections,
)
from vertebra.agent.mcp.context import MCPContext
from vertebra.agent.mcp.controllers import UI_VISIBILITY_VALUES, infer_prompt_arguments
from vertebra.agent.mcp.models import (
    A2UI_MCP_EXTENSION,
    A2UI_MIME_TYPE,
    A2UI_URI_PREFIX,
    MCP_PROTOCOL_VERSION,
    UI_MIME_TYPE,
    MCPConfig,
    PromptArgument,
    PromptEntry,
    ResourceEntry,
    ResourceTemplateEntry,
    coerce_mcp_icons,
)
from vertebra.agent.mcp.openapi import build_openapi_tools
from vertebra.agent.mcp.registry import ComponentKind, ToolRegistry
from vertebra.agent.mcp.routes import AsgiMCPApp, MCPBindingsConfig, MCPHttpHandler, WsgiMCPApp
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.stdio import run_stdio_server
from vertebra.agent.mcp.transforms import ComponentTransform, NamespaceTransform
from vertebra.agent.services import AgentServices
from vertebra.framework.app import Vertebra
from vertebra.utils.module_loader import ensure_module, import_string

if TYPE_CHECKING:
    from vertebra.agent.confirmation import AsyncConfirmationGate
    from vertebra.agent.core.context import AgentContext
    from vertebra.agent.mcp.client import MCPMode
    from vertebra.agent.mcp.middleware import MCPMiddleware
    from vertebra.agent.mcp.proxy import MCPProxyServer
    from vertebra.agent.mcp.skills import MCPSkillsConfig, SkillCatalog
    from vertebra.agent.telemetry import AgentTelemetryRecorder
    from vertebra.agent.ui.builder import Surface, SurfaceTemplate
    from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester

__all__ = ("MCPServer",)

logger = logging.getLogger(__name__)

type _LifespanFactory = (
    Callable[[MCPServer], AbstractAsyncContextManager[Any]] | Callable[[], AbstractAsyncContextManager[Any]]
)


class MCPServer:
    """Ergonomic standalone MCP server facade over ``ToolRegistry``, ``MCPCore``, and ``MCPHttpHandler``.

    Supports bare and parameterized ``@mcp.tool``, ``@mcp.resource``, ``@mcp.prompt``, and
    ``@mcp.completion`` registration, optional async lifespan management, ``sync_to_thread``
    offloading, bidirectional ``MCPMiddleware``, standalone ``http`` / ``stdio`` execution,
    and direct mounting via ``AgentPluginConfig(mcp=mcp)``.
    """

    def __init__(
        self,
        name: str,
        *,
        version: str = "0.1.0",
        instructions: str | None = None,
        lifespan: _LifespanFactory | None = None,
        sync_to_thread: bool = True,
        config: MCPConfig | None = None,
        bindings: MCPBindingsConfig | None = None,
        middleware: "Sequence[MCPMiddleware]" = (),
        registry: ToolRegistry | None = None,
        telemetry: "AgentTelemetryRecorder | None" = None,
        skill_catalog: "SkillCatalog | MCPSkillsConfig | None" = None,
        confirmation_gate: "AsyncConfirmationGate | None" = None,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
        transforms: Sequence[ComponentTransform] = (),
    ) -> None:
        if config is None:
            resolved_config = MCPConfig(
                server_name=name,
                server_version=version,
                instructions=instructions or "",
            )
        else:
            resolved_config = msgspec.structs.replace(
                config,
                server_name=name if config.server_name == "vertebra-mcp" else config.server_name,
                server_version=(
                    version if version != "0.1.0" or config.server_version == "0.1.0" else config.server_version
                ),
                instructions=instructions if instructions is not None else config.instructions,
            )

        self.config: MCPConfig = resolved_config
        self.bindings: MCPBindingsConfig | None = bindings
        self.sync_to_thread: bool = bool(sync_to_thread)
        if registry is not None:
            self.registry: ToolRegistry = registry
            if include_tags is not None or exclude_tags is not None:
                self.registry.set_tag_filters(include_tags=include_tags, exclude_tags=exclude_tags)
            for transform in transforms:
                self.registry.add_transform(transform)
        else:
            self.registry = ToolRegistry(
                confirmation_gate=confirmation_gate,
                infer_http_method_annotations=resolved_config.infer_http_method_annotations,
                include_tags=include_tags,
                exclude_tags=exclude_tags,
                transforms=transforms,
            )
        composable_core = _ComposableMCPCore(
            config=resolved_config,
            registry=self.registry,
            telemetry=telemetry,
            skill_catalog=skill_catalog,
            confirmation_gate=confirmation_gate,
            middleware=middleware,
        )
        self._composable_core: _ComposableMCPCore = composable_core
        self.core: MCPCore = composable_core
        self.http_handler: MCPHttpHandler = MCPHttpHandler(self.core, bindings=bindings)
        self._lifespan: _LifespanFactory | None = lifespan
        self._lifespan_cm: AbstractAsyncContextManager[Any] | None = None
        self._lifespan_state: Any = None
        self._started: bool = False
        self._mounted_servers: list[MCPServer] = []
        self._started_mounted: list[MCPServer] = []
        self._closers: list[Callable[[], Any]] = []

    @property
    def name(self) -> str:
        """Return the configured MCP server name."""
        return self.config.server_name

    @property
    def version(self) -> str:
        """Return the configured MCP server version."""
        return self.config.server_version

    @property
    def instructions(self) -> str:
        """Return the configured MCP server instructions."""
        return self.config.instructions

    @property
    def lifespan_state(self) -> Any:
        """Return the active lifespan state yielded on startup, or ``None``."""
        return self._lifespan_state

    @property
    def middleware(self) -> "tuple[MCPMiddleware, ...]":
        """Return registered bidirectional middleware in execution order."""
        return self.core.middleware

    @property
    def has_lifespan(self) -> bool:
        """Return True when this server or any mounted child server configures a lifespan."""
        return self._lifespan is not None or any(child.has_lifespan for child in self._mounted_servers)

    @overload
    def tool[F: Callable[..., Any]](self, fn: F) -> F: ...

    @overload
    def tool[F: Callable[..., Any]](
        self,
        fn: None = None,
        *,
        name: str | None = None,
        title: str | None = None,
        description: str | None = None,
        requires_confirmation: bool | ConfirmationPredicate = False,
        timeout_seconds: float | None = None,
        annotations: ToolAnnotations | Mapping[str, Any] | None = None,
        webmcp: bool | None = None,
        exposure: Iterable[ToolExposure] | None = None,
        guards: Sequence[Any] = (),
        icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
        meta: Mapping[str, Any] | None = None,
        ui: "SurfaceTemplate | Surface | None" = None,
        ui_resource_uri: str | None = None,
        ui_visibility: Sequence[str] | None = None,
        sync_to_thread: bool | None = None,
        tags: Collection[str] | None = None,
        enabled: bool = True,
    ) -> Callable[[F], F]: ...

    def tool(
        self,
        fn: Callable[..., Any] | None = None,
        *,
        name: str | None = None,
        title: str | None = None,
        description: str | None = None,
        requires_confirmation: bool | ConfirmationPredicate = False,
        timeout_seconds: float | None = None,
        annotations: ToolAnnotations | Mapping[str, Any] | None = None,
        webmcp: bool | None = None,
        exposure: Iterable[ToolExposure] | None = None,
        guards: Sequence[Any] = (),
        icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
        meta: Mapping[str, Any] | None = None,
        ui: "SurfaceTemplate | Surface | None" = None,
        ui_resource_uri: str | None = None,
        ui_visibility: Sequence[str] | None = None,
        sync_to_thread: bool | None = None,
        tags: Collection[str] | None = None,
        enabled: bool = True,
    ) -> Any:
        """Register a function as an MCP tool and return the original function unmodified."""
        surface_template = _resolve_surface_template(ui) if ui is not None else None
        effective_visibility = (
            ui_visibility
            if ui_visibility is not None
            else (surface_template.visibility if surface_template is not None else None)
        )
        effective_sep_uri = (
            ui_resource_uri
            if ui_resource_uri is not None
            else (surface_template.fallback_uri if surface_template is not None else None)
        )
        resolved_meta = _merge_ui_meta(
            meta,
            ui_resource_uri=effective_sep_uri,
            ui_visibility=effective_visibility,
            surface_template=surface_template,
        )
        resolved_icons = coerce_icons(icons)
        effective_sync = self.sync_to_thread if sync_to_thread is None else bool(sync_to_thread)

        def _register(target: Callable[..., Any]) -> Callable[..., Any]:
            tool_obj = Tool(
                target,
                name=name,
                title=title,
                description=description,
                requires_confirmation=requires_confirmation,
                timeout_seconds=timeout_seconds,
                webmcp=webmcp,
                exposure=exposure,
                annotations=annotations,
                guards=guards,
                icons=resolved_icons,
                meta=resolved_meta,
                sync_to_thread=effective_sync,
            )
            if surface_template is not None:
                self._register_surface_resources(
                    surface_template,
                    tool_name=tool_obj.spec.name,
                    tags=tags,
                    enabled=enabled,
                )
            self.registry.register_tool(tool_obj, tags=tags, enabled=enabled)
            return target

        if fn is not None:
            return _register(fn)
        return _register

    def resource[F: Callable[..., Any]](
        self,
        uri: str,
        *,
        name: str | None = None,
        title: str | None = None,
        description: str | None = None,
        mime_type: str = "text/plain",
        icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
        meta: Mapping[str, Any] | None = None,
        guards: Sequence[Any] = (),
        sync_to_thread: bool | None = None,
        tags: Collection[str] | None = None,
        enabled: bool = True,
    ) -> Callable[[F], F]:
        """Register a static resource or URI template reader and return the function unmodified."""
        normalized_icons = coerce_mcp_icons(icons)
        resolved_meta = dict(meta) if meta is not None else None
        resolved_guards = tuple(guards)
        effective_sync = self.sync_to_thread if sync_to_thread is None else bool(sync_to_thread)

        def _register(target: F) -> F:
            res_name = name or target.__name__
            res_desc = description if description is not None else strip_docstring_sections(inspect.getdoc(target))
            reader = _maybe_offload(target, effective_sync)
            if "{" in uri and "}" in uri:
                self.registry.register_resource_template(
                    ResourceTemplateEntry(
                        uriTemplate=uri,
                        name=res_name,
                        title=title,
                        description=res_desc,
                        mimeType=mime_type,
                        icons=normalized_icons,
                        meta=resolved_meta,
                        guards=resolved_guards,
                        reader=reader,
                    ),
                    tags=tags,
                    enabled=enabled,
                )
            else:
                self.registry.register_resource(
                    ResourceEntry(
                        uri=uri,
                        name=res_name,
                        title=title,
                        description=res_desc,
                        mimeType=mime_type,
                        icons=normalized_icons,
                        meta=resolved_meta,
                        guards=resolved_guards,
                        reader=reader,
                    ),
                    tags=tags,
                    enabled=enabled,
                )
            return target

        return _register

    @overload
    def prompt[F: Callable[..., Any]](self, fn: F) -> F: ...

    @overload
    def prompt[F: Callable[..., Any]](
        self,
        fn: None = None,
        *,
        name: str | None = None,
        title: str | None = None,
        description: str | None = None,
        arguments: Sequence[PromptArgument] | None = None,
        icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
        meta: Mapping[str, Any] | None = None,
        sync_to_thread: bool | None = None,
        tags: Collection[str] | None = None,
        enabled: bool = True,
    ) -> Callable[[F], F]: ...

    def prompt(
        self,
        fn: Callable[..., Any] | None = None,
        *,
        name: str | None = None,
        title: str | None = None,
        description: str | None = None,
        arguments: Sequence[PromptArgument] | None = None,
        icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
        meta: Mapping[str, Any] | None = None,
        sync_to_thread: bool | None = None,
        tags: Collection[str] | None = None,
        enabled: bool = True,
    ) -> Any:
        """Register an MCP prompt template with signature-inferred arguments and return the function unmodified."""
        normalized_icons = coerce_mcp_icons(icons)
        resolved_meta = dict(meta) if meta is not None else None
        effective_sync = self.sync_to_thread if sync_to_thread is None else bool(sync_to_thread)

        def _register(target: Callable[..., Any]) -> Callable[..., Any]:
            prompt_name = name or target.__name__
            prompt_desc = description if description is not None else strip_docstring_sections(inspect.getdoc(target))
            resolved_args = tuple(arguments) if arguments is not None else infer_prompt_arguments(target)
            getter = _maybe_offload(target, effective_sync)
            self.registry.register_prompt(
                PromptEntry(
                    name=prompt_name,
                    title=title,
                    description=prompt_desc,
                    arguments=resolved_args,
                    icons=normalized_icons,
                    meta=resolved_meta,
                    getter=getter,
                ),
                tags=tags,
                enabled=enabled,
            )
            return target

        if fn is not None:
            return _register(fn)
        return _register

    def completion[F: Callable[..., Any]](self, ref_name: str) -> Callable[[F], F]:
        """Register an argument completion callback for a prompt name or resource template URI."""

        def _register(callback: F) -> F:
            self.registry.register_completion(ref_name, callback)
            return callback

        return _register

    def unregister_tool(self, name: str) -> bool:
        """Unregister a tool by name, invalidating caches and emitting ``list_changed``."""
        return self.registry.unregister_tool(name)

    def unregister_resource(self, uri: str) -> bool:
        """Unregister a static resource or resource template by URI and emit ``list_changed``."""
        return self.registry.unregister_resource(uri)

    def unregister_resource_template(self, uri_template: str) -> bool:
        """Unregister a dynamic resource template by URI template string and emit ``list_changed``."""
        return self.registry.unregister_resource_template(uri_template)

    def unregister_prompt(self, name: str) -> bool:
        """Unregister a prompt template by name and emit ``list_changed``."""
        return self.registry.unregister_prompt(name)

    def enable(
        self,
        kind: ComponentKind | None = None,
        name: str | None = None,
        *,
        tags: Collection[str] | None = None,
    ) -> bool:
        """Enable a component by ``(kind, name)`` or all components matching ``tags``."""
        return self.registry.enable(kind, name, tags=tags)

    def disable(
        self,
        kind: ComponentKind | None = None,
        name: str | None = None,
        *,
        tags: Collection[str] | None = None,
    ) -> bool:
        """Disable a component by ``(kind, name)`` or all components matching ``tags``."""
        return self.registry.disable(kind, name, tags=tags)

    def add_transform(self, transform: ComponentTransform) -> "MCPServer":
        """Append a ``ComponentTransform`` to this server's registry and return ``self``."""
        self.registry.add_transform(transform)
        return self

    def remove_transform(self, transform: ComponentTransform) -> bool:
        """Remove a previously attached ``ComponentTransform`` from this server's registry."""
        return self.registry.remove_transform(transform)

    def add_middleware(self, middleware: "MCPMiddleware") -> "MCPServer":
        """Append a bidirectional ``MCPMiddleware`` to this server and return ``self``."""
        self.core.add_middleware(middleware)
        return self

    def mount(
        self,
        other: "MCPServer",
        *,
        namespace: str | None = None,
        separator: str = "_",
        as_proxy: bool = False,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> "MCPServer":
        """Compose another ``MCPServer`` onto this server with optional namespace, tag filter, or proxy mode.

        Args:
            other: Source ``MCPServer`` to compose into this server.
            namespace: Optional namespace segment prefixing mounted tool/prompt names and resource URIs.
            separator: Separator inserted between ``namespace`` and component names (default ``"_"``).
            as_proxy: When True, forward calls dynamically through ``other.core`` instead of copying
                handlers directly into ``self.registry``.
            include_tags: Optional tag allowlist applied to mounted components.
            exclude_tags: Optional tag denylist applied to mounted components.

        Returns:
            ``self`` for fluent server composition.

        Raises:
            ValueError: When mounting a server onto itself or supplying an invalid ``namespace``.
        """
        if other is self:
            msg = "Cannot mount an MCPServer onto itself"
            raise ValueError(msg)

        ns_transform = NamespaceTransform(namespace, separator=separator) if namespace is not None else None
        if as_proxy or other._composable_core._proxy_dispatcher is not None:
            install_proxy = import_string("vertebra.agent.mcp.proxy.install_proxy_mount")
            install_proxy(
                self,
                other,
                namespace=namespace,
                separator=separator,
                include_tags=include_tags,
                exclude_tags=exclude_tags,
            )
            if other not in self._mounted_servers:
                self._mounted_servers.append(other)
            return self

        source_catalog = other.registry.effective_catalog(include_tags=include_tags, exclude_tags=exclude_tags)
        source_prompts = set(source_catalog.prompts)
        source_resources = set(source_catalog.resources) | set(source_catalog.resource_templates)
        all_source_prompts = {entry.name for entry in other.registry.list_prompts()}
        all_source_resources = {entry.uri for entry in other.registry.list_resources()} | {
            entry.uriTemplate for entry in other.registry.list_resource_templates()
        }

        composed = ns_transform.apply(source_catalog) if ns_transform is not None else source_catalog
        bind_lifespan = other.has_lifespan

        for name in sorted(composed.tools):
            _, tool_obj = composed.tools[name]
            mounted_tool = _bind_mounted_tool_lifespan(tool_obj, other) if bind_lifespan else tool_obj
            self.registry.register_tool(mounted_tool, tags=composed.tool_tags.get(name, frozenset()))

        for uri in sorted(composed.resources):
            res_entry = composed.resources[uri]
            mounted_res = _bind_mounted_resource_lifespan(res_entry, other) if bind_lifespan else res_entry
            self.registry.register_resource(mounted_res, tags=composed.resource_tags.get(uri, frozenset()))

        for uri_t in sorted(composed.resource_templates):
            tmpl_entry = composed.resource_templates[uri_t]
            mounted_tmpl = _bind_mounted_template_lifespan(tmpl_entry, other) if bind_lifespan else tmpl_entry
            self.registry.register_resource_template(mounted_tmpl, tags=composed.template_tags.get(uri_t, frozenset()))

        for prompt_name in sorted(composed.prompts):
            prompt_entry = composed.prompts[prompt_name]
            mounted_prompt = _bind_mounted_prompt_lifespan(prompt_entry, other) if bind_lifespan else prompt_entry
            self.registry.register_prompt(mounted_prompt, tags=composed.prompt_tags.get(prompt_name, frozenset()))

        for ref_name, (callback, _shape) in other.registry.list_completions().items():
            if ref_name in all_source_prompts and ref_name not in source_prompts:
                continue
            if ref_name in all_source_resources and ref_name not in source_resources:
                continue
            if ns_transform is not None:
                if ref_name in source_prompts:
                    target_ref = ns_transform.prefix_name(ref_name)
                elif ref_name in source_resources or "://" in ref_name or ":" in ref_name:
                    target_ref = ns_transform.namespace_uri(ref_name, ns_transform.namespace)
                else:
                    target_ref = ns_transform.prefix_name(ref_name)
            else:
                target_ref = ref_name
            self.registry.register_completion(target_ref, callback)

        if other not in self._mounted_servers:
            self._mounted_servers.append(other)
        return self

    @classmethod
    def as_proxy(
        cls,
        target: Any,
        *,
        name: str | None = None,
        version: str = "0.1.0",
        instructions: str | None = None,
        namespace: str | None = None,
        separator: str = "_",
        config: MCPConfig | None = None,
        bindings: MCPBindingsConfig | None = None,
        middleware: "Sequence[MCPMiddleware]" = (),
        bearer_token: str | None = None,
        headers: Mapping[str, str] | None = None,
        timeout_s: float = 30.0,
        transport: Callable[..., Any] | None = None,
        http_client: "AsyncHttpClient | None" = None,
        protocol_version: str = MCP_PROTOCOL_VERSION,
        mode: "MCPMode | None" = None,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> "MCPProxyServer":
        """Create an ``MCPProxyServer`` forwarding MCP operations to an upstream server, client, or URL."""
        factory = import_string("vertebra.agent.mcp.proxy.create_proxy_server")
        return cast(
            "MCPProxyServer",
            factory(
                target,
                name=name,
                version=version,
                instructions=instructions,
                namespace=namespace,
                separator=separator,
                config=config,
                bindings=bindings,
                middleware=middleware,
                bearer_token=bearer_token,
                headers=headers,
                timeout_s=timeout_s,
                transport=transport,
                http_client=http_client,
                protocol_version=protocol_version,
                mode=mode,
                include_tags=include_tags,
                exclude_tags=exclude_tags,
            ),
        )

    @classmethod
    def from_openapi(
        cls,
        spec: Mapping[str, Any] | bytes | bytearray | str,
        *,
        base_url: str | None = None,
        name: str | None = None,
        version: str | None = None,
        instructions: str | None = None,
        allowed_hosts: Sequence[str] | None = None,
        allow_private_addresses: bool = False,
        headers: Mapping[str, str] | None = None,
        http_client: "AsyncHttpRequester | None" = None,
        transport: Callable[..., Any] | None = None,
        timeout_s: float = 30.0,
        include_operations: Collection[str] | None = None,
        exclude_operations: Collection[str] | None = None,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
        dns_resolver: Callable[[str, int], Sequence[str] | Awaitable[Sequence[str]]] | None = None,
        config: MCPConfig | None = None,
        bindings: MCPBindingsConfig | None = None,
        middleware: "Sequence[MCPMiddleware]" = (),
    ) -> "MCPServer":
        """Build an ``MCPServer`` whose tools are generated from an OpenAPI 3.x specification.

        Every outbound request enforces URL scheme, authority integrity, ``allowed_hosts``, and
        private-address / DNS SSRF validation before dispatching through ``http_client`` or
        ``AsyncHttpClient``.
        """
        bundle = build_openapi_tools(
            spec,
            base_url=base_url,
            name=name,
            version=version,
            instructions=instructions,
            allowed_hosts=allowed_hosts,
            allow_private_addresses=allow_private_addresses,
            headers=headers,
            http_client=http_client,
            transport=transport,
            timeout_s=timeout_s,
            include_operations=include_operations,
            exclude_operations=exclude_operations,
            include_tags=include_tags,
            exclude_tags=exclude_tags,
            dns_resolver=dns_resolver,
        )
        server = cls(
            bundle.name,
            version=bundle.version,
            instructions=bundle.instructions or None,
            config=config,
            bindings=bindings,
            middleware=middleware,
        )
        for tool_obj, tool_tags in bundle.tools:
            server.registry.register_tool(tool_obj, tags=tool_tags)
        server._closers.append(bundle.close)
        return server

    async def startup(self) -> Any:
        """Enter this server's lifespan and all mounted child server lifespans in order."""
        if self._started:
            return self._lifespan_state
        self._started = True
        try:
            if self._lifespan is not None:
                shape = callable_shape(self._lifespan)
                lifespan_fn: Any = self._lifespan
                cm = lifespan_fn(self) if shape.has_varargs or shape.positional else lifespan_fn()
                self._lifespan_cm = cm
                state = await cm.__aenter__()
                self._lifespan_state = state
                self.core.set_lifespan_state(state)
            for child in self._mounted_servers:
                if not child._started:
                    await child.startup()
                    self._started_mounted.append(child)
        except BaseException:
            await self._rollback_startup()
            raise
        return self._lifespan_state

    async def shutdown(self) -> None:
        """Exit the active lifespan async context manager and close owned ``MCPCore`` resources."""
        await self._shutdown_with_exc(None, None, None)

    async def __aenter__(self) -> "MCPServer":
        """Enter the server lifespan asynchronously."""
        await self.startup()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        """Exit the server lifespan and release owned resources."""
        await self._shutdown_with_exc(exc_type, exc_val, exc_tb)

    def as_app(self) -> Vertebra:
        """Build a native ``Vertebra`` application serving this MCP server and its lifespan hooks."""
        app = Vertebra()
        AgentServices.register(app, mcp=self.core)
        self.core.bind_di(app.dependency_registry, app.dependency_context)
        self.http_handler.mount(app, identity_source=self.config.identity_source)
        if self.has_lifespan:
            app.on_startup(self.startup)
        app.on_shutdown(self.shutdown)
        return app

    def as_asgi(self) -> Callable[..., Awaitable[None]]:
        """Build a standalone ASGI 3.0 application supporting lifespan, discovery manifests, and MCP HTTP."""
        asgi_mcp = AsgiMCPApp(self.core, bindings=self.bindings)
        handler = self.http_handler
        server = self

        async def _asgi_app(
            scope: Mapping[str, Any],
            receive: Callable[..., Any],
            send: Callable[..., Any],
        ) -> None:
            scope_type = scope.get("type")
            if scope_type == "lifespan":
                while True:
                    message = await receive()
                    msg_type = message.get("type")
                    if msg_type == "lifespan.startup":
                        try:
                            await server.startup()
                        except Exception as exc:
                            logger.exception("MCPServer ASGI lifespan startup failed")
                            await send({"type": "lifespan.startup.failed", "message": str(exc)})
                            return
                        await send({"type": "lifespan.startup.complete"})
                    elif msg_type == "lifespan.shutdown":
                        try:
                            await server.shutdown()
                        except Exception as exc:
                            logger.exception("MCPServer ASGI lifespan shutdown failed")
                            await send({"type": "lifespan.shutdown.failed", "message": str(exc)})
                            return
                        await send({"type": "lifespan.shutdown.complete"})
                        return

            method = str(scope.get("method", "GET")).upper()
            path = str(scope.get("path", "/"))
            norm_path = path.rstrip("/") or "/"
            if method in ("GET", "HEAD") and server.config.expose_well_known and norm_path == handler.well_known_path:
                headers = AsgiMCPApp._extract_scope_headers(scope)
                status, resp_headers, body = handler.well_known_document().response(
                    method, headers.get("if-none-match", "")
                )
                await _send_asgi_bytes(send, status, resp_headers, body)
                return
            if method in ("GET", "HEAD") and handler.webmcp_path is not None and norm_path == handler.webmcp_path:
                headers = AsgiMCPApp._extract_scope_headers(scope)
                status, resp_headers, body = handler.webmcp_document().response(
                    method, headers.get("if-none-match", "")
                )
                await _send_asgi_bytes(send, status, resp_headers, body)
                return
            await asgi_mcp(scope, receive, send)

        return _asgi_app

    def as_wsgi(self) -> WsgiMCPApp:
        """Build a PEP 3333 WSGI application over this server's ``MCPCore`` and bindings."""
        return WsgiMCPApp(self.core, bindings=self.bindings)

    async def run_async(
        self,
        transport: Literal["http", "stdio"] = "http",
        *,
        host: str = "127.0.0.1",
        port: int = 8000,
        stdin: AsyncIterable[bytes] | None = None,
        stdout: Callable[[bytes], Awaitable[None]] | None = None,
        max_message_bytes: int = 4_194_304,
        context: "AgentContext | None" = None,
    ) -> int:
        """Run this MCP server asynchronously over ``"http"`` or ``"stdio"`` transport."""
        if transport not in ("http", "stdio"):
            msg = f"Unsupported MCP transport {transport!r}; expected 'http' or 'stdio'"
            raise ValueError(msg)
        self.core.validate()
        if transport == "stdio":
            async with self:
                return await run_stdio_server(
                    self.core,
                    stdin=stdin,
                    stdout=stdout,
                    max_message_bytes=max_message_bytes,
                    context=context,
                )

        async with self:
            wsgi_app = self.as_wsgi()

            def _serve_wsgi() -> None:
                with make_server(host, port, wsgi_app) as httpd:
                    httpd.serve_forever()

            await anyio.to_thread.run_sync(_serve_wsgi)
        return 0

    def run(
        self,
        transport: Literal["http", "stdio"] = "http",
        *,
        host: str = "127.0.0.1",
        port: int = 8000,
        stdin: AsyncIterable[bytes] | None = None,
        stdout: Callable[[bytes], Awaitable[None]] | None = None,
        max_message_bytes: int = 4_194_304,
        context: "AgentContext | None" = None,
    ) -> int:
        """Run this MCP server synchronously over ``"http"`` or ``"stdio"`` transport."""
        if transport not in ("http", "stdio"):
            msg = f"Unsupported MCP transport {transport!r}; expected 'http' or 'stdio'"
            raise ValueError(msg)
        return anyio.run(
            functools.partial(
                self.run_async,
                transport,
                host=host,
                port=port,
                stdin=stdin,
                stdout=stdout,
                max_message_bytes=max_message_bytes,
                context=context,
            )
        )

    def _register_surface_resources(
        self,
        surface_template: "SurfaceTemplate",
        *,
        tool_name: str,
        tags: Collection[str] | None,
        enabled: bool,
    ) -> None:
        surface = surface_template.surface
        a2ui_json = surface_template.to_a2ui_json()
        sep_html = surface_template.to_sep1865_html()
        res_title = surface.title or tool_name
        a2ui_desc = surface.description or f"A2UI v1.0 surface for {tool_name}"
        sep_desc = surface.description or f"SEP-1865 HTML fallback for {tool_name}"

        def _read_a2ui(**_kwargs: Any) -> str:
            return a2ui_json

        def _read_sep(**_kwargs: Any) -> str:
            return sep_html

        if "{" in surface_template.uri and "}" in surface_template.uri:
            self.registry.register_resource_template(
                ResourceTemplateEntry(
                    uriTemplate=surface_template.uri,
                    name=f"{tool_name}_a2ui",
                    title=res_title,
                    description=a2ui_desc,
                    mimeType=A2UI_MIME_TYPE,
                    reader=_read_a2ui,
                ),
                tags=tags,
                enabled=enabled,
            )
        else:
            self.registry.register_resource(
                ResourceEntry(
                    uri=surface_template.uri,
                    name=f"{tool_name}_a2ui",
                    title=res_title,
                    description=a2ui_desc,
                    mimeType=A2UI_MIME_TYPE,
                    reader=_read_a2ui,
                ),
                tags=tags,
                enabled=enabled,
            )

        if "{" in surface_template.fallback_uri and "}" in surface_template.fallback_uri:
            self.registry.register_resource_template(
                ResourceTemplateEntry(
                    uriTemplate=surface_template.fallback_uri,
                    name=f"{tool_name}_ui",
                    title=res_title,
                    description=sep_desc,
                    mimeType=UI_MIME_TYPE,
                    reader=_read_sep,
                ),
                tags=tags,
                enabled=enabled,
            )
        else:
            self.registry.register_resource(
                ResourceEntry(
                    uri=surface_template.fallback_uri,
                    name=f"{tool_name}_ui",
                    title=res_title,
                    description=sep_desc,
                    mimeType=UI_MIME_TYPE,
                    reader=_read_sep,
                ),
                tags=tags,
                enabled=enabled,
            )

    async def _rollback_startup(self) -> None:
        started_children = list(self._started_mounted)
        self._started_mounted.clear()
        cm = self._lifespan_cm
        self._lifespan_cm = None
        self._lifespan_state = None
        self._started = False
        self.core.set_lifespan_state(None)
        for child in reversed(started_children):
            await child.shutdown()
        if cm is not None:
            await cm.__aexit__(None, None, None)

    async def _shutdown_with_exc(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        started_children = list(self._started_mounted)
        self._started_mounted.clear()
        cm = self._lifespan_cm
        self._lifespan_cm = None
        self._lifespan_state = None
        self._started = False
        self.core.set_lifespan_state(None)
        closers = list(self._closers)
        try:
            for child in reversed(started_children):
                await child._shutdown_with_exc(exc_type, exc_val, exc_tb)
            if cm is not None:
                await cm.__aexit__(exc_type, exc_val, exc_tb)
        finally:
            for closer in closers:
                res = closer()
                if inspect.isawaitable(res):
                    await res
            await self.core.aclose()


class _ComposableMCPCore(MCPCore):
    """``MCPCore`` subclass supporting optional live proxy mounts without per-call overhead when unused."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._proxy_dispatcher: Any | None = None
        super().__init__(*args, **kwargs)

    def attach_proxy_dispatcher(self, dispatcher: Any) -> None:
        """Bind a ``ProxyDispatcher`` to merge and forward requests across mounted upstream proxies."""
        self._proxy_dispatcher = dispatcher
        self._pages.clear()
        self._parameter_headers.clear()

    async def aclose(self) -> None:
        """Close any owned proxy clients before releasing core resources."""
        try:
            if self._proxy_dispatcher is not None:
                await self._proxy_dispatcher.aclose()
        finally:
            await super().aclose()

    def _page_key(self, method: str, params: Any, context: "AgentContext") -> Hashable | None:
        if self._proxy_dispatcher is not None:
            return None
        return super()._page_key(method, params, context)

    async def _handle_tools_list(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]:
        if self._proxy_dispatcher is not None:
            return cast("dict[str, Any]", await self._proxy_dispatcher.list_tools(self, params, context))
        return await super()._handle_tools_list(params, context)

    async def _handle_tools_call(
        self,
        params: Any = None,
        context: Any = None,
        *,
        exposure: ToolExposure = "mcp",
        defer_stateless_meta: bool = False,
    ) -> dict[str, Any]:
        if self._proxy_dispatcher is not None:
            return cast(
                "dict[str, Any]",
                await self._proxy_dispatcher.call_tool(
                    self,
                    params,
                    context,
                    exposure=exposure,
                    defer_stateless_meta=defer_stateless_meta,
                ),
            )
        return await super()._handle_tools_call(
            params,
            context=context,
            exposure=exposure,
            defer_stateless_meta=defer_stateless_meta,
        )

    async def _handle_resources_list(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]:
        if self._proxy_dispatcher is not None:
            return cast("dict[str, Any]", await self._proxy_dispatcher.list_resources(self, params, context))
        return await super()._handle_resources_list(params, context)

    async def _handle_resources_templates_list(
        self, params: dict[str, Any] | None, context: "AgentContext"
    ) -> dict[str, Any]:
        if self._proxy_dispatcher is not None:
            return cast("dict[str, Any]", await self._proxy_dispatcher.list_resource_templates(self, params, context))
        return await super()._handle_resources_templates_list(params, context)

    async def _handle_resources_read(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]:
        if self._proxy_dispatcher is not None:
            return cast("dict[str, Any]", await self._proxy_dispatcher.read_resource(self, params, context))
        return await super()._handle_resources_read(params, context)

    async def _handle_prompts_list(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]:
        if self._proxy_dispatcher is not None:
            return cast("dict[str, Any]", await self._proxy_dispatcher.list_prompts(self, params, context))
        return await super()._handle_prompts_list(params, context)

    async def _handle_prompts_get(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]:
        if self._proxy_dispatcher is not None:
            return cast("dict[str, Any]", await self._proxy_dispatcher.get_prompt(self, params, context))
        return await super()._handle_prompts_get(params, context)

    async def _handle_completion(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]:
        if self._proxy_dispatcher is not None:
            return cast("dict[str, Any]", await self._proxy_dispatcher.complete(self, params, context))
        return await super()._handle_completion(params, context)

    async def _local_tools_list(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]:
        return await super()._handle_tools_list(params, context)

    async def _local_tools_call(
        self,
        params: Any = None,
        context: Any = None,
        *,
        exposure: ToolExposure = "mcp",
        defer_stateless_meta: bool = False,
    ) -> dict[str, Any]:
        return await super()._handle_tools_call(
            params,
            context=context,
            exposure=exposure,
            defer_stateless_meta=defer_stateless_meta,
        )

    async def _local_resources_list(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]:
        return await super()._handle_resources_list(params, context)

    async def _local_resources_templates_list(
        self, params: dict[str, Any] | None, context: "AgentContext"
    ) -> dict[str, Any]:
        return await super()._handle_resources_templates_list(params, context)

    async def _local_resources_read(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]:
        return await super()._handle_resources_read(params, context)

    async def _local_prompts_list(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]:
        return await super()._handle_prompts_list(params, context)

    async def _local_prompts_get(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]:
        return await super()._handle_prompts_get(params, context)

    async def _local_completion(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]:
        return await super()._handle_completion(params, context)


def _make_mounted_mcp_context(context: "AgentContext | None", owner: MCPServer) -> MCPContext:
    if context is None:
        return MCPContext(core=owner.core, lifespan_state=owner.lifespan_state)
    return MCPContext(
        identity=context.identity,
        session_id=context.session_id,
        turn_id=context.turn_id,
        cancellation_token=context.cancellation_token,
        progress_reporter=context.progress_reporter,
        trace_context=context.trace_context,
        metadata=dict(context.metadata),
        meta=context.meta,
        core=owner.core,
        lifespan_state=owner.lifespan_state,
    )


def _bind_mounted_tool_lifespan(tool_obj: Tool, owner: MCPServer) -> Tool:
    if not tool_obj._expects_mcp_context:
        return tool_obj

    async def _mounted_invoke(context: MCPContext | None = None, **kwargs: Any) -> Any:
        bound_ctx = _make_mounted_mcp_context(context, owner)
        return await tool_obj.call(kwargs, context=bound_ctx)

    _mounted_invoke.__name__ = tool_obj.name
    return Tool(
        _mounted_invoke,
        spec=tool_obj.spec,
        confirmation_predicate=tool_obj.confirmation_predicate,
    )


def _bind_mounted_resource_lifespan(entry: ResourceEntry, owner: MCPServer) -> ResourceEntry:
    if entry.reader is None:
        return entry
    wrapped = _wrap_mounted_reader_lifespan(entry.reader, owner)
    return msgspec.structs.replace(entry, reader=wrapped)


def _bind_mounted_template_lifespan(entry: ResourceTemplateEntry, owner: MCPServer) -> ResourceTemplateEntry:
    if entry.reader is None:
        return entry
    wrapped = _wrap_mounted_reader_lifespan(entry.reader, owner)
    return msgspec.structs.replace(entry, reader=wrapped)


def _bind_mounted_prompt_lifespan(entry: PromptEntry, owner: MCPServer) -> PromptEntry:
    if entry.getter is None:
        return entry
    wrapped = _wrap_mounted_reader_lifespan(entry.getter, owner)
    return msgspec.structs.replace(entry, getter=wrapped)


def _wrap_mounted_reader_lifespan(fn: Callable[..., Any], owner: MCPServer) -> Callable[..., Any]:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return fn
    ctx_param: str | None = None
    for param_name, param in sig.parameters.items():
        if param_name in ("self", "cls"):
            continue
        ann = param.annotation
        if (
            ann is MCPContext
            or getattr(ann, "__name__", "") == "MCPContext"
            or (isinstance(ann, str) and "MCPContext" in ann)
        ):
            ctx_param = param_name
            break
    if ctx_param is None:
        return fn

    sync_flag = bool(getattr(fn, "_mcp_sync_to_thread", False))

    @functools.wraps(fn)
    async def _mounted_callable(*args: Any, **kwargs: Any) -> Any:
        raw_ctx = kwargs.get(ctx_param)
        bound_ctx = _make_mounted_mcp_context(raw_ctx if isinstance(raw_ctx, AgentContext) else None, owner)
        kwargs[ctx_param] = bound_ctx
        if sync_flag and not _is_async_fn(fn):
            return await anyio.to_thread.run_sync(functools.partial(fn, *args, **kwargs))
        res = fn(*args, **kwargs)
        if inspect.isawaitable(res):
            return await res
        return res

    return _mounted_callable


def _resolve_surface_template(ui: Any) -> "SurfaceTemplate":
    builder_mod = ensure_module("vertebra.agent.ui.builder")
    if isinstance(ui, builder_mod.SurfaceTemplate):
        return cast("SurfaceTemplate", ui)
    if isinstance(ui, builder_mod.Surface):
        return cast("SurfaceTemplate", builder_mod.Surface.template(f"{A2UI_URI_PREFIX}{ui.id}", ui))
    msg = f"MCPServer.tool 'ui' must be a Surface or SurfaceTemplate; got {type(ui).__name__}"
    raise TypeError(msg)


def _merge_ui_meta(
    meta: Mapping[str, Any] | None,
    *,
    ui_resource_uri: str | None,
    ui_visibility: Sequence[str] | None,
    surface_template: "SurfaceTemplate | None" = None,
) -> dict[str, Any] | None:
    validated_visibility: list[str] | None = None
    if ui_visibility is not None:
        if isinstance(ui_visibility, (str, bytes)):
            raise ValueError("ui_visibility must be a sequence of 'model' and/or 'app'")
        seen_vis: list[str] = []
        for token in ui_visibility:
            if token not in UI_VISIBILITY_VALUES:
                raise ValueError(
                    f"Invalid ui_visibility value {token!r}; expected entries from {sorted(UI_VISIBILITY_VALUES)}"
                )
            if token not in seen_vis:
                seen_vis.append(token)
        validated_visibility = seen_vis

    merged: dict[str, Any] = dict(meta) if meta is not None else {}
    if ui_resource_uri is not None or validated_visibility:
        raw_ui = merged.get("ui")
        ui_block: dict[str, Any] = dict(raw_ui) if isinstance(raw_ui, Mapping) else {}
        if ui_resource_uri is not None:
            ui_block["resourceUri"] = ui_resource_uri
        if validated_visibility:
            ui_block["visibility"] = validated_visibility
        if ui_block:
            merged["ui"] = ui_block
    if surface_template is not None:
        raw_a2ui = merged.get(A2UI_MCP_EXTENSION)
        a2ui_block: dict[str, Any] = dict(raw_a2ui) if isinstance(raw_a2ui, Mapping) else {}
        a2ui_block["resourceUri"] = surface_template.uri
        a2ui_block.setdefault("surfaceId", surface_template.surface.id)
        a2ui_block.setdefault("catalogId", surface_template.surface.catalog_id)
        if validated_visibility:
            a2ui_block["visibility"] = validated_visibility
        merged[A2UI_MCP_EXTENSION] = a2ui_block
    return merged or None


def _is_async_fn(fn: Callable[..., Any]) -> bool:
    unwrapped = inspect.unwrap(fn)
    if inspect.iscoroutinefunction(unwrapped):
        return True
    if not isinstance(unwrapped, type) and callable(unwrapped):
        return inspect.iscoroutinefunction(inspect.unwrap(type(unwrapped).__call__))
    return False


def _maybe_offload(fn: Callable[..., Any], sync_to_thread: bool) -> Callable[..., Any]:
    if not sync_to_thread or _is_async_fn(fn):
        return fn

    @functools.wraps(fn)
    def _offloaded(*args: Any, **kwargs: Any) -> Any:
        return fn(*args, **kwargs)

    cast("Any", _offloaded)._mcp_sync_to_thread = True
    return _offloaded


async def _send_asgi_bytes(
    send: Callable[..., Any],
    status: int,
    headers: Mapping[str, str],
    body: bytes,
) -> None:
    raw_headers = [(k.encode("latin-1"), v.encode("latin-1")) for k, v in headers.items()]
    await send({"type": "http.response.start", "status": status, "headers": raw_headers})
    await send({"type": "http.response.body", "body": body, "more_body": False})
