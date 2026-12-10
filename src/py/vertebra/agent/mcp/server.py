"""Standalone ``MCPServer`` facade over ``ToolRegistry``, ``MCPCore``, and ``MCPHttpHandler``."""

from __future__ import annotations

import functools
import inspect
import logging
from collections.abc import AsyncIterable, Awaitable, Callable, Iterable, Mapping, Sequence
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
from vertebra.agent.mcp.controllers import UI_VISIBILITY_VALUES, infer_prompt_arguments
from vertebra.agent.mcp.models import (
    MCPConfig,
    PromptArgument,
    PromptEntry,
    ResourceEntry,
    ResourceTemplateEntry,
    coerce_mcp_icons,
)
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.routes import AsgiMCPApp, MCPBindingsConfig, MCPHttpHandler, WsgiMCPApp
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.stdio import run_stdio_server
from vertebra.agent.services import AgentServices
from vertebra.framework._app import Vertebra
from vertebra.utils.module_loader import import_optional

if TYPE_CHECKING:
    from vertebra.agent.confirmation import ConfirmationGate
    from vertebra.agent.core.context import AgentContext
    from vertebra.agent.mcp.middleware import MCPMiddleware
    from vertebra.agent.mcp.skills import MCPSkillsConfig, SkillCatalog
    from vertebra.agent.telemetry import AgentTelemetryRecorder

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
        middleware: Sequence[MCPMiddleware] = (),
        registry: ToolRegistry | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
        skill_catalog: SkillCatalog | MCPSkillsConfig | None = None,
        confirmation_gate: ConfirmationGate | None = None,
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
        self.registry: ToolRegistry = (
            registry
            if registry is not None
            else ToolRegistry(
                confirmation_gate=confirmation_gate,
                infer_http_method_annotations=resolved_config.infer_http_method_annotations,
            )
        )
        self.core: MCPCore = MCPCore(
            config=resolved_config,
            registry=self.registry,
            telemetry=telemetry,
            skill_catalog=skill_catalog,
            confirmation_gate=confirmation_gate,
            middleware=middleware,
        )
        self.http_handler: MCPHttpHandler = MCPHttpHandler(self.core, bindings=bindings)
        self._lifespan: _LifespanFactory | None = lifespan
        self._lifespan_cm: AbstractAsyncContextManager[Any] | None = None
        self._lifespan_state: Any = None
        self._started: bool = False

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
    def middleware(self) -> tuple[MCPMiddleware, ...]:
        """Return registered bidirectional middleware in execution order."""
        return self.core.middleware

    @property
    def has_lifespan(self) -> bool:
        """Return True when a lifespan async context manager is configured."""
        return self._lifespan is not None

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
        ui_resource_uri: str | None = None,
        ui_visibility: Sequence[str] | None = None,
        sync_to_thread: bool | None = None,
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
        ui_resource_uri: str | None = None,
        ui_visibility: Sequence[str] | None = None,
        sync_to_thread: bool | None = None,
    ) -> Any:
        """Register a function as an MCP tool and return the original function unmodified."""
        resolved_meta = _merge_ui_meta(meta, ui_resource_uri=ui_resource_uri, ui_visibility=ui_visibility)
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
            self.registry.register_tool(tool_obj)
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
                    )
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
                    )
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
                )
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

    def add_middleware(self, middleware: MCPMiddleware) -> MCPServer:
        """Append a bidirectional ``MCPMiddleware`` to this server and return ``self``."""
        self.core.add_middleware(middleware)
        return self

    async def startup(self) -> Any:
        """Enter the configured lifespan async context manager once and publish its state."""
        if self._started:
            return self._lifespan_state
        self._started = True
        if self._lifespan is not None:
            shape = callable_shape(self._lifespan)
            lifespan_fn: Any = self._lifespan
            cm = lifespan_fn(self) if shape.has_varargs or shape.positional else lifespan_fn()
            self._lifespan_cm = cm
            try:
                state = await cm.__aenter__()
            except BaseException:
                self._lifespan_cm = None
                self._started = False
                raise
            self._lifespan_state = state
            self.core.set_lifespan_state(state)
        return self._lifespan_state

    async def shutdown(self) -> None:
        """Exit the active lifespan async context manager and close owned ``MCPCore`` resources."""
        await self._shutdown_with_exc(None, None, None)

    async def __aenter__(self) -> MCPServer:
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
        if self._lifespan is not None:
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
        context: AgentContext | None = None,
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

        uvicorn_mod = import_optional("uvicorn")
        if uvicorn_mod is not None:
            asgi_app = self.as_asgi()
            uv_config = uvicorn_mod.Config(asgi_app, host=host, port=port, lifespan="on")
            uv_server = uvicorn_mod.Server(uv_config)
            await uv_server.serve()
            return 0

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
        context: AgentContext | None = None,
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

    async def _shutdown_with_exc(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        cm = self._lifespan_cm
        self._lifespan_cm = None
        self._lifespan_state = None
        self._started = False
        self.core.set_lifespan_state(None)
        try:
            if cm is not None:
                await cm.__aexit__(exc_type, exc_val, exc_tb)
        finally:
            await self.core.aclose()


def _merge_ui_meta(
    meta: Mapping[str, Any] | None,
    *,
    ui_resource_uri: str | None,
    ui_visibility: Sequence[str] | None,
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
