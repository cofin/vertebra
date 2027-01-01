"""Streamable HTTP, ASGI, and WSGI route handlers for Model Context Protocol (MCP) 2026-07-28.

This module provides MCPHttpHandler, AsgiMCPApp, and WsgiMCPApp delegating HTTP
request validation, Origin checking, ETag 304 Not Modified caching, and JSON-RPC
dispatch to MCPCore.
"""

import contextlib
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra._vertebra import Request, Response, WsgiEnviron
from vertebra.agent.core.awaitables import aclose_quietly
from vertebra.agent.core.context import AgentContext, LoweredHeaders
from vertebra.agent.core.identity import ResolvedIdentitySource, resolve_caller_identity
from vertebra.agent.core.schema import Tool, ToolExposure, ToolSpec
from vertebra.agent.core.stream_host import (
    decode_asgi_headers,
    handle_asgi_lifespan,
    read_asgi_body,
    scope_raw_path,
    send_asgi_sse_stream,
)
from vertebra.agent.core.validation import cors_allow_origin, require_positive_int
from vertebra.agent.mcp.auth import (
    extract_missing_scopes,
    format_bearer_challenge,
    insufficient_scope_response,
)
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCPConfig, MCPHttpRequest, MCPHttpResponse
from vertebra.agent.mcp.protocol import decode_mcp_header_value as decode_mcp_header_value
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.server_card import (
    AI_CATALOG_MEDIA_TYPE,
    AI_CATALOG_PATH,
    SERVER_CARD_MEDIA_TYPE,
    MCPServerCard,
    discovery_document,
)
from vertebra.agent.mcp.service import CACHEABLE_METHODS, PERMISSION_DENIED, MCPCore
from vertebra.agent.mcp.webmcp import build_webmcp_manifest
from vertebra.framework.routing.router import Route
from vertebra.server.discovery import DiscoveryDocument
from vertebra.utils.concurrency import Portal, PortalProvider
from vertebra.utils.module_loader import MissingDependencyError, import_module, import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.validation import FrozenDict, validate_https_url

if TYPE_CHECKING:
    from vertebra.agent.core.context import CallerIdentity
    from vertebra.agent.core.identity import IdentitySource
    from vertebra.agent.mcp.auth import MCPAuthPolicy
    from vertebra.agent.mcp.client.models import MCP_NAME_FIELDS as MCP_NAME_FIELDS
    from vertebra.framework.app import Vertebra
    from vertebra.framework.realtime.streams import StreamBody

__all__ = [
    "CACHEABLE_METHODS",
    "MCP_NAME_FIELDS",
    "AsgiMCPApp",
    "MCPBindingsConfig",
    "MCPHttpHandler",
    "WsgiMCPApp",
    "build_well_known_mcp_document",
    "decode_mcp_header_value",
    "render_well_known_mcp_json",
]

_logger = logging.getLogger(__name__)


class MCPBindingsConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Opt into public static discovery, HTTP bearer authorization, and per-tool scope step-up."""

    server_card: MCPServerCard | None = None
    authorization: "MCPAuthPolicy | None" = None
    tool_scopes: Mapping[str, Sequence[str]] | None = None
    resource_metadata_url: str | None = None

    def __post_init__(self) -> None:
        """Validate optional RFC 9728 metadata URL and normalize per-tool scope mappings."""
        if self.resource_metadata_url is not None:
            validate_https_url(self.resource_metadata_url, label="MCPBindingsConfig.resource_metadata_url")
        if self.tool_scopes is not None:
            normalized: dict[str, tuple[str, ...]] = {}
            for tool_name, raw_scopes in self.tool_scopes.items():
                if not tool_name.strip():
                    raise ValueError("MCPBindingsConfig.tool_scopes requires non-empty tool names")
                scope_tuple = (raw_scopes,) if isinstance(raw_scopes, str) else tuple(raw_scopes)
                if scope_tuple:
                    format_bearer_challenge(scope=scope_tuple)
                normalized[tool_name] = tuple(dict.fromkeys(scope_tuple))
            msgspec.structs.force_setattr(self, "tool_scopes", FrozenDict(normalized))


def build_well_known_mcp_document(
    config: MCPConfig,
    registry: ToolRegistry | None = None,
    *,
    tool_names: Iterable[str] | None = None,
    skill_names: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Build the canonical ``/.well-known/mcp.json`` discovery document for MCP 2026-07-28."""
    if tool_names is not None:
        resolved_tools = list(dict.fromkeys(str(name) for name in tool_names))
    elif registry is not None and config.tools_enabled:
        resolved_tools = [
            spec.name
            for spec in registry.list_specs(exposure="mcp")
            if not spec.guards and registry.mcp_tool_visible(spec, apps_enabled=False)
        ]
    else:
        resolved_tools = []
    resolved_skills = (
        sorted({str(name) for name in (skill_names or ())})
        if config.skills_enabled and config.skill_resource_authorizer is None
        else []
    )
    return {
        "protocolVersion": MCP_PROTOCOL_VERSION,
        "mcp_version": MCP_PROTOCOL_VERSION,
        "server": config.server_name,
        "serverInfo": {
            "name": config.server_name,
            "version": config.server_version,
        },
        "endpoint": config.path,
        "tools": resolved_tools,
        "skills": resolved_skills,
    }


def render_well_known_mcp_json(
    config: MCPConfig,
    registry: ToolRegistry | None = None,
    *,
    tool_names: Iterable[str] | None = None,
    skill_names: Iterable[str] | None = None,
) -> bytes:
    """Serialize the canonical ``/.well-known/mcp.json`` discovery document to UTF-8 JSON bytes."""
    return encode_json_bytes(
        build_well_known_mcp_document(
            config,
            registry,
            tool_names=tool_names,
            skill_names=skill_names,
        )
    )


class MCPHttpHandler:
    """Streamable HTTP route handler delegating validation, caching, and dispatch to MCPCore."""

    def __init__(self, service: MCPCore, *, bindings: MCPBindingsConfig | None = None) -> None:
        self.service = service
        self.config: MCPConfig = service.config
        self.bindings = bindings or MCPBindingsConfig()
        self._discovery: dict[str, DiscoveryDocument] = {}
        self._app: Vertebra | None = None
        self._well_known_document: DiscoveryDocument | None = None
        self._webmcp_document: DiscoveryDocument | None = None
        self._registry_has_scopes: bool | None = None
        self._path = "/" + self.config.path.strip("/")
        if (card := self.bindings.server_card) is not None:
            if (card.name, card.version) != (self.config.server_name, self.config.server_version):
                raise ValueError("MCP Server Card identity must match configured serverInfo")
            card_path = self._path.rstrip("/") + "/server-card"
            self._discovery[card_path] = discovery_document(
                card_path, card.document(), SERVER_CARD_MEDIA_TYPE, card.max_age
            )
            if (catalog := card.catalog()) is not None:
                self._discovery[AI_CATALOG_PATH] = discovery_document(
                    AI_CATALOG_PATH, catalog, AI_CATALOG_MEDIA_TYPE, card.max_age
                )
        if (policy := self.bindings.authorization) is not None:
            for path, document in policy.metadata_documents().items():
                if path in self._discovery:
                    raise ValueError("Duplicate MCP metadata route")
                self._discovery[path] = discovery_document(path, document, "application/json", 300)
            for extension in policy.extension_bindings():
                self.service.register_binding(extension)
        service.registry.add_listener(self._invalidate_manifests)
        if service.skill_catalog is not None:
            service.skill_catalog.add_listener(self._invalidate_manifests)

    @property
    def well_known_path(self) -> str:
        """Return the absolute path of the public Vertebra manifest."""
        return "/" + self.config.well_known_path.strip("/")

    @property
    def webmcp_path(self) -> str | None:
        """Return the absolute WebMCP manifest path, or `None` when WebMCP is disabled."""
        webmcp = self.config.webmcp
        return "/" + webmcp.manifest_path.strip("/") if webmcp is not None and webmcp.enabled else None

    def well_known(self) -> dict[str, Any]:
        """Project the independent public Vertebra manifest."""
        catalog = self.service.skill_catalog
        skill_names = (
            (skill.name for skill in catalog.list_skills())
            if catalog is not None
            and self.bindings.authorization is None
            and not self.service._has_protected_skills
            and not catalog.has_dynamic_sources
            else None
        )
        return build_well_known_mcp_document(
            self.config, tool_names=(tool.spec.name for tool in self._public_tools("mcp")), skill_names=skill_names
        )

    def webmcp(self) -> dict[str, Any]:
        """Project publicly visible browser tools."""
        return cast(
            "dict[str, Any]",
            msgspec.to_builtins(build_webmcp_manifest(self._public_tools("webmcp"), self.config.webmcp)),
        )

    def well_known_document(self) -> DiscoveryDocument:
        """Return the memoized public Vertebra manifest document."""
        document = self._well_known_document
        if document is None:
            document = DiscoveryDocument(
                path=self.well_known_path,
                body=encode_json_bytes(self.well_known()),
                headers=_MANIFEST_HEADERS,
            )
            self._well_known_document = document
        return document

    def webmcp_document(self) -> DiscoveryDocument:
        """Return the memoized WebMCP manifest document.

        Raises:
            ValueError: If WebMCP is disabled.
        """
        document = self._webmcp_document
        if document is None:
            path = self.webmcp_path
            if path is None:
                raise ValueError("WebMCP is disabled")
            document = DiscoveryDocument(path=path, body=encode_json_bytes(self.webmcp()), headers=_MANIFEST_HEADERS)
            self._webmcp_document = document
        return document

    def metadata_paths(self) -> tuple[str, ...]:
        """Return the opted-in public HTTP metadata routes."""
        return tuple(self._discovery)

    def metadata_response(self, method: str, path: str, if_none_match: str = "") -> MCPHttpResponse:
        """Serve one of the immutable static discovery representations."""
        status, headers, body = self._discovery[path].response(method, if_none_match)
        return MCPHttpResponse(status=status, headers=headers, body=body)

    async def request_context(
        self, scope: Mapping[str, Any], headers: Mapping[str, str], identity_source: "IdentitySource | None"
    ) -> AgentContext:
        """Build one request-local context from native connection metadata and the application resolver.

        A context already bound by the caller is copied so the caller's metadata stays intact;
        otherwise the context built from ``headers`` is returned without a copy.
        """
        client = scope.get("client")
        peer = client[0] if client else None
        raw_path = scope_raw_path(scope)
        current = AgentContext.current()
        resolved = None
        if current is None and self.bindings.authorization is None and identity_source is not None:
            resolved = ResolvedIdentitySource(
                await resolve_caller_identity(identity_source, headers, peer, raw_path=raw_path)
            )
        transport_metadata = {"mcp_http_scheme": scope.get("scheme"), "mcp_http_peer": peer}
        if current is not None:
            return _copy_context(current, metadata={**current.metadata, **transport_metadata})
        return AgentContext.from_headers(
            headers,
            peer=peer,
            raw_path=raw_path,
            user=scope.get("user"),
            auth=scope.get("auth"),
            identity_source=resolved,
            metadata=transport_metadata,
        )

    def mount(self, app: "Vertebra", *, identity_source: "IdentitySource | None" = None) -> None:
        """Mount Streamable HTTP, optional static metadata, and independent public manifests."""
        self.service.validate()
        self.service.mark_native_mount()
        identity_source = self.config.identity_source or identity_source

        async def transport(request: Request) -> "_HttpResponse":
            method, path = request.method, request.path
            lower = LoweredHeaders.from_pairs(cast("Mapping[str, str]", request.headers).items(), lowered=True)
            context = None
            if method != "OPTIONS":
                rejected = self.service.reject_early(method, lower)
                if rejected is not None:
                    return rejected.status, rejected.headers, rejected.body
                context = await self.request_context(
                    cast("Mapping[str, Any]", request.asgi_scope()), lower, identity_source
                )
                if self.bindings.authorization is not None and len(request.headers.get_all("authorization")) > 1:
                    lower = lower.without("authorization")
            return await self.handle_request(
                method,
                path,
                lower,
                request.body or b"",
                context,
                _host_origin_validated=method != "OPTIONS",
            )

        def discovery(request: Request) -> tuple[int, dict[str, str], bytes]:
            return self._discovery[request.path].response(request.method, request.headers.get("if-none-match") or "")

        def well_known(request: Request) -> tuple[int, dict[str, str], bytes]:
            return self.well_known_document().response(request.method, request.headers.get("if-none-match") or "")

        def webmcp(request: Request) -> tuple[int, dict[str, str], bytes]:
            return self.webmcp_document().response(request.method, request.headers.get("if-none-match") or "")

        transport_paths = (self._path, self._path + "/") if self._path != "/" else (self._path,)
        public_paths = list(self._discovery)
        if self.config.expose_well_known:
            public_paths.append(self.well_known_path)
        if self.webmcp_path is not None:
            public_paths.append(self.webmcp_path)
        if len(set(public_paths)) != len(public_paths) or set(public_paths).intersection(transport_paths):
            raise ValueError("MCP discovery and transport routes must have separate paths")
        for method in ("POST", "GET", "DELETE", "OPTIONS"):
            for path in transport_paths:
                route_opt = {"exclude_from_schema": True} if path != self._path else {}
                app.add_route(
                    Route(
                        method=method,
                        path=path,
                        handler=transport,
                        preserve_trailing_slash=True,
                        opt=route_opt,
                    )
                )
        for path in self._discovery:
            for method in ("GET", "HEAD", "OPTIONS"):
                app.add_route(Route(method=method, path=path, handler=discovery, preserve_trailing_slash=True))
        manifest_routes: list[tuple[str, Callable[[Request], tuple[int, dict[str, str], bytes]]]] = []
        if self.config.expose_well_known:
            manifest_routes.append((self.well_known_path, well_known))
        if self.webmcp_path is not None:
            manifest_routes.append((self.webmcp_path, webmcp))
        for path, manifest in manifest_routes:
            for method in ("GET", "HEAD"):
                app.add_route(Route(method=method, path=path, handler=manifest, preserve_trailing_slash=True))
        self._app = app
        for document in (*self._discovery.values(), *self._manifest_documents()):
            app.publish_discovery_document(document)

    async def dispatch(
        self,
        method: str,
        path: str,
        headers: Mapping[str, str],
        body: bytes,
        context: AgentContext | None,
        *,
        adopt_context: bool = True,
        _host_origin_validated: bool = False,
    ) -> MCPHttpResponse:
        """Authorize regular MCP operations before handing them to the protocol core.

        ``context`` must be request-local, as :meth:`request_context` builds it: the core adopts
        it without a copy when ``adopt_context`` is True, and an authorization policy writes the
        authorized identity into it.
        """
        origin = None
        lower = headers if type(headers) is LoweredHeaders else LoweredHeaders.from_pairs(headers.items())
        upper_method = method.upper()
        policy = self.bindings.authorization
        request_host = lower.get("host")
        request_origin = lower.get("origin")
        config = self.service.config
        if not _host_origin_validated:
            rejected = self.service.reject_host_origin(lower)
            if rejected is not None:
                return rejected
        resolved_origin = (
            cors_allow_origin(request_origin, request_host, config) if request_origin is not None else None
        )
        if policy is not None and upper_method != "OPTIONS":
            if "authorization" in lower.duplicates:
                lower = lower.without("authorization")
            authorized = await policy.authorize(lower, validated_origin=resolved_origin)
            if isinstance(authorized, MCPHttpResponse):
                return authorized
            if context is None:
                context = AgentContext(identity=authorized)
            else:
                context.identity = authorized
            origin = resolved_origin if resolved_origin and resolved_origin != "*" else None
        parsed_body: Any | None = None
        if upper_method == "POST" and body:
            step_up, parsed_body = self._check_tool_call_scopes(body, context, policy, resolved_origin)
            if step_up is not None:
                return step_up
        http_request = MCPHttpRequest(
            method=method,
            path=path,
            headers=lower,
            body=body,
            context=context,
            parsed_body=parsed_body,
            host_origin_validated=True,
        )
        response = (
            await self.service.handle(http_request, adopt_context=True)
            if adopt_context
            else await self.service.handle(http_request)
        )
        if upper_method == "POST" and response.status == 200 and response.stream is None:
            translated = self._translate_permission_scope_error(response, context, policy, resolved_origin)
            if translated is not None:
                return translated
        if origin is not None:
            response.headers["Access-Control-Allow-Origin"] = origin
            response.headers["Access-Control-Expose-Headers"] = (
                "WWW-Authenticate, MCP-Session-Id, MCP-Protocol-Version, ETag"
            )
            vary = response.headers.get("Vary")
            response.headers["Vary"] = f"{vary}, Origin" if vary else "Origin"
        return response

    async def handle_request(
        self,
        method: str,
        path: str,
        headers: Mapping[str, str],
        body: bytes,
        context: AgentContext | None = None,
        *,
        _host_origin_validated: bool = False,
    ) -> "tuple[int, dict[str, str], bytes | StreamBody]":
        """Process an incoming HTTP request through MCPCore.handle."""
        response = await self.dispatch(
            method,
            path,
            headers,
            body,
            context,
            _host_origin_validated=_host_origin_validated,
        )
        payload: bytes | StreamBody = response.stream if response.stream is not None else response.body
        return response.status, response.headers, payload

    def _public_tools(self, exposure: ToolExposure) -> list[Tool]:
        if self.bindings.authorization is not None or not self.config.tools_enabled:
            return []
        registry = self.service.registry
        scoped_tools = self.bindings.tool_scopes or {}
        return [
            tool
            for spec, tool in registry.entries(exposure=exposure)
            if not spec.guards and spec.name not in scoped_tools and registry.mcp_tool_visible(spec, apps_enabled=False)
        ]

    def _has_configured_tool_scopes(self, policy: "MCPAuthPolicy | None") -> bool:
        if policy is not None or self.bindings.tool_scopes:
            return True
        cached = self._registry_has_scopes
        if cached is None:
            cached = any(
                _extract_tool_spec_scopes(spec, authenticated=True)
                for spec in self.service.registry.list_specs(exposure="mcp")
            )
            self._registry_has_scopes = cached
        return cached

    def _check_tool_call_scopes(
        self,
        body: bytes,
        context: AgentContext | None,
        policy: "MCPAuthPolicy | None",
        resolved_origin: str | None,
    ) -> tuple[MCPHttpResponse | None, Any | None]:
        if not self._has_configured_tool_scopes(policy):
            return None, None
        if b"\\" not in body and b"tools/call" not in body:
            return None, None
        try:
            decoded = decode_json(body)
        except (ValueError, msgspec.DecodeError):
            return None, None
        if type(decoded) is dict:
            items: Sequence[Any] = (decoded,)
        elif type(decoded) is list:
            items = decoded
        else:
            return None, decoded
        is_authenticated = policy is not None or (context is not None and context.identity.is_authenticated)
        caller_scopes = set(context.identity.scopes) if context is not None else set()
        binding_scopes = self.bindings.tool_scopes
        missing_scopes: list[str] = []
        for item in items:
            if type(item) is not dict or item.get("method") != "tools/call":
                continue
            params = item.get("params")
            if not isinstance(params, Mapping):
                continue
            tool_name = params.get("name")
            if not isinstance(tool_name, str) or not tool_name:
                continue
            extra_scopes: list[str] = []
            has_binding_scope = False
            if binding_scopes is not None and tool_name in binding_scopes:
                has_binding_scope = True
                extra_scopes.extend(binding_scopes[tool_name])
            spec = self.service.registry.get_spec(tool_name)
            if spec is not None and "mcp" in spec.exposure:
                extra_scopes.extend(_extract_tool_spec_scopes(spec, authenticated=is_authenticated))
            if policy is not None:
                needed = policy.required_scopes_for_tool(tool_name, extra_scopes=extra_scopes)
                if needed and not set(needed).issubset(caller_scopes):
                    missing_scopes.extend(needed)
                continue
            if not extra_scopes or not (is_authenticated or has_binding_scope):
                continue
            deduped = tuple(dict.fromkeys(extra_scopes))
            if not set(deduped).issubset(caller_scopes):
                missing_scopes.extend(deduped)
        if not missing_scopes:
            return None, decoded
        required = tuple(dict.fromkeys(missing_scopes))
        if policy is not None:
            return policy.step_up_challenge(required, origin=resolved_origin), decoded
        return (
            insufficient_scope_response(
                required,
                resource_metadata=self.bindings.resource_metadata_url,
                origin=resolved_origin,
            ),
            decoded,
        )

    def _translate_permission_scope_error(
        self,
        response: MCPHttpResponse,
        context: AgentContext | None,
        policy: "MCPAuthPolicy | None",
        resolved_origin: str | None,
    ) -> MCPHttpResponse | None:
        if b"Missing required scopes:" not in response.body:
            return None
        if policy is None and (context is None or not context.identity.is_authenticated):
            return None
        try:
            decoded = decode_json(response.body)
        except (ValueError, msgspec.DecodeError):
            return None
        if type(decoded) is dict:
            entries: Sequence[Any] = (decoded,)
        elif type(decoded) is list:
            entries = decoded
        else:
            return None
        collected: list[str] = []
        for entry in entries:
            if type(entry) is not dict:
                continue
            error = entry.get("error")
            if not isinstance(error, Mapping) or error.get("code") != PERMISSION_DENIED:
                continue
            message = error.get("message")
            if not isinstance(message, str):
                continue
            collected.extend(extract_missing_scopes(message))
        if not collected:
            return None
        missing = tuple(dict.fromkeys(collected))
        if policy is not None:
            return policy.step_up_challenge(missing, origin=resolved_origin)
        return insufficient_scope_response(
            missing,
            resource_metadata=self.bindings.resource_metadata_url,
            origin=resolved_origin,
        )

    def _manifest_documents(self) -> list[DiscoveryDocument]:
        documents = []
        if self.config.expose_well_known:
            documents.append(self.well_known_document())
        if self.webmcp_path is not None:
            documents.append(self.webmcp_document())
        return documents

    def _invalidate_manifests(self, *_args: object) -> None:
        """Drop both manifest memos and republish them when the handler is mounted."""
        self._well_known_document = None
        self._webmcp_document = None
        self._registry_has_scopes = None
        if (app := self._app) is not None:
            for document in self._manifest_documents():
                app.publish_discovery_document(document)


class AsgiMCPApp:
    """Shared ASGI 3.0 application and Starlette/FastAPI endpoint wrapper over MCPCore."""

    def __init__(
        self,
        core: MCPCore,
        *,
        bindings: MCPBindingsConfig | None = None,
        handler: MCPHttpHandler | None = None,
        on_startup: Callable[[], Awaitable[Any]] | None = None,
        on_shutdown: Callable[[], Awaitable[Any]] | None = None,
        expose_manifests: bool = False,
        max_body_bytes: int = 4_194_304,
    ) -> None:
        core.require_python_streams()
        self.core = core
        self.config: MCPConfig = core.config
        self.handler = handler if handler is not None else MCPHttpHandler(core, bindings=bindings)
        self.bindings: MCPBindingsConfig = self.handler.bindings
        self._on_startup = on_startup
        self._on_shutdown = on_shutdown
        self._expose_manifests = expose_manifests
        self._max_body_bytes = require_positive_int(max_body_bytes, "max_body_bytes")

    def metadata_paths(self) -> tuple[str, ...]:
        """Return opted-in static discovery metadata routes from ``MCPBindingsConfig``."""
        return self.handler.metadata_paths()

    def metadata_response(self, method: str, path: str, if_none_match: str = "") -> MCPHttpResponse:
        """Serve one static discovery metadata document."""
        return self.handler.metadata_response(method, path, if_none_match)

    async def __call__(
        self,
        scope: Mapping[str, Any] | Any,
        receive: Callable[..., Any],
        send: Callable[..., Any],
    ) -> None:
        """Handle an ASGI HTTP request or lifespan event and write the response to ``send``."""
        scope_get = scope.get if hasattr(scope, "get") else None
        scope_type = scope_get("type") if scope_get is not None else None
        if scope_type == "lifespan":
            await handle_asgi_lifespan(
                receive,
                send,
                on_startup=self._on_startup,
                on_shutdown=self._on_shutdown,
                log=_logger,
                label="AsgiMCPApp",
            )
            return
        method = str(scope_get("method", "POST") if scope_get is not None else scope["method"]).upper()
        path = str(scope_get("path", self.config.path) if scope_get is not None else scope["path"])
        headers = self._extract_scope_headers(scope, scope_get=scope_get)
        norm_path = path.rstrip("/") or "/"
        if norm_path in self.handler._discovery and method in ("GET", "HEAD", "OPTIONS"):
            resp = self.handler.metadata_response(method, norm_path, headers.get("if-none-match", ""))
        elif (
            self._expose_manifests
            and method in ("GET", "HEAD")
            and self.config.expose_well_known
            and norm_path == self.handler.well_known_path
        ):
            status, resp_headers, body = self.handler.well_known_document().response(
                method, headers.get("if-none-match", "")
            )
            resp = MCPHttpResponse(status=status, headers=resp_headers, body=body)
        elif (
            self._expose_manifests
            and method in ("GET", "HEAD")
            and self.handler.webmcp_path is not None
            and norm_path == self.handler.webmcp_path
        ):
            status, resp_headers, body = self.handler.webmcp_document().response(
                method, headers.get("if-none-match", "")
            )
            resp = MCPHttpResponse(status=status, headers=resp_headers, body=body)
        else:
            declared_length = _parse_content_length(headers.get("content-length"))
            if declared_length is not None and declared_length > self._max_body_bytes:
                resp = _payload_too_large_response()
            else:
                req_body = await self._read_scope_body(scope, receive)
                if req_body is None:
                    resp = _payload_too_large_response()
                else:
                    peer = self._scope_client_host(scope_get)
                    raw_path = scope_raw_path(scope)
                    identity_source = None if self.bindings.authorization is not None else self.config.identity_source
                    resolved = (
                        ResolvedIdentitySource(
                            await resolve_caller_identity(identity_source, headers, peer, raw_path=raw_path)
                        )
                        if identity_source is not None
                        else None
                    )
                    context = AgentContext.from_headers(
                        headers,
                        identity_source=resolved,
                        peer=peer,
                        raw_path=raw_path,
                        user=self._scope_value(scope_get, "user"),
                        auth=self._scope_value(scope_get, "auth"),
                    )
                    resp = await self.handler.dispatch(method, path, headers, req_body, context, adopt_context=False)
        raw_headers = [(k.encode("latin-1"), v.encode("latin-1")) for k, v in resp.headers.items()]
        if resp.stream is not None:
            await self._send_streaming_response(resp.status, raw_headers, python_stream(resp), receive, send)
            return
        raw_sender = getattr(send, "send_raw_response", None)
        if callable(raw_sender):
            await cast("Awaitable[Any]", raw_sender(resp.status, raw_headers, resp.body))
            return
        await send({"type": "http.response.start", "status": resp.status, "headers": raw_headers})
        await send({"type": "http.response.body", "body": resp.body, "more_body": False})

    async def handle_starlette_request(self, request: Any) -> Any:
        """Handle a Starlette or FastAPI ``Request`` and return a framework response."""
        method = str(getattr(request, "method", "POST") or "POST").upper()
        url_obj = getattr(request, "url", None)
        scope = getattr(request, "scope", None)
        path = str(
            getattr(url_obj, "path", None)
            or (scope.get("path") if isinstance(scope, Mapping) else None)
            or self.config.path
        )
        req_headers = getattr(request, "headers", None)
        if isinstance(scope, Mapping) and scope.get("headers") is not None:
            headers = self._extract_scope_headers(scope)
        elif isinstance(req_headers, Mapping):
            multi_items = getattr(req_headers, "multi_items", None)
            raw_pairs: Iterable[tuple[Any, Any]] = (
                cast("Iterable[tuple[Any, Any]]", multi_items()) if callable(multi_items) else req_headers.items()
            )
            headers = LoweredHeaders.from_pairs((str(k), str(v)) for k, v in raw_pairs)
        else:
            headers = LoweredHeaders()

        norm_path = path.rstrip("/") or "/"
        if norm_path in self.handler._discovery and method in ("GET", "HEAD", "OPTIONS"):
            resp = self.handler.metadata_response(method, norm_path, headers.get("if-none-match", ""))
        else:
            body_fn = getattr(request, "body", None)
            body_bytes_fn = getattr(scope, "body_bytes", None) if scope is not None else None
            if method in {"GET", "HEAD", "DELETE", "OPTIONS"}:
                raw_body = b""
            elif callable(body_fn):
                raw_body = bytes(await cast("Awaitable[bytes]", body_fn()))
            elif callable(body_bytes_fn):
                raw_body = bytes(cast("bytes", body_bytes_fn()))
            else:
                raw_body = b""

            identity_source = None if self.bindings.authorization is not None else self.config.identity_source
            url_path = str(getattr(url_obj, "path", None) or "") or None
            if isinstance(scope, Mapping):
                client = scope.get("client")
                peer = str(client[0]) if client else None
                raw_path = scope_raw_path(scope) or url_path
                user = scope.get("user")
                auth = scope.get("auth")
            else:
                peer = None
                raw_path = url_path
                user = None
                auth = None
            resolved = (
                ResolvedIdentitySource(await resolve_caller_identity(identity_source, headers, peer, raw_path=raw_path))
                if identity_source is not None
                else None
            )
            context = AgentContext.from_headers(
                headers,
                identity_source=resolved,
                peer=peer,
                raw_path=raw_path,
                user=user,
                auth=auth,
            )
            resp = await self.handler.dispatch(method, path, headers, raw_body, context, adopt_context=False)
        responses_mod = import_optional("starlette.responses")
        if responses_mod is not None:
            if resp.stream is not None and hasattr(responses_mod, "StreamingResponse"):
                stream = python_stream(resp)

                async def _starlette_stream() -> AsyncIterator[bytes]:
                    try:
                        async for chunk in stream:
                            yield chunk
                    finally:
                        await aclose_quietly(stream)

                return responses_mod.StreamingResponse(
                    _starlette_stream(),
                    status_code=resp.status,
                    headers=resp.headers,
                    media_type=resp.headers.get("Content-Type")
                    or resp.headers.get("content-type", "text/event-stream"),
                )
            if hasattr(responses_mod, "Response"):
                return responses_mod.Response(
                    content=resp.body,
                    status_code=resp.status,
                    headers=resp.headers,
                    media_type=resp.headers.get("Content-Type") or resp.headers.get("content-type", "application/json"),
                )
        return python_stream(resp) if resp.stream is not None else resp.body

    async def _send_streaming_response(
        self,
        status: int,
        raw_headers: list[tuple[bytes, bytes]],
        stream: AsyncIterator[bytes],
        receive: Callable[..., Any],
        send: Callable[..., Any],
    ) -> None:
        await send_asgi_sse_stream(status, raw_headers, stream, receive, send, log=_logger, label="MCP")

    @staticmethod
    def _scope_value(scope_get: Callable[..., Any] | None, key: str) -> Any:
        """Read authenticated scope state without evaluating request properties."""
        return scope_get(key) if scope_get is not None else None

    @staticmethod
    def _scope_client_host(scope_get: Callable[..., Any] | None) -> str | None:
        """Read the immediate peer address supplied by the ASGI server."""
        client = AsgiMCPApp._scope_value(scope_get, "client")
        return str(client[0]) if client else None

    @staticmethod
    def _extract_scope_headers(scope: Any, *, scope_get: Callable[..., Any] | None = None) -> LoweredHeaders:
        getter = scope_get if scope_get is not None else (scope.get if hasattr(scope, "get") else None)
        raw = getter("headers") if getter is not None else None
        return LoweredHeaders.from_pairs(decode_asgi_headers(raw))

    async def _read_scope_body(self, scope: Any, receive: Callable[..., Any]) -> bytes | None:
        if hasattr(scope, "body_bytes"):
            raw = bytes(scope.body_bytes())
            return None if len(raw) > self._max_body_bytes else raw
        return await read_asgi_body(receive, max_bytes=self._max_body_bytes, stop_on_disconnect=True)


class WsgiMCPApp:
    """Shared PEP 3333 WSGI application and synchronous Request adapter over MCPCore.

    All synchronous calls reuse a persistent background event loop via ``PortalProvider.default()``
    rather than spinning up a new ``asyncio.run`` loop per request.
    """

    def __init__(
        self,
        core: MCPCore,
        *,
        portal: Portal | None = None,
        bindings: MCPBindingsConfig | None = None,
        max_body_bytes: int = 4_194_304,
    ) -> None:
        core.require_python_streams()
        self.core = core
        self.config: MCPConfig = core.config
        self.handler = MCPHttpHandler(core, bindings=bindings)
        self.bindings: MCPBindingsConfig = self.handler.bindings
        self._portal = portal
        self._max_body_bytes = require_positive_int(max_body_bytes, "max_body_bytes")

    def metadata_paths(self) -> tuple[str, ...]:
        """Return opted-in static discovery metadata routes from ``MCPBindingsConfig``."""
        return self.handler.metadata_paths()

    def metadata_response(self, method: str, path: str, if_none_match: str = "") -> MCPHttpResponse:
        """Serve one static discovery metadata document."""
        return self.handler.metadata_response(method, path, if_none_match)

    def iter_stream(self, stream: AsyncIterator[bytes]) -> "_WsgiStreamIterator":
        """Wrap an async byte stream into a closeable PEP 3333 WSGI iterator."""
        portal = self._portal if self._portal is not None else PortalProvider.default()
        return _WsgiStreamIterator(stream, portal)

    def handle_http(
        self,
        method: str,
        path: str,
        headers: Mapping[str, str],
        body: bytes,
        context: AgentContext | None = None,
    ) -> MCPHttpResponse:
        """Execute ``MCPHttpHandler.dispatch`` synchronously on the persistent ``Portal``."""
        lower = headers if type(headers) is LoweredHeaders else LoweredHeaders.from_pairs(headers.items())
        upper_method = method.upper()
        norm_path = path.rstrip("/") or "/"
        if norm_path in self.handler._discovery and upper_method in ("GET", "HEAD", "OPTIONS"):
            return self.handler.metadata_response(upper_method, norm_path, lower.get("if-none-match", ""))
        portal = self._portal if self._portal is not None else PortalProvider.default()
        return portal.call(self._dispatch_bound, upper_method, path, lower, body, context)

    def handle_vertebra_request(
        self,
        request: Request | bytes,
        *,
        default_method: str = "POST",
        default_path: str | None = None,
    ) -> Response:
        """Execute an MCP HTTP request from a native ``Request`` or raw ``bytes``."""
        resp, req_id = self._dispatch_vertebra_http(
            request,
            default_method=default_method,
            default_path=default_path,
        )
        return Response(
            status=resp.status,
            headers=list(resp.headers.items()),
            body=resp.body,
            request_id=req_id,
        )

    def handle_flask_view(
        self, request: Request | Any = None
    ) -> Response | tuple[bytes | Iterable[bytes], int, dict[str, str]] | Any:
        """Handle a Flask view invocation via either Vertebra DirectRouteDispatcher or ``flask.request``."""
        if isinstance(request, Request):
            return self.handle_vertebra_request(request)
        if request is not None and hasattr(request, "body"):
            method = str(getattr(request, "method", "POST") or "POST").upper()
            path = str(getattr(request, "path", self.config.path) or self.config.path)
            raw_headers = getattr(request, "headers", {})
            multi_items_fn = getattr(raw_headers, "multi_items", None)
            items_fn = getattr(raw_headers, "items", None)
            raw_pairs: Iterable[tuple[Any, Any]] = (
                cast("Iterable[tuple[Any, Any]]", multi_items_fn())
                if callable(multi_items_fn)
                else cast("Iterable[tuple[Any, Any]]", items_fn())
                if callable(items_fn)
                else dict(raw_headers).items()
            )
            headers = LoweredHeaders.from_pairs((str(k), str(v)) for k, v in raw_pairs)
            identity_source = None if self.bindings.authorization is not None else self.config.identity_source
            raw_path = AgentContext._decode_raw_path(getattr(request, "raw_path", None)) or (path or None)
            context = AgentContext.from_headers(headers, identity_source=identity_source, raw_path=raw_path)
            resp = self.handle_http(method, path, headers, bytes(request.body or b""), context=context)
            if resp.stream is not None:
                return self.iter_stream(python_stream(resp)), resp.status, resp.headers
            return resp.body, resp.status, resp.headers

        flask_mod = import_optional("flask")
        if flask_mod is not None and hasattr(flask_mod, "request"):
            fl_req = flask_mod.request
            method = str(getattr(fl_req, "method", "POST") or "POST").upper()
            path = str(getattr(fl_req, "path", self.config.path) or self.config.path)
            headers = LoweredHeaders.from_pairs((str(k), str(v)) for k, v in getattr(fl_req, "headers", {}).items())
            raw = bytes(fl_req.get_data() or b"")
            identity_source = None if self.bindings.authorization is not None else self.config.identity_source
            context = AgentContext.from_headers(
                headers,
                identity_source=identity_source,
                peer=fl_req.environ.get("REMOTE_ADDR"),
                raw_path=_wsgi_raw_path(fl_req.environ),
                user=fl_req.environ.get("REMOTE_USER"),
            )
        else:
            raise MissingDependencyError("flask", install_package="flask")
        resp = self.handle_http(method, path, headers, raw, context=context)
        if resp.stream is not None:
            stream_iter = self.iter_stream(python_stream(resp))
            if hasattr(flask_mod, "Response"):
                return flask_mod.Response(stream_iter, status=resp.status, headers=resp.headers)
            return stream_iter, resp.status, resp.headers
        return resp.body, resp.status, resp.headers

    def __call__(
        self,
        environ: WsgiEnviron | Mapping[str, Any],
        start_response: Callable[..., Any],
    ) -> Iterable[bytes]:
        """Handle a PEP 3333 WSGI request and invoke ``start_response``."""
        if isinstance(environ, WsgiEnviron):
            req = environ.request()
            if len(req.body or b"") > self._max_body_bytes:
                start_response(
                    "413 Payload Too Large",
                    [("Content-Type", "text/plain"), ("Content-Length", "17")],
                )
                return [b"Payload Too Large"]
            resp, _ = self._dispatch_vertebra_http(req)
            hdrs = list(resp.headers.items())
            status_line = f"{resp.status} OK" if resp.status < 400 else f"{resp.status} ERROR"
            start_response(status_line, hdrs)
            if resp.stream is not None:
                return self.iter_stream(python_stream(resp))
            return [resp.body]

        method = str(environ.get("REQUEST_METHOD", "POST") or "POST").upper()
        path = str(environ.get("PATH_INFO", self.config.path) or self.config.path)
        headers = self._extract_wsgi_headers(environ)
        declared_length = _parse_content_length(headers.get("content-length"))
        if declared_length is not None and declared_length > self._max_body_bytes:
            start_response(
                "413 Payload Too Large",
                [("Content-Type", "text/plain"), ("Content-Length", "17")],
            )
            return [b"Payload Too Large"]
        wsgi_in = environ.get("wsgi.input")
        if wsgi_in is not None and hasattr(wsgi_in, "read"):
            raw = bytes(wsgi_in.read(self._max_body_bytes + 1))
            if len(raw) > self._max_body_bytes:
                start_response(
                    "413 Payload Too Large",
                    [("Content-Type", "text/plain"), ("Content-Length", "17")],
                )
                return [b"Payload Too Large"]
        else:
            raw = b""
        identity_source = None if self.bindings.authorization is not None else self.config.identity_source
        context = AgentContext.from_headers(
            headers,
            identity_source=identity_source,
            peer=environ.get("REMOTE_ADDR"),
            raw_path=_wsgi_raw_path(environ),
            user=environ.get("REMOTE_USER"),
        )
        resp = self.handle_http(method, path, headers, raw, context=context)
        status_line = f"{resp.status} OK" if resp.status < 400 else f"{resp.status} ERROR"
        start_response(status_line, list(resp.headers.items()))
        if resp.stream is not None:
            return self.iter_stream(python_stream(resp))
        return [resp.body]

    async def _dispatch_bound(
        self,
        method: str,
        path: str,
        headers: LoweredHeaders,
        body: bytes,
        context: AgentContext | None,
    ) -> MCPHttpResponse:
        return await self.handler.dispatch(method, path, headers, body, context, adopt_context=False)

    def _dispatch_vertebra_http(
        self,
        request: Request | bytes,
        *,
        default_method: str = "POST",
        default_path: str | None = None,
    ) -> tuple[MCPHttpResponse, int]:
        resolved_path = default_path or self.config.path
        identity_source = None if self.bindings.authorization is not None else self.config.identity_source
        if isinstance(request, Request):
            method = request.method.upper()
            path = request.path or resolved_path
            headers = LoweredHeaders.from_pairs(cast("Mapping[str, str]", request.headers).items(), lowered=True)
            if self.bindings.authorization is not None and len(request.headers.get_all("authorization")) > 1:
                headers = headers.without("authorization")
            body = bytes(request.body or b"")
            req_id = int(request.request_id)
            raw_path = AgentContext._decode_raw_path(request.raw_path) or (path or None)
            context = AgentContext.from_headers(headers, identity_source=identity_source, raw_path=raw_path)
        else:
            method = default_method.upper()
            path = resolved_path
            headers = LoweredHeaders.from_pairs((("content-type", "application/json"),), lowered=True)
            body = bytes(request)
            req_id = 0
            context = AgentContext()
        resp = self.handle_http(method, path, headers, body, context=context)
        return resp, req_id

    @staticmethod
    def _extract_wsgi_headers(environ: Mapping[str, Any]) -> dict[str, str]:
        headers: dict[str, str] = {}
        content_type = environ.get("CONTENT_TYPE")
        if content_type:
            headers["content-type"] = str(content_type)
        content_length = environ.get("CONTENT_LENGTH")
        if content_length:
            headers["content-length"] = str(content_length)
        for key, value in environ.items():
            if key.startswith("HTTP_") and value is not None:
                header_name = key[5:].replace("_", "-").lower()
                headers[header_name] = str(value)
        return headers


type _HttpResponse = tuple[int, dict[str, str], bytes | StreamBody]

_MANIFEST_HEADERS = (("Cache-Control", "public, max-age=60"),)


def _wsgi_raw_path(environ: Mapping[str, Any]) -> str | None:
    """Extract the request target path without query string from a WSGI environ mapping."""
    raw_uri = environ.get("RAW_URI")
    if isinstance(raw_uri, str) and raw_uri:
        raw_path = raw_uri.split("?", 1)[0]
        if raw_path:
            return raw_path
    script_name = environ.get("SCRIPT_NAME")
    path_info = environ.get("PATH_INFO")
    combined = f"{script_name if isinstance(script_name, str) else ''}{path_info if isinstance(path_info, str) else ''}"
    return combined or None


def _extract_tool_spec_scopes(spec: ToolSpec, *, authenticated: bool) -> tuple[str, ...]:
    """Collect declared per-tool required OAuth scopes from a ``ToolSpec`` and its guards."""
    collected: list[str] = []
    direct = getattr(spec, "required_scopes", None)
    collected.extend(_coerce_scope_items(direct))
    if isinstance(spec.meta, Mapping):
        for key in ("required_scopes", "requiredScopes", "scopes"):
            if key in spec.meta:
                collected.extend(_coerce_scope_items(spec.meta[key]))
        auth_meta = spec.meta.get("auth")
        if isinstance(auth_meta, Mapping):
            for key in ("required_scopes", "requiredScopes", "scopes"):
                if key in auth_meta:
                    collected.extend(_coerce_scope_items(auth_meta[key]))
    for guard in spec.guards:
        guard_scopes = getattr(guard, "required_scopes", None)
        if not guard_scopes:
            continue
        guard_name = type(guard).__name__
        if not authenticated and guard_name in {"RequireAuthenticated", "BearerAuthGuard"}:
            continue
        collected.extend(_coerce_scope_items(guard_scopes))
    return tuple(dict.fromkeys(collected))


def _coerce_scope_items(raw: Any) -> tuple[str, ...]:
    """Normalize scope declarations from strings, sets, or sequences deterministically."""
    if raw is None or isinstance(raw, (bytes, bytearray, Mapping)):
        return ()
    if isinstance(raw, str):
        return tuple(part for part in raw.split() if part)
    if isinstance(raw, (set, frozenset)):
        return tuple(sorted(str(item) for item in raw if isinstance(item, str) and item))
    if isinstance(raw, Sequence):
        return tuple(str(item) for item in raw if isinstance(item, str) and item)
    return ()


def _copy_context(
    source: AgentContext, *, identity: "CallerIdentity | None" = None, metadata: dict[str, Any] | None = None
) -> AgentContext:
    return AgentContext(
        identity=identity if identity is not None else source.identity,
        session_id=source.session_id,
        turn_id=source.turn_id,
        progress_reporter=source.progress_reporter,
        cancellation_token=source.cancellation_token,
        trace_context=source.trace_context,
        metadata=metadata if metadata is not None else dict(source.metadata),
        meta=source.meta,
    )


def python_stream(response: MCPHttpResponse) -> AsyncIterator[bytes]:
    """Return a response's SSE byte iterator for a Python host.

    Raises:
        TypeError: If the stream is a ``TopicSubscription``, which only a native route can serve.
    """
    stream = response.stream
    if stream is None or not hasattr(stream, "__aiter__"):
        raise TypeError("TopicSubscription requires a native Vertebra route")
    return cast("AsyncIterator[bytes]", stream)


def __getattr__(name: str) -> Any:
    """Lazily resolve client routing metadata to keep ``vertebra.agent.mcp.client.http`` unloaded."""
    if name == "MCP_NAME_FIELDS":
        return import_module("vertebra.agent.mcp.client.models").MCP_NAME_FIELDS
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def _parse_content_length(raw_value: str | None) -> int | None:
    if raw_value is None:
        return None
    try:
        parsed = int(raw_value.strip())
    except ValueError:
        return None
    return parsed if parsed >= 0 else None


def _payload_too_large_response() -> MCPHttpResponse:
    return MCPHttpResponse(
        status=413,
        headers={"Content-Type": "text/plain", "Content-Length": "17"},
        body=b"Payload Too Large",
    )


class _WsgiStreamIterator:
    """Closeable synchronous PEP 3333 iterator bridging an async SSE stream via Portal."""

    def __init__(self, stream: AsyncIterator[bytes], portal: Portal) -> None:
        self._stream = stream
        self._portal = portal
        self._closed = False

    def __iter__(self) -> "_WsgiStreamIterator":
        return self

    def __next__(self) -> bytes:
        if self._closed:
            raise StopIteration
        try:
            chunk = self._portal.call(self._next_chunk)
        except BaseException:
            self.close()
            raise
        if chunk is None:
            self.close()
            raise StopIteration
        return chunk

    def close(self) -> None:
        """Close the underlying async stream immediately."""
        if self._closed:
            return
        self._closed = True
        with contextlib.suppress(BaseException):
            self._portal.call(aclose_quietly, self._stream)

    async def _next_chunk(self) -> bytes | None:
        try:
            chunk = await self._stream.__anext__()
        except StopAsyncIteration:
            return None
        return chunk
