"""Protocol negotiation, dispatch, page cache, capabilities, and lifecycle mixin for ``MCPCore``."""

import logging
from collections.abc import Awaitable, Callable, Hashable, Mapping
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra.agent.core.context import (
    AgentContext,
    ProgressReporter,
    bind_agent_context,
    current_agent_context,
    reset_agent_context,
)
from vertebra.agent.core.guards import BudgetExceededError, PermissionDeniedError, RateLimitExceededError
from vertebra.agent.core.jsonrpc import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    JSONRPCError,
    JSONRPCException,
    JSONRPCRequest,
    JSONRPCRouter,
    parse_request,
    truncate_method_name,
)
from vertebra.agent.mcp._core.base import (
    CACHEABLE_METHODS,
    EXTENSION_OWNABLE_METHODS,
    PERMISSION_DENIED,
    RATE_LIMITED,
    CoreBase,
)
from vertebra.agent.mcp.catalog_pages import CatalogPage, page_etag
from vertebra.agent.mcp.context import MCPContext
from vertebra.agent.mcp.models import (
    HEADER_MISMATCH,
    MCP_LOG_LEVELS,
    MCP_PROTOCOL_VERSION,
    MCP_SESSION_PROTOCOL_VERSION,
    SESSION_CAPACITY_EXHAUSTED,
    SESSION_ONLY_METHODS,
    SESSION_PROTOCOL_VERSIONS,
    SKILLS_EXTENSION,
    SUPPORTED_PROTOCOL_VERSIONS,
    UI_EXTENSION,
    UNSUPPORTED_PROTOCOL_VERSION,
    MCPHttpResponse,
    MCPLogLevel,
    NegotiatedProtocol,
)
from vertebra.agent.mcp.protocol import PROTOCOL_VERSION_META, SERVER_INFO_META
from vertebra.agent.mcp.sessions import SessionLimitExceededError
from vertebra.utils.concurrency import CancelScope, TaskGroup
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    import threading

    from vertebra.agent.mcp.extensions import ExtensionBinding, ExtensionCatalogScope
    from vertebra.agent.mcp.middleware import MCPMiddleware

__all__ = ("LifecycleHandlers", "compile_middleware_chain")

logger = logging.getLogger("vertebra.agent.mcp")

type _InflightRequestKey = tuple[str | None, str | None, type[str | int], str | int]
type _CompiledMiddlewareChain = Callable[[MCPContext, dict[str, Any]], Awaitable[Any]]

_ACTIVE_MIDDLEWARE_TARGET: ContextVar[tuple[JSONRPCRouter, str] | None] = ContextVar(
    "vertebra_mcp_middleware_target",
    default=None,
)


async def _invoke_compiled_terminal(ctx: MCPContext, params: dict[str, Any]) -> Any:
    target = _ACTIVE_MIDDLEWARE_TARGET.get()
    if target is None:
        raise JSONRPCException(JSONRPCError(code=INTERNAL_ERROR, message="Internal error"))
    router, method = target
    entry = router._handlers.get(method)
    if entry is None:
        raise JSONRPCException(
            JSONRPCError(
                code=METHOD_NOT_FOUND,
                message=f"Method not found: {truncate_method_name(method)}",
            )
        )
    return await router._invoke_handler(entry[0], entry[1], params, ctx)


def compile_middleware_chain(middlewares: "tuple[MCPMiddleware, ...]") -> _CompiledMiddlewareChain | None:
    """Precompile bidirectional middleware wrappers around the router terminal once per configuration."""
    if not middlewares:
        return None
    chain: _CompiledMiddlewareChain = _invoke_compiled_terminal
    for mw in reversed(middlewares):
        next_call = chain

        async def _wrapped(
            ctx: MCPContext,
            params: dict[str, Any],
            _mw: "MCPMiddleware" = mw,
            _next: _CompiledMiddlewareChain = next_call,
        ) -> Any:
            return await _mw(ctx, params, _next)

        chain = _wrapped
    return chain


class LifecycleHandlers(CoreBase):
    """Capabilities, version negotiation, JSON-RPC dispatch, page cache, and lifecycle RPCs for ``MCPCore``."""

    _middleware: "tuple[MCPMiddleware, ...]"
    _lifespan_state: Any
    _inflight_requests: dict[_InflightRequestKey, list[tuple[CancelScope, AgentContext]]]
    _inflight_requests_lock: "threading.Lock"

    @property
    def _has_protected_skills(self) -> bool:
        return self._skills_binding is not None and self._skills_binding.has_authorization

    def _server_capabilities(self, *, protocol_version: str = MCP_PROTOCOL_VERSION) -> dict[str, Any]:
        """Build the unified MCP capability map shared by server/discover and initialize."""
        stateless = protocol_version == MCP_PROTOCOL_VERSION
        capabilities: dict[str, Any] = {}
        if self.config.tools_enabled:
            capabilities["tools"] = {"listChanged": True}
        if self.config.resources_enabled:
            capabilities["resources"] = {
                "subscribe": self.config.resource_subscriptions,
                "listChanged": True,
            }
        if self.config.prompts_enabled:
            capabilities["prompts"] = {"listChanged": True}
        if self.config.logging:
            capabilities["logging"] = {}
        capabilities["completions"] = {}
        if (
            protocol_version == MCP_SESSION_PROTOCOL_VERSION
            and self.config.tasks_enabled
            and self.task_store.config.enabled
            and self.config.session_task_dialect
        ):
            tasks_cap: dict[str, Any] = {"list": {}, "cancel": {}}
            if self.config.tools_enabled:
                tasks_cap["requests"] = {"tools": {"call": {}}}
            capabilities["tasks"] = tasks_cap

        extensions = self._bindings.advertised_capabilities(protocol_version)
        if self._apps_binding is not None:
            extensions[UI_EXTENSION] = dict(self._apps_binding.advertised_settings)
        if not stateless:
            if self.config.skills_enabled and self.skill_catalog is not None:
                extensions[SKILLS_EXTENSION] = {
                    "listChanged": bool(self.skill_catalog.list_changed),
                    "directoryRead": bool(self.skill_catalog.directory_read),
                }
            extensions.update(self._extensions)
        if extensions:
            capabilities["extensions"] = extensions
        return capabilities

    def _session_tasks_admitted(self, context: AgentContext | None) -> bool:
        if not self.config.tasks_enabled or not self.task_store.config.enabled:
            return False
        if context is None or not context.metadata.get("mcp_http_transport"):
            return True
        return (
            self.config.session_task_dialect
            and context.metadata.get("mcp_protocol_version") == MCP_SESSION_PROTOCOL_VERSION
            and bool(context.metadata.get("mcp_session_id"))
        )

    def _is_method_enabled(self, method: str) -> bool:
        """Return True when configuration enables the capability family owning method."""
        if method == "resources/directory/read":
            return self.config.resources_enabled and self.config.skills_enabled
        if method in ("resources/subscribe", "resources/unsubscribe"):
            return self.config.resources_enabled and self.config.resource_subscriptions
        if method.startswith("tools/"):
            return self.config.tools_enabled
        if method == "subscriptions/listen":
            return self.config.resources_enabled or self.config.tools_enabled or self.config.prompts_enabled
        if method.startswith("resources/"):
            return self.config.resources_enabled
        if method.startswith("prompts/"):
            return self.config.prompts_enabled
        if method.startswith("tasks/"):
            return self.config.tasks_enabled and self.task_store.config.enabled
        if method.startswith("skills/"):
            return self.config.skills_enabled
        if method.startswith("logging/"):
            return self.config.logging
        return True

    def _unsupported_version_response(
        self,
        requested_version: str,
        *,
        req_id: Any = None,
    ) -> MCPHttpResponse:
        return self._jsonrpc_http_error(
            status=400,
            code=UNSUPPORTED_PROTOCOL_VERSION,
            message=f"Unsupported MCP protocol version: {requested_version}",
            req_id=req_id,
            data={
                "supported": list(SUPPORTED_PROTOCOL_VERSIONS),
                "supportedVersions": list(SUPPORTED_PROTOCOL_VERSIONS),
                "requested": requested_version,
            },
        )

    def _negotiate_protocol(
        self,
        *,
        header_version: str | None,
        meta_version: str | None,
        session_id: str | None,
        frame_method: str | None,
        session_version: str | None = None,
        req_id: Any = None,
    ) -> NegotiatedProtocol | MCPHttpResponse:
        """Validate protocol version headers and metadata and resolve stateless vs session mode."""
        if header_version is not None and header_version not in SUPPORTED_PROTOCOL_VERSIONS:
            return self._unsupported_version_response(header_version, req_id=req_id)

        ignore_meta_version = (
            frame_method == "initialize"
            or header_version in SESSION_PROTOCOL_VERSIONS
            or (header_version is None and session_id is not None)
            or session_version in SESSION_PROTOCOL_VERSIONS
        )
        effective_meta_version = None if ignore_meta_version else meta_version

        if (
            header_version is not None
            and effective_meta_version is not None
            and header_version != effective_meta_version
        ):
            return self._jsonrpc_http_error(
                status=400,
                code=HEADER_MISMATCH,
                message=(
                    f"Header MCP-Protocol-Version '{header_version}' "
                    f"does not match _meta protocolVersion '{effective_meta_version}'"
                ),
                req_id=req_id,
            )
        if effective_meta_version is not None and effective_meta_version not in SUPPORTED_PROTOCOL_VERSIONS:
            return self._unsupported_version_response(effective_meta_version, req_id=req_id)

        explicit_version = header_version or effective_meta_version
        if explicit_version == MCP_PROTOCOL_VERSION:
            return NegotiatedProtocol(version=MCP_PROTOCOL_VERSION, stateless=True)
        if explicit_version is not None:
            return NegotiatedProtocol(version=explicit_version, stateless=False)
        if session_version is not None:
            return NegotiatedProtocol(version=session_version, stateless=False)
        if session_id is not None or frame_method in ("initialize", "ping", "notifications/initialized"):
            return NegotiatedProtocol(version=MCP_SESSION_PROTOCOL_VERSION, stateless=False)
        return NegotiatedProtocol(version=MCP_PROTOCOL_VERSION, stateless=True)

    @staticmethod
    def _client_capabilities(context: AgentContext) -> Mapping[str, Any]:
        value = context.metadata.get("mcp_client_capabilities")
        return value if type(value) is dict or isinstance(value, Mapping) else {}

    async def _dispatch_request(
        self,
        req: JSONRPCRequest,
        context: AgentContext,
        *,
        stateless: bool,
        in_batch: bool = False,
    ) -> dict[str, Any] | None:
        if in_batch and req.method == "initialize":
            if req.is_notification:
                return None
            return {
                "jsonrpc": "2.0",
                "id": req.id,
                "error": {
                    "code": INVALID_REQUEST,
                    "message": "initialize cannot be called inside a JSON-RPC batch",
                },
            }
        version = str(
            context.metadata.get(
                "mcp_protocol_version", MCP_PROTOCOL_VERSION if stateless else MCP_SESSION_PROTOCOL_VERSION
            )
        )
        client_caps = self._client_capabilities(context)
        binding = self._bindings.binding_for_method(req.method, version)
        if binding is not None and not binding.accepts(version, client_caps):
            if req.is_notification:
                return None
            context.metadata["mcp_http_status"] = 400
            return {
                "jsonrpc": "2.0",
                "id": req.id,
                "error": {
                    "code": -32021,
                    "message": "Missing required client capability",
                    "data": {"requiredCapabilities": {"extensions": {binding.identifier: {}}}},
                },
            }
        if (
            (
                stateless
                and (
                    req.method in SESSION_ONLY_METHODS or (binding is None and req.method in EXTENSION_OWNABLE_METHODS)
                )
            )
            or (not stateless and req.method == "subscriptions/listen")
            or (not stateless and req.method.startswith("tasks/") and not self._session_tasks_admitted(context))
            or not self._is_method_enabled(req.method)
        ):
            if req.is_notification:
                return None
            if stateless:
                context.metadata["mcp_http_status"] = 404
            return {
                "jsonrpc": "2.0",
                "id": req.id,
                "error": {
                    "code": METHOD_NOT_FOUND,
                    "message": f"Method not found: {truncate_method_name(req.method)}",
                },
            }
        has_middleware = bool(getattr(self, "_middleware", ()))
        page_key: Hashable | None = None
        if stateless and not has_middleware and req.method in CACHEABLE_METHODS and not req.is_notification:
            page_key = self._page_key(req.method, req.params, context)
            if page_key is not None and (cached := self._pages.get(page_key)) is not None:
                context.metadata["mcp_response_etag"] = page_etag(cached, self.caller_owner(context))
                return {"jsonrpc": "2.0", "id": req.id, "result": msgspec.Raw(cached.body)}
        router = self._extension_router if binding is not None else self.router
        req_params = req.params
        params_mapping = type(req_params) is dict
        if not params_mapping:
            req = msgspec.structs.replace(req, params={})
        req_meta = req_params.get("_meta") if params_mapping else None
        req_progress_token = req_meta.get("progressToken") if type(req_meta) is dict else None

        inflight_key: _InflightRequestKey | None = None
        if not req.is_notification and isinstance(req.id, (str, int)) and not isinstance(req.id, bool):
            inflight_key = self._inflight_request_key(req.id, context)

        prior_reporter: ProgressReporter | None = None
        replaced_reporter = False
        if (
            not stateless
            and isinstance(req_progress_token, (str, int))
            and not isinstance(req_progress_token, bool)
            and context.progress_reporter.callback is None
            and isinstance(context.session_id, str)
            and context.session_id
        ):
            target_sid = context.session_id
            prior_reporter = context.progress_reporter

            async def _emit_session_progress(progress_payload: dict[str, Any]) -> None:
                frame = self._make_sse_frame(
                    {
                        "jsonrpc": "2.0",
                        "method": "notifications/progress",
                        "params": progress_payload,
                    }
                )
                self.stream_broker.publish(target_sid, frame)

            context.progress_reporter = ProgressReporter(
                callback=_emit_session_progress,
                progress_token=req_progress_token,
            )
            replaced_reporter = True

        result: dict[str, Any] | None = None
        try:
            if inflight_key is not None:
                async with CancelScope() as cancel_scope:
                    entry = (cancel_scope, context)
                    self._register_inflight_request(inflight_key, entry)
                    try:
                        result = (
                            await self._dispatch_with_middleware(router, req, context)
                            if has_middleware
                            else await router.dispatch(req, context)
                        )
                    finally:
                        self._unregister_inflight_request(inflight_key, entry)
                if cancel_scope.cancelled_caught:
                    return None
            else:
                result = (
                    await self._dispatch_with_middleware(router, req, context)
                    if has_middleware
                    else await router.dispatch(req, context)
                )
        finally:
            if replaced_reporter and prior_reporter is not None:
                context.progress_reporter = prior_reporter

        if stateless and result is not None:
            code = result.get("error", {}).get("code")
            if code == -32021:
                context.metadata["mcp_http_status"] = 400
            elif code == METHOD_NOT_FOUND:
                context.metadata["mcp_http_status"] = 404
        if stateless and result is not None and isinstance(result.get("result"), dict):
            payload = self._with_meta(req.method, result["result"], context=context)
            if req.method in CACHEABLE_METHODS:
                body = encode_json_bytes(payload)
                page = self._pages.put(page_key, body) if page_key is not None else CatalogPage.from_body(body)
                context.metadata["mcp_response_etag"] = page_etag(page, self.caller_owner(context))
                result["result"] = msgspec.Raw(body)
            else:
                result["result"] = payload
        return result

    async def _dispatch_with_middleware(
        self,
        router: JSONRPCRouter,
        req: JSONRPCRequest,
        context: AgentContext,
    ) -> dict[str, Any] | None:
        chain = self._compiled_middleware
        if chain is None:
            chain = compile_middleware_chain(self._middleware)
            self._compiled_middleware = chain
        if chain is None:
            return await router.dispatch(req, context)

        mcp_ctx = MCPContext.from_agent_context(
            context,
            core=cast("Any", self),
            lifespan_state=getattr(self, "_lifespan_state", None),
        )
        prior_method = mcp_ctx.metadata.get("mcp_method")
        prior_req_id = mcp_ctx.metadata.get("mcp_request_id")
        mcp_ctx.metadata["mcp_method"] = req.method
        mcp_ctx.metadata["mcp_request_id"] = None if req.is_notification else req.id

        params_dict = req.params if isinstance(req.params, dict) else {}
        target_token = _ACTIVE_MIDDLEWARE_TARGET.set((router, req.method))
        try:
            raw_result = await chain(mcp_ctx, params_dict)
        except JSONRPCException as exc:
            if req.is_notification:
                return None
            return {
                "jsonrpc": "2.0",
                "id": req.id if exc.request_id is None else exc.request_id,
                "error": exc.error.to_dict(),
            }
        except PermissionDeniedError as exc:
            if req.is_notification:
                return None
            reason = str(exc) or "Permission denied"
            err_data: dict[str, Any] = {"method": req.method, "reason": reason}
            if req.method == "tools/call" and isinstance(params_dict.get("name"), str):
                err_data["tool"] = params_dict["name"]
            return {
                "jsonrpc": "2.0",
                "id": req.id,
                "error": JSONRPCError(code=PERMISSION_DENIED, message=reason, data=err_data).to_dict(),
            }
        except (RateLimitExceededError, BudgetExceededError) as exc:
            if req.is_notification:
                return None
            reason = str(exc) or "Rate limit exceeded"
            rate_data: dict[str, Any] = {"method": req.method, "reason": reason}
            if req.method == "tools/call" and isinstance(params_dict.get("name"), str):
                rate_data["tool"] = params_dict["name"]
            return {
                "jsonrpc": "2.0",
                "id": req.id,
                "error": JSONRPCError(code=RATE_LIMITED, message=reason, data=rate_data).to_dict(),
            }
        except Exception as exc:
            logger.exception("MCP middleware or handler raised unhandled exception for method %s", req.method)
            if req.is_notification:
                return None
            return {
                "jsonrpc": "2.0",
                "id": req.id,
                "error": {
                    "code": INTERNAL_ERROR,
                    "message": "Internal error",
                    "data": {"error": type(exc).__name__},
                },
            }
        finally:
            _ACTIVE_MIDDLEWARE_TARGET.reset(target_token)
            if prior_method is None:
                mcp_ctx.metadata.pop("mcp_method", None)
            else:
                mcp_ctx.metadata["mcp_method"] = prior_method
            if prior_req_id is None:
                mcp_ctx.metadata.pop("mcp_request_id", None)
            else:
                mcp_ctx.metadata["mcp_request_id"] = prior_req_id

        if req.is_notification:
            return None
        return {"jsonrpc": "2.0", "id": req.id, "result": raw_result}

    def _inflight_request_key(self, req_id: str | int, context: AgentContext) -> _InflightRequestKey:
        raw_sid = context.metadata.get("mcp_session_id") or context.session_id
        session_id = raw_sid if isinstance(raw_sid, str) and raw_sid else None
        return (self.caller_owner(context), session_id, type(req_id), req_id)

    def _register_inflight_request(
        self,
        key: _InflightRequestKey,
        entry: tuple[CancelScope, AgentContext],
    ) -> None:
        with self._inflight_requests_lock:
            self._inflight_requests.setdefault(key, []).append(entry)

    def _unregister_inflight_request(
        self,
        key: _InflightRequestKey,
        entry: tuple[CancelScope, AgentContext],
    ) -> None:
        with self._inflight_requests_lock:
            entries = self._inflight_requests.get(key)
            if entries is None:
                return
            remaining = [item for item in entries if item is not entry]
            if remaining:
                self._inflight_requests[key] = remaining
            else:
                self._inflight_requests.pop(key, None)

    def _page_key(self, method: str, params: Any, context: AgentContext) -> Hashable | None:
        """Return the page-cache key of a stateless list request, or ``None`` to bypass the cache.

        The cache is bypassed when skills are protected by an authorizer, ``params`` carries a
        field other than ``cursor`` and ``_meta``, a catalog scope applies or rejects the
        request (the handler then reports the rejection), or an active binding
        projects ``tools/list`` entries. The key holds every input that shapes the page,
        including the registry, skill-catalog, and binding generations, so a page built across
        a catalog change is never served.
        """
        if self._has_protected_skills:
            return None
        fields: Mapping[str, Any] = params if isinstance(params, Mapping) else {}
        if any(name not in {"cursor", "_meta"} for name in fields):
            return None
        cursor = fields.get("cursor")
        if cursor is not None and not isinstance(cursor, str):
            return None
        try:
            if self._catalog_scopes(fields, context):
                return None
        except JSONRPCException:
            return None
        active = self._active_tool_bindings(context)
        if method == "tools/list" and any(item.project_tool is not None for item in active):
            return None
        capabilities = context.metadata.get("mcp_client_capabilities")
        audience = context.metadata.get("mcp_app_audience")
        return (
            method,
            context.metadata.get("mcp_protocol_version"),
            cursor,
            context.identity.is_authenticated or bool(capabilities),
            self._client_supports_ui(context),
            audience if audience in ("host", "model", "app") else "host",
            tuple(item.identifier for item in active),
            self.registry.generation,
            self.skill_catalog.generation if self.skill_catalog is not None else 0,
            self._binding_generation,
        )

    def _cached_page(self, method: str, params: Any, context: AgentContext) -> CatalogPage | None:
        """Return the stored page for a stateless list request, if one exists."""
        key = self._page_key(method, params, context)
        return self._pages.get(key) if key is not None else None

    async def _dispatch_decoded(
        self,
        parsed: Any,
        context: AgentContext,
        *,
        stateless: bool,
    ) -> bytes | None:
        if isinstance(parsed, list):
            if not parsed:
                return encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": None,
                        "error": {"code": INVALID_REQUEST, "message": "Invalid request: empty batch"},
                    }
                )
            batch_results: list[dict[str, Any] | None] = [None] * len(parsed)

            async def _process_entry(index: int, item: Any) -> None:
                try:
                    req = parse_request(item, require_object_params=True)
                except JSONRPCException as exc:
                    item_id = item.get("id") if isinstance(item, dict) else None
                    batch_results[index] = {
                        "jsonrpc": "2.0",
                        "id": item_id,
                        "error": exc.error.to_dict(),
                    }
                    return
                item_context = context.fork()
                token = bind_agent_context(item_context)
                try:
                    batch_results[index] = await self._dispatch_request(
                        req, item_context, stateless=stateless, in_batch=True
                    )
                finally:
                    reset_agent_context(token)

            async with TaskGroup() as tg:
                for idx, entry in enumerate(parsed):
                    tg.start_soon(_process_entry, idx, entry)

            valid_responses = [res for res in batch_results if res is not None]
            if not valid_responses:
                return None
            return encode_json_bytes(valid_responses)

        if isinstance(parsed, dict):
            try:
                req = parse_request(parsed, require_object_params=True)
            except JSONRPCException as exc:
                return encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": parsed.get("id"),
                        "error": exc.error.to_dict(),
                    }
                )
            resp = await self._dispatch_request(req, context, stateless=stateless, in_batch=False)
            if resp is None:
                return None
            return encode_json_bytes(resp)

        return encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": INVALID_REQUEST, "message": "Invalid request: expected object or array"},
            }
        )

    def _with_meta(
        self,
        method: str,
        payload: dict[str, Any],
        *,
        cacheable: bool = False,
        context: Any = None,
    ) -> dict[str, Any]:
        resolved = context if isinstance(context, AgentContext) else current_agent_context()
        existing = payload.get("_meta")
        meta = dict(existing) if type(existing) is dict or isinstance(existing, Mapping) else {}
        if resolved is not None and resolved.metadata.get("mcp_stateless_mode"):
            meta.setdefault(SERVER_INFO_META, {"name": self.config.server_name, "version": self.config.server_version})
            payload.setdefault("resultType", "complete")
            if method == "resources/read":
                payload.setdefault("ttlMs", 0)
                payload.setdefault("cacheScope", "private")
            elif cacheable:
                capabilities = resolved.metadata.get("mcp_client_capabilities", {})
                private = resolved.identity.is_authenticated or bool(capabilities) or self._has_protected_skills
                payload.setdefault("ttlMs", 0 if private else 60_000)
                payload.setdefault("cacheScope", "private" if private else "public")
        else:
            version = (
                str(resolved.metadata.get("mcp_protocol_version", MCP_PROTOCOL_VERSION))
                if resolved
                else MCP_PROTOCOL_VERSION
            )
            meta.setdefault(PROTOCOL_VERSION_META, version)
            meta.setdefault("resultType", method)
            if cacheable:
                private = self._has_protected_skills
                meta.setdefault("ttlMs", 0 if private else 60_000)
                meta.setdefault("cacheScope", "private" if private else "public")
        payload["_meta"] = meta
        return payload

    def _register_handlers(self) -> None:
        """Register all MCP protocol handlers on the JSON-RPC router."""
        self.router.register("initialize", self._handle_initialize)
        self.router.register("ping", self._handle_ping)
        self.router.register("logging/setLevel", self._handle_logging_set_level)
        self.router.register("notifications/initialized", self._handle_initialized_notif)
        self.router.register("notifications/cancelled", self._handle_cancelled_notif)
        self.router.register("server/discover", self._handle_discover)
        self.router.register("tools/list", self._handle_tools_list)
        self.router.register("tools/call", self._route_tools_call)
        self.router.register("resources/list", self._handle_resources_list)
        self.router.register("resources/read", self._handle_resources_read)
        self.router.register("resources/subscribe", self._handle_resources_subscribe)
        self.router.register("resources/unsubscribe", self._handle_resources_unsubscribe)
        self.router.register("resources/templates/list", self._handle_resources_templates_list)
        self.router.register("prompts/list", self._handle_prompts_list)
        self.router.register("prompts/get", self._handle_prompts_get)
        self.router.register("skills/list", self._handle_skills_list)
        self.router.register("skills/get", self._handle_skills_get)
        self.router.register("skills/read_file", self._handle_skills_read_file)
        self.router.register("resources/directory/read", self._handle_resources_directory_read)
        self.router.register("tasks/get", self._handle_tasks_get)
        self.router.register("tasks/result", self._handle_tasks_result)
        self.router.register("tasks/update", self._handle_tasks_update)
        self.router.register("tasks/cancel", self._handle_tasks_cancel)
        self.router.register("tasks/list", self._handle_tasks_list)
        self.router.register("completion/complete", self._handle_completion)

    async def _handle_initialize(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Negotiate a session MCP protocol revision and issue an owner-scoped session."""
        requested = params.get("protocolVersion") if params is not None else None
        explicit_header = context.metadata.get("mcp_explicit_protocol_version")
        if isinstance(requested, str) and requested in SESSION_PROTOCOL_VERSIONS:
            negotiated_version = requested
        elif isinstance(explicit_header, str) and explicit_header in SESSION_PROTOCOL_VERSIONS:
            negotiated_version = explicit_header
        else:
            negotiated_version = MCP_SESSION_PROTOCOL_VERSION

        raw_caps = params.get("capabilities") if params is not None else None
        client_caps = dict(raw_caps) if isinstance(raw_caps, Mapping) else {}
        raw_info = params.get("clientInfo") if params is not None else None
        client_info = dict(raw_info) if isinstance(raw_info, Mapping) else {}

        try:
            session = await self.session_store.create(
                owner_id=self.caller_owner(context),
                protocol_version=negotiated_version,
                client_capabilities=client_caps,
                client_info=client_info,
                log_level=self.config.default_log_level,
            )
        except SessionLimitExceededError as exc:
            context.metadata["mcp_http_status"] = 503
            raise JSONRPCException(JSONRPCError(code=SESSION_CAPACITY_EXHAUSTED, message=str(exc))) from exc

        self.stream_broker.open_topic(session.session_id, owner_id=session.owner_id)
        context.session_id = session.session_id
        context.metadata["mcp_created_session_id"] = session.session_id
        context.metadata["mcp_negotiated_protocol_version"] = session.protocol_version
        context.metadata["mcp_client_capabilities"] = dict(session.client_capabilities)
        context.metadata["mcp_client_info"] = dict(session.client_info)
        context.metadata["mcp_log_level"] = session.log_level

        result: dict[str, Any] = {
            "protocolVersion": negotiated_version,
            "capabilities": self._server_capabilities(protocol_version=negotiated_version),
            "serverInfo": {"name": self.config.server_name, "version": self.config.server_version},
        }
        if self.config.instructions:
            result["instructions"] = self.config.instructions
        return result

    async def _handle_ping(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Respond to session MCP ping liveness probes."""
        return {}

    async def _handle_logging_set_level(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Validate and persist a session minimum log severity level."""
        level_map: dict[str, MCPLogLevel] = {lvl: lvl for lvl in MCP_LOG_LEVELS}
        raw_level = params.get("level") if params is not None else None
        typed_level = level_map.get(raw_level) if isinstance(raw_level, str) else None
        if typed_level is None:
            raise JSONRPCException(
                JSONRPCError(
                    code=INVALID_PARAMS,
                    message=f"Invalid log level {raw_level!r}; expected one of {', '.join(MCP_LOG_LEVELS)}",
                )
            )
        context.metadata["mcp_log_level"] = typed_level
        session_id = context.metadata.get("mcp_session_id") or context.session_id
        if isinstance(session_id, str) and session_id:
            await self.session_store.update(
                session_id,
                self.caller_owner(context),
                log_level=typed_level,
            )
        return {}

    async def _handle_initialized_notif(self, params: dict[str, Any] | None, context: AgentContext) -> None:
        """Process notifications/initialized confirmation."""
        return

    async def _handle_cancelled_notif(self, params: dict[str, Any] | None, context: AgentContext) -> None:
        """Cancel active in-flight request scopes owned by the requesting caller and session."""
        if not isinstance(params, Mapping):
            return
        req_id = params.get("requestId")
        if not isinstance(req_id, (str, int)) or isinstance(req_id, bool):
            return
        raw_reason = params.get("reason")
        reason = raw_reason if isinstance(raw_reason, str) and raw_reason else "Request cancelled by client"
        key = self._inflight_request_key(req_id, context)
        with self._inflight_requests_lock:
            targets = list(self._inflight_requests.get(key, ()))
        for scope, target_ctx in targets:
            target_ctx.cancellation_token.cancel(reason)
            scope.cancel()

    def _client_supports_ui(self, context: AgentContext | None) -> bool:
        if context is None or self._apps_binding is None:
            return False
        version = str(context.metadata.get("mcp_protocol_version", MCP_SESSION_PROTOCOL_VERSION))
        return self._apps_binding.accepts(version, self._client_capabilities(context))

    def _active_tool_bindings(self, context: AgentContext | None) -> "tuple[ExtensionBinding, ...]":
        if context is None or not context.metadata.get("mcp_stateless_mode"):
            return ()
        return self._bindings.active_bindings(MCP_PROTOCOL_VERSION, self._client_capabilities(context))

    def _catalog_scopes(self, params: Any, context: AgentContext | None) -> "tuple[ExtensionCatalogScope, ...]":
        if context is None or not context.metadata.get("mcp_stateless_mode"):
            return ()
        capabilities = self._client_capabilities(context)
        fields = params if isinstance(params, Mapping) else {}
        return tuple(
            scope
            for binding in self._bindings.bindings
            if binding.catalog_scope is not None
            and MCP_PROTOCOL_VERSION in binding.protocol_versions
            and (scope := binding.catalog_scope(fields, context, binding.accepts(MCP_PROTOCOL_VERSION, capabilities)))
            is not None
        )

    async def _handle_discover(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Return server capability manifest and registered count summaries."""
        proto_version = str(context.metadata.get("mcp_protocol_version", MCP_PROTOCOL_VERSION))
        if context.metadata.get("mcp_stateless_mode"):
            payload: dict[str, Any] = {
                "supportedVersions": list(SUPPORTED_PROTOCOL_VERSIONS),
                "capabilities": self._server_capabilities(protocol_version=proto_version),
            }
            if self.config.instructions:
                payload["instructions"] = self.config.instructions
            return self._with_meta("server/discover", payload, cacheable=True, context=context)
        tools_list = self.registry.list_specs(exposure="mcp")
        resources_list = await self._combined_resources(context)
        prompts_list = self._combined_prompts_map()
        skills_list = await self._slug_skills(context)
        return self._with_meta(
            "server/discover",
            {
                "protocolVersion": proto_version,
                "serverInfo": {"name": self.config.server_name, "version": self.config.server_version},
                "instructions": self.config.instructions,
                "capabilities": self._server_capabilities(protocol_version=proto_version),
                "counts": {
                    "tools": len(tools_list) if self.config.tools_enabled else 0,
                    "resources": len(resources_list) if self.config.resources_enabled else 0,
                    "prompts": len(prompts_list) if self.config.prompts_enabled else 0,
                    "skills": len(skills_list) if self.config.skills_enabled else 0,
                },
            },
            cacheable=True,
            context=context,
        )
