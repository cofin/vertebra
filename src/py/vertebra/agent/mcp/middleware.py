"""Composable bidirectional MCP middleware pipeline and built-in limiting and caching middleware."""

import threading
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from typing import TYPE_CHECKING, Any, Final

from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.agent.mcp._core.base import CONFIRMATION_TOKEN_META_KEY
from vertebra.utils.serializers import encode_json_bytes, encode_json_sorted

if TYPE_CHECKING:
    from vertebra.agent.mcp.context import MCPContext

__all__ = (
    "MCPCallNext",
    "MCPMiddleware",
    "ResponseCachingMiddleware",
    "ResponseLimitingMiddleware",
)

type MCPCallNext = Callable[[MCPContext, dict[str, Any]], Awaitable[Any]]

_METHOD_HOOK_MAP: Final[dict[str, str]] = {
    "tools/call": "on_call_tool",
    "tools/list": "on_list_tools",
    "resources/read": "on_read_resource",
    "prompts/get": "on_get_prompt",
}


class MCPMiddleware:
    """Base class for bidirectional MCP middleware wrapping ``MCPCore`` dispatch.

    Subclasses may override ``on_message`` (invoked for every JSON-RPC method) and/or any of
    the method-specific hooks (``on_call_tool``, ``on_list_tools``, ``on_read_resource``,
    ``on_get_prompt``). Each hook receives ``(context, params, call_next)``.
    """

    async def __call__(
        self,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        """Dispatch ``on_message`` around the matching method-specific hook."""
        hook_name = _METHOD_HOOK_MAP.get(context.method or "")
        if hook_name is not None:
            hook = getattr(self, hook_name)

            async def _invoke_specific(ctx: "MCPContext", next_params: dict[str, Any]) -> Any:
                return await hook(ctx, next_params, call_next)

            return await self.on_message(context, params, _invoke_specific)
        return await self.on_message(context, params, call_next)

    async def on_message(
        self,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        """Intercept any incoming MCP JSON-RPC request or notification."""
        return await call_next(context, params)

    async def on_call_tool(
        self,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        """Intercept ``tools/call`` invocations."""
        return await call_next(context, params)

    async def on_list_tools(
        self,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        """Intercept ``tools/list`` discovery calls."""
        return await call_next(context, params)

    async def on_read_resource(
        self,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        """Intercept ``resources/read`` calls."""
        return await call_next(context, params)

    async def on_get_prompt(
        self,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        """Intercept ``prompts/get`` calls."""
        return await call_next(context, params)


class ResponseLimitingMiddleware(MCPMiddleware):
    """Truncate serialized MCP tool and resource responses that exceed ``max_bytes``."""

    def __init__(
        self,
        max_bytes: int = 1_048_576,
        *,
        truncation_suffix: str = "\n...[truncated]",
    ) -> None:
        self.max_bytes = require_positive_int(max_bytes, "ResponseLimitingMiddleware.max_bytes")
        self.truncation_suffix = truncation_suffix

    async def on_call_tool(
        self,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        """Limit ``tools/call`` serialized response payloads to ``max_bytes``."""
        result = await call_next(context, params)
        if not isinstance(result, Mapping) or result.get("resultType") == "input_required":
            return result
        if len(encode_json_bytes(result)) <= self.max_bytes:
            return result
        return self._truncate_tool_result(result)

    async def on_read_resource(
        self,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        """Limit ``resources/read`` serialized response payloads to ``max_bytes``."""
        result = await call_next(context, params)
        if not isinstance(result, Mapping) or result.get("resultType") == "input_required":
            return result
        if len(encode_json_bytes(result)) <= self.max_bytes:
            return result
        return self._truncate_resource_result(result)

    def _truncate_tool_result(self, result: Mapping[str, Any]) -> dict[str, Any]:
        trimmed = dict(result)
        trimmed.pop("structuredContent", None)
        if len(encode_json_bytes(trimmed)) <= self.max_bytes:
            return trimmed

        raw_content = trimmed.get("content")
        blocks = list(raw_content) if isinstance(raw_content, list) else []
        is_error = bool(trimmed.get("isError", False))

        collected_text = [
            block["text"] for block in blocks if isinstance(block, Mapping) and isinstance(block.get("text"), str)
        ]
        combined_text = "\n".join(collected_text) if collected_text else encode_json_bytes(blocks).decode("utf-8")

        base: dict[str, Any] = {"content": [{"type": "text", "text": ""}], "isError": is_error}
        if "_meta" in trimmed and len(encode_json_bytes({**base, "_meta": trimmed["_meta"]})) < self.max_bytes:
            base["_meta"] = trimmed["_meta"]

        def _build(candidate_text: str) -> dict[str, Any]:
            out = dict(base)
            out["content"] = [{"type": "text", "text": candidate_text}]
            return out

        return _fit_text_into_budget(combined_text, self.truncation_suffix, self.max_bytes, _build)

    def _truncate_resource_result(self, result: Mapping[str, Any]) -> dict[str, Any]:
        trimmed = dict(result)
        raw_contents = trimmed.get("contents")
        items = (
            [dict(entry) for entry in raw_contents if isinstance(entry, Mapping)]
            if isinstance(raw_contents, list)
            else []
        )
        if not items:
            return trimmed

        first = dict(items[0])
        uri = str(first.get("uri", ""))
        mime_type = str(first.get("mimeType", "text/plain"))
        raw_text = first.get("text")
        source_text = raw_text if isinstance(raw_text, str) else ""

        base: dict[str, Any] = {"contents": [{"uri": uri, "mimeType": mime_type, "text": ""}]}
        if "_meta" in trimmed and len(encode_json_bytes({**base, "_meta": trimmed["_meta"]})) < self.max_bytes:
            base["_meta"] = trimmed["_meta"]

        def _build(candidate_text: str) -> dict[str, Any]:
            out = dict(base)
            out["contents"] = [{"uri": uri, "mimeType": mime_type, "text": candidate_text}]
            return out

        return _fit_text_into_budget(source_text, self.truncation_suffix, self.max_bytes, _build)


class ResponseCachingMiddleware(MCPMiddleware):
    """Caller- and tenant-scoped TTL cache for MCP responses."""

    def __init__(
        self,
        ttl_seconds: float = 60.0,
        *,
        max_entries: int = 1024,
        cache_tools: bool = True,
        cache_list_tools: bool = True,
        cache_resources: bool = True,
        cache_prompts: bool = True,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.ttl_seconds = require_positive_finite(ttl_seconds, "ResponseCachingMiddleware.ttl_seconds")
        self.max_entries = require_positive_int(max_entries, "ResponseCachingMiddleware.max_entries")
        self.cache_tools = cache_tools
        self.cache_list_tools = cache_list_tools
        self.cache_resources = cache_resources
        self.cache_prompts = cache_prompts
        self._clock = clock
        self._lock = threading.Lock()
        self._entries: OrderedDict[bytes, tuple[float, Any]] = OrderedDict()

    def clear(self) -> None:
        """Evict all cached responses."""
        with self._lock:
            self._entries.clear()

    async def on_call_tool(
        self,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        """Cache successful ``tools/call`` responses scoped by caller identity."""
        if not self.cache_tools:
            return await call_next(context, params)
        return await self._cached_dispatch("tools/call", context, params, call_next)

    async def on_list_tools(
        self,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        """Cache ``tools/list`` responses scoped by caller identity and protocol metadata."""
        if not self.cache_list_tools:
            return await call_next(context, params)
        return await self._cached_dispatch("tools/list", context, params, call_next)

    async def on_read_resource(
        self,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        """Cache ``resources/read`` responses scoped by caller identity."""
        if not self.cache_resources:
            return await call_next(context, params)
        return await self._cached_dispatch("resources/read", context, params, call_next)

    async def on_get_prompt(
        self,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        """Cache ``prompts/get`` responses scoped by caller identity."""
        if not self.cache_prompts:
            return await call_next(context, params)
        return await self._cached_dispatch("prompts/get", context, params, call_next)

    async def _cached_dispatch(
        self,
        method: str,
        context: "MCPContext",
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        if not _is_cacheable_request(params):
            return await call_next(context, params)
        cache_key = self._build_cache_key(method, context, params)
        now = self._clock()
        with self._lock:
            stored = self._entries.get(cache_key)
            if stored is not None:
                expires_at, value = stored
                if expires_at > now:
                    self._entries.move_to_end(cache_key)
                    return _clone_json(value)
                self._entries.pop(cache_key, None)

        result = await call_next(context, params)
        if _is_cacheable_result(result):
            expires_at = self._clock() + self.ttl_seconds
            snapshot = _clone_json(result)
            with self._lock:
                self._entries[cache_key] = (expires_at, snapshot)
                self._entries.move_to_end(cache_key)
                while len(self._entries) > self.max_entries:
                    self._entries.popitem(last=False)
        return result

    @staticmethod
    def _build_cache_key(method: str, context: "MCPContext", params: Mapping[str, Any]) -> bytes:
        identity = context.identity
        owner_scope: tuple[Any, ...] = (
            identity.is_authenticated,
            identity.tenant_id,
            identity.owner_key(),
            identity.roles,
            identity.scopes,
            identity.auth_scheme,
            None if identity.is_authenticated else context.session_id,
            context.metadata.get("mcp_protocol_version"),
            bool(context.metadata.get("mcp_stateless_mode")),
            context.metadata.get("mcp_app_audience"),
        )
        semantic_params = {
            key: value for key, value in params.items() if key not in ("_meta", "requestState", "inputResponses")
        }
        return encode_json_sorted({"owner": list(owner_scope), "method": method, "params": semantic_params})


def _clone_json(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _clone_json(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_clone_json(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_clone_json(item) for item in value)
    return value


def _is_cacheable_request(params: Mapping[str, Any]) -> bool:
    if "requestState" in params or "inputResponses" in params:
        return False
    meta = params.get("_meta")
    return not (isinstance(meta, Mapping) and CONFIRMATION_TOKEN_META_KEY in meta)


def _is_cacheable_result(result: Any) -> bool:
    if not isinstance(result, Mapping):
        return False
    if result.get("isError"):
        return False
    return result.get("resultType") != "input_required"


def _fit_text_into_budget(
    source_text: str,
    suffix: str,
    max_bytes: int,
    builder: Callable[[str], dict[str, Any]],
) -> dict[str, Any]:
    empty_payload = builder("")
    if len(encode_json_bytes(empty_payload)) >= max_bytes:
        return empty_payload
    suffix_only = builder(suffix)
    if len(encode_json_bytes(suffix_only)) > max_bytes:
        lo, hi = 0, len(suffix)
        best = ""
        while lo <= hi:
            mid = (lo + hi) // 2
            candidate = suffix[:mid]
            if len(encode_json_bytes(builder(candidate))) <= max_bytes:
                best = candidate
                lo = mid + 1
            else:
                hi = mid - 1
        return builder(best)

    lo, hi = 0, len(source_text)
    best_text = suffix
    while lo <= hi:
        mid = (lo + hi) // 2
        candidate = source_text[:mid] + suffix
        if len(encode_json_bytes(builder(candidate))) <= max_bytes:
            best_text = candidate
            lo = mid + 1
        else:
            hi = mid - 1
    return builder(best_text)
