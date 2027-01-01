"""Caller-scoped continuation grants for MCP multi-round-trip requests."""

import copy
import dataclasses
import functools
import hashlib
import hmac
import inspect
import math
import secrets
import time
import types
from collections.abc import Callable, Mapping
from datetime import date, datetime
from threading import Lock
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    ClassVar,
    Final,
    Literal,
    Protocol,
    TypeGuard,
    Union,
    get_args,
    get_origin,
    runtime_checkable,
)
from urllib.parse import urlsplit

import msgspec

from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext, current_agent_context
from vertebra.agent.core.cursor import encode_b64url
from vertebra.agent.core.jsonrpc import INTERNAL_ERROR, INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.cache.keys import resolve_relative_key_prefix
from vertebra.utils.concurrency import run_sync
from vertebra.utils.serializers import decode_json, encode_json_bytes, schema_components
from vertebra.utils.type_guards import is_msgspec_struct_type

if TYPE_CHECKING:
    from vertebra.cache import AsyncCacheStore, SyncCacheStore

__all__ = (
    "CONFIRMED_ACTION_CONTEXT_KEY",
    "CONTINUATION_CONTEXT_KEY",
    "AsyncMCPContinuationStore",
    "CacheMRTRStore",
    "Elicit",
    "ElicitParameter",
    "MCPContinuationRecord",
    "MCPInputRequest",
    "MCPInputRequired",
    "MCPInputRequiredError",
    "MCPStepContinuation",
    "MRTRManager",
    "RedisMRTRStore",
    "SyncMCPContinuationStore",
    "build_elicit_request",
    "confirm_tool_call",
    "extract_elicit_parameters",
    "extract_elicit_value",
    "normalize_elicit_schema",
)

CONTINUATION_CONTEXT_KEY: Final = "mcp.continuation"
CONFIRMED_ACTION_CONTEXT_KEY: Final = "mcp.confirmed_action"


class MCPInputRequiredError(Exception):
    """Control-flow exception suspending an async MCP handler for MRTR continuation."""

    def __init__(self, input_required: "MCPInputRequired") -> None:
        super().__init__("MCP input required")
        self.input_required = input_required


class Elicit(msgspec.Struct, frozen=True):
    """Declarative metadata marker requesting MCP elicitation when a tool argument is omitted."""

    _is_mcp_elicit_marker: ClassVar[bool] = True

    message: str
    """Prompt message presented to the user when eliciting the argument."""
    schema: dict[str, Any] | None = None
    """Optional JSON Schema describing the field or object ``requestedSchema``."""
    mode: Literal["form", "url"] = "form"
    """Elicitation mode: ``"form"`` for structured fields or ``"url"`` for browser flows."""
    url: str | None = None
    """Absolute HTTP(S) URL required when ``mode == "url"``."""
    elicitation_id: str | None = None
    """Optional correlation identifier attached to URL elicitation requests."""

    def __post_init__(self) -> None:
        if not self.message.strip():
            raise ValueError("Elicit requires a non-empty message")
        if self.mode not in ("form", "url"):
            raise ValueError("Elicit mode must be 'form' or 'url'")
        if self.mode == "url":
            if not _valid_url(self.url):
                raise ValueError("URL elicitation requires an absolute HTTP(S) url")
        elif self.url is not None:
            raise ValueError("Form elicitation cannot specify a url")


class ElicitParameter(msgspec.Struct, frozen=True, kw_only=True):
    """Compiled declarative ``Elicit`` binding for one callable parameter."""

    name: str
    annotation: Any
    elicit: Elicit
    has_default: bool = False
    allows_none: bool = False
    requested_schema: dict[str, Any] | None = None
    unwrap_field: str | None = None


class MCPInputRequest(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """One MCP server-to-client request carried in a continuation result."""

    method: Literal["elicitation/create", "roots/list", "sampling/createMessage"]
    """Server-to-client MCP request method name."""
    params: dict[str, Any] | None = None
    """Optional JSON-RPC parameter mapping for the input request."""


class MCPInputRequired(msgspec.Struct, frozen=True, kw_only=True):
    """Describe a follow-up round returned by an MCP action."""

    input_requests: dict[str, MCPInputRequest] = msgspec.field(default_factory=dict)
    """Named map of server-to-client input requests awaiting client fulfillment."""
    state: dict[str, Any] | None = None
    """Optional server-owned continuation state restored on redemption."""
    received_responses: dict[str, dict[str, Any]] = msgspec.field(default_factory=dict)
    """Validated client responses already collected across earlier rounds."""


class MCPStepContinuation(msgspec.Struct, frozen=True, kw_only=True):
    """Validated application state and input available for a resumed action."""

    input_responses: dict[str, dict[str, Any]]
    """Validated map of client responses keyed by input request name."""
    state: dict[str, Any] | None = None
    """Optional server-owned continuation state attached when the round was issued."""


class MCPContinuationRecord(msgspec.Struct, frozen=True, kw_only=True):
    """Store a grant and its deadline independently of the retry's JSON-RPC ID."""

    digest: bytes
    """SHA-256 binding digest over caller identity, method, and semantic parameters."""
    expires_at: float
    """Absolute Unix timestamp in seconds when this continuation expires."""
    input_required: MCPInputRequired
    """Issued follow-up descriptor preserved for redemption validation."""


class SyncMCPContinuationStore(Protocol):
    """Support bounded storage and atomic one-time consumption."""

    def save(self, identifier: str, record: MCPContinuationRecord, now: float) -> bool:
        """Insert a grant if capacity is available."""
        ...

    def get(self, identifier: str) -> MCPContinuationRecord | None:
        """Inspect a grant before validating input responses."""
        ...

    def take(self, identifier: str, now: float) -> bool:
        """Remove a non-expired grant exactly once."""
        ...


@runtime_checkable
class AsyncMCPContinuationStore(Protocol):
    """Async continuation store supporting atomic issue and one-time consumption."""

    async def issue(self, identifier: str, record: MCPContinuationRecord, ttl_seconds: float) -> bool:
        """Insert a grant if absent and capacity permits, returning True on success."""
        ...

    async def consume(self, identifier: str) -> MCPContinuationRecord | None:
        """Atomically remove and return a non-expired grant, or None."""
        ...


class RedisMRTRStore:
    """Async shared MRTR continuation store backed by Redis or Valkey."""

    _GETDEL_LUA: ClassVar[str] = (
        "local v = redis.call('GET', KEYS[1]); if v then redis.call('DEL', KEYS[1]) end; return v"
    )

    def __init__(
        self,
        client: Any,
        *,
        key_prefix: str = "vtb:mcp:mrtr:",
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._client = client
        self._key_prefix = key_prefix
        self._clock = clock

    async def issue(self, identifier: str, record: MCPContinuationRecord, ttl_seconds: float) -> bool:
        """Atomically insert an expiring continuation record via ``SET key val EX ttl NX``."""
        ttl = max(1, math.ceil(ttl_seconds))
        key = f"{self._key_prefix}{identifier}"
        payload = encode_json_bytes(record)
        inserted = await maybe_await(self._client.set(key, payload, ex=ttl, nx=True))
        return bool(inserted)

    async def peek(self, identifier: str) -> MCPContinuationRecord | None:
        """Inspect an unexpired continuation record without consuming it."""
        get_fn = getattr(self._client, "get", None)
        if not callable(get_fn):
            raise NotImplementedError
        key = f"{self._key_prefix}{identifier}"
        raw: Any = await maybe_await(get_fn(key))
        if raw is None:
            return None
        record = decode_json(raw if isinstance(raw, (bytes, str)) else bytes(raw), type=MCPContinuationRecord)
        return record if record.expires_at > self._clock() else None

    async def consume(self, identifier: str) -> MCPContinuationRecord | None:
        """Atomically fetch and delete a continuation record via ``GETDEL`` or Lua fallback."""
        key = f"{self._key_prefix}{identifier}"
        raw = await self._atomic_getdel(key)
        if raw is None:
            return None
        record = decode_json(raw if isinstance(raw, (bytes, str)) else bytes(raw), type=MCPContinuationRecord)
        return record if record.expires_at > self._clock() else None

    async def _atomic_getdel(self, key: str) -> Any:
        getdel_fn = getattr(self._client, "getdel", None)
        if callable(getdel_fn):
            try:
                return await maybe_await(getdel_fn(key))
            except Exception as exc:
                eval_fn = getattr(self._client, "eval", None)
                if callable(eval_fn) and _is_missing_getdel_error(exc):
                    return await maybe_await(eval_fn(self._GETDEL_LUA, 1, key))
                raise
        eval_fn = getattr(self._client, "eval", None)
        if callable(eval_fn):
            return await maybe_await(eval_fn(self._GETDEL_LUA, 1, key))
        msg = "RedisMRTRStore client must implement 'getdel' or 'eval'"
        raise TypeError(msg)


class CacheMRTRStore:
    """Async MRTR continuation store backed by ``SyncCacheStore`` or ``AsyncCacheStore``."""

    def __init__(
        self,
        store: "SyncCacheStore | AsyncCacheStore",
        *,
        key_prefix: str = "vtb:mcp:mrtr:",
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._store = store
        self._relative_prefix = resolve_relative_key_prefix(self._store, key_prefix, owns_store=False)
        self._clock = clock

    async def issue(self, identifier: str, record: MCPContinuationRecord, ttl_seconds: float) -> bool:
        """Insert a continuation record only if absent with the requested TTL."""
        record_key = f"{self._relative_prefix}{identifier}"
        payload = encode_json_bytes(record)
        return bool(await self._call_store("add", record_key, payload, ttl=ttl_seconds))

    async def peek(self, identifier: str) -> MCPContinuationRecord | None:
        """Inspect an unexpired continuation record without consuming it."""
        record_key = f"{self._relative_prefix}{identifier}"
        raw = await self._call_store("get", record_key)
        if raw is None:
            return None
        record = decode_json(raw, type=MCPContinuationRecord)
        if record.expires_at <= self._clock():
            return None
        if await self._call_store("get", f"{record_key}:consumed") is not None:
            return None
        return record

    async def consume(self, identifier: str) -> MCPContinuationRecord | None:
        """Atomically remove and return an unexpired continuation record, or None."""
        record_key = f"{self._relative_prefix}{identifier}"
        raw = await self._call_store("get", record_key)
        if raw is None:
            return None
        record = decode_json(raw, type=MCPContinuationRecord)
        remaining = record.expires_at - self._clock()
        if remaining <= 0:
            return None
        claimed = bool(
            await self._call_store(
                "add",
                f"{record_key}:consumed",
                b"1",
                ttl=max(1.0, remaining),
            )
        )
        if not claimed:
            return None
        await self._call_store("delete", record_key)
        return record

    async def _call_store(self, method_name: str, *args: Any, **kwargs: Any) -> Any:
        fn = getattr(self._store, method_name)
        if not inspect.iscoroutinefunction(fn) and getattr(self._store, "scheme", None) not in ("memory", "shm", None):
            return await run_sync(functools.partial(fn, *args, **kwargs))
        return await maybe_await(fn(*args, **kwargs))


def normalize_elicit_schema(
    schema: Mapping[str, Any] | Any | None,
    *,
    field_name: str = "value",
    required: bool = True,
) -> tuple[dict[str, Any], str | None]:
    """Normalize a JSON Schema dict, ``msgspec.Struct``, dataclass, or primitive type for form elicitation.

    Returns:
        A tuple ``(requested_schema, unwrap_field)`` where ``requested_schema`` is an object JSON Schema
        suitable for ``elicitation/create`` and ``unwrap_field`` names the single wrapped property to extract
        from ``content`` (or ``None`` when the full ``content`` mapping should be passed).
    """
    if schema is None:
        return {"type": "object", "properties": {}}, None

    if isinstance(schema, Mapping):
        if schema.get("type") == "object" and isinstance(schema.get("properties"), Mapping):
            props = dict(schema["properties"])
            obj_schema = dict(schema)
            obj_schema["properties"] = props
            return obj_schema, None
        wrapped: dict[str, Any] = {
            "type": "object",
            "properties": {field_name: dict(schema)},
        }
        if required:
            wrapped["required"] = [field_name]
        return wrapped, field_name

    inner, allows_none = _unwrap_optional(schema)
    eff_required = required and not allows_none
    if inner is Any or inner is inspect.Parameter.empty:
        wrapped_any: dict[str, Any] = {
            "type": "object",
            "properties": {field_name: {"type": "string"}},
        }
        if eff_required:
            wrapped_any["required"] = [field_name]
        return wrapped_any, field_name

    if is_msgspec_struct_type(inner) or (isinstance(inner, type) and dataclasses.is_dataclass(inner)):
        try:
            (root_schema,), defs = schema_components((inner,))
        except (TypeError, ValueError, AttributeError, msgspec.EncodeError):
            return {"type": "object", "properties": {}}, None
        resolved_obj = _deref_schema(root_schema, defs)
        if resolved_obj.get("type") == "object" and isinstance(resolved_obj.get("properties"), Mapping):
            return resolved_obj, None
        return {"type": "object", "properties": {}}, None

    origin = get_origin(inner)
    if inner is dict or origin in (dict, Mapping):
        return {"type": "object", "properties": {}}, None

    try:
        (field_root,), defs = schema_components((inner,))
        field_schema = _deref_schema(field_root, defs)
    except (TypeError, ValueError, AttributeError, msgspec.EncodeError):
        field_schema = {"type": "string"}
    wrapped_prim: dict[str, Any] = {
        "type": "object",
        "properties": {field_name: field_schema},
    }
    if eff_required:
        wrapped_prim["required"] = [field_name]
    return wrapped_prim, field_name


def extract_elicit_parameters(
    fn: Callable[..., Any],
    hints: Mapping[str, Any] | None = None,
) -> tuple[ElicitParameter, ...]:
    """Extract declarative ``Annotated[T, Elicit(...)]`` parameter metadata from ``fn``."""
    sig = inspect.signature(fn)
    resolved_hints = hints if hints is not None else {}
    extracted: list[ElicitParameter] = []
    for param_name, param in sig.parameters.items():
        if param_name in ("self", "cls"):
            continue
        if param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            continue
        ann = resolved_hints.get(param_name, param.annotation)
        if get_origin(ann) is not Annotated:
            continue
        ann_args = get_args(ann)
        marker = next((item for item in ann_args[1:] if isinstance(item, Elicit)), None)
        if marker is None:
            continue
        base_type = ann_args[0]
        _, allows_none = _unwrap_optional(base_type)
        has_default = param.default is not inspect.Parameter.empty
        requested_schema: dict[str, Any] | None = None
        unwrap_field: str | None = None
        if marker.mode == "form":
            schema_source = marker.schema if marker.schema is not None else base_type
            requested_schema, unwrap_field = normalize_elicit_schema(
                schema_source,
                field_name=param_name,
                required=not has_default and not allows_none,
            )
            if (
                unwrap_field is None
                and isinstance(requested_schema.get("properties"), Mapping)
                and list(requested_schema["properties"]) == [param_name]
                and not _expects_mapping_or_struct(base_type)
            ):
                unwrap_field = param_name
        extracted.append(
            ElicitParameter(
                name=param_name,
                annotation=base_type,
                elicit=marker,
                has_default=has_default,
                allows_none=allows_none,
                requested_schema=requested_schema,
                unwrap_field=unwrap_field,
            )
        )
    return tuple(extracted)


def build_elicit_request(param: ElicitParameter) -> MCPInputRequest:
    """Build the ``elicitation/create`` ``MCPInputRequest`` for a declarative ``ElicitParameter``."""
    marker = param.elicit
    if marker.mode == "url":
        params: dict[str, Any] = {
            "mode": "url",
            "message": marker.message,
            "url": marker.url,
        }
        if marker.elicitation_id is not None:
            params["elicitationId"] = marker.elicitation_id
        return MCPInputRequest(method="elicitation/create", params=params)
    return MCPInputRequest(
        method="elicitation/create",
        params={
            "mode": "form",
            "message": marker.message,
            "requestedSchema": dict(param.requested_schema or {"type": "object", "properties": {}}),
        },
    )


def extract_elicit_value(param: ElicitParameter, response: Mapping[str, Any]) -> tuple[bool, Any]:
    """Decode a validated elicitation response into a bound argument value for ``param``.

    Returns:
        A ``(should_bind, value)`` pair. When ``should_bind`` is False, the parameter's
        default value should be left unbound.

    Raises:
        JSONRPCException: When the user declined or cancelled a required elicited parameter.
    """
    action = str(response.get("action") or "decline")
    if param.elicit.mode == "url":
        if action != "accept":
            if param.has_default:
                return False, None
            if param.allows_none:
                return True, None
            if _expects_mapping_or_any(param.annotation):
                return True, dict(response)
            raise JSONRPCException(
                JSONRPCError(
                    code=INVALID_PARAMS,
                    message=f"Elicitation for argument '{param.name}' was {action}",
                    data={"argument": param.name, "action": action},
                )
            )
        inner, _ = _unwrap_optional(param.annotation)
        if inner is bool:
            return True, True
        if inner is str:
            return True, action
        return True, dict(response)

    if action != "accept":
        if param.has_default:
            return False, None
        if param.allows_none:
            return True, None
        raise JSONRPCException(
            JSONRPCError(
                code=INVALID_PARAMS,
                message=f"Elicitation for argument '{param.name}' was {action}",
                data={"argument": param.name, "action": action},
            )
        )

    content = response.get("content")
    content_map = dict(content) if isinstance(content, Mapping) else {}
    if param.unwrap_field is not None:
        if param.unwrap_field in content_map:
            return True, content_map[param.unwrap_field]
        if param.has_default:
            return False, None
        if param.allows_none:
            return True, None
    return True, content_map


def confirm_tool_call(message: str, *, confirmation_id: str) -> MCPInputRequired | None:
    """Request explicit client approval for one action before performing its side effects.

    Returns ``None`` when the active ``AgentContext`` already carries an approved confirmation
    matching ``confirmation_id``, otherwise returns an ``MCPInputRequired`` elicitation round.
    """
    if not confirmation_id.strip():
        msg = "confirmation_id must be a non-empty string"
        raise ValueError(msg)
    ctx = current_agent_context()
    if ctx is None:
        msg = "No active AgentContext is bound for confirm_tool_call()"
        raise RuntimeError(msg)
    confirmed_action = ctx.metadata.get(CONFIRMED_ACTION_CONTEXT_KEY)
    if confirmed_action == confirmation_id:
        return None
    if confirmed_action is not None:
        raise _invalid("Confirmed action does not match requested confirmation_id")
    caps = ctx.metadata.get("mcp_client_capabilities")
    elicitation = caps.get("elicitation") if isinstance(caps, Mapping) else None
    if not isinstance(elicitation, Mapping) or (elicitation and not isinstance(elicitation.get("form"), Mapping)):
        raise JSONRPCException(
            JSONRPCError(
                code=-32021,
                message="Tool confirmation requires elicitation",
                data={"requiredCapabilities": {"elicitation": {"form": {}}}},
            )
        )
    return MCPInputRequired(
        input_requests={
            CONFIRMATION_INPUT_KEY: MCPInputRequest(
                method="elicitation/create",
                params={
                    "mode": "form",
                    "message": message,
                    "requestedSchema": {
                        "type": "object",
                        "properties": {
                            "confirm": {
                                "type": "boolean",
                                "title": "Confirm execution",
                                "description": message,
                            }
                        },
                        "required": ["confirm"],
                    },
                },
            )
        },
        state={CONFIRMATION_STATE_KEY: {"confirmation_id": confirmation_id}},
    )


def check_request(request: MCPInputRequest, capabilities: Mapping[str, Any]) -> None:
    """Validate an MCP server-to-client input request against declared client capabilities."""
    capability = _CAPABILITIES.get(request.method)
    if capability is None:
        raise _invalid("Unsupported MCP input request")
    support = capabilities.get(capability)
    if not isinstance(support, Mapping):
        raise _missing_capability(capability)
    if request.method == "roots/list":
        return

    params = request.params or {}
    if request.method == "sampling/createMessage":
        if not isinstance(params.get("messages"), list) or not params["messages"]:
            raise _invalid("MCP sampling requires a message sequence")
        if type(params.get("maxTokens")) is not int or params["maxTokens"] < 1:
            raise _invalid("MCP sampling requires a positive maxTokens")
        if ("tools" in params or "toolChoice" in params) and "tools" not in support:
            raise _missing_capability("sampling", {"tools": {}})
        return

    mode = params.get("mode", "form")
    if mode not in ("form", "url") or not isinstance(params.get("message"), str):
        raise _invalid("Invalid MCP elicitation request")
    if mode not in support and (mode != "form" or support):
        raise _missing_capability("elicitation", {mode: {}})
    if mode == "url":
        if not _valid_url(params.get("url")):
            raise _invalid("MCP URL elicitation requires an absolute HTTP URL")
        return
    schema = params.get("requestedSchema")
    if not isinstance(schema, dict) or schema.get("type") != "object" or not isinstance(schema.get("properties"), dict):
        raise _invalid("MCP form elicitation requires an object schema")


def check_response(request: MCPInputRequest, value: Any) -> dict[str, Any]:
    """Validate and normalize a client response to an MCP input request."""
    if not isinstance(value, dict):
        raise _invalid("MCP input response must be an object")
    params = request.params or {}
    match request.method:
        case "elicitation/create":
            action = value.get("action")
            if action not in ("accept", "decline", "cancel"):
                raise _invalid("MCP invalid elicitation response")
            if action != "accept" or params.get("mode", "form") == "url":
                return {"action": action}
            schema = params["requestedSchema"]
            content = value.get("content", {})
            if not isinstance(content, dict) or not all(key in content for key in schema.get("required", ())):
                raise _invalid("MCP invalid elicitation response")
            fields = schema["properties"]
            accepted = {key: item for key, item in content.items() if key in fields}
            if any(
                not isinstance(fields[key], Mapping) or not _form_value(item, fields[key])
                for key, item in accepted.items()
            ):
                raise _invalid("MCP invalid elicitation response")
            return {"action": action, "content": accepted}
        case "roots/list":
            roots = value.get("roots")
            if not isinstance(roots, list) or any(
                not isinstance(root, dict) or not _valid_url(root.get("uri"), ("file",)) for root in roots
            ):
                raise _invalid("MCP invalid roots response")
        case "sampling/createMessage":
            blocks = value.get("content")
            blocks = blocks if isinstance(blocks, list) else [blocks]
            if (
                value.get("role") not in ("user", "assistant")
                or not isinstance(value.get("model"), str)
                or not value["model"]
                or not blocks
                or any(not isinstance(block, dict) or not isinstance(block.get("type"), str) for block in blocks)
            ):
                raise _invalid("MCP invalid sampling response")
    return value


class MRTRManager:
    """Issue signed opaque continuation references and consume valid retries once."""

    def __init__(
        self,
        *,
        signing_key: bytes | None = None,
        store: SyncMCPContinuationStore | AsyncMCPContinuationStore | None = None,
        namespace: str = "",
        ttl_seconds: float = 300,
        capacity: int = 4096,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if ttl_seconds <= 0 or capacity < 1:
            raise ValueError("MCP continuation TTL and capacity must be positive")
        if signing_key is not None and len(signing_key) < 32:
            raise ValueError("MCP continuation signing key must contain at least 32 bytes")
        if store is not None and signing_key is None:
            raise ValueError("A shared MCP continuation store requires a configured signing key")
        self._key = signing_key if signing_key is not None else secrets.token_bytes(32)
        self._namespace = namespace
        self._key_prefix = f"{hashlib.sha256(namespace.encode('utf-8')).hexdigest()[:32]}:" if namespace else ""
        self._sync_store: SyncMCPContinuationStore | None
        self._async_store: AsyncMCPContinuationStore | None
        if store is None:
            self._sync_store = _MemoryStore(capacity)
            self._async_store = None
        elif _is_sync_continuation_store(store):
            self._sync_store = store
            self._async_store = store if isinstance(store, AsyncMCPContinuationStore) else None
        elif isinstance(store, AsyncMCPContinuationStore):
            self._sync_store = None
            self._async_store = store
        else:
            msg = "store must implement SyncMCPContinuationStore or AsyncMCPContinuationStore"
            raise TypeError(msg)
        self._clock = clock
        self._ttl_seconds = ttl_seconds

    def issue(
        self,
        method: str,
        params: Mapping[str, Any],
        context: AgentContext,
        capabilities: Mapping[str, Any],
        requested: MCPInputRequired,
    ) -> dict[str, Any]:
        """Issue a bounded grant synchronously for a permitted operation and its current inputs."""
        if self._sync_store is None:
            msg = "Async MCP continuation store requires aissue() instead of sync issue()"
            raise TypeError(msg)
        identifier, record, now = self._prepare_issue(method, params, context, capabilities, requested)
        if not self._sync_store.save(self._storage_key(identifier), record, now):
            raise JSONRPCException(JSONRPCError(code=INTERNAL_ERROR, message="MCP continuation capacity exhausted"))
        return self._format_issued(identifier, requested)

    async def aissue(
        self,
        method: str,
        params: Mapping[str, Any],
        context: AgentContext,
        capabilities: Mapping[str, Any],
        requested: MCPInputRequired,
    ) -> dict[str, Any]:
        """Issue a bounded grant asynchronously for either sync or async continuation stores."""
        identifier, record, now = self._prepare_issue(method, params, context, capabilities, requested)
        storage_key = self._storage_key(identifier)
        if self._async_store is not None:
            saved = await self._async_store.issue(storage_key, record, self._ttl_seconds)
        elif self._sync_store is not None:
            saved = self._sync_store.save(storage_key, record, now)
        else:
            msg = "MRTRManager has neither an async nor sync continuation store configured"
            raise RuntimeError(msg)
        if not saved:
            raise JSONRPCException(JSONRPCError(code=INTERNAL_ERROR, message="MCP continuation capacity exhausted"))
        return self._format_issued(identifier, requested)

    def consume(
        self,
        method: str,
        params: Mapping[str, Any],
        context: AgentContext,
        capabilities: Mapping[str, Any],
    ) -> MCPStepContinuation | MCPInputRequired | None:
        """Validate and redeem a retry synchronously, or ask for the remaining inputs."""
        if self._sync_store is None:
            msg = "Async MCP continuation store requires aconsume() instead of sync consume()"
            raise TypeError(msg)
        identifier = self._parse_consume_identifier(method, params)
        if identifier is None:
            return None
        invalid_state = "MCP requestState is invalid, expired, or already used"
        storage_key = self._storage_key(identifier)
        record = self._sync_store.get(storage_key)
        if (
            record is None
            or record.expires_at <= self._clock()
            or not hmac.compare_digest(record.digest, _request_digest(method, params, context))
        ):
            raise _invalid(invalid_state)
        outcome = self._validate_record_responses(record, params, capabilities)
        if not self._sync_store.take(storage_key, self._clock()):
            raise _invalid(invalid_state)
        return outcome

    async def aconsume(
        self,
        method: str,
        params: Mapping[str, Any],
        context: AgentContext,
        capabilities: Mapping[str, Any],
    ) -> MCPStepContinuation | MCPInputRequired | None:
        """Validate digest and input responses before atomically redeeming a retry asynchronously."""
        identifier = self._parse_consume_identifier(method, params)
        if identifier is None:
            return None
        invalid_state = "MCP requestState is invalid, expired, or already used"
        storage_key = self._storage_key(identifier)
        expected_digest = _request_digest(method, params, context)
        now = self._clock()
        if self._async_store is not None:
            peek_fn: Any = getattr(self._async_store, "peek", None)
            if callable(peek_fn):
                try:
                    peeked = await maybe_await(peek_fn(storage_key))
                except NotImplementedError:
                    peek_fn = None
                else:
                    if (
                        not isinstance(peeked, MCPContinuationRecord)
                        or peeked.expires_at <= now
                        or not hmac.compare_digest(peeked.digest, expected_digest)
                    ):
                        raise _invalid(invalid_state)
                    outcome = self._validate_record_responses(peeked, params, capabilities)
                    consumed = await self._async_store.consume(storage_key)
                    if (
                        consumed is None
                        or consumed.expires_at <= self._clock()
                        or not hmac.compare_digest(consumed.digest, expected_digest)
                    ):
                        raise _invalid(invalid_state)
                    return outcome
            record = await self._async_store.consume(storage_key)
            if record is None or record.expires_at <= now or not hmac.compare_digest(record.digest, expected_digest):
                raise _invalid(invalid_state)
            return self._validate_record_responses(record, params, capabilities)
        if self._sync_store is not None:
            record = self._sync_store.get(storage_key)
            if record is None or record.expires_at <= now or not hmac.compare_digest(record.digest, expected_digest):
                raise _invalid(invalid_state)
            outcome = self._validate_record_responses(record, params, capabilities)
            if not self._sync_store.take(storage_key, self._clock()):
                raise _invalid(invalid_state)
            return outcome
        msg = "MRTRManager has neither an async nor sync continuation store configured"
        raise RuntimeError(msg)

    def _prepare_issue(
        self,
        method: str,
        params: Mapping[str, Any],
        context: AgentContext,
        capabilities: Mapping[str, Any],
        requested: MCPInputRequired,
    ) -> tuple[str, MCPContinuationRecord, float]:
        if method not in _METHODS:
            raise _invalid("This MCP method cannot request additional input")
        if not requested.input_requests and requested.state is None:
            raise _invalid("MCP input_required needs input requests or continuation state")
        if any(not name for name in requested.input_requests):
            raise _invalid("MCP input request names must be nonempty strings")
        for request in requested.input_requests.values():
            check_request(request, capabilities)
        identifier = secrets.token_urlsafe(32)
        now = self._clock()
        record = MCPContinuationRecord(
            digest=_request_digest(method, params, context),
            expires_at=now + self._ttl_seconds,
            input_required=_clone_input_required(requested),
        )
        return identifier, record, now

    def _format_issued(self, identifier: str, requested: MCPInputRequired) -> dict[str, Any]:
        result: dict[str, Any] = {
            "resultType": "input_required",
            "requestState": f"{identifier}.{self._signature(identifier)}",
        }
        if requested.input_requests:
            result["inputRequests"] = msgspec.to_builtins(requested.input_requests)
        return result

    def _parse_consume_identifier(self, method: str, params: Mapping[str, Any]) -> str | None:
        if "requestState" not in params:
            if "inputResponses" in params:
                raise _invalid("MCP inputResponses requires requestState")
            return None
        invalid_state = "MCP requestState is invalid, expired, or already used"
        token = params["requestState"]
        if method not in _METHODS or not isinstance(token, str) or len(token) != 87 or not token.isascii():
            raise _invalid(invalid_state)
        identifier, separator, signature = token.partition(".")
        if not separator or len(identifier) != 43 or not _compare_hash_digest(signature, self._signature(identifier)):
            raise _invalid(invalid_state)
        return identifier

    @staticmethod
    def _validate_record_responses(
        record: MCPContinuationRecord,
        params: Mapping[str, Any],
        capabilities: Mapping[str, Any],
    ) -> MCPStepContinuation | MCPInputRequired:
        incoming = params.get("inputResponses", {})
        if not isinstance(incoming, dict):
            raise _invalid("MCP inputResponses must be an object")
        requested = record.input_required
        received: dict[str, dict[str, Any]] = _clone_value(requested.received_responses)
        missing: dict[str, MCPInputRequest] = {}
        for name, request in requested.input_requests.items():
            check_request(request, capabilities)
            if name in incoming:
                received[name] = check_response(request, incoming[name])
            else:
                missing[name] = MCPInputRequest(
                    method=request.method,
                    params=None if request.params is None else _clone_value(request.params),
                )
        cloned_state = None if requested.state is None else _clone_value(requested.state)
        if missing:
            return MCPInputRequired(input_requests=missing, state=cloned_state, received_responses=received)
        return MCPStepContinuation(state=cloned_state, input_responses=received)

    def _storage_key(self, identifier: str) -> str:
        return f"{self._key_prefix}{identifier}"

    def _signature(self, identifier: str) -> str:
        payload = f"{self._namespace}:{identifier}".encode() if self._namespace else identifier.encode("ascii")
        signature = hmac.digest(self._key, payload, "sha256")
        return encode_b64url(signature)


CONFIRMATION_INPUT_KEY: Final = "confirm"
CONFIRMATION_STATE_KEY: Final = "__vertebra_confirmation__"
_METHODS = frozenset({"tools/call", "prompts/get", "resources/read"})
_CAPABILITIES = {"elicitation/create": "elicitation", "roots/list": "roots", "sampling/createMessage": "sampling"}
_TRANSPORT_FIELDS = frozenset({"_meta", "requestState", "inputResponses"})


def _unwrap_optional(tp: Any) -> tuple[Any, bool]:
    origin = get_origin(tp)
    if origin is Annotated:
        args = get_args(tp)
        return _unwrap_optional(args[0]) if args else (Any, False)
    if origin is types.UnionType or origin is Union:
        args = get_args(tp)
        has_none = any(arg is types.NoneType for arg in args)
        non_none = [arg for arg in args if arg is not types.NoneType]
        if len(non_none) == 1:
            return non_none[0], has_none
        return tp, has_none
    return tp, False


def _deref_schema(root: Mapping[str, Any], defs: Mapping[str, Any]) -> dict[str, Any]:
    schema = dict(root)
    ref = schema.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/$defs/"):
        ref_name = ref.removeprefix("#/$defs/")
        if ref_name in defs and isinstance(defs[ref_name], Mapping):
            target = dict(defs[ref_name])
            remaining = {k: v for k, v in defs.items() if k != ref_name}
            if remaining:
                target["$defs"] = remaining
            return target
    if defs:
        schema["$defs"] = dict(defs)
    return schema


def _expects_mapping_or_struct(tp: Any) -> bool:
    inner, _ = _unwrap_optional(tp)
    origin = get_origin(inner)
    if inner in (Any, dict) or origin in (dict, Mapping):
        return True
    return is_msgspec_struct_type(inner) or (isinstance(inner, type) and dataclasses.is_dataclass(inner))


def _expects_mapping_or_any(tp: Any) -> bool:
    inner, _ = _unwrap_optional(tp)
    origin = get_origin(inner)
    return inner in (Any, dict) or origin in (dict, Mapping)


def _compare_hash_digest(actual: str, expected: str) -> bool:
    """Compare two text digests in constant time over their UTF-8 byte encodings."""
    return hmac.compare_digest(actual.encode("utf-8"), expected.encode("utf-8"))


def _is_sync_continuation_store(store: Any) -> TypeGuard[SyncMCPContinuationStore]:
    return (
        callable(getattr(store, "save", None))
        and callable(getattr(store, "get", None))
        and callable(getattr(store, "take", None))
    )


def _is_missing_getdel_error(exc: Exception) -> bool:
    if isinstance(exc, (AttributeError, NotImplementedError)):
        return True
    text = str(exc).lower()
    return "unknown command" in text or ("getdel" in text and "not supported" in text)


class _MemoryStore:
    def __init__(self, capacity: int) -> None:
        self._capacity = capacity
        self._records: dict[str, MCPContinuationRecord] = {}
        self._lock = Lock()

    def save(self, identifier: str, record: MCPContinuationRecord, now: float) -> bool:
        with self._lock:
            if len(self._records) >= self._capacity:
                self._records = {key: item for key, item in self._records.items() if item.expires_at > now}
            if identifier in self._records or len(self._records) >= self._capacity:
                return False
            self._records[identifier] = record
            return True

    def get(self, identifier: str) -> MCPContinuationRecord | None:
        with self._lock:
            return self._records.get(identifier)

    def take(self, identifier: str, now: float) -> bool:
        with self._lock:
            record = self._records.pop(identifier, None)
            return record is not None and record.expires_at > now


def _invalid(message: str) -> JSONRPCException:
    return JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=message))


def _missing_capability(capability: str, settings: dict[str, Any] | None = None) -> JSONRPCException:
    return JSONRPCException(
        JSONRPCError(
            code=-32021,
            message=f"MCP client did not declare {capability} capability",
            data={"requiredCapabilities": {capability: settings or {}}},
        )
    )


_SCALAR_CLONE_TYPES = (str, int, float, bool, bytes, type(None))


def _clone_value(value: Any) -> Any:
    val_type = type(value)
    if val_type in _SCALAR_CLONE_TYPES:
        return value
    if val_type is dict:
        return {key: _clone_value(item) for key, item in value.items()}
    if val_type is list:
        return [_clone_value(item) for item in value]
    if val_type is tuple:
        return tuple(_clone_value(item) for item in value)
    return copy.deepcopy(value)


def _clone_input_required(requested: MCPInputRequired) -> MCPInputRequired:
    return MCPInputRequired(
        input_requests={
            name: MCPInputRequest(
                method=request.method,
                params=None if request.params is None else _clone_value(request.params),
            )
            for name, request in requested.input_requests.items()
        },
        state=None if requested.state is None else _clone_value(requested.state),
        received_responses=_clone_value(requested.received_responses),
    )


def _ordered(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: _ordered(value[key]) for key in sorted(value)}
    if isinstance(value, (list, tuple)):
        return [_ordered(item) for item in value]
    return value


def _request_digest(method: str, params: Mapping[str, Any], context: AgentContext) -> bytes:
    identity = context.identity
    caller = (
        (
            "authenticated",
            identity.tenant_id,
            identity.user_id or identity.email or identity.client_cert_subject,
        )
        if identity.is_authenticated
        else ("anonymous",)
    )
    semantic_params = {key: value for key, value in params.items() if key not in _TRANSPORT_FIELDS}
    return hashlib.sha256(encode_json_bytes((caller, method, _ordered(semantic_params)))).digest()


def _valid_url(value: Any, allowed_schemes: tuple[str, ...] = ("http", "https")) -> bool:
    if not isinstance(value, str):
        return False
    try:
        url = urlsplit(value)
    except ValueError:
        return False
    return url.scheme in allowed_schemes and bool(url.netloc or (url.scheme == "file" and url.path.startswith("/")))


def _string_format(value: str, expected: str | None) -> bool:
    match expected:
        case "uri":
            try:
                return bool(urlsplit(value).scheme)
            except ValueError:
                return False
        case "email":
            local, at, domain = value.rpartition("@")
            return bool(at and local and domain and not any(char.isspace() for char in value))
        case "date":
            try:
                return len(value) == 10 and bool(date.fromisoformat(value))
            except ValueError:
                return False
        case "date-time":
            try:
                return datetime.fromisoformat(value).tzinfo is not None
            except ValueError:
                return False
        case _:
            return True


def _form_value(value: Any, schema: Mapping[str, Any]) -> bool:
    if "enum" in schema and value not in schema["enum"]:
        return False
    choices = schema.get("oneOf", schema.get("anyOf"))
    if choices is not None and not any(isinstance(choice, dict) and value == choice.get("const") for choice in choices):
        return False
    match schema.get("type"):
        case "string":
            return (
                isinstance(value, str)
                and schema.get("minLength", 0) <= len(value) <= schema.get("maxLength", float("inf"))
                and _string_format(value, schema.get("format"))
            )
        case "number" | "integer":
            return (type(value) is int or (schema["type"] == "number" and type(value) is float)) and schema.get(
                "minimum", float("-inf")
            ) <= value <= schema.get("maximum", float("inf"))
        case "boolean":
            return type(value) is bool
        case "array":
            item_schema = schema.get("items")
            return (
                isinstance(value, list)
                and isinstance(item_schema, Mapping)
                and schema.get("minItems", 0) <= len(value) <= schema.get("maxItems", float("inf"))
                and all(isinstance(item, str) and _form_value(item, item_schema) for item in value)
            )
        case _:
            return choices is not None
