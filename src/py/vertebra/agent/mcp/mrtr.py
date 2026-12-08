"""Caller-scoped continuation grants for MCP multi-round-trip requests."""

import base64
import hashlib
import hmac
import secrets
import time
from collections.abc import Callable, Mapping
from copy import deepcopy
from datetime import date, datetime
from threading import Lock
from typing import Any, Literal, Protocol
from urllib.parse import urlsplit

import msgspec

from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.jsonrpc import INTERNAL_ERROR, INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "CONTINUATION_CONTEXT_KEY",
    "MCPContinuationRecord",
    "MCPContinuationStore",
    "MCPInputRequest",
    "MCPInputRequired",
    "MCPStepContinuation",
    "MRTRManager",
)

CONTINUATION_CONTEXT_KEY = "mcp.continuation"


class MCPInputRequest(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True):
    """One MCP server-to-client request carried in a continuation result."""

    method: Literal["elicitation/create", "roots/list", "sampling/createMessage"]
    params: dict[str, Any] | None = None


class MCPInputRequired(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Describe a follow-up round returned by an MCP action."""

    input_requests: dict[str, MCPInputRequest] = msgspec.field(default_factory=dict)
    state: dict[str, Any] | None = None
    received_responses: dict[str, dict[str, Any]] = msgspec.field(default_factory=dict)


class MCPStepContinuation(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Validated application state and input available for a resumed action."""

    input_responses: dict[str, dict[str, Any]]
    state: dict[str, Any] | None = None


class MCPContinuationRecord(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Store a grant and its deadline independently of the retry's JSON-RPC ID."""

    digest: bytes
    expires_at: float
    input_required: MCPInputRequired


class MCPContinuationStore(Protocol):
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
        store: MCPContinuationStore | None = None,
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
        self._store = store if store is not None else _MemoryStore(capacity)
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
        """Issue a bounded grant for a permitted operation and its current inputs."""
        if method not in _METHODS:
            raise _invalid("This MCP method cannot request additional input")
        if not requested.input_requests and requested.state is None:
            raise _invalid("MCP input_required needs input requests or continuation state")
        if not all(isinstance(name, str) and name for name in requested.input_requests):
            raise _invalid("MCP input request names must be nonempty strings")
        for request in requested.input_requests.values():
            check_request(request, capabilities)
        identifier = secrets.token_urlsafe(32)
        now = self._clock()
        record = MCPContinuationRecord(
            digest=_request_digest(method, params, context),
            expires_at=now + self._ttl_seconds,
            input_required=deepcopy(requested),
        )
        if not self._store.save(identifier, record, now):
            raise JSONRPCException(JSONRPCError(code=INTERNAL_ERROR, message="MCP continuation capacity exhausted"))
        result: dict[str, Any] = {
            "resultType": "input_required",
            "requestState": f"{identifier}.{self._signature(identifier)}",
        }
        if requested.input_requests:
            result["inputRequests"] = msgspec.to_builtins(requested.input_requests)
        return result

    def consume(
        self,
        method: str,
        params: Mapping[str, Any],
        context: AgentContext,
        capabilities: Mapping[str, Any],
    ) -> MCPStepContinuation | MCPInputRequired | None:
        """Validate and redeem a retry, or ask for the remaining inputs."""
        if "requestState" not in params:
            if "inputResponses" in params:
                raise _invalid("MCP inputResponses requires requestState")
            return None
        invalid_state = "MCP requestState is invalid, expired, or already used"
        token = params["requestState"]
        if method not in _METHODS or not isinstance(token, str) or len(token) != 87 or not token.isascii():
            raise _invalid(invalid_state)
        identifier, separator, signature = token.partition(".")
        if not separator or len(identifier) != 43 or not hmac.compare_digest(signature, self._signature(identifier)):
            raise _invalid(invalid_state)
        record = self._store.get(identifier)
        if (
            record is None
            or record.expires_at <= self._clock()
            or not hmac.compare_digest(record.digest, _request_digest(method, params, context))
        ):
            raise _invalid(invalid_state)

        incoming = params.get("inputResponses", {})
        if not isinstance(incoming, dict):
            raise _invalid("MCP inputResponses must be an object")
        requested = record.input_required
        received = dict(requested.received_responses)
        missing: dict[str, MCPInputRequest] = {}
        for name, request in requested.input_requests.items():
            check_request(request, capabilities)
            if name in incoming:
                received[name] = check_response(request, incoming[name])
            else:
                missing[name] = request
        if not self._store.take(identifier, self._clock()):
            raise _invalid(invalid_state)
        if missing:
            return MCPInputRequired(input_requests=missing, state=requested.state, received_responses=received)
        return MCPStepContinuation(state=requested.state, input_responses=received)

    def _signature(self, identifier: str) -> str:
        signature = hmac.digest(self._key, identifier.encode("ascii"), "sha256")
        return base64.urlsafe_b64encode(signature).decode("ascii").rstrip("=")


_METHODS = frozenset({"tools/call", "prompts/get", "resources/read"})
_CAPABILITIES = {"elicitation/create": "elicitation", "roots/list": "roots", "sampling/createMessage": "sampling"}
_TRANSPORT_FIELDS = frozenset({"_meta", "requestState", "inputResponses"})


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
                return datetime.fromisoformat(value.replace("Z", "+00:00")).tzinfo is not None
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
