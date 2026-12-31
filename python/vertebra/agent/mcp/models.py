"""Model Context Protocol (MCP) JSON-RPC and Streamable HTTP data models.

This module provides data models for tools, resources, prompts, content blocks,
protocol version constants, and server configurations across MCP 2026-07-28 and
session Streamable HTTP protocol revisions.
"""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal

import msgspec

from vertebra.agent.core.schema import IconDescriptor
from vertebra.agent.core.validation import (
    loopback_allowed_hosts,
    require_non_negative_int,
    require_positive_finite,
    require_positive_int,
    validate_allowed_host_patterns,
)
from vertebra.cache.keys import parse_url_scheme
from vertebra.typing import FrozenBaseStruct

if TYPE_CHECKING:
    from vertebra.agent.core.context import AgentContext
    from vertebra.agent.core.identity import IdentitySource
    from vertebra.agent.core.schema import ToolSpec
    from vertebra.agent.core.sse import SseStreamBroker
    from vertebra.agent.mcp.extensions import ExtensionBinding
    from vertebra.agent.mcp.mrtr import MRTRManager
    from vertebra.agent.mcp.sessions import CacheMCPSessionStore, MCPSessionStore
    from vertebra.agent.mcp.tasks import MCPTaskStore
    from vertebra.framework.realtime.streams import StreamBody

__all__ = [
    "A2UI_A2A_EXTENSION",
    "A2UI_DEFAULT_CATALOG_ID",
    "A2UI_MCP_EXTENSION",
    "A2UI_MIME_TYPE",
    "A2UI_PROTOCOL_VERSION",
    "A2UI_URI_PREFIX",
    "CAPABILITY_REQUIRED",
    "HEADER_MISMATCH",
    "MCP_LOG_LEVELS",
    "MCP_PROTOCOL_VERSION",
    "MCP_SESSION_PROTOCOL_VERSION",
    "SESSION_CAPACITY_EXHAUSTED",
    "SESSION_ONLY_METHODS",
    "SESSION_PROTOCOL_VERSIONS",
    "SKILLS_EXTENSION",
    "SUPPORTED_PROTOCOL_VERSIONS",
    "UI_EXTENSION",
    "UI_MIME_TYPE",
    "UNSUPPORTED_PROTOCOL_VERSION",
    "BlobContent",
    "ContentBlock",
    "EmbeddedResourceContent",
    "IconDescriptor",
    "MCPConfig",
    "MCPHttpRequest",
    "MCPHttpResponse",
    "MCPIcon",
    "MCPLogLevel",
    "MCPTaskPromotion",
    "NegotiatedProtocol",
    "PromptArgument",
    "PromptEntry",
    "PromptMessage",
    "ResourceEntry",
    "ResourceLinkContent",
    "ResourceTemplateEntry",
    "TextContent",
    "ToolCallOutput",
    "coerce_mcp_icons",
]

MCP_PROTOCOL_VERSION: str = "2026-07-28"
SESSION_PROTOCOL_VERSIONS: tuple[str, ...] = ("2025-11-25", "2025-06-18", "2025-03-26")
SUPPORTED_PROTOCOL_VERSIONS: tuple[str, ...] = (MCP_PROTOCOL_VERSION, *SESSION_PROTOCOL_VERSIONS)
MCP_SESSION_PROTOCOL_VERSION: str = "2025-11-25"
SKILLS_EXTENSION: str = "io.modelcontextprotocol/skills"
UI_EXTENSION: str = "io.modelcontextprotocol/ui"
UI_MIME_TYPE: str = "text/html;profile=mcp-app"
A2UI_PROTOCOL_VERSION: str = "1.0"
A2UI_MCP_EXTENSION: str = "org.a2ui/ui"
A2UI_MIME_TYPE: str = "application/a2ui+json"
A2UI_A2A_EXTENSION: str = "https://a2ui.org/a2a-extension/a2ui/v1.0"
A2UI_URI_PREFIX: str = "a2ui://"
A2UI_DEFAULT_CATALOG_ID: str = "https://a2ui.org/catalogs/standard/v1.0"
SESSION_ONLY_METHODS: frozenset[str] = frozenset(
    {
        "initialize",
        "ping",
        "logging/setLevel",
        "resources/subscribe",
        "resources/unsubscribe",
        "tasks/result",
    }
)
SESSION_CAPACITY_EXHAUSTED: int = -32000
HEADER_MISMATCH: int = -32020
CAPABILITY_REQUIRED: int = -32021
UNSUPPORTED_PROTOCOL_VERSION: int = -32022

type MCPTaskPromotion = bool | Literal["required"]

type MCPLogLevel = Literal[
    "debug",
    "info",
    "notice",
    "warning",
    "error",
    "critical",
    "alert",
    "emergency",
]
MCP_LOG_LEVELS: tuple[MCPLogLevel, ...] = (
    "debug",
    "info",
    "notice",
    "warning",
    "error",
    "critical",
    "alert",
    "emergency",
)


class NegotiatedProtocol(FrozenBaseStruct, frozen=True, kw_only=True):
    """Negotiated MCP protocol version and stateless vs stateful mode."""

    version: str
    """Negotiated MCP protocol version string."""
    stateless: bool
    """True when operating in stateless MCP 2026-07-28 mode."""


class MCPConfig(FrozenBaseStruct, frozen=True, kw_only=True):
    """Server configuration for Model Context Protocol handlers."""

    server_name: str = "vertebra-mcp"
    """Server identifier returned in `server/discover` and `/.well-known/mcp.json` responses."""
    server_version: str = "0.1.0"
    """Semantic version string advertised during MCP capability discovery."""
    instructions: str = ""
    """System-level usage instructions provided to connecting MCP clients."""
    allowed_origins: tuple[str, ...] = ()
    """Allowed HTTP `Origin` header patterns for Streamable HTTP requests; empty enforces same-origin."""
    allowed_hosts: tuple[str, ...] = ()
    """Allowed HTTP host authorities (`host`, `host:port`, or wildcard-port `host:*` / `[::1]:*`)."""
    max_blob_bytes: int = 16_777_216
    """Maximum decoded payload size in bytes for binary resource and tool blobs."""
    tools_enabled: bool = True
    """Advertise and serve `tools/list` and `tools/call` capabilities."""
    resources_enabled: bool = True
    """Advertise and serve `resources/list`, `resources/read`, and `resources/templates/list`."""
    prompts_enabled: bool = True
    """Advertise and serve `prompts/list` and `prompts/get` capabilities."""
    skills_enabled: bool = True
    """Expose progressive `skill://` resource catalogs and discovery tools."""
    tasks_enabled: bool = True
    """Enable task operations when the corresponding wire binding is configured."""
    session_task_dialect: bool = True
    """Enable 2025-11-25 tasks/get, tasks/list, tasks/cancel, tasks/update, and tasks/result on an established session."""
    path: str = "/mcp"
    """HTTP path where the Streamable HTTP MCP endpoint is mounted."""
    expose_well_known: bool = True
    """Whether to expose the well-known discovery manifest route."""
    well_known_path: str = "/.well-known/mcp.json"
    """HTTP path for the well-known MCP discovery document."""
    webmcp: Any | None = None
    """Optional `WebMCPConfig` controlling browser WebMCP manifest generation."""

    trust_proxy_identity: bool = False
    """Trust proxy identity only with an explicitly configured identity source."""
    identity_source: "IdentitySource | None" = None
    """Trusted IAP, mTLS, or application identity source from agent.core.identity."""
    session_ttl_seconds: float = 3600.0
    """Time-to-live in seconds for stateful MCP sessions."""
    max_sessions: int = 10_000
    """Maximum number of concurrent MCP sessions retained in memory."""
    logging: bool = True
    """Advertise and serve MCP logging capabilities and `logging/setLevel`."""
    default_log_level: MCPLogLevel = "info"
    """Default minimum log severity assigned to newly created MCP sessions."""
    enable_get_sse: bool = True
    """Allow session-revision `GET /mcp` Server-Sent Events notification streams."""
    sse_heartbeat_seconds: float = 15.0
    """Interval in seconds between SSE keepalive comments on idle streams."""
    max_streams_per_owner: int = 8
    """Maximum concurrent SSE streams allowed per authenticated owner key."""
    resource_subscriptions: bool = True
    """Advertise and serve `resources/subscribe` and `resources/unsubscribe`."""
    max_subscriptions_per_session: int = 1024
    """Maximum number of active resource URI subscriptions and listen filter entries per session."""
    subscription_authorizer: Callable[..., Any] | None = None
    """Optional sync or async callable authorizing resource subscription requests."""
    ui_mime_types: tuple[str, ...] | None = None
    """Explicit UI MIME policy. None enables Apps for registered UI resources, and an empty tuple disables it."""
    a2ui_enabled: bool | None = None
    """Explicit A2UI v1.0 policy. None enables org.a2ui/ui when A2UI resources or tools are registered."""
    a2ui_catalog_ids: tuple[str, ...] = (A2UI_DEFAULT_CATALOG_ID,)
    """Supported A2UI v1.0 component catalog URIs advertised in the org.a2ui/ui extension capability."""
    a2ui_accept_inline_catalogs: bool = False
    """Whether to advertise support for inline A2UI catalog definitions."""
    extensions: tuple["ExtensionBinding", ...] = ()
    """Explicitly installed MCP protocol extension bindings."""
    confirmation_timeout_seconds: float = 120.0
    """Timeout in seconds for client responses to stateful tool confirmation elicitations."""
    continuation: "MRTRManager | None" = None
    """Continuation manager for stateless multi-round-trip tool, prompt, and resource operations."""
    task_promoter: "Callable[[ToolSpec, Mapping[str, Any], AgentContext], MCPTaskPromotion | Awaitable[MCPTaskPromotion]] | None" = None
    """Select background task execution and optionally require peer Tasks support."""
    skill_resource_authorizer: "Callable[[AgentContext, str], bool | Awaitable[bool]] | None" = None
    """Optional caller policy for the stateless Skills resource and manifest projection."""
    hide_app_only_tools: bool = True
    """Hide app-only tools from ``tools/list`` when caller capabilities lack the UI extension."""
    infer_http_method_annotations: bool = True
    """Infer default MCP ``ToolAnnotations`` hints from a route handler's HTTP methods."""
    cache_url: str | None = None
    """Optional `vertebra.cache` backend URL for distributed sessions, tasks, and SSE replay."""
    continuation_signing_key: bytes | None = None
    """Optional HMAC signing key (>= 32 bytes) for auto-wired shared MRTR continuations."""
    session_store: "MCPSessionStore | CacheMCPSessionStore | None" = None
    """Optional pre-configured MCP session store overriding `cache_url` and in-memory defaults."""
    task_store: "MCPTaskStore | None" = None
    """Optional pre-configured MCP task store overriding `cache_url` and in-memory defaults."""
    stream_broker: "SseStreamBroker | None" = None
    """Optional pre-configured SSE stream broker overriding `cache_url` and in-memory defaults."""

    def __post_init__(self) -> None:
        if self.cache_url is not None:
            parse_url_scheme(self.cache_url)
        if self.continuation_signing_key is not None and len(self.continuation_signing_key) < 32:
            raise ValueError("MCPConfig.continuation_signing_key must contain at least 32 bytes")
        if self.allowed_hosts:
            validate_allowed_host_patterns(self.allowed_hosts)
        if self.trust_proxy_identity and self.identity_source is None:
            raise ValueError(
                "MCPConfig.trust_proxy_identity=True requires identity_source (IapIdentitySource, MtlsIdentitySource, or CallableIdentitySource)"
            )
        if self.identity_source is not None and not self.trust_proxy_identity:
            raise ValueError("MCPConfig.identity_source requires trust_proxy_identity=True")
        require_positive_int(self.max_blob_bytes, "MCPConfig.max_blob_bytes")
        require_positive_finite(self.session_ttl_seconds, "MCPConfig.session_ttl_seconds")
        require_non_negative_int(self.max_sessions, "MCPConfig.max_sessions")
        if self.default_log_level not in MCP_LOG_LEVELS:
            raise ValueError(f"MCPConfig.default_log_level must be one of {MCP_LOG_LEVELS}")
        require_positive_finite(self.sse_heartbeat_seconds, "MCPConfig.sse_heartbeat_seconds")
        require_non_negative_int(self.max_streams_per_owner, "MCPConfig.max_streams_per_owner")
        require_positive_int(self.max_subscriptions_per_session, "MCPConfig.max_subscriptions_per_session")
        require_positive_finite(self.confirmation_timeout_seconds, "MCPConfig.confirmation_timeout_seconds")
        if self.subscription_authorizer is not None and not callable(self.subscription_authorizer):
            raise TypeError("MCPConfig.subscription_authorizer must be callable")
        for mime in self.ui_mime_types or ():
            if not mime.strip():
                raise ValueError("MCPConfig.ui_mime_types entries must be non-empty strings")
        for catalog_id in self.a2ui_catalog_ids:
            if not catalog_id.strip():
                raise ValueError("MCPConfig.a2ui_catalog_ids entries must be non-empty strings")

    def effective_allowed_hosts(self, bind_host: str | None = None) -> tuple[str, ...]:
        """Return configured ``allowed_hosts`` or loopback DNS-rebinding defaults for loopback binds."""
        if self.allowed_hosts:
            return self.allowed_hosts
        if bind_host is not None:
            return loopback_allowed_hosts(bind_host)
        return ()


class MCPHttpRequest(FrozenBaseStruct, frozen=True, kw_only=True):
    """Transport-agnostic HTTP request envelope for MCPCore.handle."""

    method: str = "POST"
    """HTTP verb of the incoming request (`"POST"`, `"GET"`, `"OPTIONS"`, etc.)."""
    path: str = "/mcp"
    """Request path targeted by the MCP transport."""
    headers: Mapping[str, str] = msgspec.field(default_factory=dict)
    """Request HTTP headers mapping."""
    body: bytes = b""
    """Raw HTTP request body bytes."""
    context: Any | None = None
    """Optional active `AgentContext` associated with the caller."""
    parsed_body: Any | None = None
    """Optional pre-decoded JSON body passed by HTTP ingress to avoid double decoding."""
    host_origin_validated: bool = False
    """Whether the ingress layer already validated Host and Origin headers."""


class MCPHttpResponse(FrozenBaseStruct, frozen=True, kw_only=True):
    """Transport-agnostic HTTP response envelope returned by MCPCore.handle."""

    status: int = 200
    """HTTP response status code."""
    headers: dict[str, str] = msgspec.field(default_factory=dict)
    """HTTP response headers dictionary."""
    body: bytes = b""
    """Serialized HTTP response body bytes."""
    stream: "StreamBody | None" = None
    """Server-Sent Events body: a byte iterator, or a ``TopicSubscription`` on the ingress hub transport."""


class TextContent(FrozenBaseStruct, frozen=True, kw_only=True, cache_hash=True):
    """Plain text content item in an MCP tool output or prompt message."""

    type: Literal["text"] = "text"
    """Content block discriminator (`"text"`)."""
    text: str = ""
    """UTF-8 text body of the content block."""


class BlobContent(FrozenBaseStruct, frozen=True, kw_only=True, cache_hash=True):
    """Binary base64-encoded media item in an MCP tool output."""

    type: Literal["image", "audio", "blob"] = "blob"
    """Binary content block discriminator (`"image"`, `"audio"`, or `"blob"`)."""
    data: str = ""
    """Base64-encoded binary payload."""
    mimeType: str = "application/octet-stream"
    """IANA media type of the encoded payload."""


class ResourceLinkContent(FrozenBaseStruct, frozen=True, kw_only=True, cache_hash=True):
    """Pointer referencing an active MCP resource URI."""

    type: Literal["resource_link"] = "resource_link"
    """Content block discriminator (`"resource_link"`)."""
    uri: str = ""
    """Target MCP resource URI (`file://`, `skill://`, or custom scheme)."""
    name: str | None = None
    """Optional human-readable label for the linked resource."""
    description: str | None = None
    """Optional summary of the linked resource contents."""


class EmbeddedResourceContent(FrozenBaseStruct, frozen=True, kw_only=True, cache_hash=True):
    """Text or base64 resource content embedded directly in an MCP message."""

    uri: str
    mime_type: str | None = None
    text: str | None = None
    blob: str | None = None

    def __post_init__(self) -> None:
        """Require exactly one resource representation."""
        if not self.uri or (self.text is None) == (self.blob is None):
            raise ValueError("An embedded MCP resource requires a URI and exactly one content representation")

    def to_mcp_dict(self) -> dict[str, Any]:
        """Project the resource to the published MCP content block."""
        resource = {"uri": self.uri}
        if self.mime_type is not None:
            resource["mimeType"] = self.mime_type
        if self.text is not None:
            resource["text"] = self.text
        elif self.blob is not None:
            resource["blob"] = self.blob
        return {"type": "resource", "resource": resource}


type ContentBlock = TextContent | BlobContent | ResourceLinkContent | EmbeddedResourceContent


class ToolCallOutput(FrozenBaseStruct, frozen=True, kw_only=True):
    """Normalized output envelope returned by an MCP tools/call invocation."""

    content: tuple[ContentBlock, ...] = ()
    """Ordered sequence of text, blob, or resource-link content blocks."""
    structuredContent: dict[str, Any] | None = None
    """Optional machine-readable JSON object matching the tool's output schema."""
    isError: bool = False
    """Whether the tool execution resulted in an application-level error."""


class MCPIcon(IconDescriptor, frozen=True, cache_hash=True):
    """SEP-1865 / MCP icon metadata descriptor for tools, resources, templates, prompts, and skills."""


def coerce_mcp_icons(icons: Sequence[IconDescriptor | Mapping[str, Any]] | None) -> tuple[MCPIcon, ...]:
    """Normalize a sequence of ``MCPIcon``, ``IconDescriptor``, or mappings into a canonical tuple."""
    if not icons:
        return ()
    resolved: list[MCPIcon] = []
    for raw_item in icons:
        item: Any = raw_item
        if isinstance(item, MCPIcon):
            resolved.append(item)
        elif isinstance(item, IconDescriptor):
            resolved.append(MCPIcon(src=item.src, mimeType=item.mimeType, sizes=item.sizes))
        elif isinstance(item, Mapping):
            src = item.get("src")
            if not isinstance(src, str) or not src:
                raise ValueError("MCPIcon mapping requires a non-empty 'src' string")
            raw_mime = item.get("mimeType")
            mime = str(raw_mime) if raw_mime is not None else None
            raw_sizes = item.get("sizes") or ()
            sizes = (raw_sizes,) if isinstance(raw_sizes, str) else tuple(str(sz) for sz in raw_sizes)
            resolved.append(MCPIcon(src=src, mimeType=mime, sizes=sizes))
        else:
            raise TypeError(f"Expected MCPIcon or Mapping, got {type(item).__name__}")
    return tuple(resolved)


class ResourceEntry(FrozenBaseStruct, frozen=True, kw_only=True):
    """Static resource descriptor advertised via resources/list."""

    uri: str
    """Canonical URI identifying the resource."""
    name: str
    """Human-readable resource title."""
    title: str | None = None
    """Optional display title for SEP-1865 UI and client presentation."""
    description: str = ""
    """Summary describing the resource contents and usage."""
    mimeType: str = "text/plain"
    """IANA media type returned when reading the resource."""
    icons: tuple[MCPIcon, ...] = ()
    """Optional icons advertised alongside this resource."""
    meta: dict[str, Any] | None = None
    """Optional ``_meta`` extension payload (for example SEP-1865 UI settings)."""
    guards: tuple[Any, ...] = ()
    """Ordered sequence of authorization guards enforced before reading this resource."""
    reader: Callable[..., Any] | None = None
    """Sync or async callable invoked to read the resource payload."""


class ResourceTemplateEntry(FrozenBaseStruct, frozen=True, kw_only=True):
    """Dynamic resource URI template advertised via resources/templates/list."""

    uriTemplate: str
    """RFC 6570 URI template with `{param}` placeholders."""
    name: str
    """Human-readable template name."""
    title: str | None = None
    """Optional display title for SEP-1865 UI and client presentation."""
    description: str = ""
    """Description of the parameterized resource family."""
    mimeType: str = "text/plain"
    """Default IANA media type of resolved resources."""
    icons: tuple[MCPIcon, ...] = ()
    """Optional icons advertised alongside this resource template."""
    meta: dict[str, Any] | None = None
    """Optional ``_meta`` extension payload."""
    guards: tuple[Any, ...] = ()
    """Ordered sequence of authorization guards enforced before reading a matched resource."""
    reader: Callable[..., Any] | None = None
    """Sync or async callable receiving extracted URI template parameters."""


class PromptArgument(FrozenBaseStruct, frozen=True, kw_only=True, cache_hash=True):
    """Argument declaration for an MCP prompt template."""

    name: str
    """Parameter name accepted by the prompt getter."""
    description: str = ""
    """Human-readable explanation of the argument."""
    required: bool = False
    """Whether callers must supply this argument when rendering the prompt."""


class PromptMessage(FrozenBaseStruct, frozen=True, kw_only=True, cache_hash=True):
    """Message item in an instantiated prompt conversation."""

    role: Literal["user", "assistant"] = "user"
    """Conversational speaker role (`"user"` or `"assistant"`)."""
    content: ContentBlock = msgspec.field(default_factory=TextContent)
    """Text, binary, or resource content block for the prompt message."""


class PromptEntry(FrozenBaseStruct, frozen=True, kw_only=True):
    """Prompt template descriptor advertised via prompts/list."""

    name: str
    """Unique identifier of the prompt template."""
    title: str | None = None
    """Optional human-readable display title for the prompt template."""
    description: str = ""
    """Summary of what the prompt template generates."""
    arguments: tuple[PromptArgument, ...] = ()
    """Declared arguments accepted when rendering the prompt via `prompts/get`."""
    icons: tuple[IconDescriptor, ...] = ()
    """Optional icons advertised alongside this prompt template."""
    meta: dict[str, Any] | None = None
    """Optional ``_meta`` extension payload attached to this prompt descriptor."""
    getter: Callable[..., Any] | None = None
    """Sync or async callable returning rendered `PromptMessage` items."""
