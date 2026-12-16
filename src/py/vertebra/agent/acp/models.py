"""Native msgspec wire models, protocol constants, and configuration for Agent Client Protocol (ACP)."""

from typing import TYPE_CHECKING, Any, Final, Literal

import msgspec

from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.cache.keys import parse_url_scheme

if TYPE_CHECKING:
    from vertebra.agent.core.identity import IdentitySource
    from vertebra.framework.security.websocket import WebSocketSecurityConfig

__all__ = (
    "ACP_AUTH_REQUIRED",
    "ACP_PROTOCOL_VERSION",
    "ACP_REQUEST_CANCELLED",
    "ACP_RESOURCE_NOT_FOUND",
    "ACP_UNSUPPORTED_PROTOCOL_VERSION",
    "ACPAgentCapabilities",
    "ACPAuthMethod",
    "ACPAvailableCommand",
    "ACPClientCapabilities",
    "ACPConfig",
    "ACPConfigOption",
    "ACPConfigOptionValue",
    "ACPContentBlock",
    "ACPDiffContent",
    "ACPFilesystemCapabilities",
    "ACPImplementationInfo",
    "ACPMCPCapabilities",
    "ACPMCPServerConfig",
    "ACPMCPServerPolicy",
    "ACPPermissionOption",
    "ACPPermissionOutcome",
    "ACPPermissionRequest",
    "ACPPlanEntry",
    "ACPPromptCapabilities",
    "ACPSessionCapabilities",
    "ACPSessionMode",
    "ACPSessionUpdate",
    "ACPStopReason",
    "ACPToolCallContent",
    "ACPToolCallLocation",
    "ACPUsage",
)

ACP_PROTOCOL_VERSION: Final[int] = 1
ACP_AUTH_REQUIRED: Final[int] = -32000
ACP_RESOURCE_NOT_FOUND: Final[int] = -32002
ACP_UNSUPPORTED_PROTOCOL_VERSION: Final[int] = -32022
ACP_REQUEST_CANCELLED: Final[int] = -32800

type ACPStopReason = Literal["end_turn", "max_tokens", "max_turn_requests", "refusal", "cancelled"]


class ACPImplementationInfo(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Implementation metadata exchanged during ACP ``initialize``."""

    name: str
    version: str = "0.1.0"
    title: str | None = None


class ACPFilesystemCapabilities(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Client-advertised local filesystem capabilities."""

    read_text_file: bool = msgspec.field(default=False, name="readTextFile")
    write_text_file: bool = msgspec.field(default=False, name="writeTextFile")


class ACPClientCapabilities(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """Capabilities advertised by an ACP client during ``initialize``."""

    fs: ACPFilesystemCapabilities = msgspec.field(default_factory=ACPFilesystemCapabilities)
    terminal: bool = False
    meta: dict[str, Any] | None = msgspec.field(default=None, name="_meta")


class ACPMCPCapabilities(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """MCP server transport capabilities supported by an ACP agent."""

    http: bool = False
    sse: bool = False
    stdio: bool = False


class ACPSessionCapabilities(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """Session management extensions advertised by an ACP agent."""

    list: dict[str, Any] | None = None
    fork: dict[str, Any] | None = None
    resume: dict[str, Any] | None = None
    close: dict[str, Any] | None = None


class ACPPromptCapabilities(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Prompt content-block modalities supported by an ACP agent."""

    image: bool = False
    audio: bool = False
    embedded_context: bool = msgspec.field(default=True, name="embeddedContext")


class ACPAgentCapabilities(msgspec.Struct, frozen=True, kw_only=True):
    """Capabilities advertised by an ACP agent during ``initialize``."""

    load_session: bool = msgspec.field(default=True, name="loadSession")
    prompt_capabilities: ACPPromptCapabilities = msgspec.field(
        default_factory=ACPPromptCapabilities,
        name="promptCapabilities",
    )
    mcp_capabilities: ACPMCPCapabilities = msgspec.field(
        default_factory=ACPMCPCapabilities,
        name="mcpCapabilities",
    )
    session_capabilities: ACPSessionCapabilities = msgspec.field(
        default_factory=ACPSessionCapabilities,
        name="sessionCapabilities",
    )


class ACPAuthMethod(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True):
    """Authentication method advertised in ``initialize`` responses."""

    id: str
    name: str
    description: str | None = None


class ACPContentBlock(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """Typed ACP prompt or update content block."""

    type: Literal["text", "image", "audio", "resource_link", "resource"]
    text: str | None = None
    data: str | None = None
    mime_type: str | None = msgspec.field(default=None, name="mimeType")
    uri: str | None = None
    name: str | None = None
    title: str | None = None
    description: str | None = None
    resource: dict[str, Any] | None = None


class ACPToolCallLocation(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True):
    """Workspace file location associated with a tool call."""

    path: str
    line: int | None = None


class ACPDiffContent(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """File diff content block attached to a tool call update."""

    type: Literal["diff"] = "diff"
    path: str
    new_text: str = msgspec.field(name="newText")
    old_text: str | None = msgspec.field(default=None, name="oldText")


class ACPToolCallContent(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """Content item embedded inside ``tool_call`` or ``tool_call_update``."""

    type: Literal["content", "diff", "terminal"]
    content: ACPContentBlock | None = None
    path: str | None = None
    old_text: str | None = msgspec.field(default=None, name="oldText")
    new_text: str | None = msgspec.field(default=None, name="newText")
    terminal_id: str | None = msgspec.field(default=None, name="terminalId")


class ACPPermissionOption(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True):
    """Selectable option presented by ``session/request_permission``."""

    option_id: str = msgspec.field(name="optionId")
    name: str
    kind: Literal["allow_once", "allow_always", "reject_once", "reject_always"]


class ACPPermissionRequest(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """Server-to-client permission request payload."""

    session_id: str = msgspec.field(name="sessionId")
    tool_call: dict[str, Any] = msgspec.field(name="toolCall")
    options: tuple[ACPPermissionOption, ...]


class ACPPermissionOutcome(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True):
    """Client response outcome for ``session/request_permission``."""

    outcome: Literal["selected", "cancelled"]
    option_id: str | None = msgspec.field(default=None, name="optionId")


class ACPSessionMode(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True):
    """Selectable session mode mapped from ``AgentGroup`` specialists."""

    id: str
    name: str
    description: str | None = None


class ACPConfigOptionValue(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True):
    """Single allowed value for a selectable ACP config option."""

    value: str
    name: str
    description: str | None = None


class ACPConfigOption(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True):
    """Session configuration option advertised in ``session/new`` and ``config_option_update``."""

    id: str
    name: str
    type: Literal["select"]
    current_value: str = msgspec.field(name="currentValue")
    category: str | None = None
    description: str | None = None
    options: tuple[ACPConfigOptionValue, ...] = ()


class ACPPlanEntry(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Single execution plan entry emitted via ``session/update`` ``plan``."""

    content: str
    status: Literal["pending", "in_progress", "completed"] = "pending"
    priority: Literal["high", "medium", "low"] = "medium"


class ACPAvailableCommand(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True):
    """Slash command advertised to ACP clients via ``available_commands_update``."""

    name: str
    description: str
    input_hint: str | None = None


class ACPMCPServerConfig(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """Client-supplied MCP server descriptor passed in ``session/new`` or ``session/load``."""

    name: str
    type: Literal["stdio", "http", "sse"] = "stdio"
    url: str | None = None
    command: str | None = None
    args: tuple[str, ...] = ()
    headers: tuple[dict[str, str], ...] = ()
    env: tuple[dict[str, str], ...] = ()


class ACPUsage(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Cumulative token usage returned at the end of ``session/prompt``."""

    input_tokens: int = msgspec.field(default=0, name="inputTokens")
    output_tokens: int = msgspec.field(default=0, name="outputTokens")
    thought_tokens: int = msgspec.field(default=0, name="thoughtTokens")
    cached_read_tokens: int = msgspec.field(default=0, name="cachedReadTokens")
    cached_write_tokens: int = msgspec.field(default=0, name="cachedWriteTokens")
    total_tokens: int = msgspec.field(default=0, name="totalTokens")


class ACPSessionUpdate(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """Wire payload carried inside ``session/update`` notifications."""

    session_update: Literal[
        "agent_message_chunk",
        "user_message_chunk",
        "agent_thought_chunk",
        "tool_call",
        "tool_call_update",
        "plan",
        "available_commands_update",
        "current_mode_update",
        "config_option_update",
        "session_info_update",
    ] = msgspec.field(name="sessionUpdate")
    content: ACPContentBlock | tuple[ACPToolCallContent, ...] | None = None
    tool_call_id: str | None = msgspec.field(default=None, name="toolCallId")
    title: str | None = None
    kind: str | None = None
    status: Literal["pending", "in_progress", "completed", "failed"] | None = None
    raw_input: dict[str, Any] | None = msgspec.field(default=None, name="rawInput")
    raw_output: Any = msgspec.field(default=None, name="rawOutput")
    locations: tuple[ACPToolCallLocation, ...] | None = None
    entries: tuple[ACPPlanEntry, ...] | None = None
    available_commands: tuple[ACPAvailableCommand, ...] | None = msgspec.field(default=None, name="availableCommands")
    current_mode_id: str | None = msgspec.field(default=None, name="currentModeId")
    config_options: tuple[ACPConfigOption, ...] | None = msgspec.field(default=None, name="configOptions")
    updated_at: str | None = msgspec.field(default=None, name="updatedAt")


class ACPMCPServerPolicy(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Fail-closed policy governing client-supplied ``mcpServers`` attachments."""

    allow_http: bool = False
    allow_stdio: bool = False
    allowed_hosts: tuple[str, ...] = ()
    allow_private_addresses: bool = False


class ACPConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for mounting and serving Agent Client Protocol (ACP) endpoints."""

    path: str = "/acp"
    agent_name: str = "vertebra-agent"
    agent_version: str = "0.1.0"
    agent_title: str | None = None
    max_message_bytes: int = 4_194_304
    max_pending_requests: int = 64
    client_rpc_timeout_s: float = 300.0
    expose_client_tools: bool = False
    allow_persistent_approvals: bool = False
    mcp_server_policy: ACPMCPServerPolicy = msgspec.field(default_factory=ACPMCPServerPolicy)
    allowed_hosts: tuple[str, ...] = ()
    allowed_origins: tuple[str, ...] = ()
    ws_security: "WebSocketSecurityConfig | None" = None
    identity_source: "IdentitySource | None" = None
    available_models: tuple[str, ...] = ()
    auth_methods: tuple[ACPAuthMethod, ...] = ()
    require_authentication: bool = False
    enable_http_transport: bool = False
    cache_url: str | None = None
    http_session_ttl_seconds: float = 3600.0

    def __post_init__(self) -> None:
        """Validate path prefix, message limits, RPC timeout, and shared cache configuration."""
        if not self.path.startswith("/"):
            msg = f"ACPConfig.path must start with '/': {self.path!r}"
            raise ValueError(msg)
        require_positive_int(self.max_message_bytes, "ACPConfig.max_message_bytes")
        require_positive_int(self.max_pending_requests, "ACPConfig.max_pending_requests")
        require_positive_finite(self.client_rpc_timeout_s, "ACPConfig.client_rpc_timeout_s")
        require_positive_finite(self.http_session_ttl_seconds, "ACPConfig.http_session_ttl_seconds")
        if self.cache_url is not None:
            parse_url_scheme(self.cache_url)
