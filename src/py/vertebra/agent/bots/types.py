"""Unified chat bot message, interaction, configuration, and protocol contracts."""

import asyncio
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Literal, Protocol, runtime_checkable
from urllib.parse import quote, unquote

import msgspec

from vertebra.agent.core.context import CallerIdentity
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.typing import VertebraError

if TYPE_CHECKING:
    from vertebra.agent.bots.router import BotRouter

__all__ = (
    "BotActionButton",
    "BotActionKind",
    "BotActionStyle",
    "BotAdapter",
    "BotConfig",
    "BotError",
    "BotInteraction",
    "BotMessage",
    "BotPlatform",
    "BotResponse",
    "BotVerificationStatus",
    "BotWebhookResponse",
    "encode_hitl_action_id",
    "format_bot_owner_id",
    "format_bot_session_id",
    "parse_hitl_action_id",
)

type BotPlatform = Literal["slack", "discord", "gchat"]
type BotActionKind = Literal["confirmation_approve", "confirmation_reject", "workflow_resume", "custom"]
type BotActionStyle = Literal["primary", "danger", "default"]


class BotError(VertebraError):
    """Raised when a chat bot adapter or router encounters a protocol or configuration error."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        platform: BotPlatform | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.platform = platform


class BotActionButton(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Interactive button descriptor attached to a bot response."""

    action_id: str
    """Unique action identifier emitted when the button is activated."""
    label: str
    """Human-readable button text displayed to the chat user."""
    value: str
    """Serialized payload value associated with the button."""
    style: BotActionStyle = "default"
    """Visual button emphasis style."""
    kind: BotActionKind = "custom"
    """Semantic action classification for router dispatch."""

    def __post_init__(self) -> None:
        """Reject blank action identifiers and labels."""
        if not self.action_id.strip():
            raise ValueError("BotActionButton.action_id must not be blank")
        if not self.label.strip():
            raise ValueError("BotActionButton.label must not be blank")


class BotConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Shared webhook, verification, and transport settings for chat bot adapters."""

    platform: BotPlatform
    """Target chat platform identifier."""
    webhook_path: str
    """HTTP webhook mount path beginning with a forward slash."""
    verify_signatures: bool = True
    """Whether inbound webhook requests require cryptographic verification."""
    request_timeout_s: float = 15.0
    """Outbound HTTP request timeout in seconds."""
    max_body_bytes: int = 1_048_576
    """Maximum permitted inbound webhook payload size in bytes."""

    def __post_init__(self) -> None:
        """Validate webhook path prefix, positive finite timeout, and payload size limit."""
        if not self.webhook_path.startswith("/"):
            raise ValueError("BotConfig.webhook_path must start with '/'")
        require_positive_finite(self.request_timeout_s, "BotConfig.request_timeout_s")
        require_positive_int(self.max_body_bytes, "BotConfig.max_body_bytes")


class BotVerificationStatus(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Diagnostic status summary produced when verifying a configured bot adapter."""

    platform: BotPlatform
    """Target chat platform identifier."""
    webhook_path: str
    """Configured webhook path for the bot adapter."""
    auth_mode: str
    """Inbound verification mechanism name."""
    ok: bool
    """Whether adapter credentials and verification checks succeeded."""
    detail: str = ""
    """Diagnostic explanation accompanying the verification result."""
    dev_loop_supported: bool = False
    """Whether the adapter supports a local WebSocket or Socket Mode dev loop."""


class BotMessage(msgspec.Struct, frozen=True, kw_only=True):
    """Normalized inbound chat message dispatched from a platform adapter to ``BotRouter``."""

    platform: BotPlatform
    """Originating chat platform identifier."""
    workspace_id: str
    """Platform workspace, guild, or space identifier."""
    channel_id: str
    """Channel, room, or space identifier where the message arrived."""
    user_id: str
    """Platform-scoped sender user identifier."""
    text: str
    """Normalized user message text."""
    thread_id: str | None = None
    """Optional thread identifier isolating conversation history within the channel."""
    message_id: str | None = None
    """Optional platform-assigned message identifier."""
    agent_name: str | None = None
    """Optional target specialist agent name overriding the router default."""
    metadata: dict[str, Any] = msgspec.field(default_factory=dict)
    """Platform-specific metadata attached to the inbound message."""


class BotInteraction(msgspec.Struct, frozen=True, kw_only=True):
    """Normalized inbound interactive action or modal submission from a chat user."""

    platform: BotPlatform
    """Originating chat platform identifier."""
    workspace_id: str
    """Platform workspace, guild, or space identifier."""
    channel_id: str
    """Channel, room, or space identifier where the interaction occurred."""
    user_id: str
    """Platform-scoped user identifier of the caller who triggered the interaction."""
    action_id: str
    """Action or modal callback identifier."""
    kind: BotActionKind = "custom"
    """Semantic interaction classification."""
    value: str = ""
    """Scalar action value associated with the clicked button or selection."""
    thread_id: str | None = None
    """Optional thread identifier scoping the interaction."""
    message_id: str | None = None
    """Optional identifier of the source message containing the interactive component."""
    interaction_id: str | None = None
    """Optional platform-assigned interaction event identifier."""
    interaction_token: str | None = None
    """Optional short-lived token used for deferred follow-up edits."""
    form_values: dict[str, Any] = msgspec.field(default_factory=dict)
    """Submitted modal or card form input values keyed by field identifier."""
    reason: str | None = None
    """Optional user-supplied reason for an approval or rejection decision."""
    metadata: dict[str, Any] = msgspec.field(default_factory=dict)
    """Platform-specific metadata attached to the interaction event."""


class BotResponse(msgspec.Struct, frozen=True, kw_only=True):
    """Platform-neutral outbound reply produced by ``BotRouter``."""

    text: str
    """Assistant reply or prompt text to render."""
    thread_id: str | None = None
    """Optional thread identifier targeting the reply."""
    ephemeral: bool = False
    """Whether the reply should be visible only to the triggering user."""
    replace_original: bool = False
    """Whether the reply should update the originating interactive message in place."""
    actions: tuple[BotActionButton, ...] = ()
    """Interactive action buttons rendered alongside the reply."""
    confirmation_token: str | None = None
    """Pending or resolved confirmation ticket token associated with the response."""
    workflow_run_id: str | None = None
    """Paused or completed workflow run identifier associated with the response."""
    interrupt_id: str | None = None
    """Pending workflow ``RequestInput`` interrupt identifier awaiting user input."""
    interrupt_schema: dict[str, Any] | None = None
    """Compiled JSON schema describing expected input for ``interrupt_id``."""
    metadata: dict[str, Any] = msgspec.field(default_factory=dict)
    """Structured outcome metadata accompanying the response."""


class BotWebhookResponse(msgspec.Struct, frozen=True, kw_only=True):
    """Raw HTTP response returned by a bot adapter webhook handler."""

    status_code: int = 200
    """HTTP response status code."""
    headers: dict[str, str] = msgspec.field(default_factory=lambda: {"content-type": "application/json"})
    """HTTP response headers mapping."""
    body: bytes = b"{}"
    """Serialized HTTP response body bytes."""


def format_bot_owner_id(platform: BotPlatform, workspace_id: str, user_id: str) -> str:
    """Derive a canonical percent-encoded owner isolation key for a chat bot caller."""
    normalized_user = user_id.strip()
    if not normalized_user:
        raise ValueError("Bot user_id must not be blank")
    normalized_workspace = workspace_id.strip() or "dm"
    owner_key = CallerIdentity(
        tenant_id=f"{platform}:{normalized_workspace}",
        user_id=normalized_user,
        auth_scheme="connection",
    ).owner_key()
    if owner_key is None:
        raise ValueError("Bot user_id must not be blank")
    return owner_key


def format_bot_session_id(channel_id: str, thread_id: str | None = None) -> str:
    """Format a channel- and optional thread-scoped session identifier."""
    normalized_channel = channel_id.strip()
    if not normalized_channel:
        raise ValueError("Bot channel_id must not be blank")
    normalized_thread = thread_id.strip() if thread_id is not None else ""
    if normalized_thread:
        return f"{normalized_channel}:{normalized_thread}"
    return normalized_channel


def encode_hitl_action_id(kind: BotActionKind, target_id: str, extra: str = "") -> str:
    """Encode a compact, percent-escaped HITL action identifier for chat components."""
    if not target_id.strip():
        raise ValueError("HITL target_id must not be blank")
    encoded_target = quote(target_id, safe="")
    if kind == "confirmation_approve":
        return f"vtb:confirm:approve:{encoded_target}"
    if kind == "confirmation_reject":
        return f"vtb:confirm:reject:{encoded_target}"
    if kind == "workflow_resume":
        if not extra.strip():
            raise ValueError("workflow_resume action ID requires a non-blank interrupt_id")
        encoded_extra = quote(extra, safe="")
        return f"vtb:workflow:resume:{encoded_target}:{encoded_extra}"
    raise ValueError(f"Unsupported HITL action kind: {kind!r}")


def parse_hitl_action_id(action_id: str) -> tuple[BotActionKind, str, str] | None:
    """Decode a compact HITL action identifier into ``(kind, target_id, extra)``, or ``None``."""
    parts = action_id.split(":")
    if len(parts) == 4 and parts[0] == "vtb" and parts[1] == "confirm":
        if not parts[3]:
            return None
        token = unquote(parts[3])
        if not token.strip():
            return None
        if parts[2] == "approve":
            return ("confirmation_approve", token, "")
        if parts[2] == "reject":
            return ("confirmation_reject", token, "")
        return None
    if len(parts) == 5 and parts[0] == "vtb" and parts[1] == "workflow" and parts[2] == "resume":
        if not parts[3] or not parts[4]:
            return None
        run_id = unquote(parts[3])
        interrupt_id = unquote(parts[4])
        if not run_id.strip() or not interrupt_id.strip():
            return None
        return ("workflow_resume", run_id, interrupt_id)
    return None


@runtime_checkable
class BotAdapter(Protocol):
    """Protocol implemented by native Slack, Discord, and Google Chat bot adapters."""

    @property
    def platform(self) -> BotPlatform:
        """Return the chat platform identifier handled by this adapter."""
        ...

    @property
    def webhook_path(self) -> str:
        """Return the mounted HTTP webhook path for inbound requests."""
        ...

    async def verify_request(self, headers: Mapping[str, str], body: bytes) -> bool:
        """Verify cryptographic signatures or bearer tokens on an inbound request."""
        ...

    async def handle_webhook(self, headers: Mapping[str, str], body: bytes, router: "BotRouter") -> BotWebhookResponse:
        """Validate, decode, and dispatch an inbound webhook payload through ``router``."""
        ...

    async def send_response(
        self,
        channel_id: str,
        response: BotResponse,
        *,
        thread_id: str | None = None,
    ) -> dict[str, Any]:
        """Deliver an outbound ``BotResponse`` to ``channel_id`` and optional ``thread_id``."""
        ...

    async def run_dev_loop(self, router: "BotRouter", *, stop_event: asyncio.Event | None = None) -> None:
        """Run the adapter's local WebSocket or Socket Mode development loop."""
        ...

    async def aclose(self) -> None:
        """Release owned HTTP clients, verifiers, and background tasks."""
        ...
