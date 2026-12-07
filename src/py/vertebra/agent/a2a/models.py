"""Frozen A2A service values with camel-case 0.3 serialization."""

import re
import urllib.parse
from collections.abc import Mapping
from typing import Any, Literal, cast

import msgspec

from vertebra.typing import FrozenCamelizedStruct
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.validation import contains_control_or_whitespace

__all__ = (
    "TERMINAL_A2A_STATES",
    "AgentCapabilities",
    "AgentCard",
    "AgentCardSignature",
    "AgentInterface",
    "AgentProvider",
    "AgentSkill",
    "Artifact",
    "DataPart",
    "FileContent",
    "FilePart",
    "Message",
    "Part",
    "PushNotificationAuthenticationInfo",
    "PushNotificationConfig",
    "Task",
    "TaskArtifactUpdateEvent",
    "TaskPushNotificationConfig",
    "TaskState",
    "TaskStatus",
    "TaskStatusUpdateEvent",
    "TextPart",
)

TaskState = Literal[
    "submitted",
    "working",
    "input-required",
    "auth-required",
    "completed",
    "failed",
    "canceled",
    "rejected",
]

TERMINAL_A2A_STATES: frozenset[TaskState] = frozenset(
    {
        "completed",
        "failed",
        "canceled",
        "rejected",
    }
)


class TextPart(FrozenCamelizedStruct, tag_field="kind", tag="text", frozen=True, kw_only=True):
    """Plain text content item in an A2A message or artifact."""

    text: str = ""
    metadata: dict[str, Any] | None = None
    filename: str | None = None
    media_type: str | None = None

    @property
    def kind(self) -> Literal["text"]:
        """Discriminator kind tag."""
        return "text"


class FileContent(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """File payload or remote URI pointer."""

    data: str | None = None
    uri: str | None = None
    mime_type: str | None = None
    filename: str | None = None


class FilePart(FrozenCamelizedStruct, tag_field="kind", tag="file", frozen=True, kw_only=True):
    """Binary or document file item in an A2A message or artifact."""

    file: FileContent
    metadata: dict[str, Any] | None = None
    filename: str | None = None
    media_type: str | None = None

    @property
    def kind(self) -> Literal["file"]:
        """Discriminator kind tag."""
        return "file"


class DataPart(FrozenCamelizedStruct, tag_field="kind", tag="data", frozen=True, kw_only=True):
    """Structured data dictionary item in an A2A message or artifact."""

    data: Any = msgspec.field(default_factory=dict)
    metadata: dict[str, Any] | None = None
    filename: str | None = None
    media_type: str | None = None

    @property
    def kind(self) -> Literal["data"]:
        """Discriminator kind tag."""
        return "data"


type Part = TextPart | FilePart | DataPart


class Message(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """Message exchanged between caller and agent."""

    message_id: str
    role: Literal["user", "agent"]
    parts: tuple[Part, ...]
    task_id: str | None = None
    context_id: str | None = None
    metadata: dict[str, Any] | None = None
    extensions: tuple[str, ...] = ()
    reference_task_ids: tuple[str, ...] = ()


class Artifact(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """Durable artifact produced during task execution."""

    artifact_id: str
    parts: tuple[Part, ...]
    name: str | None = None
    description: str | None = None
    metadata: dict[str, Any] | None = None
    extensions: tuple[str, ...] = ()


class TaskStatus(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """Current progress and state of an A2A task."""

    state: TaskState
    message: Message | None = None
    timestamp: str | None = None


class Task(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """Immutable representation of an A2A durable task."""

    task_id: str
    status: TaskStatus
    context_id: str | None = None
    artifacts: tuple[Artifact, ...] = ()
    metadata: dict[str, Any] | None = None
    owner_id: str | None = None
    history: tuple[Message, ...] = ()


class TaskStatusUpdateEvent(FrozenCamelizedStruct, tag_field="kind", tag="status", frozen=True, kw_only=True):
    """Streaming event notifying subscribers of a task state transition."""

    task_id: str
    status: TaskStatus
    final: bool = False
    context_id: str | None = None
    metadata: dict[str, Any] | None = None

    @property
    def kind(self) -> Literal["status"]:
        """Discriminator kind tag."""
        return "status"


class TaskArtifactUpdateEvent(FrozenCamelizedStruct, tag_field="kind", tag="artifact", frozen=True, kw_only=True):
    """Streaming event publishing a newly generated or updated task artifact."""

    task_id: str
    artifact: Artifact
    context_id: str | None = None
    metadata: dict[str, Any] | None = None
    append: bool = False
    last_chunk: bool = False

    @property
    def kind(self) -> Literal["artifact"]:
        """Discriminator kind tag."""
        return "artifact"


class PushNotificationAuthenticationInfo(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """Authentication schemes supported by the push notification webhook endpoint."""

    schemes: tuple[str, ...] = ("bearer",)
    credentials: str | None = None


class PushNotificationConfig(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """Configuration for webhook push notification delivery."""

    url: str
    token: str | None = None
    authentication: PushNotificationAuthenticationInfo | None = None
    id: str | None = None


class TaskPushNotificationConfig(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """Task-specific push notification binding."""

    task_id: str
    config: PushNotificationConfig


class A2ASendOptions(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration shared by both A2A message operations."""

    return_immediately: bool = False
    history_length: int | None = None
    accepted_output_modes: tuple[str, ...] = ()
    push_notification_config: PushNotificationConfig | None = None
    metadata: dict[str, Any] | None = None


class A2ATaskPage(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """A page of visible tasks and its cursor metadata."""

    tasks: tuple[Task, ...]
    total_size: int
    page_size: int
    next_page_token: str | None = None


class A2APushConfigPage(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """A page of push configurations for one task."""

    configs: tuple[TaskPushNotificationConfig, ...]
    next_page_token: str | None = None


type A2ATaskUpdate = TaskStatusUpdateEvent | TaskArtifactUpdateEvent
type A2ATaskEvent = Task | A2ATaskUpdate


class AgentInterface(FrozenCamelizedStruct, frozen=True, kw_only=True, omit_defaults=False):
    """Transport interface declaration in an A2A 1.0 AgentCard."""

    url: str = ""
    """Full HTTP(S) endpoint URL or relative route path where the A2A transport is mounted."""
    protocol_binding: Literal["JSONRPC", "GRPC", "HTTP+JSON"] = "JSONRPC"
    """Wire protocol binding (`"JSONRPC"`, `"GRPC"`, or `"HTTP+JSON"`)."""
    protocol_version: str = "1.0"
    """A2A specification version supported by this interface."""
    tenant: str | None = None
    """Optional tenant selector advertised with this binding."""

    def __post_init__(self) -> None:
        """Reject non-HTTP(S) URL schemes on HTTP-based transport interfaces."""
        if self.url and self.protocol_binding != "GRPC":
            _validate_http_url(self.url, field_name="AgentInterface.url", allow_relative=True)
        elif self.url and "://" in self.url:
            _validate_http_url(self.url, field_name="AgentInterface.url", allow_relative=False)


class AgentCapabilities(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """Capabilities advertised by an A2A 1.0 agent."""

    streaming: bool = True
    """Whether `message/stream` and `tasks/resubscribe` SSE streaming are supported."""
    push_notifications: bool = True
    """Whether `tasks/pushNotificationConfig/*` webhook callbacks are supported."""
    extended_card: bool = True
    """Whether `agent/authenticatedExtendedCard` is available to authenticated callers."""


class AgentProvider(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """Organization or author providing the A2A agent."""

    organization: str = ""
    """Name of the organization operating the agent."""
    url: str | None = None
    """Homepage or documentation URL for the provider organization."""

    def __post_init__(self) -> None:
        """Validate provider URL scheme when specified."""
        if self.url is not None and self.url:
            _validate_http_url(self.url, field_name="AgentProvider.url", allow_relative=False)


class AgentSkill(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """Discrete skill capability exposed by an agent."""

    id: str
    """Unique identifier for the skill within the `AgentCard`."""
    name: str
    """Human-readable display name of the skill."""
    description: str = ""
    """Detailed explanation of what the skill accomplishes."""
    tags: tuple[str, ...] = ()
    """Searchable capability keywords categorizing the skill."""
    examples: tuple[str, ...] = ()
    """Sample natural-language prompts demonstrating how to invoke the skill."""


class AgentCardSignature(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """RFC 7515 JWS signature envelope verifying AgentCard authenticity."""

    protected: str
    """Base64url-encoded JWS protected header (`alg`, `kid`, `typ`)."""
    signature: str
    """Base64url-encoded signature over the RFC 8785 JCS-canonicalized `AgentCard`."""
    header: dict[str, Any] | None = None
    """Optional unprotected JWS header parameters."""


class AgentCard(FrozenCamelizedStruct, frozen=True, kw_only=True):
    """A2A 1.0 Agent Card discoverable at /.well-known/agent-card.json."""

    name: str
    """Human-readable agent name."""
    description: str = ""
    """Summary of the agent's purpose and domain expertise."""
    version: str = "1.0"
    """Version string of the published agent card."""
    supported_interfaces: tuple[AgentInterface, ...] = ()
    """Transport endpoints (`JSONRPC`, `GRPC`, `HTTP+JSON`) exposed by the agent."""
    capabilities: AgentCapabilities = msgspec.field(default_factory=AgentCapabilities)
    """Feature flags indicating streaming, push notification, and extended card support."""
    default_input_modes: tuple[str, ...] = ("text", "data")
    """Default input part modalities accepted across skills."""
    default_output_modes: tuple[str, ...] = ("text", "data")
    """Default output part modalities emitted across skills."""
    skills: tuple[AgentSkill, ...] = ()
    """Skills advertised by this agent for peer discovery and tool bridging."""
    provider: AgentProvider | None = None
    """Organization metadata for the agent operator."""
    signatures: tuple[AgentCardSignature, ...] = ()
    """Detached RFC 7515 JWS signatures proving card integrity."""

    def has_explicit_interfaces(self) -> bool:
        """Return whether all declared interfaces already have absolute HTTP(S) URLs."""
        return bool(self.supported_interfaces) and all(
            iface.url.startswith(("http://", "https://")) for iface in self.supported_interfaces
        )

    def resolve_for_request(
        self,
        *,
        route_path: str = "/a2a",
        base_url: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> "AgentCard":
        """Return an AgentCard with auto-populated or dynamically resolved interface URLs.

        When ``supported_interfaces`` is omitted, a default ``JSONRPC`` 1.0
        ``AgentInterface`` is synthesized for ``route_path``. Relative or empty
        interface URLs are resolved against ``base_url`` or the incoming
        ``Forwarded`` / ``X-Forwarded-*`` / ``Host`` request headers.
        """
        if self.has_explicit_interfaces():
            return self

        origin = self._resolve_origin(base_url=base_url, headers=headers)
        normalized_path = "/" + route_path.strip("/")

        if not self.supported_interfaces:
            default_iface = AgentInterface(
                url=f"{origin}{normalized_path}",
                protocol_binding="JSONRPC",
                protocol_version="1.0",
            )
            return msgspec.structs.replace(self, supported_interfaces=(default_iface,))

        resolved: list[AgentInterface] = []
        for iface in self.supported_interfaces:
            if iface.url.startswith(("http://", "https://")):
                resolved.append(iface)
            else:
                rel_path = "/" + iface.url.strip("/") if iface.url.strip("/") else normalized_path
                resolved.append(msgspec.structs.replace(iface, url=f"{origin}{rel_path}"))
        return msgspec.structs.replace(self, supported_interfaces=tuple(resolved))

    def validate_for_path(self, route_path: str = "/a2a") -> None:
        """Validate that the agent card advertises a valid 1.0 JSONRPC interface matching route_path."""
        normalized_path = "/" + route_path.strip("/")
        matched = False

        for iface in self.supported_interfaces:
            if iface.protocol_binding != "JSONRPC":
                continue
            if not re.match(r"^1\.0(\.[0-9]+)?$", iface.protocol_version):
                continue
            if not (iface.url.startswith("http://") or iface.url.startswith("https://")):
                continue
            parsed = urllib.parse.urlparse(iface.url)
            if parsed.path.rstrip("/") == normalized_path or parsed.path.endswith(normalized_path):
                matched = True
                break

        if not matched:
            raise ValueError(
                f"AgentCard '{self.name}' has no supportedInterfaces with JSONRPC 1.0 matching path '{route_path}'"
            )

    def to_dict(self) -> dict[str, Any]:
        """Serialize AgentCard to a camelCase Python dictionary."""
        card = cast("dict[str, Any]", decode_json(encode_json_bytes(self)))
        card.setdefault("version", self.version)
        for interface in card.get("supportedInterfaces", ()):
            if interface.get("tenant") is None:
                interface.pop("tenant", None)
        return card

    def to_json_bytes(self) -> bytes:
        """Serialize AgentCard to canonical JSON bytes."""
        return encode_json_bytes(self.to_dict())

    @staticmethod
    def _resolve_origin(
        *,
        base_url: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> str:
        """Resolve scheme and authority from base_url or HTTP request headers."""
        if base_url and base_url.strip():
            cleaned = base_url.strip().rstrip("/")
            if contains_control_or_whitespace(cleaned):
                raise ValueError("AgentCard base_url must not contain control or whitespace characters")
            has_scheme = "://" in cleaned or (
                _EXPLICIT_SCHEME.match(cleaned) is not None and not cleaned.split(":", 1)[1][:1].isdigit()
            )
            if has_scheme:
                _validate_http_url(cleaned, field_name="AgentCard base_url", allow_relative=False)
                return cleaned
            return f"https://{cleaned}"

        lower: dict[str, str] = {k.lower(): v.strip() for k, v in headers.items() if v} if headers else {}

        forwarded = lower.get("forwarded", "")
        fwd_proto: str | None = None
        fwd_host: str | None = None
        if forwarded:
            first_hop = forwarded.split(",", 1)[0]
            for part in first_hop.split(";"):
                key, _, val = part.strip().partition("=")
                cleaned_val = val.strip().strip('"')
                if key.lower() == "proto" and cleaned_val:
                    fwd_proto = cleaned_val.lower()
                elif key.lower() == "host" and cleaned_val:
                    fwd_host = cleaned_val

        raw_proto = fwd_proto or lower.get("x-forwarded-proto", "").split(",", 1)[0].strip().lower()
        raw_host = (
            fwd_host
            or lower.get("x-forwarded-host", "").split(",", 1)[0].strip()
            or lower.get(":authority", "").strip()
            or lower.get("host", "").split(",", 1)[0].strip()
        )
        if not raw_host:
            return "http://localhost:8000"

        if raw_proto in ("http", "https"):
            scheme = raw_proto
        elif "x-forwarded-host" in lower:
            scheme = "https"
        else:
            scheme = "http"
        return f"{scheme}://{raw_host.rstrip('/')}"


_EXPLICIT_SCHEME = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")
_HTTP_SCHEMES = frozenset({"http", "https"})


def _validate_http_url(url: str, *, field_name: str, allow_relative: bool = False) -> None:
    """Validate that an explicit URL uses ``http`` or ``https`` with a non-empty host."""
    if not url:
        return
    if contains_control_or_whitespace(url):
        msg = f"{field_name} must not contain control or whitespace characters"
        raise ValueError(msg)
    has_scheme = "://" in url or (_EXPLICIT_SCHEME.match(url) is not None and not url.split(":", 1)[1][:1].isdigit())
    if not has_scheme:
        if allow_relative:
            return
        msg = f"{field_name} must use an http or https URL scheme"
        raise ValueError(msg)
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme.lower() not in _HTTP_SCHEMES or not parsed.netloc:
        msg = f"{field_name} must use an http or https URL scheme with a valid host"
        raise ValueError(msg)
