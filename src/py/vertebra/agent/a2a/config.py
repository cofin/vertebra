"""Configuration struct for the Agent-to-Agent (A2A) 1.0 service."""

import re
from typing import Any

import msgspec

from vertebra.agent.a2a.models import AgentCard
from vertebra.agent.a2a.policy import FileUriPolicy
from vertebra.agent.a2a.push import PushNotificationDispatcher
from vertebra.agent.a2a.tasks import A2ATaskStore
from vertebra.agent.core.sse import SseStreamBroker
from vertebra.agent.core.validation import require_positive_int
from vertebra.cache.keys import parse_url_scheme

__all__ = ("A2AConfig",)


class A2AConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration options for the A2A 1.0 service."""

    path: str = "/a2a"
    """HTTP route path where the A2A JSON-RPC endpoint is mounted."""
    base_url: str | None = None
    """Optional public origin (`https://agents.example.com`) for `AgentCard` interfaces; derived dynamically from request headers when `None`."""
    agent_card_path: str = "/.well-known/agent-card.json"
    """Well-known discovery route serving the public `AgentCard` JSON."""
    agent_card: AgentCard | None = None
    """Public `AgentCard` advertised at `agent_card_path`."""
    card_secret: str | None = None
    """Optional signing secret or key material used to verify/sign the `AgentCard`."""
    extended_card: AgentCard | None = None
    """Authenticated extended `AgentCard` returned by `agent/authenticatedExtendedCard` and `agent/getAuthenticatedExtendedCard`."""
    enable_streaming: bool = True
    """Allow `message/stream` and `tasks/resubscribe` SSE event streams."""
    enable_push_notifications: bool = True
    """Enable webhook registration and delivery via `PushNotificationDispatcher`."""
    enable_rest: bool = True
    """Expose and advertise dual-version `0.3.0`/`1.0` HTTP+JSON REST routes alongside JSON-RPC."""
    allow_insecure_webhooks: bool = False
    """Allow plain HTTP or loopback/private-network webhook URLs (for local testing only)."""
    max_tasks: int = 10000
    """Maximum number of tasks retained in `A2ATaskStore` before LRU eviction."""
    task_ttl_seconds: int = 86400
    """Time-to-live in seconds (`24 hours` default) for retained task records."""
    cache_url: str | None = None
    """Optional `vertebra.cache` backend URL for distributed A2A tasks, push configs, and SSE replay."""
    task_store: A2ATaskStore | None = None
    """Optional pre-configured A2A task store overriding `cache_url` and in-memory defaults."""
    push_dispatcher: PushNotificationDispatcher | None = None
    """Optional pre-configured push notification dispatcher overriding `cache_url` and defaults."""
    stream_broker: SseStreamBroker | None = None
    """Optional pre-configured SSE stream broker overriding `cache_url` and in-memory defaults."""
    tenant_header: str | None = "X-A2A-Tenant"
    """HTTP header name inspected as a fallback tenant selector when neither URL path nor payload specifies a tenant; `None` disables header fallback."""
    agent_card_route_opt: dict[str, Any] = msgspec.field(default_factory=dict)
    """Optional route-level `opt` metadata applied to the mounted Agent Card discovery route."""
    file_uri_policy: FileUriPolicy | None = None
    """Fail-closed policy governing external file URIs in A2A messages, artifacts, and tool payloads."""

    def __post_init__(self) -> None:
        """Validate cache URL scheme, tenant header token, and positive integer task limits."""
        if self.file_uri_policy is None:
            msgspec.structs.force_setattr(self, "file_uri_policy", FileUriPolicy())
        if self.cache_url is not None:
            parse_url_scheme(self.cache_url)
        require_positive_int(self.max_tasks, "A2AConfig.max_tasks")
        require_positive_int(self.task_ttl_seconds, "A2AConfig.task_ttl_seconds")
        if self.tenant_header is not None and _HTTP_HEADER_TOKEN_RE.fullmatch(self.tenant_header) is None:
            msg = f"A2AConfig.tenant_header must be None or a valid HTTP header token, got {self.tenant_header!r}"
            raise ValueError(msg)


_HTTP_HEADER_TOKEN_RE: re.Pattern[str] = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")
