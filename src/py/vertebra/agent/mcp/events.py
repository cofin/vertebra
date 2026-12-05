"""Native polling subset of the pinned MCP Events Beta extension."""

import base64
import binascii
import hmac
import inspect
from collections import deque
from collections.abc import Awaitable, Callable, Mapping
from copy import deepcopy
from datetime import UTC, datetime
from secrets import token_bytes, token_urlsafe
from threading import Lock
from typing import Any, Protocol

import msgspec

from vertebra.agent.core._validation import require_positive_int
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException
from vertebra.agent.mcp.extensions import ExtensionBinding
from vertebra.agent.mcp.protocol import MCPParameterHeaders, compile_mcp_parameter_headers
from vertebra.utils.serializers import encode_json_sorted

MCP_EVENTS_EXTENSION = "io.modelcontextprotocol/events"
EVENTS_REVISION = "c77b84395eff0ae32f53b0516c2214fe276ed050"
EVENTS_SOURCE = (
    f"https://github.com/modelcontextprotocol/ext-events/blob/{EVENTS_REVISION}/specification/beta/events/events.mdx"
)
_INVALID_CURSOR = "Invalid event cursor for this subscription"
_NOT_FOUND = -32023
_FORBIDDEN = -32024
_MAX_CURSOR_SIZE = 8192

type EventAuthorizer = Callable[[str, Mapping[str, Any] | None, AgentContext], bool | Awaitable[bool]]
type EventMatcher = Callable[[EventOccurrence, Mapping[str, Any], AgentContext], bool]


class EventType(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Describe the poll input arguments and delivered payload."""

    name: str
    input_schema: dict[str, Any] = msgspec.field(default_factory=lambda: {"type": "object"})
    payload_schema: dict[str, Any] = msgspec.field(default_factory=lambda: {"type": "object"})
    description: str | None = None


class EventOccurrence(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """One immutable event envelope with an upstream-stable deduplication ID."""

    event_id: str
    timestamp: datetime
    data: dict[str, Any]


class EventPoll(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """A bounded batch with the source's internal resume position."""

    events: tuple[EventOccurrence, ...]
    position: str | None
    next_poll_ms: int
    truncated: bool = False
    has_more: bool = False


class EventSource(Protocol):
    """Application-owned event backend that validates filters and enforces bounds."""

    async def poll(
        self,
        arguments: Mapping[str, Any],
        context: AgentContext,
        *,
        position: str | None,
        max_events: int,
        max_age_ms: int | None,
    ) -> EventPoll:
        """Poll a subscription, treating an absent position as start from now."""
        ...


class MemoryEventSource:
    """Keep a bounded local event log for explicitly published workflow events.

    Register a distinct source per event type. The matcher applies the hosted
    application's filtering and event-level access policy. The event ID remains
    stable across subscriptions and is deduplicated within retained history.
    """

    def __init__(
        self,
        *,
        capacity: int = 512,
        next_poll_ms: int = 1000,
        matches: EventMatcher | None = None,
    ) -> None:
        validated_capacity = require_positive_int(capacity, "capacity")
        validated_next_poll_ms = require_positive_int(next_poll_ms, "next_poll_ms")
        self._records: deque[tuple[int, EventOccurrence]] = deque(maxlen=validated_capacity)
        self._ids: set[str] = set()
        self._sequence = 0
        self._epoch = token_urlsafe(12)
        self._lock = Lock()
        self._next_poll_ms = validated_next_poll_ms
        self._matches = matches

    def publish(self, event: EventOccurrence) -> bool:
        """Publish an event once per retention window, returning whether it was appended."""
        if not event.event_id or event.timestamp.utcoffset() is None or not isinstance(event.data, dict):
            msg = "Events require an ID, a timezone-aware timestamp, and an object payload"
            raise ValueError(msg)
        stored = deepcopy(event)
        with self._lock:
            if stored.event_id in self._ids:
                return False
            if len(self._records) == self._records.maxlen:
                self._ids.remove(self._records[0][1].event_id)
            self._sequence += 1
            self._records.append((self._sequence, stored))
            self._ids.add(stored.event_id)
        return True

    async def poll(
        self,
        arguments: Mapping[str, Any],
        context: AgentContext,
        *,
        position: str | None,
        max_events: int,
        max_age_ms: int | None,
    ) -> EventPoll:
        """Snapshot history and apply the optional age and application filters."""
        if arguments and self._matches is None:
            raise _event_error(INVALID_PARAMS, "This event does not accept subscription arguments")
        with self._lock:
            latest = self._sequence
            if position is None:
                return EventPoll(events=(), position=self._position(latest), next_poll_ms=self._next_poll_ms)
            snapshot = tuple(self._records)

        epoch, _, offset = position.partition(":")
        if epoch != self._epoch:
            return EventPoll(
                events=(),
                position=self._position(latest),
                next_poll_ms=self._next_poll_ms,
                truncated=True,
            )
        prior = int(offset)
        retention_floor = snapshot[0][0] - 1 if snapshot else latest
        truncated = prior < retention_floor
        now = datetime.now(UTC) if max_age_ms is not None else None
        events: list[EventOccurrence] = []
        end = max(prior, retention_floor)
        has_more = False
        for sequence, event in snapshot:
            if sequence <= prior:
                continue
            if self._matches is not None and not self._matches(deepcopy(event), arguments, context):
                end = sequence
                continue
            if (
                now is not None
                and max_age_ms is not None
                and (now - event.timestamp).total_seconds() * 1000 > max_age_ms
            ):
                end = sequence
                truncated = True
                continue
            if len(events) == max_events:
                has_more = True
                break
            events.append(deepcopy(event))
            end = sequence
        return EventPoll(
            events=tuple(events),
            position=self._position(end),
            next_poll_ms=self._next_poll_ms,
            truncated=truncated,
            has_more=has_more,
        )

    def _position(self, sequence: int) -> str:
        return f"{self._epoch}:{sequence}"


class EventsBinding:
    """Register selected poll sources and bind resume cursors to source and caller."""

    def __init__(
        self,
        sources: Mapping[str, tuple[EventType, EventSource]],
        *,
        authorize: EventAuthorizer,
        cursor_secret: bytes | None = None,
        page_size: int = 50,
        max_events: int = 100,
    ) -> None:
        if not sources or not callable(authorize) or page_size <= 0 or max_events <= 0:
            msg = "Events require poll sources, authorization, and positive result bounds"
            raise ValueError(msg)
        if cursor_secret is not None and len(cursor_secret) < 32:
            msg = "Event cursor secrets must contain at least 32 bytes"
            raise ValueError(msg)
        self._sources: dict[str, tuple[EventType, EventSource]] = {}
        self._arguments_headers: dict[str, MCPParameterHeaders] = {}
        for name, (event, source) in sorted(sources.items()):
            if not name.strip() or name != event.name or not callable(getattr(source, "poll", None)):
                msg = "Each registered event requires a name and an implemented poll source"
                raise ValueError(msg)
            self._sources[name] = (deepcopy(event), source)
            self._arguments_headers[name] = compile_mcp_parameter_headers(event.input_schema)
        self._authorize = authorize
        self._secret = token_bytes(32) if cursor_secret is None else cursor_secret
        self._page_size = page_size
        self._max_events = max_events

    def binding(self) -> ExtensionBinding:
        """Advertise the implemented modes from explicitly configured sources."""
        return ExtensionBinding(
            identifier=MCP_EVENTS_EXTENSION,
            revision=EVENTS_REVISION,
            source=EVENTS_SOURCE,
            methods={"events/list": self.list_events, "events/poll": self.poll_events},
            routing_targets={"events/poll": "name"},
            parameter_headers=self._parameter_headers,
        )

    def _parameter_headers(self, method: str, name: str) -> MCPParameterHeaders:
        return self._arguments_headers.get(name, ()) if method == "events/poll" else ()

    async def list_events(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """List the permitted pollable events."""
        cursor = _cursor_value(params.get("cursor"))
        visible = [event for name, (event, _) in self._sources.items() if await self._authorized(name, None, context)]
        page = paginate_sequence(visible, cursor, self._page_size)
        events = [
            {
                "name": event.name,
                "inputSchema": deepcopy(event.input_schema),
                "payloadSchema": deepcopy(event.payload_schema),
                "delivery": ["poll"],
                **({"description": event.description} if event.description is not None else {}),
            }
            for event in page.items
        ]
        result: dict[str, Any] = {"resultType": "complete", "events": events}
        if page.next_cursor is not None:
            result["nextCursor"] = page.next_cursor
        return result

    async def poll_events(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Authorize, resume and return one batch with the pinned poll envelope."""
        name = params.get("name")
        if not isinstance(name, str) or not name:
            raise _event_error(INVALID_PARAMS, "An event name is required")
        registered = self._sources.get(name)
        if registered is None:
            raise _event_error(_NOT_FOUND, "Unknown event type", {"kind": "event"})
        arguments = params.get("arguments", {})
        if not isinstance(arguments, dict):
            raise _event_error(INVALID_PARAMS, "Event arguments must be an object")
        if not await self._authorized(name, arguments, context):
            raise _event_error(_FORBIDDEN, "Event access denied")
        _, source = registered
        cursor = _cursor_value(params.get("cursor"))
        limit = params.get("maxEvents", self._max_events)
        max_age = params.get("maxAgeMs")
        if type(limit) is not int or limit <= 0:
            raise _event_error(INVALID_PARAMS, "maxEvents must be a positive integer")
        if max_age is not None and (type(max_age) is not int or max_age < 0):
            raise _event_error(INVALID_PARAMS, "maxAgeMs must be a non-negative integer")
        signing_key = self._key(name, arguments, context)
        position = self._decode_position(cursor, signing_key) if cursor is not None else None
        page = await source.poll(
            arguments, context, position=position, max_events=min(limit, self._max_events), max_age_ms=max_age
        )
        return {
            "resultType": "complete",
            "events": [
                {
                    "eventId": event.event_id,
                    "name": name,
                    "timestamp": event.timestamp.astimezone(UTC).isoformat().replace("+00:00", "Z"),
                    "data": event.data,
                }
                for event in page.events
            ],
            "cursor": self._encode_position(page.position, signing_key) if page.position is not None else None,
            "truncated": page.truncated,
            "hasMore": page.has_more,
            "nextPollMs": page.next_poll_ms,
        }

    async def _authorized(self, name: str, arguments: Mapping[str, Any] | None, context: AgentContext) -> bool:
        if not context.identity.is_authenticated:
            return False
        decision = self._authorize(name, arguments, context)
        return await decision if inspect.isawaitable(decision) else decision

    def _key(self, name: str, arguments: dict[str, Any], context: AgentContext) -> bytes:
        identity = context.identity
        principal = identity.user_id or identity.email or identity.client_cert_subject
        scope = encode_json_sorted([identity.tenant_id, principal, name, arguments])
        return hmac.digest(self._secret, b"mcp-events/v1:" + scope, "sha256")

    @staticmethod
    def _encode_position(position: str, key: bytes) -> str:
        raw = position.encode()
        return base64.urlsafe_b64encode(hmac.digest(key, raw, "sha256") + raw).decode("ascii").rstrip("=")

    @staticmethod
    def _decode_position(cursor: str, key: bytes) -> str:
        try:
            raw = base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True)
            position = raw[32:].decode()
        except (binascii.Error, UnicodeError, ValueError) as exc:
            raise _event_error(INVALID_PARAMS, _INVALID_CURSOR) from exc
        if not hmac.compare_digest(cursor, EventsBinding._encode_position(position, key)):
            raise _event_error(INVALID_PARAMS, _INVALID_CURSOR)
        return position


def _cursor_value(value: Any) -> str | None:
    if value is not None and (not isinstance(value, str) or not value or len(value) > _MAX_CURSOR_SIZE):
        raise _event_error(INVALID_PARAMS, "Invalid event cursor")
    return value


def _event_error(code: int, message: str, data: dict[str, Any] | None = None) -> JSONRPCException:
    return JSONRPCException(JSONRPCError(code=code, message=message, data=data))


__all__ = [
    "EVENTS_REVISION",
    "EVENTS_SOURCE",
    "MCP_EVENTS_EXTENSION",
    "EventAuthorizer",
    "EventOccurrence",
    "EventPoll",
    "EventSource",
    "EventType",
    "EventsBinding",
    "MemoryEventSource",
]
