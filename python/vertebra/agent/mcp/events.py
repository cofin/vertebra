"""Native polling and push delivery for the pinned MCP Events Beta extension."""

import asyncio
import binascii
import contextlib
import hmac
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping
from datetime import UTC, datetime
from secrets import token_bytes, token_urlsafe
from threading import Lock
from typing import Any, Protocol, Self, cast, runtime_checkable

import msgspec

from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.cursor import decode_b64url, encode_b64url, paginate_sequence
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, INVALID_REQUEST, JSONRPCError, JSONRPCException
from vertebra.agent.core.validation import require_positive_int
from vertebra.agent.mcp.extensions import ExtensionBinding, ExtensionMethod
from vertebra.agent.mcp.middleware import clone_json
from vertebra.agent.mcp.models import SESSION_CAPACITY_EXHAUSTED, SUPPORTED_PROTOCOL_VERSIONS
from vertebra.agent.mcp.protocol import MCPParameterHeaders, compile_mcp_parameter_headers
from vertebra.utils.serializers import encode_json_sorted

__all__ = [
    "EVENTS_REVISION",
    "EVENTS_SOURCE",
    "MCP_EVENTS_EXTENSION",
    "BoundEventSubscription",
    "EventAuthorizer",
    "EventMatcher",
    "EventNotification",
    "EventOccurrence",
    "EventPoll",
    "EventSource",
    "EventSubscription",
    "EventType",
    "EventsBinding",
    "MemoryEventSource",
    "PushEventSource",
    "PushedEvent",
]

MCP_EVENTS_EXTENSION = "io.modelcontextprotocol/events"
EVENTS_REVISION = "c77b84395eff0ae32f53b0516c2214fe276ed050"
EVENTS_SOURCE = (
    f"https://github.com/modelcontextprotocol/ext-events/blob/{EVENTS_REVISION}/specification/beta/events/events.mdx"
)

type EventAuthorizer = Callable[[str, Mapping[str, Any] | None, AgentContext], bool | Awaitable[bool]]
type EventMatcher = Callable[[EventOccurrence, Mapping[str, Any], AgentContext], bool]


class EventType(msgspec.Struct, frozen=True, kw_only=True):
    """Describe the poll input arguments and delivered payload."""

    name: str
    input_schema: dict[str, Any] = msgspec.field(default_factory=lambda: {"type": "object"})
    payload_schema: dict[str, Any] = msgspec.field(default_factory=lambda: {"type": "object"})
    description: str | None = None


class EventOccurrence(msgspec.Struct, frozen=True, kw_only=True):
    """One immutable event envelope with an upstream-stable deduplication ID."""

    event_id: str
    timestamp: datetime
    data: dict[str, Any]


class EventPoll(msgspec.Struct, frozen=True, kw_only=True):
    """A bounded batch with the source's internal resume position."""

    events: tuple[EventOccurrence, ...]
    position: str | None
    next_poll_ms: int
    truncated: bool = False
    has_more: bool = False


class PushedEvent(msgspec.Struct, frozen=True, kw_only=True):
    """One event occurrence paired with its source-level resume position."""

    event: EventOccurrence
    position: str


class EventNotification(msgspec.Struct, frozen=True, kw_only=True):
    """Signed wire-ready push notification for ``notifications/events/event``."""

    subscription_id: str
    event_id: str
    name: str
    timestamp: datetime
    data: dict[str, Any]
    cursor: str
    truncated: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize the notification payload into the MCP Events wire object."""
        payload: dict[str, Any] = {
            "subscriptionId": self.subscription_id,
            "eventId": self.event_id,
            "name": self.name,
            "timestamp": self.timestamp.astimezone(UTC).isoformat().replace("+00:00", "Z"),
            "data": self.data,
            "cursor": self.cursor,
        }
        if self.truncated:
            payload["truncated"] = True
        return payload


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


@runtime_checkable
class EventSubscription(Protocol):
    """Active push subscription yielding replayed and live events in cursor order."""

    @property
    def position(self) -> str | None:
        """Return the current or initial resume position for this subscription."""
        ...

    @property
    def truncated(self) -> bool:
        """Return whether events before the replay window or maxAgeMs floor were skipped."""
        ...

    def __aiter__(self) -> AsyncIterator[PushedEvent]:
        """Return the async iterator over pushed event occurrences."""
        ...

    async def __anext__(self) -> PushedEvent:
        """Return the next replayed or live event occurrence."""
        ...

    async def aclose(self) -> None:
        """Close the subscription and release backend subscriber handles."""
        ...


@runtime_checkable
class PushEventSource(EventSource, Protocol):
    """Event backend supporting both bounded polling and live push subscriptions."""

    async def subscribe(
        self,
        arguments: Mapping[str, Any],
        context: AgentContext,
        *,
        position: str | None = None,
        max_age_ms: int | None = None,
    ) -> EventSubscription:
        """Open a push subscription starting from now or replaying after ``position``."""
        ...


class _MemoryEventSubscription:
    """Thread-safe async push subscription backed by ``MemoryEventSource``."""

    def __init__(
        self,
        source: "MemoryEventSource",
        *,
        arguments: Mapping[str, Any],
        context: AgentContext,
        position: str,
        truncated: bool,
        max_age_ms: int | None,
        max_queue: int,
    ) -> None:
        self._source = source
        self._arguments = dict(arguments)
        self._context = context
        self._backlog: deque[tuple[int, EventOccurrence]] = deque()
        self._live: deque[tuple[int, EventOccurrence]] = deque()
        self._max_queue = max_queue
        self._queue_lock = Lock()
        self._position = position
        self._truncated = truncated
        self._max_age_ms = max_age_ms
        self._closed = False
        try:
            self._loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            self._loop = None
        self._wakeup = asyncio.Event()

    @property
    def position(self) -> str:
        """Return the current or initial resume position."""
        return self._position

    @property
    def truncated(self) -> bool:
        """Return whether retained history missed events before the replay floor."""
        return self._truncated

    def _set_initial_state(
        self,
        position: str,
        *,
        truncated: bool,
        backlog: deque[tuple[int, EventOccurrence]],
    ) -> None:
        self._position = position
        self._truncated = truncated
        self._backlog = backlog

    def _push(self, sequence: int, event: EventOccurrence) -> None:
        with self._queue_lock:
            if self._closed:
                return
            if len(self._live) >= self._max_queue:
                self._live.popleft()
                self._truncated = True
            self._live.append((sequence, event))
            loop = self._loop
            wakeup = self._wakeup
        self._signal(loop, wakeup)

    def close(self) -> None:
        """Synchronously detach this subscriber from its source and wake any waiter."""
        with self._queue_lock:
            if self._closed:
                return
            self._closed = True
            loop = self._loop
            wakeup = self._wakeup
        self._source._remove_subscriber(self)
        self._signal(loop, wakeup)

    async def aclose(self) -> None:
        """Detach this subscriber from its source."""
        self.close()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> PushedEvent:
        while True:
            with self._queue_lock:
                if self._closed:
                    raise StopAsyncIteration
            if self._backlog:
                sequence, event = self._backlog.popleft()
                pos = self._source._position(sequence)
                self._position = pos
                return PushedEvent(event=event, position=pos)
            item: tuple[int, EventOccurrence] | None = None
            with self._queue_lock:
                if self._closed:
                    raise StopAsyncIteration
                if self._live:
                    item = self._live.popleft()
                else:
                    if self._loop is None:
                        with contextlib.suppress(RuntimeError):
                            self._loop = asyncio.get_running_loop()
                    self._wakeup.clear()
            if item is None:
                await self._wakeup.wait()
                continue
            sequence, event = item
            pos = self._source._position(sequence)
            if self._source._matches is not None and not self._source._matches(
                _clone_event(event), self._arguments, self._context
            ):
                self._position = pos
                continue
            if (
                self._max_age_ms is not None
                and (datetime.now(UTC) - event.timestamp).total_seconds() * 1000 > self._max_age_ms
            ):
                self._position = pos
                continue
            self._position = pos
            return PushedEvent(event=event, position=pos)

    @staticmethod
    def _signal(loop: asyncio.AbstractEventLoop | None, wakeup: asyncio.Event) -> None:
        if loop is None:
            wakeup.set()
            return
        try:
            current = asyncio.get_running_loop()
        except RuntimeError:
            current = None
        if current is loop:
            wakeup.set()
        else:
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(wakeup.set)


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
        max_subscriber_queue: int | None = None,
        max_subscribers: int = 1024,
    ) -> None:
        validated_capacity = require_positive_int(capacity, "capacity")
        validated_next_poll_ms = require_positive_int(next_poll_ms, "next_poll_ms")
        validated_queue_limit = (
            validated_capacity
            if max_subscriber_queue is None
            else require_positive_int(max_subscriber_queue, "max_subscriber_queue")
        )
        validated_max_subscribers = require_positive_int(max_subscribers, "max_subscribers")
        self._records: deque[tuple[int, EventOccurrence]] = deque(maxlen=validated_capacity)
        self._ids: set[str] = set()
        self._subscribers: set[_MemoryEventSubscription] = set()
        self._max_subscriber_queue = validated_queue_limit
        self._max_subscribers = validated_max_subscribers
        self._sequence = 0
        self._epoch = token_urlsafe(12)
        self._lock = Lock()
        self._next_poll_ms = validated_next_poll_ms
        self._matches = matches

    def publish(self, event: EventOccurrence) -> bool:
        """Publish an event once per retention window, notifying active subscribers immediately."""
        raw_data: Any = event.data
        if not event.event_id or event.timestamp.utcoffset() is None or not isinstance(raw_data, dict):
            msg = "Events require an ID, a timezone-aware timestamp, and an object payload"
            raise ValueError(msg)
        stored = _clone_event(event)
        with self._lock:
            if stored.event_id in self._ids:
                return False
            if len(self._records) == self._records.maxlen:
                self._ids.remove(self._records[0][1].event_id)
            self._sequence += 1
            seq = self._sequence
            self._records.append((seq, stored))
            self._ids.add(stored.event_id)
            subscribers = tuple(self._subscribers)
        for subscriber in subscribers:
            subscriber._push(seq, _clone_event(stored))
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

        matched, end_seq, _start_seq, truncated, has_more = self._slice_snapshot(
            snapshot=snapshot,
            latest=latest,
            position=position,
            arguments=arguments,
            context=context,
            max_events=max_events,
            max_age_ms=max_age_ms,
        )
        return EventPoll(
            events=tuple(event for _, event in matched),
            position=self._position(end_seq),
            next_poll_ms=self._next_poll_ms,
            truncated=truncated,
            has_more=has_more,
        )

    async def subscribe(
        self,
        arguments: Mapping[str, Any],
        context: AgentContext,
        *,
        position: str | None = None,
        max_age_ms: int | None = None,
    ) -> EventSubscription:
        """Open a push subscription replaying missed events after ``position`` before live push."""
        if arguments and self._matches is None:
            raise _event_error(INVALID_PARAMS, "This event does not accept subscription arguments")
        with self._lock:
            if len(self._subscribers) >= self._max_subscribers:
                raise _event_error(SESSION_CAPACITY_EXHAUSTED, "Too many active event subscribers")
            latest = self._sequence
            snapshot = tuple(self._records) if position is not None else ()
            subscriber = _MemoryEventSubscription(
                self,
                arguments=arguments,
                context=context,
                position=self._position(latest),
                truncated=False,
                max_age_ms=max_age_ms,
                max_queue=self._max_subscriber_queue,
            )
            self._subscribers.add(subscriber)

        if position is not None:
            matched, _end_seq, start_seq, truncated, _has_more = self._slice_snapshot(
                snapshot=snapshot,
                latest=latest,
                position=position,
                arguments=arguments,
                context=context,
                max_events=None,
                max_age_ms=max_age_ms,
            )
            subscriber._set_initial_state(
                self._position(start_seq),
                truncated=truncated,
                backlog=deque(matched),
            )
        return subscriber

    def _slice_snapshot(
        self,
        *,
        snapshot: tuple[tuple[int, EventOccurrence], ...],
        latest: int,
        position: str,
        arguments: Mapping[str, Any],
        context: AgentContext,
        max_events: int | None,
        max_age_ms: int | None,
    ) -> tuple[list[tuple[int, EventOccurrence]], int, int, bool, bool]:
        epoch, sep, offset = position.partition(":")
        prior: int | None = None
        if epoch == self._epoch and sep == ":":
            with contextlib.suppress(ValueError):
                prior = int(offset)
        if prior is None:
            return [], latest, latest, True, False

        retention_floor = snapshot[0][0] - 1 if snapshot else latest
        truncated = prior < retention_floor
        now = datetime.now(UTC) if max_age_ms is not None else None
        matched: list[tuple[int, EventOccurrence]] = []
        end = max(prior, retention_floor)
        has_more = False
        for sequence, event in snapshot:
            if sequence <= prior:
                continue
            candidate = _clone_event(event) if self._matches is not None else event
            if self._matches is not None and not self._matches(candidate, arguments, context):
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
            if max_events is not None and len(matched) == max_events:
                has_more = True
                break
            matched.append((sequence, candidate if self._matches is not None else _clone_event(event)))
            end = sequence
        start_seq = max(prior, retention_floor) if matched else end
        return matched, end, start_seq, truncated, has_more

    def _remove_subscriber(self, subscriber: _MemoryEventSubscription) -> None:
        with self._lock:
            self._subscribers.discard(subscriber)

    def _position(self, sequence: int) -> str:
        return f"{self._epoch}:{sequence}"


class BoundEventSubscription:
    """Authorized, cursor-signing async iterator over a push ``EventSubscription``."""

    def __init__(
        self,
        *,
        binding: "EventsBinding",
        subscription_id: str,
        name: str,
        arguments: dict[str, Any],
        context: AgentContext,
        signing_key: bytes,
        subscription: EventSubscription,
        cursor: str | None,
        truncated: bool,
    ) -> None:
        self._binding = binding
        self.subscription_id = subscription_id
        self.name = name
        self._arguments = arguments
        self._context = context
        self._signing_key = signing_key
        self._subscription = subscription
        self.cursor = cursor
        self.truncated = truncated
        self._pending_truncated = truncated

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> EventNotification:
        pushed = await self._subscription.__anext__()
        if not await self._binding._authorized(self.name, self._arguments, self._context):
            await self.aclose()
            raise _event_error(_FORBIDDEN, "Event access denied")
        signed_cursor = self._binding._encode_position(pushed.position, self._signing_key)
        self.cursor = signed_cursor
        is_truncated = self._pending_truncated
        self._pending_truncated = False
        return EventNotification(
            subscription_id=self.subscription_id,
            event_id=pushed.event.event_id,
            name=self.name,
            timestamp=pushed.event.timestamp,
            data=pushed.event.data,
            cursor=signed_cursor,
            truncated=is_truncated,
        )

    def close_sync(self) -> None:
        """Close the underlying subscription synchronously when detaching a stream."""
        sync_close = getattr(self._subscription, "close", None)
        if callable(sync_close):
            sync_close()

    async def aclose(self) -> None:
        """Close the underlying backend subscription."""
        await self._subscription.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()


class EventsBinding:
    """Register poll and push sources and bind resume cursors to source and caller."""

    def __init__(
        self,
        sources: Mapping[str, tuple[EventType, EventSource]],
        *,
        authorize: EventAuthorizer,
        cursor_secret: bytes | None = None,
        page_size: int = 50,
        max_events: int = 100,
    ) -> None:
        if not sources or page_size <= 0 or max_events <= 0:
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
            self._sources[name] = (_clone_event_type(event), source)
            self._arguments_headers[name] = compile_mcp_parameter_headers(event.input_schema)
        self._has_push_sources = any(_supports_push(source) for _, source in self._sources.values())
        self._authorize = authorize
        self._secret = token_bytes(32) if cursor_secret is None else cursor_secret
        self._page_size = page_size
        self._max_events = max_events
        self._standalone_subscriptions: dict[str, BoundEventSubscription] = {}

    def binding(self) -> ExtensionBinding:
        """Advertise the implemented delivery modes from explicitly configured sources."""
        methods: dict[str, ExtensionMethod] = {
            "events/list": self.list_events,
            "events/poll": self.poll_events,
        }
        routing_targets: dict[str, str] = {"events/poll": "name"}
        if self._has_push_sources:
            methods["events/subscribe"] = self.subscribe_rpc
            methods["events/unsubscribe"] = self.unsubscribe_rpc
            methods["events/stream"] = self.stream_rpc
            routing_targets["events/subscribe"] = "name"
            routing_targets["events/stream"] = "name"
        return ExtensionBinding(
            identifier=MCP_EVENTS_EXTENSION,
            revision=EVENTS_REVISION,
            source=EVENTS_SOURCE,
            protocol_versions=SUPPORTED_PROTOCOL_VERSIONS,
            methods=methods,
            routing_targets=routing_targets,
            parameter_headers=self._parameter_headers,
            event_binding=self,
        )

    async def list_events(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """List the permitted events with their supported delivery modes."""
        cursor = _cursor_value(params.get("cursor"))
        visible = [
            (event, source)
            for name, (event, source) in self._sources.items()
            if await self._authorized(name, None, context)
        ]
        page = paginate_sequence(visible, cursor, self._page_size)
        events = [
            {
                "name": event.name,
                "inputSchema": clone_json(event.input_schema),
                "payloadSchema": clone_json(event.payload_schema),
                "delivery": ["poll", "push"] if _supports_push(source) else ["poll"],
                **({"description": event.description} if event.description is not None else {}),
            }
            for event, source in page.items
        ]
        result: dict[str, Any] = {"resultType": "complete", "events": events}
        if page.next_cursor is not None:
            result["nextCursor"] = page.next_cursor
        return result

    async def poll_events(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Authorize, resume and return one batch with the pinned poll envelope."""
        name, arguments, source, position, max_age, signing_key = await self._resolve_request(params, context)
        limit = params.get("maxEvents", self._max_events)
        if type(limit) is not int or limit <= 0:
            raise _event_error(INVALID_PARAMS, "maxEvents must be a positive integer")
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

    async def subscribe_events(
        self,
        name: str,
        context: AgentContext,
        *,
        arguments: Mapping[str, Any] | None = None,
        cursor: str | None = None,
        max_age_ms: int | None = None,
        subscription_id: str | None = None,
    ) -> BoundEventSubscription:
        """Open an authorized, cursor-resumable push subscription directly from Python."""
        params: dict[str, Any] = {"name": name, "arguments": dict(arguments or {})}
        if cursor is not None:
            params["cursor"] = cursor
        if max_age_ms is not None:
            params["maxAgeMs"] = max_age_ms
        return await self.subscribe_events_from_params(params, context, subscription_id=subscription_id)

    async def stream_events(
        self,
        name: str,
        context: AgentContext,
        *,
        arguments: Mapping[str, Any] | None = None,
        cursor: str | None = None,
        max_age_ms: int | None = None,
        subscription_id: str | None = None,
    ) -> AsyncGenerator[EventNotification]:
        """Async generator yielding signed push notifications until closed or cancelled."""
        subscription = await self.subscribe_events(
            name,
            context,
            arguments=arguments,
            cursor=cursor,
            max_age_ms=max_age_ms,
            subscription_id=subscription_id,
        )
        try:
            async for notification in subscription:
                yield notification
        finally:
            await subscription.aclose()

    async def subscribe_events_from_params(
        self,
        params: Mapping[str, Any],
        context: AgentContext,
        *,
        subscription_id: str | None = None,
    ) -> BoundEventSubscription:
        """Validate wire subscription parameters and open a push subscription."""
        name, arguments, source, position, max_age, signing_key = await self._resolve_request(params, context)
        if not _supports_push(source):
            raise _event_error(INVALID_PARAMS, "Event source does not support push delivery")
        push_source = cast("PushEventSource", source)
        backend_sub = await push_source.subscribe(arguments, context, position=position, max_age_ms=max_age)
        sub_id = subscription_id or f"evsub-{token_urlsafe(12)}"
        initial_position = backend_sub.position
        initial_cursor = self._encode_position(initial_position, signing_key) if initial_position is not None else None
        return BoundEventSubscription(
            binding=self,
            subscription_id=sub_id,
            name=name,
            arguments=arguments,
            context=context,
            signing_key=signing_key,
            subscription=backend_sub,
            cursor=initial_cursor,
            truncated=backend_sub.truncated,
        )

    async def subscribe_rpc(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Handle standalone ``events/subscribe`` calls outside ``MCPCore``."""
        sub = await self.subscribe_events_from_params(params, context)
        self._standalone_subscriptions[sub.subscription_id] = sub
        return {
            "resultType": "complete",
            "subscriptionId": sub.subscription_id,
            "delivery": "push",
            "cursor": sub.cursor,
            "truncated": sub.truncated,
        }

    async def unsubscribe_rpc(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Handle standalone ``events/unsubscribe`` calls outside ``MCPCore``."""
        del context
        sub_id = params.get("subscriptionId")
        if not isinstance(sub_id, str) or not sub_id:
            raise _event_error(INVALID_PARAMS, "A subscriptionId is required")
        sub = self._standalone_subscriptions.pop(sub_id, None)
        if sub is None:
            raise _event_error(INVALID_PARAMS, "Unknown event subscription")
        await sub.aclose()
        return {"resultType": "complete", "subscriptionId": sub_id, "unsubscribed": True}

    async def stream_rpc(self, params: Mapping[str, Any], context: AgentContext) -> dict[str, Any]:
        """Reject non-streaming ``events/stream`` calls that did not negotiate SSE."""
        del params, context
        raise _event_error(INVALID_REQUEST, "events/stream requires an SSE stream transport")

    async def _resolve_request(
        self, params: Mapping[str, Any], context: AgentContext
    ) -> tuple[str, dict[str, Any], EventSource, str | None, int | None, bytes]:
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
        max_age = params.get("maxAgeMs")
        if max_age is not None and (type(max_age) is not int or max_age < 0):
            raise _event_error(INVALID_PARAMS, "maxAgeMs must be a non-negative integer")
        signing_key = self._key(name, arguments, context)
        position = self._decode_position(cursor, signing_key) if cursor is not None else None
        return name, arguments, source, position, max_age, signing_key

    def _parameter_headers(self, method: str, name: str) -> MCPParameterHeaders:
        return (
            self._arguments_headers.get(name, ())
            if method in ("events/poll", "events/subscribe", "events/stream")
            else ()
        )

    async def _authorized(self, name: str, arguments: Mapping[str, Any] | None, context: AgentContext) -> bool:
        if not context.identity.is_authenticated:
            return False
        return await maybe_await(self._authorize(name, arguments, context))

    def _key(self, name: str, arguments: dict[str, Any], context: AgentContext) -> bytes:
        identity = context.identity
        principal = identity.user_id or identity.email or identity.client_cert_subject
        scope = encode_json_sorted([identity.tenant_id, principal, name, arguments])
        return hmac.digest(self._secret, b"mcp-events/v1:" + scope, "sha256")

    @staticmethod
    def _encode_position(position: str, key: bytes) -> str:
        raw = position.encode()
        return encode_b64url(hmac.digest(key, raw, "sha256") + raw)

    @staticmethod
    def _decode_position(cursor: str, key: bytes) -> str:
        try:
            raw = decode_b64url(cursor, validate=True)
            position = raw[32:].decode()
        except (binascii.Error, UnicodeError, ValueError) as exc:
            raise _event_error(INVALID_PARAMS, _INVALID_CURSOR) from exc
        if not hmac.compare_digest(cursor, EventsBinding._encode_position(position, key)):
            raise _event_error(INVALID_PARAMS, _INVALID_CURSOR)
        return position


_INVALID_CURSOR = "Invalid event cursor for this subscription"
_NOT_FOUND = -32023
_FORBIDDEN = -32024
_MAX_CURSOR_SIZE = 8192


def _clone_event(event: EventOccurrence) -> EventOccurrence:
    return msgspec.structs.replace(event, data=clone_json(event.data))


def _clone_event_type(event: EventType) -> EventType:
    return msgspec.structs.replace(
        event,
        input_schema=clone_json(event.input_schema),
        payload_schema=clone_json(event.payload_schema),
    )


def _supports_push(source: EventSource) -> bool:
    return callable(getattr(source, "subscribe", None))


def _cursor_value(value: Any) -> str | None:
    if value is not None and (not isinstance(value, str) or not value or len(value) > _MAX_CURSOR_SIZE):
        raise _event_error(INVALID_PARAMS, "Invalid event cursor")
    return value


def _event_error(code: int, message: str, data: dict[str, Any] | None = None) -> JSONRPCException:
    return JSONRPCException(JSONRPCError(code=code, message=message, data=data))
