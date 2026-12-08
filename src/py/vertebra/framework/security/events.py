"""Secret-free security audit event records, sink protocols, and fail-safe emission helpers."""

from __future__ import annotations

import logging
import threading
from collections import deque
from datetime import UTC, datetime
from typing import Any, Protocol, runtime_checkable

import msgspec

from vertebra.utils.validation import FrozenDict

__all__ = (
    "MemorySecurityEventSink",
    "NoOpSecurityEventSink",
    "SecurityEvent",
    "SecurityEventSink",
    "emit_security_event",
)


class SecurityEvent(msgspec.Struct, frozen=True, kw_only=True):
    """Secret-free observational or durable audit record for a security decision or mutation."""

    event_id: str
    occurred_at: datetime
    operation: str
    outcome: str
    account_id: str | None = None
    principal_id: str | None = None
    mechanism: str | None = None
    session_id: str | None = None
    family_id: str | None = None
    correlation: FrozenDict[str, Any] = msgspec.field(default_factory=lambda: _empty_correlation())

    def __post_init__(self) -> None:
        """Validate identifiers, normalize ``occurred_at`` to UTC, and freeze ``correlation``."""
        if not self.event_id.strip():
            msg = "SecurityEvent.event_id must be non-empty text"
            raise ValueError(msg)
        if not self.operation.strip():
            msg = "SecurityEvent.operation must be non-empty text"
            raise ValueError(msg)
        if not self.outcome.strip():
            msg = "SecurityEvent.outcome must be non-empty text"
            raise ValueError(msg)
        if self.occurred_at.tzinfo is None or self.occurred_at.utcoffset() is None:
            msg = "SecurityEvent.occurred_at must be a timezone-aware datetime"
            raise ValueError(msg)
        utc_occurred = self.occurred_at.astimezone(UTC)
        if utc_occurred is not self.occurred_at:
            msgspec.structs.force_setattr(self, "occurred_at", utc_occurred)
        frozen = FrozenDict.from_mapping(self.correlation)
        if frozen is not self.correlation:
            msgspec.structs.force_setattr(self, "correlation", frozen)


@runtime_checkable
class SecurityEventSink(Protocol):
    """Asynchronous sink for recording secret-free security audit events."""

    async def emit(self, event: SecurityEvent) -> None:
        """Persist or forward one sanitized security event."""
        ...


class NoOpSecurityEventSink:
    """Default sink that discards observational security events."""

    __slots__ = ()

    async def emit(self, event: SecurityEvent) -> None:
        """Discard ``event`` without side effects."""
        _ = event


class MemorySecurityEventSink:
    """Thread-safe in-memory security event sink for testing and local inspection."""

    __slots__ = ("_events", "_lock", "_max_events")

    def __init__(self, *, max_events: int | None = None) -> None:
        """Initialize an empty in-memory sink with optional FIFO capacity bound.

        Args:
            max_events: Maximum retained events, or ``None`` for unbounded retention.

        Raises:
            ValueError: When ``max_events`` is provided and less than 1.
        """
        if max_events is not None and (type(max_events) is not int or max_events < 1):
            msg = "MemorySecurityEventSink.max_events must be a positive integer"
            raise ValueError(msg)
        self._max_events = max_events
        self._events: deque[SecurityEvent] = deque(maxlen=max_events)
        self._lock = threading.Lock()

    @property
    def events(self) -> tuple[SecurityEvent, ...]:
        """Immutable snapshot tuple of recorded security events in arrival order."""
        with self._lock:
            return tuple(self._events)

    async def emit(self, event: SecurityEvent) -> None:
        """Append ``event`` to the in-memory buffer."""
        with self._lock:
            self._events.append(event)

    def clear(self) -> None:
        """Remove all recorded events from the sink."""
        with self._lock:
            self._events.clear()

    def __len__(self) -> int:
        """Return the number of currently retained events."""
        with self._lock:
            return len(self._events)


async def emit_security_event(sink: SecurityEventSink | None, event: SecurityEvent) -> None:
    """Forward an observational ``SecurityEvent`` without allowing sink failures to abort auth decisions.

    Args:
        sink: Target ``SecurityEventSink``, or ``None`` when auditing is disabled.
        event: Sanitized security event describing an already-settled decision.
    """
    if sink is None:
        return
    try:
        await sink.emit(event)
    except Exception:
        _logger.exception("Security event sink failed for operation %r", event.operation)


_EMPTY_CORRELATION: FrozenDict[str, Any] = FrozenDict()
_logger = logging.getLogger(__name__)


def _empty_correlation() -> FrozenDict[str, Any]:
    """Return an empty immutable correlation mapping."""
    return _EMPTY_CORRELATION
