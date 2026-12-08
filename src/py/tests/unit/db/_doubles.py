"""Shared database unit-test doubles and sync/async settling helper."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Literal, Self, cast

from vertebra.db import AsyncAlloyDBDialer, ChangeEvent
from vertebra.db.driver.capabilities import NotificationEvent

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Generator, Sequence
    from types import TracebackType

__all__ = (
    "AsyncRecordingBroker",
    "ConformingAsyncChangeSource",
    "ConformingNotificationSource",
    "CountingAwaitable",
    "CountingClient",
    "FakeReader",
    "FakeWriter",
    "RecordingBroker",
    "RecordingLease",
    "RecordingLeaseGrant",
    "settle",
)


async def settle[T](mode: Literal["sync", "async"], value: T | Awaitable[T]) -> T:
    """Resolve a sync return value or await an async result based strictly on ``mode``."""
    if mode == "async":
        return await cast("Awaitable[T]", value)
    return cast("T", value)


class RecordingLease:
    """Lease handle carrying slot and generation identifiers for recording broker tests."""

    def __init__(
        self,
        broker: RecordingBroker | AsyncRecordingBroker,
        slot_index: int = 0,
        generation: int = 1,
    ) -> None:
        self._broker = broker
        self.slot_index = slot_index
        self.generation = generation

    def release(self) -> None:
        """Release this lease handle back to its recording broker."""
        self._broker.release(self.slot_index, self.generation)


class RecordingLeaseGrant(RecordingLease):
    """Lease grant returned by recording brokers with explicit slot and generation identifiers."""


class RecordingBroker:
    """Synchronous broker double recording lease, event, pub/sub, and invalidation calls."""

    def __init__(self, *, refuse: bool = False) -> None:
        self.refuse = refuse
        self.acquire_calls: list[tuple[str | None, int | None]] = []
        self.release_calls: list[tuple[int, int]] = []
        self.events: list[str] = []
        self.published: list[tuple[str, bytes]] = []
        self.invalidated: list[list[str]] = []
        self._next_slot = 0

    def acquire(
        self,
        *,
        bind_key: str | None = "default",
        worker_id: int | None = None,
    ) -> RecordingLeaseGrant | None:
        """Record an acquire attempt and return ``None`` on refusal or a lease grant."""
        self.acquire_calls.append((bind_key, worker_id))
        self.events.append("acquire")
        if self.refuse:
            return None
        self._next_slot += 1
        return RecordingLeaseGrant(self, slot_index=self._next_slot, generation=1)

    def release(self, slot_index: int, generation: int) -> None:
        """Record a release call for the given slot and generation."""
        self.release_calls.append((slot_index, generation))
        self.events.append("release")

    def quarantine(self, lease: Any, /) -> None:
        """Record quarantine for ``SyncBrokerLeaseSource`` protocol conformance."""
        _ = lease

    def publish(self, channel: str, payload: bytes) -> None:
        """Record a published message on ``channel``."""
        self.published.append((channel, bytes(payload)))

    def publish_invalidation(self, keys: Sequence[str]) -> None:
        """Record an invalidation push batch."""
        self.invalidated.append(list(keys))


class AsyncRecordingBroker:
    """Asynchronous broker double whose ``acquire`` and ``quarantine`` are coroutines."""

    def __init__(self, *, refuse: bool = False) -> None:
        self.refuse = refuse
        self.acquire_calls: list[tuple[str | None, int | None]] = []
        self.release_calls: list[tuple[int, int]] = []
        self.events: list[str] = []
        self.published: list[tuple[str, bytes]] = []
        self.invalidated: list[list[str]] = []
        self._next_slot = 0

    async def acquire(
        self,
        *,
        bind_key: str | None = "default",
        worker_id: int | None = None,
    ) -> RecordingLeaseGrant | None:
        """Record an async acquire attempt and return ``None`` on refusal or a lease grant."""
        await asyncio.sleep(0)
        self.acquire_calls.append((bind_key, worker_id))
        self.events.append("acquire")
        if self.refuse:
            return None
        self._next_slot += 1
        return RecordingLeaseGrant(self, slot_index=self._next_slot, generation=1)

    def release(self, slot_index: int, generation: int) -> None:
        """Record a synchronous release call for the given slot and generation."""
        self.release_calls.append((slot_index, generation))
        self.events.append("release")

    async def quarantine(self, lease: Any, /) -> None:
        """Record quarantine for ``AsyncBrokerLeaseSource`` protocol conformance."""
        _ = lease

    def publish(self, channel: str, payload: bytes) -> None:
        """Record a published message on ``channel``."""
        self.published.append((channel, bytes(payload)))

    def publish_invalidation(self, keys: Sequence[str]) -> None:
        """Record an invalidation push batch."""
        self.invalidated.append(list(keys))


class CountingAwaitable:
    """Awaitable wrapper tracking await counts and optional start/end hooks."""

    def __init__(
        self,
        inner: Awaitable[Any],
        counter: list[int] | None = None,
        *,
        on_start: Callable[[], None] | None = None,
        on_end: Callable[[], None] | None = None,
    ) -> None:
        self._inner = inner
        self._counter = counter
        self._on_start = on_start
        self._on_end = on_end
        self.await_count = 0

    def __await__(self) -> Generator[Any, None, Any]:
        """Increment counters and delegate to the wrapped awaitable."""
        if self._on_end is not None:
            return self._await_with_hooks()
        self.await_count += 1
        if self._counter is not None:
            self._counter[0] += 1
        if self._on_start is not None:
            self._on_start()
        return self._inner.__await__()

    def _await_with_hooks(self) -> Generator[Any, None, Any]:
        self.await_count += 1
        if self._counter is not None:
            self._counter[0] += 1
        if self._on_start is not None:
            self._on_start()
        try:
            return (yield from self._inner.__await__())
        finally:
            if self._on_end is not None:
                self._on_end()


class CountingClient:
    """Proxy forwarding attributes to a native client while recording method call names."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.calls: list[str] = []

    def __getattr__(self, name: str) -> Any:
        """Forward attribute lookups and wrap callables to append their names to ``calls``."""
        attr = getattr(self._inner, name)
        if not callable(attr):
            return attr

        def _record(*args: Any, **kwargs: Any) -> Any:
            self.calls.append(name)
            return attr(*args, **kwargs)

        return _record


class FakeReader:
    """Async stream reader double returning an AlloyDB metadata exchange response."""

    def __init__(self, *, fail: bool = False, response: bytes | None = None) -> None:
        self._fail = fail
        self._response = response

    async def readexactly(self, n: int) -> bytes:
        """Return the 4-byte length prefix or payload, or raise ``IncompleteReadError``."""
        if self._fail:
            raise asyncio.IncompleteReadError(b"", 4)
        resp = self._response if self._response is not None else AsyncAlloyDBDialer.encode_metadata_exchange_response(1)
        return resp[:4] if n == 4 else resp[4:]


class FakeWriter:
    """Async stream writer double recording written frames and close calls."""

    def __init__(
        self,
        *,
        written: list[bytes] | None = None,
        on_close: Callable[[], None] | None = None,
    ) -> None:
        self.written: list[bytes] = written if written is not None else []
        self.close_calls = 0
        self._on_close = on_close

    def write(self, data: bytes) -> None:
        """Record an outgoing frame."""
        self.written.append(data)

    async def drain(self) -> None:
        """No-op async drain."""

    def close(self) -> None:
        """Record a stream close and invoke the optional close hook."""
        self.close_calls += 1
        if self._on_close is not None:
            self._on_close()

    async def wait_closed(self) -> None:
        """No-op async close completion."""


class ConformingNotificationSource:
    """Minimal conforming stand-in for ``AsyncNotificationSource``."""

    __slots__ = ("_events", "_subscribed")

    def __init__(self) -> None:
        self._subscribed: set[str] = set()
        self._events: list[NotificationEvent] = []

    @property
    def subscribed_channels(self) -> list[str]:
        """Return the currently subscribed channel names."""
        return list(self._subscribed)

    async def publish(self, channel: str, payload: bytes | str) -> None:
        """Record a notification event when ``channel`` is subscribed."""
        raw = payload.encode("utf-8") if isinstance(payload, str) else payload
        if channel in self._subscribed:
            self._events.append(NotificationEvent(channel=channel, payload=raw, sender_id="standin"))

    async def subscribe(self, channels: Sequence[str]) -> None:
        """Subscribe to the given channels."""
        self._subscribed.update(channels)

    async def unsubscribe(self, channels: Sequence[str]) -> None:
        """Unsubscribe from the given channels."""
        self._subscribed.difference_update(channels)

    async def listen(self) -> AsyncIterator[NotificationEvent]:
        """Yield recorded notification events."""
        for event in tuple(self._events):
            yield event

    async def aclose(self) -> None:
        """No-op async close."""

    async def __aenter__(self) -> Self:
        """Enter the async context manager."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> None:
        """Exit the async context manager."""


class ConformingAsyncChangeSource:
    """Minimal conforming stand-in for ``AsyncChangeSource``."""

    async def stream(self) -> AsyncIterator[ChangeEvent]:
        """Yield a single synthetic ``ChangeEvent``."""
        yield ChangeEvent(event_id=2, channel="orders", operation="UPDATE", payload={"id": 1})
