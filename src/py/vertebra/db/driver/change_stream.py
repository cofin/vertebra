"""Shared change-stream checkpoint stores, validation helpers, and sync/async polling bases."""

import asyncio
import contextlib
import math
import threading
from collections.abc import AsyncIterator, Iterator, Mapping
from types import TracebackType
from typing import Any, ClassVar, Protocol, Self

from vertebra._vertebra import OperationalError
from vertebra.db.cdc import ChangeEvent, ChangeFeed
from vertebra.db.driver.capabilities import AsyncChangeSource, SyncChangeSource
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "_AsyncMemoryCASCheckpointStore",
    "_AsyncPollingChangeStreamSource",
    "_BaseChangeStreamSource",
    "_BasePollingChangeStreamSource",
    "_SyncMemoryCASCheckpointStore",
    "_SyncPollingChangeStreamSource",
    "_compute_backoff_delay",
    "_lookup_field",
    "_read_feed_next_id",
    "_sync_feed_cursor",
    "_validate_cas_save",
    "_validate_int_min",
    "_validate_non_negative_float",
)


class _CASCheckpointLike(Protocol):
    """Minimal structural contract shared by optimistic CAS checkpoints."""

    @property
    def version(self) -> int: ...

    @property
    def next_event_id(self) -> int: ...


class _PollIntervalConfig(Protocol):
    """Minimal structural contract for change-stream configs with a poll interval."""

    @property
    def poll_interval_seconds(self) -> float: ...


def _lookup_field(row: Mapping[str, Any], target: str) -> Any:
    """Fetch a column value from a mapping row with case-insensitive fallback."""
    if target in row:
        return row[target]
    lowered = target.lower()
    if lowered in row:
        return row[lowered]
    uppered = target.upper()
    if uppered in row:
        return row[uppered]
    for key, value in row.items():
        if str(key).lower() == lowered:
            return value
    return None


def _validate_int_min(
    value: int,
    field_name: str,
    minimum: int,
    *,
    error_cls: type[Exception] = ImproperConfigurationError,
) -> None:
    """Validate that ``value`` is a non-bool integer >= ``minimum``."""
    if isinstance(value, bool) or value < minimum:
        msg = f"{field_name} must be >= {minimum}"
        raise error_cls(msg)


def _validate_non_negative_float(
    value: float,
    field_name: str = "poll_interval_seconds",
    *,
    error_cls: type[Exception] = ImproperConfigurationError,
) -> None:
    """Validate that ``value`` is a finite non-bool float >= 0.0."""
    if isinstance(value, bool) or not math.isfinite(value) or value < 0.0:
        msg = f"{field_name} must be >= 0.0"
        raise error_cls(msg)


def _compute_backoff_delay(attempt: int, initial_seconds: float, max_seconds: float) -> float:
    """Compute bounded exponential reconnect backoff delay for 1-based ``attempt``."""
    if initial_seconds <= 0.0:
        return 0.0
    exponent = max(0, attempt - 1)
    return float(min(max_seconds, initial_seconds * (2**exponent)))


def _sync_feed_cursor(feed: ChangeFeed, next_event_id: int) -> None:
    """Monotonically advance ``feed._next_id`` to at least ``next_event_id``."""
    with feed._id_lock:
        feed._next_id = max(feed._next_id, 1, int(next_event_id))


def _read_feed_next_id(feed: ChangeFeed) -> int:
    """Read the current monotonic ``_next_id`` from ``feed`` under its lock."""
    with feed._id_lock:
        return max(1, feed._next_id)


def _validate_cas_save[KeyT, CheckpointT: _CASCheckpointLike](
    checkpoint: CheckpointT,
    expected: CheckpointT | None,
    current: CheckpointT | None,
    *,
    key: KeyT,
    expected_key: KeyT | None,
    key_field: str,
    build_conflict: Any,
    check_monotonic: Any = None,
) -> None:
    """Enforce optimistic CAS expected-version and monotonicity invariants."""
    if expected is None:
        if current is not None:
            raise build_conflict(
                f"Checkpoint already exists for {key_field}",
                key,
                None,
                current.version,
            )
        if checkpoint.version != 1:
            raise build_conflict(
                "Initial checkpoint save requires version == 1",
                key,
                1,
                checkpoint.version,
            )
        return
    if expected_key != key:
        raise build_conflict(
            f"Checkpoint {key_field} does not match expected checkpoint",
            key,
            expected.version,
            current.version if current is not None else None,
        )
    if current is None or current.version != expected.version:
        raise build_conflict(
            "Stale checkpoint writer detected during CAS save",
            key,
            expected.version,
            current.version if current is not None else None,
        )
    if checkpoint.version != expected.version + 1:
        raise build_conflict(
            "Checkpoint CAS version must increment by 1",
            key,
            expected.version + 1,
            checkpoint.version,
        )
    if check_monotonic is not None:
        regression_msg = check_monotonic(checkpoint, current)
        if regression_msg is not None:
            raise build_conflict(
                regression_msg,
                key,
                expected.version,
                current.version,
            )
    if checkpoint.next_event_id < current.next_event_id:
        raise build_conflict(
            "Checkpoint next_event_id cannot regress",
            key,
            expected.version,
            current.version,
        )


class _MemoryCASCheckpointStoreBase[KeyT, CheckpointT: _CASCheckpointLike]:
    """Shared CAS checkpoint validation and storage hooks for in-memory stores."""

    __slots__ = ("_checkpoints",)

    _key_field: ClassVar[str] = "stream_key"

    def __init__(self) -> None:
        """Initialize an empty in-memory checkpoint mapping."""
        self._checkpoints: dict[KeyT, CheckpointT] = {}

    def _get_key(self, checkpoint: CheckpointT) -> KeyT:
        raise NotImplementedError

    def _build_conflict(
        self,
        message: str,
        key: KeyT,
        expected_version: int | None,
        actual_version: int | None,
    ) -> Exception:
        raise NotImplementedError

    def _check_monotonic(self, checkpoint: CheckpointT, current: CheckpointT) -> str | None:
        return None

    def _clone(self, checkpoint: CheckpointT) -> CheckpointT:
        return checkpoint

    def _save_unlocked(
        self,
        checkpoint: CheckpointT,
        expected: CheckpointT | None,
    ) -> CheckpointT:
        key = self._get_key(checkpoint)
        current = self._checkpoints.get(key)
        expected_key = self._get_key(expected) if expected is not None else None
        _validate_cas_save(
            checkpoint,
            expected,
            current,
            key=key,
            expected_key=expected_key,
            key_field=self._key_field,
            build_conflict=self._build_conflict,
            check_monotonic=self._check_monotonic,
        )
        stored = self._clone(checkpoint)
        self._checkpoints[key] = stored
        return self._clone(stored)


class _SyncMemoryCASCheckpointStore[KeyT, CheckpointT: _CASCheckpointLike](
    _MemoryCASCheckpointStoreBase[KeyT, CheckpointT]
):
    """Thread-safe synchronous in-memory optimistic CAS checkpoint store."""

    __slots__ = ("_lock",)

    def __init__(self) -> None:
        """Initialize an empty thread-safe in-memory checkpoint table."""
        super().__init__()
        self._lock = threading.Lock()

    def _load(self, key: KeyT) -> CheckpointT | None:
        """Return the persisted checkpoint for ``key`` if present."""
        with self._lock:
            stored = self._checkpoints.get(key)
            return self._clone(stored) if stored is not None else None

    def save(
        self,
        checkpoint: CheckpointT,
        *,
        expected: CheckpointT | None = None,
    ) -> CheckpointT:
        """Persist ``checkpoint`` using strict expected-version and monotonicity checks."""
        with self._lock:
            return self._save_unlocked(checkpoint, expected)


class _AsyncMemoryCASCheckpointStore[KeyT, CheckpointT: _CASCheckpointLike](
    _MemoryCASCheckpointStoreBase[KeyT, CheckpointT]
):
    """Asyncio-locked in-memory optimistic CAS checkpoint store."""

    __slots__ = ("_lock",)

    def __init__(self) -> None:
        """Initialize an empty asyncio-locked in-memory checkpoint table."""
        super().__init__()
        self._lock: asyncio.Lock | None = None

    def _get_lock(self) -> asyncio.Lock:
        if self._lock is None:
            self._lock = asyncio.Lock()
        return self._lock

    async def _load(self, key: KeyT) -> CheckpointT | None:
        """Return the persisted checkpoint for ``key`` if present."""
        async with self._get_lock():
            stored = self._checkpoints.get(key)
            return self._clone(stored) if stored is not None else None

    async def save(
        self,
        checkpoint: CheckpointT,
        *,
        expected: CheckpointT | None = None,
    ) -> CheckpointT:
        """Persist ``checkpoint`` using strict expected-version and monotonicity checks."""
        async with self._get_lock():
            return self._save_unlocked(checkpoint, expected)


class _BaseChangeStreamSource[DriverT]:
    """Root change-stream source mixin owning driver, ``ChangeFeed``, and closed lifecycle."""

    __slots__ = ("_closed", "_driver", "_feed")

    def __init__(self, driver: DriverT, feed: ChangeFeed) -> None:
        """Bind ``driver`` and ``feed`` with an initially open lifecycle state."""
        self._driver: DriverT = driver
        self._feed: ChangeFeed = feed
        self._closed: bool = False

    @property
    def feed(self) -> ChangeFeed:
        """Return the backing ``ChangeFeed`` managing history replay and spill."""
        return self._feed

    @property
    def closed(self) -> bool:
        """Return whether this change source has been closed."""
        return self._closed

    def replay_since(self, last_event_id: int) -> list[ChangeEvent]:
        """Return buffered ``ChangeEvent`` items emitted after ``last_event_id``."""
        return self._feed.replay_since(last_event_id)

    def _is_closed(self) -> bool:
        return self._closed

    def _ensure_open(self) -> None:
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)

    def _sync_feed_cursor(self, next_event_id: int) -> None:
        _sync_feed_cursor(self._feed, next_event_id)

    def _read_feed_next_id(self) -> int:
        return _read_feed_next_id(self._feed)


class _BasePollingChangeStreamSource[DriverT, ConfigT: _PollIntervalConfig, CheckpointT, StoreT](
    _BaseChangeStreamSource[DriverT]
):
    """Shared config, checkpoint store, and ChangeFeed state for polling CDC sources."""

    __slots__ = ("_checkpoint", "_checkpoint_store", "_config", "_initialized", "_op_lock", "_stop_event")

    def __init__(
        self,
        driver: DriverT,
        config: ConfigT,
        checkpoint_store: StoreT,
        feed: ChangeFeed,
    ) -> None:
        """Bind driver, config, checkpoint store, and ChangeFeed."""
        super().__init__(driver, feed)
        self._config: ConfigT = config
        self._checkpoint_store: StoreT = checkpoint_store
        self._checkpoint: CheckpointT | None = None
        self._initialized: bool = False

    @property
    def config(self) -> ConfigT:
        """Return the change stream configuration for this source."""
        return self._config

    @property
    def checkpoint(self) -> CheckpointT | None:
        """Return the latest durable checkpoint known to this source."""
        return self._checkpoint

    @property
    def checkpoint_store(self) -> StoreT:
        """Return the backing checkpoint store."""
        return self._checkpoint_store


class _SyncPollingChangeStreamSource[DriverT, ConfigT: _PollIntervalConfig, CheckpointT, StoreT, CommitTokenT](
    _BasePollingChangeStreamSource[DriverT, ConfigT, CheckpointT, StoreT],
    SyncChangeSource,
):
    """Synchronous polling change-stream source with lock-guarded poll/commit and wakeable sleep."""

    __slots__ = ()

    _op_lock: threading.Lock
    _stop_event: threading.Event

    def __init__(
        self,
        driver: DriverT,
        config: ConfigT,
        checkpoint_store: StoreT,
        feed: ChangeFeed,
    ) -> None:
        """Initialize synchronous polling locks and stop event."""
        super().__init__(driver, config, checkpoint_store, feed)
        self._op_lock = threading.Lock()
        self._stop_event = threading.Event()

    def _poll_batch(self) -> tuple[list[ChangeEvent], CommitTokenT | None]:
        raise NotImplementedError

    def _commit_batch(self, token: CommitTokenT) -> None:
        raise NotImplementedError

    def poll_once(self) -> list[ChangeEvent]:
        """Poll once synchronously, publish events, and advance the checkpoint."""
        events, commit_token = self._poll_batch()
        if commit_token is not None:
            with self._op_lock:
                self._commit_batch(commit_token)
        return events

    def stream(self) -> Iterator[ChangeEvent]:
        """Yield ``ChangeEvent`` items synchronously across consecutive poll windows."""
        while not self._is_closed():
            events, commit_token = self._poll_batch()
            for event in events:
                if self._is_closed():
                    return
                yield event
            if commit_token is not None:
                with self._op_lock:
                    self._commit_batch(commit_token)
            if self._is_closed():
                return
            if self._config.poll_interval_seconds > 0.0:
                self._stop_event.wait(self._config.poll_interval_seconds)

    def close(self) -> None:
        """Close the change source and wake any sleeping synchronous stream loop."""
        self._closed = True
        self._stop_event.set()

    def __enter__(self) -> Self:
        """Enter a synchronous context manager returning this source."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> None:
        """Close the change stream source on context exit."""
        self.close()


class _AsyncPollingChangeStreamSource[DriverT, ConfigT: _PollIntervalConfig, CheckpointT, StoreT, CommitTokenT](
    _BasePollingChangeStreamSource[DriverT, ConfigT, CheckpointT, StoreT],
    AsyncChangeSource,
):
    """Asynchronous polling change-stream source with lock-guarded poll/commit and wakeable sleep."""

    __slots__ = ()

    _op_lock: asyncio.Lock
    _stop_event: asyncio.Event | None

    def __init__(
        self,
        driver: DriverT,
        config: ConfigT,
        checkpoint_store: StoreT,
        feed: ChangeFeed,
    ) -> None:
        """Initialize asynchronous polling lock and lazy stop event."""
        super().__init__(driver, config, checkpoint_store, feed)
        self._op_lock = asyncio.Lock()
        self._stop_event: asyncio.Event | None = None

    async def _poll_batch(self) -> tuple[list[ChangeEvent], CommitTokenT | None]:
        raise NotImplementedError

    def _commit_batch(self, token: CommitTokenT) -> None:
        raise NotImplementedError

    async def poll_once(self) -> list[ChangeEvent]:
        """Poll once asynchronously, publish events, and advance the checkpoint."""
        events, commit_token = await self._poll_batch()
        if commit_token is not None:
            async with self._op_lock:
                self._commit_batch(commit_token)
        return events

    async def stream(self) -> AsyncIterator[ChangeEvent]:
        """Yield ``ChangeEvent`` items asynchronously across consecutive poll windows."""
        stop_event = self._get_stop_event()
        while not self._is_closed():
            events, commit_token = await self._poll_batch()
            for event in events:
                if self._is_closed():
                    return
                yield event
            if commit_token is not None:
                async with self._op_lock:
                    self._commit_batch(commit_token)
            if self._is_closed():
                return
            if self._config.poll_interval_seconds > 0.0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop_event.wait(), timeout=self._config.poll_interval_seconds)
            else:
                await asyncio.sleep(0)

    async def aclose(self) -> None:
        """Close the change source and wake any sleeping asynchronous stream loop."""
        self._closed = True
        if self._stop_event is not None:
            self._stop_event.set()

    async def __aenter__(self) -> Self:
        """Enter an asynchronous context manager returning this source."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> None:
        """Close the change stream source on asynchronous context exit."""
        await self.aclose()

    def _get_stop_event(self) -> asyncio.Event:
        if self._stop_event is None:
            self._stop_event = asyncio.Event()
            if self._closed:
                self._stop_event.set()
        return self._stop_event
