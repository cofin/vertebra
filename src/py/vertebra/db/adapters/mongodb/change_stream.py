"""Adapter-owned MongoDB ``$changeStream`` CDC sources and optimistic CAS checkpoints."""

import asyncio
import contextlib
import math
import threading
import time
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast, runtime_checkable

from vertebra._vertebra import OperationalError, SerializationFailure
from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed
from vertebra.db.driver.capabilities import AsyncChangeSource, SyncChangeSource
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra.storage import SyncObjectStore

__all__ = (
    "AsyncMongoDBChangeStreamSource",
    "MemoryMongoDBCheckpointStore",
    "MongoDBChangeConfig",
    "MongoDBCheckpoint",
    "MongoDBCheckpointStore",
    "SyncMongoDBChangeStreamSource",
)


class _SyncAggregateDriver(Protocol):
    """Structural protocol for synchronous drivers exposing MongoDB ``aggregate``."""

    def aggregate(
        self,
        collection: str | None,
        pipeline: "Sequence[Mapping[str, Any]]",
        *,
        database: str | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
    ) -> Any:
        """Execute an aggregation pipeline synchronously and return a cursor."""
        ...


class _AsyncAggregateDriver(Protocol):
    """Structural protocol for asynchronous drivers exposing MongoDB ``aggregate``."""

    async def aggregate(
        self,
        collection: str | None,
        pipeline: "Sequence[Mapping[str, Any]]",
        *,
        database: str | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
    ) -> Any:
        """Execute an aggregation pipeline asynchronously and return a cursor."""
        ...


@runtime_checkable
class _HasDatabaseConfig(Protocol):
    """Structural protocol for drivers exposing a ``config`` object with ``database``."""

    @property
    def config(self) -> Any: ...


@runtime_checkable
class _HasClosed(Protocol):
    """Structural protocol for cursors exposing a ``closed`` property."""

    @property
    def closed(self) -> bool: ...


@runtime_checkable
class _SyncCloseable(Protocol):
    """Structural protocol for cursors exposing ``close()``."""

    def close(self) -> Any: ...


@runtime_checkable
class _AsyncAcloseable(Protocol):
    """Structural protocol for async cursors exposing ``aclose()``."""

    def aclose(self) -> Any: ...


@runtime_checkable
class _SyncFetchOneCursor(Protocol):
    """Structural protocol for cursors exposing synchronous ``fetch_one()``."""

    def fetch_one(self) -> Mapping[str, Any] | None: ...


@runtime_checkable
class _SyncFetchBatchCursor(Protocol):
    """Structural protocol for cursors exposing synchronous ``fetch_batch()``."""

    def fetch_batch(self, max_docs: int | None = None) -> Sequence[Mapping[str, Any]]: ...


@runtime_checkable
class _AsyncFetchOneCursor(Protocol):
    """Structural protocol for async cursors exposing ``fetch_one()``."""

    def fetch_one(self) -> Any: ...


@runtime_checkable
class _AsyncFetchBatchCursor(Protocol):
    """Structural protocol for async cursors exposing ``fetch_batch()``."""

    def fetch_batch(self, max_docs: int | None = None) -> Any: ...


class MongoDBChangeConfig(FrozenBaseStruct, frozen=True):
    """Configuration for MongoDB ``$changeStream`` streaming and reconnect behavior."""

    collection: str | None = None
    """Optional collection name to watch; watches database or deployment when ``None``."""

    database: str | None = None
    """Optional target database overriding the driver default."""

    pipeline: tuple[Mapping[str, Any], ...] = ()
    """Optional aggregation stages appended after the ``$changeStream`` stage."""

    full_document: Literal["default", "updateLookup", "whenAvailable", "required"] = "default"
    """MongoDB ``fullDocument`` lookup mode for update and replace events."""

    full_document_before_change: Literal["off", "whenAvailable", "required"] = "off"
    """MongoDB ``fullDocumentBeforeChange`` pre-image capture mode."""

    resume_after: dict[str, Any] | None = None
    """Optional initial ``resumeAfter`` token when no persisted checkpoint exists."""

    start_after: dict[str, Any] | None = None
    """Optional initial ``startAfter`` token when no persisted checkpoint exists."""

    max_await_time_ms: int = 1000
    """Maximum server await time per cursor batch in milliseconds."""

    batch_size: int = 100
    """Maximum change documents requested per cursor batch."""

    reconnect: bool = True
    """Whether transient cursor failures trigger reconnect using the latest resume token."""

    max_reconnect_attempts: int = 5
    """Maximum consecutive reconnect attempts before propagating the failure."""

    cdc_config: CDCConfig | None = None
    """Optional ``ChangeFeed`` spill and replay configuration."""

    reconnect_backoff_seconds: float = 0.05
    """Initial delay in seconds before retrying after a transient stream failure."""

    max_reconnect_backoff_seconds: float = 5.0
    """Maximum exponential backoff delay in seconds between reconnect attempts."""

    def __post_init__(self) -> None:
        """Validate collection identifier, resume options, and numeric bounds."""
        if self.collection is not None and not self.collection.strip():
            msg = "collection must be non-empty when provided"
            raise ImproperConfigurationError(msg)
        if self.database is not None and not self.database.strip():
            msg = "database must be non-empty when provided"
            raise ImproperConfigurationError(msg)
        if self.resume_after is not None and not self.resume_after:
            msg = "resume_after must not be empty when provided"
            raise ImproperConfigurationError(msg)
        if self.start_after is not None and not self.start_after:
            msg = "start_after must not be empty when provided"
            raise ImproperConfigurationError(msg)
        if self.resume_after is not None and self.start_after is not None:
            msg = "resume_after and start_after are mutually exclusive"
            raise ImproperConfigurationError(msg)
        if isinstance(self.max_await_time_ms, bool) or self.max_await_time_ms < 0:
            msg = "max_await_time_ms must be >= 0"
            raise ImproperConfigurationError(msg)
        if isinstance(self.batch_size, bool) or self.batch_size < 1:
            msg = "batch_size must be >= 1"
            raise ImproperConfigurationError(msg)
        if isinstance(self.max_reconnect_attempts, bool) or self.max_reconnect_attempts < 0:
            msg = "max_reconnect_attempts must be >= 0"
            raise ImproperConfigurationError(msg)
        if (
            isinstance(self.reconnect_backoff_seconds, bool)
            or not math.isfinite(self.reconnect_backoff_seconds)
            or self.reconnect_backoff_seconds < 0.0
        ):
            msg = "reconnect_backoff_seconds must be >= 0.0"
            raise ImproperConfigurationError(msg)
        if (
            isinstance(self.max_reconnect_backoff_seconds, bool)
            or not math.isfinite(self.max_reconnect_backoff_seconds)
            or self.max_reconnect_backoff_seconds < self.reconnect_backoff_seconds
        ):
            msg = "max_reconnect_backoff_seconds must be >= reconnect_backoff_seconds"
            raise ImproperConfigurationError(msg)
        if self.full_document not in {"default", "updateLookup", "whenAvailable", "required"}:
            msg = f"Invalid full_document option: {self.full_document!r}"
            raise ImproperConfigurationError(msg)
        if self.full_document_before_change not in {"off", "whenAvailable", "required"}:
            msg = f"Invalid full_document_before_change option: {self.full_document_before_change!r}"
            raise ImproperConfigurationError(msg)


class MongoDBCheckpoint(FrozenBaseStruct, frozen=True):
    """Optimistic CAS-versioned MongoDB change stream resume checkpoint."""

    stream_key: str
    """Logical stream key identifying the watched database and collection."""

    resume_token: dict[str, Any]
    """Latest persisted MongoDB ``_id`` resume token document."""

    next_event_id: int
    """Monotonic next ``ChangeFeed`` event identifier."""

    version: int = 1
    """Monotonic optimistic CAS version counter."""

    def __post_init__(self) -> None:
        """Validate stream key, resume token, and monotonic counters."""
        if not self.stream_key or not self.stream_key.strip():
            msg = "stream_key must be a non-empty string"
            raise ValueError(msg)
        if not self.resume_token:
            msg = "resume_token must not be empty"
            raise ValueError(msg)
        if isinstance(self.next_event_id, bool) or self.next_event_id < 1:
            msg = "next_event_id must be >= 1"
            raise ValueError(msg)
        if isinstance(self.version, bool) or self.version < 1:
            msg = "version must be >= 1"
            raise ValueError(msg)

    def advance(self, *, resume_token: Mapping[str, Any], next_event_id: int) -> "MongoDBCheckpoint":
        """Return the next monotonic checkpoint with ``version + 1``."""
        if next_event_id < self.next_event_id:
            msg = f"next_event_id regression: {next_event_id} < {self.next_event_id}"
            raise ValueError(msg)
        return MongoDBCheckpoint(
            stream_key=self.stream_key,
            resume_token=dict(resume_token),
            next_event_id=next_event_id,
            version=self.version + 1,
        )


@runtime_checkable
class MongoDBCheckpointStore(Protocol):
    """Protocol for optimistic CAS MongoDB change stream checkpoint stores."""

    def load(self, stream_key: str) -> MongoDBCheckpoint | None:
        """Load the latest persisted checkpoint for ``stream_key`` or ``None``."""
        ...

    def save(
        self,
        checkpoint: MongoDBCheckpoint,
        *,
        expected: MongoDBCheckpoint | None = None,
    ) -> MongoDBCheckpoint:
        """Persist ``checkpoint`` atomically only when stored state matches ``expected``."""
        ...


class MemoryMongoDBCheckpointStore:
    """Thread-safe in-memory optimistic CAS checkpoint store for MongoDB change streams."""

    __slots__ = ("_checkpoints", "_lock")

    def __init__(self) -> None:
        """Initialize an empty in-memory checkpoint store."""
        self._checkpoints: dict[str, MongoDBCheckpoint] = {}
        self._lock = threading.Lock()

    def load(self, stream_key: str) -> MongoDBCheckpoint | None:
        """Return the stored checkpoint for ``stream_key`` or ``None``."""
        with self._lock:
            stored = self._checkpoints.get(stream_key)
            if stored is None:
                return None
            return MongoDBCheckpoint(
                stream_key=stored.stream_key,
                resume_token=dict(stored.resume_token),
                next_event_id=stored.next_event_id,
                version=stored.version,
            )

    def save(
        self,
        checkpoint: MongoDBCheckpoint,
        *,
        expected: MongoDBCheckpoint | None = None,
    ) -> MongoDBCheckpoint:
        """Persist ``checkpoint`` atomically using expected-version CAS checks."""
        with self._lock:
            current = self._checkpoints.get(checkpoint.stream_key)
            if expected is None:
                if current is not None:
                    msg = f"Checkpoint already exists for stream_key {checkpoint.stream_key!r}"
                    raise SerializationFailure(msg)
                if checkpoint.version != 1:
                    msg = f"Initial checkpoint save requires version == 1, got {checkpoint.version}"
                    raise SerializationFailure(msg)
            else:
                if expected.stream_key != checkpoint.stream_key:
                    msg = "Checkpoint stream_key does not match expected checkpoint"
                    raise SerializationFailure(msg)
                if current is None or current.version != expected.version:
                    msg = "Stale checkpoint writer detected during CAS save"
                    raise SerializationFailure(msg)
                if checkpoint.version != expected.version + 1:
                    msg = f"Checkpoint CAS version must increment by 1, got {checkpoint.version}"
                    raise SerializationFailure(msg)
                if checkpoint.next_event_id < current.next_event_id:
                    msg = "Checkpoint next_event_id cannot regress"
                    raise SerializationFailure(msg)
            stored = MongoDBCheckpoint(
                stream_key=checkpoint.stream_key,
                resume_token=dict(checkpoint.resume_token),
                next_event_id=checkpoint.next_event_id,
                version=checkpoint.version,
            )
            self._checkpoints[checkpoint.stream_key] = stored
            return MongoDBCheckpoint(
                stream_key=stored.stream_key,
                resume_token=dict(stored.resume_token),
                next_event_id=stored.next_event_id,
                version=stored.version,
            )


class _BaseMongoDBChangeStreamSource[DriverT]:
    """Shared MongoDB ``$changeStream`` pipeline assembly, checkpoint state, and ``ChangeFeed`` bridge."""

    __slots__ = (
        "_checkpoint",
        "_checkpoint_store",
        "_closed",
        "_config",
        "_cursor",
        "_cursor_iter",
        "_driver",
        "_event_tokens",
        "_feed",
        "_initialized",
        "_last_event_invalidated",
        "_last_resume_token",
        "_stream_key",
    )

    def __init__(
        self,
        driver: DriverT,
        config: MongoDBChangeConfig | None = None,
        checkpoint_store: MongoDBCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> None:
        """Initialize the change stream source without opening a cursor yet."""
        self._driver = driver
        self._config = config if config is not None else MongoDBChangeConfig()
        self._checkpoint_store: MongoDBCheckpointStore = (
            checkpoint_store if checkpoint_store is not None else MemoryMongoDBCheckpointStore()
        )
        effective_cdc = self._config.cdc_config if self._config.cdc_config is not None else CDCConfig()
        self._feed = feed if feed is not None else ChangeFeed(config=effective_cdc, store=store)
        driver_db: str | None = None
        if isinstance(driver, _HasDatabaseConfig):
            cfg_db = driver.config.database
            if isinstance(cfg_db, str) and cfg_db:
                driver_db = cfg_db
        db_part = self._config.database or driver_db or "*"
        coll_part = self._config.collection or "*"
        self._stream_key = f"mongodb:{db_part}:{coll_part}"
        self._checkpoint: MongoDBCheckpoint | None = None
        self._last_resume_token: dict[str, Any] | None = None
        self._last_event_invalidated = False
        self._event_tokens: dict[int, dict[str, Any]] = {}
        self._cursor: Any = None
        self._cursor_iter: Any = None
        self._closed = False
        self._initialized = False

    @property
    def config(self) -> MongoDBChangeConfig:
        """Return the active ``MongoDBChangeConfig``."""
        return self._config

    @property
    def stream_key(self) -> str:
        """Return the logical checkpoint stream key."""
        return self._stream_key

    @property
    def checkpoint(self) -> MongoDBCheckpoint | None:
        """Return the latest persisted ``MongoDBCheckpoint`` when available."""
        return self._checkpoint

    @property
    def checkpoint_store(self) -> MongoDBCheckpointStore:
        """Return the configured ``MongoDBCheckpointStore``."""
        return self._checkpoint_store

    @property
    def feed(self) -> ChangeFeed:
        """Return the backing ``ChangeFeed`` managing history and ``ObjectStore`` spills."""
        return self._feed

    @property
    def closed(self) -> bool:
        """Return ``True`` once this change stream source has been closed."""
        return self._closed

    def build_pipeline(self) -> list[dict[str, Any]]:
        """Prepend the configured ``$changeStream`` stage ahead of ``config.pipeline``."""
        cs_stage: dict[str, Any] = {}
        if self._config.full_document != "default":
            cs_stage["fullDocument"] = self._config.full_document
        if self._config.full_document_before_change != "off":
            cs_stage["fullDocumentBeforeChange"] = self._config.full_document_before_change
        active_token: dict[str, Any] | None = None
        if self._checkpoint is not None and self._checkpoint.resume_token:
            active_token = dict(self._checkpoint.resume_token)
        elif self._last_resume_token is not None:
            active_token = dict(self._last_resume_token)
        if active_token is not None:
            if self._last_event_invalidated:
                cs_stage["startAfter"] = active_token
            else:
                cs_stage["resumeAfter"] = active_token
        elif self._config.resume_after is not None:
            cs_stage["resumeAfter"] = dict(self._config.resume_after)
        elif self._config.start_after is not None:
            cs_stage["startAfter"] = dict(self._config.start_after)
        return [{"$changeStream": cs_stage}, *[dict(stage) for stage in self._config.pipeline]]

    def replay_since(self, last_event_id: int) -> list[ChangeEvent]:
        """Return buffered ``ChangeEvent`` items emitted after ``last_event_id``."""
        return self._feed.replay_since(last_event_id)

    def _ensure_open(self) -> None:
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)

    def _apply_loaded_checkpoint(self, loaded: MongoDBCheckpoint | None) -> None:
        if loaded is None:
            return
        self._checkpoint = loaded
        self._last_resume_token = dict(loaded.resume_token)
        self._sync_feed_cursor(loaded.next_event_id)

    def _load_initial_checkpoint_sync(self) -> None:
        if self._initialized:
            return
        loaded = self._checkpoint_store.load(self._stream_key)
        self._apply_loaded_checkpoint(loaded)
        self._initialized = True

    def _should_skip_ack(
        self,
        target: ChangeEvent | int | Mapping[str, Any] | None,
        resume_token: Mapping[str, Any] | None,
        resolved_token: Mapping[str, Any],
        resolved_next_id: int,
    ) -> bool:
        if self._checkpoint is None:
            return False
        is_manual_token_only = (resume_token is not None or isinstance(target, Mapping)) and not isinstance(
            target, (ChangeEvent, int)
        )
        if not is_manual_token_only and resolved_next_id <= self._checkpoint.next_event_id:
            return True
        return self._checkpoint.resume_token == resolved_token and resolved_next_id <= self._checkpoint.next_event_id

    def _sync_feed_cursor(self, next_event_id: int) -> None:
        with self._feed._id_lock:
            self._feed._next_id = max(self._feed._next_id, 1, int(next_event_id))

    def _reconnect_delay(self, attempt: int) -> float:
        base = self._config.reconnect_backoff_seconds
        if base <= 0.0:
            return 0.0
        exponent = max(0, attempt - 1)
        return float(min(self._config.max_reconnect_backoff_seconds, base * (2**exponent)))

    @staticmethod
    def _is_transient_error(exc: BaseException) -> bool:
        return isinstance(exc, (OperationalError, ConnectionError))

    @staticmethod
    def _extract_event_fields(
        doc: Mapping[str, Any],
    ) -> tuple[str, dict[str, Any], dict[str, Any] | None]:
        raw_token = doc.get("_id")
        resume_token = dict(raw_token) if isinstance(raw_token, Mapping) else None
        operation = str(doc.get("operationType") or "change")
        raw_ns = doc.get("ns")
        raw_doc_key = doc.get("documentKey")
        raw_full_doc = doc.get("fullDocument")
        raw_before_doc = doc.get("fullDocumentBeforeChange")
        payload: dict[str, Any] = {
            "resume_token": resume_token,
            "operation_type": operation,
            "ns": dict(raw_ns) if isinstance(raw_ns, Mapping) else raw_ns,
            "document_key": dict(raw_doc_key) if isinstance(raw_doc_key, Mapping) else raw_doc_key,
            "full_document": dict(raw_full_doc) if isinstance(raw_full_doc, Mapping) else raw_full_doc,
            "full_document_before_change": (
                dict(raw_before_doc) if isinstance(raw_before_doc, Mapping) else raw_before_doc
            ),
        }
        if "updateDescription" in doc:
            raw_update = doc.get("updateDescription")
            payload["update_description"] = dict(raw_update) if isinstance(raw_update, Mapping) else raw_update
        return operation, payload, resume_token

    def _record_event_token(self, event: ChangeEvent, resume_token: dict[str, Any]) -> None:
        self._last_resume_token = dict(resume_token)
        self._event_tokens[event.event_id] = dict(resume_token)
        max_hist = self._feed.config.max_history_size
        if len(self._event_tokens) > max_hist:
            cutoff = event.event_id - max_hist
            stale = [eid for eid in self._event_tokens if eid <= cutoff]
            for eid in stale:
                del self._event_tokens[eid]

    def _build_next_checkpoint(
        self,
        resume_token: Mapping[str, Any],
        next_event_id: int,
    ) -> MongoDBCheckpoint:
        if self._checkpoint is None:
            return MongoDBCheckpoint(
                stream_key=self._stream_key,
                resume_token=dict(resume_token),
                next_event_id=max(1, next_event_id),
                version=1,
            )
        return self._checkpoint.advance(
            resume_token=resume_token,
            next_event_id=max(self._checkpoint.next_event_id, next_event_id),
        )

    def _resolve_ack_target(
        self,
        target: ChangeEvent | int | Mapping[str, Any] | None = None,
        *,
        resume_token: Mapping[str, Any] | None = None,
        next_event_id: int | None = None,
    ) -> tuple[dict[str, Any] | None, int]:
        resolved_token: dict[str, Any] | None = dict(resume_token) if resume_token is not None else None
        resolved_next_id = next_event_id
        if isinstance(target, ChangeEvent):
            if resolved_token is None:
                tok = target.payload.get("resume_token")
                if isinstance(tok, Mapping):
                    resolved_token = dict(tok)
                elif target.event_id in self._event_tokens:
                    resolved_token = dict(self._event_tokens[target.event_id])
            if resolved_next_id is None:
                resolved_next_id = target.event_id + 1
        elif isinstance(target, int) and not isinstance(target, bool):
            if resolved_token is None and target in self._event_tokens:
                resolved_token = dict(self._event_tokens[target])
            if resolved_next_id is None:
                resolved_next_id = target + 1
        elif isinstance(target, Mapping) and resolved_token is None:
            resolved_token = dict(target)
        if resolved_token is None and self._last_resume_token is not None:
            resolved_token = dict(self._last_resume_token)
        if resolved_next_id is None:
            with self._feed._id_lock:
                resolved_next_id = self._feed._next_id
        return resolved_token, max(1, resolved_next_id)


class SyncMongoDBChangeStreamSource(_BaseMongoDBChangeStreamSource[_SyncAggregateDriver], SyncChangeSource):
    """Synchronous MongoDB ``$changeStream`` ``SyncChangeSource`` with checkpoint recovery."""

    __slots__ = ()

    def build_pipeline(self) -> list[dict[str, Any]]:
        """Load any initial checkpoint lazily and build the ``$changeStream`` aggregation pipeline."""
        self._load_initial_checkpoint_sync()
        return super().build_pipeline()

    def acknowledge(
        self,
        target: ChangeEvent | int | Mapping[str, Any] | None = None,
        *,
        resume_token: Mapping[str, Any] | None = None,
        next_event_id: int | None = None,
    ) -> MongoDBCheckpoint:
        """Persist a checkpoint for ``target`` (event, event id, token, or latest seen)."""
        self._ensure_open()
        self._load_initial_checkpoint_sync()
        resolved_token, resolved_next_id = self._resolve_ack_target(
            target,
            resume_token=resume_token,
            next_event_id=next_event_id,
        )
        if resolved_token is None:
            if self._checkpoint is not None:
                return self._checkpoint
            msg = "No resume token available to acknowledge"
            raise ValueError(msg)
        if self._checkpoint is not None and self._should_skip_ack(
            target, resume_token, resolved_token, resolved_next_id
        ):
            return self._checkpoint
        return self._persist_checkpoint(resolved_token, resolved_next_id)

    def poll_once(self) -> list[ChangeEvent]:
        """Poll the change stream cursor once, reconnecting on transient failures."""
        self._ensure_open()
        self._load_initial_checkpoint_sync()
        docs: list[Mapping[str, Any]] = []
        attempts = 0
        while True:
            self._ensure_open()
            try:
                cursor = self._cursor if self._cursor is not None else self._open_cursor()
                docs, exhausted = self._read_batch_from_cursor(cursor)
                if exhausted:
                    self._close_cursor()
                break
            except Exception as exc:
                self._close_cursor()
                if not self._config.reconnect or not self._is_transient_error(exc):
                    raise
                attempts += 1
                if attempts > self._config.max_reconnect_attempts:
                    raise
                delay = self._reconnect_delay(attempts)
                if delay > 0.0:
                    time.sleep(delay)
        events: list[ChangeEvent] = []
        for doc in docs:
            event, operation, resume_token = self._prepare_document(doc)
            self._finalize_document(event, operation, resume_token)
            events.append(event)
        return events

    def stream(self) -> Iterator[ChangeEvent]:
        """Yield ``ChangeEvent`` items synchronously with bounded transient reconnects."""
        if self.closed:
            return
        self._load_initial_checkpoint_sync()
        attempts = 0
        while not self.closed:
            try:
                cursor = self._cursor if self._cursor is not None else self._open_cursor()
                doc, exhausted = self._next_stream_doc(cursor)
            except Exception as exc:
                self._close_cursor()
                if not self._config.reconnect or not self._is_transient_error(exc):
                    raise
                attempts += 1
                if attempts > self._config.max_reconnect_attempts:
                    raise
                delay = self._reconnect_delay(attempts)
                if delay > 0.0:
                    time.sleep(delay)
                continue
            if exhausted or doc is None:
                self._close_cursor()
                return
            attempts = 0
            event, operation, resume_token = self._prepare_document(doc)
            yield event
            self._finalize_document(event, operation, resume_token)

    def close(self) -> None:
        """Close any active cursor and mark this change stream source closed."""
        self._closed = True
        self._close_cursor()

    def __enter__(self) -> "SyncMongoDBChangeStreamSource":
        """Enter synchronous context manager returning this source."""
        return self

    def __exit__(self, *args: object) -> None:
        """Close this source on context manager exit."""
        self.close()

    def _close_cursor(self) -> None:
        cursor = self._cursor
        self._cursor = None
        self._cursor_iter = None
        if cursor is not None and isinstance(cursor, _SyncCloseable):
            with contextlib.suppress(Exception):
                cursor.close()

    def _open_cursor(self) -> Any:
        self._close_cursor()
        cursor = self._driver.aggregate(
            self._config.collection,
            self.build_pipeline(),
            database=self._config.database,
            max_time_ms=self._config.max_await_time_ms,
            batch_size=self._config.batch_size,
        )
        self._cursor = cursor
        self._cursor_iter = None
        return cursor

    def _persist_checkpoint(self, resume_token: Mapping[str, Any], next_event_id: int) -> MongoDBCheckpoint:
        target = self._build_next_checkpoint(resume_token, next_event_id)
        saved = self._checkpoint_store.save(target, expected=self._checkpoint)
        self._checkpoint = saved
        return saved

    def _prepare_document(
        self,
        doc: Mapping[str, Any],
    ) -> tuple[ChangeEvent, str, dict[str, Any] | None]:
        operation, payload, resume_token = self._extract_event_fields(doc)
        _, event = self._feed.publish_event(operation, payload)
        return event, operation, resume_token

    def _finalize_document(
        self,
        event: ChangeEvent,
        operation: str,
        resume_token: dict[str, Any] | None,
    ) -> None:
        self._last_event_invalidated = operation == "invalidate"
        if resume_token is not None:
            self._record_event_token(event, resume_token)
            self._persist_checkpoint(resume_token, event.event_id + 1)

    @staticmethod
    def _is_cursor_closed(cursor: Any) -> bool:
        return isinstance(cursor, _HasClosed) and bool(cursor.closed)

    def _read_batch_from_cursor(self, cursor: Any) -> tuple[list[Mapping[str, Any]], bool]:
        if isinstance(cursor, _SyncFetchOneCursor):
            doc = cursor.fetch_one()
            if doc is None:
                return [], True
            return [doc], self._is_cursor_closed(cursor)
        if isinstance(cursor, _SyncFetchBatchCursor):
            batch = list(cursor.fetch_batch(1))
            exhausted = not batch or self._is_cursor_closed(cursor)
            return batch, exhausted
        if self._cursor_iter is None:
            self._cursor_iter = iter(cursor)
        try:
            doc = next(self._cursor_iter)
        except StopIteration:
            return [], True
        return [doc], self._is_cursor_closed(cursor)

    def _next_stream_doc(self, cursor: Any) -> tuple[Mapping[str, Any] | None, bool]:
        if isinstance(cursor, Iterator):
            try:
                return next(cursor), False
            except StopIteration:
                return None, True
        if isinstance(cursor, _SyncFetchOneCursor):
            doc = cursor.fetch_one()
            if doc is None:
                return None, True
            return doc, False
        if isinstance(cursor, _SyncFetchBatchCursor):
            batch = list(cursor.fetch_batch(1))
            if not batch:
                return None, True
            return batch[0], False
        if self._cursor_iter is None:
            self._cursor_iter = iter(cursor)
        try:
            return next(self._cursor_iter), False
        except StopIteration:
            return None, True


class AsyncMongoDBChangeStreamSource(_BaseMongoDBChangeStreamSource[_AsyncAggregateDriver], AsyncChangeSource):
    """Asynchronous MongoDB ``$changeStream`` ``AsyncChangeSource`` with checkpoint recovery."""

    __slots__ = ()

    async def acknowledge(
        self,
        target: ChangeEvent | int | Mapping[str, Any] | None = None,
        *,
        resume_token: Mapping[str, Any] | None = None,
        next_event_id: int | None = None,
    ) -> MongoDBCheckpoint:
        """Persist a checkpoint asynchronously for ``target`` (event, event id, token, or latest seen)."""
        self._ensure_open()
        await self._ensure_checkpoint_loaded()
        resolved_token, resolved_next_id = self._resolve_ack_target(
            target,
            resume_token=resume_token,
            next_event_id=next_event_id,
        )
        if resolved_token is None:
            if self._checkpoint is not None:
                return self._checkpoint
            msg = "No resume token available to acknowledge"
            raise ValueError(msg)
        if self._checkpoint is not None and self._should_skip_ack(
            target, resume_token, resolved_token, resolved_next_id
        ):
            return self._checkpoint
        return await self._persist_checkpoint(resolved_token, resolved_next_id)

    async def poll_once(self) -> list[ChangeEvent]:
        """Poll the async change stream cursor once, reconnecting on transient failures."""
        self._ensure_open()
        await self._ensure_checkpoint_loaded()
        docs: list[Mapping[str, Any]] = []
        attempts = 0
        while True:
            self._ensure_open()
            try:
                cursor = self._cursor if self._cursor is not None else await self._open_cursor()
                docs, exhausted = await self._read_batch_from_cursor(cursor)
                if exhausted:
                    await self._close_cursor()
                break
            except Exception as exc:
                await self._close_cursor()
                if not self._config.reconnect or not self._is_transient_error(exc):
                    raise
                attempts += 1
                if attempts > self._config.max_reconnect_attempts:
                    raise
                delay = self._reconnect_delay(attempts)
                if delay > 0.0:
                    await asyncio.sleep(delay)
        events: list[ChangeEvent] = []
        for doc in docs:
            event, operation, resume_token = self._prepare_document(doc)
            await self._finalize_document(event, operation, resume_token)
            events.append(event)
        return events

    async def stream(self) -> AsyncIterator[ChangeEvent]:
        """Yield ``ChangeEvent`` items asynchronously with bounded transient reconnects."""
        if self.closed:
            return
        await self._ensure_checkpoint_loaded()
        attempts = 0
        while not self.closed:
            try:
                cursor = self._cursor if self._cursor is not None else await self._open_cursor()
                doc, exhausted = await self._next_stream_doc(cursor)
            except Exception as exc:
                await self._close_cursor()
                if not self._config.reconnect or not self._is_transient_error(exc):
                    raise
                attempts += 1
                if attempts > self._config.max_reconnect_attempts:
                    raise
                delay = self._reconnect_delay(attempts)
                if delay > 0.0:
                    await asyncio.sleep(delay)
                continue
            if exhausted or doc is None:
                await self._close_cursor()
                return
            attempts = 0
            event, operation, resume_token = self._prepare_document(doc)
            yield event
            await self._finalize_document(event, operation, resume_token)

    async def aclose(self) -> None:
        """Close any active cursor and mark this change stream source closed."""
        self._closed = True
        await self._close_cursor()

    async def close(self) -> None:
        """Close this async change stream source (delegates to ``aclose()``)."""
        await self.aclose()

    async def __aenter__(self) -> "AsyncMongoDBChangeStreamSource":
        """Enter async context manager returning this source."""
        return self

    async def __aexit__(self, *args: object) -> None:
        """Close this source asynchronously on context manager exit."""
        await self.aclose()

    async def _resolve_maybe_awaitable(self, value: Any) -> Any:
        if isinstance(value, Awaitable):
            return await value
        return value

    async def _ensure_checkpoint_loaded(self) -> None:
        if self._initialized:
            return
        loaded = await self._resolve_maybe_awaitable(self._checkpoint_store.load(self._stream_key))
        self._apply_loaded_checkpoint(loaded)
        self._initialized = True

    async def _close_cursor(self) -> None:
        cursor = self._cursor
        self._cursor = None
        self._cursor_iter = None
        if cursor is None:
            return
        if isinstance(cursor, _AsyncAcloseable):
            with contextlib.suppress(Exception):
                await self._resolve_maybe_awaitable(cursor.aclose())
            return
        if isinstance(cursor, _SyncCloseable):
            with contextlib.suppress(Exception):
                await self._resolve_maybe_awaitable(cursor.close())

    async def _open_cursor(self) -> Any:
        await self._close_cursor()
        cursor = await self._driver.aggregate(
            self._config.collection,
            self.build_pipeline(),
            database=self._config.database,
            max_time_ms=self._config.max_await_time_ms,
            batch_size=self._config.batch_size,
        )
        self._cursor = cursor
        self._cursor_iter = None
        return cursor

    async def _persist_checkpoint(
        self,
        resume_token: Mapping[str, Any],
        next_event_id: int,
    ) -> MongoDBCheckpoint:
        target = self._build_next_checkpoint(resume_token, next_event_id)
        saved = cast(
            "MongoDBCheckpoint",
            await self._resolve_maybe_awaitable(
                self._checkpoint_store.save(target, expected=self._checkpoint),
            ),
        )
        self._checkpoint = saved
        return saved

    def _prepare_document(
        self,
        doc: Mapping[str, Any],
    ) -> tuple[ChangeEvent, str, dict[str, Any] | None]:
        operation, payload, resume_token = self._extract_event_fields(doc)
        _, event = self._feed.publish_event(operation, payload)
        return event, operation, resume_token

    async def _finalize_document(
        self,
        event: ChangeEvent,
        operation: str,
        resume_token: dict[str, Any] | None,
    ) -> None:
        self._last_event_invalidated = operation == "invalidate"
        if resume_token is not None:
            self._record_event_token(event, resume_token)
            await self._persist_checkpoint(resume_token, event.event_id + 1)

    @staticmethod
    def _is_cursor_closed(cursor: Any) -> bool:
        return isinstance(cursor, _HasClosed) and bool(cursor.closed)

    async def _read_batch_from_cursor(self, cursor: Any) -> tuple[list[Mapping[str, Any]], bool]:
        if isinstance(cursor, _AsyncFetchOneCursor):
            doc = await self._resolve_maybe_awaitable(cursor.fetch_one())
            if doc is None:
                return [], True
            return [doc], self._is_cursor_closed(cursor)
        if isinstance(cursor, _AsyncFetchBatchCursor):
            batch = list(await self._resolve_maybe_awaitable(cursor.fetch_batch(1)))
            exhausted = not batch or self._is_cursor_closed(cursor)
            return batch, exhausted
        if isinstance(cursor, AsyncIterator):
            try:
                doc = await anext(cursor)
            except StopAsyncIteration:
                return [], True
            return [doc], self._is_cursor_closed(cursor)
        if isinstance(cursor, AsyncIterable):
            if self._cursor_iter is None:
                self._cursor_iter = aiter(cursor)
            try:
                doc = await anext(self._cursor_iter)
            except StopAsyncIteration:
                return [], True
            return [doc], self._is_cursor_closed(cursor)
        if self._cursor_iter is None:
            self._cursor_iter = iter(cursor)
        try:
            sync_doc = next(self._cursor_iter)
        except StopIteration:
            return [], True
        return [sync_doc], self._is_cursor_closed(cursor)

    async def _next_stream_doc(self, cursor: Any) -> tuple[Mapping[str, Any] | None, bool]:
        if isinstance(cursor, AsyncIterator):
            try:
                return await anext(cursor), False
            except StopAsyncIteration:
                return None, True
        if isinstance(cursor, AsyncIterable):
            if self._cursor_iter is None:
                self._cursor_iter = aiter(cursor)
            try:
                return await anext(self._cursor_iter), False
            except StopAsyncIteration:
                return None, True
        if isinstance(cursor, _AsyncFetchOneCursor):
            doc = await self._resolve_maybe_awaitable(cursor.fetch_one())
            if doc is None:
                return None, True
            return doc, False
        if isinstance(cursor, _AsyncFetchBatchCursor):
            batch = list(await self._resolve_maybe_awaitable(cursor.fetch_batch(1)))
            if not batch:
                return None, True
            return batch[0], False
        if self._cursor_iter is None:
            self._cursor_iter = iter(cursor)
        try:
            return next(self._cursor_iter), False
        except StopIteration:
            return None, True
