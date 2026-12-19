"""SQL Server Change Tracking change-stream sources, checkpoints, and ChangeFeed integration."""

import asyncio
import contextlib
import math
import threading
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Protocol, runtime_checkable

from vertebra._vertebra import OperationalError, SerializationFailure
from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed
from vertebra.db.driver.capabilities import AsyncChangeSource, SyncChangeSource
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError
from vertebra.utils.text import quote_bracket_identifier, validate_identifier

if TYPE_CHECKING:
    from vertebra.storage import SyncObjectStore

__all__ = (
    "AsyncMSSQLChangeStreamSource",
    "MSSQLChangeConfig",
    "MSSQLCheckpoint",
    "MSSQLCheckpointConflictError",
    "MSSQLCheckpointStore",
    "MemoryMSSQLCheckpointStore",
    "SyncMSSQLChangeStreamSource",
)

_OPERATION_MAP: Final[dict[str, str]] = {
    "I": "INSERT",
    "U": "UPDATE",
    "D": "DELETE",
}


class MSSQLCheckpointConflictError(SerializationFailure):
    """Raised when optimistic CAS checkpoint persistence detects a stale writer or regression."""

    def __init__(
        self,
        message: str = "MSSQL Change Tracking checkpoint compare-and-swap conflict",
        *,
        table_key: str | None = None,
        expected_version: int | None = None,
        actual_version: int | None = None,
    ) -> None:
        """Initialize a checkpoint conflict error with optional version metadata."""
        super().__init__(message)
        self.table_key = table_key
        self.expected_version = expected_version
        self.actual_version = actual_version


class MSSQLChangeConfig(FrozenBaseStruct, frozen=True, gc=False):
    """Configuration for SQL Server Change Tracking CDC polling."""

    table: str
    """Tracked table name."""

    schema: str = "dbo"
    """SQL Server schema owning the tracked table."""

    start_version: int | None = None
    """Optional starting Change Tracking sync version when no checkpoint exists."""

    poll_interval_seconds: float = 0.5
    """Delay in seconds between Change Tracking polls during streaming."""

    max_rows_per_poll: int = 1000
    """Maximum Change Tracking rows fetched per poll batch."""

    cdc_config: CDCConfig | None = None
    """Optional ChangeFeed spill and replay configuration."""

    def __post_init__(self) -> None:
        """Validate identifiers and Change Tracking polling bounds."""
        validate_identifier(self.table, "table", allow_dots=False)
        validate_identifier(self.schema, "schema", allow_dots=False)
        if self.start_version is not None and (isinstance(self.start_version, bool) or self.start_version < 0):
            msg = "start_version must be >= 0"
            raise ImproperConfigurationError(msg)
        if (
            isinstance(self.poll_interval_seconds, bool)
            or not math.isfinite(self.poll_interval_seconds)
            or self.poll_interval_seconds < 0.0
        ):
            msg = "poll_interval_seconds must be >= 0.0"
            raise ImproperConfigurationError(msg)
        if isinstance(self.max_rows_per_poll, bool) or self.max_rows_per_poll < 1:
            msg = "max_rows_per_poll must be >= 1"
            raise ImproperConfigurationError(msg)

    @property
    def table_key(self) -> str:
        """Return the canonical ``schema.table`` checkpoint key."""
        return f"{self.schema}.{self.table}"


class MSSQLCheckpoint(FrozenBaseStruct, frozen=True, gc=False):
    """Durable CAS-versioned SQL Server Change Tracking cursor paired with ChangeFeed position."""

    table_key: str
    """Canonical ``schema.table`` identifier."""

    sync_version: int
    """Monotonic SQL Server Change Tracking synchronization version."""

    next_event_id: int
    """Monotonic next ChangeFeed event sequence identifier."""

    version: int = 1
    """Monotonic optimistic CAS version counter."""

    def __post_init__(self) -> None:
        """Validate table key and monotonic checkpoint counters."""
        if not self.table_key.strip():
            msg = "table_key must not be empty"
            raise ValueError(msg)
        if isinstance(self.sync_version, bool) or self.sync_version < 0:
            msg = "sync_version must be >= 0"
            raise ValueError(msg)
        if isinstance(self.next_event_id, bool) or self.next_event_id < 1:
            msg = "next_event_id must be >= 1"
            raise ValueError(msg)
        if isinstance(self.version, bool) or self.version < 1:
            msg = "version must be >= 1"
            raise ValueError(msg)

    def advance(self, *, sync_version: int, next_event_id: int) -> "MSSQLCheckpoint":
        """Return the next monotonic checkpoint with ``version + 1``."""
        if sync_version < self.sync_version:
            msg = f"sync_version regression: {sync_version} < {self.sync_version}"
            raise ValueError(msg)
        if next_event_id < self.next_event_id:
            msg = f"next_event_id regression: {next_event_id} < {self.next_event_id}"
            raise ValueError(msg)
        return MSSQLCheckpoint(
            table_key=self.table_key,
            sync_version=sync_version,
            next_event_id=next_event_id,
            version=self.version + 1,
        )


@runtime_checkable
class MSSQLCheckpointStore(Protocol):
    """Protocol for optimistic compare-and-swap SQL Server Change Tracking checkpoint stores."""

    def load(self, table_key: str) -> MSSQLCheckpoint | None:
        """Load the latest persisted checkpoint for ``table_key`` or ``None``."""
        ...

    def save(
        self,
        checkpoint: MSSQLCheckpoint,
        *,
        expected: MSSQLCheckpoint | None,
    ) -> MSSQLCheckpoint:
        """Persist ``checkpoint`` atomically only when stored state matches ``expected``."""
        ...


class MemoryMSSQLCheckpointStore:
    """Thread-safe in-memory optimistic CAS checkpoint store for SQL Server Change Tracking."""

    __slots__ = ("_checkpoints", "_lock")

    def __init__(self) -> None:
        """Initialize an empty in-memory checkpoint table."""
        self._checkpoints: dict[str, MSSQLCheckpoint] = {}
        self._lock = threading.Lock()

    def load(self, table_key: str) -> MSSQLCheckpoint | None:
        """Return the persisted checkpoint for ``table_key`` if present."""
        with self._lock:
            return self._checkpoints.get(table_key)

    def save(
        self,
        checkpoint: MSSQLCheckpoint,
        *,
        expected: MSSQLCheckpoint | None,
    ) -> MSSQLCheckpoint:
        """Persist ``checkpoint`` using strict expected-version and monotonicity checks."""
        with self._lock:
            current = self._checkpoints.get(checkpoint.table_key)
            if expected is None:
                if current is not None:
                    raise MSSQLCheckpointConflictError(
                        "Checkpoint already exists for table_key",
                        table_key=checkpoint.table_key,
                        expected_version=None,
                        actual_version=current.version,
                    )
                if checkpoint.version != 1:
                    raise MSSQLCheckpointConflictError(
                        "Initial checkpoint save requires version == 1",
                        table_key=checkpoint.table_key,
                        expected_version=1,
                        actual_version=checkpoint.version,
                    )
            else:
                if expected.table_key != checkpoint.table_key:
                    raise MSSQLCheckpointConflictError(
                        "Checkpoint table_key does not match expected checkpoint",
                        table_key=checkpoint.table_key,
                        expected_version=expected.version,
                        actual_version=current.version if current is not None else None,
                    )
                if current is None or current.version != expected.version:
                    raise MSSQLCheckpointConflictError(
                        "Stale checkpoint writer detected during CAS save",
                        table_key=checkpoint.table_key,
                        expected_version=expected.version,
                        actual_version=current.version if current is not None else None,
                    )
                if checkpoint.version != expected.version + 1:
                    raise MSSQLCheckpointConflictError(
                        "Checkpoint CAS version must increment by 1",
                        table_key=checkpoint.table_key,
                        expected_version=expected.version + 1,
                        actual_version=checkpoint.version,
                    )
                if checkpoint.sync_version < current.sync_version:
                    raise MSSQLCheckpointConflictError(
                        "Checkpoint sync_version cannot regress",
                        table_key=checkpoint.table_key,
                        expected_version=expected.version,
                        actual_version=current.version,
                    )
                if checkpoint.next_event_id < current.next_event_id:
                    raise MSSQLCheckpointConflictError(
                        "Checkpoint next_event_id cannot regress",
                        table_key=checkpoint.table_key,
                        expected_version=expected.version,
                        actual_version=current.version,
                    )
            self._checkpoints[checkpoint.table_key] = checkpoint
            return checkpoint


class _SyncSelectDriver(Protocol):
    """Minimal synchronous select contract implemented by ``SyncMSSQLDriver``."""

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[Any]: ...

    def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any | None: ...


class _AsyncSelectDriver(Protocol):
    """Minimal asynchronous select contract implemented by ``AsyncMSSQLDriver``."""

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[Any]: ...

    async def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any | None: ...


class _BaseMSSQLChangeStreamSource[DriverT]:
    """Shared SQL Server Change Tracking query builders, ChangeFeed wiring, and checkpoint state."""

    __slots__ = (
        "_checkpoint",
        "_checkpoint_store",
        "_closed",
        "_config",
        "_driver",
        "_feed",
        "_initialized",
    )

    def __init__(
        self,
        driver: DriverT,
        config: MSSQLChangeConfig,
        checkpoint_store: MSSQLCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> None:
        """Bind the MSSQL driver, validated config, checkpoint store, and ChangeFeed."""
        self._driver = driver
        self._config = config
        self._checkpoint_store: MSSQLCheckpointStore = checkpoint_store or MemoryMSSQLCheckpointStore()
        resolved_cdc = config.cdc_config or CDCConfig(
            channel=f"mssql:{config.schema}.{config.table}",
            spill_prefix=f"cdc/mssql/{config.schema}/{config.table}",
        )
        self._feed = feed if feed is not None else ChangeFeed(resolved_cdc, store=store)
        self._checkpoint: MSSQLCheckpoint | None = None
        self._closed = False
        self._initialized = False

    @property
    def config(self) -> MSSQLChangeConfig:
        """Return the ``MSSQLChangeConfig`` for this source."""
        return self._config

    @property
    def checkpoint(self) -> MSSQLCheckpoint | None:
        """Return the latest durable ``MSSQLCheckpoint`` known to this source."""
        return self._checkpoint

    @property
    def checkpoint_store(self) -> MSSQLCheckpointStore:
        """Return the backing ``MSSQLCheckpointStore``."""
        return self._checkpoint_store

    @property
    def feed(self) -> ChangeFeed:
        """Return the backing ``ChangeFeed`` managing history replay and spill."""
        return self._feed

    @property
    def closed(self) -> bool:
        """Return whether this change source has been closed."""
        return self._closed

    @property
    def table_key(self) -> str:
        """Return the canonical ``schema.table`` checkpoint key."""
        return self._config.table_key

    def build_current_version_query(self) -> str:
        """Build the SQL Server Change Tracking current-version query."""
        return "SELECT CHANGE_TRACKING_CURRENT_VERSION() AS current_version"

    def build_min_valid_version_query(self) -> str:
        """Build the SQL Server ``CHANGE_TRACKING_MIN_VALID_VERSION`` query for the tracked table."""
        schema_name = validate_identifier(self._config.schema, "schema", allow_dots=False)
        table_name = validate_identifier(self._config.table, "table", allow_dots=False)
        schema_ident = quote_bracket_identifier(schema_name)
        table_ident = quote_bracket_identifier(table_name)
        return (
            f"SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('{schema_ident}.{table_ident}')) AS min_valid_version"
        )

    def build_changes_query(self) -> str:
        """Build the parameterized ``CHANGETABLE(CHANGES ...)`` query with bracket-quoted identifiers."""
        schema_name = validate_identifier(self._config.schema, "schema", allow_dots=False)
        table_name = validate_identifier(self._config.table, "table", allow_dots=False)
        schema_ident = quote_bracket_identifier(schema_name)
        table_ident = quote_bracket_identifier(table_name)
        return (
            f"SELECT TOP ({self._config.max_rows_per_poll}) WITH TIES "
            "CT.SYS_CHANGE_VERSION, CT.SYS_CHANGE_OPERATION, CT.* "
            f"FROM CHANGETABLE(CHANGES {schema_ident}.{table_ident}, @P1) AS CT "
            "WHERE CT.SYS_CHANGE_VERSION <= @P2 "
            "ORDER BY CT.SYS_CHANGE_VERSION ASC"
        )

    def replay_since(self, last_event_id: int) -> list[ChangeEvent]:
        """Return buffered ``ChangeEvent`` items emitted after ``last_event_id``."""
        return self._feed.replay_since(last_event_id)

    def _is_closed(self) -> bool:
        return self._closed

    def _ensure_open(self) -> None:
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)

    def _ensure_initialized(self) -> None:
        if self._initialized:
            return
        loaded = self._checkpoint_store.load(self._config.table_key)
        if loaded is not None:
            self._checkpoint = loaded
            with self._feed._id_lock:
                self._feed._next_id = max(self._feed._next_id, 1, int(loaded.next_event_id))
        self._initialized = True

    def _last_version(self) -> int:
        if self._checkpoint is not None:
            return self._checkpoint.sync_version
        if self._config.start_version is not None:
            return self._config.start_version
        return 0

    @staticmethod
    def _lookup_field(row: Mapping[str, Any], target: str) -> Any:
        if target in row:
            return row[target]
        lowered = target.lower()
        if lowered in row:
            return row[lowered]
        uppered = target.upper()
        if uppered in row:
            return row[uppered]
        for key, value in row.items():
            if key.lower() == lowered:
                return value
        return None

    @classmethod
    def _extract_current_version(cls, row: Any) -> int:
        raw_version: Any = None
        if isinstance(row, Mapping):
            raw_version = cls._lookup_field(row, "current_version")
            if raw_version is None and len(row) == 1:
                raw_version = next(iter(row.values()))
        elif isinstance(row, (tuple, list)) and row:
            raw_version = row[0]
        if raw_version is None:
            msg = "SQL Server Change Tracking is not enabled on database"
            raise OperationalError(msg)
        return int(raw_version)

    def _validate_min_valid_version(self, row: Any, last_version: int) -> None:
        raw_version: Any = None
        if isinstance(row, Mapping):
            raw_version = self._lookup_field(row, "min_valid_version")
            if raw_version is None and len(row) == 1:
                raw_version = next(iter(row.values()))
        elif isinstance(row, (tuple, list)) and row:
            raw_version = row[0]
        if raw_version is None:
            msg = f"SQL Server Change Tracking is not enabled on table {self._config.table_key}"
            raise OperationalError(msg)
        min_valid_version = int(raw_version)
        if min_valid_version > last_version:
            msg = (
                f"SQL Server Change Tracking retention gap for {self._config.table_key}: "
                f"last_version {last_version} < min_valid_version {min_valid_version}"
            )
            raise OperationalError(msg)

    def _prepare_batch(
        self,
        rows: Sequence[Any],
        last_version: int,
        target_version: int,
    ) -> tuple[list[ChangeEvent], int | None, int | None]:
        emitted: list[ChangeEvent] = []
        max_row_version = last_version
        for raw_row in rows:
            if isinstance(raw_row, Mapping):
                row_dict = dict(raw_row)
                raw_row_version = self._lookup_field(raw_row, "SYS_CHANGE_VERSION")
                raw_op = self._lookup_field(raw_row, "SYS_CHANGE_OPERATION")
            else:
                row_dict = {"value": raw_row}
                raw_row_version = None
                raw_op = None
            row_version = int(raw_row_version) if raw_row_version is not None else target_version
            if row_version > max_row_version:
                max_row_version = row_version
            op_code = str(raw_op).strip().upper() if raw_op is not None else ""
            operation = _OPERATION_MAP.get(op_code, op_code or "CHANGE")
            payload: dict[str, Any] = {
                "schema": self._config.schema,
                "table": self._config.table,
                "sync_version": row_version,
                "operation_code": op_code,
                "row": row_dict,
            }
            _, evt = self._feed.publish_event(operation, payload)
            emitted.append(evt)

        next_sync_version = (
            max_row_version
            if len(rows) >= self._config.max_rows_per_poll and max_row_version > last_version
            else target_version
        )
        if next_sync_version > last_version:
            with self._feed._id_lock:
                next_event_id = max(1, self._feed._next_id)
            return emitted, next_sync_version, next_event_id
        return emitted, None, None

    def _commit_checkpoint(self, next_sync_version: int, next_event_id: int) -> None:
        expected = self._checkpoint
        if expected is None:
            candidate = MSSQLCheckpoint(
                table_key=self._config.table_key,
                sync_version=next_sync_version,
                next_event_id=next_event_id,
                version=1,
            )
        else:
            candidate = expected.advance(
                sync_version=next_sync_version,
                next_event_id=next_event_id,
            )
        self._checkpoint = self._checkpoint_store.save(candidate, expected=expected)


class SyncMSSQLChangeStreamSource(_BaseMSSQLChangeStreamSource[_SyncSelectDriver], SyncChangeSource):
    """Synchronous SQL Server Change Tracking stream reader backed by ``ChangeFeed``."""

    __slots__ = ("_op_lock", "_stop_event")

    def __init__(
        self,
        driver: _SyncSelectDriver,
        config: MSSQLChangeConfig,
        checkpoint_store: MSSQLCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> None:
        """Initialize the synchronous SQL Server Change Tracking stream source."""
        super().__init__(driver, config, checkpoint_store, feed=feed, store=store)
        self._op_lock = threading.Lock()
        self._stop_event = threading.Event()

    def poll_once(self) -> list[ChangeEvent]:
        """Poll SQL Server Change Tracking once, publish events, and advance the checkpoint."""
        events, next_sync_version, next_event_id = self._poll_batch()
        if next_sync_version is not None and next_event_id is not None:
            with self._op_lock:
                self._commit_checkpoint(next_sync_version, next_event_id)
        return events

    def stream(self) -> Iterator[ChangeEvent]:
        """Yield ``ChangeEvent`` items synchronously as Change Tracking versions advance."""
        while not self._is_closed():
            events, next_sync_version, next_event_id = self._poll_batch()
            for event in events:
                if self._is_closed():
                    return
                yield event
            if next_sync_version is not None and next_event_id is not None:
                with self._op_lock:
                    self._commit_checkpoint(next_sync_version, next_event_id)
            if self._is_closed():
                return
            if self._config.poll_interval_seconds > 0.0:
                self._stop_event.wait(self._config.poll_interval_seconds)

    def close(self) -> None:
        """Close the change source and wake any sleeping synchronous stream loop."""
        self._closed = True
        self._stop_event.set()

    def __enter__(self) -> "SyncMSSQLChangeStreamSource":
        """Enter a synchronous context manager returning this source."""
        return self

    def __exit__(self, *args: object) -> None:
        """Close the change stream source on context exit."""
        self.close()

    def _poll_batch(self) -> tuple[list[ChangeEvent], int | None, int | None]:
        with self._op_lock:
            self._ensure_open()
            self._ensure_initialized()
            last_version = self._last_version()
            version_row = self._driver.select_one_or_none(self.build_current_version_query())
            target_version = self._extract_current_version(version_row)
            if target_version <= last_version:
                return [], None, None
            min_valid_row = self._driver.select_one_or_none(self.build_min_valid_version_query())
            self._validate_min_valid_version(min_valid_row, last_version)
            rows = self._driver.select(self.build_changes_query(), (last_version, target_version))
            return self._prepare_batch(rows, last_version, target_version)


class AsyncMSSQLChangeStreamSource(_BaseMSSQLChangeStreamSource[_AsyncSelectDriver], AsyncChangeSource):
    """Asynchronous SQL Server Change Tracking stream reader backed by ``ChangeFeed``."""

    __slots__ = ("_op_lock", "_stop_event")

    def __init__(
        self,
        driver: _AsyncSelectDriver,
        config: MSSQLChangeConfig,
        checkpoint_store: MSSQLCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> None:
        """Initialize the asynchronous SQL Server Change Tracking stream source."""
        super().__init__(driver, config, checkpoint_store, feed=feed, store=store)
        self._op_lock = asyncio.Lock()
        self._stop_event: asyncio.Event | None = None

    async def poll_once(self) -> list[ChangeEvent]:
        """Poll SQL Server Change Tracking once asynchronously, publish events, and advance the checkpoint."""
        events, next_sync_version, next_event_id = await self._poll_batch()
        if next_sync_version is not None and next_event_id is not None:
            async with self._op_lock:
                self._commit_checkpoint(next_sync_version, next_event_id)
        return events

    async def stream(self) -> AsyncIterator[ChangeEvent]:
        """Yield ``ChangeEvent`` items asynchronously as Change Tracking versions advance."""
        stop_event = self._get_stop_event()
        while not self._is_closed():
            events, next_sync_version, next_event_id = await self._poll_batch()
            for event in events:
                if self._is_closed():
                    return
                yield event
            if next_sync_version is not None and next_event_id is not None:
                async with self._op_lock:
                    self._commit_checkpoint(next_sync_version, next_event_id)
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

    async def __aenter__(self) -> "AsyncMSSQLChangeStreamSource":
        """Enter an asynchronous context manager returning this source."""
        return self

    async def __aexit__(self, *args: object) -> None:
        """Close the change stream source on asynchronous context exit."""
        await self.aclose()

    async def _poll_batch(self) -> tuple[list[ChangeEvent], int | None, int | None]:
        async with self._op_lock:
            self._ensure_open()
            self._ensure_initialized()
            last_version = self._last_version()
            version_row = await self._driver.select_one_or_none(self.build_current_version_query())
            target_version = self._extract_current_version(version_row)
            if target_version <= last_version:
                return [], None, None
            min_valid_row = await self._driver.select_one_or_none(self.build_min_valid_version_query())
            self._validate_min_valid_version(min_valid_row, last_version)
            rows = await self._driver.select(self.build_changes_query(), (last_version, target_version))
            return self._prepare_batch(rows, last_version, target_version)

    def _get_stop_event(self) -> asyncio.Event:
        if self._stop_event is None:
            self._stop_event = asyncio.Event()
            if self._closed:
                self._stop_event.set()
        return self._stop_event
