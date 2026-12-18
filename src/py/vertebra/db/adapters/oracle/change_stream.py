"""Adapter-owned Oracle Flashback Version Query change stream and SCN checkpoints."""

import asyncio
import contextlib
import math
import threading
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, Protocol, Self, runtime_checkable

from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed
from vertebra.db.driver import (
    AsyncChangeSource,
    OperationalError,
    SerializationFailure,
    SyncChangeSource,
)
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.storage import SyncObjectStore

__all__ = (
    "AsyncOracleChangeStreamSource",
    "MemoryOracleCheckpointStore",
    "OracleChangeConfig",
    "OracleCheckpoint",
    "OracleCheckpointConflictError",
    "OracleCheckpointStore",
    "SyncOracleChangeStreamSource",
)

_OPERATION_MAP: dict[str, str] = {
    "I": "INSERT",
    "U": "UPDATE",
    "D": "DELETE",
}

_FLASHBACK_META_COLUMNS: frozenset[str] = frozenset(
    {
        "versions_startscn",
        "versions_endscn",
        "versions_operation",
        "versions_xid",
    }
)


class OracleCheckpointConflictError(SerializationFailure):
    """Raised when optimistic CAS checkpoint persistence detects a stale writer."""

    def __init__(
        self,
        message: str = "Oracle CDC checkpoint compare-and-swap conflict",
        *,
        table_key: str | None = None,
        expected_version: int | None = None,
        actual_version: int | None = None,
    ) -> None:
        """Initialize a checkpoint CAS conflict error carrying SQLSTATE 40001."""
        super().__init__(message)
        self.table_key = table_key
        self.expected_version = expected_version
        self.actual_version = actual_version


class OracleChangeConfig(FrozenBaseStruct, frozen=True, gc=False):
    """Configuration for Oracle Flashback Version Query CDC streaming."""

    table: str
    """Target Oracle table name."""

    schema: str | None = None
    """Optional Oracle schema owner qualifying ``table``."""

    start_scn: int | None = None
    """Optional starting SCN override when no durable checkpoint exists."""

    poll_interval_seconds: float = 0.5
    """Delay in seconds between Flashback poll iterations when streaming."""

    max_rows_per_poll: int = 1000
    """Maximum Flashback rows fetched per poll query."""

    cdc_config: CDCConfig | None = None
    """Optional ChangeFeed spill and replay configuration."""

    def __post_init__(self) -> None:
        """Validate identifiers, SCN bounds, and polling parameters."""
        validate_identifier(self.table, "table", allow_dots=False)
        if self.schema is not None:
            validate_identifier(self.schema, "schema", allow_dots=False)
        if self.start_scn is not None and (isinstance(self.start_scn, bool) or self.start_scn < 0):
            raise ImproperConfigurationError("start_scn must be a non-negative integer")
        if (
            isinstance(self.poll_interval_seconds, bool)
            or not math.isfinite(self.poll_interval_seconds)
            or self.poll_interval_seconds < 0.0
        ):
            raise ImproperConfigurationError("poll_interval_seconds must be >= 0.0")
        if isinstance(self.max_rows_per_poll, bool) or self.max_rows_per_poll < 1:
            raise ImproperConfigurationError("max_rows_per_poll must be >= 1")

    @property
    def table_key(self) -> str:
        """Return the canonical checkpoint key for the configured schema and table."""
        return f"{self.schema}.{self.table}" if self.schema is not None else self.table


class OracleCheckpoint(FrozenBaseStruct, frozen=True, gc=False):
    """Durable CAS-versioned SCN cursor paired with ChangeFeed position."""

    table_key: str
    """Canonical table checkpoint key."""

    scn: int
    """Monotonic durably acknowledged Oracle System Change Number."""

    next_event_id: int
    """Monotonic next ChangeFeed event sequence identifier."""

    version: int = 1
    """Monotonic optimistic CAS version counter."""

    def __post_init__(self) -> None:
        """Validate table key and monotone SCN/event/version counters."""
        if not self.table_key.strip():
            raise ValueError("table_key must not be empty")
        if isinstance(self.scn, bool) or self.scn < 0:
            raise ValueError("scn must be non-negative")
        if isinstance(self.next_event_id, bool) or self.next_event_id < 1:
            raise ValueError("next_event_id must be >= 1")
        if isinstance(self.version, bool) or self.version < 1:
            raise ValueError("version must be >= 1")

    def advance(self, *, scn: int, next_event_id: int) -> "OracleCheckpoint":
        """Return the next monotone checkpoint increment with ``version + 1``."""
        if scn < self.scn:
            raise ValueError(f"scn regression: {scn} < {self.scn}")
        if next_event_id < self.next_event_id:
            raise ValueError(f"next_event_id regression: {next_event_id} < {self.next_event_id}")
        return OracleCheckpoint(
            table_key=self.table_key,
            scn=scn,
            next_event_id=next_event_id,
            version=self.version + 1,
        )


@runtime_checkable
class OracleCheckpointStore(Protocol):
    """Protocol for optimistic CAS Oracle Flashback SCN checkpoint stores."""

    def load(self, table_key: str) -> OracleCheckpoint | None:
        """Load the latest persisted checkpoint for ``table_key`` or ``None``."""
        ...

    def save(
        self,
        checkpoint: OracleCheckpoint,
        *,
        expected: OracleCheckpoint | None,
    ) -> OracleCheckpoint:
        """Persist ``checkpoint`` atomically only if stored cursor matches ``expected``."""
        ...


class MemoryOracleCheckpointStore:
    """In-memory optimistic CAS checkpoint store enforcing single-writer fencing."""

    __slots__ = ("_checkpoints", "_lock")

    def __init__(self) -> None:
        """Initialize an empty thread-safe in-memory checkpoint table."""
        self._checkpoints: dict[str, OracleCheckpoint] = {}
        self._lock = threading.Lock()

    def load(self, table_key: str) -> OracleCheckpoint | None:
        """Return the persisted checkpoint for ``table_key`` if present."""
        with self._lock:
            return self._checkpoints.get(table_key)

    def save(
        self,
        checkpoint: OracleCheckpoint,
        *,
        expected: OracleCheckpoint | None,
    ) -> OracleCheckpoint:
        """Persist ``checkpoint`` using strict expected-version and monotonicity checks."""
        with self._lock:
            current = self._checkpoints.get(checkpoint.table_key)
            if expected is None:
                if current is not None:
                    raise OracleCheckpointConflictError(
                        "Checkpoint already exists for table_key",
                        table_key=checkpoint.table_key,
                        expected_version=None,
                        actual_version=current.version,
                    )
                if checkpoint.version != 1:
                    raise OracleCheckpointConflictError(
                        "Initial checkpoint save requires version == 1",
                        table_key=checkpoint.table_key,
                        expected_version=1,
                        actual_version=checkpoint.version,
                    )
            else:
                if expected.table_key != checkpoint.table_key:
                    raise OracleCheckpointConflictError(
                        "Checkpoint table_key does not match expected checkpoint",
                        table_key=checkpoint.table_key,
                        expected_version=expected.version,
                        actual_version=current.version if current is not None else None,
                    )
                if current is None or current.version != expected.version:
                    raise OracleCheckpointConflictError(
                        "Stale checkpoint writer detected during CAS save",
                        table_key=checkpoint.table_key,
                        expected_version=expected.version,
                        actual_version=current.version if current is not None else None,
                    )
                if checkpoint.version != expected.version + 1:
                    raise OracleCheckpointConflictError(
                        "Checkpoint CAS version must increment by 1",
                        table_key=checkpoint.table_key,
                        expected_version=expected.version + 1,
                        actual_version=checkpoint.version,
                    )
                if checkpoint.scn < current.scn:
                    raise OracleCheckpointConflictError(
                        "Checkpoint scn cannot regress",
                        table_key=checkpoint.table_key,
                        expected_version=expected.version,
                        actual_version=current.version,
                    )
                if checkpoint.next_event_id < current.next_event_id:
                    raise OracleCheckpointConflictError(
                        "Checkpoint next_event_id cannot regress",
                        table_key=checkpoint.table_key,
                        expected_version=expected.version,
                        actual_version=current.version,
                    )
            self._checkpoints[checkpoint.table_key] = checkpoint
            return checkpoint


class _SyncOracleSelectDriver(Protocol):
    """Synchronous row selection contract satisfied by ``SyncOracleDriver`` and stand-ins."""

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[Any]: ...


class _AsyncOracleSelectDriver(Protocol):
    """Asynchronous row selection contract satisfied by ``AsyncOracleDriver`` and stand-ins."""

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[Any]: ...


class _OracleChangeStreamBase[DriverT]:
    """Shared Flashback SQL builder, row decoder, and ChangeFeed state for Oracle CDC sources."""

    __slots__ = (
        "_checkpoint",
        "_checkpoint_store",
        "_closed",
        "_config",
        "_driver",
        "_feed",
    )

    def __init__(
        self,
        driver: DriverT,
        config: OracleChangeConfig,
        checkpoint_store: OracleCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> None:
        """Initialize shared Oracle Flashback CDC source state without executing queries."""
        self._driver = driver
        self._config = config
        self._checkpoint_store: OracleCheckpointStore = (
            checkpoint_store if checkpoint_store is not None else MemoryOracleCheckpointStore()
        )
        if feed is not None:
            self._feed = feed
        else:
            cdc_cfg = (
                config.cdc_config
                if config.cdc_config is not None
                else CDCConfig(
                    channel=f"oracle_cdc:{config.table_key}",
                    spill_prefix=f"cdc/oracle/{config.table_key}",
                )
            )
            self._feed = ChangeFeed(config=cdc_cfg, store=store)
        self._checkpoint: OracleCheckpoint | None = None
        self._closed = False

    @property
    def config(self) -> OracleChangeConfig:
        """Return the ``OracleChangeConfig``."""
        return self._config

    @property
    def checkpoint(self) -> OracleCheckpoint | None:
        """Return the latest persisted checkpoint known to this source."""
        return self._checkpoint

    @property
    def checkpoint_store(self) -> OracleCheckpointStore:
        """Return the backing ``OracleCheckpointStore``."""
        return self._checkpoint_store

    @property
    def feed(self) -> ChangeFeed:
        """Return the backing ``ChangeFeed`` managing history and object spill."""
        return self._feed

    @property
    def closed(self) -> bool:
        """Return whether this change source has been closed."""
        return self._closed

    def build_current_scn_query(self) -> str:
        """Return the SQL query reading the database's current SCN from ``V$DATABASE``."""
        return "SELECT CURRENT_SCN AS current_scn FROM V$DATABASE"

    def build_versions_query(self) -> str:
        """Return the parameterized Flashback ``VERSIONS BETWEEN SCN`` query."""
        quoted_table = self._quoted_table_name()
        return (
            "SELECT t.*, VERSIONS_STARTSCN, VERSIONS_ENDSCN, VERSIONS_OPERATION, "
            "RAWTOHEX(VERSIONS_XID) AS VERSIONS_XID "
            f"FROM {quoted_table} VERSIONS BETWEEN SCN :start_scn AND :end_scn t "
            "WHERE VERSIONS_OPERATION IS NOT NULL "
            "AND VERSIONS_STARTSCN IS NOT NULL "
            "AND VERSIONS_STARTSCN >= :start_scn "
            "ORDER BY VERSIONS_STARTSCN ASC "
            "FETCH FIRST :max_rows ROWS WITH TIES"
        )

    def replay_since(self, last_event_id: int) -> list[ChangeEvent]:
        """Return buffered ``ChangeEvent`` items with ``event_id > last_event_id``."""
        return self._feed.replay_since(last_event_id)

    def _is_closed(self) -> bool:
        return self._closed

    def _ensure_open(self) -> None:
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)

    def _quoted_table_name(self) -> str:
        table = validate_identifier(self._config.table, "table", allow_dots=False)
        if self._config.schema is not None:
            schema = validate_identifier(self._config.schema, "schema", allow_dots=False)
            return f'"{schema}"."{table}"'
        return f'"{table}"'

    def _sync_feed_cursor(self, next_event_id: int) -> None:
        with self._feed._id_lock:
            self._feed._next_id = max(self._feed._next_id, 1, int(next_event_id))

    def _load_initial_checkpoint(self) -> OracleCheckpoint | None:
        if self._checkpoint is not None:
            return self._checkpoint
        loaded = self._checkpoint_store.load(self._config.table_key)
        if loaded is not None:
            self._checkpoint = loaded
            self._sync_feed_cursor(loaded.next_event_id)
        return self._checkpoint

    def _anchor_baseline(self, current_scn: int) -> OracleCheckpoint:
        with self._feed._id_lock:
            next_event_id = max(1, self._feed._next_id)
        anchor = OracleCheckpoint(
            table_key=self._config.table_key,
            scn=current_scn,
            next_event_id=next_event_id,
            version=1,
        )
        saved = self._checkpoint_store.save(anchor, expected=None)
        self._checkpoint = saved
        return saved

    def _compute_window(self, end_scn: int) -> tuple[int, int] | None:
        checkpoint = self._checkpoint
        if checkpoint is not None:
            if end_scn <= checkpoint.scn:
                return None
            return (checkpoint.scn + 1, end_scn)
        start_scn = self._config.start_scn
        if start_scn is None or end_scn < start_scn:
            return None
        return (start_scn, end_scn)

    def _prepare_batch(self, rows: Sequence[Any], end_scn: int) -> tuple[list[ChangeEvent], int, int]:
        parsed = [self._parse_row(row) for row in rows]
        max_row_scn: int | None = None
        for _, _, row_start_scn in parsed:
            if row_start_scn is not None and (max_row_scn is None or row_start_scn > max_row_scn):
                max_row_scn = row_start_scn

        events = [self._feed.publish_event(operation, payload)[1] for operation, payload, _ in parsed]
        target_scn = max_row_scn if len(rows) >= self._config.max_rows_per_poll and max_row_scn is not None else end_scn
        with self._feed._id_lock:
            feed_next_id = max(1, self._feed._next_id)
        return events, target_scn, feed_next_id

    def _commit_checkpoint(self, target_scn: int, feed_next_id: int) -> None:
        if self._checkpoint is None:
            target = OracleCheckpoint(
                table_key=self._config.table_key,
                scn=target_scn,
                next_event_id=feed_next_id,
                version=1,
            )
            saved = self._checkpoint_store.save(target, expected=None)
        else:
            next_scn = max(self._checkpoint.scn, target_scn)
            next_event_id = max(self._checkpoint.next_event_id, feed_next_id)
            target = self._checkpoint.advance(scn=next_scn, next_event_id=next_event_id)
            saved = self._checkpoint_store.save(target, expected=self._checkpoint)
        self._checkpoint = saved

    def _parse_row(self, row: Any) -> tuple[str, dict[str, Any], int | None]:
        if not isinstance(row, Mapping):
            msg = f"Expected mapping row from Oracle Flashback query, got {type(row).__name__}"
            raise OperationalError(msg)
        raw_op = _row_get_ci(row, "versions_operation")
        op_code = str(raw_op).strip().upper() if raw_op is not None else ""
        operation = _OPERATION_MAP.get(op_code)
        if operation is None:
            msg = f"Unsupported Oracle VERSIONS_OPERATION value: {raw_op!r}"
            raise OperationalError(msg)

        start_scn_raw = _row_get_ci(row, "versions_startscn")
        end_scn_raw = _row_get_ci(row, "versions_endscn")
        xid_raw = _row_get_ci(row, "versions_xid")
        start_scn = int(start_scn_raw) if start_scn_raw is not None else None
        end_scn = int(end_scn_raw) if end_scn_raw is not None else None

        row_data: dict[str, Any] = {
            str(key): value for key, value in row.items() if str(key).lower() not in _FLASHBACK_META_COLUMNS
        }
        payload: dict[str, Any] = {
            "table": self._config.table,
            "schema": self._config.schema,
            "table_key": self._config.table_key,
            "operation": operation,
            "start_scn": start_scn,
            "end_scn": end_scn,
            "xid": str(xid_raw) if xid_raw is not None else None,
            "row": row_data,
        }
        return operation, payload, start_scn


class SyncOracleChangeStreamSource(_OracleChangeStreamBase[_SyncOracleSelectDriver], SyncChangeSource):
    """Synchronous Oracle Flashback Version Query change stream source."""

    __slots__ = ("_op_lock", "_stop_event")

    def __init__(
        self,
        driver: _SyncOracleSelectDriver,
        config: OracleChangeConfig,
        checkpoint_store: OracleCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> None:
        """Bind a synchronous Oracle driver, config, checkpoint store, and ChangeFeed."""
        super().__init__(driver, config, checkpoint_store, feed=feed, store=store)
        self._op_lock = threading.Lock()
        self._stop_event = threading.Event()

    def poll_once(self) -> list[ChangeEvent]:
        """Poll one SCN window synchronously, emit ``ChangeEvent`` items, and advance checkpoint."""
        events, target_scn, feed_next_id = self._poll_batch()
        if target_scn is not None and feed_next_id is not None:
            with self._op_lock:
                self._commit_checkpoint(target_scn, feed_next_id)
        return events

    def stream(self) -> Iterator[ChangeEvent]:
        """Yield ``ChangeEvent`` items synchronously across consecutive SCN poll windows."""
        while not self._is_closed():
            events, target_scn, feed_next_id = self._poll_batch()
            for event in events:
                if self._is_closed():
                    return
                yield event
            if target_scn is not None and feed_next_id is not None:
                with self._op_lock:
                    self._commit_checkpoint(target_scn, feed_next_id)
            if self._is_closed():
                return
            if self._config.poll_interval_seconds > 0.0:
                self._stop_event.wait(timeout=self._config.poll_interval_seconds)

    def close(self) -> None:
        """Stop active streaming loops."""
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

    def _poll_batch(self) -> tuple[list[ChangeEvent], int | None, int | None]:
        with self._op_lock:
            self._ensure_open()
            checkpoint = self._load_initial_checkpoint()
            end_scn = _extract_current_scn(self._driver.select(self.build_current_scn_query()))
            if checkpoint is None and self._config.start_scn is None:
                self._anchor_baseline(end_scn)
                return [], None, None
            window = self._compute_window(end_scn)
            if window is None:
                return [], None, None
            start_scn, window_end_scn = window
            rows = self._driver.select(
                self.build_versions_query(),
                {
                    "start_scn": start_scn,
                    "end_scn": window_end_scn,
                    "max_rows": self._config.max_rows_per_poll,
                },
            )
            return self._prepare_batch(rows, window_end_scn)


class AsyncOracleChangeStreamSource(_OracleChangeStreamBase[_AsyncOracleSelectDriver], AsyncChangeSource):
    """Asynchronous Oracle Flashback Version Query change stream source."""

    __slots__ = ("_op_lock", "_stop_event")

    def __init__(
        self,
        driver: _AsyncOracleSelectDriver,
        config: OracleChangeConfig,
        checkpoint_store: OracleCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> None:
        """Bind an asynchronous Oracle driver, config, checkpoint store, and ChangeFeed."""
        super().__init__(driver, config, checkpoint_store, feed=feed, store=store)
        self._op_lock = asyncio.Lock()
        self._stop_event = asyncio.Event()

    async def poll_once(self) -> list[ChangeEvent]:
        """Poll one SCN window asynchronously, emit ``ChangeEvent`` items, and advance checkpoint."""
        events, target_scn, feed_next_id = await self._poll_batch()
        if target_scn is not None and feed_next_id is not None:
            async with self._op_lock:
                self._commit_checkpoint(target_scn, feed_next_id)
        return events

    async def stream(self) -> AsyncIterator[ChangeEvent]:
        """Yield ``ChangeEvent`` items asynchronously across consecutive SCN poll windows."""
        while not self._is_closed():
            events, target_scn, feed_next_id = await self._poll_batch()
            for event in events:
                if self._is_closed():
                    return
                yield event
            if target_scn is not None and feed_next_id is not None:
                async with self._op_lock:
                    self._commit_checkpoint(target_scn, feed_next_id)
            if self._is_closed():
                return
            if self._config.poll_interval_seconds > 0.0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=self._config.poll_interval_seconds,
                    )
            else:
                await asyncio.sleep(0)

    async def aclose(self) -> None:
        """Stop active asynchronous streaming loops."""
        self._closed = True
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

    async def _poll_batch(self) -> tuple[list[ChangeEvent], int | None, int | None]:
        async with self._op_lock:
            self._ensure_open()
            checkpoint = self._load_initial_checkpoint()
            end_scn = _extract_current_scn(await self._driver.select(self.build_current_scn_query()))
            if checkpoint is None and self._config.start_scn is None:
                self._anchor_baseline(end_scn)
                return [], None, None
            window = self._compute_window(end_scn)
            if window is None:
                return [], None, None
            start_scn, window_end_scn = window
            rows = await self._driver.select(
                self.build_versions_query(),
                {
                    "start_scn": start_scn,
                    "end_scn": window_end_scn,
                    "max_rows": self._config.max_rows_per_poll,
                },
            )
            return self._prepare_batch(rows, window_end_scn)


def _row_get_ci(row: Mapping[str, Any], target_lower: str) -> Any:
    if target_lower in row:
        return row[target_lower]
    upper_key = target_lower.upper()
    if upper_key in row:
        return row[upper_key]
    for key, value in row.items():
        if str(key).lower() == target_lower:
            return value
    return None


def _extract_current_scn(rows: Sequence[Any]) -> int:
    if not rows:
        msg = "Oracle CURRENT_SCN query returned no rows"
        raise OperationalError(msg)
    first = rows[0]
    raw_value: Any
    if isinstance(first, Mapping):
        raw_value = _row_get_ci(first, "current_scn")
        if raw_value is None and first:
            raw_value = next(iter(first.values()))
    elif isinstance(first, Sequence) and not isinstance(first, str | bytes):
        raw_value = first[0] if first else None
    else:
        raw_value = first
    if raw_value is None:
        msg = "Oracle CURRENT_SCN value was NULL"
        raise OperationalError(msg)
    return int(raw_value)
