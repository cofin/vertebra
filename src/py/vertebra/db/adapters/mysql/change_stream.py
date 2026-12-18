"""MySQL and MariaDB binary-log change-stream sources, checkpoints, and ChangeFeed integration."""

import asyncio
import contextlib
import math
import re
import threading
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, Final, Protocol, Self, runtime_checkable

from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed
from vertebra.db.driver import (
    AsyncChangeSource,
    DatabaseError,
    OperationalError,
    ProgrammingError,
    SerializationFailure,
    SyncChangeSource,
)
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra.storage import SyncObjectStore

__all__ = (
    "AsyncMySQLChangeStreamSource",
    "MemoryMySQLCheckpointStore",
    "MySQLChangeConfig",
    "MySQLCheckpoint",
    "MySQLCheckpointConflictError",
    "MySQLCheckpointStore",
    "SyncMySQLChangeStreamSource",
)

_LOG_FILE_PATTERN: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9._-]+$")
_ROTATE_INFO_PATTERN: Final[re.Pattern[str]] = re.compile(r"^(.+?)(?:;\s*pos=\d+\s*)?$", re.IGNORECASE)
_MIN_BINLOG_POSITION: Final[int] = 4

_OPERATION_MAP: Final[dict[str, str]] = {
    "Write_rows": "INSERT",
    "Write_rows_v1": "INSERT",
    "Update_rows": "UPDATE",
    "Update_rows_v1": "UPDATE",
    "Delete_rows": "DELETE",
    "Delete_rows_v1": "DELETE",
}


class MySQLCheckpointConflictError(SerializationFailure):
    """Raised when optimistic CAS checkpoint persistence detects a stale writer or regression."""

    def __init__(
        self,
        message: str = "MySQL binlog checkpoint compare-and-swap conflict",
        *,
        stream_key: str | None = None,
        expected_version: int | None = None,
        actual_version: int | None = None,
    ) -> None:
        """Initialize a checkpoint conflict error with optional version metadata."""
        super().__init__(message)
        self.stream_key = stream_key
        self.expected_version = expected_version
        self.actual_version = actual_version


class MySQLChangeConfig(FrozenBaseStruct, frozen=True, gc=False):
    """Configuration for MySQL and MariaDB binary-log CDC polling."""

    log_file: str | None = None
    """Optional starting binary-log filename; resolved via ``SHOW BINARY LOG STATUS`` when omitted."""

    start_position: int = _MIN_BINLOG_POSITION
    """Starting byte offset within the binary log (minimum 4)."""

    poll_interval_seconds: float = 0.5
    """Delay in seconds between ``SHOW BINLOG EVENTS`` polls during streaming."""

    batch_limit: int = 500
    """Maximum binary-log events fetched per ``SHOW BINLOG EVENTS`` query."""

    include_event_types: tuple[str, ...] = ("Write_rows", "Update_rows", "Delete_rows", "Query", "Xid")
    """Binary-log ``Event_type`` values mapped into ``ChangeEvent`` items."""

    cdc_config: CDCConfig | None = None
    """Optional ``ChangeFeed`` spill and replay configuration."""

    stream_key: str = "mysql:binlog"
    """Logical checkpoint stream key used to persist ``(log_file, position)``."""

    def __post_init__(self) -> None:
        """Validate binary-log filename, starting offset, and polling bounds."""
        if self.log_file is not None:
            _validate_log_file(self.log_file, "log_file")
        if isinstance(self.start_position, bool) or self.start_position < _MIN_BINLOG_POSITION:
            msg = "start_position must be >= 4"
            raise ImproperConfigurationError(msg)
        if (
            isinstance(self.poll_interval_seconds, bool)
            or not math.isfinite(self.poll_interval_seconds)
            or self.poll_interval_seconds < 0.0
        ):
            msg = "poll_interval_seconds must be >= 0.0"
            raise ImproperConfigurationError(msg)
        if isinstance(self.batch_limit, bool) or self.batch_limit < 1:
            msg = "batch_limit must be >= 1"
            raise ImproperConfigurationError(msg)
        if not self.stream_key.strip():
            msg = "stream_key must not be empty"
            raise ImproperConfigurationError(msg)


class MySQLCheckpoint(FrozenBaseStruct, frozen=True, gc=False):
    """Durable CAS-versioned MySQL binary-log cursor paired with ``ChangeFeed`` position."""

    stream_key: str
    """Logical checkpoint stream key."""

    log_file: str
    """Current binary-log filename."""

    position: int
    """Monotonic byte offset within ``log_file``."""

    next_event_id: int
    """Monotonic next ``ChangeFeed`` event sequence identifier."""

    version: int = 1
    """Monotonic optimistic CAS version counter."""

    def __post_init__(self) -> None:
        """Validate stream key, binary-log filename, and monotonic checkpoint counters."""
        if not self.stream_key.strip():
            msg = "stream_key must not be empty"
            raise ValueError(msg)
        _validate_log_file(self.log_file, "log_file")
        if isinstance(self.position, bool) or self.position < _MIN_BINLOG_POSITION:
            msg = "position must be >= 4"
            raise ValueError(msg)
        if isinstance(self.next_event_id, bool) or self.next_event_id < 1:
            msg = "next_event_id must be >= 1"
            raise ValueError(msg)
        if isinstance(self.version, bool) or self.version < 1:
            msg = "version must be >= 1"
            raise ValueError(msg)

    def advance(self, *, log_file: str, position: int, next_event_id: int) -> "MySQLCheckpoint":
        """Return the next monotonic checkpoint with ``version + 1``."""
        _validate_log_file(log_file, "log_file")
        if log_file == self.log_file and position < self.position:
            msg = f"position regression within {log_file}: {position} < {self.position}"
            raise ValueError(msg)
        if next_event_id < self.next_event_id:
            msg = f"next_event_id regression: {next_event_id} < {self.next_event_id}"
            raise ValueError(msg)
        return MySQLCheckpoint(
            stream_key=self.stream_key,
            log_file=log_file,
            position=position,
            next_event_id=next_event_id,
            version=self.version + 1,
        )


@runtime_checkable
class MySQLCheckpointStore(Protocol):
    """Protocol for optimistic compare-and-swap MySQL binary-log checkpoint stores."""

    def load(self, stream_key: str) -> MySQLCheckpoint | None:
        """Load the latest persisted checkpoint for ``stream_key`` or ``None``."""
        ...

    def save(
        self,
        checkpoint: MySQLCheckpoint,
        *,
        expected: MySQLCheckpoint | None,
    ) -> MySQLCheckpoint:
        """Persist ``checkpoint`` atomically only when stored state matches ``expected``."""
        ...


class MemoryMySQLCheckpointStore:
    """Thread-safe in-memory optimistic CAS checkpoint store for MySQL binary-log streams."""

    __slots__ = ("_checkpoints", "_lock")

    def __init__(self) -> None:
        """Initialize an empty in-memory checkpoint table."""
        self._checkpoints: dict[str, MySQLCheckpoint] = {}
        self._lock = threading.Lock()

    def load(self, stream_key: str) -> MySQLCheckpoint | None:
        """Return the persisted checkpoint for ``stream_key`` if present."""
        with self._lock:
            return self._checkpoints.get(stream_key)

    def save(
        self,
        checkpoint: MySQLCheckpoint,
        *,
        expected: MySQLCheckpoint | None,
    ) -> MySQLCheckpoint:
        """Persist ``checkpoint`` using strict expected-version and monotonicity checks."""
        with self._lock:
            current = self._checkpoints.get(checkpoint.stream_key)
            if expected is None:
                if current is not None:
                    raise MySQLCheckpointConflictError(
                        "Checkpoint already exists for stream_key",
                        stream_key=checkpoint.stream_key,
                        expected_version=None,
                        actual_version=current.version,
                    )
                if checkpoint.version != 1:
                    raise MySQLCheckpointConflictError(
                        "Initial checkpoint save requires version == 1",
                        stream_key=checkpoint.stream_key,
                        expected_version=1,
                        actual_version=checkpoint.version,
                    )
            else:
                if expected.stream_key != checkpoint.stream_key:
                    raise MySQLCheckpointConflictError(
                        "Checkpoint stream_key does not match expected checkpoint",
                        stream_key=checkpoint.stream_key,
                        expected_version=expected.version,
                        actual_version=current.version if current is not None else None,
                    )
                if current is None or current.version != expected.version:
                    raise MySQLCheckpointConflictError(
                        "Stale checkpoint writer detected during CAS save",
                        stream_key=checkpoint.stream_key,
                        expected_version=expected.version,
                        actual_version=current.version if current is not None else None,
                    )
                if checkpoint.version != expected.version + 1:
                    raise MySQLCheckpointConflictError(
                        "Checkpoint CAS version must increment by 1",
                        stream_key=checkpoint.stream_key,
                        expected_version=expected.version + 1,
                        actual_version=checkpoint.version,
                    )
                if checkpoint.log_file == current.log_file and checkpoint.position < current.position:
                    raise MySQLCheckpointConflictError(
                        "Checkpoint position cannot regress within the same log_file",
                        stream_key=checkpoint.stream_key,
                        expected_version=expected.version,
                        actual_version=current.version,
                    )
                if checkpoint.next_event_id < current.next_event_id:
                    raise MySQLCheckpointConflictError(
                        "Checkpoint next_event_id cannot regress",
                        stream_key=checkpoint.stream_key,
                        expected_version=expected.version,
                        actual_version=current.version,
                    )
            self._checkpoints[checkpoint.stream_key] = checkpoint
            return checkpoint


class _SyncMySQLSelectDriver(Protocol):
    """Minimal synchronous select contract implemented by ``SyncMySQLDriver``."""

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[Any]: ...


class _AsyncMySQLSelectDriver(Protocol):
    """Minimal asynchronous select contract implemented by ``AsyncMySQLDriver``."""

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[Any]: ...


class _BaseMySQLChangeStreamSource[DriverT]:
    """Shared MySQL binary-log query builders, ChangeFeed wiring, and checkpoint state."""

    __slots__ = (
        "_checkpoint",
        "_checkpoint_store",
        "_closed",
        "_config",
        "_cursor_log_file",
        "_cursor_position",
        "_driver",
        "_feed",
        "_include_event_types",
        "_initialized",
    )

    def __init__(
        self,
        driver: DriverT,
        config: MySQLChangeConfig | None = None,
        checkpoint_store: MySQLCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> None:
        """Bind the MySQL driver, validated config, checkpoint store, and ChangeFeed."""
        resolved_config = config or MySQLChangeConfig()
        self._driver = driver
        self._config = resolved_config
        self._checkpoint_store: MySQLCheckpointStore = checkpoint_store or MemoryMySQLCheckpointStore()
        resolved_cdc = resolved_config.cdc_config or CDCConfig(
            channel=resolved_config.stream_key,
            spill_prefix="cdc/mysql",
        )
        self._feed = feed if feed is not None else ChangeFeed(resolved_cdc, store=store)
        self._include_event_types: frozenset[str] = frozenset(resolved_config.include_event_types)
        self._checkpoint: MySQLCheckpoint | None = None
        self._cursor_log_file: str | None = None
        self._cursor_position: int | None = None
        self._closed = False
        self._initialized = False

    @property
    def config(self) -> MySQLChangeConfig:
        """Return the ``MySQLChangeConfig`` for this source."""
        return self._config

    @property
    def checkpoint(self) -> MySQLCheckpoint | None:
        """Return the latest durable ``MySQLCheckpoint`` known to this source."""
        return self._checkpoint

    @property
    def checkpoint_store(self) -> MySQLCheckpointStore:
        """Return the backing ``MySQLCheckpointStore``."""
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
    def stream_key(self) -> str:
        """Return the logical checkpoint stream key."""
        return self._config.stream_key

    def build_binlog_events_query(self, log_file: str, position: int, limit: int | None = None) -> str:
        """Build a validated ``SHOW BINLOG EVENTS IN '<file>' FROM <pos> LIMIT <limit>`` query."""
        validated_file = _validate_log_file(log_file, "log_file")
        if isinstance(position, bool) or position < _MIN_BINLOG_POSITION:
            msg = "position must be >= 4"
            raise ImproperConfigurationError(msg)
        resolved_limit = self._config.batch_limit if limit is None else limit
        if isinstance(resolved_limit, bool) or resolved_limit < 1:
            msg = "limit must be >= 1"
            raise ImproperConfigurationError(msg)
        return f"SHOW BINLOG EVENTS IN '{validated_file}' FROM {int(position)} LIMIT {int(resolved_limit)}"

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
        loaded = self._checkpoint_store.load(self._config.stream_key)
        if loaded is not None:
            self._checkpoint = loaded
            self._cursor_log_file = loaded.log_file
            self._cursor_position = loaded.position
            with self._feed._id_lock:
                self._feed._next_id = max(self._feed._next_id, 1, int(loaded.next_event_id))
        elif self._config.log_file is not None:
            self._cursor_log_file = self._config.log_file
            self._cursor_position = self._config.start_position
        self._initialized = True

    def _extract_status_position(self, rows: Sequence[Any]) -> tuple[str, int]:
        if not rows:
            msg = "MySQL binary logging is disabled or unavailable"
            raise OperationalError(msg)
        row = rows[0]
        raw_file: Any = None
        raw_pos: Any = None
        if isinstance(row, Mapping):
            raw_file = _lookup_field(row, "File")
            raw_pos = _lookup_field(row, "Position")
        elif isinstance(row, (tuple, list)):
            if len(row) >= 1:
                raw_file = row[0]
            if len(row) >= 2:
                raw_pos = row[1]
        if raw_file is None or not str(raw_file).strip():
            msg = "MySQL binary logging is disabled or unavailable"
            raise OperationalError(msg)
        log_file = _validate_log_file(str(raw_file).strip(), "log_file")
        position = int(raw_pos) if raw_pos is not None else self._config.start_position
        return log_file, max(_MIN_BINLOG_POSITION, position)

    def _persist_checkpoint(self, log_file: str, position: int, next_event_id: int) -> MySQLCheckpoint:
        _validate_log_file(log_file, "log_file")
        expected = self._checkpoint
        if expected is None:
            candidate = MySQLCheckpoint(
                stream_key=self._config.stream_key,
                log_file=log_file,
                position=position,
                next_event_id=next_event_id,
                version=1,
            )
        else:
            if (
                expected.log_file == log_file
                and expected.position == position
                and expected.next_event_id == next_event_id
            ):
                return expected
            candidate = expected.advance(
                log_file=log_file,
                position=position,
                next_event_id=max(expected.next_event_id, next_event_id),
            )
        saved = self._checkpoint_store.save(candidate, expected=expected)
        self._checkpoint = saved
        self._cursor_log_file = saved.log_file
        self._cursor_position = saved.position
        return saved

    def _acknowledge_target(
        self,
        target: ChangeEvent | int | None = None,
        *,
        log_file: str | None = None,
        position: int | None = None,
        next_event_id: int | None = None,
    ) -> MySQLCheckpoint:
        resolved_file, resolved_pos, resolved_next_id = self._resolve_ack_target(
            target,
            log_file=log_file,
            position=position,
            next_event_id=next_event_id,
        )
        expected = self._checkpoint
        if expected is not None:
            if isinstance(target, ChangeEvent) and resolved_next_id <= expected.next_event_id:
                return expected
            if (
                resolved_file == expected.log_file
                and resolved_pos <= expected.position
                and resolved_next_id <= expected.next_event_id
            ):
                return expected
        return self._persist_checkpoint(resolved_file, resolved_pos, resolved_next_id)

    def _resolve_ack_target(
        self,
        target: ChangeEvent | int | None = None,
        *,
        log_file: str | None = None,
        position: int | None = None,
        next_event_id: int | None = None,
    ) -> tuple[str, int, int]:
        resolved_file = log_file
        resolved_pos = position
        resolved_next_id = next_event_id
        if isinstance(target, ChangeEvent):
            payload_file = target.payload.get("log_file")
            payload_pos = target.payload.get("end_log_pos")
            if resolved_file is None and payload_file is not None:
                resolved_file = str(payload_file)
            if resolved_pos is None and payload_pos is not None:
                resolved_pos = int(payload_pos)
            if resolved_next_id is None:
                resolved_next_id = target.event_id + 1
        elif isinstance(target, int) and not isinstance(target, bool):
            if resolved_pos is None:
                resolved_pos = target
        elif target is not None:
            msg = f"Unsupported acknowledge target type: {type(target).__name__}"
            raise TypeError(msg)

        if resolved_file is None:
            resolved_file = self._cursor_log_file or (
                self._checkpoint.log_file if self._checkpoint is not None else self._config.log_file
            )
        if resolved_file is None:
            msg = "No MySQL binlog log_file available to acknowledge"
            raise OperationalError(msg)
        validated_file = _validate_log_file(resolved_file, "log_file")

        if resolved_pos is None:
            resolved_pos = self._cursor_position or (
                self._checkpoint.position if self._checkpoint is not None else None
            )
        if resolved_pos is None:
            msg = "No MySQL binlog position available to acknowledge"
            raise OperationalError(msg)
        if isinstance(resolved_pos, bool) or resolved_pos < _MIN_BINLOG_POSITION:
            msg = "position must be >= 4"
            raise ImproperConfigurationError(msg)

        if resolved_next_id is None:
            with self._feed._id_lock:
                resolved_next_id = self._feed._next_id
        return validated_file, int(resolved_pos), max(1, int(resolved_next_id))

    @staticmethod
    def _unpack_binlog_row(
        raw_row: Any, default_log_file: str
    ) -> tuple[str, int | None, str, int | None, int | None, Any, dict[str, Any]]:
        if isinstance(raw_row, Mapping):
            row_dict = dict(raw_row)
            raw_log_name = _lookup_field(raw_row, "Log_name")
            raw_pos = _lookup_field(raw_row, "Pos")
            raw_event_type = _lookup_field(raw_row, "Event_type")
            raw_server_id = _lookup_field(raw_row, "Server_id")
            raw_end_pos = _lookup_field(raw_row, "End_log_pos")
            raw_info = _lookup_field(raw_row, "Info")
        elif isinstance(raw_row, (tuple, list)):
            row_dict = {
                "Log_name": raw_row[0] if len(raw_row) > 0 else default_log_file,
                "Pos": raw_row[1] if len(raw_row) > 1 else None,
                "Event_type": raw_row[2] if len(raw_row) > 2 else "",
                "Server_id": raw_row[3] if len(raw_row) > 3 else None,
                "End_log_pos": raw_row[4] if len(raw_row) > 4 else None,
                "Info": raw_row[5] if len(raw_row) > 5 else None,
            }
            raw_log_name = row_dict["Log_name"]
            raw_pos = row_dict["Pos"]
            raw_event_type = row_dict["Event_type"]
            raw_server_id = row_dict["Server_id"]
            raw_end_pos = row_dict["End_log_pos"]
            raw_info = row_dict["Info"]
        else:
            msg = f"Expected mapping or tuple row from SHOW BINLOG EVENTS, got {type(raw_row).__name__}"
            raise OperationalError(msg)

        row_log_name = _validate_log_file(
            str(raw_log_name).strip() if raw_log_name is not None else default_log_file,
            "Log_name",
        )
        pos_val = int(raw_pos) if raw_pos is not None else None
        event_type = str(raw_event_type).strip() if raw_event_type is not None else ""
        server_id = int(raw_server_id) if raw_server_id is not None else None
        end_pos_val = int(raw_end_pos) if raw_end_pos is not None else None
        return row_log_name, pos_val, event_type, server_id, end_pos_val, raw_info, row_dict

    def _prepare_binlog_batch(
        self,
        rows: Sequence[Any],
        active_log_file: str,
        active_position: int,
    ) -> tuple[list[ChangeEvent], str, int, int]:
        pending_events: list[tuple[str, dict[str, Any]]] = []
        current_log_file = active_log_file
        current_pos = active_position

        for raw_row in rows:
            row_log_name, pos_val, event_type, server_id, end_pos_val, raw_info, row_dict = self._unpack_binlog_row(
                raw_row, current_log_file
            )
            if end_pos_val is not None and end_pos_val <= current_pos and event_type != "Rotate":
                continue

            next_pos_after_row = end_pos_val if end_pos_val is not None and end_pos_val > current_pos else current_pos
            if event_type in self._include_event_types or event_type.removesuffix("_v1") in self._include_event_types:
                operation = _OPERATION_MAP.get(event_type, event_type)
                payload: dict[str, Any] = {
                    "stream_key": self._config.stream_key,
                    "log_file": row_log_name,
                    "pos": pos_val,
                    "end_log_pos": end_pos_val,
                    "event_type": event_type,
                    "server_id": server_id,
                    "info": str(raw_info) if raw_info is not None else None,
                    "row": row_dict,
                }
                pending_events.append((operation, payload))

            current_pos = next_pos_after_row
            if event_type == "Rotate":
                rotated_file = _extract_rotate_log_file(raw_info)
                if rotated_file != current_log_file:
                    current_log_file = rotated_file
                    current_pos = _MIN_BINLOG_POSITION
                    break

        emitted = [self._feed.publish_event(operation, payload)[1] for operation, payload in pending_events]
        with self._feed._id_lock:
            next_event_id = max(1, self._feed._next_id)
        return emitted, current_log_file, current_pos, next_event_id


class SyncMySQLChangeStreamSource(_BaseMySQLChangeStreamSource[_SyncMySQLSelectDriver], SyncChangeSource):
    """Synchronous MySQL and MariaDB binary-log stream reader backed by ``ChangeFeed``."""

    __slots__ = ("_op_lock", "_stop_event")

    def __init__(
        self,
        driver: _SyncMySQLSelectDriver,
        config: MySQLChangeConfig | None = None,
        checkpoint_store: MySQLCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> None:
        """Initialize the synchronous MySQL binary-log change stream source."""
        super().__init__(driver, config, checkpoint_store, feed=feed, store=store)
        self._op_lock = threading.Lock()
        self._stop_event = threading.Event()

    def acknowledge(
        self,
        target: ChangeEvent | int | None = None,
        *,
        log_file: str | None = None,
        position: int | None = None,
        next_event_id: int | None = None,
    ) -> MySQLCheckpoint:
        """Persist a durable checkpoint for the supplied target or current binlog cursor."""
        with self._op_lock:
            self._ensure_open()
            self._ensure_initialized()
            return self._acknowledge_target(
                target,
                log_file=log_file,
                position=position,
                next_event_id=next_event_id,
            )

    def poll_once(self) -> list[ChangeEvent]:
        """Poll ``SHOW BINLOG EVENTS`` once synchronously, publish events, and advance checkpoint."""
        events, current_log_file, current_pos, next_event_id = self._poll_batch()
        with self._op_lock:
            self._persist_checkpoint(current_log_file, current_pos, next_event_id)
        return events

    def stream(self) -> Iterator[ChangeEvent]:
        """Yield ``ChangeEvent`` items synchronously as MySQL binary-log events arrive."""
        while not self._is_closed():
            events, current_log_file, current_pos, next_event_id = self._poll_batch()
            for event in events:
                if self._is_closed():
                    return
                yield event
            with self._op_lock:
                self._persist_checkpoint(current_log_file, current_pos, next_event_id)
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

    def _poll_batch(self) -> tuple[list[ChangeEvent], str, int, int]:
        with self._op_lock:
            self._ensure_open()
            self._ensure_initialized()
            log_file, position = self._resolve_initial_cursor()
            rows = self._driver.select(self.build_binlog_events_query(log_file, position))
            return self._prepare_binlog_batch(rows, log_file, position)

    def _resolve_initial_cursor(self) -> tuple[str, int]:
        if self._cursor_log_file is not None and self._cursor_position is not None:
            return self._cursor_log_file, self._cursor_position
        try:
            status_rows = self._driver.select("SHOW BINARY LOG STATUS")
        except Exception as exc:
            if not _is_binary_log_status_unsupported(exc):
                raise
            status_rows = self._driver.select("SHOW MASTER STATUS")
        log_file, position = self._extract_status_position(status_rows)
        self._cursor_log_file = log_file
        self._cursor_position = position
        return log_file, position


class AsyncMySQLChangeStreamSource(_BaseMySQLChangeStreamSource[_AsyncMySQLSelectDriver], AsyncChangeSource):
    """Asynchronous MySQL and MariaDB binary-log stream reader backed by ``ChangeFeed``."""

    __slots__ = ("_op_lock", "_stop_event")

    def __init__(
        self,
        driver: _AsyncMySQLSelectDriver,
        config: MySQLChangeConfig | None = None,
        checkpoint_store: MySQLCheckpointStore | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> None:
        """Initialize the asynchronous MySQL binary-log change stream source."""
        super().__init__(driver, config, checkpoint_store, feed=feed, store=store)
        self._op_lock = asyncio.Lock()
        self._stop_event: asyncio.Event | None = None

    async def acknowledge(
        self,
        target: ChangeEvent | int | None = None,
        *,
        log_file: str | None = None,
        position: int | None = None,
        next_event_id: int | None = None,
    ) -> MySQLCheckpoint:
        """Persist a durable checkpoint for the supplied target or current binlog cursor."""
        async with self._op_lock:
            self._ensure_open()
            self._ensure_initialized()
            return self._acknowledge_target(
                target,
                log_file=log_file,
                position=position,
                next_event_id=next_event_id,
            )

    async def poll_once(self) -> list[ChangeEvent]:
        """Poll ``SHOW BINLOG EVENTS`` once asynchronously, publish events, and advance checkpoint."""
        events, current_log_file, current_pos, next_event_id = await self._poll_batch()
        async with self._op_lock:
            self._persist_checkpoint(current_log_file, current_pos, next_event_id)
        return events

    async def stream(self) -> AsyncIterator[ChangeEvent]:
        """Yield ``ChangeEvent`` items asynchronously as MySQL binary-log events arrive."""
        stop_event = self._get_stop_event()
        while not self._is_closed():
            events, current_log_file, current_pos, next_event_id = await self._poll_batch()
            for event in events:
                if self._is_closed():
                    return
                yield event
            async with self._op_lock:
                self._persist_checkpoint(current_log_file, current_pos, next_event_id)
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

    async def _poll_batch(self) -> tuple[list[ChangeEvent], str, int, int]:
        async with self._op_lock:
            self._ensure_open()
            self._ensure_initialized()
            log_file, position = await self._resolve_initial_cursor()
            rows = await self._driver.select(self.build_binlog_events_query(log_file, position))
            return self._prepare_binlog_batch(rows, log_file, position)

    async def _resolve_initial_cursor(self) -> tuple[str, int]:
        if self._cursor_log_file is not None and self._cursor_position is not None:
            return self._cursor_log_file, self._cursor_position
        try:
            status_rows = await self._driver.select("SHOW BINARY LOG STATUS")
        except Exception as exc:
            if not _is_binary_log_status_unsupported(exc):
                raise
            status_rows = await self._driver.select("SHOW MASTER STATUS")
        log_file, position = self._extract_status_position(status_rows)
        self._cursor_log_file = log_file
        self._cursor_position = position
        return log_file, position


def _validate_log_file(value: str, field_name: str = "log_file") -> str:
    """Validate a MySQL binary-log filename strictly against ``^[A-Za-z0-9._-]+$``."""
    if value in {".", ".."} or not _LOG_FILE_PATTERN.fullmatch(value):
        msg = f"Invalid MySQL binlog {field_name}: {value!r}"
        raise ImproperConfigurationError(msg)
    return value


def _extract_rotate_log_file(info: Any) -> str:
    """Extract and validate the target binary-log filename from a ``Rotate`` event ``Info`` string."""
    if info is None:
        msg = "Rotate event is missing target log_file in Info"
        raise ImproperConfigurationError(msg)
    text = str(info).strip()
    match = _ROTATE_INFO_PATTERN.fullmatch(text)
    if match is None:
        msg = f"Invalid MySQL Rotate event Info: {info!r}"
        raise ImproperConfigurationError(msg)
    return _validate_log_file(match.group(1).strip(), "rotated log_file")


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


def _is_binary_log_status_unsupported(exc: BaseException) -> bool:
    """Return whether ``SHOW BINARY LOG STATUS`` failed due to syntax or unknown command error."""
    if isinstance(exc, ProgrammingError):
        return True
    if not isinstance(exc, DatabaseError):
        return False
    if getattr(exc, "vendor_code", None) == 1064 or getattr(exc, "sqlstate", None) == "42000":
        return True
    message = str(exc).lower()
    return any(token in message for token in ("syntax", "unknown", "unsupported", "not supported", "binary log status"))
