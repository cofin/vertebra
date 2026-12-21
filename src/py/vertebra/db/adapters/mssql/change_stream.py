"""SQL Server Change Tracking change-stream sources, checkpoints, and ChangeFeed integration."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Protocol, runtime_checkable

from vertebra._vertebra import OperationalError, SerializationFailure
from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed
from vertebra.db.driver.change_stream import (
    _AsyncPollingChangeStreamSource,
    _BasePollingChangeStreamSource,
    _lookup_field,
    _SyncMemoryCASCheckpointStore,
    _SyncPollingChangeStreamSource,
    _validate_int_min,
    _validate_non_negative_float,
)
from vertebra.typing import FrozenBaseStruct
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
        if self.start_version is not None:
            _validate_int_min(self.start_version, "start_version", 0)
        _validate_non_negative_float(self.poll_interval_seconds, "poll_interval_seconds")
        _validate_int_min(self.max_rows_per_poll, "max_rows_per_poll", 1)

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
        _validate_int_min(self.sync_version, "sync_version", 0, error_cls=ValueError)
        _validate_int_min(self.next_event_id, "next_event_id", 1, error_cls=ValueError)
        _validate_int_min(self.version, "version", 1, error_cls=ValueError)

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


class MemoryMSSQLCheckpointStore(_SyncMemoryCASCheckpointStore[str, MSSQLCheckpoint]):
    """Thread-safe in-memory optimistic CAS checkpoint store for SQL Server Change Tracking."""

    __slots__ = ()

    _key_field = "table_key"

    def load(self, table_key: str) -> MSSQLCheckpoint | None:
        """Return the persisted checkpoint for ``table_key`` if present."""
        return self._load(table_key)

    def _get_key(self, checkpoint: MSSQLCheckpoint) -> str:
        return checkpoint.table_key

    def _build_conflict(
        self,
        message: str,
        key: str,
        expected_version: int | None,
        actual_version: int | None,
    ) -> Exception:
        return MSSQLCheckpointConflictError(
            message,
            table_key=key,
            expected_version=expected_version,
            actual_version=actual_version,
        )

    def _check_monotonic(self, checkpoint: MSSQLCheckpoint, current: MSSQLCheckpoint) -> str | None:
        if checkpoint.sync_version < current.sync_version:
            return "Checkpoint sync_version cannot regress"
        return None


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


class _BaseMSSQLChangeStreamSource[DriverT](
    _BasePollingChangeStreamSource[DriverT, MSSQLChangeConfig, MSSQLCheckpoint, MSSQLCheckpointStore]
):
    """Shared SQL Server Change Tracking query builders, ChangeFeed wiring, and checkpoint state."""

    __slots__ = ()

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
        resolved_store: MSSQLCheckpointStore = checkpoint_store or MemoryMSSQLCheckpointStore()
        resolved_cdc = config.cdc_config or CDCConfig(
            channel=f"mssql:{config.schema}.{config.table}",
            spill_prefix=f"cdc/mssql/{config.schema}/{config.table}",
        )
        resolved_feed = feed if feed is not None else ChangeFeed(resolved_cdc, store=store)
        super().__init__(driver, config, resolved_store, resolved_feed)

    @property
    def table_key(self) -> str:
        """Return the canonical ``schema.table`` checkpoint key."""
        return self._config.table_key

    def build_current_version_query(self) -> str:
        """Build the SQL Server Change Tracking current-version query."""
        return "SELECT CHANGE_TRACKING_CURRENT_VERSION() AS current_version"

    def build_min_valid_version_query(self) -> str:
        """Build the SQL Server ``CHANGE_TRACKING_MIN_VALID_VERSION`` query for the tracked table."""
        schema_ident = quote_bracket_identifier(validate_identifier(self._config.schema, "schema", allow_dots=False))
        table_ident = quote_bracket_identifier(validate_identifier(self._config.table, "table", allow_dots=False))
        return (
            f"SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('{schema_ident}.{table_ident}')) AS min_valid_version"
        )

    def build_changes_query(self) -> str:
        """Build the parameterized ``CHANGETABLE(CHANGES ...)`` query with bracket-quoted identifiers."""
        schema_ident = quote_bracket_identifier(validate_identifier(self._config.schema, "schema", allow_dots=False))
        table_ident = quote_bracket_identifier(validate_identifier(self._config.table, "table", allow_dots=False))
        return (
            f"SELECT TOP ({self._config.max_rows_per_poll}) WITH TIES "
            "CT.SYS_CHANGE_VERSION, CT.SYS_CHANGE_OPERATION, CT.* "
            f"FROM CHANGETABLE(CHANGES {schema_ident}.{table_ident}, @P1) AS CT "
            "WHERE CT.SYS_CHANGE_VERSION <= @P2 "
            "ORDER BY CT.SYS_CHANGE_VERSION ASC"
        )

    def _ensure_initialized(self) -> None:
        if self._initialized:
            return
        loaded = self._checkpoint_store.load(self._config.table_key)
        if loaded is not None:
            self._checkpoint = loaded
            self._sync_feed_cursor(loaded.next_event_id)
        self._initialized = True

    def _last_version(self) -> int:
        if self._checkpoint is not None:
            return self._checkpoint.sync_version
        if self._config.start_version is not None:
            return self._config.start_version
        return 0

    @staticmethod
    def _extract_current_version(row: Any) -> int:
        raw_version: Any = None
        if isinstance(row, Mapping):
            raw_version = _lookup_field(row, "current_version")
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
            raw_version = _lookup_field(row, "min_valid_version")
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
    ) -> tuple[list[ChangeEvent], tuple[int, int] | None]:
        emitted: list[ChangeEvent] = []
        max_row_version = last_version
        for raw_row in rows:
            if isinstance(raw_row, Mapping):
                row_dict = dict(raw_row)
                raw_row_version = _lookup_field(raw_row, "SYS_CHANGE_VERSION")
                raw_op = _lookup_field(raw_row, "SYS_CHANGE_OPERATION")
            else:
                row_dict = {"value": raw_row}
                raw_row_version = None
                raw_op = None
            row_version = int(raw_row_version) if raw_row_version is not None else target_version
            max_row_version = max(max_row_version, row_version)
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
            return emitted, (next_sync_version, self._read_feed_next_id())
        return emitted, None

    def _commit_batch(self, token: tuple[int, int]) -> None:
        next_sync_version, next_event_id = token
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


class SyncMSSQLChangeStreamSource(
    _BaseMSSQLChangeStreamSource[_SyncSelectDriver],
    _SyncPollingChangeStreamSource[
        _SyncSelectDriver, MSSQLChangeConfig, MSSQLCheckpoint, MSSQLCheckpointStore, tuple[int, int]
    ],
):
    """Synchronous SQL Server Change Tracking stream reader backed by ``ChangeFeed``."""

    __slots__ = ()

    def _poll_batch(self) -> tuple[list[ChangeEvent], tuple[int, int] | None]:
        with self._op_lock:
            self._ensure_open()
            self._ensure_initialized()
            last_version = self._last_version()
            version_row = self._driver.select_one_or_none(self.build_current_version_query())
            target_version = self._extract_current_version(version_row)
            if target_version <= last_version:
                return [], None
            min_valid_row = self._driver.select_one_or_none(self.build_min_valid_version_query())
            self._validate_min_valid_version(min_valid_row, last_version)
            rows = self._driver.select(self.build_changes_query(), (last_version, target_version))
            return self._prepare_batch(rows, last_version, target_version)


class AsyncMSSQLChangeStreamSource(
    _BaseMSSQLChangeStreamSource[_AsyncSelectDriver],
    _AsyncPollingChangeStreamSource[
        _AsyncSelectDriver, MSSQLChangeConfig, MSSQLCheckpoint, MSSQLCheckpointStore, tuple[int, int]
    ],
):
    """Asynchronous SQL Server Change Tracking stream reader backed by ``ChangeFeed``."""

    __slots__ = ()

    async def _poll_batch(self) -> tuple[list[ChangeEvent], tuple[int, int] | None]:
        async with self._op_lock:
            self._ensure_open()
            self._ensure_initialized()
            last_version = self._last_version()
            version_row = await self._driver.select_one_or_none(self.build_current_version_query())
            target_version = self._extract_current_version(version_row)
            if target_version <= last_version:
                return [], None
            min_valid_row = await self._driver.select_one_or_none(self.build_min_valid_version_query())
            self._validate_min_valid_version(min_valid_row, last_version)
            rows = await self._driver.select(self.build_changes_query(), (last_version, target_version))
            return self._prepare_batch(rows, last_version, target_version)
