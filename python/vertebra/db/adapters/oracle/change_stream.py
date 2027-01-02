"""Adapter-owned Oracle Flashback Version Query change stream and SCN checkpoints."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Protocol, cast, runtime_checkable

from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed
from vertebra.db.driver import OperationalError
from vertebra.db.driver.change_stream import (
    AsyncPollingChangeStreamSource,
    BasePollingChangeStreamSource,
    CheckpointConflictError,
    SyncMemoryCASCheckpointStore,
    SyncPollingChangeStreamSource,
    lookup_field,
    maybe_await,
    validate_int_min,
    validate_non_negative_float,
)
from vertebra.typing import FrozenBaseStruct
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.storage import SyncObjectStore

__all__ = (
    "AsyncOracleChangeStreamSource",
    "AsyncOracleCheckpointStore",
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


class OracleCheckpointConflictError(CheckpointConflictError):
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
        super().__init__(
            message,
            stream_key=table_key,
            expected_version=expected_version,
            actual_version=actual_version,
        )
        self.table_key = table_key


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
        if self.start_scn is not None:
            validate_int_min(self.start_scn, "start_scn", 0)
        validate_non_negative_float(self.poll_interval_seconds, "poll_interval_seconds")
        validate_int_min(self.max_rows_per_poll, "max_rows_per_poll", 1)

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
        validate_int_min(self.scn, "scn", 0, error_cls=ValueError)
        validate_int_min(self.next_event_id, "next_event_id", 1, error_cls=ValueError)
        validate_int_min(self.version, "version", 1, error_cls=ValueError)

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

    @staticmethod
    def check_monotonic(checkpoint: "OracleCheckpoint", current: "OracleCheckpoint") -> str | None:
        """Return a conflict message when ``checkpoint.scn`` regresses below ``current.scn``."""
        if checkpoint.scn < current.scn:
            return "Checkpoint scn cannot regress"
        return None

    @staticmethod
    def build_conflict_error(
        message: str,
        key: str,
        expected_version: int | None,
        actual_version: int | None,
    ) -> OracleCheckpointConflictError:
        """Construct an ``OracleCheckpointConflictError`` for durable SQL or object-store CAS stores."""
        return OracleCheckpointConflictError(
            message,
            table_key=key,
            expected_version=expected_version,
            actual_version=actual_version,
        )


@runtime_checkable
class OracleCheckpointStore(Protocol):
    """Protocol for synchronous optimistic CAS Oracle Flashback SCN checkpoint stores."""

    def load(self, table_key: str, /) -> OracleCheckpoint | None:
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


@runtime_checkable
class AsyncOracleCheckpointStore(Protocol):
    """Protocol for asynchronous optimistic CAS Oracle Flashback SCN checkpoint stores."""

    async def load(self, table_key: str, /) -> OracleCheckpoint | None:
        """Load the latest persisted checkpoint for ``table_key`` or ``None``."""
        ...

    async def save(
        self,
        checkpoint: OracleCheckpoint,
        *,
        expected: OracleCheckpoint | None,
    ) -> OracleCheckpoint:
        """Persist ``checkpoint`` atomically only if stored cursor matches ``expected``."""
        ...


class MemoryOracleCheckpointStore(SyncMemoryCASCheckpointStore[str, OracleCheckpoint]):
    """In-memory optimistic CAS checkpoint store enforcing single-writer fencing."""

    __slots__ = ()

    _key_field = "table_key"

    def load(self, table_key: str, /) -> OracleCheckpoint | None:
        """Return the persisted checkpoint for ``table_key`` if present."""
        return self._load(table_key)

    def _get_key(self, checkpoint: OracleCheckpoint) -> str:
        return checkpoint.table_key

    def _build_conflict(
        self,
        message: str,
        key: str,
        expected_version: int | None,
        actual_version: int | None,
    ) -> Exception:
        return OracleCheckpoint.build_conflict_error(message, key, expected_version, actual_version)

    def _check_monotonic(self, checkpoint: OracleCheckpoint, current: OracleCheckpoint) -> str | None:
        return OracleCheckpoint.check_monotonic(checkpoint, current)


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


class _OracleChangeStreamBase[DriverT, StoreT](
    BasePollingChangeStreamSource[DriverT, OracleChangeConfig, OracleCheckpoint, StoreT]
):
    """Shared Flashback SQL builder, row decoder, and ChangeFeed state for Oracle CDC sources."""

    __slots__ = ()

    def __init__(
        self,
        driver: DriverT,
        config: OracleChangeConfig,
        checkpoint_store: StoreT | None = None,
        *,
        feed: ChangeFeed | None = None,
        store: "SyncObjectStore | None" = None,
    ) -> None:
        """Initialize shared Oracle Flashback CDC source state without executing queries."""
        resolved_store: StoreT = (
            checkpoint_store if checkpoint_store is not None else cast("StoreT", MemoryOracleCheckpointStore())
        )
        if feed is not None:
            resolved_feed = feed
        else:
            cdc_cfg = (
                config.cdc_config
                if config.cdc_config is not None
                else CDCConfig(
                    channel=f"oracle_cdc:{config.table_key}",
                    spill_prefix=f"cdc/oracle/{config.table_key}",
                )
            )
            resolved_feed = ChangeFeed(config=cdc_cfg, store=store)
        super().__init__(driver, config, resolved_store, resolved_feed)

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

    def _quoted_table_name(self) -> str:
        table = validate_identifier(self._config.table, "table", allow_dots=False)
        if self._config.schema is not None:
            schema = validate_identifier(self._config.schema, "schema", allow_dots=False)
            return f'"{schema}"."{table}"'
        return f'"{table}"'

    def _build_baseline_checkpoint(self, current_scn: int) -> OracleCheckpoint:
        return OracleCheckpoint(
            table_key=self._config.table_key,
            scn=current_scn,
            next_event_id=self._read_feed_next_id(),
            version=1,
        )

    def _build_commit_target(self, token: tuple[int, int]) -> tuple[OracleCheckpoint, OracleCheckpoint | None]:
        target_scn, feed_next_id = token
        if self._checkpoint is None:
            target = OracleCheckpoint(
                table_key=self._config.table_key,
                scn=target_scn,
                next_event_id=feed_next_id,
                version=1,
            )
            return target, None
        next_scn = max(self._checkpoint.scn, target_scn)
        next_event_id = max(self._checkpoint.next_event_id, feed_next_id)
        target = self._checkpoint.advance(scn=next_scn, next_event_id=next_event_id)
        return target, self._checkpoint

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

    def _prepare_batch(self, rows: Sequence[Any], end_scn: int) -> tuple[list[ChangeEvent], tuple[int, int]]:
        parsed = [self._parse_row(row) for row in rows]
        max_row_scn: int | None = None
        for _, _, row_start_scn in parsed:
            if row_start_scn is not None and (max_row_scn is None or row_start_scn > max_row_scn):
                max_row_scn = row_start_scn

        events = [self._feed.publish_event(operation, payload)[1] for operation, payload, _ in parsed]
        target_scn = max_row_scn if len(rows) >= self._config.max_rows_per_poll and max_row_scn is not None else end_scn
        return events, (target_scn, self._read_feed_next_id())

    def _parse_row(self, row: Any) -> tuple[str, dict[str, Any], int | None]:
        if not isinstance(row, Mapping):
            msg = f"Expected mapping row from Oracle Flashback query, got {type(row).__name__}"
            raise OperationalError(msg)
        raw_op = lookup_field(row, "versions_operation")
        op_code = str(raw_op).strip().upper() if raw_op is not None else ""
        operation = _OPERATION_MAP.get(op_code)
        if operation is None:
            msg = f"Unsupported Oracle VERSIONS_OPERATION value: {raw_op!r}"
            raise OperationalError(msg)

        start_scn_raw = lookup_field(row, "versions_startscn")
        end_scn_raw = lookup_field(row, "versions_endscn")
        xid_raw = lookup_field(row, "versions_xid")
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


class SyncOracleChangeStreamSource(
    _OracleChangeStreamBase[_SyncOracleSelectDriver, OracleCheckpointStore],
    SyncPollingChangeStreamSource[
        _SyncOracleSelectDriver, OracleChangeConfig, OracleCheckpoint, OracleCheckpointStore, tuple[int, int]
    ],
):
    """Synchronous Oracle Flashback Version Query change stream source."""

    __slots__ = ()

    def _load_initial_checkpoint(self) -> OracleCheckpoint | None:
        if self._checkpoint is not None:
            return self._checkpoint
        loaded = self._checkpoint_store.load(self._config.table_key)
        if loaded is not None:
            self._checkpoint = loaded
            self._sync_feed_cursor(loaded.next_event_id)
        return self._checkpoint

    def _anchor_baseline(self, current_scn: int) -> OracleCheckpoint:
        anchor = self._build_baseline_checkpoint(current_scn)
        saved = self._checkpoint_store.save(anchor, expected=None)
        self._checkpoint = saved
        return saved

    def _commit_batch(self, token: tuple[int, int]) -> None:
        target, expected = self._build_commit_target(token)
        self._checkpoint = self._checkpoint_store.save(target, expected=expected)

    def _poll_batch(self) -> tuple[list[ChangeEvent], tuple[int, int] | None]:
        with self._op_lock:
            self._ensure_open()
            checkpoint = self._load_initial_checkpoint()
            end_scn = _extract_current_scn(self._driver.select(self.build_current_scn_query()))
            if checkpoint is None and self._config.start_scn is None:
                self._anchor_baseline(end_scn)
                return [], None
            window = self._compute_window(end_scn)
            if window is None:
                return [], None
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


class AsyncOracleChangeStreamSource(
    _OracleChangeStreamBase[_AsyncOracleSelectDriver, OracleCheckpointStore | AsyncOracleCheckpointStore],
    AsyncPollingChangeStreamSource[
        _AsyncOracleSelectDriver,
        OracleChangeConfig,
        OracleCheckpoint,
        OracleCheckpointStore | AsyncOracleCheckpointStore,
        tuple[int, int],
    ],
):
    """Asynchronous Oracle Flashback Version Query change stream source."""

    __slots__ = ()

    async def _load_initial_checkpoint_async(self) -> OracleCheckpoint | None:
        if self._checkpoint is not None:
            return self._checkpoint
        loaded = await maybe_await(self._checkpoint_store.load(self._config.table_key))
        if loaded is not None:
            self._checkpoint = loaded
            self._sync_feed_cursor(loaded.next_event_id)
        return self._checkpoint

    async def _anchor_baseline_async(self, current_scn: int) -> OracleCheckpoint:
        anchor = self._build_baseline_checkpoint(current_scn)
        saved = await maybe_await(self._checkpoint_store.save(anchor, expected=None))
        self._checkpoint = saved
        return saved

    async def _commit_batch(self, token: tuple[int, int]) -> None:
        target, expected = self._build_commit_target(token)
        self._checkpoint = await maybe_await(self._checkpoint_store.save(target, expected=expected))

    async def _poll_batch(self) -> tuple[list[ChangeEvent], tuple[int, int] | None]:
        async with self._op_lock:
            self._ensure_open()
            checkpoint = await self._load_initial_checkpoint_async()
            end_scn = _extract_current_scn(await self._driver.select(self.build_current_scn_query()))
            if checkpoint is None and self._config.start_scn is None:
                await self._anchor_baseline_async(end_scn)
                return [], None
            window = self._compute_window(end_scn)
            if window is None:
                return [], None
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


def _extract_current_scn(rows: Sequence[Any]) -> int:
    if not rows:
        msg = "Oracle CURRENT_SCN query returned no rows"
        raise OperationalError(msg)
    first = rows[0]
    raw_value: Any
    if isinstance(first, Mapping):
        raw_value = lookup_field(first, "current_scn")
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
