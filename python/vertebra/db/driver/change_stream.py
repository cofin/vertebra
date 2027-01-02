"""Shared change-stream checkpoint stores, validation helpers, and sync/async polling bases."""

import asyncio
import contextlib
import inspect
import math
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from types import TracebackType
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Protocol, Self, cast, overload

import msgspec

from vertebra._vertebra import DataError, IntegrityError, OperationalError, SerializationFailure
from vertebra.db.cdc import ChangeEvent, ChangeFeed
from vertebra.db.driver._common import (
    DUCKDB_DIALECT_TAG,
    ORACLE_DIALECT_TAG,
    POSTGRES_DIALECT_TAG,
    SQLITE_DIALECT_TAG,
)
from vertebra.db.driver.capabilities import AsyncChangeSource, SyncChangeSource
from vertebra.typing import FrozenBaseStruct, ImproperConfigurationError, PreconditionError
from vertebra.utils.serializers import decode_json, encode_json_sorted
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.storage import AsyncObjectStore, SyncObjectStore

__all__ = (
    "AsyncObjectStoreCheckpointStore",
    "AsyncSQLCheckpointStore",
    "CheckpointConflictError",
    "DurableCheckpoint",
    "SQLCheckpointDialect",
    "SyncObjectStoreCheckpointStore",
    "SyncSQLCheckpointStore",
)

type SQLCheckpointDialect = Literal["oracle", "postgres", "sqlite", "duckdb"]
type _ConflictErrorFactory = Callable[[str, str, int | None, int | None], Exception]

_MAX_LOAD_ETAG_RETRIES: Final[int] = 3
_FORBIDDEN_ENCODED_PATH_TOKENS: Final[tuple[str, ...]] = ("%2e%2e", ".%2e", "%2e.", "%2f", "%5c")
_DIALECT_TAG_TO_SQL_DIALECT: Final[dict[int, SQLCheckpointDialect]] = {
    ORACLE_DIALECT_TAG: "oracle",
    POSTGRES_DIALECT_TAG: "postgres",
    SQLITE_DIALECT_TAG: "sqlite",
    DUCKDB_DIALECT_TAG: "duckdb",
}


class CheckpointConflictError(SerializationFailure):
    """Raised when optimistic CAS checkpoint persistence detects a stale writer."""

    def __init__(
        self,
        message: str = "CDC checkpoint compare-and-swap conflict",
        *,
        stream_key: str | None = None,
        expected_version: int | None = None,
        actual_version: int | None = None,
    ) -> None:
        """Initialize a checkpoint CAS conflict error carrying SQLSTATE 40001."""
        super().__init__(message)
        self.stream_key = stream_key
        self.expected_version = expected_version
        self.actual_version = actual_version


class DurableCheckpoint(FrozenBaseStruct, frozen=True):
    """Generic durable CAS-versioned cursor paired with ChangeFeed position."""

    stream_key: str
    """Logical stream identifier key for this checkpoint."""

    cursor: dict[str, Any]
    """Arbitrary JSON-serializable engine cursor dictionary."""

    next_event_id: int
    """Monotonic next ChangeFeed event sequence identifier."""

    version: int = 1
    """Monotonic optimistic CAS version counter."""

    def __post_init__(self) -> None:
        """Validate stream key and monotone event and version counters."""
        if not self.stream_key.strip():
            msg = "stream_key must not be empty"
            raise ValueError(msg)
        validate_int_min(self.next_event_id, "next_event_id", 1, error_cls=ValueError)
        validate_int_min(self.version, "version", 1, error_cls=ValueError)

    def advance(self, *, cursor: Mapping[str, Any], next_event_id: int) -> "DurableCheckpoint":
        """Return the next monotone checkpoint increment with ``version + 1``."""
        validate_int_min(next_event_id, "next_event_id", 1, error_cls=ValueError)
        if next_event_id < self.next_event_id:
            msg = f"next_event_id regression: {next_event_id} < {self.next_event_id}"
            raise ValueError(msg)
        return DurableCheckpoint(
            stream_key=self.stream_key,
            cursor=dict(cursor),
            next_event_id=next_event_id,
            version=self.version + 1,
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


class _SyncCheckpointObjectStore(Protocol):
    """Duck-typed synchronous object-store contract for ETag-CAS checkpoints."""

    def head(self, path: str) -> Any: ...

    def get(self, path: str) -> bytes: ...

    def put(
        self,
        path: str,
        data: bytes,
        *,
        content_type: str | None = None,
        if_not_exists: bool = False,
        if_match: str | None = None,
    ) -> Any: ...


class _AsyncCheckpointObjectStore(Protocol):
    """Duck-typed asynchronous object-store contract for ETag-CAS checkpoints."""

    async def head(self, path: str) -> Any: ...

    async def get(self, path: str) -> bytes: ...

    async def put(
        self,
        path: str,
        data: bytes,
        *,
        content_type: str | None = None,
        if_not_exists: bool = False,
        if_match: str | None = None,
    ) -> Any: ...


def lookup_field(row: Mapping[str, Any], target: str) -> Any:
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


def validate_int_min(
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


def validate_non_negative_float(
    value: float,
    field_name: str = "poll_interval_seconds",
    *,
    error_cls: type[Exception] = ImproperConfigurationError,
) -> None:
    """Validate that ``value`` is a finite non-bool float >= 0.0."""
    if isinstance(value, bool) or not math.isfinite(value) or value < 0.0:
        msg = f"{field_name} must be >= 0.0"
        raise error_cls(msg)


def compute_backoff_delay(attempt: int, initial_seconds: float, max_seconds: float) -> float:
    """Compute bounded exponential reconnect backoff delay for 1-based ``attempt``."""
    if initial_seconds <= 0.0:
        return 0.0
    exponent = min(max(0, attempt - 1), 2098)
    try:
        delay = math.ldexp(initial_seconds, exponent)
    except OverflowError:
        return float(max_seconds)
    return float(min(max_seconds, delay))


async def maybe_await[T](value: T | Awaitable[T]) -> T:
    """Await ``value`` when it is awaitable, otherwise return it directly."""
    if inspect.isawaitable(value):
        return await value
    return value


def _default_checkpoint_key(checkpoint: Any) -> str:
    """Extract the canonical string key from ``stream_key`` or ``table_key``."""
    raw = getattr(checkpoint, "stream_key", None)
    if raw is None:
        raw = getattr(checkpoint, "table_key", None)
    if raw is None:
        msg = (
            f"Checkpoint type {type(checkpoint).__name__} does not define stream_key or table_key; supply key_extractor"
        )
        raise ImproperConfigurationError(msg)
    key = str(raw)
    if not key.strip():
        msg = "Checkpoint key must not be empty"
        raise ValueError(msg)
    return key


def _default_conflict_error(
    message: str,
    key: str,
    expected_version: int | None,
    actual_version: int | None,
) -> Exception:
    """Construct the default ``CheckpointConflictError`` for durable checkpoint stores."""
    return CheckpointConflictError(
        message,
        stream_key=key,
        expected_version=expected_version,
        actual_version=actual_version,
    )


def _encode_checkpoint_payload(checkpoint: Any) -> bytes:
    """Encode ``checkpoint`` into canonical deterministic UTF-8 JSON bytes."""
    return encode_json_sorted(checkpoint)


def _decode_checkpoint_payload[CheckpointT: _CASCheckpointLike](
    raw: str | bytes | bytearray | memoryview,
    checkpoint_type: type[CheckpointT],
) -> CheckpointT:
    """Decode canonical JSON checkpoint payload into ``checkpoint_type`` or raise ``DataError``."""
    try:
        return decode_json(raw, type=checkpoint_type)
    except (msgspec.DecodeError, msgspec.ValidationError, ValueError, TypeError) as exc:
        msg = f"Failed to decode checkpoint payload as {checkpoint_type.__name__}: {exc}"
        raise DataError(msg) from exc


def _resolve_sql_dialect(
    driver: Any,
    dialect: SQLCheckpointDialect | Literal["postgresql"] | None,
) -> SQLCheckpointDialect:
    """Resolve the SQL checkpoint dialect from an explicit override or driver ``dialect_tag``."""
    if dialect is not None:
        normalized = dialect.strip().lower()
        if normalized == "postgresql":
            return "postgres"
        if normalized == "oracle":
            return "oracle"
        if normalized == "postgres":
            return "postgres"
        if normalized == "sqlite":
            return "sqlite"
        if normalized == "duckdb":
            return "duckdb"
        msg = f"Unsupported SQL checkpoint dialect: {dialect!r}"
        raise ImproperConfigurationError(msg)

    tag = getattr(getattr(driver, "config", None), "dialect_tag", 0)
    if not tag:
        tag = getattr(driver, "dialect_tag", 0)
    resolved = _DIALECT_TAG_TO_SQL_DIALECT.get(int(tag) if isinstance(tag, int) and not isinstance(tag, bool) else 0)
    if resolved is None:
        msg = (
            "Unable to infer SQL checkpoint dialect from driver config dialect_tag; "
            "pass dialect='oracle' | 'postgres' | 'sqlite' | 'duckdb' explicitly"
        )
        raise ImproperConfigurationError(msg)
    return resolved


def _is_oracle_table_exists_error(exc: Exception) -> bool:
    """Return True when ``exc`` reports Oracle ORA-00955 (name already used by existing object)."""
    vendor_code = getattr(exc, "vendor_code", None)
    if not isinstance(vendor_code, bool) and vendor_code == 955:
        return True
    return "ORA-00955" in str(exc).upper()


def _has_unsafe_object_path_chars(value: str) -> bool:
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        return True
    lowered = value.lower()
    return any(token in lowered for token in _FORBIDDEN_ENCODED_PATH_TOKENS)


def _validate_object_prefix(prefix: str) -> str:
    """Validate and normalize an object-store checkpoint prefix."""
    if not prefix:
        return ""
    if not prefix.strip() or _has_unsafe_object_path_chars(prefix):
        msg = f"Invalid checkpoint prefix: {prefix!r}"
        raise ImproperConfigurationError(msg)
    if prefix.startswith("/") or "\\" in prefix:
        msg = f"Invalid checkpoint prefix: {prefix!r}"
        raise ImproperConfigurationError(msg)
    trimmed = prefix.rstrip("/")
    if not trimmed or not trimmed.strip():
        msg = f"Invalid checkpoint prefix: {prefix!r}"
        raise ImproperConfigurationError(msg)
    segments = trimmed.split("/")
    if any(seg in ("", ".", "..") for seg in segments):
        msg = f"Invalid checkpoint prefix: {prefix!r}"
        raise ImproperConfigurationError(msg)
    return trimmed


def _validate_object_stream_key(stream_key: str) -> str:
    """Validate a checkpoint stream key for safe object-store path construction."""
    if not stream_key or not stream_key.strip():
        msg = "stream_key must not be empty"
        raise ValueError(msg)
    if _has_unsafe_object_path_chars(stream_key):
        msg = f"Invalid checkpoint stream_key: {stream_key!r}"
        raise ValueError(msg)
    if stream_key.startswith("/") or stream_key.endswith("/") or "\\" in stream_key:
        msg = f"Invalid checkpoint stream_key: {stream_key!r}"
        raise ValueError(msg)
    segments = stream_key.split("/")
    if any(seg in ("", ".", "..") for seg in segments):
        msg = f"Invalid checkpoint stream_key: {stream_key!r}"
        raise ValueError(msg)
    return stream_key


def _normalize_etag(raw: Any) -> str | None:
    """Return a non-empty string ETag or ``None`` when absent."""
    if raw is None:
        return None
    value = str(raw).strip()
    return value or None


def _validate_durable_cas_preconditions[CheckpointT: _CASCheckpointLike](
    checkpoint: CheckpointT,
    expected: CheckpointT | None,
    *,
    key: str,
    expected_key: str | None,
    build_conflict: _ConflictErrorFactory,
    check_monotonic: Callable[[CheckpointT, CheckpointT], str | None] | None,
) -> None:
    """Validate local optimistic CAS preconditions prior to issuing a durable write."""
    if expected is None:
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
            "Checkpoint stream_key does not match expected checkpoint",
            key,
            expected.version,
            None,
        )
    if checkpoint.version != expected.version + 1:
        raise build_conflict(
            "Checkpoint CAS version must increment by 1",
            key,
            expected.version + 1,
            checkpoint.version,
        )
    if check_monotonic is not None:
        regression_msg = check_monotonic(checkpoint, expected)
        if regression_msg is not None:
            raise build_conflict(
                regression_msg,
                key,
                expected.version,
                None,
            )
    if checkpoint.next_event_id < expected.next_event_id:
        raise build_conflict(
            "Checkpoint next_event_id cannot regress",
            key,
            expected.version,
            None,
        )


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


class _DurableCheckpointStoreBase[CheckpointT: _CASCheckpointLike]:
    """Shared codec, key extraction, monotonicity, and conflict-error wiring for durable stores."""

    __slots__ = (
        "_check_monotonic",
        "_checkpoint_type",
        "_conflict_error_factory",
        "_key_extractor",
    )

    def __init__(
        self,
        *,
        checkpoint_type: type[CheckpointT] | None,
        key_extractor: Callable[[CheckpointT], str] | None,
        check_monotonic: Callable[[CheckpointT, CheckpointT], str | None] | None,
        conflict_error_factory: _ConflictErrorFactory | None,
    ) -> None:
        """Bind serialization schema, key extraction, monotonicity, and conflict hooks."""
        self._checkpoint_type: type[CheckpointT] = (
            checkpoint_type if checkpoint_type is not None else cast("type[CheckpointT]", DurableCheckpoint)
        )
        self._key_extractor: Callable[[CheckpointT], str] = (
            key_extractor if key_extractor is not None else _default_checkpoint_key
        )
        self._check_monotonic: Callable[[CheckpointT, CheckpointT], str | None] | None = check_monotonic
        self._conflict_error_factory: _ConflictErrorFactory = (
            conflict_error_factory if conflict_error_factory is not None else _default_conflict_error
        )

    def _extract_key(self, checkpoint: CheckpointT) -> str:
        return self._key_extractor(checkpoint)

    def _build_conflict(
        self,
        message: str,
        key: str,
        expected_version: int | None,
        actual_version: int | None,
    ) -> Exception:
        return self._conflict_error_factory(message, key, expected_version, actual_version)

    def _validate_save_inputs(
        self,
        checkpoint: CheckpointT,
        expected: CheckpointT | None,
    ) -> str:
        stream_key = self._extract_key(checkpoint)
        expected_key = self._extract_key(expected) if expected is not None else None
        _validate_durable_cas_preconditions(
            checkpoint,
            expected,
            key=stream_key,
            expected_key=expected_key,
            build_conflict=self._build_conflict,
            check_monotonic=self._check_monotonic,
        )
        return stream_key

    def _decode_and_verify_key(
        self,
        raw_payload: str | bytes | bytearray | memoryview,
        stream_key: str,
    ) -> CheckpointT:
        decoded = _decode_checkpoint_payload(raw_payload, self._checkpoint_type)
        decoded_key = self._extract_key(decoded)
        if decoded_key != stream_key:
            msg = f"Persisted checkpoint key mismatch for {stream_key!r}: payload contains key {decoded_key!r}"
            raise DataError(msg)
        return decoded


class _SQLCheckpointStoreBase[CheckpointT: _CASCheckpointLike](_DurableCheckpointStoreBase[CheckpointT]):
    """Shared dialect-neutral SQL DDL, parameter rendering, and row integrity helpers."""

    __slots__ = ("_dialect", "_driver", "_initialized", "_table_name")

    def __init__(
        self,
        driver: Any,
        *,
        table_name: str = "vertebra_cdc_checkpoints",
        dialect: SQLCheckpointDialect | Literal["postgresql"] | None = None,
        checkpoint_type: type[CheckpointT] | None = None,
        key_extractor: Callable[[CheckpointT], str] | None = None,
        check_monotonic: Callable[[CheckpointT, CheckpointT], str | None] | None = None,
        conflict_error_factory: _ConflictErrorFactory | None = None,
    ) -> None:
        """Validate identifiers, resolve dialect, and initialize shared SQL store state."""
        super().__init__(
            checkpoint_type=checkpoint_type,
            key_extractor=key_extractor,
            check_monotonic=check_monotonic,
            conflict_error_factory=conflict_error_factory,
        )
        self._driver: Any = driver
        self._table_name: str = validate_identifier(table_name, "table_name", allow_dots=True)
        self._dialect: SQLCheckpointDialect = _resolve_sql_dialect(driver, dialect)
        self._initialized: bool = False

    @property
    def dialect(self) -> SQLCheckpointDialect:
        """Return the resolved SQL checkpoint dialect."""
        return self._dialect

    @property
    def table_name(self) -> str:
        """Return the validated checkpoint table identifier."""
        return self._table_name

    def ddl(self) -> str:
        """Return deterministic dialect-specific DDL for creating the checkpoint table."""
        if self._dialect == "oracle":
            return (
                f"CREATE TABLE {self._table_name} ("
                "stream_key VARCHAR2(512) PRIMARY KEY, "
                "cursor_payload CLOB NOT NULL, "
                "next_event_id NUMBER(19) NOT NULL, "
                "version NUMBER(19) NOT NULL)"
            )
        return (
            f"CREATE TABLE IF NOT EXISTS {self._table_name} ("
            "stream_key VARCHAR(512) PRIMARY KEY, "
            "cursor_payload TEXT NOT NULL, "
            "next_event_id BIGINT NOT NULL, "
            "version BIGINT NOT NULL)"
        )

    def _select_sql(self) -> str:
        placeholder = ":1" if self._dialect == "oracle" else "$1" if self._dialect == "postgres" else "?"
        return f"SELECT cursor_payload, next_event_id, version FROM {self._table_name} WHERE stream_key = {placeholder}"

    def _insert_sql(self) -> str:
        if self._dialect == "oracle":
            return (
                f"INSERT INTO {self._table_name} "
                "(stream_key, cursor_payload, next_event_id, version) "
                "VALUES (:1, :2, :3, 1)"
            )
        if self._dialect == "postgres":
            return (
                f"INSERT INTO {self._table_name} "
                "(stream_key, cursor_payload, next_event_id, version) "
                "VALUES ($1, $2, $3, 1) "
                "ON CONFLICT (stream_key) DO NOTHING "
                "RETURNING version"
            )
        return (
            f"INSERT INTO {self._table_name} (stream_key, cursor_payload, next_event_id, version) VALUES (?, ?, ?, 1)"
        )

    def _update_sql_and_params(
        self,
        stream_key: str,
        payload_text: str,
        next_event_id: int,
        expected_version: int,
    ) -> tuple[str, tuple[Any, ...]]:
        if self._dialect == "oracle":
            sql = (
                f"UPDATE {self._table_name} "
                "SET cursor_payload = :1, next_event_id = :2, version = version + 1 "
                "WHERE stream_key = :3 AND version = :4 AND next_event_id <= :5"
            )
            return sql, (payload_text, next_event_id, stream_key, expected_version, next_event_id)
        if self._dialect == "postgres":
            sql = (
                f"UPDATE {self._table_name} "
                "SET cursor_payload = $2, next_event_id = $3, version = version + 1 "
                "WHERE stream_key = $1 AND version = $4 AND next_event_id <= $3 "
                "RETURNING version"
            )
            return sql, (stream_key, payload_text, next_event_id, expected_version)
        sql = (
            f"UPDATE {self._table_name} "
            "SET cursor_payload = ?, next_event_id = ?, version = version + 1 "
            "WHERE stream_key = ? AND version = ? AND next_event_id <= ?"
        )
        return sql, (payload_text, next_event_id, stream_key, expected_version, next_event_id)

    def _decode_row(self, row: Any, stream_key: str) -> CheckpointT:
        if isinstance(row, Mapping):
            raw_payload = lookup_field(row, "cursor_payload")
            raw_next_event_id = lookup_field(row, "next_event_id")
            raw_version = lookup_field(row, "version")
        elif isinstance(row, (tuple, list)) and len(row) >= 3:
            raw_payload, raw_next_event_id, raw_version = row[0], row[1], row[2]
        else:
            msg = f"Unexpected checkpoint row shape for {stream_key!r}: {type(row).__name__}"
            raise DataError(msg)

        if not isinstance(raw_payload, (str, bytes, bytearray, memoryview)):
            msg = f"Invalid cursor_payload column type for {stream_key!r}: {type(raw_payload).__name__}"
            raise DataError(msg)

        if isinstance(raw_next_event_id, bool) or isinstance(raw_version, bool):
            msg = f"Invalid boolean checkpoint metadata column for {stream_key!r}"
            raise DataError(msg)

        try:
            row_next_event_id = int(raw_next_event_id)
            row_version = int(raw_version)
        except (TypeError, ValueError) as exc:
            msg = f"Invalid checkpoint metadata columns for {stream_key!r}: {exc}"
            raise DataError(msg) from exc

        decoded = self._decode_and_verify_key(raw_payload, stream_key)
        if decoded.next_event_id != row_next_event_id or decoded.version != row_version:
            msg = (
                f"Persisted checkpoint column/payload divergence for {stream_key!r}: "
                f"columns=(next_event_id={row_next_event_id}, version={row_version}) "
                f"payload=(next_event_id={decoded.next_event_id}, version={decoded.version})"
            )
            raise DataError(msg)
        return decoded


class SyncSQLCheckpointStore[CheckpointT: _CASCheckpointLike](_SQLCheckpointStoreBase[CheckpointT]):
    """Synchronous dialect-neutral SQL optimistic CAS checkpoint store."""

    __slots__ = ("_lock",)

    @overload
    def __init__(
        self: "SyncSQLCheckpointStore[DurableCheckpoint]",
        driver: Any,
        *,
        table_name: str = ...,
        dialect: SQLCheckpointDialect | Literal["postgresql"] | None = ...,
        checkpoint_type: None = ...,
        key_extractor: Callable[[DurableCheckpoint], str] | None = ...,
        check_monotonic: Callable[[DurableCheckpoint, DurableCheckpoint], str | None] | None = ...,
        conflict_error_factory: _ConflictErrorFactory | None = ...,
    ) -> None: ...

    @overload
    def __init__(
        self,
        driver: Any,
        *,
        table_name: str = ...,
        dialect: SQLCheckpointDialect | Literal["postgresql"] | None = ...,
        checkpoint_type: type[CheckpointT],
        key_extractor: Callable[[CheckpointT], str] | None = ...,
        check_monotonic: Callable[[CheckpointT, CheckpointT], str | None] | None = ...,
        conflict_error_factory: _ConflictErrorFactory | None = ...,
    ) -> None: ...

    def __init__(
        self,
        driver: Any,
        *,
        table_name: str = "vertebra_cdc_checkpoints",
        dialect: SQLCheckpointDialect | Literal["postgresql"] | None = None,
        checkpoint_type: type[CheckpointT] | None = None,
        key_extractor: Callable[[Any], str] | None = None,
        check_monotonic: Callable[[Any, Any], str | None] | None = None,
        conflict_error_factory: _ConflictErrorFactory | None = None,
    ) -> None:
        """Initialize the synchronous SQL checkpoint store for the resolved dialect."""
        super().__init__(
            driver,
            table_name=table_name,
            dialect=dialect,
            checkpoint_type=checkpoint_type,
            key_extractor=key_extractor,
            check_monotonic=check_monotonic,
            conflict_error_factory=conflict_error_factory,
        )
        self._lock = threading.Lock()

    def ensure_table(self) -> None:
        """Create the checkpoint table idempotently once behind a thread lock."""
        if self._initialized:
            return
        with self._lock:
            self._create_table_locked()

    def load(self, stream_key: str, /) -> CheckpointT | None:
        """Load the persisted checkpoint for ``stream_key`` or return ``None``."""
        self.ensure_table()
        row = self._driver.select_one_or_none(self._select_sql(), (stream_key,))
        if row is None:
            return None
        return self._decode_row(row, stream_key)

    def save(
        self,
        checkpoint: CheckpointT,
        *,
        expected: CheckpointT | None = None,
    ) -> CheckpointT:
        """Persist ``checkpoint`` atomically with CAS version and monotonicity checks."""
        stream_key = self._validate_save_inputs(checkpoint, expected)
        payload_text = _encode_checkpoint_payload(checkpoint).decode("utf-8")
        self.ensure_table()

        if expected is None:
            insert_sql = self._insert_sql()
            insert_params = (stream_key, payload_text, checkpoint.next_event_id)
            if self._dialect == "postgres":
                try:
                    row = self._driver.select_one_or_none(insert_sql, insert_params)
                except IntegrityError as exc:
                    raise self._build_conflict(
                        "Checkpoint already exists for stream_key",
                        stream_key,
                        None,
                        None,
                    ) from exc
                if row is None:
                    raise self._build_conflict(
                        "Checkpoint already exists for stream_key",
                        stream_key,
                        None,
                        None,
                    )
                return checkpoint
            try:
                rowcount = self._run_dml_rowcount(insert_sql, insert_params)
            except IntegrityError as exc:
                raise self._build_conflict(
                    "Checkpoint already exists for stream_key",
                    stream_key,
                    None,
                    None,
                ) from exc
            if rowcount != 1:
                raise self._build_conflict(
                    "Checkpoint already exists for stream_key",
                    stream_key,
                    None,
                    None,
                )
            return checkpoint

        update_sql, update_params = self._update_sql_and_params(
            stream_key,
            payload_text,
            checkpoint.next_event_id,
            expected.version,
        )
        if self._dialect == "postgres":
            row = self._driver.select_one_or_none(update_sql, update_params)
            if row is None:
                raise self._build_conflict(
                    "Stale checkpoint writer detected during CAS save",
                    stream_key,
                    expected.version,
                    None,
                )
            return checkpoint

        rowcount = self._run_dml_rowcount(update_sql, update_params)
        if rowcount != 1:
            raise self._build_conflict(
                "Stale checkpoint writer detected during CAS save",
                stream_key,
                expected.version,
                None,
            )
        return checkpoint

    def _create_table_locked(self) -> None:
        if self._initialized:
            return
        try:
            self._driver.execute(self.ddl())
        except Exception as exc:
            if self._dialect == "oracle" and _is_oracle_table_exists_error(exc):
                self._initialized = True
                return
            raise
        self._initialized = True

    def _run_dml_rowcount(self, sql: str, params: tuple[Any, ...]) -> int:
        execute_dml: Any = getattr(self._driver, "execute_dml", None)
        if callable(execute_dml):
            result: Any = execute_dml(sql, params)
            if isinstance(result, tuple):
                return int(result[0])
            return int(result)
        return int(self._driver.execute(sql, params))


class AsyncSQLCheckpointStore[CheckpointT: _CASCheckpointLike](_SQLCheckpointStoreBase[CheckpointT]):
    """Asynchronous dialect-neutral SQL optimistic CAS checkpoint store."""

    __slots__ = ("_lock",)

    @overload
    def __init__(
        self: "AsyncSQLCheckpointStore[DurableCheckpoint]",
        driver: Any,
        *,
        table_name: str = ...,
        dialect: SQLCheckpointDialect | Literal["postgresql"] | None = ...,
        checkpoint_type: None = ...,
        key_extractor: Callable[[DurableCheckpoint], str] | None = ...,
        check_monotonic: Callable[[DurableCheckpoint, DurableCheckpoint], str | None] | None = ...,
        conflict_error_factory: _ConflictErrorFactory | None = ...,
    ) -> None: ...

    @overload
    def __init__(
        self,
        driver: Any,
        *,
        table_name: str = ...,
        dialect: SQLCheckpointDialect | Literal["postgresql"] | None = ...,
        checkpoint_type: type[CheckpointT],
        key_extractor: Callable[[CheckpointT], str] | None = ...,
        check_monotonic: Callable[[CheckpointT, CheckpointT], str | None] | None = ...,
        conflict_error_factory: _ConflictErrorFactory | None = ...,
    ) -> None: ...

    def __init__(
        self,
        driver: Any,
        *,
        table_name: str = "vertebra_cdc_checkpoints",
        dialect: SQLCheckpointDialect | Literal["postgresql"] | None = None,
        checkpoint_type: type[CheckpointT] | None = None,
        key_extractor: Callable[[Any], str] | None = None,
        check_monotonic: Callable[[Any, Any], str | None] | None = None,
        conflict_error_factory: _ConflictErrorFactory | None = None,
    ) -> None:
        """Initialize the asynchronous SQL checkpoint store for the resolved dialect."""
        super().__init__(
            driver,
            table_name=table_name,
            dialect=dialect,
            checkpoint_type=checkpoint_type,
            key_extractor=key_extractor,
            check_monotonic=check_monotonic,
            conflict_error_factory=conflict_error_factory,
        )
        self._lock: asyncio.Lock | None = None

    async def ensure_table(self) -> None:
        """Create the checkpoint table idempotently once behind an async lock."""
        if self._initialized:
            return
        async with self._get_lock():
            await self._create_table_locked()

    async def load(self, stream_key: str, /) -> CheckpointT | None:
        """Load the persisted checkpoint for ``stream_key`` or return ``None``."""
        await self.ensure_table()
        row = await self._driver.select_one_or_none(self._select_sql(), (stream_key,))
        if row is None:
            return None
        return self._decode_row(row, stream_key)

    async def save(
        self,
        checkpoint: CheckpointT,
        *,
        expected: CheckpointT | None = None,
    ) -> CheckpointT:
        """Persist ``checkpoint`` atomically with CAS version and monotonicity checks."""
        stream_key = self._validate_save_inputs(checkpoint, expected)
        payload_text = _encode_checkpoint_payload(checkpoint).decode("utf-8")
        await self.ensure_table()

        if expected is None:
            insert_sql = self._insert_sql()
            insert_params = (stream_key, payload_text, checkpoint.next_event_id)
            if self._dialect == "postgres":
                try:
                    row = await self._driver.select_one_or_none(insert_sql, insert_params)
                except IntegrityError as exc:
                    raise self._build_conflict(
                        "Checkpoint already exists for stream_key",
                        stream_key,
                        None,
                        None,
                    ) from exc
                if row is None:
                    raise self._build_conflict(
                        "Checkpoint already exists for stream_key",
                        stream_key,
                        None,
                        None,
                    )
                return checkpoint
            try:
                rowcount = await self._run_dml_rowcount(insert_sql, insert_params)
            except IntegrityError as exc:
                raise self._build_conflict(
                    "Checkpoint already exists for stream_key",
                    stream_key,
                    None,
                    None,
                ) from exc
            if rowcount != 1:
                raise self._build_conflict(
                    "Checkpoint already exists for stream_key",
                    stream_key,
                    None,
                    None,
                )
            return checkpoint

        update_sql, update_params = self._update_sql_and_params(
            stream_key,
            payload_text,
            checkpoint.next_event_id,
            expected.version,
        )
        if self._dialect == "postgres":
            row = await self._driver.select_one_or_none(update_sql, update_params)
            if row is None:
                raise self._build_conflict(
                    "Stale checkpoint writer detected during CAS save",
                    stream_key,
                    expected.version,
                    None,
                )
            return checkpoint

        rowcount = await self._run_dml_rowcount(update_sql, update_params)
        if rowcount != 1:
            raise self._build_conflict(
                "Stale checkpoint writer detected during CAS save",
                stream_key,
                expected.version,
                None,
            )
        return checkpoint

    async def _create_table_locked(self) -> None:
        if self._initialized:
            return
        try:
            await self._driver.execute(self.ddl())
        except Exception as exc:
            if self._dialect == "oracle" and _is_oracle_table_exists_error(exc):
                self._initialized = True
                return
            raise
        self._initialized = True

    def _get_lock(self) -> asyncio.Lock:
        if self._lock is None:
            self._lock = asyncio.Lock()
        return self._lock

    async def _run_dml_rowcount(self, sql: str, params: tuple[Any, ...]) -> int:
        execute_dml: Any = getattr(self._driver, "execute_dml", None)
        if callable(execute_dml):
            dml_fn = cast("Callable[[str, tuple[Any, ...]], Awaitable[Any]]", execute_dml)
            result: Any = await dml_fn(sql, params)
            if isinstance(result, tuple):
                return int(result[0])
            return int(result)
        return int(await self._driver.execute(sql, params))


class _ObjectStoreCheckpointStoreBase[StoreT, CheckpointT: _CASCheckpointLike](
    _DurableCheckpointStoreBase[CheckpointT]
):
    """Shared key normalization, ETag tracking, and conflict checks for object-store CAS stores."""

    __slots__ = ("_etag_lock", "_etags", "_prefix", "_store")

    def __init__(
        self,
        store: StoreT,
        *,
        prefix: str = "cdc/checkpoints",
        checkpoint_type: type[CheckpointT] | None = None,
        key_extractor: Callable[[CheckpointT], str] | None = None,
        check_monotonic: Callable[[CheckpointT, CheckpointT], str | None] | None = None,
        conflict_error_factory: _ConflictErrorFactory | None = None,
    ) -> None:
        """Bind object store, normalized key prefix, and ETag tracking map."""
        super().__init__(
            checkpoint_type=checkpoint_type,
            key_extractor=key_extractor,
            check_monotonic=check_monotonic,
            conflict_error_factory=conflict_error_factory,
        )
        self._store: StoreT = store
        self._prefix: str = _validate_object_prefix(prefix)
        self._etag_lock = threading.Lock()
        self._etags: dict[str, tuple[int, str]] = {}

    @property
    def prefix(self) -> str:
        """Return the normalized checkpoint object-key prefix."""
        return self._prefix

    def object_key(self, stream_key: str) -> str:
        """Return the validated object key for ``stream_key``."""
        validated = _validate_object_stream_key(stream_key)
        return f"{self._prefix}/{validated}.json" if self._prefix else f"{validated}.json"

    def _record_etag(self, stream_key: str, version: int, etag: str | None) -> None:
        with self._etag_lock:
            existing = self._etags.get(stream_key)
            if existing is not None and existing[0] > version:
                return
            if etag is not None:
                self._etags[stream_key] = (version, etag)
            else:
                self._etags.pop(stream_key, None)

    def _invalidate_etag(self, stream_key: str, expected_version: int, expected_etag: str) -> None:
        with self._etag_lock:
            if self._etags.get(stream_key) == (expected_version, expected_etag):
                self._etags.pop(stream_key, None)

    def _clear_etag(self, stream_key: str) -> None:
        with self._etag_lock:
            self._etags.pop(stream_key, None)

    def _require_tracked_etag(self, stream_key: str, expected_version: int) -> str:
        with self._etag_lock:
            tracked = self._etags.get(stream_key)
        if tracked is None:
            raise self._build_conflict(
                "No tracked ETag for checkpoint CAS update; call load() first",
                stream_key,
                expected_version,
                None,
            )
        tracked_version, tracked_etag = tracked
        if tracked_version != expected_version or not tracked_etag:
            raise self._build_conflict(
                "Tracked ETag version does not match expected checkpoint version",
                stream_key,
                expected_version,
                tracked_version,
            )
        return tracked_etag


class SyncObjectStoreCheckpointStore[CheckpointT: _CASCheckpointLike](
    _ObjectStoreCheckpointStoreBase["_SyncCheckpointObjectStore | SyncObjectStore", CheckpointT]
):
    """Synchronous ETag-CAS object-store checkpoint store backed by ``SyncObjectStore``."""

    __slots__ = ()

    @overload
    def __init__(
        self: "SyncObjectStoreCheckpointStore[DurableCheckpoint]",
        store: "_SyncCheckpointObjectStore | SyncObjectStore",
        *,
        prefix: str = ...,
        checkpoint_type: None = ...,
        key_extractor: Callable[[DurableCheckpoint], str] | None = ...,
        check_monotonic: Callable[[DurableCheckpoint, DurableCheckpoint], str | None] | None = ...,
        conflict_error_factory: _ConflictErrorFactory | None = ...,
    ) -> None: ...

    @overload
    def __init__(
        self,
        store: "_SyncCheckpointObjectStore | SyncObjectStore",
        *,
        prefix: str = ...,
        checkpoint_type: type[CheckpointT],
        key_extractor: Callable[[CheckpointT], str] | None = ...,
        check_monotonic: Callable[[CheckpointT, CheckpointT], str | None] | None = ...,
        conflict_error_factory: _ConflictErrorFactory | None = ...,
    ) -> None: ...

    def __init__(
        self,
        store: "_SyncCheckpointObjectStore | SyncObjectStore",
        *,
        prefix: str = "cdc/checkpoints",
        checkpoint_type: type[CheckpointT] | None = None,
        key_extractor: Callable[[Any], str] | None = None,
        check_monotonic: Callable[[Any, Any], str | None] | None = None,
        conflict_error_factory: _ConflictErrorFactory | None = None,
    ) -> None:
        """Initialize the synchronous object-store checkpoint store."""
        super().__init__(
            store,
            prefix=prefix,
            checkpoint_type=checkpoint_type,
            key_extractor=key_extractor,
            check_monotonic=check_monotonic,
            conflict_error_factory=conflict_error_factory,
        )

    def load(self, stream_key: str, /) -> CheckpointT | None:
        """Load the checkpoint for ``stream_key`` with bounded 3-retry ETag verification."""
        key = self.object_key(stream_key)
        for _ in range(_MAX_LOAD_ETAG_RETRIES):
            try:
                meta_before = self._store.head(key)
                payload = self._store.get(key)
                meta_after = self._store.head(key)
            except FileNotFoundError:
                self._clear_etag(stream_key)
                return None

            etag_before = _normalize_etag(getattr(meta_before, "etag", None))
            etag_after = _normalize_etag(getattr(meta_after, "etag", None))
            if etag_before is None and etag_after is None:
                loaded = self._decode_and_verify_key(payload, stream_key)
                self._clear_etag(stream_key)
                return loaded
            if etag_before is not None and etag_before == etag_after:
                loaded = self._decode_and_verify_key(payload, stream_key)
                self._record_etag(stream_key, loaded.version, etag_after)
                return loaded

        self._clear_etag(stream_key)
        raise self._build_conflict(
            "Concurrent checkpoint mutation prevented consistent ETag verification during load",
            stream_key,
            None,
            None,
        )

    def save(
        self,
        checkpoint: CheckpointT,
        *,
        expected: CheckpointT | None = None,
    ) -> CheckpointT:
        """Persist ``checkpoint`` via ``if_not_exists=True`` or ``if_match=etag`` conditional put."""
        stream_key = self._validate_save_inputs(checkpoint, expected)
        key = self.object_key(stream_key)
        payload = _encode_checkpoint_payload(checkpoint)

        if expected is None:
            try:
                result = self._store.put(
                    key,
                    payload,
                    content_type="application/json",
                    if_not_exists=True,
                )
            except (FileExistsError, PreconditionError) as exc:
                raise self._build_conflict(
                    "Checkpoint already exists for stream_key",
                    stream_key,
                    None,
                    None,
                ) from exc
            etag = self._resolve_post_put_etag(key, result, payload)
            self._record_etag(stream_key, checkpoint.version, etag)
            return checkpoint

        tracked_etag = self._require_tracked_etag(stream_key, expected.version)
        try:
            result = self._store.put(
                key,
                payload,
                content_type="application/json",
                if_match=tracked_etag,
            )
        except (PreconditionError, FileExistsError) as exc:
            self._invalidate_etag(stream_key, expected.version, tracked_etag)
            raise self._build_conflict(
                "Stale checkpoint writer detected during object-store ETag CAS save",
                stream_key,
                expected.version,
                None,
            ) from exc
        new_etag = self._resolve_post_put_etag(key, result, payload)
        self._record_etag(stream_key, checkpoint.version, new_etag)
        return checkpoint

    def _resolve_post_put_etag(self, key: str, result: Any, expected_payload: bytes) -> str | None:
        etag = _normalize_etag(getattr(result, "etag", None))
        if etag is not None:
            return etag
        for _ in range(_MAX_LOAD_ETAG_RETRIES):
            try:
                meta_before = self._store.head(key)
                fetched_payload = self._store.get(key)
                meta_after = self._store.head(key)
            except FileNotFoundError:
                return None
            etag_before = _normalize_etag(getattr(meta_before, "etag", None))
            etag_after = _normalize_etag(getattr(meta_after, "etag", None))
            if etag_before is not None and etag_before == etag_after:
                return etag_after if fetched_payload == expected_payload else None
            if etag_before is None and etag_after is None:
                return None
        return None


class AsyncObjectStoreCheckpointStore[CheckpointT: _CASCheckpointLike](
    _ObjectStoreCheckpointStoreBase["_AsyncCheckpointObjectStore | AsyncObjectStore", CheckpointT]
):
    """Asynchronous ETag-CAS object-store checkpoint store backed by ``AsyncObjectStore``."""

    __slots__ = ()

    @overload
    def __init__(
        self: "AsyncObjectStoreCheckpointStore[DurableCheckpoint]",
        store: "_AsyncCheckpointObjectStore | AsyncObjectStore",
        *,
        prefix: str = ...,
        checkpoint_type: None = ...,
        key_extractor: Callable[[DurableCheckpoint], str] | None = ...,
        check_monotonic: Callable[[DurableCheckpoint, DurableCheckpoint], str | None] | None = ...,
        conflict_error_factory: _ConflictErrorFactory | None = ...,
    ) -> None: ...

    @overload
    def __init__(
        self,
        store: "_AsyncCheckpointObjectStore | AsyncObjectStore",
        *,
        prefix: str = ...,
        checkpoint_type: type[CheckpointT],
        key_extractor: Callable[[CheckpointT], str] | None = ...,
        check_monotonic: Callable[[CheckpointT, CheckpointT], str | None] | None = ...,
        conflict_error_factory: _ConflictErrorFactory | None = ...,
    ) -> None: ...

    def __init__(
        self,
        store: "_AsyncCheckpointObjectStore | AsyncObjectStore",
        *,
        prefix: str = "cdc/checkpoints",
        checkpoint_type: type[CheckpointT] | None = None,
        key_extractor: Callable[[Any], str] | None = None,
        check_monotonic: Callable[[Any, Any], str | None] | None = None,
        conflict_error_factory: _ConflictErrorFactory | None = None,
    ) -> None:
        """Initialize the asynchronous object-store checkpoint store."""
        super().__init__(
            store,
            prefix=prefix,
            checkpoint_type=checkpoint_type,
            key_extractor=key_extractor,
            check_monotonic=check_monotonic,
            conflict_error_factory=conflict_error_factory,
        )

    async def load(self, stream_key: str, /) -> CheckpointT | None:
        """Load the checkpoint for ``stream_key`` with bounded 3-retry ETag verification."""
        key = self.object_key(stream_key)
        for _ in range(_MAX_LOAD_ETAG_RETRIES):
            try:
                meta_before = await self._store.head(key)
                payload = await self._store.get(key)
                meta_after = await self._store.head(key)
            except FileNotFoundError:
                self._clear_etag(stream_key)
                return None

            etag_before = _normalize_etag(getattr(meta_before, "etag", None))
            etag_after = _normalize_etag(getattr(meta_after, "etag", None))
            if etag_before is None and etag_after is None:
                loaded = self._decode_and_verify_key(payload, stream_key)
                self._clear_etag(stream_key)
                return loaded
            if etag_before is not None and etag_before == etag_after:
                loaded = self._decode_and_verify_key(payload, stream_key)
                self._record_etag(stream_key, loaded.version, etag_after)
                return loaded

        self._clear_etag(stream_key)
        raise self._build_conflict(
            "Concurrent checkpoint mutation prevented consistent ETag verification during load",
            stream_key,
            None,
            None,
        )

    async def save(
        self,
        checkpoint: CheckpointT,
        *,
        expected: CheckpointT | None = None,
    ) -> CheckpointT:
        """Persist ``checkpoint`` via ``if_not_exists=True`` or ``if_match=etag`` conditional put."""
        stream_key = self._validate_save_inputs(checkpoint, expected)
        key = self.object_key(stream_key)
        payload = _encode_checkpoint_payload(checkpoint)

        if expected is None:
            try:
                result = await self._store.put(
                    key,
                    payload,
                    content_type="application/json",
                    if_not_exists=True,
                )
            except (FileExistsError, PreconditionError) as exc:
                raise self._build_conflict(
                    "Checkpoint already exists for stream_key",
                    stream_key,
                    None,
                    None,
                ) from exc
            etag = await self._resolve_post_put_etag(key, result, payload)
            self._record_etag(stream_key, checkpoint.version, etag)
            return checkpoint

        tracked_etag = self._require_tracked_etag(stream_key, expected.version)
        try:
            result = await self._store.put(
                key,
                payload,
                content_type="application/json",
                if_match=tracked_etag,
            )
        except (PreconditionError, FileExistsError) as exc:
            self._invalidate_etag(stream_key, expected.version, tracked_etag)
            raise self._build_conflict(
                "Stale checkpoint writer detected during object-store ETag CAS save",
                stream_key,
                expected.version,
                None,
            ) from exc
        new_etag = await self._resolve_post_put_etag(key, result, payload)
        self._record_etag(stream_key, checkpoint.version, new_etag)
        return checkpoint

    async def _resolve_post_put_etag(self, key: str, result: Any, expected_payload: bytes) -> str | None:
        etag = _normalize_etag(getattr(result, "etag", None))
        if etag is not None:
            return etag
        for _ in range(_MAX_LOAD_ETAG_RETRIES):
            try:
                meta_before = await self._store.head(key)
                fetched_payload = await self._store.get(key)
                meta_after = await self._store.head(key)
            except FileNotFoundError:
                return None
            etag_before = _normalize_etag(getattr(meta_before, "etag", None))
            etag_after = _normalize_etag(getattr(meta_after, "etag", None))
            if etag_before is not None and etag_before == etag_after:
                return etag_after if fetched_payload == expected_payload else None
            if etag_before is None and etag_after is None:
                return None
        return None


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


class SyncMemoryCASCheckpointStore[KeyT, CheckpointT: _CASCheckpointLike](
    _MemoryCASCheckpointStoreBase[KeyT, CheckpointT]
):
    """Thread-safe synchronous in-memory optimistic CAS checkpoint store."""

    __slots__ = ("_lock",)

    def __init__(self) -> None:
        """Initialize an empty thread-safe in-memory checkpoint table."""
        super().__init__()
        self._lock = threading.Lock()

    def save(
        self,
        checkpoint: CheckpointT,
        *,
        expected: CheckpointT | None = None,
    ) -> CheckpointT:
        """Persist ``checkpoint`` using strict expected-version and monotonicity checks."""
        with self._lock:
            return self._save_unlocked(checkpoint, expected)

    def _load(self, key: KeyT) -> CheckpointT | None:
        """Return the persisted checkpoint for ``key`` if present."""
        with self._lock:
            stored = self._checkpoints.get(key)
            return self._clone(stored) if stored is not None else None


class AsyncMemoryCASCheckpointStore[KeyT, CheckpointT: _CASCheckpointLike](
    _MemoryCASCheckpointStoreBase[KeyT, CheckpointT]
):
    """Thread-safe asynchronous in-memory optimistic CAS checkpoint store."""

    __slots__ = ("_lock",)

    def __init__(self) -> None:
        """Initialize an empty thread-safe in-memory checkpoint table."""
        super().__init__()
        self._lock = threading.Lock()

    async def save(
        self,
        checkpoint: CheckpointT,
        *,
        expected: CheckpointT | None = None,
    ) -> CheckpointT:
        """Persist ``checkpoint`` using strict expected-version and monotonicity checks."""
        with self._lock:
            return self._save_unlocked(checkpoint, expected)

    async def _load(self, key: KeyT) -> CheckpointT | None:
        """Return the persisted checkpoint for ``key`` if present."""
        with self._lock:
            stored = self._checkpoints.get(key)
            return self._clone(stored) if stored is not None else None


class BaseChangeStreamSource[DriverT]:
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


class BasePollingChangeStreamSource[DriverT, ConfigT: _PollIntervalConfig, CheckpointT, StoreT](
    BaseChangeStreamSource[DriverT]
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


class SyncPollingChangeStreamSource[DriverT, ConfigT: _PollIntervalConfig, CheckpointT, StoreT, CommitTokenT](
    BasePollingChangeStreamSource[DriverT, ConfigT, CheckpointT, StoreT],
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

    def _poll_batch(self) -> tuple[list[ChangeEvent], CommitTokenT | None]:
        raise NotImplementedError

    def _commit_batch(self, token: CommitTokenT) -> None:
        raise NotImplementedError


class AsyncPollingChangeStreamSource[DriverT, ConfigT: _PollIntervalConfig, CheckpointT, StoreT, CommitTokenT](
    BasePollingChangeStreamSource[DriverT, ConfigT, CheckpointT, StoreT],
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

    async def poll_once(self) -> list[ChangeEvent]:
        """Poll once asynchronously, publish events, and advance the checkpoint."""
        events, commit_token = await self._poll_batch()
        if commit_token is not None:
            async with self._op_lock:
                await maybe_await(self._commit_batch(commit_token))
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
                    await maybe_await(self._commit_batch(commit_token))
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

    async def _poll_batch(self) -> tuple[list[ChangeEvent], CommitTokenT | None]:
        raise NotImplementedError

    def _commit_batch(self, token: CommitTokenT) -> Awaitable[None] | None:
        raise NotImplementedError

    def _get_stop_event(self) -> asyncio.Event:
        if self._stop_event is None:
            self._stop_event = asyncio.Event()
            if self._closed:
                self._stop_event.set()
        return self._stop_event
