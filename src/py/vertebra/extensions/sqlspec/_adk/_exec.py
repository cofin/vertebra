"""Shared SQL execution plans, helper functions, transaction contexts, and hook mixin for ADK stores."""

from __future__ import annotations

import contextlib
import functools
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

import msgspec
from sqlspec.exceptions import ImproperConfigurationError

from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from typing import Protocol

    from sqlspec.config import DatabaseConfigProtocol
    from sqlspec.extensions.adk import StoredEvent

    class _SyncMissingTableDecorator(Protocol):
        def __call__[F: Callable[..., Any]](self, func: F) -> F: ...

    class _AsyncMissingTableDecorator(Protocol):
        def __call__[F: Callable[..., Awaitable[Any]]](self, func: F) -> F: ...


__all__ = (
    "ADKCreateSessionPlan",
    "ADKParams",
    "ADKRowWritePlan",
    "ADKSQLDialect",
    "ReturningStatement",
    "WriteStatement",
    "WriteThenSelectStatements",
    "_ADKAdapterHooksMixin",
    "_ADKSQLMixin",
    "adk_bind_args",
    "adk_settings",
    "build_memory_scope_where",
    "decode_json_dict",
    "ensure_utc",
    "escape_like_pattern",
    "explicit_write_tx_async",
    "explicit_write_tx_sync",
    "implicit_write_tx_async",
    "implicit_write_tx_sync",
    "is_renewal_requested",
    "item_embedding",
    "resolve_json_codecs",
    "returns_when_table_missing",
    "returns_when_table_missing_async",
    "rows_affected",
    "validate_event_scope",
)

_logger = logging.getLogger(__name__)

type ADKParams = Sequence[Any] | Mapping[str, Any]


class ADKSQLDialect(msgspec.Struct, frozen=True, gc=False):
    """SQL conventions shared by the session and memory stores for one engine."""

    placeholder: Literal["qmark", "dollar", "colon", "at"]
    named_params: bool = False
    limit_style: Literal["limit_offset", "offset_fetch", "tsql_offset_fetch"] = "limit_offset"
    include_zero_offset: bool = False
    drop_if_exists: bool = True
    drop_semicolon: bool = False
    drop_state_tables: bool = True
    metadata_key_column: str = "key"
    delete_events_explicitly: bool = False
    delete_returning_clause: str = ""
    select_one_suffix: str = ""

    def param(self, index: int, name: str) -> str:
        """Render a one-based placeholder for an internal parameter name."""
        if self.placeholder == "qmark":
            return "?"
        if self.placeholder == "dollar":
            return f"${index}"
        return f":{name}" if self.placeholder == "colon" else f"@{name}"

    def bind(self, pairs: Sequence[tuple[str, Any]]) -> tuple[Any, ...] | dict[str, Any]:
        """Bind in SQL order for positional drivers and by name for named drivers."""
        return dict(pairs) if self.named_params else tuple(value for _, value in pairs)

    def select_one(self, columns: str, table: str, where: str) -> str:
        """Render a single-row lookup with the engine's row limit syntax."""
        top = "TOP (1) " if self.limit_style == "tsql_offset_fetch" else ""
        return f"SELECT {top}{columns} FROM {table} WHERE {where}{self.select_one_suffix}"

    def pagination(self, pairs: list[tuple[str, Any]], limit: int, offset: int) -> str:
        """Append pagination parameters in the order required by the engine."""
        if self.limit_style == "limit_offset":
            pairs.append(("limit", limit))
            sql = f" LIMIT {self.param(len(pairs), 'limit')}"
            if offset or self.include_zero_offset:
                pairs.append(("offset", offset))
                sql += f" OFFSET {self.param(len(pairs), 'offset')}"
            return sql
        sql = ""
        if offset or self.limit_style == "tsql_offset_fetch":
            pairs.append(("offset_val", offset))
            sql = f" OFFSET {self.param(len(pairs), 'offset_val')} ROWS"
        pairs.append(("limit_val", limit))
        return f"{sql} FETCH NEXT {self.param(len(pairs), 'limit_val')} ROWS ONLY"


def build_memory_scope_where(
    dialect: ADKSQLDialect,
    app_name: str,
    user_id: str,
    scope_filter: Literal["all", "user", "app"],
    *,
    start_index: int = 1,
) -> tuple[str, list[tuple[str, Any]]]:
    """Build an application-bound memory predicate and its ordered parameters."""
    where = f"app_name = {dialect.param(start_index, 'app_name')}"
    pairs: list[tuple[str, Any]] = [("app_name", app_name)]
    if scope_filter == "app":
        return f"{where} AND scope = 'app'", pairs
    pairs.append(("user_id", user_id))
    user = f"user_id = {dialect.param(start_index + 1, 'user_id')}"
    if scope_filter == "user":
        return f"{where} AND {user} AND scope = 'user'", pairs
    return f"{where} AND ({user} OR scope = 'app')", pairs


class ReturningStatement(msgspec.Struct, frozen=True):
    """Single SQL write statement returning the affected row via ``RETURNING``."""

    sql: str
    params: ADKParams


class WriteThenSelectStatements(msgspec.Struct, frozen=True):
    """Two-step SQL plan executing a write statement followed by a row re-select."""

    write_sql: str
    write_params: ADKParams
    select_sql: str
    select_params: ADKParams


class WriteStatement(msgspec.Struct, frozen=True):
    """Single SQL write statement without an inline ``RETURNING`` or re-select row."""

    sql: str
    params: ADKParams


type ADKRowWritePlan = ReturningStatement | WriteThenSelectStatements
type ADKCreateSessionPlan = ReturningStatement | WriteThenSelectStatements | WriteStatement


def adk_settings(config: DatabaseConfigProtocol[Any, Any, Any]) -> dict[str, Any]:
    """Extract ``extension_config['adk']`` as a mutable dictionary.

    Raises:
        ImproperConfigurationError: If ``extension_config['adk']`` is neither ``None`` nor a mapping.
    """
    extension_config = getattr(config, "extension_config", None)
    adk: Any = extension_config.get("adk") if isinstance(extension_config, Mapping) else None
    if adk is None:
        return {}
    if isinstance(adk, Mapping):
        return dict(adk)
    msg = f"Invalid ADK extension config: expected a mapping, got {type(adk).__name__}"
    raise ImproperConfigurationError(msg)


def resolve_json_codecs(
    config: DatabaseConfigProtocol[Any, Any, Any],
    *,
    default_serializer: Any = None,
    default_deserializer: Any = None,
) -> tuple[Any, Any]:
    """Resolve optional JSON serializer and deserializer hooks from driver features."""
    features = getattr(config, "driver_features", None)
    if not isinstance(features, Mapping):
        return default_serializer, default_deserializer
    serializer = features.get("json_serializer")
    deserializer = features.get("json_deserializer")
    return (
        serializer if callable(serializer) else default_serializer,
        deserializer if callable(deserializer) else default_deserializer,
    )


def decode_json_dict(value: Any, *, deserializer: Any = None) -> dict[str, Any]:
    """Decode a JSON string, bytes, or mapping payload into a mutable dictionary."""
    if value is None:
        return {}
    if isinstance(value, dict):
        return dict(value)
    if not isinstance(value, str | bytes | bytearray | memoryview):
        return dict(value.items()) if hasattr(value, "items") else {}

    loader = deserializer if callable(deserializer) else decode_json
    if isinstance(value, memoryview) and not value.c_contiguous:
        value = value.tobytes()
    if isinstance(value, str) or loader is not decode_json:
        text = value if isinstance(value, str) else str(value, "utf-8")
        value = text.strip()
        if not value:
            return {}
    elif isinstance(value, memoryview):
        if all(byte in b" \t\n\r\v\f" for byte in value.cast("B")):
            return {}
    elif not value or value.isspace():
        return {}
    parsed = loader(value)
    return parsed if isinstance(parsed, dict) else {"value": parsed}


def item_embedding(item: Mapping[str, Any]) -> Sequence[float] | None:
    """Extract an embedding sequence from a decoded memory entry when present."""
    raw = item.get("embedding")
    if isinstance(raw, Sequence) and not isinstance(raw, str | bytes | bytearray):
        return raw
    return None


def ensure_utc(value: Any) -> datetime:
    """Normalize a database datetime or ISO string into an aware UTC datetime."""
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    if value is None:
        return datetime.now(UTC)
    parsed = datetime.fromisoformat(str(value))
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def escape_like_pattern(value: str) -> str:
    """Escape SQL ``LIKE``/``ILIKE`` wildcard characters using backslash escapes."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def adk_bind_args(params: Any = None, *, unpack: bool = True) -> tuple[Any, ...]:
    """Normalize ADK SQL parameters into positional arguments for driver calls."""
    if params is None:
        return ()
    if unpack and isinstance(params, tuple | list):
        return tuple(params)
    return (params,)


def is_renewal_requested(renew_for: int | timedelta | None) -> bool:
    """Return whether a ``renew_for`` argument specifies a positive sliding-expiration renewal."""
    if renew_for is None:
        return False
    if isinstance(renew_for, timedelta):
        return renew_for.total_seconds() > 0
    return renew_for > 0


def validate_event_scope(event_record: StoredEvent, app_name: str, user_id: str, session_id: str) -> None:
    """Validate that an ADK event record matches the target session identifiers."""
    if (event_record["app_name"], event_record["user_id"], event_record["session_id"]) != (
        app_name,
        user_id,
        session_id,
    ):
        msg = "event_record scope does not match target session arguments."
        raise ValueError(msg)


def rows_affected(result: Any) -> int:
    """Extract normalized non-negative integer row count from a driver execution result."""
    return int(getattr(result, "rows_affected", 0) or 0)


@contextlib.contextmanager
def implicit_write_tx_sync(driver: Any, commit: Callable[[Any], None]) -> Generator[None, None, None]:
    """Commit a synchronous driver transaction after the block succeeds without explicit ``begin``."""
    yield
    commit(driver)


@contextlib.asynccontextmanager
async def implicit_write_tx_async(driver: Any, commit: Callable[[Any], Awaitable[None]]) -> AsyncGenerator[None, None]:
    """Commit an asynchronous driver transaction after the block succeeds without explicit ``begin``."""
    yield
    await commit(driver)


@contextlib.contextmanager
def explicit_write_tx_sync(driver: Any, commit: Callable[[Any], None]) -> Generator[None, None, None]:
    """Run synchronous statements inside an explicit ``begin`` / ``commit`` / ``rollback`` boundary."""
    driver.begin()
    try:
        yield
        commit(driver)
    except BaseException as exc:
        try:
            driver.rollback()
        except Exception as rb_exc:
            _logger.debug("Sync ADK write rollback failed", exc_info=True)
            exc.add_note(f"rollback failed: {rb_exc!r}")
        raise


@contextlib.asynccontextmanager
async def explicit_write_tx_async(driver: Any, commit: Callable[[Any], Awaitable[None]]) -> AsyncGenerator[None, None]:
    """Run asynchronous statements inside an explicit ``begin`` / ``commit`` / ``rollback`` boundary."""
    await driver.begin()
    try:
        yield
        await commit(driver)
    except BaseException as exc:
        try:
            await driver.rollback()
        except Exception as rb_exc:
            _logger.debug("Async ADK write rollback failed", exc_info=True)
            exc.add_note(f"rollback failed: {rb_exc!r}")
        raise


def returns_when_table_missing(default: Any) -> _SyncMissingTableDecorator:
    """Decorate a sync ADK store method to return ``default`` when its table is missing.

    If ``default`` is callable, it is invoked per missing-table error so mutable
    defaults such as ``list`` or ``dict`` are never shared across calls. Mutable
    ``list``, ``dict``, and ``set`` instances are shallow-copied for the same reason.
    """

    def decorator[F: Callable[..., Any]](func: F) -> F:
        @functools.wraps(func)
        def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
            try:
                return func(self, *args, **kwargs)
            except Exception as exc:
                if self._is_table_missing(exc):
                    return _resolve_missing_table_default(default)
                raise

        return cast("F", wrapper)

    return decorator


def returns_when_table_missing_async(default: Any) -> _AsyncMissingTableDecorator:
    """Decorate an async ADK store method to return ``default`` when its table is missing.

    If ``default`` is callable, it is invoked per missing-table error so mutable
    defaults such as ``list`` or ``dict`` are never shared across calls. Mutable
    ``list``, ``dict``, and ``set`` instances are shallow-copied for the same reason.
    """

    def decorator[F: Callable[..., Awaitable[Any]]](func: F) -> F:
        @functools.wraps(func)
        async def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
            try:
                return await func(self, *args, **kwargs)
            except Exception as exc:
                if self._is_table_missing(exc):
                    return _resolve_missing_table_default(default)
                raise

        return cast("F", wrapper)

    return decorator


def _resolve_missing_table_default(default: Any) -> Any:
    if callable(default):
        return default()
    if isinstance(default, list | dict | set):
        return default.copy()
    return default


class _ADKAdapterHooksMixin:
    """Shared declarative driver and dialect hook interface for ADK store bases."""

    __slots__ = ()

    _commit_after_write: ClassVar[bool] = True
    _unpack_params: ClassVar[bool] = True
    _write_session_kwargs_map: ClassVar[dict[str, Any]] = {}
    _read_session_kwargs_map: ClassVar[dict[str, Any]] = {}

    if TYPE_CHECKING:
        _config: Any
        _json_deserializer: Any
        _json_serializer: Any

    def _init_common(self, config: Any) -> None:
        """Resolve optional JSON serializer and deserializer codecs from ``config``."""
        self._json_serializer, self._json_deserializer = resolve_json_codecs(config)

    def _is_table_missing(self, exc: Exception) -> bool:
        """Return whether ``exc`` indicates an absent ADK table for this dialect."""
        return False

    def _prepare_driver_sync(self, driver: Any) -> None:
        """Apply optional per-session driver setup before synchronous statements run."""

    async def _prepare_driver_async(self, driver: Any) -> None:
        """Apply optional per-session driver setup before asynchronous statements run."""

    def _commit_sync(self, driver: Any) -> None:
        """Commit the active driver transaction when the dialect commits explicit writes."""
        if self._commit_after_write:
            driver.commit()

    async def _commit_async(self, driver: Any) -> None:
        """Asynchronously commit the active driver transaction when enabled for the dialect."""
        if self._commit_after_write:
            await driver.commit()

    def _row_field(self, row: Any, name: str, index: int = 0) -> Any:
        """Extract a scalar column value by mapping key or positional tuple index."""
        if isinstance(row, Mapping):
            if name in row:
                return row[name]
            lowered = name.lower()
            if lowered in row:
                return row[lowered]
            upper = name.upper()
            if upper in row:
                return row[upper]
            return None
        if isinstance(row, Sequence) and not isinstance(row, str | bytes | bytearray):
            return row[index] if index < len(row) else None
        return getattr(row, name, None)


class _ADKSQLMixin(_ADKAdapterHooksMixin):
    """Common table references and lifecycle statements for SQL-backed stores."""

    __slots__ = ()

    _adk_dialect: ClassVar[ADKSQLDialect | None] = None

    @property
    def _dialect(self) -> ADKSQLDialect:
        if self._adk_dialect is None:
            raise NotImplementedError
        return self._adk_dialect

    def _quote_table(self, name: str) -> str:
        return name

    def _render_drop_table_sql(self, table_name: str) -> str:
        dialect = self._dialect
        guard = "IF EXISTS " if dialect.drop_if_exists else ""
        terminator = ";" if dialect.drop_semicolon else ""
        return f"DROP TABLE {guard}{self._quote_table(table_name)}{terminator}"
