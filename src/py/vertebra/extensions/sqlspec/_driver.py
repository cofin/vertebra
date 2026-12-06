"""Template-method SQLSpec dispatch bases and shared configuration wrappers over Vertebra drivers."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import threading
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NamedTuple, Self, cast

import msgspec
from anyio import CancelScope

from vertebra._vertebra import (
    BigQueryError,
    BigQueryRowError,
    ConnectionFailure,
    DatabaseError,
    GoogleCloudAuthError,
    GoogleCloudError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    PoolExhaustedError,
    ProgrammingError,
    QueryCancelledError,
    SerializationFailure,
    SpannerAbortedError,
    SpannerError,
)
from vertebra._vertebra import DataError as NativeDataError
from vertebra._vertebra import IntegrityError as NativeIntegrityError
from vertebra._vertebra import NotFoundError as NativeNotFoundError
from vertebra._vertebra import OperationalError as NativeOperationalError
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor
from vertebra.db.driver.capabilities import AsyncPipelineCapable, SyncPipelineCapable
from vertebra.db.registry import DatabaseRegistry
from vertebra.db.rls import TenantPredicate
from vertebra.typing import ImproperConfigurationError as VertebraImproperConfigurationError
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module, ensure_pyarrow, import_optional, import_optional_attr
from vertebra.utils.serializers import ZeroCopyCodecRegistry

try:
    from sqlspec import SQLResult, StackResult, StatementStack
    from sqlspec.config import AsyncDatabaseConfig, SyncDatabaseConfig
    from sqlspec.core import SQL, ParameterStyle, ParameterStyleConfig, StatementConfig
    from sqlspec.core.cache import get_cache_config
    from sqlspec.core.result import ArrowResult, DMLResult, create_arrow_result
    from sqlspec.driver import (
        AsyncDriverAdapterBase,
        AsyncRowStream,
        BaseAsyncExceptionHandler,
        BaseSyncExceptionHandler,
        ExecutionResult,
        SyncDriverAdapterBase,
        SyncRowStream,
        validate_savepoint_name,
    )
    from sqlspec.exceptions import (
        CheckViolationError,
        ConnectionTimeoutError,
        DatabaseConnectionError,
        DataError,
        DeadlockError,
        DialectNotSupportedError,
        ForeignKeyViolationError,
        ImproperConfigurationError,
        IntegrityError,
        NotNullViolationError,
        OperationalError,
        OperationCancelledError,
        PermissionDeniedError,
        QueryTimeoutError,
        SerializationConflictError,
        SQLParsingError,
        SQLSpecError,
        UniqueViolationError,
    )
except ImportError as exc:
    raise MissingDependencyError("sqlspec", install_package="sqlspec") from exc

if TYPE_CHECKING:
    from types import TracebackType
    from uuid import UUID

    from sqlspec.core import StatementFilter
    from sqlspec.core.cache import CachedQuery
    from sqlspec.driver import AsyncRoutingSession, SyncRoutingSession
    from sqlspec.storage import StorageBridgeJob, StorageDestination, StorageFormat, StorageTelemetry
    from sqlspec.storage.pipeline import AsyncStoragePipeline, SyncStoragePipeline
    from sqlspec.typing import StatementParameters

__all__ = (
    "AsyncAdapterConfig",
    "BaseAsyncDriver",
    "BaseSyncDriver",
    "InitializedConnections",
    "LazyStoreAttr",
    "SyncAdapterConfig",
)

type ExceptionMapper = Callable[[BaseException], Exception | None]
type _CacheHitState = tuple[Callable[..., Any], Callable[..., Any], ExceptionMapper]


class _FallbackCompanionIndex(NamedTuple):
    """Fallback companion index descriptor when ``sqlspec.extensions.litestar`` is unavailable."""

    name: str
    table: str
    schema: str | None
    ddl: str


def _build_companion_index(*, name: str, table: str, schema: str | None, ddl: str) -> Any:
    """Create a ``CompanionIndex`` descriptor without requiring ``litestar`` at import time."""
    companion_cls = import_optional_attr("sqlspec.extensions.litestar.store", "CompanionIndex")
    if companion_cls is not None:
        return companion_cls(name=name, table=table, schema=schema, ddl=ddl)
    return _FallbackCompanionIndex(name=name, table=table, schema=schema, ddl=ddl)


class InitializedConnections:
    """Track which pooled connections already ran their one-time setup hooks.

    Entries are keyed by object identity. A connection that supports weak references is dropped
    from the table when it is garbage collected, so a later object reusing the same address is
    not mistaken for an initialized connection. Connections that cannot be weakly referenced
    (slotted driver classes and arbitrary hook replacements) stay tracked until ``clear()``.
    """

    __slots__ = ("__weakref__", "_entries", "_lock")

    def __init__(self) -> None:
        self._entries: dict[int, weakref.ReferenceType[Any] | None] = {}
        self._lock = threading.RLock()

    def __contains__(self, conn: object) -> bool:
        """Return True when ``conn`` itself, not a recycled address, was added before."""
        key = id(conn)
        with self._lock:
            if key not in self._entries:
                return False
            ref = self._entries[key]
        return ref is None or ref() is conn

    def __len__(self) -> int:
        """Return the number of tracked connections."""
        with self._lock:
            return len(self._entries)

    def add(self, conn: object) -> None:
        """Record ``conn`` as initialized."""
        key = id(conn)
        tracker_ref = weakref.ref(self)

        def discard(dead: weakref.ReferenceType[Any]) -> None:
            tracker = tracker_ref()
            if tracker is not None:
                tracker._discard(key, dead)

        try:
            ref: weakref.ReferenceType[Any] | None = weakref.ref(conn, discard)
        except TypeError:
            ref = None
        with self._lock:
            self._entries[key] = ref

    def clear(self) -> None:
        """Forget every tracked connection."""
        with self._lock:
            self._entries.clear()

    def _discard(self, key: int, dead: weakref.ReferenceType[Any]) -> None:
        with self._lock:
            if self._entries.get(key) is dead:
                del self._entries[key]


class LazyStoreAttr:
    """Descriptor lazily resolving adapter store classes on attribute access without eager imports."""

    __slots__ = ("_attr", "_extra", "_module", "_package")

    def __init__(
        self,
        module: str,
        attr: str,
        *,
        package: str | None = None,
        extra: str | None = None,
    ) -> None:
        self._module = module
        self._attr = attr
        self._package = package
        self._extra = extra

    def __get__(self, instance: Any, owner: type[Any] | None = None) -> type[Any]:
        _ = (instance, owner)
        return cast(
            "type[Any]",
            getattr(ensure_module(self._module, package=self._package, extra=self._extra), self._attr),
        )


class _DeferredSyncExceptionHandler(BaseSyncExceptionHandler):
    """Synchronous exception handler deferring mapped SQLSpec exceptions to caller dispatch flow."""

    __slots__ = ("_custom_mapper",)

    def __init__(self, custom_mapper: ExceptionMapper | None = None) -> None:
        super().__init__()
        self._custom_mapper = custom_mapper

    def _handle_exception(self, exc_type: type[BaseException] | None, exc_val: BaseException) -> bool:
        _ = exc_type
        mapped: Exception | None = None
        if self._custom_mapper is not None:
            mapped = self._custom_mapper(exc_val)
        if mapped is None:
            mapped = BaseSyncDriver._map_native_database_exception(exc_val)
        if mapped is None:
            return False
        self.pending_exception = mapped
        return True


class _DeferredAsyncExceptionHandler(BaseAsyncExceptionHandler):
    """Asynchronous exception handler deferring mapped SQLSpec exceptions to caller dispatch flow."""

    __slots__ = ("_custom_mapper",)

    def __init__(self, custom_mapper: ExceptionMapper | None = None) -> None:
        super().__init__()
        self._custom_mapper = custom_mapper

    def _handle_exception(self, exc_type: type[BaseException] | None, exc_val: BaseException) -> bool:
        _ = exc_type
        mapped: Exception | None = None
        if self._custom_mapper is not None:
            mapped = self._custom_mapper(exc_val)
        if mapped is None:
            mapped = BaseSyncDriver._map_native_database_exception(exc_val)
        if mapped is None:
            return False
        self.pending_exception = mapped
        return True


class _VertebraSyncRowSource:
    """Chunked row source consuming batches from a synchronous Vertebra driver."""

    __slots__ = ("_chunk_size", "_driver", "_iterator", "_params", "_sql")

    def __init__(self, driver: Any, sql: str, params: Any, chunk_size: int) -> None:
        self._driver = driver
        self._sql = sql
        self._params = params
        self._chunk_size = chunk_size
        self._iterator: Iterator[Any] | None = None

    def start(self) -> None:
        stream_fn = self._driver.stream_arrow_batches
        self._iterator = iter(stream_fn(self._sql, self._params, batch_size=self._chunk_size))

    def fetch_chunk(self) -> list[dict[str, Any]]:
        if self._iterator is None:
            return []
        try:
            batch = next(self._iterator)
        except StopIteration:
            return []
        if hasattr(batch, "to_pylist"):
            return list(batch.to_pylist())
        if isinstance(batch, list):
            return batch
        return list(batch)

    def close(self, error: bool = False) -> None:
        _ = error
        close_fn = getattr(self._iterator, "close", None)
        if callable(close_fn):
            close_fn()
        self._iterator = None


class _VertebraAsyncRowSource:
    """Chunked row source consuming batches from an asynchronous Vertebra driver."""

    __slots__ = ("_chunk_size", "_driver", "_iterator", "_params", "_sql")

    def __init__(self, driver: Any, sql: str, params: Any, chunk_size: int) -> None:
        self._driver = driver
        self._sql = sql
        self._params = params
        self._chunk_size = chunk_size
        self._iterator: AsyncIterator[Any] | None = None

    async def start(self) -> None:
        stream_fn = self._driver.stream_arrow_batches
        self._iterator = stream_fn(self._sql, self._params, batch_size=self._chunk_size).__aiter__()

    async def fetch_chunk(self) -> list[dict[str, Any]]:
        if self._iterator is None:
            return []
        try:
            batch = await self._iterator.__anext__()
        except StopAsyncIteration:
            return []
        if hasattr(batch, "to_pylist"):
            return list(batch.to_pylist())
        if isinstance(batch, list):
            return batch
        return list(batch)

    async def close(self, error: bool = False) -> None:
        _ = error
        aclose_fn = getattr(self._iterator, "aclose", None)
        if callable(aclose_fn):
            res = aclose_fn()
            if isinstance(res, Awaitable):
                await res
        self._iterator = None


class _NativeSyncCursorContext(AbstractContextManager[Any]):
    """Context manager opening one native cursor on a driver and closing it on exit."""

    __slots__ = ("_cursor", "_driver")

    def __init__(self, driver: Any) -> None:
        self._driver = driver
        self._cursor: Any = None

    def __enter__(self) -> Any:
        self._cursor = self._driver.cursor()
        return self._cursor

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        cursor = self._cursor
        if cursor is not None:
            self._cursor = None
            cursor.close()


class _NativeAsyncCursorContext:
    """Async context manager opening one native async cursor on a driver and closing it on exit."""

    __slots__ = ("_cursor", "_driver")

    def __init__(self, driver: Any) -> None:
        self._driver = driver
        self._cursor: Any = None

    async def __aenter__(self) -> Any:
        self._cursor = self._driver.cursor()
        return self._cursor

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        cursor = self._cursor
        if cursor is not None:
            self._cursor = None
            await cursor.close()


class BaseSyncDriver(SyncDriverAdapterBase):
    """Base synchronous SQLSpec adapter implementing template-method execution over Vertebra drivers."""

    __slots__ = ("_driver_closed", "_exception_handler", "_shared_pool", "native_driver")

    dialect: Any = "generic"
    _execution_parameter_style: ClassVar[ParameterStyle | None] = None
    _arrow_execution_options: ClassVar[tuple[str, ...]] = (
        "return_format",
        "native_only",
        "batch_size",
        "arrow_schema",
    )

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: dict[str, Any] | None = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize adapter over a native Vertebra driver preserving explicit statement configs."""
        resolved_cfg = statement_config if statement_config is not None else self._default_statement_config()
        super().__init__(connection, resolved_cfg, driver_features, observability)
        self.native_driver: Any = connection
        self._shared_pool: bool = shared_pool
        self._driver_closed: bool = False
        self._exception_handler: _DeferredSyncExceptionHandler = _DeferredSyncExceptionHandler(self._map_exception)
        callables = self._cache_hit_callables()
        if callables is not None:
            self.set_cached_statement_executor(
                BaseSyncDriver._run_cached_statement,
                state=(callables[0], callables[1], self._map_exception),
                owner=self._cache_hit_owner(),
            )

    @staticmethod
    def _merge_statement_config(
        base: StatementConfig,
        override: StatementConfig | None = None,
        **updates: Any,
    ) -> StatementConfig:
        """Return a merged `StatementConfig` via non-mutating `.replace(...)` while respecting caller overrides."""
        if override is not None and not updates:
            return override
        target = override if override is not None else base
        if not updates:
            return target
        return target.replace(**updates)

    @staticmethod
    def _build_statement_config(
        dialect: str,
        execution_style: ParameterStyle | None = None,
        *,
        default_style: ParameterStyle = ParameterStyle.QMARK,
        supported_styles: Collection[ParameterStyle] | None = None,
        supported_execution_styles: Collection[ParameterStyle] | None = None,
        preserve_parameter_format: bool = True,
        enable_caching: bool | None = None,
    ) -> StatementConfig:
        """Construct a default `StatementConfig` configured for the adapter's native bind syntax."""
        all_styles = tuple(ParameterStyle)
        if supported_styles is not None:
            input_styles: Collection[ParameterStyle] = set(supported_styles)
        elif execution_style == ParameterStyle.NAMED_COLON:
            input_styles = {ParameterStyle.QMARK, ParameterStyle.NAMED_COLON}
        elif execution_style is not None:
            input_styles = {default_style, execution_style}
        else:
            input_styles = all_styles

        if supported_execution_styles is not None:
            exec_styles: Collection[ParameterStyle] = set(supported_execution_styles)
        elif execution_style is not None:
            exec_styles = {execution_style}
        else:
            exec_styles = all_styles

        caching = get_cache_config().compiled_cache_enabled if enable_caching is None else enable_caching
        return StatementConfig(
            dialect=dialect,
            enable_caching=caching,
            parameter_config=ParameterStyleConfig(
                default_parameter_style=default_style,
                supported_parameter_styles=set(input_styles),
                default_execution_parameter_style=execution_style,
                supported_execution_parameter_styles=set(exec_styles),
                preserve_parameter_format=preserve_parameter_format,
            ),
        )

    @staticmethod
    def _is_google_api_exception(exc: BaseException) -> bool:
        """Check whether `exc` originates from `google.api_core` or `google.cloud` without importing them."""
        return any(cls.__module__.startswith(("google.api_core", "google.cloud")) for cls in type(exc).__mro__)

    @staticmethod
    def _map_native_database_exception(exc: BaseException) -> Exception | None:
        """Map Vertebra native `DatabaseError` / `GoogleCloudError` hierarchy exceptions to `sqlspec.exceptions.*`."""
        if isinstance(exc, SQLSpecError):
            return None
        if not isinstance(exc, (DatabaseError, GoogleCloudError)) and not BaseSyncDriver._is_google_api_exception(exc):
            return None

        message = str(exc)
        lower = message.lower()
        sqlstate = str(getattr(exc, "sqlstate", "") or "").upper()
        code_attr = getattr(exc, "code", None)
        code_str = str(code_attr if code_attr is not None else "").upper()

        if (
            isinstance(exc, GoogleCloudAuthError)
            or sqlstate in {"42501", "28000", "28P01"}
            or any(
                token in lower
                for token in ("permission denied", "unauthenticated", "forbidden", "access denied", "ora-01031")
            )
        ):
            return PermissionDeniedError(message)

        if isinstance(exc, QueryCancelledError) or any(
            token in lower for token in ("cancelled", "canceled", "query was interrupted", "57014")
        ):
            return OperationCancelledError(message)

        if (
            isinstance(exc, (SpannerAbortedError, SerializationFailure))
            or sqlstate in {"40001", "40P01"}
            or any(token in lower for token in ("deadlock", "serialization", "ora-00060", "ora-08177", "aborted"))
        ):
            if "deadlock" in lower or sqlstate == "40P01" or "ora-00060" in lower or "1213" in lower:
                return DeadlockError(message)
            return SerializationConflictError(message)

        if isinstance(exc, NativeIntegrityError) or sqlstate.startswith("23"):
            if (
                "unique" in lower
                or "duplicate" in lower
                or sqlstate == "23505"
                or "ora-00001" in lower
                or "1062" in lower
            ):
                return UniqueViolationError(message)
            if (
                "foreign key" in lower
                or sqlstate == "23503"
                or "ora-02291" in lower
                or "ora-02292" in lower
                or "1451" in lower
                or "1452" in lower
            ):
                return ForeignKeyViolationError(message)
            if "check constraint" in lower or sqlstate == "23514":
                return CheckViolationError(message)
            if "not null" in lower or "not-null" in lower or sqlstate == "23502":
                return NotNullViolationError(message)
            return IntegrityError(message)

        if isinstance(exc, (ConnectionFailure, PoolExhaustedError)) or sqlstate.startswith("08"):
            if "timeout" in lower or "timed out" in lower or "ora-12170" in lower:
                return ConnectionTimeoutError(message)
            return DatabaseConnectionError(message)

        if isinstance(exc, (NativeDataError, NativeNotFoundError, BigQueryRowError)) or sqlstate.startswith("22"):
            return DataError(message)

        if isinstance(exc, NotSupportedError):
            return DialectNotSupportedError(message)

        if isinstance(exc, NativeOperationalError) or "timeout" in lower or "deadline" in lower:
            if any(token in lower for token in ("timeout", "timed out", "deadline", "1205", "57014")):
                return QueryTimeoutError(message)
            if "deadlock" in lower:
                return DeadlockError(message)
            if any(token in lower for token in ("connection", "refused", "unreachable", "reset by peer")):
                return DatabaseConnectionError(message)
            return OperationalError(message)

        if isinstance(exc, ProgrammingError) or any(
            token in lower for token in ("syntax", "parse error", "no such table", "does not exist", "undefined")
        ):
            return SQLParsingError(message)

        if isinstance(exc, (BigQueryError, SpannerError, GoogleCloudError)) or BaseSyncDriver._is_google_api_exception(
            exc
        ):
            if "ALREADY_EXISTS" in code_str or "already exists" in lower:
                return UniqueViolationError(message)
            if "DEADLINE_EXCEEDED" in code_str or "timeout" in lower:
                return QueryTimeoutError(message)
            if "PERMISSION_DENIED" in code_str or "UNAUTHENTICATED" in code_str:
                return PermissionDeniedError(message)
            if "ABORTED" in code_str:
                return SerializationConflictError(message)
            if "CANCELLED" in code_str:
                return OperationCancelledError(message)
            return OperationalError(message)

        if isinstance(exc, (InterfaceError, InternalError, DatabaseError)):
            return OperationalError(message)

        return OperationalError(message)

    @staticmethod
    def _coerce_arrow_payload(
        arrow_table: Any,
        *,
        return_format: str,
        batch_size: int | None,
        arrow_schema: Any,
    ) -> tuple[Any, int]:
        """Format an Arrow table into the caller's requested `return_format`.

        Returns:
            The formatted payload and the row count of the materialized table, taken before the
            table is wrapped into batches or a reader so the count stays accurate for every format.
        """
        pa = import_optional("pyarrow")
        table = arrow_table
        if hasattr(table, "to_arrow_table"):
            table = table.to_arrow_table()
        elif hasattr(table, "read_all"):
            table = table.read_all()

        if arrow_schema is not None and pa is not None and hasattr(table, "cast"):
            table = table.cast(arrow_schema)

        row_count = BaseSyncDriver._table_row_count(table)
        if return_format == "table":
            return table, row_count
        if pa is None or not hasattr(table, "to_batches"):
            return table, row_count

        batches = table.to_batches(max_chunksize=batch_size) if batch_size is not None else table.to_batches()
        if return_format == "batch":
            first_batch = (
                batches[0]
                if batches
                else pa.RecordBatch.from_pydict({name: [] for name in table.column_names}, schema=table.schema)
            )
            return first_batch, row_count
        if return_format == "batches":
            return list(batches), row_count
        if return_format == "reader":
            return pa.RecordBatchReader.from_batches(table.schema, batches), row_count
        return table, row_count

    @staticmethod
    def _arrow_call_options(arrow_fn: Callable[..., Any], batch_size: int | None) -> dict[str, Any]:
        """Return the keyword options to pass to a connection's native Arrow entry point.

        `batch_size` is forwarded only when the entry point declares it as a named parameter, so
        connections that fold unknown keywords into statement execution never receive it.
        """
        if batch_size is None:
            return {}
        try:
            accepted = inspect.signature(arrow_fn).parameters
        except (TypeError, ValueError):
            return {}
        return {"batch_size": batch_size} if "batch_size" in accepted else {}

    @staticmethod
    def _table_row_count(table: Any) -> int:
        """Extract row count from an Arrow table, batch, or sequence."""
        if hasattr(table, "num_rows"):
            return int(table.num_rows)
        if hasattr(table, "__len__"):
            return len(table)
        return 0

    @property
    def data_dictionary(self) -> Any:
        """Return adapter metadata dictionary or `None` when generic."""
        return None

    def _map_exception(self, exc: BaseException) -> Exception | None:
        """Override in engine drivers to apply engine-specific error code mappings before fallback."""
        _ = exc
        return None

    @staticmethod
    def _single_call_pair(
        target: Any, fetch_name: str, dml_name: str
    ) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Return the two bound single-call methods of `target`, or `None` when either is missing."""
        fetch_rows = getattr(target, fetch_name, None)
        run_dml = getattr(target, dml_name, None)
        if not callable(fetch_rows) or not callable(run_dml):
            return None
        return fetch_rows, run_dml

    @staticmethod
    def _normalize_rowcount(value: Any) -> int:
        """Return a non-negative integer row count, rejecting `bool` and non-integer sentinels."""
        if isinstance(value, bool) or not isinstance(value, int):
            return 0
        return value if value > 0 else 0

    @staticmethod
    def _normalize_last_inserted_id(value: Any) -> int | str | None:
        """Return a normalized `int` or non-empty `str` last inserted identifier, rejecting `bool`."""
        if isinstance(value, bool):
            return None
        if isinstance(value, str):
            return value or None
        if isinstance(value, int):
            return value
        return None

    def _cache_hit_owner(self) -> type[SyncDriverAdapterBase]:
        """Return the driver class whose cache-hit hook identities guard executor registration."""
        return BaseSyncDriver

    def _cache_hit_callables(self) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Return the row fetch and statement run the cache-hit executor calls.

        Returns:
            The native driver's `execute_with_description` and `execute_dml`, or `None` to register no executor.
        """
        return self._single_call_pair(self.native_driver, "execute_with_description", "execute_dml")

    @staticmethod
    def _run_cached_statement(
        connection: Any,
        sql: str,
        params: Any,
        cached: CachedQuery,
        statement_config: StatementConfig,
        state: _CacheHitState,
    ) -> SQLResult:
        """Run a cached statement with one driver call and build its result.

        Args:
            connection: The native driver. Unused; the callables in `state` are bound to it.
            sql: Raw SQL text the caller passed.
            params: Parameters the caller passed, already valid for the compiled SQL.
            cached: Cached compilation of `sql`.
            statement_config: Statement configuration the result uses to rebuild its statement.
            state: Row fetch, statement run, and error mapper chosen at construction.

        Returns:
            The statement result.

        Raises:
            SQLSpecError: Mapped from a native error, with the native error as its cause.
        """
        _ = connection
        compiled_sql = cached.compiled_sql
        try:
            if cached.operation_profile.returns_rows:
                rows, names = state[0](compiled_sql, params or ())
                return SQLResult.create_cached_select(
                    sql,
                    statement_config,
                    cached.processed_state,
                    compiled_sql,
                    params,
                    rows,
                    list(names),
                    len(rows),
                    "tuple",
                    None,
                )
            rowcount, lastrowid = state[1](compiled_sql, params or ())
        except Exception as exc:
            if isinstance(exc, SQLSpecError):
                raise
            mapped = state[2](exc)
            if mapped is None:
                mapped = BaseSyncDriver._map_native_database_exception(exc)
            if mapped is None:
                raise
            raise mapped from exc
        affected_rows = BaseSyncDriver._normalize_rowcount(rowcount)
        operation_type = cached.operation_type
        if operation_type != "INSERT" or affected_rows <= 0:
            return DMLResult(operation_type, affected_rows, None)
        return DMLResult(operation_type, affected_rows, BaseSyncDriver._normalize_last_inserted_id(lastrowid))

    def handle_database_exceptions(self) -> _DeferredSyncExceptionHandler:
        """Return synchronous deferred exception handler compatible with SQLSpec's dispatcher."""
        self._exception_handler.pending_exception = None
        return self._exception_handler

    def with_cursor(self, connection: Any) -> AbstractContextManager[Any]:
        """Return a native cursor context opening one cursor on `connection`."""
        return _NativeSyncCursorContext(connection)

    def _connection_in_transaction(self) -> bool:
        """Report whether the wrapped native driver currently has an active transaction."""
        return bool(getattr(self.connection, "in_transaction", False))

    def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a single compiled statement against the Vertebra native cursor."""
        effective_config = getattr(statement, "statement_config", None) or self.statement_config
        sql, params = self._compiled_sql(statement, effective_config)
        cursor.execute(sql, params or ())
        description = cursor.description
        if description is not None:
            rows = cursor.fetchall()
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=[column[0] for column in description],
                data_row_count=len(rows),
                is_select_result=True,
                row_format="tuple",
                last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
            )
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
        )

    def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a single statement across multiple compiled parameter sets."""
        effective_config = getattr(statement, "statement_config", None) or self.statement_config
        sql, prepared = self._compiled_sql(statement, effective_config)
        if not prepared:
            return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)
        cursor.executemany(sql, prepared)
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            is_many_result=True,
        )

    def dispatch_execute_script(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Split a SQL script via SQLGlot dialect rules and dispatch each statement sequentially."""
        return super().dispatch_execute_script(cursor, statement)

    def dispatch_select_stream(self, statement: SQL, chunk_size: int) -> SyncRowStream[dict[str, Any]] | None:
        """Return a native chunked `SyncRowStream` when the underlying driver provides `stream_arrow_batches`."""
        if not callable(getattr(self.connection, "stream_arrow_batches", None)):
            return None
        effective_config = getattr(statement, "statement_config", None) or self.statement_config
        sql, params = self._compiled_sql(statement, effective_config)
        return SyncRowStream(_VertebraSyncRowSource(self.connection, sql, params or None, chunk_size))

    def execute_many(
        self,
        statement: Any,
        /,
        parameters: Sequence[Any],
        *filters: Any,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> SQLResult:
        """Execute a batched statement preserving filters attached alongside prebuilt `SQL` objects."""
        if isinstance(statement, SQL) and filters:
            config = statement_config or self.statement_config
            base_statement = self.prepare_statement(statement, filters, statement_config=config, kwargs=kwargs)
            filtered_statement = SQL(
                base_statement.raw_expression or base_statement.raw_sql,
                statement_config=config,
            )
            return super().execute_many(
                filtered_statement,
                parameters,
                statement_config=config,
                **kwargs,
            )
        return super().execute_many(
            statement,
            parameters,
            *filters,
            statement_config=statement_config,
            **kwargs,
        )

    def select_to_arrow(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        return_format: Literal["table", "reader", "batch", "batches"] = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any | None = None,
        **kwargs: Any,
    ) -> ArrowResult:
        """Execute a query returning zero-copy `ArrowCursor` / PyArrow structures wrapped in `ArrowResult`."""
        arrow_fn = getattr(self.connection, "select_to_arrow", None)
        if callable(arrow_fn):
            sql_statement = self.prepare_statement(
                statement,
                parameters,
                statement_config=statement_config or self.statement_config,
                kwargs=kwargs,
            )
            if not sql_statement.is_processed:
                sql_statement.compile()
            effective_config = getattr(sql_statement, "statement_config", None) or self.statement_config
            sql, compiled_params = self._compiled_sql(sql_statement, effective_config)
            params = compiled_params or None
            arrow_options = self._arrow_call_options(arrow_fn, batch_size)
            raw = arrow_fn(sql, params, **arrow_options) if params is not None else arrow_fn(sql, **arrow_options)
            arrow_data: Any = None
            try:
                arrow_data, table_rows = self._coerce_arrow_payload(
                    raw,
                    return_format=return_format,
                    batch_size=batch_size,
                    arrow_schema=arrow_schema,
                )
                rows_affected = raw.row_count if isinstance(raw, ArrowCursor) else table_rows
            finally:
                if raw is not arrow_data:
                    release_fn = getattr(raw, "release", None)
                    if callable(release_fn):
                        with contextlib.suppress(Exception):
                            release_fn()
            return create_arrow_result(
                statement=sql_statement,
                data=arrow_data,
                rows_affected=rows_affected,
            )
        if native_only:
            msg = f"Adapter '{type(self).__name__}' does not support native Arrow results"
            raise ImproperConfigurationError(msg)
        return super().select_to_arrow(
            statement,
            *parameters,
            statement_config=statement_config,
            return_format=return_format,
            native_only=False,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
            **kwargs,
        )

    def select_to_storage(
        self,
        statement: SQL | str,
        destination: StorageDestination,
        /,
        *parameters: StatementParameters | StatementFilter,
        statement_config: StatementConfig | None = None,
        partitioner: dict[str, object] | None = None,
        format_hint: StorageFormat | None = None,
        telemetry: StorageTelemetry | None = None,
        **kwargs: Any,
    ) -> StorageBridgeJob:
        """Stream a SELECT query directly into object storage via `_select_for_storage` and `_write_storage_result`."""
        arrow_result = self._select_for_storage(statement, *parameters, statement_config=statement_config, **kwargs)
        sync_pipeline = self._storage_pipeline()
        telemetry_payload = self._write_storage_result(
            arrow_result,
            destination,
            format_hint=format_hint,
            pipeline=sync_pipeline,
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def _storage_pipeline(self) -> SyncStoragePipeline:
        """Build a synchronous storage pipeline backed by `ObjectStoreRegistry`."""
        factory = self.storage_pipeline_factory
        if factory is not None:
            return cast("SyncStoragePipeline", factory())
        pipeline_mod = ensure_module("sqlspec.storage.pipeline", package="sqlspec")
        storage_mod = ensure_module("vertebra.extensions.sqlspec.storage")
        return cast(
            "SyncStoragePipeline",
            pipeline_mod.SyncStoragePipeline(registry=storage_mod.get_object_store_registry()),
        )

    def stream_arrow_batches(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> Iterator[Any]:
        """Yield Arrow record batches or dict chunks from the wrapped synchronous Vertebra driver."""
        sql_statement = self.prepare_statement(
            statement,
            parameters,
            statement_config=statement_config or self.statement_config,
            kwargs=kwargs,
        )
        effective_config = getattr(sql_statement, "statement_config", None) or self.statement_config
        sql, compiled_params = self._compiled_sql(sql_statement, effective_config)
        params = compiled_params or None
        stream_fn = getattr(self.connection, "stream_arrow_batches", None)
        if callable(stream_fn):
            yield from cast("Iterator[Any]", stream_fn(sql, params, batch_size=batch_size))
            return
        arrow_res = self.select_to_arrow(sql_statement, statement_config=sql_statement.statement_config)
        data = arrow_res.data
        if hasattr(data, "to_batches"):
            yield from data.to_batches(max_chunksize=batch_size)
        elif data:
            yield data

    def execute_stack(
        self,
        stack: StatementStack,
        *,
        continue_on_error: bool = False,
    ) -> tuple[StackResult, ...]:
        """Execute a `StatementStack` using native pipelining when eligible, else `SyncDriverAdapterBase` fallback."""
        if not isinstance(stack, StatementStack):
            raise TypeError("execute_stack expects a StatementStack instance")
        if not stack:
            raise ValueError("Cannot execute an empty StatementStack")
        operations = stack.operations
        if (
            isinstance(self.connection, SyncPipelineCapable)
            and not continue_on_error
            and len(operations) > 1
            and all(op.method == "execute" for op in operations)
        ):
            prepared: list[tuple[SQL, str, Any]] = []
            for op in operations:
                op_kwargs = dict(op.keyword_arguments or {})
                stmt_cfg = op_kwargs.pop("statement_config", None)
                prepared_stmt = self.prepare_statement(
                    op.statement,
                    op.arguments,
                    statement_config=stmt_cfg or self.statement_config,
                    kwargs=op_kwargs,
                )
                effective_config = getattr(prepared_stmt, "statement_config", None) or self.statement_config
                sql, compiled_params = self._compiled_sql(prepared_stmt, effective_config)
                prepared.append((prepared_stmt, sql, compiled_params or None))
            exc_handler = self.handle_database_exceptions()
            with exc_handler, self.connection.pipeline() as pipe:
                for prepared_stmt, sql, params in prepared:
                    if prepared_stmt.returns_rows():
                        pipe.select(sql, params)
                    else:
                        pipe.execute(sql, params)
                raw_results = pipe.results()
                return tuple(
                    StackResult.from_sql_result(
                        SQLResult(
                            statement=prepared_stmt,
                            data=result,
                            rows_affected=len(result),
                            operation_type=prepared_stmt.operation_type,
                        )
                    )
                    if isinstance(result, list)
                    else StackResult(rows_affected=int(result))
                    for (prepared_stmt, _, _), result in zip(prepared, raw_results, strict=True)
                )
            self._check_pending_exception(exc_handler)
        return super().execute_stack(stack, continue_on_error=continue_on_error)

    def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Refuse session-level RLS predicates unless implemented by the owning engine adapter."""
        _ = predicate
        msg = f"Tenant session enforcement is unsupported for {self.dialect}"
        raise NotSupportedError(msg)

    def begin(self) -> None:
        """Begin a transaction on the native Vertebra driver."""
        begin_fn = getattr(self.connection, "begin", None)
        if callable(begin_fn):
            begin_fn()

    def commit(self) -> None:
        """Commit the active transaction on the native Vertebra driver."""
        commit_fn = getattr(self.connection, "commit", None)
        if callable(commit_fn):
            commit_fn()

    def rollback(self) -> None:
        """Roll back the active transaction on the native Vertebra driver."""
        rollback_fn = getattr(self.connection, "rollback", None)
        if callable(rollback_fn):
            rollback_fn()

    def create_savepoint(self, name: str) -> None:
        """Create a named savepoint via the native driver or ANSI `SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "create_savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"SAVEPOINT {valid}")

    def release_savepoint(self, name: str) -> None:
        """Release a named savepoint via the native driver or ANSI `RELEASE SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "release_savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"RELEASE SAVEPOINT {valid}")

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a named savepoint via the native driver or ANSI `ROLLBACK TO SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "rollback_to_savepoint", None)
        if callable(fn):
            fn(valid)
            return
        self.connection.execute(f"ROLLBACK TO SAVEPOINT {valid}")

    def close(self) -> None:
        """Release the underlying native driver, respecting shared-pool reference counts."""
        if self._driver_closed:
            return
        self._driver_closed = True
        if self._shared_pool or SyncAdapterConfig._shared_native_refcount(self.connection) > 0:
            SyncAdapterConfig._release_shared_native_driver(self.connection, close_when_unshared=True)
            return
        close_fn = getattr(self.connection, "close", None)
        if callable(close_fn):
            close_fn()

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        """Collect rows and column names from a native cursor for direct cache-hit paths."""
        description = cursor.description
        if description is None:
            return [], [], 0
        return fetched, [column[0] for column in description], len(fetched)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve affected row count from native driver cursor attributes."""
        return BaseSyncDriver._normalize_rowcount(cursor.rowcount)

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build a default `StatementConfig` for this synchronous adapter."""
        return cls._build_statement_config(str(cls.dialect or "generic"), cls._execution_parameter_style)

    @staticmethod
    def _hydrate_rows_schema(rows: list[Any], schema_type: type[Any] | None) -> list[Any]:
        """Optionally convert hydrated dict rows into a target `schema_type`."""
        if not rows or schema_type is None or schema_type is dict:
            return rows
        if isinstance(rows[0], schema_type):
            return rows
        plan = ZeroCopyCodecRegistry.compile(schema_type)
        if isinstance(rows[0], dict):
            cols = tuple(rows[0].keys())
            tuple_rows = [tuple(row.get(col) for col in cols) for row in rows]
            return plan.hydrate_rows(tuple_rows, cols)
        return [msgspec.convert(row, type=schema_type) for row in rows]


class BaseAsyncDriver(AsyncDriverAdapterBase):
    """Base asynchronous SQLSpec adapter implementing template-method execution over Vertebra drivers."""

    __slots__ = ("_driver_closed", "_exception_handler", "_shared_pool", "native_driver")

    dialect: Any = "generic"
    _execution_parameter_style: ClassVar[ParameterStyle | None] = None
    _arrow_execution_options: ClassVar[tuple[str, ...]] = (
        "return_format",
        "native_only",
        "batch_size",
        "arrow_schema",
    )

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: dict[str, Any] | None = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize async adapter over a native Vertebra driver preserving explicit statement configs."""
        resolved_cfg = statement_config if statement_config is not None else self._default_statement_config()
        super().__init__(connection, resolved_cfg, driver_features, observability)
        self.native_driver: Any = connection
        self._shared_pool: bool = shared_pool
        self._driver_closed: bool = False
        self._exception_handler: _DeferredAsyncExceptionHandler = _DeferredAsyncExceptionHandler(self._map_exception)
        callables = self._cache_hit_callables()
        if callables is not None:
            self.set_cached_statement_executor(
                BaseAsyncDriver._run_cached_statement,
                state=(callables[0], callables[1], self._map_exception),
                owner=self._cache_hit_owner(),
            )

    @property
    def data_dictionary(self) -> Any:
        """Return async adapter metadata dictionary or `None` when generic."""
        return None

    def _map_exception(self, exc: BaseException) -> Exception | None:
        """Override in engine drivers to apply engine-specific error code mappings before fallback."""
        _ = exc
        return None

    def _cache_hit_owner(self) -> type[AsyncDriverAdapterBase]:
        """Return the driver class whose cache-hit hook identities guard executor registration."""
        return BaseAsyncDriver

    def _cache_hit_callables(self) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Return the row fetch and statement run the cache-hit executor awaits.

        Returns:
            The native driver's `execute_with_description` and `execute_dml`, or `None` to register no executor.
        """
        return BaseSyncDriver._single_call_pair(self.native_driver, "execute_with_description", "execute_dml")

    @staticmethod
    async def _run_cached_statement(
        connection: Any,
        sql: str,
        params: Any,
        cached: CachedQuery,
        statement_config: StatementConfig,
        state: _CacheHitState,
    ) -> SQLResult:
        """Run a cached statement by awaiting one driver call and build its result.

        Args:
            connection: The native driver. Unused; the callables in `state` are bound to it.
            sql: Raw SQL text the caller passed.
            params: Parameters the caller passed, already valid for the compiled SQL.
            cached: Cached compilation of `sql`.
            statement_config: Statement configuration the result uses to rebuild its statement.
            state: Row fetch, statement run, and error mapper chosen at construction.

        Returns:
            The statement result.

        Raises:
            SQLSpecError: Mapped from a native error, with the native error as its cause.
        """
        _ = connection
        compiled_sql = cached.compiled_sql
        try:
            if cached.operation_profile.returns_rows:
                rows, names = await state[0](compiled_sql, params or ())
                return SQLResult.create_cached_select(
                    sql,
                    statement_config,
                    cached.processed_state,
                    compiled_sql,
                    params,
                    rows,
                    list(names),
                    len(rows),
                    "tuple",
                    None,
                )
            rowcount, lastrowid = await state[1](compiled_sql, params or ())
        except Exception as exc:
            if isinstance(exc, SQLSpecError):
                raise
            mapped = state[2](exc)
            if mapped is None:
                mapped = BaseSyncDriver._map_native_database_exception(exc)
            if mapped is None:
                raise
            raise mapped from exc
        affected_rows = BaseSyncDriver._normalize_rowcount(rowcount)
        operation_type = cached.operation_type
        if operation_type != "INSERT" or affected_rows <= 0:
            return DMLResult(operation_type, affected_rows, None)
        return DMLResult(operation_type, affected_rows, BaseSyncDriver._normalize_last_inserted_id(lastrowid))

    def handle_database_exceptions(self) -> _DeferredAsyncExceptionHandler:
        """Return asynchronous deferred exception handler compatible with SQLSpec's dispatcher."""
        self._exception_handler.pending_exception = None
        return self._exception_handler

    def with_cursor(self, connection: Any) -> AbstractAsyncContextManager[Any]:
        """Return a native async cursor context opening one cursor on `connection`."""
        return _NativeAsyncCursorContext(connection)

    def _connection_in_transaction(self) -> bool:
        """Report whether the wrapped async native driver currently has an active transaction."""
        return bool(getattr(self.connection, "in_transaction", False))

    async def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a single compiled statement asynchronously against the Vertebra native cursor."""
        effective_config = getattr(statement, "statement_config", None) or self.statement_config
        sql, params = self._compiled_sql(statement, effective_config)
        await cursor.execute(sql, params or ())
        description = cursor.description
        if description is not None:
            rows = await cursor.fetchall()
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=[column[0] for column in description],
                data_row_count=len(rows),
                is_select_result=True,
                row_format="tuple",
                last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
            )
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
        )

    async def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a single statement asynchronously across multiple compiled parameter sets."""
        effective_config = getattr(statement, "statement_config", None) or self.statement_config
        sql, prepared = self._compiled_sql(statement, effective_config)
        if not prepared:
            return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)
        await cursor.executemany(sql, prepared)
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            is_many_result=True,
        )

    async def dispatch_execute_script(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Split a SQL script via SQLGlot dialect rules and dispatch each statement sequentially."""
        return await super().dispatch_execute_script(cursor, statement)

    def dispatch_select_stream(self, statement: SQL, chunk_size: int) -> AsyncRowStream[dict[str, Any]] | None:
        """Return a native chunked `AsyncRowStream` when the underlying driver provides `stream_arrow_batches`."""
        if not callable(getattr(self.connection, "stream_arrow_batches", None)):
            return None
        effective_config = getattr(statement, "statement_config", None) or self.statement_config
        sql, params = self._compiled_sql(statement, effective_config)
        return AsyncRowStream(_VertebraAsyncRowSource(self.connection, sql, params or None, chunk_size))

    async def execute_many(
        self,
        statement: Any,
        /,
        parameters: Sequence[Any],
        *filters: Any,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> SQLResult:
        """Execute a batched async statement preserving filters attached alongside prebuilt `SQL` objects."""
        if isinstance(statement, SQL) and filters:
            config = statement_config or self.statement_config
            base_statement = self.prepare_statement(statement, filters, statement_config=config, kwargs=kwargs)
            filtered_statement = SQL(
                base_statement.raw_expression or base_statement.raw_sql,
                statement_config=config,
            )
            return await super().execute_many(
                filtered_statement,
                parameters,
                statement_config=config,
                **kwargs,
            )
        return await super().execute_many(
            statement,
            parameters,
            *filters,
            statement_config=statement_config,
            **kwargs,
        )

    async def select_to_arrow(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        return_format: Literal["table", "reader", "batch", "batches"] = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any | None = None,
        **kwargs: Any,
    ) -> ArrowResult:
        """Execute an async query returning zero-copy `ArrowCursor` / PyArrow structures wrapped in `ArrowResult`."""
        arrow_fn = getattr(self.connection, "select_to_arrow", None)
        if callable(arrow_fn):
            sql_statement = self.prepare_statement(
                statement,
                parameters,
                statement_config=statement_config or self.statement_config,
                kwargs=kwargs,
            )
            if not sql_statement.is_processed:
                sql_statement.compile()
            effective_config = getattr(sql_statement, "statement_config", None) or self.statement_config
            sql, compiled_params = self._compiled_sql(sql_statement, effective_config)
            params = compiled_params or None
            arrow_options = BaseSyncDriver._arrow_call_options(arrow_fn, batch_size)
            raw = await cast(
                "Awaitable[Any]",
                arrow_fn(sql, params, **arrow_options) if params is not None else arrow_fn(sql, **arrow_options),
            )
            arrow_data: Any = None
            try:
                arrow_data, table_rows = BaseSyncDriver._coerce_arrow_payload(
                    raw,
                    return_format=return_format,
                    batch_size=batch_size,
                    arrow_schema=arrow_schema,
                )
                rows_affected = raw.row_count if isinstance(raw, ArrowCursor) else table_rows
            finally:
                if raw is not arrow_data:
                    release_fn = getattr(raw, "release", None)
                    if callable(release_fn):
                        with contextlib.suppress(Exception):
                            release_fn()
            return create_arrow_result(
                statement=sql_statement,
                data=arrow_data,
                rows_affected=rows_affected,
            )
        if native_only:
            msg = f"Adapter '{type(self).__name__}' does not support native Arrow results"
            raise ImproperConfigurationError(msg)
        return await super().select_to_arrow(
            statement,
            *parameters,
            statement_config=statement_config,
            return_format=return_format,
            native_only=False,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
            **kwargs,
        )

    async def select_to_storage(
        self,
        statement: SQL | str,
        destination: StorageDestination,
        /,
        *parameters: StatementParameters | StatementFilter,
        statement_config: StatementConfig | None = None,
        partitioner: dict[str, object] | None = None,
        format_hint: StorageFormat | None = None,
        telemetry: StorageTelemetry | None = None,
        **kwargs: Any,
    ) -> StorageBridgeJob:
        """Stream a SELECT query asynchronously into object storage via `_select_for_storage` and `_write_storage_result`."""
        arrow_result = await self._select_for_storage(
            statement, *parameters, statement_config=statement_config, **kwargs
        )
        async_pipeline = self._storage_pipeline()
        telemetry_payload = await self._write_storage_result(
            arrow_result,
            destination,
            format_hint=format_hint,
            pipeline=async_pipeline,
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def _storage_pipeline(self) -> AsyncStoragePipeline:
        """Build an asynchronous storage pipeline backed by `ObjectStoreRegistry`."""
        factory = self.storage_pipeline_factory
        if factory is not None:
            return cast("AsyncStoragePipeline", factory())
        pipeline_mod = ensure_module("sqlspec.storage.pipeline", package="sqlspec")
        storage_mod = ensure_module("vertebra.extensions.sqlspec.storage")
        return cast(
            "AsyncStoragePipeline",
            pipeline_mod.AsyncStoragePipeline(registry=storage_mod.get_object_store_registry()),
        )

    async def stream_arrow_batches(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> AsyncIterator[Any]:
        """Yield Arrow record batches or dict chunks from the wrapped async Vertebra driver."""
        sql_statement = self.prepare_statement(
            statement,
            parameters,
            statement_config=statement_config or self.statement_config,
            kwargs=kwargs,
        )
        effective_config = getattr(sql_statement, "statement_config", None) or self.statement_config
        sql, compiled_params = self._compiled_sql(sql_statement, effective_config)
        params = compiled_params or None
        stream_fn = getattr(self.connection, "stream_arrow_batches", None)
        if callable(stream_fn):
            async for batch in cast("AsyncIterator[Any]", stream_fn(sql, params, batch_size=batch_size)):
                yield batch
            return
        arrow_res = await self.select_to_arrow(sql_statement, statement_config=sql_statement.statement_config)
        data = arrow_res.data
        if hasattr(data, "to_batches"):
            for batch in data.to_batches(max_chunksize=batch_size):
                yield batch
        elif data:
            yield data

    async def execute_stack(
        self,
        stack: StatementStack,
        *,
        continue_on_error: bool = False,
    ) -> tuple[StackResult, ...]:
        """Execute an async `StatementStack` using native pipelining when eligible, else `AsyncDriverAdapterBase` fallback."""
        if not isinstance(stack, StatementStack):
            raise TypeError("execute_stack expects a StatementStack instance")
        if not stack:
            raise ValueError("Cannot execute an empty StatementStack")
        operations = stack.operations
        if (
            isinstance(self.connection, AsyncPipelineCapable)
            and not continue_on_error
            and len(operations) > 1
            and all(op.method == "execute" for op in operations)
        ):
            prepared: list[tuple[SQL, str, Any]] = []
            for op in operations:
                op_kwargs = dict(op.keyword_arguments or {})
                stmt_cfg = op_kwargs.pop("statement_config", None)
                prepared_stmt = self.prepare_statement(
                    op.statement,
                    op.arguments,
                    statement_config=stmt_cfg or self.statement_config,
                    kwargs=op_kwargs,
                )
                effective_config = getattr(prepared_stmt, "statement_config", None) or self.statement_config
                sql, compiled_params = self._compiled_sql(prepared_stmt, effective_config)
                prepared.append((prepared_stmt, sql, compiled_params or None))
            exc_handler = self.handle_database_exceptions()
            async with exc_handler, self.connection.pipeline() as pipe:
                for prepared_stmt, sql, params in prepared:
                    if prepared_stmt.returns_rows():
                        pipe.select(sql, params)
                    else:
                        pipe.execute(sql, params)
                raw_results = await pipe.results()
                return tuple(
                    StackResult.from_sql_result(
                        SQLResult(
                            statement=prepared_stmt,
                            data=result,
                            rows_affected=len(result),
                            operation_type=prepared_stmt.operation_type,
                        )
                    )
                    if isinstance(result, list)
                    else StackResult(rows_affected=int(result))
                    for (prepared_stmt, _, _), result in zip(prepared, raw_results, strict=True)
                )
            self._check_pending_exception(exc_handler)
        return await super().execute_stack(stack, continue_on_error=continue_on_error)

    async def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Refuse session-level RLS predicates unless implemented by the owning engine adapter."""
        _ = predicate
        msg = f"Tenant session enforcement is unsupported for {self.dialect}"
        raise NotSupportedError(msg)

    async def begin(self) -> None:
        """Begin a transaction on the native async Vertebra driver."""
        begin_fn = getattr(self.connection, "begin", None)
        if callable(begin_fn):
            await cast("Awaitable[Any]", begin_fn())

    async def commit(self) -> None:
        """Commit the active transaction on the native async Vertebra driver."""
        commit_fn = getattr(self.connection, "commit", None)
        if callable(commit_fn):
            await cast("Awaitable[Any]", commit_fn())

    async def rollback(self) -> None:
        """Roll back the active transaction on the native async Vertebra driver."""
        rollback_fn = getattr(self.connection, "rollback", None)
        if callable(rollback_fn):
            await cast("Awaitable[Any]", rollback_fn())

    async def create_savepoint(self, name: str) -> None:
        """Create a named savepoint via the async native driver or ANSI `SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "create_savepoint", None)
        if callable(fn):
            await cast("Awaitable[Any]", fn(valid))
            return
        await self.connection.execute(f"SAVEPOINT {valid}")

    async def release_savepoint(self, name: str) -> None:
        """Release a named savepoint via the async native driver or ANSI `RELEASE SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "release_savepoint", None)
        if callable(fn):
            await cast("Awaitable[Any]", fn(valid))
            return
        await self.connection.execute(f"RELEASE SAVEPOINT {valid}")

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a named savepoint via the async native driver or ANSI `ROLLBACK TO SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        fn = getattr(self.connection, "rollback_to_savepoint", None)
        if callable(fn):
            await cast("Awaitable[Any]", fn(valid))
            return
        await self.connection.execute(f"ROLLBACK TO SAVEPOINT {valid}")

    async def close(self) -> None:
        """Release the underlying async native driver, respecting shared-pool reference counts."""
        if self._driver_closed:
            return
        self._driver_closed = True
        if self._shared_pool or AsyncAdapterConfig._shared_native_refcount(self.connection) > 0:
            await AsyncAdapterConfig._release_shared_native_driver_async(self.connection, close_when_unshared=True)
            return
        close_fn = getattr(self.connection, "close", None)
        if callable(close_fn):
            res = close_fn()
            if isinstance(res, Awaitable):
                await res

    def collect_rows(self, cursor: Any, fetched: list[Any]) -> tuple[list[Any], list[str], int]:
        """Collect rows and column names from a native cursor for direct cache-hit paths."""
        description = cursor.description
        if description is None:
            return [], [], 0
        return fetched, [column[0] for column in description], len(fetched)

    def resolve_rowcount(self, cursor: Any) -> int:
        """Resolve affected row count from native driver cursor attributes."""
        return BaseSyncDriver._normalize_rowcount(cursor.rowcount)

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build a default `StatementConfig` for this asynchronous adapter."""
        return BaseSyncDriver._build_statement_config(str(cls.dialect or "generic"), cls._execution_parameter_style)

    @staticmethod
    def _hydrate_rows_schema(rows: list[Any], schema_type: type[Any] | None) -> list[Any]:
        """Optionally convert hydrated dict rows into a target `schema_type`."""
        return BaseSyncDriver._hydrate_rows_schema(rows, schema_type)


_MISSING: Any = object()


def _record_exit_exception(primary: BaseException | None, secondary: BaseException, label: str) -> BaseException:
    """Promote `secondary` or chain it onto `primary` via `add_note`."""
    if primary is None:
        return secondary
    primary.add_note(f"{label}: {secondary!r}")
    return primary


def _is_unopened_native_driver(conn: Any, *, check_closed: bool = False) -> bool:
    """Return whether `conn` is an unopened (or optionally closed) lazy native driver."""
    return getattr(conn, "_client", _MISSING) is None or (check_closed and bool(getattr(conn, "closed", False)))


def _rollback_connection_sync(
    conn: Any,
    *,
    rollback_sql: str = "ROLLBACK",
    check_closed: bool = False,
) -> None:
    """Roll back any active synchronous transaction on `conn`."""
    in_tx = getattr(conn, "in_transaction", False)
    if callable(in_tx):
        in_tx = in_tx()
    if not in_tx:
        return
    rollback_fn = getattr(conn, "rollback", None)
    if callable(rollback_fn):
        rollback_fn()
        return
    execute_fn = getattr(conn, "execute", None)
    if callable(execute_fn) and not _is_unopened_native_driver(conn, check_closed=check_closed):
        execute_fn(rollback_sql)


def _reset_connection_sync(
    conn: Any,
    statement: str,
    *,
    check_closed: bool = False,
) -> None:
    """Reset session state synchronously via driver reset hook or `statement`."""
    reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
    if callable(reset_fn):
        reset_fn()
        return
    execute_fn = getattr(conn, "execute", None)
    if callable(execute_fn) and not _is_unopened_native_driver(conn, check_closed=check_closed):
        execute_fn(statement)


async def _rollback_connection_async(
    conn: Any,
    *,
    rollback_sql: str = "ROLLBACK",
    check_closed: bool = False,
) -> None:
    """Roll back any active asynchronous transaction on `conn` under cancellation shielding."""
    in_tx = getattr(conn, "in_transaction", False)
    if callable(in_tx):
        in_tx = in_tx()
    if not in_tx:
        return
    rollback_fn = getattr(conn, "rollback", None)
    if callable(rollback_fn):
        with CancelScope(shield=True):
            res = rollback_fn()
            if inspect.isawaitable(res):
                await res
        return
    execute_fn = getattr(conn, "execute", None)
    if callable(execute_fn) and not _is_unopened_native_driver(conn, check_closed=check_closed):
        with CancelScope(shield=True):
            res = execute_fn(rollback_sql)
            if inspect.isawaitable(res):
                await res


async def _reset_connection_async(
    conn: Any,
    statement: str,
    *,
    check_closed: bool = False,
) -> None:
    """Reset session state asynchronously via driver reset hook or `statement` under cancellation shielding."""
    reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
    if callable(reset_fn):
        with CancelScope(shield=True):
            res = reset_fn()
            if inspect.isawaitable(res):
                await res
        return
    execute_fn = getattr(conn, "execute", None)
    if callable(execute_fn) and not _is_unopened_native_driver(conn, check_closed=check_closed):
        with CancelScope(shield=True):
            res = execute_fn(statement)
            if inspect.isawaitable(res):
                await res


class _AdapterSyncConnectionContext[ConnectionT]:
    """Default synchronous connection context manager for `SyncAdapterConfig`."""

    __slots__ = (
        "_acquired_pool",
        "_args",
        "_config",
        "_conn_ctx",
        "_connection",
        "_created_unshared",
        "_kwargs",
        "_tenant_lease",
    )

    _engine_label: ClassVar[str] = "Adapter"
    _strict_cleanup: ClassVar[bool] = False
    _run_on_connection_create: ClassVar[bool] = True

    def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
        """Store configuration and forwarded connection arguments."""
        self._config = config
        self._args = args
        self._kwargs = kwargs
        self._acquired_pool: Any = None
        self._conn_ctx: Any = None
        self._connection: Any = None
        self._created_unshared: bool = False
        self._tenant_lease: Any = None

    def _unwrap_connection(self, raw_conn: Any) -> Any:
        """Adapt or unwrap the acquired connection before running hooks."""
        return raw_conn

    def _on_first_acquire(self, conn: Any) -> None:
        """Run one-time per-connection setup before `on_connection_create`."""
        _ = conn

    def _on_acquire(self, conn: Any) -> Any:
        """Run per-acquisition and one-time connection initialization hooks."""
        if not self._run_on_connection_create:
            return conn
        initialized: InitializedConnections | None = getattr(self._config, "_initialized_conns", None)
        if initialized is None or conn not in initialized:
            self._on_first_acquire(conn)
            hook = self._config.driver_features.get("on_connection_create")
            if callable(hook):
                replacement = hook(conn)
                if replacement is not None:
                    conn = replacement
            if initialized is not None:
                initialized.add(conn)
        return conn

    def _needs_cleanup(self, exc_type: type[BaseException] | None, reset_on_release: bool) -> bool:
        """Return whether release rollback/reset cleanup should execute."""
        return exc_type is not None or reset_on_release

    def _should_reset(self, reset_on_release: bool) -> bool:
        """Return whether session reset should execute during release cleanup."""
        return reset_on_release

    def _rollback_conn(self, conn: Any) -> None:
        """Roll back any open transaction on `conn`."""
        in_tx = getattr(conn, "in_transaction", False)
        if callable(in_tx):
            in_tx = in_tx()
        if not in_tx:
            return
        rollback_fn = getattr(conn, "rollback", None)
        if callable(rollback_fn):
            rollback_fn()

    def _reset_conn(self, conn: Any) -> None:
        """Reset session state on `conn` prior to returning it to the pool."""
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if callable(reset_fn):
            reset_fn()

    def _cleanup_enter_failure(self, exc: BaseException) -> None:
        """Release any partially acquired connection when `__enter__` fails."""
        conn = self._connection
        created_unshared = self._created_unshared
        try:
            self.__exit__(type(exc), exc, exc.__traceback__)
        except BaseException as cleanup_exc:
            if cleanup_exc is not exc:
                exc.add_note(f"{self._engine_label} connection enter cleanup failed: {cleanup_exc!r}")
        if created_unshared and conn is not None:
            close_fn = getattr(conn, "close", None)
            if callable(close_fn):
                with contextlib.suppress(Exception):
                    close_fn()
            if self._config.connection_instance is conn:
                self._config.connection_instance = None

    def __enter__(self) -> ConnectionT:
        """Acquire a native connection or tenant lease and run initialization hooks."""
        lease = self._config._create_tenant_lease()
        if lease is not None:
            self._tenant_lease = lease
            try:
                raw_conn = lease.acquire()
            except BaseException:
                self._tenant_lease = None
                raise
        else:
            had_instance = self._config.connection_instance is not None
            pool = self._config.provide_pool()
            get_conn = getattr(pool, "get_connection", None)
            lease_fn = getattr(pool, "lease", None)
            acquire_fn = getattr(pool, "acquire", None)
            release_fn = getattr(pool, "release", None)
            if callable(get_conn):
                conn_ctx: Any = get_conn()
                raw_conn = conn_ctx.__enter__()
                self._conn_ctx = conn_ctx
            elif callable(lease_fn):
                conn_ctx = lease_fn()
                raw_conn = conn_ctx.__enter__()
                self._conn_ctx = conn_ctx
            elif callable(acquire_fn) and callable(release_fn):
                self._acquired_pool = pool
                raw_conn = acquire_fn()
            else:
                raw_conn = pool
                self._created_unshared = not had_instance and not self._config.share_pool
        self._connection = self._unwrap_connection(raw_conn)
        try:
            self._connection = self._on_acquire(self._connection)
            return cast("ConnectionT", self._connection)
        except BaseException as exc:
            if self._strict_cleanup:
                self._cleanup_enter_failure(exc)
            else:
                self.__exit__(type(exc), exc, exc.__traceback__)
            raise

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        """Roll back open transactions, optionally reset session state, and release the lease."""
        conn = self._connection
        reset_on_release = bool(self._config.driver_features.get("reset_session_on_release"))
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            if conn is not None and self._needs_cleanup(exc_type, reset_on_release):
                if self._strict_cleanup:
                    try:
                        self._rollback_conn(conn)
                    except BaseException as rb_exc:
                        primary_exc = _record_exit_exception(
                            primary_exc, rb_exc, f"{self._engine_label} connection rollback failed"
                        )
                    if self._should_reset(reset_on_release):
                        try:
                            self._reset_conn(conn)
                        except BaseException as reset_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, reset_exc, f"{self._engine_label} session reset failed"
                            )
                else:
                    with contextlib.suppress(Exception):
                        self._rollback_conn(conn)
                    if self._should_reset(reset_on_release):
                        with contextlib.suppress(Exception):
                            self._reset_conn(conn)
            rel_type = type(primary_exc) if primary_exc is not None else exc_type
            rel_val = primary_exc if primary_exc is not None else exc_val
            rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
            if self._tenant_lease is not None:
                if self._strict_cleanup:
                    try:
                        self._tenant_lease.release(exc_type=rel_type, exc_val=rel_val, exc_tb=rel_tb)
                    except BaseException as rel_exc:
                        primary_exc = _record_exit_exception(
                            primary_exc, rel_exc, f"{self._engine_label} tenant lease release failed"
                        )
                else:
                    self._tenant_lease.release(exc_type=rel_type, exc_val=rel_val, exc_tb=rel_tb)
            elif self._conn_ctx is not None:
                if self._strict_cleanup:
                    try:
                        suppressed = cast("bool | None", self._conn_ctx.__exit__(rel_type, rel_val, rel_tb))
                    except BaseException as ctx_exc:
                        primary_exc = _record_exit_exception(
                            primary_exc, ctx_exc, f"{self._engine_label} connection release failed"
                        )
                else:
                    suppressed = cast("bool | None", self._conn_ctx.__exit__(rel_type, rel_val, rel_tb))
            elif self._acquired_pool is not None and conn is not None:
                self._acquired_pool.release(conn)
        finally:
            self._acquired_pool = None
            self._connection = None
            self._conn_ctx = None
            self._created_unshared = False
            self._tenant_lease = None
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed


class _AdapterSyncSessionContext[DriverT]:
    """Default synchronous session context manager creating a fresh driver per session entry."""

    __slots__ = ("_args", "_config", "_conn_ctx", "_connection", "_driver", "_kwargs", "_statement_config")

    _connection_context_type: ClassVar[type[_AdapterSyncConnectionContext[Any]]] = _AdapterSyncConnectionContext
    _engine_label: ClassVar[str] = "Adapter"
    _strict_cleanup: ClassVar[bool] = False

    def __init__(
        self,
        config: Any,
        *args: Any,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> None:
        """Store configuration, optional statement override, and forwarded session arguments."""
        self._config = config
        self._args = args
        self._statement_config = statement_config
        self._kwargs = kwargs
        self._conn_ctx: _AdapterSyncConnectionContext[Any] | None = None
        self._connection: Any = None
        self._driver: Any = None

    def _driver_in_transaction(self, driver: Any) -> bool:
        """Return whether `driver` currently holds an uncommitted transaction."""
        in_tx_fn = getattr(driver, "_connection_in_transaction", None)
        return bool(in_tx_fn()) if callable(in_tx_fn) else bool(getattr(driver, "in_transaction", False))

    def _needs_tx_rollback(
        self,
        exc_type: type[BaseException] | None,
        primary_exc: BaseException | None,
        pooled_state: bool,
        reset_on_release: bool,
    ) -> bool:
        """Return whether uncommitted driver transactions should roll back on session exit."""
        return exc_type is not None or primary_exc is not None or pooled_state or reset_on_release

    def __enter__(self) -> DriverT:
        """Acquire a leased connection and instantiate a fresh prepared driver."""
        conn_ctx = self._connection_context_type(self._config, *self._args, **self._kwargs)
        self._connection = conn_ctx.__enter__()
        self._conn_ctx = conn_ctx
        try:
            stmt_cfg = self._statement_config if self._statement_config is not None else self._config.statement_config
            driver = self._config.driver_type(
                self._connection,
                statement_config=stmt_cfg,
                driver_features=dict(self._config.driver_features),
                shared_pool=self._config._pool_is_shared,
            )
            self._driver = driver
            self._driver = self._config._prepare_driver(driver)
            return cast("DriverT", self._driver)
        except BaseException as exc:
            if self._strict_cleanup:
                try:
                    self.__exit__(type(exc), exc, exc.__traceback__)
                except BaseException as cleanup_exc:
                    if cleanup_exc is not exc:
                        exc.add_note(f"{self._engine_label} session enter cleanup failed: {cleanup_exc!r}")
            else:
                self.__exit__(type(exc), exc, exc.__traceback__)
            raise

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        """Close open streams, roll back uncommitted work, release lease, and mark driver closed."""
        driver = self._driver
        conn_ctx = self._conn_ctx
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            if driver is not None:
                close_streams_fn = getattr(driver, "_close_open_streams", None)
                if callable(close_streams_fn):
                    if self._strict_cleanup:
                        try:
                            close_streams_fn(error=exc_type is not None)
                        except BaseException as close_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, close_exc, f"{self._engine_label} stream close failed"
                            )
                    else:
                        close_streams_fn(error=exc_type is not None)
        except BaseException as close_exc:
            if exc_type is None:
                exc_type, exc_val, exc_tb = type(close_exc), close_exc, close_exc.__traceback__
                primary_exc = close_exc
            raise
        finally:
            try:
                reset_on_release = bool(self._config.driver_features.get("reset_session_on_release"))
                pooled_state = bool(
                    self._config.share_pool
                    or (
                        conn_ctx is not None
                        and (
                            conn_ctx._tenant_lease is not None
                            or conn_ctx._conn_ctx is not None
                            or conn_ctx._acquired_pool is not None
                        )
                    )
                )
                if (
                    driver is not None
                    and self._needs_tx_rollback(exc_type, primary_exc, pooled_state, reset_on_release)
                    and self._driver_in_transaction(driver)
                ):
                    if self._strict_cleanup:
                        try:
                            driver.rollback()
                        except BaseException as rb_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, rb_exc, f"{self._engine_label} session rollback failed"
                            )
                    else:
                        with contextlib.suppress(Exception):
                            driver.rollback()
                if conn_ctx is not None:
                    rel_type = type(primary_exc) if primary_exc is not None else exc_type
                    rel_val = primary_exc if primary_exc is not None else exc_val
                    rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
                    if self._strict_cleanup:
                        try:
                            suppressed = conn_ctx.__exit__(rel_type, rel_val, rel_tb)
                        except BaseException as rel_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, rel_exc, f"{self._engine_label} connection context exit failed"
                            )
                    else:
                        suppressed = conn_ctx.__exit__(rel_type, rel_val, rel_tb)
            finally:
                self._connection = None
                self._conn_ctx = None
                self._driver = None
                if driver is not None:
                    mark_closed_fn = getattr(driver, "_mark_closed", None)
                    if callable(mark_closed_fn):
                        mark_closed_fn()
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed


class _AdapterAsyncConnectionContext[ConnectionT]:
    """Default asynchronous connection context manager for `AsyncAdapterConfig`."""

    __slots__ = (
        "_acquired_pool",
        "_args",
        "_config",
        "_conn_ctx",
        "_connection",
        "_created_unshared",
        "_kwargs",
        "_tenant_lease",
    )

    _engine_label: ClassVar[str] = "Adapter"
    _strict_cleanup: ClassVar[bool] = False
    _run_on_connection_create: ClassVar[bool] = True

    def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
        """Store configuration and forwarded connection arguments."""
        self._config = config
        self._args = args
        self._kwargs = kwargs
        self._acquired_pool: Any = None
        self._conn_ctx: Any = None
        self._connection: Any = None
        self._created_unshared: bool = False
        self._tenant_lease: Any = None

    def _unwrap_connection(self, raw_conn: Any) -> Any:
        """Adapt or unwrap the acquired connection before running hooks."""
        return raw_conn

    async def _on_first_acquire(self, conn: Any) -> None:
        """Run one-time per-connection setup before `on_connection_create`."""
        _ = conn

    async def _on_acquire(self, conn: Any) -> Any:
        """Run per-acquisition and one-time connection initialization hooks."""
        if not self._run_on_connection_create:
            return conn
        initialized: InitializedConnections | None = getattr(self._config, "_initialized_conns", None)
        if initialized is None or conn not in initialized:
            await self._on_first_acquire(conn)
            hook = self._config.driver_features.get("on_connection_create")
            if callable(hook):
                hook_res: Any = hook(conn)
                if inspect.isawaitable(hook_res):
                    hook_res = await hook_res
                if hook_res is not None:
                    conn = hook_res
            if initialized is not None:
                initialized.add(conn)
        return conn

    def _needs_cleanup(self, exc_type: type[BaseException] | None, reset_on_release: bool) -> bool:
        """Return whether release rollback/reset cleanup should execute."""
        return exc_type is not None or reset_on_release

    def _should_reset(self, reset_on_release: bool) -> bool:
        """Return whether session reset should execute during release cleanup."""
        return reset_on_release

    async def _rollback_conn(self, conn: Any) -> None:
        """Roll back any open transaction on `conn` under cancellation shielding."""
        in_tx = getattr(conn, "in_transaction", False)
        if callable(in_tx):
            in_tx = in_tx()
        if not in_tx:
            return
        rollback_fn = getattr(conn, "rollback", None)
        if callable(rollback_fn):
            with CancelScope(shield=True):
                res = rollback_fn()
                if inspect.isawaitable(res):
                    await res

    async def _reset_conn(self, conn: Any) -> None:
        """Reset session state on `conn` under cancellation shielding."""
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if callable(reset_fn):
            with CancelScope(shield=True):
                res = reset_fn()
                if inspect.isawaitable(res):
                    await res

    async def _cleanup_aenter_failure(self, exc: BaseException) -> None:
        """Release any partially acquired connection when `__aenter__` fails."""
        conn = self._connection
        created_unshared = self._created_unshared
        try:
            await self.__aexit__(type(exc), exc, exc.__traceback__)
        except BaseException as cleanup_exc:
            if cleanup_exc is not exc:
                exc.add_note(f"{self._engine_label} async connection enter cleanup failed: {cleanup_exc!r}")
        if created_unshared and conn is not None:
            close_fn = getattr(conn, "close", None)
            if callable(close_fn):
                with CancelScope(shield=True), contextlib.suppress(Exception):
                    res = close_fn()
                    if inspect.isawaitable(res):
                        await res
            if self._config.connection_instance is conn:
                self._config.connection_instance = None

    async def __aenter__(self) -> ConnectionT:
        """Asynchronously acquire a native connection or tenant lease and run initialization hooks."""
        lease = self._config._create_tenant_lease()
        if lease is not None:
            self._tenant_lease = lease
            try:
                raw_conn = await lease.acquire()
            except BaseException:
                self._tenant_lease = None
                raise
        else:
            had_instance = self._config.connection_instance is not None
            pool = await self._config.provide_pool()
            get_conn = getattr(pool, "get_connection", None)
            lease_fn = getattr(pool, "lease", None)
            acquire_fn = getattr(pool, "acquire", None)
            release_fn = getattr(pool, "release", None)
            if callable(get_conn):
                conn_ctx: Any = get_conn()
                raw_conn = await conn_ctx.__aenter__()
                self._conn_ctx = conn_ctx
            elif callable(lease_fn):
                conn_ctx = lease_fn()
                raw_conn = await conn_ctx.__aenter__()
                self._conn_ctx = conn_ctx
            elif callable(acquire_fn) and callable(release_fn):
                self._acquired_pool = pool
                conn_res = acquire_fn()
                raw_conn = await conn_res if inspect.isawaitable(conn_res) else conn_res
            else:
                raw_conn = pool
                self._created_unshared = not had_instance and not self._config.share_pool
        self._connection = self._unwrap_connection(raw_conn)
        try:
            self._connection = await self._on_acquire(self._connection)
            return cast("ConnectionT", self._connection)
        except BaseException as exc:
            if self._strict_cleanup:
                await self._cleanup_aenter_failure(exc)
            else:
                await self.__aexit__(type(exc), exc, exc.__traceback__)
            raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        """Roll back open transactions, optionally reset session state, and release the lease."""
        conn = self._connection
        reset_on_release = bool(self._config.driver_features.get("reset_session_on_release"))
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            if conn is not None and self._needs_cleanup(exc_type, reset_on_release):
                if self._strict_cleanup:
                    try:
                        await self._rollback_conn(conn)
                    except BaseException as rb_exc:
                        primary_exc = _record_exit_exception(
                            primary_exc, rb_exc, f"{self._engine_label} async connection rollback failed"
                        )
                    if self._should_reset(reset_on_release):
                        try:
                            await self._reset_conn(conn)
                        except BaseException as reset_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, reset_exc, f"{self._engine_label} async session reset failed"
                            )
                else:
                    with contextlib.suppress(Exception):
                        await self._rollback_conn(conn)
                    if self._should_reset(reset_on_release):
                        with contextlib.suppress(Exception):
                            await self._reset_conn(conn)
            rel_type = type(primary_exc) if primary_exc is not None else exc_type
            rel_val = primary_exc if primary_exc is not None else exc_val
            rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
            if self._tenant_lease is not None:
                if self._strict_cleanup:
                    try:
                        with CancelScope(shield=True):
                            await self._tenant_lease.release(exc_type=rel_type, exc_val=rel_val, exc_tb=rel_tb)
                    except BaseException as rel_exc:
                        primary_exc = _record_exit_exception(
                            primary_exc, rel_exc, f"{self._engine_label} async tenant lease release failed"
                        )
                else:
                    await self._tenant_lease.release(exc_type=rel_type, exc_val=rel_val, exc_tb=rel_tb)
            elif self._conn_ctx is not None:
                if self._strict_cleanup:
                    try:
                        with CancelScope(shield=True):
                            suppressed = cast("bool | None", await self._conn_ctx.__aexit__(rel_type, rel_val, rel_tb))
                    except BaseException as ctx_exc:
                        primary_exc = _record_exit_exception(
                            primary_exc, ctx_exc, f"{self._engine_label} async connection release failed"
                        )
                else:
                    suppressed = cast("bool | None", await self._conn_ctx.__aexit__(rel_type, rel_val, rel_tb))
            elif self._acquired_pool is not None and conn is not None:
                rel_res = self._acquired_pool.release(conn)
                if inspect.isawaitable(rel_res):
                    await rel_res
        finally:
            self._acquired_pool = None
            self._connection = None
            self._conn_ctx = None
            self._created_unshared = False
            self._tenant_lease = None
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed


class _AdapterAsyncSessionContext[DriverT]:
    """Default asynchronous session context manager creating a fresh driver per session entry."""

    __slots__ = ("_args", "_config", "_conn_ctx", "_connection", "_driver", "_kwargs", "_statement_config")

    _connection_context_type: ClassVar[type[_AdapterAsyncConnectionContext[Any]]] = _AdapterAsyncConnectionContext
    _engine_label: ClassVar[str] = "Adapter"
    _strict_cleanup: ClassVar[bool] = False

    def __init__(
        self,
        config: Any,
        *args: Any,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> None:
        """Store configuration, optional statement override, and forwarded session arguments."""
        self._config = config
        self._args = args
        self._statement_config = statement_config
        self._kwargs = kwargs
        self._conn_ctx: _AdapterAsyncConnectionContext[Any] | None = None
        self._connection: Any = None
        self._driver: Any = None

    def _driver_in_transaction(self, driver: Any) -> bool:
        """Return whether `driver` currently holds an uncommitted transaction."""
        in_tx_fn = getattr(driver, "_connection_in_transaction", None)
        return bool(in_tx_fn()) if callable(in_tx_fn) else bool(getattr(driver, "in_transaction", False))

    def _needs_tx_rollback(
        self,
        exc_type: type[BaseException] | None,
        primary_exc: BaseException | None,
        pooled_state: bool,
        reset_on_release: bool,
    ) -> bool:
        """Return whether uncommitted driver transactions should roll back on session exit."""
        return exc_type is not None or primary_exc is not None or pooled_state or reset_on_release

    async def __aenter__(self) -> DriverT:
        """Asynchronously acquire a leased connection and instantiate a fresh prepared driver."""
        conn_ctx = self._connection_context_type(self._config, *self._args, **self._kwargs)
        self._connection = await conn_ctx.__aenter__()
        self._conn_ctx = conn_ctx
        try:
            stmt_cfg = self._statement_config if self._statement_config is not None else self._config.statement_config
            driver = self._config.driver_type(
                self._connection,
                statement_config=stmt_cfg,
                driver_features=dict(self._config.driver_features),
                shared_pool=self._config._pool_is_shared,
            )
            self._driver = driver
            self._driver = self._config._prepare_driver(driver)
            return cast("DriverT", self._driver)
        except BaseException as exc:
            if self._strict_cleanup:
                try:
                    await self.__aexit__(type(exc), exc, exc.__traceback__)
                except BaseException as cleanup_exc:
                    if cleanup_exc is not exc:
                        exc.add_note(f"{self._engine_label} async session enter cleanup failed: {cleanup_exc!r}")
            else:
                await self.__aexit__(type(exc), exc, exc.__traceback__)
            raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        """Close open streams, roll back uncommitted work, release lease, and mark driver closed."""
        driver = self._driver
        conn_ctx = self._conn_ctx
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            if driver is not None:
                close_streams_fn = getattr(driver, "_close_open_streams", None)
                if callable(close_streams_fn):
                    if self._strict_cleanup:
                        try:
                            res = close_streams_fn(error=exc_type is not None)
                            if inspect.isawaitable(res):
                                await res
                        except BaseException as close_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, close_exc, f"{self._engine_label} async stream close failed"
                            )
                    else:
                        res = close_streams_fn(error=exc_type is not None)
                        if inspect.isawaitable(res):
                            await res
        except BaseException as close_exc:
            if exc_type is None:
                exc_type, exc_val, exc_tb = type(close_exc), close_exc, close_exc.__traceback__
                primary_exc = close_exc
            raise
        finally:
            try:
                reset_on_release = bool(self._config.driver_features.get("reset_session_on_release"))
                pooled_state = bool(
                    self._config.share_pool
                    or (
                        conn_ctx is not None
                        and (
                            conn_ctx._tenant_lease is not None
                            or conn_ctx._conn_ctx is not None
                            or conn_ctx._acquired_pool is not None
                        )
                    )
                )
                if (
                    driver is not None
                    and self._needs_tx_rollback(exc_type, primary_exc, pooled_state, reset_on_release)
                    and self._driver_in_transaction(driver)
                ):
                    if self._strict_cleanup:
                        try:
                            with CancelScope(shield=True):
                                res = driver.rollback()
                                if inspect.isawaitable(res):
                                    await res
                        except BaseException as rb_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, rb_exc, f"{self._engine_label} async session rollback failed"
                            )
                    else:
                        with CancelScope(shield=True), contextlib.suppress(Exception):
                            res = driver.rollback()
                            if inspect.isawaitable(res):
                                await res
                if conn_ctx is not None:
                    rel_type = type(primary_exc) if primary_exc is not None else exc_type
                    rel_val = primary_exc if primary_exc is not None else exc_val
                    rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
                    if self._strict_cleanup:
                        try:
                            suppressed = await conn_ctx.__aexit__(rel_type, rel_val, rel_tb)
                        except BaseException as rel_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, rel_exc, f"{self._engine_label} async connection context exit failed"
                            )
                    else:
                        suppressed = await conn_ctx.__aexit__(rel_type, rel_val, rel_tb)
            finally:
                self._connection = None
                self._conn_ctx = None
                self._driver = None
                if driver is not None:
                    mark_closed_fn = getattr(driver, "_mark_closed", None)
                    if callable(mark_closed_fn):
                        mark_closed_fn()
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed


class _AdapterLifecycleMixin:
    """Shared internal config resolution, pool derivation, and refcounted shared-pool lifecycle helpers."""

    __slots__ = ()

    _SHARED_POOL_LOCK: ClassVar[threading.Lock] = threading.Lock()
    _SHARED_POOL_REFS: ClassVar[dict[int, tuple[Any, int]]] = {}
    _PENDING_FINALIZER_CLOSES: ClassVar[set[asyncio.Task[None]]] = set()
    _ADAPTER_META_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "bind_key",
            "broker",
            "share_pool",
            "arrow_threshold_rows",
            "statement_config",
            "migration_config",
            "driver_features",
            "driver_features_overrides",
            "extension_config",
            "observability_config",
            "connection_config",
            "connection_config_overrides",
            "connection_instance",
            "replicas",
            "is_replica",
        }
    )
    _DERIVE_META_KEYS: ClassVar[frozenset[str]] = _ADAPTER_META_KEYS | frozenset({"reset_session_on_release"})
    _URL_ALIAS_KEYS: ClassVar[tuple[str, ...]] = ("url", "dsn", "conninfo", "connection_string")
    _RETRY_FEATURE_KEYS: ClassVar[tuple[str, ...]] = (
        "connector_retry_count",
        "connector_retry_delay",
        "connector_retry_max_delay",
    )

    if TYPE_CHECKING:
        connection_type: ClassVar[type[Any]]
        _config_cls: ClassVar[type[Any]]
        driver_type: ClassVar[type[Any]]
        _connection_context_class: ClassVar[type[Any]]
        _session_context_class: ClassVar[type[Any]]
        connection_config: dict[str, Any]
        driver_features: dict[str, Any]

    def _on_pool_close(self) -> None:
        """Clear adapter-specific per-pool tracking state before releasing or closing the pool."""
        initialized = getattr(self, "_initialized_conns", None)
        if initialized is not None:
            initialized.clear()

    def _update_signature_namespace(
        self,
        namespace: dict[str, Any],
        engine_types: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Register shared engine types and mode-specific driver/context classes into `namespace`."""
        namespace.update(engine_types)
        for cls_attr in (
            self._config_cls,
            self.connection_type,
            self.driver_type,
            self._connection_context_class,
            self._session_context_class,
        ):
            namespace[cls_attr.__name__] = cls_attr
        return namespace

    @staticmethod
    def _resolve_adapter_broker(config: Any, *, broker: Any, share_pool: bool) -> Any:
        """Resolve the effective pool broker from explicit argument, config, or default registry."""
        config_broker = getattr(config, "broker", None) if config is not None else None
        if broker is not None:
            return broker
        if config_broker is not None:
            return config_broker
        if share_pool:
            return DatabaseRegistry.default_broker()
        return None

    @staticmethod
    def _resolve_share_pool(share_pool: bool | None, raw_conn: Mapping[str, Any]) -> bool:
        """Normalize `share_pool` from explicit argument, connection mapping, or default `True`."""
        if share_pool is not None:
            return bool(share_pool)
        if "share_pool" in raw_conn:
            return bool(raw_conn["share_pool"])
        return True

    @classmethod
    def _resolve_engine_config[ConfigT](
        cls,
        config: ConfigT | None,
        *,
        build_fn: Callable[..., ConfigT],
        share_pool: bool,
        broker: Any,
        connection_config: Mapping[str, Any] | None,
        driver_features: Mapping[str, Any] | None,
        kwargs: Mapping[str, Any],
    ) -> tuple[ConfigT, Any]:
        """Resolve an explicit engine config or build one via `build_fn` with resolved broker."""
        resolved_broker = cls._resolve_adapter_broker(config, broker=broker, share_pool=share_pool)
        if config is not None:
            return config, resolved_broker
        built = build_fn(
            connection_config=connection_config,
            driver_features=driver_features,
            broker=resolved_broker,
            overrides=kwargs,
        )
        return built, resolved_broker

    @classmethod
    def _resolve_retry_engine_config[ConfigT](
        cls,
        config: ConfigT | None,
        *,
        config_cls: type[ConfigT],
        default_dsn: str,
        build_fn: Callable[..., ConfigT],
        share_pool: bool,
        broker: Any,
        connection_config: Mapping[str, Any] | None,
        driver_features: Mapping[str, Any] | None,
        kwargs: Mapping[str, Any],
        retry_features_override_connection: bool = False,
    ) -> tuple[ConfigT, Any]:
        """Resolve an engine config, rebuilding when connection overrides or connector retry features apply."""
        resolved_broker = cls._resolve_adapter_broker(config, broker=broker, share_pool=share_pool)
        if config is not None:
            has_retry_features = isinstance(driver_features, Mapping) and any(
                key in driver_features for key in cls._RETRY_FEATURE_KEYS
            )
            if not connection_config and not kwargs and not has_retry_features:
                return config, resolved_broker
            struct_fields: tuple[str, ...] = getattr(config_cls, "__struct_fields__", ())
            seed_conn: dict[str, Any] = {f: getattr(config, f) for f in struct_fields if f != "dsn"}
            config_dsn = getattr(config, "dsn", None)
            if config_dsn != default_dsn:
                seed_conn["url"] = config_dsn
            if retry_features_override_connection:
                if isinstance(connection_config, Mapping):
                    seed_conn.update(connection_config)
                if isinstance(driver_features, Mapping):
                    for retry_key in cls._RETRY_FEATURE_KEYS:
                        if retry_key in driver_features:
                            seed_conn[retry_key] = driver_features[retry_key]
            else:
                if has_retry_features and isinstance(driver_features, Mapping):
                    for retry_key in cls._RETRY_FEATURE_KEYS:
                        if retry_key in driver_features:
                            seed_conn[retry_key] = driver_features[retry_key]
                if isinstance(connection_config, Mapping):
                    seed_conn.update(connection_config)
            rebuilt = build_fn(
                connection_config=seed_conn,
                driver_features=driver_features,
                broker=resolved_broker,
                overrides=kwargs,
            )
            return rebuilt, resolved_broker
        built = build_fn(
            connection_config=connection_config,
            driver_features=driver_features,
            broker=resolved_broker,
            overrides=kwargs,
        )
        return built, resolved_broker

    @classmethod
    def _build_mapping_replica_overrides(cls, spec_input: Mapping[str, Any]) -> dict[str, Any]:
        """Split a flat replica override mapping into metadata keys and `connection_config_overrides`."""
        data = dict(spec_input)
        if "connection_config_overrides" in data or "driver_features_overrides" in data:
            return data
        meta: dict[str, Any] = {}
        conn_overrides: dict[str, Any] = {}
        for key, value in data.items():
            if key in cls._DERIVE_META_KEYS:
                meta[key] = value
            else:
                conn_overrides[key] = value
        if conn_overrides:
            meta["connection_config_overrides"] = conn_overrides
        return meta

    def _build_endpoint_replica_overrides(
        self,
        spec_input: str | bool | Mapping[str, Any],
        parse_endpoint: Callable[[str], dict[str, Any]],
    ) -> dict[str, Any]:
        """Build replica `derive_pool` overrides from explicit string endpoints or override mappings."""
        if isinstance(spec_input, bool):
            msg = f"{type(self).__name__} requires explicit replica endpoints or overrides"
            raise VertebraImproperConfigurationError(msg)
        if isinstance(spec_input, str):
            return parse_endpoint(spec_input)
        return self._build_mapping_replica_overrides(spec_input)

    @staticmethod
    def _merge_derived_features(adapter: Any, overrides: Mapping[str, Any]) -> dict[str, Any]:
        """Merge base `driver_features`, user connection hook, feature overrides, and reset flag."""
        merged_features = dict(overrides.get("driver_features", adapter.driver_features))
        merged_features.pop("_statement_cache_holder", None)
        user_hook = getattr(adapter, "_user_connection_hook", None)
        if user_hook is not None and "on_connection_create" not in merged_features:
            merged_features["on_connection_create"] = user_hook
        feature_overrides = overrides.get("driver_features_overrides")
        if isinstance(feature_overrides, Mapping):
            merged_features.update(feature_overrides)
        if "reset_session_on_release" in overrides and overrides["reset_session_on_release"] is not None:
            merged_features["reset_session_on_release"] = bool(overrides["reset_session_on_release"])
        return merged_features

    @classmethod
    def _reconcile_derived_retry_keys(
        cls,
        adapter: Any,
        merged_conn: dict[str, Any],
        *,
        explicit_conn: Mapping[str, Any],
        merged_features: Mapping[str, Any],
        feature_overrides: Any,
    ) -> None:
        """Preserve connector retry overrides and inherit parent retry settings when unspecified."""
        if isinstance(feature_overrides, Mapping):
            for retry_key in cls._RETRY_FEATURE_KEYS:
                if retry_key in feature_overrides and retry_key not in explicit_conn:
                    merged_conn.pop(retry_key, None)
        for retry_key in cls._RETRY_FEATURE_KEYS:
            if retry_key not in explicit_conn and retry_key not in merged_features and retry_key not in merged_conn:
                merged_conn[retry_key] = getattr(adapter.driver_config, retry_key)

    @staticmethod
    def _clone_derived_adapter(
        adapter: Any,
        overrides: Mapping[str, Any],
        *,
        connection_config: dict[str, Any],
        driver_features: dict[str, Any],
        is_replica: bool | None = None,
    ) -> Any:
        """Instantiate a derived copy of `adapter` preserving metadata fields unless overridden."""
        return type(adapter)(
            None,
            bind_key=str(overrides.get("bind_key", adapter.bind_key)),
            broker=overrides.get("broker", adapter.broker),
            share_pool=bool(overrides.get("share_pool", adapter.share_pool)),
            arrow_threshold_rows=int(overrides.get("arrow_threshold_rows", adapter.arrow_threshold_rows)),
            statement_config=overrides.get("statement_config", adapter.statement_config),
            connection_config=connection_config,
            migration_config=(
                dict(overrides["migration_config"])
                if isinstance(overrides.get("migration_config"), Mapping)
                else dict(adapter.migration_config)
                if isinstance(adapter.migration_config, Mapping)
                else adapter.migration_config
            ),
            driver_features=driver_features,
            extension_config=dict(overrides.get("extension_config", adapter.extension_config)),
            observability_config=overrides.get("observability_config", adapter.observability_config),
            replicas=None,
            is_replica=bool(overrides.get("is_replica", False)) if is_replica is None else is_replica,
        )

    @classmethod
    def _retain_shared_native_driver(cls, native_driver: Any) -> int:
        """Increment and return the active reference count for a shared native driver."""
        if native_driver is None:
            return 0
        key = id(native_driver)
        with cls._SHARED_POOL_LOCK:
            entry = cls._SHARED_POOL_REFS.get(key)
            next_count = (entry[1] if entry is not None else 0) + 1
            cls._SHARED_POOL_REFS[key] = (native_driver, next_count)
            return next_count

    @classmethod
    def _shared_native_refcount(cls, native_driver: Any) -> int:
        """Return the active shared-pool reference count for `native_driver`."""
        if native_driver is None:
            return 0
        with cls._SHARED_POOL_LOCK:
            entry = cls._SHARED_POOL_REFS.get(id(native_driver))
            return entry[1] if entry is not None else 0

    @classmethod
    def _decrement_shared_native_refcount(cls, native_driver: Any) -> bool:
        """Decrement a shared driver's reference count and report whether its underlying pool should close."""
        if native_driver is None:
            return False
        key = id(native_driver)
        with cls._SHARED_POOL_LOCK:
            entry = cls._SHARED_POOL_REFS.get(key)
            if entry is None:
                return True
            next_count = entry[1] - 1
            if next_count > 0:
                cls._SHARED_POOL_REFS[key] = (native_driver, next_count)
                return False
            cls._SHARED_POOL_REFS.pop(key, None)
            return True

    @staticmethod
    def _evict_closed_from_default_registry(native_driver: Any) -> None:
        """Remove a closed shared driver entry from the default `DatabaseRegistry` caches."""
        reg = DatabaseRegistry.default()
        with reg._lock:
            for cache in (reg._shared_sync_drivers, reg._shared_async_drivers):
                stale_keys = [cache_key for cache_key, cached in cache.items() if cached is native_driver]
                for cache_key in stale_keys:
                    cache.pop(cache_key, None)

    @classmethod
    def _acquire_shared_native_driver(
        cls,
        driver_config: Any,
        driver_cls: type[Any],
        *,
        share_pool: bool,
        broker: Any,
        is_async: bool,
    ) -> tuple[Any, bool]:
        """Acquire a shared native driver from `DatabaseRegistry` or build an owned instance."""
        if share_pool and broker is DatabaseRegistry.default_broker():
            reg = DatabaseRegistry.default()
            native = reg.get_shared_driver(driver_config) if is_async else reg.get_shared_sync_driver(driver_config)
            cls._retain_shared_native_driver(native)
            return native, True
        return driver_cls(driver_config, broker=broker), False

    @classmethod
    def _release_shared_native_driver(cls, native_driver: Any, *, close_when_unshared: bool = True) -> bool:
        """Release one reference to a synchronous native driver, closing it when the last reference exits."""
        should_close = cls._decrement_shared_native_refcount(native_driver)
        if not should_close or not close_when_unshared or native_driver is None:
            return False
        close_fn = getattr(native_driver, "close", None)
        if callable(close_fn):
            close_fn()
        cls._evict_closed_from_default_registry(native_driver)
        return True

    @classmethod
    async def _release_shared_native_driver_async(cls, native_driver: Any, *, close_when_unshared: bool = True) -> bool:
        """Release one reference to an asynchronous native driver, closing it when the last reference exits."""
        should_close = cls._decrement_shared_native_refcount(native_driver)
        if not should_close or not close_when_unshared or native_driver is None:
            return False
        close_fn = getattr(native_driver, "close", None)
        if callable(close_fn):
            result = close_fn()
            if isinstance(result, Awaitable):
                await result
        cls._evict_closed_from_default_registry(native_driver)
        return True

    @staticmethod
    def _build_standalone_driver_config(driver_config: Any) -> Any:
        """Return `driver_config` with any shared `broker` cleared for standalone connection creation."""
        if (
            isinstance(driver_config, msgspec.Struct)
            and "broker" in driver_config.__struct_fields__
            and getattr(driver_config, "broker", None) is not None
        ):
            return msgspec.structs.replace(driver_config, broker=None)
        return driver_config

    @staticmethod
    async def _await_and_suppress(awaitable: Awaitable[Any]) -> None:
        """Await a deferred cleanup coroutine while suppressing teardown errors."""
        with contextlib.suppress(Exception):
            await awaitable

    @classmethod
    def _finalize_shared_sync_driver(cls, native_driver: Any) -> None:
        """GC finalizer decrementing a shared sync driver's refcount and closing it when unreferenced."""
        with contextlib.suppress(Exception):
            cls._release_shared_native_driver(native_driver, close_when_unshared=True)

    @classmethod
    def _finalize_shared_async_driver(cls, native_driver: Any) -> None:
        """GC finalizer decrementing a shared async driver's refcount and closing it when unreferenced.

        The finalizer never starts an event loop. On a thread with a running loop the close is
        scheduled there and kept alive until it completes. Otherwise the driver is evicted from the
        registry and its native connections are released when the last reference to it drops.
        """
        with contextlib.suppress(Exception):
            should_close = cls._decrement_shared_native_refcount(native_driver)
            if not should_close or native_driver is None:
                return
            cls._evict_closed_from_default_registry(native_driver)
            close_fn = getattr(native_driver, "close", None)
            if not callable(close_fn):
                return
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return
            if loop.is_closed():
                return
            result = close_fn()
            if isinstance(result, Awaitable):
                task = loop.create_task(cls._await_and_suppress(result))
                cls._PENDING_FINALIZER_CLOSES.add(task)
                task.add_done_callback(cls._PENDING_FINALIZER_CLOSES.discard)

    @classmethod
    def _resolve_adapter_driver_config(
        cls,
        adapter: Any,
        config: Any,
        connection_config: Mapping[str, Any] | None,
        kwargs: Mapping[str, Any],
        *,
        broker: Any,
    ) -> Any:
        """Resolve `driver_config` invoking subclass `build_connection_config` when defined."""
        if config is not None and not isinstance(config, (str, Mapping)):
            return config

        merged_kwargs: dict[str, Any] = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        if isinstance(config, Mapping):
            merged_kwargs.update(config)
        merged_kwargs.update(kwargs)

        build_fn = getattr(adapter, "build_connection_config", None)
        config_cls = getattr(adapter, "_config_cls", None)
        struct_fields = set(getattr(config_cls, "__struct_fields__", ())) if config_cls is not None else set()

        if callable(build_fn):
            raw_url: str | None = config if isinstance(config, str) and config.strip() else None
            if raw_url is None:
                for source in (kwargs, connection_config or {}):
                    if isinstance(source, Mapping):
                        for alias in cls._URL_ALIAS_KEYS:
                            candidate = source.get(alias)
                            if isinstance(candidate, str) and candidate.strip():
                                raw_url = candidate
                                break
                    if raw_url is not None:
                        break

            if raw_url is not None:
                extra_fields = {k: v for k, v in merged_kwargs.items() if k not in cls._URL_ALIAS_KEYS}
                base_cfg = build_fn(raw_url, None, {})
                if broker is not None and "broker" not in extra_fields and hasattr(base_cfg, "broker"):
                    extra_fields["broker"] = broker
                if extra_fields:
                    if isinstance(base_cfg, msgspec.Struct):
                        return msgspec.structs.replace(base_cfg, **extra_fields)
                    return build_fn(raw_url, None, extra_fields)
                return base_cfg

            if (
                broker is not None
                and "broker" not in merged_kwargs
                and (not struct_fields or "broker" in struct_fields)
            ):
                merged_kwargs["broker"] = broker
            return build_fn(None, None, merged_kwargs)

        if isinstance(config, str) and config.strip():
            merged_kwargs.setdefault("dsn" if "dsn" in struct_fields else "url", config)

        if struct_fields and "url" in merged_kwargs and "url" not in struct_fields:
            url_val = merged_kwargs.pop("url")
            if isinstance(url_val, str) and url_val.strip():
                from_url_fn = getattr(config_cls, "from_url", None)
                if callable(from_url_fn) and "dsn" not in merged_kwargs:
                    base_from_url = from_url_fn(url_val)
                    if broker is not None and "broker" not in merged_kwargs and "broker" in struct_fields:
                        merged_kwargs["broker"] = broker
                    if merged_kwargs and isinstance(base_from_url, msgspec.Struct):
                        return msgspec.structs.replace(base_from_url, **merged_kwargs)
                    return base_from_url
                if "dsn" in struct_fields and "dsn" not in merged_kwargs:
                    merged_kwargs["dsn"] = url_val

        if broker is not None and "broker" not in merged_kwargs and (not struct_fields or "broker" in struct_fields):
            merged_kwargs["broker"] = broker
        if config_cls is None:
            msg = f"{type(adapter).__name__} must define _config_cls or build_connection_config"
            raise TypeError(msg)
        return config_cls(**merged_kwargs)

    @classmethod
    def _derive_adapter_pool(cls, adapter: Any, overrides: Mapping[str, Any]) -> Any:
        """Clone `SyncAdapterConfig` or `AsyncAdapterConfig` with non-mutating field overrides."""
        merged_features = dict(overrides.get("driver_features", adapter.driver_features))
        merged_features.pop("_statement_cache_holder", None)
        feature_overrides = overrides.get("driver_features_overrides")
        if isinstance(feature_overrides, Mapping):
            merged_features.update(feature_overrides)

        adapter_kwargs: dict[str, Any] = {
            "bind_key": str(overrides.get("bind_key", adapter.bind_key)),
            "broker": overrides.get("broker", adapter.broker),
            "share_pool": bool(overrides.get("share_pool", adapter.share_pool)),
            "arrow_threshold_rows": int(overrides.get("arrow_threshold_rows", adapter.arrow_threshold_rows)),
            "statement_config": overrides.get("statement_config", adapter.statement_config),
            "migration_config": (
                dict(overrides["migration_config"])
                if isinstance(overrides.get("migration_config"), Mapping)
                else dict(adapter.migration_config)
                if isinstance(adapter.migration_config, Mapping)
                else adapter.migration_config
            ),
            "driver_features": merged_features,
            "extension_config": dict(overrides.get("extension_config", adapter.extension_config)),
            "observability_config": overrides.get("observability_config", adapter.observability_config),
        }

        init_params = inspect.signature(type(adapter).__init__).parameters
        if "is_replica" in init_params:
            adapter_kwargs["is_replica"] = bool(overrides.get("is_replica", False))
        if "replicas" in init_params:
            adapter_kwargs["replicas"] = None

        override_conn = overrides.get("connection_config")
        cfg_overrides: dict[str, Any] = dict(override_conn) if isinstance(override_conn, Mapping) else {}
        conn_overrides = overrides.get("connection_config_overrides")
        if isinstance(conn_overrides, Mapping):
            cfg_overrides.update(conn_overrides)
        cfg_overrides.update({k: v for k, v in overrides.items() if k not in cls._ADAPTER_META_KEYS})

        has_url_override = any(alias in cfg_overrides for alias in cls._URL_ALIAS_KEYS)
        if not has_url_override and isinstance(adapter.driver_config, msgspec.Struct):
            struct_fields = set(adapter.driver_config.__struct_fields__)
            struct_updates = {k: v for k, v in cfg_overrides.items() if k in struct_fields}
            extra_kwargs = {k: v for k, v in cfg_overrides.items() if k not in struct_fields}
            if "broker" in overrides and "broker" in struct_fields:
                struct_updates["broker"] = overrides["broker"]
            derived_cfg = (
                msgspec.structs.replace(adapter.driver_config, **struct_updates)
                if struct_updates
                else adapter.driver_config
            )
            merged_conn = dict(adapter.connection_config)
            merged_conn.update(cfg_overrides)
            return type(adapter)(
                derived_cfg,
                connection_config=merged_conn,
                **adapter_kwargs,
                **extra_kwargs,
            )

        merged_connection = dict(adapter.connection_config)
        if has_url_override:
            for alias in cls._URL_ALIAS_KEYS:
                merged_connection.pop(alias, None)
        elif not any(alias in merged_connection for alias in cls._URL_ALIAS_KEYS):
            struct_fields = set(getattr(adapter.driver_config, "__struct_fields__", ()))
            if "dsn" in struct_fields and getattr(adapter.driver_config, "dsn", None):
                merged_connection["dsn"] = adapter.driver_config.dsn
            elif "url" in struct_fields and getattr(adapter.driver_config, "url", None):
                merged_connection["url"] = adapter.driver_config.url
        merged_connection.update(cfg_overrides)
        return type(adapter)(
            **adapter_kwargs,
            **{k: v for k, v in merged_connection.items() if k not in cls._ADAPTER_META_KEYS},
        )


class SyncAdapterConfig[ConfigT, ConnectionT, PoolT, DriverT: SyncDriverAdapterBase](
    SyncDatabaseConfig[ConnectionT, PoolT, DriverT],
    _AdapterLifecycleMixin,
):
    """Synchronous SQLSpec database configuration backed by a Vertebra native driver."""

    __slots__ = (
        "__weakref__",
        "_pool_finalizer",
        "_pool_is_shared",
        "arrow_threshold_rows",
        "broker",
        "driver_config",
        "share_pool",
    )

    adapter_name: ClassVar[str | None] = None
    dialect: ClassVar[str] = "generic"
    is_async: ClassVar[bool] = False
    connection_type: ClassVar[type[Any]]
    _config_cls: ClassVar[type[Any]]
    _driver_cls: ClassVar[type[Any]]
    driver_type: ClassVar[type[Any]]
    _connection_context_class: ClassVar[type[Any]] = _AdapterSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = _AdapterSyncSessionContext

    def __init__(
        self,
        config: ConfigT | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool = True,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        **kwargs: Any,
    ) -> None:
        """Initialize synchronous adapter configuration without mutating caller-supplied configs."""
        self.share_pool: bool = bool(share_pool)
        self.broker = self._resolve_adapter_broker(config, broker=broker, share_pool=self.share_pool)
        self.arrow_threshold_rows = arrow_threshold_rows
        self._pool_is_shared: bool = False
        self._pool_finalizer: weakref.finalize[Any, Any] | None = None

        self.driver_config: ConfigT = cast(
            "ConfigT",
            self._resolve_adapter_driver_config(
                self,
                config,
                connection_config,
                kwargs,
                broker=self.broker,
            ),
        )
        resolved_stmt_config = (
            statement_config if statement_config is not None else self.driver_type._default_statement_config()
        )
        super().__init__(
            bind_key=bind_key,
            connection_config=dict(connection_config) if isinstance(connection_config, Mapping) else {},
            connection_instance=connection_instance,
            migration_config=cast("Any", migration_config),
            statement_config=resolved_stmt_config,
            driver_features=driver_features,
            extension_config=cast("Any", extension_config),
            observability_config=observability_config,
            replicas=replicas,
            is_replica=is_replica,
        )

    def _build_adapter_driver(self, native: Any, *, shared_pool: bool) -> DriverT:
        """Instantiate `driver_type` wrapping `native`."""
        return cast(
            "DriverT",
            self.driver_type(
                native,
                statement_config=self.statement_config,
                driver_features=dict(self.driver_features),
                shared_pool=shared_pool,
            ),
        )

    def create_driver(self) -> DriverT:
        """Construct a fresh synchronous adapter driver over the active pool."""
        native = self.provide_pool()
        return self._prepare_driver(self._build_adapter_driver(native, shared_pool=self._pool_is_shared))

    def create_connection(self) -> Any:
        """Construct and return a fresh standalone native synchronous Vertebra driver."""
        standalone_cfg = self._build_standalone_driver_config(self.driver_config)
        return self._driver_cls(standalone_cfg, broker=None)

    def _provide_session_impl(
        self,
        *args: Any,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> Any:
        """Build the synchronous session context manager forwarding `*args` and `**kwargs`."""
        factory_cls = getattr(self, "_session_factory_class", None)
        if factory_cls is not None:
            handler = factory_cls(self)
            return self._session_context_class(
                *args,
                acquire_connection=handler.acquire_connection,
                release_connection=handler.release_connection,
                statement_config=statement_config or self.statement_config,
                driver_features=self.driver_features,
                prepare_driver=self._prepare_driver,
                **kwargs,
            )
        if statement_config is not None:
            kwargs["statement_config"] = statement_config
        return self._session_context_class(self, *args, **kwargs)

    def _provide_connection_impl(self, *args: Any, **kwargs: Any) -> Any:
        """Build the synchronous connection context manager forwarding `*args` and `**kwargs`."""
        return self._connection_context_class(self, *args, **kwargs)

    def provide_session(
        self,
        *args: Any,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | Any | None = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> AbstractContextManager[DriverT]:
        """Yield a fresh synchronous SQLSpec adapter session, forwarding arguments to `_session_context_class`."""
        if bypass_tenant or tenant is not None:
            return super().provide_session(
                *args,
                statement_config=statement_config,
                tenant=tenant,
                bypass_tenant=bypass_tenant,
                **kwargs,
            )
        return cast(
            "AbstractContextManager[DriverT]",
            self._provide_session_impl(*args, statement_config=statement_config, **kwargs),
        )

    def provide_connection(self, *args: Any, **kwargs: Any) -> AbstractContextManager[ConnectionT]:
        """Yield a synchronous connection context, forwarding arguments to `_connection_context_class`."""
        return cast("AbstractContextManager[ConnectionT]", self._provide_connection_impl(*args, **kwargs))

    def _allow_replica_fallback(self, _error: Exception) -> bool:
        """Return whether a failed reader checkout may fall back to this primary."""
        return super()._allow_replica_fallback(_error)

    def provide_replica_session(
        self,
        *args: Any,
        replica_group: str | None = None,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | Any | None = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> AbstractContextManager[DriverT]:
        """Provide a synchronous replica session with primary fallback support."""
        return super().provide_replica_session(
            *args,
            replica_group=replica_group,
            statement_config=statement_config,
            tenant=tenant,
            bypass_tenant=bypass_tenant,
            **kwargs,
        )

    def provide_routing_session(
        self,
        *args: Any,
        replica_group: str | None = None,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | Any | None = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> SyncRoutingSession[DriverT]:
        """Construct a lazy synchronous session routing reads to replicas and writes to primary."""
        return super().provide_routing_session(
            *args,
            replica_group=replica_group,
            statement_config=statement_config,
            tenant=tenant,
            bypass_tenant=bypass_tenant,
            **kwargs,
        )

    def provide_replica_connection(
        self,
        *args: Any,
        replica_group: str | None = None,
        **kwargs: Any,
    ) -> AbstractContextManager[Any]:
        """Provide a synchronous replica connection with primary fallback support."""
        return super().provide_replica_connection(*args, replica_group=replica_group, **kwargs)

    def _create_pool(self) -> Any:
        """Acquire or instantiate the synchronous native pool."""
        stale_fin = self._pool_finalizer
        self._pool_finalizer = None
        if stale_fin is not None:
            stale_fin.detach()
        native, is_shared = self._acquire_shared_native_driver(
            self.driver_config,
            self._driver_cls,
            share_pool=self.share_pool,
            broker=self.broker,
            is_async=False,
        )
        self._pool_is_shared = is_shared
        if is_shared:
            self._pool_finalizer = weakref.finalize(self, _AdapterLifecycleMixin._finalize_shared_sync_driver, native)
        return native

    def _close_pool(self) -> None:
        """Release the synchronous pool reference and close owned or unreferenced native drivers."""
        self._on_pool_close()
        fin = self._pool_finalizer
        self._pool_finalizer = None
        if fin is not None:
            fin.detach()
        native = self.connection_instance
        is_shared = self._pool_is_shared
        self.connection_instance = None
        self._pool_is_shared = False
        if native is None:
            return
        if is_shared or self._shared_native_refcount(native) > 0:
            self._release_shared_native_driver(native, close_when_unshared=True)
            return
        close_fn = getattr(native, "close", None)
        if callable(close_fn):
            close_fn()

    def close(self) -> None:
        """Close the primary pool and every configured replica pool."""
        self.close_pool()

    def derive_pool(self, **overrides: Any) -> Self:
        """Clone this synchronous adapter config with non-mutating field overrides."""
        return cast("Self", self._derive_adapter_pool(self, overrides))


class AsyncAdapterConfig[ConfigT, ConnectionT, PoolT, DriverT: AsyncDriverAdapterBase](
    AsyncDatabaseConfig[ConnectionT, PoolT, DriverT],
    _AdapterLifecycleMixin,
):
    """Asynchronous SQLSpec database configuration backed by a Vertebra native driver."""

    __slots__ = (
        "__weakref__",
        "_pool_finalizer",
        "_pool_is_shared",
        "arrow_threshold_rows",
        "broker",
        "driver_config",
        "share_pool",
    )

    adapter_name: ClassVar[str | None] = None
    dialect: ClassVar[str] = "generic"
    is_async: ClassVar[bool] = True
    connection_type: ClassVar[type[Any]]
    _config_cls: ClassVar[type[Any]]
    _driver_cls: ClassVar[type[Any]]
    driver_type: ClassVar[type[Any]]
    _connection_context_class: ClassVar[type[Any]] = _AdapterAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = _AdapterAsyncSessionContext

    def __init__(
        self,
        config: ConfigT | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool = True,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        **kwargs: Any,
    ) -> None:
        """Initialize asynchronous adapter configuration without mutating caller-supplied configs."""
        self.share_pool: bool = bool(share_pool)
        self.broker = self._resolve_adapter_broker(config, broker=broker, share_pool=self.share_pool)
        self.arrow_threshold_rows = arrow_threshold_rows
        self._pool_is_shared: bool = False
        self._pool_finalizer: weakref.finalize[Any, Any] | None = None

        self.driver_config: ConfigT = cast(
            "ConfigT",
            self._resolve_adapter_driver_config(
                self,
                config,
                connection_config,
                kwargs,
                broker=self.broker,
            ),
        )
        resolved_stmt_config = (
            statement_config if statement_config is not None else self.driver_type._default_statement_config()
        )
        super().__init__(
            bind_key=bind_key,
            connection_config=dict(connection_config) if isinstance(connection_config, Mapping) else {},
            connection_instance=connection_instance,
            migration_config=cast("Any", migration_config),
            statement_config=resolved_stmt_config,
            driver_features=driver_features,
            extension_config=cast("Any", extension_config),
            observability_config=observability_config,
            replicas=replicas,
            is_replica=is_replica,
        )

    def _build_adapter_driver(self, native: Any, *, shared_pool: bool) -> DriverT:
        """Instantiate `driver_type` wrapping `native`."""
        return cast(
            "DriverT",
            self.driver_type(
                native,
                statement_config=self.statement_config,
                driver_features=dict(self.driver_features),
                shared_pool=shared_pool,
            ),
        )

    def _acquire_pool_sync(self) -> Any:
        """Acquire and cache the underlying native async driver pool synchronously."""
        if self.connection_instance is not None:
            return self.connection_instance
        stale_fin = self._pool_finalizer
        self._pool_finalizer = None
        if stale_fin is not None:
            stale_fin.detach()
        native, is_shared = self._acquire_shared_native_driver(
            self.driver_config,
            self._driver_cls,
            share_pool=self.share_pool,
            broker=self.broker,
            is_async=True,
        )
        self._pool_is_shared = is_shared
        if is_shared:
            self._pool_finalizer = weakref.finalize(self, _AdapterLifecycleMixin._finalize_shared_async_driver, native)
        self.connection_instance = native
        return native

    def create_driver(self) -> DriverT:
        """Construct a fresh asynchronous adapter driver over the active pool."""
        native = self._acquire_pool_sync()
        return self._prepare_driver(self._build_adapter_driver(native, shared_pool=self._pool_is_shared))

    async def create_connection(self) -> Any:
        """Construct and return a fresh standalone native asynchronous Vertebra driver."""
        standalone_cfg = self._build_standalone_driver_config(self.driver_config)
        return self._driver_cls(standalone_cfg, broker=None)

    def _provide_session_impl(
        self,
        *args: Any,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> Any:
        """Build the asynchronous session context manager forwarding `*args` and `**kwargs`."""
        factory_cls = getattr(self, "_session_factory_class", None)
        if factory_cls is not None:
            handler = factory_cls(self)
            return self._session_context_class(
                *args,
                acquire_connection=handler.acquire_connection,
                release_connection=handler.release_connection,
                statement_config=statement_config or self.statement_config,
                driver_features=self.driver_features,
                prepare_driver=self._prepare_driver,
                **kwargs,
            )
        if statement_config is not None:
            kwargs["statement_config"] = statement_config
        return self._session_context_class(self, *args, **kwargs)

    def _provide_connection_impl(self, *args: Any, **kwargs: Any) -> Any:
        """Build the asynchronous connection context manager forwarding `*args` and `**kwargs`."""
        return self._connection_context_class(self, *args, **kwargs)

    def provide_session(
        self,
        *args: Any,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | Any | None = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[DriverT]:
        """Yield a fresh asynchronous SQLSpec adapter session, forwarding arguments to `_session_context_class`."""
        if bypass_tenant or tenant is not None:
            return super().provide_session(
                *args,
                statement_config=statement_config,
                tenant=tenant,
                bypass_tenant=bypass_tenant,
                **kwargs,
            )
        return cast(
            "AbstractAsyncContextManager[DriverT]",
            self._provide_session_impl(*args, statement_config=statement_config, **kwargs),
        )

    def provide_connection(self, *args: Any, **kwargs: Any) -> AbstractAsyncContextManager[ConnectionT]:
        """Yield an asynchronous connection context, forwarding arguments to `_connection_context_class`."""
        return cast("AbstractAsyncContextManager[ConnectionT]", self._provide_connection_impl(*args, **kwargs))

    def _allow_replica_fallback(self, _error: Exception) -> bool:
        """Return whether a failed reader checkout may fall back to this primary."""
        return super()._allow_replica_fallback(_error)

    def provide_replica_session(
        self,
        *args: Any,
        replica_group: str | None = None,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | Any | None = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[DriverT]:
        """Provide an asynchronous replica session with primary fallback support."""
        return super().provide_replica_session(
            *args,
            replica_group=replica_group,
            statement_config=statement_config,
            tenant=tenant,
            bypass_tenant=bypass_tenant,
            **kwargs,
        )

    def provide_routing_session(
        self,
        *args: Any,
        replica_group: str | None = None,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | Any | None = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> AsyncRoutingSession[DriverT]:
        """Construct a lazy asynchronous session routing reads to replicas and writes to primary."""
        return super().provide_routing_session(
            *args,
            replica_group=replica_group,
            statement_config=statement_config,
            tenant=tenant,
            bypass_tenant=bypass_tenant,
            **kwargs,
        )

    def provide_replica_connection(
        self,
        *args: Any,
        replica_group: str | None = None,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[Any]:
        """Provide an asynchronous replica connection with primary fallback support."""
        return super().provide_replica_connection(*args, replica_group=replica_group, **kwargs)

    async def _create_pool(self) -> Any:
        """Acquire or instantiate the asynchronous native pool."""
        stale_fin = self._pool_finalizer
        self._pool_finalizer = None
        if stale_fin is not None:
            stale_fin.detach()
        native, is_shared = self._acquire_shared_native_driver(
            self.driver_config,
            self._driver_cls,
            share_pool=self.share_pool,
            broker=self.broker,
            is_async=True,
        )
        self._pool_is_shared = is_shared
        if is_shared:
            self._pool_finalizer = weakref.finalize(self, _AdapterLifecycleMixin._finalize_shared_async_driver, native)
        return native

    async def _close_pool(self) -> None:
        """Release the async pool reference and close owned or unreferenced native drivers."""
        self._on_pool_close()
        fin = self._pool_finalizer
        self._pool_finalizer = None
        if fin is not None:
            fin.detach()
        native = self.connection_instance
        is_shared = self._pool_is_shared
        self.connection_instance = None
        self._pool_is_shared = False
        if native is None:
            return
        if is_shared or self._shared_native_refcount(native) > 0:
            await self._release_shared_native_driver_async(native, close_when_unshared=True)
            return
        close_fn = getattr(native, "close", None)
        if callable(close_fn):
            res = close_fn()
            if isinstance(res, Awaitable):
                await res

    async def close(self) -> None:
        """Close the primary async pool and every configured replica pool."""
        await self.close_pool()

    def derive_pool(self, **overrides: Any) -> Self:
        """Clone this asynchronous adapter config with non-mutating field overrides."""
        return cast("Self", self._derive_adapter_pool(self, overrides))


def _arrow_cursor_to_pyarrow(arrow_cursor: Any, return_format: str) -> tuple[Any, int]:
    """Convert a native ``ArrowCursor`` or PyArrow table into the requested SQLSpec Arrow payload."""
    pa = ensure_pyarrow()
    table = arrow_cursor.to_arrow_table() if hasattr(arrow_cursor, "to_arrow_table") else arrow_cursor
    if not isinstance(table, pa.Table):
        if hasattr(arrow_cursor, "to_arrow_ipc"):
            ipc_bytes = arrow_cursor.to_arrow_ipc()
            with pa.ipc.open_stream(ipc_bytes) as reader:
                table = reader.read_all()
        else:
            table = pa.Table.from_pylist(list(arrow_cursor or ()))
    num_rows = int(table.num_rows)
    if return_format == "reader":
        return pa.RecordBatchReader.from_batches(table.schema, table.to_batches()), num_rows
    if return_format == "batches":
        return table.to_batches(), num_rows
    if return_format == "batch":
        batches = table.to_batches()
        return batches[0] if batches else table.slice(0, 0), num_rows
    return table, num_rows
