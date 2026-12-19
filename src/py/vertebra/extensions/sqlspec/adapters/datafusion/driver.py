"""Apache DataFusion synchronous and asynchronous SQLSpec driver adapters over `DataFusionEngine`."""

import re
from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast

import anyio.to_thread
from sqlspec.core import ArrowResult, ParameterStyle, StatementConfig, create_arrow_result
from sqlspec.exceptions import DialectNotSupportedError

from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    default_statement_config,
    map_datafusion_exception,
)
from vertebra.extensions.sqlspec.adapters.datafusion.data_dictionary import (
    DataFusionAsyncDataDictionary,
    DataFusionSyncDataDictionary,
)
from vertebra.extensions.sqlspec.driver import (
    BaseAsyncDriver,
    BaseSyncDriver,
    _DriverAsyncCursorContext,
    _DriverSyncCursorContext,
)

if TYPE_CHECKING:
    from types import TracebackType

    from vertebra.extensions.sqlspec.adapters.datafusion._typing import DataFusionDriverFeatures

__all__ = (
    "DataFusionAsyncDriver",
    "DataFusionSyncDriver",
)

_DML_KEYWORDS: Final[frozenset[str]] = frozenset({"INSERT", "UPDATE", "DELETE", "COPY"})
_LEADING_SQL_COMMENT_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:\s+|--[^\n]*(?:\n|$)|/\*[\s\S]*?\*/)+",
)
_FIRST_WORD_RE: Final[re.Pattern[str]] = re.compile(r"([A-Za-z_]+)")


class DataFusionSyncDriver(BaseSyncDriver):
    """Synchronous Apache DataFusion SQLSpec driver over `DataFusionEngine`."""

    __slots__ = ("_data_dictionary",)

    dialect: str = "datafusion"
    _execution_parameter_style = ParameterStyle.NUMERIC

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: "DataFusionDriverFeatures | dict[str, Any] | None" = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize the synchronous DataFusion SQLSpec driver adapter."""
        super().__init__(
            connection,
            statement_config=statement_config,
            driver_features=cast("dict[str, Any] | None", driver_features),
            observability=observability,
            shared_pool=shared_pool,
        )
        self._data_dictionary: DataFusionSyncDataDictionary | None = None

    @property
    def data_dictionary(self) -> DataFusionSyncDataDictionary:
        """Return lazily instantiated synchronous DataFusion data dictionary."""
        if self._data_dictionary is None:
            self._data_dictionary = DataFusionSyncDataDictionary()
        return self._data_dictionary

    def resolve_last_inserted_id(self, cursor: Any) -> int | str | None:
        """Return `None` because DataFusion does not produce auto-increment row identifiers."""
        _ = cursor
        return None

    def with_cursor(self, connection: Any) -> AbstractContextManager[Any]:
        """Delegate to `connection.cursor()` when present, otherwise yield `_DataFusionSyncCursor`."""
        if callable(getattr(connection, "cursor", None)):
            return _DriverSyncCursorContext(connection)
        return _DataFusionSyncCursorContext(connection)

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
        """Execute a query returning zero-copy PyArrow results wrapped in `ArrowResult`."""
        if callable(getattr(self.connection, "select_to_arrow", None)) or (
            not hasattr(self.connection, "_ensure_context") and callable(getattr(self.connection, "cursor", None))
        ):
            return super().select_to_arrow(
                statement,
                *parameters,
                statement_config=statement_config,
                return_format=return_format,
                native_only=native_only,
                batch_size=batch_size,
                arrow_schema=arrow_schema,
                **kwargs,
            )
        sql_statement = self.prepare_statement(
            statement,
            parameters,
            statement_config=statement_config or self.statement_config,
            kwargs=kwargs,
        )
        if not sql_statement.is_processed:
            sql_statement.compile()
        sql, compiled_params = self._compiled_sql(sql_statement, sql_statement.statement_config)
        arrow_params = cast("Sequence[Any] | Mapping[str, Any] | None", compiled_params or None)
        table: Any = None
        with (
            self.handle_database_exceptions() as exc_handler,
            _DataFusionSyncCursorContext(self.connection) as cursor,
        ):
            table = cursor.execute_arrow(sql, arrow_params)
        if exc_handler.pending_exception is not None:
            raise exc_handler.pending_exception
        arrow_data, table_rows = self._coerce_arrow_payload(
            table,
            return_format=return_format,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
        )
        return create_arrow_result(
            statement=sql_statement,
            data=arrow_data,
            rows_affected=table_rows,
        )

    def begin(self) -> None:
        """Delegate to test-double `begin()` or raise `DialectNotSupportedError`."""
        if callable(getattr(self.connection, "begin", None)):
            super().begin()
            return
        msg = "DataFusion does not support transactions"
        raise DialectNotSupportedError(msg)

    def commit(self) -> None:
        """Delegate to test-double `commit()` or raise `DialectNotSupportedError`."""
        if callable(getattr(self.connection, "commit", None)):
            super().commit()
            return
        msg = "DataFusion does not support transactions"
        raise DialectNotSupportedError(msg)

    def rollback(self) -> None:
        """Delegate to test-double `rollback()` or raise `DialectNotSupportedError`."""
        if callable(getattr(self.connection, "rollback", None)):
            super().rollback()
            return
        msg = "DataFusion does not support transactions"
        raise DialectNotSupportedError(msg)

    def create_savepoint(self, name: str) -> None:
        """Raise `DialectNotSupportedError` because DataFusion has no transaction savepoints."""
        _ = name
        msg = "DataFusion does not support transactions or savepoints"
        raise DialectNotSupportedError(msg)

    def release_savepoint(self, name: str) -> None:
        """Raise `DialectNotSupportedError` because DataFusion has no transaction savepoints."""
        _ = name
        msg = "DataFusion does not support transactions or savepoints"
        raise DialectNotSupportedError(msg)

    def rollback_to_savepoint(self, name: str) -> None:
        """Raise `DialectNotSupportedError` because DataFusion has no transaction savepoints."""
        _ = name
        msg = "DataFusion does not support transactions or savepoints"
        raise DialectNotSupportedError(msg)

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default DataFusion `StatementConfig` targeting `$1` over PostgreSQL AST parsing."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_datafusion_exception(exc)


class DataFusionAsyncDriver(BaseAsyncDriver):
    """Asynchronous Apache DataFusion SQLSpec driver over `DataFusionEngine`."""

    __slots__ = ("_data_dictionary",)

    dialect: str = "datafusion"
    _execution_parameter_style = ParameterStyle.NUMERIC

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: "DataFusionDriverFeatures | dict[str, Any] | None" = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize the asynchronous DataFusion SQLSpec driver adapter."""
        super().__init__(
            connection,
            statement_config=statement_config,
            driver_features=cast("dict[str, Any] | None", driver_features),
            observability=observability,
            shared_pool=shared_pool,
        )
        self._data_dictionary: DataFusionAsyncDataDictionary | None = None

    @property
    def data_dictionary(self) -> DataFusionAsyncDataDictionary:
        """Return lazily instantiated asynchronous DataFusion data dictionary."""
        if self._data_dictionary is None:
            self._data_dictionary = DataFusionAsyncDataDictionary()
        return self._data_dictionary

    def resolve_last_inserted_id(self, cursor: Any) -> int | str | None:
        """Return `None` because DataFusion does not produce auto-increment row identifiers."""
        _ = cursor
        return None

    def with_cursor(self, connection: Any) -> AbstractAsyncContextManager[Any]:
        """Delegate to `connection.cursor()` when present, otherwise yield `_DataFusionAsyncCursor`."""
        if callable(getattr(connection, "cursor", None)):
            return _DriverAsyncCursorContext(connection)
        return _DataFusionAsyncCursorContext(connection)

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
        """Execute a query asynchronously returning zero-copy PyArrow results wrapped in `ArrowResult`."""
        if callable(getattr(self.connection, "select_to_arrow", None)) or (
            not hasattr(self.connection, "_ensure_context") and callable(getattr(self.connection, "cursor", None))
        ):
            return await super().select_to_arrow(
                statement,
                *parameters,
                statement_config=statement_config,
                return_format=return_format,
                native_only=native_only,
                batch_size=batch_size,
                arrow_schema=arrow_schema,
                **kwargs,
            )
        sql_statement = self.prepare_statement(
            statement,
            parameters,
            statement_config=statement_config or self.statement_config,
            kwargs=kwargs,
        )
        if not sql_statement.is_processed:
            sql_statement.compile()
        sql, compiled_params = self._compiled_sql(sql_statement, sql_statement.statement_config)
        arrow_params = cast("Sequence[Any] | Mapping[str, Any] | None", compiled_params or None)
        table: Any = None
        async with (
            self.handle_database_exceptions() as exc_handler,
            _DataFusionAsyncCursorContext(self.connection) as cursor,
        ):
            table = await cursor.execute_arrow(sql, arrow_params)
        if exc_handler.pending_exception is not None:
            raise exc_handler.pending_exception
        arrow_data, table_rows = BaseSyncDriver._coerce_arrow_payload(
            table,
            return_format=return_format,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
        )
        return create_arrow_result(
            statement=sql_statement,
            data=arrow_data,
            rows_affected=table_rows,
        )

    async def begin(self) -> None:
        """Delegate to test-double `begin()` or raise `DialectNotSupportedError`."""
        if callable(getattr(self.connection, "begin", None)):
            await super().begin()
            return
        msg = "DataFusion does not support transactions"
        raise DialectNotSupportedError(msg)

    async def commit(self) -> None:
        """Delegate to test-double `commit()` or raise `DialectNotSupportedError`."""
        if callable(getattr(self.connection, "commit", None)):
            await super().commit()
            return
        msg = "DataFusion does not support transactions"
        raise DialectNotSupportedError(msg)

    async def rollback(self) -> None:
        """Delegate to test-double `rollback()` or raise `DialectNotSupportedError`."""
        if callable(getattr(self.connection, "rollback", None)):
            await super().rollback()
            return
        msg = "DataFusion does not support transactions"
        raise DialectNotSupportedError(msg)

    async def create_savepoint(self, name: str) -> None:
        """Raise `DialectNotSupportedError` because DataFusion has no transaction savepoints."""
        _ = name
        msg = "DataFusion does not support transactions or savepoints"
        raise DialectNotSupportedError(msg)

    async def release_savepoint(self, name: str) -> None:
        """Raise `DialectNotSupportedError` because DataFusion has no transaction savepoints."""
        _ = name
        msg = "DataFusion does not support transactions or savepoints"
        raise DialectNotSupportedError(msg)

    async def rollback_to_savepoint(self, name: str) -> None:
        """Raise `DialectNotSupportedError` because DataFusion has no transaction savepoints."""
        _ = name
        msg = "DataFusion does not support transactions or savepoints"
        raise DialectNotSupportedError(msg)

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default DataFusion `StatementConfig` targeting `$1` over PostgreSQL AST parsing."""
        return default_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_datafusion_exception(exc)


class _DataFusionSyncCursor:
    """Adapter-local synchronous cursor executing SQL over `DataFusionEngine`."""

    __slots__ = ("_engine", "_index", "_rows", "arrow_table", "description", "rowcount")

    lastrowid: ClassVar[None] = None

    def __init__(self, engine: Any) -> None:
        self._engine = engine
        self._index: int = 0
        self._rows: list[tuple[Any, ...]] = []
        self.arrow_table: Any = None
        self.description: list[tuple[str, None, None, None, None, None, None]] | None = None
        self.rowcount: int = -1

    def execute_arrow(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any:
        """Execute `sql` with `$1`-indexed `param_values` and return a `pyarrow.Table`."""
        ctx = self._engine._ensure_context()
        param_values = _to_param_values(params)
        df = ctx.sql(sql, param_values=param_values) if param_values is not None else ctx.sql(sql)
        return df.to_arrow_table()

    def execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> None:
        """Execute `sql`, classify DDL/DML/SELECT results, and populate DB-API cursor attributes."""
        table = self.execute_arrow(sql, params)
        self.arrow_table = table
        self._index = 0
        names = list(table.schema.names)
        if not names:
            self.description = None
            self._rows = []
            self.rowcount = 0
            return
        if names == ["count"] and table.num_rows == 1 and _first_sql_keyword(sql) in _DML_KEYWORDS:
            self.description = None
            self._rows = []
            count_val = table.column(0)[0].as_py()
            self.rowcount = int(count_val) if count_val is not None else 0
            return
        self.description = [(name, None, None, None, None, None, None) for name in names]
        if table.num_rows == 0:
            self._rows = []
        else:
            columns = [table.column(idx).to_pylist() for idx in range(len(names))]
            self._rows = list(zip(*columns, strict=True))
        self.rowcount = int(table.num_rows)

    def fetchone(self) -> tuple[Any, ...] | None:
        """Return the next materialized result row or `None` when exhausted."""
        if self._index >= len(self._rows):
            return None
        row = self._rows[self._index]
        self._index += 1
        return row

    def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        """Return up to `size` remaining materialized result rows."""
        if size <= 0 or self._index >= len(self._rows):
            return []
        end = self._index + size
        batch = self._rows[self._index : end]
        self._index = min(end, len(self._rows))
        return list(batch)

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return all remaining materialized result rows from the last `execute()` call."""
        rows = self._rows[self._index :]
        self._index = len(self._rows)
        return list(rows)

    def executemany(self, sql: str, seq_of_params: Sequence[Any]) -> None:
        """Execute `sql` sequentially across `seq_of_params` and accumulate `rowcount`."""
        self._index = 0
        total = 0
        for params in seq_of_params:
            self.execute(sql, params)
            total += max(self.rowcount, 0)
        self.rowcount = total

    def close(self) -> None:
        """Release cached Arrow table and materialized row buffers."""
        self.arrow_table = None
        self._index = 0
        self._rows = []
        self.description = None


class _DataFusionSyncCursorContext(AbstractContextManager[_DataFusionSyncCursor]):
    """Synchronous context manager opening and closing a `_DataFusionSyncCursor`."""

    __slots__ = ("_cursor", "_engine")

    def __init__(self, engine: Any) -> None:
        self._engine = engine
        self._cursor: _DataFusionSyncCursor | None = None

    def __enter__(self) -> _DataFusionSyncCursor:
        self._cursor = _DataFusionSyncCursor(self._engine)
        return self._cursor

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        if self._cursor is not None:
            cursor = self._cursor
            self._cursor = None
            cursor.close()


class _DataFusionAsyncCursor:
    """Adapter-local asynchronous cursor dispatching DataFusion execution via `anyio.to_thread`."""

    __slots__ = ("_sync_cursor",)

    lastrowid: ClassVar[None] = None

    def __init__(self, engine: Any) -> None:
        self._sync_cursor = _DataFusionSyncCursor(engine)

    @property
    def description(self) -> list[tuple[str, None, None, None, None, None, None]] | None:
        """Return DB-API column description metadata from the wrapped sync cursor."""
        return self._sync_cursor.description

    @property
    def rowcount(self) -> int:
        """Return affected or selected row count from the wrapped sync cursor."""
        return self._sync_cursor.rowcount

    @property
    def arrow_table(self) -> Any:
        """Return the last materialized `pyarrow.Table`."""
        return self._sync_cursor.arrow_table

    async def execute_arrow(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any:
        """Execute `sql` in a worker thread and return a `pyarrow.Table`."""
        return await anyio.to_thread.run_sync(self._sync_cursor.execute_arrow, sql, params)

    async def execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> None:
        """Execute `sql` in a worker thread and populate cursor result metadata."""
        await anyio.to_thread.run_sync(self._sync_cursor.execute, sql, params)

    async def executemany(self, sql: str, seq_of_params: Sequence[Any]) -> None:
        """Execute `sql` across parameter batches in a worker thread."""
        await anyio.to_thread.run_sync(self._sync_cursor.executemany, sql, seq_of_params)

    async def fetchone(self) -> tuple[Any, ...] | None:
        """Return the next materialized row from the wrapped sync cursor."""
        return self._sync_cursor.fetchone()

    async def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        """Return up to `size` remaining materialized rows from the wrapped sync cursor."""
        return self._sync_cursor.fetchmany(size)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        """Return all remaining materialized rows from the wrapped sync cursor."""
        return self._sync_cursor.fetchall()

    async def close(self) -> None:
        """Release cached buffers on the wrapped sync cursor."""
        self._sync_cursor.close()


class _DataFusionAsyncCursorContext(AbstractAsyncContextManager[_DataFusionAsyncCursor]):
    """Asynchronous context manager opening and closing a `_DataFusionAsyncCursor`."""

    __slots__ = ("_cursor", "_engine")

    def __init__(self, engine: Any) -> None:
        self._engine = engine
        self._cursor: _DataFusionAsyncCursor | None = None

    async def __aenter__(self) -> _DataFusionAsyncCursor:
        self._cursor = _DataFusionAsyncCursor(self._engine)
        return self._cursor

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        if self._cursor is not None:
            cursor = self._cursor
            self._cursor = None
            await cursor.close()


def _first_sql_keyword(sql: str) -> str:
    stripped = _LEADING_SQL_COMMENT_RE.sub("", sql)
    match = _FIRST_WORD_RE.match(stripped)
    return match.group(1).upper() if match is not None else ""


def _to_param_values(params: Sequence[Any] | Mapping[str, Any] | None) -> dict[str, Any] | None:
    if params is None:
        return None
    if isinstance(params, Mapping):
        return {str(key): value for key, value in params.items()} if params else None
    if isinstance(params, (str, bytes, bytearray)):
        return {"1": params}
    return {str(idx): value for idx, value in enumerate(params, start=1)} if params else None
