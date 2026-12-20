"""SQLAlchemy asyncio DBAPI adapter wrapping standalone ``vertebra.db.dbapi`` connections."""

import inspect
import logging
from collections.abc import Iterator, Sequence
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy.connectors.asyncio import (
    AsyncAdapt_dbapi_connection,
    AsyncAdapt_dbapi_cursor,
    AsyncAdapt_dbapi_module,
    AsyncAdapt_dbapi_ss_cursor,
    AsyncAdapt_terminate,
)
from sqlalchemy.util import EMPTY_DICT
from sqlalchemy.util.concurrency import await_, in_greenlet

import vertebra.db.dbapi as dbapi_root
from vertebra.db.dbapi import (
    BFILE,
    BINARY,
    BLOB,
    CLOB,
    DATETIME,
    FIXED_CHAR,
    NCLOB,
    NUMBER,
    ROWID,
    STRING,
    AsyncDBAPIModule,
    Binary,
    DatabaseError,
    DataError,
    Date,
    DateFromTicks,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Time,
    TimeFromTicks,
    Timestamp,
    TimestampFromTicks,
    Warning,  # noqa: A004
    apply_dialect_metadata,
)

__all__ = (
    "AsyncSQLAlchemyDBAPI",
    "SQLAlchemyAsyncConnection",
    "SQLAlchemyAsyncCursor",
    "SQLAlchemyAsyncStreamingCursor",
)

_logger = logging.getLogger(__name__)


class SQLAlchemyAsyncCursor(AsyncAdapt_dbapi_cursor):
    """SQLAlchemy asyncio cursor adapting native async cursors with synchronous ``setinputsizes``."""

    __slots__ = ("_row_idx", "_rows_list")

    _awaitable_cursor_close: bool = True
    _rows_list: list[Any]
    _row_idx: int

    def __init__(self, adapt_connection: AsyncAdapt_dbapi_connection) -> None:
        """Initialize the cursor with an indexed list row buffer."""
        self._adapt_connection = adapt_connection
        self._connection = adapt_connection._connection
        self._cursor = self._aenter_cursor(self._make_new_cursor(self._connection))
        self._soft_closed_memoized = EMPTY_DICT
        self._rows_list = []
        self._row_idx = 0

    def close(self) -> None:
        """Clear buffered rows and close the underlying cursor when not soft-closed."""
        self._rows_list = []
        self._row_idx = 0
        raw_cursor: Any = self._cursor
        if raw_cursor is None or bool(self._soft_closed_memoized):
            return
        try:
            if not self._awaitable_cursor_close:
                raw_cursor.close()
            elif in_greenlet():
                await_(raw_cursor.close())
            else:
                close_sync = getattr(raw_cursor, "close_sync", None)
                if callable(close_sync):
                    close_sync()
                else:
                    terminate = getattr(raw_cursor, "terminate", None)
                    if callable(terminate):
                        terminate()
                    else:
                        close_fn = getattr(raw_cursor, "close", None)
                        if callable(close_fn) and not inspect.iscoroutinefunction(close_fn):
                            res = close_fn()
                            if inspect.iscoroutine(res):
                                res.close()
        finally:
            cast("Any", self)._cursor = None

    def fetchone(self) -> Any | None:
        """Return the next buffered row or ``None`` when exhausted."""
        idx = self._row_idx
        rows = self._rows_list
        if idx < len(rows):
            row = rows[idx]
            next_idx = idx + 1
            if next_idx >= len(rows):
                self._rows_list = []
                self._row_idx = 0
            else:
                self._row_idx = next_idx
            return row
        return None

    def fetchmany(self, size: int | None = None) -> list[Any]:
        """Return up to ``size`` buffered rows."""
        if size is None:
            size = self.arraysize
        if size <= 0:
            return []
        idx = self._row_idx
        rows = self._rows_list
        total = len(rows)
        if idx >= total:
            return []
        end = idx + size
        if idx == 0 and end >= total:
            self._rows_list = []
            self._row_idx = 0
            return rows
        batch = rows[idx:end]
        if end >= total:
            self._rows_list = []
            self._row_idx = 0
        else:
            self._row_idx = end
        return batch

    def fetchall(self) -> Sequence[Any]:
        """Return all remaining buffered rows and clear the buffer."""
        rows = self._rows_list
        idx = self._row_idx
        self._rows_list = []
        self._row_idx = 0
        if idx == 0:
            return rows
        return rows[idx:]

    def __iter__(self) -> Iterator[Any]:
        """Iterate remaining buffered rows, preserving position on early break."""
        while self._row_idx < len(self._rows_list):
            idx = self._row_idx
            self._row_idx = idx + 1
            yield self._rows_list[idx]
        self._rows_list = []
        self._row_idx = 0

    def _aenter_cursor(self, cursor: Any) -> Any:
        """Return the cursor unchanged; Vertebra cursors need no asynchronous entry."""
        return cursor

    def setinputsizes(self, *inputsizes: Any, **kwargs: Any) -> None:
        """Forward PEP 249 input size hints synchronously without awaiting."""
        raw_cursor: Any = self._cursor
        try:
            if kwargs:
                raw_cursor.setinputsizes(*inputsizes, **kwargs)
            elif len(inputsizes) == 1:
                raw_cursor.setinputsizes(inputsizes[0])
            else:
                raw_cursor.setinputsizes(*inputsizes)
        except Exception as error:
            _logger.debug("SQLAlchemy async cursor operation failed", exc_info=True)
            self._adapt_connection._handle_exception(error)

    def var(self, *args: Any, **kwargs: Any) -> Any:
        """Create an output bind variable when supported by the underlying cursor."""
        var_fn = getattr(self._cursor, "var", None)
        if not callable(var_fn):
            msg = f"{type(self._cursor).__name__} does not support cursor.var()"
            raise self._adapt_connection.dbapi.NotSupportedError(msg)
        try:
            return var_fn(*args, **kwargs)
        except Exception as error:
            _logger.debug("SQLAlchemy async cursor operation failed", exc_info=True)
            self._adapt_connection._handle_exception(error)

    def nextset(self) -> Any:
        """Advance to the next result set and buffer returned rows."""
        try:
            has_next = await_(self._cursor.nextset())
            if not self.server_side:
                description: Any = self._cursor.description
                if has_next and description is not None:
                    fetched = await_(self._cursor.fetchall())
                    self._rows_list = fetched if type(fetched) is list else list(fetched)
                else:
                    self._rows_list = []
                self._row_idx = 0
        except Exception as error:
            _logger.debug("SQLAlchemy async cursor operation failed", exc_info=True)
            self._adapt_connection._handle_exception(error)
        else:
            return has_next

    async def _execute_async(
        self,
        operation: Any,
        parameters: Any,
    ) -> Any:
        async with self._adapt_connection._execute_mutex:
            if parameters is None:
                result = await self._cursor.execute(operation)
            else:
                result = await self._cursor.execute(operation, parameters)
            if not self.server_side:
                description: Any = self._cursor.description
                if description is not None:
                    fetched = await self._cursor.fetchall()
                    self._rows_list = fetched if type(fetched) is list else list(fetched)
                else:
                    self._rows_list = []
                self._row_idx = 0
            return result

    async def _executemany_async(
        self,
        operation: Any,
        seq_of_parameters: Any,
    ) -> Any:
        async with self._adapt_connection._execute_mutex:
            result = await self._cursor.executemany(operation, seq_of_parameters)
            if not self.server_side:
                description: Any = self._cursor.description
                if description is not None:
                    fetched = await self._cursor.fetchall()
                    self._rows_list = fetched if type(fetched) is list else list(fetched)
                else:
                    self._rows_list = []
                self._row_idx = 0
            return result


class SQLAlchemyAsyncStreamingCursor(AsyncAdapt_dbapi_ss_cursor, SQLAlchemyAsyncCursor):
    """Server-side streaming cursor adapter backed by a native async cursor."""

    __slots__ = ()

    def __iter__(self) -> Iterator[Any]:
        """Yield rows sequentially via async iteration or ``fetchone`` fallback."""
        if hasattr(self._cursor, "__aiter__"):
            yield from super().__iter__()
            return
        while True:
            row = await_(self._cursor.fetchone())
            if row is None:
                break
            yield row


class SQLAlchemyAsyncConnection(AsyncAdapt_terminate, AsyncAdapt_dbapi_connection):
    """SQLAlchemy asyncio connection adapter supporting termination and autocommit forwarding."""

    __slots__ = ()

    _cursor_cls = SQLAlchemyAsyncCursor
    _ss_cursor_cls = SQLAlchemyAsyncStreamingCursor

    @property
    def autocommit(self) -> bool:
        """Return underlying async DBAPI autocommit state."""
        return bool(self._connection.autocommit)

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        """Update underlying async DBAPI autocommit state, committing an open transaction when enabling autocommit."""
        try:
            if value and in_greenlet():
                tx_open = getattr(self._connection, "_transaction_open", None)
                if callable(tx_open) and tx_open():
                    await_(self._connection.commit())
            self._connection.autocommit = value
        except Exception as error:
            _logger.debug("SQLAlchemy async autocommit update failed", exc_info=True)
            self._handle_exception(error)

    async def _terminate_graceful_close(self) -> None:
        """Gracefully close the underlying async connection inside a greenlet."""
        res = self._connection.close()
        if inspect.isawaitable(res):
            await res

    def _terminate_force_close(self) -> None:
        """Synchronously force-close the underlying driver during GC outside greenlet context."""
        terminate_fn = getattr(self._connection, "terminate", None)
        if callable(terminate_fn):
            terminate_fn()
        else:
            driver = getattr(self._connection, "driver", None)
            driver_terminate = getattr(driver, "terminate", None)
            if callable(driver_terminate):
                driver_terminate()
            else:
                driver_close_sync = getattr(driver, "close_sync", None)
                if callable(driver_close_sync):
                    driver_close_sync()
        if hasattr(self._connection, "closed"):
            self._connection.closed = True


class AsyncSQLAlchemyDBAPI(AsyncAdapt_dbapi_module):
    """SQLAlchemy asyncio DBAPI module adapting ``AsyncDBAPIModule`` via ``SQLAlchemyAsyncConnection``."""

    apilevel: str = AsyncDBAPIModule.apilevel
    threadsafety: int = AsyncDBAPIModule.threadsafety

    if not TYPE_CHECKING:
        Error = Error
        InterfaceError = InterfaceError
        OperationalError = OperationalError
        IntegrityError = IntegrityError
    Warning = Warning
    DatabaseError = DatabaseError
    DataError = DataError
    InternalError = InternalError
    ProgrammingError = ProgrammingError
    NotSupportedError = NotSupportedError

    Date = staticmethod(Date)
    Time = staticmethod(Time)
    Timestamp = staticmethod(Timestamp)
    DateFromTicks = staticmethod(DateFromTicks)
    TimeFromTicks = staticmethod(TimeFromTicks)
    TimestampFromTicks = staticmethod(TimestampFromTicks)
    Binary = Binary
    STRING = STRING
    BINARY = BINARY
    BLOB = BLOB
    BFILE = BFILE
    CLOB = CLOB
    NCLOB = NCLOB
    FIXED_CHAR = FIXED_CHAR
    NUMBER = NUMBER
    DATETIME = DATETIME
    ROWID = ROWID

    sqlite_version: str
    sqlite_version_info: tuple[int, ...]

    def __init__(self, *, paramstyle: str = "qmark", dialect: str | None = None) -> None:
        """Initialize the asyncio DBAPI module with engine-specific paramstyle and metadata."""
        self._module = AsyncDBAPIModule(paramstyle=paramstyle, dialect=dialect)
        super().__init__(cast("Any", self._module), dbapi_module=dbapi_root)
        self.paramstyle = paramstyle
        self.dialect = dialect
        apply_dialect_metadata(self, dialect)

    def connect(self, *args: Any, **kwargs: Any) -> SQLAlchemyAsyncConnection:
        """Establish an asynchronous connection wrapped in ``SQLAlchemyAsyncConnection``."""
        creator_fn = kwargs.pop("async_creator_fn", None)
        if creator_fn is not None:
            try:
                created = creator_fn(*args, **kwargs)
                async_conn = await_(created) if inspect.isawaitable(created) else created
            except Exception as error:
                _logger.debug("SQLAlchemy async creator_fn failed", exc_info=True)
                SQLAlchemyAsyncConnection._handle_exception_no_connection(self, error)
            return SQLAlchemyAsyncConnection(self, async_conn)
        async_conn = self._module.connect(*args, **kwargs)
        return SQLAlchemyAsyncConnection(self, cast("Any", async_conn))
