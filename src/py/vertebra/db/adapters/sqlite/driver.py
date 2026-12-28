"""Synchronous and asynchronous SQLite WAL drivers backed by `vertebra.db.adapters.sqlite._native`."""

import os
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NoReturn, Protocol, Self, cast

from vertebra._vertebra import NotFoundError, RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.db.adapters.sqlite.core import VALID_SQLITE_SYNCHRONOUS
from vertebra.db.arrow import (
    ARROW_SHM_THRESHOLD_ROWS,
    ArrowCursor,
    is_arrow_bulk_input,
)
from vertebra.db.driver import (
    SQLITE_DIALECT_TAG,
    AsyncDatabaseDriver,
    CommonDriverMixin,
    InterfaceError,
    SyncDatabaseDriver,
)
from vertebra.db.driver._common import can_fetch_structs_schema, prepare_tabular_insert
from vertebra.db.driver.pipeline import _AsyncSQLPipelineBase, _QueuedOp, _SyncSQLPipelineBase
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.schema import to_value_type
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.sqlite._native import (
        AsyncSQLiteClient,
        AsyncSQLiteCursor,
        SyncSQLiteClient,
        SyncSQLiteCursor,
    )

__all__ = (
    "AsyncSQLiteDriver",
    "AsyncSQLitePipeline",
    "SyncSQLiteDriver",
    "SyncSQLitePipeline",
)


class _SQLiteClientShape(Protocol):
    """Minimal native SQLite client attributes inspected by `_SQLiteDriverBase`."""

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on the writer connection."""
        ...

    @property
    def last_statement_rowid(self) -> int | None:
        """Return the rowid of the last statement executed through a single-call method."""
        ...


class _SQLiteDriverBase[ClientT: _SQLiteClientShape](CommonDriverMixin[SQLiteConfig]):
    """Shared configuration, state inspection, and client lifecycle helpers for SQLite drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "sqlite"
    dialect_tag: ClassVar[int] = SQLITE_DIALECT_TAG

    _client: ClientT | None

    def __init__(
        self,
        config: SQLiteConfig | None = None,
        *,
        broker: Any = None,
        _client: ClientT | None = None,
    ) -> None:
        """Initialize a SQLite driver instance and bind its native client handle."""
        resolved = config or SQLiteConfig()
        if resolved.synchronous not in VALID_SQLITE_SYNCHRONOUS:
            msg = f"Invalid synchronous mode: {resolved.synchronous!r}"
            raise ValueError(msg)
        super().__init__(resolved, broker=broker)
        self._bind_client(_client if _client is not None else self._create_client())

    @property
    def is_in_memory(self) -> bool:
        """Return whether the target database is in-memory."""
        return self.config.is_in_memory

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is currently active."""
        if self._client is not None:
            return bool(self._client.in_transaction)
        return False

    @property
    def lastrowid(self) -> int | None:
        """Return the last captured SQLite INSERT rowid on this driver."""
        client = self._client
        return client.last_statement_rowid if client is not None else None

    def _bind_client(self, client: ClientT | None) -> None:
        """Bind native client methods onto the driver instance."""
        msg = f"{type(self).__name__} must implement _bind_client()"
        raise NotImplementedError(msg)

    def _client_kwargs(self) -> dict[str, Any]:
        """Coerce `SQLiteConfig` fields into keyword arguments for native client construction."""
        return {
            "path": str(self.config.path),
            "wal_mode": bool(self.config.wal_mode),
            "synchronous": str(self.config.synchronous),
            "mmap_size": int(self.config.mmap_size),
            "busy_timeout_ms": int(self.config.busy_timeout_ms),
            "max_readers": int(self.config.max_readers),
            "foreign_keys": bool(self.config.foreign_keys),
            "enable_jsonb": bool(self.config.enable_jsonb),
        }

    def _create_client(self) -> ClientT:
        """Create a new native SQLite client handle."""
        msg = f"{type(self).__name__} must implement _create_client()"
        raise NotImplementedError(msg)

    @staticmethod
    def _load_native_module() -> Any:
        """Import the native `vertebra.db.adapters.sqlite._native` extension module."""
        return ensure_module(
            "vertebra.db.adapters.sqlite._native",
            package="vertebra-core[sqlite]",
            extra="sqlite",
        )

    def _require_client(self) -> ClientT:
        """Return the active native client or raise `InterfaceError` if closed."""
        if self._client is None or self._closed:
            msg = "SQLite driver is closed"
            raise InterfaceError(msg)
        return self._client

    def _prepare_arrow_load(
        self,
        table_name: str,
        data: Any,
        columns: Sequence[str] | None,
    ) -> tuple[bool, Any, Any]:
        """Validate identifiers and return `(is_native, payload_or_sql, cols_or_rows)` for Arrow bulk load."""
        validate_identifier(table_name, "table_name", allow_dots=True)
        col_list: list[str] | None = None
        if columns is not None:
            col_list = []
            for col in columns:
                col_str = str(col)
                validate_identifier(col_str, "column", allow_dots=False)
                col_list.append(col_str)
        if is_arrow_bulk_input(data):
            schema = getattr(data, "schema", None)
            if schema is not None and col_list is None:
                for field_name in getattr(schema, "names", ()):
                    validate_identifier(str(field_name), "column", allow_dots=False)
            num_rows = getattr(data, "num_rows", None)
            if isinstance(num_rows, int) and not isinstance(num_rows, bool) and num_rows == 0:
                return True, None, None
            payload = data.buffer_view() if isinstance(data, ArrowCursor) else data
            return True, payload, col_list
        prepared = prepare_tabular_insert(table_name, data, columns, self.dialect)
        if prepared is None:
            return False, None, None
        return False, prepared[0], prepared[1]


def _raise_closed(*args: Any, **kwargs: Any) -> NoReturn:
    """Raise the closed-driver error in place of a native call."""
    msg = "SQLite driver is closed"
    raise InterfaceError(msg)


class SyncSQLiteDriver(_SQLiteDriverBase["SyncSQLiteClient"], SyncDatabaseDriver[SQLiteConfig]):
    """Synchronous SQLite WAL driver backed by native `vertebra.db.adapters.sqlite._native.SyncSQLiteClient`."""

    if TYPE_CHECKING:
        __slots__ = (
            "_client",
            "_fetch_dict",
            "_fetch_dicts",
            "_fetch_rows",
            "_fetch_structs",
            "_fetch_value",
            "_run_dml",
        )

        def cursor(self, *, lazy_begin: bool = False) -> "SyncSQLiteCursor":
            """Return a native synchronous SQLite cursor bound to this driver."""
            ...
    else:
        __slots__ = (
            "_client",
            "_fetch_dict",
            "_fetch_dicts",
            "_fetch_rows",
            "_fetch_structs",
            "_fetch_value",
            "_run_dml",
            "cursor",
        )

    _client: "SyncSQLiteClient | None"
    _fetch_dict: Callable[..., dict[str, Any] | None]
    _fetch_dicts: Callable[..., list[dict[str, Any]]]
    _fetch_rows: Callable[..., tuple[list[tuple[Any, ...]], tuple[str, ...]]]
    _fetch_structs: Callable[..., Any]
    _fetch_value: Callable[..., Any]
    _run_dml: Callable[..., tuple[int, int | None]]

    def connect(self) -> Self:
        """Establish or reopen the native SQLite client connection."""
        if self._client is None or self._closed:
            self._bind_client(self._create_client())
            self._closed = False
        return self

    def begin(self) -> None:
        """Begin an explicit SQLite transaction."""
        self._require_client().begin()

    def commit(self) -> None:
        """Commit the current SQLite transaction."""
        if self.in_transaction:
            self._require_client().commit()

    def rollback(self) -> None:
        """Roll back the current SQLite transaction."""
        if self.in_transaction:
            self._require_client().rollback()

    def cancel(self) -> None:
        """Interrupt an active SQLite query on this driver."""
        if self._client is not None and not self._closed:
            self._client.cancel()

    def close(self) -> None:
        """Close the driver and release client worker connections."""
        self._closed = True
        client = self._client
        self._bind_client(None)
        if client is not None:
            client.close()

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and hydrate rows into dictionaries or `schema_type` instances."""
        if schema_type is None or schema_type is dict:
            return self._fetch_dicts(sql, parameters)
        if can_fetch_structs_schema(schema_type):
            result = self._fetch_structs(
                sql,
                parameters,
                schema_type,
                json_decode_mode=kwargs.get("json_decode_mode", "decode"),
                return_raw_on_mismatch=True,
            )
            if isinstance(result, tuple):
                rows, cols = result
                return self.hydrate_rows(rows, cols, schema_type)
            return cast("list[Any]", result)
        rows, cols = self._fetch_rows(sql, parameters)
        return self.hydrate_rows(rows, cols, schema_type)

    def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first row, raising `NotFoundError` when 0 rows match."""
        if schema_type is None or schema_type is dict:
            row = self._fetch_dict(sql, parameters)
            if row is not None:
                return row
        else:
            raw, cols = self._fetch_rows(sql, parameters)
            if raw:
                return self.hydrate_rows((raw[0],), cols, schema_type)[0]
        msg = "Query returned no rows"
        raise NotFoundError(msg)

    def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query and return the first row or `None` when empty."""
        if schema_type is None or schema_type is dict:
            return self._fetch_dict(sql, parameters)
        raw, cols = self._fetch_rows(sql, parameters)
        if not raw:
            return None
        return self.hydrate_rows((raw[0],), cols, schema_type)[0]

    def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        val = self._fetch_value(sql, parameters)
        if value_type is not None and val is not None:
            return to_value_type(val, value_type)
        return val

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query and return `(tuple_rows, column_names)`."""
        if json_decode_mode == "decode":
            return self._fetch_rows(sql, parameters)
        return self._fetch_rows(sql, parameters, json_decode_mode=json_decode_mode)

    def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query and return unboxed tuple rows."""
        if json_decode_mode == "decode":
            return self._fetch_rows(sql, parameters)[0]
        return self._fetch_rows(sql, parameters, json_decode_mode=json_decode_mode)[0]

    def fetch_json_bytes(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawJsonResponse:
        """Return rows as a JSON array of objects."""
        return self._require_client().fetch_json_bytes(sql, parameters, status=status)

    def fetch_msgpack_bytes(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawMsgPackResponse:
        """Return rows as a MessagePack array of maps."""
        return self._require_client().fetch_msgpack_bytes(sql, parameters, status=status)

    def fetch_raw_json_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawJsonResponse | None:
        """Return one validated JSON value, or None when the query returns no rows."""
        return self._require_client().fetch_raw_json_value(sql, parameters, status=status)

    def fetch_structs[T](
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        schema_type: type[T],
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
    ) -> list[T]:
        """Construct schema instances directly from SQLite rows."""
        result: list[T] = self._fetch_structs(sql, parameters, schema_type, json_decode_mode=json_decode_mode)
        return result

    def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        """Execute a DML or DDL statement and atomically return `(rowcount, lastrowid)`."""
        return self._run_dml(sql, parameters)

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return the affected row count."""
        return self._run_dml(sql, parameters)[0]

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a SQL statement across multiple parameter sets and return total affected rows."""
        if not parameter_sets:
            return 0
        cur = self._require_client().cursor()
        cur.executemany(sql, parameter_sets)
        return cur.rowcount

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        schema: Any = None,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query and return an ArrowCursor via zero-copy ShmRegion Arrow IPC."""
        client = self._require_client()
        resolved_schema = schema if schema is not None else kwargs.get("schema_hints")
        native: Any = (
            client.select_to_arrow(sql, parameters)
            if resolved_schema is None
            else client.select_to_arrow(sql, parameters, schema=resolved_schema)
        )
        return native if isinstance(native, ArrowCursor) else ArrowCursor(native)

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> Iterator[Any]:
        """Execute a query and yield Arrow record batches."""
        cursor = self.select_to_arrow(sql, parameters, **kwargs)
        table = cursor.to_arrow_table()
        chunk = max(1, int(batch_size))
        yield from table.to_batches(max_chunksize=chunk)

    def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-ingest an Arrow C stream/array, `ArrowCursor`, IPC bytes, or row sequence into `table_name`."""
        is_native, first, second = self._prepare_arrow_load(table_name, data, columns)
        if first is None:
            return 0
        if is_native:
            return self._require_client().load_from_arrow(table_name, first, columns=second)
        return self.execute_many(first, second)

    def execute_script(self, sql_script: str) -> None:
        """Execute multiple SQL statements separated by semicolons."""
        self._require_client().execute_script(sql_script)

    def pipeline(self) -> "SyncSQLitePipeline":
        """Create a new synchronous delayed-commit query pipeline."""
        return SyncSQLitePipeline(self)

    def execute_pipeline(
        self,
        operations: Sequence[tuple[str, str, Sequence[Any] | Mapping[str, Any] | None]],
    ) -> list[Any]:
        """Execute queued pipeline operations atomically in a single native worker batch."""
        if not operations:
            return []
        ops = [(kind == "select", sql, params) for kind, sql, params in operations]
        return self._require_client().execute_pipeline(
            ops,
            use_savepoint=self.in_transaction,
        )

    def backup_to(
        self,
        target_path: str | os.PathLike[str],
        *,
        pages_per_step: int = 256,
        sleep_ms: int = 0,
    ) -> None:
        """Perform an online backup to a target database file."""
        self._require_client().backup_to(
            str(target_path),
            pages_per_step=pages_per_step,
            sleep_ms=sleep_ms,
        )

    def restore_from(
        self,
        source_path: str | os.PathLike[str],
        *,
        pages_per_step: int = 256,
        sleep_ms: int = 0,
    ) -> None:
        """Perform an online restore from a source database file."""
        self._require_client().restore_from(
            str(source_path),
            pages_per_step=pages_per_step,
            sleep_ms=sleep_ms,
        )

    def last_insert_rowid(self) -> int | None:
        """Return the last inserted SQLite rowid."""
        raw_id = self._require_client().last_insert_rowid
        return int(raw_id) if raw_id > 0 else None

    def _bind_client(self, client: "SyncSQLiteClient | None") -> None:
        """Set the client and bind its native methods, or the closed-driver error when there is none."""
        self._client = client
        if client is None:
            self._fetch_dict = self._fetch_dicts = self._fetch_rows = _raise_closed
            self._fetch_structs = self._fetch_value = self._run_dml = _raise_closed
            object.__setattr__(self, "cursor", _raise_closed)
            return
        self._fetch_dict = client.fetch_dict
        self._fetch_dicts = client.fetch_dicts
        self._fetch_rows = client.fetch_rows
        self._fetch_structs = client.fetch_structs
        self._fetch_value = client.fetch_value
        self._run_dml = client.execute_dml
        object.__setattr__(self, "cursor", client.cursor)

    def _create_client(self) -> "SyncSQLiteClient":
        """Create a new native SyncSQLiteClient handle."""
        native_mod = self._load_native_module()
        return cast("SyncSQLiteClient", native_mod.SyncSQLiteClient(**self._client_kwargs()))


class AsyncSQLiteDriver(_SQLiteDriverBase["AsyncSQLiteClient"], AsyncDatabaseDriver[SQLiteConfig]):
    """Asynchronous SQLite WAL driver backed by native `vertebra.db.adapters.sqlite._native.AsyncSQLiteClient`."""

    __slots__ = ("_client", "_fetch_dict", "_fetch_dicts", "_fetch_rows", "_fetch_structs", "_fetch_value", "_run_dml")

    _client: "AsyncSQLiteClient | None"
    _fetch_dict: Callable[..., Awaitable[dict[str, Any] | None]]
    _fetch_dicts: Callable[..., Awaitable[list[dict[str, Any]]]]
    _fetch_rows: Callable[..., Awaitable[tuple[list[tuple[Any, ...]], tuple[str, ...]]]]
    _fetch_structs: Callable[..., Awaitable[Any]]
    _fetch_value: Callable[..., Awaitable[Any]]
    _run_dml: Callable[..., Awaitable[tuple[int, int | None]]]

    async def connect(self) -> Self:
        """Establish or reopen the native SQLite client connection."""
        if self._client is None or self._closed:
            self._bind_client(self._create_client())
            self._closed = False
        return self

    def cursor(self, *, lazy_begin: bool = False) -> "AsyncSQLiteCursor":
        """Return a new native async cursor on this driver's client."""
        return self._require_client().cursor(lazy_begin=lazy_begin)

    async def begin(self) -> None:
        """Begin an explicit SQLite transaction."""
        await self._require_client().begin()

    async def commit(self) -> None:
        """Commit the current SQLite transaction."""
        if self.in_transaction:
            await self._require_client().commit()

    async def rollback(self) -> None:
        """Roll back the current SQLite transaction."""
        if self.in_transaction:
            await self._require_client().rollback()

    async def cancel(self) -> None:
        """Interrupt an active SQLite query on this driver."""
        if self._client is not None and not self._closed:
            self._client.cancel()

    async def close(self) -> None:
        """Close the driver and release client worker connections."""
        self._closed = True
        client = self._client
        self._bind_client(None)
        if client is not None:
            await client.close()

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and hydrate rows into dictionaries or `schema_type` instances."""
        if schema_type is None or schema_type is dict:
            return await self._fetch_dicts(sql, parameters)
        if can_fetch_structs_schema(schema_type):
            result = await self._fetch_structs(
                sql,
                parameters,
                schema_type,
                json_decode_mode=kwargs.get("json_decode_mode", "decode"),
                return_raw_on_mismatch=True,
            )
            if isinstance(result, tuple):
                rows, cols = result
                return self.hydrate_rows(rows, cols, schema_type)
            return cast("list[Any]", result)
        rows, cols = await self._fetch_rows(sql, parameters)
        return self.hydrate_rows(rows, cols, schema_type)

    async def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first row, raising `NotFoundError` when 0 rows match."""
        if schema_type is None or schema_type is dict:
            row = await self._fetch_dict(sql, parameters)
            if row is not None:
                return row
        else:
            raw, cols = await self._fetch_rows(sql, parameters)
            if raw:
                return self.hydrate_rows((raw[0],), cols, schema_type)[0]
        msg = "Query returned no rows"
        raise NotFoundError(msg)

    async def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query and return the first row or `None` when empty."""
        if schema_type is None or schema_type is dict:
            return await self._fetch_dict(sql, parameters)
        raw, cols = await self._fetch_rows(sql, parameters)
        if not raw:
            return None
        return self.hydrate_rows((raw[0],), cols, schema_type)[0]

    async def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        val = await self._fetch_value(sql, parameters)
        if value_type is not None and val is not None:
            return to_value_type(val, value_type)
        return val

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query and return `(tuple_rows, column_names)`."""
        if json_decode_mode == "decode":
            return await self._fetch_rows(sql, parameters)
        return await self._fetch_rows(sql, parameters, json_decode_mode=json_decode_mode)

    async def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query and return unboxed tuple rows."""
        if json_decode_mode == "decode":
            return (await self._fetch_rows(sql, parameters))[0]
        return (await self._fetch_rows(sql, parameters, json_decode_mode=json_decode_mode))[0]

    async def fetch_json_bytes(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawJsonResponse:
        """Return rows as a JSON array of objects."""
        return await self._require_client().fetch_json_bytes(sql, parameters, status=status)

    async def fetch_msgpack_bytes(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawMsgPackResponse:
        """Return rows as a MessagePack array of maps."""
        return await self._require_client().fetch_msgpack_bytes(sql, parameters, status=status)

    async def fetch_raw_json_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawJsonResponse | None:
        """Return one validated JSON value, or None when the query returns no rows."""
        return await self._require_client().fetch_raw_json_value(sql, parameters, status=status)

    async def fetch_structs[T](
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        schema_type: type[T],
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
    ) -> list[T]:
        """Construct schema instances directly from SQLite rows."""
        result: list[T] = await self._fetch_structs(sql, parameters, schema_type, json_decode_mode=json_decode_mode)
        return result

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        """Execute a DML or DDL statement and atomically return `(rowcount, lastrowid)`."""
        return await self._run_dml(sql, parameters)

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return the affected row count."""
        return (await self._run_dml(sql, parameters))[0]

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a SQL statement across multiple parameter sets and return total affected rows."""
        if not parameter_sets:
            return 0
        cur = self._require_client().cursor()
        await cur.executemany(sql, parameter_sets)
        return cur.rowcount

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        schema: Any = None,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query asynchronously and return an ArrowCursor via zero-copy ShmRegion Arrow IPC."""
        client = self._require_client()
        resolved_schema = schema if schema is not None else kwargs.get("schema_hints")
        native: Any = await (
            client.select_to_arrow(sql, parameters)
            if resolved_schema is None
            else client.select_to_arrow(sql, parameters, schema=resolved_schema)
        )
        return native if isinstance(native, ArrowCursor) else ArrowCursor(native)

    async def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> AsyncIterator[Any]:
        """Execute a query asynchronously and yield Arrow record batches."""
        cursor = await self.select_to_arrow(sql, parameters, **kwargs)
        table = cursor.to_arrow_table()
        chunk = max(1, int(batch_size))
        for batch in table.to_batches(max_chunksize=chunk):
            yield batch

    async def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-ingest an Arrow C stream/array, `ArrowCursor`, IPC bytes, or row sequence into `table_name`."""
        is_native, first, second = self._prepare_arrow_load(table_name, data, columns)
        if first is None:
            return 0
        if is_native:
            return await self._require_client().load_from_arrow(table_name, first, columns=second)
        return await self.execute_many(first, second)

    async def execute_script(self, sql_script: str) -> None:
        """Execute multiple SQL statements separated by semicolons."""
        await self._require_client().execute_script(sql_script)

    def pipeline(self) -> "AsyncSQLitePipeline":
        """Create a new asynchronous delayed-commit query pipeline."""
        return AsyncSQLitePipeline(self)

    async def execute_pipeline(
        self,
        operations: Sequence[tuple[str, str, Sequence[Any] | Mapping[str, Any] | None]],
    ) -> list[Any]:
        """Execute queued pipeline operations asynchronously in a single native worker batch."""
        if not operations:
            return []
        ops = [(kind == "select", sql, params) for kind, sql, params in operations]
        return await self._require_client().execute_pipeline(
            ops,
            use_savepoint=self.in_transaction,
        )

    async def backup_to(
        self,
        target_path: str | os.PathLike[str],
        *,
        pages_per_step: int = 256,
        sleep_ms: int = 0,
    ) -> None:
        """Perform an online backup asynchronously to a target database file."""
        await self._require_client().backup_to(
            str(target_path),
            pages_per_step=pages_per_step,
            sleep_ms=sleep_ms,
        )

    async def restore_from(
        self,
        source_path: str | os.PathLike[str],
        *,
        pages_per_step: int = 256,
        sleep_ms: int = 0,
    ) -> None:
        """Perform an online restore asynchronously from a source database file."""
        await self._require_client().restore_from(
            str(source_path),
            pages_per_step=pages_per_step,
            sleep_ms=sleep_ms,
        )

    async def last_insert_rowid(self) -> int | None:
        """Return the last inserted SQLite rowid asynchronously."""
        raw_id = self._require_client().last_insert_rowid
        return int(raw_id) if raw_id > 0 else None

    @property
    def _sync(self) -> SyncSQLiteDriver:
        """Return a synchronous driver sharing the underlying worker pool."""
        return SyncSQLiteDriver(self.config, _client=self._require_client().to_sync())

    def _bind_client(self, client: "AsyncSQLiteClient | None") -> None:
        """Set the client and bind its single-call methods, or the closed-driver error when there is none."""
        self._client = client
        if client is None:
            self._fetch_dict = self._fetch_dicts = self._fetch_rows = _raise_closed
            self._fetch_structs = self._fetch_value = self._run_dml = _raise_closed
            return
        self._fetch_dict = client.fetch_dict
        self._fetch_dicts = client.fetch_dicts
        self._fetch_rows = client.fetch_rows
        self._fetch_structs = client.fetch_structs
        self._fetch_value = client.fetch_value
        self._run_dml = client.execute_dml

    def _create_client(self) -> "AsyncSQLiteClient":
        """Create a new native AsyncSQLiteClient handle."""
        native_mod = self._load_native_module()
        return cast("AsyncSQLiteClient", native_mod.AsyncSQLiteClient(**self._client_kwargs()))


class SyncSQLitePipeline(_SyncSQLPipelineBase[SyncSQLiteDriver]):
    """Synchronous delayed-commit query pipeline batching operations on `SyncSQLiteDriver`."""

    __slots__ = ()

    _savepoint_prefix = "_vtb_sp"
    _lazy_scope = False
    _release_savepoint_on_rollback = True
    _rollback_on_results_error = False
    _uses_raw_savepoint_sql = True

    _driver: SyncSQLiteDriver

    def __init__(self, driver: SyncSQLiteDriver) -> None:
        """Initialize a pipeline bound to the given SQLite driver."""
        super().__init__(driver)

    def _execute_batch(self, queued: list[_QueuedOp]) -> list[Any]:
        return self._driver.execute_pipeline([(kind, sql, params) for kind, sql, params, _ in queued])


class AsyncSQLitePipeline(_AsyncSQLPipelineBase[AsyncSQLiteDriver]):
    """Asynchronous delayed-commit query pipeline batching operations on `AsyncSQLiteDriver`."""

    __slots__ = ()

    _savepoint_prefix = "_vtb_sp"
    _lazy_scope = False
    _release_savepoint_on_rollback = True
    _rollback_on_results_error = False
    _uses_raw_savepoint_sql = True

    _driver: AsyncSQLiteDriver

    def __init__(self, driver: AsyncSQLiteDriver) -> None:
        """Initialize a pipeline bound to the given SQLite driver."""
        super().__init__(driver)

    async def _execute_batch(self, queued: list[_QueuedOp]) -> list[Any]:
        return await self._driver.execute_pipeline([(kind, sql, params) for kind, sql, params, _ in queued])
