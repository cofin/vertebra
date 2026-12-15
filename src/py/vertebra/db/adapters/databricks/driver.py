"""Synchronous and asynchronous pure-Rust Databricks SQL drivers."""

from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import suppress
from typing import TYPE_CHECKING, Any, ClassVar, Protocol, Self

from anyio import CancelScope

from vertebra._vertebra import ArrowCursor as _RustArrowCursor
from vertebra._vertebra import InterfaceError
from vertebra.db.adapters.databricks.config import DATABRICKS_DIALECT_TAG, DatabricksConfig
from vertebra.db.adapters.databricks.core import DatabricksCore
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor
from vertebra.db.driver._async import AsyncDatabaseDriver
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.db.driver._sync import SyncDatabaseDriver

if TYPE_CHECKING:
    from vertebra.db.driver._common import DriverBroker

__all__ = (
    "AsyncDatabricksClientProtocol",
    "AsyncDatabricksCursorProtocol",
    "AsyncDatabricksDriver",
    "SyncDatabricksClientProtocol",
    "SyncDatabricksCursorProtocol",
    "SyncDatabricksDriver",
    "_DatabricksDriverBase",
)


class _DatabricksDriverBase(CommonDriverMixin[DatabricksConfig]):
    """Shared dialect metadata, parameter encoding, and column description helpers for Databricks drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "databricks"
    dialect_tag: ClassVar[int] = DATABRICKS_DIALECT_TAG

    def __init__(
        self,
        config: DatabricksConfig,
        *,
        broker: "DriverBroker | None" = None,
    ) -> None:
        """Initialize shared Databricks driver state without performing network I/O."""
        super().__init__(config, broker=broker)

    def _lease_timeout_ms(self) -> int:
        """Return the broker lease wait timeout in milliseconds, defaulting to 30 seconds when unset."""
        timeout_s = self.config.acquire_timeout
        if timeout_s is None:
            return 30_000
        return int(float(timeout_s) * 1000)

    @staticmethod
    def _encode_parameters(
        parameters: str | Sequence[Any] | Mapping[str, Any] | None,
    ) -> str | None:
        """Encode positional, named, or pre-serialized parameters into Databricks JSON."""
        return DatabricksCore.encode_parameters_json(parameters)

    def _encode_for_cursor(
        self,
        sql: str,
        parameters: Any,
    ) -> tuple[str, str | None]:
        """Encode SQL and bound parameters for the native Databricks cursor callback."""
        return sql, DatabricksCore.encode_parameters_json(parameters)

    @staticmethod
    def _build_column_descriptions(
        result: Mapping[str, Any],
    ) -> tuple[tuple[str, str | None, None, None, None, None, bool | None], ...]:
        """Build PEP 249 7-tuple column descriptions from a native Databricks query result payload."""
        schema = result.get("schema")
        if schema:
            descriptions: list[tuple[str, str | None, None, None, None, None, bool | None]] = []
            for col in schema:
                if isinstance(col, Mapping):
                    name = str(col.get("name", ""))
                    raw_type = col.get("type_name")
                    type_name = str(raw_type) if raw_type is not None else None
                    raw_nullable = col.get("nullable")
                    nullable = bool(raw_nullable) if raw_nullable is not None else None
                    descriptions.append((name, type_name, None, None, None, None, nullable))
                else:
                    descriptions.append((str(col), None, None, None, None, None, None))
            return tuple(descriptions)
        columns = result.get("columns")
        if not columns:
            return ()
        return tuple((str(name), None, None, None, None, None, None) for name in columns)

    @classmethod
    def _extract_rows_and_columns(
        cls,
        result: Mapping[str, Any],
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Extract tuple rows and ordered column names from a native Databricks query result."""
        descriptions = cls._build_column_descriptions(result)
        column_names = tuple(desc[0] for desc in descriptions)
        raw_rows = result.get("rows")
        if not raw_rows:
            return [], column_names
        return [tuple(row) for row in raw_rows], column_names


class SyncDatabricksCursorProtocol(Protocol):
    """Structural protocol for synchronous Databricks PEP 249 cursors."""

    arraysize: int

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, bool | None], ...] | None:
        """Return PEP 249 column descriptions for the current result set, or ``None``."""
        ...

    @property
    def rowcount(self) -> int:
        """Return the affected or buffered row count of the last statement, or ``-1``."""
        ...

    @property
    def lastrowid(self) -> int | None:
        """Return ``None`` (Databricks does not report last insert rowids)."""
        ...

    @property
    def query_metadata(self) -> Mapping[str, Any] | None:
        """Return execution metadata for the last executed statement, or ``None``."""
        ...

    @property
    def statement_id(self) -> str | None:
        """Return the server-assigned identifier of the last executed statement, or ``None``."""
        ...

    @property
    def closed(self) -> bool:
        """Return whether the cursor has been closed."""
        ...

    def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any:
        """Execute a statement synchronously and buffer its result set."""
        ...

    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> Any:
        """Execute a statement for each parameter set in sequence."""
        ...

    def fetchone(self) -> tuple[Any, ...] | None:
        """Return the next buffered row tuple, or ``None`` when exhausted."""
        ...

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return up to ``size`` buffered row tuples."""
        ...

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return every remaining buffered row tuple."""
        ...

    def cancel(self) -> None:
        """Cancel the cursor's active statement, if any."""
        ...

    def close(self) -> None:
        """Close the cursor and release buffered rows."""
        ...

    def __iter__(self) -> Iterator[tuple[Any, ...]]:
        """Return this cursor as a row iterator."""
        ...

    def __next__(self) -> tuple[Any, ...]:
        """Return the next buffered row or raise ``StopIteration``."""
        ...


class SyncDatabricksClientProtocol(Protocol):
    """Structural protocol for synchronous Databricks native clients and test doubles."""

    def query(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        byte_limit: int | None = None,
        row_limit: int | None = None,
    ) -> Mapping[str, Any]:
        """Execute a statement synchronously and return columns, schema, rows, and metadata."""
        ...

    def query_arrow(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        byte_limit: int | None = None,
        row_limit: int | None = None,
    ) -> _RustArrowCursor | ArrowCursor:
        """Execute a statement synchronously and return an ``ArrowCursor``."""
        ...

    def fetch_rows(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[tuple[Any, ...]]:
        """Execute a query synchronously and return decoded row tuples."""
        ...

    def fetch_dicts(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        """Execute a query synchronously and return row dictionaries."""
        ...

    def fetch_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Any:
        """Execute a query synchronously and return the first scalar column, or ``None``."""
        ...

    def execute_dml(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> tuple[int, Any]:
        """Execute a DML or DDL statement synchronously and return ``(affected_rows, None)``."""
        ...

    def cancel(self, statement_id: str | None = None) -> None:
        """Cancel the active statement or the explicitly named ``statement_id``."""
        ...

    def attach_lease(self, release: Callable[[], None]) -> None:
        """Attach a shared-memory broker lease release callback."""
        ...

    def cursor(
        self,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> SyncDatabricksCursorProtocol:
        """Create a synchronous PEP 249 cursor backed by this client."""
        ...

    def close(self) -> None:
        """Close the client handle and release any attached broker lease."""
        ...


class SyncDatabricksDriver(_DatabricksDriverBase, SyncDatabaseDriver[DatabricksConfig]):
    """Synchronous pure-Rust Databricks SQL driver backed by ``vertebra._databricks``."""

    __slots__ = ("_client",)

    _client: SyncDatabricksClientProtocol | None

    def __init__(
        self,
        config: DatabricksConfig,
        *,
        broker: "DriverBroker | None" = None,
        client: SyncDatabricksClientProtocol | None = None,
    ) -> None:
        """Initialize a synchronous Databricks driver without performing network I/O."""
        super().__init__(config, broker=broker)
        self._client = client

    def connect(self) -> Self:
        """Ensure the underlying native ``SyncDatabricksClient`` is initialized."""
        self._ensure_client()
        return self

    def close(self) -> None:
        """Close the native Databricks client idempotently and release references."""
        client = self._client
        self._client = None
        self._closed = True
        if client is not None:
            client.close()

    def cursor(
        self,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        lazy_begin: bool = False,
    ) -> SyncDatabricksCursorProtocol:
        """Create a synchronous PEP 249 cursor backed by this driver's native client."""
        return self._ensure_client().cursor(
            catalog=catalog,
            schema=schema,
            wait_timeout_secs=wait_timeout_secs,
            query_timeout_ms=query_timeout_ms,
            disposition=disposition,
            param_encoder=self._encode_for_cursor,
            lazy_begin=lazy_begin,
        )

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return the affected row count."""
        rowcount, _ = self.execute_dml(
            sql,
            parameters,
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
            **kwargs,
        )
        return rowcount

    def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        **kwargs: Any,
    ) -> tuple[int, Any]:
        """Execute a DML or DDL statement via the native client and return ``(rowcount, lastrowid)``."""
        _ = kwargs
        client = self._ensure_client()
        return client.execute_dml(
            sql,
            parameters_json=self._encode_parameters(parameters),
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
        )

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        byte_limit: int | None = None,
        row_limit: int | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query and return ``(tuple_rows, column_names)``."""
        _ = kwargs
        client = self._ensure_client()
        raw = client.query(
            sql,
            parameters_json=self._encode_parameters(parameters),
            catalog=catalog,
            schema=schema,
            wait_timeout_secs=wait_timeout_secs,
            query_timeout_ms=query_timeout_ms,
            disposition=disposition,
            byte_limit=byte_limit,
            row_limit=row_limit,
        )
        return self._extract_rows_and_columns(raw)

    def fetch_rows(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[tuple[Any, ...]]:
        """Execute a query and return decoded tuple rows directly from the native client."""
        client = self._ensure_client()
        return client.fetch_rows(
            sql,
            parameters_json=self._encode_parameters(parameters),
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
        )

    def fetch_dicts(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        """Execute a query and return row dictionaries directly from the native client."""
        client = self._ensure_client()
        return client.fetch_dicts(
            sql,
            parameters_json=self._encode_parameters(parameters),
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
        )

    def fetch_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Any:
        """Execute a query and return the first scalar column, or ``None`` when empty."""
        client = self._ensure_client()
        return client.fetch_value(
            sql,
            parameters_json=self._encode_parameters(parameters),
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
        )

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        byte_limit: int | None = None,
        row_limit: int | None = None,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query and stream results into a zero-copy ``ArrowCursor``."""
        _ = (threshold_rows, kwargs)
        client = self._ensure_client()
        raw = client.query_arrow(
            sql,
            parameters_json=self._encode_parameters(parameters),
            catalog=catalog,
            schema=schema,
            wait_timeout_secs=wait_timeout_secs,
            query_timeout_ms=query_timeout_ms,
            disposition=disposition,
            byte_limit=byte_limit,
            row_limit=row_limit,
        )
        if isinstance(raw, ArrowCursor):
            return raw
        return ArrowCursor(raw)

    def cancel(self, statement_id: str | None = None) -> None:
        """Cancel an in-flight statement, or act as a no-op when no client is initialized."""
        client = self._client
        if client is None:
            return
        client.cancel(statement_id)

    def _ensure_client(self) -> SyncDatabricksClientProtocol:
        """Return the open native client, creating it lazily and attaching a checkout lease if configured."""
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)
        if self._client is None:
            created: SyncDatabricksClientProtocol = DatabricksCore.create_sync_rust_client(self.config)
            if self._broker is not None:
                try:
                    self._attach_checkout_lease(created)
                except BaseException:
                    with suppress(Exception):
                        created.close()
                    raise
            self._client = created
        return self._client


class AsyncDatabricksCursorProtocol(Protocol):
    """Structural protocol for asynchronous Databricks PEP 249 cursors."""

    arraysize: int

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, bool | None], ...] | None:
        """Return PEP 249 column descriptions for the current result set, or ``None``."""
        ...

    @property
    def rowcount(self) -> int:
        """Return the affected or buffered row count of the last statement, or ``-1``."""
        ...

    @property
    def lastrowid(self) -> int | None:
        """Return ``None`` (Databricks does not report last insert rowids)."""
        ...

    @property
    def query_metadata(self) -> Mapping[str, Any] | None:
        """Return execution metadata for the last executed statement, or ``None``."""
        ...

    @property
    def statement_id(self) -> str | None:
        """Return the server-assigned identifier of the last executed statement, or ``None``."""
        ...

    @property
    def closed(self) -> bool:
        """Return whether the cursor has been closed."""
        ...

    def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Awaitable[Any]:
        """Execute a statement asynchronously and buffer its result set."""
        ...

    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> Awaitable[Any]:
        """Execute a statement for each parameter set asynchronously."""
        ...

    def fetchone(self) -> Awaitable[tuple[Any, ...] | None]:
        """Return the next buffered row tuple asynchronously, or ``None`` when exhausted."""
        ...

    def fetchmany(self, size: int | None = None) -> Awaitable[list[tuple[Any, ...]]]:
        """Return up to ``size`` buffered row tuples asynchronously."""
        ...

    def fetchall(self) -> Awaitable[list[tuple[Any, ...]]]:
        """Return every remaining buffered row tuple asynchronously."""
        ...

    def cancel(self) -> Awaitable[None]:
        """Cancel the cursor's active statement asynchronously, if any."""
        ...

    def close(self) -> Awaitable[None]:
        """Close the cursor and release buffered rows asynchronously."""
        ...

    def __aiter__(self) -> AsyncIterator[tuple[Any, ...]]:
        """Return this cursor as an asynchronous row iterator."""
        ...

    def __anext__(self) -> Awaitable[tuple[Any, ...]]:
        """Return the next buffered row asynchronously or raise ``StopAsyncIteration``."""
        ...


class AsyncDatabricksClientProtocol(Protocol):
    """Structural protocol for asynchronous Databricks native clients and test doubles."""

    def query(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        byte_limit: int | None = None,
        row_limit: int | None = None,
    ) -> Awaitable[Mapping[str, Any]]:
        """Execute a statement asynchronously and return columns, schema, rows, and metadata."""
        ...

    def query_arrow(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        byte_limit: int | None = None,
        row_limit: int | None = None,
    ) -> Awaitable[_RustArrowCursor | ArrowCursor]:
        """Execute a statement asynchronously and return an ``ArrowCursor``."""
        ...

    def fetch_rows(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Awaitable[list[tuple[Any, ...]]]:
        """Execute a query asynchronously and return decoded row tuples."""
        ...

    def fetch_dicts(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Awaitable[list[dict[str, Any]]]:
        """Execute a query asynchronously and return row dictionaries."""
        ...

    def fetch_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Awaitable[Any]:
        """Execute a query asynchronously and return the first scalar column, or ``None``."""
        ...

    def execute_dml(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Awaitable[tuple[int, Any]]:
        """Execute a DML or DDL statement asynchronously and return ``(affected_rows, None)``."""
        ...

    def cancel(self, statement_id: str | None = None) -> Awaitable[None]:
        """Cancel the active statement or the explicitly named ``statement_id`` asynchronously."""
        ...

    def attach_lease(self, release: Callable[[], None]) -> None:
        """Attach a shared-memory broker lease release callback."""
        ...

    def cursor(
        self,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> AsyncDatabricksCursorProtocol:
        """Create an asynchronous PEP 249 cursor backed by this client."""
        ...

    def close(self) -> Awaitable[None]:
        """Close the client handle asynchronously and release any attached broker lease."""
        ...


class AsyncDatabricksDriver(_DatabricksDriverBase, AsyncDatabaseDriver[DatabricksConfig]):
    """Asynchronous pure-Rust Databricks SQL driver backed by ``vertebra._databricks``."""

    __slots__ = ("_client",)

    _client: AsyncDatabricksClientProtocol | None

    def __init__(
        self,
        config: DatabricksConfig,
        *,
        broker: "DriverBroker | None" = None,
        client: AsyncDatabricksClientProtocol | None = None,
    ) -> None:
        """Initialize an asynchronous Databricks driver without performing network I/O."""
        super().__init__(config, broker=broker)
        self._client = client

    async def connect(self) -> Self:
        """Ensure the underlying native ``AsyncDatabricksClient`` is initialized."""
        await self._ensure_client()
        return self

    async def close(self) -> None:
        """Close the native Databricks client idempotently and release references."""
        client = self._client
        self._client = None
        self._closed = True
        if client is not None:
            await client.close()

    async def cursor(
        self,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        lazy_begin: bool = False,
    ) -> AsyncDatabricksCursorProtocol:
        """Create an asynchronous PEP 249 cursor backed by this driver's native client."""
        client = await self._ensure_client()
        return client.cursor(
            catalog=catalog,
            schema=schema,
            wait_timeout_secs=wait_timeout_secs,
            query_timeout_ms=query_timeout_ms,
            disposition=disposition,
            param_encoder=self._encode_for_cursor,
            lazy_begin=lazy_begin,
        )

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement asynchronously and return the affected row count."""
        rowcount, _ = await self.execute_dml(
            sql,
            parameters,
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
            **kwargs,
        )
        return rowcount

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        **kwargs: Any,
    ) -> tuple[int, Any]:
        """Execute a DML or DDL statement asynchronously and return ``(rowcount, lastrowid)``."""
        _ = kwargs
        client = await self._ensure_client()
        return await client.execute_dml(
            sql,
            parameters_json=self._encode_parameters(parameters),
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
        )

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        byte_limit: int | None = None,
        row_limit: int | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query asynchronously and return ``(tuple_rows, column_names)``."""
        _ = kwargs
        client = await self._ensure_client()
        raw = await client.query(
            sql,
            parameters_json=self._encode_parameters(parameters),
            catalog=catalog,
            schema=schema,
            wait_timeout_secs=wait_timeout_secs,
            query_timeout_ms=query_timeout_ms,
            disposition=disposition,
            byte_limit=byte_limit,
            row_limit=row_limit,
        )
        return self._extract_rows_and_columns(raw)

    async def fetch_rows(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[tuple[Any, ...]]:
        """Execute a query asynchronously and return decoded tuple rows directly from the native client."""
        client = await self._ensure_client()
        return await client.fetch_rows(
            sql,
            parameters_json=self._encode_parameters(parameters),
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
        )

    async def fetch_dicts(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        """Execute a query asynchronously and return row dictionaries directly from the native client."""
        client = await self._ensure_client()
        return await client.fetch_dicts(
            sql,
            parameters_json=self._encode_parameters(parameters),
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
        )

    async def fetch_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Any:
        """Execute a query asynchronously and return the first scalar column, or ``None`` when empty."""
        client = await self._ensure_client()
        return await client.fetch_value(
            sql,
            parameters_json=self._encode_parameters(parameters),
            catalog=catalog,
            schema=schema,
            query_timeout_ms=query_timeout_ms,
        )

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        catalog: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        disposition: str | None = None,
        byte_limit: int | None = None,
        row_limit: int | None = None,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query asynchronously and stream results into a zero-copy ``ArrowCursor``."""
        _ = (threshold_rows, kwargs)
        client = await self._ensure_client()
        raw = await client.query_arrow(
            sql,
            parameters_json=self._encode_parameters(parameters),
            catalog=catalog,
            schema=schema,
            wait_timeout_secs=wait_timeout_secs,
            query_timeout_ms=query_timeout_ms,
            disposition=disposition,
            byte_limit=byte_limit,
            row_limit=row_limit,
        )
        if isinstance(raw, ArrowCursor):
            return raw
        return ArrowCursor(raw)

    async def cancel(self, statement_id: str | None = None) -> None:
        """Cancel an in-flight statement asynchronously, or act as a no-op when no client is initialized."""
        client = self._client
        if client is None:
            return
        await client.cancel(statement_id)

    async def _ensure_client(self) -> AsyncDatabricksClientProtocol:
        """Return the open native client, creating it lazily and attaching a checkout lease if configured."""
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)
        if self._client is None:
            created: AsyncDatabricksClientProtocol = DatabricksCore.create_async_rust_client(self.config)
            if self._broker is not None:
                try:
                    await self._attach_checkout_lease_async(created)
                except BaseException:
                    with CancelScope(shield=True), suppress(Exception):
                        await created.close()
                    raise
            self._client = created
        return self._client
