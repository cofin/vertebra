"""Type stubs for the ``vertebra.db.adapters.snowflake._native`` native extension module."""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Self, TypedDict, final, type_check_only

from vertebra._vertebra import ArrowCursor, RawJsonResponse, RawMsgPackResponse

@type_check_only
class SnowflakeColumnSchema(TypedDict):
    """Snowflake query result column schema descriptor."""

    name: str
    """Output column name."""
    type_name: str
    """Normalized Snowflake SQL type name (for example ``FIXED`` or ``TEXT``)."""
    scale: int | None
    """Declared numeric scale when applicable."""
    precision: int | None
    """Declared numeric precision when applicable."""
    length: int | None
    """Declared character length when applicable."""
    byte_length: int | None
    """Declared byte length when applicable."""
    nullable: bool
    """Whether the column accepts null values."""
    database: str | None
    """Source database name, if reported."""
    schema: str | None
    """Source schema name, if reported."""
    table: str | None
    """Source table name, if reported."""

@type_check_only
class SnowflakeQueryMetadata(TypedDict):
    """Snowflake statement execution metadata payload."""

    statement_handle: str | None
    """Server-assigned Snowflake statement handle, if available."""
    total_rows: int
    """Total rows reported for the statement result."""
    format: str
    """Effective result payload format (for example ``arrow`` or ``jsonv2``)."""
    partition_count: int
    """Number of result partitions returned for the statement."""
    num_dml_affected_rows: int | None
    """Number of rows affected by a DML statement, if reported."""
    sql_state: str | None
    """Snowflake SQLSTATE string, if reported."""

@type_check_only
class SnowflakeQueryResult(TypedDict):
    """Snowflake query execution payload."""

    columns: list[str]
    """Ordered output column names."""
    schema: list[SnowflakeColumnSchema]
    """Column schema descriptors for the result set."""
    rows: list[tuple[Any, ...]]
    """Decoded tabular result rows."""
    metadata: SnowflakeQueryMetadata
    """Statement execution metadata."""

__version__: str
FREE_THREADED: bool
GIL_USED: bool

__all__ = [
    "FREE_THREADED",
    "GIL_USED",
    "AsyncSnowflakeClient",
    "AsyncSnowflakeCursor",
    "SyncSnowflakeClient",
    "SyncSnowflakeCursor",
    "__version__",
]

@final
class SyncSnowflakeCursor:
    """Synchronous PEP 249 cursor backed by a native Snowflake client."""

    arraysize: int

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, bool | None], ...] | None:
        """Return PEP 249 column descriptions for the current result set, or ``None``."""
    @property
    def rowcount(self) -> int:
        """Return the affected or buffered row count of the last statement, or ``-1``."""
    @property
    def lastrowid(self) -> int | None:
        """Return ``None`` (Snowflake does not report last insert rowids)."""
    @property
    def query_metadata(self) -> SnowflakeQueryMetadata | None:
        """Return execution metadata for the last executed statement, or ``None``."""
    @property
    def statement_handle(self) -> str | None:
        """Return the server-assigned statement handle of the last executed statement, or ``None``."""
    @property
    def closed(self) -> bool:
        """Return whether the cursor has been closed."""
    def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Self:
        """Execute a statement synchronously and buffer its result set."""
    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> Self:
        """Execute a statement for each parameter set in sequence and sum row counts."""
    def fetchone(self) -> tuple[Any, ...] | None:
        """Return the next buffered row tuple, or ``None`` when exhausted."""
    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return up to ``size`` buffered row tuples, defaulting to ``arraysize``."""
    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return all remaining buffered row tuples."""
    def cancel(self) -> None:
        """Cancel the cursor's active server-side statement, if any."""
    def close(self) -> None:
        """Close the cursor idempotently and release buffered rows."""
    def setinputsizes(self, sizes: Sequence[Any]) -> None:
        """PEP 249 no-op input size hint hook."""
    def setoutputsize(self, size: int, column: int | None = None) -> None:
        """PEP 249 no-op output size hint hook."""
    def __enter__(self) -> Self:
        """Enter a context manager block returning this cursor."""
    def __exit__(
        self,
        exc_type: object = None,
        exc_val: object = None,
        exc_tb: object = None,
    ) -> bool:
        """Close the cursor on context manager exit."""
    def __iter__(self) -> Self:
        """Return this cursor as a row iterator."""
    def __next__(self) -> tuple[Any, ...]:
        """Return the next buffered row or raise ``StopIteration``."""

@final
class AsyncSnowflakeCursor:
    """Asynchronous PEP 249 cursor backed by a native Snowflake client."""

    arraysize: int

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, bool | None], ...] | None:
        """Return PEP 249 column descriptions for the current result set, or ``None``."""
    @property
    def rowcount(self) -> int:
        """Return the affected or buffered row count of the last statement, or ``-1``."""
    @property
    def lastrowid(self) -> int | None:
        """Return ``None`` (Snowflake does not report last insert rowids)."""
    @property
    def query_metadata(self) -> SnowflakeQueryMetadata | None:
        """Return execution metadata for the last executed statement, or ``None``."""
    @property
    def statement_handle(self) -> str | None:
        """Return the server-assigned statement handle of the last executed statement, or ``None``."""
    @property
    def closed(self) -> bool:
        """Return whether the cursor has been closed."""
    def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Awaitable[Self]:
        """Execute a statement asynchronously and buffer its result set."""
    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> Awaitable[Self]:
        """Execute a statement for each parameter set asynchronously and sum row counts."""
    def fetchone(self) -> Awaitable[tuple[Any, ...] | None]:
        """Return the next buffered row tuple asynchronously, or ``None`` when exhausted."""
    def fetchmany(self, size: int | None = None) -> Awaitable[list[tuple[Any, ...]]]:
        """Return up to ``size`` buffered row tuples asynchronously, defaulting to ``arraysize``."""
    def fetchall(self) -> Awaitable[list[tuple[Any, ...]]]:
        """Return all remaining buffered row tuples asynchronously."""
    def cancel(self) -> Awaitable[None]:
        """Cancel the cursor's active server-side statement asynchronously, if any."""
    def close(self) -> Awaitable[None]:
        """Close the cursor idempotently and release buffered rows asynchronously."""
    def setinputsizes(self, sizes: Sequence[Any]) -> None:
        """PEP 249 no-op input size hint hook."""
    def setoutputsize(self, size: int, column: int | None = None) -> None:
        """PEP 249 no-op output size hint hook."""
    def __aenter__(self) -> Awaitable[Self]:
        """Enter an async context manager block returning this cursor."""
    def __aexit__(
        self,
        exc_type: object = None,
        exc_val: object = None,
        exc_tb: object = None,
    ) -> Awaitable[bool]:
        """Close the cursor on async context manager exit."""
    def __aiter__(self) -> Self:
        """Return this cursor as an asynchronous row iterator."""
    def __anext__(self) -> Awaitable[tuple[Any, ...]]:
        """Return the next buffered row asynchronously or raise ``StopAsyncIteration``."""

@final
class SyncSnowflakeClient:
    """Synchronous pure-Rust Snowflake SQL client over REST v2 and Arrow IPC."""

    def __new__(
        cls,
        account: str,
        *,
        user: str | None = None,
        password: str | None = None,
        passcode: str | None = None,
        authenticator: str | None = None,
        private_key_pem: bytes | str | None = None,
        private_key_passphrase: str | None = None,
        token: str | None = None,
        token_type: str = "auto",
        token_provider: Callable[[bool], str] | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        host: str | None = None,
        wait_timeout_secs: int = 30,
        query_timeout_ms: int | None = None,
        ca_pem: bytes | None = None,
        tls_profile: str = "compatible",
        user_agent: str | None = None,
        session_parameters_json: str | None = None,
        max_decompressed_chunk_bytes: int | None = None,
        prefetch_concurrency: int | None = None,
    ) -> Self:
        """Initialize a synchronous Snowflake SQL client handle."""
    @property
    def account(self) -> str:
        """Return the normalized Snowflake account identifier."""
    @property
    def base_url(self) -> str:
        """Return the resolved Snowflake REST API base URL."""
    @property
    def warehouse(self) -> str | None:
        """Return the default virtual warehouse, if configured."""
    @property
    def role(self) -> str | None:
        """Return the default Snowflake role, if configured."""
    @property
    def database(self) -> str | None:
        """Return the default Snowflake database, if configured."""
    @property
    def schema(self) -> str | None:
        """Return the default Snowflake schema, if configured."""
    @property
    def closed(self) -> bool:
        """Return whether the client has been closed."""
    def query(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
    ) -> SnowflakeQueryResult:
        """Execute a statement synchronously and return columns, schema, rows, and metadata."""
    def query_arrow(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        threshold_rows: int | None = None,
    ) -> ArrowCursor:
        """Execute a statement synchronously and stream results into a zero-copy ``ArrowCursor``."""
    def fetch_rows(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[tuple[Any, ...]]:
        """Execute a query synchronously and return decoded row tuples."""
    def fetch_dicts(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        """Execute a query synchronously and return row dictionaries keyed by column name."""
    def fetch_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Any:
        """Execute a query synchronously and return the first column of the first row, or ``None``."""
    def fetch_json_bytes(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        status: int = 200,
    ) -> RawJsonResponse: ...
    def fetch_msgpack_bytes(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        status: int = 200,
    ) -> RawMsgPackResponse: ...
    def fetch_raw_json_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        status: int = 200,
    ) -> RawJsonResponse | None: ...
    def execute_dml(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> tuple[int, Any]:
        """Execute a DML or DDL statement synchronously and return ``(affected_rows, None)``."""
    def ping(self) -> bool:
        """Verify Snowflake connectivity synchronously."""
    def cancel(self, statement_handle: str | None = None) -> None:
        """Cancel the active statement or the explicitly named ``statement_handle``."""
    def attach_lease(self, release: Callable[[], None]) -> None:
        """Attach a shared-memory broker lease release callback to this client."""
    def close(self) -> None:
        """Close the client handle and release any attached broker lease."""
    def cursor(
        self,
        *,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> SyncSnowflakeCursor:
        """Create a synchronous PEP 249 cursor backed by this client."""

@final
class AsyncSnowflakeClient:
    """Asynchronous pure-Rust Snowflake SQL client over REST v2 and Arrow IPC."""

    def __new__(
        cls,
        account: str,
        *,
        user: str | None = None,
        password: str | None = None,
        passcode: str | None = None,
        authenticator: str | None = None,
        private_key_pem: bytes | str | None = None,
        private_key_passphrase: str | None = None,
        token: str | None = None,
        token_type: str = "auto",
        token_provider: Callable[[bool], str] | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        host: str | None = None,
        wait_timeout_secs: int = 30,
        query_timeout_ms: int | None = None,
        ca_pem: bytes | None = None,
        tls_profile: str = "compatible",
        user_agent: str | None = None,
        session_parameters_json: str | None = None,
        max_decompressed_chunk_bytes: int | None = None,
        prefetch_concurrency: int | None = None,
    ) -> Self:
        """Initialize an asynchronous Snowflake SQL client handle."""
    @property
    def account(self) -> str:
        """Return the normalized Snowflake account identifier."""
    @property
    def base_url(self) -> str:
        """Return the resolved Snowflake REST API base URL."""
    @property
    def warehouse(self) -> str | None:
        """Return the default virtual warehouse, if configured."""
    @property
    def role(self) -> str | None:
        """Return the default Snowflake role, if configured."""
    @property
    def database(self) -> str | None:
        """Return the default Snowflake database, if configured."""
    @property
    def schema(self) -> str | None:
        """Return the default Snowflake schema, if configured."""
    @property
    def closed(self) -> bool:
        """Return whether the client has been closed."""
    def query(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
    ) -> Awaitable[SnowflakeQueryResult]:
        """Execute a statement asynchronously and return columns, schema, rows, and metadata."""
    def query_arrow(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        threshold_rows: int | None = None,
    ) -> Awaitable[ArrowCursor]:
        """Execute a statement asynchronously and stream results into a zero-copy ``ArrowCursor``."""
    def fetch_rows(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Awaitable[list[tuple[Any, ...]]]:
        """Execute a query asynchronously and return decoded row tuples."""
    def fetch_dicts(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Awaitable[list[dict[str, Any]]]:
        """Execute a query asynchronously and return row dictionaries keyed by column name."""
    def fetch_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Awaitable[Any]:
        """Execute a query asynchronously and return the first column of the first row, or ``None``."""
    def fetch_json_bytes(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        status: int = 200,
    ) -> Awaitable[RawJsonResponse]: ...
    def fetch_msgpack_bytes(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        status: int = 200,
    ) -> Awaitable[RawMsgPackResponse]: ...
    def fetch_raw_json_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        status: int = 200,
    ) -> Awaitable[RawJsonResponse | None]: ...
    def execute_dml(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Awaitable[tuple[int, Any]]:
        """Execute a DML or DDL statement asynchronously and return ``(affected_rows, None)``."""
    def ping(self) -> Awaitable[bool]:
        """Verify Snowflake connectivity asynchronously."""
    def cancel(self, statement_handle: str | None = None) -> Awaitable[None]:
        """Cancel the active statement or the explicitly named ``statement_handle`` asynchronously."""
    def attach_lease(self, release: Callable[[], None]) -> None:
        """Attach a shared-memory broker lease release callback to this client."""
    def close(self) -> Awaitable[None]:
        """Close the client handle asynchronously and release any attached broker lease."""
    def cursor(
        self,
        *,
        warehouse: str | None = None,
        role: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        wait_timeout_secs: int | None = None,
        query_timeout_ms: int | None = None,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> AsyncSnowflakeCursor:
        """Create an asynchronous PEP 249 cursor backed by this client."""
