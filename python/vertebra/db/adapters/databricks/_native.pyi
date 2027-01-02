"""Type stubs for the ``vertebra.db.adapters.databricks._native`` native extension module."""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Self, TypedDict, final, type_check_only

from vertebra._vertebra import ArrowCursor, RawJsonResponse, RawMsgPackResponse

@type_check_only
class DatabricksColumnSchema(TypedDict):
    """Databricks query result column schema descriptor."""

    name: str
    """Output column name."""
    type_name: str
    """Normalized Spark SQL type name (for example ``INT`` or ``STRING``)."""
    type_text: str
    """Full Spark SQL type declaration text."""
    position: int
    """Zero-based ordinal position in the result set."""
    type_precision: int | None
    """Declared numeric precision when applicable."""
    type_scale: int | None
    """Declared numeric scale when applicable."""
    nullable: bool
    """Whether the column accepts null values."""

@type_check_only
class DatabricksQueryMetadata(TypedDict):
    """Databricks statement execution metadata payload."""

    statement_id: str | None
    """Server-assigned statement or operation identifier, if available."""
    total_rows: int
    """Total rows reported for the statement result."""
    total_byte_count: int | None
    """Total serialized byte size reported by the manifest, if available."""
    truncated: bool
    """Whether the result set was truncated by server limits."""
    disposition: str
    """Effective result disposition (for example ``EXTERNAL_LINKS`` or ``INLINE``)."""
    format: str
    """Effective result payload format (for example ``ARROW_STREAM`` or ``JSON_ARRAY``)."""
    compression: str | None
    """Effective result compression codec, if any."""
    num_dml_affected_rows: int | None
    """Number of rows affected by a DML statement, if reported."""

@type_check_only
class DatabricksQueryResult(TypedDict):
    """Databricks query execution payload."""

    columns: list[str]
    """Ordered output column names."""
    schema: list[DatabricksColumnSchema]
    """Column schema descriptors for the result set."""
    rows: list[tuple[Any, ...]]
    """Decoded tabular result rows."""
    metadata: DatabricksQueryMetadata
    """Statement execution metadata."""

__version__: str
FREE_THREADED: bool
GIL_USED: bool

__all__ = [
    "FREE_THREADED",
    "GIL_USED",
    "AsyncDatabricksClient",
    "AsyncDatabricksCursor",
    "SyncDatabricksClient",
    "SyncDatabricksCursor",
    "__version__",
    "broker_engine_capsule",
]

def broker_engine_capsule() -> object: ...

@final
class SyncDatabricksCursor:
    """Synchronous PEP 249 cursor backed by a native Databricks client."""

    arraysize: int

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, bool | None], ...] | None:
        """Return PEP 249 column descriptions for the current result set, or ``None``."""
    @property
    def rowcount(self) -> int:
        """Return the affected or buffered row count of the last statement, or ``-1``."""
    @property
    def lastrowid(self) -> int | None:
        """Return ``None`` (Databricks does not report last insert rowids)."""
    @property
    def query_metadata(self) -> DatabricksQueryMetadata | None:
        """Return execution metadata for the last executed statement, or ``None``."""
    @property
    def statement_id(self) -> str | None:
        """Return the server-assigned identifier of the last executed statement, or ``None``."""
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
class AsyncDatabricksCursor:
    """Asynchronous PEP 249 cursor backed by a native Databricks client."""

    arraysize: int

    @property
    def description(self) -> tuple[tuple[str, str, None, None, None, None, bool | None], ...] | None:
        """Return PEP 249 column descriptions for the current result set, or ``None``."""
    @property
    def rowcount(self) -> int:
        """Return the affected or buffered row count of the last statement, or ``-1``."""
    @property
    def lastrowid(self) -> int | None:
        """Return ``None`` (Databricks does not report last insert rowids)."""
    @property
    def query_metadata(self) -> DatabricksQueryMetadata | None:
        """Return execution metadata for the last executed statement, or ``None``."""
    @property
    def statement_id(self) -> str | None:
        """Return the server-assigned identifier of the last executed statement, or ``None``."""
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
class SyncDatabricksClient:
    """Synchronous pure-Rust Databricks SQL client over REST v2.0 and HiveServer2 Thrift."""

    def __new__(
        cls,
        host: str,
        http_path: str = "",
        *,
        token: str | None = None,
        token_provider: Callable[[bool], str] | None = None,
        warehouse_id: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        protocol: str = "auto",
        wait_timeout_secs: int = 30,
        query_timeout_ms: int | None = None,
        disposition: str = "external_links",
        ca_pem: bytes | None = None,
        user_agent: str | None = None,
        client_cert_pem: bytes | str | None = None,
        client_key_pem: bytes | str | None = None,
        tls_profile: str = "compatible",
    ) -> Self:
        """Initialize a synchronous Databricks SQL client handle."""
    @property
    def host(self) -> str:
        """Return the normalized Databricks workspace base URL."""
    @property
    def http_path(self) -> str:
        """Return the normalized SQL warehouse or cluster HTTP path."""
    @property
    def warehouse_id(self) -> str | None:
        """Return the resolved SQL warehouse identifier, if any."""
    @property
    def protocol(self) -> str:
        """Return the active wire protocol (``rest`` or ``thrift``)."""
    @property
    def closed(self) -> bool:
        """Return whether the client has been closed."""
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
    ) -> DatabricksQueryResult:
        """Execute a statement synchronously and return columns, schema, rows, and metadata."""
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
    ) -> ArrowCursor:
        """Execute a statement synchronously and stream results into a zero-copy ``ArrowCursor``."""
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
    def fetch_json_bytes(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        status: int = 200,
    ) -> RawJsonResponse: ...
    def fetch_msgpack_bytes(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        status: int = 200,
    ) -> RawMsgPackResponse: ...
    def fetch_raw_json_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        status: int = 200,
    ) -> RawJsonResponse | None: ...
    def fetch_dicts(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        """Execute a query synchronously and return row dictionaries keyed by column name."""
    def fetch_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Any:
        """Execute a query synchronously and return the first column of the first row, or ``None``."""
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
    def cancel(self, statement_id: str | None = None) -> None:
        """Cancel the active statement or the explicitly named ``statement_id``."""
    def attach_lease(self, release: Callable[[], None]) -> None:
        """Attach a shared-memory broker lease release callback to this client."""
    def close(self) -> None:
        """Close the client handle and release any attached broker lease."""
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
    ) -> SyncDatabricksCursor:
        """Create a synchronous PEP 249 cursor backed by this client."""

@final
class AsyncDatabricksClient:
    """Asynchronous pure-Rust Databricks SQL client over REST v2.0 and HiveServer2 Thrift."""

    def __new__(
        cls,
        host: str,
        http_path: str = "",
        *,
        token: str | None = None,
        token_provider: Callable[[bool], str] | None = None,
        warehouse_id: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        protocol: str = "auto",
        wait_timeout_secs: int = 30,
        query_timeout_ms: int | None = None,
        disposition: str = "external_links",
        ca_pem: bytes | None = None,
        user_agent: str | None = None,
        client_cert_pem: bytes | str | None = None,
        client_key_pem: bytes | str | None = None,
        tls_profile: str = "compatible",
    ) -> Self:
        """Initialize an asynchronous Databricks SQL client handle."""
    @property
    def host(self) -> str:
        """Return the normalized Databricks workspace base URL."""
    @property
    def http_path(self) -> str:
        """Return the normalized SQL warehouse or cluster HTTP path."""
    @property
    def warehouse_id(self) -> str | None:
        """Return the resolved SQL warehouse identifier, if any."""
    @property
    def protocol(self) -> str:
        """Return the active wire protocol (``rest`` or ``thrift``)."""
    @property
    def closed(self) -> bool:
        """Return whether the client has been closed."""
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
    ) -> Awaitable[DatabricksQueryResult]:
        """Execute a statement asynchronously and return columns, schema, rows, and metadata."""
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
    ) -> Awaitable[ArrowCursor]:
        """Execute a statement asynchronously and stream results into a zero-copy ``ArrowCursor``."""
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
    def fetch_json_bytes(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        status: int = 200,
    ) -> Awaitable[RawJsonResponse]: ...
    def fetch_msgpack_bytes(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        status: int = 200,
    ) -> Awaitable[RawMsgPackResponse]: ...
    def fetch_raw_json_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
        status: int = 200,
    ) -> Awaitable[RawJsonResponse | None]: ...
    def fetch_dicts(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Awaitable[list[dict[str, Any]]]:
        """Execute a query asynchronously and return row dictionaries keyed by column name."""
    def fetch_value(
        self,
        sql: str,
        *,
        parameters_json: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        query_timeout_ms: int | None = None,
    ) -> Awaitable[Any]:
        """Execute a query asynchronously and return the first column of the first row, or ``None``."""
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
    def cancel(self, statement_id: str | None = None) -> Awaitable[None]:
        """Cancel the active statement or the explicitly named ``statement_id`` asynchronously."""
    def attach_lease(self, release: Callable[[], None]) -> None:
        """Attach a shared-memory broker lease release callback to this client."""
    def close(self) -> Awaitable[None]:
        """Close the client handle asynchronously and release any attached broker lease."""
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
    ) -> AsyncDatabricksCursor:
        """Create an asynchronous PEP 249 cursor backed by this client."""
