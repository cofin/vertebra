"""Synchronous pure-Rust Databricks SQL driver."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import suppress
from typing import TYPE_CHECKING, Any, Protocol, Self

from vertebra._vertebra import ArrowCursor as _RustArrowCursor
from vertebra._vertebra import InterfaceError
from vertebra.db.adapters.databricks._base import _DatabricksDriverBase
from vertebra.db.adapters.databricks.config import DatabricksConfig
from vertebra.db.adapters.databricks.core import DatabricksCore
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor
from vertebra.db.driver._sync import SyncDatabaseDriver

if TYPE_CHECKING:
    from vertebra.db.driver._common import DriverBroker

__all__ = (
    "SyncDatabricksClientProtocol",
    "SyncDatabricksCursorProtocol",
    "SyncDatabricksDriver",
)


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
        broker: DriverBroker | None = None,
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
