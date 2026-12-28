"""Synchronous and asynchronous pure-Rust Databricks SQL drivers."""

import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import suppress
from typing import TYPE_CHECKING, Any, ClassVar, Final, Protocol, Self

import msgspec

from vertebra._vertebra import ArrowCursor as _RustArrowCursor
from vertebra._vertebra import InterfaceError, NotSupportedError
from vertebra.db.adapters.databricks.config import DATABRICKS_DIALECT_TAG, DatabricksConfig
from vertebra.db.adapters.databricks.core import DatabricksCore
from vertebra.db.arrow import (
    ARROW_SHM_THRESHOLD_ROWS,
    ArrowArrayView,
    ArrowCursor,
    ArrowStreamView,
    _table_to_rows_and_cols,
    write_arrow_shm,
)
from vertebra.db.driver._async import AsyncDatabaseDriver
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.db.driver.pipeline import _AsyncSQLPipelineBase, _SyncSQLPipelineBase
from vertebra.db.staging import ObjectStoreStaging
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.driver._common import DriverBroker

__all__ = (
    "AsyncDatabricksClientProtocol",
    "AsyncDatabricksCursorProtocol",
    "AsyncDatabricksDriver",
    "AsyncDatabricksPipeline",
    "SyncDatabricksClientProtocol",
    "SyncDatabricksCursorProtocol",
    "SyncDatabricksDriver",
    "SyncDatabricksPipeline",
)

_VALID_COPY_FILE_FORMATS: Final[frozenset[str]] = frozenset(
    {"PARQUET", "CSV", "JSON", "AVRO", "ORC", "TEXT", "BINARYFILE", "ARROW", "IPC", "ARROW-IPC"}
)


class _PreparedDatabricksArrowLoad(msgspec.Struct, frozen=True, kw_only=True):
    """Normalized ingestion plan for Databricks staged ``COPY INTO`` or batched ``INSERT INTO``."""

    rows: tuple[tuple[Any, ...], ...]
    columns: tuple[str, ...]
    staging_uri: str | None = None
    store: Any = None
    stage_format: str = "parquet"
    compression: str = "ZSTD"
    copy_sql: str | None = None
    cursor: ArrowCursor | None = None
    owns_cursor: bool = False


class _DatabricksDriverBase(CommonDriverMixin[DatabricksConfig]):
    """Shared dialect metadata, parameter encoding, and column description helpers for Databricks drivers."""

    __slots__ = ("_in_transaction",)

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
        self._in_transaction: bool = False

    @property
    def in_transaction(self) -> bool:
        """Return whether a session-backed transaction is currently active."""
        return self._in_transaction

    def _require_transaction_support(self, client: Any | None) -> None:
        """Verify that the driver is open and using a session-capable Thrift transport."""
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)
        if self.config.protocol == "rest":
            msg = (
                "Databricks transactions are not supported in stateless REST mode; "
                "configure protocol='thrift' or a Thrift cluster http_path"
            )
            raise NotSupportedError(msg)
        client_protocol = getattr(client, "protocol", None) if client is not None else None
        active_protocol = (
            client_protocol.lower() if isinstance(client_protocol, str) else self.config.resolved_protocol()
        )
        if active_protocol != "thrift":
            msg = (
                f"Databricks transactions are not supported in stateless {active_protocol!r} mode; "
                "configure protocol='thrift' or a Thrift cluster http_path"
            )
            raise NotSupportedError(msg)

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

    def _prepare_arrow_load(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None,
        catalog: str | None,
        schema: str | None,
        staging_uri: str | None,
        kwargs: dict[str, Any],
    ) -> _PreparedDatabricksArrowLoad | None:
        """Validate identifiers, normalize Arrow/row data, and plan staged or batched ingestion."""
        validate_identifier(table_name, "table_name", allow_dots=True)
        if catalog is not None:
            validate_identifier(catalog, "catalog", allow_dots=False)
        if schema is not None:
            validate_identifier(schema, "schema", allow_dots=False)
        if columns is not None:
            for col in columns:
                validate_identifier(str(col), "column", allow_dots=False)
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)

        store = kwargs.pop("store", None)
        if store is None:
            store = kwargs.pop("staging_store", None)
        else:
            kwargs.pop("staging_store", None)
        raw_format = str(kwargs.pop("file_format", kwargs.pop("format", "parquet"))).strip() or "parquet"
        compression = str(kwargs.pop("compression", "ZSTD")).strip() or "ZSTD"
        format_options = kwargs.pop("format_options", None)
        copy_options = kwargs.pop("copy_options", None)

        effective_staging_uri: str | None = None
        if staging_uri is not None:
            ObjectStoreStaging.validate_staging_target(store, staging_uri)
            effective_staging_uri = staging_uri
        elif store is not None:
            base_url = getattr(store, "url", None) or getattr(store, "store_uri", None)
            if not isinstance(base_url, str) or not base_url.strip():
                msg = "staging_uri is required when staging storage has no base URL"
                raise ImproperConfigurationError(msg)
            ext = "parquet" if raw_format.lower() in {"arrow", "ipc", "arrow-ipc"} else raw_format.lower()
            effective_staging_uri = f"{base_url.rstrip('/')}/_vertebra_staging/{table_name}/{uuid.uuid4().hex}.{ext}"
            ObjectStoreStaging.validate_staging_target(store, effective_staging_uri)

        if effective_staging_uri is not None:
            fmt_upper = raw_format.upper()
            if fmt_upper not in _VALID_COPY_FILE_FORMATS:
                msg = f"Unsupported Databricks COPY INTO FILEFORMAT {raw_format!r}"
                raise ImproperConfigurationError(msg)

        rows, cols, stage_source = _coerce_databricks_arrow_source(data, columns)
        for col in cols:
            validate_identifier(str(col), "column", allow_dots=False)
        if not rows or not cols:
            return None

        normalized_cols = tuple(str(col) for col in cols)
        normalized_rows = tuple(tuple(row) for row in rows)
        if effective_staging_uri is not None:
            owns_cursor = False
            if isinstance(stage_source, ArrowCursor):
                cursor = stage_source
            elif stage_source is not None and import_optional("pyarrow") is not None:
                cursor = ArrowCursor(write_arrow_shm(stage_source), used_shm=True)
                owns_cursor = True
            else:
                cursor = ArrowCursor.from_rows(normalized_rows, columns=normalized_cols, threshold_rows=1)
                owns_cursor = True
            stage_format = "parquet" if raw_format.lower() in {"arrow", "ipc", "arrow-ipc"} else raw_format.lower()
            copy_sql = _build_copy_into_sql(
                table_name,
                effective_staging_uri,
                file_format=raw_format,
                format_options=format_options,
                copy_options=copy_options,
            )
            return _PreparedDatabricksArrowLoad(
                rows=normalized_rows,
                columns=normalized_cols,
                staging_uri=effective_staging_uri,
                store=store,
                stage_format=stage_format,
                compression=compression,
                copy_sql=copy_sql,
                cursor=cursor,
                owns_cursor=owns_cursor,
            )
        return _PreparedDatabricksArrowLoad(rows=normalized_rows, columns=normalized_cols)

    @staticmethod
    def _build_insert_batches(
        table_name: str,
        plan: _PreparedDatabricksArrowLoad,
        batch_size: int,
    ) -> list[tuple[str, list[Any]]]:
        """Partition ``plan`` rows into chunked parameterized multi-row ``INSERT INTO`` statements."""
        col_sql = ", ".join(plan.columns)
        row_placeholder = f"({', '.join('?' for _ in plan.columns)})"
        chunk = max(1, int(batch_size))
        batches: list[tuple[str, list[Any]]] = []
        for start in range(0, len(plan.rows), chunk):
            batch = plan.rows[start : start + chunk]
            values_sql = ", ".join(row_placeholder for _ in batch)
            sql = f"INSERT INTO {table_name} ({col_sql}) VALUES {values_sql}"
            flat_params = [val for row in batch for val in row]
            batches.append((sql, flat_params))
        return batches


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
    """Synchronous pure-Rust Databricks SQL driver backed by ``vertebra.db.adapters.databricks._native``."""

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
        """Roll back any active transaction, close the native client idempotently, and release references."""
        client = self._client
        try:
            if self._in_transaction and client is not None:
                with suppress(Exception):
                    self.rollback()
            if client is not None:
                client.close()
        finally:
            self._in_transaction = False
            self._client = None
            self._closed = True

    def begin(self) -> None:
        """Begin an explicit Databricks SQL session transaction."""
        self._require_transaction_support(self._client)
        if self._in_transaction:
            msg = "Nested Databricks transactions are not supported"
            raise NotSupportedError(msg)
        client = self._ensure_client()
        self._require_transaction_support(client)
        client.execute_dml("BEGIN TRANSACTION")
        self._in_transaction = True

    def commit(self) -> None:
        """Commit the active Databricks SQL session transaction."""
        if not self._in_transaction:
            return
        client = self._ensure_client()
        try:
            client.execute_dml("COMMIT")
        finally:
            self._in_transaction = False

    def rollback(self) -> None:
        """Roll back the active Databricks SQL session transaction."""
        if not self._in_transaction:
            return
        client = self._ensure_client()
        try:
            client.execute_dml("ROLLBACK")
        finally:
            self._in_transaction = False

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

    def pipeline(self, *, transaction: bool = False) -> "SyncDatabricksPipeline":
        """Create a synchronous query pipeline bound to this driver."""
        return SyncDatabricksPipeline(self, transaction=transaction)

    def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        staging_uri: str | None = None,
        batch_size: int = 1000,
        **kwargs: Any,
    ) -> int:
        """Bulk-load an ``ArrowCursor``, PyArrow/Polars table, IPC bytes, or row sequence into ``table_name``."""
        extra = dict(kwargs)
        plan = self._prepare_arrow_load(
            table_name,
            data,
            columns=columns,
            catalog=catalog,
            schema=schema,
            staging_uri=staging_uri,
            kwargs=extra,
        )
        if plan is None:
            return 0
        try:
            if plan.staging_uri is not None and plan.copy_sql is not None and plan.cursor is not None:
                ObjectStoreStaging.write_cursor_sync(
                    plan.cursor,
                    destination_uri=plan.staging_uri,
                    store=plan.store,
                    format=plan.stage_format,
                    compression=plan.compression,
                )
                self.execute(plan.copy_sql, catalog=catalog, schema=schema, **extra)
                return len(plan.rows)
            for sql, flat_params in self._build_insert_batches(table_name, plan, batch_size):
                self.execute(sql, flat_params, catalog=catalog, schema=schema, **extra)
            return len(plan.rows)
        finally:
            if plan.owns_cursor and plan.cursor is not None:
                plan.cursor.close()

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
    """Asynchronous pure-Rust Databricks SQL driver backed by ``vertebra.db.adapters.databricks._native``."""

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
        """Roll back any active transaction, close the native client idempotently, and release references."""
        client = self._client
        try:
            if self._in_transaction and client is not None:
                with suppress(Exception):
                    await shield_cleanup(self.rollback())
            if client is not None:
                await shield_cleanup(client.close())
        finally:
            self._in_transaction = False
            self._client = None
            self._closed = True

    async def begin(self) -> None:
        """Begin an explicit Databricks SQL session transaction asynchronously."""
        self._require_transaction_support(self._client)
        if self._in_transaction:
            msg = "Nested Databricks transactions are not supported"
            raise NotSupportedError(msg)
        client = await self._ensure_client()
        self._require_transaction_support(client)
        await client.execute_dml("BEGIN TRANSACTION")
        self._in_transaction = True

    async def commit(self) -> None:
        """Commit the active Databricks SQL session transaction asynchronously."""
        if not self._in_transaction:
            return
        client = await self._ensure_client()
        try:
            await client.execute_dml("COMMIT")
        finally:
            self._in_transaction = False

    async def rollback(self) -> None:
        """Roll back the active Databricks SQL session transaction asynchronously."""
        if not self._in_transaction:
            return
        client = await self._ensure_client()
        try:
            await client.execute_dml("ROLLBACK")
        finally:
            self._in_transaction = False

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

    def pipeline(self, *, transaction: bool = False) -> "AsyncDatabricksPipeline":
        """Create an asynchronous query pipeline bound to this driver."""
        return AsyncDatabricksPipeline(self, transaction=transaction)

    async def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        staging_uri: str | None = None,
        batch_size: int = 1000,
        **kwargs: Any,
    ) -> int:
        """Bulk-load an ``ArrowCursor``, PyArrow/Polars table, IPC bytes, or row sequence asynchronously."""
        extra = dict(kwargs)
        plan = self._prepare_arrow_load(
            table_name,
            data,
            columns=columns,
            catalog=catalog,
            schema=schema,
            staging_uri=staging_uri,
            kwargs=extra,
        )
        if plan is None:
            return 0
        try:
            if plan.staging_uri is not None and plan.copy_sql is not None and plan.cursor is not None:
                await ObjectStoreStaging.write_cursor_async(
                    plan.cursor,
                    destination_uri=plan.staging_uri,
                    store=plan.store,
                    format=plan.stage_format,
                    compression=plan.compression,
                )
                await self.execute(plan.copy_sql, catalog=catalog, schema=schema, **extra)
                return len(plan.rows)
            for sql, flat_params in self._build_insert_batches(table_name, plan, batch_size):
                await self.execute(sql, flat_params, catalog=catalog, schema=schema, **extra)
            return len(plan.rows)
        finally:
            if plan.owns_cursor and plan.cursor is not None:
                plan.cursor.close()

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
                    with suppress(Exception):
                        await shield_cleanup(created.close())
                    raise
            self._client = created
        return self._client


def _format_sql_kv_options(options: Mapping[str, Any]) -> str:
    """Format SQL single-quoted ``'key' = 'value'`` option clauses for Databricks ``COPY INTO``."""
    return ", ".join(
        f"'{str(k).replace(chr(39), chr(39) * 2)}' = '{str(v).replace(chr(39), chr(39) * 2)}'"
        for k, v in options.items()
    )


def _build_copy_into_sql(
    table_name: str,
    staging_uri: str,
    *,
    file_format: str = "PARQUET",
    format_options: Mapping[str, Any] | None = None,
    copy_options: Mapping[str, Any] | None = None,
) -> str:
    """Build a Databricks ``COPY INTO`` statement referencing a validated table and staged URI."""
    escaped_uri = staging_uri.replace("'", "''")
    fmt_upper = file_format.strip().upper() or "PARQUET"
    if fmt_upper in {"ARROW", "IPC", "ARROW-IPC"}:
        fmt_upper = "PARQUET"
    parts = [f"COPY INTO {table_name} FROM '{escaped_uri}' FILEFORMAT = {fmt_upper}"]
    if format_options:
        parts.append(f"FORMAT_OPTIONS ({_format_sql_kv_options(format_options)})")
    if copy_options:
        parts.append(f"COPY_OPTIONS ({_format_sql_kv_options(copy_options)})")
    return " ".join(parts)


def _coerce_databricks_arrow_source(
    data: Any,
    columns: Sequence[str] | None,
) -> tuple[list[tuple[Any, ...]], tuple[str, ...], Any]:
    """Normalize Arrow, IPC, Polars, or row-sequence inputs into ``(rows, columns, stage_source)``."""
    if isinstance(data, (bytes, bytearray, memoryview)):
        if len(data) == 0:
            return [], tuple(columns or ()), None
        cursor_source = ArrowCursor(bytes(data))
        rows, cols = _table_to_rows_and_cols(cursor_source, columns)
        return rows, cols, cursor_source if columns is None else None
    if hasattr(data, "read_all"):
        table = data.read_all()
        rows, cols = _table_to_rows_and_cols(table, columns)
        return rows, cols, table if columns is None else None
    if not isinstance(data, ArrowCursor) and not hasattr(data, "to_pylist") and not hasattr(data, "to_dicts"):
        if hasattr(data, "__arrow_c_stream__") or type(data).__name__ == "PyCapsule":
            pa = ensure_module("pyarrow", package="pyarrow")
            stream_source = ArrowStreamView(data) if type(data).__name__ == "PyCapsule" else data
            table = pa.RecordBatchReader.from_stream(stream_source).read_all()
            rows, cols = _table_to_rows_and_cols(table, columns)
            return rows, cols, table if columns is None else None
        if hasattr(data, "__arrow_c_array__") or (
            isinstance(data, tuple)
            and len(data) == 2
            and type(data[0]).__name__ == "PyCapsule"
            and type(data[1]).__name__ == "PyCapsule"
        ):
            pa = ensure_module("pyarrow", package="pyarrow")
            array_source = ArrowArrayView(data) if isinstance(data, tuple) else data
            table = pa.table(array_source)
            rows, cols = _table_to_rows_and_cols(table, columns)
            return rows, cols, table if columns is None else None
    rows, cols = _table_to_rows_and_cols(data, columns)
    return rows, cols, data if (columns is None and isinstance(data, ArrowCursor)) else None


class SyncDatabricksPipeline(_SyncSQLPipelineBase[SyncDatabricksDriver]):
    """Synchronous query pipeline batching operations on ``SyncDatabricksDriver``."""

    __slots__ = ()

    _lazy_scope = False
    _supports_savepoint = False
    _rollback_on_results_error = False
    _default_transaction = False
    _pass_schema_type = True

    _driver: SyncDatabricksDriver

    def __init__(self, driver: SyncDatabricksDriver, *, transaction: bool = False) -> None:
        """Initialize a pipeline bound to the given Databricks driver."""
        super().__init__(driver, transaction=transaction)


class AsyncDatabricksPipeline(_AsyncSQLPipelineBase[AsyncDatabricksDriver]):
    """Asynchronous query pipeline batching operations on ``AsyncDatabricksDriver``."""

    __slots__ = ()

    _lazy_scope = False
    _supports_savepoint = False
    _rollback_on_results_error = False
    _default_transaction = False
    _pass_schema_type = True

    _driver: AsyncDatabricksDriver

    def __init__(self, driver: AsyncDatabricksDriver, *, transaction: bool = False) -> None:
        """Initialize a pipeline bound to the given Databricks driver."""
        super().__init__(driver, transaction=transaction)
