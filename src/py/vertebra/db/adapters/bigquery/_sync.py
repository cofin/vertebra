"""Synchronous pure-Rust Google Cloud BigQuery driver."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from typing import TYPE_CHECKING, Any, Literal, Protocol, Self

from vertebra._vertebra import (
    ArrowCursor as _RustArrowCursor,
)
from vertebra._vertebra import (
    NotFoundError,
)
from vertebra.db._staging import ObjectStoreStaging
from vertebra.db.adapters.bigquery._base import _BigQueryDriverBase
from vertebra.db.adapters.bigquery.config import (
    BigQueryConfig,
    BigQueryDryRunResult,
)
from vertebra.db.adapters.bigquery.core import BigQueryCore
from vertebra.db.adapters.bigquery.object_tables import (
    ObjectRef,
    ObjectTableConfig,
)
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor, is_arrow_bulk_input
from vertebra.db.driver import DatabaseError
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.utils.schema import to_value_type
from vertebra.utils.text import quote_dialect_identifier, validate_identifier

if TYPE_CHECKING:
    from vertebra.storage import AsyncObjectStore, SyncObjectStore

__all__ = (
    "SyncBigQueryClientProtocol",
    "SyncBigQueryCursorProtocol",
    "SyncBigQueryDriver",
)


class SyncBigQueryCursorProtocol(Protocol):
    """Structural protocol for synchronous BigQuery PEP 249 cursors."""

    arraysize: int

    @property
    def description(self) -> tuple[tuple[Any, ...], ...] | None:
        """Return column descriptions for the current result set, or ``None``."""
        ...

    @property
    def rowcount(self) -> int:
        """Return the row or DML count of the last statement, or ``-1``."""
        ...

    @property
    def lastrowid(self) -> int | None:
        """Return ``None`` (BigQuery does not report last insert rowids)."""
        ...

    @property
    def query_metadata(self) -> Mapping[str, Any] | None:
        """Return job metadata for the last executed query, or ``None``."""
        ...

    def execute(
        self,
        sql: str,
        params: str | Sequence[Any] | Mapping[str, Any] | None = (),
    ) -> Any:
        """Execute one query job and buffer its rows, description, and metadata."""
        ...

    def executemany(
        self,
        sql: str,
        seq_of_params: Sequence[str | Sequence[Any] | Mapping[str, Any]],
    ) -> Any:
        """Execute one query job per parameter set and sum DML row counts."""
        ...

    def fetchone(self) -> tuple[Any, ...] | None:
        """Return the next buffered row, or ``None`` when exhausted."""
        ...

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return up to ``size`` buffered rows."""
        ...

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return every remaining buffered row."""
        ...

    def close(self) -> None:
        """Close the cursor and drop its buffered rows."""
        ...


class SyncBigQueryClientProtocol(Protocol):
    """Structural protocol for synchronous BigQuery wire clients and test doubles."""

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        session_id: str | None = None,
        create_session: bool = False,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        job_timeout_ms: int | None = None,
        priority: str | None = None,
        labels: dict[str, str] | None = None,
    ) -> Mapping[str, Any]:
        """Execute a GoogleSQL query via ``jobs.query``."""
        ...

    def dry_run(
        self,
        sql: str,
        params_json: str | None = None,
    ) -> Mapping[str, Any]:
        """Validate ``sql`` via ``jobs.insert(dryRun=True)``."""
        ...

    def read_table_arrow(
        self,
        project_id: str,
        dataset_id: str,
        table_id: str,
        selected_fields: Sequence[str] | None = None,
        row_restriction: str | None = None,
        max_streams: int = 4,
        compression: str = "LZ4_FRAME",
    ) -> _RustArrowCursor:
        """Stream a BigQuery table into a zero-copy ``ArrowCursor``."""
        ...

    def append_arrow(
        self,
        parent_table: str,
        arrow_ipc_bytes: Any,
        mode: str = "_default",
        *,
        columns: Sequence[str] | None = None,
    ) -> Mapping[str, Any]:
        """Append an Arrow C Data Interface producer or IPC stream via the Storage Write API."""
        ...

    def cursor(
        self,
        *,
        session_id: str | None = None,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        job_timeout_ms: int | None = None,
        priority: str | None = None,
        labels: Mapping[str, str] | None = None,
        param_encoder: Callable[[str, Any], tuple[str, str | None]] | None = None,
        lazy_begin: bool = False,
    ) -> SyncBigQueryCursorProtocol:
        """Create a synchronous PEP 249 cursor backed by this client."""
        ...

    def close(self) -> None:
        """Close the client handle."""
        ...


class SyncBigQueryDriver(_BigQueryDriverBase[SyncBigQueryClientProtocol], SyncDatabaseDriver[BigQueryConfig]):
    """Synchronous pure-Rust Google Cloud BigQuery driver."""

    __slots__ = (
        "_client",
        "_in_transaction",
        "_last_query_metadata",
        "_propagator",
        "_session_id",
        "_statement_cache",
    )

    def connect(self) -> Self:
        """Initialize the underlying Rust `SyncBigQueryClient` channel pool."""
        if self._client is None:
            self._client = BigQueryCore.create_sync_rust_client(self.config)
        self._closed = False
        return self

    def close(self) -> None:
        """Roll back any active transaction, close the Rust client, and release references."""
        client = self._client
        try:
            if self._in_transaction:
                with suppress(Exception):
                    self.rollback()
            if client is not None:
                client.close()
        finally:
            self._session_id = None
            self._in_transaction = False
            self._client = None
            self._closed = True

    def cursor(
        self,
        *,
        job_labels: Mapping[str, str] | None = None,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        lazy_begin: bool = False,
    ) -> SyncBigQueryCursorProtocol:
        """Create a synchronous PEP 249 cursor bound to this driver's client and session."""
        merged_labels = BigQueryCore.sanitize_labels(self.config.labels, job_labels)
        effective_max_bytes = (
            maximum_bytes_billed if maximum_bytes_billed is not None else self.config.maximum_bytes_billed
        )
        return self._ensure_client().cursor(
            session_id=self._session_id,
            destination_table=destination_table,
            write_disposition=write_disposition,
            maximum_bytes_billed=effective_max_bytes,
            job_timeout_ms=self.config.job_timeout_ms,
            priority=self.config.priority,
            labels=merged_labels or None,
            param_encoder=self._encode_for_cursor,
            lazy_begin=lazy_begin,
        )

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        job_labels: Mapping[str, str] | None = None,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML, DDL, or query statement and return affected or produced row count."""
        cur = self._execute_cursor(
            sql,
            parameters,
            job_labels=job_labels,
            destination_table=destination_table,
            write_disposition=write_disposition,
            maximum_bytes_billed=maximum_bytes_billed,
        )
        try:
            if cur.description is None:
                return max(cur.rowcount, 0)
            return len(cur.fetchall())
        finally:
            cur.close()

    def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        job_labels: Mapping[str, str] | None = None,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        **kwargs: Any,
    ) -> tuple[int, None]:
        """Submit one BigQuery job and return the affected row count without an insert ID."""
        raw = self._run_query(
            sql,
            parameters,
            job_labels=job_labels,
            destination_table=destination_table,
            write_disposition=write_disposition,
            maximum_bytes_billed=maximum_bytes_billed,
        )
        count = raw.get("num_dml_affected_rows")
        return (max(0, count) if type(count) is int else 0), None

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        job_labels: Mapping[str, str] | None = None,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query and return `(tuple_rows, column_names)`."""
        raw = self._run_query(
            sql,
            parameters,
            job_labels=job_labels,
            destination_table=destination_table,
            write_disposition=write_disposition,
            maximum_bytes_billed=maximum_bytes_billed,
        )
        return [tuple(row) for row in raw.get("rows", ())], tuple(raw.get("columns", ()))

    def execute_script(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Execute a GoogleSQL procedural script or multi-statement batch."""
        rows, cols = self.execute_with_description(sql, parameters)
        return BigQueryCore.rows_to_dicts(cols, rows)

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        maximum_bytes_billed: int | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and return rows as dictionaries or `schema_type` instances."""
        rows, cols = self.execute_with_description(
            sql,
            parameters,
            maximum_bytes_billed=maximum_bytes_billed,
            **kwargs,
        )
        return BigQueryCore.hydrate_query_rows(
            cols,
            rows,
            schema_type=schema_type,
        )

    def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first row, raising `NotFoundError` when 0 rows match."""
        rows = self.select(sql, parameters, schema_type=schema_type, **kwargs)
        if not rows:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        return rows[0]

    def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query and return the first row or `None` when 0 rows match."""
        rows = self.select(sql, parameters, schema_type=schema_type, **kwargs)
        return rows[0] if rows else None

    def query(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        maximum_bytes_billed: int | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and return rows as dictionaries or `schema_type` instances."""
        return self.select(
            sql, parameters, schema_type=schema_type, maximum_bytes_billed=maximum_bytes_billed, **kwargs
        )

    def query_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first row, raising `NotFoundError` when 0 rows match."""
        return self.select_one(sql, parameters, schema_type=schema_type, **kwargs)

    def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        rows, _ = self.execute_with_description(sql, parameters, **kwargs)
        if not rows:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        if not rows[0]:
            return None
        val = rows[0][0]
        if value_type is not None and val is not None:
            return to_value_type(val, value_type)
        return val

    def dry_run(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> BigQueryDryRunResult:
        """Validate `sql` via `jobs.insert(dryRun=True)` and return byte and cost estimates."""
        client = self._ensure_client()
        rewritten_sql, params_json = self._prepare_sql_and_params(sql, parameters)
        raw = client.dry_run(rewritten_sql, params_json)
        return BigQueryCore.build_dry_run_result(raw)

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        selected_fields: Sequence[str] | None = None,
        row_restriction: str | None = None,
        max_streams: int | None = None,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Read a table or query into a zero-copy `VTBARROW` shared-memory `ArrowCursor`."""
        client = self._ensure_client()
        streams = max_streams if max_streams is not None else self.config.max_read_streams
        table_parts = BigQueryCore.try_parse_table_reference(
            sql,
            default_project=self.project_id,
            default_dataset=self.dataset_id,
        )
        if table_parts is not None and not parameters and hasattr(client, "read_table_arrow"):
            project_id, dataset_id, table_id = table_parts
            lease = self._acquire_pid_lease()
            try:
                raw_cursor = client.read_table_arrow(
                    project_id,
                    dataset_id,
                    table_id,
                    list(selected_fields) if selected_fields else None,
                    row_restriction,
                    streams,
                    self.config.arrow_compression,
                )
                return ArrowCursor(raw_cursor)
            except Exception as exc:
                if not BigQueryCore.is_storage_api_fallback_error(exc):
                    raise
            finally:
                self._release_pid_lease(lease)

        select_sql = BigQueryCore.build_table_or_query_sql(
            sql,
            selected_fields=selected_fields,
            row_restriction=row_restriction,
        )
        raw = self._run_query(select_sql, parameters)
        return BigQueryCore.query_result_to_arrow_cursor(raw, threshold_rows=threshold_rows)

    def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        mode: Literal["_default", "COMMITTED", "PENDING", "BUFFERED"] = "_default",
        **kwargs: Any,
    ) -> int:
        """Bulk-load an Arrow C Data Interface producer, `ArrowCursor`, or IPC buffer via Storage Write API v1."""
        BigQueryCore.validate_and_quote_table(table_name)
        col_list: list[str] | None = None
        if columns is not None:
            col_list = [str(col) for col in columns]
            for col in col_list:
                validate_identifier(col, "column", allow_dots=False)
        client = self._ensure_client()
        if hasattr(client, "append_arrow") and is_arrow_bulk_input(data):
            if isinstance(data, (bytes, bytearray, memoryview)) and len(data) == 0:
                return 0
            parent_table = BigQueryCore.qualify_table_resource(
                table_name,
                default_project=self.project_id,
                default_dataset=self.dataset_id,
            )
            lease = self._acquire_pid_lease()
            try:
                res = (
                    client.append_arrow(parent_table, data, mode, columns=col_list)
                    if col_list is not None
                    else client.append_arrow(parent_table, data, mode)
                )
                return int(res.get("appended_rows", 0))
            except Exception as exc:
                if BigQueryCore.is_storage_api_fallback_error(exc):
                    ipc_bytes = BigQueryCore.coerce_arrow_ipc_bytes(data)
                    if not ipc_bytes:
                        return 0
                    return self._fallback_insert_arrow_via_rest(table_name, ipc_bytes, columns=col_list)
                raise
            finally:
                self._release_pid_lease(lease)
        ipc_bytes = BigQueryCore.coerce_arrow_ipc_bytes(data)
        if not ipc_bytes:
            return 0
        if not hasattr(client, "append_arrow"):
            return self._fallback_insert_arrow_via_rest(table_name, ipc_bytes, columns=col_list)
        parent_table = BigQueryCore.qualify_table_resource(
            table_name,
            default_project=self.project_id,
            default_dataset=self.dataset_id,
        )
        lease = self._acquire_pid_lease()
        try:
            res = (
                client.append_arrow(parent_table, ipc_bytes, mode, columns=col_list)
                if col_list is not None
                else client.append_arrow(parent_table, ipc_bytes, mode)
            )
            return int(res.get("appended_rows", 0))
        except Exception as exc:
            if BigQueryCore.is_storage_api_fallback_error(exc):
                return self._fallback_insert_arrow_via_rest(table_name, ipc_bytes, columns=col_list)
            raise
        finally:
            self._release_pid_lease(lease)

    def begin(self) -> None:
        """Start a BigQuery multi-statement transaction session."""
        if self._session_id is None:
            client = self._ensure_client()
            res = client.query(
                BigQueryCore.annotate_sql_with_trace("BEGIN TRANSACTION", self._propagator),
                None,
                None,
                True,
            )
            self._after_query(res)
        else:
            cur = self._execute_cursor("BEGIN TRANSACTION", None)
            cur.close()
        self._in_transaction = True

    def commit(self) -> None:
        """Commit the active BigQuery session transaction."""
        if not self._in_transaction:
            return
        try:
            cur = self._execute_cursor("COMMIT TRANSACTION", None)
            cur.close()
        finally:
            self._in_transaction = False

    def rollback(self) -> None:
        """Roll back the active BigQuery session transaction."""
        if not self._in_transaction:
            return
        try:
            cur = self._execute_cursor("ROLLBACK TRANSACTION", None)
            cur.close()
        finally:
            self._in_transaction = False

    def export_to_object_store(
        self,
        sql_or_table: str,
        destination_uri: str,
        *,
        store: Any | None = None,
        format: Literal["parquet", "csv", "json", "avro"] = "parquet",
        compression: str = "ZSTD",
        overwrite: bool = True,
    ) -> int:
        """Export a BigQuery table or query to `gs://` via `EXPORT DATA` or multicloud `ObjectStore`."""
        if destination_uri.startswith("gs://") and store is None:
            ObjectStoreStaging.validate_gcs_uri(destination_uri)
            export_sql = BigQueryCore.build_export_data_sql(
                sql_or_table,
                destination_uri=destination_uri,
                format=format,
                compression=compression,
                overwrite=overwrite,
            )
            return self.execute(export_sql)

        ObjectStoreStaging.validate_staging_target(store, destination_uri)
        cursor = self.select_to_arrow(sql_or_table)
        ObjectStoreStaging.write_cursor_sync(
            cursor,
            destination_uri=destination_uri,
            store=store,
            format=format,
            compression=compression,
        )
        return cursor.row_count

    def load_from_object_store(
        self,
        table: str,
        source_uris: str | Sequence[str],
        *,
        store: Any | None = None,
        format: Literal["parquet", "csv", "json", "avro", "orc"] = "parquet",
        write_disposition: Literal["WRITE_APPEND", "WRITE_TRUNCATE", "WRITE_EMPTY"] = "WRITE_APPEND",
    ) -> int:
        """Load files from `gs://` via `LOAD DATA INTO` or stream from multicloud `ObjectStore`."""
        uris = [source_uris] if isinstance(source_uris, str) else list(source_uris)
        if not uris:
            return 0
        if all(u.startswith("gs://") for u in uris) and store is None:
            for u in uris:
                ObjectStoreStaging.validate_gcs_uri(u)
            load_sql = BigQueryCore.build_load_data_sql(
                table,
                uris=uris,
                format=format,
                write_disposition=write_disposition,
            )
            return self.execute(load_sql)

        total_rows = 0
        for uri in uris:
            cursor = ObjectStoreStaging.read_cursor_sync(
                uri,
                store=store,
                format=format,
            )
            total_rows += self.load_from_arrow(table, cursor)
        return total_rows

    def create_object_table(
        self,
        config: ObjectTableConfig,
        *,
        if_not_exists: bool = True,
    ) -> None:
        """Create a BigQuery External Object Table from `config`."""
        ddl = config.create_object_table_sql(if_not_exists=if_not_exists)
        self.execute(ddl)

    def list_object_table_refs(
        self,
        config: ObjectTableConfig,
        *,
        store: SyncObjectStore | AsyncObjectStore | None = None,
        where: str | None = None,
        limit: int | None = None,
        presign: bool = True,
        expires_in_secs: int = 3600,
    ) -> list[ObjectRef]:
        """Query a BigQuery Object Table and hydrate presigned `ObjectRef` entries."""
        sql = config.build_select_sql(where=where, limit=limit)
        try:
            rows = self.select(sql)
        except (DatabaseError, OSError):
            if store is not None:
                rows = config.list_from_store_sync(store, limit=limit)
            else:
                raise
        return config.hydrate_object_refs_sync(
            rows,
            store=store if presign else None,
            expires_in_secs=expires_in_secs,
        )

    def _ensure_client(self) -> SyncBigQueryClientProtocol:
        if self._client is None:
            created: SyncBigQueryClientProtocol = BigQueryCore.create_sync_rust_client(self.config)
            self._client = created
            return created
        return self._client

    def _execute_cursor(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        job_labels: Mapping[str, str] | None = None,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
    ) -> SyncBigQueryCursorProtocol:
        annotated_sql = BigQueryCore.annotate_sql_with_trace(sql, self._propagator)
        cur = self.cursor(
            job_labels=job_labels,
            destination_table=destination_table,
            write_disposition=write_disposition,
            maximum_bytes_billed=maximum_bytes_billed,
        )
        try:
            cur.execute(annotated_sql, parameters or ())
        except BaseException:
            cur.close()
            raise
        metadata = cur.query_metadata
        if metadata is not None:
            self._after_query(metadata)
        return cur

    def _run_query(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        job_labels: Mapping[str, str] | None = None,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
    ) -> Mapping[str, Any]:
        client = self._ensure_client()
        rewritten_sql, params_json = self._prepare_sql_and_params(sql, parameters)
        annotated_sql = BigQueryCore.annotate_sql_with_trace(rewritten_sql, self._propagator)
        merged_labels = BigQueryCore.sanitize_labels(self.config.labels, job_labels)
        raw = client.query(
            annotated_sql,
            params_json,
            self._session_id,
            False,
            destination_table,
            write_disposition,
            maximum_bytes_billed if maximum_bytes_billed is not None else self.config.maximum_bytes_billed,
            self.config.job_timeout_ms,
            self.config.priority,
            merged_labels or None,
        )
        self._after_query(raw)
        return raw

    def _fallback_insert_arrow_via_rest(
        self,
        table: str,
        ipc_bytes: bytes,
        *,
        columns: Sequence[str] | None = None,
    ) -> int:
        quoted_table = BigQueryCore.validate_and_quote_table(table)
        rows = BigQueryCore.arrow_ipc_bytes_to_dicts(ipc_bytes)
        if not rows:
            return 0
        cols = list(columns) if columns is not None else list(rows[0].keys())
        for col in cols:
            validate_identifier(str(col), "column", allow_dots=False)
        col_list = ", ".join(quote_dialect_identifier(str(c), "bigquery") for c in cols)
        placeholders = ", ".join(f"@{c}" for c in cols)
        sql = f"INSERT INTO {quoted_table} ({col_list}) VALUES ({placeholders})"
        return self.execute_many(sql, rows)
