"""Asynchronous DuckDB analytical driver backed by `vertebra._duckdb`."""

from __future__ import annotations

import inspect
import logging
import time
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Literal, Self

from anyio import CancelScope

from vertebra._vertebra import NotFoundError, RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.duckdb._base import (
    _TX_SAVEPOINT_COUNTER,
    _DuckDBDriverBase,
    _raise_closed,
)
from vertebra.db.adapters.duckdb.config import DuckDBConfig
from vertebra.db.adapters.duckdb.core import DuckDBCore
from vertebra.db.adapters.duckdb.pipeline import AsyncDuckDBPipeline
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor
from vertebra.db.driver import AsyncDatabaseDriver
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.schema import to_value_type

if TYPE_CHECKING:
    from vertebra._duckdb import AsyncDuckDBClient, AsyncDuckDBCursor

__all__ = ("AsyncDuckDBDriver",)

_logger = logging.getLogger(__name__)


class AsyncDuckDBDriver(_DuckDBDriverBase, AsyncDatabaseDriver[DuckDBConfig]):
    """Asynchronous DuckDB analytical driver backed by `vertebra._duckdb.AsyncDuckDBClient`."""

    __slots__ = (
        "_client",
        "_dynamic_secrets",
        "_executed_bootstrap_statements",
        "_fetch_dicts",
        "_fetch_json_bytes",
        "_fetch_msgpack_bytes",
        "_fetch_raw_json_value",
        "_fetch_rows",
        "_fetch_structs",
        "_fetch_value",
        "_initial_secrets_applied",
        "_load_from_arrow",
        "_run_dml",
        "_run_many",
        "_secret_generations",
        "_secret_refresh_times",
        "_select_to_arrow",
        "_stream_arrow_batches",
    )

    _client: AsyncDuckDBClient | None

    def __init__(
        self,
        config: DuckDBConfig | None = None,
        *,
        broker: Any = None,
        _client: AsyncDuckDBClient | None = None,
    ) -> None:
        resolved, normalized_secrets, dynamic_secrets, bootstrap_statements = self._resolve_duckdb_config(config)
        super().__init__(resolved, broker=broker)
        self._dynamic_secrets = dynamic_secrets
        self._initial_secrets_applied: bool = not dynamic_secrets
        self._secret_refresh_times = {}
        self._secret_generations = {}
        self._executed_bootstrap_statements = bootstrap_statements
        if _client is not None:
            self._bind_client(_client)
        else:
            native_mod = ensure_module(
                "vertebra._duckdb",
                package="vertebra-core[duckdb]",
                extra="duckdb",
            )
            self._bind_client(
                native_mod.AsyncDuckDBClient(
                    self.config.resolved_path(),
                    **self._native_client_kwargs(normalized_secrets),
                )
            )

    async def connect(self) -> Self:
        """Apply initial dynamic secrets when opening the asynchronous driver."""
        await super().connect()
        await self._refresh_dynamic_secrets(force=True)
        return self

    def cursor(self, *, lazy_begin: bool = False) -> AsyncDuckDBCursor:
        """Create a native asynchronous DBAPI-style cursor on the driver's client."""
        return self._require_client().cursor(lazy_begin=lazy_begin)

    def pipeline(self, *, transaction: bool = True) -> AsyncDuckDBPipeline:
        """Create an asynchronous delayed-commit query pipeline bound to this driver."""
        return AsyncDuckDBPipeline(self, transaction=transaction)

    async def begin(self) -> None:
        """Begin an explicit DuckDB transaction asynchronously."""
        if self._dynamic_secrets:
            await self._refresh_dynamic_secrets(force=not self._initial_secrets_applied)
        client = self._require_client()
        if not client.in_transaction:
            await client.begin()

    async def commit(self) -> None:
        """Commit the active DuckDB transaction asynchronously when one is open."""
        client = self._require_client()
        if client.in_transaction:
            await client.commit()

    async def rollback(self) -> None:
        """Roll back the active DuckDB transaction asynchronously when one is open."""
        client = self._require_client()
        if client.in_transaction:
            await client.rollback()

    async def savepoint(self, name: str) -> None:
        """Create a transactional savepoint asynchronously on the active DuckDB transaction."""
        await self._require_client().savepoint(name)

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back the active DuckDB transaction asynchronously to savepoint `name`."""
        await self._require_client().rollback_to_savepoint(name)

    async def release_savepoint(self, name: str) -> None:
        """Release savepoint `name` asynchronously on the active DuckDB transaction."""
        await self._require_client().release_savepoint(name)

    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[Self]:
        """Execute a block inside an async transaction or nested savepoint when already in a transaction."""
        if self.in_transaction:
            sp_name = f"_vtb_sp_{next(_TX_SAVEPOINT_COUNTER)}"
            await self.savepoint(sp_name)
            try:
                yield self
            except BaseException:
                with CancelScope(shield=True):
                    await self.rollback_to_savepoint(sp_name)
                raise
            else:
                await self.release_savepoint(sp_name)
            return

        await self.begin()
        try:
            yield self
        except BaseException:
            with CancelScope(shield=True):
                await self.rollback()
            raise
        else:
            await self.commit()

    async def cancel(self) -> None:
        """Interrupt any in-flight DuckDB query via `duckdb::InterruptHandle`."""
        client = self._client
        if not self._closed and client is not None:
            client.cancel()

    async def close(self) -> None:
        """Close the underlying DuckDB worker pool asynchronously."""
        self._closed = True
        client = self._client
        self._bind_client(None)
        if client is not None:
            await client.close()

    async def refresh_secrets(self, *, force: bool = True) -> None:
        """Evaluate configured sync or async `value_provider` secrets and apply `CREATE OR REPLACE TEMPORARY SECRET`."""
        await self._refresh_dynamic_secrets(force=force)

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DDL or DML statement asynchronously and return the affected row count."""
        rowcount: int = (await self._run_dml(sql, parameters))[0]
        return rowcount

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        """Execute a DML or DDL statement asynchronously and return `(rowcount, None)`."""
        result: tuple[int, int | None] = await self._run_dml(sql, parameters)
        return result

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a batch statement asynchronously and return the affected row count."""
        if not parameter_sets:
            return 0
        return int(await self._run_many(sql, parameter_sets))

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute SQL and return `(rows, column_names)` asynchronously preserving column names on empty result sets."""
        if json_decode_mode == "decode":
            result: tuple[list[tuple[Any, ...]], tuple[str, ...]] = await self._fetch_rows(sql, parameters)
        else:
            result = await self._fetch_rows(sql, parameters, json_decode_mode=json_decode_mode)
        return result

    async def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query asynchronously and return unboxed tuple rows."""
        if json_decode_mode == "decode":
            rows: list[tuple[Any, ...]] = (await self._fetch_rows(sql, parameters))[0]
        else:
            rows = (await self._fetch_rows(sql, parameters, json_decode_mode=json_decode_mode))[0]
        return rows

    async def fetch_json_bytes(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawJsonResponse:
        """Encode the result as a JSON array of records."""
        result: RawJsonResponse = await self._fetch_json_bytes(sql, parameters, status=status)
        return result

    async def fetch_msgpack_bytes(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawMsgPackResponse:
        """Encode the result as a MessagePack array of records."""
        result: RawMsgPackResponse = await self._fetch_msgpack_bytes(sql, parameters, status=status)
        return result

    async def fetch_raw_json_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawJsonResponse | None:
        """Return a single JSON value, or `None` when the query returns no row."""
        result: RawJsonResponse | None = await self._fetch_raw_json_value(sql, parameters, status=status)
        return result

    async def fetch_structs[T](
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        schema_type: type[T],
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
    ) -> list[T]:
        """Construct schema instances directly from DuckDB rows."""
        result: list[T] = await self._fetch_structs(sql, parameters, schema_type, json_decode_mode=json_decode_mode)
        return result

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query asynchronously and hydrate rows into dictionaries or `schema_type` instances."""
        if schema_type is None or schema_type is dict:
            dict_rows: list[Any] = await self._fetch_dicts(sql, parameters)
            return dict_rows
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
        """Execute a query asynchronously and return the first row, raising `NotFoundError` when 0 rows match."""
        if schema_type is None or schema_type is dict:
            rows = await self._fetch_dicts(sql, parameters)
        else:
            raw_rows, cols = await self._fetch_rows(sql, parameters)
            rows = self.hydrate_rows(raw_rows, cols, schema_type)
        if not rows:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        return rows[0]

    async def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query asynchronously and return the first row or `None` when empty."""
        if schema_type is None or schema_type is dict:
            rows = await self._fetch_dicts(sql, parameters)
        else:
            raw_rows, cols = await self._fetch_rows(sql, parameters)
            rows = self.hydrate_rows(raw_rows, cols, schema_type)
        return rows[0] if rows else None

    async def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query asynchronously and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        val = await self._fetch_value(sql, parameters)
        if value_type is not None and val is not None:
            return to_value_type(val, value_type)
        return val

    async def select_with_total(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[Any], int]:
        """Execute an analytical `SELECT` query asynchronously and return `(rows, total_count)`."""
        rows = await self.select(sql, parameters, schema_type=schema_type, **kwargs)
        return rows, len(rows)

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query asynchronously and return an `ArrowCursor`, spilling to `VTBARROW` SHM at `threshold_rows`."""
        native_cursor = await self._select_to_arrow(
            sql,
            parameters,
            batch_size=max(1, int(batch_size)),
            threshold_rows=max(0, int(threshold_rows)),
        )
        return native_cursor if isinstance(native_cursor, ArrowCursor) else ArrowCursor(native_cursor)

    def stream_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> AsyncIterator[Any]:
        """Stream Arrow record batches asynchronously."""
        return self.stream_arrow_batches(sql, parameters, batch_size=batch_size, **kwargs)

    async def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> AsyncGenerator[Any, None]:
        """Stream Arrow record batches asynchronously via `vertebra._duckdb`."""
        chunk = max(1, int(batch_size))
        native_cursors = await self._stream_arrow_batches(
            sql,
            parameters,
            batch_size=chunk,
        )

        idx_cur = 0
        try:
            while idx_cur < len(native_cursors):
                native_cursor = native_cursors[idx_cur]
                idx_cur += 1
                with ArrowCursor(native_cursor) as cursor:
                    if cursor.row_count == 0:
                        continue
                    table = cursor.to_arrow_table()
                    if hasattr(table, "to_batches"):
                        for batch in table.to_batches(max_chunksize=chunk):
                            yield batch
                    else:
                        rows = cursor.to_pylist()
                        for idx in range(0, len(rows), chunk):
                            yield rows[idx : idx + chunk]
        except Exception as exc:
            await self._on_native_error(exc)
            raise
        finally:
            self._release_arrow_cursors(native_cursors, idx_cur)

    async def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        create_if_missing: bool = False,
        **kwargs: Any,
    ) -> int:
        """Asynchronously bulk-ingest an `ArrowCursor`, PyArrow Table, or row sequence via DuckDB `Appender`."""
        col_list = self._validate_arrow_target(table_name, columns)
        if self._client is None:
            _raise_closed()
        prepared = self._prepare_arrow_payload(data, columns, col_list)
        if prepared is None:
            return 0
        payload, effective_cols = prepared
        return int(
            await self._load_from_arrow(
                table_name,
                payload,
                columns=effective_cols,
                create_if_missing=create_if_missing,
            )
        )

    if TYPE_CHECKING:

        def _require_client(self) -> AsyncDuckDBClient:
            """Return the active native asynchronous DuckDB client or raise `InterfaceError` when closed."""
            ...

    def _bind_client(self, client: AsyncDuckDBClient | None) -> None:
        """Set the client and bind call slots directly or through secret-aware wrappers."""
        self._bind_calls(client, self._wrap_secret_call)

    def _wrap_secret_call(self, fn: Callable[..., Any]) -> Callable[..., Any]:
        """Wrap an asynchronous native client call with dynamic-secret refresh and rejection invalidation."""

        async def _wrapped(*args: Any, **kwargs: Any) -> Any:
            await self._refresh_dynamic_secrets(force=not self._initial_secrets_applied)
            try:
                return await fn(*args, **kwargs)
            except Exception as exc:
                await self._on_native_error(exc)
                raise

        return _wrapped

    async def _on_native_error(self, exc: BaseException) -> None:
        """Invalidate rejected dynamic secrets and refresh them before the error propagates."""
        if not self._dynamic_secrets:
            return
        if not DuckDBCore.invalidate_rejected_credentials(exc, self._dynamic_secrets, self._secret_generations):
            return
        try:
            await self._refresh_dynamic_secrets(force=True)
        except Exception as refresh_exc:
            _logger.debug("DuckDB async secret refresh after credential rejection failed", exc_info=True)
            exc.add_note(f"DuckDB secret refresh after credential rejection failed: {refresh_exc}")

    async def _cleanup_failed_startup_client(self) -> None:
        client = self._client
        self._bind_client(None)
        self._closed = True
        if client is not None:
            await client.close()

    async def _refresh_dynamic_secrets(self, *, force: bool = False) -> None:
        if not self._dynamic_secrets or self._closed or self._client is None:
            self._initial_secrets_applied = True
            return
        client = self._require_client()
        is_initial = not self._initial_secrets_applied
        now_monotonic = time.monotonic()
        try:
            for secret in self._dynamic_secrets:
                provider = secret.value_provider
                if provider is None:
                    continue
                if not self._secret_needs_refresh(secret, provider, now_monotonic, force=force):
                    continue
                try:
                    candidate = provider()
                    resolved = await candidate if inspect.isawaitable(candidate) else candidate
                    ddl = secret.to_create_secret_sql(resolved)
                    await client.execute(ddl, None)
                except ImproperConfigurationError:
                    raise
                except Exception:
                    if secret.required:
                        raise
                else:
                    self._record_secret_refresh(secret, provider, now_monotonic)
        except BaseException:
            if is_initial:
                await self._cleanup_failed_startup_client()
            raise
        self._initial_secrets_applied = True
