"""Synchronous and asynchronous DuckDB analytical drivers."""

import inspect
import itertools
import logging
import time
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Generator, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NoReturn, Self, cast, overload

from vertebra._vertebra import InterfaceError, NotFoundError, RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.duckdb.config import DuckDBConfig, DuckDBSecretConfig
from vertebra.db.adapters.duckdb.core import DUCKDB_DIALECT_TAG, DuckDBCore
from vertebra.db.arrow import (
    ARROW_SHM_THRESHOLD_ROWS,
    ArrowCursor,
    _table_to_rows_and_cols,
    is_arrow_bulk_input,
)
from vertebra.db.driver import AsyncDatabaseDriver, SyncDatabaseDriver
from vertebra.db.driver._common import CommonDriverMixin, can_fetch_structs_schema
from vertebra.db.driver.pipeline import _AsyncSQLPipelineBase, _SyncSQLPipelineBase
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.schema import to_value_type
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.duckdb._native import (
        AsyncDuckDBClient,
        AsyncDuckDBCursor,
        SyncDuckDBClient,
        SyncDuckDBCursor,
    )

__all__ = (
    "AsyncDuckDBDriver",
    "AsyncDuckDBPipeline",
    "SyncDuckDBDriver",
    "SyncDuckDBPipeline",
)

_TX_SAVEPOINT_COUNTER = itertools.count(1)
_logger = logging.getLogger(__name__)


class _DuckDBDriverBase(CommonDriverMixin[DuckDBConfig]):
    """Shared no-I/O configuration, secret bookkeeping, and Arrow helpers for DuckDB drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "duckdb"
    dialect_tag: ClassVar[int] = DUCKDB_DIALECT_TAG

    _client: Any
    _dynamic_secrets: tuple[DuckDBSecretConfig, ...]
    _executed_bootstrap_statements: tuple[str, ...]
    _secret_generations: dict[str, int]
    _secret_refresh_times: dict[str, float]

    _fetch_dicts: Callable[..., Any]
    _fetch_json_bytes: Callable[..., Any]
    _fetch_msgpack_bytes: Callable[..., Any]
    _fetch_point_dict: Callable[..., Any]
    _fetch_point_row: Callable[..., Any]
    _fetch_raw_json_value: Callable[..., Any]
    _fetch_rows: Callable[..., Any]
    _fetch_structs: Callable[..., Any]
    _fetch_value: Callable[..., Any]
    _load_from_arrow: Callable[..., Any]
    _run_dml: Callable[..., Any]
    _run_many: Callable[..., Any]
    _select_to_arrow: Callable[..., Any]
    _stream_arrow_batches: Callable[..., Any]

    if TYPE_CHECKING:

        def _fallback_fetch_point_dict(
            self,
            sql: str,
            parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        ) -> Any: ...

        def _fallback_fetch_point_row(
            self,
            sql: str,
            parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        ) -> Any: ...

    def _bind_calls(
        self,
        client: "SyncDuckDBClient | AsyncDuckDBClient | None",
        wrap: Callable[[Callable[..., Any]], Callable[..., Any]],
    ) -> None:
        """Bind direct calls at connection time and wrap them only for dynamic secrets."""
        self._client = client
        if client is None:
            self._fetch_dicts = self._fetch_rows = self._fetch_value = self._fetch_structs = _raise_closed
            self._fetch_point_dict = self._fetch_point_row = _raise_closed
            self._fetch_json_bytes = self._fetch_msgpack_bytes = self._fetch_raw_json_value = _raise_closed
            self._run_dml = self._run_many = _raise_closed
            self._select_to_arrow = self._stream_arrow_batches = self._load_from_arrow = _raise_closed
            return
        fetch_point_dict = getattr(client, "fetch_point_dict", None)
        fetch_point_row = getattr(client, "fetch_point_row", None)
        bind: Callable[[Callable[..., Any]], Callable[..., Any]] = wrap if self._dynamic_secrets else _identity
        self._fetch_dicts = bind(client.fetch_dicts)
        self._fetch_rows = bind(client.fetch_rows)
        self._fetch_value = bind(client.fetch_value)
        self._fetch_structs = bind(client.fetch_structs)
        self._fetch_point_dict = (
            bind(fetch_point_dict) if callable(fetch_point_dict) else self._fallback_fetch_point_dict
        )
        self._fetch_point_row = bind(fetch_point_row) if callable(fetch_point_row) else self._fallback_fetch_point_row
        self._fetch_json_bytes = bind(client.fetch_json_bytes)
        self._fetch_msgpack_bytes = bind(client.fetch_msgpack_bytes)
        self._fetch_raw_json_value = bind(client.fetch_raw_json_value)
        self._run_dml = bind(client.execute_dml)
        self._run_many = bind(client.execute_many)
        self._select_to_arrow = bind(client.select_to_arrow)
        self._stream_arrow_batches = bind(client.stream_arrow_batches)
        self._load_from_arrow = bind(client.load_from_arrow)

    @property
    def executed_bootstrap_statements(self) -> tuple[str, ...]:
        """Return the post-initialization `SET` statements executed on startup."""
        return self._executed_bootstrap_statements

    @property
    def in_transaction(self) -> bool:
        """Return `True` when an explicit DuckDB transaction is active on the writer session."""
        client = self._client
        return bool(client.in_transaction) if client is not None else False

    @staticmethod
    def _resolve_duckdb_config(
        config: DuckDBConfig | None,
    ) -> tuple[DuckDBConfig, tuple[DuckDBSecretConfig, ...], tuple[DuckDBSecretConfig, ...], tuple[str, ...]]:
        """Validate `config` and return `(resolved, normalized_secrets, dynamic_secrets, bootstrap_statements)`."""
        resolved = config or DuckDBConfig()
        raw_max = resolved.pool_max_size
        if isinstance(raw_max, bool):
            msg = "DuckDB pool_max_size must be a positive integer"
            raise InterfaceError(msg)
        max_size = int(raw_max)
        if max_size <= 0:
            msg = "DuckDB pool_max_size must be at least 1"
            raise InterfaceError(msg)
        raw_min = resolved.pool_min_size
        if isinstance(raw_min, bool):
            msg = "DuckDB pool_min_size must be a positive integer"
            raise InterfaceError(msg)
        min_size = int(raw_min)
        if min_size < 1:
            msg = "DuckDB pool_min_size must be at least 1"
            raise InterfaceError(msg)
        if min_size > max_size:
            msg = "DuckDB pool_min_size must not exceed pool_max_size"
            raise InterfaceError(msg)
        raw_recycle: Any = resolved.pool_recycle_seconds
        if raw_recycle is not None and (
            isinstance(raw_recycle, bool) or not isinstance(raw_recycle, int) or raw_recycle < 1
        ):
            msg = "DuckDB pool_recycle_seconds must be a positive integer"
            raise InterfaceError(msg)
        normalized_secrets = resolved.normalized_secrets()
        dynamic_secrets = tuple(s for s in normalized_secrets if s.value_provider is not None)
        bootstrap_statements = tuple(resolved.bootstrap_statements())
        return resolved, normalized_secrets, dynamic_secrets, bootstrap_statements

    def _native_client_kwargs(
        self,
        normalized_secrets: Sequence[DuckDBSecretConfig],
    ) -> dict[str, Any]:
        """Build keyword arguments for native DuckDB client construction with config coercions intact."""
        init_stmts = [s.to_create_secret_sql() for s in normalized_secrets if s.value_provider is None]
        init_stmts.extend(self.config.init_statements)
        return {
            "read_only": self.config.read_only,
            "min_connections": int(self.config.pool_min_size),
            "max_connections": int(self.config.pool_max_size),
            "pool_recycle_seconds": self.config.pool_recycle_seconds,
            "max_memory_bytes": max(1, int(self.config.memory_limit_mb)) * 1024 * 1024,
            "threads": max(1, int(self.config.threads)),
            "temp_directory": self.config.temp_directory,
            "parquet_metadata_cache": bool(self.config.parquet_metadata_cache),
            "httpfs_connection_caching": bool(self.config.httpfs_connection_caching),
            "enable_http_metadata_cache": bool(self.config.enable_http_metadata_cache),
            "config": self.config.config or None,
            "extensions": list(self.config.extensions) or None,
            "init_statements": init_stmts or None,
            "statement_cache_size": max(0, int(self.config.statement_cache_size)),
        }

    def _require_client(self) -> Any:
        """Return the active native DuckDB client or raise `InterfaceError` when closed."""
        client = self._client
        if client is None:
            _raise_closed()
        return client

    def _secret_needs_refresh(
        self,
        secret: DuckDBSecretConfig,
        provider: Any,
        now_monotonic: float,
        *,
        force: bool,
    ) -> bool:
        """Return `True` when a dynamic secret provider is due for refresh."""
        key = secret.name.lower()
        provider_gen = DuckDBCore.probe_provider_generation(provider)
        provider_needs_refresh = DuckDBCore.probe_provider_needs_refresh(provider)
        last_refreshed = self._secret_refresh_times.get(key)
        applied_gen = self._secret_generations.get(key)
        interval_due = last_refreshed is None or (now_monotonic - last_refreshed) >= secret.effective_refresh_interval()
        gen_changed = provider_gen is not None and provider_gen != applied_gen
        return force or interval_due or provider_needs_refresh or gen_changed

    def _record_secret_refresh(
        self,
        secret: DuckDBSecretConfig,
        provider: Any,
        now_monotonic: float,
    ) -> None:
        """Record a successful dynamic secret refresh timestamp and provider generation."""
        key = secret.name.lower()
        self._secret_refresh_times[key] = now_monotonic
        updated_gen = DuckDBCore.probe_provider_generation(provider)
        if updated_gen is not None:
            self._secret_generations[key] = updated_gen

    @staticmethod
    def _validate_arrow_target(table_name: str, columns: Sequence[str] | None) -> list[str] | None:
        """Validate destination table and optional column identifiers for Arrow bulk ingestion."""
        validate_identifier(table_name, "table_name", allow_dots=True)
        if columns is None:
            return None
        col_list: list[str] = []
        for col in columns:
            col_str = str(col)
            validate_identifier(col_str, "column", allow_dots=False)
            col_list.append(col_str)
        return col_list

    @staticmethod
    def _prepare_arrow_payload(
        data: Any,
        columns: Sequence[str] | None,
        col_list: list[str] | None,
    ) -> tuple[Any, list[str] | None] | None:
        """Prepare an Arrow bulk-load payload and validated column list, or `None` for empty tabular input."""
        schema = getattr(data, "schema", None)
        if is_arrow_bulk_input(data) or schema is not None:
            if schema is not None and col_list is None:
                for field_name in getattr(schema, "names", ()):
                    validate_identifier(str(field_name), "column", allow_dots=False)
            payload = data.buffer_view() if isinstance(data, ArrowCursor) and data.used_shm else data
            return payload, col_list

        rows, cols = _table_to_rows_and_cols(data, columns)
        for col in cols:
            validate_identifier(str(col), "column", allow_dots=False)
        if not rows or not cols:
            return None
        dict_rows = [{str(col): DuckDBCore.normalize_param(row[idx]) for idx, col in enumerate(cols)} for row in rows]
        return dict_rows, [str(c) for c in cols]

    @staticmethod
    def _release_arrow_cursors(cursors: Sequence[Any], start_index: int) -> None:
        """Release any unconsumed native Arrow cursors starting at `start_index`."""
        for remaining in cursors[start_index:]:
            release_fn = getattr(remaining, "release", None)
            if callable(release_fn):
                release_fn()


def _identity[T](value: T) -> T:
    """Return `value` unchanged."""
    return value


def _raise_closed(*args: Any, **kwargs: Any) -> NoReturn:
    """Raise the closed-driver error in place of a native call."""
    msg = "DuckDB driver is closed"
    raise InterfaceError(msg)


class SyncDuckDBDriver(_DuckDBDriverBase, SyncDatabaseDriver[DuckDBConfig]):
    """Synchronous DuckDB analytical driver backed by `vertebra.db.adapters.duckdb._native.SyncDuckDBClient`."""

    __slots__ = (
        "_client",
        "_dynamic_secrets",
        "_executed_bootstrap_statements",
        "_fetch_dicts",
        "_fetch_json_bytes",
        "_fetch_msgpack_bytes",
        "_fetch_point_dict",
        "_fetch_point_row",
        "_fetch_raw_json_value",
        "_fetch_rows",
        "_fetch_structs",
        "_fetch_value",
        "_load_from_arrow",
        "_open_cursor",
        "_run_dml",
        "_run_many",
        "_secret_generations",
        "_secret_refresh_times",
        "_select_to_arrow",
        "_stream_arrow_batches",
    )

    _client: "SyncDuckDBClient | None"
    _open_cursor: "Callable[..., SyncDuckDBCursor]"

    def __init__(
        self,
        config: DuckDBConfig | None = None,
        *,
        broker: Any = None,
        _client: "SyncDuckDBClient | None" = None,
    ) -> None:
        resolved, normalized_secrets, dynamic_secrets, bootstrap_statements = self._resolve_duckdb_config(config)
        super().__init__(resolved, broker=broker)
        self._dynamic_secrets = dynamic_secrets
        self._secret_refresh_times = {}
        self._secret_generations = {}
        self._executed_bootstrap_statements = bootstrap_statements
        if _client is not None:
            self._bind_client(_client)
        else:
            native_mod = ensure_module(
                "vertebra.db.adapters.duckdb._native",
                package="vertebra-core[duckdb]",
                extra="duckdb",
            )
            self._bind_client(
                native_mod.SyncDuckDBClient(
                    self.config.resolved_path(),
                    **self._native_client_kwargs(normalized_secrets),
                )
            )
        try:
            self._refresh_dynamic_secrets(force=True)
        except BaseException:
            client = self._client
            self._bind_client(None)
            self._closed = True
            if client is not None:
                client.close()
            raise

    def cursor(self, *, lazy_begin: bool = False) -> "SyncDuckDBCursor":
        """Create a native synchronous DBAPI-style cursor on the driver's client."""
        return self._open_cursor(lazy_begin=lazy_begin)

    def pipeline(self, *, transaction: bool = True) -> "SyncDuckDBPipeline":
        """Create a synchronous delayed-commit query pipeline bound to this driver."""
        return SyncDuckDBPipeline(self, transaction=transaction)

    def begin(self) -> None:
        """Begin an explicit DuckDB transaction on the writer session."""
        if self._dynamic_secrets:
            self._refresh_dynamic_secrets(force=False)
        client = self._require_client()
        if not client.in_transaction:
            client.begin()

    def commit(self) -> None:
        """Commit the active DuckDB transaction when one is open."""
        client = self._require_client()
        if client.in_transaction:
            client.commit()

    def rollback(self) -> None:
        """Roll back the active DuckDB transaction when one is open."""
        client = self._require_client()
        if client.in_transaction:
            client.rollback()

    def savepoint(self, name: str) -> None:
        """Create a transactional savepoint on the active DuckDB transaction."""
        self._require_client().savepoint(name)

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back the active DuckDB transaction to savepoint `name`."""
        self._require_client().rollback_to_savepoint(name)

    def release_savepoint(self, name: str) -> None:
        """Release savepoint `name` on the active DuckDB transaction."""
        self._require_client().release_savepoint(name)

    @contextmanager
    def transaction(self) -> Generator[Self]:
        """Execute a block inside a transaction or nested savepoint when already in a transaction."""
        if self.in_transaction:
            sp_name = f"_vtb_sp_{next(_TX_SAVEPOINT_COUNTER)}"
            self.savepoint(sp_name)
            try:
                yield self
            except BaseException:
                self.rollback_to_savepoint(sp_name)
                raise
            else:
                self.release_savepoint(sp_name)
            return

        self.begin()
        try:
            yield self
        except BaseException:
            self.rollback()
            raise
        else:
            self.commit()

    def cancel(self) -> None:
        """Interrupt any in-flight DuckDB query via `duckdb::InterruptHandle`."""
        client = self._client
        if not self._closed and client is not None:
            client.cancel()

    def close(self) -> None:
        """Close the underlying `SyncDuckDBClient` worker pool."""
        self._closed = True
        client = self._client
        self._bind_client(None)
        if client is not None:
            client.close()

    def refresh_secrets(self, *, force: bool = True) -> None:
        """Evaluate configured `value_provider` secrets and apply `CREATE OR REPLACE TEMPORARY SECRET` when due."""
        self._refresh_dynamic_secrets(force=force)

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DDL or DML statement and return the affected row count."""
        rowcount: int = self._run_dml(sql, parameters)[0]
        return rowcount

    def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        """Execute a DML or DDL statement and return `(rowcount, None)`."""
        result: tuple[int, int | None] = self._run_dml(sql, parameters)
        return result

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a statement across multiple parameter sets and return the affected row count."""
        if not parameter_sets:
            return 0
        return int(self._run_many(sql, parameter_sets))

    @overload
    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: Literal[False] = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]: ...

    @overload
    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: Literal[True],
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], list[str]]: ...

    @overload
    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]: ...

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        """Execute SQL and return `(tuple_rows, column_names)` preserving column names on empty result sets."""
        if list_names:
            if json_decode_mode == "decode":
                raw = self._fetch_rows(sql, parameters, list_names=True)
            else:
                raw = self._fetch_rows(sql, parameters, json_decode_mode=json_decode_mode, list_names=True)
        elif json_decode_mode == "decode":
            raw = self._fetch_rows(sql, parameters)
        else:
            raw = self._fetch_rows(sql, parameters, json_decode_mode=json_decode_mode)
        return cast("tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]", raw)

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
            rows: list[tuple[Any, ...]] = self._fetch_rows(sql, parameters)[0]
        else:
            rows = self._fetch_rows(sql, parameters, json_decode_mode=json_decode_mode)[0]
        return rows

    def fetch_json_bytes(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawJsonResponse:
        """Encode the result as a JSON array of records."""
        result: RawJsonResponse = self._fetch_json_bytes(sql, parameters, status=status)
        return result

    def fetch_msgpack_bytes(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawMsgPackResponse:
        """Encode the result as a MessagePack array of records."""
        result: RawMsgPackResponse = self._fetch_msgpack_bytes(sql, parameters, status=status)
        return result

    def fetch_raw_json_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        status: int = 200,
    ) -> RawJsonResponse | None:
        """Return a single JSON value, or `None` when the query returns no row."""
        result: RawJsonResponse | None = self._fetch_raw_json_value(sql, parameters, status=status)
        return result

    def fetch_structs[T](
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        schema_type: type[T],
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
    ) -> list[T]:
        """Construct schema instances directly from DuckDB rows."""
        result: list[T] = self._fetch_structs(sql, parameters, schema_type, json_decode_mode=json_decode_mode)
        return result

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
            dict_rows: list[Any] = self._fetch_dicts(sql, parameters)
            return dict_rows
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
            struct_rows: list[Any] = result
            return struct_rows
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
        row = self._select_point(sql, parameters, schema_type)
        if row is None:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        return row

    def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query and return the first row or `None` when empty."""
        return self._select_point(sql, parameters, schema_type)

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

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Stream analytical query results into an `ArrowCursor`, spilling to `VTBARROW` SHM at `threshold_rows`."""
        native_cursor = self._select_to_arrow(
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
    ) -> Iterator[Any]:
        """Yield Arrow record batches of at most `batch_size` rows."""
        return self.stream_arrow_batches(sql, parameters, batch_size=batch_size, **kwargs)

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> Generator[Any, None, None]:
        """Stream Arrow record batches from `vertebra.db.adapters.duckdb._native` shared-memory cursors."""
        chunk = max(1, int(batch_size))
        native_cursors = self._stream_arrow_batches(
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
                        yield from table.to_batches(max_chunksize=chunk)
                    else:
                        rows = cursor.to_pylist()
                        for idx in range(0, len(rows), chunk):
                            yield rows[idx : idx + chunk]
        except Exception as exc:
            self._on_native_error(exc)
            raise
        finally:
            self._release_arrow_cursors(native_cursors, idx_cur)

    def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        create_if_missing: bool = False,
        **kwargs: Any,
    ) -> int:
        """Bulk-ingest an `ArrowCursor`, PyArrow Table/RecordBatch, or row sequence via DuckDB `Appender`."""
        col_list = self._validate_arrow_target(table_name, columns)
        if self._client is None:
            _raise_closed()
        prepared = self._prepare_arrow_payload(data, columns, col_list)
        if prepared is None:
            return 0
        payload, effective_cols = prepared
        return int(
            self._load_from_arrow(
                table_name,
                payload,
                columns=effective_cols,
                create_if_missing=create_if_missing,
            )
        )

    def _fallback_fetch_point_dict(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Fallback single-dict fetch for custom `_client` doubles omitting `fetch_point_dict`."""
        rows: list[dict[str, Any]] = self._fetch_dicts(sql, parameters)
        return rows[0] if rows else None

    def _fallback_fetch_point_row(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> tuple[tuple[Any, ...] | None, tuple[str, ...]]:
        """Fallback single-row fetch for custom `_client` doubles omitting `fetch_point_row`."""
        rows, cols = self._fetch_rows(sql, parameters)
        return (rows[0] if rows else None), cols

    def _select_point(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        schema_type: type[Any] | None,
    ) -> Any | None:
        """Fetch and optionally hydrate a single row via point-select fast paths or full-row fallback."""
        if schema_type is None or schema_type is dict:
            return self._fetch_point_dict(sql, parameters)
        raw_row, cols = self._fetch_point_row(sql, parameters)
        if raw_row is None:
            return None
        return self.hydrate_rows((raw_row,), cols, schema_type)[0]

    if TYPE_CHECKING:

        def _require_client(self) -> "SyncDuckDBClient":
            """Return the active native synchronous DuckDB client or raise `InterfaceError` when closed."""
            ...

    def _bind_client(self, client: "SyncDuckDBClient | None") -> None:
        """Set the client and bind call slots directly or through secret-aware wrappers."""
        self._bind_calls(client, self._wrap_secret_call)
        if client is None:
            self._open_cursor = _raise_closed
            return
        if not self._dynamic_secrets:
            self._open_cursor = client.cursor
            return

        def _open_cursor_with_secrets(*, lazy_begin: bool = False) -> "SyncDuckDBCursor":
            self._refresh_dynamic_secrets(force=False)
            return client.cursor(lazy_begin=lazy_begin)

        self._open_cursor = _open_cursor_with_secrets

    def _wrap_secret_call(self, fn: Callable[..., Any]) -> Callable[..., Any]:
        """Wrap a synchronous native client call with dynamic-secret refresh and single 401/403 retry."""

        def _wrapped(*args: Any, **kwargs: Any) -> Any:
            self._refresh_dynamic_secrets(force=False)
            try:
                return fn(*args, **kwargs)
            except Exception as exc:
                if not self._on_native_error(exc):
                    raise
                return fn(*args, **kwargs)

        return _wrapped

    def _on_native_error(self, exc: BaseException) -> bool:
        """Invalidate rejected dynamic secrets and refresh them; return `True` if refreshed."""
        if not self._dynamic_secrets:
            return False
        if not DuckDBCore.invalidate_rejected_credentials(exc, self._dynamic_secrets, self._secret_generations):
            return False
        try:
            self._refresh_dynamic_secrets(force=True)
        except Exception as refresh_exc:
            _logger.debug("DuckDB sync secret refresh after credential rejection failed", exc_info=True)
            exc.add_note(f"DuckDB secret refresh after credential rejection failed: {refresh_exc}")
            return False
        return True

    def _refresh_dynamic_secrets(self, *, force: bool = False) -> None:
        if not self._dynamic_secrets or self._closed or self._client is None:
            return
        client = self._require_client()
        now_monotonic = time.monotonic()
        for secret in self._dynamic_secrets:
            provider = secret.value_provider
            if provider is None:
                continue
            if not self._secret_needs_refresh(secret, provider, now_monotonic, force=force):
                continue
            try:
                resolved = provider()
            except ImproperConfigurationError:
                raise
            except Exception:
                if secret.required:
                    raise
                continue
            if inspect.isawaitable(resolved):
                close_fn = getattr(resolved, "close", None)
                if callable(close_fn):
                    close_fn()
                msg = f"SyncDuckDBDriver secret {secret.name!r} requires a synchronous `value_provider`"
                raise ImproperConfigurationError(msg)
            try:
                ddl = secret.to_create_secret_sql(resolved)
                client.execute(ddl, None)
            except ImproperConfigurationError:
                raise
            except Exception:
                if secret.required:
                    raise
            else:
                self._record_secret_refresh(secret, provider, now_monotonic)


class AsyncDuckDBDriver(_DuckDBDriverBase, AsyncDatabaseDriver[DuckDBConfig]):
    """Asynchronous DuckDB analytical driver backed by `vertebra.db.adapters.duckdb._native.AsyncDuckDBClient`."""

    __slots__ = (
        "_client",
        "_dynamic_secrets",
        "_executed_bootstrap_statements",
        "_fetch_dicts",
        "_fetch_json_bytes",
        "_fetch_msgpack_bytes",
        "_fetch_point_dict",
        "_fetch_point_row",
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

    _client: "AsyncDuckDBClient | None"

    def __init__(
        self,
        config: DuckDBConfig | None = None,
        *,
        broker: Any = None,
        _client: "AsyncDuckDBClient | None" = None,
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
                "vertebra.db.adapters.duckdb._native",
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

    def cursor(self, *, lazy_begin: bool = False) -> "AsyncDuckDBCursor":
        """Create a native asynchronous DBAPI-style cursor on the driver's client."""
        return self._require_client().cursor(lazy_begin=lazy_begin)

    def pipeline(self, *, transaction: bool = True) -> "AsyncDuckDBPipeline":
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
                await shield_cleanup(self.rollback_to_savepoint(sp_name))
                raise
            else:
                await self.release_savepoint(sp_name)
            return

        await self.begin()
        try:
            yield self
        except BaseException:
            await shield_cleanup(self.rollback())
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

    @overload
    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: Literal[False] = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]: ...

    @overload
    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: Literal[True],
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], list[str]]: ...

    @overload
    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]: ...

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        json_decode_mode: Literal["decode", "raw"] = "decode",
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        """Execute SQL and return `(rows, column_names)` asynchronously preserving column names on empty result sets."""
        if list_names:
            if json_decode_mode == "decode":
                raw = await self._fetch_rows(sql, parameters, list_names=True)
            else:
                raw = await self._fetch_rows(sql, parameters, json_decode_mode=json_decode_mode, list_names=True)
        elif json_decode_mode == "decode":
            raw = await self._fetch_rows(sql, parameters)
        else:
            raw = await self._fetch_rows(sql, parameters, json_decode_mode=json_decode_mode)
        return cast("tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]", raw)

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
            struct_rows: list[Any] = result
            return struct_rows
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
        row = await self._select_point(sql, parameters, schema_type)
        if row is None:
            msg = "Query returned no rows"
            raise NotFoundError(msg)
        return row

    async def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query asynchronously and return the first row or `None` when empty."""
        return await self._select_point(sql, parameters, schema_type)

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
        """Stream Arrow record batches asynchronously via `vertebra.db.adapters.duckdb._native`."""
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

    async def _fallback_fetch_point_dict(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Fallback async single-dict fetch for custom `_client` doubles omitting `fetch_point_dict`."""
        rows: list[dict[str, Any]] = await self._fetch_dicts(sql, parameters)
        return rows[0] if rows else None

    async def _fallback_fetch_point_row(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> tuple[tuple[Any, ...] | None, tuple[str, ...]]:
        """Fallback async single-row fetch for custom `_client` doubles omitting `fetch_point_row`."""
        rows, cols = await self._fetch_rows(sql, parameters)
        return (rows[0] if rows else None), cols

    async def _select_point(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None,
        schema_type: type[Any] | None,
    ) -> Any | None:
        """Fetch and optionally hydrate a single row asynchronously via point-select fast paths or fallback."""
        if schema_type is None or schema_type is dict:
            return await self._fetch_point_dict(sql, parameters)
        raw_row, cols = await self._fetch_point_row(sql, parameters)
        if raw_row is None:
            return None
        return self.hydrate_rows((raw_row,), cols, schema_type)[0]

    if TYPE_CHECKING:

        def _require_client(self) -> "AsyncDuckDBClient":
            """Return the active native asynchronous DuckDB client or raise `InterfaceError` when closed."""
            ...

    def _bind_client(self, client: "AsyncDuckDBClient | None") -> None:
        """Set the client and bind call slots directly or through secret-aware wrappers."""
        self._bind_calls(client, self._wrap_secret_call)

    def _wrap_secret_call(self, fn: Callable[..., Any]) -> Callable[..., Any]:
        """Wrap an asynchronous native client call with dynamic-secret refresh and single 401/403 retry."""

        async def _wrapped(*args: Any, **kwargs: Any) -> Any:
            await self._refresh_dynamic_secrets(force=not self._initial_secrets_applied)
            try:
                return await fn(*args, **kwargs)
            except Exception as exc:
                if not await self._on_native_error(exc):
                    raise
                return await fn(*args, **kwargs)

        return _wrapped

    async def _on_native_error(self, exc: BaseException) -> bool:
        """Invalidate rejected dynamic secrets and refresh them; return `True` if refreshed."""
        if not self._dynamic_secrets:
            return False
        if not DuckDBCore.invalidate_rejected_credentials(exc, self._dynamic_secrets, self._secret_generations):
            return False
        try:
            await self._refresh_dynamic_secrets(force=True)
        except Exception as refresh_exc:
            _logger.debug("DuckDB async secret refresh after credential rejection failed", exc_info=True)
            exc.add_note(f"DuckDB secret refresh after credential rejection failed: {refresh_exc}")
            return False
        return True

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


class SyncDuckDBPipeline(_SyncSQLPipelineBase[SyncDuckDBDriver]):
    """Synchronous delayed-commit query pipeline batching operations on `SyncDuckDBDriver`."""

    __slots__ = ()

    _lazy_scope = False
    _rollback_on_results_error = False
    _pass_schema_type = True

    _driver: SyncDuckDBDriver

    def __init__(self, driver: SyncDuckDBDriver, *, transaction: bool = True) -> None:
        """Initialize a pipeline bound to the given DuckDB driver."""
        super().__init__(driver, transaction=transaction)


class AsyncDuckDBPipeline(_AsyncSQLPipelineBase[AsyncDuckDBDriver]):
    """Asynchronous delayed-commit query pipeline batching operations on `AsyncDuckDBDriver`."""

    __slots__ = ()

    _lazy_scope = False
    _rollback_on_results_error = False
    _pass_schema_type = True

    _driver: AsyncDuckDBDriver

    def __init__(self, driver: AsyncDuckDBDriver, *, transaction: bool = True) -> None:
        """Initialize a pipeline bound to the given DuckDB driver."""
        super().__init__(driver, transaction=transaction)
