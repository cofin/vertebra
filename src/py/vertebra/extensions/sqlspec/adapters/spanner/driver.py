"""Cloud Spanner synchronous and asynchronous SQLSpec drivers over pure-Rust Vertebra drivers."""

from collections.abc import AsyncGenerator, Callable, Generator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from sqlspec.core import SQL, ArrowResult, ParameterStyle, StackResult, StatementConfig, StatementStack
from sqlspec.driver import ExecutionResult
from sqlspec.storage import StorageBridgeJob

from vertebra.db.adapters.spanner import (
    Mutation,
    MutationGroup,
    StalenessBound,
    SyncSpannerDriver,
)
from vertebra.db.adapters.spanner.core import SpannerCore
from vertebra.db.driver import NotSupportedError
from vertebra.extensions.sqlspec.adapters.spanner.core import (
    SpannerConnection,
    compile_spanner_statement,
    default_statement_config,
    encode_spanner_batch_parameters,
    map_spanner_exception,
    normalize_spanner_dialect,
    sqlspec_dialect_name,
)
from vertebra.extensions.sqlspec.adapters.spanner.data_dictionary import (
    SpannerAsyncDataDictionary,
    SpannerSyncDataDictionary,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver, callable_accepts_param
from vertebra.extensions.sqlspec.driver.base import arrow_cursor_to_pyarrow
from vertebra.extensions.sqlspec.storage import SQLSpecObjectStoreBackend
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_pyarrow
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from sqlspec.storage import StorageDestination, StorageFormat, StorageTelemetry

    from vertebra.extensions.sqlspec.adapters.spanner.config import SpannerDriverFeatures

__all__ = (
    "SpannerAsyncDriver",
    "SpannerSyncDriver",
)


class _DriverDialectDescriptor:
    """Slot-compatible descriptor exposing class-level default dialect and per-instance overrides."""

    __slots__ = ("_default",)

    def __init__(self, default: str) -> None:
        self._default = default

    def __get__(self, instance: Any, owner: type[Any] | None = None) -> str:
        if instance is None:
            return self._default
        value = getattr(instance, "_dialect_value", None)
        return str(value) if value is not None else self._default

    def __set__(self, instance: Any, value: str) -> None:
        instance._dialect_value = str(value)


def _native_calls(connection: Any) -> tuple[Callable[..., Any] | None, Callable[..., Any] | None]:
    """Bind available native operations once while leaving session options dynamic."""
    fetch = getattr(connection, "execute_with_description", None)
    dml = getattr(connection, "execute_dml", None)
    if not callable(dml):
        dml = getattr(connection, "execute", None)
    return fetch if callable(fetch) else None, dml if callable(dml) else None


class _SpannerDriverMixin:
    """Shared dialect helpers inherited by synchronous and asynchronous drivers."""

    __slots__ = ()

    dialect: Any = _DriverDialectDescriptor("spanner")
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.NAMED_AT

    if TYPE_CHECKING:
        connection: Any
        driver_features: dict[str, Any]
        _staleness: StalenessBound | None
        _active_snapshot: Any
        _read_only: bool
        _in_transaction: bool
        _session_managed_tx: bool
        _lazy_begin: bool
        _spanner_dialect: Literal["googlesql", "spangres"]
        _dialect_value: str
        _storage_backend: SQLSpecObjectStoreBackend | None
        _cached_fetch_rows: Callable[..., Any]
        _cached_run_dml: Callable[..., Any]
        _native_fetch: Callable[..., Any] | None
        _native_dml: Callable[..., Any] | None

    @property
    def core_driver(self) -> Any:
        """Return the underlying Vertebra driver connection."""
        return self.connection

    @property
    def in_transaction(self) -> bool:
        """Return whether this session is bound to an active ``ReadWrite`` transaction."""
        return self._in_transaction

    @property
    def lazy_begin(self) -> bool:
        """Return whether this session defers ``BeginTransaction`` until the first statement."""
        return self._lazy_begin

    @property
    def is_read_only(self) -> bool:
        """Return whether this session is bound to a lock-free ``ReadOnly`` snapshot."""
        return self._read_only

    @property
    def spanner_dialect(self) -> Literal["googlesql", "spangres"]:
        """Return the internal Spanner dialect literal for native Rust client calls."""
        return self._spanner_dialect

    @property
    def staleness(self) -> StalenessBound | None:
        """Return the ``StalenessBound`` configured on this snapshot session, if any."""
        return self._staleness

    def snapshot(self, staleness: StalenessBound | None = None, *, multi_use: bool = True) -> Any:
        """Open a lock-free ReadOnly Spanner snapshot."""
        return self.connection.snapshot(staleness, multi_use=multi_use)

    def resolve_last_inserted_id(self, cursor: Any) -> int | str | None:
        """Return `None` so cached `INSERT` paths stay aligned with Spanner `dispatch_execute`."""
        return None

    def _init_spanner_state(
        self,
        inferred: Literal["googlesql", "spangres"],
        *,
        read_only: bool,
        in_transaction: bool,
        lazy_begin: bool,
        staleness: StalenessBound | None,
        active_snapshot: Any,
        storage_backend: SQLSpecObjectStoreBackend | None,
    ) -> None:
        driver = cast("Any", self)
        driver._spanner_dialect = inferred
        driver._dialect_value = sqlspec_dialect_name(inferred)
        driver._read_only = bool(read_only)
        driver._in_transaction = bool(in_transaction)
        driver._session_managed_tx = bool(in_transaction)
        driver._lazy_begin = bool(lazy_begin)
        driver._staleness = staleness
        driver._active_snapshot = active_snapshot
        driver._storage_backend = storage_backend

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build the default GoogleSQL Spanner ``StatementConfig``."""
        return default_statement_config()

    def _cache_hit_callables(self) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Return the session-aware callables the cache-hit executor calls, or `None` to register no executor."""
        if (self._native_fetch is None or self._native_dml is None) and not callable(
            getattr(self.connection, "cursor", None)
        ):
            return None
        return self._cached_fetch_rows, self._cached_run_dml

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_spanner_exception(exc)

    def _cursor_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {}
        staleness = (
            self._staleness if self._staleness is not None else getattr(self._active_snapshot, "staleness", None)
        )
        if staleness is not None:
            kwargs["staleness"] = staleness
        features = self.driver_features or {}
        request_tag = features.get("request_tag")
        if request_tag is not None:
            kwargs["request_tag"] = request_tag
        transaction_tag = features.get("transaction_tag")
        if transaction_tag is not None:
            kwargs["transaction_tag"] = transaction_tag
        active_tx = getattr(self.connection, "active_transaction", None)
        if not self._read_only and (
            self._lazy_begin
            or (self._in_transaction and bool(features.get("lazy_begin", False)))
            or bool(getattr(active_tx, "lazy_begin", False))
        ):
            kwargs["lazy_begin"] = True
        return kwargs

    def _require_writable(self, action: str) -> None:
        if self._read_only:
            msg = f"Cannot execute {action} inside a read-only Spanner snapshot session"
            raise ImproperConfigurationError(msg)

    def _build_dispatch_result(self, cursor: Any, rows: Any, description: Any) -> ExecutionResult:
        driver = cast("Any", self)
        if description is not None:
            return cast(
                "ExecutionResult",
                driver.create_execution_result(
                    cursor,
                    selected_data=rows,
                    column_names=[column[0] for column in description],
                    data_row_count=len(rows),
                    is_select_result=True,
                    row_format="tuple",
                ),
            )
        return cast(
            "ExecutionResult",
            driver.create_execution_result(
                cursor, rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount)
            ),
        )

    def _prepare_execute_many(self, statement: SQL) -> tuple[str, list[str | None]]:
        self._require_writable("ExecuteBatchDml")
        sql, prepared = statement.compile()
        param_sets = encode_spanner_batch_parameters(prepared, dialect=self._spanner_dialect)
        if not param_sets:
            return sql, []
        json_sets = [
            SpannerCore.encode_parameters_json(param_set, dialect=self._spanner_dialect) for param_set in param_sets
        ]
        return sql, json_sets

    def _prepare_script(self, statement: SQL) -> tuple[list[str], list[str], Any]:
        statements = cast("Any", self).split_script_statements(statement.raw_sql, statement.statement_config)
        if not statements:
            return [], [], None
        ddl_batch = [stmt for stmt in statements if _is_ddl_sql(stmt)]
        if ddl_batch or any(not _is_read_sql(stmt) for stmt in statements):
            self._require_writable("script DML/DDL")
        return statements, ddl_batch, getattr(self.connection, "update_ddl", None)

    def _prepare_dml_stack(
        self,
        stack: StatementStack,
        continue_on_error: bool,
    ) -> tuple[Any, list[tuple[str, Any]]] | None:
        raw_stack: Any = stack
        if not isinstance(raw_stack, StatementStack):
            msg = "execute_stack expects a StatementStack instance"
            raise TypeError(msg)
        if not stack:
            msg = "Cannot execute an empty StatementStack"
            raise ValueError(msg)
        operations = stack.operations
        batch_fn = getattr(self.connection, "execute_batch_dml", None)
        if (
            continue_on_error
            or self._read_only
            or not callable(batch_fn)
            or not all(op.method == "execute" for op in operations)
        ):
            return None
        driver = cast("Any", self)
        compiled_batch: list[tuple[str, Any]] = []
        for op in operations:
            op_kwargs = dict(op.keyword_arguments or {})
            stmt_cfg = op_kwargs.pop("statement_config", None)
            prepared_stmt = driver.prepare_statement(
                op.statement,
                op.arguments,
                statement_config=stmt_cfg or driver.statement_config,
                kwargs=op_kwargs,
            )
            if prepared_stmt.returns_rows() or _is_ddl_sql(prepared_stmt.raw_sql):
                return None
            sql, params_json = compile_spanner_statement(prepared_stmt, dialect=self.dialect)
            compiled_batch.append((sql, _decode_compiled_params(params_json)))
        if not compiled_batch:
            return None
        return batch_fn, compiled_batch

    def _prepare_partitioned_dml(
        self,
        statement: str | SQL,
        parameters: Mapping[str, Any] | Sequence[Any] | None,
        exclude_txn_from_change_streams: bool,
    ) -> tuple[str, Any, dict[str, Any]]:
        self._require_writable("Partitioned DML")
        driver = cast("Any", self)
        sql_obj = (
            statement
            if isinstance(statement, SQL)
            else SQL(statement, parameters, statement_config=driver.statement_config)
        )
        sql, params_json = compile_spanner_statement(sql_obj, dialect=self.dialect)
        params = _decode_compiled_params(params_json)
        pdml_kwargs: dict[str, Any] = {}
        if exclude_txn_from_change_streams:
            pdml_kwargs["exclude_txn_from_change_streams"] = True
        return sql, params, pdml_kwargs

    def _prepare_batch_dml(
        self,
        statements: Sequence[tuple[str, Mapping[str, Any] | Sequence[Any] | None]],
        request_tag: str | None,
        transaction_tag: str | None,
    ) -> tuple[list[tuple[str, Any]], dict[str, Any]]:
        self._require_writable("ExecuteBatchDml")
        driver = cast("Any", self)
        compiled: list[tuple[str, Any]] = []
        for sql, params in statements:
            compiled_sql, params_json = compile_spanner_statement(
                SQL(sql, params, statement_config=driver.statement_config),
                dialect=self.dialect,
            )
            compiled.append((compiled_sql, _decode_compiled_params(params_json)))
        batch_kwargs: dict[str, Any] = {}
        if request_tag is not None:
            batch_kwargs["request_tag"] = request_tag
        if transaction_tag is not None:
            batch_kwargs["transaction_tag"] = transaction_tag
        return compiled, batch_kwargs

    def _prepare_native_arrow(
        self,
        statement: Any,
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
    ) -> tuple[SQL, str, Any, dict[str, Any]]:
        driver = cast("Any", self)
        stmt_kwargs = dict(kwargs)
        native_kwargs: dict[str, Any] = {}
        data_boost = stmt_kwargs.pop("data_boost", None)
        data_boost_enabled = stmt_kwargs.pop("data_boost_enabled", None)
        if data_boost is not None:
            native_kwargs["data_boost_enabled"] = bool(data_boost)
        elif data_boost_enabled is not None:
            native_kwargs["data_boost_enabled"] = bool(data_boost_enabled)
        max_partitions = stmt_kwargs.pop("max_partitions", None)
        if max_partitions is not None:
            native_kwargs["max_partitions"] = int(max_partitions)
        staleness = stmt_kwargs.pop("staleness", None)
        effective_staleness = staleness if staleness is not None else self._staleness
        if effective_staleness is not None:
            native_kwargs["staleness"] = effective_staleness
        prepared = driver.prepare_statement(
            statement,
            parameters,
            statement_config=statement_config or driver.statement_config,
            kwargs=stmt_kwargs,
        )
        sql, params_json = compile_spanner_statement(prepared, dialect=self.dialect)
        return prepared, sql, _decode_compiled_params(params_json), native_kwargs

    def _build_arrow_load_job(
        self,
        table: str,
        loaded: int,
        overwrite: bool,
        telemetry: Any,
    ) -> StorageBridgeJob:
        return cast(
            "StorageBridgeJob",
            cast("Any", self)._storage_job(
                {
                    "destination": table,
                    "rows_processed": loaded,
                    "format": "arrow",
                    "extra": {"upsert": not overwrite},
                },
                telemetry,
                status="completed",
            ),
        )


class SpannerSyncDriver(_SpannerDriverMixin, BaseSyncDriver):
    """Cloud Spanner synchronous SQLSpec driver supporting GoogleSQL and Spangres."""

    __slots__ = (
        "_active_snapshot",
        "_dialect_value",
        "_in_transaction",
        "_lazy_begin",
        "_native_dml",
        "_native_fetch",
        "_read_only",
        "_session_managed_tx",
        "_spanner_dialect",
        "_staleness",
        "_storage_backend",
    )

    _arrow_execution_options: ClassVar[tuple[str, ...]] = (
        *BaseSyncDriver._arrow_execution_options,
        "data_boost",
        "max_partitions",
        "staleness",
    )

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: "SpannerDriverFeatures | dict[str, Any] | None" = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
        tenant_predicate: Any = None,
        tenant_id: Any = None,
        read_only: bool = False,
        in_transaction: bool = False,
        staleness: StalenessBound | None = None,
        active_snapshot: Any = None,
        storage_backend: SQLSpecObjectStoreBackend | None = None,
        lazy_begin: bool = False,
    ) -> None:
        _reject_tenant_isolation(tenant_predicate, tenant_id, driver_features)
        inferred = _infer_spanner_dialect(connection, statement_config)
        resolved_stmt = _resolve_spanner_statement_config(connection, statement_config, inferred)
        self._native_fetch, self._native_dml = _native_calls(connection)
        super().__init__(
            connection,
            resolved_stmt,
            driver_features=cast("dict[str, Any] | None", driver_features),
            observability=observability,
            shared_pool=shared_pool,
        )
        self._init_spanner_state(
            inferred,
            read_only=read_only,
            in_transaction=in_transaction,
            lazy_begin=lazy_begin,
            staleness=staleness,
            active_snapshot=active_snapshot,
            storage_backend=storage_backend,
        )
        self._data_dictionary = SpannerSyncDataDictionary(dialect=self.dialect)

    @property
    def data_dictionary(self) -> SpannerSyncDataDictionary:
        """Return the Spanner synchronous data dictionary."""
        return cast("SpannerSyncDataDictionary", self._data_dictionary)

    @contextmanager
    def with_cursor(self, connection: Any) -> Generator[Any]:
        """Yield a native Spanner cursor configured with session staleness and tags, closing on exit."""
        cursor = connection.cursor(**self._cursor_kwargs())
        try:
            yield cursor
        finally:
            cursor.close()

    def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a compiled query, DML, or DDL statement through the native cursor."""
        sql, params_json = compile_spanner_statement(statement, dialect=self.dialect)
        if self._read_only and not _is_read_sql(sql):
            self._require_writable("DML/DDL")
        self._cache_statement(statement)
        cursor.execute(sql, params_json)
        description = cursor.description
        rows = cursor.fetchall() if description is not None else None
        return self._build_dispatch_result(cursor, rows, description)

    def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a parameterized batch via the native cursor ``executemany`` path."""
        sql, json_sets = self._prepare_execute_many(statement)
        if not json_sets:
            return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)
        cursor.executemany(sql, json_sets)
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            is_many_result=True,
        )

    def dispatch_execute_script(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a script of Spanner DDL and/or DML statements."""
        statements, ddl_batch, update_ddl_fn = self._prepare_script(statement)
        if not statements:
            return self.create_execution_result(
                cursor, statement_count=0, successful_statements=0, is_script_result=True
            )
        if ddl_batch and len(ddl_batch) == len(statements):
            if callable(update_ddl_fn):
                update_ddl_fn(ddl_batch)
            else:
                for stmt in ddl_batch:
                    cursor.execute(stmt, None)
        else:
            for stmt in statements:
                if _is_ddl_sql(stmt) and callable(update_ddl_fn):
                    update_ddl_fn([stmt])
                else:
                    cursor.execute(stmt, None)
        return self.create_execution_result(
            cursor,
            statement_count=len(statements),
            successful_statements=len(statements),
            is_script_result=True,
        )

    def execute_stack(
        self,
        stack: StatementStack,
        *,
        continue_on_error: bool = False,
    ) -> tuple[StackResult, ...]:
        """Execute a ``StatementStack``, coalescing pure DML stacks into ``ExecuteBatchDml``."""
        dml_stack = self._prepare_dml_stack(stack, continue_on_error)
        if dml_stack is not None:
            batch_fn, compiled_batch = dml_stack
            exc_handler = self.handle_database_exceptions()
            with exc_handler:
                counts = cast("Sequence[Any]", batch_fn(compiled_batch))
                return tuple(StackResult(rows_affected=int(count)) for count in counts)
            self._check_pending_exception(exc_handler)
        return super().execute_stack(stack, continue_on_error=continue_on_error)

    def execute_partitioned_dml(
        self,
        statement: str | SQL,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        *,
        exclude_txn_from_change_streams: bool = False,
    ) -> int:
        """Execute a large-scale Partitioned DML statement across database splits."""
        sql, params, pdml_kwargs = self._prepare_partitioned_dml(statement, parameters, exclude_txn_from_change_streams)
        exc_handler = self.handle_database_exceptions()
        with exc_handler:
            return int(self.connection.execute_partitioned_dml(sql, params, **pdml_kwargs))
        self._check_pending_exception(exc_handler)
        return 0

    def execute_batch_dml(
        self,
        statements: Sequence[tuple[str, Mapping[str, Any] | Sequence[Any] | None]],
        *,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> list[int]:
        """Execute multiple DML statements in a single ``ExecuteBatchDml`` RPC."""
        compiled, batch_kwargs = self._prepare_batch_dml(statements, request_tag, transaction_tag)
        exc_handler = self.handle_database_exceptions()
        with exc_handler:
            return [int(c) for c in self.connection.execute_batch_dml(compiled, **batch_kwargs)]
        self._check_pending_exception(exc_handler)
        return []

    def run_in_transaction(
        self,
        fn: Any,
        *,
        max_attempts: int = 5,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
    ) -> Any:
        """Execute ``fn(tx)`` inside an atomic ReadWrite transaction with wound-wait retry."""
        self._require_writable("ReadWrite transaction")
        exc_handler = self.handle_database_exceptions()
        with exc_handler:
            return self.connection.run_in_transaction(
                fn,
                max_attempts=max_attempts,
                transaction_tag=transaction_tag,
                max_commit_delay_ms=max_commit_delay_ms,
            )
        self._check_pending_exception(exc_handler)
        return None

    def apply_mutations(
        self,
        mutations: Sequence[Mutation | Mapping[str, Any]],
        *,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
    ) -> dict[str, Any]:
        """Commit buffered Cloud Spanner ``Mutation`` objects atomically."""
        self._require_writable("mutations")
        exc_handler = self.handle_database_exceptions()
        with exc_handler:
            return dict(
                self.connection.apply_mutations(
                    mutations,
                    transaction_tag=transaction_tag,
                    max_commit_delay_ms=max_commit_delay_ms,
                )
            )
        self._check_pending_exception(exc_handler)
        return {}

    def batch_write(
        self,
        mutation_groups: Sequence[MutationGroup | Sequence[Mutation | Mapping[str, Any]]],
        *,
        exclude_txn_from_change_streams: bool = False,
    ) -> list[dict[str, Any]]:
        """Commit independent ``MutationGroup`` batches via ``BatchWrite``."""
        self._require_writable("BatchWrite")
        exc_handler = self.handle_database_exceptions()
        with exc_handler:
            return list(
                self.connection.batch_write(
                    mutation_groups,
                    exclude_txn_from_change_streams=exclude_txn_from_change_streams,
                )
            )
        self._check_pending_exception(exc_handler)
        return []

    def update_ddl(self, statements: Sequence[str] | str) -> str:
        """Apply Spanner schema DDL statements via DatabaseAdmin."""
        self._require_writable("DDL")
        exc_handler = self.handle_database_exceptions()
        with exc_handler:
            return str(self.connection.update_ddl(statements))
        self._check_pending_exception(exc_handler)
        return ""

    def select_to_arrow(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        return_format: str = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any | None = None,
        **kwargs: Any,
    ) -> ArrowResult:
        """Execute a parallel ``PartitionQuery`` scan into a SQLSpec ``ArrowResult``."""
        ensure_pyarrow()
        native_arrow_fn = getattr(self.connection, "select_to_arrow", None)
        if callable(native_arrow_fn):
            prepared, sql, params, native_kwargs = self._prepare_native_arrow(
                statement, parameters, statement_config, kwargs
            )
            exc_handler = self.handle_database_exceptions()
            with exc_handler:
                cursor = native_arrow_fn(sql, params, **native_kwargs)
                arrow_data, num_rows = arrow_cursor_to_pyarrow(cursor, return_format)
                return ArrowResult(statement=prepared, data=arrow_data, rows_affected=num_rows)
            self._check_pending_exception(exc_handler)
        return super().select_to_arrow(
            statement,
            *parameters,
            statement_config=statement_config,
            return_format=cast("Any", return_format),
            native_only=native_only,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
            **kwargs,
        )

    def select_to_storage(
        self,
        statement: SQL | str,
        destination: "StorageDestination",
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        partitioner: dict[str, object] | None = None,
        format_hint: "StorageFormat | None" = None,
        telemetry: "StorageTelemetry | None" = None,
        **kwargs: Any,
    ) -> StorageBridgeJob:
        """Stream a Spanner SELECT query directly into object storage via Arrow."""
        ensure_pyarrow()
        arrow_result = self._select_for_storage(statement, *parameters, statement_config=statement_config, **kwargs)
        telemetry_payload = self._write_storage_result(
            arrow_result, destination, format_hint=format_hint, pipeline=self._storage_pipeline()
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    def load_from_arrow(
        self,
        table: str,
        source: Any,
        *,
        partitioner: dict[str, object] | None = None,
        overwrite: bool = False,
        telemetry: Any | None = None,
        stage_table: bool | str | None = None,
        conflict_keys: Sequence[str] | None = None,
        on_conflict: str = "update",
        exclude_update_columns: Sequence[str] | None = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: Mapping[str, str] | None = None,
    ) -> StorageBridgeJob:
        """Load Arrow records into Cloud Spanner using chunked atomic mutations."""
        self._require_writable("load_from_arrow")
        ensure_pyarrow()
        load_fn = getattr(self.connection, "load_from_arrow", None)
        if not callable(load_fn):
            return super().load_from_arrow(
                table, source, partitioner=partitioner, overwrite=overwrite, telemetry=telemetry
            )
        exc_handler = self.handle_database_exceptions()
        with exc_handler:
            loaded = int(cast("Any", load_fn)(table, source, upsert=not overwrite))
            return self._build_arrow_load_job(table, loaded, overwrite, telemetry)
        self._check_pending_exception(exc_handler)
        return self._storage_job({"destination": table}, telemetry, status="failed")

    def begin(self, *, lazy_begin: bool = False) -> None:
        """Begin an explicit interactive Spanner ``ReadWrite`` transaction."""
        self._require_writable("ReadWrite transaction")
        if self._session_managed_tx and self._in_transaction:
            return
        if lazy_begin and callable_accepts_param(self.connection.begin, "lazy_begin", allow_var_keyword=True):
            self.connection.begin(lazy_begin=True)
        else:
            self.connection.begin()
        self._lazy_begin = bool(lazy_begin)
        self._in_transaction = True

    def commit(self) -> None:
        """Commit the active interactive Spanner ``ReadWrite`` transaction."""
        if self._read_only or (self._session_managed_tx and self._in_transaction):
            return
        self.connection.commit()
        self._in_transaction = False
        self._lazy_begin = False

    def rollback(self) -> None:
        """Roll back the active interactive Spanner ``ReadWrite`` transaction."""
        if not self._read_only:
            self.connection.rollback()
            self._in_transaction = False
            self._lazy_begin = False

    def create_savepoint(self, name: str) -> None:
        """Raise ``NotSupportedError`` because Cloud Spanner does not support SQL savepoints."""
        msg = "Cloud Spanner does not support SQL savepoints"
        raise NotSupportedError(msg)

    def _cache_hit_owner(self) -> type[BaseSyncDriver]:
        """Return `SpannerSyncDriver` because it overrides `with_cursor` and `resolve_last_inserted_id`."""
        return SpannerSyncDriver

    def _cached_fetch_rows(self, sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Fetch cached rows directly unless the session needs a configured cursor."""
        if self._read_only and not _is_read_sql(sql):
            self._require_writable("DML/DDL")
        options = self._cursor_kwargs()
        if not options and self._native_fetch is not None:
            result: tuple[list[tuple[Any, ...]], tuple[str, ...]] = self._native_fetch(sql, params)
            return result
        cursor = self.connection.cursor(**options)
        try:
            cursor.execute(sql, params)
            description = cursor.description
            if description is None:
                return [], ()
            return cursor.fetchall(), tuple(column[0] for column in description)
        finally:
            cursor.close()

    def _cached_run_dml(self, sql: str, params: Any = ()) -> tuple[int, Any]:
        """Run a cached write after checking snapshot access and session options."""
        if self._read_only and not _is_read_sql(sql):
            self._require_writable("DML/DDL")
        options = self._cursor_kwargs()
        if not options and self._native_dml is not None:
            result = self._native_dml(sql, params)
            count = result[0] if isinstance(result, tuple) else result
            return BaseSyncDriver._normalize_rowcount(count), None
        cursor = self.connection.cursor(**options)
        try:
            cursor.execute(sql, params)
            return BaseSyncDriver._normalize_rowcount(cursor.rowcount), None
        finally:
            cursor.close()


class SpannerAsyncDriver(_SpannerDriverMixin, BaseAsyncDriver):
    """Cloud Spanner asynchronous SQLSpec driver supporting GoogleSQL and Spangres."""

    __slots__ = (
        "_active_snapshot",
        "_dialect_value",
        "_in_transaction",
        "_lazy_begin",
        "_native_dml",
        "_native_fetch",
        "_read_only",
        "_session_managed_tx",
        "_spanner_dialect",
        "_staleness",
        "_storage_backend",
    )

    _arrow_execution_options: ClassVar[tuple[str, ...]] = (
        *BaseAsyncDriver._arrow_execution_options,
        "data_boost",
        "max_partitions",
        "staleness",
    )

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: "SpannerDriverFeatures | dict[str, Any] | None" = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
        tenant_predicate: Any = None,
        tenant_id: Any = None,
        read_only: bool = False,
        in_transaction: bool = False,
        staleness: StalenessBound | None = None,
        active_snapshot: Any = None,
        storage_backend: SQLSpecObjectStoreBackend | None = None,
        lazy_begin: bool = False,
    ) -> None:
        _reject_tenant_isolation(tenant_predicate, tenant_id, driver_features)
        if isinstance(connection, (SyncSpannerDriver, SpannerConnection)):
            msg = (
                f"{type(self).__name__} requires an AsyncSpannerDriver or native async connection; "
                f"got {type(connection).__name__}"
            )
            raise ImproperConfigurationError(msg)
        inferred = _infer_spanner_dialect(connection, statement_config)
        resolved_stmt = _resolve_spanner_statement_config(connection, statement_config, inferred)
        self._native_fetch, self._native_dml = _native_calls(connection)
        super().__init__(
            connection,
            resolved_stmt,
            driver_features=cast("dict[str, Any] | None", driver_features),
            observability=observability,
            shared_pool=shared_pool,
        )
        self._init_spanner_state(
            inferred,
            read_only=read_only,
            in_transaction=in_transaction,
            lazy_begin=lazy_begin,
            staleness=staleness,
            active_snapshot=active_snapshot,
            storage_backend=storage_backend,
        )
        self._data_dictionary = SpannerAsyncDataDictionary(dialect=self.dialect)

    @property
    def data_dictionary(self) -> SpannerAsyncDataDictionary:
        """Return the Spanner asynchronous data dictionary."""
        return cast("SpannerAsyncDataDictionary", self._data_dictionary)

    @asynccontextmanager
    async def with_cursor(self, connection: Any) -> AsyncGenerator[Any]:
        """Yield an async native Spanner cursor configured with session staleness and tags, closing on exit."""
        cursor_fn: Any = getattr(connection, "cursor", None)
        if not callable(cursor_fn):
            msg = f"{type(connection).__name__} does not provide cursor()"
            raise AttributeError(msg)
        cursor: Any = cursor_fn(**self._cursor_kwargs())
        try:
            yield cursor
        finally:
            await cursor.close()

    async def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Asynchronously execute a compiled query, DML, or DDL statement through the native cursor."""
        sql, params_json = compile_spanner_statement(statement, dialect=self.dialect)
        if self._read_only and not _is_read_sql(sql):
            self._require_writable("DML/DDL")
        self._cache_statement(statement)
        await cursor.execute(sql, params_json)
        description = cursor.description
        rows = await cursor.fetchall() if description is not None else None
        return self._build_dispatch_result(cursor, rows, description)

    async def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Asynchronously execute a parameterized batch via the native cursor ``executemany`` path."""
        sql, json_sets = self._prepare_execute_many(statement)
        if not json_sets:
            return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)
        await cursor.executemany(sql, json_sets)
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            is_many_result=True,
        )

    async def dispatch_execute_script(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Asynchronously execute a script of Spanner DDL and/or DML statements."""
        statements, ddl_batch, update_ddl_fn = self._prepare_script(statement)
        if not statements:
            return self.create_execution_result(
                cursor, statement_count=0, successful_statements=0, is_script_result=True
            )
        if ddl_batch and len(ddl_batch) == len(statements):
            if callable(update_ddl_fn):
                await cast("Any", update_ddl_fn)(ddl_batch)
            else:
                for stmt in ddl_batch:
                    await cursor.execute(stmt, None)
        else:
            for stmt in statements:
                if _is_ddl_sql(stmt) and callable(update_ddl_fn):
                    await cast("Any", update_ddl_fn)([stmt])
                else:
                    await cursor.execute(stmt, None)
        return self.create_execution_result(
            cursor,
            statement_count=len(statements),
            successful_statements=len(statements),
            is_script_result=True,
        )

    async def execute_stack(
        self,
        stack: StatementStack,
        *,
        continue_on_error: bool = False,
    ) -> tuple[StackResult, ...]:
        """Asynchronously execute a ``StatementStack``, coalescing pure DML stacks into ``ExecuteBatchDml``."""
        dml_stack = self._prepare_dml_stack(stack, continue_on_error)
        if dml_stack is not None:
            batch_fn, compiled_batch = dml_stack
            exc_handler = self.handle_database_exceptions()
            async with exc_handler:
                counts = await batch_fn(compiled_batch)
                return tuple(StackResult(rows_affected=int(count)) for count in counts)
            self._check_pending_exception(exc_handler)
        return await super().execute_stack(stack, continue_on_error=continue_on_error)

    async def execute_partitioned_dml(
        self,
        statement: str | SQL,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        *,
        exclude_txn_from_change_streams: bool = False,
    ) -> int:
        """Asynchronously execute a large-scale Partitioned DML statement across database splits."""
        sql, params, pdml_kwargs = self._prepare_partitioned_dml(statement, parameters, exclude_txn_from_change_streams)
        exc_handler = self.handle_database_exceptions()
        async with exc_handler:
            return int(await self.connection.execute_partitioned_dml(sql, params, **pdml_kwargs))
        self._check_pending_exception(exc_handler)
        return 0

    async def execute_batch_dml(
        self,
        statements: Sequence[tuple[str, Mapping[str, Any] | Sequence[Any] | None]],
        *,
        request_tag: str | None = None,
        transaction_tag: str | None = None,
    ) -> list[int]:
        """Asynchronously execute multiple DML statements in a single ``ExecuteBatchDml`` RPC."""
        compiled, batch_kwargs = self._prepare_batch_dml(statements, request_tag, transaction_tag)
        exc_handler = self.handle_database_exceptions()
        async with exc_handler:
            return [int(c) for c in await self.connection.execute_batch_dml(compiled, **batch_kwargs)]
        self._check_pending_exception(exc_handler)
        return []

    async def run_in_transaction(
        self,
        fn: Any,
        *,
        max_attempts: int = 5,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
    ) -> Any:
        """Asynchronously execute ``fn(tx)`` inside an atomic ReadWrite transaction."""
        self._require_writable("ReadWrite transaction")
        exc_handler = self.handle_database_exceptions()
        async with exc_handler:
            return await self.connection.run_in_transaction(
                fn,
                max_attempts=max_attempts,
                transaction_tag=transaction_tag,
                max_commit_delay_ms=max_commit_delay_ms,
            )
        self._check_pending_exception(exc_handler)
        return None

    async def apply_mutations(
        self,
        mutations: Sequence[Mutation | Mapping[str, Any]],
        *,
        transaction_tag: str | None = None,
        max_commit_delay_ms: int | None = None,
    ) -> dict[str, Any]:
        """Asynchronously commit buffered Cloud Spanner ``Mutation`` objects atomically."""
        self._require_writable("mutations")
        exc_handler = self.handle_database_exceptions()
        async with exc_handler:
            return dict(
                await self.connection.apply_mutations(
                    mutations,
                    transaction_tag=transaction_tag,
                    max_commit_delay_ms=max_commit_delay_ms,
                )
            )
        self._check_pending_exception(exc_handler)
        return {}

    async def batch_write(
        self,
        mutation_groups: Sequence[MutationGroup | Sequence[Mutation | Mapping[str, Any]]],
        *,
        exclude_txn_from_change_streams: bool = False,
    ) -> list[dict[str, Any]]:
        """Asynchronously commit independent ``MutationGroup`` batches via ``BatchWrite``."""
        self._require_writable("BatchWrite")
        exc_handler = self.handle_database_exceptions()
        async with exc_handler:
            return list(
                await self.connection.batch_write(
                    mutation_groups,
                    exclude_txn_from_change_streams=exclude_txn_from_change_streams,
                )
            )
        self._check_pending_exception(exc_handler)
        return []

    async def update_ddl(self, statements: Sequence[str] | str) -> str:
        """Asynchronously apply Spanner schema DDL statements via DatabaseAdmin."""
        self._require_writable("DDL")
        exc_handler = self.handle_database_exceptions()
        async with exc_handler:
            return str(await self.connection.update_ddl(statements))
        self._check_pending_exception(exc_handler)
        return ""

    async def select_to_arrow(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        return_format: str = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any | None = None,
        **kwargs: Any,
    ) -> ArrowResult:
        """Asynchronously execute a parallel ``PartitionQuery`` scan into a SQLSpec ``ArrowResult``."""
        ensure_pyarrow()
        native_arrow_fn = getattr(self.connection, "select_to_arrow", None)
        if callable(native_arrow_fn):
            prepared, sql, params, native_kwargs = self._prepare_native_arrow(
                statement, parameters, statement_config, kwargs
            )
            exc_handler = self.handle_database_exceptions()
            async with exc_handler:
                cursor = await cast("Any", native_arrow_fn)(sql, params, **native_kwargs)
                arrow_data, num_rows = arrow_cursor_to_pyarrow(cursor, return_format)
                return ArrowResult(statement=prepared, data=arrow_data, rows_affected=num_rows)
            self._check_pending_exception(exc_handler)
        return await super().select_to_arrow(
            statement,
            *parameters,
            statement_config=statement_config,
            return_format=cast("Any", return_format),
            native_only=native_only,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
            **kwargs,
        )

    async def select_to_storage(
        self,
        statement: SQL | str,
        destination: "StorageDestination",
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        partitioner: dict[str, object] | None = None,
        format_hint: "StorageFormat | None" = None,
        telemetry: "StorageTelemetry | None" = None,
        **kwargs: Any,
    ) -> StorageBridgeJob:
        """Asynchronously stream a Spanner SELECT query directly into object storage via Arrow."""
        ensure_pyarrow()
        arrow_result = await self._select_for_storage(
            statement, *parameters, statement_config=statement_config, **kwargs
        )
        telemetry_payload = await self._write_storage_result(
            arrow_result, destination, format_hint=format_hint, pipeline=self._storage_pipeline()
        )
        self._attach_partition_telemetry(telemetry_payload, partitioner)
        return self._storage_job(telemetry_payload, telemetry)

    async def load_from_arrow(
        self,
        table: str,
        source: Any,
        *,
        partitioner: dict[str, object] | None = None,
        overwrite: bool = False,
        telemetry: Any | None = None,
        stage_table: bool | str | None = None,
        conflict_keys: Sequence[str] | None = None,
        on_conflict: str = "update",
        exclude_update_columns: Sequence[str] | None = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: Mapping[str, str] | None = None,
    ) -> StorageBridgeJob:
        """Asynchronously load Arrow records into Cloud Spanner using chunked atomic mutations."""
        self._require_writable("load_from_arrow")
        ensure_pyarrow()
        load_fn = getattr(self.connection, "load_from_arrow", None)
        if not callable(load_fn):
            return await super().load_from_arrow(
                table, source, partitioner=partitioner, overwrite=overwrite, telemetry=telemetry
            )
        exc_handler = self.handle_database_exceptions()
        async with exc_handler:
            loaded = int(await cast("Any", load_fn)(table, source, upsert=not overwrite))
            return self._build_arrow_load_job(table, loaded, overwrite, telemetry)
        self._check_pending_exception(exc_handler)
        return self._storage_job({"destination": table}, telemetry, status="failed")

    async def begin(self, *, lazy_begin: bool = False) -> None:
        """Begin an interactive async Spanner ``ReadWrite`` transaction."""
        self._require_writable("ReadWrite transaction")
        if self._session_managed_tx and self._in_transaction:
            return
        if lazy_begin and callable_accepts_param(self.connection.begin, "lazy_begin", allow_var_keyword=True):
            await self.connection.begin(lazy_begin=True)
        else:
            await self.connection.begin()
        self._lazy_begin = bool(lazy_begin)
        self._in_transaction = True

    async def commit(self) -> None:
        """Commit the active interactive async Spanner ``ReadWrite`` transaction."""
        if self._read_only or (self._session_managed_tx and self._in_transaction):
            return
        await self.connection.commit()
        self._in_transaction = False
        self._lazy_begin = False

    async def rollback(self) -> None:
        """Roll back the active interactive async Spanner ``ReadWrite`` transaction."""
        if not self._read_only:
            await self.connection.rollback()
            self._in_transaction = False
            self._lazy_begin = False

    async def create_savepoint(self, name: str) -> None:
        """Raise ``NotSupportedError`` because Cloud Spanner does not support SQL savepoints."""
        msg = "Cloud Spanner does not support SQL savepoints"
        raise NotSupportedError(msg)

    def _cache_hit_owner(self) -> type[BaseAsyncDriver]:
        """Return `SpannerAsyncDriver` because it overrides `with_cursor` and `resolve_last_inserted_id`."""
        return SpannerAsyncDriver

    async def _cached_fetch_rows(self, sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Fetch cached rows directly unless the session needs a configured cursor."""
        if self._read_only and not _is_read_sql(sql):
            self._require_writable("DML/DDL")
        options = self._cursor_kwargs()
        if not options and self._native_fetch is not None:
            result: tuple[list[tuple[Any, ...]], tuple[str, ...]] = await self._native_fetch(sql, params)
            return result
        cursor = self.connection.cursor(**options)
        try:
            await cursor.execute(sql, params)
            description = cursor.description
            if description is None:
                return [], ()
            return await cursor.fetchall(), tuple(column[0] for column in description)
        finally:
            await cursor.close()

    async def _cached_run_dml(self, sql: str, params: Any = ()) -> tuple[int, Any]:
        """Run a cached write after checking snapshot access and session options."""
        if self._read_only and not _is_read_sql(sql):
            self._require_writable("DML/DDL")
        options = self._cursor_kwargs()
        if not options and self._native_dml is not None:
            result = await self._native_dml(sql, params)
            count = result[0] if isinstance(result, tuple) else result
            return BaseSyncDriver._normalize_rowcount(count), None
        cursor = self.connection.cursor(**options)
        try:
            await cursor.execute(sql, params)
            return BaseSyncDriver._normalize_rowcount(cursor.rowcount), None
        finally:
            await cursor.close()


_DDL_PREFIXES: tuple[str, ...] = ("CREATE ", "ALTER ", "DROP ")


def _reject_tenant_isolation(
    tenant_predicate: Any,
    tenant_id: Any,
    driver_features: Mapping[str, Any] | None,
) -> None:
    if tenant_predicate is not None or tenant_id is not None:
        msg = "Tenant session enforcement is unsupported for Cloud Spanner"
        raise NotSupportedError(msg)
    if driver_features and (
        driver_features.get("tenant_predicate") is not None or driver_features.get("tenant_id") is not None
    ):
        msg = "Tenant session enforcement is unsupported for Cloud Spanner"
        raise NotSupportedError(msg)


def _explicit_connection_spanner_dialect(connection: Any) -> Literal["googlesql", "spangres"] | None:
    """Return the normalized Spanner dialect explicitly declared on ``connection``, if any."""
    candidates = (
        getattr(getattr(connection, "config", None), "dialect", None),
        getattr(connection, "spanner_dialect", None),
        getattr(connection, "dialect", None),
    )
    for item in candidates:
        if item:
            return normalize_spanner_dialect(item)
    return None


def _resolve_spanner_statement_config(
    connection: Any,
    statement_config: StatementConfig | None,
    inferred: Literal["googlesql", "spangres"],
) -> StatementConfig:
    """Preserve caller or config ``StatementConfig`` identity unless the connection explicitly conflicts."""
    if statement_config is None:
        return default_statement_config(inferred)
    stmt_dialect = normalize_spanner_dialect(statement_config.dialect)
    if stmt_dialect == inferred:
        return statement_config
    conn_dialect = _explicit_connection_spanner_dialect(connection)
    if conn_dialect is None or conn_dialect == stmt_dialect:
        return statement_config
    return default_statement_config(inferred)


def _infer_spanner_dialect(
    connection: Any, statement_config: StatementConfig | None
) -> Literal["googlesql", "spangres"]:
    candidates = (
        getattr(getattr(connection, "config", None), "dialect", None),
        getattr(connection, "spanner_dialect", None),
        getattr(connection, "dialect", None),
        getattr(statement_config, "dialect", None) if statement_config is not None else None,
    )
    for item in candidates:
        if item and normalize_spanner_dialect(item) == "spangres":
            return "spangres"
    return "googlesql"


def _is_ddl_sql(sql: str) -> bool:
    return sql.lstrip().upper().startswith(_DDL_PREFIXES)


def _is_read_sql(sql: str) -> bool:
    text = sql.lstrip()
    while text:
        if text.startswith("--"):
            newline = text.find("\n")
            text = "" if newline < 0 else text[newline + 1 :].lstrip()
            continue
        if text.startswith("/*"):
            end = text.find("*/")
            text = "" if end < 0 else text[end + 2 :].lstrip()
            continue
        if text.startswith("@{"):
            depth = 1
            idx = 2
            while idx < len(text) and depth > 0:
                ch = text[idx]
                if ch == "{":
                    depth += 1
                elif ch == "}":
                    depth -= 1
                idx += 1
            text = text[idx:].lstrip()
            continue
        break
    upper = text.upper()
    return upper.startswith(("SELECT", "WITH", "GRAPH"))


def _decode_compiled_params(params_json: str | None) -> Any:
    if params_json is None:
        return None
    return decode_json(params_json)
