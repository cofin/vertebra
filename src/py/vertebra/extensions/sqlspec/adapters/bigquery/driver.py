"""BigQuery synchronous and asynchronous SQLSpec drivers over pure-Rust Vertebra drivers."""

import inspect
import re
from collections.abc import AsyncGenerator, Callable, Generator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from sqlspec.core import SQL, ArrowResult, ParameterStyle, StackResult, StatementConfig, StatementStack
from sqlspec.driver import ExecutionResult
from sqlspec.storage import StorageBridgeJob

from vertebra.db.adapters.bigquery import BigQueryCore, ObjectRef, ObjectTableConfig
from vertebra.db.driver import NotSupportedError
from vertebra.extensions.sqlspec.adapters.bigquery.core import (
    compile_bigquery_statement,
    default_statement_config,
    encode_typed_bigquery_many,
    encode_typed_bigquery_parameters,
    is_compound_googlesql_script,
    map_bigquery_exception,
)
from vertebra.extensions.sqlspec.adapters.bigquery.data_dictionary import (
    BigQueryAsyncDataDictionary,
    BigQuerySyncDataDictionary,
)
from vertebra.extensions.sqlspec.driver import (
    BaseAsyncDriver,
    BaseSyncDriver,
    _arrow_cursor_to_pyarrow,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_pyarrow

if TYPE_CHECKING:
    from sqlspec.storage import StorageDestination, StorageFormat, StorageTelemetry

    from vertebra.extensions.sqlspec.adapters.bigquery._typing import BigQueryDriverFeatures

__all__ = (
    "BigQueryAsyncDriver",
    "BigQuerySyncDriver",
)


class _BigQueryDriverMixin:
    """Shared dialect helpers inherited by synchronous and asynchronous drivers."""

    __slots__ = ()

    if TYPE_CHECKING:
        connection: Any
        driver_features: dict[str, Any]
        _cached_fetch_rows: Callable[..., Any]
        _cached_run_dml: Callable[..., Any]
        _declared_session_vars: dict[str, set[str]]
        _pending_tenant_id: Any

    def resolve_last_inserted_id(self, cursor: Any) -> int | str | None:
        """Return `None` so cached `INSERT` paths stay aligned with BigQuery `dispatch_execute`."""
        return None

    def _session_mode_active(self) -> bool:
        """Return whether session-scoped execution is enabled or an active session ID exists."""
        return bool(self.driver_features.get("session_enabled")) or bool(getattr(self.connection, "session_id", None))

    def _resolve_tenant_session_key(self) -> str:
        """Validate and return the GoogleSQL session variable identifier for ``tenant_id``."""
        key = str(self.driver_features.get("tenant_session_key") or "tenant_id")
        if not _TENANT_SESSION_KEY_RE.fullmatch(key):
            msg = f"Invalid BigQuery tenant_session_key identifier: {key!r}"
            raise ImproperConfigurationError(msg)
        return key

    def _consume_tenant_id(self, kwargs: dict[str, Any] | None) -> None:
        """Consume ``tenant_id`` from statement kwargs when session mode is active, else reject."""
        if not kwargs or "tenant_id" not in kwargs:
            return
        tenant_id = kwargs.pop("tenant_id")
        if tenant_id is None:
            return
        if not self._session_mode_active():
            _reject_tenant_id(tenant_id)
        self._pending_tenant_id = tenant_id

    def _reject_dry_run_tenant_id(self, tenant_id: Any) -> None:
        """Reject non-``None`` ``tenant_id`` on metadata-only ``dry_run`` calls."""
        if tenant_id is None:
            return
        if not self._session_mode_active():
            _reject_tenant_id(tenant_id)
        msg = "BigQuery dry runs are metadata-only and cannot execute DECLARE or SET tenant session statements"
        raise NotSupportedError(msg)

    def _build_tenant_assignment(self, connection: Any) -> tuple[str, str, dict[str, str]] | None:
        """Build the ``DECLARE`` or ``SET`` session statement for pending ``tenant_id`` state."""
        tenant_id = self._pending_tenant_id
        if tenant_id is None:
            return None
        key = self._resolve_tenant_session_key()
        session_id = getattr(connection, "session_id", None)
        declared = self._declared_session_vars.get(str(session_id)) if session_id else None
        sql = (
            f"SET {key} = @tenant_id"
            if declared is not None and key in declared
            else f"DECLARE {key} STRING DEFAULT @tenant_id"
        )
        return key, sql, {"tenant_id": str(tenant_id)}

    def _finish_tenant_assignment(self, cursor: Any, connection: Any, key: str) -> None:
        """Record session metadata, mark ``key`` declared for the active session, and clear pending state."""
        _record_cursor_metadata(connection, cursor)
        session_id = getattr(connection, "session_id", None)
        if session_id:
            self._declared_session_vars.setdefault(str(session_id), set()).add(key)
        self._pending_tenant_id = None

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default BigQuery ``StatementConfig`` targeting ``@name`` GoogleSQL binds."""
        return default_statement_config()

    def _cache_hit_callables(self) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Return the metadata-recording callables the cache-hit executor calls, or `None` to register no executor."""
        direct = BaseSyncDriver._single_call_pair(self.connection, "execute_with_description", "execute_dml")
        if direct is not None:
            return direct
        if callable(getattr(self.connection, "cursor", None)):
            return self._cached_fetch_rows, self._cached_run_dml
        return None

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_bigquery_exception(exc)


class BigQuerySyncDriver(_BigQueryDriverMixin, BaseSyncDriver):
    """BigQuery synchronous SQLSpec driver over ``SyncBigQueryDriver`` and ``BigQueryConnection``."""

    __slots__ = ("_data_dictionary", "_declared_session_vars", "_pending_tenant_id")

    dialect: str = "bigquery"
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.NAMED_AT

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: "BigQueryDriverFeatures | dict[str, Any] | None" = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
        tenant_predicate: Any = None,
    ) -> None:
        if tenant_predicate is not None:
            msg = "BigQuery does not support tenant_predicate scoping"
            raise NotSupportedError(msg)
        super().__init__(
            connection,
            statement_config or default_statement_config(),
            driver_features=cast("dict[str, Any] | None", driver_features),
            observability=observability,
            shared_pool=shared_pool,
        )
        self._data_dictionary: BigQuerySyncDataDictionary | None = None
        self._pending_tenant_id: Any = None
        self._declared_session_vars: dict[str, set[str]] = {}

    @property
    def data_dictionary(self) -> BigQuerySyncDataDictionary:
        """Return the BigQuery synchronous data dictionary."""
        if self._data_dictionary is None:
            self._data_dictionary = BigQuerySyncDataDictionary()
        return self._data_dictionary

    def prepare_statement(
        self,
        statement: Any,
        parameters: Any = (),
        *,
        statement_config: StatementConfig | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> SQL:
        """Prepare a BigQuery SQL statement, staging ``tenant_id`` when session mode is active."""
        self._consume_tenant_id(kwargs)
        try:
            return super().prepare_statement(statement, parameters, statement_config=statement_config, kwargs=kwargs)
        except BaseException:
            self._pending_tenant_id = None
            raise

    @contextmanager
    def with_cursor(self, connection: Any) -> Generator[Any]:
        """Yield a native BigQuery cursor, applying pending tenant session state and closing on exit."""
        cursor: Any = None
        try:
            pending_tenant = self._pending_tenant_id
            create_session = pending_tenant is not None and not getattr(connection, "session_id", None)
            if pending_tenant is not None:
                self._resolve_tenant_session_key()
            cursor = _open_cursor(connection, create_session=create_session)
            if pending_tenant is not None:
                self._apply_pending_tenant_sync(cursor, connection)
            yield cursor
        finally:
            self._pending_tenant_id = None
            if cursor is not None:
                cursor.close()

    def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a compiled BigQuery statement through the native cursor."""
        self._apply_pending_tenant_sync(cursor, self.connection)
        sql, params = compile_bigquery_statement(statement)
        self._cache_statement(statement)
        cursor.execute(sql, params)
        _record_cursor_metadata(self.connection, cursor)
        description = cursor.description
        if description is not None:
            rows = cursor.fetchall()
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=[str(col[0]) for col in description],
                data_row_count=len(rows),
                is_select_result=True,
                row_format="tuple",
            )
        return self.create_execution_result(
            cursor, rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount)
        )

    def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a parameterized batch against BigQuery through the native cursor."""
        self._apply_pending_tenant_sync(cursor, self.connection)
        sql, prepared = statement.compile()
        param_sets = encode_typed_bigquery_many(prepared)
        if not param_sets:
            return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)
        cursor.executemany(sql, param_sets)
        _record_cursor_metadata(self.connection, cursor)
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            is_many_result=True,
        )

    def dispatch_execute_script(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute BigQuery scripts without splitting compound ``BEGIN ... END`` procedural blocks."""
        self._apply_pending_tenant_sync(cursor, self.connection)
        raw_sql = statement.raw_sql
        params = encode_typed_bigquery_parameters(statement.parameters)
        if isinstance(params, (dict, list, tuple)) and len(params) == 0:
            params = None
        if is_compound_googlesql_script(raw_sql):
            cursor.execute(raw_sql, params)
            _record_cursor_metadata(self.connection, cursor)
            return self.create_execution_result(
                cursor,
                statement_count=1,
                successful_statements=1,
                is_script_result=True,
            )
        statements = self.split_script_statements(raw_sql, statement.statement_config)
        for chunk in statements:
            cursor.execute(chunk, None)
            _record_cursor_metadata(self.connection, cursor)
        return self.create_execution_result(
            cursor,
            statement_count=len(statements),
            successful_statements=len(statements),
            is_script_result=True,
        )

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
        """Execute a BigQuery query and return an ``ArrowResult`` via Storage Read API when available."""
        ensure_pyarrow()
        native_arrow_fn = getattr(self.connection, "select_to_arrow", None)
        if callable(native_arrow_fn):
            stmt_kwargs = dict(kwargs)
            native_kwargs: dict[str, Any] = {}
            for key in ("threshold_rows", "selected_fields", "row_restriction", "max_streams"):
                val = stmt_kwargs.pop(key, None)
                if val is not None:
                    native_kwargs[key] = val
            prepared = self.prepare_statement(
                statement,
                parameters,
                statement_config=statement_config or self.statement_config,
                kwargs=stmt_kwargs,
            )
            sql, params = compile_bigquery_statement(prepared)
            exc_handler = self.handle_database_exceptions()
            try:
                with exc_handler:
                    if self._pending_tenant_id is not None:
                        with self.with_cursor(self.connection):
                            pass
                    arrow_cursor = native_arrow_fn(sql, params, **native_kwargs)
                    arrow_data, num_rows = _arrow_cursor_to_pyarrow(arrow_cursor, return_format)
                    return ArrowResult(statement=prepared, data=arrow_data, rows_affected=num_rows)
                self._check_pending_exception(exc_handler)
            finally:
                self._pending_tenant_id = None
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
        """Export eligible remote queries via native ``EXPORT DATA`` or stream Arrow batches to storage."""
        native_export = _prepare_native_export(
            self,
            statement,
            destination,
            parameters,
            statement_config=statement_config,
            format_hint=format_hint,
            kwargs=dict(kwargs),
        )
        if native_export is not None:
            export_sql, _, params, native_telemetry = native_export
            exc_handler = self.handle_database_exceptions()
            try:
                with exc_handler:
                    if self._pending_tenant_id is not None:
                        with self.with_cursor(self.connection):
                            pass
                    self.connection.execute(export_sql, params)
                    self._attach_partition_telemetry(cast("Any", native_telemetry), partitioner)
                    return self._storage_job(cast("Any", native_telemetry), telemetry, status="completed")
                self._check_pending_exception(exc_handler)
            finally:
                self._pending_tenant_id = None
            return self._storage_job({"destination": str(destination)}, telemetry, status="failed")
        arrow_result = self._select_for_storage(statement, *parameters, statement_config=statement_config, **kwargs)
        sync_pipeline = self._storage_pipeline()
        telemetry_payload = self._write_storage_result(
            arrow_result,
            destination,
            format_hint=format_hint,
            pipeline=sync_pipeline,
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
        """Load Arrow records into BigQuery using atomic Storage Write API ``PENDING`` commits."""
        ensure_pyarrow()
        payload, inferred_rows = _extract_arrow_ipc_bytes(self, source)
        load_fn = getattr(self.connection, "load_from_arrow", None)
        if not callable(load_fn):
            return super().load_from_arrow(
                table,
                source,
                partitioner=partitioner,
                overwrite=overwrite,
                telemetry=telemetry,
            )
        write_disposition = "WRITE_TRUNCATE" if overwrite else "WRITE_APPEND"
        exc_handler = self.handle_database_exceptions()
        with exc_handler:
            loaded = load_fn(
                table,
                payload,
                mode="PENDING",
                write_disposition=write_disposition,
            )
            rows_processed = int(loaded) if isinstance(loaded, int) else inferred_rows
            return self._storage_job(
                {
                    "destination": table,
                    "rows_processed": rows_processed,
                    "bytes_processed": len(payload),
                    "format": "arrow_ipc",
                    "extra": {
                        "mode": "PENDING",
                        "write_disposition": write_disposition,
                    },
                },
                telemetry,
                status="completed",
            )
        self._check_pending_exception(exc_handler)
        return self._storage_job({"destination": table}, telemetry, status="failed")

    def dry_run(
        self,
        statement: str | SQL,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        *,
        tenant_id: Any = None,
    ) -> Any:
        """Estimate query bytes processed and cacheability via native BigQuery dry run."""
        self._reject_dry_run_tenant_id(tenant_id)
        sql_obj = (
            statement
            if isinstance(statement, SQL)
            else SQL(statement, parameters, statement_config=self.statement_config)
        )
        sql, params = compile_bigquery_statement(sql_obj)
        exc_handler = self.handle_database_exceptions()
        with exc_handler:
            return self.connection.dry_run(sql, params)
        self._check_pending_exception(exc_handler)
        return None

    def execute_stack(
        self,
        stack: StatementStack,
        *,
        continue_on_error: bool = False,
        tenant_id: Any = None,
    ) -> tuple[StackResult, ...]:
        """Execute a ``StatementStack`` with optional session-scoped ``tenant_id`` propagation."""
        if tenant_id is not None and not self._session_mode_active():
            _reject_tenant_id(tenant_id)
        try:
            if tenant_id is not None:
                self._pending_tenant_id = tenant_id
            raw_stack: Any = stack
            if self._pending_tenant_id is not None and isinstance(raw_stack, StatementStack) and stack:
                exc_handler = self.handle_database_exceptions()
                with exc_handler, self.with_cursor(self.connection):
                    pass
                self._check_pending_exception(exc_handler)
            return super().execute_stack(stack, continue_on_error=continue_on_error)
        finally:
            self._pending_tenant_id = None

    def create_object_table(self, config: ObjectTableConfig, *, if_not_exists: bool = True) -> None:
        """Create a BigQuery Object Table referencing unstructured Cloud Storage objects."""
        self.connection.create_object_table(config, if_not_exists=if_not_exists)

    def list_object_table_refs(
        self,
        config: ObjectTableConfig,
        *,
        store: Any | None = None,
        where: str | None = None,
        limit: int | None = None,
        presign: bool = True,
        expires_in_secs: int = 3600,
    ) -> list[ObjectRef]:
        """List BigQuery Object Table entries preserving native ``ObjectRef`` metadata."""
        return list(
            self.connection.list_object_table_refs(
                config,
                store=store,
                where=where,
                limit=limit,
                presign=presign,
                expires_in_secs=expires_in_secs,
            )
        )

    def begin(self) -> None:
        """Begin a BigQuery multi-statement session transaction."""
        self.connection.begin()

    def commit(self) -> None:
        """Commit the active BigQuery multi-statement session transaction."""
        self.connection.commit()

    def rollback(self) -> None:
        """Rollback the active BigQuery multi-statement session transaction."""
        self.connection.rollback()

    def create_savepoint(self, name: str) -> None:
        """Raise ``NotImplementedError`` because BigQuery sessions do not support savepoints."""
        msg = "BigQuery does not support SQL savepoints"
        raise NotImplementedError(msg)

    def _apply_pending_tenant_sync(self, cursor: Any, connection: Any) -> None:
        """Emit session-scoped ``DECLARE`` or ``SET`` for pending ``tenant_id`` on ``cursor``."""
        assignment = self._build_tenant_assignment(connection)
        if assignment is None:
            return
        key, sql, params = assignment
        cursor.execute(sql, params)
        self._finish_tenant_assignment(cursor, connection, key)

    def _cache_hit_owner(self) -> type[BaseSyncDriver]:
        """Return `BigQuerySyncDriver` because it overrides `with_cursor` and `resolve_last_inserted_id`."""
        return BigQuerySyncDriver

    def _cached_fetch_rows(self, sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Run a cached row-returning statement on one cursor, record its metadata, and return `(rows, names)`."""
        cursor = self.connection.cursor()
        try:
            cursor.execute(sql, params)
            _record_cursor_metadata(self.connection, cursor)
            description = cursor.description
            if description is None:
                return [], ()
            return cursor.fetchall(), tuple(str(column[0]) for column in description)
        finally:
            cursor.close()

    def _cached_run_dml(self, sql: str, params: Any = ()) -> tuple[int, Any]:
        """Run a cached statement without rows on one cursor, record its metadata, and return `(rowcount, None)`."""
        cursor = self.connection.cursor()
        try:
            cursor.execute(sql, params)
            _record_cursor_metadata(self.connection, cursor)
            return BaseSyncDriver._normalize_rowcount(cursor.rowcount), None
        finally:
            cursor.close()


class BigQueryAsyncDriver(_BigQueryDriverMixin, BaseAsyncDriver):
    """BigQuery asynchronous SQLSpec driver over ``AsyncBigQueryDriver``."""

    __slots__ = ("_data_dictionary", "_declared_session_vars", "_pending_tenant_id")

    dialect: str = "bigquery"
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.NAMED_AT

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: "BigQueryDriverFeatures | dict[str, Any] | None" = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
        tenant_predicate: Any = None,
    ) -> None:
        if tenant_predicate is not None:
            msg = "BigQuery does not support tenant_predicate scoping"
            raise NotSupportedError(msg)
        super().__init__(
            connection,
            statement_config or default_statement_config(),
            driver_features=cast("dict[str, Any] | None", driver_features),
            observability=observability,
            shared_pool=shared_pool,
        )
        self._data_dictionary: BigQueryAsyncDataDictionary | None = None
        self._pending_tenant_id: Any = None
        self._declared_session_vars: dict[str, set[str]] = {}

    @property
    def data_dictionary(self) -> BigQueryAsyncDataDictionary:
        """Return the BigQuery asynchronous data dictionary."""
        if self._data_dictionary is None:
            self._data_dictionary = BigQueryAsyncDataDictionary()
        return self._data_dictionary

    def prepare_statement(
        self,
        statement: Any,
        parameters: Any = (),
        *,
        statement_config: StatementConfig | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> SQL:
        """Prepare a BigQuery SQL statement, staging ``tenant_id`` when session mode is active."""
        self._consume_tenant_id(kwargs)
        try:
            return super().prepare_statement(statement, parameters, statement_config=statement_config, kwargs=kwargs)
        except BaseException:
            self._pending_tenant_id = None
            raise

    @asynccontextmanager
    async def with_cursor(self, connection: Any) -> AsyncGenerator[Any]:
        """Yield an async native BigQuery cursor, applying pending tenant session state and closing on exit."""
        cursor: Any = None
        try:
            pending_tenant = self._pending_tenant_id
            create_session = pending_tenant is not None and not getattr(connection, "session_id", None)
            if pending_tenant is not None:
                self._resolve_tenant_session_key()
            cursor = _open_cursor(connection, create_session=create_session)
            if pending_tenant is not None:
                await self._apply_pending_tenant_async(cursor, connection)
            yield cursor
        finally:
            self._pending_tenant_id = None
            if cursor is not None:
                await cursor.close()

    async def dispatch_execute(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a compiled BigQuery statement asynchronously through the native cursor."""
        await self._apply_pending_tenant_async(cursor, self.connection)
        sql, params = compile_bigquery_statement(statement)
        self._cache_statement(statement)
        await cursor.execute(sql, params)
        _record_cursor_metadata(self.connection, cursor)
        description = cursor.description
        if description is not None:
            rows = await cursor.fetchall()
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=[str(col[0]) for col in description],
                data_row_count=len(rows),
                is_select_result=True,
                row_format="tuple",
            )
        return self.create_execution_result(
            cursor, rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount)
        )

    async def dispatch_execute_many(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute a parameterized batch asynchronously against BigQuery through the native cursor."""
        await self._apply_pending_tenant_async(cursor, self.connection)
        sql, prepared = statement.compile()
        param_sets = encode_typed_bigquery_many(prepared)
        if not param_sets:
            return self.create_execution_result(cursor, rowcount_override=0, is_many_result=True)
        await cursor.executemany(sql, param_sets)
        _record_cursor_metadata(self.connection, cursor)
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            is_many_result=True,
        )

    async def dispatch_execute_script(self, cursor: Any, statement: SQL) -> ExecutionResult:
        """Execute BigQuery procedural scripts asynchronously without breaking ``BEGIN ... END`` blocks."""
        await self._apply_pending_tenant_async(cursor, self.connection)
        raw_sql = statement.raw_sql
        params = encode_typed_bigquery_parameters(statement.parameters)
        if isinstance(params, (dict, list, tuple)) and len(params) == 0:
            params = None
        if is_compound_googlesql_script(raw_sql):
            await cursor.execute(raw_sql, params)
            _record_cursor_metadata(self.connection, cursor)
            return self.create_execution_result(
                cursor,
                statement_count=1,
                successful_statements=1,
                is_script_result=True,
            )
        statements = self.split_script_statements(raw_sql, statement.statement_config)
        for chunk in statements:
            await cursor.execute(chunk, None)
            _record_cursor_metadata(self.connection, cursor)
        return self.create_execution_result(
            cursor,
            statement_count=len(statements),
            successful_statements=len(statements),
            is_script_result=True,
        )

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
        """Execute a BigQuery query asynchronously and return an ``ArrowResult``."""
        ensure_pyarrow()
        native_arrow_fn = getattr(self.connection, "select_to_arrow", None)
        if callable(native_arrow_fn):
            stmt_kwargs = dict(kwargs)
            native_kwargs: dict[str, Any] = {}
            for key in ("threshold_rows", "selected_fields", "row_restriction", "max_streams"):
                val = stmt_kwargs.pop(key, None)
                if val is not None:
                    native_kwargs[key] = val
            prepared = self.prepare_statement(
                statement,
                parameters,
                statement_config=statement_config or self.statement_config,
                kwargs=stmt_kwargs,
            )
            sql, params = compile_bigquery_statement(prepared)
            exc_handler = self.handle_database_exceptions()
            try:
                async with exc_handler:
                    if self._pending_tenant_id is not None:
                        async with self.with_cursor(self.connection):
                            pass
                    arrow_cursor = await cast("Any", native_arrow_fn)(sql, params, **native_kwargs)
                    arrow_data, num_rows = _arrow_cursor_to_pyarrow(arrow_cursor, return_format)
                    return ArrowResult(statement=prepared, data=arrow_data, rows_affected=num_rows)
                self._check_pending_exception(exc_handler)
            finally:
                self._pending_tenant_id = None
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
        """Asynchronously export via native ``EXPORT DATA`` or stream Arrow batches to storage."""
        native_export = _prepare_native_export(
            self,
            statement,
            destination,
            parameters,
            statement_config=statement_config,
            format_hint=format_hint,
            kwargs=dict(kwargs),
        )
        if native_export is not None:
            export_sql, _, params, native_telemetry = native_export
            exc_handler = self.handle_database_exceptions()
            try:
                async with exc_handler:
                    if self._pending_tenant_id is not None:
                        async with self.with_cursor(self.connection):
                            pass
                    await self.connection.execute(export_sql, params)
                    self._attach_partition_telemetry(cast("Any", native_telemetry), partitioner)
                    return self._storage_job(cast("Any", native_telemetry), telemetry, status="completed")
                self._check_pending_exception(exc_handler)
            finally:
                self._pending_tenant_id = None
            return self._storage_job({"destination": str(destination)}, telemetry, status="failed")
        arrow_result = await self._select_for_storage(
            statement, *parameters, statement_config=statement_config, **kwargs
        )
        async_pipeline = self._storage_pipeline()
        telemetry_payload = await self._write_storage_result(
            arrow_result,
            destination,
            format_hint=format_hint,
            pipeline=async_pipeline,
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
        """Load Arrow records into BigQuery asynchronously using Storage Write API ``PENDING`` commits."""
        ensure_pyarrow()
        payload, inferred_rows = _extract_arrow_ipc_bytes(self, source)
        load_fn = getattr(self.connection, "load_from_arrow", None)
        if not callable(load_fn):
            return await super().load_from_arrow(
                table,
                source,
                partitioner=partitioner,
                overwrite=overwrite,
                telemetry=telemetry,
            )
        write_disposition = "WRITE_TRUNCATE" if overwrite else "WRITE_APPEND"
        exc_handler = self.handle_database_exceptions()
        async with exc_handler:
            loaded = await cast("Any", load_fn)(
                table,
                payload,
                mode="PENDING",
                write_disposition=write_disposition,
            )
            rows_processed = int(loaded) if isinstance(loaded, int) else inferred_rows
            return self._storage_job(
                {
                    "destination": table,
                    "rows_processed": rows_processed,
                    "bytes_processed": len(payload),
                    "format": "arrow_ipc",
                    "extra": {
                        "mode": "PENDING",
                        "write_disposition": write_disposition,
                    },
                },
                telemetry,
                status="completed",
            )
        self._check_pending_exception(exc_handler)
        return self._storage_job({"destination": table}, telemetry, status="failed")

    async def execute_stack(
        self,
        stack: StatementStack,
        *,
        continue_on_error: bool = False,
        tenant_id: Any = None,
    ) -> tuple[StackResult, ...]:
        """Asynchronously execute a ``StatementStack`` with optional session-scoped ``tenant_id`` propagation."""
        if tenant_id is not None and not self._session_mode_active():
            _reject_tenant_id(tenant_id)
        try:
            if tenant_id is not None:
                self._pending_tenant_id = tenant_id
            raw_stack: Any = stack
            if self._pending_tenant_id is not None and isinstance(raw_stack, StatementStack) and stack:
                exc_handler = self.handle_database_exceptions()
                async with exc_handler, self.with_cursor(self.connection):
                    pass
                self._check_pending_exception(exc_handler)
            return await super().execute_stack(stack, continue_on_error=continue_on_error)
        finally:
            self._pending_tenant_id = None

    async def dry_run(
        self,
        statement: str | SQL,
        parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        *,
        tenant_id: Any = None,
    ) -> Any:
        """Estimate query bytes processed asynchronously via native BigQuery dry run."""
        self._reject_dry_run_tenant_id(tenant_id)
        sql_obj = (
            statement
            if isinstance(statement, SQL)
            else SQL(statement, parameters, statement_config=self.statement_config)
        )
        sql, params = compile_bigquery_statement(sql_obj)
        exc_handler = self.handle_database_exceptions()
        async with exc_handler:
            return await self.connection.dry_run(sql, params)
        self._check_pending_exception(exc_handler)
        return None

    async def create_object_table(self, config: ObjectTableConfig, *, if_not_exists: bool = True) -> None:
        """Create a BigQuery Object Table asynchronously referencing Cloud Storage objects."""
        await self.connection.create_object_table(config, if_not_exists=if_not_exists)

    async def list_object_table_refs(
        self,
        config: ObjectTableConfig,
        *,
        store: Any | None = None,
        where: str | None = None,
        limit: int | None = None,
        presign: bool = True,
        expires_in_secs: int = 3600,
    ) -> list[ObjectRef]:
        """List BigQuery Object Table entries asynchronously preserving native ``ObjectRef`` metadata."""
        return list(
            await self.connection.list_object_table_refs(
                config,
                store=store,
                where=where,
                limit=limit,
                presign=presign,
                expires_in_secs=expires_in_secs,
            )
        )

    async def begin(self) -> None:
        """Begin an async BigQuery multi-statement session transaction."""
        await self.connection.begin()

    async def commit(self) -> None:
        """Commit the active async BigQuery multi-statement session transaction."""
        await self.connection.commit()

    async def rollback(self) -> None:
        """Rollback the active async BigQuery multi-statement session transaction."""
        await self.connection.rollback()

    async def create_savepoint(self, name: str) -> None:
        """Raise ``NotImplementedError`` because BigQuery sessions do not support savepoints."""
        msg = "BigQuery does not support SQL savepoints"
        raise NotImplementedError(msg)

    async def _apply_pending_tenant_async(self, cursor: Any, connection: Any) -> None:
        """Asynchronously emit session-scoped ``DECLARE`` or ``SET`` for pending ``tenant_id``."""
        assignment = self._build_tenant_assignment(connection)
        if assignment is None:
            return
        key, sql, params = assignment
        await cursor.execute(sql, params)
        self._finish_tenant_assignment(cursor, connection, key)

    def _cache_hit_owner(self) -> type[BaseAsyncDriver]:
        """Return `BigQueryAsyncDriver` because it overrides `with_cursor` and `resolve_last_inserted_id`."""
        return BigQueryAsyncDriver

    async def _cached_fetch_rows(self, sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Run a cached row-returning statement on one cursor, record its metadata, and return `(rows, names)`."""
        cursor = self.connection.cursor()
        try:
            await cursor.execute(sql, params)
            _record_cursor_metadata(self.connection, cursor)
            description = cursor.description
            if description is None:
                return [], ()
            return await cursor.fetchall(), tuple(str(column[0]) for column in description)
        finally:
            await cursor.close()

    async def _cached_run_dml(self, sql: str, params: Any = ()) -> tuple[int, Any]:
        """Run a cached statement without rows on one cursor, record its metadata, and return `(rowcount, None)`."""
        cursor = self.connection.cursor()
        try:
            await cursor.execute(sql, params)
            _record_cursor_metadata(self.connection, cursor)
            return BaseSyncDriver._normalize_rowcount(cursor.rowcount), None
        finally:
            await cursor.close()


_NATIVE_EXPORT_FORMATS: Final[dict[str, str]] = {
    "avro": "AVRO",
    "csv": "CSV",
    "json": "JSON",
    "jsonl": "JSON",
    "ndjson": "JSON",
    "parquet": "PARQUET",
}
_CONNECTION_NAME_PARTS: Final[int] = 3
_TENANT_SESSION_KEY_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _open_cursor(connection: Any, *, create_session: bool) -> Any:
    """Open a cursor on ``connection``, forwarding ``create_session=True`` when supported."""
    if not create_session:
        return connection.cursor()
    cursor_fn = connection.cursor
    try:
        params = inspect.signature(cursor_fn).parameters
    except (TypeError, ValueError):
        return cursor_fn(create_session=True)
    if "create_session" in params or any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()):
        return cursor_fn(create_session=True)
    return cursor_fn()


def _reject_tenant_id(tenant_id: Any) -> None:
    if tenant_id is not None:
        msg = "Tenant session enforcement is unsupported for BigQuery"
        raise NotSupportedError(msg)


def _record_cursor_metadata(connection: Any, cursor: Any) -> None:
    """Propagate cursor query metadata to the native BigQuery driver when available."""
    metadata = getattr(cursor, "query_metadata", None)
    if metadata is None:
        return
    after_query = getattr(connection, "_after_query", None)
    if callable(after_query):
        after_query(metadata)


def _extract_arrow_ipc_bytes(driver_instance: Any, source: Any) -> tuple[bytes, int]:
    """Serialize an ``ArrowResult``, ``ArrowCursor``, PyArrow table, or bytes buffer into IPC bytes."""
    if isinstance(source, ArrowResult):
        data = source.data
        row_count = int(source.num_rows)
        return bytes(BigQueryCore.coerce_arrow_ipc_bytes(data)), row_count
    if isinstance(source, (bytes, bytearray, memoryview)):
        raw = bytes(source)
        return raw, 0
    ensure_pyarrow()
    table = driver_instance._coerce_arrow_table(source)
    row_count = int(getattr(table, "num_rows", 0) or 0)
    return bytes(BigQueryCore.coerce_arrow_ipc_bytes(table)), row_count


def _uses_local_bigquery_endpoint(connection: Any) -> bool:
    """Return whether `connection` targets a local HTTP or loopback BigQuery emulator endpoint."""
    cfg = getattr(connection, "config", None)
    endpoint = getattr(cfg, "rest_endpoint", None)
    if not isinstance(endpoint, str) or not endpoint:
        return False
    lowered = endpoint.lower()
    return lowered.startswith("http://") or "localhost" in lowered or "127.0.0.1" in lowered


def _resolve_native_export_format(format_hint: "StorageFormat | None") -> str | None:
    """Resolve `format_hint` to a BigQuery ``EXPORT DATA`` format string, or `None` if unsupported."""
    if format_hint is None:
        return "PARQUET"
    return _NATIVE_EXPORT_FORMATS.get(str(format_hint).strip().lower())


def _build_native_export_sql(
    sql: str,
    uri: str,
    export_format: str,
    connection_id: str | None,
) -> str:
    """Build a GoogleSQL ``EXPORT DATA`` statement without modifying bound query parameters."""
    if sql.lstrip().upper().startswith("EXPORT DATA"):
        return sql
    if not uri.isprintable() or any(ch in uri for ch in ("'", '"', "\\", "?", "#")):
        msg = "BigQuery export URI contains unsafe characters."
        raise ImproperConfigurationError(msg)
    connection_clause = ""
    if connection_id is not None:
        parts = str(connection_id).split(".")
        if len(parts) != _CONNECTION_NAME_PARTS or any(
            not part or not all(ch.isascii() and (ch.isalnum() or ch in "-_") for ch in part) for part in parts
        ):
            msg = "native_export_connection must be a project.location.connection identifier"
            raise ImproperConfigurationError(msg)
        connection_clause = f" WITH CONNECTION `{connection_id}`"
    options = f"uri='{uri}', format='{export_format}', overwrite=true"
    if export_format == "CSV":
        options += ", header=true"
    return f"EXPORT DATA{connection_clause} OPTIONS ({options}) AS {sql}"


def _prepare_native_export(
    driver: Any,
    statement: Any,
    destination: "StorageDestination",
    parameters: tuple[Any, ...],
    *,
    statement_config: StatementConfig | None,
    format_hint: "StorageFormat | None",
    kwargs: dict[str, Any],
) -> tuple[str, str, Any, dict[str, Any]] | None:
    """Return compiled native ``EXPORT DATA`` tuple when remote BigQuery export applies, else ``None``."""
    if not driver.driver_features.get("enable_native_storage", True):
        return None
    if getattr(driver, "storage_pipeline_factory", None) is not None:
        return None
    if _uses_local_bigquery_endpoint(driver.connection):
        return None
    export_format = _resolve_native_export_format(format_hint)
    if export_format is None:
        return None
    native_uri = str(destination)
    if native_uri.startswith("alias://"):
        native_uri = driver._storage_pipeline().resolve_destination(destination).uri
    scheme = native_uri.partition("://")[0].lower()
    export_conn = driver.driver_features.get("native_export_connection")
    if scheme not in {"gs", "gcs"} and not (scheme in {"s3", "azure"} and export_conn is not None):
        return None
    if scheme == "gcs":
        native_uri = "gs://" + native_uri[len("gcs://") :]
    cfg = statement_config or driver.statement_config
    prepared = driver.prepare_statement(statement, parameters, statement_config=cfg, kwargs=kwargs)
    sql, params = compile_bigquery_statement(prepared)
    export_sql = _build_native_export_sql(
        sql,
        native_uri,
        export_format,
        str(export_conn) if export_conn is not None else None,
    )
    telemetry_payload: dict[str, Any] = {
        "destination": native_uri,
        "format": format_hint or "parquet",
        "extra": {"native_export": True},
    }
    return export_sql, native_uri, params, telemetry_payload
