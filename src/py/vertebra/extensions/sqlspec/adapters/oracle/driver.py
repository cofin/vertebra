"""Oracle synchronous and asynchronous SQLSpec drivers over Vertebra native Oracle."""

import functools
import inspect
from collections.abc import AsyncGenerator, Callable, Generator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any, Literal, cast, overload

from sqlspec import SQLResult
from sqlspec.core import SQL, ParameterStyle, StatementConfig
from sqlspec.driver import validate_savepoint_name
from sqlspec.exceptions import DialectNotSupportedError
from sqlspec.storage import StorageBridgeJob

from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.oracle.core import OracleCore
from vertebra.db.rls import TenantPredicate
from vertebra.extensions.sqlspec.adapters.oracle._typing import (
    OracleAsyncSessionlessTransactionContext,
    OracleSyncSessionlessTransactionContext,
)
from vertebra.extensions.sqlspec.adapters.oracle.core import (
    apply_oracle_transaction_priority,
    apply_oracle_transaction_priority_async,
    build_oracle_statement_config,
    map_oracle_exception,
    validate_sessionless_execution_options,
    validate_sessionless_transaction_args,
)
from vertebra.extensions.sqlspec.adapters.oracle.data_dictionary import (
    OracleAsyncDataDictionary,
    OracleSyncDataDictionary,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver
from vertebra.extensions.sqlspec.driver.projection import JsonMode, WireFormat, raw_result, validate_projection
from vertebra.utils.module_loader import import_optional_attr

if TYPE_CHECKING:
    from sqlspec.builder import QueryBuilder
    from sqlspec.core import StatementFilter
    from sqlspec.core.statement import Statement
    from sqlspec.driver import ExecutionResult
    from sqlspec.typing import StatementParameters

__all__ = ("OracleAsyncDriver", "OracleSyncDriver")


class _OracleDriverMixin:
    """Shared dialect helpers inherited by synchronous and asynchronous drivers."""

    __slots__ = ()

    if TYPE_CHECKING:
        connection: Any
        _sessionless_transaction_id: bytes | None

    @property
    def sessionless_transaction_id(self) -> bytes | None:
        """Return the active Oracle 26ai sessionless transaction identifier, if any."""
        return self._sessionless_transaction_id

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        """Build default Oracle `StatementConfig` targeting `:name` and `:1` binds."""
        return build_oracle_statement_config()

    def _map_exception(self, exc: BaseException) -> Exception | None:
        return map_oracle_exception(exc)

    def _record_out_binds(self, cursor: Any) -> None:
        """Copy the cursor's out-bind values to the connection when it tracks them."""
        if hasattr(self.connection, "_last_out_binds"):
            self.connection._last_out_binds = cursor.out_binds


class OracleSyncDriver(_OracleDriverMixin, BaseSyncDriver):
    """Synchronous Oracle SQLSpec driver supporting `:name` and `:1` binds with `OracleCore` codecs."""

    __slots__ = ("_data_dictionary", "_sessionless_cleanup_error", "_sessionless_transaction_id")

    dialect: str = "oracle"
    _execution_parameter_style = ParameterStyle.NAMED_COLON

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: dict[str, Any] | None = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize the synchronous Oracle SQLSpec driver."""
        super().__init__(
            connection,
            statement_config=statement_config,
            driver_features=driver_features,
            observability=observability,
            shared_pool=shared_pool,
        )
        self._data_dictionary: OracleSyncDataDictionary | None = None
        self._sessionless_transaction_id: bytes | None = None
        self._sessionless_cleanup_error: BaseException | None = None

    @property
    def data_dictionary(self) -> OracleSyncDataDictionary:
        """Return lazily instantiated synchronous Oracle data dictionary."""
        if self._data_dictionary is None:
            self._data_dictionary = OracleSyncDataDictionary()
        return self._data_dictionary

    def set_transaction_priority(self, priority: Any) -> None:
        """Set Oracle 26ai transaction priority (`DEFAULT`, `LOW`, `MEDIUM`, `HIGH`)."""
        apply_oracle_transaction_priority(self.connection, priority)

    def begin_sessionless_transaction(
        self,
        transaction_id: str | bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        """Begin an Oracle 26ai sessionless transaction on the underlying connection."""
        resolved = validate_sessionless_transaction_args(
            transaction_id,
            timeout=timeout,
            defer_round_trip=defer_round_trip,
        )
        method = getattr(self.connection, "begin_sessionless_transaction", None)
        if not callable(method):
            raise DialectNotSupportedError(_SESSIONLESS_UNSUPPORTED_MSG)
        try:
            txid = method(resolved, timeout=timeout, defer_round_trip=defer_round_trip)
        except Exception as exc:
            mapped = map_oracle_exception(exc)
            if mapped is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = _normalize_sessionless_txid(txid, resolved)
        return self._sessionless_transaction_id

    def resume_sessionless_transaction(
        self,
        transaction_id: str | bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        """Resume a suspended Oracle 26ai sessionless transaction on this connection."""
        resolved = validate_sessionless_transaction_args(
            transaction_id,
            timeout=timeout,
            is_resume=True,
            defer_round_trip=defer_round_trip,
        )
        method = getattr(self.connection, "resume_sessionless_transaction", None)
        if not callable(method):
            raise DialectNotSupportedError(_SESSIONLESS_UNSUPPORTED_MSG)
        try:
            txid = method(resolved, timeout=timeout, defer_round_trip=defer_round_trip)
        except Exception as exc:
            mapped = map_oracle_exception(exc)
            if mapped is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = _normalize_sessionless_txid(txid, resolved)
        return self._sessionless_transaction_id

    def suspend_sessionless_transaction(self) -> None:
        """Suspend the active Oracle 26ai sessionless transaction for another pooled session."""
        method = getattr(self.connection, "suspend_sessionless_transaction", None)
        if not callable(method):
            raise DialectNotSupportedError(_SESSIONLESS_UNSUPPORTED_MSG)
        try:
            method()
        except BaseException as exc:
            mapped = map_oracle_exception(exc)
            pending = mapped if mapped is not None else exc
            if self._sessionless_transaction_id is not None:
                self._sessionless_cleanup_error = pending
            if mapped is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = None

    def sessionless_transaction(
        self,
        transaction_id: str | bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
        resume: bool = False,
        rollback_on_error: bool = True,
    ) -> OracleSyncSessionlessTransactionContext:
        """Scope a synchronous Oracle 26ai sessionless transaction and suspend on clean exit."""
        return OracleSyncSessionlessTransactionContext(
            self,
            transaction_id=transaction_id,
            timeout=timeout,
            defer_round_trip=defer_round_trip,
            resume=resume,
            rollback_on_error=rollback_on_error,
        )

    def commit(self) -> None:
        """Commit the active transaction and clear any attached sessionless transaction ID."""
        try:
            super().commit()
        except BaseException as exc:
            mapped = map_oracle_exception(exc)
            pending = mapped if mapped is not None else exc
            if self._sessionless_transaction_id is not None:
                self._sessionless_cleanup_error = pending
            if mapped is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = None

    def rollback(self) -> None:
        """Roll back the active transaction and clear any attached sessionless transaction ID."""
        try:
            super().rollback()
        except BaseException as exc:
            mapped = map_oracle_exception(exc)
            pending = mapped if mapped is not None else exc
            if self._sessionless_transaction_id is not None:
                self._sessionless_cleanup_error = pending
            if mapped is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = None

    @overload
    def execute(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        suspend_on_success: bool = False,
        return_format: None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> SQLResult: ...
    @overload
    def execute(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        suspend_on_success: bool = False,
        return_format: Literal["json_bytes"],
        response_status: int = 200,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> RawJsonResponse: ...
    @overload
    def execute(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        suspend_on_success: bool = False,
        return_format: Literal["msgpack_bytes"],
        response_status: int = 200,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> RawMsgPackResponse: ...
    def execute(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        suspend_on_success: bool = False,
        return_format: WireFormat | None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> SQLResult | RawJsonResponse | RawMsgPackResponse:
        """Execute a statement and optionally suspend a sessionless transaction on success."""
        validate_sessionless_execution_options(suspend_on_success=suspend_on_success)
        if not suspend_on_success:
            return super().execute(
                statement,
                *parameters,
                statement_config=statement_config,
                return_format=return_format,
                json_decode_mode=json_decode_mode,
                **kwargs,
            )
        if return_format is not None:
            msg = "return_format cannot be combined with suspend_on_success=True"
            raise ValueError(msg)
        validate_projection(None, json_decode_mode)
        accepts_native = _execute_accepts_suspend_on_success(self.connection)
        suspend_fn = getattr(self.connection, "suspend_sessionless_transaction", None)
        if not accepts_native and not callable(suspend_fn):
            raise DialectNotSupportedError(_SESSIONLESS_UNSUPPORTED_MSG)
        config = statement_config or self.statement_config
        args = dict(config.execution_args or {})
        args["oracle_suspend_on_success"] = True
        effective_config = config.replace(execution_args=args)
        prepared = self.prepare_statement(statement, parameters, statement_config=effective_config, kwargs=kwargs)
        prepared = prepared.copy(statement_config=effective_config)
        result = self.dispatch_statement_execution(prepared, self.connection)
        if not accepts_native and callable(suspend_fn):
            self.suspend_sessionless_transaction()
        else:
            self._sessionless_transaction_id = None
        return raw_result(result) if json_decode_mode == "raw" else result

    @contextmanager
    def with_cursor(self, connection: Any) -> Generator[Any]:
        """Enter `connection.checkout_cursor()` for native Oracle drivers."""
        with connection.checkout_cursor() as cursor:
            yield cursor

    def dispatch_execute(self, cursor: Any, statement: SQL) -> "ExecutionResult":
        """Execute a single compiled Oracle statement on the native cursor or sessionless connection."""
        effective_config = getattr(statement, "statement_config", None) or self.statement_config
        exec_args = getattr(effective_config, "execution_args", None) or {}
        if (
            exec_args.get("oracle_suspend_on_success")
            and not statement.returns_rows()
            and _execute_accepts_suspend_on_success(cursor)
        ):
            sql, params = self._compiled_sql(statement, effective_config)
            raw = (
                cursor.execute(sql, params, suspend_on_success=True)
                if params is not None
                else cursor.execute(sql, suspend_on_success=True)
            )
            rowcount = len(raw) if isinstance(raw, list) else BaseSyncDriver._normalize_rowcount(raw)
            return self.create_execution_result(cursor, rowcount_override=rowcount)
        sql, params = self._compiled_sql(statement, effective_config)
        out_binds = exec_args.get("out_binds")
        if out_binds is not None:
            cursor.execute(sql, params or (), out_binds=out_binds)
        else:
            cursor.execute(sql, params or ())
        self._record_out_binds(cursor)
        description = cursor.description
        if description is not None:
            rows = cursor.fetchall()
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=[column[0] for column in description],
                data_row_count=len(rows),
                is_select_result=True,
                row_format="tuple",
                last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
            )
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
        )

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
        columns: Sequence[str] | None = None,
        direct_path: bool | None = None,
        **kwargs: Any,
    ) -> StorageBridgeJob:
        """Bulk-load an Arrow payload into Oracle via direct-path array binding."""
        rows_processed = 0
        with self.handle_database_exceptions() as exc_handler:
            rows_processed = int(
                self.connection.load_from_arrow(
                    table,
                    source,
                    columns=columns,
                    direct_path=direct_path,
                    **kwargs,
                )
            )
        self._check_pending_exception(exc_handler)
        return self._storage_job(
            {
                "destination": table,
                "rows_processed": rows_processed,
                "format": "arrow",
            },
            telemetry,
            status="completed",
        )

    def create_savepoint(self, name: str) -> None:
        """Create an Oracle transaction savepoint via native driver hook or `SAVEPOINT` SQL."""
        valid = validate_savepoint_name(name)
        savepoint_fn = getattr(self.connection, "savepoint", None)
        if callable(savepoint_fn):
            savepoint_fn(valid)
            return
        self.connection.execute(f"SAVEPOINT {valid}")

    def release_savepoint(self, name: str) -> None:
        """Validate Oracle savepoint name (`RELEASE SAVEPOINT` is a no-op on Oracle)."""
        valid = validate_savepoint_name(name)
        release_fn = getattr(self.connection, "release_savepoint", None)
        if callable(release_fn):
            release_fn(valid)

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to an Oracle savepoint via native driver hook or `ROLLBACK TO SAVEPOINT`."""
        valid = validate_savepoint_name(name)
        rollback_fn = getattr(self.connection, "rollback_to_savepoint", None)
        if callable(rollback_fn):
            rollback_fn(valid)
            return
        self.connection.execute(f"ROLLBACK TO SAVEPOINT {valid}")

    def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Bind Oracle session VPD context via `DBMS_SESSION` or package proc and return predicate SQL."""
        namespace, proc = _extract_tenant_context_args(self.connection)
        sql, params = OracleCore.build_session_context_sql(
            str(predicate.tenant_value),
            predicate.config,
            namespace=namespace,
            context_package_proc=proc,
        )
        self.connection.execute(sql, params)
        return predicate.to_sql_fragment(":tenant_id")

    def _cache_hit_owner(self) -> type[BaseSyncDriver]:
        """Return `OracleSyncDriver` because it overrides `with_cursor` for `checkout_cursor()`."""
        return OracleSyncDriver

    def _cache_hit_callables(self) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Use one native call per cached statement unless OUT descriptors need a cursor."""
        return _oracle_cache_hit_callables(self)

    def _cached_fetch_rows(self, sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Run a cached row-returning statement on one checked-out cursor and return `(rows, names)`."""
        with self.connection.checkout_cursor() as cursor:
            cursor.execute(sql, params)
            self._record_out_binds(cursor)
            description = cursor.description
            if description is None:
                return [], ()
            return cursor.fetchall(), tuple(column[0] for column in description)

    def _cached_run_dml(self, sql: str, params: Any = ()) -> tuple[int, Any]:
        """Run a cached statement without rows on one checked-out cursor and return `(rowcount, lastrowid)`."""
        with self.connection.checkout_cursor() as cursor:
            cursor.execute(sql, params)
            self._record_out_binds(cursor)
            return BaseSyncDriver._normalize_rowcount(cursor.rowcount), BaseSyncDriver._normalize_last_inserted_id(
                cursor.lastrowid
            )


class OracleAsyncDriver(_OracleDriverMixin, BaseAsyncDriver):
    """Asynchronous Oracle SQLSpec driver supporting `:name` and `:1` binds with `OracleCore` codecs."""

    __slots__ = ("_data_dictionary", "_sessionless_cleanup_error", "_sessionless_transaction_id")

    dialect: str = "oracle"
    _execution_parameter_style = ParameterStyle.NAMED_COLON

    def __init__(
        self,
        connection: Any,
        statement_config: StatementConfig | None = None,
        driver_features: dict[str, Any] | None = None,
        observability: Any = None,
        *,
        shared_pool: bool = False,
    ) -> None:
        """Initialize the asynchronous Oracle SQLSpec driver."""
        super().__init__(
            connection,
            statement_config=statement_config,
            driver_features=driver_features,
            observability=observability,
            shared_pool=shared_pool,
        )
        self._data_dictionary: OracleAsyncDataDictionary | None = None
        self._sessionless_transaction_id: bytes | None = None
        self._sessionless_cleanup_error: BaseException | None = None

    @property
    def data_dictionary(self) -> OracleAsyncDataDictionary:
        """Return lazily instantiated asynchronous Oracle data dictionary."""
        if self._data_dictionary is None:
            self._data_dictionary = OracleAsyncDataDictionary()
        return self._data_dictionary

    async def set_transaction_priority(self, priority: Any) -> None:
        """Asynchronously set Oracle 26ai transaction priority (`DEFAULT`, `LOW`, `MEDIUM`, `HIGH`)."""
        await apply_oracle_transaction_priority_async(self.connection, priority)

    async def begin_sessionless_transaction(
        self,
        transaction_id: str | bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        """Asynchronously begin an Oracle 26ai sessionless transaction on the underlying connection."""
        resolved = validate_sessionless_transaction_args(
            transaction_id,
            timeout=timeout,
            defer_round_trip=defer_round_trip,
        )
        method = getattr(self.connection, "begin_sessionless_transaction", None)
        if not callable(method):
            raise DialectNotSupportedError(_SESSIONLESS_UNSUPPORTED_MSG)
        try:
            res = method(resolved, timeout=timeout, defer_round_trip=defer_round_trip)
            txid = await res if inspect.isawaitable(res) else res
        except Exception as exc:
            mapped = map_oracle_exception(exc)
            if mapped is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = _normalize_sessionless_txid(txid, resolved)
        return self._sessionless_transaction_id

    async def resume_sessionless_transaction(
        self,
        transaction_id: str | bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        """Asynchronously resume a suspended Oracle 26ai sessionless transaction."""
        resolved = validate_sessionless_transaction_args(
            transaction_id,
            timeout=timeout,
            is_resume=True,
            defer_round_trip=defer_round_trip,
        )
        method = getattr(self.connection, "resume_sessionless_transaction", None)
        if not callable(method):
            raise DialectNotSupportedError(_SESSIONLESS_UNSUPPORTED_MSG)
        try:
            res = method(resolved, timeout=timeout, defer_round_trip=defer_round_trip)
            txid = await res if inspect.isawaitable(res) else res
        except Exception as exc:
            mapped = map_oracle_exception(exc)
            if mapped is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = _normalize_sessionless_txid(txid, resolved)
        return self._sessionless_transaction_id

    async def suspend_sessionless_transaction(self) -> None:
        """Asynchronously suspend the active Oracle 26ai sessionless transaction."""
        method = getattr(self.connection, "suspend_sessionless_transaction", None)
        if not callable(method):
            raise DialectNotSupportedError(_SESSIONLESS_UNSUPPORTED_MSG)
        try:
            res = method()
            if inspect.isawaitable(res):
                await res
        except BaseException as exc:
            mapped = map_oracle_exception(exc)
            pending = mapped if mapped is not None else exc
            if self._sessionless_transaction_id is not None:
                self._sessionless_cleanup_error = pending
            if mapped is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = None

    def sessionless_transaction(
        self,
        transaction_id: str | bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
        resume: bool = False,
        rollback_on_error: bool = True,
    ) -> OracleAsyncSessionlessTransactionContext:
        """Scope an asynchronous Oracle 26ai sessionless transaction and suspend on clean exit."""
        return OracleAsyncSessionlessTransactionContext(
            self,
            transaction_id=transaction_id,
            timeout=timeout,
            defer_round_trip=defer_round_trip,
            resume=resume,
            rollback_on_error=rollback_on_error,
        )

    async def commit(self) -> None:
        """Commit the active async transaction and clear any attached sessionless transaction ID."""
        try:
            await super().commit()
        except BaseException as exc:
            mapped = map_oracle_exception(exc)
            pending = mapped if mapped is not None else exc
            if self._sessionless_transaction_id is not None:
                self._sessionless_cleanup_error = pending
            if mapped is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = None

    async def rollback(self) -> None:
        """Roll back the active async transaction and clear any attached sessionless transaction ID."""
        try:
            await super().rollback()
        except BaseException as exc:
            mapped = map_oracle_exception(exc)
            pending = mapped if mapped is not None else exc
            if self._sessionless_transaction_id is not None:
                self._sessionless_cleanup_error = pending
            if mapped is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = None

    @overload
    async def execute(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        suspend_on_success: bool = False,
        return_format: None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> SQLResult: ...
    @overload
    async def execute(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        suspend_on_success: bool = False,
        return_format: Literal["json_bytes"],
        response_status: int = 200,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> RawJsonResponse: ...
    @overload
    async def execute(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: StatementConfig | None = None,
        suspend_on_success: bool = False,
        return_format: Literal["msgpack_bytes"],
        response_status: int = 200,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> RawMsgPackResponse: ...
    async def execute(
        self,
        statement: Any,
        /,
        *parameters: Any,
        statement_config: StatementConfig | None = None,
        suspend_on_success: bool = False,
        return_format: WireFormat | None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> SQLResult | RawJsonResponse | RawMsgPackResponse:
        """Execute a statement and optionally suspend a sessionless transaction on success."""
        validate_sessionless_execution_options(suspend_on_success=suspend_on_success)
        if not suspend_on_success:
            return await super().execute(
                statement,
                *parameters,
                statement_config=statement_config,
                return_format=return_format,
                json_decode_mode=json_decode_mode,
                **kwargs,
            )
        if return_format is not None:
            msg = "return_format cannot be combined with suspend_on_success=True"
            raise ValueError(msg)
        validate_projection(None, json_decode_mode)
        accepts_native = _execute_accepts_suspend_on_success(self.connection)
        suspend_fn = getattr(self.connection, "suspend_sessionless_transaction", None)
        if not accepts_native and not callable(suspend_fn):
            raise DialectNotSupportedError(_SESSIONLESS_UNSUPPORTED_MSG)
        config = statement_config or self.statement_config
        args = dict(config.execution_args or {})
        args["oracle_suspend_on_success"] = True
        effective_config = config.replace(execution_args=args)
        prepared = self.prepare_statement(statement, parameters, statement_config=effective_config, kwargs=kwargs)
        prepared = prepared.copy(statement_config=effective_config)
        result = await self.dispatch_statement_execution(prepared, self.connection)
        if not accepts_native and callable(suspend_fn):
            await self.suspend_sessionless_transaction()
        else:
            self._sessionless_transaction_id = None
        return raw_result(result) if json_decode_mode == "raw" else result

    @asynccontextmanager
    async def with_cursor(self, connection: Any) -> AsyncGenerator[Any]:
        """Enter `connection.checkout_cursor()` asynchronously for native Oracle drivers."""
        async with connection.checkout_cursor() as cursor:
            yield cursor

    async def dispatch_execute(self, cursor: Any, statement: SQL) -> "ExecutionResult":
        """Asynchronously execute a compiled Oracle statement on the native cursor or sessionless connection."""
        effective_config = getattr(statement, "statement_config", None) or self.statement_config
        exec_args = getattr(effective_config, "execution_args", None) or {}
        if (
            exec_args.get("oracle_suspend_on_success")
            and not statement.returns_rows()
            and _execute_accepts_suspend_on_success(cursor)
        ):
            sql, params = self._compiled_sql(statement, effective_config)
            raw = (
                await cursor.execute(sql, params, suspend_on_success=True)
                if params is not None
                else await cursor.execute(sql, suspend_on_success=True)
            )
            rowcount = len(raw) if isinstance(raw, list) else BaseSyncDriver._normalize_rowcount(raw)
            return self.create_execution_result(cursor, rowcount_override=rowcount)
        sql, params = self._compiled_sql(statement, effective_config)
        out_binds = exec_args.get("out_binds")
        if out_binds is not None:
            await cursor.execute(sql, params or (), out_binds=out_binds)
        else:
            await cursor.execute(sql, params or ())
        self._record_out_binds(cursor)
        description = cursor.description
        if description is not None:
            rows = await cursor.fetchall()
            return self.create_execution_result(
                cursor,
                selected_data=rows,
                column_names=[column[0] for column in description],
                data_row_count=len(rows),
                is_select_result=True,
                row_format="tuple",
                last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
            )
        return self.create_execution_result(
            cursor,
            rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
            last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
        )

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
        columns: Sequence[str] | None = None,
        direct_path: bool | None = None,
        **kwargs: Any,
    ) -> StorageBridgeJob:
        """Asynchronously bulk-load an Arrow payload into Oracle."""
        rows_processed = 0
        async with self.handle_database_exceptions() as exc_handler:
            rows_processed = int(
                await self.connection.load_from_arrow(
                    table,
                    source,
                    columns=columns,
                    direct_path=direct_path,
                    **kwargs,
                )
            )
        self._check_pending_exception(exc_handler)
        return self._storage_job(
            {
                "destination": table,
                "rows_processed": rows_processed,
                "format": "arrow",
            },
            telemetry,
            status="completed",
        )

    async def create_savepoint(self, name: str) -> None:
        """Create an asynchronous Oracle transaction savepoint."""
        valid = validate_savepoint_name(name)
        savepoint_fn = getattr(self.connection, "savepoint", None)
        if callable(savepoint_fn):
            await cast("Any", savepoint_fn)(valid)
            return
        await self.connection.execute(f"SAVEPOINT {valid}")

    async def release_savepoint(self, name: str) -> None:
        """Validate Oracle savepoint name asynchronously."""
        valid = validate_savepoint_name(name)
        release_fn = getattr(self.connection, "release_savepoint", None)
        if callable(release_fn):
            await cast("Any", release_fn)(valid)

    async def rollback_to_savepoint(self, name: str) -> None:
        """Asynchronously roll back to an Oracle savepoint."""
        valid = validate_savepoint_name(name)
        rollback_fn = getattr(self.connection, "rollback_to_savepoint", None)
        if callable(rollback_fn):
            await cast("Any", rollback_fn)(valid)
            return
        await self.connection.execute(f"ROLLBACK TO SAVEPOINT {valid}")

    async def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Asynchronously bind Oracle VPD context and return tenant predicate SQL."""
        namespace, proc = _extract_tenant_context_args(self.connection)
        sql, params = OracleCore.build_session_context_sql(
            str(predicate.tenant_value),
            predicate.config,
            namespace=namespace,
            context_package_proc=proc,
        )
        await self.connection.execute(sql, params)
        return predicate.to_sql_fragment(":tenant_id")

    def _cache_hit_owner(self) -> type[BaseAsyncDriver]:
        """Return `OracleAsyncDriver` because it overrides `with_cursor` for async `checkout_cursor()`."""
        return OracleAsyncDriver

    def _cache_hit_callables(self) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Use one native call per cached statement unless OUT descriptors need a cursor."""
        return _oracle_cache_hit_callables(self)

    async def _cached_fetch_rows(self, sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Run a cached row-returning statement on one checked-out async cursor and return `(rows, names)`."""
        async with self.connection.checkout_cursor() as cursor:
            await cursor.execute(sql, params)
            self._record_out_binds(cursor)
            description = cursor.description
            if description is None:
                return [], ()
            return await cursor.fetchall(), tuple(column[0] for column in description)

    async def _cached_run_dml(self, sql: str, params: Any = ()) -> tuple[int, Any]:
        """Run a cached statement without rows on one checked-out async cursor and return `(rowcount, lastrowid)`."""
        async with self.connection.checkout_cursor() as cursor:
            await cursor.execute(sql, params)
            self._record_out_binds(cursor)
            return BaseSyncDriver._normalize_rowcount(cursor.rowcount), BaseSyncDriver._normalize_last_inserted_id(
                cursor.lastrowid
            )


def _oracle_cache_hit_callables(
    driver: OracleSyncDriver | OracleAsyncDriver,
) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
    """Route each cache hit according to its binds, keeping async calls awaitable."""
    if driver.statement_config.execution_args:
        return None
    connection = driver.native_driver
    pair = BaseSyncDriver._single_call_pair(connection, "execute_with_description", "execute_dml")
    if pair is None:
        if not callable(getattr(connection, "checkout_cursor", None)):
            return None
        return driver._cached_fetch_rows, driver._cached_run_dml

    out_var = import_optional_attr("vertebra.db.adapters.oracle._native", "OracleOutBindVar", ())
    tracks_out_binds = hasattr(connection, "_last_out_binds")

    def bind(native: Callable[..., Any], cursor: Callable[..., Any]) -> Callable[..., Any]:
        def run(sql: str, params: Any = ()) -> Any:
            if params:
                values = params.values() if isinstance(params, Mapping) else params
                for value in values:
                    if isinstance(value, out_var):
                        return cursor(sql, params)
            if tracks_out_binds:
                connection._last_out_binds = None
            return native(sql, params)

        return run

    return bind(pair[0], driver._cached_fetch_rows), bind(pair[1], driver._cached_run_dml)


_SESSIONLESS_UNSUPPORTED_MSG = (
    "Oracle 26ai sessionless transactions are not supported by the underlying native Oracle driver"
)


def _extract_tenant_context_args(connection: Any) -> tuple[str, str | None]:
    """Resolve Oracle namespace and package setter procedure name from native config."""
    cfg = getattr(connection, "config", None)
    namespace = getattr(cfg, "context_namespace", "USERENV") if cfg is not None else "USERENV"
    proc = getattr(cfg, "context_package_proc", None) if cfg is not None else None
    return str(namespace), str(proc) if proc is not None else None


def _execute_accepts_suspend_on_success(connection: Any) -> bool:
    """Return True when `connection.execute` explicitly declares a `suspend_on_success` parameter."""
    execute_fn = getattr(connection, "execute", None)
    if not callable(execute_fn):
        return False
    key = getattr(execute_fn, "__func__", execute_fn)
    try:
        return _fn_has_suspend_on_success(key)
    except TypeError:
        try:
            return "suspend_on_success" in inspect.signature(execute_fn).parameters
        except (TypeError, ValueError):
            return False


@functools.lru_cache(maxsize=128)
def _fn_has_suspend_on_success(func: Any) -> bool:
    """Cached signature probe for ``suspend_on_success`` parameter support."""
    try:
        return "suspend_on_success" in inspect.signature(func).parameters
    except (TypeError, ValueError):
        return False


def _normalize_sessionless_txid(txid: Any, fallback: bytes | None = None) -> bytes:
    """Coerce a native sessionless transaction identifier into `bytes`."""
    if isinstance(txid, (bytes, bytearray)):
        return bytes(txid)
    if isinstance(txid, str):
        return txid.encode("utf-8")
    if fallback is not None:
        return fallback
    return b""
