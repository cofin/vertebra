"""Oracle synchronous and asynchronous SQLSpec drivers over Vertebra native Oracle."""

import inspect
import logging
from collections.abc import AsyncGenerator, Callable, Generator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast, overload

from sqlspec import SQLResult
from sqlspec.core import SQL, ParameterStyle, StatementConfig
from sqlspec.exceptions import DialectNotSupportedError
from sqlspec.storage import StorageBridgeJob

from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse
from vertebra.db.adapters.oracle.core import OracleCore
from vertebra.db.rls import TenantPredicate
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
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver, callable_accepts_param
from vertebra.extensions.sqlspec.driver.projection import JsonMode, WireFormat, raw_result, validate_projection
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_optional_attr

if TYPE_CHECKING:
    from types import TracebackType

    from sqlspec.builder import QueryBuilder
    from sqlspec.core import StatementFilter
    from sqlspec.core.statement import Statement
    from sqlspec.driver import ExecutionResult
    from sqlspec.typing import StatementParameters

__all__ = (
    "OracleAsyncDriver",
    "OracleAsyncSessionlessTransactionContext",
    "OracleSyncDriver",
    "OracleSyncSessionlessTransactionContext",
)

_logger = logging.getLogger(__name__)


class _OracleDriverMixin:
    """Shared dialect helpers inherited by synchronous and asynchronous drivers."""

    __slots__ = ()

    dialect: Any = "oracle"
    _cache_hit_supports_list_names: ClassVar[bool] = True
    _enable_raw_select_executor: ClassVar[bool] = True
    _execution_parameter_style: ClassVar[ParameterStyle | None] = ParameterStyle.NAMED_COLON
    _SAVEPOINT_SQL: ClassVar[tuple[str, str, str]] = (
        "SAVEPOINT {name}",
        "",
        "ROLLBACK TO SAVEPOINT {name}",
    )

    if TYPE_CHECKING:
        connection: Any
        _sessionless_cleanup_error: BaseException | None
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

    def _map_sessionless_error(self, exc: BaseException, *, record_cleanup: bool = False) -> Exception | None:
        mapped = map_oracle_exception(exc)
        if record_cleanup and self._sessionless_transaction_id is not None:
            cast("Any", self)._sessionless_cleanup_error = mapped if mapped is not None else exc
        return mapped

    def _require_sessionless_method(self, name: str) -> Callable[..., Any]:
        method = getattr(self.connection, name, None)
        if not callable(method):
            raise DialectNotSupportedError(_SESSIONLESS_UNSUPPORTED_MSG)
        return cast("Callable[..., Any]", method)

    def _prepare_suspend_execute(
        self,
        statement: Any,
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        return_format: WireFormat | None,
        json_decode_mode: JsonMode,
        kwargs: dict[str, Any],
    ) -> tuple[SQL, bool, Any]:
        if return_format is not None:
            msg = "return_format cannot be combined with suspend_on_success=True"
            raise ValueError(msg)
        validate_projection(None, json_decode_mode)
        accepts_native = _execute_accepts_suspend_on_success(self.connection)
        suspend_fn = getattr(self.connection, "suspend_sessionless_transaction", None)
        if not accepts_native and not callable(suspend_fn):
            raise DialectNotSupportedError(_SESSIONLESS_UNSUPPORTED_MSG)
        driver = cast("Any", self)
        config = statement_config or driver.statement_config
        args = dict(config.execution_args or {})
        args["oracle_suspend_on_success"] = True
        effective_config = config.replace(execution_args=args)
        prepared = driver.prepare_statement(statement, parameters, statement_config=effective_config, kwargs=kwargs)
        prepared = prepared.copy(statement_config=effective_config)
        return prepared, accepts_native, suspend_fn

    def _prepare_dispatch(self, cursor: Any, statement: SQL) -> tuple[str, Any, bool, Any]:
        driver = cast("Any", self)
        effective_config = getattr(statement, "statement_config", None) or driver.statement_config
        exec_args = getattr(effective_config, "execution_args", None) or {}
        sql, params = driver._compiled_sql(statement, effective_config)
        use_suspend = bool(
            exec_args.get("oracle_suspend_on_success")
            and not statement.returns_rows()
            and _execute_accepts_suspend_on_success(cursor)
        )
        return sql, params, use_suspend, exec_args.get("out_binds")

    def _build_dispatch_result(self, cursor: Any, rows: Any, description: Any) -> "ExecutionResult":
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
                    last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
                ),
            )
        return cast(
            "ExecutionResult",
            driver.create_execution_result(
                cursor,
                rowcount_override=BaseSyncDriver._normalize_rowcount(cursor.rowcount),
                last_inserted_id=BaseSyncDriver._normalize_last_inserted_id(cursor.lastrowid),
            ),
        )

    def _build_arrow_load_job(self, table: str, rows_processed: int, telemetry: Any) -> StorageBridgeJob:
        return cast(
            "StorageBridgeJob",
            cast("Any", self)._storage_job(
                {"destination": table, "rows_processed": rows_processed, "format": "arrow"},
                telemetry,
                status="completed",
            ),
        )

    def _build_tenant_context(self, predicate: TenantPredicate) -> tuple[str, Any]:
        namespace, proc = _extract_tenant_context_args(self.connection)
        return OracleCore.build_session_context_sql(
            str(predicate.tenant_value),
            predicate.config,
            namespace=namespace,
            context_package_proc=proc,
        )

    def _cache_hit_callables(self) -> tuple[Callable[..., Any], Callable[..., Any]] | None:
        """Use one native call per cached statement unless OUT descriptors need a cursor."""
        return _oracle_cache_hit_callables(cast("OracleSyncDriver | OracleAsyncDriver", self))


class OracleSyncDriver(_OracleDriverMixin, BaseSyncDriver):
    """Synchronous Oracle SQLSpec driver supporting `:name` and `:1` binds with `OracleCore` codecs."""

    __slots__ = ("_sessionless_cleanup_error", "_sessionless_transaction_id")

    _data_dictionary_cls = OracleSyncDataDictionary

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
        self._sessionless_transaction_id: bytes | None = None
        self._sessionless_cleanup_error: BaseException | None = None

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
            transaction_id, timeout=timeout, defer_round_trip=defer_round_trip
        )
        method = self._require_sessionless_method("begin_sessionless_transaction")
        try:
            txid = method(resolved, timeout=timeout, defer_round_trip=defer_round_trip)
        except Exception as exc:
            if (mapped := self._map_sessionless_error(exc)) is not None:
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
            transaction_id, timeout=timeout, is_resume=True, defer_round_trip=defer_round_trip
        )
        method = self._require_sessionless_method("resume_sessionless_transaction")
        try:
            txid = method(resolved, timeout=timeout, defer_round_trip=defer_round_trip)
        except Exception as exc:
            if (mapped := self._map_sessionless_error(exc)) is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = _normalize_sessionless_txid(txid, resolved)
        return self._sessionless_transaction_id

    def suspend_sessionless_transaction(self) -> None:
        """Suspend the active Oracle 26ai sessionless transaction for another pooled session."""
        method = self._require_sessionless_method("suspend_sessionless_transaction")
        try:
            method()
        except BaseException as exc:
            if (mapped := self._map_sessionless_error(exc, record_cleanup=True)) is not None:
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
    ) -> "OracleSyncSessionlessTransactionContext":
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
            if (mapped := self._map_sessionless_error(exc, record_cleanup=True)) is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = None

    def rollback(self) -> None:
        """Roll back the active transaction and clear any attached sessionless transaction ID."""
        try:
            super().rollback()
        except BaseException as exc:
            if (mapped := self._map_sessionless_error(exc, record_cleanup=True)) is not None:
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
        prepared, accepts_native, suspend_fn = self._prepare_suspend_execute(
            statement, parameters, statement_config, return_format, json_decode_mode, kwargs
        )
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
        sql, params, use_suspend, out_binds = self._prepare_dispatch(cursor, statement)
        if use_suspend:
            raw = (
                cursor.execute(sql, params, suspend_on_success=True)
                if params is not None
                else cursor.execute(sql, suspend_on_success=True)
            )
            rowcount = len(raw) if isinstance(raw, list) else BaseSyncDriver._normalize_rowcount(raw)
            return self.create_execution_result(cursor, rowcount_override=rowcount)
        if out_binds is not None:
            cursor.execute(sql, params or (), out_binds=out_binds)
        else:
            cursor.execute(sql, params or ())
        self._record_out_binds(cursor)
        description = cursor.description
        rows = cursor.fetchall() if description is not None else None
        return self._build_dispatch_result(cursor, rows, description)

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
                self.connection.load_from_arrow(table, source, columns=columns, direct_path=direct_path, **kwargs)
            )
        self._check_pending_exception(exc_handler)
        return self._build_arrow_load_job(table, rows_processed, telemetry)

    def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Bind Oracle session VPD context via `DBMS_SESSION` or package proc and return predicate SQL."""
        sql, params = self._build_tenant_context(predicate)
        self.connection.execute(sql, params)
        return predicate.to_sql_fragment(":tenant_id")

    @classmethod
    def _resolve_driver_class_flags(cls) -> tuple[bool, bool, bool]:
        """Treat `OracleSyncDriver.execute` as the standard path unless a subclass overrides it.

        `OracleSyncDriver.execute` only adds optional `suspend_on_success` handling and
        delegates standard calls to `super().execute`.
        """
        _, uses_default_prepare, uses_default_cache_hit = super()._resolve_driver_class_flags()
        return (
            getattr(cls, "execute", None) is OracleSyncDriver.execute,
            uses_default_prepare,
            uses_default_cache_hit,
        )

    def _cache_hit_owner(self) -> type[BaseSyncDriver]:
        """Return `OracleSyncDriver` because it overrides `with_cursor` for `checkout_cursor()`."""
        return OracleSyncDriver

    def _cached_fetch_rows(
        self, sql: str, params: Any = (), *, list_names: bool = False
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        """Run a cached row-returning statement on one checked-out cursor and return `(rows, names)`."""
        with self.connection.checkout_cursor() as cursor:
            cursor.execute(sql, params)
            self._record_out_binds(cursor)
            description = cursor.description
            if description is None:
                return [], [] if list_names else ()
            names: tuple[str, ...] | list[str] = (
                [column[0] for column in description] if list_names else tuple(column[0] for column in description)
            )
            return cursor.fetchall(), names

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

    __slots__ = ("_sessionless_cleanup_error", "_sessionless_transaction_id")

    _data_dictionary_cls = OracleAsyncDataDictionary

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
        self._sessionless_transaction_id: bytes | None = None
        self._sessionless_cleanup_error: BaseException | None = None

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
            transaction_id, timeout=timeout, defer_round_trip=defer_round_trip
        )
        method = self._require_sessionless_method("begin_sessionless_transaction")
        try:
            res = method(resolved, timeout=timeout, defer_round_trip=defer_round_trip)
            txid = await res if inspect.isawaitable(res) else res
        except Exception as exc:
            if (mapped := self._map_sessionless_error(exc)) is not None:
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
            transaction_id, timeout=timeout, is_resume=True, defer_round_trip=defer_round_trip
        )
        method = self._require_sessionless_method("resume_sessionless_transaction")
        try:
            res = method(resolved, timeout=timeout, defer_round_trip=defer_round_trip)
            txid = await res if inspect.isawaitable(res) else res
        except Exception as exc:
            if (mapped := self._map_sessionless_error(exc)) is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = _normalize_sessionless_txid(txid, resolved)
        return self._sessionless_transaction_id

    async def suspend_sessionless_transaction(self) -> None:
        """Asynchronously suspend the active Oracle 26ai sessionless transaction."""
        method = self._require_sessionless_method("suspend_sessionless_transaction")
        try:
            res = method()
            if inspect.isawaitable(res):
                await res
        except BaseException as exc:
            if (mapped := self._map_sessionless_error(exc, record_cleanup=True)) is not None:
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
    ) -> "OracleAsyncSessionlessTransactionContext":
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
            if (mapped := self._map_sessionless_error(exc, record_cleanup=True)) is not None:
                raise mapped from exc
            raise
        self._sessionless_transaction_id = None

    async def rollback(self) -> None:
        """Roll back the active async transaction and clear any attached sessionless transaction ID."""
        try:
            await super().rollback()
        except BaseException as exc:
            if (mapped := self._map_sessionless_error(exc, record_cleanup=True)) is not None:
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
        prepared, accepts_native, suspend_fn = self._prepare_suspend_execute(
            statement, parameters, statement_config, return_format, json_decode_mode, kwargs
        )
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
        sql, params, use_suspend, out_binds = self._prepare_dispatch(cursor, statement)
        if use_suspend:
            raw = (
                await cursor.execute(sql, params, suspend_on_success=True)
                if params is not None
                else await cursor.execute(sql, suspend_on_success=True)
            )
            rowcount = len(raw) if isinstance(raw, list) else BaseSyncDriver._normalize_rowcount(raw)
            return self.create_execution_result(cursor, rowcount_override=rowcount)
        if out_binds is not None:
            await cursor.execute(sql, params or (), out_binds=out_binds)
        else:
            await cursor.execute(sql, params or ())
        self._record_out_binds(cursor)
        description = cursor.description
        rows = await cursor.fetchall() if description is not None else None
        return self._build_dispatch_result(cursor, rows, description)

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
                await self.connection.load_from_arrow(table, source, columns=columns, direct_path=direct_path, **kwargs)
            )
        self._check_pending_exception(exc_handler)
        return self._build_arrow_load_job(table, rows_processed, telemetry)

    async def apply_tenant_predicate(self, predicate: TenantPredicate) -> str:
        """Asynchronously bind Oracle VPD context and return tenant predicate SQL."""
        sql, params = self._build_tenant_context(predicate)
        await self.connection.execute(sql, params)
        return predicate.to_sql_fragment(":tenant_id")

    @classmethod
    def _resolve_driver_class_flags(cls) -> tuple[bool, bool, bool]:
        """Treat `OracleAsyncDriver.execute` as the standard path unless a subclass overrides it.

        `OracleAsyncDriver.execute` only adds optional `suspend_on_success` handling and
        delegates standard calls to `super().execute`.
        """
        _, uses_default_prepare, uses_default_cache_hit = super()._resolve_driver_class_flags()
        return (
            getattr(cls, "execute", None) is OracleAsyncDriver.execute,
            uses_default_prepare,
            uses_default_cache_hit,
        )

    def _cache_hit_owner(self) -> type[BaseAsyncDriver]:
        """Return `OracleAsyncDriver` because it overrides `with_cursor` for async `checkout_cursor()`."""
        return OracleAsyncDriver

    async def _cached_fetch_rows(
        self, sql: str, params: Any = (), *, list_names: bool = False
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        """Run a cached row-returning statement on one checked-out async cursor and return `(rows, names)`."""
        async with self.connection.checkout_cursor() as cursor:
            await cursor.execute(sql, params)
            self._record_out_binds(cursor)
            description = cursor.description
            if description is None:
                return [], [] if list_names else ()
            names: tuple[str, ...] | list[str] = (
                [column[0] for column in description] if list_names else tuple(column[0] for column in description)
            )
            return await cursor.fetchall(), names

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

    native_fetch, native_dml = pair
    cursor_fetch = driver._cached_fetch_rows
    cursor_dml = driver._cached_run_dml

    def has_out_bind(params: Any) -> bool:
        if not params:
            return False
        values = params.values() if isinstance(params, Mapping) else params
        return any(isinstance(value, out_var) for value in values)

    def run_fetch(sql: str, params: Any = (), *, list_names: bool = False) -> Any:
        if has_out_bind(params):
            return cursor_fetch(sql, params, list_names=True) if list_names else cursor_fetch(sql, params)
        if tracks_out_binds:
            connection._last_out_binds = None
        return native_fetch(sql, params, list_names=True) if list_names else native_fetch(sql, params)

    def run_dml(sql: str, params: Any = ()) -> Any:
        if has_out_bind(params):
            return cursor_dml(sql, params)
        if tracks_out_binds:
            connection._last_out_binds = None
        return native_dml(sql, params)

    return run_fetch, run_dml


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
    return callable(execute_fn) and callable_accepts_param(execute_fn, "suspend_on_success")


def _normalize_sessionless_txid(txid: Any, fallback: bytes | None = None) -> bytes:
    """Coerce a native sessionless transaction identifier into `bytes`."""
    if isinstance(txid, (bytes, bytearray)):
        return bytes(txid)
    if isinstance(txid, str):
        return txid.encode("utf-8")
    if fallback is not None:
        return fallback
    return b""


class _OracleSessionlessTransactionContextBase:
    """Shared validation and state for sync/async Oracle 26ai sessionless transaction contexts."""

    __slots__ = ("_defer_round_trip", "_driver", "_resume", "_rollback_on_error", "_timeout", "_transaction_id")

    def __init__(
        self,
        driver: Any,
        *,
        transaction_id: str | bytes | None = None,
        timeout: int = 60,
        defer_round_trip: bool = True,
        resume: bool = False,
        rollback_on_error: bool = True,
    ) -> None:
        """Validate sessionless transaction parameters and bind target driver."""
        raw_resume: Any = resume
        raw_rollback: Any = rollback_on_error
        if not isinstance(raw_resume, bool) or not isinstance(raw_rollback, bool):
            msg = "resume and rollback_on_error must be bool"
            raise ImproperConfigurationError(msg)
        self._transaction_id = validate_sessionless_transaction_args(
            transaction_id, timeout=timeout, is_resume=resume, defer_round_trip=defer_round_trip
        )
        self._driver = driver
        self._timeout = timeout
        self._defer_round_trip = defer_round_trip
        self._resume = resume
        self._rollback_on_error = rollback_on_error


class OracleSyncSessionlessTransactionContext(_OracleSessionlessTransactionContextBase):
    """Begin or resume an Oracle 26ai sessionless transaction and suspend on clean exit."""

    __slots__ = ()

    def __enter__(self) -> bytes:
        """Begin a new sessionless transaction or resume a suspended one."""
        if self._resume:
            return cast(
                "bytes",
                self._driver.resume_sessionless_transaction(
                    cast("str | bytes", self._transaction_id),
                    timeout=self._timeout,
                    defer_round_trip=self._defer_round_trip,
                ),
            )
        return cast(
            "bytes",
            self._driver.begin_sessionless_transaction(
                self._transaction_id,
                timeout=self._timeout,
                defer_round_trip=self._defer_round_trip,
            ),
        )

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> Literal[False]:
        """Suspend on clean exit or roll back / suspend when exiting with an error."""
        if self._driver.sessionless_transaction_id is None:
            return False
        if exc_type is None:
            self._driver.suspend_sessionless_transaction()
        else:
            try:
                if self._rollback_on_error:
                    self._driver.rollback()
                else:
                    self._driver.suspend_sessionless_transaction()
            except BaseException as cleanup_error:
                _logger.debug("Oracle sessionless transaction cleanup failed", exc_info=True)
                if exc_val is not None:
                    exc_val.add_note(f"Oracle sessionless transaction cleanup failed: {cleanup_error}")
        return False


class OracleAsyncSessionlessTransactionContext(_OracleSessionlessTransactionContextBase):
    """Asynchronously begin or resume an Oracle 26ai sessionless transaction and suspend on clean exit."""

    __slots__ = ()

    async def __aenter__(self) -> bytes:
        """Asynchronously begin a new sessionless transaction or resume a suspended one."""
        if self._resume:
            return cast(
                "bytes",
                await self._driver.resume_sessionless_transaction(
                    cast("str | bytes", self._transaction_id),
                    timeout=self._timeout,
                    defer_round_trip=self._defer_round_trip,
                ),
            )
        return cast(
            "bytes",
            await self._driver.begin_sessionless_transaction(
                self._transaction_id,
                timeout=self._timeout,
                defer_round_trip=self._defer_round_trip,
            ),
        )

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> Literal[False]:
        """Suspend on clean exit or roll back / suspend when exiting with an error."""
        if self._driver.sessionless_transaction_id is None:
            return False
        if exc_type is None:
            await self._driver.suspend_sessionless_transaction()
        else:
            try:
                if self._rollback_on_error:
                    await self._driver.rollback()
                else:
                    await self._driver.suspend_sessionless_transaction()
            except BaseException as cleanup_error:
                _logger.debug("Oracle sessionless transaction cleanup failed", exc_info=True)
                if exc_val is not None:
                    exc_val.add_note(f"Oracle sessionless transaction cleanup failed: {cleanup_error}")
        return False
