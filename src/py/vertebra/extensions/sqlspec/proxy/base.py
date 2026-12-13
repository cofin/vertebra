"""SQLSpec broker framing, projection and error mapping."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

import msgspec
from sqlspec.core import SQL, ArrowResult, SQLResult, TypedParameter
from sqlspec.core.statement import StatementConfig
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
from sqlspec.exceptions import (
    CheckViolationError,
    ConnectionTimeoutError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    DialectNotSupportedError,
    ForeignKeyViolationError,
    IntegrityError,
    MultipleResultsFoundError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    ReadOnlyTransactionError,
    ReplicaUnavailableError,
    RoutingContextError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    StackExecutionError,
    TransactionError,
    UniqueViolationError,
)
from sqlspec.exceptions import ImproperConfigurationError as SQLSpecImproperConfigurationError

from vertebra._vertebra import ArrowCursor as NativeArrowCursor
from vertebra._vertebra import hydrate_one_vectorcall, hydrate_rows_vectorcall
from vertebra.db.arrow import ArrowCursor
from vertebra.extensions.broker.errors import LeaseQuarantinedError
from vertebra.extensions.sqlspec._driver.projection import WireFormat, raw_result, single_row, wire_response
from vertebra.extensions.sqlspec.provider import BrokerRPCRequest, BrokerRPCResponse, _coerce_pyarrow_table
from vertebra.extensions.sqlspec.provider.arrow import _is_arrow_segment_name
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from sqlspec.typing import ArrowReturnFormat

__all__ = (
    "_RAW_ROWS",
    "_TUPLE_ROWS",
    "_BaseProxyDriverMixin",
    "_Projection",
    "_raise_for_error",
    "_unwrap_typed_value",
    "_validate_rpc_response",
)


class _Projection(msgspec.Struct, frozen=True, kw_only=True):
    """Materialize one RPC response while its lease still owns the Arrow segment."""

    schema_type: type[Any] | None = None
    one: bool = False
    optional: bool = False
    format: WireFormat | None = None
    status: int = 200
    raw: bool = False

    def inline(self, resp: BrokerRPCResponse) -> Any:
        """Use positional rows directly, including when column names repeat."""
        columns = resp.columns
        rows: list[Any] = resp.rows
        if rows and isinstance(rows[0], Mapping):
            columns = columns or list(rows[0])
            mappings = cast("list[dict[str, Any]]", rows)
            rows = [[row.get(c) for c in columns] for row in mappings]
        elif rows and not columns:
            columns = [f"c{index}" for index in range(len(rows[0]))]
        if self.schema_type is None:
            return self._materialize(rows, columns, resp.json_positions)
        if self.one:
            row = single_row(rows, optional=self.optional)
            return None if row is None else hydrate_one_vectorcall(self.schema_type, row, columns)
        return hydrate_rows_vectorcall(self.schema_type, rows, columns)

    def arrow(self, resp: BrokerRPCResponse) -> Any:
        """Read an Arrow result on the worker before releasing the provider's reference."""
        with _BaseProxyDriverMixin._read_arrow_shm_cursor(
            resp.arrow_shm_name, resp.arrow_byte_len, resp.rowcount, resp.columns
        ) as cursor:
            if self.format == "json_bytes" and not resp.json_positions:
                return cursor.to_json_buffer(status=self.status)
            if self.format == "msgpack_bytes" and not resp.json_positions:
                return cursor.to_msgpack_buffer(status=self.status)
            if self.schema_type is None:
                table = ArrowCursor._columnar_source(cursor)
                if table is not None:
                    columns = (column.to_pylist() for column in table.columns)
                    rows = list(zip(*columns, strict=True))
                    if not resp.json_positions and not self.raw:
                        return rows, table.column_names
                    return self._materialize(rows, table.column_names, resp.json_positions)
                rows, names = ArrowCursor._table_to_rows_and_cols(cursor, resp.columns or None)
                return self._materialize(rows, list(names), resp.json_positions)
            if self.one and cursor.row_count > 1:
                msg = f"Expected at most one row, got {cursor.row_count}"
                raise MultipleResultsFoundError(msg)
            structs = cursor.to_structs(self.schema_type)
            return single_row(structs, optional=self.optional) if self.one else structs

    def _materialize(self, rows: list[Any], columns: list[str], positions: list[int] | None) -> Any:
        """Restore typed cells without reinterpreting ordinary SQL text."""
        if positions:
            width = len(columns)
            rows = list(rows)
            last = -1
            for position in positions:
                if position <= last or position >= len(rows) * width:
                    msg = "Malformed broker JSON cell position"
                    raise DataError(msg)
                index, column = divmod(position, width)
                if index != last // width:
                    rows[index] = list(rows[index])
                value = rows[index][column]
                if not isinstance(value, str):
                    msg = "Expected JSON text at broker cell position"
                    raise DataError(msg)
                rows[index][column] = (
                    decode_json(value, type=msgspec.Raw)
                    if self.raw or self.format == "json_bytes"
                    else decode_json(value)
                )
                last = position
        if self.format is not None:
            return wire_response(_BaseProxyDriverMixin._rows_to_dicts(rows, columns), self.format, self.status)
        tuples = [tuple(row) for row in rows]
        if self.raw and positions is None and tuples:
            result = SQLResult(data=tuples, column_names=columns, row_format="tuple")
            return raw_result(result).raw_data
        return tuples, columns


_TUPLE_ROWS = _Projection()
_RAW_ROWS = _Projection(raw=True)


class _BaseProxyDriverMixin:
    """Shared broker RPC framing and response helpers for sync and async proxy drivers."""

    __slots__ = ()

    @property
    def in_transaction(self) -> bool:
        """Return True when the driver has an active transaction pinned to its lease."""
        return bool(cast("Any", self)._in_tx)

    @property
    def is_leased(self) -> bool:
        """Return True when the driver holds an active broker lease."""
        return bool(cast("Any", self)._leased)

    @property
    def data_dictionary(self) -> Any:
        """Return optional metadata dictionary (not exposed over RPC proxy)."""
        return None

    @staticmethod
    def compile_with_broker(
        driver: SyncDriverAdapterBase | AsyncDriverAdapterBase,
        broker: Any,
        dialect: str,
        statement: Any,
        parameters: tuple[Any, ...] = (),
        *,
        statement_config: StatementConfig | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> tuple[str, list[Any] | dict[str, Any], SQL]:
        """Compile a SQL statement, QueryBuilder, filters, and kwargs via SQLSpec."""
        effective_cfg = statement_config or driver.statement_config
        prepared = driver.prepare_statement(
            statement,
            parameters,
            statement_config=effective_cfg,
            kwargs=kwargs or {},
        )
        compiled_sql, compiled_params = prepared.compile()
        prepared_params = driver.prepare_driver_parameters(
            compiled_params,
            prepared.statement_config,
            prepared_statement=prepared,
        )
        unwrapped_params = _unwrap_typed_value(prepared_params)
        rpc_params = _BaseProxyDriverMixin._coerce_rpc_params(unwrapped_params)
        return compiled_sql, rpc_params, prepared

    def _build_rpc_request(
        self,
        op: str,
        *,
        slot_idx: int | None = None,
        generation: int | None = None,
        in_tx: bool | None = None,
        **extra: Any,
    ) -> BrokerRPCRequest:
        driver = cast("Any", self)
        return BrokerRPCRequest(
            request_id=driver._next_request_id(),
            op=op,
            pool_name=driver.pool_name,
            worker_pid=driver.worker_pid,
            slot_idx=driver.slot_idx if slot_idx is None else slot_idx,
            generation=driver.generation if generation is None else generation,
            in_tx=driver._in_tx if in_tx is None else in_tx,
            **extra,
        )

    @staticmethod
    def _map_proxy_exception(exc: BaseException) -> SQLSpecError | None:
        return exc if isinstance(exc, SQLSpecError) else None

    def _can_project(self, owner: type[Any]) -> bool:
        """Use the normal SQLSpec pipeline for observers, automatic transactions and custom drivers."""
        driver = cast("Any", self)
        return (
            type(self) is owner
            and driver._cache_hit_executor is not None
            and not driver._auto_begin_on_write
            and driver.observability.is_idle
        )

    @staticmethod
    def _raise_for_error(response: BrokerRPCResponse) -> None:
        """Raise typed exception when response.ok is False."""
        _raise_for_error(response)

    @staticmethod
    def _coerce_rpc_params(compiled_params: Any) -> list[Any] | dict[str, Any]:
        if compiled_params is None:
            return []
        if isinstance(compiled_params, Mapping):
            return dict(compiled_params)
        if isinstance(compiled_params, Sequence) and not isinstance(compiled_params, str | bytes | bytearray):
            return list(compiled_params)
        return [compiled_params]

    @staticmethod
    def _read_arrow_shm_cursor(
        shm_name: str,
        byte_len: int,
        row_count: int,
        columns: Sequence[str],
    ) -> ArrowCursor:
        """Open a VTBARROW SHM segment as an ArrowCursor without eager row materialization."""
        native_cur = NativeArrowCursor(shm_name, byte_len, row_count)
        return ArrowCursor(native_cur, columns=columns, used_shm=True, row_count=row_count)

    @classmethod
    def _read_arrow_shm_table(
        cls,
        shm_name: str,
        byte_len: int,
        row_count: int,
        columns: Sequence[str],
    ) -> Any:
        """Decode a VTBARROW SHM segment into an Arrow Table or ArrowCursor."""
        cursor = cls._read_arrow_shm_cursor(shm_name, byte_len, row_count, columns)
        pa = import_optional("pyarrow")
        if pa is not None:
            return cursor.to_arrow_table()
        return ArrowCursor(
            bytes(cursor.buffer_view()),
            rows=[tuple(r.get(c) for c in columns) for r in cursor.to_pylist()],
            columns=columns,
        )

    @staticmethod
    def _coerce_inline_arrow_table(
        dict_rows: list[dict[str, Any]],
        *,
        columns: Sequence[str] | None = None,
    ) -> Any:
        """Coerce inline RPC rows into a PyArrow Table when available or an ArrowCursor otherwise."""
        pa = import_optional("pyarrow")
        if pa is not None:
            return _coerce_pyarrow_table(pa, dict_rows, columns=columns)
        cols = tuple(columns) if columns else (tuple(dict_rows[0].keys()) if dict_rows else ())
        tuple_rows = [tuple(row.get(c) for c in cols) for row in dict_rows]
        return ArrowCursor(b"", rows=tuple_rows, columns=cols)

    @staticmethod
    def _wrap_arrow_result(
        statement: Any,
        compiled_sql: str,
        table: Any,
        *,
        statement_config: StatementConfig | None = None,
        return_format: "ArrowReturnFormat" = "table",
        batch_size: int | None = None,
        arrow_schema: Any = None,
    ) -> ArrowResult:
        """Wrap a PyArrow table in a sqlspec ``ArrowResult`` preserving schema, format, and row counts."""
        if return_format not in {"table", "batch", "batches", "reader"}:
            msg = f"Unsupported Arrow return_format: {return_format!r}"
            raise ValueError(msg)
        prepared = statement if isinstance(statement, SQL) else SQL(compiled_sql, statement_config=statement_config)
        if arrow_schema is not None and hasattr(table, "cast"):
            table = table.cast(arrow_schema)
        num_rows = getattr(table, "num_rows", len(table) if hasattr(table, "__len__") else 0)
        arrow_data: Any = table
        if return_format != "table":
            if not hasattr(table, "to_batches"):
                msg = f"Arrow return_format={return_format!r} requires pyarrow"
                raise SQLSpecImproperConfigurationError(msg)
            batches = table.to_batches(max_chunksize=batch_size)
            if return_format == "batch":
                if batches:
                    arrow_data = batches[0]
                else:
                    pa = import_optional("pyarrow")
                    if pa is not None:
                        arrow_data = pa.RecordBatch.from_arrays(
                            [pa.array([], type=field.type) for field in table.schema],
                            schema=table.schema,
                        )
            elif return_format == "batches":
                arrow_data = list(batches)
            elif return_format == "reader":
                arrow_data = table.to_reader(max_chunksize=batch_size)
        return ArrowResult(statement=prepared, data=arrow_data, rows_affected=num_rows)

    @staticmethod
    def _rows_to_dicts(
        rows: Sequence[dict[str, Any] | tuple[Any, ...] | list[Any]],
        columns: Sequence[str],
    ) -> list[dict[str, Any]]:
        """Convert a sequence of dict or tuple rows into a list of dictionaries."""
        if not rows:
            return []
        first = rows[0]
        col_names = list(columns) if columns else [f"c{idx}" for idx in range(len(first))]
        return [dict(r) if isinstance(r, dict) else dict(zip(col_names, r, strict=False)) for r in rows]


_SQLSPEC_ERROR_MAP: dict[str, type[SQLSpecError]] = {
    "CheckViolationError": CheckViolationError,
    "ConnectionTimeoutError": ConnectionTimeoutError,
    "DataError": DataError,
    "DatabaseConnectionError": DatabaseConnectionError,
    "DeadlockError": DeadlockError,
    "DialectNotSupportedError": DialectNotSupportedError,
    "ForeignKeyViolationError": ForeignKeyViolationError,
    "ImproperConfigurationError": SQLSpecImproperConfigurationError,
    "IntegrityError": IntegrityError,
    "MultipleResultsFoundError": MultipleResultsFoundError,
    "NotFoundError": NotFoundError,
    "NotNullViolationError": NotNullViolationError,
    "OperationCancelledError": OperationCancelledError,
    "OperationalError": OperationalError,
    "PermissionDeniedError": PermissionDeniedError,
    "QueryTimeoutError": QueryTimeoutError,
    "ReadOnlyTransactionError": ReadOnlyTransactionError,
    "ReplicaUnavailableError": ReplicaUnavailableError,
    "RoutingContextError": RoutingContextError,
    "SQLParsingError": SQLParsingError,
    "SerializationConflictError": SerializationConflictError,
    "TransactionError": TransactionError,
    "UniqueViolationError": UniqueViolationError,
}


def _validate_rpc_response(response: BrokerRPCResponse) -> None:
    """Check metadata supplied by external transports before attaching a segment or projecting rows."""
    if response.is_arrow_shm:
        if not _is_arrow_segment_name(response.arrow_shm_name) or response.arrow_byte_len < 0 or response.rowcount < 0:
            msg = "Malformed broker Arrow segment metadata"
            raise DataError(msg)
    elif response.rows:
        mappings = isinstance(response.rows[0], Mapping)
        width = len(response.columns) or len(response.rows[0])
        if any(isinstance(row, Mapping) != mappings or (not mappings and len(row) != width) for row in response.rows):
            msg = "Malformed broker result row shape"
            raise DataError(msg)


def _raise_for_error(response: BrokerRPCResponse) -> None:
    """Raise a broker quarantine or typed SQLSpec exception when response.ok is False."""
    if response.ok:
        return
    if response.error_type == "LeaseQuarantinedError":
        raise LeaseQuarantinedError(response.slot_idx, response.generation, response.error_message)
    if response.error_type == "StackExecutionError":
        msg = response.error_message or "StackExecutionError"
        raise StackExecutionError(0, "", SQLSpecError(msg))
    err_cls = _SQLSPEC_ERROR_MAP.get(response.error_type)
    if err_cls is not None:
        raise err_cls(response.error_message or response.error_type)
    err_type = response.error_type or "BrokerRPCError"
    msg = f"{err_type}: {response.error_message}" if response.error_message else err_type
    raise SQLSpecError(msg)


def _unwrap_typed_value(bound: Any) -> Any:
    """Recursively unwrap `TypedParameter` wrappers for proxy RPC serialization."""
    if isinstance(bound, dict):
        return {key: _unwrap_typed_value(value) for key, value in bound.items()}
    if isinstance(bound, tuple):
        return tuple(_unwrap_typed_value(value) for value in bound)
    if isinstance(bound, list):
        return [_unwrap_typed_value(value) for value in bound]
    if isinstance(bound, TypedParameter):
        return bound.value
    return bound
