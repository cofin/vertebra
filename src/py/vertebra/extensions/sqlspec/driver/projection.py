"""Project SQLSpec results for drivers without a native wire encoder."""

from abc import abstractmethod
from collections.abc import Callable
from inspect import isawaitable
from typing import TYPE_CHECKING, Any, Literal, cast, overload

import msgspec
from msgspec.inspect import is_struct_type
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase, parameter_values_need_processing
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.driver._stream import _CLOSED_CONNECTION_MESSAGE
from sqlspec.exceptions import ImproperConfigurationError, MultipleResultsFoundError, NotFoundError
from sqlspec.utils.type_guards import is_statement_filter

from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse, hydrate_one_vectorcall, hydrate_rows_vectorcall
from vertebra.utils.serializers import decode_json, encode_json_bytes, encode_msgpack_bytes

if TYPE_CHECKING:
    from sqlspec import SQLResult
    from sqlspec.builder import QueryBuilder
    from sqlspec.core import StatementConfig, StatementFilter
    from sqlspec.core.statement import Statement
    from sqlspec.typing import StatementParameters

type WireFormat = Literal["json_bytes", "msgpack_bytes"]
type JsonMode = Literal["decode", "raw"]


def projection_config(config: "StatementConfig", *, raw: bool) -> "StatementConfig":
    """Preserve the requested JSON representation through SQLSpec's observed dispatch."""
    options = dict(config.execution_args or {})
    options["vertebra_json"] = "raw" if raw else "decode"
    return config.replace(execution_args=options)


def validate_projection(return_format: WireFormat | None, json_decode_mode: JsonMode) -> None:
    """Reject invalid options before a statement can change data."""
    raw_format: object = return_format
    if raw_format not in (None, "json_bytes", "msgpack_bytes"):
        msg = f"Unsupported return_format: {return_format!r}"
        raise ValueError(msg)
    raw_decode_mode: object = json_decode_mode
    if raw_decode_mode not in ("decode", "raw"):
        msg = f"Unsupported json_decode_mode: {json_decode_mode!r}"
        raise ValueError(msg)


def response_status(kwargs: dict[str, Any]) -> int:
    """Consume the status option only for wire responses."""
    return checked_status(kwargs.pop("response_status", 200))


def checked_status(status: object) -> int:
    if not isinstance(status, int) or not 100 <= status <= 599:
        msg = "HTTP status must be between 100 and 599"
        raise ValueError(msg)
    return status


def wire_response(rows: list[dict[str, Any]], format: WireFormat, status: int) -> RawJsonResponse | RawMsgPackResponse:
    """Serialize rows when the database driver has no native wire encoder."""
    if format == "json_bytes":
        return RawJsonResponse(encode_json_bytes(rows), status=status)
    return RawMsgPackResponse(encode_msgpack_bytes(rows), status=status)


def raw_json_response(result: "SQLResult", status: int) -> RawJsonResponse:
    """Preserve a JSON scalar's original representation after syntax validation."""
    row = single_row(result.raw_data[0] if result.data else [], optional=False)
    if row is None or len(row) != 1:
        msg = "Expected exactly one column for a JSON value"
        raise ValueError(msg)
    value = next(iter(row.values())) if isinstance(row, dict) else row[0]
    if isinstance(value, msgspec.Raw):
        value = memoryview(value)
    if isinstance(value, (str, bytes, bytearray, memoryview)):
        decode_json(value, type=msgspec.Raw)
        return RawJsonResponse(value, status=status)
    return RawJsonResponse(encode_json_bytes(value), status=status)


def _raw_cell(value: Any) -> Any:
    if isinstance(value, str) and value.lstrip().startswith(("{", "[")):
        try:
            return decode_json(value, type=msgspec.Raw)
        except msgspec.DecodeError:
            return value
    return value


def raw_result(result: "SQLResult") -> "SQLResult":
    """Recognize JSON objects and arrays on drivers lacking JSON column metadata."""
    if not result.data:
        return result
    rows, _ = result.raw_data
    for index, row in enumerate(rows):
        if isinstance(row, tuple):
            rows[index] = tuple(_raw_cell(value) for value in row)
        elif isinstance(row, dict):
            rows[index] = {name: _raw_cell(value) for name, value in row.items()}
    return result


def single_row[T](rows: list[T], *, optional: bool) -> T | None:
    """Enforce SQLSpec single-row cardinality before constructing fallback models."""
    if len(rows) > 1:
        msg = f"Expected at most one row, got {len(rows)}"
        raise MultipleResultsFoundError(msg)
    if rows:
        return rows[0]
    if optional:
        return None
    msg = "No rows found"
    raise NotFoundError(msg)


def hydrate_result[T](result: "SQLResult", schema_type: type[T], *, one: bool, optional: bool) -> list[T] | T | None:
    """Hydrate positional rows without materializing dictionaries."""
    rows, names = result.raw_data if result.data else ([], [])
    columns = names if rows and isinstance(rows[0], tuple) else None
    if not one:
        return hydrate_rows_vectorcall(schema_type, rows, columns)
    row = single_row(rows, optional=optional)
    return None if row is None else hydrate_one_vectorcall(schema_type, row, columns)


def _non_struct_kwargs(json_decode_mode: JsonMode, kwargs: dict[str, Any]) -> dict[str, Any]:
    if json_decode_mode != "decode":
        kwargs["json_decode_mode"] = json_decode_mode
    return kwargs


def _resolve_fast_seq_params(parameters: tuple[Any, ...]) -> tuple[Any, ...] | list[Any] | None:
    param_len = len(parameters)
    if param_len == 0:
        return ()
    if param_len == 1:
        first = parameters[0]
        if isinstance(first, (tuple, list)):
            return first
        if isinstance(first, dict) or is_statement_filter(first):
            return None
        return parameters
    for item in parameters:
        if is_statement_filter(item) or isinstance(item, (tuple, list, dict)):
            return None
    return parameters


def _is_fast_struct_type(schema_type: Any) -> bool:
    """Return True for ``msgspec.Struct`` subclasses before falling back to ``is_struct_type``."""
    if isinstance(schema_type, type) and issubclass(schema_type, msgspec.Struct):
        return True
    return is_struct_type(schema_type)


def _driver_has_active_observability(driver: Any) -> bool:
    runtime = driver._observability
    if runtime is None:
        return False
    if runtime.hook_generation != driver._observability_generation:
        driver._has_active_observability = not runtime.is_idle
        driver._observability_generation = runtime.hook_generation
    return bool(driver._has_active_observability)


def lookup_projection_cache_hit(
    driver: Any,
    statement: Any,
    parameters: tuple[Any, ...],
    statement_config: "StatementConfig | None",
    kwargs: dict[str, Any],
    *,
    require_returns_rows: bool,
) -> tuple[str, tuple[Any, ...] | list[Any], Any] | None:
    """Look up a warm ``_stmt_cache`` entry for projection, wire, or Arrow fast paths."""
    if (
        not driver._stmt_cache_enabled
        or type(statement) is not str
        or bool(kwargs)
        or (statement_config is not None and statement_config is not driver.statement_config)
        or driver.statement_config.enable_sqlcommenter
    ):
        return None
    seq_params = _resolve_fast_seq_params(parameters)
    if seq_params is None:
        return None
    cached = driver._stmt_cache.get(statement)
    if (
        cached is None
        or not cached.simple_wire_fast_path
        or (require_returns_rows and not cached.operation_profile.returns_rows)
        or cached.param_count != len(seq_params)
    ):
        return None
    if seq_params:
        passthrough = driver._cache_holder.passthrough_types
        if (len(seq_params) != 1 or type(seq_params[0]) not in passthrough) and parameter_values_need_processing(
            seq_params, driver.statement_config.parameter_config.type_coercion_map, passthrough_types=passthrough
        ):
            return None
    if _driver_has_active_observability(driver):
        return None
    if driver.connection is _CLOSED_CONNECTION:
        raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
    return (cached.compiled_sql, seq_params, cached)


def _prepare_raw_select_hit(
    driver: Any,
    expected_execute: Any,
    statement: Any,
    parameters: tuple[Any, ...],
    statement_config: "StatementConfig | None",
    kwargs: dict[str, Any],
) -> tuple[Callable[..., Any], tuple[Any, ...] | list[Any], Any, Any] | None:
    raw_executor = driver._raw_select_executor
    raw_state = driver._cache_hit_state
    if raw_executor is None or raw_state is None:
        return None
    if (
        not driver._stmt_cache_enabled
        or (statement_config is not None and statement_config is not driver.statement_config)
        or type(statement) is not str
        or bool(kwargs)
        or driver.statement_config.enable_sqlcommenter
    ):
        return None
    if getattr(type(driver), "execute", None) is not expected_execute:
        return None
    seq_params = _resolve_fast_seq_params(parameters)
    if seq_params is None:
        return None
    cached = driver._stmt_cache.get(statement)
    if (
        cached is None
        or not cached.simple_wire_fast_path
        or not cached.operation_profile.returns_rows
        or cached.param_count != len(seq_params)
    ):
        return None
    if seq_params:
        passthrough = driver._cache_holder.passthrough_types
        if (len(seq_params) != 1 or type(seq_params[0]) not in passthrough) and parameter_values_need_processing(
            seq_params, driver.statement_config.parameter_config.type_coercion_map, passthrough_types=passthrough
        ):
            return None
    if _driver_has_active_observability(driver):
        return None
    if driver.connection is _CLOSED_CONNECTION:
        raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
    return (raw_executor, seq_params, cached, raw_state)


class SyncProjection(SyncDriverAdapterBase):
    """Shared SQLSpec projections for native and broker sessions."""

    __slots__ = ()

    @overload
    def execute(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        return_format: None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> "SQLResult": ...
    @overload
    def execute(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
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
        statement_config: "StatementConfig | None" = None,
        return_format: Literal["msgpack_bytes"],
        response_status: int = 200,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> RawMsgPackResponse: ...
    def execute(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        return_format: WireFormat | None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> "SQLResult | RawJsonResponse | RawMsgPackResponse":
        """Execute normally or project the result directly into a response buffer."""
        if return_format is None and json_decode_mode == "decode":
            return super().execute(statement, *parameters, statement_config=statement_config, **kwargs)
        validate_projection(return_format, json_decode_mode)
        return self._execute_projection(
            statement, parameters, statement_config, kwargs, return_format, json_decode_mode
        )

    def select_raw_json_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        response_status: int = 200,
        **kwargs: Any,
    ) -> RawJsonResponse:
        """Return one JSON document verbatim, distinguishing SQL NULL from no rows."""
        checked_status(response_status)
        result = self.execute(statement, *parameters, statement_config=statement_config, **kwargs)
        return raw_json_response(result, response_status)

    @overload
    def select[T](
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: type[T],
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> list[T]: ...
    @overload
    def select(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> list[dict[str, Any]]: ...
    def select(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: type[Any] | None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> list[Any]:
        """Select all matching rows."""
        if schema_type is None or not _is_fast_struct_type(schema_type):
            return super().select(
                statement,
                *parameters,
                schema_type=schema_type,
                statement_config=statement_config,
                **_non_struct_kwargs(json_decode_mode, kwargs),
            )
        return cast(
            "list[Any]",
            self._select_structs(
                statement,
                parameters,
                statement_config,
                kwargs,
                schema_type,
                json_decode_mode,
                one=False,
                optional=False,
            ),
        )

    @overload
    def select_one[T](
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: type[T],
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> T: ...
    @overload
    def select_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> dict[str, Any]: ...
    def select_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: type[Any] | None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> Any:
        """Select exactly one row."""
        if schema_type is None or not _is_fast_struct_type(schema_type):
            return super().select_one(
                statement,
                *parameters,
                schema_type=schema_type,
                statement_config=statement_config,
                **_non_struct_kwargs(json_decode_mode, kwargs),
            )
        return self._select_structs(
            statement, parameters, statement_config, kwargs, schema_type, json_decode_mode, one=True, optional=False
        )

    @overload
    def select_one_or_none[T](
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: type[T],
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> T | None: ...
    @overload
    def select_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> dict[str, Any] | None: ...
    def select_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: type[Any] | None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> Any | None:
        """Select at most one row."""
        if schema_type is None or not _is_fast_struct_type(schema_type):
            return super().select_one_or_none(
                statement,
                *parameters,
                schema_type=schema_type,
                statement_config=statement_config,
                **_non_struct_kwargs(json_decode_mode, kwargs),
            )
        return self._select_structs(
            statement, parameters, statement_config, kwargs, schema_type, json_decode_mode, one=True, optional=True
        )

    def _cache_hit_owner(self) -> type[SyncDriverAdapterBase]:
        """Return the driver class whose ``execute`` identity guards raw-select fast paths."""
        return SyncProjection

    @abstractmethod
    def _execute_projection(
        self,
        statement: "Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        statement_config: "StatementConfig | None",
        kwargs: dict[str, Any],
        return_format: WireFormat | None,
        json_decode_mode: JsonMode,
    ) -> "SQLResult | RawJsonResponse | RawMsgPackResponse": ...

    def _try_raw_select_hit(
        self,
        statement: Any,
        parameters: tuple[Any, ...],
        statement_config: "StatementConfig | None",
        kwargs: dict[str, Any],
    ) -> tuple[list[Any], list[str], Literal["tuple"]] | None:
        prepared = _prepare_raw_select_hit(
            self, self._cache_hit_owner().execute, statement, parameters, statement_config, kwargs
        )
        if prepared is None:
            return None
        raw_executor, seq_params, cached, raw_state = prepared
        if self._auto_begin_on_write:
            self._ensure_transaction_for_operation(cached.operation_type, cached.operation_profile.modifies_rows)
        return cast(
            "tuple[list[Any], list[str], Literal['tuple']] | None",
            raw_executor(self.connection, statement, seq_params, cached, self.statement_config, raw_state),
        )

    @classmethod
    def _resolve_driver_class_flags(cls) -> tuple[bool, bool, bool]:
        """Treat the default projection wrapper as SQLSpec's standard ``execute`` path."""
        _, uses_default_prepare, uses_default_cache_hit = super()._resolve_driver_class_flags()
        return (
            getattr(cls, "execute", None) is SyncProjection.execute,
            uses_default_prepare,
            uses_default_cache_hit,
        )

    @abstractmethod
    def _select_structs(
        self,
        statement: "Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        config: "StatementConfig | None",
        kwargs: dict[str, Any],
        schema_type: type[Any],
        mode: JsonMode,
        *,
        one: bool,
        optional: bool,
    ) -> Any: ...


class AsyncProjection(AsyncDriverAdapterBase):
    """Shared SQLSpec projections for native and broker sessions."""

    __slots__ = ()

    @overload
    async def execute(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        return_format: None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> "SQLResult": ...
    @overload
    async def execute(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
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
        statement_config: "StatementConfig | None" = None,
        return_format: Literal["msgpack_bytes"],
        response_status: int = 200,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> RawMsgPackResponse: ...
    async def execute(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        return_format: WireFormat | None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> "SQLResult | RawJsonResponse | RawMsgPackResponse":
        """Execute normally or project the result directly into a response buffer."""
        if return_format is None and json_decode_mode == "decode":
            return await super().execute(statement, *parameters, statement_config=statement_config, **kwargs)
        validate_projection(return_format, json_decode_mode)
        return await self._execute_projection(
            statement, parameters, statement_config, kwargs, return_format, json_decode_mode
        )

    async def select_raw_json_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        response_status: int = 200,
        **kwargs: Any,
    ) -> RawJsonResponse:
        """Return one JSON document verbatim, distinguishing SQL NULL from no rows."""
        checked_status(response_status)
        result = await self.execute(statement, *parameters, statement_config=statement_config, **kwargs)
        return raw_json_response(result, response_status)

    @overload
    async def select[T](
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: type[T],
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> list[T]: ...
    @overload
    async def select(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> list[dict[str, Any]]: ...
    async def select(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: type[Any] | None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> list[Any]:
        """Select all matching rows."""
        if schema_type is None or not _is_fast_struct_type(schema_type):
            return await super().select(
                statement,
                *parameters,
                schema_type=schema_type,
                statement_config=statement_config,
                **_non_struct_kwargs(json_decode_mode, kwargs),
            )
        return cast(
            "list[Any]",
            await self._select_structs(
                statement,
                parameters,
                statement_config,
                kwargs,
                schema_type,
                json_decode_mode,
                one=False,
                optional=False,
            ),
        )

    @overload
    async def select_one[T](
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: type[T],
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> T: ...
    @overload
    async def select_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> dict[str, Any]: ...
    async def select_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: type[Any] | None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> Any:
        """Select exactly one row."""
        if schema_type is None or not _is_fast_struct_type(schema_type):
            return await super().select_one(
                statement,
                *parameters,
                schema_type=schema_type,
                statement_config=statement_config,
                **_non_struct_kwargs(json_decode_mode, kwargs),
            )
        return await self._select_structs(
            statement, parameters, statement_config, kwargs, schema_type, json_decode_mode, one=True, optional=False
        )

    @overload
    async def select_one_or_none[T](
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: type[T],
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> T | None: ...
    @overload
    async def select_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> dict[str, Any] | None: ...
    async def select_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        schema_type: type[Any] | None = None,
        json_decode_mode: JsonMode = "decode",
        **kwargs: Any,
    ) -> Any | None:
        """Select at most one row."""
        if schema_type is None or not _is_fast_struct_type(schema_type):
            return await super().select_one_or_none(
                statement,
                *parameters,
                schema_type=schema_type,
                statement_config=statement_config,
                **_non_struct_kwargs(json_decode_mode, kwargs),
            )
        return await self._select_structs(
            statement, parameters, statement_config, kwargs, schema_type, json_decode_mode, one=True, optional=True
        )

    def _cache_hit_owner(self) -> type[AsyncDriverAdapterBase]:
        """Return the driver class whose ``execute`` identity guards raw-select fast paths."""
        return AsyncProjection

    @abstractmethod
    async def _execute_projection(
        self,
        statement: "Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        statement_config: "StatementConfig | None",
        kwargs: dict[str, Any],
        return_format: WireFormat | None,
        json_decode_mode: JsonMode,
    ) -> "SQLResult | RawJsonResponse | RawMsgPackResponse": ...

    async def _try_raw_select_hit(
        self,
        statement: Any,
        parameters: tuple[Any, ...],
        statement_config: "StatementConfig | None",
        kwargs: dict[str, Any],
    ) -> tuple[list[Any], list[str], Literal["tuple"]] | None:
        prepared = _prepare_raw_select_hit(
            self, self._cache_hit_owner().execute, statement, parameters, statement_config, kwargs
        )
        if prepared is None:
            return None
        raw_executor, seq_params, cached, raw_state = prepared
        if self._auto_begin_on_write:
            await self._ensure_transaction_for_operation(cached.operation_type, cached.operation_profile.modifies_rows)
        outcome = raw_executor(self.connection, statement, seq_params, cached, self.statement_config, raw_state)
        if isawaitable(outcome):
            return cast("tuple[list[Any], list[str], Literal['tuple']] | None", await outcome)
        return cast("tuple[list[Any], list[str], Literal['tuple']] | None", outcome)

    @classmethod
    def _resolve_driver_class_flags(cls) -> tuple[bool, bool, bool]:
        """Treat the default projection wrapper as SQLSpec's standard ``execute`` path."""
        _, uses_default_prepare, uses_default_cache_hit = super()._resolve_driver_class_flags()
        return (
            getattr(cls, "execute", None) is AsyncProjection.execute,
            uses_default_prepare,
            uses_default_cache_hit,
        )

    @abstractmethod
    async def _select_structs(
        self,
        statement: "Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        config: "StatementConfig | None",
        kwargs: dict[str, Any],
        schema_type: type[Any],
        mode: JsonMode,
        *,
        one: bool,
        optional: bool,
    ) -> Any: ...
