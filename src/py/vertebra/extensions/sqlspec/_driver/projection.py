"""Project SQLSpec results for drivers without a native wire encoder."""

from abc import abstractmethod
from typing import TYPE_CHECKING, Any, Literal, cast, overload

import msgspec
from msgspec.inspect import is_struct_type
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
from sqlspec.exceptions import MultipleResultsFoundError, NotFoundError

from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse, hydrate_one_vectorcall, hydrate_rows_vectorcall
from vertebra.utils.serializers import decode_json, encode_json_bytes, encode_msgpack_bytes

if TYPE_CHECKING:
    from sqlspec import SQLResult
    from sqlspec.builder._base import QueryBuilder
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
    if return_format not in (None, "json_bytes", "msgpack_bytes"):
        msg = f"Unsupported return_format: {return_format!r}"
        raise ValueError(msg)
    if json_decode_mode not in ("decode", "raw"):
        msg = f"Unsupported json_decode_mode: {json_decode_mode!r}"
        raise ValueError(msg)


def response_status(kwargs: dict[str, Any]) -> int:
    """Consume the status option only for wire responses."""
    return _checked_status(kwargs.pop("response_status", 200))


def _checked_status(status: object) -> int:
    if not isinstance(status, int) or not 100 <= status <= 599:
        msg = "HTTP status must be between 100 and 599"
        raise ValueError(msg)
    return status


def wire_response(rows: list[dict[str, Any]], format: WireFormat, status: int) -> RawJsonResponse | RawMsgPackResponse:
    """Serialize rows when the database driver has no native wire encoder."""
    if format == "json_bytes":
        return RawJsonResponse(encode_json_bytes(rows), status=status)
    return RawMsgPackResponse(encode_msgpack_bytes(rows), status=status)


def _raw_json_response(result: "SQLResult", status: int) -> RawJsonResponse:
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
        _checked_status(response_status)
        result = self.execute(statement, *parameters, statement_config=statement_config, **kwargs)
        return _raw_json_response(result, response_status)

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
        if schema_type is None or not is_struct_type(schema_type):
            if json_decode_mode != "decode":
                kwargs["json_decode_mode"] = json_decode_mode
            return super().select(
                statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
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
        if schema_type is None or not is_struct_type(schema_type):
            if json_decode_mode != "decode":
                kwargs["json_decode_mode"] = json_decode_mode
            return super().select_one(
                statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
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
        if schema_type is None or not is_struct_type(schema_type):
            if json_decode_mode != "decode":
                kwargs["json_decode_mode"] = json_decode_mode
            return super().select_one_or_none(
                statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
            )
        return self._select_structs(
            statement, parameters, statement_config, kwargs, schema_type, json_decode_mode, one=True, optional=True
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
        _checked_status(response_status)
        result = await self.execute(statement, *parameters, statement_config=statement_config, **kwargs)
        return _raw_json_response(result, response_status)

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
        if schema_type is None or not is_struct_type(schema_type):
            if json_decode_mode != "decode":
                kwargs["json_decode_mode"] = json_decode_mode
            return await super().select(
                statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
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
        if schema_type is None or not is_struct_type(schema_type):
            if json_decode_mode != "decode":
                kwargs["json_decode_mode"] = json_decode_mode
            return await super().select_one(
                statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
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
        if schema_type is None or not is_struct_type(schema_type):
            if json_decode_mode != "decode":
                kwargs["json_decode_mode"] = json_decode_mode
            return await super().select_one_or_none(
                statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
            )
        return await self._select_structs(
            statement, parameters, statement_config, kwargs, schema_type, json_decode_mode, one=True, optional=True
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
