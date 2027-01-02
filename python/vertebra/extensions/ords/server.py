"""Server-side Oracle ORDS REST Data Source QBE parser, pagination, envelopes, and Arrow IPC negotiation."""

import math
import re
import urllib.parse
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal

import msgspec

from vertebra._vertebra import ArrowCursor as NativeArrowCursor
from vertebra._vertebra import Response
from vertebra.db.arrow import ArrowCursor
from vertebra.framework.routing.negotiation import negotiate_media_type
from vertebra.framework.routing.router import Router, get
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.text import quote_dialect_identifier, validate_identifier

if TYPE_CHECKING:
    from vertebra._vertebra import Request

__all__ = (
    "ARROW_STREAM_MEDIA_TYPE",
    "JSON_MEDIA_TYPE",
    "CompiledQBEQuery",
    "ORDSBetweenPredicate",
    "ORDSCollectionConfig",
    "ORDSCollectionHandler",
    "ORDSComparisonPredicate",
    "ORDSDialect",
    "ORDSLink",
    "ORDSLogicalPredicate",
    "ORDSNullPredicate",
    "ORDSOrderSpec",
    "ORDSPagination",
    "ORDSPredicateNode",
    "ORDSQBEQuery",
    "ORDSQueryError",
    "ORDSResponseEnvelope",
    "build_ords_envelope",
    "build_ords_router",
    "parse_ords_pagination",
    "parse_ords_qbe",
)

type ORDSDialect = Literal["oracle", "postgres", "sqlite", "duckdb"]
type ORDSComparisonOp = Literal["$eq", "$ne", "$lt", "$lte", "$gt", "$gte", "$like", "$instr"]
type ORDSLogicalOp = Literal["$and", "$or"]
type ORDSPredicateNode = "ORDSComparisonPredicate | ORDSNullPredicate | ORDSBetweenPredicate | ORDSLogicalPredicate"

JSON_MEDIA_TYPE: Final[str] = "application/json"
ARROW_STREAM_MEDIA_TYPE: Final[str] = "application/vnd.apache.arrow.stream"
_AVAILABLE_MEDIA_TYPES: Final[tuple[str, str]] = (JSON_MEDIA_TYPE, ARROW_STREAM_MEDIA_TYPE)
_SUPPORTED_DIALECTS: Final[frozenset[str]] = frozenset({"oracle", "postgres", "sqlite", "duckdb"})
_COMPARISON_SQL_OPS: Final[dict[str, str]] = {
    "$eq": "=",
    "$ne": "<>",
    "$lt": "<",
    "$lte": "<=",
    "$gt": ">",
    "$gte": ">=",
    "$like": "LIKE",
}
_ORDER_ONLY_OPS: Final[frozenset[str]] = frozenset({"$lt", "$lte", "$gt", "$gte"})
_MAX_SQL_OFFSET: Final[int] = (1 << 63) - 1
_STRICT_INT_RE: Final[re.Pattern[str]] = re.compile(r"^-?[0-9]+$")
_IPV6_HOST_RE: Final[re.Pattern[str]] = re.compile(r"^\[[0-9A-Fa-f:.]+\](?::([0-9]{1,5}))?$")
_REG_HOST_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9._-]+(?::([0-9]{1,5}))?$")


class ORDSQueryError(ValueError):
    """Raised when an ORDS QBE filter, sort specification, or pagination parameter is invalid."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int = 400,
        code: str = "ORDS-00400",
    ) -> None:
        """Initialize an ORDS query validation error with HTTP status and ORDS error code."""
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.code = code


class ORDSOrderSpec(msgspec.Struct, frozen=True, gc=False):
    """Single validated ORDER BY clause column and sort direction."""

    column: str
    direction: Literal["ASC", "DESC"] = "ASC"


class ORDSComparisonPredicate(msgspec.Struct, frozen=True):
    """Leaf comparison predicate (``=``, ``<>``, ``<``, ``<=``, ``>``, ``>=``, ``LIKE``, ``INSTR``)."""

    column: str
    op: ORDSComparisonOp
    value: Any


class ORDSNullPredicate(msgspec.Struct, frozen=True):
    """Leaf ``IS NULL`` / ``IS NOT NULL`` predicate."""

    column: str
    is_null: bool


class ORDSBetweenPredicate(msgspec.Struct, frozen=True):
    """Leaf ``BETWEEN low AND high`` predicate."""

    column: str
    low: Any
    high: Any


class ORDSLogicalPredicate(msgspec.Struct, frozen=True):
    """Boolean ``$and`` / ``$or`` composite predicate node."""

    op: ORDSLogicalOp
    children: tuple[ORDSPredicateNode, ...]


class CompiledQBEQuery(msgspec.Struct, frozen=True):
    """Parameterized SQL fragments and bound parameter container compiled from an ``ORDSQBEQuery``."""

    where_sql: str
    order_by_sql: str
    params: tuple[Any, ...] | dict[str, Any]


class ORDSQBEQuery(msgspec.Struct, frozen=True):
    """Typed AST parsed from an ORDS ``?q={...}`` filter and sort specification."""

    predicates: tuple[ORDSPredicateNode, ...] = ()
    order_by: tuple[ORDSOrderSpec, ...] = ()

    def compile_sql(
        self,
        *,
        dialect: ORDSDialect = "oracle",
        column_map: Mapping[str, str] | None = None,
    ) -> CompiledQBEQuery:
        """Compile this QBE AST into dialect-parameterized ``WHERE`` and ``ORDER BY`` SQL fragments."""
        if dialect not in _SUPPORTED_DIALECTS:
            raise ORDSQueryError(f"Unsupported ORDS SQL dialect: {dialect!r}")
        named_params: dict[str, Any] = {}
        positional_params: list[Any] = []

        def _bind(value: Any) -> str:
            if dialect == "oracle":
                name = f"p{len(named_params)}"
                named_params[name] = value
                return f":{name}"
            positional_params.append(value)
            if dialect in ("postgres", "duckdb"):
                return f"${len(positional_params)}"
            return "?"

        def _col_sql(col: str) -> str:
            mapped = column_map[col] if column_map is not None and col in column_map else col
            validate_identifier(mapped, "column", allow_dots=True)
            return quote_dialect_identifier(mapped, dialect)

        def _compile_node(node: ORDSPredicateNode) -> str:
            if isinstance(node, ORDSNullPredicate):
                col = _col_sql(node.column)
                return f"{col} IS NULL" if node.is_null else f"{col} IS NOT NULL"
            if isinstance(node, ORDSComparisonPredicate):
                col = _col_sql(node.column)
                placeholder = _bind(node.value)
                if node.op == "$instr":
                    if dialect in ("postgres", "duckdb"):
                        return f"STRPOS({col}, {placeholder}) > 0"
                    return f"INSTR({col}, {placeholder}) > 0"
                return f"{col} {_COMPARISON_SQL_OPS[node.op]} {placeholder}"
            if isinstance(node, ORDSBetweenPredicate):
                col = _col_sql(node.column)
                low_p = _bind(node.low)
                high_p = _bind(node.high)
                return f"{col} BETWEEN {low_p} AND {high_p}"
            joiner = " AND " if node.op == "$and" else " OR "
            compiled_children = [_compile_node(child) for child in node.children]
            return f"({joiner.join(compiled_children)})"

        where_parts = [_compile_node(pred) for pred in self.predicates]
        where_sql = " AND ".join(where_parts)
        order_by_sql = ", ".join(f"{_col_sql(spec.column)} {spec.direction}" for spec in self.order_by)
        params: tuple[Any, ...] | dict[str, Any] = named_params if dialect == "oracle" else tuple(positional_params)
        return CompiledQBEQuery(where_sql=where_sql, order_by_sql=order_by_sql, params=params)


class ORDSPagination(msgspec.Struct, frozen=True, gc=False):
    """Parsed ORDS collection pagination and explicit ``orderBy`` sorting directives."""

    limit: int
    offset: int
    order_by: tuple[ORDSOrderSpec, ...] = ()


class ORDSLink(msgspec.Struct, frozen=True, gc=False):
    """Hypermedia link entry inside a canonical ORDS collection JSON envelope."""

    rel: str
    href: str


class ORDSResponseEnvelope(msgspec.Struct, frozen=True):
    """Canonical Oracle ORDS JSON collection response envelope."""

    items: list[dict[str, Any]]
    hasMore: bool
    limit: int
    offset: int
    count: int
    links: list[ORDSLink]


class ORDSCollectionConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration for a server-side ORDS REST Data Source collection endpoint."""

    path: str
    table: str
    allowed_columns: frozenset[str]
    dialect: ORDSDialect = "oracle"
    key_column: str | None = None
    default_limit: int = 25
    max_limit: int = 1000
    max_offset: int = _MAX_SQL_OFFSET
    max_qbe_depth: int = 8
    max_qbe_nodes: int = 64
    public_base_url: str | None = None

    def __post_init__(self) -> None:
        """Validate path, table name, column allowlist, dialect, public_base_url, and query bounds."""
        if not self.path or not self.path.startswith("/"):
            raise ValueError(f"ORDSCollectionConfig.path must start with '/': {self.path!r}")
        validate_identifier(self.table, "table", allow_dots=True)
        if not self.allowed_columns:
            raise ValueError("ORDSCollectionConfig.allowed_columns must not be empty")
        for col in self.allowed_columns:
            validate_identifier(col, "allowed_columns entry", allow_dots=False)
        if self.dialect not in _SUPPORTED_DIALECTS:
            raise ValueError(f"Unsupported ORDS dialect: {self.dialect!r}")
        if self.key_column is not None and self.key_column not in self.allowed_columns:
            raise ValueError(f"key_column {self.key_column!r} must be listed in allowed_columns")
        if self.default_limit < 1 or self.max_limit < 1 or self.default_limit > self.max_limit:
            raise ValueError("default_limit and max_limit must satisfy 1 <= default_limit <= max_limit")
        if isinstance(self.max_offset, bool) or self.max_offset < 0 or self.max_offset > _MAX_SQL_OFFSET:
            raise ValueError(f"max_offset must satisfy 0 <= max_offset <= {_MAX_SQL_OFFSET}")
        if self.max_qbe_depth < 1 or self.max_qbe_nodes < 1:
            raise ValueError("max_qbe_depth and max_qbe_nodes must be >= 1")
        if self.public_base_url is not None:
            _validate_public_base_url(self.public_base_url)


def parse_ords_qbe(
    raw_q: str | Mapping[str, Any],
    *,
    allowed_columns: frozenset[str] | Mapping[str, str],
    max_depth: int = 8,
    max_nodes: int = 64,
) -> ORDSQBEQuery:
    """Parse an ORDS QBE ``?q={...}`` JSON payload into a validated ``ORDSQBEQuery`` AST."""
    if max_depth < 1 or max_nodes < 1:
        raise ORDSQueryError("QBE max_depth and max_nodes must be >= 1")
    raw_obj: Any = raw_q
    if isinstance(raw_obj, str):
        stripped = raw_obj.strip()
        if not stripped:
            return ORDSQBEQuery()
        try:
            decoded = decode_json(stripped)
        except (msgspec.DecodeError, ValueError) as exc:
            raise ORDSQueryError(f"Malformed ORDS QBE JSON: {exc}") from exc
        if not isinstance(decoded, Mapping):
            raise ORDSQueryError("ORDS QBE payload must be a JSON object")
        payload: Mapping[str, Any] = decoded
    elif isinstance(raw_obj, Mapping):
        payload = raw_obj
    else:
        raise ORDSQueryError("ORDS QBE payload must be a JSON string or mapping")

    state = _QBEParseState(allowed_columns=allowed_columns, max_depth=max_depth, max_nodes=max_nodes)
    predicates, order_by = state.parse_object(payload, depth=0, allow_orderby=True)
    return ORDSQBEQuery(predicates=tuple(predicates), order_by=tuple(order_by))


def parse_ords_pagination(
    query_params: Mapping[str, str],
    *,
    allowed_columns: frozenset[str] | Mapping[str, str],
    default_limit: int = 25,
    max_limit: int = 1000,
    max_offset: int = _MAX_SQL_OFFSET,
) -> ORDSPagination:
    """Parse ``limit``, ``offset``, and ``orderBy`` query parameters with strict allowlist enforcement."""
    if default_limit < 1 or max_limit < 1 or default_limit > max_limit:
        raise ORDSQueryError("Invalid server pagination bounds")
    if isinstance(max_offset, bool) or max_offset < 0 or max_offset > _MAX_SQL_OFFSET:
        raise ORDSQueryError("Invalid server offset bound")

    raw_limit = query_params.get("limit")
    if raw_limit is None or raw_limit == "":
        limit = default_limit
    else:
        limit = _parse_strict_int(raw_limit, "limit")
        if limit <= 0 or limit > max_limit:
            raise ORDSQueryError(f"ORDS limit must be between 1 and {max_limit}, got {limit}")

    raw_offset = query_params.get("offset")
    if raw_offset is None or raw_offset == "":
        offset = 0
    else:
        offset = _parse_strict_int(raw_offset, "offset")
        if offset < 0 or offset > max_offset:
            raise ORDSQueryError(f"ORDS offset must be between 0 and {max_offset}, got {offset}")

    order_specs: list[ORDSOrderSpec] = []
    seen_order_cols: set[str] = set()
    raw_order_by = query_params.get("orderBy")
    if raw_order_by is not None:
        trimmed = raw_order_by.strip()
        if not trimmed:
            raise ORDSQueryError("ORDS orderBy parameter must not be blank")
        segments = trimmed.split(",")
        if len(segments) > len(allowed_columns):
            raise ORDSQueryError(f"ORDS orderBy exceeds maximum of {len(allowed_columns)} columns")
        for raw_segment in segments:
            segment = raw_segment.strip()
            if not segment:
                raise ORDSQueryError(f"Empty column entry in ORDS orderBy: {raw_order_by!r}")
            parts = segment.split(":")
            if len(parts) > 2:
                raise ORDSQueryError(f"Invalid ORDS orderBy entry: {segment!r}")
            col = _resolve_allowed_column(parts[0].strip(), allowed_columns)
            if col in seen_order_cols:
                raise ORDSQueryError(f"Duplicate column {col!r} in ORDS orderBy")
            seen_order_cols.add(col)
            direction: Literal["ASC", "DESC"] = "ASC"
            if len(parts) == 2:
                raw_dir = parts[1].strip().upper()
                if raw_dir == "ASC":
                    direction = "ASC"
                elif raw_dir == "DESC":
                    direction = "DESC"
                else:
                    raise ORDSQueryError(f"Invalid ORDS orderBy direction: {parts[1]!r}")
            order_specs.append(ORDSOrderSpec(column=col, direction=direction))

    return ORDSPagination(limit=limit, offset=offset, order_by=tuple(order_specs))


def build_ords_envelope(
    items: Sequence[Mapping[str, Any]],
    *,
    limit: int,
    offset: int,
    has_more: bool,
    base_url: str,
    query_params: Mapping[str, str] | None = None,
) -> ORDSResponseEnvelope:
    """Build a canonical ORDS JSON collection envelope with ``self``, ``first``, ``prev``, and ``next`` links."""
    preserved = {k: v for k, v in (query_params or {}).items() if k not in ("limit", "offset")}

    def _href(target_offset: int) -> str:
        params = {**preserved, "offset": str(target_offset), "limit": str(limit)}
        return f"{base_url}?{urllib.parse.urlencode(params)}"

    links: list[ORDSLink] = [
        ORDSLink(rel="self", href=_href(offset)),
        ORDSLink(rel="first", href=_href(0)),
    ]
    if offset > 0:
        links.append(ORDSLink(rel="prev", href=_href(max(0, offset - limit))))
    if has_more:
        links.append(ORDSLink(rel="next", href=_href(offset + limit)))

    materialized = [dict(row) for row in items]
    return ORDSResponseEnvelope(
        items=materialized,
        hasMore=bool(has_more),
        limit=limit,
        offset=offset,
        count=len(materialized),
        links=links,
    )


class ORDSCollectionHandler:
    """Executes ORDS collection requests with QBE filtering, pagination, and JSON/Arrow IPC negotiation."""

    __slots__ = ("_column_list_sql", "_config", "_executor", "_ordered_columns", "_table_sql")

    def __init__(
        self,
        config: ORDSCollectionConfig,
        *,
        executor: Callable[[str, tuple[Any, ...] | dict[str, Any]], Awaitable[Any]],
    ) -> None:
        """Initialize the collection handler with table/column allowlists and an async SQL executor."""
        self._config = config
        self._executor = executor
        self._ordered_columns = tuple(sorted(config.allowed_columns))
        self._column_list_sql = ", ".join(
            quote_dialect_identifier(col, config.dialect) for col in self._ordered_columns
        )
        self._table_sql = quote_dialect_identifier(config.table, config.dialect)

    @property
    def config(self) -> ORDSCollectionConfig:
        """Immutable ``ORDSCollectionConfig`` bound to this handler."""
        return self._config

    async def __call__(self, request: "Request") -> Response:
        """Handle an inbound Vertebra ``Request`` and return a JSON or Arrow IPC ``Response``."""
        query_params = _parse_query_string(request.query)
        accept = request.headers.get("accept")
        if self._config.public_base_url is not None:
            base_url = f"{self._config.public_base_url.rstrip('/')}{request.path}"
        elif request.host and _is_valid_http_host(request.host):
            scheme = request.scheme if request.scheme in ("http", "https") else "http"
            base_url = f"{scheme}://{request.host}{request.path}"
        else:
            base_url = request.path
        return await self.handle(query_params=query_params, accept=accept, base_url=base_url)

    async def handle(
        self,
        *,
        query_params: Mapping[str, str] | None = None,
        accept: str | None = None,
        base_url: str | None = None,
    ) -> Response:
        """Process ORDS query parameters and ``Accept`` header negotiation into an HTTP ``Response``."""
        media_type = self._negotiate_accept(accept)
        if media_type is None:
            return Response(
                406,
                body=encode_json_bytes(
                    {
                        "code": "ORDS-00406",
                        "message": "Not Acceptable: supported media types are application/json and application/vnd.apache.arrow.stream",
                        "status": 406,
                    }
                ),
                headers={"content-type": JSON_MEDIA_TYPE},
            )

        params_map = dict(query_params or {})
        try:
            pagination = parse_ords_pagination(
                params_map,
                allowed_columns=self._config.allowed_columns,
                default_limit=self._config.default_limit,
                max_limit=self._config.max_limit,
                max_offset=self._config.max_offset,
            )
            raw_q = params_map.get("q")
            qbe = (
                parse_ords_qbe(
                    raw_q,
                    allowed_columns=self._config.allowed_columns,
                    max_depth=self._config.max_qbe_depth,
                    max_nodes=self._config.max_qbe_nodes,
                )
                if raw_q is not None
                else ORDSQBEQuery()
            )
        except ORDSQueryError as exc:
            return Response(
                exc.status_code,
                body=encode_json_bytes(
                    {
                        "code": exc.code,
                        "message": exc.message,
                        "status": exc.status_code,
                    }
                ),
                headers={"content-type": JSON_MEDIA_TYPE},
            )

        effective_order_by = pagination.order_by or qbe.order_by
        effective_qbe = ORDSQBEQuery(predicates=qbe.predicates, order_by=effective_order_by)
        compiled = effective_qbe.compile_sql(dialect=self._config.dialect)
        sql, exec_params = self._build_select_sql(compiled, limit=pagination.limit, offset=pagination.offset)

        raw_result = await self._executor(sql, exec_params)
        if media_type == ARROW_STREAM_MEDIA_TYPE:
            return self._build_arrow_response(raw_result, limit=pagination.limit, offset=pagination.offset)

        rows, has_more = self._extract_rows(raw_result, limit=pagination.limit)
        envelope = build_ords_envelope(
            rows,
            limit=pagination.limit,
            offset=pagination.offset,
            has_more=has_more,
            base_url=base_url or self._config.path,
            query_params=params_map,
        )
        return Response(
            200,
            body=encode_json_bytes(envelope),
            headers={"content-type": JSON_MEDIA_TYPE},
        )

    def _build_select_sql(
        self,
        compiled: CompiledQBEQuery,
        *,
        limit: int,
        offset: int,
    ) -> tuple[str, tuple[Any, ...] | dict[str, Any]]:
        parts = [f"SELECT {self._column_list_sql} FROM {self._table_sql}"]
        if compiled.where_sql:
            parts.append(f"WHERE {compiled.where_sql}")
        if compiled.order_by_sql:
            parts.append(f"ORDER BY {compiled.order_by_sql}")

        fetch_limit = limit + 1
        if self._config.dialect == "oracle":
            named = dict(compiled.params) if isinstance(compiled.params, dict) else {}
            named["ords_offset"] = offset
            named["ords_limit"] = fetch_limit
            parts.append("OFFSET :ords_offset ROWS FETCH NEXT :ords_limit ROWS ONLY")
            return " ".join(parts), named

        positional = list(compiled.params) if isinstance(compiled.params, tuple) else []
        if self._config.dialect in ("postgres", "duckdb"):
            limit_idx = len(positional) + 1
            offset_idx = len(positional) + 2
            positional.extend((fetch_limit, offset))
            parts.append(f"LIMIT ${limit_idx} OFFSET ${offset_idx}")
        else:
            positional.extend((fetch_limit, offset))
            parts.append("LIMIT ? OFFSET ?")
        return " ".join(parts), tuple(positional)

    @staticmethod
    def _negotiate_accept(accept: str | None) -> str | None:
        if accept is None or not accept.strip():
            return JSON_MEDIA_TYPE
        return negotiate_media_type(accept, _AVAILABLE_MEDIA_TYPES, default=None)

    def _extract_rows(self, raw_result: Any, *, limit: int) -> tuple[list[dict[str, Any]], bool]:
        if isinstance(raw_result, (ArrowCursor, NativeArrowCursor)) or _is_pyarrow_table(raw_result):
            all_rows = raw_result.to_pylist()
        else:
            all_rows = [dict(row) for row in raw_result]
        has_more = len(all_rows) > limit
        return all_rows[:limit], has_more

    def _build_arrow_response(self, raw_result: Any, *, limit: int, offset: int) -> Response:
        pa = ensure_module("pyarrow", install_package="pyarrow")
        if isinstance(raw_result, (ArrowCursor, NativeArrowCursor)):
            table = raw_result.to_pyarrow()
        elif _is_pyarrow_table(raw_result):
            table = raw_result
        else:
            rows = [dict(row) for row in raw_result]
            if rows:
                table = pa.Table.from_pylist(rows)
            else:
                schema = pa.schema([pa.field(col, pa.string()) for col in self._ordered_columns])
                table = pa.Table.from_pylist([], schema=schema)

        has_more = table.num_rows > limit
        sliced = table.slice(0, limit)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, sliced.schema) as writer:
            if sliced.num_rows > 0:
                writer.write_table(sliced)
        ipc_bytes = sink.getvalue().to_pybytes()
        return Response(
            200,
            body=ipc_bytes,
            headers={
                "content-type": ARROW_STREAM_MEDIA_TYPE,
                "x-ords-has-more": "true" if has_more else "false",
                "x-ords-limit": str(limit),
                "x-ords-offset": str(offset),
                "x-ords-count": str(sliced.num_rows),
            },
        )


def build_ords_router(
    config: ORDSCollectionConfig,
    *,
    executor: Callable[[str, tuple[Any, ...] | dict[str, Any]], Awaitable[Any]],
) -> Router:
    """Build a Vertebra ``Router`` exposing an ORDS REST Data Source collection endpoint."""
    handler = ORDSCollectionHandler(config, executor=executor)

    @get(config.path)
    async def _ords_collection_route(request: "Request") -> Response:
        return await handler(request)

    return Router(route_handlers=[_ords_collection_route])


class _QBEParseState:
    """Bounded recursive-descent parser for ORDS QBE JSON filter trees."""

    __slots__ = ("allowed_columns", "max_depth", "max_nodes", "node_count")

    def __init__(
        self,
        *,
        allowed_columns: frozenset[str] | Mapping[str, str],
        max_depth: int,
        max_nodes: int,
    ) -> None:
        self.allowed_columns = allowed_columns
        self.max_depth = max_depth
        self.max_nodes = max_nodes
        self.node_count = 0

    def parse_object(
        self,
        mapping: Mapping[str, Any],
        *,
        depth: int,
        allow_orderby: bool,
    ) -> tuple[list[ORDSPredicateNode], list[ORDSOrderSpec]]:
        if depth > self.max_depth:
            raise ORDSQueryError(f"ORDS QBE nesting depth exceeds maximum of {self.max_depth}")
        predicates: list[ORDSPredicateNode] = []
        order_by: list[ORDSOrderSpec] = []

        for raw_key, raw_val in mapping.items():
            key_obj: Any = raw_key
            if not isinstance(key_obj, str) or not key_obj:
                raise ORDSQueryError("ORDS QBE keys must be non-empty strings")
            if key_obj == "$orderby":
                if not allow_orderby:
                    raise ORDSQueryError("ORDS $orderby is only permitted at the top level of ?q=")
                order_by.extend(self._parse_orderby(raw_val))
                continue
            if key_obj == "$and":
                predicates.append(self._parse_logical("$and", raw_val, depth=depth))
                continue
            if key_obj == "$or":
                predicates.append(self._parse_logical("$or", raw_val, depth=depth))
                continue
            if key_obj.startswith("$"):
                raise ORDSQueryError(f"Unsupported ORDS QBE operator: {key_obj!r}")
            col = _resolve_allowed_column(key_obj, self.allowed_columns)
            predicates.extend(self._parse_column_predicate(col, raw_val))

        return predicates, order_by

    def _bump_nodes(self) -> None:
        self.node_count += 1
        if self.node_count > self.max_nodes:
            raise ORDSQueryError(f"ORDS QBE predicate count exceeds maximum of {self.max_nodes}")

    def _parse_logical(
        self,
        op: Literal["$and", "$or"],
        raw_children: Any,
        *,
        depth: int,
    ) -> ORDSLogicalPredicate:
        if not isinstance(raw_children, list) or not raw_children:
            raise ORDSQueryError(f"ORDS QBE operator {op} requires a non-empty list of filter objects")
        next_depth = depth + 1
        if next_depth > self.max_depth:
            raise ORDSQueryError(f"ORDS QBE nesting depth exceeds maximum of {self.max_depth}")
        self._bump_nodes()
        children: list[ORDSPredicateNode] = []
        for entry in raw_children:
            if not isinstance(entry, Mapping) or not entry:
                raise ORDSQueryError(f"ORDS QBE {op} entries must be non-empty JSON objects")
            sub_preds, _ = self.parse_object(entry, depth=next_depth, allow_orderby=False)
            if len(sub_preds) == 1:
                children.append(sub_preds[0])
            elif len(sub_preds) > 1:
                self._bump_nodes()
                children.append(ORDSLogicalPredicate(op="$and", children=tuple(sub_preds)))
        return ORDSLogicalPredicate(op=op, children=tuple(children))

    def _parse_orderby(self, raw_orderby: Any) -> list[ORDSOrderSpec]:
        if not isinstance(raw_orderby, Mapping) or not raw_orderby:
            raise ORDSQueryError("ORDS $orderby must be a non-empty JSON object")
        if len(raw_orderby) > len(self.allowed_columns):
            raise ORDSQueryError(f"ORDS $orderby exceeds maximum of {len(self.allowed_columns)} columns")
        specs: list[ORDSOrderSpec] = []
        seen_cols: set[str] = set()
        for raw_col, raw_dir in raw_orderby.items():
            if not isinstance(raw_col, str):
                raise ORDSQueryError("ORDS $orderby column names must be strings")
            col = _resolve_allowed_column(raw_col, self.allowed_columns)
            if col in seen_cols:
                raise ORDSQueryError(f"Duplicate column {col!r} in ORDS $orderby")
            seen_cols.add(col)
            direction = _parse_orderby_direction(raw_dir)
            specs.append(ORDSOrderSpec(column=col, direction=direction))
        return specs

    def _parse_column_predicate(self, column: str, raw_val: Any) -> list[ORDSPredicateNode]:
        if raw_val is None:
            self._bump_nodes()
            return [ORDSNullPredicate(column=column, is_null=True)]
        if _is_scalar(raw_val):
            self._bump_nodes()
            return [ORDSComparisonPredicate(column=column, op="$eq", value=raw_val)]
        if isinstance(raw_val, Mapping):
            if not raw_val:
                raise ORDSQueryError(f"ORDS QBE operator object for column {column!r} must not be empty")
            nodes: list[ORDSPredicateNode] = []
            for op_key, operand in raw_val.items():
                if not isinstance(op_key, str) or not op_key.startswith("$"):
                    raise ORDSQueryError(f"Unrecognized non-operator mapping key {op_key!r} for column {column!r}")
                nodes.append(self._parse_operator(column, op_key, operand))
            return nodes
        raise ORDSQueryError(f"Non-scalar operand is not permitted for column {column!r}")

    def _parse_operator(self, column: str, op_key: str, operand: Any) -> ORDSPredicateNode:
        self._bump_nodes()
        if op_key == "$null":
            if not isinstance(operand, bool):
                raise ORDSQueryError(f"ORDS QBE $null for column {column!r} requires a boolean")
            return ORDSNullPredicate(column=column, is_null=operand)
        if op_key in {"$eq", "$ne"}:
            eq_op: Literal["$eq", "$ne"] = "$eq" if op_key == "$eq" else "$ne"
            if operand is None:
                return ORDSNullPredicate(column=column, is_null=(eq_op == "$eq"))
            if not _is_scalar(operand):
                raise ORDSQueryError(f"ORDS QBE {eq_op} for column {column!r} requires a scalar operand")
            return ORDSComparisonPredicate(column=column, op=eq_op, value=operand)
        if op_key in _ORDER_ONLY_OPS:
            if not _is_ordered_scalar(operand):
                raise ORDSQueryError(
                    f"ORDS QBE {op_key} for column {column!r} requires a non-boolean ordered scalar operand"
                )
            order_op = _coerce_comparison_op(op_key)
            return ORDSComparisonPredicate(column=column, op=order_op, value=operand)
        if op_key in {"$like", "$instr"}:
            str_op: Literal["$like", "$instr"] = "$like" if op_key == "$like" else "$instr"
            if not isinstance(operand, str):
                raise ORDSQueryError(f"ORDS QBE {str_op} for column {column!r} requires a string operand")
            return ORDSComparisonPredicate(column=column, op=str_op, value=operand)
        if op_key == "$between":
            if not isinstance(operand, list) or len(operand) != 2:
                raise ORDSQueryError(f"ORDS QBE $between for column {column!r} requires a 2-element list")
            low, high = operand
            if not _is_ordered_scalar(low) or not _is_ordered_scalar(high):
                raise ORDSQueryError(
                    f"ORDS QBE $between bounds for column {column!r} must be non-boolean ordered scalars"
                )
            return ORDSBetweenPredicate(column=column, low=low, high=high)
        raise ORDSQueryError(f"Unsupported ORDS QBE operator: {op_key!r}")


def _coerce_comparison_op(op_key: str) -> ORDSComparisonOp:
    if op_key == "$lt":
        return "$lt"
    if op_key == "$lte":
        return "$lte"
    if op_key == "$gt":
        return "$gt"
    if op_key == "$gte":
        return "$gte"
    raise ORDSQueryError(f"Unsupported ORDS QBE operator: {op_key!r}")


def _is_scalar(value: Any) -> bool:
    if isinstance(value, bool):
        return True
    if isinstance(value, int):
        return True
    if isinstance(value, float):
        return math.isfinite(value)
    return isinstance(value, str)


def _is_ordered_scalar(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return True
    if isinstance(value, float):
        return math.isfinite(value)
    return isinstance(value, str)


def _is_valid_http_host(host: str) -> bool:
    if not host or any(ord(ch) < 0x21 or ord(ch) == 0x7F or ch in "/?#@\\" for ch in host):
        return False
    match = _IPV6_HOST_RE.match(host) or _REG_HOST_RE.match(host)
    if match is None:
        return False
    port_str = match.group(1)
    if port_str is not None:
        port = int(port_str)
        if port < 1 or port > 65535:
            return False
    return True


def _validate_public_base_url(url: str) -> None:
    if not url or any(ord(ch) < 0x21 or ord(ch) == 0x7F for ch in url):
        raise ValueError(f"Invalid public_base_url: {url!r}")
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc or not _is_valid_http_host(parsed.netloc):
        raise ValueError(f"public_base_url must be a valid http(s) origin: {url!r}")
    if parsed.query or parsed.fragment or parsed.path not in ("", "/"):
        raise ValueError(f"public_base_url must not contain path, query, or fragment: {url!r}")


def _resolve_allowed_column(column: str, allowed_columns: frozenset[str] | Mapping[str, str]) -> str:
    if not column or column not in allowed_columns:
        raise ORDSQueryError(f"Column {column!r} is not permitted in ORDS query")
    if isinstance(allowed_columns, Mapping):
        return allowed_columns[column]
    return column


def _parse_orderby_direction(raw_dir: Any) -> Literal["ASC", "DESC"]:
    if isinstance(raw_dir, bool):
        raise ORDSQueryError(f"Invalid ORDS $orderby direction: {raw_dir!r}")
    if isinstance(raw_dir, int):
        if raw_dir == 1:
            return "ASC"
        if raw_dir == -1:
            return "DESC"
        raise ORDSQueryError(f"Invalid ORDS $orderby numeric direction: {raw_dir!r}")
    if isinstance(raw_dir, str):
        upper = raw_dir.strip().upper()
        if upper == "ASC":
            return "ASC"
        if upper == "DESC":
            return "DESC"
    raise ORDSQueryError(f"Invalid ORDS $orderby direction: {raw_dir!r}")


def _parse_strict_int(raw: str, label: str) -> int:
    stripped = raw.strip()
    if not stripped or not _STRICT_INT_RE.match(stripped):
        raise ORDSQueryError(f"ORDS {label} must be an integer, got {raw!r}")
    return int(stripped)


def _parse_query_string(raw_query: str | None) -> dict[str, str]:
    if not raw_query:
        return {}
    return dict(urllib.parse.parse_qsl(raw_query, keep_blank_values=True))


def _is_pyarrow_table(obj: Any) -> bool:
    pa = import_optional("pyarrow")
    return pa is not None and isinstance(obj, pa.Table)
