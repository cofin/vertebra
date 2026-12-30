"""SQLAlchemy 2.1 custom vector, spatial, and JSON types with Comparator expressions."""

import array
import inspect
import struct
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Literal

import msgspec
from sqlalchemy import Float, cast, literal
from sqlalchemy.dialects import mssql, oracle, postgresql, sqlite
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql.expression import ColumnElement
from sqlalchemy.sql.operators import OperatorClass
from sqlalchemy.sql.visitors import InternalTraversal
from sqlalchemy.types import JSON, TypeDecorator, UserDefinedType

from vertebra import _vertebra
from vertebra.utils._weak_cache import WeakIdentityCache
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from sqlalchemy.engine.interfaces import Dialect
    from sqlalchemy.sql.compiler import SQLCompiler
    from sqlalchemy.sql.type_api import TypeEngine

__all__ = (
    "BigQueryGeography",
    "HalfVector",
    "OracleVector",
    "PgVector",
    "SpannerVector",
    "SparseVector",
    "StructuredJSON",
    "Vector",
    "VectorDistanceMetric",
    "VectorStorageFormat",
)

type VectorStorageFormat = Literal["float32", "float64", "int8", "binary"]
type VectorDistanceMetric = Literal["cosine", "l2", "inner_product"]


class _VectorComparator(UserDefinedType.Comparator[Any]):
    """Dialect-aware vector distance operators for similarity search."""

    def cosine_distance(self, other: Sequence[float] | ColumnElement[Any]) -> "_VectorDistance":
        """Build a cosine distance SQL expression."""
        return self._distance(other, "cosine")

    def l2_distance(self, other: Sequence[float] | ColumnElement[Any]) -> "_VectorDistance":
        """Build an L2 Euclidean distance SQL expression."""
        return self._distance(other, "l2")

    def l1_distance(self, other: Sequence[float] | ColumnElement[Any]) -> "_VectorDistance":
        """Build an L1 Manhattan distance SQL expression."""
        return self._distance(other, "l1")

    def inner_product(self, other: Sequence[float] | ColumnElement[Any]) -> "_VectorDistance":
        """Build an inner-product distance SQL expression."""
        return self._distance(other, "inner_product")

    def max_inner_product(self, other: Sequence[float] | ColumnElement[Any]) -> "_VectorDistance":
        """Build a maximum inner-product SQL expression."""
        return self._distance(other, "inner_product")

    def approx_cosine_distance(
        self,
        other: Sequence[float] | ColumnElement[Any],
        *,
        num_leaves_to_search: int | None = None,
    ) -> "_VectorDistance":
        """Build an approximate cosine distance SQL expression."""
        options_json = (
            encode_json({"num_leaves_to_search": int(num_leaves_to_search)}) if num_leaves_to_search is not None else ""
        )
        return self._distance(
            other,
            "cosine",
            approximate=True,
            options_json=options_json,
        )

    def _distance(
        self,
        other: Sequence[float] | ColumnElement[Any],
        metric: str,
        *,
        approximate: bool = False,
        options_json: str = "",
    ) -> "_VectorDistance":
        operand: ColumnElement[Any] = (
            other if isinstance(other, ColumnElement) else literal([float(v) for v in other], type_=self.type)
        )
        return _VectorDistance(
            self.expr,
            operand,
            metric,
            approximate=approximate,
            options_json=options_json,
        )


_SLOTTED_VECTOR_ATTRS: tuple[str, ...] = ("dimensions", "column_name", "precision", "binary_format")
_ADAPT_ATTRS_CACHE: WeakIdentityCache[str, tuple[str, ...]] = WeakIdentityCache()


def _accepted_vector_adapt_attrs(cls: type[Any]) -> tuple[str, ...]:
    """Return and cache the subset of ``_SLOTTED_VECTOR_ATTRS`` accepted by ``cls.__init__``."""
    cached = _ADAPT_ATTRS_CACHE.get(cls, "")
    if cached is not None:
        return cached
    init_fn = getattr(cls, "__init__", object.__init__)
    if init_fn is object.__init__:
        accepted: tuple[str, ...] = ()
    else:
        params = inspect.signature(init_fn).parameters
        accepts_varkw = any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values())
        accepted = (
            _SLOTTED_VECTOR_ATTRS if accepts_varkw else tuple(attr for attr in _SLOTTED_VECTOR_ATTRS if attr in params)
        )
    _ADAPT_ATTRS_CACHE.set(cls, "", accepted)
    return accepted


class _SlottedVectorType(UserDefinedType[Any]):
    """Shared slotted vector base preserving attributes across SQLAlchemy ``adapt()`` calls."""

    cache_ok: bool | None = True
    operator_classes = OperatorClass.ANY
    Comparator = _VectorComparator
    comparator_factory = _VectorComparator
    __slots__ = ("column_name", "dimensions")

    dimensions: int | None
    column_name: str

    def __init__(
        self,
        dimensions: int | None = None,
        *,
        dim: int | None = None,
        column_name: str = "embedding",
    ) -> None:
        """Initialize slotted vector metadata with optional dimensions and column name."""
        self.dimensions = dim if dim is not None else dimensions
        self.column_name = column_name

    @property
    def dim(self) -> int | None:
        """Return dimensions."""
        return self.dimensions

    def adapt(self, cls: type[Any], **kw: Any) -> Any:
        """Instantiate ``cls`` with slotted vector attributes merged with ``kw``."""
        adapted_kw: dict[str, Any] = {}
        for attr in _accepted_vector_adapt_attrs(cls):
            if attr in kw or not hasattr(self, attr):
                continue
            if attr == "dimensions" and "dim" in kw:
                continue
            if attr == "precision" and "storage_format" in kw:
                continue
            adapted_kw[attr] = getattr(self, attr)
        adapted_kw.update(kw)
        typ = cls(**adapted_kw)
        typ._variant_mapping = self._variant_mapping
        return typ


class Vector(_SlottedVectorType):
    """Dense vector column type supporting PostgreSQL, Spangres, Oracle 23ai, MySQL 9.0, SQLite, MSSQL, BigQuery, Spanner, and DuckDB."""

    cache_ok: bool | None = True
    __slots__ = ("binary_format", "precision")

    def __init__(
        self,
        dimensions: int | None = None,
        *,
        precision: VectorStorageFormat = "float32",
        column_name: str = "embedding",
        dim: int | None = None,
        storage_format: VectorStorageFormat | None = None,
        binary_format: bool = False,
    ) -> None:
        """Initialize dense vector column type with dimensions, precision, and column name."""
        resolved_dim = dim if dim is not None else dimensions
        if resolved_dim is not None and (isinstance(resolved_dim, bool) or resolved_dim <= 0):
            msg = f"Vector dimensions must be a positive integer, got {resolved_dim!r}"
            raise ValueError(msg)
        super().__init__(resolved_dim, column_name=column_name)
        self.precision: VectorStorageFormat = storage_format if storage_format is not None else precision
        self.binary_format = binary_format

    @property
    def storage_format(self) -> VectorStorageFormat:
        """Return storage precision format."""
        return self.precision

    def get_col_spec(self, dialect_name: str | None = None, **kw: Any) -> str:
        """Render the DDL column type specification for the target dialect."""
        target_name = ""
        if isinstance(dialect_name, str):
            target_name = dialect_name
        elif "dialect" in kw:
            target_name = getattr(kw["dialect"], "name", "")
        base = (target_name.lower() if target_name else "postgresql").split("+", 1)[0]
        if base == "bigquery":
            return "ARRAY<FLOAT64>"
        if base == "spanner":
            elem_type = "FLOAT64" if self.precision == "float64" else "FLOAT32"
            return (
                f"ARRAY<{elem_type}>(vector_length=>{self.dimensions})"
                if self.dimensions is not None
                else f"ARRAY<{elem_type}>"
            )
        if base == "oracle":
            ora_fmt = _ORACLE_PRECISION_MAP.get(self.precision, "FLOAT32")
            return f"VECTOR(*, {ora_fmt})" if self.dimensions is None else f"VECTOR({self.dimensions}, {ora_fmt})"
        if base == "duckdb":
            return f"FLOAT[{self.dimensions}]" if self.dimensions is not None else "FLOAT[]"
        if base == "sqlite":
            return "BLOB"
        return f"VECTOR({self.dimensions})" if self.dimensions is not None else "VECTOR"

    def bind_processor(self, dialect: "Dialect | Any") -> Any:
        """Return a hoisted dialect-specialized processor for binding Python float sequences."""
        return self._select_bind_processor(getattr(dialect, "name", "postgresql"))

    def result_processor(self, dialect: "Dialect | Any", coltype: Any) -> Any:
        """Return a hoisted dialect-specialized processor for decoding vector results."""
        _ = coltype
        return self._select_result_processor(getattr(dialect, "name", "postgresql"))

    def process_bind_param(self, value: Any, dialect_name: str = "postgresql") -> Any:
        """Convert a Python float sequence or VectorView into a dialect-optimal bind representation."""
        return self._select_bind_processor(dialect_name)(value)

    def process_result_value(self, value: Any, dialect_name: str = "postgresql") -> list[float] | None:
        """Decode a database vector result into a Python list of floats."""
        return self._select_result_processor(dialect_name)(value)

    def _select_bind_processor(self, dialect_name: str) -> Any:
        base = dialect_name.split("+", 1)[0].lower()
        typecode = "d" if self.precision == "float64" else "f"
        if base in _FLOAT_LIST_DIALECTS:
            return _bind_float_list
        if base == "oracle":
            return _bind_oracle_binary if self.binary_format else _make_oracle_array_binder(typecode)
        if base == "sqlite":
            return _make_sqlite_blob_binder(typecode)
        if base in _PGVECTOR_DIALECTS and self.binary_format:
            return _bind_pgvector_binary
        return _bind_vector_text

    def _select_result_processor(self, dialect_name: str) -> Callable[[Any], list[float] | None]:
        base = dialect_name.split("+", 1)[0].lower()
        if base == "oracle":
            return _result_oracle
        if base in _PGVECTOR_DIALECTS:
            return _result_pgvector
        return _result_generic


class PgVector(_SlottedVectorType):
    """PostgreSQL pgvector dense vector column type."""

    cache_ok: bool | None = True
    __slots__ = ()

    def get_col_spec(self, dialect_name: str | None = None, **kw: Any) -> str:
        """Render VECTOR DDL specification."""
        _ = (dialect_name, kw)
        return f"VECTOR({self.dimensions})" if self.dimensions is not None else "VECTOR"

    def bind_processor(self, dialect: "Dialect | Any") -> Any:
        """Return bind processor converting sequence of floats to pgvector string."""
        _ = dialect
        return _bind_pgvector_text

    def result_processor(self, dialect: "Dialect | Any", coltype: Any) -> Any:
        """Return result processor converting pgvector result to list of floats."""
        _ = (dialect, coltype)
        return _result_pgvector


class HalfVector(_SlottedVectorType):
    """PostgreSQL pgvector 16-bit halfvec column type."""

    cache_ok: bool | None = True
    __slots__ = ()

    def get_col_spec(self, dialect_name: str | None = None, **kw: Any) -> str:
        """Render HALFVEC DDL specification."""
        _ = (dialect_name, kw)
        return f"HALFVEC({self.dimensions})" if self.dimensions is not None else "HALFVEC"

    def bind_processor(self, dialect: "Dialect | Any") -> Any:
        """Return bind processor converting sequence of floats to halfvec string."""
        _ = dialect
        return _bind_pgvector_text

    def result_processor(self, dialect: "Dialect | Any", coltype: Any) -> Any:
        """Return result processor converting halfvec result to list of floats."""
        _ = (dialect, coltype)
        if self.dimensions is None:
            return _result_halfvec
        expected_raw_len = self.dimensions * 2

        def _process(value: Any) -> list[float] | None:
            return _result_halfvec(value, expected_raw_len=expected_raw_len)

        return _process


class SparseVector(_SlottedVectorType):
    """PostgreSQL pgvector sparsevec column type."""

    cache_ok: bool | None = True
    __slots__ = ()

    def get_col_spec(self, dialect_name: str | None = None, **kw: Any) -> str:
        """Render SPARSEVEC DDL specification."""
        _ = (dialect_name, kw)
        return f"SPARSEVEC({self.dimensions})" if self.dimensions is not None else "SPARSEVEC"

    def bind_processor(self, dialect: "Dialect | Any") -> Any:
        """Return bind processor for sparse vectors."""
        _ = dialect
        return _bind_sparse_vector

    def result_processor(self, dialect: "Dialect | Any", coltype: Any) -> Any:
        """Return result processor for sparse vectors."""
        _ = (dialect, coltype)
        return _identity


class OracleVector(_SlottedVectorType):
    """Oracle 23ai native VECTOR column type."""

    cache_ok: bool | None = True
    __slots__ = ("binary_format", "precision")

    def __init__(
        self,
        dimensions: int | None = None,
        *,
        precision: VectorStorageFormat = "float32",
        column_name: str = "embedding",
        dim: int | None = None,
        binary_format: bool = False,
    ) -> None:
        """Initialize Oracle VECTOR column type with dimensions, precision format, and column name."""
        super().__init__(dimensions, dim=dim, column_name=column_name)
        self.precision = precision
        self.binary_format = binary_format

    def get_col_spec(self, dialect_name: str | None = None, **kw: Any) -> str:
        """Render Oracle VECTOR DDL specification."""
        _ = (dialect_name, kw)
        ora_fmt = self.precision.upper()
        return f"VECTOR(*, {ora_fmt})" if self.dimensions is None else f"VECTOR({self.dimensions}, {ora_fmt})"

    def bind_processor(self, dialect: "Dialect | Any") -> Any:
        """Return bind processor converting floats to array.array or binary bytes."""
        _ = dialect
        if self.binary_format:
            return _bind_oracle_binary
        typecode = "d" if self.precision == "float64" else "f"
        return _make_oracle_array_binder(typecode)

    def result_processor(self, dialect: "Dialect | Any", coltype: Any) -> Any:
        """Return result processor converting Oracle vector bytes/arrays to list of floats."""
        _ = (dialect, coltype)
        return _result_oracle


class SpannerVector(_SlottedVectorType):
    """Google Cloud Spanner ARRAY<FLOAT32> vector column type."""

    cache_ok: bool | None = True
    __slots__ = ("precision",)

    def __init__(
        self,
        dimensions: int | None = None,
        *,
        precision: VectorStorageFormat = "float32",
        column_name: str = "embedding",
        dim: int | None = None,
    ) -> None:
        """Initialize Cloud Spanner vector column type with length, precision, and column name."""
        super().__init__(dimensions, dim=dim, column_name=column_name)
        self.precision = precision

    def get_col_spec(self, dialect_name: str | None = None, **kw: Any) -> str:
        """Render Spanner ARRAY DDL specification."""
        _ = (dialect_name, kw)
        elem_type = "FLOAT64" if self.precision == "float64" else "FLOAT32"
        if self.dimensions is not None:
            return f"ARRAY<{elem_type}>(vector_length=>{self.dimensions})"
        return f"ARRAY<{elem_type}>"

    def bind_processor(self, dialect: "Dialect | Any") -> Any:
        """Return bind processor converting float sequence to list."""
        _ = dialect
        return _bind_float_list

    def result_processor(self, dialect: "Dialect | Any", coltype: Any) -> Any:
        """Return result processor converting Spanner result to list of floats."""
        _ = (dialect, coltype)
        return _result_generic


class BigQueryGeography(UserDefinedType[Any]):
    """Google BigQuery GEOGRAPHY column type for spatial data."""

    cache_ok: bool | None = True
    operator_classes = OperatorClass.ANY
    __slots__ = ()

    def get_col_spec(self, dialect_name: str | None = None, **kw: Any) -> str:
        """Render GEOGRAPHY DDL specification."""
        _ = (dialect_name, kw)
        return "GEOGRAPHY"

    def bind_processor(self, dialect: "Dialect | Any") -> Any:
        """Return bind processor converting spatial payload to WKT string."""
        _ = dialect
        return _coerce_geography_wkt

    def result_processor(self, dialect: "Dialect | Any", coltype: Any) -> Any:
        """Return result processor converting GEOGRAPHY to WKT string."""
        _ = (dialect, coltype)
        return _coerce_geography_wkt


def _structured_json_bind(value: Any) -> Any:
    if value is None or isinstance(value, bytes):
        return value
    return encode_json(value)


def _structured_json_result(value: Any) -> Any:
    if value is None or isinstance(value, (dict, list)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        if raw.startswith(b"\x01"):
            raw = raw[1:]
        return decode_json(raw)
    if isinstance(value, str):
        return decode_json(value)
    return value


class StructuredJSON(TypeDecorator[Any]):
    """Cross-database JSON/JSONB column type serialized through centralized msgspec encode/decode."""

    impl = JSON
    cache_ok: bool | None = True
    operator_classes = OperatorClass.ANY
    __slots__ = ()

    def load_dialect_impl(self, dialect: "Dialect | Any") -> "TypeEngine[Any]":
        """Select the dialect-native JSON type implementation."""
        name = getattr(dialect, "name", "").lower()
        if name in ("postgresql", "cockroachdb", "spangres"):
            return dialect.type_descriptor(postgresql.JSONB())
        if name == "sqlite":
            return dialect.type_descriptor(sqlite.JSONB())
        if name == "mssql":
            return dialect.type_descriptor(mssql.NVARCHAR(None))
        if name == "oracle":
            sv = getattr(dialect, "server_version_info", None)
            if sv is not None and sv[0] < 21:
                return dialect.type_descriptor(oracle.JSON(use_blob=True))
            return dialect.type_descriptor(oracle.JSON())
        return dialect.type_descriptor(JSON())

    def bind_processor(self, dialect: "Dialect | Any") -> Any:
        """Return a module-level processor encoding values without double-encoding via sqltypes.JSON."""
        if type(self).process_bind_param is StructuredJSON.process_bind_param:
            return _structured_json_bind

        def _process(value: Any) -> Any:
            return self.process_bind_param(value, dialect)

        return _process

    def result_processor(self, dialect: "Dialect | Any", coltype: Any) -> Any:
        """Return a module-level processor decoding JSON DBAPI results directly."""
        _ = coltype
        if type(self).process_result_value is StructuredJSON.process_result_value:
            return _structured_json_result

        def _process(value: Any) -> Any:
            return self.process_result_value(value, dialect)

        return _process

    def process_bind_param(self, value: Any, dialect: "Dialect | Any") -> Any:
        """Encode Python values including str to JSON strings using encode_json."""
        _ = dialect
        return _structured_json_bind(value)

    def process_result_value(self, value: Any, dialect: "Dialect | Any") -> Any:
        """Decode database JSON payloads into Python objects using decode_json."""
        _ = dialect
        return _structured_json_result(value)

    def get_col_spec(self, dialect_name: str = "postgresql", **kw: Any) -> str:
        """Render the DDL column type specification for dialect inspection."""
        target = dialect_name
        if not target and "dialect" in kw:
            target = getattr(kw["dialect"], "name", "")
        lowered = target.lower() if target else "postgresql"
        base = lowered.split("+", 1)[0]
        if base in ("postgres", "postgresql", "spangres", "sqlite"):
            return "JSONB"
        if base == "mssql":
            return "NVARCHAR(MAX)"
        return "JSON"


_PGVECTOR_OPERATORS: dict[str, str] = {
    "cosine": "<=>",
    "l2": "<->",
    "l1": "<+>",
    "inner_product": "<#>",
}

_ORACLE_METRICS: dict[str, str] = {
    "cosine": "COSINE",
    "l2": "EUCLIDEAN",
    "l1": "MANHATTAN",
    "inner_product": "DOT",
}

_MYSQL_DISTANCE_FUNCTIONS: dict[str, str] = {
    "cosine": "DISTANCE_COSINE",
    "l2": "DISTANCE_EUCLIDEAN",
    "inner_product": "DISTANCE_DOT",
}

_GCP_DISTANCE_FUNCTIONS: dict[str, str] = {
    "cosine": "COSINE_DISTANCE",
    "l2": "EUCLIDEAN_DISTANCE",
    "inner_product": "DOT_PRODUCT",
}

_SPANNER_APPROX_FUNCTIONS: dict[str, str] = {
    "cosine": "APPROX_COSINE_DISTANCE",
    "l2": "APPROX_EUCLIDEAN_DISTANCE",
    "inner_product": "APPROX_DOT_PRODUCT",
}

_DUCKDB_ARRAY_FUNCTIONS: dict[str, str] = {
    "cosine": "array_cosine_distance",
    "l2": "array_distance",
    "inner_product": "array_negative_inner_product",
}

_DUCKDB_LIST_FUNCTIONS: dict[str, str] = {
    "cosine": "list_cosine_distance",
    "l2": "list_distance",
    "inner_product": "list_negative_inner_product",
}


class _VectorDistance(ColumnElement[float]):
    """Dialect-deferred vector distance expression returning a float column element."""

    inherit_cache = True
    _traverse_internals = [
        ("left", InternalTraversal.dp_clauseelement),
        ("right", InternalTraversal.dp_clauseelement),
        ("metric", InternalTraversal.dp_string),
        ("approximate", InternalTraversal.dp_boolean),
        ("options_json", InternalTraversal.dp_string),
    ]

    def __init__(
        self,
        left: ColumnElement[Any],
        right: ColumnElement[Any],
        metric: str,
        *,
        approximate: bool = False,
        options_json: str = "",
    ) -> None:
        """Initialize a dialect-deferred vector distance AST node."""
        self.left = left
        self.right = right
        self.metric = metric
        self.approximate = approximate
        self.options_json = options_json
        self.type = Float()


_FLOAT_LIST_DIALECTS: frozenset[str] = frozenset({"bigquery", "duckdb", "spanner"})
_PGVECTOR_DIALECTS: frozenset[str] = frozenset({"postgres", "postgresql", "spangres"})
_ORACLE_PRECISION_MAP: dict[str, str] = {
    "float32": "FLOAT32",
    "float64": "FLOAT64",
    "int8": "INT8",
    "binary": "BINARY",
}


def _to_float_list(value: Any) -> list[float]:
    if isinstance(value, _vertebra.VectorView):
        return value.to_list()
    if isinstance(value, array.array):
        return value.tolist()
    return list(map(float, value))


def _to_array(value: Any, typecode: str) -> array.array[Any]:
    if isinstance(value, array.array):
        return value
    if isinstance(value, _vertebra.VectorView):
        return array.array(typecode, value.to_list())
    try:
        return array.array(typecode, value)
    except TypeError:
        return array.array(typecode, map(float, value))


def _decode_raw_f16(raw: bytes) -> list[float]:
    count = len(raw) // 2
    return list(struct.unpack(f"<{count}e", raw))


def _decode_raw_f32(raw: bytes) -> list[float]:
    count = len(raw) // 4
    return list(struct.unpack(f"<{count}f", raw))


def _decode_text_vector(value: str) -> list[float]:
    trimmed = value.strip().lstrip("[").rstrip("]")
    if not trimmed:
        return []
    try:
        decoded = decode_json(f"[{trimmed}]")
        if isinstance(decoded, list):
            return list(map(float, decoded))
    except (msgspec.DecodeError, ValueError, TypeError):
        pass
    return [float(item) for item in trimmed.split(",") if item.strip()]


def _bind_float_list(value: Any) -> list[float] | None:
    if value is None:
        return None
    return _to_float_list(value)


def _bind_oracle_binary(value: Any) -> bytes | None:
    if value is None:
        return None
    if isinstance(value, _vertebra.VectorView):
        return value.to_oracle_bytes()
    return _vertebra.encode_oracle_vector_f32(value)


def _make_oracle_array_binder(typecode: str) -> Any:
    def _process(value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, (array.array, _vertebra.VectorView, list, tuple)):
            return _to_array(value, typecode)
        return (
            _to_array(value, typecode) if hasattr(value, "__iter__") and not isinstance(value, (str, bytes)) else value
        )

    return _process


def _make_sqlite_blob_binder(typecode: str) -> Any:
    def _process(value: Any) -> bytes | None:
        if value is None:
            return None
        if isinstance(value, _vertebra.VectorView):
            return value.to_sqlite_blob()
        if isinstance(value, (bytes, bytearray, memoryview)):
            return bytes(value)
        return _to_array(value, typecode).tobytes()

    return _process


def _bind_pgvector_binary(value: Any) -> bytes | None:
    if value is None:
        return None
    if isinstance(value, _vertebra.VectorView):
        return value.to_pgvector_bytes()
    return _vertebra.encode_pgvector_f32(value)


def _encode_vector_text(value: Any) -> str:
    floats = _to_float_list(value)
    encoded = encode_json(floats)
    if "null" in encoded:
        return "[" + ",".join(str(float(item)) for item in floats) + "]"
    return encoded


def _bind_vector_text(value: Any) -> str | None:
    if value is None:
        return None
    return _encode_vector_text(value)


def _bind_pgvector_text(value: Any) -> str | None:
    if value is None or isinstance(value, str):
        return value
    return _encode_vector_text(value)


def _bind_sparse_vector(value: Any) -> Any:
    if value is None or isinstance(value, str):
        return value
    return str(value)


def _identity(value: Any) -> Any:
    return value


def _result_oracle(value: Any) -> list[float] | None:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        if len(raw) >= 8 and raw[0] == 0xDB:
            return _vertebra.decode_oracle_vector_f32(raw)
        return _decode_raw_f32(raw)
    if isinstance(value, str):
        return _decode_text_vector(value)
    return _to_float_list(value)


def _result_pgvector(value: Any) -> list[float] | None:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        if len(raw) >= 4:
            dim_count, unused = struct.unpack(">HH", raw[:4])
            if unused == 0 and len(raw) == 4 + dim_count * 4:
                return _vertebra.decode_pgvector_f32(raw)
        return _decode_raw_f32(raw)
    if isinstance(value, str):
        return _decode_text_vector(value)
    return _to_float_list(value)


def _result_halfvec(value: Any, *, expected_raw_len: int | None = None) -> list[float] | None:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        if len(raw) >= 4 and len(raw) != expected_raw_len:
            dim_count, unused = struct.unpack(">HH", raw[:4])
            if dim_count > 0 and unused == 0 and len(raw) == 4 + dim_count * 2:
                return _vertebra.decode_pgvector_f16(raw)
        return _decode_raw_f16(raw)
    if isinstance(value, str):
        return _decode_text_vector(value)
    return _to_float_list(value)


def _result_generic(value: Any) -> list[float] | None:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return _decode_raw_f32(bytes(value))
    if isinstance(value, str):
        return _decode_text_vector(value)
    return _to_float_list(value)


def _coerce_geography_wkt(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8")
    return str(value)


@compiles(_VectorDistance)
def _compile_vector_distance_unsupported(element: _VectorDistance, compiler: "SQLCompiler", **kw: Any) -> str:
    _ = (element, kw)
    dialect_name = getattr(compiler.dialect, "name", "unknown")
    msg = (
        f"Vector distance operations require a native vector backend; "
        f"dialect {dialect_name!r} has no native distance operator."
    )
    raise NotImplementedError(msg)


@compiles(_VectorDistance, "postgresql")
@compiles(_VectorDistance, "spangres")
def _compile_vector_distance_postgresql(element: _VectorDistance, compiler: "SQLCompiler", **kw: Any) -> str:
    op = _PGVECTOR_OPERATORS.get(element.metric)
    if op is None:
        msg = f"Unsupported vector distance metric for pgvector: {element.metric!r}"
        raise NotImplementedError(msg)
    return f"({compiler.process(element.left, **kw)} {op} {compiler.process(element.right, **kw)})"


@compiles(_VectorDistance, "oracle")
def _compile_vector_distance_oracle(element: _VectorDistance, compiler: "SQLCompiler", **kw: Any) -> str:
    metric = _ORACLE_METRICS.get(element.metric)
    if metric is None:
        msg = f"Unsupported vector distance metric for Oracle 23ai: {element.metric!r}"
        raise NotImplementedError(msg)
    return f"VECTOR_DISTANCE({compiler.process(element.left, **kw)}, {compiler.process(element.right, **kw)}, {metric})"


@compiles(_VectorDistance, "mysql")
def _compile_vector_distance_mysql(element: _VectorDistance, compiler: "SQLCompiler", **kw: Any) -> str:
    fn = _MYSQL_DISTANCE_FUNCTIONS.get(element.metric)
    if fn is None:
        msg = f"Unsupported vector distance metric for MySQL: {element.metric!r}"
        raise NotImplementedError(msg)
    return f"{fn}({compiler.process(element.left, **kw)}, {compiler.process(element.right, **kw)})"


@compiles(_VectorDistance, "bigquery")
def _compile_vector_distance_bigquery(element: _VectorDistance, compiler: "SQLCompiler", **kw: Any) -> str:
    fn = _GCP_DISTANCE_FUNCTIONS.get(element.metric)
    if fn is None or element.approximate:
        msg = f"Unsupported vector distance metric for BigQuery: {element.metric!r}"
        raise NotImplementedError(msg)
    return f"{fn}({compiler.process(element.left, **kw)}, {compiler.process(element.right, **kw)})"


@compiles(_VectorDistance, "spanner")
def _compile_vector_distance_spanner(element: _VectorDistance, compiler: "SQLCompiler", **kw: Any) -> str:
    left_sql = compiler.process(element.left, **kw)
    right_sql = compiler.process(element.right, **kw)
    if element.approximate:
        approx_fn = _SPANNER_APPROX_FUNCTIONS.get(element.metric)
        if approx_fn is None:
            msg = f"Unsupported approximate vector distance metric for Cloud Spanner: {element.metric!r}"
            raise NotImplementedError(msg)
        if element.options_json:
            return f"{approx_fn}({left_sql}, {right_sql}, options => JSON '{element.options_json}')"
        return f"{approx_fn}({left_sql}, {right_sql})"
    fn = _GCP_DISTANCE_FUNCTIONS.get(element.metric)
    if fn is None:
        msg = f"Unsupported vector distance metric for Cloud Spanner: {element.metric!r}"
        raise NotImplementedError(msg)
    return f"{fn}({left_sql}, {right_sql})"


@compiles(_VectorDistance, "duckdb")
def _compile_vector_distance_duckdb(element: _VectorDistance, compiler: "SQLCompiler", **kw: Any) -> str:
    if element.approximate:
        msg = f"Unsupported approximate vector distance metric for DuckDB: {element.metric!r}"
        raise NotImplementedError(msg)
    left_dim = getattr(element.left.type, "dimensions", None)
    right_dim = getattr(element.right.type, "dimensions", None)
    dim = left_dim if left_dim is not None else right_dim
    functions = _DUCKDB_LIST_FUNCTIONS if dim is None else _DUCKDB_ARRAY_FUNCTIONS
    fn = functions.get(element.metric)
    if fn is None:
        msg = f"Unsupported vector distance metric for DuckDB: {element.metric!r}"
        raise NotImplementedError(msg)
    if dim is not None:
        target_type: Any = Vector(dim)
        left_expr = cast(element.left, target_type) if left_dim is None else element.left
        right_expr = cast(element.right, target_type)
    else:
        left_expr = element.left
        right_expr = cast(element.right, element.right.type)
    left_sql = compiler.process(left_expr, **kw)
    right_sql = compiler.process(right_expr, **kw)
    return f"{fn}({left_sql}, {right_sql})"


@compiles(Vector)
@compiles(PgVector)
@compiles(HalfVector)
@compiles(SparseVector)
@compiles(OracleVector)
@compiles(SpannerVector)
@compiles(BigQueryGeography)
def _compile_custom_col_spec(element: Any, compiler: Any, **kw: Any) -> str:
    _ = kw
    return str(element.get_col_spec(dialect=compiler.dialect))
