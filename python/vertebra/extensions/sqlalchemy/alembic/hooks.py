"""Alembic 1.18+ autogenerate column comparator and item rendering hooks for Vertebra types."""

import re
from typing import TYPE_CHECKING, Any, Literal

from alembic.autogenerate import comparators
from alembic.util import DispatchPriority, PriorityDispatchResult
from sqlalchemy import types as sqltypes

from vertebra.extensions.sqlalchemy.types import (
    HalfVector,
    OracleVector,
    PgVector,
    SpannerVector,
    SparseVector,
    StructuredJSON,
    Vector,
)

if TYPE_CHECKING:
    from alembic.autogenerate.api import AutogenContext
    from alembic.operations.ops import AlterColumnOp
    from sqlalchemy.sql.elements import quoted_name
    from sqlalchemy.sql.schema import Column

__all__ = (
    "compare_column_types",
    "compare_table_options",
    "register_alembic_hooks",
    "render_item",
)


def compare_column_types(
    autogen_context: "AutogenContext",
    alter_column_op: "AlterColumnOp",
    schema: str | None,
    tname: "quoted_name | str",
    cname: "quoted_name | str",
    conn_col: "Column[Any]",
    metadata_col: "Column[Any]",
) -> PriorityDispatchResult:
    """Compare column types for Vertebra Vector and StructuredJSON using Alembic 1.18+ column dispatch."""
    _ = (schema, tname, cname)
    conn_type = conn_col.type
    metadata_type = metadata_col.type

    if isinstance(metadata_type, _VECTOR_TYPES):
        alter_column_op.existing_type = conn_type
        return _compare_vector_types(autogen_context, alter_column_op, conn_type, metadata_type)

    if isinstance(metadata_type, StructuredJSON):
        alter_column_op.existing_type = conn_type
        return _compare_json_types(autogen_context, alter_column_op, conn_type, metadata_type)

    if isinstance(conn_type, (*_VECTOR_TYPES, StructuredJSON)):
        alter_column_op.existing_type = conn_type
        alter_column_op.modify_type = metadata_type
        return PriorityDispatchResult.STOP

    return PriorityDispatchResult.CONTINUE


def compare_table_options(
    context: Any,
    modify_table_ops: Any,
    schema: str | None,
    tablename: str,
    conn_table: Any,
    metadata_table: Any,
) -> PriorityDispatchResult:
    """Compare table-level dialect options for Spanner and BigQuery without false positives."""
    _ = (context, modify_table_ops, schema, tablename, conn_table, metadata_table)
    return PriorityDispatchResult.CONTINUE


def render_item(
    type_: str,
    obj: Any,
    autogen_context: Any,
) -> str | Literal[False]:
    """Alembic render_item hook rendering Vector and StructuredJSON column types."""
    if type_ != "type":
        return False
    imports = getattr(autogen_context, "imports", None)
    if isinstance(obj, Vector):
        if isinstance(imports, set):
            imports.add("from vertebra.extensions.sqlalchemy import Vector")
        dim = obj.dimensions
        if dim is None:
            return f"Vector(storage_format={obj.precision!r})"
        return f"Vector({dim}, storage_format={obj.precision!r})"
    for vec_cls in _NAMED_VECTOR_TYPES:
        if isinstance(obj, vec_cls):
            cls_name = vec_cls.__name__
            if isinstance(imports, set):
                imports.add(f"from vertebra.extensions.sqlalchemy import {cls_name}")
            dim = obj.dimensions
            return f"{cls_name}({dim!r})" if dim is not None else f"{cls_name}()"
    if isinstance(obj, StructuredJSON):
        if isinstance(imports, set):
            imports.add("from vertebra.extensions.sqlalchemy import StructuredJSON")
        return "StructuredJSON()"
    return False


def register_alembic_hooks() -> None:
    """Register Alembic 1.18+ column and table comparator hooks idempotently."""
    col_key = ("column", "default", DispatchPriority.FIRST)
    if (compare_column_types, "types") not in comparators._registry.get(col_key, ()):
        comparators.dispatch_for("column", subgroup="types", priority=DispatchPriority.FIRST)(compare_column_types)
    tbl_key = ("table", "default", DispatchPriority.MEDIUM)
    if (compare_table_options, None) not in comparators._registry.get(tbl_key, ()):
        comparators.dispatch_for("table")(compare_table_options)


type _VectorType = Vector | PgVector | HalfVector | SparseVector | OracleVector | SpannerVector

_NAMED_VECTOR_TYPES = (
    PgVector,
    HalfVector,
    SparseVector,
    OracleVector,
    SpannerVector,
)
_VECTOR_TYPES = (Vector, *_NAMED_VECTOR_TYPES)


def _compare_vector_types(
    autogen_context: "AutogenContext",
    alter_column_op: "AlterColumnOp",
    conn_type: Any,
    metadata_type: _VectorType,
) -> PriorityDispatchResult:
    if isinstance(conn_type, _VECTOR_TYPES):
        meta_dim = metadata_type.dimensions
        insp_dim = conn_type.dimensions
        meta_prec = getattr(metadata_type, "precision", None)
        insp_prec = getattr(conn_type, "precision", None)
        if insp_dim != meta_dim or insp_prec != meta_prec:
            alter_column_op.modify_type = metadata_type
        return PriorityDispatchResult.STOP
    inspected_str = str(conn_type).upper()
    dialect_name = getattr(getattr(autogen_context, "dialect", None), "name", "").lower()
    if "VECTOR" in inspected_str:
        meta_dim = metadata_type.dimensions
        if meta_dim is not None and re.search(rf"\(\s*{meta_dim}\s*[,)]", inspected_str) is None:
            alter_column_op.modify_type = metadata_type
        return PriorityDispatchResult.STOP
    if dialect_name == "duckdb" and ("FLOAT[" in inspected_str or "REAL[" in inspected_str):
        meta_dim = metadata_type.dimensions
        if meta_dim is not None:
            if f"[{meta_dim}]" not in inspected_str:
                alter_column_op.modify_type = metadata_type
            return PriorityDispatchResult.STOP
        if inspected_str.strip() not in ("FLOAT[]", "REAL[]"):
            alter_column_op.modify_type = metadata_type
        return PriorityDispatchResult.STOP
    if inspected_str == "BLOB" and dialect_name == "sqlite":
        return PriorityDispatchResult.STOP
    if inspected_str.startswith("ARRAY") and dialect_name in ("spanner", "bigquery"):
        return PriorityDispatchResult.STOP
    alter_column_op.modify_type = metadata_type
    return PriorityDispatchResult.STOP


def _compare_json_types(
    autogen_context: "AutogenContext",
    alter_column_op: "AlterColumnOp",
    conn_type: Any,
    metadata_type: Any,
) -> PriorityDispatchResult:
    if isinstance(conn_type, StructuredJSON):
        return PriorityDispatchResult.STOP
    inspected_str = str(conn_type).upper()
    dialect = getattr(autogen_context, "dialect", None)
    dialect_name = getattr(dialect, "name", "").lower()
    if inspected_str in ("JSON", "JSONB", "OSON") or "JSON" in inspected_str:
        return PriorityDispatchResult.STOP
    if dialect_name == "mssql" and inspected_str in ("NVARCHAR", "NVARCHAR(MAX)", "TEXT"):
        return PriorityDispatchResult.STOP
    if dialect_name == "oracle" and isinstance(conn_type, sqltypes.BLOB):
        sv = getattr(dialect, "server_version_info", None)
        if sv is not None and sv[0] < 21:
            return PriorityDispatchResult.STOP
    alter_column_op.modify_type = metadata_type
    return PriorityDispatchResult.STOP


register_alembic_hooks()
