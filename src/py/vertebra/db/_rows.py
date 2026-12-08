"""Row schema hydration helper shared across database adapters."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from vertebra.utils.schema import can_vectorcall_hydrate_schema, to_schema
from vertebra.utils.serializers import ZeroCopyCodecRegistry

__all__ = ("_hydrate_rows_with_schema",)


def _hydrate_rows_with_schema(
    rows: Sequence[Any],
    columns: Sequence[str],
    schema_type: type[Any] | None = None,
    *,
    normalize_nested: bool = True,
) -> list[Any]:
    """Hydrate tabular rows into dictionaries or typed `schema_type` instances via C-API vectorcall or `to_schema`."""
    if not rows:
        return []
    first = rows[0]
    first_is_mapping = type(first) is dict or isinstance(first, Mapping)
    if schema_type is None or schema_type is dict:
        if first_is_mapping:
            return [dict(r) for r in rows]
        return _rows_to_dicts(rows, columns)
    if can_vectorcall_hydrate_schema(schema_type):
        try:
            plan = ZeroCopyCodecRegistry.compile(schema_type)
            if first_is_mapping:
                col_tuple = tuple(columns) if columns else tuple(first.keys())
                tuple_rows = [tuple(r.get(c) for c in col_tuple) for r in rows]
                return plan.hydrate_rows(tuple_rows, col_tuple)
            return plan.hydrate_rows(rows, columns)
        except (TypeError, ValueError, KeyError, AttributeError, RuntimeError):
            pass
    dict_rows = [dict(r) for r in rows] if first_is_mapping else _rows_to_dicts(rows, columns)
    return list(to_schema(dict_rows, schema_type=schema_type, normalize_nested=normalize_nested))


def _rows_to_dicts(rows: Sequence[Any], columns: Sequence[str]) -> list[dict[str, Any]]:
    """Convert sequence rows to dictionaries with unrolled 1- to 5-column fast paths and ragged-row fallback."""
    col_count = len(columns)
    try:
        if col_count == 1:
            c0 = columns[0]
            return [{c0: r[0]} for r in rows]
        if col_count == 2:
            c0, c1 = columns[0], columns[1]
            return [{c0: r[0], c1: r[1]} for r in rows]
        if col_count == 3:
            c0, c1, c2 = columns[0], columns[1], columns[2]
            return [{c0: r[0], c1: r[1], c2: r[2]} for r in rows]
        if col_count == 4:
            c0, c1, c2, c3 = columns[0], columns[1], columns[2], columns[3]
            return [{c0: r[0], c1: r[1], c2: r[2], c3: r[3]} for r in rows]
        if col_count == 5:
            c0, c1, c2, c3, c4 = columns[0], columns[1], columns[2], columns[3], columns[4]
            return [{c0: r[0], c1: r[1], c2: r[2], c3: r[3], c4: r[4]} for r in rows]
    except IndexError:
        pass
    return [{col: (r[i] if i < len(r) else None) for i, col in enumerate(columns)} for r in rows]
