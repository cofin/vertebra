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
    if schema_type is None or schema_type is dict:
        if isinstance(rows[0], Mapping):
            return [dict(r) for r in rows]
        return [{col: (r[i] if i < len(r) else None) for i, col in enumerate(columns)} for r in rows]
    if can_vectorcall_hydrate_schema(schema_type):
        try:
            plan = ZeroCopyCodecRegistry.compile(schema_type)
            if isinstance(rows[0], Mapping):
                col_tuple = tuple(columns) if columns else tuple(rows[0].keys())
                tuple_rows = [tuple(r.get(c) for c in col_tuple) for r in rows]
                return plan.hydrate_rows(tuple_rows, col_tuple)
            return plan.hydrate_rows(rows, columns)
        except (TypeError, ValueError, KeyError, AttributeError, RuntimeError):
            pass
    dict_rows = (
        [dict(r) for r in rows]
        if isinstance(rows[0], Mapping)
        else [{col: (r[i] if i < len(r) else None) for i, col in enumerate(columns)} for r in rows]
    )
    return list(to_schema(dict_rows, schema_type=schema_type, normalize_nested=normalize_nested))
