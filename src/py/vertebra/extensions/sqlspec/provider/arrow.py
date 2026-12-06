"""Arrow IPC shared-memory serialization and stream state helpers for SQLSpec providers."""

from __future__ import annotations

import contextlib
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any, cast

import msgspec

from vertebra.db.arrow import ArrowCursor
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import encode_json_bytes
from vertebra.utils.type_guards import is_msgspec_struct

__all__ = ()


class _ProviderStream:
    """Active paged stream state held by SQLSpecSyncProvider or SQLSpecAsyncProvider."""

    __slots__ = (
        "chunk_rows",
        "closed",
        "columns",
        "cursor",
        "iterator",
        "kind",
        "lease_key",
        "rows_buffer",
        "rows_offset",
        "stream_id",
        "stream_obj",
    )

    def __init__(
        self,
        *,
        stream_id: str,
        lease_key: tuple[int, int],
        chunk_rows: int,
        kind: str,
        columns: list[str] | None = None,
        stream_obj: Any = None,
        iterator: Any = None,
        cursor: Any = None,
        rows_buffer: list[dict[str, Any] | list[Any]] | None = None,
    ) -> None:
        """Initialize stream state for an open provider cursor or row iterator."""
        self.stream_id = stream_id
        self.lease_key = lease_key
        self.chunk_rows = chunk_rows
        self.kind = kind
        self.columns: list[str] = list(columns) if columns else []
        self.stream_obj = stream_obj
        self.iterator = iterator
        self.cursor = cursor
        self.rows_buffer: list[dict[str, Any] | list[Any]] = rows_buffer if rows_buffer is not None else []
        self.rows_offset: int = 0
        self.closed: bool = False


def _consume_sync_iterator_chunk(iterator: Any, batch_size: int) -> tuple[list[Any], bool]:
    """Pull up to batch_size items from a synchronous iterator and report exhaustion."""
    raw_rows: list[Any] = []
    exhausted = False
    for _ in range(batch_size):
        try:
            raw_rows.append(next(iterator))
        except StopIteration:
            exhausted = True
            break
    return raw_rows, exhausted


def _coerce_dict_rows(
    data: Any,
    columns: Sequence[str] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Coerce tabular objects or sequences into normalized (dict_rows, column_names)."""
    if isinstance(data, ArrowCursor):
        py_rows = data.to_pylist()
        cols = list(data._columns) if data._columns else list(columns or ())
        if not cols and py_rows:
            cols = list(py_rows[0].keys())
        return py_rows, cols
    to_pylist_fn = getattr(data, "to_pylist", None)
    if callable(to_pylist_fn):
        py_rows = list(cast("Iterable[Any]", to_pylist_fn()))
        raw_cols = getattr(data, "column_names", getattr(data, "columns", columns))
        cols = [str(c) for c in raw_cols] if isinstance(raw_cols, (list, tuple)) else []
        if not cols and py_rows and isinstance(py_rows[0], dict):
            cols = list(py_rows[0].keys())
        return [dict(r) for r in py_rows], cols
    for arrow_attr in ("to_arrow_table", "to_pyarrow", "to_arrow"):
        arrow_fn = getattr(data, arrow_attr, None)
        if callable(arrow_fn):
            converted = arrow_fn()
            if converted is not data:
                return _coerce_dict_rows(converted, columns=columns)
    items = data if isinstance(data, list) else list(data)
    if not items:
        return [], list(columns) if columns else []
    first = items[0]
    if isinstance(first, dict):
        dict_rows = [dict(r) for r in items]
        cols = list(columns) if columns else list(dict_rows[0].keys())
        return dict_rows, cols
    if is_msgspec_struct(first):
        struct_rows = [msgspec.structs.asdict(item) for item in items]
        cols = list(columns) if columns else list(struct_rows[0].keys())
        return struct_rows, cols
    if isinstance(first, (tuple, list)):
        cols = list(columns) if columns else [f"c{idx}" for idx in range(len(first))]
        return [dict(zip(cols, row, strict=False)) for row in items], cols
    return [{"value": item} for item in items], list(columns) if columns else ["value"]


def _coerce_pyarrow_table(pa: Any, data: Any, columns: Sequence[str] | None = None) -> Any:
    """Coerce an Arrow object or row collection into a pyarrow.Table."""
    if hasattr(data, "schema") and hasattr(data, "num_rows"):
        if isinstance(data, pa.RecordBatch):
            return pa.Table.from_batches([data])
        return data
    for arrow_attr in ("to_arrow", "to_arrow_table", "to_pyarrow"):
        arrow_fn = getattr(data, arrow_attr, None)
        if callable(arrow_fn):
            converted = arrow_fn()
            if converted is data:
                continue
            if hasattr(converted, "schema") and hasattr(converted, "num_rows"):
                if isinstance(converted, pa.RecordBatch):
                    return pa.Table.from_batches([converted])
                return converted
            return _coerce_pyarrow_table(pa, converted, columns=columns)
    dict_rows, cols = _coerce_dict_rows(data, columns=columns)
    if not dict_rows:
        if cols:
            return pa.Table.from_pydict({col: [] for col in cols})
        return pa.table({})
    return pa.Table.from_pylist(dict_rows)


def _write_vtbarrow_cursor(
    data: Any,
    *,
    columns: Sequence[str] | None = None,
) -> ArrowCursor:
    """Write a PyArrow table or row sequence into a VTBARROW POSIX SHM ArrowCursor."""
    native_mod = import_optional("vertebra._vertebra")
    native_arrow_cls = getattr(native_mod, "ArrowCursor", None) if native_mod is not None else None
    if native_arrow_cls is None or not hasattr(native_arrow_cls, "write_ipc_to_shm"):
        raise MissingDependencyError("vertebra._vertebra.ArrowCursor", install_package="vertebra-core")
    pa = import_optional("pyarrow")
    if pa is not None:
        table = _coerce_pyarrow_table(pa, data, columns=columns)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        ipc_bytes = sink.getvalue().to_pybytes()
        shm_name = ArrowCursor._next_shm_segment_name()
        row_count = int(table.num_rows)
        native_cur = native_arrow_cls.write_ipc_to_shm(shm_name, ipc_bytes, row_count)
        return ArrowCursor(
            native_cur,
            columns=tuple(str(c) for c in table.column_names),
            used_shm=True,
            row_count=row_count,
        )
    dict_rows, cols = _coerce_dict_rows(data, columns=columns)
    json_bytes = encode_json_bytes(dict_rows)
    shm_name = ArrowCursor._next_shm_segment_name()
    native_cur = native_arrow_cls.write_ipc_to_shm(shm_name, json_bytes, len(dict_rows))
    return ArrowCursor(
        native_cur,
        columns=tuple(cols),
        used_shm=True,
        row_count=len(dict_rows),
    )


def _unlink_arrow_shm(shm_name: str, cursor: ArrowCursor | None = None) -> bool:
    """Release an active VTBARROW ArrowCursor and ensure its POSIX SHM segment is unlinked."""
    if not shm_name:
        return False
    released = False
    if cursor is not None:
        with contextlib.suppress(Exception):
            released = bool(cursor.release())
    native_mod = import_optional("vertebra._vertebra")
    native_cls = getattr(native_mod, "ArrowCursor", None) if native_mod is not None else None
    shm_path = Path("/dev/shm") / shm_name.lstrip("/")
    if native_cls is not None and shm_path.exists():
        with contextlib.suppress(Exception):
            released = bool(native_cls(shm_name, 0).release()) or released
    if shm_path.exists():
        with contextlib.suppress(OSError):
            shm_path.unlink()
            released = True
    return released
