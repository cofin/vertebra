"""Arrow IPC shared-memory serialization and stream state helpers for SQLSpec providers."""

import contextlib
import re
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any, cast

import msgspec

from vertebra._vertebra import ArrowCursor as NativeArrowCursor
from vertebra.db.arrow import ArrowCursor
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.type_guards import is_msgspec_struct

__all__ = (
    "_ProviderStream",
    "_consume_sync_iterator_chunk",
    "_unlink_arrow_shm",
    "_write_vtbarrow_cursor",
)


class _ProviderStream:
    """Active paged stream state held by SQLSpecSyncProvider or SQLSpecAsyncProvider."""

    __slots__ = (
        "chunk_rows",
        "closed",
        "columns",
        "iterator",
        "lease_key",
        "stream_id",
        "stream_obj",
    )

    def __init__(
        self,
        *,
        stream_id: str,
        lease_key: tuple[int, int],
        chunk_rows: int,
        columns: list[str] | None = None,
        stream_obj: Any = None,
        iterator: Any = None,
    ) -> None:
        """Initialize stream state for an open provider cursor or row iterator."""
        self.stream_id = stream_id
        self.lease_key = lease_key
        self.chunk_rows = chunk_rows
        self.columns: list[str] = list(columns) if columns else []
        self.stream_obj = stream_obj
        self.iterator = iterator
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
    if (
        columns
        and isinstance(data, (list, tuple))
        and all(isinstance(row, (list, tuple)) and len(row) == len(columns) for row in data)
    ):
        arrays = zip(*data, strict=True) if data else (() for _ in columns)
        try:
            return pa.Table.from_arrays([pa.array(values) for values in arrays], names=list(columns))
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            pass
    dict_rows, cols = _coerce_dict_rows(data, columns=columns)
    if not dict_rows:
        if cols:
            return pa.Table.from_pydict({col: [] for col in cols})
        return pa.table({})
    return pa.Table.from_pylist(dict_rows)


_ARROW_SEGMENT_RE = re.compile(r"/?vtb-arrow-[0-9]+-[0-9]+")


def _write_vtbarrow_cursor(
    data: Any,
    *,
    columns: Sequence[str] | None = None,
) -> ArrowCursor:
    """Write a PyArrow table or row sequence into a VTBARROW POSIX SHM ArrowCursor."""
    if isinstance(data, ArrowCursor):
        with data.buffer_view() as view:
            if view:
                row_count = data.row_count
                try:
                    native = NativeArrowCursor.write_ipc_to_shm(ArrowCursor._next_shm_segment_name(), view, row_count)
                except PermissionError:
                    return ArrowCursor(bytes(view), columns=data.columns, used_shm=False, row_count=row_count)
                return ArrowCursor(native, columns=data.columns, used_shm=True, row_count=row_count)

    pa = ensure_module("pyarrow", package="pyarrow")
    table = _coerce_pyarrow_table(pa, data, columns=columns)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    payload = memoryview(sink.getvalue())
    row_count = table.num_rows
    names = table.column_names
    try:
        native = NativeArrowCursor.write_ipc_to_shm(ArrowCursor._next_shm_segment_name(), payload, row_count)
    except PermissionError:
        return ArrowCursor(bytes(payload), columns=names, used_shm=False, row_count=row_count)
    return ArrowCursor(native, columns=names, used_shm=True, row_count=row_count)


def _is_arrow_segment_name(name: str) -> bool:
    """Accept only the POSIX segment names generated by ArrowCursor."""
    return _ARROW_SEGMENT_RE.fullmatch(name) is not None


def _unlink_arrow_shm(shm_name: str, cursor: ArrowCursor | None = None) -> bool:
    """Release an active VTBARROW ArrowCursor and ensure its POSIX SHM segment is unlinked."""
    if not shm_name:
        return False
    released = False
    if cursor is not None:
        with contextlib.suppress(OSError):
            released = bool(cursor.release())
    if not _is_arrow_segment_name(shm_name):
        return released
    if not released:
        with contextlib.suppress(OSError):
            released = bool(NativeArrowCursor(shm_name, 0).release())
    shm_path = Path("/dev/shm") / shm_name.lstrip("/")
    if shm_path.exists():
        with contextlib.suppress(OSError):
            shm_path.unlink()
            released = True
    return released
