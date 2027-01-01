"""Shared zero-copy Arrow IPC and POSIX SHM (`VTBARROW`) cursor and helpers across database drivers."""

import contextlib
import mmap
import os
import threading
from collections.abc import Buffer, Callable, Mapping, Sequence
from typing import Any, Final, Self

from vertebra._vertebra import ArrowCursor as NativeArrowCursor
from vertebra._vertebra import RawJsonResponse, RawMsgPackResponse
from vertebra.db.driver import DataError
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.schema import can_vectorcall_hydrate_schema, to_schema
from vertebra.utils.serializers import TypeCodecRegistry, encode_json_bytes, encode_msgpack_bytes
from vertebra.utils.text import validate_identifier

__all__ = (
    "ARROW_SHM_THRESHOLD_ROWS",
    "ArrowArrayView",
    "ArrowCursor",
    "ArrowStreamView",
    "is_arrow_bulk_input",
    "is_shm_arrow_buffer",
    "prepare_arrow_bulk_payload",
    "read_arrow_shm",
    "validate_arrow_load_target",
    "write_arrow_shm",
)

ARROW_SHM_THRESHOLD_ROWS: Final[int] = 256


def is_shm_arrow_buffer(obj: Any) -> bool:
    """Return True when ``obj`` exposes the native SHM Arrow cursor buffer attributes."""
    return hasattr(obj, "shm_name") and hasattr(obj, "byte_len") and hasattr(obj, "buffer_view")


class ArrowCursor:
    """Zero-copy shared-memory Arrow IPC cursor for bulk analytical result sets.

    `_shm_anchor` pins the source region and memoryviews backing `_buffer` so Arrow buffers
    decoded over the payload never outlive the mapping, `_ipc_table_cache` memoizes the
    `pyarrow.Table` when `pyarrow` is installed, and `_native_ipc_cursor` lazily memoizes
    `vertebra._vertebra.ArrowCursor.from_ipc_bytes` only when `pyarrow` is absent.
    """

    __slots__ = (
        "_buffer",
        "_columns",
        "_ipc_table_cache",
        "_lock",
        "_mmap",
        "_native_ipc_cursor",
        "_released",
        "_row_count",
        "_rows",
        "_shm_anchor",
        "_shm_cursor",
        "_used_shm",
    )

    def __init__(
        self,
        buffer: Buffer | Any,
        *,
        rows: Sequence[tuple[Any, ...]] = (),
        columns: Sequence[str] = (),
        used_shm: bool = False,
        mmap_obj: mmap.mmap | None = None,
        shm_cursor: Any = None,
        shm_anchor: Any = None,
        row_count: int | None = None,
    ) -> None:
        if shm_cursor is None and is_shm_arrow_buffer(buffer):
            shm_cursor = buffer
            used_shm = True
        row_list = list(rows)
        if row_count is not None:
            if isinstance(row_count, bool):
                msg = "row_count must be an int (not bool) or None"
                raise TypeError(msg)
            if row_count < 0:
                msg = f"row_count must be >= 0, got {row_count}"
                raise ValueError(msg)
            if row_list and row_count != len(row_list):
                msg = f"row_count={row_count} conflicts with len(rows)={len(row_list)}"
                raise ValueError(msg)
            if shm_cursor is not None:
                native_rc = getattr(shm_cursor, "row_count", None)
                if (
                    native_rc is not None
                    and not isinstance(native_rc, bool)
                    and isinstance(native_rc, int)
                    and native_rc > 0
                    and row_count != native_rc
                ):
                    msg = f"row_count={row_count} conflicts with native SHM cursor row_count={native_rc}"
                    raise ValueError(msg)
        self._buffer = buffer
        self._rows = row_list
        self._columns = tuple(columns)
        self._used_shm = used_shm
        self._mmap = mmap_obj
        self._shm_cursor = shm_cursor
        self._shm_anchor = shm_anchor
        self._row_count = row_count
        self._ipc_table_cache: Any = None
        self._native_ipc_cursor: NativeArrowCursor | None = None
        self._lock = threading.Lock()
        self._released = False

    @property
    def columns(self) -> list[str]:
        """Return the ordered column names of the cursor schema."""
        self._check_not_released()
        if self._columns:
            return list(self._columns)
        if self._shm_cursor is not None:
            raw_cols = getattr(self._shm_cursor, "columns", None)
            if raw_cols is not None:
                cols = list(raw_cols)
                self._columns = tuple(cols)
                return cols
        if self._rows:
            return [f"col_{i}" for i in range(len(self._rows[0]))]
        pa = import_optional("pyarrow")
        if pa is not None:
            ipc_table = self._ipc_table()
            if ipc_table is not None:
                cols = list(ipc_table.column_names)
                self._columns = tuple(cols)
                return cols
            view = self._validated_buffer_view()
            if len(view) > 0:
                msg = "ArrowCursor buffer does not contain a valid Arrow IPC stream"
                raise DataError(msg)
            return []
        view = self._validated_buffer_view()
        if len(view) == 0:
            return []
        cols = list(self._ensure_native_ipc_cursor().columns)
        self._columns = tuple(cols)
        return cols

    @property
    def num_rows(self) -> int:
        """Return the number of rows in the cursor."""
        return len(self)

    @property
    def row_count(self) -> int:
        """Return the number of rows in the cursor."""
        return len(self)

    @property
    def used_shm(self) -> bool:
        """Return True when the payload was transferred over a shared-memory region."""
        return self._used_shm

    @property
    def shm_name(self) -> str:
        """Return the POSIX shared-memory segment name when backed by a native `VTBARROW` cursor."""
        if self._shm_cursor is not None:
            raw_name = getattr(self._shm_cursor, "shm_name", None)
            if raw_name is not None:
                return str(raw_name)
        return ""

    @property
    def byte_len(self) -> int:
        """Return the byte length of the serialized Arrow IPC payload."""
        if self._shm_cursor is not None:
            raw_len = getattr(self._shm_cursor, "byte_len", None)
            if raw_len is not None:
                return int(raw_len)
        return len(self.buffer_view())

    @property
    def shm_region(self) -> Any:
        """Return the underlying shared-memory region or mmap object when SHM transfer is active."""
        if self._shm_cursor is not None:
            return self._shm_cursor
        if self._mmap is not None:
            return self._mmap
        return self._buffer if self._used_shm else None

    def __len__(self) -> int:
        """Return the number of rows in the cursor without materializing row tuples."""
        if self._rows:
            return len(self._rows)
        if self._row_count is not None:
            return self._row_count
        if self._shm_cursor is not None:
            native_rc = getattr(self._shm_cursor, "row_count", None)
            if not isinstance(native_rc, bool) and isinstance(native_rc, int) and native_rc >= 0:
                self._row_count = native_rc
                return native_rc
        ipc_table = self._ipc_table()
        if ipc_table is not None:
            num_rows = int(ipc_table.num_rows)
            self._row_count = num_rows
            return num_rows
        if import_optional("pyarrow") is None:
            native_cur = self._try_native_ipc_cursor()
            if native_cur is not None:
                num_rows = int(native_cur.row_count)
                self._row_count = num_rows
                return num_rows
        return 0

    def __buffer__(self, flags: int, /) -> memoryview:
        """Return a PEP 688 zero-copy memoryview over the serialized Arrow IPC payload."""
        return self.buffer_view()

    def __arrow_c_schema__(self) -> Any:
        """Export the Arrow C Schema PyCapsule (`arrow_schema`) without decoding record batches."""
        self._check_not_released()
        if self._shm_cursor is not None:
            c_schema_fn = getattr(self._shm_cursor, "__arrow_c_schema__", None)
            if callable(c_schema_fn):
                return c_schema_fn()
        pa = import_optional("pyarrow")
        if pa is not None:
            ipc_cache = self._ipc_table_cache
            if ipc_cache is not None:
                return ipc_cache.schema.__arrow_c_schema__()
            view = self._validated_buffer_view()
            if len(view) > 0:
                try:
                    schema = pa.ipc.open_stream(pa.py_buffer(view)).schema
                except (pa.ArrowException, TypeError, ValueError, OSError, RuntimeError, BufferError) as exc:
                    msg = f"ArrowCursor buffer does not contain a valid Arrow IPC stream: {exc}"
                    raise DataError(msg) from exc
                return schema.__arrow_c_schema__()
            tbl = self.to_arrow_table()
            if tbl is not self:
                tbl_schema = getattr(tbl, "schema", None)
                c_schema_fn = getattr(tbl_schema, "__arrow_c_schema__", None)
                if callable(c_schema_fn):
                    return c_schema_fn()
        else:
            view = self._validated_buffer_view()
            if len(view) > 0:
                return self._ensure_native_ipc_cursor().__arrow_c_schema__()
        raise TypeError("ArrowCursor payload cannot be exported as an Arrow C Schema")

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        """Export the Arrow C Stream PyCapsule (`arrow_array_stream`) for zero-copy consumers."""
        self._check_not_released()
        if self._shm_cursor is not None:
            c_stream_fn = getattr(self._shm_cursor, "__arrow_c_stream__", None)
            if callable(c_stream_fn):
                return c_stream_fn(requested_schema=requested_schema)
        pa = import_optional("pyarrow")
        if pa is not None:
            ipc_cache = self._ipc_table_cache
            if ipc_cache is not None:
                c_stream_fn = getattr(ipc_cache, "__arrow_c_stream__", None)
                if callable(c_stream_fn):
                    return c_stream_fn(requested_schema=requested_schema)
            view = self._validated_buffer_view()
            if len(view) > 0:
                try:
                    reader = pa.ipc.open_stream(pa.py_buffer(view))
                except (pa.ArrowException, TypeError, ValueError, OSError, RuntimeError, BufferError) as exc:
                    msg = f"ArrowCursor buffer does not contain a valid Arrow IPC stream: {exc}"
                    raise DataError(msg) from exc
                return reader.__arrow_c_stream__(requested_schema=requested_schema)
            tbl = self.to_arrow_table()
            if tbl is not self:
                c_stream_fn = getattr(tbl, "__arrow_c_stream__", None)
                if callable(c_stream_fn):
                    return c_stream_fn(requested_schema=requested_schema)
        else:
            view = self._validated_buffer_view()
            if len(view) > 0:
                return self._ensure_native_ipc_cursor().__arrow_c_stream__(requested_schema)
        raise TypeError("ArrowCursor payload cannot be exported as an Arrow C Stream")

    def __enter__(self) -> Self:
        """Enter the context manager and return `self`."""
        return self

    def __exit__(self, exc_type: Any = None, exc_val: Any = None, exc_tb: Any = None) -> None:
        """Release any underlying shared-memory or mmap resources upon exiting the context."""
        self.close()

    def buffer_view(self) -> memoryview:
        """Return a zero-copy memoryview over the serialized Arrow IPC stream."""
        if self._released:
            msg = "ArrowCursor has been released"
            raise BufferError(msg)
        shm_cursor = self._shm_cursor
        if shm_cursor is not None:
            buffer_view_fn: Callable[[], Any] | None = getattr(shm_cursor, "buffer_view", None)
            if callable(buffer_view_fn):
                view: memoryview = buffer_view_fn()
                return view
        buf = self._buffer
        if buf is None:
            msg = "ArrowCursor has been released"
            raise BufferError(msg)
        mm = self._mmap
        if mm is not None:
            try:
                return memoryview(mm)[: len(memoryview(buf))]
            except ValueError as exc:
                msg = "ArrowCursor has been released"
                raise BufferError(msg) from exc
        return memoryview(buf)

    def to_pyarrow(self) -> Any:
        """Deserialize the Arrow IPC buffer into a `pyarrow.Table` with zero copy."""
        return self.to_arrow_table()

    def to_arrow_table(self) -> Any:
        """Deserialize the Arrow IPC buffer into a `pyarrow.Table` with zero copy."""
        self._check_not_released()
        pa = ensure_module("pyarrow", package="pyarrow")
        ipc_table = self._ipc_table()
        if ipc_table is not None:
            return ipc_table
        view = self._validated_buffer_view()
        if len(view) > 0:
            msg = "ArrowCursor buffer does not contain a valid Arrow IPC stream"
            raise DataError(msg)
        cols = self._columns or tuple(f"col_{i}" for i in range(len(self._rows[0]) if self._rows else 0))
        pydict = {col: [r[idx] if idx < len(r) else None for r in self._rows] for idx, col in enumerate(cols)}
        return pa.Table.from_pydict(pydict)

    def to_polars(self) -> Any:
        """Deserialize the Arrow IPC buffer into a `polars.DataFrame`."""
        self._check_not_released()
        if self._shm_cursor is not None:
            pl = ensure_module("polars", package="polars")
            to_polars_fn = getattr(self._shm_cursor, "to_polars", None)
            if callable(to_polars_fn):
                return to_polars_fn()
            return self._unnest_polars_arrow_result(pl, pl.from_arrow(self))
        view = self._validated_buffer_view()
        if len(view) > 0:
            self._ensure_native_ipc_cursor()
            pl = ensure_module("polars", package="polars")
            return self._unnest_polars_arrow_result(pl, pl.from_arrow(self))
        pl = ensure_module("polars", package="polars")
        cols = self._columns or tuple(f"col_{i}" for i in range(len(self._rows[0]) if self._rows else 0))
        pydict = {col: [r[idx] if idx < len(r) else None for r in self._rows] for idx, col in enumerate(cols)}
        return pl.DataFrame(pydict)

    def to_pylist(self) -> list[dict[str, Any]]:
        """Convert the cursor rows into a list of dictionaries."""
        self._check_not_released()
        pa = import_optional("pyarrow")
        if self._shm_cursor is not None:
            if pa is not None:
                tbl = self.to_arrow_table()
                to_pylist_fn: Callable[[], Any] | None = getattr(tbl, "to_pylist", None)
                if callable(to_pylist_fn):
                    res: list[dict[str, Any]] = to_pylist_fn()
                    if res or not self._rows:
                        return res
            else:
                native_to_pylist_fn: Callable[[], Any] | None = getattr(self._shm_cursor, "to_pylist", None)
                if callable(native_to_pylist_fn):
                    native_res: list[dict[str, Any]] = native_to_pylist_fn()
                    if native_res or not self._rows:
                        return native_res
        else:
            view = self._validated_buffer_view()
            if len(view) > 0:
                if pa is not None:
                    tbl = self.to_arrow_table()
                    ipc_res: list[dict[str, Any]] = tbl.to_pylist()
                    if ipc_res or not self._rows:
                        return ipc_res
                elif self._rows:
                    native_cur = self._try_native_ipc_cursor()
                    if native_cur is not None:
                        opt_res: list[dict[str, Any]] = native_cur.to_pylist()
                        if opt_res:
                            return opt_res
                else:
                    raw_res: list[dict[str, Any]] = self._ensure_native_ipc_cursor().to_pylist()
                    return raw_res
        return self._row_dicts()

    def _row_dicts(self) -> list[dict[str, Any]]:
        cols = self._columns or tuple(f"col_{i}" for i in range(len(self._rows[0]) if self._rows else 0))
        return [{col: (r[idx] if idx < len(r) else None) for idx, col in enumerate(cols)} for r in self._rows]

    def _result_cursor(self) -> NativeArrowCursor | None:
        """Keep IPC results native, including when a Python row cache is present."""
        self._check_not_released()
        shm_cursor = self._shm_cursor
        if isinstance(shm_cursor, NativeArrowCursor):
            return shm_cursor
        native_ipc = self._native_ipc_cursor
        if native_ipc is not None:
            return native_ipc
        if not self._validated_buffer_view():
            return None
        return self._ensure_native_ipc_cursor()

    def to_json_buffer(self, *, status: int = 200) -> RawJsonResponse:
        """Encode rows as a JSON array of objects for an HTTP response."""
        cursor = self._result_cursor()
        if cursor is not None:
            return cursor.to_json_buffer(status)
        return RawJsonResponse(encode_json_bytes(self._row_dicts()), status)

    def to_msgpack_buffer(self, *, status: int = 200) -> RawMsgPackResponse:
        """Encode rows as a MessagePack array of maps for an HTTP response."""
        cursor = self._result_cursor()
        if cursor is not None:
            return cursor.to_msgpack_buffer(status)
        return RawMsgPackResponse(encode_msgpack_bytes(self._row_dicts()), status)

    def to_structs[T](self, schema_type: type[T]) -> list[T]:
        """Construct one model per record using column names to bind fields."""
        cursor = self._result_cursor()
        if cursor is not None:
            return cursor.to_structs(schema_type)
        if not self._rows:
            return []
        return hydrate_rows_with_schema(self._rows, self.columns, schema_type)

    def release(self) -> bool:
        """Release any underlying native shared-memory region or anonymous mmap.

        The cached decoded table is dropped first so its buffers no longer export the mapping.
        """
        with self._lock:
            if self._released:
                return False
            self._released = True
            self._ipc_table_cache = None
            native_ipc = self._native_ipc_cursor
            shm_cursor = self._shm_cursor
            mmap_obj = self._mmap
            had_inline_backing = self._shm_anchor is not None or self._buffer is not None or bool(self._rows)
            self._shm_anchor = None
            self._buffer = None
            self._rows = []
            self._native_ipc_cursor = None
            self._shm_cursor = None
            self._mmap = None

        released = False
        has_native_backing = shm_cursor is not None or mmap_obj is not None or native_ipc is not None
        if native_ipc is not None:
            with contextlib.suppress(Exception):
                released = bool(native_ipc.release()) or released
        if shm_cursor is not None:
            release_fn = getattr(shm_cursor, "release", None)
            if callable(release_fn):
                with contextlib.suppress(Exception):
                    released = bool(release_fn()) or released
        if mmap_obj is not None:
            mmap_obj.close()
            released = True
        if not has_native_backing and had_inline_backing:
            released = True
        return released

    def close(self) -> bool:
        """Release any underlying native shared-memory region or anonymous mmap."""
        return self.release()

    @classmethod
    def from_rows(
        cls,
        rows: Sequence[Any],
        columns: Sequence[str] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
    ) -> "ArrowCursor":
        """Build an `ArrowCursor` from tabular rows, using SHM Arrow IPC when threshold is met."""
        if rows and isinstance(rows[0], Mapping):
            dict_rows = [dict(r) for r in rows]
            cols = tuple(columns) if columns is not None else tuple(dict_rows[0].keys())
            tuple_rows = [tuple(d.get(c) for c in cols) for d in dict_rows]
        else:
            tuple_rows = [tuple(r) for r in rows]
            if columns is not None:
                cols = tuple(columns)
            elif tuple_rows:
                cols = tuple(f"col_{i}" for i in range(len(tuple_rows[0])))
            else:
                cols = ()

        pa = import_optional("pyarrow")
        if pa is None:
            raise MissingDependencyError("pyarrow", install_package="pyarrow")
        pydict: dict[str, list[Any]] = {
            col: [r[idx] if idx < len(r) else None for r in tuple_rows] for idx, col in enumerate(cols)
        }
        table = pa.Table.from_pydict(pydict)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        ipc_buf = sink.getvalue()
        row_count = len(tuple_rows)

        use_shm = row_count >= threshold_rows or len(ipc_buf) >= 65_536
        if use_shm:
            with memoryview(ipc_buf) as ipc_view:
                shm_cursor_obj = NativeArrowCursor.write_ipc_to_shm(cls._next_shm_segment_name(), ipc_view, row_count)
            return cls(
                b"",
                rows=(),
                columns=cols,
                used_shm=True,
                shm_cursor=shm_cursor_obj,
                row_count=row_count,
            )

        return cls(
            ipc_buf.to_pybytes(),
            rows=(),
            columns=cols,
            used_shm=False,
            row_count=row_count,
        )

    def _check_not_released(self) -> None:
        """Raise `ValueError` when the cursor has already been released."""
        if self._released:
            msg = "ArrowCursor has been released"
            raise ValueError(msg)

    def _validated_buffer_view(self) -> memoryview:
        """Return `self.buffer_view()` while mapping invalid non-buffer inputs to `DataError`."""
        try:
            return self.buffer_view()
        except BufferError:
            raise
        except TypeError as exc:
            msg = f"ArrowCursor buffer is not a valid bytes-like object: {exc}"
            raise DataError(msg) from exc

    def _ensure_native_ipc_cursor(self) -> NativeArrowCursor:
        """Lazily construct and memoize a native `from_ipc_bytes` cursor over `self._buffer`."""
        self._check_not_released()
        cached = self._native_ipc_cursor
        if cached is not None:
            return cached
        with self._lock:
            self._check_not_released()
            if self._native_ipc_cursor is None:
                view = self._validated_buffer_view()
                self._native_ipc_cursor = _new_native_ipc_cursor(
                    view,
                    error_prefix="ArrowCursor buffer does not contain a valid Arrow IPC stream",
                )
            return self._native_ipc_cursor

    def _try_native_ipc_cursor(self) -> NativeArrowCursor | None:
        """Return a memoized native IPC cursor when `self._buffer` contains valid IPC bytes, else `None`."""
        cached = self._native_ipc_cursor
        if cached is not None and not self._released:
            return cached
        with self._lock:
            if self._released:
                return None
            if self._native_ipc_cursor is not None:
                return self._native_ipc_cursor
            with contextlib.suppress(DataError, BufferError):
                view = self._validated_buffer_view()
                if len(view) == 0:
                    return None
                self._native_ipc_cursor = _new_native_ipc_cursor(
                    view,
                    error_prefix="ArrowCursor buffer does not contain a valid Arrow IPC stream",
                )
            return self._native_ipc_cursor

    @staticmethod
    def _next_shm_segment_name() -> str:
        """Return a unique POSIX shared-memory segment name for `VTBARROW` frames."""
        global _SHM_SEQ_COUNTER
        with _SHM_SEQ_LOCK:
            _SHM_SEQ_COUNTER += 1
            seq = _SHM_SEQ_COUNTER
        return f"/vtb-arrow-{os.getpid()}-{seq}"

    @staticmethod
    def _columnar_source(data: Any) -> Any:
        """Return a `pyarrow.Table` or `RecordBatch` view of `data` for column-wise row extraction.

        Returns `None` for inputs without a decodable Arrow representation, and for cursors whose
        IPC payload is empty while buffered row tuples exist, matching `to_pylist()` precedence.
        """
        if isinstance(data, ArrowCursor):
            ipc_table = data._ipc_table()
            if ipc_table is None or (ipc_table.num_rows == 0 and data._rows):
                return None
            return ipc_table
        pa = import_optional("pyarrow")
        if pa is not None and isinstance(data, (pa.Table, pa.RecordBatch)):
            return data
        return None

    @staticmethod
    def _table_to_rows_and_cols(
        data: Any,
        columns: Sequence[str] | None = None,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Extract tuple rows and column names from a PyArrow Table, ArrowCursor, Polars DataFrame, or row sequence.

        Arrow tables, record batches, and IPC-backed cursors are transposed column-wise (one
        `to_pylist()` per selected column zipped into row tuples) instead of allocating a dictionary
        per row; requested columns absent from the schema yield `None` values. Duplicate field names
        (for example from SQL joins) collapse to one column whose values come from the last field
        with that name, matching `pyarrow.Table.to_pylist()` dictionaries.
        """
        table = ArrowCursor._columnar_source(data)
        if table is not None:
            index = {name: position for position, name in enumerate(table.column_names)}
            cols = tuple(columns) if columns is not None else tuple(index)
            num_rows = table.num_rows
            if num_rows == 0 or not cols:
                return [], cols
            column_values = (table.column(index[c]).to_pylist() if c in index else [None] * num_rows for c in cols)
            return list(zip(*column_values, strict=True)), cols
        to_pylist_fn: Callable[[], Sequence[Mapping[str, Any]]] | None = getattr(data, "to_pylist", None)
        to_dicts_fn: Callable[[], Sequence[Mapping[str, Any]]] | None = getattr(data, "to_dicts", None)
        pylist: Sequence[Mapping[str, Any]]
        if isinstance(data, ArrowCursor):
            pylist = data.to_pylist()
        elif callable(to_pylist_fn):
            pylist = to_pylist_fn()
        elif callable(to_dicts_fn):
            pylist = to_dicts_fn()
        elif isinstance(data, Sequence) and not isinstance(data, (str, bytes, bytearray)):
            if not data:
                return [], tuple(columns or ())
            if isinstance(data[0], Mapping):
                pylist = [dict(r) for r in data]
            else:
                tuple_rows = [tuple(r) for r in data]
                cols = tuple(columns) if columns is not None else tuple(f"col_{i}" for i in range(len(tuple_rows[0])))
                return tuple_rows, cols
        else:
            return [], tuple(columns or ())

        if not pylist:
            fallback_cols = (
                tuple(columns)
                if columns is not None
                else (tuple(data.columns) if isinstance(data, ArrowCursor) else ())
            )
            return [], fallback_cols
        cols = tuple(columns) if columns is not None else tuple(pylist[0].keys())
        return [tuple(d.get(c) for c in cols) for d in pylist], cols

    @staticmethod
    def _unnest_polars_arrow_result(pl: Any, out: Any) -> Any:
        """Unpack struct-typed `polars.Series` results from `polars.from_arrow` into a `polars.DataFrame`."""
        series_cls = getattr(pl, "Series", None)
        if isinstance(series_cls, type) and isinstance(out, series_cls):
            series_out: Any = out
            return series_out.struct.unnest()
        return out

    def _ipc_table(self) -> Any:
        """Return the memoized `pyarrow.Table` for the native SHM cursor or IPC buffer.

        Returns `None` when the payload is not Arrow IPC; only successful decodes are cached.
        """
        cached = self._ipc_table_cache
        if cached is not None:
            return cached
        with self._lock:
            if self._released:
                return None
            if self._ipc_table_cache is None:
                self._ipc_table_cache = self._decode_ipc_table()
            return self._ipc_table_cache

    def _decode_ipc_table(self) -> Any:
        """Decode the native SHM cursor or IPC buffer into a `pyarrow.Table`, or return `None` when not Arrow IPC."""
        pa = import_optional("pyarrow")
        if pa is None:
            return None
        if self._shm_cursor is not None:
            to_table_fn = getattr(self._shm_cursor, "to_arrow_table", None)
            if callable(to_table_fn):
                with contextlib.suppress(pa.ArrowException, TypeError, ValueError, OSError, RuntimeError, BufferError):
                    return to_table_fn()
        with contextlib.suppress(pa.ArrowException, TypeError, ValueError, OSError, RuntimeError, BufferError):
            view = self.buffer_view()
            if len(view) == 0:
                return None
            return pa.ipc.open_stream(pa.py_buffer(view)).read_all()
        return None


def write_arrow_shm(table: Any) -> memoryview:
    """Serialize a PyArrow Table, RecordBatch, ArrowCursor, or row sequence into a shared-memory Arrow IPC buffer."""
    pa = ensure_module("pyarrow", package="pyarrow")

    if isinstance(table, (bytes, bytearray, memoryview)):
        payload = bytes(table)
        if len(payload) == 0:
            msg = "Arrow IPC payload cannot be empty"
            raise DataError(msg)
        try:
            pa.ipc.open_stream(pa.py_buffer(payload)).read_all()
        except (pa.ArrowException, TypeError, ValueError, OSError, RuntimeError, BufferError) as exc:
            msg = f"Payload is not a valid Arrow IPC stream: {exc}"
            raise DataError(msg) from exc
    elif hasattr(table, "schema") and (hasattr(table, "to_batches") or isinstance(table, pa.RecordBatch)):
        sink = pa.BufferOutputStream()
        try:
            with pa.ipc.new_stream(sink, table.schema) as writer:
                if hasattr(table, "to_batches"):
                    writer.write_table(table)
                else:
                    writer.write_batch(table)
        except (pa.ArrowException, TypeError, ValueError, OSError) as exc:
            msg = f"Failed to serialize Arrow object to IPC stream: {exc}"
            raise DataError(msg) from exc
        buf = sink.getvalue()
        view = memoryview(buf)
        region = mmap.mmap(-1, max(4096, len(view)))
        region[: len(view)] = view
        return memoryview(region)[: len(view)]
    elif isinstance(table, ArrowCursor):
        view = table.buffer_view()
        if len(view) > 0:
            table.to_arrow_table()
            return view
        return write_arrow_shm(table.to_arrow_table())
    elif isinstance(table, Sequence) and not isinstance(table, (str, bytes, bytearray)):
        try:
            cur = ArrowCursor.from_rows(table, threshold_rows=1)
        except (pa.ArrowException, TypeError, ValueError) as exc:
            msg = f"Cannot serialize sequence to Arrow IPC shared memory: {exc}"
            raise DataError(msg) from exc
        return cur.buffer_view()
    else:
        msg = f"Unsupported Arrow SHM payload type: {type(table).__name__}"
        raise DataError(msg)

    region = mmap.mmap(-1, max(4096, len(payload)))
    region[: len(payload)] = payload
    return memoryview(region)[: len(payload)]


def read_arrow_shm(region: Any, length: int | None = None) -> ArrowCursor:
    """Wrap a shared-memory Arrow IPC buffer or memoryview in a zero-copy `ArrowCursor`.

    Accepts raw offset-0 Arrow IPC streams and `VTBARROW` frames (8-byte magic, `u64` little-endian
    payload length, payload). When `pyarrow` is installed, Arrow buffers are decoded lazily over
    `pa.py_buffer(payload_view)`; otherwise `vertebra._vertebra.ArrowCursor.from_ipc_bytes`
    validates the stream eagerly while preserving `(region, raw_view, payload_view)` zero-copy views.

    The returned cursor holds a buffer export of the caller's region. Closing an `mmap` region,
    or leaving a `with mmap.mmap(...)` block, while the cursor (or a table decoded from it) is
    alive raises `BufferError`; release the cursor and drop decoded tables first.

    Raises:
        ValueError: When a `VTBARROW` header is shorter than `16` bytes or declares a payload
            longer than the region.
        DataError: When the payload is empty or not a valid Arrow IPC stream.
    """
    if isinstance(region, ArrowCursor):
        return region
    if is_shm_arrow_buffer(region):
        return ArrowCursor(region, used_shm=True, shm_cursor=region)
    try:
        raw_view = memoryview(region).cast("B")
    except TypeError as exc:
        msg = f"Shared-memory Arrow region must support the buffer protocol: {exc}"
        raise DataError(msg) from exc
    if length is not None:
        raw_view = raw_view[:length]
    payload_view = raw_view
    if raw_view[: len(_VTBARROW_MAGIC)].tobytes() == _VTBARROW_MAGIC:
        if len(raw_view) < _VTBARROW_HEADER_SIZE:
            msg = f"VTBARROW frame of {len(raw_view)} bytes is shorter than its {_VTBARROW_HEADER_SIZE}-byte header"
            raise ValueError(msg)
        byte_len = int.from_bytes(raw_view[len(_VTBARROW_MAGIC) : _VTBARROW_HEADER_SIZE], "little")
        frame_end = _VTBARROW_HEADER_SIZE + byte_len
        if frame_end > len(raw_view):
            msg = f"VTBARROW frame declares {frame_end} bytes but the region holds {len(raw_view)}"
            raise ValueError(msg)
        payload_view = raw_view[_VTBARROW_HEADER_SIZE:frame_end]
    if len(payload_view) == 0:
        msg = "Shared-memory Arrow region is empty"
        raise DataError(msg)
    anchor = (region, raw_view, payload_view)
    pa = import_optional("pyarrow")
    if pa is not None:
        try:
            schema = pa.ipc.open_stream(pa.py_buffer(payload_view)).schema
        except (pa.ArrowException, TypeError, ValueError, OSError, RuntimeError, BufferError) as exc:
            msg = f"Shared-memory region does not contain a valid Arrow IPC stream: {exc}"
            raise DataError(msg) from exc
        return ArrowCursor(payload_view, columns=schema.names, used_shm=True, shm_anchor=anchor)
    native_cur = _new_native_ipc_cursor(
        payload_view,
        error_prefix="Shared-memory region does not contain a valid Arrow IPC stream",
    )
    cursor = ArrowCursor(
        payload_view,
        columns=native_cur.columns,
        used_shm=True,
        shm_anchor=anchor,
        row_count=native_cur.row_count,
    )
    cursor._native_ipc_cursor = native_cur
    return cursor


def validate_arrow_load_target(
    table_name: str,
    columns: Sequence[str] | None,
    *,
    validate_table: bool = True,
    allow_dots: bool = True,
    column_field: str = "column",
) -> list[str] | None:
    """Validate destination table and optional column identifiers for Arrow bulk loads."""
    if validate_table:
        validate_identifier(table_name, "table_name", allow_dots=allow_dots)
    if columns is None:
        return None
    col_list = [str(col) for col in columns]
    for col in col_list:
        validate_identifier(col, column_field, allow_dots=False)
    return col_list


def prepare_arrow_bulk_payload(
    data: Any,
    col_list: list[str] | None,
    *,
    column_field: str = "column",
    unwrap_cursor: bool = False,
    shm_only_cursor: bool = False,
    check_empty_bytes: bool = False,
    check_num_rows: bool = True,
) -> tuple[bool, Any]:
    """Validate schema names, detect empty inputs, and optionally unwrap ``ArrowCursor`` buffers."""
    if check_empty_bytes and isinstance(data, (bytes, bytearray, memoryview)) and len(data) == 0:
        return True, None
    schema = getattr(data, "schema", None)
    if schema is not None and col_list is None:
        for field_name in getattr(schema, "names", ()):
            validate_identifier(str(field_name), column_field, allow_dots=False)
    if check_num_rows:
        num_rows = getattr(data, "num_rows", None)
        if isinstance(num_rows, int) and not isinstance(num_rows, bool) and num_rows == 0:
            return True, None
    if unwrap_cursor and isinstance(data, ArrowCursor) and (not shm_only_cursor or data.used_shm):
        return False, data.buffer_view()
    return False, data


def is_arrow_bulk_input(data: Any) -> bool:
    """Return `True` when `data` is an Arrow C Data Interface producer, `ArrowCursor`, or IPC buffer."""
    if isinstance(data, (ArrowCursor, bytes, bytearray, memoryview)):
        return True
    if hasattr(data, "__arrow_c_stream__") or hasattr(data, "__arrow_c_array__"):
        return True
    if type(data).__name__ == "PyCapsule":
        return True
    return (
        isinstance(data, tuple)
        and len(data) == 2
        and type(data[0]).__name__ == "PyCapsule"
        and type(data[1]).__name__ == "PyCapsule"
    )


_SHM_SEQ_LOCK = threading.Lock()
_SHM_SEQ_COUNTER = 0
_VTBARROW_MAGIC: Final[bytes] = b"VTBARROW"
_VTBARROW_HEADER_SIZE: Final[int] = 16


def _new_native_ipc_cursor(payload: Buffer, *, error_prefix: str) -> NativeArrowCursor:
    """Validate and construct a native `vertebra._vertebra.ArrowCursor` over raw Arrow IPC bytes."""
    try:
        return NativeArrowCursor.from_ipc_bytes(payload)
    except (TypeError, ValueError, OSError, RuntimeError, BufferError) as exc:
        msg = f"{error_prefix}: {exc}"
        raise DataError(msg) from exc


class ArrowStreamView:
    """Thin adapter exposing a raw `arrow_array_stream` `PyCapsule` via `__arrow_c_stream__`."""

    __slots__ = ("_capsule",)

    def __init__(self, capsule: Any) -> None:
        self._capsule = capsule

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        return self._capsule


class ArrowArrayView:
    """Thin adapter exposing a raw `(arrow_schema, arrow_array)` capsule pair via `__arrow_c_array__`."""

    __slots__ = ("_capsules",)

    def __init__(self, capsules: tuple[Any, Any]) -> None:
        self._capsules = capsules

    def __arrow_c_array__(self, requested_schema: Any = None) -> tuple[Any, Any]:
        return self._capsules


def hydrate_rows_with_schema(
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
            plan = TypeCodecRegistry.compile(schema_type)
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


table_to_rows_and_cols = ArrowCursor._table_to_rows_and_cols
