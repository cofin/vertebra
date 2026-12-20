"""Unit tests for ArrowCursor, Arrow IPC SHM zero-copy helpers, and bulk input classification."""

import concurrent.futures
import gc
import importlib.util
import mmap
import os
import struct
import subprocess
import sys
import textwrap
import threading
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

import msgspec
import pyarrow as pa
import pytest

import vertebra
import vertebra._vertebra as native_vertebra
import vertebra.db as db_pkg
import vertebra.db.adapters.duckdb as db_duckdb_mod
import vertebra.db.adapters.mssql as db_mssql_mod
import vertebra.db.adapters.mysql as db_mysql_mod
import vertebra.db.adapters.oracle as db_oracle_mod
import vertebra.db.adapters.postgres as db_postgres_mod
import vertebra.db.adapters.sqlite as db_sqlite_mod
import vertebra.db.arrow as db_arrow_mod
from tests._support import settle
from tests.unit.shm_test_support import shm_exists, unique_shm_name
from vertebra._vertebra import ArrowCursor as NativeArrowCursor
from vertebra.db import (
    ArrowCursor,
)
from vertebra.db import arrow as arrow_module
from vertebra.db.adapters.duckdb import (
    AsyncDuckDBDriver,
    SyncDuckDBDriver,
)
from vertebra.db.adapters.mssql import (
    AsyncMSSQLDriver,
    SyncMSSQLDriver,
)
from vertebra.db.arrow import _hydrate_rows_with_schema, _rows_to_dicts, read_arrow_shm, write_arrow_shm
from vertebra.db.driver import DataError
from vertebra.typing import (
    MissingDependencyError,
    reset_dependency_cache,
)
from vertebra.utils import module_loader as module_loader_module

_DUCKDB_SKIP_REASON = "vertebra.db.adapters.duckdb._native native extension is not built"


def test_native_arrow_cursor_pep3118_zero_copy_survives_shm_unlink() -> None:
    """Verify PEP 3118 memoryview and ArrowCursor.to_pyarrow() survive cursor.release() unlink."""
    batch_a = pa.RecordBatch.from_pydict({"id": [1, 2], "name": ["alpha", "beta"]})
    batch_b = pa.RecordBatch.from_pydict({"id": [3, 4], "name": ["gamma", "delta"]})
    table = pa.Table.from_batches([batch_a, batch_b])
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_batch(batch_a)
        writer.write_batch(batch_b)
    ipc_bytes = sink.getvalue().to_pybytes()

    shm_name = unique_shm_name("pep3118")
    cursor = NativeArrowCursor.write_ipc_to_shm(shm_name, ipc_bytes, 4)
    assert cursor.row_count == 4
    assert cursor.byte_len == len(ipc_bytes)

    mv = memoryview(cursor)
    view = cursor.buffer_view()
    pyarrow_table = cursor.to_pyarrow()
    arrow_table = cursor.to_arrow_table()
    assert mv.readonly
    assert len(mv) == len(ipc_bytes)
    assert bytes(view) == ipc_bytes

    assert cursor.release() is True
    assert cursor.release() is False

    decoded_from_mv = pa.ipc.open_stream(pa.py_buffer(mv)).read_all()
    assert decoded_from_mv.to_pylist() == [
        {"id": 1, "name": "alpha"},
        {"id": 2, "name": "beta"},
        {"id": 3, "name": "gamma"},
        {"id": 4, "name": "delta"},
    ]
    assert pyarrow_table.to_pylist() == decoded_from_mv.to_pylist()
    assert arrow_table.num_rows == 4
    with pytest.raises(ValueError, match="released"):
        cursor.to_pyarrow()
    with pytest.raises(ValueError, match="released"):
        cursor.to_arrow_table()
    del decoded_from_mv, pyarrow_table, arrow_table
    mv.release()
    view.release()


def test_unified_db_arrow_cursor_identity_and_native_delegation() -> None:
    """Verify vertebra.db.ArrowCursor identity across drivers and native _vertebra.ArrowCursor delegation."""
    assert db_pkg.ArrowCursor is db_arrow_mod.ArrowCursor
    assert db_postgres_mod.ArrowCursor is db_pkg.ArrowCursor
    assert db_duckdb_mod.ArrowCursor is db_pkg.ArrowCursor
    assert db_mysql_mod.ArrowCursor is db_pkg.ArrowCursor
    assert db_oracle_mod.ArrowCursor is db_pkg.ArrowCursor
    assert db_sqlite_mod.ArrowCursor is db_pkg.ArrowCursor
    assert db_mssql_mod.ArrowCursor is db_pkg.ArrowCursor

    tbl = pa.Table.from_pydict({"k": [10, 20, 30], "v": ["x", "y", "z"]})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, tbl.schema) as writer:
        writer.write_table(tbl)
    raw_ipc = sink.getvalue().to_pybytes()

    native_cur = NativeArrowCursor.write_ipc_to_shm(unique_shm_name("wrap"), raw_ipc, 3)
    with db_pkg.ArrowCursor(native_cur) as wrapped:
        assert wrapped.used_shm is True
        assert len(wrapped) == 3
        assert wrapped.row_count == 3
        assert bytes(wrapped.buffer_view()) == raw_ipc
        assert wrapped.to_pyarrow().num_rows == 3
        assert wrapped.to_arrow_table().num_rows == 3
        assert wrapped.to_pylist() == [
            {"k": 10, "v": "x"},
            {"k": 20, "v": "y"},
            {"k": 30, "v": "z"},
        ]


def _arrow_ipc_stream_bytes(table: pa.Table) -> bytes:
    """Serialize `table` into a complete Arrow IPC stream."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return bytes(sink.getvalue().to_pybytes())


def _raise_on_row_materialization(*_args: Any, **_kwargs: Any) -> Any:
    """Fail when a code path materializes per-row dictionaries."""
    raise AssertionError("per-row to_pylist() materialization is not allowed on this path")


@pytest.mark.parametrize("framing", ["raw_ipc", "vtbarrow_header"])
def test_read_arrow_shm_zero_copy_lazy_len_survives_dropped_region(
    framing: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`read_arrow_shm` maps Arrow buffers directly over the SHM region and keeps it alive after the caller drops it."""
    table = pa.Table.from_pydict({"id": [1, 2, 3], "name": ["a", "b", "c"]})
    ipc_bytes = _arrow_ipc_stream_bytes(table)
    region: Any
    if framing == "vtbarrow_header":
        mapping = mmap.mmap(-1, 4096)
        mapping[:8] = b"VTBARROW"
        mapping[8:16] = struct.pack("<Q", len(ipc_bytes))
        mapping[16 : 16 + len(ipc_bytes)] = ipc_bytes
        region = memoryview(mapping)
        payload_offset = 16
        del mapping
    else:
        region = write_arrow_shm(table)
        payload_offset = 0
    region_address = pa.py_buffer(region).address
    region_size = len(region)

    cursor = read_arrow_shm(region)
    del region
    gc.collect()

    assert pa.py_buffer(cursor.buffer_view()).address == region_address + payload_offset
    assert len(cursor.buffer_view()) == len(ipc_bytes)
    monkeypatch.setattr(db_arrow_mod.ArrowCursor, "to_pylist", _raise_on_row_materialization)
    assert len(cursor) == table.num_rows
    assert cursor.row_count == table.num_rows
    assert cursor._rows == []
    monkeypatch.undo()

    decoded = cursor.to_pyarrow()
    value_buffer_address = decoded.column("id").chunks[0].buffers()[1].address
    assert region_address <= value_buffer_address < region_address + region_size
    assert decoded.equals(table)
    assert cursor.to_pylist() == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}, {"id": 3, "name": "c"}]


def test_read_arrow_shm_rejects_truncated_vtbarrow_frame() -> None:
    """A `VTBARROW` header declaring more payload bytes than the region holds raises `ValueError`."""
    ipc_bytes = _arrow_ipc_stream_bytes(pa.Table.from_pydict({"id": [1]}))
    frame = b"VTBARROW" + struct.pack("<Q", len(ipc_bytes) + 1) + ipc_bytes
    with pytest.raises(ValueError, match="VTBARROW"):
        read_arrow_shm(memoryview(frame))


def test_read_arrow_shm_empty_ipc_table_reports_zero_rows_and_schema() -> None:
    """A `0`-row Arrow IPC stream yields `len(cursor) == 0` and schema-derived column names."""
    empty = pa.table({"id": pa.array([], pa.int64()), "name": pa.array([], pa.string())})
    cursor = read_arrow_shm(_arrow_ipc_stream_bytes(empty))
    assert len(cursor) == 0
    assert db_arrow_mod._table_to_rows_and_cols(cursor) == ([], ("id", "name"))


@pytest.mark.parametrize(
    ("table", "columns", "expected"),
    [
        (
            pa.table({"id": pa.array([], pa.int64()), "name": pa.array([], pa.string())}),
            None,
            ([], ("id", "name")),
        ),
        (
            pa.Table.from_pydict({"id": [1, 2, 3], "name": ["a", "b", "c"]}),
            None,
            ([(1, "a"), (2, "b"), (3, "c")], ("id", "name")),
        ),
        (pa.table({}), None, ([], ())),
        (
            pa.Table.from_pydict({"id": [1, 2], "name": ["a", "b"]}),
            ("name", "missing", "id"),
            ([("a", None, 1), ("b", None, 2)], ("name", "missing", "id")),
        ),
        (
            pa.RecordBatch.from_pydict({"id": [7, 8], "name": ["x", "y"]}),
            None,
            ([(7, "x"), (8, "y")], ("id", "name")),
        ),
    ],
    ids=["empty-typed", "populated", "zero-columns", "column-subset", "record-batch"],
)
def test_table_to_rows_and_cols_transposes_arrow_tables_columnar(
    table: Any, columns: tuple[str, ...] | None, expected: tuple[list[tuple[Any, ...]], tuple[str, ...]]
) -> None:
    """`_table_to_rows_and_cols` returns tuple rows and column names for Arrow tables and record batches."""
    assert db_arrow_mod._table_to_rows_and_cols(table, columns) == expected


def test_table_to_rows_and_cols_reads_ipc_cursor_without_row_dicts(monkeypatch: pytest.MonkeyPatch) -> None:
    """An IPC-backed `ArrowCursor` converts column-wise without calling `ArrowCursor.to_pylist()`."""
    table = pa.Table.from_pydict({"id": [1, 2, 3], "name": ["a", "b", "c"]})
    cursor = read_arrow_shm(write_arrow_shm(table))
    monkeypatch.setattr(db_arrow_mod.ArrowCursor, "to_pylist", _raise_on_row_materialization)
    assert db_arrow_mod._table_to_rows_and_cols(cursor) == ([(1, "a"), (2, "b"), (3, "c")], ("id", "name"))


def test_table_to_rows_and_cols_collapses_duplicate_join_columns_to_last_field() -> None:
    """Duplicate field names from SQL joins resolve to the last field, matching `Table.to_pylist()` dictionaries."""
    table = pa.Table.from_arrays(
        [pa.array([1, 2]), pa.array(["a", "b"]), pa.array([10, 20])], names=["id", "name", "id"]
    )
    rows, cols = db_arrow_mod._table_to_rows_and_cols(table)
    assert (rows, cols) == ([(10, "a"), (20, "b")], ("id", "name"))
    assert [dict(zip(cols, row, strict=True)) for row in rows] == table.to_pylist()
    assert db_arrow_mod._table_to_rows_and_cols(table, ("name", "id")) == ([("a", 10), ("b", 20)], ("name", "id"))


def test_arrow_cursor_decodes_ipc_stream_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """`len()`, `to_arrow_table()`, `to_pylist()`, and row extraction share one decoded IPC table."""
    table = pa.Table.from_pydict({"id": [1, 2, 3], "name": ["a", "b", "c"]})
    cursor = read_arrow_shm(_arrow_ipc_stream_bytes(table))
    opened: list[Any] = []
    original_open_stream = pa.ipc.open_stream

    def counting_open_stream(source: Any, *args: Any, **kwargs: Any) -> Any:
        opened.append(source)
        return original_open_stream(source, *args, **kwargs)

    monkeypatch.setattr(pa.ipc, "open_stream", counting_open_stream)
    assert len(cursor) == 3
    assert cursor.to_arrow_table().equals(table)
    assert cursor.to_pylist() == table.to_pylist()
    assert db_arrow_mod._table_to_rows_and_cols(cursor) == ([(1, "a"), (2, "b"), (3, "c")], ("id", "name"))
    assert len(opened) == 1


@pytest.mark.parametrize(
    ("mode", "driver_cls"),
    [
        pytest.param("sync", SyncMSSQLDriver, id="mssql-sync"),
        pytest.param("sync", SyncDuckDBDriver, id="duckdb-sync"),
        pytest.param("async", AsyncMSSQLDriver, id="mssql-async"),
        pytest.param("async", AsyncDuckDBDriver, id="duckdb-async"),
    ],
)
@pytest.mark.parametrize(
    ("table_name", "columns"),
    [
        ("items; DROP TABLE items--", ("id", "label")),
        ("items", ("id", "label) VALUES (1, 'x');--")),
        ("schema..items", ("id",)),
        ("items", ("schema.col",)),
    ],
    ids=["unsafe-table", "unsafe-column", "empty-dot-table", "dotted-column"],
)
async def test_enterprise_and_olap_load_from_arrow_rejects_unsafe_identifiers(
    mode: Literal["sync", "async"],
    driver_cls: type[Any],
    table_name: str,
    columns: tuple[str, ...],
) -> None:
    """Sync and async MSSQL and DuckDB drivers reject unsafe table and column identifiers."""
    if driver_cls in {SyncDuckDBDriver, AsyncDuckDBDriver}:
        pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    driver = driver_cls()
    try:
        with pytest.raises(ValueError, match="Invalid"):
            await settle(mode, driver.load_from_arrow(table_name, [{"id": 1, "label": "ok"}], columns=columns))
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("threshold_rows", [1, 256])
@pytest.mark.parametrize(
    ("rows", "columns", "expected"),
    [
        ([(1, "a")], ["id", "name"], [{"id": 1, "name": "a"}]),
        ([(1, "a")], None, [{"col_0": 1, "col_1": "a"}]),
        ([{"id": 1}], None, [{"id": 1}]),
        ([], None, []),
        ([], ["id"], []),
    ],
)
def test_arrow_cursor_rows_are_real_ipc(
    rows: list[Any], columns: list[str] | None, expected: list[dict[str, Any]], threshold_rows: int
) -> None:
    """Threshold selection preserves real IPC, values, schema and retained views."""
    cursor = ArrowCursor.from_rows(rows, columns, threshold_rows=threshold_rows)
    view = cursor.buffer_view()
    try:
        table = pa.ipc.open_stream(view).read_all()
        assert table.to_pylist() == expected
        assert cursor.to_pylist() == expected
        assert cursor.to_arrow_table().equals(table)
        assert cursor.num_rows == len(rows)
        assert cursor.used_shm is (len(rows) >= threshold_rows)
        if columns is not None:
            assert table.column_names == columns
        cursor.release()
        assert pa.ipc.open_stream(view).read_all().equals(table)
        assert cursor.release() is False
        del table
    finally:
        cursor.close()
        view.release()


@pytest.mark.skipif(os.name != "posix", reason="POSIX named allocation contract")
def test_arrow_cursor_propagates_real_named_allocation_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Required SHM cannot silently become an anonymous mapping after native failure."""
    monkeypatch.setattr(ArrowCursor, "_next_shm_segment_name", staticmethod(lambda: "/bad/nested/seg"))
    with pytest.raises(RuntimeError, match="/bad/nested/seg"):
        ArrowCursor.from_rows([{"id": 1}], threshold_rows=1)


def test_arrow_cursor_requires_optional_dependencies(monkeypatch: pytest.MonkeyPatch) -> None:
    """IPC serialization from rows requires optional pyarrow."""
    arrow_mod_any: Any = arrow_module
    original = arrow_mod_any.import_optional
    monkeypatch.setattr(arrow_module, "import_optional", lambda name: None if name == "pyarrow" else original(name))
    with pytest.raises(MissingDependencyError, match="pyarrow"):
        ArrowCursor.from_rows([{"id": 1}], threshold_rows=1)


@pytest.mark.parametrize(
    ("operation", "missing_modules", "expected_match"),
    [
        ("to_arrow_table", ("pyarrow",), "pyarrow"),
        ("to_polars", ("polars",), "polars"),
        ("write_arrow_shm", ("pyarrow",), "pyarrow"),
    ],
)
def test_arrow_helpers_require_optional_dependencies(
    operation: str,
    missing_modules: tuple[str, ...],
    expected_match: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Arrow conversion helpers fail loudly with MissingDependencyError when optional codecs are absent."""
    table = pa.Table.from_pydict({"id": [1], "name": ["alpha"]})
    ipc_bytes = arrow_module.write_arrow_shm(table)
    cursor = arrow_module.read_arrow_shm(ipc_bytes)

    original = module_loader_module.import_optional
    missing_set = set(missing_modules)
    monkeypatch.setattr(
        module_loader_module,
        "import_optional",
        lambda name: None if name in missing_set else original(name),
    )
    monkeypatch.setattr(
        arrow_module,
        "import_optional",
        lambda name: None if name in missing_set else original(name),
    )

    with pytest.raises(MissingDependencyError, match=expected_match):
        if operation == "to_arrow_table":
            cursor.to_arrow_table()
        elif operation == "to_polars":
            cursor.to_polars()
        else:
            arrow_module.write_arrow_shm(table)


@pytest.mark.parametrize("source_kind", ["raw_ipc_cursor", "read_arrow_shm"])
def test_arrow_helpers_succeed_without_pyarrow(
    source_kind: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ArrowCursor and read_arrow_shm decode schemas, streams, Polars frames, and dicts without pyarrow."""
    table = pa.Table.from_pydict({"id": [1, 2], "name": ["alpha", "beta"]})
    ipc_view = arrow_module.write_arrow_shm(table)
    raw_bytes = bytes(ipc_view)
    has_polars = importlib.util.find_spec("polars") is not None

    monkeypatch.setitem(sys.modules, "pyarrow", None)
    reset_dependency_cache("pyarrow")
    try:
        cursor = ArrowCursor(raw_bytes) if source_kind == "raw_ipc_cursor" else arrow_module.read_arrow_shm(ipc_view)
        assert len(cursor) == 2
        assert cursor.columns == ["id", "name"]
        assert cursor.to_pylist() == [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]
        assert cursor.__arrow_c_schema__() is not None
        assert cursor.__arrow_c_stream__() is not None
        if has_polars:
            assert cursor.to_polars().to_dicts() == [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]
    finally:
        monkeypatch.undo()
        reset_dependency_cache("pyarrow")


@pytest.mark.parametrize(
    ("operation", "payload"),
    [
        ("to_arrow_table", b"not-arrow"),
        ("to_arrow_table", b'[{"a":1}]'),
        ("to_polars", b"not-arrow"),
        ("to_polars", b'[{"a":1}]'),
        ("write_arrow_shm", b"not-arrow"),
        ("write_arrow_shm", b'[{"a":1}]'),
        ("write_arrow_shm", b""),
        ("write_arrow_shm", {"a": 1}),
        ("write_arrow_shm", "not-arrow"),
        ("read_arrow_shm", b"not-arrow"),
        ("read_arrow_shm", b'[{"a":1}]'),
        ("read_arrow_shm", b""),
        ("read_arrow_shm", b"VTBARROW" + b"\x00" * 8),
    ],
)
def test_arrow_helpers_reject_non_ipc_payloads(operation: str, payload: Any) -> None:
    """Arrow conversion and SHM helpers raise DataError on non-IPC payloads instead of falling back to JSON or self."""
    with pytest.raises(DataError):
        if operation == "to_arrow_table":
            ArrowCursor(payload).to_arrow_table()
        elif operation == "to_polars":
            ArrowCursor(payload).to_polars()
        elif operation == "write_arrow_shm":
            arrow_module.write_arrow_shm(payload)
        else:
            arrow_module.read_arrow_shm(payload)


def test_arrow_cursor_empty_buffer_constructs_from_rows_and_polars_roundtrip() -> None:
    """Empty-buffer cursors materialize from buffered rows while valid IPC round-trips to Arrow and Polars."""
    row_cursor = ArrowCursor(b"", rows=[(1, "alpha")], columns=["id", "name"])
    row_table = row_cursor.to_arrow_table()
    assert row_table.to_pylist() == [{"id": 1, "name": "alpha"}]
    has_polars = importlib.util.find_spec("polars") is not None
    if has_polars:
        assert row_cursor.to_polars().to_dicts() == [{"id": 1, "name": "alpha"}]
    else:
        with pytest.raises(MissingDependencyError, match="polars"):
            row_cursor.to_polars()

    shm_view = arrow_module.write_arrow_shm(row_table)
    ipc_cursor = arrow_module.read_arrow_shm(shm_view)
    assert ipc_cursor.to_arrow_table().equals(row_table)
    if has_polars:
        assert ipc_cursor.to_polars().to_dicts() == [{"id": 1, "name": "alpha"}]
    else:
        with pytest.raises(MissingDependencyError, match="polars"):
            ipc_cursor.to_polars()


def test_arrow_cursor_inline_c_stream_exports_lazily_without_decoding_table() -> None:
    """Exporting __arrow_c_stream__ from an inline IPC buffer avoids eagerly decoding _ipc_table_cache."""
    table = pa.table({"id": [1, 2, 3], "label": ["a", "b", "c"]})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    cursor = ArrowCursor(sink.getvalue().to_pybytes())

    assert cursor._ipc_table_cache is None
    reader = pa.RecordBatchReader.from_stream(cursor)
    assert cursor._ipc_table_cache is None
    assert reader.read_all().equals(table)
    assert cursor._ipc_table_cache is None


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("bytes", True),
        ("bytearray", True),
        ("memoryview", True),
        ("table", True),
        ("record_batch", True),
        ("reader", True),
        ("stream_capsule", True),
        ("array_capsule", True),
        ("arrow_cursor", True),
        ("dict_list", False),
        ("tuple_list", False),
        ("plain_str", False),
    ],
)
def test_is_arrow_bulk_input_classification(kind: str, expected: bool) -> None:
    """Verify is_arrow_bulk_input accurately distinguishes Arrow producers and buffers from Python row sequences."""
    table = pa.table({"id": [1]})
    samples: dict[str, Any] = {
        "bytes": b"",
        "bytearray": bytearray(),
        "memoryview": memoryview(b""),
        "table": table,
        "record_batch": table.to_batches()[0],
        "reader": pa.RecordBatchReader.from_batches(table.schema, table.to_batches()),
        "stream_capsule": table.__arrow_c_stream__(),
        "array_capsule": table.to_batches()[0].__arrow_c_array__(),
        "arrow_cursor": ArrowCursor.from_rows([(1,)], columns=("id",)),
        "dict_list": [{"id": 1}],
        "tuple_list": [(1,)],
        "plain_str": "not-arrow",
    }
    assert arrow_module.is_arrow_bulk_input(samples[kind]) is expected


def test_arrow_cursor_from_shm_capsule_zero_copy_and_unlink_on_release() -> None:
    """Verify ArrowCursor._from_shm_capsule transfers zero-copy SHM ownership and unlinks on release."""
    payload = b"VTBARROW-CAPSULE-IPC-PAYLOAD-0123456789"
    shm_raw_name = unique_shm_name("cap")
    norm_name, byte_len, capsule = native_vertebra.ArrowCursor._allocate_shm_capsule(
        shm_raw_name,
        payload,
    )
    assert byte_len == len(payload)
    cursor = native_vertebra.ArrowCursor._from_shm_capsule(norm_name, byte_len, 3, capsule)
    assert cursor.shm_name == norm_name
    assert cursor.byte_len == len(payload)
    assert cursor.row_count == 3

    with pytest.raises(ValueError, match="consumed"):
        native_vertebra.ArrowCursor._from_shm_capsule(norm_name, byte_len, 3, capsule)

    mv = memoryview(cursor)
    assert mv.readonly is True
    assert bytes(mv) == payload

    assert cursor.release() is True
    if not norm_name.startswith("/tmp/"):
        assert not shm_exists(norm_name)
    assert bytes(mv) == payload
    assert cursor.release() is False
    mv.release()


@pytest.mark.parametrize(
    ("operation", "payload", "expected_exc"),
    [
        ("read_arrow_shm", b"VTBARROW123", ValueError),
        ("read_arrow_shm", b"VTBARROW" + (128).to_bytes(8, "little") + b"abc", ValueError),
        ("read_arrow_shm", b"not-arrow", DataError),
        ("read_arrow_shm", b'[{"id": 1}]', DataError),
        ("write_arrow_shm", b"not-arrow", DataError),
        ("write_arrow_shm", b'[{"id": 1}]', DataError),
        ("to_arrow_table", b"not-arrow", DataError),
        ("to_polars", b'[{"id": 1}]', DataError),
    ],
)
def test_arrow_cursor_and_shm_helpers_fail_loud(
    operation: str,
    payload: bytes,
    expected_exc: type[Exception],
) -> None:
    """ArrowCursor and SHM helpers reject truncated frames with ValueError and non-IPC payloads with DataError."""
    with pytest.raises(expected_exc):
        if operation == "read_arrow_shm":
            read_arrow_shm(payload)
        elif operation == "write_arrow_shm":
            write_arrow_shm(payload)
        elif operation == "to_arrow_table":
            ArrowCursor(payload).to_arrow_table()
        else:
            ArrowCursor(payload).to_polars()


@pytest.mark.parametrize(
    ("columns", "rows", "expected"),
    [
        (("c0",), [(1,), (2,)], [{"c0": 1}, {"c0": 2}]),
        (("c0", "c1"), [(1, "a"), (2, "b")], [{"c0": 1, "c1": "a"}, {"c0": 2, "c1": "b"}]),
        (("c0", "c1", "c2"), [(1, "a", True)], [{"c0": 1, "c1": "a", "c2": True}]),
        (("c0", "c1", "c2", "c3"), [(1, 2, 3, 4)], [{"c0": 1, "c1": 2, "c2": 3, "c3": 4}]),
        (("c0", "c1", "c2", "c3", "c4"), [(1, 2, 3, 4, 5)], [{"c0": 1, "c1": 2, "c2": 3, "c3": 4, "c4": 5}]),
        (
            ("c0", "c1", "c2", "c3", "c4", "c5"),
            [(1, 2, 3, 4, 5, 6)],
            [{"c0": 1, "c1": 2, "c2": 3, "c3": 4, "c4": 5, "c5": 6}],
        ),
        (("c0", "c1", "c2"), [(1,)], [{"c0": 1, "c1": None, "c2": None}]),
    ],
    ids=["1-col", "2-col", "3-col", "4-col", "5-col", "6-col", "ragged-row"],
)
def test_rows_to_dicts_unrolled_and_ragged_fallback(
    columns: tuple[str, ...],
    rows: list[tuple[Any, ...]],
    expected: list[dict[str, Any]],
) -> None:
    """_rows_to_dicts handles 1- to 5-column fast paths, wider rows, and ragged-row padding."""
    assert _rows_to_dicts(rows, columns) == expected
    assert _hydrate_rows_with_schema(rows, columns, dict) == expected


def test_arrow_wire_formats_across_batches() -> None:
    table = pa.table(
        {
            "number": [1, 2],
            "ok": [True, None],
            "amount": [1.25, 2.5],
            "word": ["café", "b"],
            "blob": [b"\x00\xff", b""],
            "day": [date(2025, 4, 1), None],
            "time": [datetime(2025, 4, 1, 10, 30), None],
            "price": [Decimal("12.03"), None],
            "nested": [{"tags": ["a", "b"]}, None],
        }
    )
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table, max_chunksize=1)
    cursor = ArrowCursor(sink.getvalue())
    json = cursor.to_json_buffer(status=201)
    pack = cursor.to_msgpack_buffer()
    assert json.status == 201 and pack.status == 200
    assert isinstance(json, native_vertebra.RawJsonResponse)
    assert isinstance(pack, native_vertebra.RawMsgPackResponse)
    expected: list[dict[str, object]] = [
        {
            "number": 1,
            "ok": True,
            "amount": 1.25,
            "word": "café",
            "blob": "AP8=",
            "day": "2025-04-01",
            "time": "2025-04-01T10:30:00",
            "price": "12.03",
            "nested": {"tags": ["a", "b"]},
        },
        {
            "number": 2,
            "ok": None,
            "amount": 2.5,
            "word": "b",
            "blob": "",
            "day": None,
            "time": None,
            "price": None,
            "nested": None,
        },
    ]
    assert msgspec.json.decode(memoryview(json)) == expected
    assert msgspec.msgpack.decode(memoryview(pack)) == [
        dict(row, blob=blob) for row, blob in zip(expected, [b"\x00\xff", b""], strict=True)
    ]
    with pytest.raises(ValueError):
        cursor.to_json_buffer(status=600)
    cursor.release()
    for method in (cursor.to_json_buffer, cursor.to_msgpack_buffer, lambda: cursor.to_structs(dict)):
        with pytest.raises(ValueError, match="released"):
            method()


@pytest.mark.parametrize("use_ipc", [True, False])
def test_arrow_struct_hydration_preserves_defaults(use_ipc: bool) -> None:
    class Item(msgspec.Struct):
        a: int
        b: int = 2
        c: int = 3

    class NamedItem(msgspec.Struct, kw_only=True):
        a: int
        c: int

    cursor = (
        ArrowCursor(_arrow_ipc_stream_bytes(pa.table({"c": [7], "a": [1]})))
        if use_ipc
        else ArrowCursor(b"", columns=("c", "a"), rows=[(7, 1)])
    )
    assert cursor.to_structs(Item) == [Item(1, 2, 7)]
    assert cursor.to_structs(NamedItem) == [NamedItem(a=1, c=7)]
    assert msgspec.json.decode(cursor.to_json_buffer()) == [{"a": 1, "c": 7}]
    assert msgspec.msgpack.decode(cursor.to_msgpack_buffer()) == [{"a": 1, "c": 7}]
    empty = ArrowCursor(_arrow_ipc_stream_bytes(pa.table({"a": []})) if use_ipc else b"")
    assert empty.to_structs(Item) == []
    assert bytes(empty.to_json_buffer()) == b"[]"
    assert bytes(empty.to_msgpack_buffer()) == b"\x90"


def test_arrow_duplicate_column_names_fail_before_hydration() -> None:
    table = pa.Table.from_arrays([pa.array([1]), pa.array([2])], names=["id", "id"])
    cursor = ArrowCursor(_arrow_ipc_stream_bytes(table))
    with pytest.raises(TypeError, match="multiple values for keyword argument .*id"):
        cursor.to_structs(dict)


def test_native_arrow_shm_writes_contiguous_buffers() -> None:
    data = _arrow_ipc_stream_bytes(pa.table({"id": [7]}))
    source = bytearray(data)
    cursor = NativeArrowCursor.from_ipc_bytes(data)
    for payload in (
        source,
        memoryview(source).toreadonly(),
        memoryview(data),
        cursor.buffer_view(),
        pa.py_buffer(data),
    ):
        with NativeArrowCursor.write_ipc_to_shm(unique_shm_name("contig"), payload, 1) as result:
            assert result.read_bytes() == data
            assert result.row_count == 1
            assert bytes(result.to_json_buffer()) == b'[{"id":7}]'
    with pytest.raises(BufferError):
        NativeArrowCursor.write_ipc_to_shm(unique_shm_name("strided"), memoryview(data)[::2])


def test_duckdb_arrow_eperm_fallback_in_process_zero_copy() -> None:
    """Simulated SHM EPERM falls back to in-process memory for 5,000-row and threshold_rows=0 DuckDB queries.

    Runs in a fresh subprocess because ``VERTEBRA_SHM_FORCE_EPERM`` is cached once per process.
    """
    pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    script = textwrap.dedent(
        """
        from tests.unit.shm_test_support import shm_exists
        from vertebra.db.adapters.duckdb import SyncDuckDBDriver

        driver = SyncDuckDBDriver()
        try:
            large = driver.select_to_arrow(
                "SELECT i AS id, 'row-' || CAST(i AS VARCHAR) AS label FROM range(5000) AS t(i)",
                batch_size=1024,
            )
            try:
                assert large.used_shm is True
                assert len(large) == 5000
                table = large.to_pyarrow()
                assert table.column_names == ["id", "label"]
                assert table.num_rows == 5000
                assert table.column("id")[0].as_py() == 0
                assert table.column("id")[4999].as_py() == 4999
                assert table.column("label")[4999].as_py() == "row-4999"
                if large.shm_name:
                    assert not shm_exists(large.shm_name)
            finally:
                large.close()

            forced_shm = driver.select_to_arrow(
                "SELECT 42 AS id, 'forced' AS label",
                threshold_rows=0,
            )
            try:
                assert forced_shm.used_shm is True
                assert len(forced_shm) == 1
                assert forced_shm.to_pylist() == [{"id": 42, "label": "forced"}]
                if forced_shm.shm_name:
                    assert not shm_exists(forced_shm.shm_name)
            finally:
                forced_shm.close()
        finally:
            driver.close()
        """
    )
    assert vertebra.__file__ is not None
    vertebra_root = str(Path(vertebra.__file__).resolve().parent.parent)
    tests_root = str(Path(__file__).resolve().parents[3])
    env = {k: v for k, v in os.environ.items() if not k.startswith("COV_CORE_")}
    path_entries = [vertebra_root]
    if tests_root != vertebra_root:
        path_entries.append(tests_root)
    existing_pythonpath = env.get("PYTHONPATH", "")
    if existing_pythonpath:
        path_entries.append(existing_pythonpath)
    env["PYTHONPATH"] = os.pathsep.join(path_entries)
    env["VERTEBRA_SHM_FORCE_EPERM"] = "1"
    proc = subprocess.run(
        [sys.executable, "-c", script],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert proc.returncode == 0, f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"


def test_arrow_cursor_from_rows_avoids_triple_buffering_and_concurrent_reads_are_safe() -> None:
    """`from_rows` retains no duplicate `_rows`/`_buffer` copies and concurrent reads/release never race."""
    rows = [(i, f"name-{i}") for i in range(8)]
    shm_cursor = ArrowCursor.from_rows(rows, columns=("id", "name"), threshold_rows=4)
    try:
        assert shm_cursor.used_shm is True
        assert shm_cursor._rows == []
        assert shm_cursor._buffer == b""
        assert len(shm_cursor) == 8
        assert shm_cursor.columns == ["id", "name"]
        assert shm_cursor.to_pylist()[0] == {"id": 0, "name": "name-0"}
        assert shm_cursor.to_arrow_table().num_rows == 8
        assert len(shm_cursor.buffer_view()) > 0
    finally:
        shm_cursor.release()

    inline_cursor = ArrowCursor.from_rows(rows, columns=("id", "name"), threshold_rows=1000)
    try:
        assert inline_cursor.used_shm is False
        assert inline_cursor._rows == []
        assert len(inline_cursor) == 8
        assert inline_cursor.columns == ["id", "name"]
        assert len(inline_cursor.buffer_view()) > 0

        num_threads = 8
        barrier = threading.Barrier(num_threads)

        def _reader() -> int:
            barrier.wait()
            assert inline_cursor.columns == ["id", "name"]
            assert inline_cursor.to_arrow_table().num_rows == 8
            return len(inline_cursor.to_pylist())

        with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as pool:
            read_counts = list(pool.map(lambda _: _reader(), range(num_threads)))
        assert read_counts == [8] * num_threads

        release_barrier = threading.Barrier(num_threads)

        def _releaser() -> bool:
            release_barrier.wait()
            return inline_cursor.release()

        with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as pool:
            release_results = list(pool.map(lambda _: _releaser(), range(num_threads)))
        assert release_results.count(True) == 1
        assert release_results.count(False) == num_threads - 1
    finally:
        inline_cursor.release()
