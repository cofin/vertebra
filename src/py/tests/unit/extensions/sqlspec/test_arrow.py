"""Unit tests for Vertebra SQLSpec select_to_arrow dispatch and batch streaming."""

import re
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest
from sqlspec.core import SQL

from tests._support.sql import (
    RecordingAsyncCursor,
    RecordingAsyncNativeDriver,
    RecordingSyncCursor,
    RecordingSyncNativeDriver,
    SampleAsyncAdapter,
    SampleSyncAdapter,
)
from vertebra.db.arrow import ArrowCursor
from vertebra.extensions.sqlspec.adapters.sqlite.driver import SQLiteAsyncDriver, SQLiteSyncDriver
from vertebra.extensions.sqlspec.provider import arrow as provider_arrow


async def test_sqlspec_select_to_arrow_batches_returns_list_and_releases_cursor() -> None:
    """`return_format='batches'` returns a multi-pass `list` and releases raw `ArrowCursor` in `finally:`."""
    release_events: list[str] = []

    class _TrackingArrowCursor(ArrowCursor):
        def release(self) -> bool:
            release_events.append("released")
            return super().release()

    def _make_cursor() -> _TrackingArrowCursor:
        tbl = pa.table({"id": [1, 2, 3, 4]})
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, tbl.schema) as writer:
            writer.write_table(tbl)
        return _TrackingArrowCursor(sink.getvalue().to_pybytes(), columns=("id",), row_count=4)

    class _SyncArrowConn:
        def select_to_arrow(self, sql: str, params: Any = None) -> _TrackingArrowCursor:
            _ = (sql, params)
            return _make_cursor()

    class _AsyncArrowConn:
        async def select_to_arrow(self, sql: str, params: Any = None) -> _TrackingArrowCursor:
            _ = (sql, params)
            return _make_cursor()

    sync_driver = SQLiteSyncDriver(_SyncArrowConn())
    sync_res = sync_driver.select_to_arrow("SELECT id FROM t", return_format="batches", batch_size=2)
    assert isinstance(sync_res.data, list)
    assert [b.num_rows for b in sync_res.data] == [2, 2]
    assert sum(b.num_rows for b in sync_res.data) == 4
    assert sync_res.rows_affected == 4
    assert len(release_events) == 1

    async_driver = SQLiteAsyncDriver(_AsyncArrowConn())
    async_res = await async_driver.select_to_arrow("SELECT id FROM t", return_format="batches", batch_size=2)
    assert isinstance(async_res.data, list)
    assert [b.num_rows for b in async_res.data] == [2, 2]
    assert sum(b.num_rows for b in async_res.data) == 4
    assert async_res.rows_affected == 4
    assert len(release_events) == 2


@pytest.mark.parametrize(
    ("return_format", "batch_size"),
    [
        pytest.param("table", None, id="table"),
        pytest.param("batch", 2, id="batch"),
        pytest.param("batches", 2, id="batches"),
        pytest.param("reader", 2, id="reader"),
    ],
)
async def test_sqlspec_select_to_arrow_reports_table_rows_for_every_return_format(
    return_format: Any,
    batch_size: int | None,
) -> None:
    """`rows_affected` is the row count of the native Arrow table, not the batch count of the formatted payload."""

    class _SyncTableConn:
        def select_to_arrow(self, sql: str, params: Any = None) -> pa.Table:
            _ = (sql, params)
            return pa.table({"id": [1, 2, 3]})

    class _AsyncTableConn:
        async def select_to_arrow(self, sql: str, params: Any = None) -> pa.Table:
            _ = (sql, params)
            return pa.table({"id": [1, 2, 3]})

    sync_res = SQLiteSyncDriver(_SyncTableConn()).select_to_arrow(
        "SELECT id FROM t", return_format=return_format, batch_size=batch_size
    )
    async_res = await SQLiteAsyncDriver(_AsyncTableConn()).select_to_arrow(
        "SELECT id FROM t", return_format=return_format, batch_size=batch_size
    )

    assert (sync_res.rows_affected, async_res.rows_affected) == (3, 3)


@pytest.mark.parametrize(
    ("batch_size", "expected_declared", "expected_undeclared"),
    [
        pytest.param(2, {"batch_size": 2}, {}, id="batch-size-set"),
        pytest.param(None, {"batch_size": None}, {}, id="batch-size-unset"),
    ],
)
async def test_sqlspec_select_to_arrow_forwards_batch_size_only_to_connections_declaring_it(
    batch_size: int | None,
    expected_declared: dict[str, Any],
    expected_undeclared: dict[str, Any],
) -> None:
    """`batch_size` reaches a native Arrow entry point that names it and is withheld from one that only takes `**kwargs`."""
    seen: dict[str, dict[str, Any]] = {}

    class _SyncDeclaringConn:
        def select_to_arrow(self, sql: str, params: Any = None, *, batch_size: int | None = None) -> pa.Table:
            _ = (sql, params)
            seen["sync-declared"] = {"batch_size": batch_size}
            return pa.table({"id": [1, 2, 3]})

    class _AsyncDeclaringConn:
        async def select_to_arrow(self, sql: str, params: Any = None, *, batch_size: int | None = None) -> pa.Table:
            _ = (sql, params)
            seen["async-declared"] = {"batch_size": batch_size}
            return pa.table({"id": [1, 2, 3]})

    class _SyncKeywordConn:
        def select_to_arrow(self, sql: str, params: Any = None, **options: Any) -> pa.Table:
            _ = (sql, params)
            seen["sync-undeclared"] = options
            return pa.table({"id": [1, 2, 3]})

    class _AsyncKeywordConn:
        async def select_to_arrow(self, sql: str, params: Any = None, **options: Any) -> pa.Table:
            _ = (sql, params)
            seen["async-undeclared"] = options
            return pa.table({"id": [1, 2, 3]})

    for sync_conn in (_SyncDeclaringConn(), _SyncKeywordConn()):
        SQLiteSyncDriver(sync_conn).select_to_arrow("SELECT id FROM t", batch_size=batch_size)
    for async_conn in (_AsyncDeclaringConn(), _AsyncKeywordConn()):
        await SQLiteAsyncDriver(async_conn).select_to_arrow("SELECT id FROM t", batch_size=batch_size)

    assert seen == {
        "sync-declared": expected_declared,
        "async-declared": expected_declared,
        "sync-undeclared": expected_undeclared,
        "async-undeclared": expected_undeclared,
    }


async def test_base_drivers_arrow_dispatch_branches_on_native_streaming() -> None:
    """BaseSyncDriver and BaseAsyncDriver branch directly on native Arrow methods."""

    class _NativeArrowSyncDriver(RecordingSyncNativeDriver):
        def select_to_arrow(
            self,
            sql: str,
            parameters: Sequence[Any] | Mapping[str, Any] | None = None,
            *,
            threshold_rows: int = 0,
            **kwargs: Any,
        ) -> Any:
            _ = (threshold_rows, kwargs)
            self.calls.append(("select_to_arrow", sql, parameters))
            return pa.table({"id": [1, 2]})

        def stream_arrow_batches(
            self,
            sql: str,
            parameters: Sequence[Any] | Mapping[str, Any] | None = None,
            *,
            batch_size: int = 1024,
            **kwargs: Any,
        ) -> Iterator[Any]:
            _ = kwargs
            self.calls.append(("stream_arrow_batches", sql, (parameters, batch_size)))
            return cast("Iterator[Any]", iter(pa.table({"id": [1, 2]}).to_batches(max_chunksize=batch_size)))

    class _NativeArrowAsyncDriver(RecordingAsyncNativeDriver):
        async def select_to_arrow(
            self,
            sql: str,
            parameters: Sequence[Any] | Mapping[str, Any] | None = None,
            *,
            threshold_rows: int = 0,
            **kwargs: Any,
        ) -> Any:
            _ = (threshold_rows, kwargs)
            self.calls.append(("select_to_arrow", sql, parameters))
            return pa.table({"id": [3, 4]})

        def stream_arrow_batches(
            self,
            sql: str,
            parameters: Sequence[Any] | Mapping[str, Any] | None = None,
            *,
            batch_size: int = 1024,
            **kwargs: Any,
        ) -> AsyncIterator[Any]:
            _ = kwargs
            self.calls.append(("stream_arrow_batches", sql, (parameters, batch_size)))

            async def _gen() -> AsyncIterator[Any]:
                for batch in pa.table({"id": [3, 4]}).to_batches(max_chunksize=batch_size):
                    yield batch

            return _gen()

    class _CursorOnlySyncConn:
        def __init__(self) -> None:
            self._backing = RecordingSyncNativeDriver(rows=[{"id": 10}], columns=["id"])
            self.in_transaction = False

        def cursor(self, *, lazy_begin: bool = False) -> RecordingSyncCursor:
            return cast("RecordingSyncCursor", self._backing.cursor(lazy_begin=lazy_begin))

    class _CursorOnlyAsyncConn:
        def __init__(self) -> None:
            self._backing = RecordingAsyncNativeDriver(rows=[{"id": 20}], columns=["id"])
            self.in_transaction = False

        def cursor(self, *, lazy_begin: bool = False) -> RecordingAsyncCursor:
            return cast("RecordingAsyncCursor", self._backing.cursor(lazy_begin=lazy_begin))

    sync_native = _NativeArrowSyncDriver()
    sync_adapter = SampleSyncAdapter(sync_native)
    sync_arrow = sync_adapter.select_to_arrow("SELECT id FROM items")
    assert sync_arrow.rows_affected == 2
    assert sync_native.calls[0][0] == "select_to_arrow"
    sync_stream = sync_adapter.dispatch_select_stream(SQL("SELECT id FROM items"), chunk_size=2)
    assert sync_stream is not None

    sync_fallback = SampleSyncAdapter(_CursorOnlySyncConn())
    assert sync_fallback.dispatch_select_stream(SQL("SELECT id FROM items"), chunk_size=2) is None
    assert sync_fallback.select_to_arrow("SELECT id FROM items").rows_affected == 1

    async_native = _NativeArrowAsyncDriver()
    async_adapter = SampleAsyncAdapter(async_native)
    async_arrow = await async_adapter.select_to_arrow("SELECT id FROM items")
    assert async_arrow.rows_affected == 2
    assert async_native.calls[0][0] == "select_to_arrow"
    async_stream = async_adapter.dispatch_select_stream(SQL("SELECT id FROM items"), chunk_size=2)
    assert async_stream is not None

    async_fallback = SampleAsyncAdapter(_CursorOnlyAsyncConn())
    assert async_fallback.dispatch_select_stream(SQL("SELECT id FROM items"), chunk_size=2) is None
    assert (await async_fallback.select_to_arrow("SELECT id FROM items")).rows_affected == 1


def test_provider_passes_existing_ipc_directly_to_shm(monkeypatch: pytest.MonkeyPatch) -> None:
    table = pa.table({"id": [1, 2]})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    data = sink.getvalue()

    def unexpected_table(*args: Any, **kwargs: Any) -> None:
        pytest.fail("existing IPC should be copied directly into shared memory")

    monkeypatch.setattr(provider_arrow, "_coerce_pyarrow_table", unexpected_table)
    original = ArrowCursor(data, row_count=2, columns=["id"])
    with provider_arrow._write_vtbarrow_cursor(original) as result:
        assert result.buffer_view().cast("B") == memoryview(data).cast("B")
        assert result.row_count == 2
        assert result.columns == ["id"]
    assert original.to_pylist() == table.to_pylist()


@pytest.mark.parametrize("rows", [[], [(1, "abc"), (2, "def")]])
def test_provider_positional_rows_preserve_schema(rows: list[tuple[int, str]], monkeypatch: pytest.MonkeyPatch) -> None:
    def unexpected_dicts(*args: Any, **kwargs: Any) -> None:
        pytest.fail("rectangular positional rows should feed Arrow arrays directly")

    monkeypatch.setattr(provider_arrow, "_coerce_dict_rows", unexpected_dicts)
    with provider_arrow._write_vtbarrow_cursor(rows, columns=["id", "name"]) as result:
        assert result.columns == ["id", "name"]
        assert result.to_pylist() == [{"id": i, "name": name} for i, name in rows]


def test_arrow_segment_regex_precompiled_and_unlink_runs_without_dev_shm(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify _ARROW_SEGMENT_RE is precompiled and _unlink_arrow_shm calls native release even without /dev/shm."""
    assert isinstance(provider_arrow._ARROW_SEGMENT_RE, re.Pattern)
    assert provider_arrow._is_arrow_segment_name("/vtb-arrow-123-4")
    assert provider_arrow._is_arrow_segment_name("vtb-arrow-123-4")
    assert not provider_arrow._is_arrow_segment_name("/tmp/vtb-arrow-123-4")

    released_names: list[tuple[str, int]] = []

    class _FakeNativeCursor:
        def __init__(self, shm_name: str, byte_len: int) -> None:
            self._shm_name = shm_name
            self._byte_len = byte_len

        def release(self) -> bool:
            released_names.append((self._shm_name, self._byte_len))
            return True

    monkeypatch.setattr(provider_arrow, "NativeArrowCursor", _FakeNativeCursor)
    monkeypatch.setattr(Path, "exists", lambda _self: False)

    assert provider_arrow._unlink_arrow_shm("/vtb-arrow-999-1") is True
    assert released_names == [("/vtb-arrow-999-1", 0)]


def test_write_vtbarrow_cursor_eperm_fallback_at_both_sites(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify both write_ipc_to_shm sites fall back to owned-bytes inline ArrowCursor on PermissionError."""

    class _DenyingNativeCursor:
        @staticmethod
        def write_ipc_to_shm(name: str, payload: Any, row_count: int) -> Any:
            _ = (name, payload, row_count)
            raise PermissionError("EPERM")

    monkeypatch.setattr(provider_arrow, "NativeArrowCursor", _DenyingNativeCursor)

    table = pa.table({"id": [1, 2], "name": ["alpha", "beta"]})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    original = ArrowCursor(sink.getvalue(), row_count=2, columns=["id", "name"])

    fallback_from_cursor = provider_arrow._write_vtbarrow_cursor(original)
    assert fallback_from_cursor.used_shm is False
    assert fallback_from_cursor.row_count == 2
    assert fallback_from_cursor.columns == ["id", "name"]
    original.release()
    assert fallback_from_cursor.to_pylist() == [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]
    fallback_from_cursor.release()

    fallback_from_rows = provider_arrow._write_vtbarrow_cursor([(3, "gamma"), (4, "delta")], columns=["id", "name"])
    assert fallback_from_rows.used_shm is False
    assert fallback_from_rows.row_count == 2
    assert fallback_from_rows.columns == ["id", "name"]
    assert fallback_from_rows.to_pylist() == [{"id": 3, "name": "gamma"}, {"id": 4, "name": "delta"}]
    fallback_from_rows.release()
