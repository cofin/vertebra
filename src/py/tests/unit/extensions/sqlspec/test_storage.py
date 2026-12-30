"""Unit tests for SQLSpec ObjectStoreProtocol storage, Arrow streaming pipelines, and DirectRouteDispatcher responses."""

import asyncio
import contextlib
import hashlib
import threading
import tracemalloc
from asyncio import CancelledError
from collections.abc import AsyncGenerator, AsyncIterator, Coroutine, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from pathlib import Path
from typing import Any, Literal, TypedDict, cast
from urllib.parse import ParseResult, urlparse

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from sqlspec.protocols import ObjectStoreProtocol
from sqlspec.storage.pipeline import AsyncStoragePipeline, SyncStoragePipeline
from sqlspec.storage.registry import StorageRegistry as SQLSpecStorageRegistry

import vertebra.extensions.sqlspec.storage as sqlspec_storage_mod
from tests._support import enter_context, settle
from tests.unit.shm_test_support import unique_shm_name
from vertebra._vertebra import ArrowCursor as RustArrowCursor
from vertebra._vertebra import Request
from vertebra.db.arrow import ArrowCursor
from vertebra.extensions.alchemy.storage import ObjectStoreBackend as AlchemyObjectStoreBackend
from vertebra.extensions.django.fastpath import CompiledRoute as DjangoCompiledRoute
from vertebra.extensions.django.fastpath import dispatch_django_direct
from vertebra.extensions.fastapi.fastpath import CompiledRoute as FastAPICompiledRoute
from vertebra.extensions.fastapi.fastpath import dispatch_handler_direct as dispatch_fastapi_direct
from vertebra.extensions.flask.fastpath import CompiledRoute as FlaskCompiledRoute
from vertebra.extensions.flask.fastpath import dispatch_wsgi_direct
from vertebra.extensions.litestar.fastpath import execute_direct_signature_plan
from vertebra.extensions.sqlspec.storage import (
    ArrowFlightSerializer,
    ObjectStoreRegistry,
    register_storage_alias,
)
from vertebra.extensions.sqlspec.storage import ObjectStoreBackend as SQLSpecObjectStoreBackend
from vertebra.extensions.starlette.fastpath import CompiledRoute as StarletteCompiledRoute
from vertebra.extensions.starlette.fastpath import dispatch_handler_direct as dispatch_starlette_direct
from vertebra.server.responses.coercion import coerce_response
from vertebra.server.routing.compiled import CompiledHandlerPlan
from vertebra.server.routing.direct import ARROW_STREAM_MEDIA_TYPE, serialize_fastpath_special_result
from vertebra.storage import (
    AsyncGcpTokenCache,
    AsyncObjectStore,
    AsyncReadableFile,
    LocalConfig,
    MemoryConfig,
    S3Config,
    SigningConfig,
    StreamingStorageResponse,
    SyncGcpTokenCache,
    SyncObjectStore,
)
from vertebra.typing import ImproperConfigurationError, IntegrityError
from vertebra.utils.serializers import decode_json

_RFC3720_DIGITS = b"123456789"
_RFC3720_DIGITS_CRC32C = "e3069283"
type ArrowWriteFormat = Literal["parquet", "arrow-ipc", "csv"]
_ARROW_FORMAT_OPS: tuple[str, ...] = ("write", "cursor", "read")


class _SQLSpecRangeServer:
    """Serve real native S3 reads with an optional response barrier."""

    def __init__(self, payload: bytes, *, gated: bool) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self.paths: list[str] = []
        self.ranges: list[tuple[int, int]] = []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_HEAD(self) -> None:
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("ETag", '"fixture"')
                self.send_header("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
                self.end_headers()

            def do_GET(self) -> None:
                owner.paths.append(self.path)
                owner.entered.set()
                if gated and not owner.release.wait(10):
                    self.send_error(504)
                    return
                range_header = self.headers.get("Range")
                start, end = 0, len(payload) - 1
                if range_header:
                    left, right = range_header.removeprefix("bytes=").split("-")
                    start, end = int(left), int(right) if right else end
                owner.ranges.append((start, end))
                body = payload[start : end + 1]
                self.send_response(206 if range_header else 200)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("ETag", '"fixture"')
                if range_header:
                    self.send_header("Content-Range", f"bytes {start}-{end}/{len(payload)}")
                self.end_headers()
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                    self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        self.endpoint = f"http://127.0.0.1:{self._server.server_port}"

    def __enter__(self) -> "_SQLSpecRangeServer":
        self._thread.start()
        return self

    def __exit__(self, *args: object) -> None:
        self.release.set()
        self._server.shutdown()
        self._server.server_close()
        self._thread.join()


async def test_sqlspec_arrow_async_io_stays_on_caller_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    """Async Table reads and writes use native async I/O rather than synchronous stores."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig(namespace="sqlspec-arrow-native-async"))
    table = pa.table({"id": [1, 2]})
    backend.write_arrow_sync("input.parquet", table)

    def reject_sync(*args: object, **kwargs: object) -> Any:
        raise AssertionError("synchronous storage called by async Arrow consumer")

    monkeypatch.setattr(SyncObjectStore, "get_range", reject_sync)
    monkeypatch.setattr(SyncObjectStore, "put", reject_sync)
    monkeypatch.setattr(SyncObjectStore, "put_stream", reject_sync)
    assert (await backend.read_arrow_async("input.parquet")).equals(table)
    await backend.write_arrow_async("output.parquet", table)
    assert (await backend.read_arrow_async("output.parquet")).equals(table)


async def test_sqlspec_arrow_stream_demands_one_file_at_a_time(monkeypatch: pytest.MonkeyPatch) -> None:
    """A first batch is delivered before reading a later matching object."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig(namespace="sqlspec-arrow-demand"), base_path="warehouse")
    for name, first in (("a", 0), ("b", 250)):
        backend.write_arrow_sync(
            f"tables/{name}.parquet", pa.table({"id": range(first, first + 250)}), row_group_size=100
        )
    requested: list[str] = []
    sync_range = SyncObjectStore.get_range
    async_range = AsyncObjectStore.get_range

    def observe_sync(self: SyncObjectStore, key: str, offset: int, length: int) -> bytes:
        requested.append(key)
        return sync_range(self, key, offset, length)

    async def observe_async(self: AsyncObjectStore, key: str, offset: int, length: int) -> bytes:
        requested.append(key)
        return await async_range(self, key, offset, length)

    monkeypatch.setattr(SyncObjectStore, "get_range", observe_sync)
    monkeypatch.setattr(AsyncObjectStore, "get_range", observe_async)
    stream = cast(
        "AsyncGenerator[Any, None]",
        backend.stream_arrow_async("tables/*.parquet", batch_size=100, columns=["id"]),
    )
    try:
        batch = await anext(stream)
        assert batch.to_pydict() == {"id": list(range(100))}
        assert requested and set(requested) == {"warehouse/tables/a.parquet"}
    finally:
        await stream.aclose()


async def test_sqlspec_arrow_explicit_prefetch_options() -> None:
    """Accepted Parquet constructor options remain distinct from batch iteration options."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig(namespace="sqlspec-arrow-prefetch"))
    table = pa.table({"id": range(250), "label": ["data"] * 250})
    backend.write_arrow_sync("data.parquet", table, row_group_size=100)
    batches = [
        batch
        async for batch in backend.stream_arrow_async(
            "data.parquet", batch_size=100, columns=["id"], pre_buffer=True, use_threads=False
        )
    ]
    assert [batch.num_rows for batch in batches] == [100, 100, 50]
    assert pa.Table.from_batches(batches).to_pydict() == {"id": list(range(250))}


async def test_sqlspec_arrow_default_prefetch_preserves_rowgroup_demand() -> None:
    """The public SQLSpec stream returns its first batch before native later-rowgroup reads."""
    table = pa.table({"id": range(250), "payload": [b"x" * 4096] * 250})
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, row_group_size=100, compression="NONE", use_dictionary=False)
    payload = sink.getvalue().to_pybytes()
    metadata = pq.ParquetFile(BytesIO(payload)).metadata
    later_columns = [metadata.row_group(i).column(0) for i in (1, 2)]
    with _SQLSpecRangeServer(payload, gated=False) as server:
        backend = SQLSpecObjectStoreBackend(
            S3Config(
                bucket="sqlspec-codec",
                region="us-east-1",
                endpoint=server.endpoint,
                access_key_id="test",
                secret_access_key="test",
                allow_http=True,
            )
        )
        stream = cast(
            "AsyncGenerator[Any, None]",
            backend.stream_arrow_async("data", batch_size=100, columns=["id"]),
        )
        try:
            assert (await anext(stream)).to_pydict() == {"id": list(range(100))}
            footer_start = len(payload) - 65536
            data_ranges = [(start, end) for start, end in server.ranges if end < footer_start]
            assert data_ranges
            for column in later_columns:
                start = column.data_page_offset
                end = start + column.total_compressed_size
                assert not any(left < end and right >= start for left, right in data_ranges)
            batches = [batch async for batch in stream]
            assert [batch.num_rows for batch in batches] == [100, 50]
            assert pa.Table.from_batches(batches).to_pydict() == {"id": list(range(100, 250))}
        finally:
            await stream.aclose()


def test_sqlspec_arrow_ipc_table_reads_native_ranges(monkeypatch: pytest.MonkeyPatch) -> None:
    """Materialized IPC Tables retain file fallback and schema without fetching encoded objects whole."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig(namespace="sqlspec-arrow-ipc-ranges"))
    schema = pa.schema([("id", pa.int64())])
    sink = pa.BufferOutputStream()
    with pa.ipc.new_file(sink, schema):
        pass
    backend.write_bytes_sync("empty.ipc", sink.getvalue())

    def reject_view(*args: object, **kwargs: object) -> Any:
        raise AssertionError("whole encoded object requested")

    monkeypatch.setattr(SyncObjectStore, "get_view", reject_view)
    result = backend.read_arrow_sync("empty.ipc")
    assert result.schema == schema
    assert result.num_rows == 0


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("file_format", ["parquet", "arrow-ipc"])
@pytest.mark.parametrize("as_view", [False, True])
async def test_sqlspec_arrow_cursor_accepts_raw_ipc_buffers(
    asynchronous: bool, file_format: str, as_view: bool
) -> None:
    """Buffer-protocol cursor inputs preserve format selection, values and None returns."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig(namespace="sqlspec-arrow-raw-cursor"))
    table = pa.table({"id": [1, 2], "label": ["a", "b"]})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    payload = sink.getvalue().to_pybytes()
    source = memoryview(payload) if as_view else payload
    if asynchronous:
        await backend.write_arrow_cursor_async("output.unknown", source, file_format=file_format)
        actual = await backend.read_arrow_async("output.unknown", file_format=file_format)
    else:
        backend.write_arrow_cursor_sync("output.unknown", source, file_format=file_format)
        actual = backend.read_arrow_sync("output.unknown", file_format=file_format)
    assert actual.equals(table)


class _ParquetOptions(TypedDict, total=False):
    compression: str
    row_group_size: int | None


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("compression", [None, "gzip"])
async def test_sqlspec_arrow_parquet_preserves_codec_defaults(asynchronous: bool, compression: str | None) -> None:
    """Unspecified compression retains PyArrow defaults while explicit writer options survive."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig(namespace="sqlspec-arrow-compression"))
    table = pa.table({"id": range(250)})
    options: _ParquetOptions = {"row_group_size": 100}
    if compression is not None:
        options["compression"] = compression
    if asynchronous:
        await backend.write_arrow_async("data.parquet", table, **options)
        raw = await backend.read_bytes_async("data.parquet")
    else:
        backend.write_arrow_sync("data.parquet", table, **options)
        raw = backend.read_bytes_sync("data.parquet")
    expected_sink = pa.BufferOutputStream()
    pq.write_table(table, expected_sink, **options)
    expected = pq.ParquetFile(expected_sink.getvalue()).metadata
    actual = pq.ParquetFile(BytesIO(raw)).metadata
    assert [actual.row_group(i).num_rows for i in range(actual.num_row_groups)] == [100, 100, 50]
    assert actual.row_group(0).column(0).compression == expected.row_group(0).column(0).compression


@pytest.fixture(scope="module")
def _default_row_group_fixture() -> tuple[pa.Table, pa.Buffer, dict[tuple[tuple[str, Any], ...], list[int]]]:
    """Pre-build the 1,048,577-row table, IPC buffer, and PyArrow reference row-group sizes once."""
    table = pa.table({"id": range(1_048_577)})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    ipc_buf = sink.getvalue()
    expected_by_key: dict[tuple[tuple[str, Any], ...], list[int]] = {}
    for opts in ({}, {"row_group_size": None}, {"row_group_size": -1}):
        expected_sink = pa.BufferOutputStream()
        pq.write_table(table, expected_sink, **opts)
        expected = pq.ParquetFile(expected_sink.getvalue())
        expected_by_key[tuple(sorted(opts.items()))] = [
            expected.metadata.row_group(i).num_rows for i in range(expected.num_row_groups)
        ]
    return table, ipc_buf, expected_by_key


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("cursor_input", [False, True])
@pytest.mark.parametrize(
    "options", [{}, {"row_group_size": None}, {"row_group_size": -1}], ids=["omitted", "none", "minus-one"]
)
async def test_sqlspec_parquet_default_row_groups(
    asynchronous: bool,
    cursor_input: bool,
    options: _ParquetOptions,
    _default_row_group_fixture: tuple[pa.Table, pa.Buffer, dict[tuple[tuple[str, Any], ...], list[int]]],
) -> None:
    """Default row-group sentinels match the installed PyArrow writer's output."""
    table, ipc_buf, expected_by_key = _default_row_group_fixture
    backend = SQLSpecObjectStoreBackend(MemoryConfig(namespace="sqlspec-rowgroup-default"))
    source: Any = ipc_buf if cursor_input else table
    if asynchronous:
        if cursor_input:
            await backend.write_arrow_cursor_async("data.parquet", source, **options)
        else:
            await backend.write_arrow_async("data.parquet", source, **options)
        raw = await backend.read_bytes_async("data.parquet")
    else:
        if cursor_input:
            backend.write_arrow_cursor_sync("data.parquet", source, **options)
        else:
            backend.write_arrow_sync("data.parquet", source, **options)
        raw = backend.read_bytes_sync("data.parquet")
    expected_sizes = expected_by_key[tuple(sorted(options.items()))]
    actual = pq.ParquetFile(BytesIO(raw))
    assert expected_sizes == [1_048_576, 1]
    assert [actual.metadata.row_group(i).num_rows for i in range(actual.num_row_groups)] == expected_sizes
    assert actual.read().equals(table)


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("row_group_size", [0, -2])
async def test_sqlspec_parquet_invalid_row_group_size(asynchronous: bool, row_group_size: int) -> None:
    """Values rejected by the installed PyArrow writer remain errors in the adapter."""
    table = pa.table({"id": [1]})
    with pytest.raises((ValueError, pa.ArrowInvalid)):
        pq.write_table(table, pa.BufferOutputStream(), row_group_size=row_group_size)
    backend = SQLSpecObjectStoreBackend(MemoryConfig(namespace="sqlspec-rowgroup-invalid"))
    with pytest.raises(ValueError, match="batch_size"):
        if asynchronous:
            await backend.write_arrow_async("invalid.parquet", pa.table({"id": [1]}), row_group_size=row_group_size)
        else:
            backend.write_arrow_sync("invalid.parquet", pa.table({"id": [1]}), row_group_size=row_group_size)
    assert not await backend.exists_async("invalid.parquet")


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_sqlspec_arrow_ipc_invalid_options_abort(asynchronous: bool) -> None:
    """Invalid codec keywords retain PyArrow errors and leave no completed native object."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig(namespace="sqlspec-arrow-invalid-options"))
    table = pa.table({"id": [1]})
    with pytest.raises(TypeError, match="unexpected keyword"):
        if asynchronous:
            await backend.write_arrow_async("bad.ipc", table, unsupported_option=True)
        else:
            backend.write_arrow_sync("bad.ipc", table, unsupported_option=True)
    assert not await backend.exists_async("bad.ipc")


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_sqlspec_arrow_empty_ipc_file_retains_schema(asynchronous: bool) -> None:
    """The complete-Table contract retains typed zero-row IPC file schemas on both APIs."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig(namespace="sqlspec-arrow-empty-file"))
    schema = pa.schema([("id", pa.int64()), ("label", pa.string())])
    sink = pa.BufferOutputStream()
    with pa.ipc.new_file(sink, schema):
        pass
    backend.write_bytes_sync("empty.feather", sink.getvalue())
    result = (
        await backend.read_arrow_async("empty.feather") if asynchronous else backend.read_arrow_sync("empty.feather")
    )
    assert result.schema == schema
    assert result.num_rows == 0


@pytest.mark.parametrize("cancel_pending", [False, True])
@pytest.mark.parametrize("file_format", ["parquet", "arrow-ipc"])
async def test_sqlspec_arrow_outer_stream_closes_native_source(
    monkeypatch: pytest.MonkeyPatch, cancel_pending: bool, file_format: str
) -> None:
    """Outer close or cancellation unwinds the actual native per-file reader before returning."""
    table = pa.table({"id": range(250)})
    sink = pa.BufferOutputStream()
    if file_format == "parquet":
        pq.write_table(table, sink, row_group_size=100)
    else:
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table, max_chunksize=100)
    closed: list[object] = []
    close_reader = AsyncReadableFile.close
    get_stream = AsyncObjectStore.get_stream

    def observe_close(self: AsyncReadableFile) -> None:
        close_reader(self)
        closed.append(self)

    async def observe_stream(self: AsyncObjectStore, key: str, *, chunk_size: int | None = None) -> AsyncIterator[Any]:
        source = cast("AsyncGenerator[Any, None]", get_stream(self, key, chunk_size=chunk_size))
        try:
            async for chunk in source:
                yield chunk
        finally:
            await source.aclose()
            closed.append(key)

    monkeypatch.setattr(AsyncReadableFile, "close", observe_close)
    monkeypatch.setattr(AsyncObjectStore, "get_stream", observe_stream)
    with _SQLSpecRangeServer(sink.getvalue().to_pybytes(), gated=cancel_pending) as server:
        store = AsyncObjectStore(
            S3Config(
                bucket="sqlspec-codec",
                region="us-east-1",
                endpoint=server.endpoint,
                access_key_id="test",
                secret_access_key="test",
                allow_http=True,
            )
        )
        backend = SQLSpecObjectStoreBackend(store)
        stream = cast(
            "AsyncGenerator[Any, None]",
            backend.stream_arrow_async("data", file_format=file_format, batch_size=100),
        )
        task: asyncio.Task[Any] | None = None
        try:
            if cancel_pending:
                task = asyncio.create_task(anext(stream))
                assert await asyncio.to_thread(server.entered.wait, 5.0)
                assert not task.done()
                task.cancel()
                with pytest.raises(CancelledError):
                    await asyncio.wait_for(task, 2)
            else:
                first = await anext(stream)
                assert first.to_pydict() == {"id": list(range(100))}
                assert not closed
                await stream.aclose()
            assert closed
            assert server.paths and set(server.paths) == {"/sqlspec-codec/data"}
        finally:
            server.release.set()
            if task is not None:
                if not task.done():
                    task.cancel()
                with contextlib.suppress(CancelledError, Exception):
                    await task
            await stream.aclose()


@pytest.mark.parametrize("target", [None, "", "  "])
def test_sqlspec_object_store_requires_explicit_target(target: str | None) -> None:
    """Missing and blank targets fail before a storage engine is constructed."""
    with pytest.raises(ImproperConfigurationError):
        SQLSpecObjectStoreBackend(target)


def test_sqlspec_object_store_requires_target_when_omitted() -> None:
    """Omitting the target reports configuration failure."""
    with pytest.raises(ImproperConfigurationError):
        SQLSpecObjectStoreBackend()


@pytest.mark.parametrize("uri", [None, "", "  "])
def test_sqlspec_explicit_store_precedes_empty_uri(tmp_path: Path, uri: str | None) -> None:
    """An explicit store supplies the canonical address when the URI is omitted or blank."""
    backend = SQLSpecObjectStoreBackend(uri, store=SyncObjectStore.from_local(tmp_path), base_path="tenant-a")
    assert backend.resolve_uri("object.bin") == str(tmp_path / "tenant-a" / "object.bin")


@pytest.mark.parametrize("uri", ["memory://", "s3://logical-bucket"])
def test_sqlspec_backend_store_uri_resolution(tmp_path: Path, uri: str) -> None:
    """Explicit URI metadata applies to a prebuilt store, including a memory URI."""
    store = SyncObjectStore.from_local(tmp_path)
    backend = SQLSpecObjectStoreBackend(uri, store=store)
    assert backend.store_uri == uri
    assert backend.protocol == uri.split(":", 1)[0]
    backend.write_bytes_sync("object.bin", b"value")
    assert store.get("object.bin") == b"value"


@pytest.mark.parametrize("async_store", [False, True])
async def test_sqlspec_shared_store_conditional_writes_and_rename(tmp_path: Path, async_store: bool) -> None:
    """Paired handles retain bytes and native write conditions across moves."""
    store = SyncObjectStore.from_local(tmp_path)
    backend = SQLSpecObjectStoreBackend(store=store.to_async() if async_store else store, base_path="tenant-a")
    assert isinstance(backend, ObjectStoreProtocol)
    backend.write_bytes_sync("a.bin", b"123")
    await backend.move_async("a.bin", "b.bin")
    assert not backend.exists_sync("a.bin")
    assert await backend.read_bytes_async("b.bin") == b"123"
    with pytest.raises(FileExistsError):
        backend.write_bytes_sync("b.bin", b"replacement", if_not_exists=True)
    assert await backend.read_bytes_async("b.bin") == b"123"
    with pytest.raises(FileExistsError):
        await backend.write_bytes_async("b.bin", b"replacement", if_not_exists=True)
    backend.write_text_sync("c.txt", "sync")
    await backend.write_text_async("d.txt", "async")
    backend.move_sync("c.txt", "d.txt")
    assert not await backend.exists_async("c.txt")
    assert await backend.read_text_async("d.txt") == "sync"
    assert backend.sync_store.get("tenant-a/b.bin") == b"123"


async def test_sqlspec_write_metadata_and_conditions() -> None:
    """Native metadata and etag conditions survive both byte and text writes."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig(), base_path="tenant-a")
    backend.write_bytes_sync("meta.bin", b"data", content_type="text/plain", attributes={"tenant": "a"})
    meta = await backend.async_store.head("tenant-a/meta.bin")
    assert meta.content_type == "text/plain"
    assert meta.attributes == {"tenant": "a"}
    await backend.write_text_async("meta.bin", "updated", if_match=meta.etag, content_type="text/markdown")
    assert backend.read_text_sync("meta.bin") == "updated"
    assert backend.sync_store.head("tenant-a/meta.bin").content_type == "text/markdown"
    with pytest.raises(OSError):
        backend.write_bytes_sync("meta.bin", b"rejected", if_match="wrong-etag")
    with pytest.raises(OSError):
        await backend.write_text_async("meta.bin", "rejected", if_none_match="*")
    assert backend.read_text_sync("meta.bin") == "updated"


async def test_sqlspec_native_streams_and_namespace_pages(tmp_path: Path) -> None:
    """Native streams retain chunk bytes and pages share opaque sync/async cursors."""
    store = SyncObjectStore.from_local(tmp_path)
    backend = SQLSpecObjectStoreBackend(store=store, base_path="tenant-a")
    store.put("tenant-other/hidden.bin", b"hidden")
    result = backend.put_stream_sync("b.bin", iter([b"123"]))
    assert result.etag
    uploaded = await backend.put_stream_async("big.bin", [b"chunk1-", b"chunk2"])
    assert uploaded.etag
    assert b"".join(bytes(chunk) for chunk in backend.get_stream_sync("big.bin", chunk_size=3)) == b"chunk1-chunk2"
    assert (
        b"".join([bytes(chunk) async for chunk in backend.get_stream_async("big.bin", chunk_size=4)])
        == b"chunk1-chunk2"
    )
    assert all(isinstance(chunk, bytes) for chunk in backend.stream_read_sync("big.bin", chunk_size=3))
    assert b"".join(backend.stream_read_sync("big.bin", chunk_size=3)) == b"chunk1-chunk2"
    stream = await backend.stream_read_async("big.bin", chunk_size=4)
    assert b"".join([chunk async for chunk in stream]) == b"chunk1-chunk2"
    page, cursor = backend.list_page_sync(limit=1)
    assert page == ["b.bin"]
    assert cursor is not None
    assert await backend.list_page_async(cursor=cursor, limit=1) == (["big.bin"], None)
    with pytest.raises(ValueError, match="limit"):
        backend.list_page_sync(limit=0)
    with pytest.raises(ValueError, match="limit"):
        await backend.list_page_async(limit=0)


async def test_sqlspec_seekable_reader_factories(tmp_path: Path) -> None:
    """Native readers preserve seek/read/close and their metadata lookup behavior."""
    backend = SQLSpecObjectStoreBackend(store=SyncObjectStore.from_local(tmp_path), base_path="tenant-a")
    backend.write_bytes_sync("big.bin", b"chunk1-chunk2")
    with backend.open_sync("big.bin", chunk_size=3) as reader:
        assert reader.read(7) == b"chunk1-"
        assert reader.seek(0) == 0
        assert reader.read() == b"chunk1-chunk2"
    assert reader.closed
    async with backend.open_async("big.bin", size=13, chunk_size=3) as async_reader:
        assert await async_reader.read(7) == b"chunk1-"
        assert async_reader.seek(0) == 0
        assert await async_reader.read() == b"chunk1-chunk2"
    assert async_reader.closed
    with pytest.raises(FileNotFoundError):
        backend.open_sync("missing.bin")
    missing = backend.open_sync("missing.bin", size=1)
    with pytest.raises(FileNotFoundError):
        missing.read(1)
    missing.close()
    async_missing = backend.open_async("missing.bin")
    with pytest.raises(FileNotFoundError):
        await async_missing.read(1)
    async_missing.close()


@pytest.mark.parametrize("path", ["../secret.txt", "safe/../secret.txt", "memory://bucket/../secret.txt"])
@pytest.mark.parametrize("operation", ["read_bytes", "get_stream", "open", "glob", "list_page", "sign"])
async def test_sqlspec_rejects_namespace_traversal(
    mode: Literal["sync", "async"],
    path: str,
    operation: str,
) -> None:
    """Every key-bearing sync and async seam refuses parent segments before namespace qualification."""
    backend = SQLSpecObjectStoreBackend("memory://bucket", base_path="tenant-a")
    method = getattr(backend, f"{operation}_{mode}")
    with pytest.raises(ValueError, match="traversal"):
        if operation == "get_stream":
            if mode == "async":
                async for _ in method(path):
                    pass
            else:
                list(method(path))
        elif operation == "open":
            method(path)
        else:
            await settle(mode, method(path))


@pytest.mark.parametrize("namespace", [{"base_path": "tenant/../other"}, {"prefix": "../other"}])
def test_sqlspec_rejects_configured_namespace_traversal(namespace: dict[str, Any]) -> None:
    """Parent segments in configured namespaces fail at construction."""
    with pytest.raises(ValueError, match="traversal"):
        SQLSpecObjectStoreBackend(MemoryConfig(), **namespace)


async def test_sqlspec_stream_options_and_failed_uploads() -> None:
    """Streaming uploads preserve write options and abort incomplete objects."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig(), base_path="tenant-a")
    backend.put_stream_sync("meta.bin", [b"sync"], content_type="text/plain", attributes={"tenant": "a"})
    meta = await backend.async_store.head("tenant-a/meta.bin")
    assert meta.content_type == "text/plain"
    assert meta.attributes == {"tenant": "a"}
    with pytest.raises(FileExistsError):
        backend.put_stream_sync("meta.bin", [b"rejected"], if_not_exists=True)

    async def chunks() -> AsyncIterator[bytes]:
        yield b"async-"
        yield b"payload"

    await backend.put_stream_async(
        "meta.bin", chunks(), if_match=meta.etag, content_type="text/markdown", attributes={"tenant": "b"}
    )
    assert backend.read_bytes_sync("meta.bin") == b"async-payload"
    updated = backend.sync_store.head("tenant-a/meta.bin")
    assert updated.content_type == "text/markdown"
    assert updated.attributes == {"tenant": "b"}
    with pytest.raises(OSError):
        await backend.put_stream_async("meta.bin", [b"rejected"], if_none_match="*")

    def broken_chunks() -> Iterator[bytes]:
        yield b"partial"
        raise RuntimeError("source failed")

    async def broken_async_chunks() -> AsyncIterator[bytes]:
        yield b"partial"
        raise RuntimeError("source failed")

    with pytest.raises(RuntimeError, match="source failed"):
        backend.put_stream_sync("failed-sync.bin", broken_chunks())
    with pytest.raises(RuntimeError, match="source failed"):
        await backend.put_stream_async("failed-async.bin", broken_async_chunks())
    assert not backend.exists_sync("failed-sync.bin")
    assert not await backend.exists_async("failed-async.bin")


async def test_sqlspec_unsupported_signing_preserves_adapter_error(mode: Literal["sync", "async"]) -> None:
    """Unconfigured native signing is reported using SQLSpec's adapter contract."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig())
    assert backend.supports_signing is False
    sign_fn = backend.sign_sync if mode == "sync" else backend.sign_async
    with pytest.raises(NotImplementedError, match="signing not supported"):
        await settle(mode, sign_fn("object.bin"))
    with pytest.raises(NotImplementedError, match="signing not supported"):
        await settle(mode, sign_fn(["object.bin"], for_upload=True))


@pytest.mark.parametrize("for_upload", [False, True], ids=["get", "put"])
async def test_sqlspec_signing_propagates_native_argument_errors(
    mode: Literal["sync", "async"],
    for_upload: bool,
) -> None:
    """Configured signing surfaces the native expiry error unchanged instead of reporting missing support."""
    signing = SigningConfig(provider="hmac", hmac_secret="sqlspec-native-error", endpoint="https://signed.example.com")
    backend = SQLSpecObjectStoreBackend("memory://", signing=signing)
    assert backend.supports_signing is True
    sign_fn = backend.sign_sync if mode == "sync" else backend.sign_async
    with pytest.raises(ValueError, match="expires_in_secs"):
        await settle(mode, sign_fn("k", expires_in=0, for_upload=for_upload))


@pytest.mark.parametrize("async_handle", [False, True], ids=["sync-store", "async-store"])
@pytest.mark.parametrize(
    "auth_kwargs",
    [
        {"signing": SigningConfig(provider="hmac", hmac_secret="ignored", endpoint="https://ignored.example.com")},
        {"token_cache": SyncGcpTokenCache({"access_token": "ignored"}, allow_ambient_adc=False)},
    ],
    ids=["signing", "token-cache"],
)
def test_sqlspec_rejects_auth_options_with_prebuilt_store(async_handle: bool, auth_kwargs: dict[str, Any]) -> None:
    """Auth options for a prebuilt store fail loudly and leave the caller's store untouched."""
    sync_store = SyncObjectStore("memory://")
    store = sync_store.to_async() if async_handle else sync_store
    with pytest.raises(ImproperConfigurationError, match="StorageConfig or URI"):
        SQLSpecObjectStoreBackend(store=store, **auth_kwargs)
    assert store.token_cache is None
    assert store.supports_signing is False


async def test_sqlspec_object_store_backend_protocol_pipeline_and_arrow_streaming(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """SQLSpec ObjectStoreBackend satisfies ObjectStoreProtocol and drives sync/async pipelines and Arrow streaming."""
    store = SyncObjectStore(
        tmp_path.as_uri(),
        signing=SigningConfig(
            provider="hmac",
            hmac_secret="sqlspec-export-signing-key",
            endpoint="https://exports.example.com",
        ),
    )
    backend = SQLSpecObjectStoreBackend(store=store, base_path="warehouse")
    assert isinstance(backend, SQLSpecObjectStoreBackend)
    assert isinstance(backend, ObjectStoreProtocol)
    assert backend.supports_signing is True
    assert backend.supports_direct_arrow_write("parquet") is True
    assert backend.supports_direct_arrow_write("arrow-ipc") is True
    assert backend.supports_direct_arrow_write("csv") is True
    assert backend.supports_direct_arrow_write("jsonl") is False

    registry = SQLSpecStorageRegistry()
    expected_registry = SQLSpecStorageRegistry()
    expected_registry.register_alias("lake", tmp_path.as_uri(), base_path="warehouse")
    register_storage_alias("lake", tmp_path.as_uri(), registry=registry, base_path="warehouse")
    assert registry.is_alias_registered("lake")
    assert registry._alias_configs == expected_registry._alias_configs
    assert "_alias_configs" not in Path(sqlspec_storage_mod.__file__).read_text(encoding="utf-8")
    alias_backend = registry.get("lake")
    assert isinstance(alias_backend, ObjectStoreProtocol)

    pipeline: Any = (
        SyncStoragePipeline(registry=registry) if mode == "sync" else AsyncStoragePipeline(registry=registry)
    )
    resolved_target = pipeline.resolve_destination("alias://lake/exports/metrics.jsonl")
    assert resolved_target.protocol == "file"

    rows = [
        {"id": 1, "metric": "latency_ms", "value": 1.25},
        {"id": 2, "metric": "qps", "value": 185000.0},
    ]
    row_telemetry = await settle(mode, pipeline.write_rows(rows, "alias://lake/exports/metrics.jsonl"))
    assert row_telemetry.get("rows_processed") == 2
    assert row_telemetry.get("backend") == alias_backend.backend_type
    if mode == "sync":
        raw_jsonl = b"".join(pipeline.stream_read("alias://lake/exports/metrics.jsonl", chunk_size=16))
    else:
        raw_jsonl = b"".join(
            [
                chunk
                async for chunk in await pipeline.stream_read_async("alias://lake/exports/metrics.jsonl", chunk_size=16)
            ]
        )
    assert [decode_json(line) for line in raw_jsonl.splitlines() if line] == rows

    table = pa.Table.from_pylist(rows)
    arrow_telemetry = await settle(mode, pipeline.write_arrow(table, "alias://lake/exports/pipeline_metrics.parquet"))
    assert arrow_telemetry.get("rows_processed") == 2
    assert arrow_telemetry.get("backend") == alias_backend.backend_type
    read_arrow_fn = pipeline.read_arrow if mode == "sync" else pipeline.read_arrow_async
    pipeline_table, read_telemetry = await settle(
        mode,
        read_arrow_fn("alias://lake/exports/pipeline_metrics.parquet", file_format="parquet"),
    )
    assert read_telemetry.get("rows_processed") == 2
    assert read_telemetry.get("backend") == alias_backend.backend_type
    assert pipeline_table.to_pylist() == rows

    write_bytes = getattr(backend, f"write_bytes_{mode}")
    read_bytes = getattr(backend, f"read_bytes_{mode}")
    write_text = getattr(backend, f"write_text_{mode}")
    read_text = getattr(backend, f"read_text_{mode}")
    open_write_stream = getattr(backend, f"open_write_stream_{mode}")
    delete_obj = getattr(backend, f"delete_{mode}")
    exists_obj = getattr(backend, f"exists_{mode}")
    list_objs = getattr(backend, f"list_objects_{mode}")
    copy_obj = getattr(backend, f"copy_{mode}")
    move_obj = getattr(backend, f"move_{mode}")
    get_meta = getattr(backend, f"get_metadata_{mode}")
    write_arrow = getattr(backend, f"write_arrow_{mode}")
    read_arrow = getattr(backend, f"read_arrow_{mode}")
    sign_obj = getattr(backend, f"sign_{mode}")

    await settle(mode, write_bytes("exports/raw.bin", b"v1"))
    with pytest.raises(FileExistsError):
        await settle(mode, write_bytes("exports/raw.bin", b"v2", overwrite=False))
    assert await settle(mode, read_bytes("exports/raw.bin")) == b"v1"

    await settle(mode, write_text("exports/note.txt", "first"))
    with pytest.raises(FileExistsError):
        await settle(mode, write_text("exports/note.txt", "second", overwrite=False))
    assert await settle(mode, read_text("exports/note.txt")) == "first"

    async with enter_context(mode, open_write_stream("exports/streamed.bin")) as stream:
        await settle(mode, stream.write(b"part-a-"))
        await settle(mode, stream.write(b"part-b"))
    assert await settle(mode, read_bytes("exports/streamed.bin")) == b"part-a-part-b"
    with pytest.raises(FileExistsError):
        async with enter_context(mode, open_write_stream("exports/streamed.bin", overwrite=False)) as stream:
            await settle(mode, stream.write(b"blocked"))

    await settle(mode, copy_obj("exports/note.txt", "exports/note_copy.txt"))
    await settle(mode, move_obj("exports/note_copy.txt", "exports/note_moved.txt"))
    meta = await settle(mode, get_meta("exports/note_moved.txt"))
    assert meta["size"] == len(b"first")
    await settle(mode, delete_obj("exports/note_moved.txt"))
    assert not await settle(mode, exists_obj("exports/note_moved.txt"))

    await settle(mode, write_bytes("nested/a.txt", b"a"))
    await settle(mode, write_bytes("nested/sub/b.txt", b"b"))
    with pytest.raises(IsADirectoryError):
        await settle(mode, delete_obj("nested", recursive=False))
    assert await settle(mode, exists_obj("nested/a.txt")) is True
    await settle(mode, delete_obj("nested", recursive=True))
    assert await settle(mode, list_objs("nested")) == []

    await settle(mode, write_arrow("exports/metrics.parquet", table))
    parquet_raw = await settle(mode, read_bytes("exports/metrics.parquet"))
    assert parquet_raw[:4] == b"PAR1"
    assert parquet_raw[-4:] == b"PAR1"
    parquet_table = await settle(mode, read_arrow("exports/metrics.parquet"))
    assert parquet_table.to_pylist() == rows

    if mode == "sync":
        streamed_batches = list(backend.stream_arrow_sync("exports/metrics.parquet", batch_size=1))
    else:
        streamed_batches = [
            batch async for batch in backend.stream_arrow_async("exports/metrics.parquet", batch_size=1)
        ]
    assert sum(batch.num_rows for batch in streamed_batches) == 2

    await settle(mode, write_arrow("exports/metrics.ipc", table))
    ipc_table = await settle(mode, read_arrow("exports/metrics.ipc"))
    assert ipc_table.to_pylist() == rows

    signed_single = await settle(mode, sign_obj("exports/metrics.parquet", expires_in=900))
    assert "X-Vtb-Signature=" in signed_single
    signed_upload = await settle(mode, sign_obj(["exports/new.parquet"], expires_in=300, for_upload=True))
    assert len(signed_upload) == 1
    assert "X-Vtb-Method=PUT" in signed_upload[0]

    response = backend.stream_response(
        "exports/metrics.parquet",
        chunk_size=64,
        media_type="application/vnd.apache.parquet",
        filename="metrics.parquet",
    )
    assert isinstance(response, StreamingStorageResponse)
    assert response.headers["Content-Disposition"] == 'attachment; filename="metrics.parquet"'
    assert b"".join(bytes(chunk) for chunk in response.iter_chunks()) == parquet_raw

    descriptor = {"dataset": "metrics", "partition": "2026-10-31"}
    encoded = ArrowFlightSerializer.serialize_descriptor(descriptor)
    assert ArrowFlightSerializer.deserialize_descriptor(encoded) == descriptor


async def test_streaming_storage_response_chunks_match_across_sync_and_async_iteration() -> None:
    """A store-backed StreamingStorageResponse yields identical bounded chunks through sync and async iteration."""
    store = SyncObjectStore.from_memory("streaming-export-test")
    store.put("blobs/sample.bin", b"abcdefghij")
    resp = StreamingStorageResponse(store=store, key="blobs/sample.bin", total_size=10, chunk_size=4)
    sync_chunks = [bytes(c) for c in resp.iter_chunks()]
    async_chunks = [bytes(c) async for c in resp.aiter_chunks()]
    assert sync_chunks == [b"abcd", b"efgh", b"ij"]
    assert async_chunks == [b"abcd", b"efgh", b"ij"]


async def test_object_store_backend_write_arrow_cursor_and_uri_qualified_globs(tmp_path: Path) -> None:
    """Verify ObjectStoreBackend write_arrow_cursor_[sync|async], URI-qualified globs, and token_cache handoff."""
    cursor_part_0 = ArrowCursor.from_rows(
        [{"id": 1, "region": "us"}, {"id": 2, "region": "eu"}],
        threshold_rows=1,
    )
    cursor_part_1 = ArrowCursor.from_rows(
        [{"id": 3, "region": "apac"}, {"id": 4, "region": "us"}],
        threshold_rows=1,
    )

    mem_backend = SQLSpecObjectStoreBackend("memory://", base_path="warehouse")
    mem_backend.write_arrow_cursor_sync("snapshots/batch.ipc", cursor_part_0)
    ipc_table = mem_backend.read_arrow_sync("snapshots/batch.ipc")
    assert ipc_table.to_pylist() == [{"id": 1, "region": "us"}, {"id": 2, "region": "eu"}]

    token_cache = SyncGcpTokenCache({"access_token": "initial-token"}, allow_ambient_adc=False)
    gcs_sim_store = SyncObjectStore(LocalConfig(root=tmp_path / "gcs-sim"), token_cache=token_cache)
    gcs_backend = SQLSpecObjectStoreBackend("gs://analytics-bucket", store=gcs_sim_store)
    assert gcs_backend.sync_store.token_cache is token_cache
    assert gcs_backend.async_store.token_cache is not None
    assert isinstance(gcs_backend.async_store.token_cache, AsyncGcpTokenCache)

    gcs_backend.write_arrow_cursor_sync(
        "gs://analytics-bucket/events/dt=2026-11-01/part-0.parquet",
        cursor_part_0,
    )
    await gcs_backend.write_arrow_cursor_async(
        "gs://analytics-bucket/events/dt=2026-11-02/part-1.parquet",
        cursor_part_1,
    )

    sync_matches = gcs_backend.glob_sync("gs://analytics-bucket/events/dt=*/part-*.parquet")
    async_matches = await gcs_backend.glob_async("gs://analytics-bucket/events/dt=*/part-*.parquet")
    assert sorted(sync_matches) == [
        "events/dt=2026-11-01/part-0.parquet",
        "events/dt=2026-11-02/part-1.parquet",
    ]
    assert sorted(async_matches) == sorted(sync_matches)

    streamed_rows: list[dict[str, object]] = []
    for batch in gcs_backend.stream_arrow_sync("gs://analytics-bucket/events/dt=*/part-*.parquet"):
        streamed_rows.extend(batch.to_pylist())
    assert sorted(streamed_rows, key=lambda r: int(str(r["id"]))) == [
        {"id": 1, "region": "us"},
        {"id": 2, "region": "eu"},
        {"id": 3, "region": "apac"},
        {"id": 4, "region": "us"},
    ]

    with pytest.raises(ValueError, match="does not match store URI"):
        gcs_backend.glob_sync("gs://other-bucket/events/*.parquet")

    cursor_part_0.close()
    cursor_part_1.close()


async def test_sqlspec_integrity_read_write_and_stream_options(mode: Literal["sync", "async"]) -> None:
    """SQLSpec ObjectStoreBackend advertises direct Arrow writes and enforces integrity options."""
    backend = SQLSpecObjectStoreBackend("memory://")
    assert backend.supports_direct_arrow_write("parquet") is True
    assert backend.supports_direct_arrow_write("arrow-ipc") is True
    assert backend.supports_direct_arrow_write("csv") is True
    assert backend.supports_direct_arrow_write("jsonl") is False

    payload = _RFC3720_DIGITS
    exp_sha = hashlib.sha256(payload).hexdigest()
    exp_crc = _RFC3720_DIGITS_CRC32C
    exp_md5 = hashlib.md5(payload).hexdigest()

    write_bytes = getattr(backend, f"write_bytes_{mode}")
    read_bytes = getattr(backend, f"read_bytes_{mode}")
    put_stream = getattr(backend, f"put_stream_{mode}")

    await settle(
        mode,
        write_bytes(
            "bytes/item.bin",
            payload,
            checksum=True,
            expected_sha256=exp_sha,
            expected_crc32c=exp_crc,
            expected_md5=exp_md5,
        ),
    )
    assert await settle(mode, read_bytes("bytes/item.bin", expected_sha256=exp_sha)) == payload
    with pytest.raises(IntegrityError):
        await settle(mode, read_bytes("bytes/item.bin", expected_sha256="0" * 64))

    async def async_chunks() -> AsyncIterator[bytes]:
        yield payload[:4]
        yield payload[4:]

    chunks: Any = async_chunks() if mode == "async" else [payload[:4], payload[4:]]
    stream_res = await settle(mode, put_stream("stream/item.bin", chunks, checksum=True, expected_sha256=exp_sha))
    assert (stream_res.sha256, stream_res.crc32c, stream_res.md5) == (exp_sha, exp_crc, exp_md5)


async def test_sqlspec_arrow_write_options_normalization_and_validation(mode: Literal["sync", "async"]) -> None:
    """SQLSpec normalizes format_hint, write_options, and None compression while failing on bad kwargs."""
    backend = SQLSpecObjectStoreBackend("memory://")
    table = pa.table({"id": [1, 2, 3, 4], "city": ["nyc", "sfo", "lax", "sea"]})
    write_arrow = getattr(backend, f"write_arrow_{mode}")
    read_bytes = getattr(backend, f"read_bytes_{mode}")
    read_arrow = getattr(backend, f"read_arrow_{mode}")

    await settle(
        mode,
        write_arrow(
            "norm/zstd.data",
            table,
            format_hint="parquet",
            compression="zstd",
            write_options={"row_group_size": 2},
            checksum=True,
        ),
    )
    raw = await settle(mode, read_bytes("norm/zstd.data"))
    roundtrip = await settle(mode, read_arrow("norm/zstd.data", file_format="parquet"))
    await settle(mode, write_arrow("norm/default.parquet", table, compression=None))
    with pytest.raises(TypeError):
        await settle(mode, write_arrow("norm/bad.parquet", table, unknown_parquet_codec_opt=True))

    assert roundtrip.to_pydict() == table.to_pydict()
    meta = pq.ParquetFile(BytesIO(raw)).metadata
    assert meta.num_row_groups == 2
    assert meta.row_group(0).column(0).compression == "ZSTD"


@pytest.mark.parametrize("method", ["write_arrow", "write_arrow_cursor"])
async def test_sqlspec_arrow_integrity_mismatch_preserves_prior_object(
    mode: Literal["sync", "async"],
    method: str,
) -> None:
    """SQLSpec Arrow write methods reject mismatched expected digests and preserve prior bytes."""
    backend = SQLSpecObjectStoreBackend("memory://")
    key = f"arrow/{method}.parquet"
    sentinel = b"sentinel-before-mismatch"
    backend.write_bytes_sync(key, sentinel)
    table = pa.table({"id": [1, 2, 3], "val": ["a", "b", "c"]})
    payload: Any = table if method == "write_arrow" else table.to_reader()
    writer = getattr(backend, f"{method}_{mode}")

    with pytest.raises(IntegrityError):
        await settle(mode, writer(key, payload, expected_sha256="0" * 64))

    assert backend.read_bytes_sync(key) == sentinel


async def test_sqlspec_midstream_reader_failure_aborts_multipart_upload(mode: Literal["sync", "async"]) -> None:
    """Mid-stream RecordBatchReader failure aborts multipart upload and keeps prior bytes intact."""
    backend = SQLSpecObjectStoreBackend("memory://")
    key = "cursor/abort.parquet"
    prior = b"existing-valid-parquet"
    backend.write_bytes_sync(key, prior)
    schema = pa.schema([("id", pa.int64())])

    def failing_stream() -> Iterator[pa.RecordBatch]:
        yield pa.record_batch([pa.array([1, 2])], schema=schema)
        raise RuntimeError("broken arrow reader")

    reader = pa.RecordBatchReader.from_batches(schema, failing_stream())
    writer = getattr(backend, f"write_arrow_cursor_{mode}")
    with pytest.raises(RuntimeError, match="broken arrow reader"):
        await settle(mode, writer(key, reader))

    assert backend.read_bytes_sync(key) == prior


async def test_sqlspec_large_arrow_write_emits_bounded_chunks(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct SQLSpec Arrow writes stream 200k rows as bounded chunks instead of a monolithic buffer."""
    backend = SQLSpecObjectStoreBackend("memory://")
    row_count = 200_000
    table = pa.table(
        {
            "id": pa.array(range(row_count), type=pa.int64()),
            "tag": pa.array([f"item-{idx:06d}" for idx in range(row_count)]),
        }
    )
    chunk_sizes: list[int] = []

    if mode == "async":
        orig_async_put_stream = AsyncObjectStore.put_stream

        async def recording_async_put_stream(self: AsyncObjectStore, path: str, chunks: Any, **kwargs: Any) -> Any:
            async def tracked() -> AsyncIterator[bytes]:
                async for chunk in chunks:
                    raw = bytes(chunk)
                    chunk_sizes.append(len(raw))
                    yield raw

            return await orig_async_put_stream(self, path, tracked(), **kwargs)

        monkeypatch.setattr(AsyncObjectStore, "put_stream", recording_async_put_stream)
    else:
        orig_sync_put_stream = SyncObjectStore.put_stream

        def recording_sync_put_stream(self: SyncObjectStore, path: str, chunks: Any, **kwargs: Any) -> Any:
            def tracked() -> Iterator[bytes]:
                for chunk in chunks:
                    raw = bytes(chunk)
                    chunk_sizes.append(len(raw))
                    yield raw

            return orig_sync_put_stream(self, path, tracked(), **kwargs)

        monkeypatch.setattr(SyncObjectStore, "put_stream", recording_sync_put_stream)

    await settle(mode, getattr(backend, f"write_arrow_{mode}")("large/table.parquet", table, row_group_size=10_000))
    read_back = await settle(mode, getattr(backend, f"read_arrow_{mode}")("large/table.parquet"))

    assert read_back.num_rows == row_count
    assert len(chunk_sizes) >= 20
    assert max(chunk_sizes) < table.nbytes / 5


@pytest.mark.parametrize("adapter", ["sqlspec", "alchemy"])
@pytest.mark.parametrize(
    ("raw_format", "expected_kind"),
    [
        ("Parquet", "parquet"),
        (" PARQUET ", "parquet"),
        ("ARROW", "arrow-ipc"),
        ("Feather", "arrow-ipc"),
        ("IPC", "arrow-ipc"),
        ("CSV", "csv"),
        (" csv ", "csv"),
    ],
)
async def test_arrow_adapters_normalize_case_insensitive_formats(
    mode: Literal["sync", "async"],
    adapter: str,
    raw_format: str,
    expected_kind: str,
) -> None:
    """SQLSpec and Alchemy Arrow writers normalize case-insensitive format names to Parquet, IPC, or CSV."""
    table = pa.table({"id": [1, 2], "tag": ["x", "y"]})
    if adapter == "sqlspec":
        sqlspec_backend = SQLSpecObjectStoreBackend("memory://")
        await settle(
            mode, getattr(sqlspec_backend, f"write_arrow_{mode}")("items/out.parquet", table, file_format=raw_format)
        )
        raw = await settle(mode, getattr(sqlspec_backend, f"read_bytes_{mode}")("items/out.parquet"))
        decoded = await settle(
            mode, getattr(sqlspec_backend, f"read_arrow_{mode}")("items/out.parquet", file_format=raw_format)
        )
        assert decoded.to_pydict() == table.to_pydict()
    else:
        alchemy_backend = AlchemyObjectStoreBackend(key="alchemy-fmt", fs="memory://")
        save_fn = alchemy_backend.save_arrow_async if mode == "async" else alchemy_backend.save_arrow
        await settle(mode, save_fn("items/out.parquet", table, format=raw_format))
        raw = bytes(alchemy_backend.sync_store.get("items/out.parquet"))

    assert (raw[:4] == b"PAR1" and raw[-4:] == b"PAR1") is (expected_kind == "parquet")
    if expected_kind == "csv":
        assert raw.startswith(b'"id","tag"\n')


@pytest.mark.parametrize("adapter", ["sqlspec", "alchemy"])
@pytest.mark.parametrize("bad_format", ["jsonl", "json", "orc"])
async def test_arrow_adapters_reject_unsupported_formats(
    mode: Literal["sync", "async"],
    adapter: str,
    bad_format: str,
) -> None:
    """SQLSpec and Alchemy Arrow methods reject non-Arrow formats instead of silently encoding IPC."""
    table = pa.table({"id": [1]})
    if adapter == "sqlspec":
        sqlspec_backend = SQLSpecObjectStoreBackend("memory://")
        with pytest.raises(ValueError, match="Unsupported Arrow format"):
            await settle(
                mode,
                getattr(sqlspec_backend, f"write_arrow_{mode}")("items/out.parquet", table, file_format=bad_format),
            )
        with pytest.raises(ValueError, match="Unsupported Arrow format"):
            await settle(
                mode,
                getattr(sqlspec_backend, f"read_arrow_{mode}")("items/out.parquet", file_format=bad_format),
            )
    else:
        alchemy_backend = AlchemyObjectStoreBackend(key="alchemy-bad-fmt", fs="memory://")
        save_fn = alchemy_backend.save_arrow_async if mode == "async" else alchemy_backend.save_arrow
        with pytest.raises(ValueError, match="Unsupported Arrow format"):
            await settle(mode, save_fn("items/out.parquet", table, format=bad_format))


def _arrow_extension(file_format: ArrowWriteFormat) -> str:
    if file_format == "parquet":
        return "parquet"
    if file_format == "csv":
        return "csv"
    return "ipc"


@pytest.mark.parametrize("file_format", ["parquet", "arrow-ipc", "csv"])
async def test_sqlspec_pipeline_and_backend_arrow_formats_roundtrip(
    mode: Literal["sync", "async"],
    tmp_path: Path,
    file_format: ArrowWriteFormat,
) -> None:
    """Sync/AsyncStoragePipeline and ObjectStoreBackend round-trip Parquet, Arrow IPC, and CSV."""
    registry = ObjectStoreRegistry()
    register_storage_alias("lake", tmp_path.as_uri(), registry=registry, backend="vertebra", base_path="warehouse")
    assert isinstance(registry.get("lake"), SQLSpecObjectStoreBackend)
    store = SyncObjectStore.from_local(tmp_path)
    backend = SQLSpecObjectStoreBackend(store=store, base_path="warehouse")
    table = pa.table({"id": [1, 2, 3, 4], "label": ["alpha", "beta", "gamma", "delta"]})
    ext = _arrow_extension(file_format)
    pipeline_dest = f"alias://lake/pipeline/items.{ext}"
    direct_key = f"direct/items.{ext}"
    cursor_key = f"cursor/items.{ext}"

    pipeline: Any = (
        AsyncStoragePipeline(registry=registry) if mode == "async" else SyncStoragePipeline(registry=registry)
    )
    pipeline_read = pipeline.read_arrow_async if mode == "async" else pipeline.read_arrow
    write_tel = await settle(mode, pipeline.write_arrow(table, pipeline_dest, format_hint=file_format))
    read_table, read_tel = await settle(mode, pipeline_read(pipeline_dest, file_format=file_format))
    await settle(mode, getattr(backend, f"write_arrow_{mode}")(direct_key, table))
    direct_table = await settle(mode, getattr(backend, f"read_arrow_{mode}")(direct_key))
    await settle(mode, getattr(backend, f"write_arrow_cursor_{mode}")(cursor_key, table.to_reader(max_chunksize=2)))
    if mode == "async":
        streamed = [
            batch async for batch in backend.stream_arrow_async(cursor_key, file_format=file_format, batch_size=2)
        ]
    else:
        streamed = list(backend.stream_arrow_sync(cursor_key, file_format=file_format, batch_size=2))

    assert write_tel.get("rows_processed") == 4
    assert read_tel.get("rows_processed") == 4
    assert read_table.to_pydict() == table.to_pydict()
    assert direct_table.to_pydict() == table.to_pydict()
    assert [batch.num_rows for batch in streamed] == [2, 2]
    assert pa.Table.from_batches(streamed).to_pydict() == table.to_pydict()

    if file_format == "csv":
        mem_store = SyncObjectStore("memory://")
        mem_backend = SQLSpecObjectStoreBackend(store=mem_store)
        await settle(
            mode,
            getattr(mem_backend, f"write_arrow_{mode}")("custom.csv", table, write_options={"delimiter": ";"}),
        )
        if mode == "async":
            projected = [
                batch
                async for batch in mem_backend.stream_arrow_async(
                    "custom.csv", file_format="csv", batch_size=2, delimiter=";", columns=["id"]
                )
            ]
        else:
            projected = list(
                mem_backend.stream_arrow_sync(
                    "custom.csv", file_format="csv", batch_size=2, delimiter=";", columns=["id"]
                )
            )
        assert mem_store.head("custom.csv").content_type == "text/csv"
        assert pa.Table.from_batches(projected).to_pydict() == {"id": [1, 2, 3, 4]}


@pytest.mark.parametrize("file_format", ["parquet", "arrow-ipc", "csv"])
@pytest.mark.parametrize("surface", ["pipeline", "backend_table", "backend_cursor", "if_not_exists"])
async def test_sqlspec_arrow_overwrite_false_preserves_existing_object(
    mode: Literal["sync", "async"],
    tmp_path: Path,
    file_format: ArrowWriteFormat,
    surface: str,
) -> None:
    """overwrite=False and if_not_exists=True reject clobbering existing objects across all Arrow formats."""
    registry = ObjectStoreRegistry()
    register_storage_alias("lake", tmp_path.as_uri(), registry=registry, backend="vertebra")
    assert isinstance(registry.get("lake"), SQLSpecObjectStoreBackend)
    backend = SQLSpecObjectStoreBackend(LocalConfig(root=tmp_path))
    ext = _arrow_extension(file_format)
    key = f"protected/{surface}.{ext}"
    dest = f"alias://lake/{key}"
    initial = pa.table({"id": [1, 2], "name": ["keep-a", "keep-b"]})
    replacement = pa.table({"id": [99], "name": ["clobber"]})
    pipeline_cls: Any = AsyncStoragePipeline if mode == "async" else SyncStoragePipeline
    write_arrow = getattr(backend, f"write_arrow_{mode}")
    write_cursor = getattr(backend, f"write_arrow_cursor_{mode}")
    read_bytes = getattr(backend, f"read_bytes_{mode}")
    read_arrow = getattr(backend, f"read_arrow_{mode}")

    await settle(mode, write_arrow(key, initial, file_format=file_format))
    initial_bytes = await settle(mode, read_bytes(key))
    with pytest.raises(FileExistsError):
        if surface == "pipeline":
            await settle(
                mode,
                pipeline_cls(registry=registry).write_arrow(
                    replacement, dest, format_hint=file_format, overwrite=False
                ),
            )
        elif surface == "backend_table":
            await settle(mode, write_arrow(key, replacement, file_format=file_format, overwrite=False))
        elif surface == "backend_cursor":
            await settle(mode, write_cursor(key, replacement.to_reader(), file_format=file_format, overwrite=False))
        else:
            await settle(mode, write_arrow(key, replacement, file_format=file_format, if_not_exists=True))
    assert await settle(mode, read_bytes(key)) == initial_bytes
    assert (await settle(mode, read_arrow(key, file_format=file_format))).to_pydict() == initial.to_pydict()

    if surface == "pipeline":
        await settle(
            mode,
            pipeline_cls(registry=registry).write_arrow(replacement, dest, format_hint=file_format, overwrite=True),
        )
    else:
        await settle(mode, write_arrow(key, replacement, file_format=file_format, overwrite=True))
    assert (await settle(mode, read_arrow(key, file_format=file_format))).to_pydict() == replacement.to_pydict()


@pytest.mark.parametrize("file_format", ["parquet", "arrow-ipc", "csv"])
@pytest.mark.parametrize("surface", ["pipeline", "backend"])
async def test_sqlspec_arrow_midstream_failure_and_cancellation_abort_upload(
    tmp_path: Path, file_format: ArrowWriteFormat, surface: str
) -> None:
    """Mid-stream batch errors and async task cancellation abort multipart uploads without corrupting objects."""
    registry = ObjectStoreRegistry()
    register_storage_alias("lake", tmp_path.as_uri(), registry=registry, backend="vertebra")
    assert isinstance(registry.get("lake"), SQLSpecObjectStoreBackend)
    backend = SQLSpecObjectStoreBackend(LocalConfig(root=tmp_path))
    ext = _arrow_extension(file_format)
    schema = pa.schema([("id", pa.int64()), ("blob", pa.string())])
    prior_table = pa.table({"id": [10, 20], "blob": ["intact-a", "intact-b"]})
    existing_key = f"abort/existing-{surface}.{ext}"
    fresh_key = f"abort/fresh-{surface}.{ext}"
    backend.write_arrow_sync(existing_key, prior_table, file_format=file_format)
    prior_bytes = backend.read_bytes_sync(existing_key)
    wopts = {"row_group_size": 2} if file_format == "parquet" else None

    def failing_batches() -> Iterator[pa.RecordBatch]:
        yield pa.record_batch([pa.array([1, 2]), pa.array(["x" * 1024, "y" * 1024])], schema=schema)
        raise RuntimeError("mid-stream generator boom")

    with pytest.raises(RuntimeError, match="mid-stream generator boom"):
        if surface == "pipeline":
            SyncStoragePipeline(registry=registry).write_arrow_batches(
                f"alias://lake/{existing_key}",
                pa.RecordBatchReader.from_batches(schema, failing_batches()),
                file_format=file_format,
                write_options=wopts,
            )
        else:
            backend.write_arrow_cursor_sync(
                existing_key,
                pa.RecordBatchReader.from_batches(schema, failing_batches()),
                file_format=file_format,
                write_options=wopts,
            )
    assert backend.read_bytes_sync(existing_key) == prior_bytes

    with pytest.raises(RuntimeError, match="mid-stream generator boom"):
        if surface == "pipeline":
            await AsyncStoragePipeline(registry=registry).write_arrow_batches_async(
                f"alias://lake/{fresh_key}",
                pa.RecordBatchReader.from_batches(schema, failing_batches()),
                file_format=file_format,
                write_options=wopts,
            )
        else:
            await backend.write_arrow_cursor_async(
                fresh_key,
                pa.RecordBatchReader.from_batches(schema, failing_batches()),
                file_format=file_format,
                write_options=wopts,
            )
    assert not await backend.exists_async(fresh_key)

    loop = asyncio.get_running_loop()
    yielded_first = asyncio.Event()
    unblock = threading.Event()

    def blocking_batches() -> Iterator[pa.RecordBatch]:
        yield pa.record_batch([pa.array([1, 2]), pa.array(["x" * 4096, "y" * 4096])], schema=schema)
        loop.call_soon_threadsafe(yielded_first.set)
        unblock.wait(timeout=5.0)
        yield pa.record_batch([pa.array([3, 4]), pa.array(["z" * 4096, "w" * 4096])], schema=schema)

    coro: Coroutine[Any, Any, Any]
    if surface == "pipeline":
        coro = AsyncStoragePipeline(registry=registry).write_arrow_batches_async(
            f"alias://lake/{existing_key}",
            pa.RecordBatchReader.from_batches(schema, blocking_batches()),
            file_format=file_format,
            write_options=wopts,
        )
    else:
        coro = backend.write_arrow_cursor_async(
            existing_key,
            pa.RecordBatchReader.from_batches(schema, blocking_batches()),
            file_format=file_format,
            write_options=wopts,
        )

    task = asyncio.create_task(coro)
    try:
        await asyncio.wait_for(yielded_first.wait(), timeout=5.0)
        task.cancel()
        unblock.set()
        with pytest.raises(CancelledError):
            await task
    finally:
        unblock.set()
        if not task.done():
            task.cancel()
            with contextlib.suppress(BaseException):
                await task

    assert await backend.read_bytes_async(existing_key) == prior_bytes
    assert (
        await backend.read_arrow_async(existing_key, file_format=file_format)
    ).to_pydict() == prior_table.to_pydict()


@pytest.mark.parametrize("file_format", ["parquet", "arrow-ipc", "csv"])
@pytest.mark.parametrize("surface", ["pipeline", "backend"])
async def test_sqlspec_arrow_streaming_tracemalloc_peak_bounded(
    mode: Literal["sync", "async"],
    tmp_path: Path,
    file_format: ArrowWriteFormat,
    surface: str,
) -> None:
    """Multi-batch streaming keeps Python tracemalloc peak memory bounded well below total payload size."""
    registry = ObjectStoreRegistry()
    register_storage_alias("lake", tmp_path.as_uri(), registry=registry, backend="vertebra")
    assert isinstance(registry.get("lake"), SQLSpecObjectStoreBackend)
    backend = SQLSpecObjectStoreBackend(LocalConfig(root=tmp_path))
    schema = pa.schema([("id", pa.int64()), ("payload", pa.string())])
    num_batches = 160 if surface == "pipeline" else 32
    rows_per_batch = 128
    row_body = "a" * 4096

    def generate_batches() -> Iterator[pa.RecordBatch]:
        for batch_idx in range(num_batches):
            base = batch_idx * rows_per_batch
            ids = pa.array(range(base, base + rows_per_batch), type=pa.int64())
            payloads = pa.array([f"{batch_idx:06d}-{row_body}" for _ in range(rows_per_batch)], type=pa.string())
            yield pa.record_batch([ids, payloads], schema=schema)

    ext = _arrow_extension(file_format)
    key = f"bounded/{surface}-{mode}.{ext}"
    dest = f"alias://lake/{key}"
    wopts: dict[str, Any] | None = (
        {"row_group_size": 256, "use_dictionary": False} if file_format == "parquet" else None
    )
    comp = "NONE" if file_format == "parquet" else None
    backend_extra: dict[str, Any] = {"compression": "NONE", **(wopts or {})} if file_format == "parquet" else {}
    reader = pa.RecordBatchReader.from_batches(schema, generate_batches())

    tracemalloc.start()
    try:
        if surface == "pipeline":
            if mode == "async":
                await AsyncStoragePipeline(registry=registry).write_arrow_batches_async(
                    dest, reader, file_format=file_format, compression=comp, write_options=wopts
                )
            else:
                SyncStoragePipeline(registry=registry).write_arrow_batches(
                    dest, reader, file_format=file_format, compression=comp, write_options=wopts
                )
        else:
            await settle(
                mode,
                getattr(backend, f"write_arrow_cursor_{mode}")(key, reader, file_format=file_format, **backend_extra),
            )
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    meta = await settle(mode, getattr(backend, f"get_metadata_{mode}")(key))
    stored_size = int(cast("int", meta["size"]))
    min_stored_mb = 75 if surface == "pipeline" else 14
    assert stored_size >= min_stored_mb * 1024 * 1024
    assert peak < stored_size * 0.35
    total_rows = sum(
        batch.num_rows
        for batch in backend.stream_arrow_sync(key, file_format=file_format, batch_size=512, columns=["id"])
    )
    assert total_rows == num_batches * rows_per_batch


async def _run_arrow_format_surface(
    mode: Literal["sync", "async"],
    backend: SQLSpecObjectStoreBackend,
    operation: str,
    key: str,
    table: pa.Table,
    **kwargs: Any,
) -> pa.Table | None:
    """Invoke one Arrow read or write surface of the SQLSpec backend with extra keyword arguments."""
    if operation == "write":
        await settle(mode, getattr(backend, f"write_arrow_{mode}")(key, table, **kwargs))
        return None
    if operation == "cursor":
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        payload = sink.getvalue().to_pybytes()
        await settle(mode, getattr(backend, f"write_arrow_cursor_{mode}")(key, payload, **kwargs))
        return None
    return cast("pa.Table", await settle(mode, getattr(backend, f"read_arrow_{mode}")(key, **kwargs)))


@pytest.mark.parametrize("operation", _ARROW_FORMAT_OPS)
@pytest.mark.parametrize(
    ("file_format", "format_hint"),
    [("parquet", "parquet"), ("arrow-ipc", "ipc"), ("arrow", "feather"), ("CSV", "csv")],
    ids=["parquet", "ipc-alias", "arrow-feather-alias", "csv-case"],
)
async def test_sqlspec_arrow_accepts_matching_file_format_and_format_hint(
    mode: Literal["sync", "async"],
    operation: str,
    file_format: str,
    format_hint: str,
) -> None:
    """Passing `file_format` and `format_hint` naming the same format reads and writes normally."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig(namespace=f"sqlspec-arrow-both-{operation}-{mode}-{format_hint}"))
    table = pa.table({"id": [1, 2], "label": ["a", "b"]})
    if operation == "read":
        backend.write_arrow_sync("data.bin", table, file_format=file_format)

    result = await _run_arrow_format_surface(
        mode, backend, operation, "data.bin", table, file_format=file_format, format_hint=format_hint
    )

    stored = result if result is not None else backend.read_arrow_sync("data.bin", file_format=file_format)
    assert stored.equals(table)


@pytest.mark.parametrize("operation", _ARROW_FORMAT_OPS)
@pytest.mark.parametrize(
    ("file_format", "format_hint"),
    [("parquet", "csv"), ("csv", "arrow-ipc"), ("ipc", "parquet")],
)
async def test_sqlspec_arrow_rejects_conflicting_file_format_and_format_hint(
    mode: Literal["sync", "async"],
    operation: str,
    file_format: str,
    format_hint: str,
) -> None:
    """Conflicting `file_format` and `format_hint` raise `ValueError` naming both and write nothing."""
    backend = SQLSpecObjectStoreBackend(
        MemoryConfig(namespace=f"sqlspec-arrow-conflict-{operation}-{mode}-{file_format}")
    )
    table = pa.table({"id": [1, 2]})
    if operation == "read":
        backend.write_arrow_sync("data.bin", table, file_format=file_format)

    with pytest.raises(ValueError, match=rf"file_format='{file_format}'.*format_hint='{format_hint}'"):
        await _run_arrow_format_surface(
            mode, backend, operation, "data.bin", table, file_format=file_format, format_hint=format_hint
        )

    assert backend.exists_sync("data.bin") is (operation == "read")


@pytest.mark.parametrize("operation", ["write", "cursor"])
async def test_sqlspec_arrow_overwrite_none_uses_default_overwrite(
    mode: Literal["sync", "async"],
    operation: str,
) -> None:
    """`overwrite=None` means the default, so an existing object is replaced."""
    backend = SQLSpecObjectStoreBackend(MemoryConfig(namespace=f"sqlspec-arrow-overwrite-none-{operation}-{mode}"))
    original = pa.table({"id": [1]})
    replacement = pa.table({"id": [2, 3]})
    backend.write_arrow_sync("data.parquet", original)

    await _run_arrow_format_surface(mode, backend, operation, "data.parquet", replacement, overwrite=None)

    assert backend.read_arrow_sync("data.parquet").equals(replacement)


def test_sqlspec_storage_registry_custom_backend_and_live_instance_alias(tmp_path: Path) -> None:
    """Custom `"vertebra"` backend registration and live instance aliases preserve state and signing config."""
    signed_store = SyncObjectStore(
        tmp_path.as_uri(),
        signing=SigningConfig(
            provider="hmac",
            hmac_secret="sqlspec-alias-secret",
            endpoint="https://aliases.example.com",
        ),
    )
    mem_store = SyncObjectStore("memory://")
    mem_store.put("seed/hello.txt", b"live-state")

    stock_registry = SQLSpecStorageRegistry()
    register_storage_alias("native_disk", tmp_path.as_uri(), registry=stock_registry, backend="vertebra")
    assert stock_registry.is_backend_registered("vertebra") is True
    assert isinstance(stock_registry.get("native_disk"), SQLSpecObjectStoreBackend)

    register_storage_alias("signed_disk", signed_store, registry=stock_registry, base_path="warehouse")
    stock_registry.clear_cache()
    resolved_signed = stock_registry.get("signed_disk")
    assert isinstance(resolved_signed, SQLSpecObjectStoreBackend)
    assert resolved_signed.supports_signing is True
    assert "X-Vtb-Signature=" in resolved_signed.sign_sync("reports/out.parquet", expires_in=120)

    register_storage_alias("live_mem", mem_store, registry=stock_registry, base_path="seed")
    resolved_mem = stock_registry.get("live_mem")
    assert isinstance(resolved_mem, SQLSpecObjectStoreBackend)
    assert resolved_mem.read_bytes_sync("hello.txt") == b"live-state"

    preconfigured = SQLSpecObjectStoreBackend(store=mem_store, base_path="seed")
    register_storage_alias("direct_backend", preconfigured, registry=stock_registry)
    assert stock_registry.get("direct_backend") is preconfigured

    vtb_registry = ObjectStoreRegistry()
    assert vtb_registry.is_backend_registered("vertebra") is True
    vtb_registry.clear()
    assert vtb_registry.is_backend_registered("vertebra") is True


async def test_fastpath_zero_copy_arrow_cursor_and_streaming_storage() -> None:
    """Verify DirectRouteDispatcher zero-copy ArrowCursor and StreamingStorageResponse across all framework adapters."""
    ipc_payload = b"ARROW1\x00\x00test-arrow-ipc-payload"
    cursor = ArrowCursor(
        ipc_payload,
        rows=[(1, "alpha"), (2, "beta")],
        columns=["id", "name"],
    )
    serialized = serialize_fastpath_special_result(cursor)
    assert serialized is not None
    status, headers, body = serialized
    assert status == 200
    assert (b"content-type", ARROW_STREAM_MEDIA_TYPE) in headers
    assert body == ipc_payload

    rust_cursor = RustArrowCursor.write_ipc_to_shm(unique_shm_name("fastpath"), ipc_payload, 2)
    rust_serialized = serialize_fastpath_special_result(rust_cursor)
    assert rust_serialized is not None
    assert rust_serialized[2] == ipc_payload

    coerced = coerce_response(cursor, 1)
    assert coerced.status == 200
    assert bytes(coerced.body) == ipc_payload

    direct_resp = StreamingStorageResponse(
        content_type="application/parquet",
        etag="etag-123",
        content_range="bytes 0-15/16",
        data=b"PAR1-binary-data",
    )
    direct_tuple = serialize_fastpath_special_result(direct_resp)
    assert direct_tuple is not None
    assert direct_tuple[0] == 206
    assert (b"content-type", b"application/parquet") in direct_tuple[1]
    assert (b"etag", b'"etag-123"') in direct_tuple[1]
    assert (b"content-range", b"bytes 0-15/16") in direct_tuple[1]
    assert direct_tuple[2] == b"PAR1-binary-data"

    signed_resp = StreamingStorageResponse(
        content_type="application/octet-stream",
        etag="etag-signed",
        signed_url="https://storage.googleapis.com/bucket/object?X-Goog-Signature=abc",
    )
    signed_tuple = serialize_fastpath_special_result(signed_resp)
    assert signed_tuple is not None
    assert signed_tuple[0] == 307
    assert (
        b"location",
        b"https://storage.googleapis.com/bucket/object?X-Goog-Signature=abc",
    ) in signed_tuple[1]
    assert (
        b"x-vertebra-signed-url",
        b"https://storage.googleapis.com/bucket/object?X-Goog-Signature=abc",
    ) in signed_tuple[1]

    mem_store = SyncObjectStore.from_memory()
    mem_store.put("reports/q1.bin", b"0123456789abcdef")
    store_resp = StreamingStorageResponse(
        store=mem_store,
        key="reports/q1.bin",
        total_size=16,
        content_type="application/octet-stream",
        etag="etag-q1",
        range_start=0,
        range_end=3,
    )
    store_tuple = serialize_fastpath_special_result(store_resp)
    assert store_tuple is not None
    assert store_tuple[0] == 206
    assert store_tuple[2] == b"0123"

    ls_plan = CompiledHandlerPlan(
        fn=lambda: cursor,
        is_async=False,
        status_code=200,
        media_type="application/json",
        path_param_names=(),
        query_params=(),
        body_param=None,
        body_type=None,
        json_headers=[(b"content-type", b"application/json")],
        text_headers=[(b"content-type", b"text/plain")],
        raw_bytes_headers=[(b"content-type", b"application/octet-stream")],
    )
    ls_out = await execute_direct_signature_plan(
        ls_plan,
        scope={},
        path_params={},
        receive=None,
        body=b"",
    )
    assert ls_out is not None
    assert ls_out[2] == ipc_payload

    fa_compiled = FastAPICompiledRoute(
        handler_id=1,
        method="GET",
        path_template="/parquet",
        route=None,
        endpoint=lambda: direct_resp,
        is_async=False,
        status_code=200,
        has_middleware=False,
        has_custom_exception_handlers=False,
        dependant_plan=None,
        request_param_name=None,
        path_param_names=(),
        query_params=(),
        body_param_name=None,
        body_type=None,
        body_is_msgspec=False,
        body_is_pydantic=False,
        response_serializer=None,
    )
    fa_out = await dispatch_fastapi_direct(
        fa_compiled,
        scope={},
        path_params={},
        body=b"",
        receive=None,
        send=None,
    )
    assert fa_out is not None
    assert fa_out[2] == b"PAR1-binary-data"

    st_compiled = StarletteCompiledRoute(
        handler_id=2,
        method="GET",
        path_template="/arrow",
        route=None,
        endpoint=lambda _req: cursor,
        is_async=False,
        has_middleware=False,
    )
    st_out = await dispatch_starlette_direct(
        st_compiled,
        scope={
            "type": "http",
            "method": "GET",
            "path": "/arrow",
            "headers": [],
            "query_string": b"",
        },
        body=b"",
        receive=None,
        send=None,
    )
    assert st_out is not None
    assert st_out[2] == ipc_payload

    fl_compiled = FlaskCompiledRoute(
        handler_id=3,
        endpoint="arrow_view",
        rule="/arrow",
        view_func=lambda: cursor,
        is_async=False,
        status_code=200,
    )
    fl_resp = dispatch_wsgi_direct(fl_compiled, {}, {})
    assert fl_resp is not None
    assert bytes(fl_resp.body) == ipc_payload

    dj_compiled = DjangoCompiledRoute(
        handler_id=4,
        name="storage_view",
        pattern="/storage",
        callback=lambda: direct_resp,
        is_async=False,
        status_code=200,
        accepts_request=False,
    )
    dj_resp = dispatch_django_direct(
        dj_compiled,
        Request.from_parts(method="GET", path="/storage", body=b""),
        {},
    )
    assert dj_resp is not None
    assert bytes(dj_resp.body) == b"PAR1-binary-data"


def test_store_qualification_reuses_parsed_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    local = SQLSpecObjectStoreBackend(store=SyncObjectStore.from_local(tmp_path))
    cloud = SQLSpecObjectStoreBackend("gs://bucket/prefix", store=SyncObjectStore.from_local(tmp_path))

    def track(url: str) -> ParseResult:
        assert url not in (local.store_uri, cloud.store_uri)
        return urlparse(url)

    monkeypatch.setattr(sqlspec_storage_mod, "urlparse", track)
    assert local.resolve_uri("object.bin") == str(tmp_path / "object.bin")
    assert cloud.resolve_uri("gs://bucket/prefix/object.bin") == "gs://bucket/prefix/object.bin"
    with pytest.raises(ValueError, match="bucket"):
        cloud.resolve_uri("gs://other/file")
    with pytest.raises(ValueError, match="traversal"):
        local.resolve_uri("../other")
    with pytest.raises(ValueError, match="traversal"):
        local.resolve_uri(f"{tmp_path.as_uri()}/%2e%2e/other")


async def test_storage_is_path_and_non_recursive_delete_use_o1_list_page() -> None:
    """Verify is_path_sync, delete_sync, and delete_async use list_page(..., limit=1) instead of full list()."""
    backend = SQLSpecObjectStoreBackend("memory://")
    backend.write_bytes_sync("folder/a.txt", b"a")
    backend.write_bytes_sync("folder/b.txt", b"b")
    backend.write_bytes_sync("folder_sibling.txt", b"c")

    sync_calls: list[tuple[str, int]] = []
    async_calls: list[tuple[str, int]] = []
    orig_sync = backend.sync_store
    orig_async = backend.async_store

    class _SpySyncStore:
        def __getattr__(self, name: str) -> Any:
            return getattr(orig_sync, name)

        def list(self, prefix: str = "") -> Any:
            raise AssertionError(f"full sync list({prefix!r}) should not be called")

        def list_page(self, prefix: str = "", *, cursor: str | None = None, limit: int = 1000) -> Any:
            sync_calls.append((prefix, limit))
            return orig_sync.list_page(prefix, cursor=cursor, limit=limit)

    class _SpyAsyncStore:
        def __getattr__(self, name: str) -> Any:
            return getattr(orig_async, name)

        async def list(self, prefix: str = "") -> Any:
            raise AssertionError(f"full async list({prefix!r}) should not be called")

        async def list_page(self, prefix: str = "", *, cursor: str | None = None, limit: int = 1000) -> Any:
            async_calls.append((prefix, limit))
            return await orig_async.list_page(prefix, cursor=cursor, limit=limit)

    backend._sync_store = cast("Any", _SpySyncStore())
    backend._async_store = cast("Any", _SpyAsyncStore())

    assert backend.is_path_sync("folder") is True
    assert backend.is_path_sync("folder_sibling.txt") is False
    assert backend.is_path_sync("") is True
    assert sync_calls == [("folder/", 1), ("folder_sibling.txt/", 1), ("", 1)]

    with pytest.raises(IsADirectoryError, match="recursive=True"):
        backend.delete_sync("folder", recursive=False)
    assert sync_calls[-1] == ("folder/", 1)

    with pytest.raises(IsADirectoryError, match="recursive=True"):
        await backend.delete_async("folder", recursive=False)
    assert async_calls == [("folder/", 1)]


@pytest.mark.parametrize(
    ("store_uri", "base_path", "input_path", "expected"),
    [
        ("gs://bucket", "sub", "sub/file.parquet", "sub/sub/file.parquet"),
        ("gs://bucket", "sub", "sub", "sub/sub"),
        ("gs://bucket", "sub", "a.parquet", "sub/a.parquet"),
        ("gs://bucket", "sub", "", "sub"),
        ("gs://bucket", "warehouse", "gs://bucket/warehouse/a.parquet", "warehouse/a.parquet"),
        ("gs://bucket", "warehouse", "gs://bucket/a.parquet", "warehouse/a.parquet"),
        ("gs://bucket/prefix", "warehouse", "gs://bucket/prefix/warehouse/a.parquet", "warehouse/a.parquet"),
        ("memory://", "sub", "sub/file.parquet", "sub/sub/file.parquet"),
        ("memory://", "sub", "memory:///sub/file.parquet", "sub/file.parquet"),
    ],
)
def test_sqlspec_qualify_distinguishes_relative_keys_from_uri_prefixed_keys(
    tmp_path: Path,
    store_uri: str,
    base_path: str,
    input_path: str,
    expected: str,
) -> None:
    """Plain relative keys always prepend base_path while matching URI-prefixed inputs avoid double-prefixing."""
    backend = SQLSpecObjectStoreBackend(store_uri, store=SyncObjectStore.from_local(tmp_path), base_path=base_path)
    assert backend._qualify(input_path) == expected


def test_sqlspec_qualify_preserves_local_root_absolute_paths_and_traversal_checks(tmp_path: Path) -> None:
    """Local-root absolute URIs resolve relative to root while nested relative keys still prepend base_path."""
    backend = SQLSpecObjectStoreBackend(f"file://{tmp_path}", base_path="sub")
    assert backend._qualify("sub/file.parquet") == "sub/sub/file.parquet"
    assert backend._qualify(f"{tmp_path.as_uri()}/sub/file.parquet") == "sub/file.parquet"
    with pytest.raises(ValueError, match="traversal"):
        backend._qualify("../escape.parquet")
    with pytest.raises(ValueError, match="traversal"):
        backend._qualify(f"{tmp_path.as_uri()}/../escape.parquet")


async def test_sqlspec_stream_arrow_exact_uri_with_base_path_avoids_double_prefix() -> None:
    """Exact URI-prefixed Arrow pattern under base_path resolves without double-prefixing."""
    store = SyncObjectStore(MemoryConfig())
    backend = SQLSpecObjectStoreBackend("gs://bucket", store=store, base_path="warehouse")
    table = pa.table({"id": [1, 2]})
    backend.write_arrow_sync("events/one.parquet", table)
    sync_rows = [
        row
        for batch in backend.stream_arrow_sync("gs://bucket/warehouse/events/one.parquet")
        for row in batch.to_pylist()
    ]
    async_rows = [
        row
        async for batch in backend.stream_arrow_async("gs://bucket/warehouse/events/one.parquet")
        for row in batch.to_pylist()
    ]
    assert sync_rows == [{"id": 1}, {"id": 2}]
    assert async_rows == [{"id": 1}, {"id": 2}]


@pytest.mark.parametrize("scheme", ["memory", "file"])
async def test_sqlspec_delete_enforces_prefix_boundaries(scheme: str, tmp_path: Path) -> None:
    """Deleting prefix 'foo' (recursive or not) never affects sibling 'foobar/x.txt' or 'foobar_file'."""
    uri = "memory://" if scheme == "memory" else f"file://{tmp_path}"
    backend = SQLSpecObjectStoreBackend(uri)
    backend.write_bytes_sync("foo/a.txt", b"a")
    backend.write_bytes_sync("foobar/x.txt", b"x")
    backend.write_bytes_sync("foobar_file", b"f")

    with pytest.raises(IsADirectoryError):
        backend.delete_sync("foo", recursive=False)
    backend.delete_sync("foo", recursive=True)
    assert backend.exists_sync("foo/a.txt") is False
    assert backend.exists_sync("foobar/x.txt") is True
    assert backend.exists_sync("foobar_file") is True

    await backend.write_bytes_async("foo/b.txt", b"b")
    with pytest.raises(IsADirectoryError):
        await backend.delete_async("foo", recursive=False)
    await backend.delete_async("foo", recursive=True)
    assert await backend.exists_async("foo/b.txt") is False
    assert await backend.exists_async("foobar/x.txt") is True
    assert await backend.exists_async("foobar_file") is True

    root_store = SyncObjectStore(uri)
    root_store.put("tenant-ab/other.txt", b"other")
    scoped = SQLSpecObjectStoreBackend(store=root_store, base_path="tenant-a")
    assert scoped.is_path_sync("") is False


async def test_sqlspec_normalizes_not_a_directory_errors() -> None:
    """NotADirectoryError normalizes to empty lists in list/glob and False in is_path_sync."""
    backend = SQLSpecObjectStoreBackend("memory://")

    class _NotDirSync:
        def list(self, prefix: str = "") -> Any:
            raise NotADirectoryError(prefix)

        def list_page(self, prefix: str = "", *, cursor: str | None = None, limit: int = 1000) -> Any:
            raise NotADirectoryError(prefix)

        def glob(self, pattern: str) -> Any:
            raise NotADirectoryError(pattern)

        def exists(self, path: str) -> bool:
            return path == "foo"

        def delete_many(self, paths: Sequence[str], *, batch_size: int = 1000) -> int:
            return len(paths)

    class _NotDirAsync:
        async def list(self, prefix: str = "") -> Any:
            raise NotADirectoryError(prefix)

        async def list_page(self, prefix: str = "", *, cursor: str | None = None, limit: int = 1000) -> Any:
            raise NotADirectoryError(prefix)

        async def glob(self, pattern: str) -> Any:
            raise NotADirectoryError(pattern)

        async def exists(self, path: str) -> bool:
            return path == "foo"

        async def delete_many(self, paths: Sequence[str], *, batch_size: int = 1000) -> int:
            return len(paths)

    backend._sync_store = cast("Any", _NotDirSync())
    backend._async_store = cast("Any", _NotDirAsync())

    assert backend.list_objects_sync("foo/bar") == []
    assert await backend.list_objects_async("foo/bar") == []
    assert backend.glob_sync("foo/bar/*.parquet") == []
    assert await backend.glob_async("foo/bar/*.parquet") == []
    assert backend.is_path_sync("foo/bar") is False
    backend.delete_sync("foo", recursive=True)
    await backend.delete_async("foo", recursive=True)


async def test_sqlspec_backend_delete_many_and_delete_prefix_contract() -> None:
    """ObjectStoreBackend qualifies keys, validates traversal and scalar inputs, and sets trailing '/' boundaries."""
    store = SyncObjectStore(MemoryConfig())
    backend = SQLSpecObjectStoreBackend(store=store, base_path="sub")
    backend.write_bytes_sync("a.txt", b"1")
    backend.write_bytes_sync("sub/b.txt", b"2")
    backend.write_bytes_sync("c.txt", b"3")
    store.put("sub/preserve.txt", b"keep")

    with pytest.raises(TypeError, match="sequence of object keys"):
        backend.delete_many_sync(cast("Any", "a.txt"))
    with pytest.raises(TypeError, match="sequence of object keys"):
        await backend.delete_many_async(cast("Any", "a.txt"))
    with pytest.raises(ValueError, match="traversal"):
        backend.delete_many_sync(["../escape.txt"])
    with pytest.raises(ValueError, match="traversal"):
        await backend.delete_many_async(["../escape.txt"])

    backend.delete_many_sync(["a.txt", "sub/b.txt"], batch_size=2)
    assert store.exists("sub/a.txt") is False
    assert store.exists("sub/sub/b.txt") is False
    assert store.exists("sub/preserve.txt") is True
    await backend.delete_many_async(["c.txt"], batch_size=1)
    assert store.exists("sub/c.txt") is False
    with pytest.raises(FileNotFoundError):
        backend.delete_many_sync(["missing.txt"], missing_ok=False)
    with pytest.raises(FileNotFoundError):
        await backend.delete_many_async(["missing.txt"], missing_ok=False)

    with pytest.raises(ValueError, match="traversal"):
        backend.delete_prefix_sync("../escape")
    with pytest.raises(ValueError, match="traversal"):
        await backend.delete_prefix_async("../escape")

    recorded: list[tuple[str, str, int]] = []

    class _SpySync:
        def delete_prefix(self, prefix: str, *, batch_size: int = 1000) -> int:
            recorded.append(("sync", prefix, batch_size))
            return 3

    class _SpyAsync:
        async def delete_prefix(self, prefix: str, *, batch_size: int = 1000) -> int:
            recorded.append(("async", prefix, batch_size))
            return 4

    backend._sync_store = cast("Any", _SpySync())
    backend._async_store = cast("Any", _SpyAsync())
    assert backend.delete_prefix_sync("sub", batch_size=7) == 3
    assert await backend.delete_prefix_async("", batch_size=9) == 4
    assert recorded == [("sync", "sub/sub/", 7), ("async", "sub/", 9)]


def test_object_store_registry_clear_and_register_alias_thread_safety() -> None:
    """Concurrent clear() and register_storage_alias() calls serialize without deadlock and keep 'vertebra'."""
    registry = ObjectStoreRegistry()
    barrier = threading.Barrier(4)

    def worker(idx: int) -> None:
        barrier.wait(timeout=5)
        for step in range(25):
            register_storage_alias(f"alias-{idx}-{step}", "memory://", registry=registry, base_path=f"t-{idx}")
            if step % 5 == 0:
                registry.clear()

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(worker, idx) for idx in range(4)]
        for future in futures:
            future.result(timeout=10)

    assert registry.is_backend_registered("vertebra") is True
