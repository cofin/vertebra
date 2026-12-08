"""Compiled extension unit tests for ``vertebra._databricks`` over a REST v2.0 loopback."""

from __future__ import annotations

import asyncio
import gc
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest

from tests.unit.shm_test_support import shm_exists
from vertebra._vertebra import ArrowCursor, InterfaceError, ProgrammingError

if TYPE_CHECKING:
    from collections.abc import Iterator

_databricks = pytest.importorskip("vertebra._databricks")

SyncDatabricksClient = _databricks.SyncDatabricksClient
AsyncDatabricksClient = _databricks.AsyncDatabricksClient
SyncDatabricksCursor = _databricks.SyncDatabricksCursor
AsyncDatabricksCursor = _databricks.AsyncDatabricksCursor

WAREHOUSE_PATH = "/sql/1.0/warehouses/wh-test-01"
CLUSTER_PATH = "/sql/protocolv1/o/99999/0101-cluster"


def _build_arrow_ipc_stream(table: pa.Table) -> bytes:
    """Serialize a PyArrow table into an uncompressed Arrow IPC stream."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return bytes(sink.getvalue().to_pybytes())


@dataclass(slots=True)
class RecordedRequest:
    """HTTP request metadata captured by the loopback REST v2.0 server."""

    method: str
    path: str
    headers: dict[str, str]
    body: bytes


@dataclass
class LoopbackDatabricksServer:
    """In-process HTTP loopback server implementing Databricks Statement Execution REST v2.0."""

    server: ThreadingHTTPServer
    thread: threading.Thread
    base_url: str
    requests: list[RecordedRequest] = field(default_factory=list)
    storage_payloads: dict[str, bytes] = field(default_factory=dict)
    poll_responses: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    cancel_event: threading.Event = field(default_factory=threading.Event)
    next_unauthorized: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def clear_requests(self) -> None:
        """Reset recorded requests and transient auth-failure counters."""
        with self._lock:
            self.requests.clear()
            self.next_unauthorized = 0

    def fail_next_auth(self, count: int = 1) -> None:
        """Return HTTP 401 on the next ``count`` authenticated REST API calls."""
        with self._lock:
            self.next_unauthorized = count

    def record(self, method: str, path: str, headers: dict[str, str], body: bytes) -> None:
        """Append one recorded HTTP request under the server lock."""
        with self._lock:
            self.requests.append(RecordedRequest(method=method, path=path, headers=headers, body=body))

    def consume_unauthorized(self) -> bool:
        """Return ``True`` and decrement the 401 counter when an auth challenge is queued."""
        with self._lock:
            if self.next_unauthorized > 0:
                self.next_unauthorized -= 1
                return True
            return False

    def close(self) -> None:
        """Shut down the loopback server and join its serving thread."""
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5.0)


def _make_handler(state_box: list[LoopbackDatabricksServer]) -> type[BaseHTTPRequestHandler]:
    """Create a request handler class bound to the loopback state container."""

    class DatabricksLoopbackHandler(BaseHTTPRequestHandler):
        """HTTP request handler serving Statement Execution REST v2.0 and presigned chunks."""

        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: object) -> None:
            """Silence default stderr access logs during test runs."""
            del format, args

        def _send_bytes(self, status: int, content_type: str, payload: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(payload)

        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self._send_bytes(status, "application/json", raw)

        def _read_body(self) -> bytes:
            length_hdr = self.headers.get("Content-Length")
            if not length_hdr:
                return b""
            return self.rfile.read(int(length_hdr))

        def _headers_lower(self) -> dict[str, str]:
            return {k.lower(): v for k, v in self.headers.items()}

        def do_GET(self) -> None:
            """Handle statement polls and presigned cloud-storage chunk downloads."""
            srv = state_box[0]
            headers = self._headers_lower()
            srv.record("GET", self.path, headers, b"")

            if self.path.startswith("/storage/"):
                key = self.path.split("?", 1)[0]
                payload = srv.storage_payloads.get(key)
                if payload is None:
                    self._send_bytes(404, "application/octet-stream", b"not found")
                    return
                self._send_bytes(200, "application/octet-stream", payload)
                return

            if self.path.startswith("/api/2.0/sql/statements/"):
                stmt_id = self.path.removeprefix("/api/2.0/sql/statements/").split("/", 1)[0]
                if stmt_id == "stmt-hang-cancel" and srv.cancel_event.is_set():
                    self._send_json(200, {"statement_id": stmt_id, "status": {"state": "CANCELED"}})
                    return
                queue = srv.poll_responses.get(stmt_id)
                if queue:
                    reply = queue.pop(0) if len(queue) > 1 else queue[0]
                    self._send_json(200, reply)
                    return
                self._send_json(
                    200,
                    {
                        "statement_id": stmt_id,
                        "status": {"state": "SUCCEEDED"},
                        "manifest": {
                            "format": "JSON_ARRAY",
                            "schema": {
                                "column_count": 1,
                                "columns": [{"name": "val", "type_name": "INT", "type_text": "INT", "position": 0}],
                            },
                            "total_row_count": 1,
                        },
                        "result": {"chunk_index": 0, "row_count": 1, "data_array": [["7"]]},
                    },
                )
                return

            self._send_json(404, {"error_code": "NOT_FOUND", "message": "unknown GET path"})

        def do_POST(self) -> None:
            """Handle statement submissions and cancellation requests."""
            srv = state_box[0]
            body = self._read_body()
            headers = self._headers_lower()
            srv.record("POST", self.path, headers, body)

            if self.path.startswith("/api/2.0/sql/statements/") and self.path.endswith("/cancel"):
                srv.cancel_event.set()
                self._send_json(200, {})
                return

            if self.path != "/api/2.0/sql/statements":
                self._send_json(404, {"error_code": "NOT_FOUND", "message": "unknown POST path"})
                return

            if srv.consume_unauthorized():
                self._send_json(
                    401,
                    {
                        "error_code": "UNAUTHENTICATED",
                        "message": "expired bearer credential",
                    },
                )
                return

            req_json: dict[str, Any] = json.loads(body.decode("utf-8"))
            sql = str(req_json.get("statement", "")).strip()

            if sql == "SELECT FAIL_42P01":
                self._send_json(
                    200,
                    {
                        "statement_id": "stmt-fail-42p01",
                        "status": {
                            "state": "FAILED",
                            "error": {
                                "error_code": "BAD_REQUEST",
                                "sql_state": "42P01",
                                "message": "Table missing while using Bearer dapi_secret_leak_999",
                            },
                        },
                    },
                )
                return

            if sql == "SELECT EMPTY":
                self._send_json(
                    200,
                    {
                        "statement_id": "stmt-empty",
                        "status": {"state": "SUCCEEDED"},
                        "manifest": {
                            "format": "JSON_ARRAY",
                            "schema": {
                                "column_count": 1,
                                "columns": [
                                    {"name": "id", "type_name": "BIGINT", "type_text": "BIGINT", "position": 0}
                                ],
                            },
                            "total_row_count": 0,
                        },
                        "result": {"chunk_index": 0, "row_count": 0, "data_array": []},
                    },
                )
                return

            if sql.startswith("UPDATE "):
                self._send_json(
                    200,
                    {
                        "statement_id": "stmt-dml-1",
                        "status": {"state": "SUCCEEDED"},
                        "manifest": {
                            "format": "JSON_ARRAY",
                            "schema": {
                                "column_count": 1,
                                "columns": [
                                    {
                                        "name": "num_affected_rows",
                                        "type_name": "BIGINT",
                                        "type_text": "BIGINT",
                                        "position": 0,
                                    }
                                ],
                            },
                            "total_row_count": 1,
                        },
                        "result": {"chunk_index": 0, "row_count": 1, "data_array": [["4"]]},
                    },
                )
                return

            if sql == "SELECT ARROW_DATA":
                self._send_json(
                    200,
                    {
                        "statement_id": "stmt-arrow-1",
                        "status": {"state": "SUCCEEDED"},
                        "manifest": {
                            "format": "ARROW_STREAM",
                            "schema": {
                                "column_count": 2,
                                "columns": [
                                    {"name": "id", "type_name": "BIGINT", "type_text": "BIGINT", "position": 0},
                                    {"name": "name", "type_name": "STRING", "type_text": "STRING", "position": 1},
                                ],
                            },
                            "total_row_count": 2,
                            "total_chunk_count": 1,
                        },
                        "result": {
                            "chunk_index": 0,
                            "row_count": 2,
                            "external_links": [
                                {
                                    "chunk_index": 0,
                                    "external_link": f"{srv.base_url}/storage/chunk-0?X-Amz-Signature=deadbeef",
                                    "row_count": 2,
                                }
                            ],
                        },
                    },
                )
                return

            if sql == "SELECT ARROW_ZERO":
                self._send_json(
                    200,
                    {
                        "statement_id": "stmt-arrow-zero",
                        "status": {"state": "SUCCEEDED"},
                        "manifest": {
                            "format": "ARROW_STREAM",
                            "schema": {
                                "column_count": 2,
                                "columns": [
                                    {"name": "id", "type_name": "BIGINT", "type_text": "BIGINT", "position": 0},
                                    {"name": "name", "type_name": "STRING", "type_text": "STRING", "position": 1},
                                ],
                            },
                            "total_row_count": 0,
                            "total_chunk_count": 1,
                        },
                        "result": {
                            "chunk_index": 0,
                            "row_count": 0,
                            "external_links": [
                                {
                                    "chunk_index": 0,
                                    "external_link": f"{srv.base_url}/storage/chunk-empty?sig=zerotok",
                                    "row_count": 0,
                                }
                            ],
                        },
                    },
                )
                return

            if sql == "SELECT HANG_UNTIL_CANCEL":
                stmt_id = "stmt-hang-cancel"
                srv.poll_responses[stmt_id] = [
                    {"statement_id": stmt_id, "status": {"state": "RUNNING"}},
                ]
                self._send_json(200, {"statement_id": stmt_id, "status": {"state": "PENDING"}})
                return

            if sql == "SELECT POLL_THEN_OK":
                stmt_id = "stmt-polled-1"
                srv.poll_responses[stmt_id] = [
                    {"statement_id": stmt_id, "status": {"state": "RUNNING"}},
                    {
                        "statement_id": stmt_id,
                        "status": {"state": "SUCCEEDED"},
                        "manifest": {
                            "format": "JSON_ARRAY",
                            "schema": {
                                "column_count": 1,
                                "columns": [{"name": "answer", "type_name": "INT", "type_text": "INT", "position": 0}],
                            },
                            "total_row_count": 1,
                        },
                        "result": {"chunk_index": 0, "row_count": 1, "data_array": [["42"]]},
                    },
                ]
                self._send_json(200, {"statement_id": stmt_id, "status": {"state": "PENDING"}})
                return

            self._send_json(
                200,
                {
                    "statement_id": "stmt-inline-1",
                    "status": {"state": "SUCCEEDED"},
                    "manifest": {
                        "format": "JSON_ARRAY",
                        "schema": {
                            "column_count": 2,
                            "columns": [
                                {
                                    "name": "id",
                                    "type_name": "BIGINT",
                                    "type_text": "BIGINT",
                                    "position": 0,
                                    "type_precision": 19,
                                    "type_scale": 0,
                                },
                                {
                                    "name": "label",
                                    "type_name": "STRING",
                                    "type_text": "STRING",
                                    "position": 1,
                                },
                            ],
                        },
                        "total_row_count": 2,
                    },
                    "result": {
                        "chunk_index": 0,
                        "row_count": 2,
                        "data_array": [["10", "alpha"], ["20", "beta"]],
                    },
                },
            )

    return DatabricksLoopbackHandler


@pytest.fixture
def loopback_server() -> Iterator[LoopbackDatabricksServer]:
    """Yield an active loopback Databricks REST v2.0 server and tear it down after the test."""
    state_box: list[LoopbackDatabricksServer] = []
    handler_cls = _make_handler(state_box)
    http_server = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    base_url = f"http://127.0.0.1:{http_server.server_port}"

    non_empty_table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int64()),
            "name": pa.array(["alice", "bob"], type=pa.string()),
        }
    )
    empty_table = pa.table(
        {
            "id": pa.array([], type=pa.int64()),
            "name": pa.array([], type=pa.string()),
        }
    )

    thread = threading.Thread(
        target=http_server.serve_forever,
        kwargs={"poll_interval": 0.01},
        daemon=True,
    )
    loopback = LoopbackDatabricksServer(
        server=http_server,
        thread=thread,
        base_url=base_url,
        storage_payloads={
            "/storage/chunk-0": _build_arrow_ipc_stream(non_empty_table),
            "/storage/chunk-empty": _build_arrow_ipc_stream(empty_table),
        },
    )
    state_box.append(loopback)
    thread.start()
    try:
        yield loopback
    finally:
        loopback.close()


def test_module_surface_and_immutable_type() -> None:
    """Verify ``GIL_USED``, ``__all__`` exports, and ``immutable_type`` enforcement."""
    assert _databricks.GIL_USED is False
    exported = getattr(_databricks, "__all__", None)
    assert isinstance(exported, list)
    expected_names = {
        "FREE_THREADED",
        "GIL_USED",
        "AsyncDatabricksClient",
        "AsyncDatabricksCursor",
        "SyncDatabricksClient",
        "SyncDatabricksCursor",
        "__version__",
    }
    assert expected_names.issubset(set(exported))
    for name in exported:
        assert hasattr(_databricks, name)

    attr_name = "_injected_attr"
    for cls in (
        SyncDatabricksClient,
        AsyncDatabricksClient,
        SyncDatabricksCursor,
        AsyncDatabricksCursor,
    ):
        with pytest.raises(TypeError):
            setattr(cls, attr_name, 123)


@pytest.mark.parametrize("client_cls", [SyncDatabricksClient, AsyncDatabricksClient])
def test_constructor_validation_rules(client_cls: type[Any]) -> None:
    """Verify token XOR, callable provider, and cluster+REST constructor rejection."""
    with pytest.raises(InterfaceError):
        client_cls("https://example.databricks.com", WAREHOUSE_PATH)

    with pytest.raises(InterfaceError):
        client_cls(
            "https://example.databricks.com",
            WAREHOUSE_PATH,
            token="tok-1",
            token_provider=lambda _force: "tok-2",
        )

    with pytest.raises(TypeError):
        client_cls(
            "https://example.databricks.com",
            WAREHOUSE_PATH,
            token_provider=12345,
        )

    with pytest.raises(InterfaceError):
        client_cls(
            "https://example.databricks.com",
            CLUSTER_PATH,
            token="tok-1",
            protocol="rest",
        )


def test_sync_client_query_fetch_and_dml(loopback_server: LoopbackDatabricksServer) -> None:
    """Verify sync query, fetch_rows, fetch_dicts, fetch_value, and execute_dml."""
    client = SyncDatabricksClient(
        loopback_server.base_url,
        WAREHOUSE_PATH,
        token="dapi-sync-tok",
        disposition="inline",
    )
    try:
        assert client.host == loopback_server.base_url
        assert client.http_path == WAREHOUSE_PATH
        assert client.warehouse_id == "wh-test-01"
        assert client.protocol == "rest"
        assert client.closed is False

        result = client.query("SELECT id, label FROM items")
        assert result["columns"] == ["id", "label"]
        assert result["rows"] == [(10, "alpha"), (20, "beta")]
        assert len(result["schema"]) == 2
        assert result["schema"][0]["name"] == "id"
        assert result["schema"][0]["type_name"] == "BIGINT"
        assert result["metadata"]["statement_id"] == "stmt-inline-1"
        assert result["metadata"]["total_rows"] == 2

        assert client.fetch_rows("SELECT id, label FROM items") == [(10, "alpha"), (20, "beta")]
        assert client.fetch_dicts("SELECT id, label FROM items") == [
            {"id": 10, "label": "alpha"},
            {"id": 20, "label": "beta"},
        ]
        assert client.fetch_value("SELECT id, label FROM items") == 10
        assert client.fetch_value("SELECT EMPTY") is None
        assert client.fetch_value("SELECT POLL_THEN_OK") == 42
        assert client.execute_dml("UPDATE items SET label = 'x'") == (4, None)
    finally:
        client.close()
    assert client.closed is True


@pytest.mark.anyio
async def test_async_client_query_fetch_and_dml(loopback_server: LoopbackDatabricksServer) -> None:
    """Verify async query, fetch_rows, fetch_dicts, fetch_value, and execute_dml."""
    client = AsyncDatabricksClient(
        loopback_server.base_url,
        WAREHOUSE_PATH,
        token="dapi-async-tok",
        disposition="inline",
    )
    try:
        result = await client.query("SELECT id, label FROM items")
        assert result["columns"] == ["id", "label"]
        assert result["rows"] == [(10, "alpha"), (20, "beta")]
        assert result["metadata"]["statement_id"] == "stmt-inline-1"

        assert await client.fetch_rows("SELECT id, label FROM items") == [(10, "alpha"), (20, "beta")]
        assert await client.fetch_dicts("SELECT id, label FROM items") == [
            {"id": 10, "label": "alpha"},
            {"id": 20, "label": "beta"},
        ]
        assert await client.fetch_value("SELECT id, label FROM items") == 10
        assert await client.fetch_value("SELECT EMPTY") is None
        assert await client.execute_dml("UPDATE items SET label = 'x'") == (4, None)
    finally:
        await client.close()
    assert client.closed is True


def test_query_arrow_non_empty_zero_row_presigned_headers_and_shm_release(
    loopback_server: LoopbackDatabricksServer,
) -> None:
    """Verify ``query_arrow`` non-empty and zero-row cursors, SHM release, and no auth on storage."""
    client = SyncDatabricksClient(
        loopback_server.base_url,
        WAREHOUSE_PATH,
        token="dapi-arrow-secret",
        disposition="external_links",
    )
    try:
        cursor = client.query_arrow("SELECT ARROW_DATA")
        assert isinstance(cursor, ArrowCursor)
        shm_name = cursor.shm_name
        table = cursor.to_pyarrow()
        assert table.column_names == ["id", "name"]
        assert table.to_pylist() == [
            {"id": 1, "name": "alice"},
            {"id": 2, "name": "bob"},
        ]
        del table
        del cursor
        gc.collect()
        if not shm_name.startswith("/tmp/"):
            assert not shm_exists(shm_name)

        zero_cursor = client.query_arrow("SELECT ARROW_ZERO")
        assert isinstance(zero_cursor, ArrowCursor)
        zero_shm_name = zero_cursor.shm_name
        zero_table = zero_cursor.to_pyarrow()
        assert zero_table.num_rows == 0
        assert zero_table.column_names == ["id", "name"]
        del zero_table
        del zero_cursor
        gc.collect()
        if not zero_shm_name.startswith("/tmp/"):
            assert not shm_exists(zero_shm_name)

        storage_requests = [req for req in loopback_server.requests if req.path.startswith("/storage/")]
        assert len(storage_requests) == 2
        for req in storage_requests:
            assert "authorization" not in req.headers
    finally:
        client.close()


@pytest.mark.anyio
async def test_async_query_arrow_and_zero_row_shm_release(
    loopback_server: LoopbackDatabricksServer,
) -> None:
    """Verify async ``query_arrow`` preserves schema on zero-row results and releases SHM on drop."""
    client = AsyncDatabricksClient(
        loopback_server.base_url,
        WAREHOUSE_PATH,
        token="dapi-async-arrow",
        disposition="external_links",
    )
    try:
        cursor = await client.query_arrow("SELECT ARROW_DATA")
        assert isinstance(cursor, ArrowCursor)
        shm_name = cursor.shm_name
        assert cursor.to_pylist() == [
            {"id": 1, "name": "alice"},
            {"id": 2, "name": "bob"},
        ]
        del cursor
        await asyncio.sleep(0)
        gc.collect()
        if not shm_name.startswith("/tmp/"):
            assert not shm_exists(shm_name)

        zero_cursor = await client.query_arrow("SELECT ARROW_ZERO")
        assert isinstance(zero_cursor, ArrowCursor)
        zero_shm_name = zero_cursor.shm_name
        assert zero_cursor.columns == ["id", "name"]
        assert zero_cursor.to_pylist() == []
        del zero_cursor
        await asyncio.sleep(0)
        gc.collect()
        if not zero_shm_name.startswith("/tmp/"):
            assert not shm_exists(zero_shm_name)
    finally:
        await client.close()


def test_sync_cursor_execute_fetchall_and_description_7tuples(
    loopback_server: LoopbackDatabricksServer,
) -> None:
    """Verify sync cursor execute, fetchall, and PEP 249 description 7-tuples."""
    client = SyncDatabricksClient(
        loopback_server.base_url,
        WAREHOUSE_PATH,
        token="dapi-cursor-sync",
        disposition="inline",
    )
    try:
        with client.cursor() as cur:
            returned = cur.execute("SELECT id, label FROM items")
            assert returned is cur
            assert cur.description == (
                ("id", "BIGINT", None, None, None, None, True),
                ("label", "STRING", None, None, None, None, True),
            )
            assert cur.rowcount == 2
            assert cur.statement_id == "stmt-inline-1"
            assert cur.fetchall() == [(10, "alpha"), (20, "beta")]
        assert cur.closed is True
    finally:
        client.close()


@pytest.mark.anyio
async def test_async_cursor_execute_fetchall_and_description_7tuples(
    loopback_server: LoopbackDatabricksServer,
) -> None:
    """Verify async cursor execute, fetchall, async iteration, and PEP 249 description 7-tuples."""
    client = AsyncDatabricksClient(
        loopback_server.base_url,
        WAREHOUSE_PATH,
        token="dapi-cursor-async",
        disposition="inline",
    )
    try:
        async with client.cursor() as cur:
            returned = await cur.execute("SELECT id, label FROM items")
            assert returned is cur
            assert cur.description == (
                ("id", "BIGINT", None, None, None, None, True),
                ("label", "STRING", None, None, None, None, True),
            )
            assert cur.rowcount == 2
            assert await cur.fetchall() == [(10, "alpha"), (20, "beta")]

            await cur.execute("SELECT id, label FROM items")
            iterated = [row async for row in cur]
            assert iterated == [(10, "alpha"), (20, "beta")]
        assert cur.closed is True
    finally:
        await client.close()


def test_attach_lease_runs_once_on_close_and_on_gc(loopback_server: LoopbackDatabricksServer) -> None:
    """Verify attached lease release runs once on ``close()`` and once on GC without ``close()``."""
    close_calls = 0

    def on_close() -> None:
        nonlocal close_calls
        close_calls += 1

    client_close = SyncDatabricksClient(
        loopback_server.base_url,
        WAREHOUSE_PATH,
        token="dapi-lease-1",
    )
    client_close.attach_lease(on_close)
    assert close_calls == 0
    client_close.close()
    client_close.close()
    assert close_calls == 1

    gc_calls = 0

    def on_gc() -> None:
        nonlocal gc_calls
        gc_calls += 1

    client_gc = SyncDatabricksClient(
        loopback_server.base_url,
        WAREHOUSE_PATH,
        token="dapi-lease-2",
    )
    client_gc.attach_lease(on_gc)
    assert gc_calls == 0
    del client_gc
    gc.collect()
    assert gc_calls == 1


def test_401_triggers_force_refresh_and_works_from_thread_pool(
    loopback_server: LoopbackDatabricksServer,
) -> None:
    """Verify HTTP 401 invokes ``token_provider(True)`` once and never deadlocks in a thread pool."""
    calls: list[bool] = []
    call_lock = threading.Lock()

    def provider(force_refresh: bool) -> str:
        with call_lock:
            calls.append(force_refresh)
            idx = len(calls)
        return f"dapi-refreshed-{idx}"

    loopback_server.fail_next_auth(1)
    client = SyncDatabricksClient(
        loopback_server.base_url,
        WAREHOUSE_PATH,
        token_provider=provider,
        disposition="inline",
    )
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            future = pool.submit(client.fetch_value, "SELECT id, label FROM items")
            value = future.result(timeout=10.0)
        assert value == 10
        assert calls == [False, True]
    finally:
        client.close()


def test_failed_sqlstate_42p01_maps_to_programming_error_without_secret(
    loopback_server: LoopbackDatabricksServer,
) -> None:
    """Verify ``FAILED`` with ``sql_state = 42P01`` raises ``ProgrammingError`` and redacts tokens."""
    client = SyncDatabricksClient(
        loopback_server.base_url,
        WAREHOUSE_PATH,
        token="dapi_secret_leak_999",
        disposition="inline",
    )
    try:
        with pytest.raises(ProgrammingError) as exc_info:
            client.query("SELECT FAIL_42P01")
        err = exc_info.value
        assert isinstance(err, ProgrammingError)
        assert "dapi_secret_leak_999" not in str(err)
        assert "Bearer [REDACTED]" in str(err)
    finally:
        client.close()


@pytest.mark.anyio
async def test_async_task_cancellation_invokes_server_cancel(
    loopback_server: LoopbackDatabricksServer,
) -> None:
    """Verify cancelling an awaited async query triggers POST ``.../cancel`` on the server."""
    client = AsyncDatabricksClient(
        loopback_server.base_url,
        WAREHOUSE_PATH,
        token="dapi-cancel-tok",
        disposition="inline",
    )
    try:

        async def _run_query() -> Any:
            return await client.query("SELECT HANG_UNTIL_CANCEL")

        task = asyncio.create_task(_run_query())
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert loopback_server.cancel_event.wait(timeout=2.0) is True
        cancel_requests = [req for req in loopback_server.requests if req.path.endswith("/cancel")]
        assert len(cancel_requests) >= 1
        assert cancel_requests[0].path == "/api/2.0/sql/statements/stmt-hang-cancel/cancel"
    finally:
        await client.close()
