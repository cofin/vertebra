"""Unit tests for native BigQuery sync and async cursors and driver cursor matrix."""

import asyncio
import json
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import MappingProxyType
from typing import Any, Literal

import pytest

from tests.unit.db._doubles import settle
from vertebra._bigquery import (
    AsyncBigQueryClient,
    AsyncBigQueryCursor,
    SyncBigQueryClient,
    SyncBigQueryCursor,
)
from vertebra._vertebra import (
    BigQueryError,
    InterfaceError,
    NotSupportedError,
    ProgrammingError,
)
from vertebra.db.adapters.bigquery import (
    AsyncBigQueryDriver,
    BigQueryConfig,
    SyncBigQueryDriver,
)


class _CursorBigQueryRestServer:
    """Local HTTP/1.1 BigQuery REST v2 server tailored for native cursor contract tests."""

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        self.job_counter: int = 0
        self.session_counter: int = 0
        self.in_flight_started = threading.Event()
        self.release_in_flight = threading.Event()
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                _ = (format, args)

            def do_GET(self) -> None:
                if "/queries/" in self.path:
                    self._send_json(
                        200,
                        {
                            "jobComplete": True,
                            "jobReference": {"projectId": "test-proj", "jobId": "bq-cursor-job", "location": "US"},
                            "schema": {"fields": []},
                            "rows": [],
                            "totalRows": "0",
                        },
                    )
                    return
                self._send_json(404, {"error": {"code": 404, "message": "Not found"}})

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
                body = json.loads(raw_body) if raw_body else {}
                parent.requests.append({"method": "POST", "path": self.path, "body": body})

                if self.path.endswith("/jobs"):
                    query_cfg = body.get("configuration", {}).get("query", {})
                    sql = str(query_cfg.get("query", ""))
                    self._handle_sql(sql, body, query_cfg)
                    return

                if self.path.endswith("/queries"):
                    sql = str(body.get("query", ""))
                    self._handle_sql(sql, body, body)
                    return

                self._send_json(404, {"error": {"code": 404, "message": "Not found"}})

            def _handle_sql(self, sql: str, body: dict[str, Any], query_cfg: dict[str, Any]) -> None:
                upper = sql.strip().upper()
                if upper.startswith("SELEC "):
                    self._send_json(
                        400,
                        {
                            "error": {
                                "code": 400,
                                "message": 'Syntax error: Unexpected identifier "SELEC"',
                                "status": "INVALID_ARGUMENT",
                                "errors": [{"reason": "invalidQuery"}],
                            }
                        },
                    )
                    return

                if "FAIL_SECOND" in upper and len(parent.requests) >= 2:
                    self._send_json(
                        400,
                        {
                            "error": {
                                "code": 400,
                                "message": "Simulated second-statement failure",
                                "status": "INVALID_ARGUMENT",
                            }
                        },
                    )
                    return

                if "HOLD_IN_FLIGHT" in upper:
                    parent.in_flight_started.set()
                    parent.release_in_flight.wait(timeout=5.0)

                parent.job_counter += 1
                job_id = f"bq-cursor-job-{parent.job_counter}"
                create_session = bool(query_cfg.get("createSession") or body.get("createSession"))
                conn_props = query_cfg.get("connectionProperties") or body.get("connectionProperties") or []
                session_id = None
                for prop in conn_props:
                    if prop.get("key") == "session_id":
                        session_id = prop.get("value")
                if create_session and not session_id:
                    parent.session_counter += 1
                    session_id = f"bq-cursor-session-{parent.session_counter}"
                if "ASSIGN_SESSION" in upper:
                    session_id = "bq-reply-session-99"

                resp: dict[str, Any] = {
                    "jobComplete": True,
                    "jobReference": {"projectId": "test-proj", "jobId": job_id, "location": "US"},
                    "totalBytesProcessed": "2048",
                    "totalBytesBilled": "10485760",
                    "cacheHit": False,
                }
                if session_id:
                    resp["sessionInfo"] = {"sessionId": session_id}

                if "MALFORMED_BOOL" in upper:
                    resp["schema"] = {
                        "fields": [{"name": "flag", "type": "BOOL", "mode": "NULLABLE"}],
                    }
                    resp["rows"] = [{"f": [{"v": "maybe"}]}]
                    resp["totalRows"] = "1"
                elif "MALFORMED_INT64" in upper:
                    resp["schema"] = {
                        "fields": [{"name": "cnt", "type": "INT64", "mode": "NULLABLE"}],
                    }
                    resp["rows"] = [{"f": [{"v": "not-an-int"}]}]
                    resp["totalRows"] = "1"
                elif "MALFORMED_FLOAT64" in upper:
                    resp["schema"] = {
                        "fields": [{"name": "score", "type": "FLOAT64", "mode": "NULLABLE"}],
                    }
                    resp["rows"] = [{"f": [{"v": "not-a-float"}]}]
                    resp["totalRows"] = "1"
                elif "MALFORMED_BYTES" in upper:
                    resp["schema"] = {
                        "fields": [{"name": "raw", "type": "BYTES", "mode": "NULLABLE"}],
                    }
                    resp["rows"] = [{"f": [{"v": "!not-base64!"}]}]
                    resp["totalRows"] = "1"
                elif "UNNEST([])" in upper:
                    resp["schema"] = {
                        "fields": [{"name": "a", "type": "INT64", "mode": "REQUIRED"}],
                    }
                    resp["rows"] = []
                    resp["totalRows"] = "0"
                elif upper.startswith("UPDATE "):
                    resp["schema"] = {"fields": []}
                    resp["rows"] = []
                    resp["totalRows"] = "0"
                    resp["numDmlAffectedRows"] = "2"
                elif upper.startswith("CREATE TABLE"):
                    resp["schema"] = {"fields": []}
                    resp["rows"] = []
                    resp["totalRows"] = "0"
                elif "SELECT 1 AS A, 'X' AS B" in upper:
                    resp["schema"] = {
                        "fields": [
                            {"name": "a", "type": "INT64", "mode": "REQUIRED"},
                            {"name": "b", "type": "STRING", "mode": "NULLABLE"},
                        ],
                    }
                    resp["rows"] = [{"f": [{"v": "1"}, {"v": "x"}]}]
                    resp["totalRows"] = "1"
                else:
                    resp["schema"] = {
                        "fields": [
                            {"name": "id", "type": "INT64", "mode": "REQUIRED"},
                            {"name": "val", "type": "STRING", "mode": "NULLABLE"},
                        ],
                    }
                    resp["rows"] = [
                        {"f": [{"v": "1"}, {"v": "one"}]},
                        {"f": [{"v": "2"}, {"v": "two"}]},
                        {"f": [{"v": "3"}, {"v": "three"}]},
                    ]
                    resp["totalRows"] = "3"

                self._send_json(200, resp)

            def _send_json(self, status: int, payload: dict[str, Any]) -> None:
                encoded = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        self.rest_endpoint = f"http://127.0.0.1:{self._server.server_port}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self.release_in_flight.set()
        self._server.shutdown()
        self._server.server_close()


def _extract_request_session_id(req: dict[str, Any]) -> str | None:
    """Return the session_id carried in a BigQuery REST query or job request body."""
    body = req["body"]
    props = body.get("connectionProperties") or body.get("configuration", {}).get("query", {}).get(
        "connectionProperties", []
    )
    for prop in props:
        if prop.get("key") == "session_id":
            return str(prop.get("value"))
    return None


def _extract_request_create_session(req: dict[str, Any]) -> bool:
    """Return whether createSession is enabled in a BigQuery REST query or job request body."""
    body = req["body"]
    query_cfg = body.get("configuration", {}).get("query", {})
    return bool(query_cfg.get("createSession") or body.get("createSession"))


def test_sync_cursor_select_dml_ddl_empty_and_metadata() -> None:
    """Verify SyncBigQueryCursor select, DML, DDL, empty set, fetch, metadata, and context manager."""
    server = _CursorBigQueryRestServer()
    try:
        client = SyncBigQueryClient(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )
        with client.cursor() as cur:
            assert isinstance(cur, SyncBigQueryCursor)
            initial_desc = cur.description
            assert initial_desc is None
            assert cur.rowcount == -1
            assert cur.lastrowid is None
            initial_meta = cur.query_metadata
            assert initial_meta is None
            assert cur.arraysize == 1
            assert cur.fetchone() is None
            assert cur.fetchmany() == []
            assert cur.fetchall() == []

            ret = cur.execute("SELECT 1 AS a, 'x' AS b")
            assert ret is cur
            select_desc = cur.description
            assert select_desc is not None
            assert [col[0] for col in select_desc] == ["a", "b"]
            assert select_desc[0] == ("a", "INT64", None, None, None, None, False)
            assert select_desc[1] == ("b", "STRING", None, None, None, None, True)
            assert cur.rowcount == 1
            assert cur.lastrowid is None
            assert cur.fetchall() == [(1, "x")]
            assert cur.fetchone() is None
            meta = cur.query_metadata
            assert meta is not None
            assert isinstance(meta["job_id"], str)
            assert meta["job_id"].startswith("bq-cursor-job-")

            cur.execute("SELECT id, val FROM items")
            cur.arraysize = 2
            assert cur.fetchmany(0) == []
            assert cur.fetchmany() == [(1, "one"), (2, "two")]
            assert cur.fetchone() == (3, "three")
            assert cur.fetchone() is None

            with pytest.raises(ProgrammingError):
                cur.arraysize = 0
            with pytest.raises(ProgrammingError):
                cur.fetchmany(-1)

            cur.execute("UPDATE items SET val = 'z' WHERE id IN (1, 2)")
            assert cur.rowcount == 2
            dml_desc = cur.description
            assert dml_desc is None
            assert cur.fetchall() == []

            cur.execute("CREATE TABLE items (id INT64)")
            assert cur.rowcount == -1
            ddl_desc = cur.description
            assert ddl_desc is None

            cur.execute("SELECT 1 AS a FROM UNNEST([]) AS x")
            empty_desc = cur.description
            assert empty_desc is not None
            assert [col[0] for col in empty_desc] == ["a"]
            assert cur.fetchall() == []

        cur.close()
        with pytest.raises(InterfaceError):
            cur.execute("SELECT 1 AS a, 'x' AS b")
        with pytest.raises(InterfaceError):
            cur.fetchone()
    finally:
        server.close()


def test_sync_cursor_session_params_encoder_options_errors_and_executemany() -> None:
    """Verify SyncBigQueryCursor session reuse, parameters, encoder, labels, limits, errors, and executemany."""
    server = _CursorBigQueryRestServer()
    try:
        client = SyncBigQueryClient(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )

        with pytest.raises(NotSupportedError):
            client.cursor(lazy_begin=True)
        assert server.requests == []

        sess_cur = client.cursor(session_id="sess-initial-1")
        sess_cur.execute("SELECT 1 AS a, 'x' AS b")
        sess_cur.execute("SELECT 1 AS a, 'x' AS b")
        assert _extract_request_session_id(server.requests[-2]) == "sess-initial-1"
        assert _extract_request_session_id(server.requests[-1]) == "sess-initial-1"

        reply_sess_cur = client.cursor()
        reply_sess_cur.execute("SELECT ASSIGN_SESSION")
        reply_sess_cur.execute("SELECT 1 AS a, 'x' AS b")
        assert _extract_request_session_id(server.requests[-1]) == "bq-reply-session-99"

        encoded_json = json.dumps([{"name": "a", "parameterType": {"type": "INT64"}, "parameterValue": {"value": "7"}}])
        param_cur = client.cursor()
        param_cur.execute("SELECT @a", encoded_json)
        last_body = server.requests[-1]["body"]
        assert last_body.get("queryParameters") == [
            {"name": "a", "parameterType": {"type": "INT64"}, "parameterValue": {"value": "7"}}
        ]

        with pytest.raises(InterfaceError, match="BigQuery cursor needs encoded parameters or a param_encoder"):
            param_cur.execute("SELECT @a", {"a": 1})

        calls: list[tuple[str, Any]] = []

        def encoder(sql: str, params: Any) -> tuple[str, str | None]:
            calls.append((sql, params))
            return (
                sql,
                json.dumps(
                    [{"name": "a", "parameterType": {"type": "INT64"}, "parameterValue": {"value": str(params["a"])}}]
                ),
            )

        enc_cur = client.cursor(
            labels=MappingProxyType({"team": "data"}),
            maximum_bytes_billed=1048576,
            param_encoder=encoder,
        )
        enc_cur.execute("SELECT @a", {"a": 1})
        assert calls == [("SELECT @a", {"a": 1})]
        job_req = server.requests[-1]["body"]
        assert job_req.get("labels") == {"team": "data"}
        assert str(job_req.get("maximumBytesBilled")) == "1048576"
        assert job_req.get("dryRun", False) is False

        def failing_encoder(_sql: str, _params: Any) -> tuple[str, str | None]:
            raise RuntimeError("encoder boom")

        fail_enc_cur = client.cursor(param_encoder=failing_encoder)
        with pytest.raises(RuntimeError, match="encoder boom"):
            fail_enc_cur.execute("SELECT @a", {"a": 1})

        err_cur = client.cursor()
        err_cur.execute("SELECT 1 AS a, 'x' AS b")
        err_desc = err_cur.description
        assert err_desc is not None
        with pytest.raises(BigQueryError) as excinfo:
            err_cur.execute("SELEC 1")
        assert excinfo.value.code == 3
        err_desc = err_cur.description
        assert err_desc is None
        assert err_cur.rowcount == -1
        assert err_cur.query_metadata is None

        many_cur = client.cursor(param_encoder=encoder)
        many_cur.executemany("UPDATE items SET a = @a", [{"a": 1}, {"a": 2}, {"a": 3}])
        assert many_cur.rowcount == 6
        assert many_cur.description is None

        server.requests.clear()
        with pytest.raises(BigQueryError) as many_exc:
            many_cur.executemany("UPDATE FAIL_SECOND SET a = @a", [{"a": 1}, {"a": 2}, {"a": 3}])
        assert many_exc.value.code == 3
        assert len(server.requests) == 2
        assert many_cur.rowcount == -1
        assert many_cur.description is None
    finally:
        server.close()


@pytest.mark.anyio
async def test_async_cursor_select_dml_ddl_empty_and_metadata() -> None:
    """Verify AsyncBigQueryCursor select, DML, DDL, empty set, fetch, metadata, and close."""
    server = _CursorBigQueryRestServer()
    try:
        client = AsyncBigQueryClient(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )
        cur = client.cursor()
        assert isinstance(cur, AsyncBigQueryCursor)
        initial_desc = cur.description
        assert initial_desc is None
        assert cur.rowcount == -1
        assert cur.lastrowid is None
        initial_meta = cur.query_metadata
        assert initial_meta is None
        assert cur.arraysize == 1
        assert await cur.fetchone() is None
        assert await cur.fetchmany() == []
        assert await cur.fetchall() == []

        ret = await cur.execute("SELECT 1 AS a, 'x' AS b")
        assert ret is cur
        select_desc = cur.description
        assert select_desc is not None
        assert [col[0] for col in select_desc] == ["a", "b"]
        assert cur.rowcount == 1
        assert cur.lastrowid is None
        assert await cur.fetchall() == [(1, "x")]
        assert await cur.fetchone() is None
        meta = cur.query_metadata
        assert meta is not None
        assert isinstance(meta["job_id"], str)

        await cur.execute("SELECT id, val FROM items")
        cur.arraysize = 2
        assert await cur.fetchmany(0) == []
        assert await cur.fetchmany() == [(1, "one"), (2, "two")]
        assert await cur.fetchone() == (3, "three")

        with pytest.raises(ProgrammingError):
            cur.arraysize = 0
        with pytest.raises(ProgrammingError):
            await cur.fetchmany(-1)

        await cur.execute("UPDATE items SET val = 'z' WHERE id IN (1, 2)")
        assert cur.rowcount == 2
        dml_desc = cur.description
        assert dml_desc is None

        await cur.execute("CREATE TABLE items (id INT64)")
        assert cur.rowcount == -1
        ddl_desc = cur.description
        assert ddl_desc is None

        await cur.execute("SELECT 1 AS a FROM UNNEST([]) AS x")
        empty_desc = cur.description
        assert empty_desc is not None
        assert [col[0] for col in empty_desc] == ["a"]
        assert await cur.fetchall() == []

        await cur.close()
        await cur.close()
        with pytest.raises(InterfaceError):
            await cur.execute("SELECT 1 AS a, 'x' AS b")
        with pytest.raises(InterfaceError):
            await cur.fetchone()
    finally:
        server.close()


@pytest.mark.anyio
async def test_async_cursor_fetch_returns_completed_awaitable() -> None:
    """Verify AsyncBigQueryCursor.fetchall returns a completed awaitable with buffered rows."""
    server = _CursorBigQueryRestServer()
    try:
        client = AsyncBigQueryClient(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )
        cur = client.cursor()
        await cur.execute("SELECT 1 AS a, 'x' AS b")
        expected = await cur.fetchall()
        assert expected

        await cur.execute("SELECT 1 AS a, 'x' AS b")
        step = cur.fetchall().__await__()
        with pytest.raises(StopIteration) as exc_info:
            next(step)
        assert exc_info.value.value == expected
    finally:
        server.close()


@pytest.mark.parametrize("method", ["fetchone", "fetchmany", "close"])
def test_async_cursor_ready_methods_complete_without_loop(method: str) -> None:
    """Verify AsyncBigQueryCursor ready methods finish on the first __await__ step without a running loop."""
    server = _CursorBigQueryRestServer()
    try:
        client = AsyncBigQueryClient(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )
        cur = client.cursor()

        async def _execute() -> None:
            await cur.execute("SELECT 1 AS a, 'x' AS b")

        asyncio.run(_execute())
        step = getattr(cur, method)().__await__()
        with pytest.raises(StopIteration):
            next(step)
    finally:
        server.close()


@pytest.mark.anyio
async def test_async_cursor_state_errors_raise_at_call() -> None:
    """Verify AsyncBigQueryCursor state errors are raised when calling fetch methods before awaiting."""
    server = _CursorBigQueryRestServer()
    try:
        client = AsyncBigQueryClient(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )
        cur = client.cursor()
        with pytest.raises(ProgrammingError):
            cur.fetchmany(-1)
        await cur.close()
        with pytest.raises(InterfaceError):
            cur.fetchone()
        with pytest.raises(InterfaceError):
            cur.fetchmany()
        with pytest.raises(InterfaceError):
            cur.fetchall()
    finally:
        server.close()


@pytest.mark.anyio
@pytest.mark.parametrize("params", [(), [], {}])
async def test_async_cursor_empty_container_matches_no_parameters(
    params: tuple[Any, ...] | list[Any] | dict[str, Any],
) -> None:
    """Verify empty exact parameter containers bypass param_encoder and match no-parameter execution."""
    server = _CursorBigQueryRestServer()
    try:
        client = AsyncBigQueryClient(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )
        cur = client.cursor()
        await cur.execute("SELECT 1 AS a, 'x' AS b")
        expected = await cur.fetchall()

        await cur.execute("SELECT 1 AS a, 'x' AS b", params)
        assert await cur.fetchall() == expected
    finally:
        server.close()


@pytest.mark.anyio
async def test_async_cursor_session_params_encoder_options_errors_and_concurrency() -> None:
    """Verify AsyncBigQueryCursor session reuse, parameters, encoder, labels, limits, errors, executemany, and concurrency."""
    server = _CursorBigQueryRestServer()
    try:
        client = AsyncBigQueryClient(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )

        with pytest.raises(NotSupportedError):
            client.cursor(lazy_begin=True)
        assert server.requests == []

        sess_cur = client.cursor(session_id="async-sess-1")
        await sess_cur.execute("SELECT 1 AS a, 'x' AS b")
        await sess_cur.execute("SELECT 1 AS a, 'x' AS b")
        assert _extract_request_session_id(server.requests[-2]) == "async-sess-1"
        assert _extract_request_session_id(server.requests[-1]) == "async-sess-1"

        reply_sess_cur = client.cursor()
        await reply_sess_cur.execute("SELECT ASSIGN_SESSION")
        await reply_sess_cur.execute("SELECT 1 AS a, 'x' AS b")
        assert _extract_request_session_id(server.requests[-1]) == "bq-reply-session-99"

        encoded_json = json.dumps([{"name": "a", "parameterType": {"type": "INT64"}, "parameterValue": {"value": "9"}}])
        param_cur = client.cursor()
        await param_cur.execute("SELECT @a", encoded_json)
        assert server.requests[-1]["body"].get("queryParameters") == [
            {"name": "a", "parameterType": {"type": "INT64"}, "parameterValue": {"value": "9"}}
        ]

        with pytest.raises(InterfaceError, match="BigQuery cursor needs encoded parameters or a param_encoder"):
            await param_cur.execute("SELECT @a", {"a": 1})

        calls: list[tuple[str, Any]] = []

        def encoder(sql: str, params: Any) -> tuple[str, str | None]:
            calls.append((sql, params))
            return (
                sql,
                json.dumps(
                    [{"name": "a", "parameterType": {"type": "INT64"}, "parameterValue": {"value": str(params["a"])}}]
                ),
            )

        enc_cur = client.cursor(
            labels={"env": "test"},
            maximum_bytes_billed=2097152,
            param_encoder=encoder,
        )
        await enc_cur.execute("SELECT @a", {"a": 1})
        assert calls == [("SELECT @a", {"a": 1})]
        job_req = server.requests[-1]["body"]
        assert job_req.get("labels") == {"env": "test"}
        assert str(job_req.get("maximumBytesBilled")) == "2097152"
        assert job_req.get("dryRun", False) is False

        err_cur = client.cursor()
        await err_cur.execute("SELECT 1 AS a, 'x' AS b")
        with pytest.raises(BigQueryError) as excinfo:
            await err_cur.execute("SELEC 1")
        assert excinfo.value.code == 3
        assert err_cur.description is None
        assert err_cur.rowcount == -1
        assert err_cur.query_metadata is None

        many_cur = client.cursor(param_encoder=encoder)
        await many_cur.executemany("UPDATE items SET a = @a", [{"a": 1}, {"a": 2}])
        assert many_cur.rowcount == 4
        assert many_cur.description is None

        conc_cur = client.cursor()
        first_awaitable = conc_cur.execute("SELECT HOLD_IN_FLIGHT")
        assert await asyncio.to_thread(server.in_flight_started.wait, 5.0)
        with pytest.raises(InterfaceError, match="cursor is already executing"):
            conc_cur.execute("SELECT 1 AS a, 'x' AS b")
        server.release_in_flight.set()
        await first_awaitable
    finally:
        server.close()


class _DriverCursorMockServer:
    """Local HTTP/1.1 BigQuery REST server exercising Sync/AsyncBigQueryDriver native cursor paths."""

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        self.job_counter: int = 0
        self.session_counter: int = 0
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                _ = (format, args)

            def do_GET(self) -> None:
                if "/queries/" in self.path:
                    self._send_json(
                        200,
                        {
                            "jobComplete": True,
                            "jobReference": {"projectId": "test-proj", "jobId": "bq-cursor-job", "location": "US"},
                            "schema": {"fields": []},
                            "rows": [],
                            "totalRows": "0",
                        },
                    )
                    return
                self._send_json(404, {"error": {"code": 404, "message": "Not found"}})

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
                body = json.loads(raw_body) if raw_body else {}
                parent.requests.append({"method": "POST", "path": self.path, "body": body})

                query_cfg = body.get("configuration", {}).get("query", {})
                sql = str(query_cfg.get("query") or body.get("query") or "")
                upper = sql.strip().upper()

                if upper.startswith("SELEC "):
                    self._send_json(
                        400,
                        {
                            "error": {
                                "code": 400,
                                "message": 'Syntax error: Unexpected identifier "SELEC"',
                                "status": "INVALID_ARGUMENT",
                                "errors": [{"reason": "invalidQuery"}],
                            }
                        },
                    )
                    return

                parent.job_counter += 1
                job_id = f"bq-drv-job-{parent.job_counter}"
                create_session = bool(query_cfg.get("createSession") or body.get("createSession"))
                conn_props = query_cfg.get("connectionProperties") or body.get("connectionProperties") or []
                session_id = None
                for prop in conn_props:
                    if prop.get("key") == "session_id":
                        session_id = prop.get("value")
                if create_session and not session_id:
                    parent.session_counter += 1
                    session_id = f"bq-drv-session-{parent.session_counter}"

                resp: dict[str, Any] = {
                    "jobComplete": True,
                    "jobReference": {"projectId": "test-proj", "jobId": job_id, "location": "US"},
                    "totalBytesProcessed": "4096",
                    "totalBytesBilled": "10485760",
                    "cacheHit": False,
                }
                if session_id:
                    resp["sessionInfo"] = {"sessionId": session_id}

                if upper.startswith(("BEGIN TRANSACTION", "COMMIT TRANSACTION", "ROLLBACK TRANSACTION")):
                    resp["schema"] = {"fields": []}
                    resp["rows"] = []
                    resp["totalRows"] = "0"
                elif upper.startswith("UPDATE "):
                    resp["schema"] = {"fields": []}
                    resp["rows"] = []
                    resp["totalRows"] = "0"
                    resp["numDmlAffectedRows"] = "2"
                elif upper.startswith("CREATE TABLE"):
                    resp["schema"] = {"fields": []}
                    resp["rows"] = []
                    resp["totalRows"] = "0"
                elif "SELECT 1 AS A, 2 AS B" in upper:
                    resp["schema"] = {
                        "fields": [
                            {"name": "a", "type": "INT64", "mode": "REQUIRED"},
                            {"name": "b", "type": "INT64", "mode": "REQUIRED"},
                        ],
                    }
                    resp["rows"] = [{"f": [{"v": "1"}, {"v": "2"}]}]
                    resp["totalRows"] = "1"
                elif "SELECT @A AS A" in upper:
                    params = query_cfg.get("queryParameters") or body.get("queryParameters") or []
                    val = "0"
                    for p in params:
                        if p.get("name") == "a":
                            val = str(p.get("parameterValue", {}).get("value", "0"))
                    resp["schema"] = {
                        "fields": [{"name": "a", "type": "INT64", "mode": "REQUIRED"}],
                    }
                    resp["rows"] = [{"f": [{"v": val}]}]
                    resp["totalRows"] = "1"
                elif "UNION ALL SELECT 2" in upper:
                    resp["schema"] = {
                        "fields": [{"name": "f0_", "type": "INT64", "mode": "REQUIRED"}],
                    }
                    resp["rows"] = [{"f": [{"v": "1"}]}, {"f": [{"v": "2"}]}]
                    resp["totalRows"] = "2"
                elif "SELECT 1 AS A" in upper:
                    resp["schema"] = {
                        "fields": [{"name": "a", "type": "INT64", "mode": "REQUIRED"}],
                    }
                    resp["rows"] = [{"f": [{"v": "1"}]}]
                    resp["totalRows"] = "1"
                else:
                    resp["schema"] = {"fields": []}
                    resp["rows"] = []
                    resp["totalRows"] = "0"

                self._send_json(200, resp)

            def _send_json(self, status: int, payload: dict[str, Any]) -> None:
                encoded = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        self.rest_endpoint = f"http://127.0.0.1:{self._server.server_port}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_bigquery_driver_native_cursor_matrix(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async BigQuery drivers native cursor query, DML, metadata, session, options, and error matrix."""

    @asynccontextmanager
    async def _sync_cm(cm: Any) -> AsyncIterator[Any]:
        with cm as value:
            yield value

    driver_cls: Any = {"sync": SyncBigQueryDriver, "async": AsyncBigQueryDriver}[mode]
    server = _DriverCursorMockServer()
    try:
        cfg = BigQueryConfig(project_id="test-proj", rest_endpoint=server.rest_endpoint)
        raw_driver = driver_cls(cfg)
        driver_cm = raw_driver if mode == "async" else _sync_cm(raw_driver)
        async with driver_cm as driver:
            with pytest.raises(NotSupportedError):
                driver.cursor(lazy_begin=True)

            assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
            meta = driver.last_query_metadata
            assert meta["job_id"] == "bq-drv-job-1"
            assert set(meta.keys()) == {
                "job_id",
                "session_id",
                "total_rows",
                "total_bytes_processed",
                "total_bytes_billed",
                "slot_ms",
                "cache_hit",
                "num_dml_affected_rows",
            }

            rows, names = await settle(mode, driver.execute_with_description("SELECT 1 AS a, 2 AS b"))
            assert rows == [(1, 2)]
            assert isinstance(rows[0], tuple)
            assert names == ("a", "b")

            assert await settle(mode, driver.execute("UPDATE t SET a = 1")) == 2
            assert await settle(mode, driver.execute("CREATE TABLE t (a INT64)")) == 0
            assert await settle(mode, driver.execute("SELECT 1 UNION ALL SELECT 2")) == 2
            assert await settle(mode, driver.select("SELECT @a AS a", {"a": 5})) == [{"a": 5}]
            assert await settle(mode, driver.select_one("SELECT 1 AS a")) == {"a": 1}
            assert await settle(mode, driver.select_one_or_none("SELECT 1 AS a")) == {"a": 1}
            assert await settle(mode, driver.query("SELECT 1 AS a")) == [{"a": 1}]
            assert await settle(mode, driver.query_one("SELECT 1 AS a")) == {"a": 1}
            assert await settle(mode, driver.select_value("SELECT 1 AS a")) == 1
            assert await settle(mode, driver.execute_script("SELECT 1 AS a")) == [{"a": 1}]

            await settle(mode, driver.execute("SELECT 1 AS a", job_labels={"team": "x"}, maximum_bytes_billed=10))
            opt_body = server.requests[-1]["body"]
            assert opt_body.get("labels") == {"team": "x"}
            assert str(opt_body.get("maximumBytesBilled")) == "10"

            in_tx = driver.in_transaction
            assert in_tx is False
            await settle(mode, driver.begin())
            in_tx = driver.in_transaction
            assert in_tx is True
            session_id = driver.session_id
            assert session_id == "bq-drv-session-1"
            req_start = len(server.requests)
            await settle(mode, driver.execute("UPDATE t SET a = 2"))
            await settle(mode, driver.commit())
            in_tx = driver.in_transaction
            assert in_tx is False
            assert _extract_request_session_id(server.requests[req_start]) == session_id
            assert _extract_request_session_id(server.requests[req_start + 1]) == session_id

            await settle(mode, driver.begin())
            in_tx = driver.in_transaction
            assert in_tx is True
            await settle(mode, driver.rollback())
            in_tx = driver.in_transaction
            assert in_tx is False
            assert _extract_request_session_id(server.requests[-2]) == session_id
            assert _extract_request_session_id(server.requests[-1]) == session_id

            with pytest.raises(BigQueryError) as excinfo:
                await settle(mode, driver.execute("SELEC 1"))
            assert excinfo.value.code == 3
    finally:
        server.close()


@pytest.mark.anyio
async def test_bigquery_execute_cursor_closes_cursor_on_base_exception() -> None:
    """Sync and async BigQuery drivers close cursors and re-raise on BaseException cancellation."""

    class _AbortError(BaseException):
        pass

    class _SyncFailingCursor:
        arraysize = 1

        def __init__(self) -> None:
            self.closed = False

        @property
        def description(self) -> tuple[tuple[Any, ...], ...] | None:
            return None

        @property
        def rowcount(self) -> int:
            return -1

        @property
        def lastrowid(self) -> int | None:
            return None

        @property
        def query_metadata(self) -> dict[str, Any] | None:
            return None

        def execute(self, sql: str, params: Any = ()) -> Any:
            raise _AbortError("sync-cancelled")

        def executemany(self, sql: str, seq_of_params: Any) -> Any:
            return None

        def fetchone(self) -> tuple[Any, ...] | None:
            return None

        def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
            return []

        def fetchall(self) -> list[tuple[Any, ...]]:
            return []

        def close(self) -> None:
            self.closed = True

    class _AsyncFailingCursor:
        arraysize = 1

        def __init__(self) -> None:
            self.closed = False

        @property
        def description(self) -> tuple[tuple[Any, ...], ...] | None:
            return None

        @property
        def rowcount(self) -> int:
            return -1

        @property
        def lastrowid(self) -> int | None:
            return None

        @property
        def query_metadata(self) -> dict[str, Any] | None:
            return None

        async def execute(self, sql: str, params: Any = ()) -> Any:
            raise asyncio.CancelledError("async-cancelled")

        async def executemany(self, sql: str, seq_of_params: Any) -> Any:
            return None

        async def fetchone(self) -> tuple[Any, ...] | None:
            return None

        async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
            return []

        async def fetchall(self) -> list[tuple[Any, ...]]:
            return []

        async def close(self) -> None:
            await asyncio.sleep(0)
            self.closed = True

    class _ClientStub:
        def __init__(self, cur: Any) -> None:
            self._cur = cur

        def cursor(self, **kwargs: Any) -> Any:
            return self._cur

        def query(self, *args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError

        def dry_run(self, *args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError

        def read_table_arrow(self, *args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError

        def append_arrow(self, *args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError

        def close(self) -> None:
            return None

    cfg = BigQueryConfig(project_id="proj-cancel", dataset_id="analytics")
    sync_cursor = _SyncFailingCursor()
    sync_drv = SyncBigQueryDriver(cfg, client=_ClientStub(sync_cursor))
    with pytest.raises(_AbortError, match="sync-cancelled"):
        sync_drv.execute("SELECT 1")
    assert sync_cursor.closed is True

    async_cursor = _AsyncFailingCursor()
    async_drv = AsyncBigQueryDriver(cfg, client=_ClientStub(async_cursor))
    with pytest.raises(asyncio.CancelledError, match="async-cancelled"):
        await async_drv.execute("SELECT 1")
    assert async_cursor.closed is True


@pytest.mark.parametrize(
    "marker",
    ["MALFORMED_BOOL", "MALFORMED_INT64", "MALFORMED_FLOAT64", "MALFORMED_BYTES"],
)
def test_sync_cursor_rejects_malformed_cell_values(marker: str) -> None:
    """Verify strict BigQuery cell decoding fails loudly on malformed values."""
    server = _CursorBigQueryRestServer()
    try:
        client = SyncBigQueryClient(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )
        with client.cursor() as cur:
            with pytest.raises(BigQueryError) as excinfo:
                cur.execute(f"SELECT {marker}")
            assert excinfo.value.code == 3
        client.close()
    finally:
        server.close()


@pytest.mark.anyio
@pytest.mark.parametrize("bad_codec", ["SNAPPY", "GZIP", "BROTLI"])
async def test_clients_reject_unknown_arrow_compression_codec(bad_codec: str) -> None:
    """Verify unknown Arrow compression codecs raise BigQueryError instead of falling back."""
    sync_client = SyncBigQueryClient(
        project_id="test-proj",
        rest_endpoint="http://127.0.0.1:9",
        storage_endpoint="http://127.0.0.1:9",
    )
    try:
        with pytest.raises(BigQueryError) as sync_exc:
            sync_client.read_table_arrow("test-proj", "ds", "tbl", compression=bad_codec)
        assert sync_exc.value.code == 3
    finally:
        sync_client.close()

    async_client = AsyncBigQueryClient(
        project_id="test-proj",
        rest_endpoint="http://127.0.0.1:9",
        storage_endpoint="http://127.0.0.1:9",
    )
    try:
        with pytest.raises(BigQueryError) as async_exc:
            await async_client.read_table_arrow("test-proj", "ds", "tbl", compression=bad_codec)
        assert async_exc.value.code == 3
    finally:
        async_client.close()


def test_sync_cursor_preserves_nested_rest_parameters_and_begin_transaction_promotion() -> None:
    """Verify nested ARRAY/STRUCT/RANGE REST parameter descriptors and BEGIN TRANSACTION script promotion."""
    server = _CursorBigQueryRestServer()
    try:
        client = SyncBigQueryClient(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )
        nested_params: list[dict[str, Any]] = [
            {
                "name": "ids",
                "parameterType": {"type": "ARRAY", "arrayType": {"type": "INT64"}},
                "parameterValue": {"arrayValues": [{"value": "10"}, {"value": "20"}]},
            },
            {
                "name": "meta",
                "parameterType": {
                    "type": "STRUCT",
                    "structTypes": [
                        {"name": "score", "type": {"type": "FLOAT64"}},
                        {
                            "name": "tags",
                            "type": {"type": "ARRAY", "arrayType": {"type": "STRING"}},
                        },
                    ],
                },
                "parameterValue": {
                    "structValues": {
                        "score": {"value": "98.5"},
                        "tags": {"arrayValues": [{"value": "alpha"}, {"value": "beta"}]},
                    }
                },
            },
            {
                "name": "window",
                "parameterType": {
                    "type": "RANGE",
                    "rangeElementType": {"type": "DATE"},
                },
                "parameterValue": {
                    "rangeValue": {
                        "start": {"value": "2025-01-01"},
                        "end": {},
                    }
                },
            },
        ]
        with client.cursor() as cur:
            cur.execute("SELECT @ids, @meta, @window", json.dumps(nested_params))
            wire_params = server.requests[-1]["body"].get("queryParameters")
            assert wire_params is not None
            assert wire_params[0] == nested_params[0]
            assert wire_params[1] == nested_params[1]
            assert wire_params[2]["name"] == "window"
            assert wire_params[2]["parameterType"] == nested_params[2]["parameterType"]
            assert wire_params[2]["parameterValue"]["rangeValue"] == nested_params[2]["parameterValue"]["rangeValue"]

            cur.execute("BEGIN TRANSACTION")
            assert server.requests[-1]["path"].endswith("/queries")

            cur.execute("BEGIN TRANSACTION; INSERT INTO ds.t VALUES (1); COMMIT TRANSACTION;")
            assert server.requests[-1]["path"].endswith("/jobs")
        client.close()
    finally:
        server.close()


@pytest.mark.parametrize("client_cls", [SyncBigQueryClient, AsyncBigQueryClient])
def test_cursor_rejects_session_id_with_create_session(
    client_cls: type[SyncBigQueryClient] | type[AsyncBigQueryClient],
) -> None:
    """Verify combining session_id and create_session=True raises InterfaceError without requests."""
    server = _CursorBigQueryRestServer()
    try:
        client = client_cls(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )
        with pytest.raises(InterfaceError, match="cannot combine session_id and create_session"):
            client.cursor(session_id="sess-explicit-1", create_session=True)
        assert server.requests == []
        client.close()
    finally:
        server.close()


def test_sync_cursor_create_session_captures_and_reuses_session() -> None:
    """Verify SyncBigQueryCursor(create_session=True) sends createSession once and reuses sessionId."""
    server = _CursorBigQueryRestServer()
    try:
        client = SyncBigQueryClient(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )
        with client.cursor(create_session=True) as cur:
            cur.execute("SELECT 1 AS a, 'x' AS b")
            assert cur.query_metadata is not None
            assert cur.query_metadata["session_id"] == "bq-cursor-session-1"
            assert _extract_request_create_session(server.requests[-1]) is True
            assert _extract_request_session_id(server.requests[-1]) is None

            cur.execute("SELECT 1 AS a, 'x' AS b")
            assert _extract_request_create_session(server.requests[-1]) is False
            assert _extract_request_session_id(server.requests[-1]) == "bq-cursor-session-1"

        with client.cursor(create_session=True) as many_cur:
            many_cur.executemany("UPDATE ds.t SET val = 'ok'", [(), ()])
            assert _extract_request_create_session(server.requests[-2]) is True
            assert _extract_request_session_id(server.requests[-2]) is None
            assert _extract_request_create_session(server.requests[-1]) is False
            assert _extract_request_session_id(server.requests[-1]) == "bq-cursor-session-2"

            many_cur.execute("SELECT 1 AS a, 'x' AS b")
            assert _extract_request_create_session(server.requests[-1]) is False
            assert _extract_request_session_id(server.requests[-1]) == "bq-cursor-session-2"
        client.close()
    finally:
        server.close()


@pytest.mark.anyio
async def test_async_cursor_create_session_captures_and_reuses_session() -> None:
    """Verify AsyncBigQueryCursor(create_session=True) sends createSession once and reuses sessionId."""
    server = _CursorBigQueryRestServer()
    try:
        client = AsyncBigQueryClient(
            project_id="test-proj",
            rest_endpoint=server.rest_endpoint,
            storage_endpoint="http://127.0.0.1:9",
        )
        cur = client.cursor(create_session=True)
        await cur.execute("SELECT 1 AS a, 'x' AS b")
        assert cur.query_metadata is not None
        assert cur.query_metadata["session_id"] == "bq-cursor-session-1"
        assert _extract_request_create_session(server.requests[-1]) is True
        assert _extract_request_session_id(server.requests[-1]) is None

        await cur.execute("SELECT 1 AS a, 'x' AS b")
        assert _extract_request_create_session(server.requests[-1]) is False
        assert _extract_request_session_id(server.requests[-1]) == "bq-cursor-session-1"
        await cur.close()

        many_cur = client.cursor(create_session=True)
        await many_cur.executemany("UPDATE ds.t SET val = 'ok'", [(), ()])
        assert _extract_request_create_session(server.requests[-2]) is True
        assert _extract_request_session_id(server.requests[-2]) is None
        assert _extract_request_create_session(server.requests[-1]) is False
        assert _extract_request_session_id(server.requests[-1]) == "bq-cursor-session-2"

        await many_cur.execute("SELECT 1 AS a, 'x' AS b")
        assert _extract_request_create_session(server.requests[-1]) is False
        assert _extract_request_session_id(server.requests[-1]) == "bq-cursor-session-2"
        await many_cur.close()
        client.close()
    finally:
        server.close()


@pytest.mark.anyio
@pytest.mark.parametrize("raise_exc", [False, True])
async def test_async_bigquery_cursor_context_manager_closes_and_propagates(raise_exc: bool) -> None:
    """AsyncBigQueryCursor supports async with, closes on exit, and propagates exceptions."""
    client = AsyncBigQueryClient(
        project_id="test-proj",
        rest_endpoint="http://127.0.0.1:9",
        storage_endpoint="http://127.0.0.1:9",
    )
    cursor = client.cursor()
    try:
        if raise_exc:
            with pytest.raises(RuntimeError, match="boom"):
                async with cursor as entered:
                    assert entered is cursor
                    raise RuntimeError("boom")
        else:
            async with cursor as entered:
                assert entered is cursor

        with pytest.raises(InterfaceError, match="closed"):
            await cursor.execute("SELECT 1")
    finally:
        client.close()
