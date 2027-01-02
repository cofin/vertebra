"""Local HTTP/1.1 BigQuery REST v2 server and tool client test doubles."""

import json
import threading
from collections.abc import Mapping, Sequence
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from vertebra._vertebra import ArrowCursor as RustArrowCursor

__all__ = (
    "AsyncBigQueryToolClient",
    "AsyncBigQueryToolCursor",
    "BigQueryToolClient",
    "BigQueryToolCursor",
    "MockBigQueryRestServer",
)


class MockBigQueryRestServer:
    """Local HTTP/1.1 BigQuery REST v2 server for end-to-end wire tests."""

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        self.inserted_rows: list[dict[str, Any]] = []
        self.session_counter: int = 0
        self.job_poll_states: list[str] = []
        self.job_destination_table: dict[str, str] = {
            "projectId": "test-proj",
            "datasetId": "_anon_ds",
            "tableId": "anon_tbl_1",
        }
        self.job_error: tuple[int, dict[str, Any]] | None = None
        self.cancel_requests: list[dict[str, Any]] = []

        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                _ = (format, args)

            def do_GET(self) -> None:
                parent.requests.append({"method": "GET", "path": self.path, "body": {}})
                split = urlsplit(self.path)
                segments = [unquote(seg) for seg in split.path.strip("/").split("/") if seg]
                if len(segments) == 6 and segments[0:3] == ["bigquery", "v2", "projects"] and segments[4] == "jobs":
                    project_id = segments[3]
                    job_id = segments[5]
                    query_params = parse_qs(split.query)
                    location = query_params.get("location", [None])[0]
                    if parent.job_error is not None:
                        status_code, err_payload = parent.job_error
                        self._send_json(status_code, err_payload)
                        return
                    state = parent.job_poll_states.pop(0) if parent.job_poll_states else "DONE"
                    job_ref: dict[str, Any] = {"projectId": project_id, "jobId": job_id}
                    if location is not None:
                        job_ref["location"] = location
                    payload: dict[str, Any] = {
                        "jobReference": job_ref,
                        "status": {"state": state},
                    }
                    if state == "DONE":
                        payload["configuration"] = {
                            "query": {
                                "destinationTable": dict(parent.job_destination_table),
                            }
                        }
                    self._send_json(200, payload)
                    return

                self._send_json(
                    200,
                    {
                        "jobComplete": True,
                        "jobReference": {"projectId": "test-proj", "jobId": "job-123", "location": "US"},
                        "schema": {"fields": []},
                        "rows": [],
                        "totalRows": "0",
                        "numDmlAffectedRows": "1",
                    },
                )

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
                body = json.loads(raw_body) if raw_body else {}
                parent.requests.append({"method": "POST", "path": self.path, "body": body})
                split = urlsplit(self.path)
                segments = [unquote(seg) for seg in split.path.strip("/").split("/") if seg]

                if (
                    len(segments) == 7
                    and segments[0:3] == ["bigquery", "v2", "projects"]
                    and segments[4] == "jobs"
                    and segments[6] == "cancel"
                ):
                    project_id = segments[3]
                    job_id = segments[5]
                    query_params = parse_qs(split.query)
                    location = query_params.get("location", [None])[0]
                    parent.cancel_requests.append(
                        {
                            "path": self.path,
                            "route": split.path,
                            "query": query_params,
                            "project_id": project_id,
                            "job_id": job_id,
                            "location": location,
                        }
                    )
                    if job_id == "missing-job":
                        self._send_json(
                            404,
                            {
                                "error": {
                                    "code": 404,
                                    "message": f"Not found: Job {project_id}:{job_id}",
                                    "status": "NOT_FOUND",
                                }
                            },
                        )
                        return
                    job_ref: dict[str, Any] = {"projectId": project_id, "jobId": job_id}
                    if location is not None:
                        job_ref["location"] = location
                    self._send_json(
                        200,
                        {
                            "kind": "bigquery#jobCancelResponse",
                            "jobComplete": True,
                            "job": {
                                "jobReference": job_ref,
                                "status": {"state": "DONE"},
                            },
                        },
                    )
                    return

                if split.path.endswith("/jobs"):
                    query_cfg = body.get("configuration", {}).get("query", {})
                    is_dry_run = bool(body.get("configuration", {}).get("dryRun", False))
                    if is_dry_run:
                        tib_bytes = 1 << 40
                        resp = {
                            "jobReference": {"projectId": "test-proj", "jobId": "dryrun-job-1", "location": "US"},
                            "status": {"state": "DONE"},
                            "statistics": {
                                "totalBytesProcessed": str(tib_bytes),
                                "query": {
                                    "totalBytesProcessed": str(tib_bytes),
                                    "totalBytesBilled": str(tib_bytes),
                                    "cacheHit": False,
                                    "referencedTables": [
                                        {
                                            "projectId": "test-proj",
                                            "datasetId": "analytics",
                                            "tableId": "events",
                                        }
                                    ],
                                    "schema": {
                                        "fields": [
                                            {"name": "id", "type": "INT64", "mode": "NULLABLE"},
                                            {"name": "name", "type": "STRING", "mode": "NULLABLE"},
                                        ]
                                    },
                                },
                            },
                        }
                        self._send_json(200, resp)
                        return
                    sql = str(query_cfg.get("query", ""))
                    if "FAIL_HTTP_JOB" in sql.upper():
                        self._send_json(
                            400,
                            {
                                "error": {
                                    "code": 400,
                                    "message": "Simulated query job HTTP failure",
                                    "status": "INVALID_ARGUMENT",
                                    "errors": [{"reason": "invalidQuery"}],
                                }
                            },
                        )
                        return
                    if parent.job_error is not None:
                        status_code, err_payload = parent.job_error
                        self._send_json(status_code, err_payload)
                        return
                    resp = parent._build_query_response(sql, body)
                    req_job_ref = body.get("jobReference")
                    if isinstance(req_job_ref, dict) and req_job_ref.get("jobId"):
                        resp["jobReference"] = {
                            "projectId": str(req_job_ref.get("projectId") or "test-proj"),
                            "jobId": str(req_job_ref["jobId"]),
                            **(
                                {"location": str(req_job_ref["location"])}
                                if req_job_ref.get("location")
                                else {"location": "US"}
                            ),
                        }
                    self._send_json(200, resp)
                    return

                if split.path.endswith("/queries"):
                    sql = str(body.get("query", ""))
                    resp = parent._build_query_response(sql, body)
                    self._send_json(200, resp)
                    return

                self._send_json(404, {"error": {"code": 404, "message": "Not found"}})

            def _send_json(self, status: int, payload: dict[str, Any]) -> None:
                encoded = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        self.host_port = f"127.0.0.1:{self._server.server_port}"
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        self._thread.start()

    def close(self) -> None:
        """Shut down the local HTTP server and release its listening socket."""
        self._server.shutdown()
        self._server.server_close()

    def _build_query_response(self, sql: str, body: dict[str, Any]) -> dict[str, Any]:
        upper = sql.strip().upper()
        create_session = bool(body.get("createSession", False))
        conn_props = body.get("connectionProperties") or []
        session_id = None
        for prop in conn_props:
            if prop.get("key") == "session_id":
                session_id = prop.get("value")
        if create_session and not session_id:
            self.session_counter += 1
            session_id = f"bq-session-{self.session_counter}"

        base_resp: dict[str, Any] = {
            "jobComplete": True,
            "jobReference": {"projectId": "test-proj", "jobId": "job-123", "location": "US"},
            "totalBytesProcessed": "4096",
            "cacheHit": False,
        }
        if session_id:
            base_resp["sessionInfo"] = {"sessionId": session_id}

        if "ML.GENERATE_EMBEDDING" in upper:
            base_resp["schema"] = {
                "fields": [
                    {"name": "content", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "ml_generate_embedding_result", "type": "FLOAT64", "mode": "REPEATED"},
                ]
            }
            params = body.get("queryParameters") or []
            texts: list[str] = ["hello"]
            for param in params:
                pval = param.get("parameterValue", {})
                if "arrayValue" in pval:
                    arr = pval["arrayValue"].get("arrayValues") or pval["arrayValue"].get("values") or []
                    texts = [str(item.get("value", "")) for item in arr]
                    break
                if "arrayValues" in pval:
                    arr = pval.get("arrayValues") or []
                    texts = [str(item.get("value", "")) for item in arr]
                    break
            base_resp["rows"] = [
                {
                    "f": [
                        {"v": txt},
                        {"v": [{"v": "0.25"}, {"v": "0.5"}, {"v": "0.75"}]},
                    ]
                }
                for txt in texts
            ]
            base_resp["totalRows"] = str(len(texts))
            return base_resp

        if "FROM" in upper and "OBJECT_TABLE_DOCS" in upper:
            base_resp["schema"] = {
                "fields": [
                    {"name": "uri", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "generation", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "content_type", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "size", "type": "INT64", "mode": "NULLABLE"},
                    {"name": "md5_hash", "type": "STRING", "mode": "NULLABLE"},
                    {"name": "updated", "type": "STRING", "mode": "NULLABLE"},
                ]
            }
            base_resp["rows"] = [
                {
                    "f": [
                        {"v": "gs://my-bucket/docs/report.pdf"},
                        {"v": "101"},
                        {"v": "application/pdf"},
                        {"v": "2048"},
                        {"v": "abc123md5"},
                        {"v": "2026-11-02T00:00:00Z"},
                    ]
                }
            ]
            base_resp["totalRows"] = "1"
            return base_resp

        if upper.startswith(("INSERT ", "UPDATE ", "DELETE ", "MERGE ", "EXPORT DATA", "LOAD DATA", "CREATE ")):
            if upper.startswith("INSERT "):
                self.inserted_rows.append(body)
            base_resp["schema"] = {"fields": []}
            base_resp["rows"] = []
            base_resp["totalRows"] = "0"
            base_resp["numDmlAffectedRows"] = "1"
            return base_resp

        if upper.startswith(("BEGIN", "COMMIT", "ROLLBACK")):
            base_resp["schema"] = {"fields": []}
            base_resp["rows"] = []
            base_resp["totalRows"] = "0"
            return base_resp

        base_resp["schema"] = {
            "fields": [
                {"name": "id", "type": "INT64", "mode": "NULLABLE"},
                {"name": "name", "type": "STRING", "mode": "NULLABLE"},
                {"name": "score", "type": "FLOAT64", "mode": "NULLABLE"},
            ]
        }
        base_resp["rows"] = [
            {"f": [{"v": "1"}, {"v": "alpha"}, {"v": "9.5"}]},
            {"f": [{"v": "2"}, {"v": "beta"}, {"v": "4.25"}]},
        ]
        base_resp["totalRows"] = "2"
        return base_resp


class BigQueryToolClient:
    """BigQuery wire port recording requests made by the real adapter."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, str, int]] = []
        self.billing_caps: list[int | None] = []

    def dry_run(self, sql: str, params_json: str | None = None) -> dict[str, Any]:
        """Return wire-format cost statistics without executing a job."""
        _ = params_json
        self.requests.append(("dry_run", sql, threading.get_ident()))
        processed = 5_000 if "LARGE_SCAN" in sql else 256
        return {
            "total_bytes_processed": processed,
            "total_bytes_billed": max(processed, 1024),
            "referenced_tables": ["analytics-proj.warehouse.events"],
            "schema": [{"name": "val", "type": "INT64"}],
        }

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        session_id: str | None = None,
        create_session: bool = False,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        job_timeout_ms: int | None = None,
        priority: str | None = None,
        labels: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Return tabular wire data or a DML affected-row count."""
        _ = (
            params_json,
            session_id,
            create_session,
            destination_table,
            write_disposition,
            job_timeout_ms,
            priority,
            labels,
        )
        self.billing_caps.append(maximum_bytes_billed)
        self.requests.append(("query", sql, threading.get_ident()))
        if "FAIL_QUERY" in sql:
            raise RuntimeError("BigQuery query failed")
        if "uri, content_type" in sql:
            return {
                "columns": ["uri", "content_type", "size"],
                "rows": [["gs://warehouse/invoices/inv-001.pdf", "application/pdf", 4096]],
            }
        if "DELETE" in sql:
            return {"num_dml_affected_rows": 3}
        return {"columns": ["val"], "rows": [[1]], "total_rows": 1}

    def read_table_arrow(
        self,
        project_id: str,
        dataset_id: str,
        table_id: str,
        selected_fields: Sequence[str] | None = None,
        row_restriction: str | None = None,
        max_streams: int = 4,
        compression: str = "LZ4_FRAME",
        snapshot_time_unix_micros: int | None = None,
    ) -> RustArrowCursor:
        """Unsupported stub satisfying SyncBigQueryClientProtocol."""
        _ = (
            project_id,
            dataset_id,
            table_id,
            selected_fields,
            row_restriction,
            max_streams,
            compression,
            snapshot_time_unix_micros,
        )
        raise NotImplementedError

    def submit_query_job_and_wait(
        self,
        sql: str,
        params_json: str | None = None,
        session_id: str | None = None,
        create_session: bool = False,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        job_timeout_ms: int | None = None,
        priority: str | None = None,
        labels: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Record a query job submission and return a synthetic destination table reference."""
        _ = (
            params_json,
            session_id,
            create_session,
            destination_table,
            write_disposition,
            job_timeout_ms,
            priority,
            labels,
        )
        self.billing_caps.append(maximum_bytes_billed)
        self.requests.append(("submit_query_job_and_wait", sql, threading.get_ident()))
        return {
            "project_id": "analytics-proj",
            "dataset_id": "_anon_ds",
            "table_id": "anon_tbl_1",
            "job_id": "job-submit-1",
            "location": "US",
            "table_resource": "projects/analytics-proj/datasets/_anon_ds/tables/anon_tbl_1",
        }

    def cancel_job(
        self,
        job_id: str,
        *,
        project_id: str | None = None,
        location: str | None = None,
    ) -> dict[str, Any]:
        """Record a job cancellation request and return a synthetic cancel response."""
        self.requests.append(("cancel_job", job_id, threading.get_ident()))
        return {
            "project_id": project_id or "analytics-proj",
            "job_id": job_id,
            "location": location,
            "state": "DONE",
        }

    def append_arrow(
        self,
        parent_table: str,
        arrow_ipc_bytes: Any,
        mode: str = "_default",
        *,
        columns: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Unsupported stub satisfying SyncBigQueryClientProtocol."""
        _ = (parent_table, arrow_ipc_bytes, mode, columns)
        raise NotImplementedError

    def cursor(
        self,
        *,
        session_id: str | None = None,
        create_session: bool = False,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        job_timeout_ms: int | None = None,
        priority: str | None = None,
        labels: Mapping[str, str] | None = None,
        param_encoder: Any = None,
        lazy_begin: bool = False,
    ) -> "BigQueryToolCursor":
        """Create a synchronous cursor backed by this tool client double."""
        return BigQueryToolCursor(
            self,
            session_id=session_id,
            create_session=create_session,
            destination_table=destination_table,
            write_disposition=write_disposition,
            maximum_bytes_billed=maximum_bytes_billed,
            job_timeout_ms=job_timeout_ms,
            priority=priority,
            labels=dict(labels) if labels is not None else None,
            param_encoder=param_encoder,
            lazy_begin=lazy_begin,
        )

    def close(self) -> None:
        """Close the wire double."""
        return


class BigQueryToolCursor:
    """Synchronous PEP 249 cursor backed by `BigQueryToolClient`."""

    def __init__(
        self,
        client: BigQueryToolClient,
        *,
        session_id: str | None = None,
        create_session: bool = False,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        job_timeout_ms: int | None = None,
        priority: str | None = None,
        labels: dict[str, str] | None = None,
        param_encoder: Any = None,
        lazy_begin: bool = False,
    ) -> None:
        self._client = client
        self._session_id = session_id
        self._create_session = create_session
        self._destination_table = destination_table
        self._write_disposition = write_disposition
        self._maximum_bytes_billed = maximum_bytes_billed
        self._job_timeout_ms = job_timeout_ms
        self._priority = priority
        self._labels = labels
        self._param_encoder = param_encoder
        self._lazy_begin = lazy_begin
        self.arraysize: int = 1
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.lastrowid: int | None = None
        self.query_metadata: dict[str, Any] | None = None
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str, params: Any = ()) -> None:
        """Execute a statement through the backing tool client."""
        effective_sql = sql
        params_json: str | None = None
        if self._param_encoder is not None:
            effective_sql, params_json = self._param_encoder(sql, params)
        raw = self._client.query(
            effective_sql,
            params_json,
            session_id=self._session_id,
            create_session=self._create_session,
            destination_table=self._destination_table,
            write_disposition=self._write_disposition,
            maximum_bytes_billed=self._maximum_bytes_billed,
            job_timeout_ms=self._job_timeout_ms,
            priority=self._priority,
            labels=self._labels,
        )
        self.query_metadata = dict(raw)
        columns = raw.get("columns")
        if columns:
            self.description = tuple((str(col), None, None, None, None, None, None) for col in columns)
            self._rows = [tuple(row) for row in raw.get("rows", [])]
            self.rowcount = len(self._rows)
        else:
            self.description = None
            self._rows = []
            affected = raw.get("num_dml_affected_rows")
            self.rowcount = int(affected) if affected is not None else 0

    def executemany(self, sql: str, seq_of_params: Sequence[Any]) -> None:
        """Execute a batch of statements through the backing tool client."""
        total = 0
        for params in seq_of_params:
            self.execute(sql, params)
            total += max(self.rowcount, 0)
        self.description = None
        self._rows = []
        self.rowcount = total

    def fetchone(self) -> tuple[Any, ...] | None:
        """Return and remove the next buffered row, or ``None`` when empty."""
        if not self._rows:
            return None
        return self._rows.pop(0)

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return and remove up to ``size`` buffered rows."""
        count = self.arraysize if size is None else size
        if count <= 0:
            return []
        rows = self._rows[:count]
        del self._rows[:count]
        return rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return and drain all buffered rows."""
        rows = list(self._rows)
        self._rows.clear()
        return rows

    def close(self) -> None:
        """Close the cursor."""
        self._rows.clear()


class AsyncBigQueryToolCursor:
    """Asynchronous PEP 249 cursor backed by `BigQueryToolCursor`."""

    def __init__(self, inner: BigQueryToolCursor) -> None:
        self._inner = inner
        self.arraysize: int = 1

    @property
    def description(self) -> tuple[tuple[Any, ...], ...] | None:
        return self._inner.description

    @property
    def rowcount(self) -> int:
        return self._inner.rowcount

    @property
    def lastrowid(self) -> int | None:
        """Return the inner cursor's last row identifier."""
        return self._inner.lastrowid

    @property
    def query_metadata(self) -> dict[str, Any] | None:
        return self._inner.query_metadata

    async def execute(self, sql: str, params: Any = ()) -> None:
        self._inner.execute(sql, params)

    async def executemany(self, sql: str, seq_of_params: Sequence[Any]) -> None:
        self._inner.executemany(sql, seq_of_params)

    async def fetchone(self) -> tuple[Any, ...] | None:
        """Return and remove the next buffered row from the inner cursor."""
        return self._inner.fetchone()

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Return and remove up to ``size`` buffered rows from the inner cursor."""
        return self._inner.fetchmany(self.arraysize if size is None else size)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return self._inner.fetchall()

    async def close(self) -> None:
        self._inner.close()


class AsyncBigQueryToolClient:
    """Async BigQuery wire port sharing the same request contract."""

    def __init__(self, client: BigQueryToolClient) -> None:
        self.client = client

    async def dry_run(self, sql: str, params_json: str | None = None) -> dict[str, Any]:
        """Return async dry-run wire statistics."""
        return self.client.dry_run(sql, params_json)

    async def query(
        self,
        sql: str,
        params_json: str | None = None,
        session_id: str | None = None,
        create_session: bool = False,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        job_timeout_ms: int | None = None,
        priority: str | None = None,
        labels: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Return async query wire data."""
        return self.client.query(
            sql,
            params_json,
            session_id,
            create_session,
            destination_table,
            write_disposition,
            maximum_bytes_billed,
            job_timeout_ms,
            priority,
            labels,
        )

    async def read_table_arrow(
        self,
        project_id: str,
        dataset_id: str,
        table_id: str,
        selected_fields: Sequence[str] | None = None,
        row_restriction: str | None = None,
        max_streams: int = 4,
        compression: str = "LZ4_FRAME",
        snapshot_time_unix_micros: int | None = None,
    ) -> RustArrowCursor:
        """Unsupported stub satisfying AsyncBigQueryClientProtocol."""
        return self.client.read_table_arrow(
            project_id,
            dataset_id,
            table_id,
            selected_fields,
            row_restriction,
            max_streams,
            compression,
            snapshot_time_unix_micros,
        )

    async def submit_query_job_and_wait(
        self,
        sql: str,
        params_json: str | None = None,
        session_id: str | None = None,
        create_session: bool = False,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        job_timeout_ms: int | None = None,
        priority: str | None = None,
        labels: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Return async destination table reference from the wrapped tool double."""
        return self.client.submit_query_job_and_wait(
            sql,
            params_json,
            session_id,
            create_session,
            destination_table,
            write_disposition,
            maximum_bytes_billed,
            job_timeout_ms,
            priority,
            labels,
        )

    async def cancel_job(
        self,
        job_id: str,
        *,
        project_id: str | None = None,
        location: str | None = None,
    ) -> dict[str, Any]:
        """Return async job cancellation confirmation from the wrapped tool double."""
        return self.client.cancel_job(job_id, project_id=project_id, location=location)

    async def append_arrow(
        self,
        parent_table: str,
        arrow_ipc_bytes: Any,
        mode: str = "_default",
        *,
        columns: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Unsupported stub satisfying AsyncBigQueryClientProtocol."""
        return self.client.append_arrow(parent_table, arrow_ipc_bytes, mode, columns=columns)

    def cursor(
        self,
        *,
        session_id: str | None = None,
        create_session: bool = False,
        destination_table: str | None = None,
        write_disposition: str | None = None,
        maximum_bytes_billed: int | None = None,
        job_timeout_ms: int | None = None,
        priority: str | None = None,
        labels: Mapping[str, str] | None = None,
        param_encoder: Any = None,
        lazy_begin: bool = False,
    ) -> AsyncBigQueryToolCursor:
        """Create an asynchronous cursor backed by the sync tool client double."""
        return AsyncBigQueryToolCursor(
            self.client.cursor(
                session_id=session_id,
                create_session=create_session,
                destination_table=destination_table,
                write_disposition=write_disposition,
                maximum_bytes_billed=maximum_bytes_billed,
                job_timeout_ms=job_timeout_ms,
                priority=priority,
                labels=labels,
                param_encoder=param_encoder,
                lazy_begin=lazy_begin,
            )
        )

    def close(self) -> None:
        """Close the async wire double."""
        self.client.close()
