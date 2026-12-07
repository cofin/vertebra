"""Local HTTP/1.1 BigQuery REST v2 server test double."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

__all__ = ("MockBigQueryRestServer",)


class MockBigQueryRestServer:
    """Local HTTP/1.1 BigQuery REST v2 server for end-to-end wire tests."""

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        self.inserted_rows: list[dict[str, Any]] = []
        self.session_counter: int = 0

        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                _ = (format, args)

            def do_GET(self) -> None:
                parent.requests.append({"method": "GET", "path": self.path, "body": {}})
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

                if self.path.endswith("/jobs"):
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
                    resp = parent._build_query_response(sql, body)
                    self._send_json(200, resp)
                    return

                if self.path.endswith("/queries"):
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
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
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
