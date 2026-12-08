"""Shared test doubles for GCP OAuth2, metadata server, IAM, and GCS endpoints."""

from __future__ import annotations

import base64
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _make_mock_jwt(audience: str, exp: int, token_id: int = 1) -> str:
    header = _b64url_encode(json.dumps({"alg": "RS256", "typ": "JWT"}).encode("utf-8"))
    payload = _b64url_encode(
        json.dumps({"aud": audience, "exp": exp, "iat": exp - 3600, "jti": f"id-{token_id}"}).encode("utf-8")
    )
    signature = _b64url_encode(f"mock-sig-{token_id}".encode())
    return f"{header}.{payload}.{signature}"


class _MockTokenServer:
    """Local HTTP server simulating OAuth2 token, Metadata Server, IAM, and GCS endpoints."""

    def __init__(self) -> None:
        self.oauth_calls = 0
        self.sts_calls = 0
        self.oidc_url_calls = 0
        self.metadata_calls = 0
        self.metadata_id_calls = 0
        self.iam_calls = 0
        self.gcs_calls = 0
        self.stored_objects: dict[str, bytes] = {}
        self.fail_next_sign_blob_401 = False
        self.last_headers: dict[str, str] = {}
        self.last_post_body: bytes = b""
        self.last_token_form: dict[str, list[str]] = {}
        self.last_sts_form: dict[str, list[str]] = {}
        self.last_metadata_path: str = ""
        self.last_iam_body: bytes = b""
        self.expires_in: int = 3600
        self.token_status: int = 200
        self.sts_status: int = 200
        self.metadata_status: int = 200
        self.id_token_status: int = 200
        self.id_token_exp_offset_s: int = 3600
        self.id_token_client_id: str = "user-client-id"
        self.oidc_subject_token: str = "test-token-placeholder-url"
        self.expected_oidc_header: tuple[str, str] | None = None
        self.omit_id_token: bool = False
        self.expire_time_iso: str = "2099-01-01T00:00:00Z"
        self._lock = threading.Lock()

        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_GET(self) -> None:
                with parent._lock:
                    parent.last_headers = {k.lower(): v for k, v in self.headers.items()}
                    if self.path.startswith("/computeMetadata/v1/instance/service-accounts/"):
                        parent.last_metadata_path = self.path
                        parsed_url = urlsplit(self.path)
                        if parsed_url.path.endswith("/identity"):
                            parent.metadata_id_calls += 1
                            idx = parent.metadata_id_calls
                            if parent.metadata_status != 200:
                                err_raw = b"metadata error"
                                self.send_response(parent.metadata_status)
                                self.send_header("Content-Type", "text/plain")
                                self.send_header("Content-Length", str(len(err_raw)))
                                self.end_headers()
                                self.wfile.write(err_raw)
                                return
                            query = parse_qs(parsed_url.query)
                            audience = query.get("audience", [""])[0]
                            jwt_raw = _make_mock_jwt(
                                audience, int(time.time()) + parent.id_token_exp_offset_s, idx
                            ).encode("utf-8")
                            self.send_response(200)
                            self.send_header("Content-Type", "text/plain")
                            self.send_header("Content-Length", str(len(jwt_raw)))
                            self.end_headers()
                            self.wfile.write(jwt_raw)
                            return

                        parent.metadata_calls += 1
                        idx = parent.metadata_calls
                        if parent.metadata_status != 200:
                            err_raw = b"metadata error"
                            self.send_response(parent.metadata_status)
                            self.send_header("Content-Type", "text/plain")
                            self.send_header("Content-Length", str(len(err_raw)))
                            self.end_headers()
                            self.wfile.write(err_raw)
                            return
                        payload = {
                            "access_token": f"mock-oauth-token-meta-{idx}",
                            "expires_in": parent.expires_in,
                            "token_type": "Bearer",
                        }
                        raw = json.dumps(payload).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(raw)))
                        self.end_headers()
                        self.wfile.write(raw)
                        return

                    if self.path.startswith("/oidc-token"):
                        parent.oidc_url_calls += 1
                        if parent.expected_oidc_header is not None:
                            h_name, h_val = parent.expected_oidc_header
                            if parent.last_headers.get(h_name.lower()) != h_val:
                                self.send_response(403)
                                self.end_headers()
                                return
                        raw = json.dumps({"access_token": parent.oidc_subject_token}).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(raw)))
                        self.end_headers()
                        self.wfile.write(raw)
                        return

                    if (
                        self.path.startswith("/storage/v1/b/")
                        or self.path.startswith("/download/storage/v1/b/")
                        or self.path.startswith("/b/")
                        or "model.bin" in self.path
                        or "model%2Ebin" in self.path
                    ):
                        parent.gcs_calls += 1
                        raw = parent.stored_objects.get("latest", b"gcs-object-payload")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/octet-stream")
                        self.send_header("Content-Length", str(len(raw)))
                        self.send_header("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
                        self.send_header("ETag", '"etag-1"')
                        self.send_header("x-goog-generation", "1")
                        self.end_headers()
                        self.wfile.write(raw)
                        return

                self.send_response(404)
                self.end_headers()

            def do_PUT(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else b""
                with parent._lock:
                    parent.last_headers = {k.lower(): v for k, v in self.headers.items()}
                    parent.gcs_calls += 1
                    parent.stored_objects["latest"] = body
                    resp = json.dumps(
                        {
                            "name": "k",
                            "bucket": "b",
                            "size": str(len(body)),
                            "etag": "etag-put-1",
                            "generation": "1",
                            "updated": "2026-11-08T00:00:00Z",
                        }
                    ).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(resp)))
                    self.send_header("ETag", '"etag-put-1"')
                    self.send_header("x-goog-generation", "1")
                    self.end_headers()
                    self.wfile.write(resp)

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else b""
                with parent._lock:
                    parent.last_headers = {k.lower(): v for k, v in self.headers.items()}
                    parent.last_post_body = body
                    if self.path == "/sts/token":
                        parent.sts_calls += 1
                        idx = parent.sts_calls
                        parent.last_sts_form = parse_qs(body.decode("utf-8"), keep_blank_values=True)
                        if parent.sts_status != 200:
                            err_raw = json.dumps({"error": "invalid_grant"}).encode("utf-8")
                            self.send_response(parent.sts_status)
                            self.send_header("Content-Type", "application/json")
                            self.send_header("Content-Length", str(len(err_raw)))
                            self.end_headers()
                            self.wfile.write(err_raw)
                            return
                        sts_payload = {
                            "access_token": f"mock-sts-token-{idx}",
                            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                            "token_type": "Bearer",
                            "expires_in": parent.expires_in,
                        }
                        raw = json.dumps(sts_payload).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(raw)))
                        self.end_headers()
                        self.wfile.write(raw)
                        return

                    if self.path == "/token":
                        parent.oauth_calls += 1
                        idx = parent.oauth_calls
                        parent.last_token_form = parse_qs(body.decode("utf-8"), keep_blank_values=True)
                        if parent.token_status != 200:
                            err_raw = json.dumps({"error": "access_denied"}).encode("utf-8")
                            self.send_response(parent.token_status)
                            self.send_header("Content-Type", "application/json")
                            self.send_header("Content-Length", str(len(err_raw)))
                            self.end_headers()
                            self.wfile.write(err_raw)
                            return
                        payload: dict[str, Any] = {
                            "access_token": f"mock-oauth-token-user-{idx}",
                            "expires_in": parent.expires_in,
                            "token_type": "Bearer",
                        }
                        grant_types = parent.last_token_form.get("grant_type", [])
                        if grant_types == ["urn:ietf:params:oauth:grant-type:jwt-bearer"]:
                            assertions = parent.last_token_form.get("assertion", [])
                            if assertions:
                                segs = assertions[0].split(".")
                                if len(segs) == 3:
                                    padded = segs[1] + "=" * ((4 - len(segs[1]) % 4) % 4)
                                    claims = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
                                    target_aud = claims.get("target_audience")
                                    if isinstance(target_aud, str):
                                        if parent.id_token_status != 200:
                                            err_raw = json.dumps({"error": "id_token_denied"}).encode("utf-8")
                                            self.send_response(parent.id_token_status)
                                            self.send_header("Content-Type", "application/json")
                                            self.send_header("Content-Length", str(len(err_raw)))
                                            self.end_headers()
                                            self.wfile.write(err_raw)
                                            return
                                        payload = {
                                            "id_token": _make_mock_jwt(
                                                target_aud,
                                                int(time.time()) + parent.id_token_exp_offset_s,
                                                idx,
                                            )
                                        }
                        elif not parent.omit_id_token:
                            client_ids = parent.last_token_form.get("client_id", [parent.id_token_client_id])
                            payload["id_token"] = _make_mock_jwt(
                                client_ids[0],
                                int(time.time()) + parent.id_token_exp_offset_s,
                                idx,
                            )
                        raw = json.dumps(payload).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(raw)))
                        self.end_headers()
                        self.wfile.write(raw)
                        return

                    if ":generateIdToken" in self.path:
                        parent.iam_calls += 1
                        idx = parent.iam_calls
                        parent.last_iam_body = body
                        if parent.id_token_status != 200:
                            err_raw = json.dumps({"error": {"code": parent.id_token_status}}).encode("utf-8")
                            self.send_response(parent.id_token_status)
                            self.send_header("Content-Type", "application/json")
                            self.send_header("Content-Length", str(len(err_raw)))
                            self.end_headers()
                            self.wfile.write(err_raw)
                            return
                        req_payload = json.loads(body.decode("utf-8"))
                        audience = req_payload["audience"]
                        payload = {
                            "token": _make_mock_jwt(audience, int(time.time()) + parent.id_token_exp_offset_s, idx)
                        }
                        raw = json.dumps(payload).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(raw)))
                        self.end_headers()
                        self.wfile.write(raw)
                        return

                    if ":generateAccessToken" in self.path:
                        parent.iam_calls += 1
                        idx = parent.iam_calls
                        payload = {
                            "accessToken": f"mock-oauth-token-impersonated-{idx}",
                            "expireTime": parent.expire_time_iso,
                        }
                        raw = json.dumps(payload).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(raw)))
                        self.end_headers()
                        self.wfile.write(raw)
                        return

                    if ":signBlob" in self.path:
                        parent.iam_calls += 1
                        if parent.fail_next_sign_blob_401:
                            parent.fail_next_sign_blob_401 = False
                            err_raw = b'{"error":{"code":401,"message":"UNAUTHENTICATED"}}'
                            self.send_response(401)
                            self.send_header("Content-Type", "application/json")
                            self.send_header("Content-Length", str(len(err_raw)))
                            self.end_headers()
                            self.wfile.write(err_raw)
                            return
                        raw = b'{"keyId":"k1","signedBlob":"ZGVhZGJlZWZjYWZl"}'
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(raw)))
                        self.end_headers()
                        self.wfile.write(raw)
                        return

                    if "/upload/storage/v1/b/" in self.path:
                        parent.gcs_calls += 1
                        parent.stored_objects["latest"] = body
                        resp = json.dumps(
                            {
                                "name": "k",
                                "bucket": "b",
                                "size": str(len(body)),
                                "etag": "etag-post-1",
                                "generation": "1",
                                "updated": "2026-11-08T00:00:00Z",
                            }
                        ).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(resp)))
                        self.send_header("ETag", '"etag-post-1"')
                        self.send_header("x-goog-generation", "1")
                        self.end_headers()
                        self.wfile.write(resp)
                        return

                self.send_response(404)
                self.end_headers()

        class _HighConcurrencyHTTPServer(ThreadingHTTPServer):
            request_queue_size = 256

        self._server = _HighConcurrencyHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._server.server_port
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)


@pytest.fixture
def token_server() -> Any:
    server = _MockTokenServer()
    try:
        yield server
    finally:
        server.close()
