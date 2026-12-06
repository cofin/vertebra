"""Unit tests for the shared native GCP HTTP transport."""

from __future__ import annotations

import socket
import threading
from collections.abc import Generator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from vertebra._vertebra import (
    GoogleCloudAuthError,
    GoogleCloudError,
    gcp_http2_post_async,
    gcp_http2_post_sync,
    gcp_http2_request_async,
    gcp_http2_request_sync,
)


@contextmanager
def _ephemeral_http_server() -> Generator[tuple[str, list[tuple[str, str, dict[str, str], bytes]]]]:
    """Run an ephemeral local HTTP/1.1 server recording method, path, headers, and body."""
    recorded: list[tuple[str, str, dict[str, str], bytes]] = []

    class _Handler(BaseHTTPRequestHandler):
        def _handle(self) -> None:
            length_hdr = self.headers.get("Content-Length")
            req_body = self.rfile.read(int(length_hdr)) if length_hdr is not None else b""
            hdrs = {k.lower(): v for k, v in self.headers.items()}
            recorded.append((self.command, self.path, hdrs, req_body))
            payload = b'{"status":"ok"}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("X-Echo-Method", self.command)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:
            self._handle()

        def do_POST(self) -> None:
            self._handle()

        def do_PATCH(self) -> None:
            self._handle()

        def do_PUT(self) -> None:
            self._handle()

        def do_DELETE(self) -> None:
            self._handle()

        def log_message(self, format: str, *args: object) -> None:
            _ = (format, args)

    server = HTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield (f"http://127.0.0.1:{port}", recorded)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)


def _unused_loopback_url() -> str:
    """Reserve and immediately release an ephemeral TCP port to construct an unreachable URL."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}/v1/unreachable"


@pytest.mark.parametrize(
    ("method", "expected_method", "body"),
    [
        ("GET", "GET", None),
        ("get", "GET", None),
        ("DELETE", "DELETE", None),
        ("delete", "DELETE", None),
        ("POST", "POST", b'{"name":"demo"}'),
        ("patch", "PATCH", b'{"displayName":"Updated"}'),
        ("PUT", "PUT", b'{"state":"ACTIVE"}'),
    ],
)
def test_gcp_http2_request_sync_roundtrip(
    method: str,
    expected_method: str,
    body: bytes | None,
) -> None:
    """Verify gcp_http2_request_sync sends expected method, headers, and optional body."""
    with _ephemeral_http_server() as (base_url, recorded):
        status, resp_headers, resp_body = gcp_http2_request_sync(
            method,
            f"{base_url}/v1/resources",
            {"x-goog-user-project": "demo-project", "authorization": "Bearer test-token-placeholder"},
            body,
            5_000,
        )

    assert status == 200
    assert resp_headers["x-echo-method"] == expected_method
    assert resp_body == b'{"status":"ok"}'
    assert len(recorded) == 1
    req_method, req_path, req_headers, req_body = recorded[0]
    assert req_method == expected_method
    assert req_path == "/v1/resources"
    assert req_headers["x-goog-user-project"] == "demo-project"
    assert req_headers["authorization"] == "Bearer test-token-placeholder"
    if body is None:
        assert "content-length" not in req_headers
        assert req_body == b""
    else:
        assert req_body == body


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("method", "expected_method", "body"),
    [
        ("GET", "GET", None),
        ("DELETE", "DELETE", None),
        ("POST", "POST", b'{"name":"entry-1"}'),
        ("PATCH", "PATCH", b'{"aspects":{}}'),
        ("put", "PUT", b'{"mode":"replace"}'),
    ],
)
async def test_gcp_http2_request_async_roundtrip(
    method: str,
    expected_method: str,
    body: bytes | None,
) -> None:
    """Verify gcp_http2_request_async sends expected method, headers, and optional body."""
    with _ephemeral_http_server() as (base_url, recorded):
        status, resp_headers, resp_body = await gcp_http2_request_async(
            method,
            f"{base_url}/v1/resources/demo",
            {"x-test-trace": "trace-123"},
            body,
            5_000,
        )

    assert status == 200
    assert resp_headers["x-echo-method"] == expected_method
    assert resp_body == b'{"status":"ok"}'
    assert len(recorded) == 1
    req_method, _, req_headers, req_body = recorded[0]
    assert req_method == expected_method
    assert req_headers["x-test-trace"] == "trace-123"
    if body is None:
        assert "content-length" not in req_headers
        assert req_body == b""
    else:
        assert req_body == body


@pytest.mark.parametrize("bad_method", ["", "TRACE", "CONNECT", "HEAD", "OPTIONS"])
def test_gcp_http2_request_rejects_invalid_method(bad_method: str) -> None:
    """Verify unsupported HTTP methods raise ValueError before network execution."""
    with pytest.raises(ValueError, match="unsupported HTTP method"):
        gcp_http2_request_sync(bad_method, "http://127.0.0.1:9/unused", {})

    with pytest.raises(ValueError, match="unsupported HTTP method"):
        gcp_http2_request_async(bad_method, "http://127.0.0.1:9/unused", {})


@pytest.mark.parametrize("bad_timeout", [0, -1, -500])
def test_gcp_http2_request_rejects_non_positive_timeout(bad_timeout: int) -> None:
    """Verify non-positive timeout_ms raises ValueError before detaching the GIL."""
    with pytest.raises(ValueError, match="timeout_ms"):
        gcp_http2_request_sync("GET", "http://127.0.0.1:9/unused", {}, None, bad_timeout)

    with pytest.raises(ValueError, match="timeout_ms"):
        gcp_http2_request_async("GET", "http://127.0.0.1:9/unused", {}, None, bad_timeout)


def test_gcp_http2_request_sync_unreachable_raises_google_cloud_error() -> None:
    """Verify sync transport errors map to GoogleCloudError and not GoogleCloudAuthError."""
    url = _unused_loopback_url()
    with pytest.raises(GoogleCloudError) as exc_info:
        gcp_http2_request_sync("GET", url, {}, None, 2_000)
    assert not isinstance(exc_info.value, GoogleCloudAuthError)


@pytest.mark.anyio
async def test_gcp_http2_request_async_unreachable_raises_google_cloud_error() -> None:
    """Verify async transport errors map to GoogleCloudError and not GoogleCloudAuthError."""
    url = _unused_loopback_url()
    with pytest.raises(GoogleCloudError) as exc_info:
        await gcp_http2_request_async("DELETE", url, {}, None, 2_000)
    assert not isinstance(exc_info.value, GoogleCloudAuthError)


@pytest.mark.anyio
async def test_gcp_http2_post_bindings_remain_intact() -> None:
    """Verify existing gcp_http2_post_sync and gcp_http2_post_async remain functional."""
    with _ephemeral_http_server() as (base_url, recorded):
        sync_status, _, sync_body = gcp_http2_post_sync(
            f"{base_url}/v1/post-sync",
            {"content-type": "application/json"},
            b'{"sync":true}',
        )
        async_status, _, async_body = await gcp_http2_post_async(
            f"{base_url}/v1/post-async",
            {"content-type": "application/json"},
            b'{"async":true}',
        )

    assert sync_status == 200
    assert sync_body == b'{"status":"ok"}'
    assert async_status == 200
    assert async_body == b'{"status":"ok"}'
    assert [entry[0] for entry in recorded] == ["POST", "POST"]
    assert [entry[3] for entry in recorded] == [b'{"sync":true}', b'{"async":true}']
