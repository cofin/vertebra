"""Shared test doubles for cloud storage, GCP OAuth2, metadata server, IAM, and GCS endpoints."""

import base64
import functools
import ipaddress
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "FailingNativeStore",
    "FailingUpload",
    "MockIamHandler",
    "MockTokenServer",
    "RecordingNativeStore",
    "RecordingUpload",
    "b64url_encode",
    "cached_self_signed_tls_pem",
    "generate_rsa_key_pair_pem",
    "generate_self_signed_tls_pem",
    "make_mock_jwt",
    "token_server",
)


def b64url_encode(raw: bytes) -> str:
    """Encode raw bytes using unpadded URL-safe Base64."""
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def make_mock_jwt(audience: str, exp: int, token_id: int = 1) -> str:
    """Build a deterministic unsigned RS256-shaped mock JWT for ID token tests."""
    header = b64url_encode(encode_json_bytes({"alg": "RS256", "typ": "JWT"}))
    payload = b64url_encode(
        encode_json_bytes({"aud": audience, "exp": exp, "iat": exp - 3600, "jti": f"id-{token_id}"})
    )
    signature = b64url_encode(f"mock-sig-{token_id}".encode())
    return f"{header}.{payload}.{signature}"


class MockTokenServer:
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
                            jwt_raw = make_mock_jwt(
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
                        raw = encode_json_bytes(payload)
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
                        raw = encode_json_bytes({"access_token": parent.oidc_subject_token})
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
                    resp = encode_json_bytes(
                        {
                            "name": "k",
                            "bucket": "b",
                            "size": str(len(body)),
                            "etag": "etag-put-1",
                            "generation": "1",
                            "updated": "2026-11-08T00:00:00Z",
                        }
                    )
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
                            err_raw = encode_json_bytes({"error": "invalid_grant"})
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
                        raw = encode_json_bytes(sts_payload)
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
                            err_raw = encode_json_bytes({"error": "access_denied"})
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
                                    claims = decode_json(base64.urlsafe_b64decode(padded.encode("ascii")))
                                    target_aud = claims.get("target_audience")
                                    if isinstance(target_aud, str):
                                        if parent.id_token_status != 200:
                                            err_raw = encode_json_bytes({"error": "id_token_denied"})
                                            self.send_response(parent.id_token_status)
                                            self.send_header("Content-Type", "application/json")
                                            self.send_header("Content-Length", str(len(err_raw)))
                                            self.end_headers()
                                            self.wfile.write(err_raw)
                                            return
                                        payload = {
                                            "id_token": make_mock_jwt(
                                                target_aud,
                                                int(time.time()) + parent.id_token_exp_offset_s,
                                                idx,
                                            )
                                        }
                        elif not parent.omit_id_token:
                            client_ids = parent.last_token_form.get("client_id", [parent.id_token_client_id])
                            payload["id_token"] = make_mock_jwt(
                                client_ids[0],
                                int(time.time()) + parent.id_token_exp_offset_s,
                                idx,
                            )
                        raw = encode_json_bytes(payload)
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
                            err_raw = encode_json_bytes({"error": {"code": parent.id_token_status}})
                            self.send_response(parent.id_token_status)
                            self.send_header("Content-Type", "application/json")
                            self.send_header("Content-Length", str(len(err_raw)))
                            self.end_headers()
                            self.wfile.write(err_raw)
                            return
                        req_payload = decode_json(body)
                        audience = req_payload["audience"]
                        payload = {
                            "token": make_mock_jwt(audience, int(time.time()) + parent.id_token_exp_offset_s, idx)
                        }
                        raw = encode_json_bytes(payload)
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
                        raw = encode_json_bytes(payload)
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
                        resp = encode_json_bytes(
                            {
                                "name": "k",
                                "bucket": "b",
                                "size": str(len(body)),
                                "etag": "etag-post-1",
                                "generation": "1",
                                "updated": "2026-11-08T00:00:00Z",
                            }
                        )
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
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        self._thread.start()

    def close(self) -> None:
        """Shut down the loopback HTTP server and wait up to 2 seconds for its worker thread."""
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)


@pytest.fixture
def token_server() -> Iterator[MockTokenServer]:
    """Start a loopback MockTokenServer and close it after the test completes."""
    server = MockTokenServer()
    try:
        yield server
    finally:
        server.close()


class RecordingUpload:
    """Delegate multipart upload operations to a native upload while recording parts, payloads, and events."""

    def __init__(
        self,
        native: Any,
        parts: list[int],
        payloads: list[Any],
        *,
        events: list[tuple[str, int]] | None = None,
        asynchronous: bool = False,
    ) -> None:
        self.native = native
        self.parts = parts
        self.payloads = payloads
        self.events = events
        self.asynchronous = asynchronous

    def write_part(self, chunk: Any) -> Any:
        """Record the part length and payload object before forwarding to the native upload."""
        nbytes = memoryview(chunk).nbytes
        self.parts.append(nbytes)
        self.payloads.append(chunk)
        if self.events is not None:
            self.events.append(("start", nbytes))
            result = self.native.write_part(chunk)
            if self.asynchronous:

                async def complete() -> None:
                    await result
                    assert self.events is not None
                    self.events.append(("part", nbytes))

                return complete()
            self.events.append(("part", nbytes))
            return result
        return self.native.write_part(chunk)

    def complete(self) -> Any:
        """Record completion if event tracking is enabled and forward to the native upload."""
        if self.events is not None:
            self.events.append(("complete", 0))
        return self.native.complete()

    def abort(self) -> Any:
        """Record abort if event tracking is enabled and forward to the native upload."""
        if self.events is not None:
            self.events.append(("abort", 0))
        return self.native.abort()


class RecordingNativeStore:
    """Wrap a native object store to record put payloads, multipart part sizes, and upload lifecycle events."""

    def __init__(
        self,
        native: Any,
        asynchronous: bool,
        *,
        events: list[tuple[str, int]] | None = None,
    ) -> None:
        self.native = native
        self.asynchronous = asynchronous
        self.events = events
        self.payloads: list[Any] = []
        self.parts: list[int] = []
        self.uploads = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self.native, name)

    def to_sync(self) -> "RecordingNativeStore":
        """Track buffers across both native handles sharing the same memory store."""
        sync = RecordingNativeStore(self.native.to_sync(), False, events=self.events)
        sync.payloads = self.payloads
        sync.parts = self.parts
        return sync

    def put(self, key: str, data: Any, **kwargs: Any) -> Any:
        """Record the raw caller buffer passed to put and delegate to the native store."""
        self.payloads.append(data)
        return self.native.put(key, data, **kwargs)

    def create_multipart(self, *args: Any, **kwargs: Any) -> Any:
        """Wrap the native multipart upload handle in RecordingUpload."""
        upload = self.native.create_multipart(*args, **kwargs)
        self.uploads += 1
        if self.events is not None:
            self.events.append(("create", 0))
        if self.asynchronous:

            async def resolve() -> RecordingUpload:
                return RecordingUpload(
                    await upload,
                    self.parts,
                    self.payloads,
                    events=self.events,
                    asynchronous=True,
                )

            return resolve()
        return RecordingUpload(
            upload,
            self.parts,
            self.payloads,
            events=self.events,
            asynchronous=False,
        )


class FailingUpload:
    """Multipart upload double whose part writes raise a configured exception and record every call."""

    def __init__(self, error: BaseException, asynchronous: bool) -> None:
        self.error = error
        self.asynchronous = asynchronous
        self.calls: list[str] = []

    def write_part(self, chunk: Any) -> Any:
        """Record the write_part call and raise the configured error synchronously or asynchronously."""
        _ = chunk
        self.calls.append("write_part")
        if self.asynchronous:
            return self._raise_async()
        raise self.error

    def complete(self) -> Any:
        """Record complete and resolve to None."""
        self.calls.append("complete")
        return self.resolve(None)

    def abort(self) -> Any:
        """Record abort and resolve to None."""
        self.calls.append("abort")
        return self.resolve(None)

    def resolve(self, value: Any) -> Any:
        """Return value directly in sync mode or wrapped in a coroutine in async mode."""
        if not self.asynchronous:
            return value

        async def resolved() -> Any:
            return value

        return resolved()

    async def _raise_async(self) -> None:
        raise self.error


class FailingNativeStore:
    """Native store double that hands out a single FailingUpload handle."""

    def __init__(self, upload: FailingUpload) -> None:
        self.upload = upload

    def create_multipart(self, *args: Any, **kwargs: Any) -> Any:
        """Return the configured failing upload synchronously or asynchronously."""
        _ = (args, kwargs)
        return self.upload.resolve(self.upload)


class MockIamHandler(BaseHTTPRequestHandler):
    """Configurable HTTP handler serving loopback OAuth2 token and GCP IAM endpoints."""

    access_token: str = "iam-oauth-tok"
    impersonated_token: str = "mock-impersonated-sa-token"
    impersonated_expire_time: str = "2030-01-01T00:00:00Z"
    signed_blob: str = "ZGVhZGJlZWZjYWZl"
    key_id: str = "k1"
    seen_paths: list[str] | None = None
    seen_headers: list[dict[str, str]] | None = None
    seen_quota_projects: list[str] | None = None

    @classmethod
    def configure(
        cls,
        *,
        access_token: str = "iam-oauth-tok",
        impersonated_token: str = "mock-impersonated-sa-token",
        impersonated_expire_time: str = "2030-01-01T00:00:00Z",
        signed_blob: str = "ZGVhZGJlZWZjYWZl",
        key_id: str = "k1",
        seen_paths: list[str] | None = None,
        seen_headers: list[dict[str, str]] | None = None,
        seen_quota_projects: list[str] | None = None,
    ) -> type["MockIamHandler"]:
        """Create an isolated handler subclass bound to per-test tokens and recorders."""
        token = access_token
        imp_token = impersonated_token
        imp_expire = impersonated_expire_time
        blob = signed_blob
        kid = key_id
        paths = seen_paths
        headers = seen_headers
        quota_projects = seen_quota_projects

        class _ConfiguredMockIamHandler(MockIamHandler):
            access_token = token
            impersonated_token = imp_token
            impersonated_expire_time = imp_expire
            signed_blob = blob
            key_id = kid
            seen_paths = paths
            seen_headers = headers
            seen_quota_projects = quota_projects

        return _ConfiguredMockIamHandler

    def log_message(self, format: str, *args: object) -> None:
        """Suppress stdlib HTTP request access logging during test runs."""
        _ = (format, args)

    def do_POST(self) -> None:
        """Handle loopback /token, :generateAccessToken, and :signBlob POST requests."""
        length = int(self.headers.get("Content-Length", "0"))
        _ = self.rfile.read(length) if length > 0 else b""
        if self.seen_paths is not None:
            self.seen_paths.append(self.path)
        if self.seen_headers is not None:
            self.seen_headers.append({k.lower(): v for k, v in self.headers.items()})

        if self.path == "/token":
            body = encode_json_bytes(
                {
                    "access_token": self.access_token,
                    "expires_in": 3600,
                    "token_type": "Bearer",
                }
            )
        elif self.path.endswith(":generateAccessToken"):
            body = encode_json_bytes(
                {
                    "accessToken": self.impersonated_token,
                    "expireTime": self.impersonated_expire_time,
                }
            )
        elif ":signBlob" in self.path:
            if self.seen_quota_projects is not None:
                self.seen_quota_projects.append(self.headers.get("x-goog-user-project", ""))
            body = encode_json_bytes({"keyId": self.key_id, "signedBlob": self.signed_blob})
        else:
            self.send_response(404)
            self.end_headers()
            return

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@functools.lru_cache(maxsize=1)
def generate_rsa_key_pair_pem() -> tuple[str, str]:
    """Generate and cache a 2048-bit RSA PKCS#8 private key and SubjectPublicKeyInfo public key PEM pair."""
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("ascii")
    public_pem = (
        private_key.public_key()
        .public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        .decode("ascii")
    )
    return private_pem, public_pem


def generate_self_signed_tls_pem(
    common_name: str,
    *,
    subject_alt_names: tuple[str, ...] = (),
    is_ca: bool | None = None,
    days: int = 1,
) -> tuple[str, str]:
    """Generate a fresh self-signed X.509 certificate and RSA 2048-bit private key PEM pair.

    Args:
        common_name: Subject and issuer ``CN`` attribute.
        subject_alt_names: Optional SAN entries prefixed with ``DNS:`` or ``IP:``.
        is_ca: When set, adds a critical ``BasicConstraints`` extension with ``ca=is_ca``.
        days: Validity duration in days starting five minutes in the past.

    Returns:
        Tuple of ``(cert_pem, key_pem)`` UTF-8 strings.
    """
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
    now = datetime.now(UTC)
    builder = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=days))
    )
    if subject_alt_names:
        general_names: list[x509.GeneralName] = []
        for entry in subject_alt_names:
            if entry.startswith("DNS:"):
                general_names.append(x509.DNSName(entry[4:]))
            elif entry.startswith("IP:"):
                general_names.append(x509.IPAddress(ipaddress.ip_address(entry[3:])))
            else:
                msg = f"Unsupported SubjectAltName entry: {entry!r}"
                raise ValueError(msg)
        builder = builder.add_extension(x509.SubjectAlternativeName(general_names), critical=False)
    if is_ca is not None:
        builder = builder.add_extension(x509.BasicConstraints(ca=is_ca, path_length=None), critical=True)
    cert = builder.sign(private_key, hashes.SHA256())
    cert_pem = cert.public_bytes(serialization.Encoding.PEM).decode("ascii")
    key_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("ascii")
    return cert_pem, key_pem


@functools.lru_cache(maxsize=32)
def cached_self_signed_tls_pem(
    common_name: str,
    *,
    subject_alt_names: tuple[str, ...] = (),
    is_ca: bool | None = None,
    days: int = 1,
) -> tuple[str, str]:
    """Return a cached self-signed X.509 certificate and private key PEM pair keyed by parameters."""
    return generate_self_signed_tls_pem(
        common_name,
        subject_alt_names=subject_alt_names,
        is_ca=is_ca,
        days=days,
    )
