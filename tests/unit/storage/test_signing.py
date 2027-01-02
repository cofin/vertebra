"""Unit tests for default UTC timestamp handling across storage URL signing functions."""

import base64
import calendar
import hashlib
import hmac as py_hmac
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import pytest

import vertebra._vertebra as core_mod
import vertebra.storage._native as native_storage_mod
from tests._support.storage import MockIamHandler, generate_rsa_key_pair_pem
from vertebra.storage import (
    AsyncObjectStore,
    AzureConfig,
    GCSConfig,
    MemoryConfig,
    OCIConfig,
    OciParResult,
    R2Config,
    S3Config,
    SigningConfig,
    SyncObjectStore,
)
from vertebra.storage.signing import derive_signing_from_config
from vertebra.typing import ImproperConfigurationError


def test_signing_functions_default_to_current_utc_timestamp() -> None:
    """Verify signing functions default to current UTC timestamp rather than a static epoch."""
    before_ts = int(time.time())
    hmac_url = native_storage_mod.sign_hmac_url(
        "https://cdn.example.com/assets/file.bin",
        "test-hmac-secret-key-32-bytes-ok",
        "GET",
        600,
    )
    hmac_params = parse_qs(urlparse(hmac_url).query)
    hmac_expires = int(hmac_params["X-Vtb-Expires"][0])
    assert hmac_expires >= before_ts + 600
    assert native_storage_mod.verify_hmac_url(
        hmac_url,
        "test-hmac-secret-key-32-bytes-ok",
        "GET",
        before_ts + 10,
    )

    s3_url = native_storage_mod.sign_s3_v4_url(
        "artifacts",
        "us-east-1",
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "GET",
        "models/weights.bin",
        900,
    )
    s3_params = parse_qs(urlparse(s3_url).query)
    amz_date = s3_params["X-Amz-Date"][0]
    s3_signed_ts = int(calendar.timegm(time.strptime(amz_date, "%Y%m%dT%H%M%SZ")))
    assert s3_signed_ts >= before_ts - 2

    azure_key = base64.b64encode(b"0123456789abcdef0123456789abcdef").decode("ascii")
    sas_url = native_storage_mod.sign_azure_sas_url(
        "devstoreaccount1",
        "datasets",
        azure_key,
        "GET",
        "table.parquet",
        1200,
    )
    sas_params = parse_qs(urlparse(sas_url).query)
    sas_expiry_ts = int(calendar.timegm(time.strptime(sas_params["se"][0], "%Y-%m-%dT%H:%M:%SZ")))
    assert sas_expiry_ts >= before_ts + 1198

    store = SyncObjectStore(
        "memory://",
        signing=SigningConfig(
            provider="hmac",
            hmac_secret="test-hmac-secret-key-32-bytes-ok",
            endpoint="https://cdn.example.com",
        ),
    )
    presigned = store.presign_get("assets/file.bin", expires_in_secs=600)
    presigned_params = parse_qs(urlparse(presigned).query)
    assert int(presigned_params["X-Vtb-Expires"][0]) >= before_ts + 600
    assert store.verify_presigned_url(presigned, method="GET")


async def test_gcs_from_gcs_ambient_service_account_adc_presigns_zero_rtt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SyncObjectStore.from_gcs and AsyncObjectStore.from_gcs auto-extract ambient service_account ADC keys."""
    pem_key, _ = generate_rsa_key_pair_pem()
    sa_file = tmp_path / "ambient_sa.json"
    sa_file.write_text(
        json.dumps(
            {
                "type": "service_account",
                "project_id": "test-gcp-proj",
                "private_key_id": "key-1",
                "private_key": pem_key,
                "client_email": "ambient-sa@test-gcp-proj.iam.gserviceaccount.com",
                "token_uri": "http://127.0.0.1:9/token",
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(sa_file))
    store = SyncObjectStore.from_gcs("test-bucket", iam_endpoint="http://127.0.0.1:9")
    assert store.supports_signing is True

    sync_url = store.presign_get("dir/file.parquet", expires_in_secs=600, timestamp=1_700_000_000)
    assert "X-Goog-Algorithm=GOOG4-RSA-SHA256" in sync_url
    assert "ambient-sa%40test-gcp-proj.iam.gserviceaccount.com" in sync_url

    async_store = AsyncObjectStore.from_gcs("test-bucket", iam_endpoint="http://127.0.0.1:9")
    async_url = await async_store.presign_get("dir/file.parquet", expires_in_secs=600, timestamp=1_700_000_000)
    assert async_url == sync_url


class _KeylessSignBlobServer:
    """Loopback OAuth2 and IAM signBlob server returning HTTP 401 on the second signBlob call."""

    def __init__(self) -> None:
        self.oauth_calls = 0
        self.sign_blob_calls = 0
        self.seen_auth_headers: list[str] = []
        lock = threading.Lock()
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                _ = (format, args)

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                _ = self.rfile.read(length) if length > 0 else b""
                with lock:
                    if self.path == "/token":
                        owner.oauth_calls += 1
                        body = json.dumps(
                            {
                                "access_token": f"test-access-token-{owner.oauth_calls}",
                                "expires_in": 3600,
                                "token_type": "Bearer",
                            }
                        ).encode("utf-8")
                        self._send(200, body)
                        return

                    if ":signBlob" in self.path:
                        owner.sign_blob_calls += 1
                        owner.seen_auth_headers.append(self.headers.get("Authorization", ""))
                        if owner.sign_blob_calls == 2:
                            self._send(401, b'{"error":{"code":401,"message":"UNAUTHENTICATED"}}')
                            return
                        sig_b64 = base64.b64encode(f"sig-{owner.sign_blob_calls}".encode()).decode("ascii")
                        self._send(200, json.dumps({"keyId": "k1", "signedBlob": sig_b64}).encode("utf-8"))
                        return

                self.send_response(404)
                self.end_headers()

            def _send(self, status: int, body: bytes) -> None:
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        self.base_url = f"http://127.0.0.1:{self._server.server_port}"

    def __enter__(self) -> "_KeylessSignBlobServer":
        self._thread.start()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)

    def write_authorized_user_adc(self, directory: Path) -> Path:
        """Write an authorized-user ADC file whose token URI targets this loopback server."""
        adc_file = directory / "adc.json"
        adc_file.write_text(
            json.dumps(
                {
                    "type": "authorized_user",
                    "client_id": "cid",
                    "client_secret": "csec",
                    "refresh_token": "rtok",
                    "token_uri": f"{self.base_url}/token",
                }
            ),
            encoding="utf-8",
        )
        return adc_file

    def assert_call_counts(self, oauth_calls: int, sign_blob_calls: int) -> None:
        """Assert the OAuth2 refresh and signBlob request counts observed so far."""
        assert self.oauth_calls == oauth_calls
        assert self.sign_blob_calls == sign_blob_calls


_KEYLESS_EXPECTED_AUTH_HEADERS = [
    "Bearer test-access-token-1",
    "Bearer test-access-token-1",
    "Bearer test-access-token-2",
    "Bearer test-access-token-2",
]


def test_gcs_keyless_presign_reuses_object_store_token_cache(tmp_path: Path) -> None:
    """Verify a keyless SyncObjectStore reuses its token cache and retries IAM signBlob once on HTTP 401."""
    with _KeylessSignBlobServer() as server:
        store = SyncObjectStore.from_gcs(
            "test-bucket",
            application_credentials=str(server.write_authorized_user_adc(tmp_path)),
            target_service_account="signer@proj.iam.gserviceaccount.com",
            iam_endpoint=server.base_url,
        )
        url1 = store.presign_get("dir/a.parquet", expires_in_secs=600, timestamp=1_700_000_000)
        assert "X-Goog-Signature=" in url1
        server.assert_call_counts(oauth_calls=1, sign_blob_calls=1)

        url2 = store.presign_get("dir/b.parquet", expires_in_secs=600, timestamp=1_700_000_000)
        assert "X-Goog-Signature=" in url2
        server.assert_call_counts(oauth_calls=2, sign_blob_calls=3)

        url3 = store.presign_get("dir/c.parquet", expires_in_secs=600, timestamp=1_700_000_000)
        assert "X-Goog-Signature=" in url3
        server.assert_call_counts(oauth_calls=2, sign_blob_calls=4)
        assert server.seen_auth_headers == _KEYLESS_EXPECTED_AUTH_HEADERS


async def test_gcs_keyless_presign_reuses_async_object_store_token_cache(tmp_path: Path) -> None:
    """Verify a keyless AsyncObjectStore reuses its token cache and retries IAM signBlob once on HTTP 401."""
    with _KeylessSignBlobServer() as server:
        store = AsyncObjectStore.from_gcs(
            "test-bucket",
            application_credentials=str(server.write_authorized_user_adc(tmp_path)),
            target_service_account="signer@proj.iam.gserviceaccount.com",
            iam_endpoint=server.base_url,
        )
        url1 = await store.presign_get("dir/a.parquet", expires_in_secs=600, timestamp=1_700_000_000)
        assert "X-Goog-Signature=" in url1
        server.assert_call_counts(oauth_calls=1, sign_blob_calls=1)

        url2 = await store.presign_get("dir/b.parquet", expires_in_secs=600, timestamp=1_700_000_000)
        assert "X-Goog-Signature=" in url2
        server.assert_call_counts(oauth_calls=2, sign_blob_calls=3)

        url3 = await store.presign_get("dir/c.parquet", expires_in_secs=600, timestamp=1_700_000_000)
        assert "X-Goog-Signature=" in url3
        server.assert_call_counts(oauth_calls=2, sign_blob_calls=4)
        assert server.seen_auth_headers == _KEYLESS_EXPECTED_AUTH_HEADERS


@pytest.mark.parametrize("bad_expiry", [0, 604_801])
def test_signing_rejects_out_of_bounds_expiry(bad_expiry: int) -> None:
    """Verify S3 V4, Azure SAS, and HMAC signers reject expiry below 1 second or above 7 days."""
    azure_key = base64.b64encode(b"0123456789abcdef0123456789abcdef").decode("ascii")
    with pytest.raises(ValueError, match="expires_in_secs"):
        native_storage_mod.sign_s3_v4_url(
            "assets",
            "auto",
            "r2-ak",
            "r2-sk",
            "GET",
            "img/logo.png",
            bad_expiry,
            1_794_009_600,
            "https://acct.r2.cloudflarestorage.com",
        )
    with pytest.raises(ValueError, match="expires_in_secs"):
        native_storage_mod.sign_azure_sas_url(
            "acct1",
            "container",
            azure_key,
            "PUT",
            "blob/file.csv",
            bad_expiry,
            1_794_009_600,
        )
    with pytest.raises(ValueError, match="expires_in_secs"):
        native_storage_mod.sign_hmac_url(
            "https://cdn.example.com/assets/file.bin",
            "test-hmac-secret-key-32-bytes-ok",
            "GET",
            bad_expiry,
            1_794_009_600,
        )


def test_signing_invalid_keys_and_rfc3986_paths() -> None:
    """Verify malformed keys raise ValueError and paths follow RFC 3986."""
    with pytest.raises(ValueError, match="base64"):
        native_storage_mod.sign_azure_sas_url(
            "acct1",
            "container",
            "%%%not-valid-base64%%%",
            "PUT",
            "blob/file.csv",
            3600,
            1_794_009_600,
        )

    r2_url = native_storage_mod.sign_s3_v4_url(
        "assets",
        "auto",
        "r2-ak",
        "r2-sk",
        "GET",
        "reports/2026 Q4/summary+final.parquet",
        3600,
        1_794_009_600,
        "https://acct.r2.cloudflarestorage.com",
    )
    assert r2_url.startswith("https://acct.r2.cloudflarestorage.com/assets/reports/2026%20Q4/summary%2Bfinal.parquet?")
    assert "X-Amz-Credential=r2-ak%2F20261107%2Fauto%2Fs3%2Faws4_request" in r2_url
    assert native_storage_mod.verify_s3_v4_url(
        "assets",
        "auto",
        "r2-ak",
        "r2-sk",
        "GET",
        r2_url,
        1_794_009_660,
        "https://acct.r2.cloudflarestorage.com",
    )


def test_native_oci_par_and_gcs_iam_assembly_exports() -> None:
    """Verify sign_oci_par_url, build_gcs_v4_canonical_request, and assemble_gcs_iam_v4_url on vertebra.storage._native."""
    par_url = native_storage_mod.sign_oci_par_url(
        "lakehouse",
        "mytenancy",
        "us-ashburn-1",
        "p/secret-par-token/",
        "reports/q4.parquet",
        600,
    )
    assert (
        par_url
        == "https://objectstorage.us-ashburn-1.oraclecloud.com/p/secret-par-token/n/mytenancy/b/lakehouse/o/reports%2Fq4.parquet"
    )

    with pytest.raises(ValueError, match="expires_in_secs"):
        native_storage_mod.sign_oci_par_url(
            "lakehouse",
            "mytenancy",
            "us-ashburn-1",
            "secret-par-token",
            "reports/q4.parquet",
            0,
        )

    with pytest.raises(ValueError, match="PAR token"):
        native_storage_mod.sign_oci_par_url(
            "lakehouse",
            "mytenancy",
            "us-ashburn-1",
            "   ",
            "reports/q4.parquet",
            600,
        )

    c_uri, c_qs, c_req, sts = native_storage_mod.build_gcs_v4_canonical_request(
        "ml-bucket",
        "signer@proj.iam.gserviceaccount.com",
        "GET",
        "reports/q4.parquet",
        600,
        1_794_009_600,
    )
    assert c_uri == "/ml-bucket/reports/q4.parquet"
    assert "X-Goog-Algorithm=GOOG4-RSA-SHA256" in c_qs
    assert "UNSIGNED-PAYLOAD" in c_req
    assert sts.startswith("GOOG4-RSA-SHA256\n20261107T000000Z\n")

    assembled = native_storage_mod.assemble_gcs_iam_v4_url(c_uri, c_qs, "DEADBEEFCAFE")
    assert assembled.startswith("https://storage.googleapis.com/ml-bucket/reports/q4.parquet?")
    assert assembled.endswith("&X-Goog-Signature=deadbeefcafe")

    with pytest.raises(ValueError, match="hex"):
        native_storage_mod.assemble_gcs_iam_v4_url(c_uri, c_qs, "not-valid-hex!!")


async def test_native_gcs_custom_endpoint_presign_and_capsule_validation(tmp_path: Path) -> None:
    """Verify custom GCS endpoint V4 signing, token_cache_capsule IAM quota project, and invalid capsule rejection."""
    with pytest.raises(ValueError, match="capsule"):
        native_storage_mod.SyncObjectStore("memory://test", None, "not-a-capsule")
    with pytest.raises(ValueError, match="capsule"):
        native_storage_mod.AsyncObjectStore("memory://test", None, "not-a-capsule")

    pem_key, _ = generate_rsa_key_pair_pem()
    sa_email = "emu-signer@test-gcp-proj.iam.gserviceaccount.com"
    ep = "http://127.0.0.1:4443/storage/v1"
    signed_sync = native_storage_mod.sign_gcs_v4_iam_url(
        "my-bkt",
        sa_email,
        "GET",
        "dir/file.txt",
        900,
        1_700_000_000,
        private_key_pem=pem_key,
        endpoint=ep,
    )
    assert signed_sync.startswith("http://127.0.0.1:4443/storage/v1/my-bkt/dir/file.txt?")

    c_uri, c_qs, c_req, _sts = native_storage_mod.build_gcs_v4_canonical_request(
        "my-bkt",
        sa_email,
        "GET",
        "dir/file.txt",
        900,
        1_700_000_000,
        endpoint=ep,
    )
    assert c_uri == "/storage/v1/my-bkt/dir/file.txt"
    assert "host:127.0.0.1:4443\n" in c_req
    assert c_qs in signed_sync

    signed_async = await native_storage_mod.sign_gcs_v4_iam_url_async(
        "my-bkt",
        sa_email,
        "GET",
        "dir/file.txt",
        900,
        1_700_000_000,
        private_key_pem=pem_key,
        endpoint=ep,
    )
    assert signed_async == signed_sync

    seen_quota_projects: list[str] = []
    quota_handler = MockIamHandler.configure(
        access_token="qp-tok-1",
        seen_quota_projects=seen_quota_projects,
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), quota_handler)
    iam_base = f"http://127.0.0.1:{server.server_port}"
    srv_thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.01},
        daemon=True,
    )
    srv_thread.start()
    try:
        adc_file = tmp_path / "qp_adc.json"
        adc_file.write_text(
            json.dumps(
                {
                    "type": "authorized_user",
                    "client_id": "cid",
                    "client_secret": "csec",
                    "refresh_token": "rtok",
                    "quota_project_id": "qp-sign-py",
                    "token_uri": f"{iam_base}/token",
                }
            ),
            encoding="utf-8",
        )
        cache = core_mod.SyncGcpTokenCache(
            options={"application_credentials": str(adc_file)},
            allow_ambient_adc=False,
        )
        iam_url = native_storage_mod.sign_gcs_v4_iam_url(
            "my-bkt",
            sa_email,
            "GET",
            "dir/file.txt",
            900,
            1_700_000_000,
            iam_endpoint=iam_base,
            endpoint=ep,
            token_cache_capsule=cache._capsule(),
        )
        assert iam_url.startswith("http://127.0.0.1:4443/storage/v1/my-bkt/dir/file.txt?")
        assert seen_quota_projects == ["qp-sign-py"]
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)


async def test_multicloud_store_sign_sync_and_async(tmp_path: Path) -> None:
    """Verify store.sign across GCS (RSA + IAM signBlob), S3, R2, Azure SAS, and OCI PAR for sync and async stores."""
    ts = 1_794_009_600
    pem_key, _ = generate_rsa_key_pair_pem()
    sa_json = json.dumps(
        {
            "type": "service_account",
            "project_id": "test-gcp-proj",
            "private_key_id": "key-1",
            "private_key": pem_key,
            "client_email": "rsa-signer@test-gcp-proj.iam.gserviceaccount.com",
            "token_uri": "http://127.0.0.1:9/token",
        }
    )

    gcs_rsa_cfg = GCSConfig(bucket="gcs-rsa-bucket", service_account_key=sa_json, iam_endpoint="http://127.0.0.1:9")
    gcs_rsa_sync = SyncObjectStore(gcs_rsa_cfg)
    gcs_rsa_async = AsyncObjectStore(gcs_rsa_cfg)

    s3_cfg = S3Config(
        bucket="s3-analytics",
        region="us-east-1",
        access_key_id="AKIAIOSFODNN7EXAMPLE",
        secret_access_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    )
    s3_sync = SyncObjectStore(s3_cfg)
    s3_async = AsyncObjectStore(s3_cfg)

    r2_cfg = R2Config(
        bucket="r2-assets",
        account_id="acct123456",
        access_key_id="r2-ak",
        secret_access_key="r2-sk",
    )
    r2_sync = SyncObjectStore(r2_cfg)
    r2_async = AsyncObjectStore(r2_cfg)

    az_key = base64.b64encode(b"0123456789abcdef0123456789abcdef").decode("ascii")
    az_cfg = AzureConfig(container="az-lake", account="devstoreaccount1", access_key=az_key)
    az_sync = SyncObjectStore(az_cfg)
    az_async = AsyncObjectStore(az_cfg)

    oci_cfg = OCIConfig(
        bucket="oci-warehouse",
        namespace="mytenancy",
        region="us-ashburn-1",
        par_token="par-tok-xyz",
    )
    oci_sync = SyncObjectStore(oci_cfg)
    oci_async = AsyncObjectStore(oci_cfg)

    oci_prefix_cfg = OCIConfig(
        bucket="oci-warehouse-2",
        namespace="ns2",
        region="us-phoenix-1",
        par_url_prefix="https://objectstorage.us-phoenix-1.oraclecloud.com/p/par-prefix-tok/n/ns2/b/oci-warehouse-2/o/",
    )
    oci_prefix_sync = SyncObjectStore(oci_prefix_cfg)

    server = ThreadingHTTPServer(("127.0.0.1", 0), MockIamHandler)
    iam_base = f"http://127.0.0.1:{server.server_port}"
    srv_thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.01},
        daemon=True,
    )
    srv_thread.start()

    try:
        adc_file = tmp_path / "iam_adc.json"
        adc_file.write_text(
            json.dumps(
                {
                    "type": "authorized_user",
                    "client_id": "cid",
                    "client_secret": "csec",
                    "refresh_token": "rtok",
                    "token_uri": f"{iam_base}/token",
                }
            ),
            encoding="utf-8",
        )
        gcs_iam_cfg = GCSConfig(
            bucket="gcs-iam-bucket",
            application_credentials=str(adc_file),
            target_service_account="iam-signer@test-gcp-proj.iam.gserviceaccount.com",
            iam_endpoint=iam_base,
        )
        gcs_iam_sync = SyncObjectStore(gcs_iam_cfg)
        gcs_iam_async = AsyncObjectStore(gcs_iam_cfg)

        gcs_rsa_url = gcs_rsa_sync.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts)
        assert gcs_rsa_url.startswith("https://storage.googleapis.com/gcs-rsa-bucket/reports/q4.parquet?")
        assert "X-Goog-Algorithm=GOOG4-RSA-SHA256" in gcs_rsa_url
        assert "X-Goog-Expires=600" in gcs_rsa_url

        gcs_iam_url = gcs_iam_sync.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts)
        assert gcs_iam_url.startswith("https://storage.googleapis.com/gcs-iam-bucket/reports/q4.parquet?")
        assert "X-Goog-Signature=646561646265656663616665" in gcs_iam_url

        s3_url = s3_sync.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts)
        assert s3_url.startswith("https://s3.us-east-1.amazonaws.com/s3-analytics/reports/q4.parquet?")
        assert s3_sync.verify_presigned_url(s3_url, method="GET", timestamp=ts + 10)

        r2_url = r2_sync.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts)
        assert r2_url.startswith("https://acct123456.r2.cloudflarestorage.com/r2-assets/reports/q4.parquet?")
        assert r2_sync.verify_presigned_url(r2_url, method="GET", timestamp=ts + 10)

        az_url = az_sync.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts)
        assert az_url.startswith("https://devstoreaccount1.blob.core.windows.net/az-lake/reports/q4.parquet?")
        assert "sv=2020-12-06" in az_url
        assert "sp=r" in az_url
        assert "sig=" in az_url

        oci_url = oci_sync.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts)
        assert (
            oci_url
            == "https://objectstorage.us-ashburn-1.oraclecloud.com/p/par-tok-xyz/n/mytenancy/b/oci-warehouse/o/reports%2Fq4.parquet"
        )

        oci_prefix_url = oci_prefix_sync.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts)
        assert (
            oci_prefix_url
            == "https://objectstorage.us-phoenix-1.oraclecloud.com/p/par-prefix-tok/n/ns2/b/oci-warehouse-2/o/reports%2Fq4.parquet"
        )

        assert await gcs_rsa_async.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts) == gcs_rsa_url
        assert await gcs_iam_async.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts) == gcs_iam_url
        assert await s3_async.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts) == s3_url
        assert await r2_async.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts) == r2_url
        assert await az_async.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts) == az_url
        assert await oci_async.sign("reports/q4.parquet", expires_in=600, method="GET", timestamp=ts) == oci_url
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)


async def test_gcs_config_custom_endpoint_store_sign_preserves_no_proxy_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SyncObjectStore and AsyncObjectStore honor GCSConfig.endpoint in store.sign without mutating NO_PROXY."""
    monkeypatch.delenv("NO_PROXY", raising=False)
    monkeypatch.delenv("no_proxy", raising=False)
    pem_key, _ = generate_rsa_key_pair_pem()
    sa_json = json.dumps(
        {
            "type": "service_account",
            "project_id": "test-gcp-proj",
            "private_key_id": "key-1",
            "private_key": pem_key,
            "client_email": "emu-rsa@test-gcp-proj.iam.gserviceaccount.com",
            "token_uri": "http://127.0.0.1:9/token",
        }
    )
    cfg = GCSConfig(
        bucket="b",
        endpoint="http://127.0.0.1:4443",
        service_account_key=sa_json,
    )
    sync_store = SyncObjectStore(cfg)
    async_store = AsyncObjectStore(cfg)
    assert "NO_PROXY" not in os.environ
    assert "no_proxy" not in os.environ

    sync_signed = sync_store.sign("a/b.txt", expires_in=600, timestamp=1_700_000_000)
    assert sync_signed.startswith("http://127.0.0.1:4443/b/a/b.txt?")
    assert "X-Goog-Algorithm=GOOG4-RSA-SHA256" in sync_signed

    async_signed = await async_store.sign("a/b.txt", expires_in=600, timestamp=1_700_000_000)
    assert async_signed == sync_signed
    assert "NO_PROXY" not in os.environ
    assert "no_proxy" not in os.environ


@pytest.mark.parametrize(
    ("endpoint", "expected_prefix"),
    [
        (None, "https://my-bkt.s3.us-east-1.amazonaws.com/a~b/rate%25limit.txt?"),
        ("https://s3.example.com", "https://my-bkt.s3.example.com/a~b/rate%25limit.txt?"),
    ],
)
def test_s3_sigv4_virtual_hosted_style_py_bindings(endpoint: str | None, expected_prefix: str) -> None:
    """Verify sign_s3_v4_url and verify_s3_v4_url support virtual_hosted_style URLs and host verification."""
    signed = native_storage_mod.sign_s3_v4_url(
        "my-bkt",
        "us-east-1",
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "GET",
        "a~b/rate%limit.txt",
        900,
        1_700_000_000,
        endpoint,
        virtual_hosted_style=True,
    )
    assert signed.startswith(expected_prefix)
    assert native_storage_mod.verify_s3_v4_url(
        "my-bkt",
        "us-east-1",
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "GET",
        signed,
        1_700_000_060,
        endpoint,
        virtual_hosted_style=True,
    )
    assert not native_storage_mod.verify_s3_v4_url(
        "my-bkt",
        "us-east-1",
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "GET",
        signed,
        1_700_000_060,
        endpoint,
        virtual_hosted_style=False,
    )


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_s3_config_virtual_hosted_style_forwards_option_and_presigns_bucket_host(asynchronous: bool) -> None:
    """S3Config(virtual_hosted_style=True) forwards the builder option and presigns `{bucket}.s3.{region}` URLs."""
    cfg = S3Config(
        bucket="vh-analytics",
        region="us-west-2",
        access_key_id="AKIAIOSFODNN7EXAMPLE",
        secret_access_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        virtual_hosted_style=True,
    )
    ts = 1_794_009_600
    if asynchronous:
        async_store = AsyncObjectStore(cfg)
        options = async_store.options
        signed = await async_store.sign("reports/q4.parquet", expires_in=600, timestamp=ts)
        verifier: SyncObjectStore | AsyncObjectStore = async_store
    else:
        sync_store = SyncObjectStore(cfg)
        options = sync_store.options
        signed = sync_store.sign("reports/q4.parquet", expires_in=600, timestamp=ts)
        verifier = sync_store
    assert options["virtual_hosted_style"] == "true"
    assert signed.startswith("https://vh-analytics.s3.us-west-2.amazonaws.com/reports/q4.parquet?")
    assert "X-Amz-Algorithm=AWS4-HMAC-SHA256" in signed
    assert verifier.verify_presigned_url(signed, method="GET", timestamp=ts + 10)
    assert not verifier.verify_presigned_url(signed, method="PUT", timestamp=ts + 10)

    path_style = SyncObjectStore(
        S3Config(
            bucket="vh-analytics",
            region="us-west-2",
            access_key_id="AKIAIOSFODNN7EXAMPLE",
            secret_access_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        )
    )
    assert "virtual_hosted_style" not in path_style.options
    assert not path_style.verify_presigned_url(signed, method="GET", timestamp=ts + 10)


def test_signing_config_virtual_hosted_style_drives_explicit_s3_presigning() -> None:
    """An explicit SigningConfig(virtual_hosted_style=True) presigns bucket-subdomain URLs on custom endpoints."""
    store = SyncObjectStore(
        "s3://media-bucket",
        signing=SigningConfig(
            provider="s3",
            bucket="media-bucket",
            region="us-east-1",
            access_key_id="AKIAIOSFODNN7EXAMPLE",
            secret_access_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            endpoint="https://s3.example.com",
            virtual_hosted_style=True,
        ),
    )
    assert store.options["virtual_hosted_style"] == "true"
    signed = store.presign_get("videos/clip.mp4", expires_in_secs=900, timestamp=1_700_000_000)
    assert signed.startswith("https://media-bucket.s3.example.com/videos/clip.mp4?")
    assert store.verify_presigned_url(signed, method="GET", timestamp=1_700_000_060)


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_r2_config_custom_domain_forwards_option_and_presigns_on_s3_api_host(asynchronous: bool) -> None:
    """R2Config(custom_domain=...) forwards the domain while SigV4 presigning stays on the R2 S3 API host.

    Cloudflare R2 rejects SigV4 presigned requests on custom domains, so presigned URLs keep the
    `<account_id>.r2.cloudflarestorage.com` origin that R2 can authenticate.
    """
    cfg = R2Config(
        bucket="r2-assets",
        account_id="acct123456",
        access_key_id="r2-ak",
        secret_access_key="r2-sk",
        custom_domain="assets.example.com",
    )
    ts = 1_794_009_600
    if asynchronous:
        async_store = AsyncObjectStore(cfg)
        options = async_store.options
        signed = await async_store.sign("reports/q4.parquet", expires_in=600, timestamp=ts)
        verifier: SyncObjectStore | AsyncObjectStore = async_store
    else:
        sync_store = SyncObjectStore(cfg)
        options = sync_store.options
        signed = sync_store.sign("reports/q4.parquet", expires_in=600, timestamp=ts)
        verifier = sync_store
    assert options["custom_domain"] == "assets.example.com"
    assert options["endpoint"] == "https://acct123456.r2.cloudflarestorage.com"
    assert signed.startswith("https://acct123456.r2.cloudflarestorage.com/r2-assets/reports/q4.parquet?")
    assert "assets.example.com" not in signed
    assert verifier.verify_presigned_url(signed, method="GET", timestamp=ts + 10)


@pytest.mark.parametrize("provider_kind", ["hmac", "s3", "r2", "gcs-rsa", "gcs-hmac", "azure", "oci"])
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_verify_presigned_url_multicloud_matrix(provider_kind: str, asynchronous: bool) -> None:
    """Verify SyncObjectStore and AsyncObjectStore presigned URL verification across all providers."""
    ts = 1_700_000_000
    object_key = "reports/q4.parquet"
    az_key = base64.b64encode(b"0123456789abcdef0123456789abcdef").decode("ascii")

    if provider_kind == "hmac":
        signing = SigningConfig(
            provider="hmac",
            hmac_secret="test-token-placeholder-hmac-32b",
            endpoint="https://cdn.example.com",
        )
        store_url = "memory://"
    elif provider_kind == "s3":
        signing = SigningConfig(
            provider="s3",
            bucket="s3-analytics",
            region="us-east-1",
            access_key_id="test-token-placeholder",
            secret_access_key="test-token-placeholder-secret",
        )
        store_url = "memory://"
    elif provider_kind == "r2":
        signing = SigningConfig(
            provider="s3",
            bucket="r2-assets",
            region="auto",
            access_key_id="test-token-placeholder",
            secret_access_key="test-token-placeholder-secret",
            endpoint="https://acct123456.r2.cloudflarestorage.com",
        )
        store_url = "memory://"
    elif provider_kind == "gcs-rsa":
        pem_key, pub_pem = generate_rsa_key_pair_pem()
        signing = SigningConfig(
            provider="gcs",
            bucket="gcs-rsa-bucket",
            service_account_email="signer@test-gcp-proj.iam.gserviceaccount.com",
            private_key_pem=pem_key,
            verify_key_pem=pub_pem,
        )
        store_url = "memory://"
    elif provider_kind == "gcs-hmac":
        signing = SigningConfig(
            provider="gcs",
            bucket="gcs-hmac-bucket",
            access_key_id="GOOG1ETESTPLACEHOLDER",
            secret_access_key="test-token-placeholder-gcs-secret",
        )
        store_url = "memory://"
    elif provider_kind == "azure":
        signing = SigningConfig(
            provider="azure",
            account="devstoreaccount1",
            container="az-lake",
            azure_access_key=az_key,
        )
        store_url = "memory://"
    else:
        signing = SigningConfig(
            provider="oci",
            bucket="oci-warehouse",
            namespace="mytenancy",
            region="us-ashburn-1",
            par_token="test-token-placeholder",
        )
        store_url = "memory://"

    store: SyncObjectStore | AsyncObjectStore = (
        AsyncObjectStore(store_url, signing=signing) if asynchronous else SyncObjectStore(store_url, signing=signing)
    )

    if provider_kind == "gcs-hmac":
        canonical_uri, canonical_qs, _, sts = native_storage_mod.build_gcs_v4_canonical_request(
            "gcs-hmac-bucket",
            "GOOG1ETESTPLACEHOLDER",
            "GET",
            object_key,
            600,
            ts,
            None,
        )
        assert sts.startswith("GOOG4-RSA-SHA256")
        assert "X-Goog-Credential=" in canonical_qs
        assert canonical_uri == "/gcs-hmac-bucket/reports/q4.parquet"

        datestamp = time.strftime("%Y%m%d", time.gmtime(ts))
        k_date = py_hmac.new(b"GOOG4test-token-placeholder-gcs-secret", datestamp.encode(), hashlib.sha256).digest()
        k_region = py_hmac.new(k_date, b"auto", hashlib.sha256).digest()
        k_service = py_hmac.new(k_region, b"storage", hashlib.sha256).digest()
        k_signing = py_hmac.new(k_service, b"goog4_request", hashlib.sha256).digest()
        hmac_qs = canonical_qs.replace("GOOG4-RSA-SHA256", "GOOG4-HMAC-SHA256")
        hmac_canon_req = f"GET\n{canonical_uri}\n{hmac_qs}\nhost:storage.googleapis.com\n\nhost\nUNSIGNED-PAYLOAD"
        hmac_sts = (
            f"GOOG4-HMAC-SHA256\n{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime(ts))}"
            f"\n{datestamp}/auto/storage/goog4_request\n"
            f"{hashlib.sha256(hmac_canon_req.encode()).hexdigest()}"
        )
        sig_hex = py_hmac.new(k_signing, hmac_sts.encode(), hashlib.sha256).hexdigest()
        signed_url = f"https://storage.googleapis.com{canonical_uri}?{hmac_qs}&X-Goog-Signature={sig_hex}"
    elif asynchronous:
        assert isinstance(store, AsyncObjectStore)
        signed_url = await store.presign_get(object_key, expires_in_secs=600, timestamp=ts)
    else:
        assert isinstance(store, SyncObjectStore)
        signed_url = store.presign_get(object_key, expires_in_secs=600, timestamp=ts)

    assert store.verify_presigned_url(signed_url, method="GET", timestamp=ts + 10) is True

    if provider_kind == "oci":
        assert store.verify_presigned_url(signed_url, method="GET", timestamp=ts + 10, object_path=object_key) is True
        assert store.verify_presigned_url(signed_url, method="GET", timestamp=ts + 10, object_path="other.bin") is False
        assert store.verify_presigned_url(signed_url, method="GET", timestamp=ts + 700, expires_at=ts + 600) is False
        assert store.verify_presigned_url(signed_url.replace("test-token-placeholder", "tampered-tok")) is False
    else:
        assert store.verify_presigned_url(signed_url, method="PUT", timestamp=ts + 10) is False
        assert store.verify_presigned_url(signed_url, method="GET", timestamp=ts + 700) is False
        assert store.verify_presigned_url(signed_url[:-4] + "0000", method="GET", timestamp=ts + 10) is False


def test_verify_presigned_url_gcs_missing_key_raises_value_error() -> None:
    """Verify GCS presigned URL verification fails loudly with ValueError when verification keys are missing."""
    store = SyncObjectStore(
        "memory://",
        signing=SigningConfig(
            provider="gcs",
            bucket="ml-artifacts",
            service_account_email="signer@project.iam.gserviceaccount.com",
            access_token="test-token-placeholder",
        ),
    )
    with pytest.raises(ValueError, match="verify_key_pem"):
        store.verify_presigned_url(
            "https://storage.googleapis.com/ml-artifacts/test.bin?X-Goog-Algorithm=GOOG4-RSA-SHA256"
        )


@pytest.mark.parametrize(
    "fn_name",
    [
        "sign_hmac_url",
        "verify_hmac_url",
        "sign_s3_v4_url",
        "verify_s3_v4_url",
        "sign_gcs_v4_iam_url",
        "sign_gcs_v4_iam_url_async",
        "sign_oci_cavage_headers",
        "sign_azure_sas_url",
        "sign_azure_user_delegation_sas_url",
        "sign_azure_user_delegation_sas_url_async",
        "verify_gcs_v4_url",
        "verify_azure_sas_url",
        "verify_azure_user_delegation_sas_url",
        "verify_oci_par_url",
        "create_oci_par",
        "create_oci_par_async",
        "chunk_r2_uniform_parts",
        "sign_aws_sigv4_headers",
    ],
)
def test_storage_exports_unprefixed_functions_without_py_aliases(fn_name: str) -> None:
    """Verify vertebra.storage._native exports unprefixed signing/chunking functions with no py_* aliases."""
    assert callable(getattr(native_storage_mod, fn_name))
    assert not hasattr(native_storage_mod, f"py_{fn_name}")


@pytest.mark.parametrize(
    "kms_key_name",
    [
        "projects/test-proj/locations/us-central1/keyRings/ring-1/cryptoKeys/key-1",
        "projects/test-proj/locations/global/keyRings/ring-2/cryptoKeys/key-2/cryptoKeyVersions/3",
    ],
)
async def test_gcs_presigned_put_signs_and_verifies_cmek_header(kms_key_name: str) -> None:
    """Verify SyncObjectStore and AsyncObjectStore with GCSConfig.kms_key_name sign and verify CMEK PUT URLs."""
    ts = 1_794_009_600
    pem_key, _ = generate_rsa_key_pair_pem()
    sa_email = "cmek-signer@test-gcp-proj.iam.gserviceaccount.com"
    sa_json = json.dumps(
        {
            "type": "service_account",
            "project_id": "test-gcp-proj",
            "private_key_id": "key-1",
            "private_key": pem_key,
            "client_email": sa_email,
            "token_uri": "http://127.0.0.1:9/token",
        }
    )

    cfg = GCSConfig(
        bucket="cmek-artifacts",
        service_account_key=sa_json,
        iam_endpoint="http://127.0.0.1:9",
        kms_key_name=kms_key_name,
    )
    sync_store = SyncObjectStore(cfg)
    async_store = AsyncObjectStore(cfg)

    put_url_sync = sync_store.presign_put("uploads/model.bin", expires_in_secs=600, timestamp=ts)
    put_url_async = await async_store.presign_put("uploads/model.bin", expires_in_secs=600, timestamp=ts)
    assert put_url_async == put_url_sync
    assert "X-Goog-SignedHeaders=host%3Bx-goog-encryption-kms-key-name" in put_url_sync
    assert parse_qs(urlparse(put_url_sync).query)["X-Goog-SignedHeaders"] == ["host;x-goog-encryption-kms-key-name"]

    get_url_sync = sync_store.presign_get("uploads/model.bin", expires_in_secs=600, timestamp=ts)
    assert parse_qs(urlparse(get_url_sync).query)["X-Goog-SignedHeaders"] == ["host"]

    assert sync_store.verify_presigned_url(put_url_sync, method="PUT", timestamp=ts + 10) is True
    assert async_store.verify_presigned_url(put_url_async, method="PUT", timestamp=ts + 10) is True
    assert sync_store.verify_presigned_url(get_url_sync, method="GET", timestamp=ts + 10) is True
    assert sync_store.verify_presigned_url(put_url_sync, method="GET", timestamp=ts + 10) is False

    store_without_kms = SyncObjectStore(
        GCSConfig(
            bucket="cmek-artifacts",
            service_account_key=sa_json,
            iam_endpoint="http://127.0.0.1:9",
        )
    )
    assert store_without_kms.verify_presigned_url(put_url_sync, method="PUT", timestamp=ts + 10) is False
    assert store_without_kms.verify_presigned_url(get_url_sync, method="GET", timestamp=ts + 10) is True

    store_other_kms = SyncObjectStore(
        GCSConfig(
            bucket="cmek-artifacts",
            service_account_key=sa_json,
            iam_endpoint="http://127.0.0.1:9",
            kms_key_name="projects/test-proj/locations/us-central1/keyRings/ring-1/cryptoKeys/other-key",
        )
    )
    assert store_other_kms.verify_presigned_url(put_url_sync, method="PUT", timestamp=ts + 10) is False

    tampered_headers_url = put_url_sync.replace(
        "X-Goog-SignedHeaders=host%3Bx-goog-encryption-kms-key-name",
        "X-Goog-SignedHeaders=host",
    )
    assert sync_store.verify_presigned_url(tampered_headers_url, method="PUT", timestamp=ts + 10) is False

    _, c_qs, c_req, _ = native_storage_mod.build_gcs_v4_canonical_request(
        "cmek-artifacts",
        sa_email,
        "PUT",
        "uploads/model.bin",
        600,
        ts,
        kms_key_name=kms_key_name,
    )
    assert "X-Goog-SignedHeaders=host%3Bx-goog-encryption-kms-key-name" in c_qs
    assert f"x-goog-encryption-kms-key-name:{kms_key_name}\n\nhost;x-goog-encryption-kms-key-name\n" in c_req

    native_sync = native_storage_mod.sign_gcs_v4_iam_url(
        "cmek-artifacts",
        sa_email,
        "PUT",
        "uploads/model.bin",
        600,
        ts,
        private_key_pem=pem_key,
        kms_key_name=kms_key_name,
    )
    native_async = await native_storage_mod.sign_gcs_v4_iam_url_async(
        "cmek-artifacts",
        sa_email,
        "PUT",
        "uploads/model.bin",
        600,
        ts,
        private_key_pem=pem_key,
        kms_key_name=kms_key_name,
    )
    assert native_sync == put_url_sync
    assert native_async == put_url_sync
    assert (
        native_storage_mod.verify_gcs_v4_url(
            "cmek-artifacts",
            sa_email,
            "PUT",
            native_sync,
            timestamp=ts + 10,
            verify_key_pem=pem_key,
            kms_key_name=kms_key_name,
        )
        is True
    )


@pytest.mark.parametrize(
    "bad_kms_key",
    [
        "",
        "not-a-kms-key",
        "projects/p/locations/l/keyRings/r/cryptoKeys/k?foo=bar",
        "projects/p/locations/l/keyRings/r/cryptoKeys/k#frag",
        "projects/p/locations/l/keyRings/r/cryptoKeys/k with-space",
    ],
)
def test_gcs_cmek_rejects_malformed_kms_key_name(bad_kms_key: str) -> None:
    """Verify malformed kms_key_name values fail eagerly with ValueError across native signing helpers."""
    with pytest.raises(ValueError, match="kms_key_name"):
        native_storage_mod.build_gcs_v4_canonical_request(
            "cmek-artifacts",
            "cmek-signer@test-gcp-proj.iam.gserviceaccount.com",
            "PUT",
            "uploads/model.bin",
            600,
            1_794_009_600,
            kms_key_name=bad_kms_key,
        )

    with pytest.raises(ValueError, match="kms_key_name"):
        native_storage_mod.verify_gcs_v4_url(
            "cmek-artifacts",
            "cmek-signer@test-gcp-proj.iam.gserviceaccount.com",
            "PUT",
            "https://storage.googleapis.com/cmek-artifacts/uploads/model.bin",
            timestamp=1_794_009_610,
            verify_key_pem="unused",
            kms_key_name=bad_kms_key,
        )


async def test_signer_concurrent_gcs_token_cache_init_and_sync_async_separation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify concurrent presign() builds one SyncGcpTokenCache and keeps sync/async caches isolated."""
    store = SyncObjectStore.from_gcs(
        "keyless-bucket",
        service_account_email="signer@proj.iam.gserviceaccount.com",
        allow_http=True,
        endpoint="http://127.0.0.1:9",
        skip_signature=True,
    )
    assert store._signer is not None

    sync_creations: list[object] = []
    async_creations: list[object] = []
    count_lock = threading.Lock()

    class _FakeCache:
        def __init__(self, kind: str) -> None:
            self.kind = kind

        def _capsule(self) -> str:
            return f"capsule:{self.kind}"

    init_entered = threading.Event()
    init_release = threading.Event()

    def fake_sync_token_cache(self: GCSConfig, *, allow_ambient_adc: bool = True) -> Any:
        _ = (self, allow_ambient_adc)
        init_entered.set()
        assert init_release.wait(timeout=10.0)
        cache = _FakeCache("sync")
        with count_lock:
            sync_creations.append(cache)
        return cache

    def fake_async_token_cache(self: GCSConfig, *, allow_ambient_adc: bool = True) -> Any:
        _ = (self, allow_ambient_adc)
        cache = _FakeCache("async")
        with count_lock:
            async_creations.append(cache)
        return cache

    def fake_sign_sync(*args: Any, **kwargs: Any) -> str:
        _ = (args, kwargs)
        return "https://storage.googleapis.com/keyless-bucket/obj?sync=1"

    async def fake_sign_async(*args: Any, **kwargs: Any) -> str:
        _ = (args, kwargs)
        return "https://storage.googleapis.com/keyless-bucket/obj?async=1"

    monkeypatch.setattr(GCSConfig, "sync_token_cache", fake_sync_token_cache)
    monkeypatch.setattr(GCSConfig, "async_token_cache", fake_async_token_cache)
    monkeypatch.setattr(native_storage_mod, "sign_gcs_v4_iam_url", fake_sign_sync)
    monkeypatch.setattr(native_storage_mod, "sign_gcs_v4_iam_url_async", fake_sign_async)

    workers = 8
    barrier = threading.Barrier(workers + 1)

    def worker(_idx: int) -> str:
        barrier.wait(timeout=10.0)
        return store.presign_get("obj", timestamp=1_700_000_000)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(worker, idx) for idx in range(workers)]
        try:
            barrier.wait(timeout=10.0)
            assert init_entered.wait(timeout=10.0)
        finally:
            init_release.set()
        urls = [fut.result(timeout=10.0) for fut in futures]

    assert all(url.endswith("sync=1") for url in urls)
    assert len(sync_creations) == 1

    async_url = await store._presign_async("obj", method="GET", expires_in_secs=3600, timestamp=1_700_000_000)
    assert async_url.endswith("async=1")
    assert len(async_creations) == 1

    assert store.presign_get("obj", timestamp=1_700_000_000).endswith("sync=1")
    assert await store._presign_async("obj", method="GET", expires_in_secs=3600, timestamp=1_700_000_000) == async_url
    assert len(sync_creations) == 1
    assert len(async_creations) == 1


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_s3_sts_session_token_derivation_backfill_and_presign(asynchronous: bool) -> None:
    """Verify S3Config(session_token=...) propagates through derivation, backfill, presign, and verify."""
    token = "IQoJb3JpZ2luX2VjE+abc/def=="
    ts = 1_700_000_000
    cfg = S3Config(
        bucket="sts-bucket",
        region="us-east-1",
        access_key_id="ASIAIOSFODNN7EXAMPLE",
        secret_access_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        session_token=token,
    )
    derived = derive_signing_from_config(cfg)
    assert derived is not None
    assert derived.session_token == token

    if asynchronous:
        async_store = AsyncObjectStore(cfg)
        assert async_store.options["session_token"] == token
        signed = await async_store.presign_get("models/v1.parquet", expires_in_secs=900, timestamp=ts)
        verifier: SyncObjectStore | AsyncObjectStore = async_store
    else:
        sync_store = SyncObjectStore(cfg)
        assert sync_store.options["session_token"] == token
        signed = sync_store.presign_get("models/v1.parquet", expires_in_secs=900, timestamp=ts)
        verifier = sync_store

    assert "X-Amz-Security-Token=IQoJb3JpZ2luX2VjE%2Babc%2Fdef%3D%3D" in signed
    assert signed.index("X-Amz-Expires=") < signed.index("X-Amz-Security-Token=") < signed.index("X-Amz-SignedHeaders=")
    assert verifier.verify_presigned_url(signed, method="GET", timestamp=ts + 30) is True
    assert verifier.verify_presigned_url(signed, method="PUT", timestamp=ts + 30) is False

    stripped = signed.replace("&X-Amz-Security-Token=IQoJb3JpZ2luX2VjE%2Babc%2Fdef%3D%3D", "")
    assert verifier.verify_presigned_url(stripped, method="GET", timestamp=ts + 30) is False
    assert (
        verifier.verify_presigned_url(
            f"{signed}&X-Amz-Security-Token=dup",
            method="GET",
            timestamp=ts + 30,
        )
        is False
    )

    mismatched_store = SyncObjectStore(
        S3Config(
            bucket="sts-bucket",
            region="us-east-1",
            access_key_id="ASIAIOSFODNN7EXAMPLE",
            secret_access_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            session_token="wrong-token",
        )
    )
    assert mismatched_store.verify_presigned_url(signed, method="GET", timestamp=ts + 30) is False

    backfilled = SyncObjectStore(
        "s3://sts-bucket",
        signing=SigningConfig(
            provider="s3",
            bucket="sts-bucket",
            region="us-east-1",
            access_key_id="ASIAIOSFODNN7EXAMPLE",
            secret_access_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            session_token=token,
        ),
    )
    assert backfilled.options["session_token"] == token


def test_azure_config_token_endpoint_validation_and_signing_derivation() -> None:
    """Verify AzureConfig validates token_endpoint policy and derives Entra or Shared Key SigningConfig."""
    entra_cfg = AzureConfig(
        container="datasets",
        account="lakeacct",
        tenant_id="tenant-1",
        client_id="client-1",
        client_secret="secret-1",
        endpoint="http://127.0.0.1:4577",
        token_endpoint="http://127.0.0.1:4577/oauth2/v2.0/token",
    )
    url, opts = entra_cfg.to_url_and_options()
    assert url == "az://datasets"
    assert opts["azure_token_endpoint"] == "http://127.0.0.1:4577/oauth2/v2.0/token"

    derived_entra = derive_signing_from_config(entra_cfg)
    assert derived_entra is not None
    assert derived_entra.provider == "azure"
    assert derived_entra.azure_access_key == ""
    assert derived_entra.tenant_id == "tenant-1"
    assert derived_entra.client_id == "client-1"
    assert derived_entra.client_secret == "secret-1"
    assert derived_entra.azure_token_endpoint == "http://127.0.0.1:4577/oauth2/v2.0/token"

    az_key = base64.b64encode(b"0123456789abcdef0123456789abcdef").decode("ascii")
    both_cfg = AzureConfig(
        container="datasets",
        account="lakeacct",
        access_key=az_key,
        tenant_id="tenant-1",
        client_id="client-1",
        client_secret="secret-1",
    )
    derived_shared = derive_signing_from_config(both_cfg)
    assert derived_shared is not None
    assert derived_shared.azure_access_key == az_key
    assert derived_shared.tenant_id is None

    with pytest.raises(ImproperConfigurationError, match="strict"):
        AzureConfig(
            container="datasets",
            account="lakeacct",
            tenant_id="tenant-1",
            client_id="client-1",
            client_secret="secret-1",
            token_endpoint="http://127.0.0.1:4577/token",
            tls_profile="strict",
        )

    with pytest.raises(ImproperConfigurationError, match="non-loopback"):
        AzureConfig(
            container="datasets",
            account="lakeacct",
            tenant_id="tenant-1",
            client_id="client-1",
            client_secret="secret-1",
            token_endpoint="http://remote.example.com/token",
        )

    with pytest.raises(ImproperConfigurationError, match="non-loopback"):
        AzureConfig(
            container="datasets",
            account="lakeacct",
            endpoint="http://remote.example.com",
        )

    for blank_ep in ("", "   "):
        with pytest.raises(ImproperConfigurationError, match="token_endpoint"):
            AzureConfig(
                container="datasets",
                account="lakeacct",
                tenant_id="tenant-1",
                client_id="client-1",
                client_secret="secret-1",
                token_endpoint=blank_ep,
            )

    with pytest.raises(ImproperConfigurationError, match="token_endpoint"):
        SyncObjectStore(
            "az://datasets",
            signing=SigningConfig(
                provider="azure",
                account="lakeacct",
                container="datasets",
                tenant_id="tenant-1",
                client_id="client-1",
                client_secret="secret-1",
                endpoint="http://127.0.0.1:4577",
                azure_token_endpoint="http://remote.example.com/token",
            ),
        )


def test_storage_config_and_signing_repr_redacts_secrets() -> None:
    """Verify repr() on SigningConfig, provider configs, and OciParResult redacts all secret fields."""
    s3_cfg = S3Config(
        bucket="bkt",
        access_key_id="AKIA123",
        secret_access_key="s3-super-secret",
        session_token="sts-super-secret",
    )
    s3_repr = repr(s3_cfg)
    assert "s3-super-secret" not in s3_repr
    assert "sts-super-secret" not in s3_repr
    assert "secret_access_key='<redacted>'" in s3_repr
    assert "session_token='<redacted>'" in s3_repr

    az_cfg = AzureConfig(
        container="datasets",
        account="lakeacct",
        access_key="az-shared-key-secret",
        sas_token="sv=2022-11-02&sig=az-sas-secret",
        tenant_id="tenant-1",
        client_id="client-1",
        client_secret="entra-client-secret",
    )
    az_repr = repr(az_cfg)
    for secret in ("az-shared-key-secret", "az-sas-secret", "entra-client-secret"):
        assert secret not in az_repr
    assert "access_key='<redacted>'" in az_repr
    assert "sas_token='<redacted>'" in az_repr
    assert "client_secret='<redacted>'" in az_repr

    oci_cfg = OCIConfig(
        bucket="bkt",
        namespace="ns",
        private_key_pem="-----BEGIN PRIVATE KEY-----\noci-secret-pem",
        par_token="oci-par-tok-secret",
        par_url_prefix="https://objectstorage.us-ashburn-1.oraclecloud.com/p/oci-prefix-secret/n/ns/b/bkt/o/",
    )
    oci_repr = repr(oci_cfg)
    for secret in ("oci-secret-pem", "oci-par-tok-secret", "oci-prefix-secret"):
        assert secret not in oci_repr
    assert "private_key_pem='<redacted>'" in oci_repr
    assert "par_token='<redacted>'" in oci_repr
    assert "par_url_prefix='<redacted>'" in oci_repr

    signing_cfg = SigningConfig(
        provider="azure",
        secret_access_key="sig-s3-secret",
        session_token="sig-sts-secret",
        hmac_secret="sig-hmac-secret",
        private_key_pem="sig-pem-secret",
        access_token="sig-access-token-secret",
        azure_access_key="sig-az-key-secret",
        client_secret="sig-entra-secret",
        par_token="sig-par-secret",
        par_url_prefix="https://example.com/p/sig-prefix-secret/n/ns/b/b/o/",
    )
    sig_repr = repr(signing_cfg)
    for secret in (
        "sig-s3-secret",
        "sig-sts-secret",
        "sig-hmac-secret",
        "sig-pem-secret",
        "sig-access-token-secret",
        "sig-az-key-secret",
        "sig-entra-secret",
        "sig-par-secret",
        "sig-prefix-secret",
    ):
        assert secret not in sig_repr
    assert sig_repr.count("'<redacted>'") == 9

    par_res = OciParResult(
        url="https://objectstorage.us-ashburn-1.oraclecloud.com/p/par-bearer-secret/n/ns/b/bkt/o/a.bin",
        id="par-1",
        name="n1",
        access_uri="/p/par-bearer-secret/n/ns/b/bkt/o/a.bin",
        object_name="a.bin",
        access_type="ObjectRead",
        time_expires="2026-01-01T00:00:00Z",
    )
    par_repr = repr(par_res)
    assert "par-bearer-secret" not in par_repr
    assert "url='<redacted>'" in par_repr
    assert "access_uri='<redacted>'" in par_repr


async def test_azure_user_delegation_sas_sync_async_and_verify() -> None:
    """Verify Azure Entra ID User Delegation SAS works across sync/async stores and fail-closed verification."""
    udk_value_b64 = base64.b64encode(b"azure-py-udk-secret-key-32-bytes").decode("ascii")
    ts = 1_700_000_000
    skt = "2023-11-14T22:13:20Z"
    ske = "2023-11-15T00:13:20Z"
    token_calls = 0
    udk_calls = 0
    lock = threading.Lock()

    class MockAzureHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            _ = (format, args)

        def do_POST(self) -> None:
            nonlocal token_calls, udk_calls
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length) if length > 0 else b""
            with lock:
                if self.path == "/oauth2/v2.0/token":
                    token_calls += 1
                    body = json.dumps(
                        {"token_type": "Bearer", "expires_in": 3600, "access_token": f"tok-{token_calls}"}
                    ).encode("utf-8")
                    self._send(200, "application/json", body)
                    return
                if self.path == "/?restype=service&comp=userdelegationkey":
                    udk_calls += 1
                    xml = (
                        '<?xml version="1.0" encoding="utf-8"?>'
                        "<UserDelegationKey>"
                        "<SignedOid>oid-py-1</SignedOid>"
                        "<SignedTid>tid-py-1</SignedTid>"
                        f"<SignedStart>{skt}</SignedStart>"
                        f"<SignedExpiry>{ske}</SignedExpiry>"
                        "<SignedService>b</SignedService>"
                        "<SignedVersion>2022-11-02</SignedVersion>"
                        f"<Value>{udk_value_b64}</Value>"
                        "</UserDelegationKey>"
                    ).encode()
                    self._send(200, "application/xml", xml)
                    return
            self.send_response(404)
            self.end_headers()

        def _send(self, status: int, content_type: str, body: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), MockAzureHandler)
    base_url = f"http://127.0.0.1:{server.server_port}"
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    try:
        sync_store = SyncObjectStore.from_azure(
            "datasets",
            "lakeacct",
            tenant_id="tenant-1",
            client_id="client-1",
            client_secret="secret-1",
            endpoint=base_url,
            token_endpoint=f"{base_url}/oauth2/v2.0/token",
        )
        get_url = sync_store.presign_get("reports/q4.parquet", expires_in_secs=900, timestamp=ts)
        get_params = parse_qs(urlparse(get_url).query)
        assert get_params["sv"] == ["2022-11-02"]
        assert get_params["sp"] == ["r"]
        assert get_params["skoid"] == ["oid-py-1"]
        assert get_params["sktid"] == ["tid-py-1"]
        assert get_params["sks"] == ["b"]
        assert get_params["skv"] == ["2022-11-02"]

        with pytest.raises(ValueError, match="delegation_key"):
            sync_store.verify_presigned_url(get_url, method="GET", timestamp=ts + 30)

        udk_tuple = ("oid-py-1", "tid-py-1", skt, ske, "b", "2022-11-02", udk_value_b64)
        assert (
            sync_store.verify_presigned_url(
                get_url,
                method="GET",
                timestamp=ts + 30,
                delegation_key=udk_tuple,
            )
            is True
        )
        assert (
            sync_store.verify_presigned_url(
                get_url,
                method="PUT",
                timestamp=ts + 30,
                delegation_key=udk_tuple,
            )
            is False
        )
        assert (
            native_storage_mod.verify_azure_user_delegation_sas_url(
                "lakeacct",
                "datasets",
                *udk_tuple,
                "GET",
                get_url,
                ts + 30,
                base_url,
            )
            is True
        )

        async_store = AsyncObjectStore.from_azure(
            "datasets",
            "lakeacct",
            tenant_id="tenant-1",
            client_id="client-1",
            client_secret="secret-1",
            endpoint=base_url,
            token_endpoint=f"{base_url}/oauth2/v2.0/token",
        )
        put_url = await async_store.presign_put("uploads/in.parquet", expires_in_secs=900, timestamp=ts)
        assert parse_qs(urlparse(put_url).query)["sp"] == ["cw"]
        assert (
            async_store.verify_presigned_url(
                put_url,
                method="PUT",
                timestamp=ts + 30,
                delegation_key=udk_tuple,
            )
            is True
        )
        assert token_calls == 2
        assert udk_calls == 2

        get_url_cached = sync_store.presign_get("reports/q4-cached.parquet", expires_in_secs=900, timestamp=ts + 10)
        put_url_cached = await async_store.presign_put(
            "uploads/in-cached.parquet", expires_in_secs=900, timestamp=ts + 10
        )
        assert sync_store.verify_presigned_url(
            get_url_cached, method="GET", timestamp=ts + 30, delegation_key=udk_tuple
        )
        assert async_store.verify_presigned_url(
            put_url_cached, method="PUT", timestamp=ts + 30, delegation_key=udk_tuple
        )
        assert token_calls == 2
        assert udk_calls == 2

        bearer_signing = SigningConfig(
            provider="azure",
            account="lakeacct",
            container="datasets",
            access_token="standalone-entra-bearer",
            endpoint=base_url,
        )
        standalone_sync = SyncObjectStore("memory://", signing=bearer_signing)
        standalone_async = AsyncObjectStore("memory://", signing=bearer_signing)
        sa_sync_url = standalone_sync.presign_get("standalone/a.parquet", expires_in_secs=900, timestamp=ts)
        sa_async_url = await standalone_async.presign_put("standalone/b.parquet", expires_in_secs=900, timestamp=ts)
        assert standalone_sync.verify_presigned_url(
            sa_sync_url, method="GET", timestamp=ts + 30, delegation_key=udk_tuple
        )
        assert standalone_async.verify_presigned_url(
            sa_async_url, method="PUT", timestamp=ts + 30, delegation_key=udk_tuple
        )
        assert token_calls == 2
        assert udk_calls == 4

        abfs_store = SyncObjectStore(
            "abfs://datasets@lakeacct.dfs.core.windows.net",
            options={
                "tenant_id": "tenant-1",
                "client_id": "client-1",
                "client_secret": "secret-1",
                "endpoint": base_url,
                "azure_token_endpoint": f"{base_url}/oauth2/v2.0/token",
            },
            signing=SigningConfig(
                provider="azure",
                account="lakeacct",
                container="datasets",
                tenant_id="tenant-1",
                client_id="client-1",
                client_secret="secret-1",
                endpoint=base_url,
                azure_token_endpoint=f"{base_url}/oauth2/v2.0/token",
            ),
        )
        assert abfs_store._signer is not None
        assert abfs_store._signer._can_use_store_azure_udk() is True
        adl_store = SyncObjectStore(
            "adl://lakeacct.azuredatalakestore.net/datasets",
            options={
                "tenant_id": "tenant-1",
                "client_id": "client-1",
                "client_secret": "secret-1",
                "endpoint": base_url,
                "azure_token_endpoint": f"{base_url}/oauth2/v2.0/token",
            },
            signing=SigningConfig(
                provider="azure",
                account="lakeacct",
                container="datasets",
                tenant_id="tenant-1",
                client_id="client-1",
                client_secret="secret-1",
                endpoint=base_url,
                azure_token_endpoint=f"{base_url}/oauth2/v2.0/token",
            ),
        )
        assert adl_store._signer is not None
        assert adl_store._signer._can_use_store_azure_udk() is True
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)


async def test_oci_dynamic_par_derivation_sync_async_and_static_precedence() -> None:
    """Verify dynamic OCI PAR creation, sync/async presigning, and static PAR precedence."""
    pem_key, _ = generate_rsa_key_pair_pem()
    ts = 1_700_000_000
    seen_requests: list[tuple[str, str, dict[str, Any]]] = []
    lock = threading.Lock()

    class MockOciParHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            _ = (format, args)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length) if length > 0 else b"{}"
            payload = json.loads(raw_body.decode("utf-8"))
            with lock:
                seen_requests.append((self.path, self.headers.get("Authorization", ""), payload))
            obj = payload["objectName"]
            resp = json.dumps(
                {
                    "id": "par-py-001",
                    "name": payload["name"],
                    "accessUri": f"/p/dyn-py-tok/n/myns/b/lakehouse/o/{obj}",
                    "objectName": obj,
                    "accessType": payload["accessType"],
                    "timeCreated": "2023-11-14T22:13:20Z",
                    "timeExpires": payload["timeExpires"],
                }
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

    server = ThreadingHTTPServer(("127.0.0.1", 0), MockOciParHandler)
    endpoint = f"http://127.0.0.1:{server.server_port}"
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    try:
        dyn_cfg = OCIConfig(
            bucket="lakehouse",
            namespace="myns",
            region="us-ashburn-1",
            tenancy_ocid="ocid1.tenancy.oc1..aaaa",
            user_ocid="ocid1.user.oc1..bbbb",
            fingerprint="12:34:56:78:90:ab:cd:ef",
            private_key_pem=pem_key,
            endpoint=endpoint,
        )
        derived_dyn = derive_signing_from_config(dyn_cfg)
        assert derived_dyn is not None
        assert derived_dyn.provider == "oci"
        assert derived_dyn.oci_dynamic_par is True

        sync_store = SyncObjectStore(dyn_cfg)
        get_url = sync_store.presign_get("reports/q4.parquet", expires_in_secs=900, timestamp=ts)
        assert get_url == f"{endpoint}/p/dyn-py-tok/n/myns/b/lakehouse/o/reports/q4.parquet"

        sync_par = sync_store.create_oci_par(
            "reports/q4.parquet",
            access_type="ObjectReadWrite",
            expires_in_secs=1200,
            timestamp=ts,
            name="custom-py-par",
        )
        assert isinstance(sync_par, OciParResult)
        assert sync_par.id == "par-py-001"
        assert sync_par.name == "custom-py-par"
        assert sync_par.access_type == "ObjectReadWrite"
        assert sync_par.time_created == "2023-11-14T22:13:20Z"
        assert sync_par.time_expires == "2023-11-14T22:33:20Z"

        async_store = AsyncObjectStore(dyn_cfg)
        put_url = await async_store.presign_put("uploads/new.parquet", expires_in_secs=600, timestamp=ts)
        assert put_url == f"{endpoint}/p/dyn-py-tok/n/myns/b/lakehouse/o/uploads/new.parquet"
        async_par = await async_store.create_oci_par(
            "uploads/new.parquet",
            access_type="ObjectWrite",
            expires_in_secs=600,
            timestamp=ts,
        )
        assert isinstance(async_par, OciParResult)
        assert async_par.access_type == "ObjectWrite"

        with pytest.raises(ValueError, match="unsupported HTTP method"):
            sync_store.sign("reports/q4.parquet", method="DELETE", timestamp=ts)

        both_cfg = OCIConfig(
            bucket="lakehouse",
            namespace="myns",
            region="us-ashburn-1",
            tenancy_ocid="ocid1.tenancy.oc1..aaaa",
            user_ocid="ocid1.user.oc1..bbbb",
            fingerprint="12:34:56:78:90:ab:cd:ef",
            private_key_pem=pem_key,
            par_token="static-tok-1",
            endpoint=endpoint,
        )
        both_store = SyncObjectStore(both_cfg)
        static_url = both_store.presign_get("reports/q4.parquet", expires_in_secs=600, timestamp=ts)
        assert static_url == f"{endpoint}/p/static-tok-1/n/myns/b/lakehouse/o/reports%2Fq4.parquet"
        dynamic_explicit = both_store.create_oci_par("reports/q4.parquet", expires_in_secs=600, timestamp=ts)
        assert dynamic_explicit.url == f"{endpoint}/p/dyn-py-tok/n/myns/b/lakehouse/o/reports/q4.parquet"

        assert len(seen_requests) == 5
        for path, auth_hdr, body in seen_requests:
            assert path == "/n/myns/b/lakehouse/p/"
            assert auth_hdr.startswith('Signature version="1",')
            assert "objectName" in body
            assert "accessType" in body
            assert "timeExpires" in body

        disabled_dyn_signing = SigningConfig(
            provider="oci",
            bucket="lakehouse",
            namespace="myns",
            region="us-ashburn-1",
            endpoint=endpoint,
            oci_dynamic_par=False,
        )
        disabled_sync = SyncObjectStore(dyn_cfg, signing=disabled_dyn_signing)
        disabled_async = AsyncObjectStore(dyn_cfg, signing=disabled_dyn_signing)
        with pytest.raises(ValueError, match="PAR token"):
            disabled_sync.presign_get("reports/q4.parquet", expires_in_secs=600, timestamp=ts)
        with pytest.raises(ValueError, match="PAR token"):
            await disabled_async.presign_get("reports/q4.parquet", expires_in_secs=600, timestamp=ts)
        assert len(seen_requests) == 5

        mem_sync = SyncObjectStore(MemoryConfig())
        mem_async = AsyncObjectStore(MemoryConfig())
        with pytest.raises(ValueError, match="OCI"):
            mem_sync.create_oci_par("a.bin", expires_in_secs=600, timestamp=ts)
        with pytest.raises(ValueError, match="OCI"):
            await mem_async.create_oci_par("a.bin", expires_in_secs=600, timestamp=ts)

        unauth_oci_cfg = OCIConfig(bucket="lakehouse", namespace="myns", region="us-ashburn-1", endpoint=endpoint)
        unauth_sync = SyncObjectStore(unauth_oci_cfg)
        unauth_async = AsyncObjectStore(unauth_oci_cfg)
        with pytest.raises(ValueError, match="Cavage"):
            unauth_sync.create_oci_par("a.bin", expires_in_secs=600, timestamp=ts)
        with pytest.raises(ValueError, match="Cavage"):
            await unauth_async.create_oci_par("a.bin", expires_in_secs=600, timestamp=ts)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)
