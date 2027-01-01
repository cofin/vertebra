"""Unit tests for multi-cloud StorageConfig providers, GCP ADC auth/signing, OCI/Azure/R2 signing, and SyncReadableFile."""

import base64
import contextlib
import gc
import socket
import sys
import threading
import time
import weakref
from collections.abc import Buffer, Callable
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import pytest

import vertebra.storage._native as native_storage_mod
from tests._support.storage import MockIamHandler, generate_rsa_key_pair_pem
from vertebra.storage import (
    AsyncObjectStore,
    AzureConfig,
    GCSConfig,
    HTTPConfig,
    LocalConfig,
    MemoryConfig,
    OCIConfig,
    R2Config,
    S3Config,
    SigningConfig,
    SyncObjectStore,
    SyncReadableFile,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes


def test_storage_provider_configs_to_url_and_options(tmp_path: Path) -> None:
    """All 8 provider configurations emit canonical URLs and option dictionaries."""
    local_cfg = LocalConfig(root=tmp_path)
    local_url, local_opts = local_cfg.to_url_and_options()
    assert local_url.startswith("file://")
    assert local_opts == {}

    s3_cfg = S3Config(
        bucket="analytics",
        region="us-west-2",
        endpoint="http://127.0.0.1:4566",
        access_key_id="ak",
        secret_access_key="sk",
        allow_http=True,
    )
    s3_url, s3_opts = s3_cfg.to_url_and_options()
    assert s3_url == "s3://analytics"
    assert s3_opts["region"] == "us-west-2"
    assert s3_opts["allow_http"] == "true"

    gcs_cfg = GCSConfig(
        bucket="ml-artifacts",
        service_account_path="/tmp/sa.json",
        application_credentials="/tmp/adc.json",
    )
    gcs_url, gcs_opts = gcs_cfg.to_url_and_options()
    assert gcs_url == "gs://ml-artifacts"
    assert gcs_opts["service_account_path"] == "/tmp/sa.json"
    assert gcs_opts["application_credentials_path"] == "/tmp/adc.json"

    az_cfg = AzureConfig(container="Lake", account="devstoreaccount1", use_emulator=True)
    az_url, az_opts = az_cfg.to_url_and_options()
    assert az_url == "az://Lake"
    assert az_opts["endpoint"] == "http://127.0.0.1:4577/devstoreaccount1"

    oci_cfg = OCIConfig(
        bucket="models",
        namespace="mytenancy",
        region="us-ashburn-1",
        tenancy_ocid="ocid1.tenancy.oc1..aaaa",
        user_ocid="ocid1.user.oc1..bbbb",
        fingerprint="12:34:56",
    )
    oci_url, oci_opts = oci_cfg.to_url_and_options()
    assert oci_url == "oci://models@mytenancy"
    assert oci_opts["namespace"] == "mytenancy"
    assert oci_opts["region"] == "us-ashburn-1"

    r2_cfg = R2Config(bucket="assets", account_id="acct123", jurisdiction="eu")
    r2_url, r2_opts = r2_cfg.to_url_and_options()
    assert r2_url == "r2://assets"
    assert r2_opts["endpoint"] == "https://acct123.eu.r2.cloudflarestorage.com"

    http_cfg = HTTPConfig(url="https://cdn.example.com/files", headers={"X-Token": "abc"})
    http_url, http_opts = http_cfg.to_url_and_options()
    assert http_url == "https://cdn.example.com/files"
    assert set(http_opts) == {"tls_profile", "headers"}
    assert http_opts["tls_profile"] == "compatible"
    assert decode_json(http_opts["headers"]) == {"X-Token": "abc"}

    mem_cfg = MemoryConfig(namespace="unit")
    mem_url, mem_opts = mem_cfg.to_url_and_options()
    assert mem_url == "memory://"
    assert mem_opts == {"namespace": "unit"}


def test_gcs_emulator_env_and_service_account_identity(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """GCSConfig honors STORAGE_EMULATOR_HOST and extracts service account identity vs impersonation."""
    monkeypatch.setenv("STORAGE_EMULATOR_HOST", "127.0.0.1:4443")
    emu_cfg = GCSConfig(bucket="local-dev")
    url, opts = emu_cfg.to_url_and_options()
    assert url == "gs://local-dev"
    assert opts["endpoint"] == "http://127.0.0.1:4443"
    assert opts["allow_http"] == "true"
    assert opts["skip_signature"] == "true"

    sa_file = tmp_path / "sa.json"
    sa_file.write_bytes(
        bytes(
            encode_json_bytes(
                {
                    "type": "service_account",
                    "client_email": "worker@proj.iam.gserviceaccount.com",
                    "private_key": "fake-pem-material",
                }
            )
        )
    )
    direct_cfg = GCSConfig(bucket="prod-bucket", service_account_path=str(sa_file))
    email, pem = direct_cfg.extract_service_account_identity()
    assert email == "worker@proj.iam.gserviceaccount.com"
    assert pem == "fake-pem-material"

    impersonated_cfg = GCSConfig(
        bucket="prod-bucket",
        service_account_path=str(sa_file),
        target_service_account="impersonated@proj.iam.gserviceaccount.com",
    )
    imp_email, imp_pem = impersonated_cfg.extract_service_account_identity()
    assert imp_email == "impersonated@proj.iam.gserviceaccount.com"
    assert imp_pem is None


def test_gcs_adc_authorized_user_and_impersonation_flow(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GCSConfig exchanges authorized_user ADC credentials and impersonates target_service_account."""
    seen_paths: list[str] = []
    seen_headers: list[dict[str, str]] = []
    handler = MockIamHandler.configure(
        access_token="mock-source-adc-token",
        seen_paths=seen_paths,
        seen_headers=seen_headers,
    )
    server = HTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.01},
        daemon=True,
    )
    thread.start()

    try:
        adc_path = tmp_path / "application_default_credentials.json"
        adc_path.write_bytes(
            bytes(
                encode_json_bytes(
                    {
                        "type": "authorized_user",
                        "client_id": "test-client-id",
                        "client_secret": "test-client-secret",
                        "refresh_token": "test-refresh-token",
                        "quota_project_id": "analytics-quota-proj",
                        "token_uri": f"http://127.0.0.1:{port}/token",
                    }
                )
            )
        )
        monkeypatch.setitem(sys.modules, "google.auth", None)
        cfg = GCSConfig(
            bucket="lakehouse-bucket",
            application_credentials=str(adc_path),
            target_service_account="lake-reader@analytics-proj.iam.gserviceaccount.com",
            iam_endpoint=f"http://127.0.0.1:{port}",
        )
        token = cfg.resolve_adc_token()
        assert token == "mock-impersonated-sa-token"
        assert seen_paths == [
            "/token",
            "/v1/projects/-/serviceAccounts/lake-reader@analytics-proj.iam.gserviceaccount.com:generateAccessToken",
        ]
        assert seen_headers[0].get("x-goog-user-project") == "analytics-quota-proj"
        assert seen_headers[1].get("authorization") == "Bearer mock-source-adc-token"

        _, opts = cfg.to_url_and_options()
        assert "access_token" not in opts
        assert opts["target_service_account"] == "lake-reader@analytics-proj.iam.gserviceaccount.com"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_gcs_v4_local_rsa_presigning_without_network() -> None:
    """SyncObjectStore signs GCS V4 URLs locally via RSA-SHA256 when private_key_pem is provided."""
    pem_key, _ = generate_rsa_key_pair_pem()
    store = SyncObjectStore(
        "gs://ml-artifacts",
        signing=SigningConfig(
            provider="gcs",
            bucket="ml-artifacts",
            service_account_email="local-signer@project.iam.gserviceaccount.com",
            private_key_pem=pem_key,
            iam_endpoint="http://127.0.0.1:9",
        ),
    )
    signed_get = store.presign_get("models/weights.safetensors", expires_in_secs=900, timestamp=1_700_000_000)
    signed_put = store.presign_put("models/weights.safetensors", expires_in_secs=900, timestamp=1_700_000_000)
    assert signed_get.startswith("https://storage.googleapis.com/ml-artifacts/models/weights.safetensors?")
    assert "X-Goog-Algorithm=GOOG4-RSA-SHA256" in signed_get
    assert "X-Goog-Credential=local-signer%40project.iam.gserviceaccount.com" in signed_get
    assert "X-Goog-Signature=" in signed_get
    assert signed_get != signed_put


def test_verify_presigned_url_gcs_requires_verification_key() -> None:
    """Verifying a GCS presigned URL offline fails loudly without verification keys."""
    store = SyncObjectStore(
        "gs://ml-artifacts",
        signing=SigningConfig(
            provider="gcs",
            bucket="ml-artifacts",
            service_account_email="signer@project.iam.gserviceaccount.com",
            iam_endpoint="http://127.0.0.1:8000",
            access_token="mock-token",
        ),
    )
    with pytest.raises(
        ValueError,
        match="verify_key_pem",
    ):
        store.verify_presigned_url(
            "https://storage.googleapis.com/ml-artifacts/test.bin?X-Goog-Algorithm=GOOG4-RSA-SHA256"
        )


def test_azure_sas_and_r2_uniform_chunking() -> None:
    """Azure SAS URL signing and Cloudflare R2 uniform multipart chunking are deterministic."""
    key = base64.b64encode(b"0123456789abcdef0123456789abcdef").decode("ascii")
    signed_url = SigningConfig.sign_azure_sas(
        "devstoreaccount1",
        key,
        "mycontainer",
        "dir/blob.parquet",
        method="PUT",
        expires_in_secs=1800,
        now_ts=1_700_000_000,
    )
    assert signed_url.startswith("https://devstoreaccount1.blob.core.windows.net/mycontainer/dir/blob.parquet?")
    assert "sv=2020-12-06" in signed_url
    assert "sr=b" in signed_url
    assert "sp=cw" in signed_url
    assert "sig=" in signed_url

    az_store = SyncObjectStore(
        "az://mycontainer",
        signing=SigningConfig(
            provider="azure",
            account="devstoreaccount1",
            container="mycontainer",
            azure_access_key=key,
        ),
    )
    presigned_az = az_store.presign_put("dir/blob.parquet", expires_in_secs=1800, timestamp=1_700_000_000)
    assert presigned_az == signed_url

    payload = b"x" * (12 * 1024 * 1024)
    chunks = R2Config.chunk_uniform_parts(payload, part_size=5 * 1024 * 1024)
    assert [len(c) for c in chunks] == [5 * 1024 * 1024, 5 * 1024 * 1024, 2 * 1024 * 1024]


@pytest.mark.parametrize(
    "buffer_factory",
    [
        lambda data: data,
        bytearray,
        lambda data: memoryview(b"prefix-" + data + b"-suffix")[7:-7],
        lambda data: memoryview(bytearray(b"prefix-" + data + b"-suffix"))[7:-7],
    ],
    ids=["bytes", "bytearray", "bytes-memoryview-slice", "bytearray-memoryview-slice"],
)
def test_r2_chunk_uniform_parts_accepts_buffer_types(buffer_factory: Callable[[bytes], Buffer]) -> None:
    """Verify R2Config.chunk_uniform_parts accepts bytes, bytearray, and memoryview slices."""
    payload = b"a" * (5 * 1024 * 1024) + b"b" * (5 * 1024 * 1024) + b"c" * (2 * 1024 * 1024)
    chunks = R2Config.chunk_uniform_parts(buffer_factory(payload), part_size=5 * 1024 * 1024)
    assert [len(chunk) for chunk in chunks] == [5 * 1024 * 1024, 5 * 1024 * 1024, 2 * 1024 * 1024]
    assert b"".join(chunks) == payload


def test_vertebra_readable_file_seek_slice_and_readinto() -> None:
    """SyncReadableFile supports random-access range reads and zero-copy readinto buffers."""
    store = SyncObjectStore.from_memory("arrow-test")
    data = b"PAR1-column-chunk-0123456789-footer-PAR1"
    store.put("table.parquet", data)

    with SyncReadableFile(store, "table.parquet") as f:
        assert f.size == len(data)
        assert f.read(4) == b"PAR1"
        assert f.tell() == 4
        buf = bytearray(13)
        read_count = f.readinto(buf)
        assert read_count == 13
        assert bytes(buf) == b"-column-chunk"
        assert f.read_at(len(data) - 4, 4) == b"PAR1"
        f.seek(-4, 2)
        assert f.read() == b"PAR1"


@pytest.mark.parametrize(
    ("buffer_factory", "expected"),
    [
        (lambda: memoryview(b""), b""),
        (bytearray, b""),
        (lambda: bytearray(b"mutable-payload"), b"mutable-payload"),
        (lambda: memoryview(bytearray(b"view-payload")), b"view-payload"),
    ],
)
def test_object_store_accepts_empty_and_mutable_pep3118_buffers(
    buffer_factory: Callable[[], Buffer],
    expected: bytes,
) -> None:
    """SyncObjectStore copies empty and mutable PEP 3118 buffers safely without UB."""
    store = SyncObjectStore.from_memory("buffer-safety")
    payload = buffer_factory()
    meta = store.put("blob.bin", payload)
    assert meta.size == len(expected)
    assert store.get("blob.bin") == expected
    view = store.get_view("blob.bin")
    assert bytes(view) == expected


async def test_async_object_store_roundtrip_and_buffer_safety() -> None:
    """AsyncObjectStore resolves Tokio completions and handles empty memoryviews."""
    store = AsyncObjectStore("memory://")
    meta = await store.put("empty.bin", memoryview(b""))
    assert meta.size == 0
    assert await store.get("empty.bin") == b""
    await store.put("hello.bin", bytearray(b"hello-async"))
    assert await store.get("hello.bin") == b"hello-async"


@pytest.mark.parametrize("backend_kind", ["local", "memory"])
async def test_multibackend_streaming_conditional_and_rename(
    backend_kind: str,
    tmp_path: Path,
) -> None:
    """LocalConfig and MemoryConfig stores support streaming, conditional writes, pagination, and rename."""
    cfg: LocalConfig | MemoryConfig = (
        LocalConfig(root=tmp_path / "bucket")
        if backend_kind == "local"
        else MemoryConfig(namespace="multibackend-stream")
    )
    store = AsyncObjectStore(cfg)

    await store.put_stream(
        "datasets/part-000.bin",
        [b"row-0\n", b"row-1\n", b"row-2\n"],
        if_not_exists=True,
    )
    with pytest.raises(FileExistsError):
        await store.put("datasets/part-000.bin", b"overwrite", if_not_exists=True)

    streamed = b"".join([bytes(buf) async for buf in store.get_stream("datasets/part-000.bin", chunk_size=6)])
    assert streamed == b"row-0\nrow-1\nrow-2\n"

    await store.rename("datasets/part-000.bin", "datasets/committed-000.bin", overwrite=False)
    assert not await store.exists("datasets/part-000.bin")
    items, next_cursor = await store.list_page("datasets/", limit=10)
    assert [item.path for item in items] == ["datasets/committed-000.bin"]
    assert next_cursor is None


class _MockAzureSasBlobHandler(BaseHTTPRequestHandler):
    """Mock HTTP handler capturing Azure Blob GET request paths for SAS verification."""

    seen_paths: list[str] = []

    def do_GET(self) -> None:
        self.seen_paths.append(self.path)
        body = b"azure-sas-roundtrip"
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("x-ms-blob-type", "BlockBlob")
        self.send_header("ETag", '"0x1"')
        self.send_header("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        _ = (format, args)


def test_azure_config_sas_and_entra_options_roundtrip() -> None:
    """AzureConfig forwards SAS and Entra options to native stores without silent drops."""
    sas_cfg = AzureConfig(
        container="lake",
        account="devstoreaccount1",
        sas_token="?sv=2020-12-06&sp=r&sig=test%2Btoken%3D",
    )
    sas_url, sas_opts = sas_cfg.to_url_and_options()
    assert sas_url == "az://lake"
    assert sas_opts["sas_token"] == "?sv=2020-12-06&sp=r&sig=test%2Btoken%3D"

    entra_cfg = AzureConfig(
        container="lake",
        account="devstoreaccount1",
        tenant_id="tenant-id-placeholder",
        client_id="client-id-placeholder",
        client_secret="test-token-placeholder",
    )
    entra_url, entra_opts = entra_cfg.to_url_and_options()
    assert entra_url == "az://lake"
    assert entra_opts == {
        "account": "devstoreaccount1",
        "tenant_id": "tenant-id-placeholder",
        "client_id": "client-id-placeholder",
        "client_secret": "test-token-placeholder",
        "tls_profile": "compatible",
    }
    SyncObjectStore(entra_cfg)
    AsyncObjectStore(entra_cfg)

    _MockAzureSasBlobHandler.seen_paths = []
    server = HTTPServer(("127.0.0.1", 0), _MockAzureSasBlobHandler)
    port = server.server_address[1]
    thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.01},
        daemon=True,
    )
    thread.start()
    try:
        live_sas_cfg = AzureConfig(
            container="lake",
            account="devstoreaccount1",
            sas_token="?sv=2020-12-06&sp=r&sig=test%2Btoken%3D",
            endpoint=f"http://127.0.0.1:{port}/devstoreaccount1",
        )
        store = SyncObjectStore(live_sas_cfg)
        assert store.get("dir/file.bin") == b"azure-sas-roundtrip"
        assert len(_MockAzureSasBlobHandler.seen_paths) == 1
        req_path = _MockAzureSasBlobHandler.seen_paths[0]
        assert "sv=2020-12-06" in req_path
        assert "sp=r" in req_path
        assert "sig=test%2Btoken%3D" in req_path
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.mark.parametrize(
    "config",
    [
        AzureConfig(container="lake", account="devstoreaccount1", sas_token=""),
        AzureConfig(container="lake", account="devstoreaccount1", sas_token="?"),
        AzureConfig(container="lake", account="devstoreaccount1", sas_token="not-a-query-pair"),
        AzureConfig(container="lake", account="devstoreaccount1", tenant_id="tenant-only"),
        AzureConfig(
            container="lake",
            account="devstoreaccount1",
            tenant_id="tenant-only",
            client_id="client-only",
        ),
        OCIConfig(
            bucket="models",
            namespace="mytenancy",
            tenancy_ocid="ocid1.tenancy.oc1..aaaa",
        ),
        OCIConfig(
            bucket="models",
            namespace="mytenancy",
            tenancy_ocid="ocid1.tenancy.oc1..aaaa",
            user_ocid="ocid1.user.oc1..bbbb",
            fingerprint="12:34:56:78",
        ),
    ],
)
def test_azure_and_oci_partial_or_malformed_credentials_raise_improper_configuration(
    config: AzureConfig | OCIConfig,
) -> None:
    """SyncObjectStore and AsyncObjectStore fail closed with ImproperConfigurationError on invalid Azure/OCI auth."""
    with pytest.raises(ImproperConfigurationError):
        SyncObjectStore(config)
    with pytest.raises(ImproperConfigurationError):
        AsyncObjectStore(config)


def test_gcs_cmek_config_and_per_write_override_headers(tmp_path: Path) -> None:
    """Verify GCS CMEK header injection on writes and per-write overrides, absent on reads and deletes."""
    recorded: list[tuple[str, str, str | None]] = []

    class _GcsCmekHandler(BaseHTTPRequestHandler):
        def _record(self) -> None:
            recorded.append((self.command, self.path, self.headers.get("x-goog-encryption-kms-key-name")))

        def _drain_body(self) -> bytes:
            length = int(self.headers.get("Content-Length") or "0")
            if length > 0:
                return self.rfile.read(length)
            return b""

        def do_PUT(self) -> None:
            self._drain_body()
            self._record()
            self.send_response(200)
            self.send_header("ETag", '"put-etag"')
            self.send_header("x-goog-generation", "1")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_POST(self) -> None:
            req_body = self._drain_body()
            self._record()
            if "/batch/storage/v1" in self.path:
                boundary = "batch_resp"
                parts: list[str] = []
                for line in req_body.decode("utf-8", errors="replace").splitlines():
                    lower = line.lower()
                    if lower.startswith("content-id:"):
                        cid = line.split(":", 1)[1].strip().strip("<>")
                        parts.append(
                            f"--{boundary}\r\n"
                            "Content-Type: application/http\r\n"
                            f"Content-ID: <response-{cid}>\r\n\r\n"
                            "HTTP/1.1 204 No Content\r\n\r\n\r\n"
                        )
                parts.append(f"--{boundary}--\r\n")
                body = "".join(parts).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", f"multipart/mixed; boundary={boundary}")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if "uploads" in self.path:
                body = b'<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><UploadId>up-1</UploadId></InitiateMultipartUploadResult>'
            else:
                body = b'<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><ETag>"mp-etag"</ETag></CompleteMultipartUploadResult>'
            self.send_response(200)
            self.send_header("Content-Type", "application/xml")
            self.send_header("x-goog-generation", "1")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            self._record()
            body = b"data"
            self.send_response(200)
            self.send_header("ETag", '"put-etag"')
            self.send_header("x-goog-generation", "1")
            self.send_header("Last-Modified", "Thu, 01 Jan 2026 00:00:00 GMT")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_HEAD(self) -> None:
            self._record()
            self.send_response(200)
            self.send_header("ETag", '"put-etag"')
            self.send_header("x-goog-generation", "1")
            self.send_header("Last-Modified", "Thu, 01 Jan 2026 00:00:00 GMT")
            self.send_header("Content-Length", "4")
            self.end_headers()

        def do_DELETE(self) -> None:
            self._record()
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:
            _ = (format, args)

    default_key = "projects/p/locations/us/keyRings/kr/cryptoKeys/default-key"
    override_key = "projects/p/locations/us/keyRings/kr/cryptoKeys/override-key"
    cfg = GCSConfig(bucket="cmek-bkt", kms_key_name=default_key, skip_signature=True, allow_http=True)
    _, opts = cfg.to_url_and_options()
    assert opts["kms_key_name"] == default_key

    server = HTTPServer(("127.0.0.1", 0), _GcsCmekHandler)
    port = server.server_address[1]
    thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.01},
        daemon=True,
    )
    thread.start()
    try:
        store = SyncObjectStore.from_gcs(
            "cmek-bkt",
            endpoint=f"http://127.0.0.1:{port}",
            allow_http=True,
            skip_signature=True,
            kms_key_name=default_key,
        )
        store.put("defaultobj", b"data")
        store.put("overrideobj", b"data", kms_key_name=override_key)

        sample = tmp_path / "sample.bin"
        sample.write_bytes(b"data")
        store.put_file("fileobj", sample, kms_key_name=override_key)

        with store.open_writer("writerobj", kms_key_name=override_key) as writer:
            writer.write(b"chunk-data")

        assert store.get("defaultobj") == b"data"
        assert store.head("defaultobj").size == 4
        store.delete("defaultobj")

        put_headers = {path: kms for method, path, kms in recorded if method == "PUT" and "uploadId=" not in path}
        assert any("defaultobj" in p and k == default_key for p, k in put_headers.items())
        assert any("overrideobj" in p and k == override_key for p, k in put_headers.items())
        assert any("fileobj" in p and k == override_key for p, k in put_headers.items())
        assert any(m == "POST" and "writerobj" in p and "uploads" in p and k == override_key for m, p, k in recorded)
        assert all(
            k is None
            for m, p, k in recorded
            if m in {"GET", "HEAD", "DELETE"} or "uploadId=" in p or (m == "POST" and "/batch/storage/v1" in p)
        )

        with pytest.raises(ImproperConfigurationError):
            SyncObjectStore.from_gcs(
                "cmek-bkt",
                endpoint=f"http://127.0.0.1:{port}",
                allow_http=True,
                skip_signature=True,
                kms_key_name="invalid key with spaces",
            )

        mem_store = SyncObjectStore("memory://")
        with pytest.raises(ValueError, match="only supported for GCS"):
            mem_store.put("k", b"v", kms_key_name=default_key)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.mark.parametrize(
    "store_cls",
    [native_storage_mod.SyncObjectStore, native_storage_mod.AsyncObjectStore],
)
def test_native_object_store_weakref_support(store_cls: type[Any]) -> None:
    """Verify native SyncObjectStore and AsyncObjectStore support weak references."""
    instance = store_cls("memory://")
    ref = weakref.ref(instance)
    assert ref() is instance
    del instance
    gc.collect()
    assert ref() is None


@pytest.mark.parametrize("bad_paths", ["abc", b"abc", Path("abc")])
async def test_delete_many_rejects_scalar_string_bytes_or_path(bad_paths: Any) -> None:
    """Verify delete_many rejects str, bytes, and Path rather than iterating characters."""
    sync_store = SyncObjectStore("memory://")
    sync_store.put("a", b"1")
    sync_store.put("b", b"2")
    sync_store.put("c", b"3")
    with pytest.raises(TypeError, match="delete_many paths"):
        sync_store.delete_many(bad_paths)
    assert sync_store.exists("a")
    assert sync_store.exists("b")
    assert sync_store.exists("c")

    async_store = sync_store.to_async()
    with pytest.raises(TypeError, match="delete_many paths"):
        await async_store.delete_many(bad_paths)
    assert await async_store.exists("a")


def test_local_uri_with_remote_host_rejected_without_creating_directory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify local://relative/dir fails before creating directories on disk."""
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ImproperConfigurationError, match="remote host"):
        SyncObjectStore("local://rel_dir/sub")
    assert not (tmp_path / "rel_dir").exists()


@pytest.mark.parametrize(
    ("factory", "raw_profile", "expected_profile"),
    [
        (lambda p: S3Config(bucket="b", tls_profile=p), "compatible", "compatible"),
        (lambda p: S3Config(bucket="b", tls_profile=p), " STRICT ", "strict"),
        (lambda p: GCSConfig(bucket="b", tls_profile=p), "Compatible", "compatible"),
        (lambda p: GCSConfig(bucket="b", tls_profile=p), "strict", "strict"),
        (lambda p: AzureConfig(container="c", account="acct", tls_profile=p), "COMPATIBLE", "compatible"),
        (lambda p: AzureConfig(container="c", account="acct", tls_profile=p), "\tStrict\n", "strict"),
        (lambda p: R2Config(bucket="b", account_id="acct", tls_profile=p), "compatible", "compatible"),
        (lambda p: R2Config(bucket="b", account_id="acct", tls_profile=p), "strict", "strict"),
        (lambda p: OCIConfig(bucket="b", namespace="ns", tls_profile=p), "compatible", "compatible"),
        (lambda p: OCIConfig(bucket="b", namespace="ns", tls_profile=p), "strict", "strict"),
        (lambda p: HTTPConfig(url="https://cdn.example.com/assets", tls_profile=p), "compatible", "compatible"),
        (lambda p: HTTPConfig(url="https://cdn.example.com/assets", tls_profile=p), "strict", "strict"),
    ],
)
def test_remote_storage_configs_normalize_tls_profile(
    factory: Callable[[Any], Any],
    raw_profile: str,
    expected_profile: str,
) -> None:
    """All remote storage configs normalize tls_profile and emit it in to_url_and_options()."""
    cfg = factory(raw_profile)
    assert cfg.tls_profile == expected_profile
    _, opts = cfg.to_url_and_options()
    assert opts["tls_profile"] == expected_profile


@pytest.mark.parametrize(
    "factory",
    [
        lambda p: S3Config(bucket="b", tls_profile=p),
        lambda p: GCSConfig(bucket="b", tls_profile=p),
        lambda p: AzureConfig(container="c", account="acct", tls_profile=p),
        lambda p: R2Config(bucket="b", account_id="acct", tls_profile=p),
        lambda p: OCIConfig(bucket="b", namespace="ns", tls_profile=p),
        lambda p: HTTPConfig(url="https://cdn.example.com/assets", tls_profile=p),
    ],
)
@pytest.mark.parametrize("bad_profile", ["", "   ", "tls1.3", "modern", 123])
def test_remote_storage_configs_reject_invalid_tls_profile(
    factory: Callable[[Any], Any],
    bad_profile: Any,
) -> None:
    """All remote storage configs reject invalid tls_profile values with ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="invalid TLS profile"):
        factory(bad_profile)


@pytest.mark.parametrize(
    "factory",
    [
        lambda: S3Config(bucket="b", allow_http=True, tls_profile="strict"),
        lambda: S3Config(bucket="b", endpoint="http://127.0.0.1:4566", tls_profile="strict"),
        lambda: GCSConfig(bucket="b", allow_http=True, tls_profile="strict"),
        lambda: GCSConfig(bucket="b", endpoint="http://127.0.0.1:4443", tls_profile="strict"),
        lambda: AzureConfig(container="c", account="acct", use_emulator=True, tls_profile="strict"),
        lambda: AzureConfig(container="c", account="acct", endpoint="http://127.0.0.1:4577/acct", tls_profile="strict"),
        lambda: R2Config(bucket="b", account_id="acct", allow_http=True, tls_profile="strict"),
        lambda: R2Config(bucket="b", account_id="acct", endpoint="http://127.0.0.1:9", tls_profile="strict"),
        lambda: OCIConfig(bucket="b", namespace="ns", endpoint="http://127.0.0.1:9", tls_profile="strict"),
        lambda: HTTPConfig(url="http://127.0.0.1:9/assets", tls_profile="strict"),
    ],
)
def test_remote_storage_configs_reject_strict_with_http_or_allow_http(factory: Callable[[], Any]) -> None:
    """All remote storage configs reject tls_profile='strict' when allow_http=True or an http:// URL is configured."""
    with pytest.raises(ImproperConfigurationError, match="tls_profile='strict'"):
        factory()


def test_gcs_config_rejects_strict_with_http_emulator_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """GCSConfig.to_url_and_options rejects tls_profile='strict' when STORAGE_EMULATOR_HOST resolves to http://."""
    monkeypatch.setenv("STORAGE_EMULATOR_HOST", "127.0.0.1:4443")
    cfg = GCSConfig(bucket="local-dev", tls_profile="strict")
    with pytest.raises(ImproperConfigurationError, match="tls_profile='strict'"):
        cfg.to_url_and_options()


@pytest.mark.parametrize(
    ("url", "options"),
    [
        ("https://cdn.example.com/assets", {"tls_profile": "strict"}),
        (
            "s3://analytics",
            {
                "region": "us-east-1",
                "access_key_id": "ak",
                "secret_access_key": "sk",
                "endpoint": "https://s3.example.com",
                "tls_profile": "strict",
            },
        ),
        (
            "r2://assets",
            {
                "account_id": "acct123",
                "access_key_id": "ak",
                "secret_access_key": "sk",
                "tls_profile": "strict",
            },
        ),
        (
            "gs://ml-artifacts",
            {
                "skip_signature": "true",
                "endpoint": "https://storage.googleapis.com",
                "tls_profile": "strict",
            },
        ),
        (
            "az://lake",
            {
                "account": "acct",
                "sas_token": "sv=2024-01-01&sig=test",
                "endpoint": "https://acct.blob.core.windows.net",
                "tls_profile": "strict",
            },
        ),
        (
            "oci://models@mytenancy",
            {
                "namespace": "mytenancy",
                "region": "us-ashburn-1",
                "endpoint": "https://objectstorage.us-ashburn-1.oraclecloud.com",
                "tls_profile": "strict",
            },
        ),
    ],
)
def test_object_store_accepts_strict_tls_profile_on_https(url: str, options: dict[str, str]) -> None:
    """SyncObjectStore constructs remote stores configured with tls_profile='strict' over https://."""
    store = SyncObjectStore(url, options=options)
    assert store.scheme


@pytest.mark.parametrize(
    ("url", "options"),
    [
        ("http://127.0.0.1:9/assets", {"tls_profile": "strict"}),
        ("https://cdn.example.com/assets", {"allow_http": "true", "tls_profile": "strict"}),
        ("https://cdn.example.com/assets", {"tls_profile": "invalid-profile"}),
        (
            "s3://analytics",
            {"access_key_id": "ak", "secret_access_key": "sk", "allow_http": "true", "tls_profile": "strict"},
        ),
        (
            "az://lake",
            {
                "account": "acct",
                "sas_token": "sv=2024-01-01&sig=test",
                "endpoint": "http://127.0.0.1:4577/acct",
                "tls_profile": "strict",
            },
        ),
        (
            "oci://models@mytenancy",
            {
                "namespace": "mytenancy",
                "region": "us-ashburn-1",
                "endpoint": "http://127.0.0.1:9",
                "tls_profile": "strict",
            },
        ),
        (
            "gs://ml-artifacts",
            {
                "skip_signature": "true",
                "endpoint": "http://127.0.0.1:9",
                "tls_profile": "strict",
            },
        ),
    ],
)
def test_object_store_rejects_invalid_or_insecure_tls_profile(url: str, options: dict[str, str]) -> None:
    """SyncObjectStore rejects invalid tls_profile strings and strict mode combined with http:// or allow_http."""
    with pytest.raises(ImproperConfigurationError):
        SyncObjectStore(url, options=options)


def test_sync_object_store_accepts_strict_oci_and_gcs_configs() -> None:
    """SyncObjectStore accepts OCIConfig and GCSConfig with tls_profile='strict' and forwards strict option."""
    oci_cfg = OCIConfig(
        bucket="models",
        namespace="mytenancy",
        endpoint="https://objectstorage.us-ashburn-1.oraclecloud.com",
        tls_profile="strict",
    )
    oci_store = SyncObjectStore(oci_cfg)
    assert oci_store.scheme == "oci"
    assert oci_store.options["tls_profile"] == "strict"

    gcs_cfg = GCSConfig(
        bucket="ml-artifacts",
        skip_signature=True,
        endpoint="https://storage.googleapis.com",
        tls_profile="strict",
    )
    gcs_store = SyncObjectStore(gcs_cfg)
    assert gcs_store.scheme == "gs"
    assert gcs_store.options["tls_profile"] == "strict"


@pytest.mark.parametrize(
    "factory",
    [
        lambda **kw: S3Config(bucket="b", **kw),
        lambda **kw: GCSConfig(bucket="b", **kw),
        lambda **kw: AzureConfig(container="c", account="acct", **kw),
        lambda **kw: R2Config(bucket="b", account_id="acct", **kw),
        lambda **kw: OCIConfig(bucket="b", namespace="ns", **kw),
        lambda **kw: HTTPConfig(url="https://cdn.example.com/assets", **kw),
    ],
)
def test_remote_storage_configs_timeout_defaults_and_serialization(factory: Callable[..., Any]) -> None:
    """All remote storage configs default timeouts to None and serialize custom positive finite values."""
    default_cfg = factory()
    assert default_cfg.request_timeout_seconds is None
    assert default_cfg.connect_timeout_seconds is None
    _, default_opts = default_cfg.to_url_and_options()
    assert "request_timeout_seconds" not in default_opts
    assert "connect_timeout_seconds" not in default_opts

    custom_cfg = factory(request_timeout_seconds=12.5, connect_timeout_seconds=2)
    assert custom_cfg.request_timeout_seconds == 12.5
    assert isinstance(custom_cfg.connect_timeout_seconds, float)
    assert custom_cfg.connect_timeout_seconds == 2.0
    _, custom_opts = custom_cfg.to_url_and_options()
    assert custom_opts["request_timeout_seconds"] == "12.5"
    assert custom_opts["connect_timeout_seconds"] == "2.0"


@pytest.mark.parametrize(
    "factory",
    [
        lambda **kw: S3Config(bucket="b", **kw),
        lambda **kw: GCSConfig(bucket="b", **kw),
        lambda **kw: AzureConfig(container="c", account="acct", **kw),
        lambda **kw: R2Config(bucket="b", account_id="acct", **kw),
        lambda **kw: OCIConfig(bucket="b", namespace="ns", **kw),
        lambda **kw: HTTPConfig(url="https://cdn.example.com/assets", **kw),
    ],
)
@pytest.mark.parametrize("field_name", ["request_timeout_seconds", "connect_timeout_seconds"])
@pytest.mark.parametrize(
    "bad_value", [0, 0.0, -0.0, -1.5, float("nan"), float("inf"), float("-inf"), True, False, "10"]
)
def test_remote_storage_configs_reject_invalid_timeouts(
    factory: Callable[..., Any],
    field_name: str,
    bad_value: Any,
) -> None:
    """All remote storage configs reject non-positive, non-finite, boolean, or non-numeric timeout values."""
    with pytest.raises(ValueError):
        factory(**{field_name: bad_value})


@pytest.mark.parametrize("bad_option", ["0", "-1", "nan", "inf", "-inf", "true", "invalid"])
@pytest.mark.parametrize("option_key", ["request_timeout_seconds", "connect_timeout_seconds"])
def test_object_stores_reject_invalid_timeout_options(option_key: str, bad_option: str) -> None:
    """SyncObjectStore and AsyncObjectStore reject invalid timeout strings from raw options."""
    opts = {"allow_http": "true", option_key: bad_option}
    with pytest.raises(ImproperConfigurationError):
        SyncObjectStore("http://127.0.0.1:9/assets", options=opts)
    with pytest.raises(ImproperConfigurationError):
        AsyncObjectStore("http://127.0.0.1:9/assets", options=opts)


@pytest.mark.parametrize(
    "config_factory",
    [
        lambda endpoint: HTTPConfig(
            url=endpoint,
            request_timeout_seconds=0.1,
            connect_timeout_seconds=1.0,
        ),
        lambda endpoint: S3Config(
            bucket="stalling-bucket",
            region="us-east-1",
            access_key_id="test-token-placeholder",
            secret_access_key="test-token-placeholder",
            endpoint=endpoint,
            allow_http=True,
            request_timeout_seconds=0.1,
            connect_timeout_seconds=1.0,
        ),
        lambda endpoint: GCSConfig(
            bucket="stalling-bucket",
            endpoint=endpoint,
            allow_http=True,
            skip_signature=True,
            request_timeout_seconds=0.1,
            connect_timeout_seconds=1.0,
        ),
        lambda endpoint: OCIConfig(
            bucket="stalling-bucket",
            namespace="stalling-ns",
            endpoint=endpoint,
            request_timeout_seconds=0.1,
            connect_timeout_seconds=1.0,
        ),
    ],
)
async def test_remote_storage_configs_enforce_request_timeout_against_stalling_server(
    config_factory: Callable[[str], Any],
) -> None:
    """Configured request_timeout_seconds propagates into SyncObjectStore and AsyncObjectStore HTTP clients."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(8)
    listener.settimeout(0.05)
    port = listener.getsockname()[1]
    stop_event = threading.Event()
    held_sockets: list[socket.socket] = []

    def _stall_accept_loop() -> None:
        while not stop_event.is_set():
            try:
                conn, _ = listener.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            conn.settimeout(0.05)
            with contextlib.suppress(TimeoutError, OSError):
                conn.recv(512)
            held_sockets.append(conn)

    thread = threading.Thread(target=_stall_accept_loop, daemon=True)
    thread.start()
    try:
        endpoint = f"http://127.0.0.1:{port}"
        cfg = config_factory(endpoint)
        sync_store = SyncObjectStore(cfg)
        started_sync = time.monotonic()
        with pytest.raises(RuntimeError):
            sync_store.get("slow.txt")
        assert time.monotonic() - started_sync < 2.0

        async_store = AsyncObjectStore(cfg)
        started_async = time.monotonic()
        with pytest.raises(RuntimeError):
            await async_store.get("slow.txt")
        assert time.monotonic() - started_async < 2.0
    finally:
        stop_event.set()
        listener.close()
        thread.join(timeout=2.0)
        for conn in held_sockets:
            conn.close()
