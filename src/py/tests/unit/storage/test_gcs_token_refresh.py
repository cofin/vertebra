"""Unit tests for active GCP ADC credential caching and proactive token refresh."""

import asyncio
import base64
import ctypes
import json
import os
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, cast
from urllib.parse import parse_qs

import pytest

import vertebra._vertebra as native_core_mod
from tests.unit.storage._doubles import _MockTokenServer
from tests.unit.storage._doubles import token_server as token_server
from vertebra._vertebra import (
    AsyncGcpTokenCache as CoreAsyncGcpTokenCache,
)
from vertebra._vertebra import (
    GoogleCloudAuthError,
)
from vertebra._vertebra import (
    SyncGcpTokenCache as CoreSyncGcpTokenCache,
)
from vertebra.storage import (
    AsyncGcpIdTokenCache,
    AsyncGcpTokenCache,
    AsyncObjectStore,
    GcpIdTokenSnapshot,
    GcpTokenSnapshot,
    GCSConfig,
    SigningConfig,
    SyncGcpIdTokenCache,
    SyncGcpTokenCache,
    SyncObjectStore,
)
from vertebra.typing import ImproperConfigurationError


def test_gcp_token_cache_authorized_user_and_proactive_skew(
    token_server: _MockTokenServer,
    tmp_path: Path,
) -> None:
    """Verify GcpTokenCache caches tokens, sends quota project header, and refreshes within 300s skew."""
    adc_path = tmp_path / "application_default_credentials.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "quota_project_id": "test-quota-proj",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )

    cfg = GCSConfig(
        bucket="test-bucket",
        application_credentials=str(adc_path),
        refresh_skew_seconds=300,
    )
    cache = cfg.sync_token_cache()

    snap1 = cache.get_token()
    assert isinstance(snap1, GcpTokenSnapshot)
    assert snap1.access_token == "mock-oauth-token-user-1"
    assert snap1.generation == 1
    assert snap1.quota_project_id == "test-quota-proj"
    assert token_server.oauth_calls == 1
    assert token_server.last_headers.get("x-goog-user-project") == "test-quota-proj"

    snap1_again = cache.get_token()
    assert snap1_again.access_token == "mock-oauth-token-user-1"
    assert snap1_again.generation == 1
    assert token_server.oauth_calls == 1

    near_expiry_ms = snap1.expires_at_unix_ms - 240_000
    assert cache.needs_refresh(now_unix_ms=near_expiry_ms) is True

    token_server.expires_in = 200
    snap2 = cache.get_token(force_refresh=True)
    assert snap2.access_token == "mock-oauth-token-user-2"
    assert snap2.generation == 2
    assert token_server.oauth_calls == 2

    snap3 = cache.get_token()
    assert snap3.access_token == "mock-oauth-token-user-3"
    assert snap3.generation == 3
    assert token_server.oauth_calls == 3


def test_gcp_token_cache_single_flight_deduplication_and_invalidation(
    token_server: _MockTokenServer,
    tmp_path: Path,
) -> None:
    """Verify concurrent callers share a single refresh flight and stale invalidations are ignored."""
    adc_path = tmp_path / "adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "cid",
                "client_secret": "csec",
                "refresh_token": "rtok",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )

    cfg = GCSConfig(bucket="test-bucket", application_credentials=str(adc_path))
    cache = cfg.sync_token_cache()

    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(lambda _: cache.get_token(), range(16)))

    assert all(r.access_token == "mock-oauth-token-user-1" for r in results)
    assert all(r.generation == 1 for r in results)
    assert token_server.oauth_calls == 1

    cache.invalidate(1)
    cache.invalidate(1)
    snap2 = cache.get_token()
    assert snap2.access_token == "mock-oauth-token-user-2"
    assert snap2.generation == 2
    assert token_server.oauth_calls == 2

    cache.invalidate(1)
    snap2_still = cache.get_token()
    assert snap2_still.generation == 2
    assert token_server.oauth_calls == 2


def test_gcp_token_cache_impersonation_and_metadata_server(
    token_server: _MockTokenServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify metadata server base token + target_service_account IAM generateAccessToken refresh."""
    monkeypatch.setenv("GCE_METADATA_HOST", f"127.0.0.1:{token_server.port}")
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)

    cfg = GCSConfig(
        bucket="test-bucket",
        target_service_account="runner@test-proj.iam.gserviceaccount.com",
        iam_endpoint=token_server.base_url,
    )
    cache = cfg.sync_token_cache(allow_ambient_adc=False)

    snap = cache.get_token()
    assert snap.access_token == "mock-oauth-token-impersonated-1"
    assert snap.generation == 1
    assert token_server.metadata_calls == 1
    assert token_server.iam_calls == 1


def test_rust_object_store_refreshing_gcp_credential_provider(
    token_server: _MockTokenServer,
    tmp_path: Path,
) -> None:
    """Verify ObjectStore('gs://...') uses RefreshingGcpCredentialProvider in Rust when token expires."""
    adc_path = tmp_path / "adc.json"
    token_server.expires_in = 120
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "cid",
                "client_secret": "csec",
                "refresh_token": "rtok",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )

    cfg = GCSConfig(
        bucket="test-bucket",
        application_credentials=str(adc_path),
        endpoint=token_server.base_url,
        allow_http=True,
        refresh_skew_seconds=300,
    )
    store = SyncObjectStore(cfg)

    data1 = store.get("model.bin")
    assert data1 == b"gcs-object-payload"
    assert token_server.oauth_calls >= 1
    calls_after_first = token_server.oauth_calls
    assert token_server.last_headers.get("authorization") == f"Bearer mock-oauth-token-user-{calls_after_first}"

    data2 = store.get("model.bin")
    assert data2 == b"gcs-object-payload"
    assert token_server.oauth_calls == calls_after_first + 1
    assert token_server.last_headers.get("authorization") == f"Bearer mock-oauth-token-user-{calls_after_first + 1}"


@pytest.mark.anyio
async def test_high_concurrency_async_storage_and_token_refresh_no_gil_blocking(
    token_server: _MockTokenServer,
    tmp_path: Path,
) -> None:
    """Run 200 storage workers while bounding connections to the thread-per-request IAM mock."""
    adc_path = tmp_path / "adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "cid",
                "client_secret": "csec",
                "refresh_token": "rtok",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )
    cfg = GCSConfig(bucket="test-bucket", application_credentials=str(adc_path))
    cache = cfg.async_token_cache()
    local_store = AsyncObjectStore(
        f"file://{tmp_path / 'bucket'}",
        signing=SigningConfig(
            provider="gcs",
            bucket="test-bucket",
            service_account_email="signer@test-proj.iam.gserviceaccount.com",
            iam_endpoint=token_server.base_url,
            access_token="mock-oauth-token-signer",
        ),
    )

    max_loop_lag_s = 0.0
    stop_heartbeat = False

    async def _heartbeat() -> None:
        nonlocal max_loop_lag_s
        loop = asyncio.get_running_loop()
        interval = 0.005
        expected = loop.time() + interval
        while not stop_heartbeat:
            await asyncio.sleep(interval)
            now = loop.time()
            lag = max(0.0, now - expected)
            if lag > max_loop_lag_s:
                max_loop_lag_s = lag
            expected = now + interval

    hb_task = asyncio.create_task(_heartbeat())
    try:
        payload = b"x" * 65536
        workers = 200
        iam_slots = asyncio.Semaphore(32)

        async def _worker(idx: int) -> None:
            key = f"shard/obj-{idx}.bin"
            snap = await cache.get_token(force_refresh=(idx == 0))
            assert snap.access_token.startswith("mock-oauth-token-user-")
            meta = await local_store.put(key, payload)
            assert meta.size == len(payload)
            raw = await local_store.get(key)
            assert len(raw) == len(payload)
            view = await local_store.get_view(key)
            assert len(memoryview(view)) == len(payload)
            async with iam_slots:
                presigned = await local_store.presign_get(key, expires_in_secs=300)
            assert key in presigned

        async with asyncio.TaskGroup() as group:
            for index in range(workers):
                group.create_task(_worker(index))
    finally:
        stop_heartbeat = True
        await hb_task

    assert token_server.iam_calls == workers
    assert max_loop_lag_s < 0.5


@pytest.mark.anyio
async def test_storage_completion_ring_eventfd_coalesced_wakeup(tmp_path: Path) -> None:
    """Verify AsyncObjectStore async operations use per-loop Notifier (eventfd/kqueue) + completion ring."""
    store = AsyncObjectStore(f"file://{tmp_path / 'ring_bucket'}")
    payload = b"completion-ring-payload" * 64

    loop = asyncio.get_running_loop()
    orig_csts = loop.call_soon_threadsafe
    csts_calls = 0

    def tracked_csts(callback: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal csts_calls
        csts_calls += 1
        return orig_csts(callback, *args, **kwargs)

    csts_attr = "call_soon_threadsafe"
    setattr(loop, csts_attr, tracked_csts)
    try:
        metas = await asyncio.gather(*(store.put(f"k-{i}.bin", payload) for i in range(64)))
        assert len(metas) == 64
        assert all(m.size == len(payload) for m in metas)

        blobs = await asyncio.gather(*(store.get(f"k-{i}.bin") for i in range(64)))
        assert len(blobs) == 64
        assert all(b == payload for b in blobs)
    finally:
        setattr(loop, csts_attr, orig_csts)

    assert csts_calls == 0


@pytest.mark.anyio
async def test_vertebra_core_gcp_token_cache_service_account_and_audience_jwt(
    token_server: _MockTokenServer,
) -> None:
    """Verify vertebra._vertebra.SyncGcpTokenCache and AsyncGcpTokenCache exchange Service Account RS256 assertions."""
    pem_key = subprocess.check_output(
        ["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"],
        stderr=subprocess.DEVNULL,
        text=True,
    )
    sa_json = json.dumps(
        {
            "type": "service_account",
            "project_id": "test-gcp-proj",
            "private_key_id": "key-id-99",
            "private_key": pem_key,
            "client_email": "bq-worker@test-gcp-proj.iam.gserviceaccount.com",
            "token_uri": f"{token_server.base_url}/token",
        }
    )
    sync_cache = CoreSyncGcpTokenCache(
        {
            "service_account_key": sa_json,
            "scopes": "https://www.googleapis.com/auth/bigquery,https://www.googleapis.com/auth/spanner.data",
            "quota_project_id": "custom-quota-proj",
        }
    )
    assert sync_cache.has_service_account_key is True
    assert sync_cache.service_account_email == "bq-worker@test-gcp-proj.iam.gserviceaccount.com"

    snap1 = sync_cache.get_token()
    assert snap1.access_token == "mock-oauth-token-user-1"
    assert snap1.generation == 1
    assert snap1.quota_project_id == "custom-quota-proj"
    assert token_server.oauth_calls == 1

    form = parse_qs(token_server.last_post_body.decode("utf-8"))
    assert form["grant_type"] == ["urn:ietf:params:oauth:grant-type:jwt-bearer"]
    assertion_parts = form["assertion"][0].split(".")
    assert len(assertion_parts) == 3

    aud_jwt = sync_cache.sign_jwt_for_audience("https://bigquery.googleapis.com/")
    jwt_parts = aud_jwt.split(".")
    assert len(jwt_parts) == 3
    claims_padded = jwt_parts[1] + "=" * ((4 - len(jwt_parts[1]) % 4) % 4)
    claims = json.loads(base64.urlsafe_b64decode(claims_padded))
    assert claims["iss"] == "bq-worker@test-gcp-proj.iam.gserviceaccount.com"
    assert claims["sub"] == "bq-worker@test-gcp-proj.iam.gserviceaccount.com"
    assert claims["aud"] == "https://bigquery.googleapis.com/"

    sync_cache.invalidate(1)
    snap2 = sync_cache.get_token()
    assert snap2.access_token == "mock-oauth-token-user-2"
    assert snap2.generation == 2
    assert token_server.oauth_calls == 2

    async_cache = CoreAsyncGcpTokenCache(
        {
            "service_account_key": sa_json,
            "scopes": "https://www.googleapis.com/auth/bigquery,https://www.googleapis.com/auth/spanner.data",
            "quota_project_id": "custom-quota-proj",
        }
    )

    snap3 = await async_cache.get_token()
    assert snap3.access_token == "mock-oauth-token-user-3"
    assert snap3.generation == 1

    async_cache.invalidate(1)
    snap4 = await async_cache.get_token()
    assert snap4.access_token == "mock-oauth-token-user-4"
    assert snap4.generation == 2
    assert token_server.oauth_calls == 4


def test_gcp_token_cache_unified_on_vertebra_core_and_removed_from_storage_ext(
    token_server: _MockTokenServer,
    tmp_path: Path,
) -> None:
    """Verify token caches share handles across sync/async store conversions."""
    adc_path = tmp_path / "unified_adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "cid",
                "client_secret": "csec",
                "refresh_token": "rtok",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )
    cfg = GCSConfig(bucket="unified-bucket", application_credentials=str(adc_path))
    assert cfg.resolve_adc_token() == "mock-oauth-token-user-1"
    assert token_server.oauth_calls == 1

    direct_sync = SyncGcpTokenCache({"access_token": "seed-tok"}, allow_ambient_adc=False)
    direct_async = direct_sync.to_async()
    roundtrip_sync = direct_async.to_sync()
    assert isinstance(direct_async, AsyncGcpTokenCache)
    assert isinstance(roundtrip_sync, SyncGcpTokenCache)
    assert direct_sync.generation == direct_async.generation == 0
    seeded_snap = direct_sync.get_token()
    assert seeded_snap.access_token == "seed-tok"
    assert direct_sync.generation == direct_async.generation == roundtrip_sync.generation == 1

    store_with_cache = SyncObjectStore("memory://cache-share", token_cache=direct_sync)
    async_store_with_cache = store_with_cache.to_async()
    assert isinstance(async_store_with_cache.token_cache, AsyncGcpTokenCache)
    assert async_store_with_cache.token_cache.generation == 1


def test_gcs_config_ambient_adc_precedence_and_isolation(
    token_server: _MockTokenServer,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ambient GOOGLE_APPLICATION_CREDENTIALS takes precedence over metadata server and respects allow_ambient_adc=False."""
    adc_path = tmp_path / "ambient_adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "ambient-cid",
                "client_secret": "ambient-csec",
                "refresh_token": "ambient-rtok",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(adc_path))
    monkeypatch.setenv("GCE_METADATA_HOST", f"127.0.0.1:{token_server.port}")
    monkeypatch.delenv("GOOGLE_OAUTH_ACCESS_TOKEN", raising=False)
    monkeypatch.delenv("CLOUDSDK_AUTH_ACCESS_TOKEN", raising=False)

    cfg = GCSConfig(bucket="ambient-bucket")
    snap = cfg.sync_token_cache().get_token()
    assert snap.access_token == "mock-oauth-token-user-1"
    assert token_server.oauth_calls == 1
    assert token_server.metadata_calls == 0

    assert cfg.resolve_adc_token() == "mock-oauth-token-user-2"
    assert token_server.oauth_calls == 2
    assert token_server.metadata_calls == 0

    with pytest.raises(ValueError, match="unable to configure GcpTokenCache from options"):
        cfg.sync_token_cache(allow_ambient_adc=False)
    assert cfg.resolve_adc_token(allow_ambient_adc=False) is None
    assert token_server.metadata_calls == 0


@pytest.mark.anyio
async def test_gcs_config_resolve_adc_token_catches_google_cloud_auth_error(
    token_server: _MockTokenServer,
    tmp_path: Path,
) -> None:
    """Verify resolve_adc_token and resolve_adc_token_async return None when OAuth exchange raises GoogleCloudAuthError."""
    adc_path = tmp_path / "denied_adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "denied-cid",
                "client_secret": "denied-csec",
                "refresh_token": "denied-rtok",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )
    token_server.token_status = 403
    cfg = GCSConfig(bucket="denied-bucket", application_credentials=str(adc_path))

    with pytest.raises(GoogleCloudAuthError, match="HTTP 403"):
        cfg.sync_token_cache().get_token()

    assert cfg.resolve_adc_token() is None
    assert await cfg.resolve_adc_token_async() is None
    assert token_server.oauth_calls == 3


def test_gcp_token_cache_capsule_export_parity() -> None:
    """Verify SyncGcpTokenCache._capsule() and AsyncGcpTokenCache._capsule() return named PyCapsules."""
    ctypes.pythonapi.PyCapsule_GetName.argtypes = [ctypes.py_object]
    ctypes.pythonapi.PyCapsule_GetName.restype = ctypes.c_char_p

    sync_cache = SyncGcpTokenCache(
        {"access_token": "static-tok", "quota_project_id": "qp-1"},
        allow_ambient_adc=False,
    )
    sync_capsule = sync_cache._capsule()
    assert type(sync_capsule).__name__ == "PyCapsule"
    assert ctypes.pythonapi.PyCapsule_GetName(sync_capsule) == b"vertebra.GcpTokenCacheCapsule"

    async_cache = sync_cache.to_async()
    async_capsule = async_cache._capsule()
    assert type(async_capsule).__name__ == "PyCapsule"
    assert ctypes.pythonapi.PyCapsule_GetName(async_capsule) == b"vertebra.GcpTokenCacheCapsule"


@pytest.mark.anyio
async def test_sync_and_async_object_store_share_token_cache_across_data_plane_and_sign(
    token_server: _MockTokenServer,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SyncObjectStore and AsyncObjectStore share token_cache across put, get, and IAM sign without probing ambient ADC."""
    pem_key = subprocess.check_output(
        ["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"],
        stderr=subprocess.DEVNULL,
        text=True,
    )
    ambient_sa_path = tmp_path / "ambient_sa.json"
    ambient_sa_path.write_text(
        json.dumps(
            {
                "type": "service_account",
                "project_id": "ambient-proj",
                "private_key_id": "ambient-kid",
                "private_key": pem_key,
                "client_email": "signer@test-proj.iam.gserviceaccount.com",
                "token_uri": "http://127.0.0.1:9/token",
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(ambient_sa_path))

    with pytest.raises(ImproperConfigurationError, match="token_cache"):
        SyncObjectStore("gs://b", token_cache=cast("Any", "not-a-cache"))
    with pytest.raises(ImproperConfigurationError, match="token_cache"):
        AsyncObjectStore("gs://b", token_cache=cast("Any", "not-a-cache"))

    adc_path = tmp_path / "shared_adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "shared-cid",
                "client_secret": "shared-csec",
                "refresh_token": "shared-rtok",
                "quota_project_id": "shared-qp",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )
    signing = SigningConfig(
        provider="gcs",
        bucket="b",
        service_account_email="signer@test-proj.iam.gserviceaccount.com",
        iam_endpoint=token_server.base_url,
        endpoint=token_server.base_url,
    )

    sync_cache = SyncGcpTokenCache(
        {"application_credentials": str(adc_path)},
        allow_ambient_adc=False,
    )
    sync_store = SyncObjectStore(
        "gs://b",
        options={"endpoint": token_server.base_url, "allow_http": "true"},
        signing=signing,
        token_cache=sync_cache,
    )
    sync_store.put("k", b"hi-sync")
    assert sync_store.get("k") == b"hi-sync"
    signed_sync = sync_store.sign("k", timestamp=1_700_000_000)
    assert signed_sync.startswith(f"{token_server.base_url}/b/k?")
    assert token_server.iam_calls == 1
    assert token_server.oauth_calls == 1
    assert sync_cache.generation == 1

    token_server.fail_next_sign_blob_401 = True
    signed_after_401 = sync_store.sign("k", timestamp=1_700_000_000)
    assert signed_after_401.startswith(f"{token_server.base_url}/b/k?")
    assert token_server.iam_calls == 3
    assert sync_cache.generation == 2
    assert token_server.oauth_calls == 2

    assert sync_store.get("k") == b"hi-sync"
    assert token_server.last_headers.get("authorization") == "Bearer mock-oauth-token-user-2"
    assert token_server.last_headers.get("x-goog-user-project") == "shared-qp"
    assert token_server.oauth_calls == 2

    async_cache = AsyncGcpTokenCache(
        {"application_credentials": str(adc_path)},
        allow_ambient_adc=False,
    )
    async_store = AsyncObjectStore(
        "gs://b",
        options={"endpoint": token_server.base_url, "allow_http": "true"},
        signing=signing,
        token_cache=async_cache,
    )

    await async_store.put("k", b"hi-async")
    assert await async_store.get("k") == b"hi-async"
    signed_async = await async_store.sign("k", timestamp=1_700_000_000)
    assert signed_async.startswith(f"{token_server.base_url}/b/k?")
    assert token_server.iam_calls == 4
    assert async_cache.generation == 1
    assert token_server.oauth_calls == 3

    token_server.fail_next_sign_blob_401 = True
    await async_store.sign("k", timestamp=1_700_000_000)
    assert token_server.iam_calls == 6
    assert async_cache.generation == 2
    assert token_server.oauth_calls == 4

    assert await async_store.get("k") == b"hi-async"
    assert token_server.last_headers.get("authorization") == "Bearer mock-oauth-token-user-4"
    assert token_server.oauth_calls == 4


@pytest.mark.anyio
async def test_gcs_config_to_url_and_options_is_non_blocking_and_preserves_env(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify GCSConfig and ObjectStore construction inside an active loop performs zero network I/O and leaves os.environ intact."""
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.delenv("NO_PROXY", raising=False)
    monkeypatch.delenv("no_proxy", raising=False)
    adc_path = tmp_path / "source_adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "cid",
                "client_secret": "csec",
                "refresh_token": "rtok",
                "token_uri": "http://127.0.0.1:9/token",
            }
        ),
        encoding="utf-8",
    )
    env_snapshot = dict(os.environ)

    cfg = GCSConfig(
        bucket="b",
        application_credentials=str(adc_path),
        target_service_account="imp@p.iam.gserviceaccount.com",
        iam_endpoint="http://127.0.0.1:9",
        endpoint="http://127.0.0.1:9",
    )
    url, opts = cfg.to_url_and_options()
    assert url == "gs://b"
    assert opts["target_service_account"] == "imp@p.iam.gserviceaccount.com"
    assert opts["endpoint"] == "http://127.0.0.1:9"
    assert opts["allow_http"] == "true"
    assert "access_token" not in opts

    sync_store = SyncObjectStore(cfg)
    async_store = AsyncObjectStore(cfg)
    assert sync_store.scheme == "gs"
    assert async_store.scheme == "gs"
    assert dict(os.environ) == env_snapshot


def test_gcp_id_token_cache_storage_exports() -> None:
    """Verify GcpIdTokenSnapshot fields and repr redaction."""
    snap = GcpIdTokenSnapshot(
        id_token="mock-oidc-secret-token",
        audience="https://service-a.run.app",
        expires_at_unix_ms=1_900_000_000_000,
        generation=7,
    )
    assert snap.id_token == "mock-oidc-secret-token"
    assert snap.audience == "https://service-a.run.app"
    assert snap.expires_at_unix_ms == 1_900_000_000_000
    assert snap.generation == 7
    assert "mock-oidc-secret-token" not in repr(snap)
    assert "[REDACTED]" in repr(snap)


def test_gcs_config_to_token_cache_options_delegates_metadata_fallback(
    monkeypatch: pytest.MonkeyPatch,
    token_server: _MockTokenServer,
) -> None:
    """Verify GCSConfig.to_token_cache_options omits use_metadata_server while preserving ambient fallback."""
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.delenv("CLOUDSDK_CONFIG", raising=False)
    monkeypatch.delenv("GOOGLE_OAUTH_ACCESS_TOKEN", raising=False)
    monkeypatch.delenv("CLOUDSDK_AUTH_ACCESS_TOKEN", raising=False)
    monkeypatch.setenv("HOME", "/nonexistent-home-for-vertebra-test")
    monkeypatch.setenv("GCE_METADATA_HOST", f"127.0.0.1:{token_server.port}")

    cfg = GCSConfig(bucket="ambient-bucket")
    opts = cfg.to_token_cache_options()
    assert "use_metadata_server" not in opts

    snap = cfg.sync_token_cache().get_token()
    assert snap.access_token == "mock-oauth-token-meta-1"
    assert token_server.metadata_calls == 1

    with pytest.raises(ValueError, match="unable to configure GcpTokenCache from options"):
        cfg.sync_token_cache(allow_ambient_adc=False)


@pytest.mark.anyio
async def test_gcp_id_token_cache_sync_async_parity_and_redaction(
    monkeypatch: pytest.MonkeyPatch,
    token_server: _MockTokenServer,
) -> None:
    """Verify sync/async ID token parity, shared generation via to_async/to_sync, invalidation, and repr redaction."""
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.delenv("CLOUDSDK_CONFIG", raising=False)
    monkeypatch.delenv("GOOGLE_OAUTH_ACCESS_TOKEN", raising=False)
    monkeypatch.delenv("CLOUDSDK_AUTH_ACCESS_TOKEN", raising=False)
    monkeypatch.setenv("HOME", "/nonexistent-home-for-vertebra-test")
    monkeypatch.setenv("GCE_METADATA_HOST", f"127.0.0.1:{token_server.port}")

    audience = "https://service-a.run.app"
    sync_cache = SyncGcpIdTokenCache()
    async_cache = sync_cache.to_async()
    assert sync_cache.refresh_skew_ms == 300_000
    assert async_cache.refresh_skew_ms == 300_000
    assert sync_cache.needs_refresh(audience) is True

    snap1 = sync_cache.get_token(audience)
    assert snap1.audience == audience
    assert snap1.generation == 1
    assert sync_cache.generation == 1
    assert async_cache.generation == 1
    assert sync_cache.needs_refresh(audience) is False
    assert snap1.id_token not in repr(snap1)
    assert "[REDACTED]" in repr(snap1)
    assert token_server.metadata_id_calls == 1

    snap2 = await async_cache.get_token(audience)
    assert snap2.id_token == snap1.id_token
    assert snap2.generation == 1
    assert token_server.metadata_id_calls == 1

    sync_cache.invalidate(audience, 999)
    assert sync_cache.needs_refresh(audience) is False

    sync_cache.invalidate(audience, snap1.generation)
    assert async_cache.needs_refresh(audience) is True

    snap3 = await async_cache.to_sync().to_async().get_token(audience)
    assert snap3.generation == 2
    assert sync_cache.generation == 2
    assert token_server.metadata_id_calls == 2

    snap4 = sync_cache.get_token(audience, force_refresh=True)
    assert snap4.generation == 3
    assert token_server.metadata_id_calls == 3


@pytest.mark.anyio
async def test_gcp_id_token_cache_authorized_user_adc_and_errors(
    token_server: _MockTokenServer,
    tmp_path: Path,
) -> None:
    """Verify authorized_user ADC supports client_id audience without scope and rejects other audiences or missing id_token."""
    adc_path = tmp_path / "user_adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "authorized_user",
                "client_id": "user-client-id",
                "client_secret": "user-client-secret",
                "refresh_token": "user-refresh-token",
                "token_uri": f"{token_server.base_url}/token",
            }
        ),
        encoding="utf-8",
    )

    cache = SyncGcpIdTokenCache({"application_credentials_path": str(adc_path)}, allow_ambient_adc=False)

    with pytest.raises(GoogleCloudAuthError, match="client_id"):
        cache.get_token("https://cloud-run-service.run.app")
    assert token_server.oauth_calls == 0

    snap = cache.get_token("user-client-id")
    assert snap.audience == "user-client-id"
    assert snap.generation == 1
    assert token_server.oauth_calls == 1
    assert "scope" not in token_server.last_token_form

    token_server.omit_id_token = True
    async_cache = AsyncGcpIdTokenCache({"application_credentials_path": str(adc_path)}, allow_ambient_adc=False)
    with pytest.raises(GoogleCloudAuthError, match="id_token"):
        await async_cache.get_token("user-client-id")


@pytest.mark.anyio
@pytest.mark.parametrize("bad_audience", ["", "   ", "https://bad\n.run.app"])
async def test_gcp_id_token_cache_validation_and_upstream_errors(
    monkeypatch: pytest.MonkeyPatch,
    token_server: _MockTokenServer,
    bad_audience: str,
) -> None:
    """Verify invalid audience raises ValueError pre-network, static tokens are rejected, and metadata HTTP errors raise GoogleCloudAuthError."""
    with pytest.raises(ValueError, match="static"):
        SyncGcpIdTokenCache({"access_token": "mock-oauth-token"}, allow_ambient_adc=False)

    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    monkeypatch.delenv("CLOUDSDK_CONFIG", raising=False)
    monkeypatch.delenv("GOOGLE_OAUTH_ACCESS_TOKEN", raising=False)
    monkeypatch.delenv("CLOUDSDK_AUTH_ACCESS_TOKEN", raising=False)
    monkeypatch.setenv("HOME", "/nonexistent-home-for-vertebra-test")
    monkeypatch.setenv("GCE_METADATA_HOST", f"127.0.0.1:{token_server.port}")

    sync_cache = SyncGcpIdTokenCache()
    async_cache = sync_cache.to_async()

    with pytest.raises(ValueError):
        sync_cache.get_token(bad_audience)
    with pytest.raises(ValueError):
        async_cache.get_token(bad_audience)
    with pytest.raises(ValueError):
        sync_cache.needs_refresh(bad_audience)
    assert token_server.metadata_id_calls == 0

    token_server.metadata_status = 500
    with pytest.raises(GoogleCloudAuthError, match="500"):
        await async_cache.get_token("https://failing-service.run.app")


@pytest.mark.parametrize("source_mode", ["file_text", "file_json", "url_json"])
@pytest.mark.parametrize("with_impersonation", [False, True])
def test_sync_gcp_token_cache_external_account_adc_proactive_refresh(
    token_server: _MockTokenServer,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source_mode: str,
    with_impersonation: bool,
) -> None:
    """Verify SyncGcpTokenCache exchanges external_account file/URL subject tokens via STS and optional impersonation."""
    token_server.expires_in = 10
    token_server.expected_oidc_header = ("X-OIDC-Auth", "test-token-placeholder-hdr")
    token_server.oidc_subject_token = "test-token-placeholder-url-1"

    credential_source: dict[str, Any]
    if source_mode == "file_text":
        tok_file = tmp_path / "oidc-subject.txt"
        tok_file.write_text("test-token-placeholder-file-text\n", encoding="utf-8")
        credential_source = {"file": str(tok_file), "format": {"type": "text"}}
    elif source_mode == "file_json":
        tok_file = tmp_path / "oidc-subject.json"
        tok_file.write_text(json.dumps({"id_token": "test-token-placeholder-file-json"}), encoding="utf-8")
        credential_source = {
            "file": str(tok_file),
            "format": {"type": "json", "subject_token_field_name": "id_token"},
        }
    else:
        credential_source = {
            "url": f"{token_server.base_url}/oidc-token",
            "headers": {"X-OIDC-Auth": "test-token-placeholder-hdr"},
            "format": {"type": "json", "subject_token_field_name": "access_token"},
        }

    adc_payload: dict[str, Any] = {
        "type": "external_account",
        "audience": "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr",
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "token_url": f"{token_server.base_url}/sts/token",
        "quota_project_id": "wif-py-quota",
        "credential_source": credential_source,
    }
    if with_impersonation:
        adc_payload["service_account_impersonation_url"] = (
            f"{token_server.base_url}/v1/projects/-/serviceAccounts/wif@proj.iam.gserviceaccount.com:generateAccessToken"
        )

    adc_path = tmp_path / "external_account_adc.json"
    adc_path.write_text(json.dumps(adc_payload), encoding="utf-8")
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(adc_path))

    cache = SyncGcpTokenCache({"refresh_skew_ms": "60000"})
    snap1 = cache.get_token()
    assert snap1.generation == 1
    assert snap1.quota_project_id == "wif-py-quota"
    assert token_server.sts_calls == 1
    assert token_server.last_sts_form["grant_type"] == ["urn:ietf:params:oauth:grant-type:token-exchange"]
    if with_impersonation:
        assert snap1.access_token == "mock-oauth-token-impersonated-1"
        assert token_server.iam_calls == 1
    else:
        assert snap1.access_token == "mock-sts-token-1"
        assert cache.needs_refresh() is True
        snap2 = cache.get_token()
        assert snap2.generation == 2
        assert snap2.access_token == "mock-sts-token-2"
        assert token_server.sts_calls == 2

    if source_mode == "url_json":
        assert token_server.oidc_url_calls >= 1


@pytest.mark.anyio
@pytest.mark.parametrize("source_mode", ["file_text", "url_json"])
async def test_async_gcp_token_cache_external_account_adc_refresh_and_executable_rejection(
    token_server: _MockTokenServer,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source_mode: str,
) -> None:
    """Verify AsyncGcpTokenCache exchanges external_account credentials via ambient ADC and rejects executable sources."""
    token_server.expected_oidc_header = ("Metadata", "true")
    token_server.oidc_subject_token = "test-token-placeholder-async-url"

    if source_mode == "file_text":
        tok_file = tmp_path / "async-oidc.txt"
        tok_file.write_text("test-token-placeholder-async-file\n", encoding="utf-8")
        credential_source: dict[str, Any] = {"file": str(tok_file)}
    else:
        credential_source = {
            "url": f"{token_server.base_url}/oidc-token",
            "headers": {"Metadata": "true"},
            "format": {"type": "json", "subject_token_field_name": "access_token"},
        }

    adc_path = tmp_path / "async_external_account.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "external_account",
                "audience": "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr",
                "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                "token_url": f"{token_server.base_url}/sts/token",
                "credential_source": credential_source,
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(adc_path))

    async_cache = AsyncGcpTokenCache()
    snap1 = await async_cache.get_token()
    assert snap1.access_token == "mock-sts-token-1"
    assert snap1.generation == 1
    assert token_server.sts_calls == 1

    snap2 = await async_cache.get_token(force_refresh=True)
    assert snap2.access_token == "mock-sts-token-2"
    assert snap2.generation == 2
    assert token_server.sts_calls == 2

    exec_adc_path = tmp_path / "executable_external_account.json"
    exec_adc_path.write_text(
        json.dumps(
            {
                "type": "external_account",
                "audience": "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr",
                "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                "token_url": f"{token_server.base_url}/sts/token",
                "credential_source": {"executable": {"command": "/bin/echo nope"}},
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises((GoogleCloudAuthError, ValueError, RuntimeError)):
        SyncGcpTokenCache({"application_credentials": str(exec_adc_path)}, allow_ambient_adc=False)


@pytest.mark.parametrize(
    ("use_config", "option_key", "option_kind"),
    [
        (True, "service_account_key", "malformed_json"),
        (False, "service_account_key", "malformed_json"),
        (True, "service_account_path", "missing_path"),
        (False, "service_account_path", "missing_path"),
        (True, "application_credentials", "missing_path"),
        (False, "application_credentials", "missing_path"),
        (False, "application_credentials_path", "missing_path"),
        (True, "application_credentials", "malformed_file"),
        (False, "service_account_key", "blank_value"),
    ],
)
def test_object_store_explicit_gcs_credentials_fail_closed(
    tmp_path: Path,
    use_config: bool,
    option_key: str,
    option_kind: str,
) -> None:
    """SyncObjectStore and AsyncObjectStore raise ImproperConfigurationError on invalid explicit GCS credentials."""
    if option_kind == "malformed_json":
        value = "{not-valid-service-account-json"
    elif option_kind == "missing_path":
        value = str(tmp_path / "does-not-exist-credentials.json")
    elif option_kind == "malformed_file":
        bad_file = tmp_path / "malformed_adc.json"
        bad_file.write_text("{broken-json", encoding="utf-8")
        value = str(bad_file)
    else:
        value = "   "

    if use_config:
        cfg_kwargs: dict[str, Any] = {"bucket": "fail-closed-bucket", option_key: value}
        target: str | GCSConfig = GCSConfig(**cfg_kwargs)
        options: dict[str, str] | None = None
    else:
        target = "gs://fail-closed-bucket"
        options = {option_key: value}

    with pytest.raises(ImproperConfigurationError):
        SyncObjectStore(target, options=options)
    with pytest.raises(ImproperConfigurationError):
        AsyncObjectStore(target, options=options)


def test_object_store_ambient_gcs_probe_suppresses_missing_adc(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ambient ADC auto-probing stays non-fatal when no explicit GCS credential option is supplied."""
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(tmp_path / "missing-ambient-adc.json"))
    sync_store = SyncObjectStore("gs://ambient-probe-bucket")
    async_store = AsyncObjectStore("gs://ambient-probe-bucket")
    try:
        assert sync_store.url == "gs://ambient-probe-bucket"
        assert async_store.url == "gs://ambient-probe-bucket"
        assert isinstance(sync_store.token_cache, native_core_mod.SyncGcpTokenCache)
        assert isinstance(async_store.token_cache, CoreAsyncGcpTokenCache)
    finally:
        sync_store.close()
        async_store.close()


@pytest.mark.parametrize("use_async", [False, True])
def test_impersonated_service_account_adc_metadata_and_refresh(
    token_server: _MockTokenServer,
    tmp_path: Path,
    use_async: bool,
) -> None:
    """Verify impersonated_service_account ADC files mint tokens and expose identity metadata."""
    target_sa = "target-runner@test-proj.iam.gserviceaccount.com"
    adc_path = tmp_path / "impersonated_adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "impersonated_service_account",
                "service_account_impersonation_url": (
                    f"{token_server.base_url}/v1/projects/-/serviceAccounts/{target_sa}:generateAccessToken"
                ),
                "delegates": ["hop1@test-proj.iam.gserviceaccount.com"],
                "quota_project_id": "billing-proj",
                "project_id": "workload-proj",
                "source_credentials": {
                    "type": "authorized_user",
                    "client_id": "cid",
                    "client_secret": "csec",
                    "refresh_token": "rtok",
                    "token_uri": f"{token_server.base_url}/token",
                },
            }
        ),
        encoding="utf-8",
    )

    cfg = GCSConfig(bucket="test-bucket", application_credentials=str(adc_path))
    extracted_email, extracted_pem = cfg.extract_service_account_identity()
    assert extracted_email == target_sa
    assert extracted_pem is None

    if use_async:
        async_cache = cfg.async_token_cache(allow_ambient_adc=False)
        assert async_cache.project_id == "workload-proj"
        assert async_cache.quota_project_id == "billing-proj"
        assert async_cache.target_service_account == target_sa
        assert async_cache.principal == target_sa
        assert async_cache.service_account_email == target_sa
        assert async_cache.has_service_account_key is False

        async def _get_async_token() -> Any:
            return await async_cache.get_token()

        snap = asyncio.run(_get_async_token())
    else:
        sync_cache = cfg.sync_token_cache(allow_ambient_adc=False)
        assert sync_cache.project_id == "workload-proj"
        assert sync_cache.quota_project_id == "billing-proj"
        assert sync_cache.target_service_account == target_sa
        assert sync_cache.principal == target_sa
        assert sync_cache.service_account_email == target_sa
        assert sync_cache.has_service_account_key is False
        snap = sync_cache.get_token()

    assert snap.access_token == "mock-oauth-token-impersonated-1"
    assert snap.quota_project_id == "billing-proj"
    assert token_server.oauth_calls == 1
    assert token_server.iam_calls == 1


def test_impersonated_service_account_adc_target_collapse_and_conflict(
    token_server: _MockTokenServer,
    tmp_path: Path,
) -> None:
    """Matching target_service_account collapses to one IAM hop; conflicting target fails loud."""
    target_sa = "target-runner@test-proj.iam.gserviceaccount.com"
    adc_path = tmp_path / "impersonated_adc.json"
    adc_path.write_text(
        json.dumps(
            {
                "type": "impersonated_service_account",
                "service_account_impersonation_url": (
                    f"{token_server.base_url}/v1/projects/-/serviceAccounts/{target_sa}:generateAccessToken"
                ),
                "quota_project_id": "billing-proj",
                "source_credentials": {
                    "type": "authorized_user",
                    "client_id": "cid",
                    "client_secret": "csec",
                    "refresh_token": "rtok",
                    "token_uri": f"{token_server.base_url}/token",
                },
            }
        ),
        encoding="utf-8",
    )

    collapsed_cfg = GCSConfig(
        bucket="test-bucket",
        application_credentials=str(adc_path),
        target_service_account=target_sa.upper(),
    )
    collapsed_cache = collapsed_cfg.sync_token_cache(allow_ambient_adc=False)
    snap = collapsed_cache.get_token()
    assert snap.access_token == "mock-oauth-token-impersonated-1"
    assert token_server.iam_calls == 1

    conflicting_cfg = GCSConfig(
        bucket="test-bucket",
        application_credentials=str(adc_path),
        target_service_account="other-sa@test-proj.iam.gserviceaccount.com",
    )
    with pytest.raises(ValueError, match="target-runner@test-proj.iam.gserviceaccount.com"):
        conflicting_cfg.sync_token_cache(allow_ambient_adc=False)
