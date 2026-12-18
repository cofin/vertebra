"""Unit tests for AWS IAM and Azure Entra token providers, credential chains, and RDS CA PEM."""

import asyncio
import contextlib
import hashlib
import hmac
import shlex
import ssl
import sys
import threading
import urllib.error
import urllib.request
from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, urlsplit

import anyio
import pytest

from vertebra._vertebra import (
    aws_rds_root_ca_pem,
)
from vertebra.db.adapters.mysql import MySQLConfig, SyncMySQLDriver
from vertebra.db.adapters.postgres import PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.cloud import (
    AZURE_MSSQL_SCOPE,
    AZURE_MYSQL_SCOPE,
    AZURE_POSTGRES_SCOPE,
    AZURE_REDIS_SCOPE,
    AWSAuroraDSQLIAMTokenProvider,
    AWSRDSIAMTokenProvider,
    AzureEntraTokenProvider,
    DatabaseTokenProvider,
)
from vertebra.db.cloud._common import (
    _CredentialResponseRejectedError,
    _read_credential_response,
    is_loopback_host,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json_bytes


def _expected_sigv4_signature(
    *,
    host_header: str,
    region: str,
    service: str,
    secret_access_key: str,
    amz_date: str,
    query_pairs: dict[str, list[str]],
) -> str:
    """Independently compute the expected AWS SigV4 presigned query signature."""
    date_stamp = amz_date[:8]
    canonical_items = sorted(
        (quote(k, safe="-._~"), quote(v[0], safe="-._~")) for k, v in query_pairs.items() if k != "X-Amz-Signature"
    )
    canonical_query = "&".join(f"{k}={v}" for k, v in canonical_items)
    payload_hash = hashlib.sha256(b"").hexdigest()
    canonical_request = f"GET\n/\n{canonical_query}\nhost:{host_header}\n\nhost\n{payload_hash}"
    hashed_request = hashlib.sha256(canonical_request.encode("utf-8")).hexdigest()
    scope = f"{date_stamp}/{region}/{service}/aws4_request"
    string_to_sign = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashed_request}"
    k_date = hmac.new(f"AWS4{secret_access_key}".encode(), date_stamp.encode("utf-8"), hashlib.sha256).digest()
    k_region = hmac.new(k_date, region.encode("utf-8"), hashlib.sha256).digest()
    k_service = hmac.new(k_region, service.encode("utf-8"), hashlib.sha256).digest()
    k_signing = hmac.new(k_service, b"aws4_request", hashlib.sha256).digest()
    return hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()


@pytest.mark.parametrize(
    ("endpoint_host", "session_token", "expected_authority"),
    [
        ("db.example.us-east-1.rds.amazonaws.com", None, "db.example.us-east-1.rds.amazonaws.com:5432"),
        (
            "https://db.example.us-east-1.rds.amazonaws.com/",
            "test-token-placeholder",
            "db.example.us-east-1.rds.amazonaws.com:5432",
        ),
    ],
)
def test_aws_rds_iam_token_provider_signing_and_scheme_stripping(
    endpoint_host: str,
    session_token: str | None,
    expected_authority: str,
) -> None:
    """Verify RDS IAM SigV4 presigned query token format, optional STS token, and repr redaction."""
    fixed_ts = 1_794_873_600.0
    access_key = "test-access-key-placeholder"
    secret_key = "test-secret-access-key-placeholder"
    provider = AWSRDSIAMTokenProvider(
        endpoint_host=endpoint_host,
        port=5432,
        region="us-east-1",
        username="iam_user",
        access_key_id=access_key,
        secret_access_key=secret_key,
        session_token=session_token,
        clock=lambda: fixed_ts,
    )
    assert isinstance(provider, DatabaseTokenProvider)
    rendered = repr(provider)
    assert rendered.startswith("AWSRDSIAMTokenProvider(")
    assert access_key not in rendered
    assert secret_key not in rendered
    if session_token is not None:
        assert session_token not in rendered

    token = provider.resolve_sync()
    assert not token.startswith("https://")
    assert not token.startswith("http://")
    parsed = urlsplit(f"https://{token}")
    assert parsed.netloc == expected_authority
    assert parsed.path == "/"
    qs = parse_qs(parsed.query, keep_blank_values=True)
    assert qs["Action"] == ["connect"]
    assert qs["DBUser"] == ["iam_user"]
    assert qs["X-Amz-Algorithm"] == ["AWS4-HMAC-SHA256"]
    assert qs["X-Amz-Expires"] == ["900"]
    assert qs["X-Amz-SignedHeaders"] == ["host"]
    amz_date = qs["X-Amz-Date"][0]
    assert qs["X-Amz-Credential"] == [f"{access_key}/{amz_date[:8]}/us-east-1/rds-db/aws4_request"]
    if session_token is not None:
        assert qs["X-Amz-Security-Token"] == [session_token]
    else:
        assert "X-Amz-Security-Token" not in qs

    expected_sig = _expected_sigv4_signature(
        host_header=expected_authority,
        region="us-east-1",
        service="rds-db",
        secret_access_key=secret_key,
        amz_date=amz_date,
        query_pairs=qs,
    )
    assert qs["X-Amz-Signature"] == [expected_sig]


@pytest.mark.anyio
async def test_aws_iam_token_provider_caching_refresh_and_env_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify fake-clock pre-expiry refresh, force_refresh, invalidate, and env credentials."""
    now = [1000.0]
    minted_calls = 0

    def _custom_signer(*, now_ts: float, endpoint_host: str, port: int) -> str:
        nonlocal minted_calls
        minted_calls += 1
        return f"https://{endpoint_host}:{port}/?Action=connect&call={minted_calls}&ts={int(now_ts)}"

    provider = AWSRDSIAMTokenProvider(
        endpoint_host="db.internal",
        port=5432,
        region="us-west-2",
        username="app_user",
        refresh_margin_seconds=60.0,
        token_ttl_seconds=900,
        clock=lambda: now[0],
        signer=_custom_signer,
    )

    first = provider.resolve_sync()
    assert first == "db.internal:5432/?Action=connect&call=1&ts=1000"
    assert minted_calls == 1

    now[0] = 1839.0
    assert provider.resolve_sync() == first
    assert minted_calls == 1

    now[0] = 1840.0
    refreshed = provider.resolve_sync()
    assert refreshed == "db.internal:5432/?Action=connect&call=2&ts=1840"
    assert minted_calls == 2

    forced = provider.resolve_sync(force_refresh=True)
    assert forced == "db.internal:5432/?Action=connect&call=3&ts=1840"
    assert minted_calls == 3

    provider.invalidate()
    async_token = await provider.resolve_async()
    assert async_token == "db.internal:5432/?Action=connect&call=4&ts=1840"
    assert minted_calls == 4

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIATESTENV12345")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test-env-secret-placeholder")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "test-env-session-placeholder")
    env_provider = AWSRDSIAMTokenProvider(
        endpoint_host="db.env.internal",
        region="eu-west-1",
        username="env_user",
        clock=lambda: 1_794_873_600.0,
    )
    env_token = env_provider.resolve_sync()
    env_qs = parse_qs(urlsplit(f"https://{env_token}").query)
    assert env_qs["X-Amz-Security-Token"] == ["test-env-session-placeholder"]
    assert env_qs["DBUser"] == ["env_user"]


@pytest.mark.parametrize(
    ("admin", "expected_action"),
    [
        (False, "DbConnect"),
        (True, "DbConnectAdmin"),
    ],
)
def test_aws_aurora_dsql_iam_token_provider_actions_and_signing(
    admin: bool,
    expected_action: str,
) -> None:
    """Verify Aurora DSQL SigV4 token signing for DbConnect and DbConnectAdmin actions."""
    fixed_ts = 1_794_873_600.0
    access_key = "AKIADSQLKEY12345"
    secret_key = "test-dsql-secret-placeholder"
    provider = AWSAuroraDSQLIAMTokenProvider(
        hostname="https://example.dsql.us-east-1.on.aws/",
        region="us-east-1",
        admin=admin,
        access_key_id=access_key,
        secret_access_key=secret_key,
        session_token="test-token-placeholder",
        clock=lambda: fixed_ts,
    )
    rendered = repr(provider)
    assert rendered.startswith("AWSAuroraDSQLIAMTokenProvider(")
    assert access_key not in rendered
    assert secret_key not in rendered
    assert "test-token-placeholder" not in rendered

    token = provider.resolve_sync()
    assert not token.startswith("https://")
    parsed = urlsplit(f"https://{token}")
    assert parsed.netloc == "example.dsql.us-east-1.on.aws"
    qs = parse_qs(parsed.query)
    assert qs["Action"] == [expected_action]
    assert "DBUser" not in qs
    assert qs["X-Amz-Expires"] == ["900"]
    assert qs["X-Amz-Security-Token"] == ["test-token-placeholder"]
    amz_date = qs["X-Amz-Date"][0]
    assert qs["X-Amz-Credential"] == [f"{access_key}/{amz_date[:8]}/us-east-1/dsql/aws4_request"]
    expected_sig = _expected_sigv4_signature(
        host_header="example.dsql.us-east-1.on.aws",
        region="us-east-1",
        service="dsql",
        secret_access_key=secret_key,
        amz_date=amz_date,
        query_pairs=qs,
    )
    assert qs["X-Amz-Signature"] == [expected_sig]


@pytest.mark.parametrize(
    ("factory", "kwargs"),
    [
        (AWSRDSIAMTokenProvider, {"endpoint_host": "", "region": "us-east-1", "username": "u"}),
        (AWSRDSIAMTokenProvider, {"endpoint_host": "db.local", "port": 0, "region": "us-east-1", "username": "u"}),
        (AWSRDSIAMTokenProvider, {"endpoint_host": "db.local", "region": "", "username": "u"}),
        (AWSRDSIAMTokenProvider, {"endpoint_host": "db.local", "region": "us-east-1", "username": ""}),
        (
            AWSRDSIAMTokenProvider,
            {"endpoint_host": "db.local", "region": "us-east-1", "username": "u", "token_ttl_seconds": 0},
        ),
        (
            AWSRDSIAMTokenProvider,
            {"endpoint_host": "db.local", "region": "us-east-1", "username": "u", "refresh_margin_seconds": -1.0},
        ),
        (
            AWSRDSIAMTokenProvider,
            {"endpoint_host": "db.local", "region": "us-east-1", "username": "u", "refresh_margin_seconds": 900.0},
        ),
        (AWSAuroraDSQLIAMTokenProvider, {"hostname": "", "region": "us-east-1"}),
        (AWSAuroraDSQLIAMTokenProvider, {"hostname": "c.dsql.on.aws", "region": ""}),
        (AWSAuroraDSQLIAMTokenProvider, {"hostname": "c.dsql.on.aws", "region": "us-east-1", "token_ttl_seconds": -5}),
    ],
)
def test_aws_iam_token_provider_validation_errors(
    factory: type[AWSRDSIAMTokenProvider] | type[AWSAuroraDSQLIAMTokenProvider],
    kwargs: dict[str, Any],
) -> None:
    """Verify invalid host, region, username, port, TTL, and refresh margin raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        factory(**kwargs)


@pytest.mark.anyio
async def test_aws_iam_token_provider_missing_credentials_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify missing AWS static/env keys and custom signer raise ImproperConfigurationError without unsigned tokens."""
    for env_key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(env_key, raising=False)

    rds_provider = AWSRDSIAMTokenProvider(
        endpoint_host="db.example.internal",
        region="us-east-1",
        username="iam_user",
    )
    with pytest.raises(ImproperConfigurationError):
        rds_provider.resolve_sync()
    with pytest.raises(ImproperConfigurationError):
        await rds_provider.resolve_async()

    dsql_provider = AWSAuroraDSQLIAMTokenProvider(
        hostname="cluster.dsql.us-east-1.on.aws",
        region="us-east-1",
    )
    with pytest.raises(ImproperConfigurationError):
        dsql_provider.resolve_sync()


@pytest.mark.parametrize(
    "engine_scope",
    [
        AZURE_POSTGRES_SCOPE,
        AZURE_MYSQL_SCOPE,
        AZURE_MSSQL_SCOPE,
        AZURE_REDIS_SCOPE,
    ],
)
def test_azure_entra_token_provider_default_scope_injection(engine_scope: str) -> None:
    """Verify AzureEntraTokenProvider.with_default_scope injects unset engine scopes and preserves explicit ones."""
    seen_scopes: list[str] = []

    def _fetch(scope: str) -> tuple[str, float]:
        seen_scopes.append(scope)
        return ("test-token-placeholder", 5000.0)

    unscoped = AzureEntraTokenProvider(fetcher=_fetch, clock=lambda: 1000.0)
    scoped = unscoped.with_default_scope(engine_scope)
    assert scoped.scope == engine_scope
    assert scoped.resolve_sync() == "test-token-placeholder"
    assert seen_scopes == [engine_scope]

    explicit_scope = "https://custom.database.windows.net/.default"
    explicit = AzureEntraTokenProvider(scope=explicit_scope, fetcher=_fetch, clock=lambda: 1000.0)
    preserved = explicit.with_default_scope(engine_scope)
    assert preserved is explicit
    assert preserved.scope == explicit_scope
    assert preserved.resolve_sync() == "test-token-placeholder"
    assert seen_scopes == [engine_scope, explicit_scope]


@pytest.mark.anyio
@pytest.mark.parametrize("auth_mode", ["client_credentials", "imds", "custom_fetcher"])
@pytest.mark.parametrize("exec_mode", ["sync", "async"])
async def test_azure_entra_token_provider_modes_and_pre_expiry_refresh(
    auth_mode: str,
    exec_mode: str,
) -> None:
    """Verify AzureEntraTokenProvider across client-credentials, IMDS, custom fetcher, and pre-expiry refresh."""
    now = [1000.0]
    recorded_requests: list[dict[str, Any]] = []
    issued_tokens: list[str] = []

    class _EntraHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length).decode("utf-8")
            form = parse_qs(raw_body, keep_blank_values=True)
            recorded_requests.append({"method": "POST", "path": self.path, "form": form})
            tok = f"test-token-placeholder-cc-{len(issued_tokens) + 1}"
            issued_tokens.append(tok)
            payload = encode_json_bytes({"token_type": "Bearer", "expires_in": 600, "access_token": tok})
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:
            parsed = urlsplit(self.path)
            qs = parse_qs(parsed.query, keep_blank_values=True)
            recorded_requests.append(
                {
                    "method": "GET",
                    "path": parsed.path,
                    "query": qs,
                    "metadata_header": self.headers.get("Metadata"),
                }
            )
            tok = f"test-token-placeholder-imds-{len(issued_tokens) + 1}"
            issued_tokens.append(tok)
            payload = encode_json_bytes({"access_token": tok, "expires_in": "600", "token_type": "Bearer"})
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server: ThreadingHTTPServer | None = None
    srv_thread: threading.Thread | None = None
    if auth_mode in {"client_credentials", "imds"}:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _EntraHandler)
        port = server.server_address[1]
        srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
        srv_thread.start()
    else:
        port = 0

    try:
        if auth_mode == "client_credentials":
            provider = AzureEntraTokenProvider(
                tenant_id="11111111-2222-3333-4444-555555555555",
                client_id="app-client-id",
                client_secret="test-client-secret-placeholder",
                scope=AZURE_POSTGRES_SCOPE,
                token_endpoint=f"http://127.0.0.1:{port}/oauth2/v2.0/token",
                refresh_margin_seconds=120.0,
                clock=lambda: now[0],
            )
        elif auth_mode == "imds":
            provider = AzureEntraTokenProvider(
                client_id="uami-client-id",
                scope=AZURE_POSTGRES_SCOPE,
                imds_endpoint=f"http://127.0.0.1:{port}/metadata/identity/oauth2/token",
                api_version="2019-08-01",
                refresh_margin_seconds=120.0,
                clock=lambda: now[0],
            )
        else:

            def _sync_fetcher(scope: str) -> dict[str, Any]:
                recorded_requests.append({"method": "FETCHER", "scope": scope})
                tok = f"test-token-placeholder-fetch-{len(issued_tokens) + 1}"
                issued_tokens.append(tok)
                return {"access_token": tok, "expires_in": 600}

            async def _async_fetcher(scope: str) -> dict[str, Any]:
                await anyio.sleep(0)
                return _sync_fetcher(scope)

            provider = AzureEntraTokenProvider(
                scope=AZURE_POSTGRES_SCOPE,
                refresh_margin_seconds=120.0,
                clock=lambda: now[0],
                fetcher=_async_fetcher if exec_mode == "async" else _sync_fetcher,
            )

        assert isinstance(provider, DatabaseTokenProvider)

        async def _resolve(*, force_refresh: bool = False) -> str:
            if exec_mode == "sync":
                return provider.resolve_sync(force_refresh=force_refresh)
            return await provider.resolve_async(force_refresh=force_refresh)

        first = await _resolve()
        assert first == issued_tokens[0]
        assert len(issued_tokens) == 1

        rendered = repr(provider)
        assert "test-client-secret-placeholder" not in rendered
        assert first not in rendered

        now[0] = 1479.0
        assert await _resolve() == first
        assert len(issued_tokens) == 1

        now[0] = 1480.0
        refreshed = await _resolve()
        assert refreshed == issued_tokens[1]
        assert refreshed != first
        assert len(issued_tokens) == 2

        forced = await _resolve(force_refresh=True)
        assert forced == issued_tokens[2]
        assert len(issued_tokens) == 3

        provider.invalidate()
        after_invalidate = await _resolve()
        assert after_invalidate == issued_tokens[3]
        assert len(issued_tokens) == 4

        if auth_mode == "client_credentials":
            req = recorded_requests[0]
            assert req["method"] == "POST"
            assert req["form"]["grant_type"] == ["client_credentials"]
            assert req["form"]["client_id"] == ["app-client-id"]
            assert req["form"]["client_secret"] == ["test-client-secret-placeholder"]
            assert req["form"]["scope"] == [AZURE_POSTGRES_SCOPE]
        elif auth_mode == "imds":
            req = recorded_requests[0]
            assert req["method"] == "GET"
            assert req["metadata_header"] == "true"
            assert req["query"]["api-version"] == ["2019-08-01"]
            assert req["query"]["resource"] == ["https://ossrdbms-aad.database.windows.net"]
            assert req["query"]["client_id"] == ["uami-client-id"]
        else:
            assert recorded_requests[0]["scope"] == AZURE_POSTGRES_SCOPE
    finally:
        if server is not None:
            server.shutdown()
            server.server_close()
        if srv_thread is not None:
            srv_thread.join(timeout=2.0)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"refresh_margin_seconds": -0.5, "scope": AZURE_POSTGRES_SCOPE},
        {"refresh_margin_seconds": float("nan"), "scope": AZURE_POSTGRES_SCOPE},
        {"tenant_id": "", "client_id": "cid", "client_secret": "test-token-placeholder", "scope": AZURE_POSTGRES_SCOPE},
        {
            "tenant_id": "../evil",
            "client_id": "cid",
            "client_secret": "test-token-placeholder",
            "scope": AZURE_POSTGRES_SCOPE,
        },
        {
            "tenant_id": "tenant/bad",
            "client_id": "cid",
            "client_secret": "test-token-placeholder",
            "scope": AZURE_POSTGRES_SCOPE,
        },
        {"client_id": "cid", "client_secret": "test-token-placeholder", "scope": AZURE_POSTGRES_SCOPE},
        {
            "tenant_id": "contoso.onmicrosoft.com",
            "client_secret": "test-token-placeholder",
            "scope": AZURE_POSTGRES_SCOPE,
        },
        {"scope": ""},
        {"imds_endpoint": "ftp://169.254.169.254/token"},
    ],
)
def test_azure_entra_token_provider_validation_errors(kwargs: dict[str, Any]) -> None:
    """Verify invalid refresh margin, tenant_id, client credentials, scope, and URL raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        AzureEntraTokenProvider(**kwargs)


def test_azure_entra_token_provider_missing_scope() -> None:
    """Verify unscoped Entra provider raises ImproperConfigurationError for sync resolution."""
    unscoped = AzureEntraTokenProvider(fetcher=lambda scope: ("test-token-placeholder", 5000.0))
    with pytest.raises(ImproperConfigurationError, match="scope"):
        unscoped.resolve_sync()


@pytest.mark.anyio
async def test_azure_entra_token_provider_missing_scope_async() -> None:
    """Verify unscoped Entra provider raises ImproperConfigurationError for async resolution."""
    unscoped = AzureEntraTokenProvider(fetcher=lambda scope: ("test-token-placeholder", 5000.0))
    with pytest.raises(ImproperConfigurationError, match="scope"):
        await unscoped.resolve_async()


@pytest.mark.parametrize(
    ("status_code", "response_body"),
    [
        (200, b"not-valid-json"),
        (200, encode_json_bytes(["unexpected-list"])),
        (200, encode_json_bytes({"expires_in": 300})),
        (200, encode_json_bytes({"access_token": "test-token-placeholder-secret", "expires_in": "bogus"})),
        (200, encode_json_bytes({"access_token": "test-token-placeholder-secret"})),
        (401, b'{"error":"invalid_client","secret":"test-client-secret-placeholder"}'),
    ],
)
def test_azure_entra_token_provider_malformed_json_errors_redact_secrets(
    status_code: int,
    response_body: bytes,
) -> None:
    """Verify malformed and error token JSON payloads fail loudly without leaking client secrets."""

    class _MalformedHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            self.rfile.read(length)
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response_body)))
            self.end_headers()
            self.wfile.write(response_body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _MalformedHandler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    try:
        provider = AzureEntraTokenProvider(
            tenant_id="contoso.onmicrosoft.com",
            client_id="cid",
            client_secret="test-client-secret-placeholder",
            scope=AZURE_POSTGRES_SCOPE,
            token_endpoint=f"http://127.0.0.1:{port}/token",
        )
        with pytest.raises(ImproperConfigurationError) as exc_info:
            provider.resolve_sync()
        err_text = str(exc_info.value)
        assert "test-client-secret-placeholder" not in err_text
        assert "test-token-placeholder-secret" not in err_text
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)


def test_aws_rds_root_ca_pem_loads_into_ssl_context() -> None:
    """Verify bundled AWS RDS Global Root CA PEM loads cleanly into ssl.SSLContext."""
    pem = aws_rds_root_ca_pem()
    assert pem.startswith("-----BEGIN CERTIFICATE-----")
    assert pem.count("-----BEGIN CERTIFICATE-----") >= 3

    ctx = ssl.create_default_context(cadata=pem)
    certs = ctx.get_ca_certs()
    assert len(certs) >= 3
    common_names: set[str] = set()
    for cert in certs:
        subject = cert.get("subject", ())
        if isinstance(subject, tuple):
            for rdn in subject:
                if isinstance(rdn, tuple):
                    for pair in rdn:
                        if isinstance(pair, tuple) and pair[0] == "commonName":
                            common_names.add(str(pair[1]))
    assert any("2019" in cn or "Root CA" in cn for cn in common_names)
    assert any("RSA2048 G1" in cn for cn in common_names)
    assert any("ECC384 G1" in cn for cn in common_names)


def _clear_ambient_cloud_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clear ambient AWS, Azure, and HTTP proxy variables for isolated credential-chain tests."""
    for env_key in (
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_SHARED_CREDENTIALS_FILE",
        "AWS_CONFIG_FILE",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_ROLE_ARN",
        "AWS_ROLE_SESSION_NAME",
        "AWS_ENDPOINT_URL_STS",
        "AWS_ENDPOINT_URL_SSO",
        "AWS_ENDPOINT_URL",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
        "AWS_CONTAINER_AUTHORIZATION_TOKEN",
        "AWS_EC2_METADATA_DISABLED",
        "AWS_EC2_METADATA_SERVICE_ENDPOINT",
        "AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE",
        "AZURE_TENANT_ID",
        "AZURE_CLIENT_ID",
        "AZURE_CLIENT_SECRET",
        "AZURE_FEDERATED_TOKEN_FILE",
        "AZURE_AUTHORITY_HOST",
        "IDENTITY_ENDPOINT",
        "IDENTITY_HEADER",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "http_proxy",
        "https_proxy",
    ):
        monkeypatch.delenv(env_key, raising=False)


@pytest.mark.parametrize(
    ("provider_kind", "token_ttl_seconds", "refresh_margin_seconds", "should_succeed"),
    [
        ("rds", 900, 60.0, True),
        ("rds", 901, 60.0, False),
        ("rds", 0, 0.0, False),
        ("dsql", 900, 60.0, True),
        ("dsql", 86_400, 120.0, True),
        ("dsql", 604_800, 300.0, True),
        ("dsql", 604_801, 300.0, False),
        ("dsql", 0, 0.0, False),
    ],
)
def test_aws_rds_and_dsql_ttl_bounds_and_ambient_region_fallback(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    provider_kind: str,
    token_ttl_seconds: int,
    refresh_margin_seconds: float,
    should_succeed: bool,
) -> None:
    """Verify RDS (<=900s) vs DSQL (<=604800s) TTL ceilings, DBUser omission on DSQL, and ambient region fallback."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "missing-credentials"))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "missing-config"))
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")

    def _build() -> AWSRDSIAMTokenProvider | AWSAuroraDSQLIAMTokenProvider:
        if provider_kind == "rds":
            return AWSRDSIAMTokenProvider(
                endpoint_host="rds.internal",
                username="app_user",
                access_key_id="AKIATESTPLACEHOLDER",
                secret_access_key="test-token-placeholder-secret",
                token_ttl_seconds=token_ttl_seconds,
                refresh_margin_seconds=refresh_margin_seconds,
                clock=lambda: 1_794_873_600.0,
            )
        return AWSAuroraDSQLIAMTokenProvider(
            hostname="cluster.dsql.us-west-2.on.aws",
            admin=True,
            access_key_id="AKIATESTPLACEHOLDER",
            secret_access_key="test-token-placeholder-secret",
            token_ttl_seconds=token_ttl_seconds,
            refresh_margin_seconds=refresh_margin_seconds,
            clock=lambda: 1_794_873_600.0,
        )

    if not should_succeed:
        with pytest.raises(ImproperConfigurationError):
            _build()
        return

    provider = _build()
    assert provider.region == "us-west-2"
    signed = provider.resolve_sync()
    qs = parse_qs(urlsplit(f"https://{signed}").query)
    assert qs["X-Amz-Expires"] == [str(token_ttl_seconds)]
    assert f"us-west-2/{'rds-db' if provider_kind == 'rds' else 'dsql'}/aws4_request" in qs["X-Amz-Credential"][0]
    if provider_kind == "rds":
        assert qs["Action"] == ["connect"]
        assert qs["DBUser"] == ["app_user"]
    else:
        assert qs["Action"] == ["DbConnectAdmin"]
        assert "DBUser" not in qs


@pytest.mark.anyio
@pytest.mark.parametrize("exec_mode", ["sync", "async"])
@pytest.mark.parametrize("profile_name", ["default", "analytics"])
async def test_aws_shared_credentials_and_config_profiles_and_precedence(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    exec_mode: str,
    profile_name: str,
) -> None:
    """Verify ~/.aws/credentials + ~/.aws/config profile parsing, % escaping, and explicit/env precedence."""
    _clear_ambient_cloud_env(monkeypatch)
    creds_file = tmp_path / "credentials"
    config_file = tmp_path / "config"
    creds_file.write_text(
        "[default]\n"
        "aws_access_key_id = AKIADEFAULTPROF\n"
        "aws_secret_access_key = test-token-placeholder-default-sk\n"
        "aws_session_token = test-token-placeholder-default%25sess\n\n"
        "[analytics]\n"
        "aws_access_key_id = AKIAANALYTICSPROF\n"
        "aws_secret_access_key = test-token-placeholder-analytics-sk\n"
        "aws_session_token = test-token-placeholder-analytics%25sess\n",
        encoding="utf-8",
    )
    config_file.write_text(
        "[default]\n"
        "region = us-east-2\n\n"
        "[profile analytics]\n"
        "region = eu-central-1\n"
        "aws_access_key_id = AKIACONFIGFALLBACK\n"
        "aws_secret_access_key = test-token-placeholder-overridden\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(creds_file))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config_file))
    if profile_name != "default":
        monkeypatch.setenv("AWS_PROFILE", profile_name)

    provider = AWSRDSIAMTokenProvider(
        endpoint_host="db.profile.internal",
        username="iam_reader",
        clock=lambda: 1_794_873_600.0,
    )
    expected_region = "us-east-2" if profile_name == "default" else "eu-central-1"
    expected_ak = "AKIADEFAULTPROF" if profile_name == "default" else "AKIAANALYTICSPROF"
    expected_sess = (
        "test-token-placeholder-default%25sess"
        if profile_name == "default"
        else "test-token-placeholder-analytics%25sess"
    )
    assert provider.region == expected_region

    token = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()
    qs = parse_qs(urlsplit(f"https://{token}").query)
    assert qs["X-Amz-Credential"][0].startswith(f"{expected_ak}/")
    assert f"/{expected_region}/rds-db/aws4_request" in qs["X-Amz-Credential"][0]
    assert qs["X-Amz-Security-Token"] == [expected_sess]

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAENVOVERRIDE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test-token-placeholder-env-sk")
    provider.invalidate()
    env_token = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()
    env_qs = parse_qs(urlsplit(f"https://{env_token}").query)
    assert env_qs["X-Amz-Credential"][0].startswith("AKIAENVOVERRIDE/")

    explicit_provider = AWSRDSIAMTokenProvider(
        endpoint_host="db.profile.internal",
        username="iam_reader",
        region="ap-south-1",
        access_key_id="AKIAEXPLICIT",
        secret_access_key="test-token-placeholder-explicit-sk",
        clock=lambda: 1_794_873_600.0,
    )
    exp_token = explicit_provider.resolve_sync() if exec_mode == "sync" else await explicit_provider.resolve_async()
    exp_qs = parse_qs(urlsplit(f"https://{exp_token}").query)
    assert exp_qs["X-Amz-Credential"][0].startswith("AKIAEXPLICIT/")


@pytest.mark.anyio
@pytest.mark.parametrize("exec_mode", ["sync", "async"])
@pytest.mark.parametrize("provider_kind", ["rds", "dsql"])
async def test_aws_web_identity_sts_rotation_expiry_clamping_and_off_loop_async(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    exec_mode: str,
    provider_kind: str,
) -> None:
    """Verify STS WebIdentity XML parsing, fresh JWT re-read, credential expiry clamping, and off-loop async I/O."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "no-config"))
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")

    jwt_path = tmp_path / "web-identity-token.jwt"
    jwt_path.write_text("test-token-placeholder-jwt-v1\n", encoding="utf-8")

    now = [1_794_873_600.0]
    cred_exp_epoch = now[0] + 200.0
    cred_exp_iso = datetime.fromtimestamp(cred_exp_epoch, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    sts_calls: list[dict[str, Any]] = []

    class _StsHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            form = parse_qs(self.rfile.read(length).decode("utf-8"), keep_blank_values=True)
            call_num = len(sts_calls) + 1
            sts_calls.append(
                {
                    "form": form,
                    "thread_id": threading.get_ident(),
                }
            )
            xml_body = (
                '<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
                "<AssumeRoleWithWebIdentityResult>"
                "<Credentials>"
                f"<AccessKeyId>ASIAWEBIDCALL{call_num}</AccessKeyId>"
                "<SecretAccessKey>test-token-placeholder-sts-secret</SecretAccessKey>"
                f"<SessionToken>test-token-placeholder-sts-sess-{call_num}</SessionToken>"
                f"<Expiration>{cred_exp_iso}</Expiration>"
                "</Credentials>"
                "</AssumeRoleWithWebIdentityResult>"
                "</AssumeRoleWithWebIdentityResponse>"
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/xml")
            self.send_header("Content-Length", str(len(xml_body)))
            self.end_headers()
            self.wfile.write(xml_body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _StsHandler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    try:
        monkeypatch.setenv("AWS_REGION", "us-east-1")
        monkeypatch.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(jwt_path))
        monkeypatch.setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/vertebra-db-role")
        monkeypatch.setenv("AWS_ENDPOINT_URL_STS", f"http://127.0.0.1:{port}/")

        provider: AWSRDSIAMTokenProvider | AWSAuroraDSQLIAMTokenProvider
        if provider_kind == "rds":
            provider = AWSRDSIAMTokenProvider(
                endpoint_host="rds.sts.internal",
                username="sts_user",
                token_ttl_seconds=900,
                refresh_margin_seconds=60.0,
                clock=lambda: now[0],
            )
        else:
            provider = AWSAuroraDSQLIAMTokenProvider(
                hostname="cluster.dsql.us-east-1.on.aws",
                token_ttl_seconds=3600,
                refresh_margin_seconds=60.0,
                clock=lambda: now[0],
            )

        loop_thread_id = threading.get_ident()
        first = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()
        assert len(sts_calls) == 1
        assert sts_calls[0]["form"]["Action"] == ["AssumeRoleWithWebIdentity"]
        assert sts_calls[0]["form"]["RoleArn"] == ["arn:aws:iam::123456789012:role/vertebra-db-role"]
        assert sts_calls[0]["form"]["WebIdentityToken"] == ["test-token-placeholder-jwt-v1"]
        if exec_mode == "async":
            assert sts_calls[0]["thread_id"] != loop_thread_id

        first_qs = parse_qs(urlsplit(f"https://{first}").query)
        assert first_qs["X-Amz-Credential"][0].startswith("ASIAWEBIDCALL1/")
        assert first_qs["X-Amz-Security-Token"] == ["test-token-placeholder-sts-sess-1"]

        now[0] = cred_exp_epoch - 61.0
        cached = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()
        assert cached == first
        assert len(sts_calls) == 1

        jwt_path.write_text("test-token-placeholder-jwt-v2\n", encoding="utf-8")
        cred_exp_iso = datetime.fromtimestamp(now[0] + 1200.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        now[0] = cred_exp_epoch - 60.0
        second = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()
        assert len(sts_calls) == 2
        assert sts_calls[1]["form"]["WebIdentityToken"] == ["test-token-placeholder-jwt-v2"]
        second_qs = parse_qs(urlsplit(f"https://{second}").query)
        assert second_qs["X-Amz-Credential"][0].startswith("ASIAWEBIDCALL2/")
        assert second_qs["X-Amz-Security-Token"] == ["test-token-placeholder-sts-sess-2"]
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)


@pytest.mark.parametrize(
    ("uri_env_name", "uri_value"),
    [
        ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://evil.example.com/v1/credentials"),
        ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://10.0.0.25/v1/credentials"),
        ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://169.254.169.254/latest/meta-data/"),
        ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "ftp://127.0.0.1/v1/credentials"),
        ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "//evil.example.com/v1/credentials"),
        ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "v2/missing-leading-slash"),
    ],
)
def test_aws_ecs_container_credentials_rejects_disallowed_uris(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    uri_env_name: str,
    uri_value: str,
) -> None:
    """Verify ECS container credential provider rejects non-HTTPS remote hosts and malformed relative paths."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "no-config"))
    monkeypatch.setenv(uri_env_name, uri_value)

    provider = AWSRDSIAMTokenProvider(
        endpoint_host="rds.ecs.internal",
        region="us-east-1",
        username="ecs_user",
    )
    with pytest.raises(ImproperConfigurationError):
        provider.resolve_sync()


@pytest.mark.parametrize(
    "allowed_endpoint",
    [
        "http://127.0.0.1:8080",
        "http://localhost:8080",
        "http://[::1]:8080",
        "http://169.254.170.2",
        "http://169.254.170.23",
        "http://[fd00:ec2::23]",
        "https://ecs-creds.internal.example",
    ],
)
def test_aws_ecs_endpoint_allowlist_accepts_documented_hosts(allowed_endpoint: str) -> None:
    """Verify documented loopback, 169.254.170.2, fd00:ec2::/32, and HTTPS ECS endpoints pass validation."""
    provider = AWSRDSIAMTokenProvider(
        endpoint_host="rds.ecs.internal",
        region="us-east-1",
        username="ecs_user",
        ecs_endpoint=allowed_endpoint,
    )
    assert provider.ecs_endpoint == allowed_endpoint.rstrip("/")


@pytest.mark.anyio
@pytest.mark.parametrize("uri_mode", ["relative", "full"])
@pytest.mark.parametrize("exec_mode", ["sync", "async"])
async def test_aws_ecs_and_imdsv2_credential_chains_and_clamping(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    uri_mode: str,
    exec_mode: str,
) -> None:
    """Verify ECS relative/full URIs with auth token files and EC2 IMDSv2 2-step PUT/GET token exchange."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "no-config"))
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")

    now = [1_794_873_600.0]
    exp_iso = datetime.fromtimestamp(now[0] + 180.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    auth_file = tmp_path / "ecs-auth-token"
    auth_file.write_text("test-token-placeholder-ecs-bearer\n", encoding="utf-8")
    recorded: list[dict[str, Any]] = []

    class _AwsMetadataHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_PUT(self) -> None:
            ttl_hdr = self.headers.get("X-aws-ec2-metadata-token-ttl-seconds")
            recorded.append({"method": "PUT", "path": self.path, "ttl_hdr": ttl_hdr})
            if self.path != "/latest/api/token" or not ttl_hdr:
                self.send_response(400)
                self.end_headers()
                return
            body = b"test-token-placeholder-imdsv2-session"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            recorded.append(
                {
                    "method": "GET",
                    "path": self.path,
                    "auth": self.headers.get("Authorization"),
                    "imds_token": self.headers.get("X-aws-ec2-metadata-token"),
                }
            )
            if self.path == "/v2/credentials/task":
                payload = encode_json_bytes(
                    {
                        "AccessKeyId": "ASIAECSTESTKEY",
                        "SecretAccessKey": "test-token-placeholder-ecs-sk",
                        "Token": "test-token-placeholder-ecs-sess",
                        "Expiration": exp_iso,
                    }
                )
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            if self.headers.get("X-aws-ec2-metadata-token") != "test-token-placeholder-imdsv2-session":
                self.send_response(401)
                self.end_headers()
                return

            if self.path == "/latest/meta-data/iam/security-credentials/":
                role_bytes = b"rds-instance-role\n"
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(role_bytes)))
                self.end_headers()
                self.wfile.write(role_bytes)
                return

            if self.path == "/latest/meta-data/iam/security-credentials/rds-instance-role":
                payload = encode_json_bytes(
                    {
                        "Code": "Success",
                        "AccessKeyId": "ASIAIMDSV2KEY",
                        "SecretAccessKey": "test-token-placeholder-imds-sk",
                        "Token": "test-token-placeholder-imds-sess",
                        "Expiration": exp_iso,
                    }
                )
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            self.send_response(404)
            self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), _AwsMetadataHandler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    try:
        monkeypatch.setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", str(auth_file))
        if uri_mode == "relative":
            monkeypatch.setenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/v2/credentials/task")
            ecs_provider = AWSRDSIAMTokenProvider(
                endpoint_host="rds.ecs.internal",
                region="us-east-1",
                username="ecs_user",
                ecs_endpoint=f"http://127.0.0.1:{port}",
                token_ttl_seconds=900,
                refresh_margin_seconds=60.0,
                clock=lambda: now[0],
            )
        else:
            monkeypatch.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"http://127.0.0.1:{port}/v2/credentials/task")
            ecs_provider = AWSRDSIAMTokenProvider(
                endpoint_host="rds.ecs.internal",
                region="us-east-1",
                username="ecs_user",
                token_ttl_seconds=900,
                refresh_margin_seconds=60.0,
                clock=lambda: now[0],
            )

        ecs_tok = ecs_provider.resolve_sync() if exec_mode == "sync" else await ecs_provider.resolve_async()
        ecs_qs = parse_qs(urlsplit(f"https://{ecs_tok}").query)
        assert ecs_qs["X-Amz-Credential"][0].startswith("ASIAECSTESTKEY/")
        assert ecs_qs["X-Amz-Security-Token"] == ["test-token-placeholder-ecs-sess"]
        assert recorded[-1]["auth"] == "test-token-placeholder-ecs-bearer"

        for key in (
            "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
        ):
            monkeypatch.delenv(key, raising=False)
        recorded.clear()

        monkeypatch.setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", f"http://127.0.0.1:{port}")
        imds_provider = AWSRDSIAMTokenProvider(
            endpoint_host="rds.imds.internal",
            region="us-west-2",
            username="ec2_user",
            token_ttl_seconds=900,
            refresh_margin_seconds=60.0,
            clock=lambda: now[0],
        )
        imds_tok = imds_provider.resolve_sync() if exec_mode == "sync" else await imds_provider.resolve_async()
        imds_qs = parse_qs(urlsplit(f"https://{imds_tok}").query)
        assert imds_qs["X-Amz-Credential"][0].startswith("ASIAIMDSV2KEY/")
        assert imds_qs["X-Amz-Security-Token"] == ["test-token-placeholder-imds-sess"]
        assert [r["method"] for r in recorded] == ["PUT", "GET", "GET"]

        now[0] = 1_794_873_600.0 + 119.0
        cached_imds = imds_provider.resolve_sync() if exec_mode == "sync" else await imds_provider.resolve_async()
        assert cached_imds == imds_tok
        assert len(recorded) == 3

        now[0] = 1_794_873_600.0 + 120.0
        _ = imds_provider.resolve_sync() if exec_mode == "sync" else await imds_provider.resolve_async()
        assert len(recorded) == 6
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)


@pytest.mark.anyio
@pytest.mark.parametrize("auth_chain", ["workload_identity", "app_service_msi", "ambient_client_secret"])
@pytest.mark.parametrize("exec_mode", ["sync", "async"])
async def test_azure_entra_ambient_chains_rotation_and_off_loop_async(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    auth_chain: str,
    exec_mode: str,
) -> None:
    """Verify Azure Workload Identity token file rotation, IDENTITY_ENDPOINT MSI, and ambient AZURE_CLIENT_SECRET."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")

    now = [1000.0]
    fed_token_file = tmp_path / "azure-federated-token.jwt"
    fed_token_file.write_text("test-token-placeholder-azure-jwt-v1\n", encoding="utf-8")
    recorded_requests: list[dict[str, Any]] = []

    class _AzureAmbientHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            form = parse_qs(self.rfile.read(length).decode("utf-8"), keep_blank_values=True)
            seq = len(recorded_requests) + 1
            recorded_requests.append(
                {
                    "method": "POST",
                    "path": self.path,
                    "form": form,
                    "thread_id": threading.get_ident(),
                }
            )
            payload = encode_json_bytes(
                {
                    "access_token": f"test-token-placeholder-entra-post-{seq}",
                    "expires_in": 600,
                    "token_type": "Bearer",
                }
            )
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:
            parsed = urlsplit(self.path)
            qs = parse_qs(parsed.query, keep_blank_values=True)
            seq = len(recorded_requests) + 1
            recorded_requests.append(
                {
                    "method": "GET",
                    "path": parsed.path,
                    "query": qs,
                    "identity_header": self.headers.get("X-IDENTITY-HEADER"),
                    "thread_id": threading.get_ident(),
                }
            )
            payload = encode_json_bytes(
                {
                    "access_token": f"test-token-placeholder-entra-msi-{seq}",
                    "expires_on": str(int(now[0] + 600)),
                    "token_type": "Bearer",
                }
            )
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _AzureAmbientHandler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    try:
        if auth_chain == "workload_identity":
            monkeypatch.setenv("AZURE_TENANT_ID", "11111111-2222-3333-4444-555555555555")
            monkeypatch.setenv("AZURE_CLIENT_ID", "workload-client-id")
            monkeypatch.setenv("AZURE_FEDERATED_TOKEN_FILE", str(fed_token_file))
            monkeypatch.setenv("AZURE_AUTHORITY_HOST", f"http://127.0.0.1:{port}")
        elif auth_chain == "app_service_msi":
            monkeypatch.setenv("IDENTITY_ENDPOINT", f"http://127.0.0.1:{port}/msi/token")
            monkeypatch.setenv("IDENTITY_HEADER", "test-token-placeholder-msi-secret")
            monkeypatch.setenv("AZURE_CLIENT_ID", "uami-app-service-id")
        else:
            monkeypatch.setenv("AZURE_TENANT_ID", "contoso.onmicrosoft.com")
            monkeypatch.setenv("AZURE_CLIENT_ID", "sp-client-id")
            monkeypatch.setenv("AZURE_CLIENT_SECRET", "test-token-placeholder-sp-secret")
            monkeypatch.setenv("AZURE_AUTHORITY_HOST", f"http://127.0.0.1:{port}")

        provider = AzureEntraTokenProvider(
            scope=AZURE_POSTGRES_SCOPE,
            refresh_margin_seconds=120.0,
            clock=lambda: now[0],
        )

        loop_thread_id = threading.get_ident()
        first = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()
        assert len(recorded_requests) == 1
        if exec_mode == "async":
            assert recorded_requests[0]["thread_id"] != loop_thread_id

        if auth_chain == "workload_identity":
            assert first == "test-token-placeholder-entra-post-1"
            assert recorded_requests[0]["path"] == "/11111111-2222-3333-4444-555555555555/oauth2/v2.0/token"
            form = recorded_requests[0]["form"]
            assert form["grant_type"] == ["client_credentials"]
            assert form["client_id"] == ["workload-client-id"]
            assert form["client_assertion_type"] == ["urn:ietf:params:oauth:client-assertion-type:jwt-bearer"]
            assert form["client_assertion"] == ["test-token-placeholder-azure-jwt-v1"]
            assert form["scope"] == [AZURE_POSTGRES_SCOPE]

            fed_token_file.write_text("test-token-placeholder-azure-jwt-v2\n", encoding="utf-8")
            now[0] = 1480.0
            second = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()
            assert second == "test-token-placeholder-entra-post-2"
            assert recorded_requests[1]["form"]["client_assertion"] == ["test-token-placeholder-azure-jwt-v2"]
        elif auth_chain == "app_service_msi":
            assert first == "test-token-placeholder-entra-msi-1"
            assert recorded_requests[0]["path"] == "/msi/token"
            assert recorded_requests[0]["identity_header"] == "test-token-placeholder-msi-secret"
            assert recorded_requests[0]["query"]["api-version"] == ["2019-08-01"]
            assert recorded_requests[0]["query"]["resource"] == ["https://ossrdbms-aad.database.windows.net"]
            assert recorded_requests[0]["query"]["client_id"] == ["uami-app-service-id"]
        else:
            assert first == "test-token-placeholder-entra-post-1"
            assert recorded_requests[0]["path"] == "/contoso.onmicrosoft.com/oauth2/v2.0/token"
            form = recorded_requests[0]["form"]
            assert form["grant_type"] == ["client_credentials"]
            assert form["client_id"] == ["sp-client-id"]
            assert form["client_secret"] == ["test-token-placeholder-sp-secret"]
            assert form["scope"] == [AZURE_POSTGRES_SCOPE]
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)


@pytest.mark.parametrize(
    ("env_updates", "provider_kwargs"),
    [
        (
            {
                "AZURE_TENANT_ID": "contoso.onmicrosoft.com",
                "AZURE_CLIENT_ID": "cid",
                "AZURE_CLIENT_SECRET": "test-token-placeholder",
                "AZURE_AUTHORITY_HOST": "http://login.evil.example",
            },
            {"scope": AZURE_POSTGRES_SCOPE},
        ),
        (
            {"IDENTITY_ENDPOINT": "http://127.0.0.1:8080/msi/token"},
            {"scope": AZURE_POSTGRES_SCOPE},
        ),
        (
            {"AZURE_FEDERATED_TOKEN_FILE": "/nonexistent/token.jwt", "AZURE_TENANT_ID": "contoso.onmicrosoft.com"},
            {"scope": AZURE_POSTGRES_SCOPE},
        ),
    ],
)
def test_azure_entra_ambient_validation_errors(
    monkeypatch: pytest.MonkeyPatch,
    env_updates: dict[str, str],
    provider_kwargs: dict[str, Any],
) -> None:
    """Verify partial Managed Identity, missing client_id, and non-HTTPS remote authority hosts fail closed."""
    _clear_ambient_cloud_env(monkeypatch)
    for k, v in env_updates.items():
        monkeypatch.setenv(k, v)
    provider = AzureEntraTokenProvider(**provider_kwargs)
    with pytest.raises(ImproperConfigurationError):
        provider.resolve_sync()


@contextlib.contextmanager
def _loopback_http_server(handler: type[BaseHTTPRequestHandler]) -> Generator[int]:
    """Serve `handler` on an ephemeral 127.0.0.1 port and yield the bound port."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    try:
        yield server.server_address[1]
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)


def _build_credential_chain_provider(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    chain: str,
    port: int,
) -> AWSRDSIAMTokenProvider | AzureEntraTokenProvider:
    """Configure one ambient credential chain against a loopback endpoint and return its provider."""
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "no-config"))
    base = f"http://127.0.0.1:{port}"
    if chain.startswith("aws_"):
        if chain == "aws_ecs":
            monkeypatch.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"{base}/v2/credentials/task")
            monkeypatch.setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "test-token-placeholder-ecs-bearer")
        elif chain == "aws_sts":
            jwt_path = tmp_path / "web-identity.jwt"
            jwt_path.write_text("test-token-placeholder-jwt\n", encoding="utf-8")
            monkeypatch.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(jwt_path))
            monkeypatch.setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/vertebra-db-role")
            monkeypatch.setenv("AWS_ENDPOINT_URL_STS", f"{base}/")
        else:
            monkeypatch.setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", base)
        return AWSRDSIAMTokenProvider(
            endpoint_host="rds.redirect.internal",
            region="us-east-1",
            username="iam_user",
            clock=lambda: 1_794_873_600.0,
        )
    if chain == "entra_token_endpoint":
        return AzureEntraTokenProvider(
            client_id="sp-client-id",
            client_secret="test-token-placeholder-sp-secret",
            token_endpoint=f"{base}/oauth2/v2.0/token",
            scope=AZURE_POSTGRES_SCOPE,
            clock=lambda: 1000.0,
        )
    if chain == "entra_app_service":
        monkeypatch.setenv("IDENTITY_ENDPOINT", f"{base}/msi/token")
        monkeypatch.setenv("IDENTITY_HEADER", "test-token-placeholder-msi-secret")
        return AzureEntraTokenProvider(scope=AZURE_POSTGRES_SCOPE, clock=lambda: 1000.0)
    return AzureEntraTokenProvider(
        imds_endpoint=f"{base}/metadata/identity/oauth2/token",
        scope=AZURE_POSTGRES_SCOPE,
        clock=lambda: 1000.0,
    )


_CREDENTIAL_RESPONSE_FIELDS: dict[str, Any] = {
    "AccessKeyId": "ASIAREDIRECTSINK",
    "SecretAccessKey": "test-token-placeholder-sink-sk",
    "Token": "test-token-placeholder-sink-sess",
    "access_token": "test-token-placeholder-sink-entra",
    "expires_in": 600,
}


@pytest.mark.parametrize(
    "chain",
    ["aws_ecs", "aws_sts", "aws_imds", "entra_token_endpoint", "entra_app_service", "entra_vm_imds"],
)
def test_cloud_credential_requests_refuse_redirects_without_forwarding_secrets(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    chain: str,
) -> None:
    """Verify every credential and token HTTP request refuses a 302 and never contacts the redirect target."""
    _clear_ambient_cloud_env(monkeypatch)
    sink_requests: list[dict[str, str | None]] = []
    sink_payload = encode_json_bytes(_CREDENTIAL_RESPONSE_FIELDS)

    class _SinkHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _record(self) -> None:
            sink_requests.append(
                {
                    "authorization": self.headers.get("Authorization"),
                    "identity_header": self.headers.get("X-IDENTITY-HEADER"),
                    "imds_token": self.headers.get("X-aws-ec2-metadata-token"),
                }
            )
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(sink_payload)))
            self.end_headers()
            self.wfile.write(sink_payload)

        do_GET = _record
        do_POST = _record
        do_PUT = _record

    with _loopback_http_server(_SinkHandler) as sink_port:

        class _RedirectHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def _redirect(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                if length:
                    self.rfile.read(length)
                self.send_response(302)
                self.send_header("Location", f"http://127.0.0.1:{sink_port}/stolen")
                self.send_header("Content-Length", "0")
                self.end_headers()

            do_GET = _redirect
            do_POST = _redirect
            do_PUT = _redirect

        with _loopback_http_server(_RedirectHandler) as redirect_port:
            provider = _build_credential_chain_provider(monkeypatch, tmp_path, chain, redirect_port)
            with pytest.raises(ImproperConfigurationError, match="redirect") as exc_info:
                provider.resolve_sync()

    assert sink_requests == []
    assert "test-token-placeholder" not in str(exc_info.value)
    assert str(sink_port) not in str(exc_info.value)


@pytest.mark.parametrize("chain", ["aws_ecs", "aws_sts", "entra_token_endpoint", "entra_vm_imds"])
def test_cloud_credential_requests_reject_oversized_responses(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    chain: str,
) -> None:
    """Verify credential and token responses larger than the 1 MiB cap fail instead of being buffered."""
    _clear_ambient_cloud_env(monkeypatch)
    payload = encode_json_bytes(_CREDENTIAL_RESPONSE_FIELDS)
    oversized = payload + b" " * (1024 * 1024 + 1 - len(payload))

    class _OversizedHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _respond(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            if length:
                self.rfile.read(length)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(oversized)))
            self.end_headers()
            with contextlib.suppress(OSError):
                self.wfile.write(oversized)

        do_GET = _respond
        do_POST = _respond

    with _loopback_http_server(_OversizedHandler) as port:
        provider = _build_credential_chain_provider(monkeypatch, tmp_path, chain, port)
        with pytest.raises(ImproperConfigurationError, match="exceeds"):
            provider.resolve_sync()


def test_token_provider_shared_across_event_loops_completes_with_single_flight_per_loop() -> None:
    """Verify one provider refreshed concurrently from two event loops completes without cross-loop lock misuse."""
    both_loops_fetching = threading.Barrier(2)
    state_lock = threading.Lock()
    fetch_counts: dict[int, int] = {}
    in_flight: dict[int, int] = {}
    max_in_flight: dict[int, int] = {}

    async def _fetch(scope: str) -> dict[str, Any]:
        ident = threading.get_ident()
        with state_lock:
            fetch_counts[ident] = fetch_counts.get(ident, 0) + 1
            in_flight[ident] = in_flight.get(ident, 0) + 1
            max_in_flight[ident] = max(max_in_flight.get(ident, 0), in_flight[ident])
            is_first_fetch = fetch_counts[ident] == 1
        try:
            if is_first_fetch:
                await asyncio.to_thread(both_loops_fetching.wait, 2.0)
            else:
                await asyncio.sleep(0)
            return {"access_token": f"test-token-placeholder-{scope}", "expires_in": 600}
        finally:
            with state_lock:
                in_flight[ident] -= 1

    provider = AzureEntraTokenProvider(scope=AZURE_POSTGRES_SCOPE, fetcher=_fetch, clock=lambda: 1000.0)
    results: dict[str, list[str]] = {}

    async def _refresh_three_times() -> list[str]:
        return await asyncio.wait_for(
            asyncio.gather(*(provider.resolve_async(force_refresh=True) for _ in range(3))),
            timeout=5.0,
        )

    def _run_loop(name: str) -> None:
        results[name] = asyncio.run(_refresh_three_times())

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(_run_loop, name) for name in ("loop-a", "loop-b")]
        for fut in futures:
            fut.result(timeout=10.0)

    expected = [f"test-token-placeholder-{AZURE_POSTGRES_SCOPE}"] * 3
    assert results == {"loop-a": expected, "loop-b": expected}
    assert sorted(max_in_flight.values()) == [1, 1]
    assert provider.resolve_sync() == expected[0]


@pytest.mark.anyio
async def test_token_provider_sync_refresh_does_not_stall_event_loop() -> None:
    """Verify an in-flight `resolve_sync` network fetch on a worker thread never blocks `resolve_async` on the loop."""
    sync_fetch_started = threading.Event()
    release_sync_fetch = threading.Event()
    sync_refresh_done = threading.Event()
    loop_ident = threading.get_ident()
    sync_results: list[str] = []

    def _fetch(scope: str) -> dict[str, Any]:
        if threading.get_ident() == loop_ident:
            return {"access_token": "test-token-placeholder-loop", "expires_in": 600}
        sync_fetch_started.set()
        release_sync_fetch.wait(2.0)
        return {"access_token": "test-token-placeholder-worker", "expires_in": 600}

    provider = AzureEntraTokenProvider(scope=AZURE_POSTGRES_SCOPE, fetcher=_fetch, clock=lambda: 1000.0)

    def _sync_refresh() -> None:
        sync_results.append(provider.resolve_sync(force_refresh=True))
        sync_refresh_done.set()

    worker = threading.Thread(target=_sync_refresh, daemon=True)
    worker.start()
    try:
        assert await asyncio.to_thread(sync_fetch_started.wait, 2.0)
        loop_token = await provider.resolve_async()
        stalled_until_sync_finished = sync_refresh_done.is_set()
    finally:
        release_sync_fetch.set()
        await asyncio.to_thread(worker.join, 5.0)

    assert loop_token == "test-token-placeholder-loop"
    assert stalled_until_sync_finished is False
    assert sync_results == ["test-token-placeholder-worker"]
    assert await provider.resolve_async() in {"test-token-placeholder-loop", "test-token-placeholder-worker"}


@pytest.mark.parametrize(
    ("token_endpoint", "accepted"),
    [
        ("http://login.evil.example/tenant/oauth2/v2.0/token", False),
        ("http://10.0.0.25/tenant/oauth2/v2.0/token", False),
        ("http://localhost%evil.example.com/tenant/oauth2/v2.0/token", False),
        ("http://127.0.0.1:8080/tenant/oauth2/v2.0/token", True),
        ("http://[::1]:8080/tenant/oauth2/v2.0/token", True),
        ("http://localhost:8080/tenant/oauth2/v2.0/token", True),
        ("https://login.example.com/tenant/oauth2/v2.0/token", True),
    ],
)
def test_azure_entra_token_endpoint_requires_https_or_loopback(token_endpoint: str, accepted: bool) -> None:
    """Verify `token_endpoint` follows the same HTTPS-or-loopback rule as `authority_host`."""
    kwargs: dict[str, Any] = {
        "client_id": "sp-client-id",
        "client_secret": "test-token-placeholder-sp-secret",
        "token_endpoint": token_endpoint,
        "scope": AZURE_POSTGRES_SCOPE,
    }
    if accepted:
        assert AzureEntraTokenProvider(**kwargs).token_endpoint == token_endpoint
        return
    with pytest.raises(ImproperConfigurationError, match="token_endpoint must use HTTPS") as exc_info:
        AzureEntraTokenProvider(**kwargs)
    assert "test-token-placeholder" not in str(exc_info.value)


@pytest.mark.parametrize(
    "profile_body",
    [
        "role_arn = arn:aws:iam::123456789012:role/assumed\ncredential_source = Ec2InstanceMetadata\n",
    ],
    ids=["credential_source"],
)
def test_aws_assume_role_profile_falls_through_to_next_credential_source(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    profile_body: str,
) -> None:
    """Verify an unsupported `role_arn` + `credential_source` profile falls through instead of raising a Web Identity error."""
    _clear_ambient_cloud_env(monkeypatch)
    config_file = tmp_path / "config"
    config_file.write_text(f"[default]\nregion = us-east-1\n{profile_body}", encoding="utf-8")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config_file))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))
    payload = encode_json_bytes(
        {
            "AccessKeyId": "ASIAECSFALLTHROUGH",
            "SecretAccessKey": "test-token-placeholder-ecs-sk",
            "Token": "test-token-placeholder-ecs-sess",
        }
    )

    class _EcsHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    with _loopback_http_server(_EcsHandler) as port:
        monkeypatch.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", f"http://127.0.0.1:{port}/v2/credentials/task")
        provider = AWSRDSIAMTokenProvider(
            endpoint_host="rds.profile.internal",
            username="iam_user",
            clock=lambda: 1_794_873_600.0,
        )
        token = provider.resolve_sync()

    qs = parse_qs(urlsplit(f"https://{token}").query)
    assert qs["X-Amz-Credential"][0].startswith("ASIAECSFALLTHROUGH/")


@pytest.mark.parametrize(
    "profile_body",
    [
        "web_identity_token_file = /var/run/secrets/token.jwt\n",
        "web_identity_token_file = /var/run/secrets/token.jwt\nsource_profile = base\n",
        "role_arn = arn:aws:iam::123456789012:role/assumed\n",
    ],
    ids=["token_file_only", "token_file_with_source_profile", "role_arn_only"],
)
def test_aws_incomplete_web_identity_profile_still_raises(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    profile_body: str,
) -> None:
    """Verify a profile declaring half of a Web Identity pair fails closed with the Web Identity error."""
    _clear_ambient_cloud_env(monkeypatch)
    config_file = tmp_path / "config"
    config_file.write_text(f"[default]\nregion = us-east-1\n{profile_body}", encoding="utf-8")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config_file))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    provider = AWSRDSIAMTokenProvider(endpoint_host="rds.profile.internal", username="iam_user")
    with pytest.raises(ImproperConfigurationError, match="Web Identity requires both"):
        provider.resolve_sync()


@pytest.mark.parametrize(
    ("host", "expected"),
    [
        ("localhost", True),
        ("LOCALHOST.", True),
        ("127.0.0.1", True),
        ("[::1]", True),
        ("::1%lo", True),
        ("[::1%lo0]", True),
        ("::ffff:127.0.0.1", True),
        ("localhost%evil.example.com", False),
        ("127.0.0.1%evil.example.com", False),
        ("localhost.%25evil.example.com", False),
        ("fe80::1%eth0", False),
        ("10.0.0.42", False),
        ("pg.postgres.database.azure.com", False),
    ],
)
def test_is_loopback_host_strips_zone_only_for_ipv6_literals(host: str, expected: bool) -> None:
    """Verify a `%zone` suffix is honoured only on IPv6 literals and never turns a hostname into loopback."""
    assert is_loopback_host(host) is expected


@pytest.mark.anyio
async def test_direct_tcp_iam_auth_for_postgres_and_mysql() -> None:
    """Verify direct TCP/TLS (:5432 and :3306) IAM token password resolution without Auth Proxy socket dialers."""
    pg_cfg = PostgreSQLConfig(
        dsn="postgresql://iam_sa_user@10.128.0.10:5432/appdb",
        enable_iam_auth=True,
        iam_auth_options={"access_token": "oauth2-direct-pg-5432-token"},
    )
    assert pg_cfg.to_cloud_dialer_config() is None
    assert pg_cfg.resolve_iam_password_sync() == "oauth2-direct-pg-5432-token"
    assert await pg_cfg.resolve_iam_password_async() == "oauth2-direct-pg-5432-token"
    pg_driver = SyncPostgreSQLDriver(pg_cfg)
    assert pg_driver.dialer is None

    mysql_cfg = MySQLConfig(
        dsn="mysql://iam_sa_user@10.128.0.11:3306/appdb",
        enable_iam_auth=True,
        iam_auth_options={"access_token": "oauth2-direct-mysql-3306-token"},
    )
    assert mysql_cfg.to_cloud_dialer_config() is None
    assert mysql_cfg.resolve_iam_password_sync() == "oauth2-direct-mysql-3306-token"
    assert await mysql_cfg.resolve_iam_password_async() == "oauth2-direct-mysql-3306-token"
    dsn_params = mysql_cfg.parse_dsn_params_sync()
    assert dsn_params["host"] == "10.128.0.11"
    assert dsn_params["port"] == 3306
    assert dsn_params["password"] == "oauth2-direct-mysql-3306-token"
    mysql_driver = SyncMySQLDriver(mysql_cfg)
    assert mysql_driver.dialer is None


def _expected_sigv4_post_authorization(
    *,
    method: str,
    path: str,
    host_header: str,
    region: str,
    service: str,
    access_key_id: str,
    secret_access_key: str,
    session_token: str | None,
    amz_date: str,
    content_type: str,
    body: bytes,
) -> str:
    """Independently compute the expected AWS SigV4 Authorization header for an STS POST request."""
    date_stamp = amz_date[:8]
    signed_header_map: dict[str, str] = {
        "content-type": content_type,
        "host": host_header,
        "x-amz-date": amz_date,
    }
    if session_token:
        signed_header_map["x-amz-security-token"] = session_token
    sorted_keys = sorted(signed_header_map)
    canonical_headers = "".join(f"{k}:{signed_header_map[k]}\n" for k in sorted_keys)
    signed_headers = ";".join(sorted_keys)
    payload_hash = hashlib.sha256(body).hexdigest()
    canonical_request = f"{method}\n{path}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    hashed_request = hashlib.sha256(canonical_request.encode("utf-8")).hexdigest()
    scope = f"{date_stamp}/{region}/{service}/aws4_request"
    string_to_sign = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashed_request}"
    k_date = hmac.new(f"AWS4{secret_access_key}".encode(), date_stamp.encode("utf-8"), hashlib.sha256).digest()
    k_region = hmac.new(k_date, region.encode("utf-8"), hashlib.sha256).digest()
    k_service = hmac.new(k_region, service.encode("utf-8"), hashlib.sha256).digest()
    k_signing = hmac.new(k_service, b"aws4_request", hashlib.sha256).digest()
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"AWS4-HMAC-SHA256 Credential={access_key_id}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"


@pytest.mark.anyio
@pytest.mark.parametrize("hops", [1, 2])
@pytest.mark.parametrize("exec_mode", ["sync", "async"])
@pytest.mark.parametrize("external_id", [None, "ext-partner-42"])
async def test_aws_source_profile_assume_role_chain_and_sigv4_signing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    hops: int,
    exec_mode: str,
    external_id: str | None,
) -> None:
    """Verify multi-hop `source_profile` chains, `external_id` forwarding, and SigV4 STS `AssumeRole` signing."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")

    creds_file = tmp_path / "credentials"
    creds_file.write_text(
        "[base]\n"
        "aws_access_key_id = AKIABASEPROFILEKEY\n"
        "aws_secret_access_key = test-token-placeholder-base-sk\n"
        "aws_session_token = test-token-placeholder-base-sess\n",
        encoding="utf-8",
    )

    ext_line = f"external_id = {external_id}\n" if external_id else ""
    if hops == 1:
        config_text = (
            "[default]\n"
            "region = us-east-1\n"
            "role_arn = arn:aws:iam::123456789012:role/target-role\n"
            "source_profile = base\n"
            "role_session_name = vertebra-hop1\n"
            f"{ext_line}"
        )
    else:
        config_text = (
            "[default]\n"
            "region = us-east-1\n"
            "role_arn = arn:aws:iam::123456789012:role/target-role\n"
            "source_profile = mid\n"
            "role_session_name = vertebra-hop2\n"
            f"{ext_line}\n"
            "[profile mid]\n"
            "region = us-west-2\n"
            "role_arn = arn:aws:iam::123456789012:role/mid-role\n"
            "source_profile = base\n"
            "role_session_name = vertebra-mid\n"
        )
    config_file = tmp_path / "config"
    config_file.write_text(config_text, encoding="utf-8")
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(creds_file))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config_file))

    now_ts = 1_794_873_600.0
    exp_iso = datetime.fromtimestamp(now_ts + 300.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    sts_requests: list[dict[str, Any]] = []

    class _AssumeRoleHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length)
            form = parse_qs(raw_body.decode("utf-8"), keep_blank_values=True)
            sts_requests.append(
                {
                    "path": self.path,
                    "host": self.headers.get("Host", ""),
                    "content_type": self.headers.get("Content-Type", ""),
                    "amz_date": self.headers.get("X-Amz-Date", ""),
                    "auth": self.headers.get("Authorization", ""),
                    "sec_tok": self.headers.get("X-Amz-Security-Token"),
                    "body": raw_body,
                    "form": form,
                }
            )
            role_arn = form["RoleArn"][0]
            if role_arn.endswith("/mid-role"):
                ak = "ASIAMIDROLEKEY"
                sk = "test-token-placeholder-mid-sk"
                st = "test-token-placeholder-mid-sess"
            else:
                ak = "ASIATARGETROLEKEY"
                sk = "test-token-placeholder-target-sk"
                st = "test-token-placeholder-target-sess"
            xml_body = (
                '<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
                "<AssumeRoleResult><Credentials>"
                f"<AccessKeyId>{ak}</AccessKeyId>"
                f"<SecretAccessKey>{sk}</SecretAccessKey>"
                f"<SessionToken>{st}</SessionToken>"
                f"<Expiration>{exp_iso}</Expiration>"
                "</Credentials></AssumeRoleResult>"
                "</AssumeRoleResponse>"
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/xml")
            self.send_header("Content-Length", str(len(xml_body)))
            self.end_headers()
            self.wfile.write(xml_body)

    with _loopback_http_server(_AssumeRoleHandler) as port:
        provider = AWSRDSIAMTokenProvider(
            endpoint_host="rds.chain.internal",
            username="chain_user",
            sts_endpoint=f"http://127.0.0.1:{port}/",
            clock=lambda: now_ts,
        )
        token = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()

    assert len(sts_requests) == hops
    expected_sk = "test-token-placeholder-base-sk"
    expected_ak = "AKIABASEPROFILEKEY"
    expected_st: str | None = "test-token-placeholder-base-sess"
    expected_region = "us-west-2" if hops == 2 else "us-east-1"

    for idx, req_info in enumerate(sts_requests):
        assert req_info["form"]["Action"] == ["AssumeRole"]
        if idx == 1:
            expected_ak = "ASIAMIDROLEKEY"
            expected_sk = "test-token-placeholder-mid-sk"
            expected_st = "test-token-placeholder-mid-sess"
            expected_region = "us-east-1"
        expected_auth = _expected_sigv4_post_authorization(
            method="POST",
            path="/",
            host_header=req_info["host"],
            region=expected_region,
            service="sts",
            access_key_id=expected_ak,
            secret_access_key=expected_sk,
            session_token=expected_st,
            amz_date=req_info["amz_date"],
            content_type=req_info["content_type"],
            body=req_info["body"],
        )
        assert req_info["auth"] == expected_auth
        assert req_info["sec_tok"] == expected_st

    final_form = sts_requests[-1]["form"]
    assert final_form["RoleArn"] == ["arn:aws:iam::123456789012:role/target-role"]
    if external_id is not None:
        assert final_form["ExternalId"] == [external_id]
    else:
        assert "ExternalId" not in final_form

    qs = parse_qs(urlsplit(f"https://{token}").query)
    assert qs["X-Amz-Credential"][0].startswith("ASIATARGETROLEKEY/")
    assert qs["X-Amz-Security-Token"] == ["test-token-placeholder-target-sess"]


@pytest.mark.parametrize(
    "case",
    ["self_cycle", "two_node_cycle", "exceeds_depth", "missing_source", "both_source_and_cred_source"],
)
def test_aws_source_profile_cycle_depth_and_missing_profile_rejection(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    case: str,
) -> None:
    """Verify cycle detection, depth > 8 bound, missing source profiles, and conflicting fields fail closed."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    config_file = tmp_path / "config"
    creds_file = tmp_path / "credentials"
    creds_file.write_text("", encoding="utf-8")

    if case == "self_cycle":
        config_text = (
            "[default]\nregion = us-east-1\nrole_arn = arn:aws:iam::123456789012:role/r0\nsource_profile = default\n"
        )
    elif case == "two_node_cycle":
        config_text = (
            "[default]\nregion = us-east-1\nrole_arn = arn:aws:iam::123456789012:role/r0\nsource_profile = p1\n\n"
            "[profile p1]\nrole_arn = arn:aws:iam::123456789012:role/r1\nsource_profile = default\n"
        )
    elif case == "exceeds_depth":
        sections = [
            "[default]\nregion = us-east-1\nrole_arn = arn:aws:iam::123456789012:role/r0\nsource_profile = p1",
            *(
                f"[profile p{i}]\nrole_arn = arn:aws:iam::123456789012:role/r{i}\nsource_profile = p{i + 1}"
                for i in range(1, 9)
            ),
            "[profile p9]\naws_access_key_id = AKIADEPTH9\naws_secret_access_key = test-token-placeholder-sk",
        ]
        config_text = "\n\n".join(sections) + "\n"
    elif case == "missing_source":
        config_text = (
            "[default]\nregion = us-east-1\nrole_arn = arn:aws:iam::123456789012:role/r0\nsource_profile = missing\n"
        )
    else:
        config_text = (
            "[default]\nregion = us-east-1\nrole_arn = arn:aws:iam::123456789012:role/r0\n"
            "source_profile = base\ncredential_source = Ec2InstanceMetadata\n"
        )

    config_file.write_text(config_text, encoding="utf-8")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config_file))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(creds_file))

    provider = AWSRDSIAMTokenProvider(endpoint_host="rds.cycle.internal", username="iam_user")
    with pytest.raises(ImproperConfigurationError):
        provider.resolve_sync()


@pytest.mark.anyio
@pytest.mark.parametrize("sso_mode", ["legacy", "sso_session"])
@pytest.mark.parametrize("exec_mode", ["sync", "async"])
@pytest.mark.parametrize("endpoint_via", ["param", "env"])
async def test_aws_sso_cached_token_and_get_role_credentials(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    sso_mode: str,
    exec_mode: str,
    endpoint_via: str,
) -> None:
    """Verify legacy and `sso-session` AWS SSO cache hashing, expiry validation, and `GetRoleCredentials` exchange."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9")

    now_ts = 1_794_873_600.0
    sso_start_url = "https://example-org.awsapps.com/start"
    sso_session_name = "corp-sso"
    if sso_mode == "legacy":
        cache_key = hashlib.sha1(sso_start_url.encode("utf-8")).hexdigest()
        config_text = (
            "[default]\n"
            "region = us-east-1\n"
            f"sso_start_url = {sso_start_url}\n"
            "sso_region = us-east-1\n"
            "sso_account_id = 123456789012\n"
            "sso_role_name = DBAdminRole\n"
        )
    else:
        cache_key = hashlib.sha1(sso_session_name.encode("utf-8")).hexdigest()
        config_text = (
            "[default]\n"
            "region = us-east-1\n"
            f"sso_session = {sso_session_name}\n"
            "sso_account_id = 123456789012\n"
            "sso_role_name = DBAdminRole\n\n"
            f"[sso-session {sso_session_name}]\n"
            f"sso_start_url = {sso_start_url}\n"
            "sso_region = us-east-1\n"
        )

    cache_dir = tmp_path / ".aws" / "sso" / "cache"
    cache_dir.mkdir(parents=True)
    cache_exp = datetime.fromtimestamp(now_ts + 1800.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    (cache_dir / f"{cache_key}.json").write_bytes(
        encode_json_bytes(
            {
                "startUrl": sso_start_url,
                "region": "us-east-1",
                "accessToken": "test-token-placeholder-sso-bearer",
                "expiresAt": cache_exp,
            }
        )
    )

    config_file = tmp_path / "config"
    config_file.write_text(config_text, encoding="utf-8")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config_file))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))

    sso_calls: list[dict[str, Any]] = []
    role_exp_ms = int((now_ts + 240.0) * 1000)

    class _SsoPortalHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_GET(self) -> None:
            parsed = urlsplit(self.path)
            sso_calls.append(
                {
                    "path": parsed.path,
                    "query": parse_qs(parsed.query, keep_blank_values=True),
                    "bearer": self.headers.get("x-amz-sso_bearer_token"),
                }
            )
            payload = encode_json_bytes(
                {
                    "roleCredentials": {
                        "accessKeyId": "ASIASSOTEMPKEY",
                        "secretAccessKey": "test-token-placeholder-sso-sk",
                        "sessionToken": "test-token-placeholder-sso-sess",
                        "expiration": role_exp_ms,
                    }
                }
            )
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    with _loopback_http_server(_SsoPortalHandler) as port:
        endpoint = f"http://127.0.0.1:{port}"
        if endpoint_via == "env":
            monkeypatch.setenv("AWS_ENDPOINT_URL_SSO", endpoint)
            provider = AWSRDSIAMTokenProvider(
                endpoint_host="rds.sso.internal",
                username="sso_user",
                clock=lambda: now_ts,
            )
        else:
            provider = AWSRDSIAMTokenProvider(
                endpoint_host="rds.sso.internal",
                username="sso_user",
                sso_endpoint=endpoint,
                clock=lambda: now_ts,
            )
        token = provider.resolve_sync() if exec_mode == "sync" else await provider.resolve_async()

    assert len(sso_calls) == 1
    assert sso_calls[0]["path"] == "/federation/credentials"
    assert sso_calls[0]["query"] == {"account_id": ["123456789012"], "role_name": ["DBAdminRole"]}
    assert sso_calls[0]["bearer"] == "test-token-placeholder-sso-bearer"

    qs = parse_qs(urlsplit(f"https://{token}").query)
    assert qs["X-Amz-Credential"][0].startswith("ASIASSOTEMPKEY/")
    assert qs["X-Amz-Security-Token"] == ["test-token-placeholder-sso-sess"]


@pytest.mark.parametrize(
    "failure_mode",
    [
        "expired",
        "missing_cache",
        "malformed_cache",
        "missing_sso_session",
        "incomplete_profile",
        "insecure_http_endpoint",
    ],
)
def test_aws_sso_cached_token_rejects_expired_missing_and_insecure_inputs(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    failure_mode: str,
) -> None:
    """Verify expired/missing/malformed SSO caches, missing `sso-session`, and non-loopback HTTP endpoints fail closed."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))

    now_ts = 1_794_873_600.0
    sso_start_url = "https://example-org.awsapps.com/start"
    cache_key = hashlib.sha1(sso_start_url.encode("utf-8")).hexdigest()
    cache_dir = tmp_path / ".aws" / "sso" / "cache"
    cache_dir.mkdir(parents=True)

    config_file = tmp_path / "config"
    if failure_mode == "missing_sso_session":
        config_text = (
            "[default]\nregion = us-east-1\nsso_session = missing\nsso_account_id = 123\nsso_role_name = Role\n"
        )
    elif failure_mode == "incomplete_profile":
        config_text = "[default]\nregion = us-east-1\nsso_account_id = 123456789012\n"
    else:
        config_text = (
            "[default]\nregion = us-east-1\n"
            f"sso_start_url = {sso_start_url}\nsso_region = us-east-1\n"
            "sso_account_id = 123456789012\nsso_role_name = DBAdminRole\n"
        )
    config_file.write_text(config_text, encoding="utf-8")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config_file))

    if failure_mode == "expired":
        expired_iso = datetime.fromtimestamp(now_ts - 60.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        (cache_dir / f"{cache_key}.json").write_bytes(
            encode_json_bytes({"accessToken": "test-token-placeholder-expired", "expiresAt": expired_iso})
        )
    elif failure_mode == "malformed_cache":
        (cache_dir / f"{cache_key}.json").write_text("{test-token-placeholder-not-json", encoding="utf-8")
    elif failure_mode == "insecure_http_endpoint":
        valid_iso = datetime.fromtimestamp(now_ts + 600.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        (cache_dir / f"{cache_key}.json").write_bytes(
            encode_json_bytes({"accessToken": "test-token-placeholder-valid", "expiresAt": valid_iso})
        )
        with pytest.raises(ImproperConfigurationError, match="HTTPS"):
            AWSRDSIAMTokenProvider(
                endpoint_host="rds.sso.internal",
                username="sso_user",
                sso_endpoint="http://portal.sso.evil.example",
                clock=lambda: now_ts,
            )
        return

    provider = AWSRDSIAMTokenProvider(
        endpoint_host="rds.sso.internal",
        username="sso_user",
        clock=lambda: now_ts,
    )
    with pytest.raises(ImproperConfigurationError) as exc_info:
        provider.resolve_sync()
    assert "test-token-placeholder" not in str(exc_info.value)


@pytest.mark.anyio
@pytest.mark.parametrize("provider_kind", ["rds", "dsql"])
@pytest.mark.parametrize("exec_mode", ["sync", "async"])
async def test_aws_credential_process_disabled_by_default_and_opt_in_execution(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    provider_kind: str,
    exec_mode: str,
) -> None:
    """Verify `credential_process` fails closed by default and executes without shell interpolation when opted in."""
    _clear_ambient_cloud_env(monkeypatch)
    script_path = tmp_path / "cred_helper.py"
    script_path.write_text(
        "import json, sys\n"
        "print(json.dumps({\n"
        "  'Version': 1,\n"
        "  'AccessKeyId': 'ASIACREDPROCKEY',\n"
        "  'SecretAccessKey': 'test-token-placeholder-proc-sk',\n"
        "  'SessionToken': sys.argv[1],\n"
        "  'Expiration': '2026-11-16T01:00:00Z',\n"
        "}))\n",
        encoding="utf-8",
    )
    quoted_arg = shlex.quote("test-token-placeholder;echo injected")
    cmd = f"{shlex.quote(sys.executable)} {shlex.quote(str(script_path))} {quoted_arg}"

    config_file = tmp_path / "config"
    config_file.write_text(f"[default]\nregion = us-east-1\ncredential_process = {cmd}\n", encoding="utf-8")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config_file))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))

    now_ts = 1_794_873_600.0
    if provider_kind == "rds":
        blocked_provider: AWSRDSIAMTokenProvider | AWSAuroraDSQLIAMTokenProvider = AWSRDSIAMTokenProvider(
            endpoint_host="rds.proc.internal",
            username="proc_user",
            clock=lambda: now_ts,
        )
        allowed_provider: AWSRDSIAMTokenProvider | AWSAuroraDSQLIAMTokenProvider = AWSRDSIAMTokenProvider(
            endpoint_host="rds.proc.internal",
            username="proc_user",
            allow_credential_process=True,
            clock=lambda: now_ts,
        )
    else:
        blocked_provider = AWSAuroraDSQLIAMTokenProvider(
            hostname="cluster.dsql.us-east-1.on.aws",
            clock=lambda: now_ts,
        )
        allowed_provider = AWSAuroraDSQLIAMTokenProvider(
            hostname="cluster.dsql.us-east-1.on.aws",
            allow_credential_process=True,
            clock=lambda: now_ts,
        )

    with pytest.raises(ImproperConfigurationError, match="allow_credential_process"):
        if exec_mode == "sync":
            blocked_provider.resolve_sync()
        else:
            await blocked_provider.resolve_async()

    token = allowed_provider.resolve_sync() if exec_mode == "sync" else await allowed_provider.resolve_async()
    qs = parse_qs(urlsplit(f"https://{token}").query)
    assert qs["X-Amz-Credential"][0].startswith("ASIACREDPROCKEY/")
    assert qs["X-Amz-Security-Token"] == ["test-token-placeholder;echo injected"]


@pytest.mark.parametrize(
    "failure_case",
    ["nonzero_exit", "invalid_json", "wrong_version", "bool_version", "missing_keys", "timeout", "bad_syntax"],
)
def test_aws_credential_process_rejects_timeouts_errors_and_leaks(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    failure_case: str,
) -> None:
    """Verify `credential_process` enforces timeouts, `Version == 1`, and never leaks stdout or secrets in errors."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-creds"))
    config_file = tmp_path / "config"

    if failure_case == "bad_syntax":
        cmd = "python3 -c 'unterminated"
    else:
        script_path = tmp_path / "bad_helper.py"
        if failure_case == "nonzero_exit":
            body = "import sys\nprint('test-token-placeholder-secret-leak')\nsys.exit(2)\n"
        elif failure_case == "invalid_json":
            body = "print('{test-token-placeholder-secret-leak')\n"
        elif failure_case == "wrong_version":
            body = (
                "import json\nprint(json.dumps({'Version': 2, 'AccessKeyId': 'AKIA', "
                "'SecretAccessKey': 'test-token-placeholder-secret-leak'}))\n"
            )
        elif failure_case == "bool_version":
            body = (
                "import json\nprint(json.dumps({'Version': True, 'AccessKeyId': 'AKIA', "
                "'SecretAccessKey': 'test-token-placeholder-secret-leak'}))\n"
            )
        elif failure_case == "missing_keys":
            body = (
                "import json\nprint(json.dumps({'Version': 1, 'SessionToken': 'test-token-placeholder-secret-leak'}))\n"
            )
        else:
            monkeypatch.setattr("vertebra.db.cloud.aws._DEFAULT_AWS_CREDENTIAL_PROCESS_TIMEOUT_SECONDS", 0.05)
            body = "import sys, time\nprint('test-token-placeholder-secret-leak', flush=True)\ntime.sleep(0.5)\n"
        script_path.write_text(body, encoding="utf-8")
        cmd = f"{shlex.quote(sys.executable)} {shlex.quote(str(script_path))}"

    config_file.write_text(f"[default]\nregion = us-east-1\ncredential_process = {cmd}\n", encoding="utf-8")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config_file))

    provider = AWSRDSIAMTokenProvider(
        endpoint_host="rds.proc.internal",
        username="proc_user",
        allow_credential_process=True,
    )
    with pytest.raises(ImproperConfigurationError) as exc_info:
        provider.resolve_sync()
    assert "test-token-placeholder" not in str(exc_info.value)
    assert "test-token-placeholder" not in repr(exc_info.value)


@pytest.mark.parametrize(
    ("status_sequence", "should_succeed", "expected_calls"),
    [
        ([503, 200], True, 2),
        ([429, 502, 200], True, 3),
        ([500, 504, 200], True, 3),
        ([503, 503, 503], False, 3),
        ([400, 200], False, 1),
        ([401, 200], False, 1),
        ([302, 200], False, 1),
    ],
)
@pytest.mark.parametrize("method", ["GET", "PUT", "POST"])
def test_read_credential_response_retries_transient_http_and_fails_fast(
    status_sequence: list[int],
    should_succeed: bool,
    expected_calls: int,
    method: str,
) -> None:
    """Verify `_read_credential_response` retries transient 429/5xx up to 2 times and fails fast on 4xx/redirects."""
    attempts: list[int] = []
    ok_body = b'{"access_token":"test-token-placeholder-ok","expires_in":600}'

    class _StatusSequenceHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _handle(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            if length:
                self.rfile.read(length)
            idx = len(attempts)
            attempts.append(idx)
            status = status_sequence[min(idx, len(status_sequence) - 1)]
            if status == 200:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(ok_body)))
                self.end_headers()
                self.wfile.write(ok_body)
                return
            if status == 302:
                self.send_response(302)
                self.send_header("Location", "http://127.0.0.1:9/stolen")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        do_GET = _handle
        do_PUT = _handle
        do_POST = _handle

    with _loopback_http_server(_StatusSequenceHandler) as port:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/token",
            data=b"grant_type=client_credentials" if method == "POST" else None,
            method=method,
        )
        if should_succeed:
            raw = _read_credential_response(
                req,
                timeout=2.0,
                bypass_proxy=True,
                endpoint_label="Test credential endpoint",
                retry_delay=0.005,
                retry_max_delay=0.01,
            )
            assert raw == ok_body
        else:
            expected_exc: type[Exception] = (
                _CredentialResponseRejectedError if status_sequence[0] == 302 else urllib.error.HTTPError
            )
            with pytest.raises(expected_exc):
                _read_credential_response(
                    req,
                    timeout=2.0,
                    bypass_proxy=True,
                    endpoint_label="Test credential endpoint",
                    retry_delay=0.005,
                    retry_max_delay=0.01,
                )

    assert len(attempts) == expected_calls


@pytest.mark.parametrize(
    ("failure_kind", "should_succeed", "expected_calls"),
    [
        ("timeout_then_ok", True, 2),
        ("urlerror_timeout_then_ok", True, 2),
        ("urlerror_ssl_fail_fast", False, 1),
        ("oversized_fail_fast", False, 1),
    ],
)
def test_read_credential_response_retries_transient_transport_and_rejects_tls_or_oversized(
    monkeypatch: pytest.MonkeyPatch,
    failure_kind: str,
    should_succeed: bool,
    expected_calls: int,
) -> None:
    """Verify `_read_credential_response` retries transient timeouts/URLErrors and rejects SSL errors and >1 MiB bodies."""
    call_count = 0
    ok_body = b'{"ok":true}'

    class _FakeResponse:
        def __init__(self, body: bytes) -> None:
            self._body = body

        def __enter__(self) -> "_FakeResponse":
            return self

        def __exit__(self, *_args: object) -> None:
            return None

        def read(self, n: int = -1) -> bytes:
            return self._body[:n] if n >= 0 else self._body

    class _FakeOpener:
        def open(self, _req: urllib.request.Request, *, timeout: float) -> _FakeResponse:
            nonlocal call_count
            _ = timeout
            call_count += 1
            if failure_kind == "timeout_then_ok":
                if call_count == 1:
                    raise TimeoutError("timed out")
                return _FakeResponse(ok_body)
            if failure_kind == "urlerror_timeout_then_ok":
                if call_count == 1:
                    raise urllib.error.URLError(TimeoutError("connect timed out"))
                return _FakeResponse(ok_body)
            if failure_kind == "urlerror_ssl_fail_fast":
                raise urllib.error.URLError(ssl.SSLCertVerificationError(1, "cert mismatch"))
            return _FakeResponse(b"x" * (1024 * 1024 + 1))

    monkeypatch.setattr(urllib.request, "build_opener", lambda *_handlers: _FakeOpener())
    req = urllib.request.Request("https://127.0.0.1:443/token", method="GET")

    if should_succeed:
        raw = _read_credential_response(
            req,
            timeout=1.0,
            bypass_proxy=True,
            endpoint_label="Test credential endpoint",
            retry_delay=0.005,
            retry_max_delay=0.01,
        )
        assert raw == ok_body
    else:
        expected_exc: type[Exception] = (
            _CredentialResponseRejectedError if failure_kind == "oversized_fail_fast" else urllib.error.URLError
        )
        with pytest.raises(expected_exc):
            _read_credential_response(
                req,
                timeout=1.0,
                bypass_proxy=True,
                endpoint_label="Test credential endpoint",
                retry_delay=0.005,
                retry_max_delay=0.01,
            )

    assert call_count == expected_calls


@pytest.mark.parametrize(
    "chain",
    ["aws_ecs", "aws_sts", "aws_imds", "entra_token_endpoint", "entra_app_service", "entra_vm_imds"],
)
@pytest.mark.parametrize(
    ("status_code", "should_succeed"),
    [
        (503, True),
        (429, True),
        (400, False),
        (401, False),
    ],
)
def test_cloud_credential_chains_retry_transient_http_and_fail_fast_on_client_errors(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    chain: str,
    status_code: int,
    should_succeed: bool,
) -> None:
    """Verify AWS and Azure credential chains recover from 503/429 retries and fail fast on 400/401."""
    _clear_ambient_cloud_env(monkeypatch)
    monkeypatch.setattr("vertebra.db.cloud._common._DEFAULT_CREDENTIAL_RETRY_DELAY_SECONDS", 0.005)
    monkeypatch.setattr("vertebra.db.cloud._common._DEFAULT_CREDENTIAL_RETRY_MAX_DELAY_SECONDS", 0.01)

    now_ts = 1_794_873_600.0
    exp_iso = datetime.fromtimestamp(now_ts + 300.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    requests_seen: list[str] = []

    class _RetryHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _respond(self, method: str) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            if length:
                self.rfile.read(length)
            requests_seen.append(f"{method} {self.path}")
            if len(requests_seen) == 1:
                err_body = b'{"error":"test-token-placeholder-secret-should-redact"}'
                self.send_response(status_code)
                self.send_header("Content-Length", str(len(err_body)))
                self.end_headers()
                self.wfile.write(err_body)
                return

            if chain == "aws_sts":
                body = (
                    '<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
                    "<AssumeRoleWithWebIdentityResult><Credentials>"
                    "<AccessKeyId>ASIARETRYKEY</AccessKeyId>"
                    "<SecretAccessKey>test-token-placeholder-sts-sk</SecretAccessKey>"
                    "<SessionToken>test-token-placeholder-sts-sess</SessionToken>"
                    f"<Expiration>{exp_iso}</Expiration>"
                    "</Credentials></AssumeRoleWithWebIdentityResult>"
                    "</AssumeRoleWithWebIdentityResponse>"
                ).encode()
                content_type = "text/xml"
            elif chain == "aws_imds" and method == "PUT":
                body = b"test-token-placeholder-imds-session"
                content_type = "text/plain"
            elif chain == "aws_imds" and self.path == "/latest/meta-data/iam/security-credentials/":
                body = b"retry-role\n"
                content_type = "text/plain"
            elif chain == "aws_imds":
                body = encode_json_bytes(
                    {
                        "Code": "Success",
                        "AccessKeyId": "ASIAIMDSRETRY",
                        "SecretAccessKey": "test-token-placeholder-imds-sk",
                        "Token": "test-token-placeholder-imds-sess",
                        "Expiration": exp_iso,
                    }
                )
                content_type = "application/json"
            else:
                body = encode_json_bytes(_CREDENTIAL_RESPONSE_FIELDS)
                content_type = "application/json"

            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            self._respond("GET")

        def do_PUT(self) -> None:
            self._respond("PUT")

        def do_POST(self) -> None:
            self._respond("POST")

    with _loopback_http_server(_RetryHandler) as port:
        provider = _build_credential_chain_provider(monkeypatch, tmp_path, chain, port)
        if should_succeed:
            token = provider.resolve_sync()
            assert token
            expected_total = 4 if chain == "aws_imds" else 2
            assert len(requests_seen) == expected_total
        else:
            with pytest.raises(ImproperConfigurationError) as exc_info:
                provider.resolve_sync()
            assert "test-token-placeholder" not in str(exc_info.value)
            assert len(requests_seen) == 1


@pytest.mark.anyio
@pytest.mark.parametrize("exec_mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("expires_in", "refresh_margin_seconds", "cached_until_offset", "refresh_at_offset"),
    [
        (60, 120.0, 29.0, 30.0),
        (40, 120.0, 19.0, 20.0),
        (600, 120.0, 479.0, 480.0),
    ],
)
async def test_azure_entra_short_ttl_caching_and_half_life_refresh(
    exec_mode: str,
    expires_in: int,
    refresh_margin_seconds: float,
    cached_until_offset: float,
    refresh_at_offset: float,
) -> None:
    """Verify short-TTL Entra tokens cache until half-life instead of refetching on every resolution."""
    now = [1000.0]
    fetch_count = 0

    def _sync_fetcher(scope: str) -> dict[str, Any]:
        nonlocal fetch_count
        _ = scope
        fetch_count += 1
        return {"access_token": f"test-token-placeholder-short-{fetch_count}", "expires_in": expires_in}

    async def _async_fetcher(scope: str) -> dict[str, Any]:
        await anyio.sleep(0)
        return _sync_fetcher(scope)

    provider = AzureEntraTokenProvider(
        scope=AZURE_POSTGRES_SCOPE,
        refresh_margin_seconds=refresh_margin_seconds,
        clock=lambda: now[0],
        fetcher=_async_fetcher if exec_mode == "async" else _sync_fetcher,
    )

    async def _resolve() -> str:
        if exec_mode == "sync":
            return provider.resolve_sync()
        return await provider.resolve_async()

    first = await _resolve()
    assert first == "test-token-placeholder-short-1"
    assert fetch_count == 1

    now[0] = 1000.0 + 1.0
    assert await _resolve() == first
    assert fetch_count == 1

    now[0] = 1000.0 + cached_until_offset
    assert await _resolve() == first
    assert fetch_count == 1

    now[0] = 1000.0 + refresh_at_offset
    refreshed = await _resolve()
    assert refreshed == "test-token-placeholder-short-2"
    assert fetch_count == 2
