"""Unit tests for AWS IAM and Azure Entra token providers, signing, profiles, and validation."""

import contextlib
import hashlib
import hmac
import shlex
import ssl
import sys
import threading
from collections.abc import Generator
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, urlsplit

import pytest

from vertebra._vertebra import (
    aws_rds_root_ca_pem,
)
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
