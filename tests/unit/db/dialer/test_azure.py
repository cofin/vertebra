"""Unit tests for Azure Entra database dialers."""

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from vertebra._vertebra import (
    AzureEntraDialer,
)
from vertebra.db.cloud import (
    AZURE_MSSQL_SCOPE,
    AZURE_MYSQL_SCOPE,
    AZURE_POSTGRES_SCOPE,
    AsyncAzureEntraDialer,
    AzureEntraTokenProvider,
    SyncAzureEntraDialer,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import encode_json_bytes


@pytest.mark.parametrize(
    (
        "endpoint_host",
        "port",
        "engine",
        "expected_host",
        "expected_port",
        "expected_engine",
        "expected_scope",
        "expected_server",
    ),
    [
        (
            "contoso-pg.postgres.database.azure.com",
            None,
            None,
            "contoso-pg.postgres.database.azure.com",
            5432,
            "postgres",
            AZURE_POSTGRES_SCOPE,
            "contoso-pg",
        ),
        (
            "contoso-mysql.mysql.database.azure.com",
            None,
            None,
            "contoso-mysql.mysql.database.azure.com",
            3306,
            "mysql",
            AZURE_MYSQL_SCOPE,
            "contoso-mysql",
        ),
        (
            "contoso-sql.database.windows.net",
            None,
            None,
            "contoso-sql.database.windows.net",
            1433,
            "mssql",
            AZURE_MSSQL_SCOPE,
            "contoso-sql",
        ),
        (
            "127.0.0.1",
            15432,
            "postgresql",
            "127.0.0.1",
            15432,
            "postgres",
            AZURE_POSTGRES_SCOPE,
            None,
        ),
        (
            "sql-privatelink.internal.corp",
            None,
            "sqlserver",
            "sql-privatelink.internal.corp",
            1433,
            "mssql",
            AZURE_MSSQL_SCOPE,
            None,
        ),
    ],
)
def test_native_azure_entra_dialer_endpoint_parsing(
    endpoint_host: str,
    port: int | None,
    engine: str | None,
    expected_host: str,
    expected_port: int,
    expected_engine: str,
    expected_scope: str,
    expected_server: str | None,
) -> None:
    """Verify AzureEntraDialer resolves canonical OAuth2 scopes and default ports across engines."""
    dialer = AzureEntraDialer(endpoint_host, port=port, engine=engine)
    assert dialer.endpoint_host == expected_host
    assert dialer.port == expected_port
    assert dialer.server_port == expected_port
    assert dialer.engine == expected_engine
    assert dialer.scope == expected_scope
    assert dialer.server_name == expected_server


@pytest.mark.parametrize(
    ("endpoint_host", "explicit_authority", "env_authority", "expected_authority"),
    [
        ("contoso-pg.postgres.database.azure.com", None, None, None),
        ("gov-pg.postgres.database.usgovcloudapi.net", None, None, "https://login.microsoftonline.us"),
        ("cn-sql.database.chinacloudapi.cn", None, None, "https://login.chinacloudapi.cn"),
        (
            "gov-pg.postgres.database.usgovcloudapi.net",
            None,
            "https://login.example.test",
            "https://login.example.test",
        ),
        (
            "gov-pg.postgres.database.usgovcloudapi.net",
            "https://login.override.test",
            "https://login.example.test",
            "https://login.override.test",
        ),
    ],
)
def test_azure_entra_dialer_selects_authority_host_for_endpoint_cloud(
    monkeypatch: pytest.MonkeyPatch,
    endpoint_host: str,
    explicit_authority: str | None,
    env_authority: str | None,
    expected_authority: str | None,
) -> None:
    """Verify Azure dialers pick the Entra authority for sovereign clouds unless one is set explicitly."""
    if env_authority is None:
        monkeypatch.delenv("AZURE_AUTHORITY_HOST", raising=False)
    else:
        monkeypatch.setenv("AZURE_AUTHORITY_HOST", env_authority)

    dialer = SyncAzureEntraDialer(
        endpoint_host,
        tenant_id="contoso.onmicrosoft.com",
        client_id="cid",
        client_secret="test-client-secret-placeholder",
        authority_host=explicit_authority,
    )
    provider = dialer.token_provider
    assert isinstance(provider, AzureEntraTokenProvider)
    assert provider.authority_host == expected_authority


@pytest.mark.parametrize(
    ("endpoint_host", "engine", "expected_engine", "expected_port", "expected_scope"),
    [
        ("contoso-pg.postgres.database.azure.com", None, "postgres", 5432, AZURE_POSTGRES_SCOPE),
        ("contoso-mysql.mysql.database.azure.com", None, "mysql", 3306, AZURE_MYSQL_SCOPE),
        ("contoso-sql.database.windows.net", None, "mssql", 1433, AZURE_MSSQL_SCOPE),
        ("privatelink-sql.internal.corp", "sqlserver", "mssql", 1433, AZURE_MSSQL_SCOPE),
        (
            "gov-pg.postgres.database.usgovcloudapi.net",
            None,
            "postgres",
            5432,
            "https://ossrdbms-aad.database.usgovcloudapi.net/.default",
        ),
        (
            "gov-sql.database.usgovcloudapi.net",
            None,
            "mssql",
            1433,
            "https://database.usgovcloudapi.net/.default",
        ),
        (
            "cn-mysql.mysql.database.chinacloudapi.cn",
            None,
            "mysql",
            3306,
            "https://ossrdbms-aad.database.chinacloudapi.cn/.default",
        ),
    ],
)
def test_azure_entra_dialer_scope_selection_and_connection_kwargs(
    endpoint_host: str,
    engine: str | None,
    expected_engine: str,
    expected_port: int,
    expected_scope: str,
) -> None:
    """Verify Azure dialers auto-select engine scope, inject unscoped providers, and build connection_kwargs."""
    seen_scopes: list[str] = []

    def _capture_scope(scope: str) -> dict[str, Any]:
        seen_scopes.append(scope)
        return {"access_token": "test-token-placeholder", "expires_in": 600}

    unscoped_provider = AzureEntraTokenProvider(fetcher=_capture_scope)
    dialer = SyncAzureEntraDialer(
        endpoint_host,
        engine=engine,
        username="entra_app",
        database="orders",
        token_provider=unscoped_provider,
    )
    assert dialer.engine == expected_engine
    assert dialer.port == expected_port
    assert dialer.scope == expected_scope
    assert dialer.resolve_token() == "test-token-placeholder"
    assert seen_scopes == [expected_scope]

    kwargs = dialer.connection_kwargs()
    assert kwargs["token_provider"] is dialer.token_provider
    if expected_engine == "postgres":
        assert kwargs["dsn"] == f"postgresql://entra_app@{endpoint_host}:5432/orders?sslmode=verify-full"
    elif expected_engine == "mysql":
        assert kwargs["ssl_mode"] == "verify-full"
        assert kwargs["port"] == 3306
        assert kwargs["database"] == "orders"
    else:
        assert kwargs["encryption"] == "required"
        assert kwargs["trust_server_certificate"] is False
        assert kwargs["port"] == 1433
        assert kwargs["database"] == "orders"


@pytest.mark.parametrize("exec_mode", ["sync", "async"])
async def test_azure_entra_dialer_short_ttl_caching_and_retry_behavior(
    monkeypatch: pytest.MonkeyPatch,
    exec_mode: str,
) -> None:
    """Verify Sync/AsyncAzureEntraDialer reuse short-TTL tokens until half-life and retry transient 503 responses."""
    monkeypatch.setattr("vertebra.db.cloud._common._DEFAULT_CREDENTIAL_RETRY_DELAY_SECONDS", 0.005)
    monkeypatch.setattr("vertebra.db.cloud._common._DEFAULT_CREDENTIAL_RETRY_MAX_DELAY_SECONDS", 0.01)

    now = [1000.0]
    post_count = 0
    issued = 0

    class _EntraHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            nonlocal post_count, issued
            length = int(self.headers.get("Content-Length", "0"))
            self.rfile.read(length)
            post_count += 1
            if post_count == 1:
                self.send_response(503)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            issued += 1
            body = encode_json_bytes(
                {
                    "access_token": f"test-token-placeholder-dialer-{issued}",
                    "expires_in": 60,
                    "token_type": "Bearer",
                }
            )
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _EntraHandler)
    port = server.server_address[1]
    srv_thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.01},
        daemon=True,
    )
    srv_thread.start()
    try:
        provider = AzureEntraTokenProvider(
            tenant_id="11111111-2222-3333-4444-555555555555",
            client_id="cid",
            client_secret="test-token-placeholder-secret",
            scope=AZURE_POSTGRES_SCOPE,
            token_endpoint=f"http://127.0.0.1:{port}/oauth2/v2.0/token",
            clock=lambda: now[0],
        )
        dialer: SyncAzureEntraDialer | AsyncAzureEntraDialer = (
            SyncAzureEntraDialer("contoso-pg.postgres.database.azure.com", token_provider=provider)
            if exec_mode == "sync"
            else AsyncAzureEntraDialer("contoso-pg.postgres.database.azure.com", token_provider=provider)
        )

        async def _resolve() -> str:
            if isinstance(dialer, SyncAzureEntraDialer):
                return dialer.resolve_token()
            return await dialer.resolve_token()

        first = await _resolve()
        assert first == "test-token-placeholder-dialer-1"
        assert post_count == 2
        assert issued == 1

        now[0] = 1029.0
        assert await _resolve() == first
        assert post_count == 2

        now[0] = 1030.0
        second = await _resolve()
        assert second == "test-token-placeholder-dialer-2"
        assert post_count == 3
        assert issued == 2
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)


@pytest.mark.parametrize("status_code", [400, 401])
def test_azure_entra_dialer_client_errors_fail_fast(status_code: int) -> None:
    """Verify SyncAzureEntraDialer does not retry non-transient 400/401 Entra responses."""
    post_count = 0

    class _FailHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            nonlocal post_count
            length = int(self.headers.get("Content-Length", "0"))
            self.rfile.read(length)
            post_count += 1
            body = b'{"error":"invalid_client","secret":"test-token-placeholder-leak"}'
            self.send_response(status_code)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _FailHandler)
    port = server.server_address[1]
    srv_thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.01},
        daemon=True,
    )
    srv_thread.start()
    try:
        dialer = SyncAzureEntraDialer(
            "contoso-pg.postgres.database.azure.com",
            tenant_id="11111111-2222-3333-4444-555555555555",
            client_id="cid",
            client_secret="test-token-placeholder-secret",
            token_endpoint=f"http://127.0.0.1:{port}/oauth2/v2.0/token",
        )
        with pytest.raises(ImproperConfigurationError) as exc_info:
            dialer.resolve_token()
        assert "test-token-placeholder" not in str(exc_info.value)
        assert post_count == 1
    finally:
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=2.0)
