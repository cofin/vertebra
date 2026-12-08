"""Unit tests for Azure Entra database dialers."""

from __future__ import annotations

from typing import Any

import pytest

from vertebra._vertebra import (
    AzureEntraDialer,
)
from vertebra.db.dialer import (
    SyncAzureEntraDialer,
)
from vertebra.db.driver import (
    AZURE_MSSQL_SCOPE,
    AZURE_MYSQL_SCOPE,
    AZURE_POSTGRES_SCOPE,
    AzureEntraTokenProvider,
)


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
