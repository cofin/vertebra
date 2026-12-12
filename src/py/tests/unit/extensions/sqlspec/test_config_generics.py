"""Unit tests for Vertebra SQLSpec adapter config generics, typing exports, and cloud auth forwarding."""

from __future__ import annotations

import importlib
import subprocess
import sys
import threading
import warnings
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from typing import Any, cast, get_args, get_origin

import msgspec
import pytest
from litestar import Litestar, get
from litestar.config.app import AppConfig
from litestar.di import NamedDependency
from litestar.exceptions import LitestarDeprecationWarning
from litestar.params import SkipValidation
from litestar.testing import TestClient
from sqlspec.extensions.litestar import SQLSpecPlugin as LitestarSQLSpecPlugin

import vertebra.extensions.sqlspec as sqlspec_ext
import vertebra.extensions.sqlspec._driver.config as sqlspec_driver_config
from vertebra.db.adapters.bigquery import AsyncBigQueryDriver, BigQueryConfig, SyncBigQueryDriver
from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, DuckDBConfig, SyncDuckDBDriver
from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig, SyncMSSQLDriver
from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig, SyncMySQLDriver
from vertebra.db.adapters.mysql.config import build_mysql_client_kwargs
from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
    AsyncOraclePool,
    OracleConfig,
    SyncOracleDriver,
    SyncOraclePool,
)
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.adapters.spanner import AsyncSpannerDriver, SpannerConfig, SyncSpannerDriver
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.dialer import aws_rds_root_ca_pem
from vertebra.db.driver._aws_auth import AWSRDSIAMTokenProvider
from vertebra.db.driver._cloud_auth import AZURE_MYSQL_SCOPE, DatabaseTokenProvider
from vertebra.db.driver._entra_auth import AzureEntraTokenProvider
from vertebra.extensions.sqlspec import (
    AsyncAdapterConfig,
    BigQueryAsyncConfig,
    BigQueryAsyncDriver,
    BigQuerySyncConfig,
    BigQuerySyncDriver,
    DuckDBAsyncConfig,
    DuckDBAsyncDriver,
    DuckDBSyncConfig,
    DuckDBSyncDriver,
    MSSQLAsyncConfig,
    MSSQLAsyncDriver,
    MSSQLSyncConfig,
    MSSQLSyncDriver,
    MySQLAsyncConfig,
    MySQLAsyncDriver,
    MySQLConnectionParams,
    MySQLSyncConfig,
    MySQLSyncDriver,
    OracleAsyncConfig,
    OracleAsyncDriver,
    OracleSyncConfig,
    OracleSyncDriver,
    PostgresAsyncConfig,
    PostgresAsyncDriver,
    PostgresConnectionParams,
    PostgresSyncConfig,
    PostgresSyncDriver,
    ProxyAsyncConfig,
    ProxySyncConfig,
    SpannerAsyncConfig,
    SpannerAsyncDriver,
    SpannerSyncConfig,
    SpannerSyncDriver,
    SQLiteAsyncConfig,
    SQLiteAsyncDriver,
    SQLiteSyncConfig,
    SQLiteSyncDriver,
    SQLSpecPlugin,
    SyncAdapterConfig,
    create_sqlspec_plugin,
)
from vertebra.extensions.sqlspec.adapters.bigquery.core import BigQueryConnection
from vertebra.extensions.sqlspec.adapters.mysql.core import build_connection_config as build_mysql_connection_config
from vertebra.extensions.sqlspec.adapters.spanner.core import SpannerConnection
from vertebra.extensions.sqlspec.events import ChangeFeedAsyncEventsBackend, ChangeFeedSyncEventsBackend
from vertebra.extensions.sqlspec.provider import BrokerRPCRequest, BrokerRPCResponse
from vertebra.typing import ImproperConfigurationError


class _DummySyncDriver:
    __slots__ = ()

    def execute(self, statement: str, *args: object, **kwargs: object) -> str:
        _ = (args, kwargs)
        return f"sync:{statement}"


class _DummyAsyncDriver:
    __slots__ = ()

    async def execute(self, statement: str, *args: object, **kwargs: object) -> str:
        _ = (args, kwargs)
        return f"async:{statement}"


def test_sqlspec_generic_configs_and_pool_defaults() -> None:
    """Verify PEP 695 generic ProxySyncConfig, ProxyAsyncConfig, and pool defaults."""
    sync_driver = _DummySyncDriver()
    sync_cfg = SimpleNamespace(
        dsn="postgresql://localhost:5432/app",
        bind_key="primary",
        driver_instance=sync_driver,
        connection_instance="sync_conn",
        pool_instance="sync_pool",
        supports_connection_pooling=True,
        pool_config={},
        provide_session=lambda: sync_driver,
        provide_connection=lambda: "sync_conn",
        create_pool=lambda: "sync_pool",
    )
    proxy_sync = ProxySyncConfig(sync_cfg)
    assert proxy_sync.provide_session() is sync_driver
    assert proxy_sync.provide_connection() == "sync_conn"
    assert proxy_sync.create_pool() == "sync_pool"

    async_driver = _DummyAsyncDriver()
    async_cfg = SimpleNamespace(
        dsn="postgresql+asyncpg://localhost:5432/app",
        bind_key="async_pool",
        driver_instance=async_driver,
        supports_connection_pooling=True,
        pool_config={},
        provide_session=lambda: async_driver,
    )
    proxy_async = ProxyAsyncConfig(async_cfg)
    assert proxy_async.is_async is True
    assert proxy_async.provide_session() is async_driver

    native_plugin = create_sqlspec_plugin(proxy_sync, proxy_async)
    assert isinstance(native_plugin, SQLSpecPlugin)

    litestar_plugin = create_sqlspec_plugin(proxy_sync, proxy_async, framework="litestar")
    assert isinstance(litestar_plugin, LitestarSQLSpecPlugin)

    with pytest.raises(ValueError, match="Unsupported framework host"):
        create_sqlspec_plugin(proxy_sync, framework=cast("Any", "invalid"))

    app_config = AppConfig()
    litestar_plugin.on_app_init(app_config)
    for startup_fn in app_config.on_startup:
        cast("Callable[[], Any]", startup_fn)()
    assert "sqlspec" in app_config.state
    assert "db_session" in app_config.dependencies
    assert "db_connection" in app_config.dependencies


@pytest.mark.parametrize(
    ("config_factory", "expected_connection_type", "expected_driver_type"),
    [
        (lambda: SQLiteSyncConfig(path=":memory:", share_pool=False), SyncSQLiteDriver, SQLiteSyncDriver),
        (lambda: SQLiteAsyncConfig(path=":memory:", share_pool=False), AsyncSQLiteDriver, SQLiteAsyncDriver),
        (
            lambda: PostgresSyncConfig(dsn="postgresql://user@localhost:5432/app", share_pool=False),
            SyncPostgreSQLDriver,
            PostgresSyncDriver,
        ),
        (
            lambda: PostgresAsyncConfig(dsn="postgresql://user@localhost:5432/app", share_pool=False),
            AsyncPostgreSQLDriver,
            PostgresAsyncDriver,
        ),
        (
            lambda: MySQLSyncConfig(dsn="mysql://user@localhost:3306/app", share_pool=False),
            SyncMySQLDriver,
            MySQLSyncDriver,
        ),
        (
            lambda: MySQLAsyncConfig(dsn="mysql://user@localhost:3306/app", share_pool=False),
            AsyncMySQLDriver,
            MySQLAsyncDriver,
        ),
        (
            lambda: OracleSyncConfig(dsn="oracle://user@localhost:1521/orclpdb1", share_pool=False),
            SyncOracleDriver,
            OracleSyncDriver,
        ),
        (
            lambda: OracleAsyncConfig(dsn="oracle://user@localhost:1521/orclpdb1", share_pool=False),
            AsyncOracleDriver,
            OracleAsyncDriver,
        ),
        (
            lambda: MSSQLSyncConfig(dsn="mssql://user@localhost:1433/app", share_pool=False),
            SyncMSSQLDriver,
            MSSQLSyncDriver,
        ),
        (
            lambda: MSSQLAsyncConfig(dsn="mssql://user@localhost:1433/app", share_pool=False),
            AsyncMSSQLDriver,
            MSSQLAsyncDriver,
        ),
        (lambda: DuckDBSyncConfig(path=":memory:", share_pool=False), SyncDuckDBDriver, DuckDBSyncDriver),
        (lambda: DuckDBAsyncConfig(path=":memory:", share_pool=False), AsyncDuckDBDriver, DuckDBAsyncDriver),
        (lambda: BigQuerySyncConfig(project_id="proj", share_pool=False), SyncBigQueryDriver, BigQuerySyncDriver),
        (lambda: BigQueryAsyncConfig(project_id="proj", share_pool=False), AsyncBigQueryDriver, BigQueryAsyncDriver),
        (
            lambda: SpannerSyncConfig(
                project_id="proj",
                instance_id="inst",
                database_id="db",
                share_pool=False,
            ),
            SyncSpannerDriver,
            SpannerSyncDriver,
        ),
        (
            lambda: SpannerAsyncConfig(
                project_id="proj",
                instance_id="inst",
                database_id="db",
                share_pool=False,
            ),
            AsyncSpannerDriver,
            SpannerAsyncDriver,
        ),
    ],
    ids=[
        "sqlite-sync",
        "sqlite-async",
        "postgres-sync",
        "postgres-async",
        "mysql-sync",
        "mysql-async",
        "oracle-sync",
        "oracle-async",
        "mssql-sync",
        "mssql-async",
        "duckdb-sync",
        "duckdb-async",
        "bigquery-sync",
        "bigquery-async",
        "spanner-sync",
        "spanner-async",
    ],
)
def test_sqlspec_native_adapter_configs_wire_litestar_di(
    config_factory: Callable[[], Any],
    expected_connection_type: type[Any],
    expected_driver_type: type[Any],
) -> None:
    """Verify every native SQLSpec adapter config declares concrete connection_type and wires Litestar DI."""
    cfg = config_factory()
    assert cfg.connection_type is expected_connection_type
    assert cfg.connection_type is not Any
    assert cfg.driver_type is expected_driver_type

    app_config = AppConfig()
    create_sqlspec_plugin(cfg, framework="litestar").on_app_init(app_config)
    assert "db_session" in app_config.dependencies
    assert "db_connection" in app_config.dependencies
    assert expected_connection_type in app_config.signature_types
    assert expected_driver_type in app_config.signature_types


@pytest.mark.parametrize(
    ("config_cls", "expected_base", "expected_args"),
    [
        (
            PostgresSyncConfig,
            SyncAdapterConfig,
            (PostgreSQLConfig, SyncPostgreSQLDriver, SyncPostgreSQLDriver, PostgresSyncDriver),
        ),
        (
            PostgresAsyncConfig,
            AsyncAdapterConfig,
            (PostgreSQLConfig, AsyncPostgreSQLDriver, AsyncPostgreSQLDriver, PostgresAsyncDriver),
        ),
        (
            OracleSyncConfig,
            SyncAdapterConfig,
            (OracleConfig, SyncOracleDriver, SyncOraclePool | SyncOracleDriver, OracleSyncDriver),
        ),
        (
            OracleAsyncConfig,
            AsyncAdapterConfig,
            (OracleConfig, AsyncOracleDriver, AsyncOraclePool | AsyncOracleDriver, OracleAsyncDriver),
        ),
        (SQLiteSyncConfig, SyncAdapterConfig, (SQLiteConfig, SyncSQLiteDriver, SyncSQLiteDriver, SQLiteSyncDriver)),
        (
            SQLiteAsyncConfig,
            AsyncAdapterConfig,
            (SQLiteConfig, AsyncSQLiteDriver, AsyncSQLiteDriver, SQLiteAsyncDriver),
        ),
        (MySQLSyncConfig, SyncAdapterConfig, (MySQLConfig, SyncMySQLDriver, SyncMySQLDriver, MySQLSyncDriver)),
        (MySQLAsyncConfig, AsyncAdapterConfig, (MySQLConfig, AsyncMySQLDriver, AsyncMySQLDriver, MySQLAsyncDriver)),
        (MSSQLSyncConfig, SyncAdapterConfig, (MSSQLConfig, SyncMSSQLDriver, SyncMSSQLDriver, MSSQLSyncDriver)),
        (MSSQLAsyncConfig, AsyncAdapterConfig, (MSSQLConfig, AsyncMSSQLDriver, AsyncMSSQLDriver, MSSQLAsyncDriver)),
        (DuckDBSyncConfig, SyncAdapterConfig, (DuckDBConfig, SyncDuckDBDriver, SyncDuckDBDriver, DuckDBSyncDriver)),
        (
            DuckDBAsyncConfig,
            AsyncAdapterConfig,
            (DuckDBConfig, AsyncDuckDBDriver, AsyncDuckDBDriver, DuckDBAsyncDriver),
        ),
        (
            BigQuerySyncConfig,
            SyncAdapterConfig,
            (BigQueryConfig, BigQueryConnection, SyncBigQueryDriver, BigQuerySyncDriver),
        ),
        (
            BigQueryAsyncConfig,
            AsyncAdapterConfig,
            (BigQueryConfig, BigQueryConnection, AsyncBigQueryDriver, BigQueryAsyncDriver),
        ),
        (
            SpannerSyncConfig,
            SyncAdapterConfig,
            (SpannerConfig, SpannerConnection, SyncSpannerDriver, SpannerSyncDriver),
        ),
        (
            SpannerAsyncConfig,
            AsyncAdapterConfig,
            (SpannerConfig, SpannerConnection, AsyncSpannerDriver, SpannerAsyncDriver),
        ),
    ],
    ids=[
        "postgres-sync",
        "postgres-async",
        "oracle-sync",
        "oracle-async",
        "sqlite-sync",
        "sqlite-async",
        "mysql-sync",
        "mysql-async",
        "mssql-sync",
        "mssql-async",
        "duckdb-sync",
        "duckdb-async",
        "bigquery-sync",
        "bigquery-async",
        "spanner-sync",
        "spanner-async",
    ],
)
def test_sqlspec_adapter_configs_specialize_four_arg_generics(
    config_cls: type[Any],
    expected_base: type[Any],
    expected_args: tuple[Any, ...],
) -> None:
    """Verify every adapter config specializes 4-arg SyncAdapterConfig or AsyncAdapterConfig."""
    assert len(expected_base.__type_params__) == 4
    matching_bases = [base for base in config_cls.__orig_bases__ if get_origin(base) is expected_base]
    assert len(matching_bases) == 1
    assert get_args(matching_bases[0]) == expected_args


def test_sqlspec_sqlite_litestar_di_runtime_execution() -> None:
    """Verify SQLiteSyncConfig injects both db_session and db_connection through Litestar without warnings."""
    sqlite_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)

    @get("/health-db", sync_to_thread=False)
    def check_sqlite(
        db_session: NamedDependency[SkipValidation[SQLiteSyncDriver]],
        db_connection: NamedDependency[SkipValidation[SyncSQLiteDriver]],
    ) -> dict[str, Any]:
        return {
            "rows": db_session.select("SELECT 1 AS ok"),
            "same_driver": db_session.native_driver is db_connection,
        }

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        app = Litestar(route_handlers=[check_sqlite], plugins=[create_sqlspec_plugin(sqlite_cfg, framework="litestar")])
        with TestClient(app) as client:
            response = client.get("/health-db")
            assert response.status_code == 200
            assert response.json() == {"rows": [{"ok": 1}], "same_driver": True}

    litestar_deprecations = [record for record in caught if issubclass(record.category, LitestarDeprecationWarning)]
    assert litestar_deprecations == []


@pytest.mark.parametrize(
    ("adapter_name", "prefix"),
    [
        ("bigquery", "BigQuery"),
        ("duckdb", "DuckDB"),
        ("mssql", "MSSQL"),
        ("mysql", "MySQL"),
        ("oracle", "Oracle"),
        ("postgres", "Postgres"),
        ("spanner", "Spanner"),
        ("sqlite", "SQLite"),
    ],
)
def test_sqlspec_typing_and_adapter_exports(adapter_name: str, prefix: str) -> None:
    """Verify _typing contexts and TypedDict schemas are lazily exported on sqlspec and sqlspec.adapters."""
    adapters_pkg = importlib.import_module("vertebra.extensions.sqlspec.adapters")
    typing_mod = importlib.import_module(f"vertebra.extensions.sqlspec.adapters.{adapter_name}._typing")

    expected_names = [
        f"{prefix}SyncConnectionContext",
        f"{prefix}AsyncConnectionContext",
        f"{prefix}SyncSessionContext",
        f"{prefix}AsyncSessionContext",
        f"{prefix}ConnectionParams",
        f"{prefix}PoolParams",
        f"{prefix}DriverFeatures",
    ]
    if adapter_name == "oracle":
        expected_names.extend(
            [
                "OracleSyncSessionlessTransactionContext",
                "OracleAsyncSessionlessTransactionContext",
            ]
        )

    assert set(sqlspec_ext._EXPORT_MAP) == set(sqlspec_ext.__all__)
    assert set(adapters_pkg._EXPORT_MAP) == set(adapters_pkg.__all__)

    for name in expected_names:
        assert name in sqlspec_ext.__all__
        assert name in adapters_pkg.__all__
        assert name in dir(sqlspec_ext)
        assert name in dir(adapters_pkg)
        expected_obj = getattr(typing_mod, name)
        assert getattr(sqlspec_ext, name) is expected_obj
        assert getattr(adapters_pkg, name) is expected_obj


def test_sqlspec_lazy_typing_exports_do_not_import_adk_or_pyarrow() -> None:
    """Verify accessing _typing exports on sqlspec and sqlspec.adapters does not eagerly import pyarrow or adk."""
    script = """
import sys
import vertebra.extensions.sqlspec as sqlspec_pkg
import vertebra.extensions.sqlspec.adapters as adapters_pkg

for name in (
    "BigQuerySyncConnectionContext",
    "BigQueryDriverFeatures",
    "SpannerAsyncSessionContext",
    "SpannerPoolParams",
    "DuckDBConnectionParams",
    "SQLiteSyncSessionContext",
    "PostgresAsyncConnectionContext",
    "OracleSyncSessionlessTransactionContext",
    "MySQLDriverFeatures",
    "MSSQLAsyncSessionContext",
):
    assert getattr(sqlspec_pkg, name) is getattr(adapters_pkg, name)

assert "pyarrow" not in sys.modules
assert "google.adk" not in sys.modules
"""
    proc = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert proc.returncode == 0, f"Subprocess failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"


class _StaticTokenProvider(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Deterministic `DatabaseTokenProvider` fixture returning a static placeholder token."""

    token: str = "test-token-placeholder"

    def resolve_sync(self, *, force_refresh: bool = False) -> str:
        _ = force_refresh
        return self.token

    async def resolve_async(self, *, force_refresh: bool = False) -> str:
        _ = force_refresh
        return self.token

    def invalidate(self) -> None:
        return None


@pytest.mark.parametrize(
    "config_cls",
    [PostgresSyncConfig, PostgresAsyncConfig],
    ids=["sync", "async"],
)
@pytest.mark.parametrize(
    "init_mode",
    ["kwargs", "typed_mapping", "pg_config"],
)
@pytest.mark.parametrize(
    "derive_mode",
    ["dsn", "url", "connection_config_overrides", "replicas"],
)
def test_sqlspec_postgres_configs_forward_and_preserve_cloud_auth_across_derive_pool(
    config_cls: type[PostgresSyncConfig | PostgresAsyncConfig],
    init_mode: str,
    derive_mode: str,
) -> None:
    """Verify PostgresSyncConfig and PostgresAsyncConfig forward and preserve token_provider and ca_pem on derive_pool."""
    provider = _StaticTokenProvider()
    override_provider = _StaticTokenProvider(token="test-token-placeholder-replica")
    ca_pem = aws_rds_root_ca_pem()
    primary_dsn = "postgresql://iam_user@primary.internal:5432/app"
    replica_dsn = "postgresql://iam_user@replica.internal:5432/app"
    replicas_arg = [replica_dsn] if derive_mode == "replicas" else None

    if init_mode == "kwargs":
        primary = config_cls(
            primary_dsn,
            token_provider=provider,
            ca_pem=ca_pem,
            share_pool=False,
            replicas=replicas_arg,
        )
    elif init_mode == "typed_mapping":
        typed_params: PostgresConnectionParams = {
            "dsn": primary_dsn,
            "token_provider": provider,
            "ca_pem": ca_pem,
        }
        primary = config_cls(typed_params, share_pool=False, replicas=replicas_arg)
    else:
        pg_cfg = PostgreSQLConfig(dsn=primary_dsn, token_provider=provider, ca_pem=ca_pem)
        primary = config_cls(pg_cfg, share_pool=False, replicas=replicas_arg)

    assert primary.driver_config.dsn == primary_dsn
    assert primary.driver_config.token_provider is provider
    assert primary.driver_config.ca_pem == ca_pem

    if derive_mode == "dsn":
        derived = primary.derive_pool(dsn=replica_dsn)
    elif derive_mode == "url":
        derived = primary.derive_pool(url=replica_dsn)
    elif derive_mode == "connection_config_overrides":
        derived = primary.derive_pool(connection_config_overrides={"dsn": replica_dsn})
    else:
        derived = primary.replica_groups["default"].specs[0].config

    assert derived.driver_config.dsn == replica_dsn
    assert derived.driver_config.token_provider is provider
    assert derived.driver_config.ca_pem == ca_pem

    replaced = primary.derive_pool(dsn=replica_dsn, token_provider=override_provider)
    assert replaced.driver_config.dsn == replica_dsn
    assert replaced.driver_config.token_provider is override_provider
    assert replaced.driver_config.ca_pem == ca_pem
    assert primary.driver_config.token_provider is provider

    cleared = primary.derive_pool(dsn=replica_dsn, token_provider=None, ca_pem=None)
    assert cleared.driver_config.dsn == replica_dsn
    assert cleared.driver_config.token_provider is None
    assert cleared.driver_config.ca_pem is None
    assert primary.driver_config.token_provider is provider
    assert primary.driver_config.ca_pem == ca_pem


@pytest.mark.parametrize(
    "config_cls",
    [MySQLSyncConfig, MySQLAsyncConfig],
    ids=["sync", "async"],
)
@pytest.mark.parametrize(
    "provider_kind",
    ["rds_iam", "azure_entra_unscoped"],
)
@pytest.mark.parametrize(
    "init_mode",
    ["kwargs", "typed_mapping", "mysql_config"],
)
@pytest.mark.parametrize(
    "derive_mode",
    ["dsn", "url", "endpoint", "connection_config_overrides", "replicas_url", "replicas_endpoint"],
)
def test_sqlspec_mysql_configs_forward_and_preserve_cloud_auth_across_derive_pool(
    config_cls: type[MySQLSyncConfig | MySQLAsyncConfig],
    provider_kind: str,
    init_mode: str,
    derive_mode: str,
) -> None:
    """Verify MySQLSyncConfig and MySQLAsyncConfig forward and preserve token_provider and ssl_ca on derive_pool."""
    raw_entra = AzureEntraTokenProvider()
    if provider_kind == "rds_iam":
        provider: DatabaseTokenProvider = AWSRDSIAMTokenProvider(
            endpoint_host="primary.internal",
            port=3306,
            region="us-east-1",
            username="iam_user",
            access_key_id="test-token-placeholder-id",
            secret_access_key="test-token-placeholder-secret",
        )
    else:
        assert raw_entra.scope is None
        provider = raw_entra

    override_provider = _StaticTokenProvider(token="test-token-placeholder-replica")
    custom_ca = "-----BEGIN CERTIFICATE-----\nMIIBCgKCAQEAtestcustomca\n-----END CERTIFICATE-----\n"
    override_ca = aws_rds_root_ca_pem()
    primary_dsn = "mysql://iam_user@primary.internal:3306/app"
    replica_dsn = "mysql://iam_user@replica.internal:3307/app"
    replicas_arg: list[Any] | None = None
    if derive_mode == "replicas_url":
        replicas_arg = [replica_dsn]
    elif derive_mode == "replicas_endpoint":
        replicas_arg = [{"host": "replica.internal", "port": 3307}]

    if init_mode == "kwargs":
        primary = config_cls(
            primary_dsn,
            token_provider=provider,
            ssl_ca=custom_ca,
            share_pool=False,
            replicas=replicas_arg,
        )
    elif init_mode == "typed_mapping":
        typed_params: MySQLConnectionParams = {
            "dsn": primary_dsn,
            "token_provider": provider,
            "ssl_ca": custom_ca,
        }
        primary = config_cls(typed_params, share_pool=False, replicas=replicas_arg)
    else:
        mysql_cfg = MySQLConfig(dsn=primary_dsn, token_provider=provider, ssl_ca=custom_ca)
        primary = config_cls(mysql_cfg, share_pool=False, replicas=replicas_arg)

    assert primary.driver_config.dsn == primary_dsn
    assert primary.driver_config.ssl_ca == custom_ca
    if provider_kind == "rds_iam":
        assert primary.driver_config.token_provider is provider
    else:
        assert raw_entra.scope is None
        assert isinstance(primary.driver_config.token_provider, AzureEntraTokenProvider)
        assert primary.driver_config.token_provider.scope == AZURE_MYSQL_SCOPE
    expected_provider = primary.driver_config.token_provider

    if derive_mode == "dsn":
        derived = primary.derive_pool(dsn=replica_dsn)
    elif derive_mode == "url":
        derived = primary.derive_pool(url=replica_dsn)
    elif derive_mode == "endpoint":
        derived = primary.derive_pool(host="replica.internal", port=3307)
    elif derive_mode == "connection_config_overrides":
        derived = primary.derive_pool(connection_config_overrides={"url": replica_dsn})
    else:
        derived = primary.replica_groups["default"].specs[0].config

    derived_key = derived.driver_config.pool_key()
    assert derived_key[1] == "replica.internal"
    assert derived_key[2] == 3307
    assert derived.driver_config.token_provider is expected_provider
    assert derived.driver_config.ssl_ca == custom_ca
    assert primary.driver_config.canonical_ssl_mode == "verify-full"
    assert derived.driver_config.canonical_ssl_mode == "verify-full"
    assert build_mysql_client_kwargs(derived.driver_config)["ssl_mode"] == "verify-full"
    assert build_mysql_client_kwargs(derived.driver_config)["ssl_ca"] == custom_ca

    replaced = primary.derive_pool(url=replica_dsn, token_provider=override_provider, ssl_ca=override_ca)
    assert replaced.driver_config.dsn == replica_dsn
    assert replaced.driver_config.token_provider is override_provider
    assert replaced.driver_config.ssl_ca == override_ca
    assert replaced.driver_config.canonical_ssl_mode == "require"
    assert primary.driver_config.token_provider is expected_provider
    assert primary.driver_config.ssl_ca == custom_ca

    cleared = primary.derive_pool(dsn=replica_dsn, token_provider=None, ssl_ca=None)
    assert cleared.driver_config.dsn == replica_dsn
    assert cleared.driver_config.token_provider is None
    assert cleared.driver_config.ssl_ca is None
    assert cleared.driver_config.canonical_ssl_mode == "prefer"
    assert primary.driver_config.token_provider is expected_provider
    assert primary.driver_config.ssl_ca == custom_ca


@pytest.mark.parametrize("config_cls", [MySQLSyncConfig, MySQLAsyncConfig], ids=["sync", "async"])
def test_sqlspec_mysql_build_connection_config_and_rds_default_ca_derive_pool(
    config_cls: type[MySQLSyncConfig | MySQLAsyncConfig],
) -> None:
    """Verify build_connection_config forwards cloud auth and RDS default ssl_ca survives or yields to URL query."""
    rds_provider = AWSRDSIAMTokenProvider(
        endpoint_host="primary.rds.internal",
        port=3306,
        region="us-west-2",
        username="iam_user",
        access_key_id="test-token-placeholder-id",
        secret_access_key="test-token-placeholder-secret",
    )
    built = build_mysql_connection_config(
        connection_config={"dsn": "mysql://iam_user@primary.rds.internal:3306/app", "token_provider": rds_provider},
        overrides={"url": "mysql://iam_user@replica.rds.internal:3306/app"},
    )
    assert built.dsn == "mysql://iam_user@replica.rds.internal:3306/app"
    assert built.token_provider is rds_provider
    assert built.ssl_ca == aws_rds_root_ca_pem()
    assert built.canonical_ssl_mode == "verify-full"

    primary = config_cls(
        "mysql://iam_user@primary.rds.internal:3306/app",
        token_provider=rds_provider,
        share_pool=False,
    )
    assert primary.driver_config.ssl_ca == aws_rds_root_ca_pem()
    assert build_mysql_client_kwargs(primary.driver_config)["ssl_mode"] == "verify-full"
    assert build_mysql_client_kwargs(primary.driver_config)["ssl_ca"] == aws_rds_root_ca_pem()

    derived_query_ca = primary.derive_pool(
        url="mysql://iam_user@replica.rds.internal:3306/app?ssl_ca=/etc/ssl/replica-ca.pem"
    )
    assert derived_query_ca.driver_config.token_provider is rds_provider
    assert derived_query_ca.driver_config.ssl_ca == "/etc/ssl/replica-ca.pem"
    assert derived_query_ca.driver_config.canonical_ssl_mode == "verify-full"

    seen_scopes: list[str] = []

    def _fake_entra_fetcher(scope: str) -> str:
        seen_scopes.append(scope)
        return "test-token-placeholder-entra"

    entra_primary = config_cls(
        "mysql://iam_user@primary.mysql.database.azure.com:3306/app",
        token_provider=AzureEntraTokenProvider(fetcher=_fake_entra_fetcher),
        share_pool=False,
    )
    entra_replica = entra_primary.derive_pool(host="replica.mysql.database.azure.com")
    assert entra_primary.driver_config.canonical_ssl_mode == "verify-full"
    assert entra_replica.driver_config.canonical_ssl_mode == "verify-full"
    assert entra_replica.driver_config.ssl_ca is None
    assert entra_primary.driver_config.parse_dsn_params_sync()["password"] == "test-token-placeholder-entra"
    assert entra_replica.driver_config.parse_dsn_params_sync()["password"] == "test-token-placeholder-entra"
    assert seen_scopes == [AZURE_MYSQL_SCOPE]


def _mysql_cloud_token_provider(provider_kind: str) -> DatabaseTokenProvider:
    """Build an AWS RDS or Azure Entra token provider that never reaches the network."""
    if provider_kind == "rds_iam":
        return AWSRDSIAMTokenProvider(
            endpoint_host="primary.internal",
            port=3306,
            region="us-east-1",
            username="iam_user",
            access_key_id="test-token-placeholder-id",
            secret_access_key="test-token-placeholder-secret",
        )
    return AzureEntraTokenProvider(fetcher=lambda scope: f"test-token-placeholder-{scope}")


@pytest.mark.parametrize("config_cls", [MySQLSyncConfig, MySQLAsyncConfig], ids=["sync", "async"])
@pytest.mark.parametrize("provider_kind", ["rds_iam", "azure_entra"])
@pytest.mark.parametrize(
    ("primary_dsn", "primary_ssl_mode", "derive_mode", "primary_mode", "derived_mode"),
    [
        ("mysql://iam_user@127.0.0.1:3306/app", None, "url", "require", "verify-full"),
        ("mysql://iam_user@127.0.0.1:3306/app", None, "endpoint", "require", "verify-full"),
        ("mysql://iam_user@127.0.0.1:3306/app", None, "replicas_url", "require", "verify-full"),
        ("mysql://iam_user@127.0.0.1:3306/app", None, "replicas_endpoint", "require", "verify-full"),
        ("mysql://iam_user@127.0.0.1:3306/app?ssl_mode=disable", None, "url", "disable", "verify-full"),
        ("mysql://iam_user@primary.internal:3306/app", None, "endpoint", "verify-full", "verify-full"),
        ("mysql://iam_user@primary.internal:3306/app", "verify-ca", "endpoint", "verify-ca", "verify-ca"),
        ("mysql://iam_user@primary.internal:3306/app", "verify-ca", "replicas_endpoint", "verify-ca", "verify-ca"),
        ("mysql://iam_user@primary.internal:3306/app", "required", "endpoint", "require", "require"),
        ("mysql://iam_user@primary.internal:3306/app?ssl_mode=verify-ca", None, "endpoint", "verify-ca", "verify-ca"),
        ("mysql://iam_user@127.0.0.1:3306/app?ssl_mode=disable", None, "endpoint", "disable", None),
        ("mysql://iam_user@127.0.0.1:3306/app", "prefer", "replicas_endpoint", "prefer", None),
    ],
)
def test_sqlspec_mysql_cloud_iam_ssl_mode_across_derive_pool_and_replicas(
    config_cls: type[MySQLSyncConfig | MySQLAsyncConfig],
    provider_kind: str,
    primary_dsn: str,
    primary_ssl_mode: str | None,
    derive_mode: str,
    primary_mode: str,
    derived_mode: str | None,
) -> None:
    """Verify derived MySQL pools verify remote cloud IAM servers by default and inherit only explicit modes."""
    provider = _mysql_cloud_token_provider(provider_kind)
    replica_dsn = "mysql://iam_user@replica.internal:3307/app"
    replicas_arg: list[Any] | None = None
    if derive_mode == "replicas_url":
        replicas_arg = [replica_dsn]
    elif derive_mode == "replicas_endpoint":
        replicas_arg = [{"host": "replica.internal", "port": 3307}]
    extra: dict[str, Any] = {} if primary_ssl_mode is None else {"ssl_mode": primary_ssl_mode}

    def _derive() -> MySQLSyncConfig | MySQLAsyncConfig:
        primary = config_cls(primary_dsn, token_provider=provider, share_pool=False, replicas=replicas_arg, **extra)
        assert primary.driver_config.canonical_ssl_mode == primary_mode
        assert build_mysql_client_kwargs(primary.driver_config)["ssl_mode"] == primary_mode
        if derive_mode == "url":
            return primary.derive_pool(url=replica_dsn)
        if derive_mode == "endpoint":
            return primary.derive_pool(host="replica.internal", port=3307)
        replica: MySQLSyncConfig | MySQLAsyncConfig = primary.replica_groups["default"].specs[0].config
        return replica

    if derived_mode is None:
        with pytest.raises(ImproperConfigurationError, match="requires TLS on remote hosts"):
            _derive()
        return

    derived = _derive()
    assert derived.driver_config.pool_key()[1] == "replica.internal"
    assert derived.driver_config.canonical_ssl_mode == derived_mode
    assert derived.driver_config.parse_dsn_params_sync()["ssl_mode"] == derived_mode
    assert build_mysql_client_kwargs(derived.driver_config)["ssl_mode"] == derived_mode
    expected_ca = aws_rds_root_ca_pem() if provider_kind == "rds_iam" else None
    assert derived.driver_config.ssl_ca == expected_ca
    assert build_mysql_client_kwargs(derived.driver_config)["ssl_ca"] == expected_ca


@pytest.mark.parametrize(
    ("export_name", "expected_obj"),
    [
        ("BigQueryConnection", BigQueryConnection),
        ("SpannerConnection", SpannerConnection),
        ("BrokerRPCRequest", BrokerRPCRequest),
        ("BrokerRPCResponse", BrokerRPCResponse),
        ("ChangeFeedSyncEventsBackend", ChangeFeedSyncEventsBackend),
        ("ChangeFeedAsyncEventsBackend", ChangeFeedAsyncEventsBackend),
        ("SQLSpecPlugin", SQLSpecPlugin),
    ],
)
def test_sqlspec_root_lazy_exports_canonical_names(export_name: str, expected_obj: object) -> None:
    """Verify vertebra.extensions.sqlspec lazily exports canonical connection, RPC, and events classes."""
    assert export_name in sqlspec_ext.__all__
    assert export_name in dir(sqlspec_ext)
    assert getattr(sqlspec_ext, export_name) is expected_obj


@pytest.mark.parametrize(
    ("framework", "expected_type"),
    [
        (None, SQLSpecPlugin),
        ("litestar", LitestarSQLSpecPlugin),
        ("vertebra", SQLSpecPlugin),
    ],
)
def test_create_sqlspec_plugin_framework_selection(
    framework: str | None,
    expected_type: type[Any],
) -> None:
    """Verify create_sqlspec_plugin dispatches between Litestar and native Vertebra SQLSpecPlugin."""
    cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    plugin = (
        create_sqlspec_plugin(cfg)
        if framework is None
        else create_sqlspec_plugin(cfg, framework=cast("Any", framework))
    )
    assert isinstance(plugin, expected_type)


@pytest.mark.parametrize("invalid_framework", ["flask", "starlette", "invalid", ""])
def test_create_sqlspec_plugin_rejects_unsupported_framework(invalid_framework: str) -> None:
    """Verify create_sqlspec_plugin rejects unsupported framework hosts with ValueError."""
    cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    with pytest.raises(ValueError, match="Unsupported framework host"):
        create_sqlspec_plugin(cfg, framework=cast("Any", invalid_framework))


@pytest.mark.parametrize("framework", ["vertebra", "litestar"])
def test_create_sqlspec_plugin_rejects_unknown_plugin_option(framework: str) -> None:
    """Verify create_sqlspec_plugin forwards unknown options so the selected plugin raises TypeError."""
    cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    with pytest.raises(TypeError, match="unknown_option"):
        create_sqlspec_plugin(cfg, framework=cast("Any", framework), unknown_option=1)


def test_create_sqlspec_plugin_forwards_litestar_plugin_options() -> None:
    """Verify create_sqlspec_plugin passes upstream Litestar plugin options to the upstream constructor."""
    secret = "s" * 32
    plugin = create_sqlspec_plugin(
        SQLiteSyncConfig(path=":memory:", share_pool=False),
        framework="litestar",
        pagination_cursor_secret=secret,
    )
    assert isinstance(plugin, LitestarSQLSpecPlugin)
    assert plugin.pagination_cursor_secret == secret


def test_create_sqlspec_plugin_vertebra_empty_config_raises() -> None:
    """Verify create_sqlspec_plugin(framework='vertebra') with no configs raises ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="at least one database configuration"):
        create_sqlspec_plugin(framework="vertebra")


def test_adapter_init_param_names_concurrent_barrier_and_cap() -> None:
    """Verify _adapter_init_param_names is thread-safe under 8 concurrent callers and caps cache size at 512."""
    thread_count = 8
    total_classes = 520
    per_thread = total_classes // thread_count

    def _make_adapter_cls(idx: int) -> type[Any]:
        def _init(self: Any, dsn: str, share_pool: bool = False, replicas: Any = None) -> None:
            _ = (self, dsn, share_pool, replicas)

        return type(f"_DynamicAdapter{idx}", (), {"__init__": _init})

    dynamic_classes = [_make_adapter_cls(idx) for idx in range(total_classes)]
    barrier = threading.Barrier(thread_count)

    def _worker(worker_id: int) -> list[frozenset[str]]:
        start = worker_id * per_thread
        chunk = dynamic_classes[start : start + per_thread]
        barrier.wait()
        return [sqlspec_driver_config._adapter_init_param_names(adapter_cls) for adapter_cls in chunk]

    with ThreadPoolExecutor(max_workers=thread_count) as pool:
        futures = [pool.submit(_worker, idx) for idx in range(thread_count)]
        observed_results = [params for future in futures for params in future.result(timeout=15)]

    assert len(observed_results) == total_classes
    assert all(params == frozenset({"self", "dsn", "share_pool", "replicas"}) for params in observed_results)
    assert len(sqlspec_driver_config._ADAPTER_INIT_PARAMS_CACHE) <= sqlspec_driver_config._MAX_ADAPTER_INIT_CACHE
    assert sqlspec_driver_config._MAX_ADAPTER_INIT_CACHE == 512


@pytest.mark.parametrize(
    ("unhashable_adapter", "expected_params"),
    [
        (
            type("_UnhashableMeta", (type,), {"__hash__": None})(
                "_UnhashableAdapter",
                (),
                {"__init__": lambda self, is_replica=False: None},
            ),
            frozenset({"self", "is_replica"}),
        ),
        (
            type("_UnhashableBadInitMeta", (type,), {"__hash__": None})(
                "_UnhashableBadInitAdapter",
                (),
                {"__init__": 42},
            ),
            frozenset(),
        ),
    ],
    ids=["unhashable-valid-init", "unhashable-invalid-init"],
)
def test_adapter_init_param_names_handles_unhashable_classes(
    unhashable_adapter: type[Any],
    expected_params: frozenset[str],
) -> None:
    """Verify _adapter_init_param_names handles unhashable adapter classes without raising TypeError."""
    assert sqlspec_driver_config._adapter_init_param_names(unhashable_adapter) == expected_params
