"""Opt-in live AWS RDS/Aurora DSQL, Azure Entra/FEDAUTH, and MSSQL named-instance tests."""

import os
from collections.abc import Mapping
from urllib.parse import quote

import pytest

from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig
from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig
from vertebra.db.cloud import (
    AZURE_MSSQL_SCOPE,
    AZURE_MYSQL_SCOPE,
    AZURE_POSTGRES_SCOPE,
    AWSAuroraDSQLIAMTokenProvider,
    AWSRDSIAMTokenProvider,
    AzureEntraTokenProvider,
)
from vertebra.utils.module_loader import ensure_module

_POSTGRES_ENGINE_ALIASES = frozenset({"postgres", "postgresql", "pg"})
_MYSQL_ENGINE_ALIASES = frozenset({"mysql", "mariadb"})


def _get_env(source: Mapping[str, str], name: str) -> str:
    """Return a trimmed environment variable value or an empty string when unset."""
    return source.get(name, "").strip()


def resolve_aws_rds_live_config(
    env: Mapping[str, str] | None = None,
) -> PostgreSQLConfig | MySQLConfig | None:
    """Resolve an opt-in live AWS RDS IAM database config from environment variables."""
    source = os.environ if env is None else env
    host = _get_env(source, "VERTEBRA_LIVE_AWS_RDS_HOST")
    user = _get_env(source, "VERTEBRA_LIVE_AWS_RDS_USER")
    region = _get_env(source, "AWS_REGION") or _get_env(source, "AWS_DEFAULT_REGION")
    if not host or not user or not region:
        return None

    engine = (_get_env(source, "VERTEBRA_LIVE_AWS_RDS_ENGINE") or "postgres").lower()
    raw_port = _get_env(source, "VERTEBRA_LIVE_AWS_RDS_PORT")
    raw_db = _get_env(source, "VERTEBRA_LIVE_AWS_RDS_DB")

    if engine in _POSTGRES_ENGINE_ALIASES:
        port = int(raw_port) if raw_port else 5432
        database = raw_db or "postgres"
        provider = AWSRDSIAMTokenProvider(
            endpoint_host=host,
            port=port,
            region=region,
            username=user,
        )
        dsn = f"postgresql://{quote(user, safe='')}@{host}:{port}/{quote(database, safe='')}?sslmode=verify-full"
        return PostgreSQLConfig(dsn=dsn, token_provider=provider)

    if engine in _MYSQL_ENGINE_ALIASES:
        port = int(raw_port) if raw_port else 3306
        database = raw_db or "mysql"
        provider = AWSRDSIAMTokenProvider(
            endpoint_host=host,
            port=port,
            region=region,
            username=user,
        )
        return MySQLConfig(
            host=host,
            port=port,
            user=user,
            database=database,
            ssl_mode="verify-full",
            token_provider=provider,
        )

    msg = f"Unsupported VERTEBRA_LIVE_AWS_RDS_ENGINE value: {engine!r}"
    raise ValueError(msg)


def resolve_aws_dsql_live_config(
    env: Mapping[str, str] | None = None,
) -> PostgreSQLConfig | None:
    """Resolve an opt-in live AWS Aurora DSQL IAM PostgreSQL config from environment variables."""
    source = os.environ if env is None else env
    host = _get_env(source, "VERTEBRA_LIVE_AWS_DSQL_HOST")
    region = _get_env(source, "AWS_REGION") or _get_env(source, "AWS_DEFAULT_REGION")
    if not host or not region:
        return None

    is_admin = _get_env(source, "VERTEBRA_LIVE_AWS_DSQL_ADMIN") == "1"
    user = _get_env(source, "VERTEBRA_LIVE_AWS_DSQL_USER") or ("admin" if is_admin else "postgres")
    database = _get_env(source, "VERTEBRA_LIVE_AWS_DSQL_DB") or "postgres"
    provider = AWSAuroraDSQLIAMTokenProvider(
        hostname=host,
        region=region,
        admin=is_admin,
    )
    dsn = f"postgresql://{quote(user, safe='')}@{host}:5432/{quote(database, safe='')}?sslmode=verify-full"
    return PostgreSQLConfig(dsn=dsn, token_provider=provider)


def resolve_azure_entra_live_config(
    env: Mapping[str, str] | None = None,
) -> dict[str, PostgreSQLConfig | MySQLConfig | MSSQLConfig] | None:
    """Resolve opt-in live Azure Entra database configs for PostgreSQL, MySQL, and SQL Server FEDAUTH."""
    source = os.environ if env is None else env
    pg_host = _get_env(source, "VERTEBRA_LIVE_AZURE_POSTGRES_HOST")
    mysql_host = _get_env(source, "VERTEBRA_LIVE_AZURE_MYSQL_HOST")
    mssql_host = _get_env(source, "VERTEBRA_LIVE_AZURE_MSSQL_HOST")
    if not pg_host and not mysql_host and not mssql_host:
        return None

    tenant_id = _get_env(source, "VERTEBRA_LIVE_AZURE_TENANT_ID") or _get_env(source, "AZURE_TENANT_ID") or None
    client_id = _get_env(source, "VERTEBRA_LIVE_AZURE_CLIENT_ID") or _get_env(source, "AZURE_CLIENT_ID") or None
    client_secret = (
        _get_env(source, "VERTEBRA_LIVE_AZURE_CLIENT_SECRET") or _get_env(source, "AZURE_CLIENT_SECRET") or None
    )
    federated_token_file = (
        _get_env(source, "VERTEBRA_LIVE_AZURE_FEDERATED_TOKEN_FILE")
        or _get_env(source, "AZURE_FEDERATED_TOKEN_FILE")
        or None
    )

    base_provider = AzureEntraTokenProvider(
        tenant_id=tenant_id,
        client_id=client_id,
        client_secret=client_secret,
        federated_token_file=federated_token_file,
    )

    configs: dict[str, PostgreSQLConfig | MySQLConfig | MSSQLConfig] = {}

    if pg_host:
        pg_user = _get_env(source, "VERTEBRA_LIVE_AZURE_POSTGRES_USER") or "postgres"
        pg_db = _get_env(source, "VERTEBRA_LIVE_AZURE_POSTGRES_DB") or "postgres"
        raw_pg_port = _get_env(source, "VERTEBRA_LIVE_AZURE_POSTGRES_PORT")
        pg_port = int(raw_pg_port) if raw_pg_port else 5432
        pg_dsn = (
            f"postgresql://{quote(pg_user, safe='')}@{pg_host}:{pg_port}/{quote(pg_db, safe='')}?sslmode=verify-full"
        )
        configs["postgres"] = PostgreSQLConfig(dsn=pg_dsn, token_provider=base_provider)

    if mysql_host:
        mysql_user = _get_env(source, "VERTEBRA_LIVE_AZURE_MYSQL_USER") or "root"
        mysql_db = _get_env(source, "VERTEBRA_LIVE_AZURE_MYSQL_DB") or "mysql"
        raw_mysql_port = _get_env(source, "VERTEBRA_LIVE_AZURE_MYSQL_PORT")
        mysql_port = int(raw_mysql_port) if raw_mysql_port else 3306
        configs["mysql"] = MySQLConfig(
            host=mysql_host,
            port=mysql_port,
            user=mysql_user,
            database=mysql_db,
            ssl_mode="verify-full",
            token_provider=base_provider,
        )

    if mssql_host:
        mssql_db = _get_env(source, "VERTEBRA_LIVE_AZURE_MSSQL_DB") or "master"
        raw_mssql_port = _get_env(source, "VERTEBRA_LIVE_AZURE_MSSQL_PORT")
        mssql_port = int(raw_mssql_port) if raw_mssql_port else 1433
        configs["mssql"] = MSSQLConfig(
            host=mssql_host,
            port=mssql_port,
            database=mssql_db,
            encryption="required",
            trust_server_certificate=False,
            token_provider=base_provider,
        )

    return configs


def resolve_mssql_named_instance_live_config(
    env: Mapping[str, str] | None = None,
) -> MSSQLConfig | None:
    """Resolve an opt-in live SQL Server named-instance config for MC-SQLR Browser discovery."""
    source = os.environ if env is None else env
    named_instance = _get_env(source, "VERTEBRA_LIVE_MSSQL_NAMED_INSTANCE")
    if named_instance:
        if "\\" in named_instance:
            host, instance_name = named_instance.split("\\", 1)
            host = host.strip()
            instance_name = instance_name.strip()
        else:
            host = named_instance
            instance_name = _get_env(source, "VERTEBRA_LIVE_MSSQL_INSTANCE")
    else:
        host = _get_env(source, "VERTEBRA_LIVE_MSSQL_HOST")
        instance_name = _get_env(source, "VERTEBRA_LIVE_MSSQL_INSTANCE")

    if not host or not instance_name:
        return None

    user = _get_env(source, "VERTEBRA_LIVE_MSSQL_USER") or "sa"
    password = source.get("VERTEBRA_LIVE_MSSQL_PASSWORD", "")
    database = _get_env(source, "VERTEBRA_LIVE_MSSQL_DB") or "master"
    trust_cert = _get_env(source, "VERTEBRA_LIVE_MSSQL_TRUST_CERT") == "1"

    return MSSQLConfig(
        host=host,
        instance_name=instance_name,
        port=None,
        user=user,
        password=password,
        database=database,
        trust_server_certificate=trust_cert,
    )


@pytest.mark.parametrize(
    ("resolver_name", "env_map"),
    [
        ("aws_rds", {}),
        ("aws_rds", {"VERTEBRA_LIVE_AWS_RDS_HOST": "rds.example.com", "AWS_REGION": "us-east-1"}),
        ("aws_dsql", {}),
        ("aws_dsql", {"VERTEBRA_LIVE_AWS_DSQL_HOST": "cluster.dsql.us-east-1.on.aws"}),
        ("azure_entra", {}),
        ("mssql_named", {}),
        ("mssql_named", {"VERTEBRA_LIVE_MSSQL_HOST": "sql.example.com"}),
    ],
)
def test_live_config_resolvers_return_none_when_unset(
    resolver_name: str,
    env_map: dict[str, str],
) -> None:
    """Verify all four opt-in resolvers return None when required environment variables are absent."""
    resolvers = {
        "aws_rds": resolve_aws_rds_live_config,
        "aws_dsql": resolve_aws_dsql_live_config,
        "azure_entra": resolve_azure_entra_live_config,
        "mssql_named": resolve_mssql_named_instance_live_config,
    }
    assert resolvers[resolver_name](env_map) is None


@pytest.mark.parametrize(
    ("engine", "expected_port", "expected_db"),
    [
        ("postgres", 5432, "appdb"),
        ("mysql", 3306, "appdb"),
    ],
)
def test_resolve_aws_rds_live_config_populates_provider_and_tls(
    engine: str,
    expected_port: int,
    expected_db: str,
) -> None:
    """Verify AWS RDS IAM resolver populates AWSRDSIAMTokenProvider and verify-full TLS for PG and MySQL."""
    cfg = resolve_aws_rds_live_config(
        {
            "VERTEBRA_LIVE_AWS_RDS_HOST": "db.example.us-west-2.rds.amazonaws.com",
            "VERTEBRA_LIVE_AWS_RDS_USER": "iam_user",
            "VERTEBRA_LIVE_AWS_RDS_DB": expected_db,
            "VERTEBRA_LIVE_AWS_RDS_ENGINE": engine,
            "AWS_REGION": "us-west-2",
        }
    )
    assert cfg is not None
    assert isinstance(cfg.token_provider, AWSRDSIAMTokenProvider)
    assert cfg.token_provider.endpoint_host == "db.example.us-west-2.rds.amazonaws.com"
    assert cfg.token_provider.port == expected_port
    assert cfg.token_provider.region == "us-west-2"
    assert cfg.token_provider.username == "iam_user"
    if engine == "postgres":
        assert isinstance(cfg, PostgreSQLConfig)
        assert "sslmode=verify-full" in cfg.dsn
        assert f"/{expected_db}?" in cfg.dsn
    else:
        assert isinstance(cfg, MySQLConfig)
        assert cfg.ssl_mode == "verify-full"
        assert cfg.canonical_ssl_mode == "verify-full"
        assert cfg.database == expected_db


@pytest.mark.parametrize(
    ("admin_flag", "expected_admin", "expected_user"),
    [
        ("0", False, "postgres"),
        ("1", True, "admin"),
    ],
)
def test_resolve_aws_dsql_live_config_populates_provider(
    admin_flag: str,
    expected_admin: bool,
    expected_user: str,
) -> None:
    """Verify Aurora DSQL resolver populates AWSAuroraDSQLIAMTokenProvider and verify-full DSN."""
    cfg = resolve_aws_dsql_live_config(
        {
            "VERTEBRA_LIVE_AWS_DSQL_HOST": "abc123.dsql.us-east-1.on.aws",
            "VERTEBRA_LIVE_AWS_DSQL_ADMIN": admin_flag,
            "AWS_REGION": "us-east-1",
        }
    )
    assert cfg is not None
    assert isinstance(cfg, PostgreSQLConfig)
    assert isinstance(cfg.token_provider, AWSAuroraDSQLIAMTokenProvider)
    assert cfg.token_provider.hostname == "abc123.dsql.us-east-1.on.aws"
    assert cfg.token_provider.region == "us-east-1"
    assert cfg.token_provider.admin is expected_admin
    assert f"postgresql://{expected_user}@abc123.dsql.us-east-1.on.aws:5432/postgres?sslmode=verify-full" == cfg.dsn


def test_resolve_azure_entra_live_config_populates_all_engines() -> None:
    """Verify Azure Entra resolver builds scoped PostgreSQL, MySQL, and MSSQL FEDAUTH configs."""
    configs = resolve_azure_entra_live_config(
        {
            "VERTEBRA_LIVE_AZURE_POSTGRES_HOST": "pg.postgres.database.azure.com",
            "VERTEBRA_LIVE_AZURE_POSTGRES_USER": "entra_pg",
            "VERTEBRA_LIVE_AZURE_POSTGRES_DB": "pgdb",
            "VERTEBRA_LIVE_AZURE_MYSQL_HOST": "my.mysql.database.azure.com",
            "VERTEBRA_LIVE_AZURE_MYSQL_USER": "entra_my",
            "VERTEBRA_LIVE_AZURE_MYSQL_DB": "mydb",
            "VERTEBRA_LIVE_AZURE_MSSQL_HOST": "sql.database.windows.net",
            "VERTEBRA_LIVE_AZURE_MSSQL_DB": "sqldb",
            "AZURE_TENANT_ID": "tenant-example-id",
            "AZURE_CLIENT_ID": "client-example-id",
            "AZURE_CLIENT_SECRET": "test-token-placeholder",
        }
    )
    assert configs is not None
    assert set(configs) == {"postgres", "mysql", "mssql"}

    pg_cfg = configs["postgres"]
    assert isinstance(pg_cfg, PostgreSQLConfig)
    assert isinstance(pg_cfg.token_provider, AzureEntraTokenProvider)
    assert pg_cfg.token_provider.scope == AZURE_POSTGRES_SCOPE
    assert pg_cfg.token_provider.tenant_id == "tenant-example-id"
    assert pg_cfg.token_provider.client_id == "client-example-id"
    assert "sslmode=verify-full" in pg_cfg.dsn

    mysql_cfg = configs["mysql"]
    assert isinstance(mysql_cfg, MySQLConfig)
    assert isinstance(mysql_cfg.token_provider, AzureEntraTokenProvider)
    assert mysql_cfg.token_provider.scope == AZURE_MYSQL_SCOPE
    assert mysql_cfg.ssl_mode == "verify-full"

    mssql_cfg = configs["mssql"]
    assert isinstance(mssql_cfg, MSSQLConfig)
    assert isinstance(mssql_cfg.token_provider, AzureEntraTokenProvider)
    assert mssql_cfg.token_provider.scope == AZURE_MSSQL_SCOPE
    assert mssql_cfg.encryption == "required"
    assert mssql_cfg.trust_server_certificate is False
    assert mssql_cfg.database == "sqldb"


@pytest.mark.parametrize(
    ("env_map", "expected_host", "expected_instance", "expected_trust"),
    [
        (
            {
                "VERTEBRA_LIVE_MSSQL_NAMED_INSTANCE": r"sqlhost.example.local\SQLEXPRESS",
                "VERTEBRA_LIVE_MSSQL_USER": "sa",
                "VERTEBRA_LIVE_MSSQL_PASSWORD": "test-token-placeholder",
                "VERTEBRA_LIVE_MSSQL_DB": "appdb",
                "VERTEBRA_LIVE_MSSQL_TRUST_CERT": "1",
            },
            "sqlhost.example.local",
            "SQLEXPRESS",
            True,
        ),
        (
            {
                "VERTEBRA_LIVE_MSSQL_HOST": "sqlhost2.example.local",
                "VERTEBRA_LIVE_MSSQL_INSTANCE": "INST01",
                "VERTEBRA_LIVE_MSSQL_USER": "appuser",
                "VERTEBRA_LIVE_MSSQL_PASSWORD": "test-token-placeholder",
                "VERTEBRA_LIVE_MSSQL_DB": "master",
                "VERTEBRA_LIVE_MSSQL_TRUST_CERT": "0",
            },
            "sqlhost2.example.local",
            "INST01",
            False,
        ),
    ],
)
def test_resolve_mssql_named_instance_live_config_sets_port_none(
    env_map: dict[str, str],
    expected_host: str,
    expected_instance: str,
    expected_trust: bool,
) -> None:
    """Verify MSSQL named-instance resolver preserves port=None for MC-SQLR Browser discovery."""
    cfg = resolve_mssql_named_instance_live_config(env_map)
    assert cfg is not None
    assert cfg.host == expected_host
    assert cfg.instance_name == expected_instance
    assert cfg.port is None
    assert cfg.trust_server_certificate is expected_trust


@pytest.mark.live_cloud
async def test_live_aws_rds_iam_select_one() -> None:
    """Dial a live AWS RDS PostgreSQL or MySQL endpoint with SigV4 IAM auth and run SELECT 1."""
    config = resolve_aws_rds_live_config()
    if config is None:
        pytest.skip("Set VERTEBRA_LIVE_AWS_RDS_HOST, VERTEBRA_LIVE_AWS_RDS_USER, and AWS_REGION for live AWS RDS test")

    if isinstance(config, PostgreSQLConfig):
        ensure_module("vertebra.db.adapters.postgres._native", package="vertebra-core[postgres]", extra="postgres")
        async with AsyncPostgreSQLDriver(config) as driver:
            assert await driver.select_value("SELECT 1") == 1
    else:
        ensure_module("vertebra.db.adapters.mysql._native", package="vertebra-core[mysql]", extra="mysql")
        async with AsyncMySQLDriver(config) as driver:
            assert await driver.select_value("SELECT 1") == 1


@pytest.mark.live_cloud
async def test_live_aws_dsql_iam_select_one() -> None:
    """Dial a live AWS Aurora DSQL endpoint with SigV4 IAM auth and run SELECT 1."""
    config = resolve_aws_dsql_live_config()
    if config is None:
        pytest.skip("Set VERTEBRA_LIVE_AWS_DSQL_HOST and AWS_REGION for live AWS Aurora DSQL test")

    ensure_module("vertebra.db.adapters.postgres._native", package="vertebra-core[postgres]", extra="postgres")
    async with AsyncPostgreSQLDriver(config) as driver:
        assert await driver.select_value("SELECT 1") == 1


@pytest.mark.live_cloud
@pytest.mark.parametrize("engine", ["postgres", "mysql", "mssql"])
async def test_live_azure_entra_and_mssql_fedauth_select_one(engine: str) -> None:
    """Dial a configured live Azure Entra PostgreSQL, MySQL, or MSSQL FEDAUTH endpoint and run SELECT 1."""
    configs = resolve_azure_entra_live_config()
    if configs is None or engine not in configs:
        pytest.skip(f"Set VERTEBRA_LIVE_AZURE_{engine.upper()}_HOST for live Azure Entra {engine} test")

    cfg = configs[engine]
    if isinstance(cfg, PostgreSQLConfig):
        ensure_module("vertebra.db.adapters.postgres._native", package="vertebra-core[postgres]", extra="postgres")
        async with AsyncPostgreSQLDriver(cfg) as driver:
            assert await driver.select_value("SELECT 1") == 1
    elif isinstance(cfg, MySQLConfig):
        ensure_module("vertebra.db.adapters.mysql._native", package="vertebra-core[mysql]", extra="mysql")
        async with AsyncMySQLDriver(cfg) as driver:
            assert await driver.select_value("SELECT 1") == 1
    else:
        ensure_module("vertebra.db.adapters.mssql._native", package="vertebra-core[mssql]", extra="mssql")
        async with AsyncMSSQLDriver(cfg) as driver:
            assert await driver.select_value("SELECT 1") == 1


@pytest.mark.live_cloud
async def test_live_mssql_named_instance_browser_resolution_select_one() -> None:
    """Resolve a live SQL Server named instance via MC-SQLR UDP 1434 Browser and run SELECT 1."""
    config = resolve_mssql_named_instance_live_config()
    if config is None:
        pytest.skip(
            "Set VERTEBRA_LIVE_MSSQL_NAMED_INSTANCE (or VERTEBRA_LIVE_MSSQL_HOST and "
            "VERTEBRA_LIVE_MSSQL_INSTANCE) for live MSSQL named-instance test"
        )

    ensure_module("vertebra.db.adapters.mssql._native", package="vertebra-core[mssql]", extra="mssql")
    async with AsyncMSSQLDriver(config) as driver:
        assert await driver.select_value("SELECT 1") == 1
