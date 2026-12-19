"""Opt-in live GCP Cloud SQL, AlloyDB, BigQuery, and Spanner integration tests."""

import os
from collections.abc import Mapping
from typing import Literal
from urllib.parse import quote

import pytest

from vertebra.db import DatabaseError, NotSupportedError, ProgrammingError
from vertebra.db.adapters.bigquery import AsyncBigQueryDriver, BigQueryConfig, SyncBigQueryDriver
from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig, SyncMSSQLDriver
from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig, SyncMySQLDriver
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.adapters.spanner import AsyncSpannerDriver, SpannerConfig, SyncSpannerDriver
from vertebra.db.cloud.gcp import AlloyDBConfig, CloudSQLConfig

type CloudSQLEngine = Literal["postgres", "mysql", "mssql"]
type GCPIPType = Literal["PUBLIC", "PRIVATE", "PSC"]

_CLOUD_SQL_INSTANCE_ENV_VARS: dict[CloudSQLEngine, str] = {
    "postgres": "VERTEBRA_LIVE_CLOUD_SQL_POSTGRES_INSTANCE",
    "mysql": "VERTEBRA_LIVE_CLOUD_SQL_MYSQL_INSTANCE",
    "mssql": "VERTEBRA_LIVE_CLOUD_SQL_MSSQL_INSTANCE",
}


def _normalize_gcp_ip_type(raw: str, *, env_var: str) -> GCPIPType:
    """Validate and normalize a GCP Cloud SQL or AlloyDB IP connectivity type."""
    normalized = raw.strip().upper()
    if normalized == "PUBLIC":
        return "PUBLIC"
    if normalized == "PRIVATE":
        return "PRIVATE"
    if normalized == "PSC":
        return "PSC"
    msg = f"Invalid {env_var} value {raw!r}; expected one of 'PUBLIC', 'PRIVATE', 'PSC'"
    raise ValueError(msg)


def _build_postgres_dsn(user: str, password: str, database: str) -> str:
    """Build a PostgreSQL connection URI from credential and database components."""
    encoded_user = quote(user, safe="")
    encoded_db = quote(database, safe="")
    if password:
        encoded_password = quote(password, safe="")
        return f"postgresql://{encoded_user}:{encoded_password}@127.0.0.1:5432/{encoded_db}"
    return f"postgresql://{encoded_user}@127.0.0.1:5432/{encoded_db}"


def resolve_cloud_sql_live_config(
    engine: CloudSQLEngine,
    environ: Mapping[str, str] | None = None,
) -> PostgreSQLConfig | MySQLConfig | MSSQLConfig | None:
    """Resolve an opt-in Cloud SQL live adapter configuration from environment variables."""
    env = os.environ if environ is None else environ
    instance = env.get(_CLOUD_SQL_INSTANCE_ENV_VARS[engine], "").strip()
    if not instance:
        return None
    ip_type = _normalize_gcp_ip_type(
        env.get("VERTEBRA_LIVE_CLOUD_SQL_IP_TYPE", "PUBLIC"),
        env_var="VERTEBRA_LIVE_CLOUD_SQL_IP_TYPE",
    )
    use_iam = env.get("VERTEBRA_LIVE_CLOUD_SQL_IAM", "").strip() == "1"
    password = env.get("VERTEBRA_LIVE_CLOUD_SQL_PASSWORD", "")

    if engine == "postgres":
        user = env.get("VERTEBRA_LIVE_CLOUD_SQL_USER", "").strip() or "postgres"
        database = env.get("VERTEBRA_LIVE_CLOUD_SQL_DB", "").strip() or "postgres"
        return PostgreSQLConfig(
            dsn=_build_postgres_dsn(user, password, database),
            enable_cloud_sql=True,
            cloud_sql_instance=instance,
            cloud_sql_ip_type=ip_type,
            enable_iam_auth=use_iam,
        )
    if engine == "mysql":
        user = env.get("VERTEBRA_LIVE_CLOUD_SQL_USER", "").strip() or "root"
        database = env.get("VERTEBRA_LIVE_CLOUD_SQL_DB", "").strip() or "vertebra"
        return MySQLConfig(
            user=user,
            password=password,
            database=database,
            cloud_sql_instance=instance,
            cloud_sql_ip_type=ip_type,
            enable_iam_auth=use_iam,
        )
    user = env.get("VERTEBRA_LIVE_CLOUD_SQL_USER", "").strip() or "sa"
    database = env.get("VERTEBRA_LIVE_CLOUD_SQL_DB", "").strip() or "master"
    return MSSQLConfig(
        user=user,
        password=password,
        database=database,
        cloud_sql_instance=instance,
        cloudsql_ip_type=ip_type,
        cloudsql_auth_type="IAM" if use_iam else "PASSWORD",
    )


def resolve_alloydb_live_config(environ: Mapping[str, str] | None = None) -> PostgreSQLConfig | None:
    """Resolve an opt-in AlloyDB live PostgreSQL configuration from environment variables."""
    env = os.environ if environ is None else environ
    instance_uri = env.get("VERTEBRA_LIVE_ALLOYDB_INSTANCE_URI", "").strip()
    if not instance_uri:
        return None
    ip_type = _normalize_gcp_ip_type(
        env.get("VERTEBRA_LIVE_ALLOYDB_IP_TYPE", "PUBLIC"),
        env_var="VERTEBRA_LIVE_ALLOYDB_IP_TYPE",
    )
    use_iam = env.get("VERTEBRA_LIVE_ALLOYDB_IAM", "").strip() == "1"
    user = env.get("VERTEBRA_LIVE_ALLOYDB_USER", "").strip() or "postgres"
    password = env.get("VERTEBRA_LIVE_ALLOYDB_PASSWORD", "")
    database = env.get("VERTEBRA_LIVE_ALLOYDB_DB", "").strip() or "postgres"
    return PostgreSQLConfig(
        dsn=_build_postgres_dsn(user, password, database),
        enable_alloydb=True,
        alloydb_instance_uri=instance_uri,
        alloydb_ip_type=ip_type,
        enable_iam_auth=use_iam,
    )


def resolve_bigquery_live_dsn(environ: Mapping[str, str] | None = None) -> str | None:
    """Resolve the opt-in live BigQuery DSN when ``VERTEBRA_LIVE_BIGQUERY=1`` is set."""
    env = os.environ if environ is None else environ
    if env.get("VERTEBRA_LIVE_BIGQUERY", "").strip() != "1":
        return None
    dsn = env.get("VERTEBRA_CONFORMANCE_BIGQUERY_DSN", "").strip()
    return dsn or None


def resolve_spanner_live_dsn(environ: Mapping[str, str] | None = None) -> str | None:
    """Resolve the opt-in live or emulator Spanner DSN when ``VERTEBRA_LIVE_SPANNER=1`` is set."""
    env = os.environ if environ is None else environ
    if env.get("VERTEBRA_LIVE_SPANNER", "").strip() != "1":
        return None
    dsn = env.get("VERTEBRA_CONFORMANCE_SPANNER_DSN", "").strip()
    if dsn:
        return dsn
    emulator_host = env.get("SPANNER_EMULATOR_HOST", "").strip()
    if not emulator_host:
        return None
    endpoint = emulator_host if emulator_host.startswith(("http://", "https://")) else f"http://{emulator_host}"
    project = env.get("GOOGLE_CLOUD_PROJECT", "").strip() or "test-project"
    instance = env.get("SPANNER_INSTANCE_ID", "").strip() or "test-instance"
    database = env.get("SPANNER_DATABASE_ID", "").strip() or "test-database"
    return f"spanner://{project}/{instance}/{database}?endpoint={endpoint}"


def resolve_spanner_emulator_live_dsn(environ: Mapping[str, str] | None = None) -> str | None:
    """Resolve an explicit Spanner emulator DSN when ``VERTEBRA_LIVE_SPANNER=1`` and ``SPANNER_EMULATOR_HOST`` are set."""
    env = os.environ if environ is None else environ
    if env.get("VERTEBRA_LIVE_SPANNER", "").strip() != "1":
        return None
    emulator_host = env.get("SPANNER_EMULATOR_HOST", "").strip()
    if not emulator_host:
        return None
    endpoint = emulator_host if emulator_host.startswith(("http://", "https://")) else f"http://{emulator_host}"
    project = env.get("GOOGLE_CLOUD_PROJECT", "").strip() or "test-project"
    instance = env.get("SPANNER_INSTANCE_ID", "").strip() or "test-instance"
    database = env.get("SPANNER_DATABASE_ID", "").strip() or "test-database"
    return f"spanner://{project}/{instance}/{database}?endpoint={endpoint}"


def resolve_spangres_live_dsn(environ: Mapping[str, str] | None = None) -> str | None:
    """Resolve an explicit live Spangres DSN when ``VERTEBRA_LIVE_SPANNER=1`` is set."""
    env = os.environ if environ is None else environ
    if env.get("VERTEBRA_LIVE_SPANNER", "").strip() != "1":
        return None
    explicit = env.get("VERTEBRA_CONFORMANCE_SPANGRES_DSN", "").strip()
    if explicit:
        return explicit
    candidate = env.get("VERTEBRA_CONFORMANCE_SPANNER_DSN", "").strip()
    if candidate and any(
        token in candidate.lower() for token in ("dialect=spangres", "dialect=postgresql", "dialect=pg")
    ):
        return candidate
    return None


def _is_unsupported_spangres_syntax_error(exc: DatabaseError) -> bool:
    """Return whether ``exc`` reports unsupported Spangres syntax or feature support rather than infra failure."""
    if isinstance(exc, NotSupportedError):
        return True
    if not isinstance(exc, ProgrammingError):
        return False
    lowered = str(exc).lower()
    return any(
        marker in lowered
        for marker in (
            "syntax error",
            "not supported",
            "unsupported",
            "unimplemented",
            "invalid_argument",
            "feature_not_supported",
        )
    )


_SPANGRES_RECURSIVE_CASES: tuple[tuple[str, str], ...] = (
    (
        "recursive_base",
        "WITH RECURSIVE n(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM n WHERE v < 2) SELECT v FROM n ORDER BY v",
    ),
    (
        "recursive_search",
        (
            "WITH RECURSIVE n(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM n WHERE v < 2) "
            "SEARCH DEPTH FIRST BY v SET ord SELECT v FROM n ORDER BY v"
        ),
    ),
    (
        "recursive_cycle",
        (
            "WITH RECURSIVE n(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM n WHERE v < 2) "
            "CYCLE v SET is_cycle USING path SELECT v FROM n ORDER BY v"
        ),
    ),
)


@pytest.mark.parametrize("engine", ["postgres", "mysql", "mssql"])
@pytest.mark.parametrize("raw_instance", [None, "", "   "], ids=["unset", "empty", "whitespace"])
def test_resolve_cloud_sql_live_config_returns_none_when_unset(
    engine: CloudSQLEngine,
    raw_instance: str | None,
) -> None:
    """Verify Cloud SQL live config resolver returns ``None`` when its instance env var is absent or blank."""
    env: dict[str, str] = {}
    if raw_instance is not None:
        env[_CLOUD_SQL_INSTANCE_ENV_VARS[engine]] = raw_instance
    assert resolve_cloud_sql_live_config(engine, env) is None


@pytest.mark.parametrize(
    ("engine", "use_iam", "ip_type"),
    [
        ("postgres", False, "PUBLIC"),
        ("postgres", True, "PRIVATE"),
        ("mysql", False, "PUBLIC"),
        ("mysql", True, "PSC"),
        ("mssql", False, "PUBLIC"),
        ("mssql", True, "PRIVATE"),
    ],
)
def test_resolve_cloud_sql_live_config_builds_engine_structs(
    engine: CloudSQLEngine,
    use_iam: bool,
    ip_type: GCPIPType,
) -> None:
    """Verify Cloud SQL live config resolver populates exact engine config fields."""
    instance = "example-project:us-central1:example-instance"
    env: dict[str, str] = {
        _CLOUD_SQL_INSTANCE_ENV_VARS[engine]: instance,
        "VERTEBRA_LIVE_CLOUD_SQL_USER": "appuser",
        "VERTEBRA_LIVE_CLOUD_SQL_PASSWORD": "test-token-placeholder",
        "VERTEBRA_LIVE_CLOUD_SQL_DB": "appdb",
        "VERTEBRA_LIVE_CLOUD_SQL_IP_TYPE": ip_type.lower(),
        "VERTEBRA_LIVE_CLOUD_SQL_IAM": "1" if use_iam else "0",
    }
    config = resolve_cloud_sql_live_config(engine, env)
    assert config is not None

    if engine == "postgres":
        assert isinstance(config, PostgreSQLConfig)
        assert config.enable_cloud_sql is True
        assert config.cloud_sql_instance == instance
        assert config.cloud_sql_ip_type == ip_type
        assert config.enable_iam_auth is use_iam
        assert "appuser:test-token-placeholder@127.0.0.1:5432/appdb" in config.dsn
    elif engine == "mysql":
        assert isinstance(config, MySQLConfig)
        assert config.user == "appuser"
        assert config.password == "test-token-placeholder"
        assert config.database == "appdb"
        assert config.cloud_sql_instance == instance
        assert config.cloud_sql_ip_type == ip_type
        assert config.enable_iam_auth is use_iam
    else:
        assert isinstance(config, MSSQLConfig)
        assert config.user == "appuser"
        assert config.password == "test-token-placeholder"
        assert config.database == "appdb"
        assert config.cloud_sql_instance == instance
        assert config.cloudsql_ip_type == ip_type
        assert config.cloudsql_auth_type == ("IAM" if use_iam else "PASSWORD")

    dialer_config = config.to_cloud_dialer_config()
    assert isinstance(dialer_config, CloudSQLConfig)
    assert dialer_config.instance_connection_name == instance
    assert dialer_config.ip_type == ip_type
    assert dialer_config.enable_iam_auth is use_iam
    assert dialer_config.port == 3307


@pytest.mark.parametrize("raw_uri", [None, "", "  "], ids=["unset", "empty", "whitespace"])
def test_resolve_alloydb_live_config_returns_none_when_unset(raw_uri: str | None) -> None:
    """Verify AlloyDB live config resolver returns ``None`` when its instance URI env var is absent or blank."""
    env: dict[str, str] = {}
    if raw_uri is not None:
        env["VERTEBRA_LIVE_ALLOYDB_INSTANCE_URI"] = raw_uri
    assert resolve_alloydb_live_config(env) is None


@pytest.mark.parametrize(
    ("use_iam", "ip_type"),
    [
        (False, "PUBLIC"),
        (True, "PRIVATE"),
        (True, "PSC"),
    ],
)
def test_resolve_alloydb_live_config_builds_postgres_struct(use_iam: bool, ip_type: GCPIPType) -> None:
    """Verify AlloyDB live config resolver populates ``PostgreSQLConfig`` and ``AlloyDBConfig`` fields."""
    instance_uri = "projects/example-project/locations/us-central1/clusters/example-cluster/instances/primary"
    env: dict[str, str] = {
        "VERTEBRA_LIVE_ALLOYDB_INSTANCE_URI": instance_uri,
        "VERTEBRA_LIVE_ALLOYDB_USER": "alloyuser",
        "VERTEBRA_LIVE_ALLOYDB_PASSWORD": "test-token-placeholder",
        "VERTEBRA_LIVE_ALLOYDB_DB": "alloydb",
        "VERTEBRA_LIVE_ALLOYDB_IP_TYPE": ip_type.lower(),
        "VERTEBRA_LIVE_ALLOYDB_IAM": "1" if use_iam else "0",
    }
    config = resolve_alloydb_live_config(env)
    assert isinstance(config, PostgreSQLConfig)
    assert config.enable_alloydb is True
    assert config.alloydb_instance_uri == instance_uri
    assert config.alloydb_ip_type == ip_type
    assert config.enable_iam_auth is use_iam
    assert "alloyuser:test-token-placeholder@127.0.0.1:5432/alloydb" in config.dsn

    dialer_config = config.to_cloud_dialer_config()
    assert isinstance(dialer_config, AlloyDBConfig)
    assert dialer_config.instance_uri == instance_uri
    assert dialer_config.ip_type == ip_type
    assert dialer_config.enable_iam_auth is use_iam
    assert dialer_config.port == 5433


@pytest.mark.parametrize("bad_ip_type", ["INVALID", "INTERNAL", "VPC"])
def test_resolve_gcp_ip_type_rejects_invalid_values(bad_ip_type: str) -> None:
    """Verify invalid IP types raise ``ValueError`` for both Cloud SQL and AlloyDB resolvers."""
    with pytest.raises(ValueError, match="VERTEBRA_LIVE_CLOUD_SQL_IP_TYPE"):
        resolve_cloud_sql_live_config(
            "postgres",
            {
                "VERTEBRA_LIVE_CLOUD_SQL_POSTGRES_INSTANCE": "example-project:us-central1:example-instance",
                "VERTEBRA_LIVE_CLOUD_SQL_IP_TYPE": bad_ip_type,
            },
        )
    with pytest.raises(ValueError, match="VERTEBRA_LIVE_ALLOYDB_IP_TYPE"):
        resolve_alloydb_live_config(
            {
                "VERTEBRA_LIVE_ALLOYDB_INSTANCE_URI": (
                    "projects/example-project/locations/us-central1/clusters/example-cluster/instances/primary"
                ),
                "VERTEBRA_LIVE_ALLOYDB_IP_TYPE": bad_ip_type,
            }
        )


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({}, None),
        ({"VERTEBRA_CONFORMANCE_BIGQUERY_DSN": "bigquery://example-project/dataset"}, None),
        ({"VERTEBRA_LIVE_BIGQUERY": "0", "VERTEBRA_CONFORMANCE_BIGQUERY_DSN": "bigquery://example-project"}, None),
        ({"VERTEBRA_LIVE_BIGQUERY": "1"}, None),
        (
            {
                "VERTEBRA_LIVE_BIGQUERY": "1",
                "VERTEBRA_CONFORMANCE_BIGQUERY_DSN": "bigquery://example-project/analytics",
            },
            "bigquery://example-project/analytics",
        ),
    ],
    ids=["empty", "flag_missing", "flag_zero", "dsn_missing", "enabled"],
)
def test_resolve_bigquery_live_dsn(env: dict[str, str], expected: str | None) -> None:
    """Verify BigQuery live DSN resolution gates on ``VERTEBRA_LIVE_BIGQUERY=1``."""
    assert resolve_bigquery_live_dsn(env) == expected


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({}, None),
        ({"VERTEBRA_CONFORMANCE_SPANNER_DSN": "spanner://example-project/inst/db"}, None),
        ({"VERTEBRA_LIVE_SPANNER": "0", "SPANNER_EMULATOR_HOST": "127.0.0.1:9010"}, None),
        ({"VERTEBRA_LIVE_SPANNER": "1"}, None),
        (
            {
                "VERTEBRA_LIVE_SPANNER": "1",
                "VERTEBRA_CONFORMANCE_SPANNER_DSN": "spangres://example-project/inst/pgdb",
            },
            "spangres://example-project/inst/pgdb",
        ),
        (
            {
                "VERTEBRA_LIVE_SPANNER": "1",
                "SPANNER_EMULATOR_HOST": "127.0.0.1:9010",
            },
            "spanner://test-project/test-instance/test-database?endpoint=http://127.0.0.1:9010",
        ),
    ],
    ids=["empty", "flag_missing", "flag_zero", "dsn_and_emulator_missing", "explicit_dsn", "emulator_host"],
)
def test_resolve_spanner_live_dsn(env: dict[str, str], expected: str | None) -> None:
    """Verify Spanner live DSN resolution gates on ``VERTEBRA_LIVE_SPANNER=1`` and supports emulator URIs."""
    resolved = resolve_spanner_live_dsn(env)
    assert resolved == expected
    if resolved is not None:
        cfg = SpannerConfig.from_dsn(resolved)
        assert cfg.effective_project_id()


@pytest.mark.live_cloud
@pytest.mark.live_gcp
@pytest.mark.parametrize("engine", ["postgres", "mysql", "mssql"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_live_cloud_sql_mtls_and_select_one(
    engine: CloudSQLEngine,
    mode: Literal["sync", "async"],
) -> None:
    """Verify zero-sidecar Cloud SQL (:3307) mTLS connection and ``SELECT 1`` roundtrip."""
    config = resolve_cloud_sql_live_config(engine)
    if config is None:
        pytest.skip(f"Cloud SQL {engine} live test requires {_CLOUD_SQL_INSTANCE_ENV_VARS[engine]}")

    if isinstance(config, PostgreSQLConfig):
        pytest.importorskip("vertebra.db.adapters.postgres._native")
        if mode == "sync":
            with SyncPostgreSQLDriver(config) as pg_sync:
                assert pg_sync.select_value("SELECT 1") == 1
        else:
            async with AsyncPostgreSQLDriver(config) as pg_async:
                assert await pg_async.select_value("SELECT 1") == 1
    elif isinstance(config, MySQLConfig):
        pytest.importorskip("vertebra.db.adapters.mysql._native")
        if mode == "sync":
            with SyncMySQLDriver(config) as mysql_sync:
                assert mysql_sync.select_value("SELECT 1") == 1
        else:
            async with AsyncMySQLDriver(config) as mysql_async:
                assert await mysql_async.select_value("SELECT 1") == 1
    else:
        pytest.importorskip("vertebra.db.adapters.mssql._native")
        if mode == "sync":
            with SyncMSSQLDriver(config) as mssql_sync:
                assert mssql_sync.select_value("SELECT 1") == 1
        else:
            async with AsyncMSSQLDriver(config) as mssql_async:
                assert await mssql_async.select_value("SELECT 1") == 1


@pytest.mark.live_cloud
@pytest.mark.live_gcp
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_live_alloydb_metadata_exchange_and_select_one(mode: Literal["sync", "async"]) -> None:
    """Verify zero-sidecar AlloyDB (:5433) mTLS, MetadataExchangeRequest, and ``SELECT 1`` roundtrip."""
    config = resolve_alloydb_live_config()
    if config is None:
        pytest.skip("AlloyDB live test requires VERTEBRA_LIVE_ALLOYDB_INSTANCE_URI")

    pytest.importorskip("vertebra.db.adapters.postgres._native")
    dialer_config = config.to_cloud_dialer_config()
    assert isinstance(dialer_config, AlloyDBConfig)
    assert dialer_config.port == 5433

    if mode == "sync":
        with SyncPostgreSQLDriver(config) as driver:
            assert driver.select_value("SELECT 1") == 1
    else:
        async with AsyncPostgreSQLDriver(config) as driver:
            assert await driver.select_value("SELECT 1") == 1


@pytest.mark.live_cloud
@pytest.mark.live_gcp
@pytest.mark.parametrize("service", ["bigquery", "spanner"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_live_bigquery_and_spanner_driver_select_one(
    service: Literal["bigquery", "spanner"],
    mode: Literal["sync", "async"],
) -> None:
    """Verify live BigQuery and Spanner/Spangres drivers execute ``SELECT 1`` when opted in."""
    if service == "bigquery":
        dsn = resolve_bigquery_live_dsn()
        if dsn is None:
            pytest.skip("BigQuery live test requires VERTEBRA_LIVE_BIGQUERY=1 and VERTEBRA_CONFORMANCE_BIGQUERY_DSN")
        pytest.importorskip("vertebra.db.adapters.bigquery._native")
        bq_config = BigQueryConfig.from_dsn(dsn)
        if mode == "sync":
            with SyncBigQueryDriver(bq_config) as bq_sync:
                assert bq_sync.select_value("SELECT 1") == 1
        else:
            async with AsyncBigQueryDriver(bq_config) as bq_async:
                assert await bq_async.select_value("SELECT 1") == 1
        return

    dsn = resolve_spanner_live_dsn()
    if dsn is None:
        pytest.skip(
            "Spanner live test requires VERTEBRA_LIVE_SPANNER=1 and "
            "VERTEBRA_CONFORMANCE_SPANNER_DSN or SPANNER_EMULATOR_HOST"
        )
    pytest.importorskip("vertebra.db.adapters.spanner._native")
    spanner_config = SpannerConfig.from_dsn(dsn)
    if mode == "sync":
        with SyncSpannerDriver(spanner_config) as spanner_sync:
            assert spanner_sync.select_value("SELECT 1") == 1
    else:
        async with AsyncSpannerDriver(spanner_config) as spanner_async:
            assert await spanner_async.select_value("SELECT 1") == 1


@pytest.mark.live_cloud
@pytest.mark.live_gcp
@pytest.mark.parametrize("finish_action", ["commit", "rollback"])
def test_live_spanner_lazy_begin_sync_emulator(finish_action: Literal["commit", "rollback"]) -> None:
    """Verify synchronous Spanner ``lazy_begin=True`` inline transaction lifecycle on the emulator."""
    dsn = resolve_spanner_emulator_live_dsn()
    if dsn is None:
        pytest.skip("Spanner emulator lazy_begin test requires VERTEBRA_LIVE_SPANNER=1 and SPANNER_EMULATOR_HOST")
    pytest.importorskip("vertebra.db.adapters.spanner._native")
    config = SpannerConfig.from_dsn(dsn)
    with SyncSpannerDriver(config) as driver:
        driver.begin(lazy_begin=True)
        active_tx = driver._active_transaction
        assert active_tx is not None
        assert active_tx.lazy_begin is True
        assert active_tx.transaction_id == b""
        assert driver.select_value("SELECT 1") == 1
        assert len(active_tx.transaction_id) > 0
        if finish_action == "commit":
            driver.commit()
        else:
            driver.rollback()

        driver.begin(lazy_begin=True)
        pending_tx = driver._active_transaction
        assert pending_tx is not None
        assert pending_tx.transaction_id == b""
        driver.rollback()


@pytest.mark.live_cloud
@pytest.mark.live_gcp
@pytest.mark.parametrize("finish_action", ["commit", "rollback"])
async def test_live_spanner_lazy_begin_async_emulator(
    finish_action: Literal["commit", "rollback"],
) -> None:
    """Verify asynchronous Spanner ``lazy_begin=True`` inline transaction lifecycle on the emulator."""
    dsn = resolve_spanner_emulator_live_dsn()
    if dsn is None:
        pytest.skip("Spanner emulator lazy_begin test requires VERTEBRA_LIVE_SPANNER=1 and SPANNER_EMULATOR_HOST")
    pytest.importorskip("vertebra.db.adapters.spanner._native")
    config = SpannerConfig.from_dsn(dsn)
    async with AsyncSpannerDriver(config) as driver:
        await driver.begin(lazy_begin=True)
        active_tx = driver._active_transaction
        assert active_tx is not None
        assert active_tx.lazy_begin is True
        assert active_tx.transaction_id == b""
        assert await driver.select_value("SELECT 1") == 1
        assert len(active_tx.transaction_id) > 0
        if finish_action == "commit":
            await driver.commit()
        else:
            await driver.rollback()

        await driver.begin(lazy_begin=True)
        pending_tx = driver._active_transaction
        assert pending_tx is not None
        assert pending_tx.transaction_id == b""
        await driver.rollback()


@pytest.mark.live_cloud
@pytest.mark.live_gcp
@pytest.mark.parametrize(("variant", "sql"), _SPANGRES_RECURSIVE_CASES, ids=[c[0] for c in _SPANGRES_RECURSIVE_CASES])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_live_spangres_recursive_cte_syntax(
    variant: str,
    sql: str,
    mode: Literal["sync", "async"],
) -> None:
    """Measure hosted Spangres recursive CTE, SEARCH, and CYCLE syntax support separately from routing."""
    dsn = resolve_spangres_live_dsn()
    if dsn is None:
        pytest.skip(
            "Spangres live syntax test requires VERTEBRA_LIVE_SPANNER=1 and an explicit "
            "VERTEBRA_CONFORMANCE_SPANGRES_DSN (or Spangres dialect in VERTEBRA_CONFORMANCE_SPANNER_DSN)"
        )
    pytest.importorskip("vertebra.db.adapters.spanner._native")
    config = SpannerConfig.from_dsn(dsn)
    try:
        if mode == "sync":
            with SyncSpannerDriver(config) as spanner_sync:
                rows = spanner_sync.select(sql)
        else:
            async with AsyncSpannerDriver(config) as spanner_async:
                rows = await spanner_async.select(sql)
    except DatabaseError as exc:
        if _is_unsupported_spangres_syntax_error(exc):
            status = exc.sqlstate or type(exc).__name__
            pytest.xfail(f"Spangres backend reported unsupported syntax for {variant} (status={status})")
        raise

    values = [next(iter(row.values())) for row in rows]
    assert values == [1, 2]
