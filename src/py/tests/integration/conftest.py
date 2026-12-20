"""Clientless pytest-databases Docker harnesses for database, cache, and storage integration tests."""

import importlib.util
import itertools
import os
import platform
import re
import secrets
from collections.abc import Callable, Generator, Iterator, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final
from urllib.parse import quote

import pytest

from tests.integration.conformance_gate import ConformanceGate, ServiceVersionMatrix
from vertebra.db.adapters.db2 import DB2Config
from vertebra.db.adapters.mongodb import MongoDBConfig, SyncMongoDBDriver
from vertebra.db.adapters.mssql import MSSQLConfig
from vertebra.db.adapters.mysql import MySQLConfig, SyncMySQLDriver
from vertebra.db.adapters.oracle import OracleConfig
from vertebra.db.adapters.postgres import PoolerMode, PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.adapters.redis import RedisConfig, SyncRedisDriver
from vertebra.db.adapters.sybase import SybaseConfig
from vertebra.db.adapters.valkey import SyncValkeyDriver, ValkeyConfig
from vertebra.extensions.sqlspec import OracleAsyncConfig, PostgresAsyncConfig

if TYPE_CHECKING:
    from pytest_databases.docker.cockroachdb import CockroachDBService
    from pytest_databases.docker.db2 import Db2Service
    from pytest_databases.docker.mariadb import MariaDBService
    from pytest_databases.docker.mongodb import MongoDBService
    from pytest_databases.docker.mssql import MSSQLService
    from pytest_databases.docker.mysql import MySQLService
    from pytest_databases.docker.oracle import OracleService
    from pytest_databases.docker.pgbouncer import PgBouncerService
    from pytest_databases.docker.postgres import PostgresService
    from pytest_databases.docker.redis import RedisService
    from pytest_databases.docker.sybase import SybaseService
    from pytest_databases.docker.valkey import ValkeyService
    from pytest_databases.types import PostgresServiceProtocol, PostgresXdistIsolationLevel

_ZERO_SKIP_ENV = "VERTEBRA_CONFORMANCE_POSTGRES_REQUIRE_ZERO_SKIPS"
_INTEGRATION_ROOT = Path(__file__).resolve().parent
_GATE_STASH_KEY = pytest.StashKey[ConformanceGate]()
_CONFORMANCE_ENGINES_PROP: Final[str] = ConformanceGate.ENGINES_PROPERTY
_CONTROLLER_PLUGIN_NAME: Final[str] = "vtb_conformance_gate_controller"
_IDENT_COUNTER: Final[Iterator[int]] = itertools.count(1)
_IDENT_SEED: Final[int] = secrets.randbits(24)
_CANDIDATE_DB_PLUGINS: Final[tuple[str, ...]] = (
    "pytest_databases.docker.postgres",
    "pytest_databases.embedded.postgres",
    "pytest_databases.docker.pgbouncer",
    "pytest_databases.docker.cockroachdb",
    "pytest_databases.docker.mysql",
    "pytest_databases.docker.mariadb",
    "pytest_databases.docker.oracle",
    "pytest_databases.docker.mssql",
    "pytest_databases.docker.db2",
    "pytest_databases.docker.mongodb",
    "pytest_databases.docker.sybase",
    "pytest_databases.docker.redis",
    "pytest_databases.docker.valkey",
    "pytest_databases.docker.rustfs",
    "pytest_databases.docker.seaweedfs",
    "pytest_databases.docker.garage",
    "pytest_databases.docker.floci",
    "pytest_databases.docker.azure_blob",
    "pytest_databases.docker.maildotnull",
    "pytest_databases.docker.mailpit",
    "pytest_databases.docker.spanner",
    "pytest_databases.docker.bigquery",
)


class _ConformanceGateControllerPlugin:
    """Controller-side pytest plugin aggregating conformance outcomes across xdist workers."""

    def __init__(self, gate: ConformanceGate) -> None:
        self._gate = gate

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        """Record serialized worker or local reports carrying conformance engine metadata."""
        engines = ConformanceGate.report_engines(report)
        if engines:
            self._gate.record(report.nodeid, engines, report)


def _sanitize_worker_id(worker_id: str) -> str:
    """Normalize an xdist worker identifier to lowercase ``[a-z0-9_]``."""
    sanitized = re.sub(r"[^a-z0-9_]+", "_", worker_id.strip().lower()).strip("_")
    return sanitized or "master"


def make_unique_identifier(
    prefix: str,
    stem: str = "tbl",
    *,
    max_len: int = 63,
    uppercase: bool = False,
) -> str:
    """Build a SQL-safe ``<prefix>_<stem>_<hex6>`` identifier bounded by ``max_len``."""
    clean_prefix = re.sub(r"[^A-Za-z0-9_]+", "_", prefix).strip("_")
    if not clean_prefix:
        clean_prefix = "vtb"
    elif not clean_prefix[0].isalpha():
        clean_prefix = f"vtb_{clean_prefix}"

    clean_stem = re.sub(r"[^A-Za-z0-9_]+", "_", stem).strip("_") or "tbl"
    suffix = f"{(_IDENT_SEED + next(_IDENT_COUNTER)) & 0xFFFFFF:06x}"

    stem_budget = max_len - len(clean_prefix) - len(suffix) - 2
    if stem_budget >= 1:
        truncated_stem = clean_stem[:stem_budget].rstrip("_") or "t"
        identifier = f"{clean_prefix}_{truncated_stem}_{suffix}"
    elif len(clean_prefix) + len(suffix) + 1 <= max_len:
        identifier = f"{clean_prefix}_{suffix}"
    else:
        msg = f"max_len={max_len} is too small for prefix {clean_prefix!r} and 6-char hex suffix"
        raise ValueError(msg)

    return identifier.upper() if uppercase else identifier.lower()


def _register_database_plugins(config: pytest.Config) -> None:
    """Register installed ``pytest_databases`` plugins on ``config`` during integration runs."""
    if importlib.util.find_spec("pytest_databases") is None:
        return
    for plugin in _CANDIDATE_DB_PLUGINS:
        if config.pluginmanager.has_plugin(plugin):
            continue
        if importlib.util.find_spec(plugin) is None:
            continue
        config.pluginmanager.import_plugin(plugin)


def pytest_configure(config: pytest.Config) -> None:
    """Register database plugins, conformance markers, and the active ``ConformanceGate``."""
    _register_database_plugins(config)
    config.addinivalue_line(
        "markers",
        "driver_engine(engine): mark integration test with its target database driver engine",
    )
    config.addinivalue_line(
        "markers",
        "conformance(engine): mark integration test with its target conformance database engine",
    )
    gate = ConformanceGate.from_environ(os.environ)
    config.stash[_GATE_STASH_KEY] = gate
    if (
        gate.active
        and not hasattr(config, "workerinput")
        and not config.pluginmanager.has_plugin(_CONTROLLER_PLUGIN_NAME)
    ):
        config.pluginmanager.register(_ConformanceGateControllerPlugin(gate), name=_CONTROLLER_PLUGIN_NAME)


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Filter integration items to the requested ``VERTEBRA_CONFORMANCE_ENGINES`` lane."""
    gate = config.stash.get(_GATE_STASH_KEY, None)
    if gate is None or not gate.active:
        return
    selected: list[pytest.Item] = []
    deselected: list[pytest.Item] = []
    for item in items:
        if gate.selects(item, _INTEGRATION_ROOT):
            selected.append(item)
        else:
            deselected.append(item)
    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = selected


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[None]) -> Generator[None, Any, None]:
    """Attach serializable conformance engine metadata to reports for controller aggregation."""
    _ = call
    outcome = yield
    gate = item.config.stash.get(_GATE_STASH_KEY, None)
    if gate is not None and gate.active:
        report: pytest.TestReport = outcome.get_result()
        if not any(key == _CONFORMANCE_ENGINES_PROP for key, _ in report.user_properties):
            report.user_properties.append((_CONFORMANCE_ENGINES_PROP, sorted(ConformanceGate.item_engines(item))))


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """Fail the controller pytest session when ``ConformanceGate`` records skips, xfails, or zero runs."""
    _ = exitstatus
    if hasattr(session.config, "workerinput"):
        return
    gate = session.config.stash.get(_GATE_STASH_KEY, None)
    if gate is not None and gate.active and gate.failures():
        session.exitstatus = pytest.ExitCode.TESTS_FAILED


def _postgres_config_from_service(service: "PostgresServiceProtocol") -> PostgreSQLConfig:
    """Build a ``PostgreSQLConfig`` from a ``pytest-databases`` PostgreSQL service."""
    dsn = f"postgresql://{service.user}:{service.password}@{service.host}:{service.port}/{service.database}"
    return PostgreSQLConfig(dsn=dsn)


def is_postgres_conformance_nodeid(nodeid: str) -> bool:
    """Return True when ``nodeid`` belongs to PostgreSQL conformance or live acceptance tests."""
    lowered = nodeid.lower()
    if "postgres" not in lowered:
        return False
    if "test_driver_conformance.py" in lowered or "test_multiprocess_pool_sharing.py" in lowered:
        return "[postgres" in lowered or "-postgres" in lowered
    return (
        "test_postgres_replication_live.py" in lowered
        or "test_postgres_native_features_live.py" in lowered
        or "test_postgres_command_deadlines.py" in lowered
        or "test_postgres_queue_live.py" in lowered
    )


def evaluate_postgres_zero_skip_gate(
    terminalreporter: Any,
    *,
    env: Mapping[str, str] | None = None,
) -> str | None:
    """Return a failure reason when ``VERTEBRA_CONFORMANCE_POSTGRES_REQUIRE_ZERO_SKIPS=1`` detects gaps."""
    resolved_env = os.environ if env is None else env
    if resolved_env.get(_ZERO_SKIP_ENV, "").strip() != "1":
        return None
    stats = getattr(terminalreporter, "stats", {})
    if not isinstance(stats, Mapping):
        return f"{_ZERO_SKIP_ENV}=1 failed: unavailable terminal reporter stats"

    skipped: list[str] = []
    for report in stats.get("skipped", ()):
        nodeid = str(getattr(report, "nodeid", ""))
        if is_postgres_conformance_nodeid(nodeid):
            skipped.append(nodeid)

    deselected: list[str] = []
    for item in stats.get("deselected", ()):
        nodeid = str(getattr(item, "nodeid", item))
        if is_postgres_conformance_nodeid(nodeid):
            deselected.append(nodeid)

    executed: set[str] = set()
    for outcome in ("passed", "failed", "error", "xfailed", "xpassed"):
        for report in stats.get(outcome, ()):
            nodeid = str(getattr(report, "nodeid", ""))
            if not is_postgres_conformance_nodeid(nodeid):
                continue
            when = getattr(report, "when", "call")
            if outcome != "passed" or when == "call":
                executed.add(nodeid)

    if skipped:
        sample = ", ".join(skipped[:5])
        return f"{_ZERO_SKIP_ENV}=1 rejected {len(skipped)} skipped PostgreSQL test(s): {sample}"
    if deselected:
        sample = ", ".join(deselected[:5])
        return f"{_ZERO_SKIP_ENV}=1 rejected {len(deselected)} deselected PostgreSQL test(s): {sample}"
    if not executed:
        return f"{_ZERO_SKIP_ENV}=1 failed: 0 PostgreSQL conformance tests executed"
    return None


def pytest_terminal_summary(terminalreporter: Any, exitstatus: int, config: pytest.Config) -> None:
    """Fail the pytest session when zero-skip conformance enforcement detects skips or zero runs."""
    _ = exitstatus
    if hasattr(config, "workerinput"):
        return
    failures: list[str] = []
    pg_failure = evaluate_postgres_zero_skip_gate(terminalreporter)
    if pg_failure is not None:
        failures.append(pg_failure)
    gate = config.stash.get(_GATE_STASH_KEY, None)
    if gate is not None and gate.active:
        failures.extend(gate.failures())
    if not failures:
        return
    for failure in failures:
        terminalreporter.write_sep("=", failure, red=True, bold=True)
    session = getattr(terminalreporter, "_session", None)
    if session is not None:
        session.exitstatus = pytest.ExitCode.TESTS_FAILED


@pytest.fixture(scope="session")
def postgres_gucs() -> dict[str, str]:
    """Run ephemeral test PostgreSQL containers with non-durable GUCs for faster DDL and inserts."""
    return {
        "fsync": "off",
        "synchronous_commit": "off",
        "full_page_writes": "off",
        "checkpoint_timeout": "1h",
    }


@pytest.fixture(scope="session")
def worker_table_prefix(worker_id: str) -> str:
    """Return a session-scoped SQL-safe table prefix derived from the xdist worker id."""
    return f"vtb_{_sanitize_worker_id(worker_id)}"


@pytest.fixture
def unique_table_name(worker_table_prefix: str) -> Callable[..., str]:
    """Return a factory producing worker-prefixed unique SQL identifiers."""

    def _factory(stem: str = "tbl", *, max_len: int = 63, uppercase: bool = False) -> str:
        return make_unique_identifier(
            worker_table_prefix,
            stem,
            max_len=max_len,
            uppercase=uppercase,
        )

    return _factory


@pytest.fixture(scope="session")
def xdist_postgres_isolation_level() -> "PostgresXdistIsolationLevel":
    """Isolate pytest-xdist workers by template database rather than separate containers."""
    return "template"


@pytest.fixture
def vtb_postgres_config(postgres_service: "PostgresService") -> PostgreSQLConfig:
    """Return a PostgreSQLConfig wired to the pytest-databases PostgresService container."""
    return _postgres_config_from_service(postgres_service)


@pytest.fixture
def vtb_postgres_14_config(postgres_14_service: "PostgresService") -> PostgreSQLConfig:
    """Return a PostgreSQLConfig wired to PostgreSQL 14."""
    return _postgres_config_from_service(postgres_14_service)


@pytest.fixture
def vtb_postgres_15_config(postgres_15_service: "PostgresService") -> PostgreSQLConfig:
    """Return a PostgreSQLConfig wired to PostgreSQL 15."""
    return _postgres_config_from_service(postgres_15_service)


@pytest.fixture
def vtb_postgres_16_config(postgres_16_service: "PostgresService") -> PostgreSQLConfig:
    """Return a PostgreSQLConfig wired to PostgreSQL 16."""
    return _postgres_config_from_service(postgres_16_service)


@pytest.fixture
def vtb_postgres_17_config(postgres_17_service: "PostgresService") -> PostgreSQLConfig:
    """Return a PostgreSQLConfig wired to PostgreSQL 17."""
    return _postgres_config_from_service(postgres_17_service)


@pytest.fixture
def vtb_postgres_18_config(postgres_18_service: "PostgresService") -> PostgreSQLConfig:
    """Return a PostgreSQLConfig wired to PostgreSQL 18."""
    return _postgres_config_from_service(postgres_18_service)


@pytest.fixture
def vtb_postgres_19_config(postgres_19_service: "PostgresService") -> PostgreSQLConfig:
    """Return a PostgreSQLConfig wired to PostgreSQL 19."""
    return _postgres_config_from_service(postgres_19_service)


@pytest.fixture
def vtb_pgvector_config(pgvector_service: "PostgresService") -> PostgreSQLConfig:
    """Return a PostgreSQLConfig wired to the default pgvector PostgreSQL container."""
    return _postgres_config_from_service(pgvector_service)


@pytest.fixture
def vtb_postgres_logical_config(postgres_logical_service: "PostgresService") -> PostgreSQLConfig:
    """Return a PostgreSQLConfig wired to the pytest-databases logical replication PostgreSQL service."""
    dsn = (
        f"postgresql://{postgres_logical_service.user}:{postgres_logical_service.password}"
        f"@{postgres_logical_service.host}:{postgres_logical_service.port}"
        f"/{postgres_logical_service.database}?sslmode=disable"
    )
    return PostgreSQLConfig(dsn=dsn)


def _pgbouncer_config_pair_from_service(
    service: "PgBouncerService",
    pool_mode: PoolerMode,
) -> tuple[PostgreSQLConfig, PostgreSQLConfig]:
    """Build pooled and direct PostgreSQL configs from a ``pytest-databases`` PgBouncer service."""
    direct_config = _postgres_config_from_service(service.upstream)
    pooler_dsn = (
        f"postgresql://{service.user}:{service.password}"
        f"@{service.host}:{service.port}/{service.database}?sslmode=disable"
    )
    return (
        PostgreSQLConfig(
            dsn=pooler_dsn,
            direct_dsn=direct_config.dsn,
            pooler_mode=pool_mode,
            pgbouncer=pool_mode == "transaction",
        ),
        direct_config,
    )


@pytest.fixture
def vtb_pgbouncer_transaction_config(
    pgbouncer_transaction_service: "PgBouncerService",
) -> tuple[PostgreSQLConfig, PostgreSQLConfig]:
    """Return pooled and direct PostgreSQL configs wired to ``pgbouncer_transaction_service``."""
    return _pgbouncer_config_pair_from_service(pgbouncer_transaction_service, "transaction")


@pytest.fixture
def vtb_pgbouncer_statement_config(
    pgbouncer_statement_service: "PgBouncerService",
) -> tuple[PostgreSQLConfig, PostgreSQLConfig]:
    """Return pooled and direct PostgreSQL configs wired to ``pgbouncer_statement_service``."""
    return _pgbouncer_config_pair_from_service(pgbouncer_statement_service, "statement")


@pytest.fixture
def vtb_postgres_driver(vtb_postgres_config: PostgreSQLConfig) -> SyncPostgreSQLDriver:
    """Return a native SyncPostgreSQLDriver wired to the pytest-databases PostgresService container."""
    return SyncPostgreSQLDriver(vtb_postgres_config)


def _mysql_config_from_service(service: "MySQLService | MariaDBService") -> MySQLConfig:
    """Build a ``MySQLConfig`` from a ``pytest-databases`` MySQL or MariaDB service."""
    return MySQLConfig.from_url(f"mysql://{service.user}:{service.password}@{service.host}:{service.port}/{service.db}")


@pytest.fixture
def vtb_mysql_config(request: pytest.FixtureRequest) -> MySQLConfig:
    """Return a MySQLConfig wired to the version-selected pytest-databases MySQLService container."""
    fixture_name = ServiceVersionMatrix.fixture_name("mysql", os.environ)
    mysql_service: MySQLService = request.getfixturevalue(fixture_name)
    return _mysql_config_from_service(mysql_service)


@pytest.fixture
def vtb_mysql_driver(vtb_mysql_config: MySQLConfig) -> SyncMySQLDriver:
    """Return a native SyncMySQLDriver wired to the pytest-databases MySQLService container."""
    return SyncMySQLDriver(vtb_mysql_config)


@pytest.fixture
def vtb_mariadb_config(request: pytest.FixtureRequest) -> MySQLConfig:
    """Return a MySQLConfig wired to the version-selected pytest-databases MariaDBService container."""
    fixture_name = ServiceVersionMatrix.fixture_name("mariadb", os.environ)
    mariadb_service: MariaDBService = request.getfixturevalue(fixture_name)
    return _mysql_config_from_service(mariadb_service)


@pytest.fixture(scope="session")
def oracle_26ai_image() -> str:
    """Pull Oracle Free from GHCR by default to avoid anonymous Docker Hub rate limits in CI."""
    return (
        os.environ.get("VERTEBRA_CONFORMANCE_ORACLE_IMAGE", "").strip()
        or os.environ.get("ORACLE_26AI_IMAGE", "").strip()
        or "ghcr.io/gvenzl/oracle-free:23-slim-faststart"
    )


@pytest.fixture
def vtb_oracle_config(request: pytest.FixtureRequest) -> OracleConfig:
    """Return an OracleConfig wired to the version-selected pytest-databases Oracle container."""
    fixture_name = ServiceVersionMatrix.fixture_name("oracle", os.environ)
    oracle_service: OracleService = request.getfixturevalue(fixture_name)
    return OracleConfig(
        host=oracle_service.host,
        port=oracle_service.port,
        user=oracle_service.user,
        password=oracle_service.password,
        service_name=oracle_service.service_name,
    )


@pytest.fixture
def vtb_mssql_config(request: pytest.FixtureRequest) -> MSSQLConfig:
    """Return a MSSQLConfig wired to the version-selected pytest-databases MSSQLService container."""
    fixture_name = ServiceVersionMatrix.fixture_name("mssql", os.environ)
    mssql_service: MSSQLService = request.getfixturevalue(fixture_name)
    return MSSQLConfig(
        host=mssql_service.host,
        port=mssql_service.port,
        user=mssql_service.user,
        password=mssql_service.password,
        database=mssql_service.database,
        trust_server_certificate=True,
    )


@pytest.fixture
def vtb_db2_config(request: pytest.FixtureRequest) -> DB2Config:
    """Return a DB2Config wired to the version-selected pytest-databases Db2 container."""
    machine = platform.machine().lower()
    if machine not in {"x86_64", "amd64"}:
        pytest.skip(f"IBM Db2 container image requires linux/amd64 (host architecture: {machine})")
    fixture_name = ServiceVersionMatrix.fixture_name("db2", os.environ)
    db2_service: Db2Service = request.getfixturevalue(fixture_name)
    quoted_user = quote(db2_service.username, safe="")
    quoted_password = quote(db2_service.password, safe="")
    quoted_database = quote(db2_service.db_name, safe="")
    dsn = f"db2://{quoted_user}:{quoted_password}@{db2_service.host}:{db2_service.port}/{quoted_database}"
    return DB2Config(
        dsn=dsn,
        host=db2_service.host,
        port=db2_service.port,
        database=db2_service.db_name,
        user=db2_service.username,
        password=db2_service.password,
    )


@pytest.fixture
def vtb_sybase_config(sybase_service: "SybaseService") -> SybaseConfig:
    """Return a SybaseConfig wired to the pytest-databases SybaseService container."""
    return SybaseConfig(
        host=sybase_service.host,
        port=sybase_service.port,
        user=sybase_service.user,
        password=sybase_service.password,
        database=sybase_service.database,
    )


@pytest.fixture
def vtb_redis_config(redis_service: "RedisService") -> RedisConfig:
    """Return a RedisConfig wired to the pytest-databases RedisService container."""
    return RedisConfig.from_url(f"redis://{redis_service.host}:{redis_service.port}/0")


@pytest.fixture
def vtb_redis_driver(vtb_redis_config: RedisConfig) -> SyncRedisDriver:
    """Return a native RESP3 SyncRedisDriver wired to the pytest-databases RedisService container."""
    return SyncRedisDriver(vtb_redis_config)


@pytest.fixture
def vtb_valkey_config(valkey_service: "ValkeyService") -> ValkeyConfig:
    """Return a ValkeyConfig wired to the pytest-databases ValkeyService container."""
    return ValkeyConfig.from_url(f"valkey://{valkey_service.host}:{valkey_service.port}/0")


@pytest.fixture
def vtb_valkey_driver(vtb_valkey_config: ValkeyConfig) -> SyncValkeyDriver:
    """Return a native RESP3 SyncValkeyDriver wired to the pytest-databases ValkeyService container."""
    return SyncValkeyDriver(vtb_valkey_config)


@pytest.fixture
def vtb_mongodb_config(mongodb_service: "MongoDBService") -> MongoDBConfig:
    """Return a MongoDBConfig wired to the pytest-databases MongoDBService container."""
    return MongoDBConfig.from_url(mongodb_service.uri, database=mongodb_service.database)


@pytest.fixture
def vtb_mongodb_driver(vtb_mongodb_config: MongoDBConfig) -> SyncMongoDBDriver:
    """Return a SyncMongoDBDriver wired to the pytest-databases MongoDBService container."""
    return SyncMongoDBDriver(vtb_mongodb_config)


@pytest.fixture
def vtb_cockroachdb_config(cockroachdb_service: "CockroachDBService") -> PostgreSQLConfig:
    """Return a PostgreSQLConfig wired to the pytest-databases CockroachDBService container."""
    return PostgreSQLConfig(dsn=cockroachdb_service.dsn)


@pytest.fixture
def vtb_sqlspec_postgres_config(vtb_postgres_config: PostgreSQLConfig) -> PostgresAsyncConfig:
    """Return a SQLSpec PostgresAsyncConfig wired to the pytest-databases PostgresService container."""
    return PostgresAsyncConfig(vtb_postgres_config)


@pytest.fixture
def vtb_sqlspec_oracle_config(vtb_oracle_config: OracleConfig) -> OracleAsyncConfig:
    """Return a SQLSpec OracleAsyncConfig wired to the pytest-databases Oracle 23ai container."""
    return OracleAsyncConfig(vtb_oracle_config)
