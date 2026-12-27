"""CockroachDB container integration suite and offline option-contract tests."""

import os
import uuid
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any, Literal

import pytest

from tests._support import settle
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.adapters.postgres.options import build_native_client_options
from vertebra.db.driver import DatabaseError
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.module_loader import ensure_module

_DOCKER_ENV = "VERTEBRA_CONFORMANCE_DOCKER"
_LIVE_COCKROACHDB_ENV = "VERTEBRA_LIVE_COCKROACHDB"
_CONFORMANCE_ENGINES_ENV = "VERTEBRA_CONFORMANCE_ENGINES"
_COCKROACHDB_DSN_ENV = "VERTEBRA_CONFORMANCE_COCKROACHDB_DSN"
_COCKROACHDB_CLUSTER_ENV = "VERTEBRA_CONFORMANCE_COCKROACHDB_CLUSTER"


def _requested_conformance_engines(environ: Mapping[str, str] | None = None) -> frozenset[str]:
    """Parse normalized engine names from ``VERTEBRA_CONFORMANCE_ENGINES``."""
    env = os.environ if environ is None else environ
    raw = env.get(_CONFORMANCE_ENGINES_ENV, "")
    return frozenset(tok.strip().lower() for tok in raw.split(",") if tok.strip())


def _cockroachdb_opted_in(environ: Mapping[str, str] | None = None) -> bool:
    """Return True when CockroachDB live integration tests are explicitly opted in."""
    env = os.environ if environ is None else environ
    if env.get(_COCKROACHDB_DSN_ENV, "").strip():
        return True
    if env.get(_DOCKER_ENV, "").strip() == "1":
        return True
    if env.get(_LIVE_COCKROACHDB_ENV, "").strip() == "1":
        return True
    return "cockroachdb" in _requested_conformance_engines(env)


def _ensure_postgres_extension_for_cockroachdb() -> None:
    """Require compiled ``vertebra.db.adapters.postgres._native``, failing under Docker conformance and skipping locally."""
    try:
        ensure_module("vertebra.db.adapters.postgres._native", package="vertebra-core[postgres]", extra="postgres")
    except MissingDependencyError:
        reason = "CockroachDB live tests require the vertebra.db.adapters.postgres._native native module"
        if os.environ.get(_DOCKER_ENV, "").strip() == "1" or "cockroachdb" in _requested_conformance_engines():
            pytest.fail(reason, pytrace=False)
        pytest.skip(reason)


@pytest.fixture
def _cockroachdb_config(request: pytest.FixtureRequest) -> PostgreSQLConfig:
    """Resolve a live ``PostgreSQLConfig`` for CockroachDB or skip cleanly offline before Docker starts."""
    if not _cockroachdb_opted_in():
        pytest.skip(
            "CockroachDB live tests require "
            f"{_COCKROACHDB_DSN_ENV}, {_DOCKER_ENV}=1, {_LIVE_COCKROACHDB_ENV}=1, "
            f"or cockroachdb in {_CONFORMANCE_ENGINES_ENV}"
        )
    _ensure_postgres_extension_for_cockroachdb()
    env_dsn = os.environ.get(_COCKROACHDB_DSN_ENV, "").strip()
    if env_dsn:
        return PostgreSQLConfig.from_url(env_dsn)
    cfg = request.getfixturevalue("vtb_cockroachdb_config")
    assert isinstance(cfg, PostgreSQLConfig)
    return cfg


@asynccontextmanager
async def _open_driver(
    mode: Literal["sync", "async"],
    config: PostgreSQLConfig,
) -> AsyncIterator[SyncPostgreSQLDriver | AsyncPostgreSQLDriver]:
    """Open and close either a sync or async PostgreSQL driver matching ``mode``."""
    if mode == "async":
        async_driver = AsyncPostgreSQLDriver(config)
        try:
            yield async_driver
        finally:
            await async_driver.close()
    else:
        sync_driver = SyncPostgreSQLDriver(config)
        try:
            yield sync_driver
        finally:
            sync_driver.close()


async def _run_cockroach_retry_loop(
    mode: Literal["sync", "async"],
    tx: SyncPostgreSQLDriver | AsyncPostgreSQLDriver,
    table_name: str,
) -> tuple[int, bool]:
    """Execute a 2-attempt ``SAVEPOINT cockroach_restart`` retry loop triggered by ``force_retry``."""
    saw_retry_error = False
    attempts = 0
    for attempt in range(2):
        attempts += 1
        try:
            if attempt == 0:
                await settle(mode, tx.select_one("SELECT crdb_internal.force_retry('1h')"))
            await settle(
                mode,
                tx.execute(f"INSERT INTO {table_name} (id, note) VALUES ($1, $2)", (1, "after-retry")),
            )
            await settle(mode, tx.execute("RELEASE SAVEPOINT cockroach_restart"))
            break
        except DatabaseError as exc:
            assert exc.sqlstate == "40001"
            saw_retry_error = True
            await settle(mode, tx.execute("ROLLBACK TO SAVEPOINT cockroach_restart"))
    return attempts, saw_retry_error


@pytest.mark.parametrize(
    ("dsn", "cockroach_cluster", "session_gucs", "expected_options"),
    [
        (
            "postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable",
            "demo-cluster-1234",
            {},
            "--cluster=demo-cluster-1234",
        ),
        (
            "postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable&cockroach_cluster=from-url-42",
            None,
            {},
            "--cluster=from-url-42",
        ),
        (
            "postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable",
            "override-cluster-9",
            {"options": "-c search_path=public --cluster=stale-cluster"},
            "-c search_path=public --cluster=override-cluster-9",
        ),
    ],
)
def test_cockroachdb_config_cluster_option_construction(
    dsn: str,
    cockroach_cluster: str | None,
    session_gucs: dict[str, str],
    expected_options: str,
) -> None:
    """Verify ``PostgreSQLConfig`` builds and merges ``--cluster=<id>`` startup options offline."""
    if cockroach_cluster is None:
        cfg = PostgreSQLConfig.from_url(dsn, session_gucs=session_gucs)
    else:
        cfg = PostgreSQLConfig(dsn=dsn, cockroach_cluster=cockroach_cluster, session_gucs=session_gucs)

    gucs = cfg.build_session_gucs()
    assert gucs["options"] == expected_options

    native_opts = build_native_client_options(cfg, env={})
    assert native_opts.session_gucs["options"] == expected_options

    other_cfg = PostgreSQLConfig(dsn=dsn, cockroach_cluster="distinct-cluster-id")
    assert cfg.pool_key() != other_cfg.pool_key()


@pytest.mark.parametrize(
    "bad_cluster",
    [
        "",
        "   ",
        "cluster with spaces",
        "cluster\ttab",
        "cluster\nnewline",
        "cluster\x00nul",
    ],
)
def test_cockroachdb_config_rejects_invalid_cluster_id(bad_cluster: str) -> None:
    """Verify ``PostgreSQLConfig`` rejects empty, whitespace, or NUL ``cockroach_cluster`` values."""
    with pytest.raises(ImproperConfigurationError, match="cockroach_cluster"):
        PostgreSQLConfig(
            dsn="postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable",
            cockroach_cluster=bad_cluster,
        )


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({}, False),
        ({_CONFORMANCE_ENGINES_ENV: "sqlite,duckdb"}, False),
        ({_DOCKER_ENV: "0", _LIVE_COCKROACHDB_ENV: "0"}, False),
        ({_COCKROACHDB_DSN_ENV: "postgresql://root@127.0.0.1:26257/defaultdb?sslmode=disable"}, True),
        ({_DOCKER_ENV: "1"}, True),
        ({_LIVE_COCKROACHDB_ENV: "1"}, True),
        ({_CONFORMANCE_ENGINES_ENV: "cockroachdb"}, True),
        ({_CONFORMANCE_ENGINES_ENV: "sqlite, CockroachDB "}, True),
    ],
)
def test_cockroachdb_live_opt_in_env_detection(env: dict[str, str], expected: bool) -> None:
    """Verify live CockroachDB opt-in detection gates container startup cleanly when offline."""
    assert _cockroachdb_opted_in(env) is expected


@pytest.mark.driver_engine("cockroachdb")
@pytest.mark.live_cockroachdb
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cockroachdb_crdb_version_and_parameterized_roundtrip(
    _cockroachdb_config: PostgreSQLConfig,
    mode: Literal["sync", "async"],
) -> None:
    """Verify CockroachDB version detection and parameterized DDL/DML roundtrip across sync and async."""
    table_name = f"vtb_crdb_live_{uuid.uuid4().hex[:8]}"
    async with _open_driver(mode, _cockroachdb_config) as driver:
        version_row: Any = await settle(mode, driver.select_one("SELECT version() AS ver"))
        assert "CockroachDB" in str(version_row["ver"])
        crdb_row: Any = await settle(mode, driver.select_one("SHOW crdb_version"))
        assert "CockroachDB" in " ".join(str(val) for val in crdb_row.values())

        await settle(
            mode,
            driver.execute(
                f"CREATE TABLE {table_name} (id INT4 PRIMARY KEY, label TEXT NOT NULL, amount INT4 NOT NULL)"
            ),
        )
        try:
            await settle(
                mode,
                driver.execute(
                    f"INSERT INTO {table_name} (id, label, amount) VALUES ($1, $2, $3)",
                    (1, "alpha", 100),
                ),
            )
            inserted: Any = await settle(
                mode,
                driver.select_one(f"SELECT id, label, amount FROM {table_name} WHERE id = $1", (1,)),
            )
            assert inserted["id"] == 1
            assert inserted["label"] == "alpha"
            assert inserted["amount"] == 100

            await settle(
                mode,
                driver.execute(
                    f"UPDATE {table_name} SET label = $1, amount = $2 WHERE id = $3",
                    ("beta", 250, 1),
                ),
            )
            updated: Any = await settle(
                mode,
                driver.select_one(f"SELECT id, label, amount FROM {table_name} WHERE id = $1", (1,)),
            )
            assert updated["label"] == "beta"
            assert updated["amount"] == 250

            await settle(mode, driver.execute(f"DELETE FROM {table_name} WHERE id = $1", (1,)))
            deleted = await settle(
                mode,
                driver.select_one_or_none(f"SELECT id FROM {table_name} WHERE id = $1", (1,)),
            )
            assert deleted is None
        finally:
            await settle(mode, driver.execute(f"DROP TABLE IF EXISTS {table_name}"))


@pytest.mark.driver_engine("cockroachdb")
@pytest.mark.live_cockroachdb
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cockroachdb_cluster_option_forwarding(
    _cockroachdb_config: PostgreSQLConfig,
    mode: Literal["sync", "async"],
) -> None:
    """Verify ``cockroach_cluster`` forwards ``--cluster=<id>`` over the live startup handshake."""
    configured_cluster = os.environ.get(_COCKROACHDB_CLUSTER_ENV, "").strip()
    if configured_cluster:
        routed_cfg = PostgreSQLConfig(dsn=_cockroachdb_config.dsn, cockroach_cluster=configured_cluster)
        async with _open_driver(mode, routed_cfg) as driver:
            row: Any = await settle(mode, driver.select_one("SELECT 1 AS ok"))
            assert row["ok"] == 1
        return

    unknown_cluster = f"nonexistent-vtb-cluster-{uuid.uuid4().hex[:8]}"
    routed_cfg = PostgreSQLConfig(dsn=_cockroachdb_config.dsn, cockroach_cluster=unknown_cluster)
    assert routed_cfg.build_session_gucs()["options"] == f"--cluster={unknown_cluster}"
    async with _open_driver(mode, routed_cfg) as driver:
        with pytest.raises(DatabaseError):
            await settle(mode, driver.select_one("SELECT 1 AS ok"))


@pytest.mark.driver_engine("cockroachdb")
@pytest.mark.live_cockroachdb
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cockroachdb_savepoint_retry_and_reset_all_pooling(
    _cockroachdb_config: PostgreSQLConfig,
    mode: Literal["sync", "async"],
) -> None:
    """Verify ``SAVEPOINT cockroach_restart`` retry on SQLSTATE 40001 and ``RESET ALL`` pool return."""
    table_name = f"vtb_crdb_retry_{uuid.uuid4().hex[:8]}"
    pooled_cfg = PostgreSQLConfig(dsn=_cockroachdb_config.dsn, min_size=1, max_size=1)
    async with _open_driver(mode, pooled_cfg) as driver:
        await settle(
            mode,
            driver.execute(f"CREATE TABLE {table_name} (id INT4 PRIMARY KEY, note TEXT NOT NULL)"),
        )
        try:
            if mode == "async":
                assert isinstance(driver, AsyncPostgreSQLDriver)
                async with driver.transaction() as async_tx:
                    await async_tx.execute("SET LOCAL allow_unsafe_internals = on")
                    await async_tx.execute("SAVEPOINT cockroach_restart")
                    attempts, saw_retry_error = await _run_cockroach_retry_loop(mode, async_tx, table_name)
            else:
                assert isinstance(driver, SyncPostgreSQLDriver)
                with driver.transaction() as sync_tx:
                    sync_tx.execute("SET LOCAL allow_unsafe_internals = on")
                    sync_tx.execute("SAVEPOINT cockroach_restart")
                    attempts, saw_retry_error = await _run_cockroach_retry_loop(mode, sync_tx, table_name)

            assert attempts == 2
            assert saw_retry_error is True

            committed: Any = await settle(
                mode,
                driver.select_one(f"SELECT id, note FROM {table_name} WHERE id = $1", (1,)),
            )
            assert committed["id"] == 1
            assert committed["note"] == "after-retry"

            await settle(mode, driver.execute("SET application_name = 'vtb_crdb_dirty_session'"))
            clean_app: Any = await settle(mode, driver.select_one("SHOW application_name"))
            assert "vtb_crdb_dirty_session" not in " ".join(str(val) for val in clean_app.values())
        finally:
            await settle(mode, driver.execute(f"DROP TABLE IF EXISTS {table_name}"))
