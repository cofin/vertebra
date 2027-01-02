"""Unit tests for optional database driver wheel isolation and `MissingDependencyError` contracts."""

import asyncio
import subprocess
import sys
import tarfile
import tomllib
import zipfile
from collections.abc import Callable
from io import BytesIO
from pathlib import Path
from typing import Any

import pytest
from tools.scripts.verify_wheels import (
    COMPANION_SPECS,
    STANDALONE_SPECS,
    CompanionPackage,
    StandalonePackage,
    verify_companion_sdist_contents,
    verify_companion_wheel_contents,
    verify_core_wheel_excludes_companion,
    verify_server_wheel,
    verify_slim_core_wheel,
    verify_standalone_package,
)
from tools.scripts.verify_wheels import (
    main as verify_wheels_main,
)

from vertebra import _vertebra
from vertebra.build import _bundler
from vertebra.db.adapters.bigquery import AsyncBigQueryDriver, SyncBigQueryDriver
from vertebra.db.adapters.databricks import AsyncDatabricksDriver, DatabricksConfig, SyncDatabricksDriver
from vertebra.db.adapters.databricks.core import DatabricksCore
from vertebra.db.adapters.db2 import AsyncDB2Driver, DB2Config, SyncDB2Driver
from vertebra.db.adapters.db2.core import DB2Core
from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, DuckDBConfig, SyncDuckDBDriver
from vertebra.db.adapters.mongodb import AsyncMongoDBDriver, MongoDBConfig, SyncMongoDBDriver
from vertebra.db.adapters.mongodb.core import load_native_mongodb
from vertebra.db.adapters.mssql import AsyncMSSQLDriver, SyncMSSQLDriver
from vertebra.db.adapters.mysql import AsyncMySQLDriver, SyncMySQLDriver
from vertebra.db.adapters.oracle import AsyncOracleDriver, SyncOracleDriver
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, SyncPostgreSQLDriver
from vertebra.db.adapters.redis import AsyncRedisDriver, SyncRedisDriver
from vertebra.db.adapters.snowflake import AsyncSnowflakeDriver, SnowflakeConfig, SyncSnowflakeDriver
from vertebra.db.adapters.snowflake.core import SnowflakeCore
from vertebra.db.adapters.spanner import AsyncSpannerDriver, SyncSpannerDriver
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.db.adapters.sybase import AsyncSybaseDriver, SyncSybaseDriver
from vertebra.db.adapters.sybase.core import SybaseCore
from vertebra.db.adapters.valkey import AsyncValkeyDriver, SyncValkeyDriver
from vertebra.db.lake import AsyncLakeCatalog, IcebergCatalogConfig, SyncLakeCatalog
from vertebra.extensions.wire import ensure_native_module as wire_ensure_native
from vertebra.framework.queues.backends.postgres import PostgreSQLQueueBackend
from vertebra.storage.signing import ensure_native_module as storage_ensure_native
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import reset_dependency_cache

_REPO_ROOT = Path(__file__).resolve().parents[3]
_ROOT_PYPROJECT_DATA = tomllib.loads((_REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
_NON_DUCKDB_DEPENDENCY_GROUPS = tuple(
    group_name
    for group_name in _ROOT_PYPROJECT_DATA.get("dependency-groups", {})
    if group_name not in {"duckdb", "bench"}
)

SIBLING_WHEEL_MANIFESTS: tuple[tuple[str, str, str, str], ...] = (
    (
        "vertebra-duckdb",
        "crates/vertebra-duckdb/pyproject.toml",
        "vertebra.db.adapters.duckdb._native",
        "db/adapters/duckdb/_native.pyi",
    ),
    (
        "vertebra-mongodb",
        "crates/vertebra-mongodb/pyproject.toml",
        "vertebra.db.adapters.mongodb._native",
        "db/adapters/mongodb/_native.pyi",
    ),
    (
        "vertebra-mssql",
        "crates/vertebra-mssql/pyproject.toml",
        "vertebra.db.adapters.mssql._native",
        "db/adapters/mssql/_native.pyi",
    ),
    (
        "vertebra-mysql",
        "crates/vertebra-mysql/pyproject.toml",
        "vertebra.db.adapters.mysql._native",
        "db/adapters/mysql/_native.pyi",
    ),
    (
        "vertebra-oracle",
        "crates/vertebra-oracle/pyproject.toml",
        "vertebra.db.adapters.oracle._native",
        "db/adapters/oracle/_native.pyi",
    ),
    (
        "vertebra-postgres",
        "crates/vertebra-postgres/pyproject.toml",
        "vertebra.db.adapters.postgres._native",
        "db/adapters/postgres/_native.pyi",
    ),
    (
        "vertebra-sqlite",
        "crates/vertebra-sqlite/pyproject.toml",
        "vertebra.db.adapters.sqlite._native",
        "db/adapters/sqlite/_native.pyi",
    ),
    (
        "vertebra-bigquery",
        "crates/vertebra-bigquery/pyproject.toml",
        "vertebra.db.adapters.bigquery._native",
        "db/adapters/bigquery/_native.pyi",
    ),
    (
        "vertebra-databricks",
        "crates/vertebra-databricks/pyproject.toml",
        "vertebra.db.adapters.databricks._native",
        "db/adapters/databricks/_native.pyi",
    ),
    (
        "vertebra-db2",
        "crates/vertebra-db2/pyproject.toml",
        "vertebra.db.adapters.db2._native",
        "db/adapters/db2/_native.pyi",
    ),
    (
        "vertebra-spanner",
        "crates/vertebra-spanner/pyproject.toml",
        "vertebra.db.adapters.spanner._native",
        "db/adapters/spanner/_native.pyi",
    ),
    (
        "vertebra-snowflake",
        "crates/vertebra-snowflake/pyproject.toml",
        "vertebra.db.adapters.snowflake._native",
        "db/adapters/snowflake/_native.pyi",
    ),
    ("vertebra-storage", "crates/vertebra-storage/pyproject.toml", "vertebra.storage._native", "storage/_native.pyi"),
    (
        "vertebra-sybase",
        "crates/vertebra-sybase/pyproject.toml",
        "vertebra.db.adapters.sybase._native",
        "db/adapters/sybase/_native.pyi",
    ),
    ("vertebra-bundler", "crates/vertebra-bundler/pyproject.toml", "vertebra.build._native", "build/_native.pyi"),
    (
        "vertebra-redis",
        "crates/vertebra-redis/pyproject.toml",
        "vertebra.db.adapters.redis._native",
        "db/adapters/redis/_native.pyi",
    ),
    (
        "vertebra-valkey",
        "crates/vertebra-valkey/pyproject.toml",
        "vertebra.db.adapters.valkey._native",
        "db/adapters/valkey/_native.pyi",
    ),
    (
        "vertebra-wire",
        "crates/vertebra-wire/pyproject.toml",
        "vertebra.extensions.wire._native",
        "extensions/wire/_native.pyi",
    ),
    (
        "vertebra-lake",
        "crates/vertebra-lake/pyproject.toml",
        "vertebra.db.lake._native",
        "db/lake/_native.pyi",
    ),
)


def test_root_pyproject_omits_pypi_duckdb_from_core_and_non_duckdb_groups() -> None:
    """Root `pyproject.toml` installs DuckDB through `vertebra-duckdb` and keeps PyPI `duckdb` out of core."""
    uv_sources = _ROOT_PYPROJECT_DATA["tool"]["uv"]["sources"]
    assert uv_sources["vertebra-duckdb"] == {"path": "crates/vertebra-duckdb", "editable": True}

    core_deps = _ROOT_PYPROJECT_DATA["project"].get("dependencies", [])
    assert not any(str(dep).startswith("duckdb") and not str(dep).startswith("vertebra-duckdb") for dep in core_deps)


@pytest.mark.parametrize("group_name", _NON_DUCKDB_DEPENDENCY_GROUPS)
def test_root_pyproject_dependency_group_omits_pypi_duckdb(group_name: str) -> None:
    """Non-duckdb dependency groups in `pyproject.toml` do not include PyPI `duckdb`."""
    group_deps = _ROOT_PYPROJECT_DATA.get("dependency-groups", {})[group_name]
    assert not any(
        isinstance(dep, str)
        and dep.split("[", 1)[0]
        .split(";", 1)[0]
        .split("=", 1)[0]
        .split("<", 1)[0]
        .split(">", 1)[0]
        .split("!", 1)[0]
        .split("~", 1)[0]
        .strip()
        .lower()
        == "duckdb"
        for dep in group_deps
    ), f"dependency-groups.{group_name} unexpectedly contains PyPI duckdb"


def test_vertebra_duckdb_wheel_pyproject_includes_only_duckdb_stub() -> None:
    """`crates/vertebra-duckdb/pyproject.toml` ships only `vertebra.db.adapters.duckdb._native` and its stub."""
    data = tomllib.loads((_REPO_ROOT / "crates/vertebra-duckdb/pyproject.toml").read_text(encoding="utf-8"))
    assert data["project"]["name"] == "vertebra-duckdb"
    maturin_cfg = data["tool"]["maturin"]
    assert maturin_cfg["module-name"] == "vertebra.db.adapters.duckdb._native"
    assert maturin_cfg["python-source"] == "../../python"
    assert maturin_cfg["python-packages"] == []
    assert maturin_cfg["include"] == [{"path": "vertebra/db/adapters/duckdb/_native.pyi", "format": ["sdist", "wheel"]}]

    excludes = maturin_cfg["exclude"]
    assert "**/python/vertebra/**/*.py" in excludes
    assert "**/python/vertebra/_vertebra.pyi" in excludes
    assert "**/python/vertebra/_testing.py*" in excludes
    assert "**/python/vertebra/build/**" in excludes
    assert "**/python/vertebra/storage/**" in excludes
    assert "**/python/vertebra/extensions/**" in excludes
    assert "**/python/vertebra/db/lake/**" in excludes
    assert any("bigquery" in pat and "snowflake" in pat and "duckdb" not in pat for pat in excludes)


_DATABRICKS_TEST_CFG = DatabricksConfig(
    host="example.cloud.databricks.com",
    http_path="/sql/1.0/warehouses/wh1",
    token="test-token-placeholder",
)
_DB2_TEST_CFG = DB2Config(host="127.0.0.1", port=50000, database="testdb", user="db2inst1")
_SNOWFLAKE_TEST_CFG = SnowflakeConfig(
    account="xy12345.us-east-1",
    user="tester",
    token="test-token-placeholder",
)

_OPTIONAL_NATIVE_MISSING_PROBES: tuple[tuple[str, str, str, Callable[[], Any]], ...] = (
    (
        "bigquery-sync",
        "vertebra.db.adapters.bigquery._native",
        "vertebra-core[bigquery]",
        lambda: SyncBigQueryDriver(project_id="test-proj")._ensure_client(),
    ),
    (
        "bigquery-async",
        "vertebra.db.adapters.bigquery._native",
        "vertebra-core[bigquery]",
        lambda: AsyncBigQueryDriver(project_id="test-proj")._ensure_client(),
    ),
    (
        "bundler",
        "vertebra.build._native",
        "vertebra-core[bundler]",
        lambda: _bundler.Bundler,
    ),
    (
        "databricks-core",
        "vertebra.db.adapters.databricks._native",
        "vertebra-core[databricks]",
        DatabricksCore.load_native_module,
    ),
    (
        "databricks-sync",
        "vertebra.db.adapters.databricks._native",
        "vertebra-core[databricks]",
        lambda: SyncDatabricksDriver(_DATABRICKS_TEST_CFG).connect(),
    ),
    (
        "databricks-async",
        "vertebra.db.adapters.databricks._native",
        "vertebra-core[databricks]",
        lambda: asyncio.run(AsyncDatabricksDriver(_DATABRICKS_TEST_CFG).connect()),
    ),
    (
        "db2-core",
        "vertebra.db.adapters.db2._native",
        "vertebra-core[db2]",
        DB2Core.require_native_module,
    ),
    (
        "db2-sync",
        "vertebra.db.adapters.db2._native",
        "vertebra-core[db2]",
        lambda: SyncDB2Driver(_DB2_TEST_CFG).connect(),
    ),
    (
        "db2-async",
        "vertebra.db.adapters.db2._native",
        "vertebra-core[db2]",
        lambda: asyncio.run(AsyncDB2Driver(_DB2_TEST_CFG).connect()),
    ),
    (
        "duckdb-sync",
        "vertebra.db.adapters.duckdb._native",
        "vertebra-core[duckdb]",
        lambda: SyncDuckDBDriver(DuckDBConfig()),
    ),
    (
        "duckdb-async",
        "vertebra.db.adapters.duckdb._native",
        "vertebra-core[duckdb]",
        lambda: AsyncDuckDBDriver(DuckDBConfig()),
    ),
    (
        "mongodb-loader",
        "vertebra.db.adapters.mongodb._native",
        "vertebra-core[mongodb]",
        load_native_mongodb,
    ),
    (
        "mongodb-sync",
        "vertebra.db.adapters.mongodb._native",
        "vertebra-core[mongodb]",
        lambda: SyncMongoDBDriver(MongoDBConfig())._ensure_client(),
    ),
    (
        "mongodb-async",
        "vertebra.db.adapters.mongodb._native",
        "vertebra-core[mongodb]",
        lambda: AsyncMongoDBDriver(MongoDBConfig())._ensure_client(),
    ),
    (
        "mssql-sync",
        "vertebra.db.adapters.mssql._native",
        "vertebra-core[mssql]",
        SyncMSSQLDriver,
    ),
    (
        "mssql-async",
        "vertebra.db.adapters.mssql._native",
        "vertebra-core[mssql]",
        AsyncMSSQLDriver,
    ),
    (
        "mysql-sync",
        "vertebra.db.adapters.mysql._native",
        "vertebra-core[mysql]",
        lambda: SyncMySQLDriver().connect(),
    ),
    (
        "mysql-async",
        "vertebra.db.adapters.mysql._native",
        "vertebra-core[mysql]",
        lambda: asyncio.run(AsyncMySQLDriver().connect()),
    ),
    (
        "oracle-sync",
        "vertebra.db.adapters.oracle._native",
        "vertebra-core[oracle]",
        SyncOracleDriver,
    ),
    (
        "oracle-async",
        "vertebra.db.adapters.oracle._native",
        "vertebra-core[oracle]",
        AsyncOracleDriver,
    ),
    (
        "postgres-sync",
        "vertebra.db.adapters.postgres._native",
        "vertebra-core[postgres]",
        lambda: SyncPostgreSQLDriver().connect(),
    ),
    (
        "postgres-async",
        "vertebra.db.adapters.postgres._native",
        "vertebra-core[postgres]",
        lambda: asyncio.run(AsyncPostgreSQLDriver().connect()),
    ),
    (
        "postgres-queue",
        "vertebra.db.adapters.postgres._native",
        "vertebra-core[postgres]",
        PostgreSQLQueueBackend,
    ),
    (
        "redis-sync",
        "vertebra.db.adapters.redis._native",
        "vertebra-core[redis]",
        SyncRedisDriver,
    ),
    (
        "redis-async",
        "vertebra.db.adapters.redis._native",
        "vertebra-core[redis]",
        AsyncRedisDriver,
    ),
    (
        "snowflake-core",
        "vertebra.db.adapters.snowflake._native",
        "vertebra-core[snowflake]",
        SnowflakeCore.load_native_module,
    ),
    (
        "snowflake-sync",
        "vertebra.db.adapters.snowflake._native",
        "vertebra-core[snowflake]",
        lambda: SyncSnowflakeDriver(_SNOWFLAKE_TEST_CFG).connect(),
    ),
    (
        "snowflake-async",
        "vertebra.db.adapters.snowflake._native",
        "vertebra-core[snowflake]",
        lambda: asyncio.run(AsyncSnowflakeDriver(_SNOWFLAKE_TEST_CFG).connect()),
    ),
    (
        "spanner-sync",
        "vertebra.db.adapters.spanner._native",
        "vertebra-core[spanner]",
        lambda: SyncSpannerDriver(
            project_id="test-proj", instance_id="test-inst", database_id="test-db"
        )._ensure_client(),
    ),
    (
        "spanner-async",
        "vertebra.db.adapters.spanner._native",
        "vertebra-core[spanner]",
        lambda: AsyncSpannerDriver(
            project_id="test-proj", instance_id="test-inst", database_id="test-db"
        )._ensure_client(),
    ),
    (
        "sqlite-sync",
        "vertebra.db.adapters.sqlite._native",
        "vertebra-core[sqlite]",
        lambda: SyncSQLiteDriver().connect(),
    ),
    (
        "sqlite-async",
        "vertebra.db.adapters.sqlite._native",
        "vertebra-core[sqlite]",
        lambda: asyncio.run(AsyncSQLiteDriver().connect()),
    ),
    (
        "storage-signing",
        "vertebra.storage._native",
        "vertebra-core[storage]",
        storage_ensure_native,
    ),
    (
        "sybase-core",
        "vertebra.db.adapters.sybase._native",
        "vertebra-core[sybase]",
        SybaseCore.require_native_module,
    ),
    (
        "sybase-sync",
        "vertebra.db.adapters.sybase._native",
        "vertebra-core[sybase]",
        lambda: SyncSybaseDriver().connect(),
    ),
    (
        "sybase-async",
        "vertebra.db.adapters.sybase._native",
        "vertebra-core[sybase]",
        lambda: asyncio.run(AsyncSybaseDriver().connect()),
    ),
    (
        "valkey-sync",
        "vertebra.db.adapters.valkey._native",
        "vertebra-core[valkey]",
        SyncValkeyDriver,
    ),
    (
        "valkey-async",
        "vertebra.db.adapters.valkey._native",
        "vertebra-core[valkey]",
        AsyncValkeyDriver,
    ),
    (
        "wire",
        "vertebra.extensions.wire._native",
        "vertebra-core[wire]",
        wire_ensure_native,
    ),
    (
        "lake-sync",
        "vertebra.db.lake._native",
        "vertebra-core[lake]",
        lambda: SyncLakeCatalog(IcebergCatalogConfig(warehouse="memory://missing-lake")),
    ),
    (
        "lake-async",
        "vertebra.db.lake._native",
        "vertebra-core[lake]",
        lambda: AsyncLakeCatalog(IcebergCatalogConfig(warehouse="memory://missing-lake")),
    ),
)


@pytest.mark.parametrize(
    ("probe_id", "module_name", "expected_install", "probe"),
    _OPTIONAL_NATIVE_MISSING_PROBES,
    ids=[item[0] for item in _OPTIONAL_NATIVE_MISSING_PROBES],
)
def test_optional_native_wheels_raise_missing_dependency_error_when_absent(
    probe_id: str,
    module_name: str,
    expected_install: str,
    probe: Callable[[], Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every optional native extension raises MissingDependencyError with its install extra when blocked."""
    monkeypatch.setitem(sys.modules, module_name, None)
    if probe_id == "bundler":
        monkeypatch.delitem(_bundler.__dict__, "Bundler", raising=False)
    reset_dependency_cache(module_name)
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            probe()
        assert exc_info.value.install_package == expected_install, probe_id
        if probe_id != "storage-signing":
            assert exc_info.value.package == expected_install, probe_id
        assert expected_install in exc_info.value.hint, probe_id
    finally:
        reset_dependency_cache(module_name)


@pytest.mark.parametrize(
    ("pkg_name", "rel_path", "expected_module", "own_stub"),
    SIBLING_WHEEL_MANIFESTS,
    ids=[item[0] for item in SIBLING_WHEEL_MANIFESTS],
)
def test_optional_wheel_pyproject_isolation_and_exclusions(
    pkg_name: str,
    rel_path: str,
    expected_module: str,
    own_stub: str,
) -> None:
    """Each native extension wheel manifest isolates `python-packages = []`, excludes core files, and ships its stub."""
    manifest_path = _REPO_ROOT / rel_path
    data = tomllib.loads(manifest_path.read_text(encoding="utf-8"))
    assert data["project"]["name"] == pkg_name
    maturin_cfg = data["tool"]["maturin"]
    assert maturin_cfg["python-source"] == "../../python"
    assert maturin_cfg["python-packages"] == []
    assert maturin_cfg["module-name"] == expected_module
    assert maturin_cfg["include"] == [{"path": f"vertebra/{own_stub}", "format": ["sdist", "wheel"]}]
    excludes = set(maturin_cfg.get("exclude", []))
    assert "**/python/vertebra/**/*.py" in excludes
    assert "**/python/vertebra/**/*.so" in excludes
    assert "**/python/vertebra/**/*.pyd" in excludes
    assert "**/python/vertebra/**/*.dylib" in excludes
    assert "**/python/vertebra/py.typed" in excludes
    assert "**/python/vertebra/_vertebra.pyi" in excludes
    assert "**/python/vertebra/_testing.py*" in excludes
    if pkg_name != "vertebra-wire":
        assert "**/python/vertebra/extensions/**" in excludes
    stub_file = _REPO_ROOT / "python" / "vertebra" / own_stub
    assert stub_file.is_file()


def test_vertebra_mysql_runtime_module_surface() -> None:
    """`vertebra.db.adapters.mysql._native` exposes clients, `MySQLWireTestServer`, and `GIL_USED=False`."""
    mysql_mod = pytest.importorskip("vertebra.db.adapters.mysql._native")
    assert getattr(mysql_mod, "GIL_USED", None) is False
    assert hasattr(mysql_mod, "SyncMySQLClient")
    assert hasattr(mysql_mod, "AsyncMySQLClient")
    assert hasattr(mysql_mod, "MySQLWireTestServer")


def test_vertebra_databricks_runtime_module_surface() -> None:
    """`vertebra.db.adapters.databricks._native` exposes sync/async clients and cursors with `GIL_USED=False`."""
    databricks_mod = pytest.importorskip("vertebra.db.adapters.databricks._native")
    assert getattr(databricks_mod, "GIL_USED", None) is False
    assert hasattr(databricks_mod, "SyncDatabricksClient")
    assert hasattr(databricks_mod, "AsyncDatabricksClient")
    assert hasattr(databricks_mod, "SyncDatabricksCursor")
    assert hasattr(databricks_mod, "AsyncDatabricksCursor")


def test_vertebra_snowflake_runtime_module_surface() -> None:
    """`vertebra.db.adapters.snowflake._native` exposes sync/async clients and cursors with `GIL_USED=False`."""
    snowflake_mod = pytest.importorskip("vertebra.db.adapters.snowflake._native")
    assert getattr(snowflake_mod, "GIL_USED", None) is False
    assert hasattr(snowflake_mod, "SyncSnowflakeClient")
    assert hasattr(snowflake_mod, "AsyncSnowflakeClient")
    assert hasattr(snowflake_mod, "SyncSnowflakeCursor")
    assert hasattr(snowflake_mod, "AsyncSnowflakeCursor")


def test_vertebra_lake_runtime_module_surface() -> None:
    """`vertebra.db.lake._native` exposes lakehouse catalog/table/stream types with `GIL_USED=False`."""
    lake_mod = pytest.importorskip("vertebra.db.lake._native")
    assert getattr(lake_mod, "GIL_USED", None) is False
    assert hasattr(lake_mod, "SyncLakeCatalog")
    assert hasattr(lake_mod, "AsyncLakeCatalog")
    assert hasattr(lake_mod, "SyncLakeTable")
    assert hasattr(lake_mod, "AsyncLakeTable")
    assert hasattr(lake_mod, "LakeSnapshot")
    assert hasattr(lake_mod, "LakeArrowStream")


def _write_wheel_archive(path: Path, entries: dict[str, bytes]) -> Path:
    with zipfile.ZipFile(path, "w") as zf:
        for name, data in entries.items():
            zf.writestr(name, data)
    return path


def _write_sdist_archive(path: Path, prefix: str, entries: dict[str, bytes]) -> Path:
    with tarfile.open(path, "w:gz") as tf:
        for rel, data in entries.items():
            info = tarfile.TarInfo(name=f"{prefix}/{rel}")
            info.size = len(data)
            tf.addfile(info, BytesIO(data))
    return path


@pytest.mark.parametrize(
    "package",
    [
        "storage",
        "bigquery",
        "databricks",
        "db2",
        "lake",
        "snowflake",
        "spanner",
        "bundler",
        "oracle",
        "postgres",
        "wire",
    ],
)
def test_companion_wheel_and_sdist_isolation_verifier(tmp_path: Path, package: CompanionPackage) -> None:
    """verify_wheels accepts clean companion/core archives and rejects leaks or missing stubs."""
    spec = COMPANION_SPECS[package]
    binary_entry = f"{spec.binary_prefix}.cpython-312-x86_64-linux-gnu.so"
    core_required = spec.required_entries or (spec.core_sentinel,)

    core_ok = _write_wheel_archive(
        tmp_path / f"core-{package}-ok.whl",
        {
            **dict.fromkeys(core_required, b""),
            "vertebra/_vertebra.cpython-312-x86_64-linux-gnu.so": b"",
        },
    )
    verify_core_wheel_excludes_companion(core_ok, package=package)

    core_leaked = _write_wheel_archive(
        tmp_path / f"core-{package}-leak.whl",
        {**dict.fromkeys(core_required, b""), spec.stub_entry: b""},
    )
    with pytest.raises(RuntimeError, match="leaked optional extension artifacts"):
        verify_core_wheel_excludes_companion(core_leaked, package=package)

    companion_ok = _write_wheel_archive(
        tmp_path / f"{package}-ok.whl",
        {spec.stub_entry: b"", binary_entry: b"\x7fELF"},
    )
    verify_companion_wheel_contents(companion_ok, package=package)

    leaked_py = _write_wheel_archive(
        tmp_path / f"{package}-leaked-py.whl",
        {spec.stub_entry: b"", binary_entry: b"\x7fELF", "vertebra/__init__.py": b""},
    )
    with pytest.raises(RuntimeError, match="unexpected vertebra/ entries"):
        verify_companion_wheel_contents(leaked_py, package=package)

    sibling_stub = "vertebra/db/adapters/mysql/_native.pyi"
    leaked_stub = _write_wheel_archive(
        tmp_path / f"{package}-leaked-stub.whl",
        {spec.stub_entry: b"", binary_entry: b"\x7fELF", sibling_stub: b""},
    )
    with pytest.raises(RuntimeError, match="unexpected vertebra/ entries"):
        verify_companion_wheel_contents(leaked_stub, package=package)

    missing_stub = _write_wheel_archive(
        tmp_path / f"{package}-missing-stub.whl",
        {binary_entry: b"\x7fELF"},
    )
    with pytest.raises(RuntimeError, match="missing"):
        verify_companion_wheel_contents(missing_stub, package=package)

    duplicate_so = _write_wheel_archive(
        tmp_path / f"{package}-dup-so.whl",
        {
            spec.stub_entry: b"",
            binary_entry: b"\x7fELF",
            f"{spec.binary_prefix}.abi3.so": b"\x7fELF",
        },
    )
    with pytest.raises(RuntimeError, match="Expected exactly 1"):
        verify_companion_wheel_contents(duplicate_so, package=package)

    sdist_ok = _write_sdist_archive(
        tmp_path / f"vertebra_{package}-0.3.0.tar.gz",
        f"vertebra_{package}-0.3.0",
        {"Cargo.toml": b"", "build.rs": b"", "src/lib.rs": b"", f"python/{spec.stub_entry}": b""},
    )
    verify_companion_sdist_contents(sdist_ok, package=package)

    sdist_missing = _write_sdist_archive(
        tmp_path / f"vertebra_{package}-missing.tar.gz",
        f"vertebra_{package}-0.3.0",
        {"Cargo.toml": b"", "build.rs": b"", "src/lib.rs": b""},
    )
    with pytest.raises(RuntimeError, match="missing required entries"):
        verify_companion_sdist_contents(sdist_missing, package=package)


@pytest.mark.parametrize(
    ("package", "forbidden_lib"),
    [
        ("db2", "libdb2"),
        ("db2", "libdb2o"),
        ("db2", "libdb2clixml4c"),
        ("db2", "libibm_db"),
        ("lake", "libduckdb"),
        ("lake", "libpq"),
        ("lake", "libclntsh"),
        ("oracle", "libclntsh"),
        ("postgres", "libpq"),
    ],
)
def test_companion_wheel_verifier_rejects_forbidden_native_libs(
    tmp_path: Path,
    package: CompanionPackage,
    forbidden_lib: str,
) -> None:
    """verify_companion_wheel_contents rejects forbidden external C libraries in db2, lake, oracle, and postgres wheels."""
    spec = COMPANION_SPECS[package]
    binary_entry = f"{spec.binary_prefix}.cpython-312-x86_64-linux-gnu.so"
    bad_wheel = _write_wheel_archive(
        tmp_path / f"{package}-forbidden.whl",
        {
            spec.stub_entry: b"",
            binary_entry: f"\x7fELF\x00{forbidden_lib}.so.1\x00".encode("latin-1"),
        },
    )
    with pytest.raises(RuntimeError, match=f"forbidden {package} C libraries"):
        verify_companion_wheel_contents(bad_wheel, package=package)


@pytest.mark.parametrize("package", ["sqlite", "duckdb", "mysql", "mssql", "redis", "valkey", "mongodb", "sybase"])
def test_standalone_wheel_verifier_checks_isolation_and_cli(
    tmp_path: Path,
    package: StandalonePackage,
) -> None:
    """verify_wheels accepts clean standalone wheels and rejects unexpected namespace or Python files."""
    spec = STANDALONE_SPECS[package]
    clean_dir = tmp_path / f"{package}-clean"
    clean_dir.mkdir()
    _write_wheel_archive(
        clean_dir / f"vertebra_{package}-0.3.0-cp312-cp312-linux_x86_64.whl",
        {
            f"{spec.extension_prefix}.pyi": b"",
            f"{spec.extension_prefix}.cpython-312-x86_64-linux-gnu.so": b"\x7fELF",
        },
    )
    verified = verify_standalone_package(package, repo_root=_REPO_ROOT, wheel_dir=clean_dir)
    assert verified.name.startswith(f"vertebra_{package}-")
    assert verify_wheels_main(["--package", package, "--wheel-dir", str(clean_dir)]) == 0

    leak_dir = tmp_path / f"{package}-leak"
    leak_dir.mkdir()
    _write_wheel_archive(
        leak_dir / f"vertebra_{package}-0.3.0-cp312-cp312-linux_x86_64.whl",
        {
            f"{spec.extension_prefix}.cpython-312-x86_64-linux-gnu.so": b"\x7fELF",
            "vertebra/__init__.py": b"",
        },
    )
    with pytest.raises(RuntimeError, match="Unexpected payload files"):
        verify_standalone_package(package, repo_root=_REPO_ROOT, wheel_dir=leak_dir)


@pytest.mark.parametrize(
    "package",
    [
        "storage",
        "bigquery",
        "databricks",
        "db2",
        "lake",
        "snowflake",
        "spanner",
        "bundler",
        "oracle",
        "postgres",
        "wire",
        "sqlite",
        "duckdb",
        "mysql",
        "mssql",
        "redis",
        "valkey",
        "mongodb",
        "sybase",
    ],
)
def test_companion_isolation_runtime_and_makefile_targets(package: str) -> None:
    """Core _vertebra excludes companion symbols and make -n resolves every wheel-check target to verify_wheels.py."""
    if package in COMPANION_SPECS:
        spec = COMPANION_SPECS[package]
        assert not hasattr(_vertebra, spec.leaked_core_attr)
    proc = subprocess.run(
        ["make", "-n", f"{package}-wheel-check"],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert f"verify_wheels.py --package {package}" in proc.stdout


def _has_pg_comparator_dep(dep: object) -> bool:
    if isinstance(dep, str):
        return "psycopg" in dep or "asyncpg" in dep
    if isinstance(dep, dict):
        return dep.get("include-group") == "postgres-bench"
    return False


@pytest.mark.parametrize(
    ("extra_entries", "expected_error"),
    [
        ({"vertebra/db/adapters/postgres/_native.pyi": b""}, "leaked optional extension artifacts"),
        (
            {"vertebra/db/adapters/postgres/_native.cpython-312-x86_64-linux-gnu.so": b""},
            "leaked optional extension artifacts",
        ),
        (
            {"vertebra/db/adapters/oracle/_native.cpython-312-x86_64-linux-gnu.so": b""},
            "leaked optional extension artifacts",
        ),
    ],
)
def test_postgres_core_wheel_verifier_rejects_native_leaks(
    tmp_path: Path,
    extra_entries: dict[str, bytes],
    expected_error: str,
) -> None:
    """verify_core_wheel_excludes_companion fails when core ships postgres or sibling native binaries."""
    entries: dict[str, bytes] = {
        "vertebra/db/adapters/postgres/driver.py": b"",
        **extra_entries,
    }
    bad_core = _write_wheel_archive(tmp_path / "core-bad.whl", entries)
    with pytest.raises(RuntimeError, match=expected_error):
        verify_core_wheel_excludes_companion(bad_core, package="postgres")


@pytest.mark.parametrize(
    "sdist_entries",
    [
        {"build.rs": b"", "src/lib.rs": b"", "vertebra/db/adapters/postgres/_native.pyi": b""},
        {"Cargo.toml": b"", "build.rs": b"", "src/lib.rs": b""},
    ],
)
def test_postgres_sdist_verifier_rejects_missing_files(tmp_path: Path, sdist_entries: dict[str, bytes]) -> None:
    """verify_companion_sdist_contents rejects sdists missing Cargo.toml or `_native.pyi`."""
    bad_sdist = _write_sdist_archive(
        tmp_path / "vertebra_postgres-bad.tar.gz", "vertebra_postgres-0.3.0", sdist_entries
    )
    with pytest.raises(RuntimeError, match="missing required entries"):
        verify_companion_sdist_contents(bad_sdist, package="postgres")


def test_root_pyproject_isolates_postgres_bench_comparators() -> None:
    """Third-party psycopg/asyncpg comparators live exclusively in dependency-groups.postgres-bench."""
    data = tomllib.loads((_REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    groups = data.get("dependency-groups", {})
    pg_bench = groups.get("postgres-bench", [])
    assert any(isinstance(dep, str) and dep.startswith("psycopg") for dep in pg_bench)
    assert any(isinstance(dep, str) and dep.startswith("asyncpg") for dep in pg_bench)

    core_deps = data["project"].get("dependencies", [])
    assert not any(_has_pg_comparator_dep(dep) for dep in core_deps)

    offending_extras = [
        extra_name
        for extra_name, extra_deps in data["project"].get("optional-dependencies", {}).items()
        if any(_has_pg_comparator_dep(dep) for dep in extra_deps)
    ]
    assert offending_extras == []

    offending_groups = [
        group_name
        for group_name, group_deps in groups.items()
        if group_name not in {"postgres-bench", "bench-db-comparators", "bench-comparators"}
        and any(_has_pg_comparator_dep(dep) for dep in group_deps)
    ]
    assert offending_groups == []
    assert _has_pg_comparator_dep({"include-group": "postgres-bench"}) is True


def test_bundler_companion_spec_targets_server_ownership() -> None:
    """Bundler companion checks server ownership while DB/storage companions check core ownership."""
    assert COMPANION_SPECS["bundler"].python_owner == "server"
    assert COMPANION_SPECS["bundler"].core_sentinel == "vertebra/build/_orchestrator.py"
    for name, spec in COMPANION_SPECS.items():
        if name != "bundler":
            assert spec.python_owner == "core"


_CORE_EXTENSION_FILES: tuple[str, ...] = (
    "vertebra/extensions/__init__.py",
    "vertebra/extensions/storage_common.py",
    "vertebra/extensions/sqlalchemy/__init__.py",
    "vertebra/extensions/sqlalchemy/dialects/postgresql.py",
    "vertebra/extensions/sqlspec/__init__.py",
    "vertebra/extensions/alchemy/__init__.py",
    "vertebra/extensions/broker/__init__.py",
    "vertebra/extensions/wire/__init__.py",
)

_SERVER_ONLY_EXTENSION_FILES: tuple[str, ...] = (
    "vertebra/extensions/session_helpers.py",
    "vertebra/extensions/alchemy/native.py",
    "vertebra/extensions/alchemy/providers.py",
    "vertebra/extensions/alchemy/exceptions.py",
    "vertebra/extensions/sqlspec/native.py",
    "vertebra/extensions/sqlspec/store.py",
    "vertebra/extensions/sqlalchemy/store.py",
    "vertebra/extensions/broker/plugin.py",
)

_SERVER_ONLY_EXTENSION_PREFIX_SENTINELS: tuple[str, ...] = (
    "vertebra/extensions/ords/__init__.py",
    "vertebra/extensions/django/__init__.py",
    "vertebra/extensions/fastapi/__init__.py",
    "vertebra/extensions/flask/__init__.py",
    "vertebra/extensions/grpc/__init__.py",
    "vertebra/extensions/litestar/__init__.py",
    "vertebra/extensions/starlette/__init__.py",
    "vertebra/extensions/web/__init__.py",
)

_DEFAULT_SERVER_ENTRY_POINTS = (
    "[vacpack.plugins]\n"
    "vertebra = vertebra.build.packaging:PackagingPlugin\n\n"
    "[vertebra.agent.host_adapters]\n"
    "litestar = vertebra.extensions.litestar.agent:on_litestar_app_init\n\n"
    "[vertebra.cli.litestar]\n"
    "run = vertebra.cli.litestar:build_litestar_run_command\n\n"
    "[vertebra.cli.plugins]\n"
    "alchemy = vertebra.cli.alchemy:register_alchemy_cli\n"
    "sqlspec = vertebra.cli.sqlspec:register_sqlspec_cli\n\n"
    "[vertebra.server.lifespan_hooks]\n"
    "fastapi = vertebra.extensions.fastapi.plugin:enter_fastapi_server_lifespan\n"
    "litestar = vertebra.extensions.litestar.plugin:enter_litestar_server_lifespan\n"
)


_DEFAULT_CORE_ENTRY_POINTS = (
    "[sqlalchemy.dialects]\n"
    "postgresql.vertebra = vertebra.extensions.sqlalchemy.dialects.postgresql:SyncPostgreSQLDialect\n"
)


def _base_core_wheel_entries(
    *,
    metadata: bytes,
    include_entry_points: bool = True,
    entry_points_text: str = _DEFAULT_CORE_ENTRY_POINTS,
) -> dict[str, bytes]:
    entries: dict[str, bytes] = {
        "vertebra/__init__.py": b"",
        "vertebra/_vertebra.pyi": b"",
        "vertebra/_testing.py": b"",
        "vertebra/_testing.pyi": b"",
        "vertebra/_vertebra.cpython-312-x86_64-linux-gnu.so": b"\x7fELF",
        "vertebra/di/__init__.py": b"",
        "vertebra_core-0.12.0.dist-info/METADATA": metadata,
    }
    for rel_path in _CORE_EXTENSION_FILES:
        entries[rel_path] = b""
    if include_entry_points:
        entries["vertebra_core-0.12.0.dist-info/entry_points.txt"] = entry_points_text.encode("utf-8")
    return entries


@pytest.mark.parametrize(
    (
        "leaked_entry",
        "extra_requires",
        "omit_core_entry",
        "include_entry_points",
        "entry_points_text",
        "expected_match",
    ),
    [
        ("vertebra/framework/app.py", (), None, True, None, "leaked server/framework entries"),
        ("vertebra/server/app.py", (), None, True, None, "leaked server/framework entries"),
        ("vertebra/cli/run.py", (), None, True, None, "leaked server/framework entries"),
        ("vertebra/__main__.py", (), None, True, None, "leaked server/framework entries"),
        ("vertebra/server/_js/bundle/index.js", (), None, True, None, "leaked server/framework entries"),
        ("vertebra/extensions/litestar/__init__.py", (), None, True, None, "leaked server/framework entries"),
        ("vertebra/extensions/broker/plugin.py", (), None, True, None, "leaked server/framework entries"),
        ("vertebra/extensions/sqlspec/native.py", (), None, True, None, "leaked server/framework entries"),
        ("vertebra/extensions/sqlalchemy/store.py", (), None, True, None, "leaked server/framework entries"),
        ("vertebra/extensions/alchemy/native.py", (), None, True, None, "leaked server/framework entries"),
        (None, (), "vertebra/extensions/broker/__init__.py", True, None, "missing required core extension files"),
        (None, (), None, False, None, "missing entry_points.txt"),
        (
            None,
            (),
            None,
            True,
            (
                "[sqlalchemy.dialects]\npostgresql.vertebra = vertebra.extensions.sqlalchemy.dialects.postgresql:SyncPostgreSQLDialect\n\n"
                "[vertebra.agent.host_adapters]\nlitestar = vertebra.extensions.litestar.agent:on_litestar_app_init\n"
            ),
            "leaked server entry-point groups",
        ),
        (
            None,
            (),
            None,
            True,
            (
                "[sqlalchemy.dialects]\npostgresql.vertebra = vertebra.extensions.sqlalchemy.dialects.postgresql:SyncPostgreSQLDialect\n\n"
                "[vertebra.cli.litestar]\nrun = vertebra.cli.litestar:build_litestar_run_command\n"
            ),
            "leaked server entry-point groups",
        ),
        (
            None,
            (),
            None,
            True,
            (
                "[sqlalchemy.dialects]\npostgresql.vertebra = vertebra.extensions.sqlalchemy.dialects.postgresql:SyncPostgreSQLDialect\n\n"
                "[vertebra.server.lifespan_hooks]\nlitestar = vertebra.extensions.litestar.plugin:enter_litestar_server_lifespan\n"
            ),
            "leaked server entry-point groups",
        ),
        (
            None,
            (),
            None,
            True,
            (
                "[console_scripts]\nvtb = vertebra:main_cli\n\n"
                "[sqlalchemy.dialects]\npostgresql.vertebra = vertebra.extensions.sqlalchemy.dialects.postgresql:SyncPostgreSQLDialect\n"
            ),
            "unexpected entry-point groups",
        ),
        (
            None,
            (),
            None,
            True,
            (
                "[sqlalchemy.dialects]\npostgresql.vertebra = vertebra.extensions.sqlalchemy.dialects.postgresql:SyncPostgreSQLDialect\n\n"
                "[unexpected.group]\nfoo = bar:baz\n"
            ),
            "unexpected entry-point groups",
        ),
        (None, ("pyyaml>=6.0",), None, True, None, "must require only msgspec"),
    ],
)
def test_verify_slim_core_wheel_accepts_lean_core_and_rejects_leaks(
    tmp_path: Path,
    leaked_entry: str | None,
    extra_requires: tuple[str, ...],
    omit_core_entry: str | None,
    include_entry_points: bool,
    entry_points_text: str | None,
    expected_match: str,
) -> None:
    """verify_slim_core_wheel accepts lean core metadata and rejects leaked server trees or non-extra deps."""
    clean_meta = (
        b"Metadata-Version: 2.4\n"
        b"Name: vertebra-core\n"
        b"Version: 0.12.0\n"
        b"Requires-Dist: msgspec>=0.23.0\n"
        b"Requires-Dist: vertebra-postgres==0.12.0 ; extra == 'postgres'\n"
    )
    clean_entries = _base_core_wheel_entries(metadata=clean_meta)
    clean_core = _write_wheel_archive(
        tmp_path / "vertebra_core-0.12.0-cp312-cp312-linux_x86_64.whl",
        clean_entries,
    )
    verify_slim_core_wheel(clean_core)

    bad_meta = (
        "Metadata-Version: 2.4\n"
        "Name: vertebra-core\n"
        "Version: 0.12.0\n"
        "Requires-Dist: msgspec>=0.23.0\n" + "".join(f"Requires-Dist: {dep}\n" for dep in extra_requires)
    ).encode("utf-8")
    bad_entries = _base_core_wheel_entries(
        metadata=bad_meta,
        include_entry_points=include_entry_points,
        entry_points_text=entry_points_text if entry_points_text is not None else _DEFAULT_CORE_ENTRY_POINTS,
    )
    if omit_core_entry is not None:
        bad_entries.pop(omit_core_entry, None)
    if leaked_entry is not None:
        bad_entries[leaked_entry] = b""
    bad_core = _write_wheel_archive(tmp_path / "vertebra_core-bad.whl", bad_entries)
    with pytest.raises(RuntimeError, match=expected_match):
        verify_slim_core_wheel(bad_core)


def _base_server_wheel_entries(
    *,
    requires: tuple[str, ...],
    include_binary: bool = True,
    include_entry_points: bool = True,
    entry_points_text: str = _DEFAULT_SERVER_ENTRY_POINTS,
) -> dict[str, bytes]:
    entries: dict[str, bytes] = {
        "vertebra/__main__.py": b"",
        "vertebra/framework/app.py": b"",
        "vertebra/server/app.py": b"",
        "vertebra/server/_js/bundle/index.js": b"",
        "vertebra/cli/run.py": b"",
        "vertebra/supervisor/_supervisor.py": b"",
        "vertebra/agent/__init__.py": b"",
        "vertebra/build/_orchestrator.py": b"",
        "vertebra/testing/__init__.py": b"",
        "vertebra_server-0.12.0.dist-info/METADATA": (
            "Metadata-Version: 2.4\n"
            "Name: vertebra-server\n"
            "Version: 0.12.0\n" + "".join(f"Requires-Dist: {dep}\n" for dep in requires)
        ).encode("utf-8"),
    }
    for rel_path in (*_SERVER_ONLY_EXTENSION_PREFIX_SENTINELS, *_SERVER_ONLY_EXTENSION_FILES):
        entries[rel_path] = b""
    if include_entry_points:
        entries["vertebra_server-0.12.0.dist-info/entry_points.txt"] = entry_points_text.encode("utf-8")
    if include_binary:
        entries["vertebra_server-0.12.0.data/scripts/vertebra-server"] = b"\x7fELF"
        entries["vertebra_server-0.12.0.data/scripts/vtb"] = b"\x7fELF"
    return entries


@pytest.mark.parametrize(
    (
        "extra_entries",
        "omit_entries",
        "requires",
        "include_binary",
        "include_entry_points",
        "entry_points_text",
        "expected_match",
    ),
    [
        (
            {"vertebra/_testing.pyi": b""},
            (),
            ("vertebra-core==0.12.0", "click>=8.1"),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "leaked native extension artifacts",
        ),
        (
            {"vertebra/__init__.py": b""},
            (),
            ("vertebra-core==0.12.0", "click>=8.1"),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "Overlapping vertebra/ entries",
        ),
        (
            {"vertebra/extensions/__init__.py": b""},
            (),
            ("vertebra-core==0.12.0", "click>=8.1"),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "Overlapping vertebra/ entries",
        ),
        (
            {"vertebra/extensions/broker/__init__.py": b""},
            (),
            ("vertebra-core==0.12.0", "click>=8.1"),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "Overlapping vertebra/ entries",
        ),
        (
            {},
            (),
            ("vertebra-core==0.12.0", "click>=8.1"),
            False,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "missing the vertebra-server binary",
        ),
        (
            {},
            (),
            ("click>=8.1",),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "must require 'vertebra-core==0.12.0'",
        ),
        (
            {},
            (),
            ("vertebra-core==0.12.0",),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "missing required CLI dependencies",
        ),
        (
            {},
            (),
            ("vertebra-core==0.12.0", "click>=8.1", "rich>=13.0"),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "unexpected runtime dependencies",
        ),
        (
            {},
            ("vertebra/extensions/broker/plugin.py",),
            ("vertebra-core==0.12.0", "click>=8.1"),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "missing required server files",
        ),
        (
            {},
            ("vertebra/extensions/sqlspec/store.py",),
            ("vertebra-core==0.12.0", "click>=8.1"),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "missing required server files",
        ),
        (
            {},
            ("vertebra/extensions/alchemy/native.py",),
            ("vertebra-core==0.12.0", "click>=8.1"),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "missing required server files",
        ),
        (
            {},
            ("vertebra/extensions/sqlalchemy/store.py",),
            ("vertebra-core==0.12.0", "click>=8.1"),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "missing required server files",
        ),
        (
            {},
            ("vertebra/extensions/litestar/__init__.py",),
            ("vertebra-core==0.12.0", "click>=8.1"),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS,
            "missing required package trees",
        ),
        (
            {},
            (),
            ("vertebra-core==0.12.0", "click>=8.1"),
            True,
            False,
            _DEFAULT_SERVER_ENTRY_POINTS,
            r"missing \.dist-info/entry_points\.txt",
        ),
        (
            {},
            (),
            ("vertebra-core==0.12.0", "click>=8.1"),
            True,
            True,
            _DEFAULT_SERVER_ENTRY_POINTS + "\n[sqlalchemy.dialects]\npostgresql.vertebra = a:b\n",
            r"leaked sqlalchemy\.dialects entry points",
        ),
        (
            {},
            (),
            ("vertebra-core==0.12.0", "click>=8.1"),
            True,
            True,
            "[vertebra.agent.host_adapters]\nlitestar = a:b\n[vertebra.cli.litestar]\nrun = a:b\n[vertebra.server.lifespan_hooks]\nlitestar = a:b\n",
            "missing required entry-point groups",
        ),
    ],
)
def test_verify_server_wheel_accepts_disjoint_server_and_rejects_defects(
    tmp_path: Path,
    extra_entries: dict[str, bytes],
    omit_entries: tuple[str, ...],
    requires: tuple[str, ...],
    include_binary: bool,
    include_entry_points: bool,
    entry_points_text: str,
    expected_match: str,
) -> None:
    """verify_server_wheel accepts disjoint server archives and rejects overlap, missing files, or bad entry points."""
    core_meta = b"Metadata-Version: 2.4\nName: vertebra-core\nVersion: 0.12.0\nRequires-Dist: msgspec>=0.23.0\n"
    core_whl = _write_wheel_archive(
        tmp_path / "vertebra_core-0.12.0-cp312-cp312-linux_x86_64.whl",
        _base_core_wheel_entries(metadata=core_meta),
    )
    server_ok = _write_wheel_archive(
        tmp_path / "vertebra_server-0.12.0-cp312-cp312-linux_x86_64.whl",
        _base_server_wheel_entries(requires=("vertebra-core==0.12.0", "click>=8.1")),
    )
    verify_server_wheel(server_ok, core_whl)

    bad_entries = _base_server_wheel_entries(
        requires=requires,
        include_binary=include_binary,
        include_entry_points=include_entry_points,
        entry_points_text=entry_points_text,
    )
    for omitted in omit_entries:
        bad_entries.pop(omitted, None)
    bad_entries.update(extra_entries)
    server_bad = _write_wheel_archive(tmp_path / "vertebra_server-bad.whl", bad_entries)
    with pytest.raises(RuntimeError, match=expected_match):
        verify_server_wheel(server_bad, core_whl)


def test_wheel_verifiers_ignore_zip_directory_entries(tmp_path: Path) -> None:
    """Wheel archive verifiers ignore empty trailing-slash ZIP directory entries added by wheel repair tools."""
    dir_entries = dict.fromkeys(
        (
            "vertebra/",
            "vertebra/extensions/",
            "vertebra/extensions/alchemy/",
            "vertebra/extensions/broker/",
            "vertebra/extensions/sqlalchemy/",
            "vertebra/extensions/sqlspec/",
        ),
        b"",
    )
    core_meta = b"Metadata-Version: 2.4\nName: vertebra-core\nVersion: 0.12.0\nRequires-Dist: msgspec>=0.23.0\n"
    core_whl = _write_wheel_archive(
        tmp_path / "vertebra_core-0.12.0-cp312-cp312-manylinux_2_28_x86_64.whl",
        {**dir_entries, **_base_core_wheel_entries(metadata=core_meta)},
    )
    server_whl = _write_wheel_archive(
        tmp_path / "vertebra_server-0.12.0-cp312-cp312-manylinux_2_28_x86_64.whl",
        {**dir_entries, **_base_server_wheel_entries(requires=("vertebra-core==0.12.0", "click>=8.1"))},
    )
    verify_slim_core_wheel(core_whl)
    verify_server_wheel(server_whl, core_whl)

    pg_spec = COMPANION_SPECS["postgres"]
    pg_whl = _write_wheel_archive(
        tmp_path / "vertebra_postgres-0.12.0-cp312-cp312-manylinux_2_28_x86_64.whl",
        {
            "vertebra/": b"",
            "vertebra/db/": b"",
            "vertebra/db/adapters/": b"",
            "vertebra/db/adapters/postgres/": b"",
            pg_spec.stub_entry: b"",
            f"{pg_spec.binary_prefix}.cpython-312-x86_64-linux-gnu.so": b"",
        },
    )
    verify_companion_wheel_contents(pg_whl, package="postgres")

    standalone_dir = tmp_path / "sqlite"
    standalone_dir.mkdir()
    _write_wheel_archive(
        standalone_dir / "vertebra_sqlite-0.12.0-cp312-cp312-manylinux_2_28_x86_64.whl",
        {
            "vertebra/": b"",
            "vertebra/db/": b"",
            "vertebra/db/adapters/": b"",
            "vertebra/db/adapters/sqlite/": b"",
            "vertebra/db/adapters/sqlite/_native.pyi": b"",
            "vertebra/db/adapters/sqlite/_native.cpython-312-x86_64-linux-gnu.so": b"",
        },
    )
    verify_standalone_package("sqlite", repo_root=_REPO_ROOT, wheel_dir=standalone_dir)
