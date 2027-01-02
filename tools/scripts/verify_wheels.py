"""Build and verify standalone companion and optional extension wheel isolation."""

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Literal, get_args

import msgspec

from tools.scripts._wheel_verify import (
    build_dist,
    crate_dir_for_package,
    extension_binary_prefix,
    extension_module_name,
    extension_stub_entry,
    verify_core_wheel_excludes,
    verify_extension_wheel_contents,
    verify_isolated_wheel_pair,
    verify_sdist_contents,
    verify_server_wheel,
    verify_slim_core_wheel,
    verify_standalone_extension_wheel,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]

CompanionPackage = Literal[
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
]
StandalonePackage = Literal["sqlite", "duckdb", "mysql", "mssql", "redis", "valkey", "mongodb", "sybase"]
WheelPackage = Literal[
    "core",
    "server",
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
]

POSTGRES_EXPORTED_CLASSES: tuple[str, ...] = (
    "SyncPostgresClient",
    "AsyncPostgresClient",
    "SyncPostgresPool",
    "AsyncPostgresPool",
    "SyncPostgresPortal",
    "AsyncPostgresPortal",
    "SyncPostgresArrowStream",
    "AsyncPostgresArrowStream",
    "SyncPostgresCopyOut",
    "SyncPostgresCopyIn",
    "AsyncPostgresCopyOut",
    "AsyncPostgresCopyIn",
    "AsyncPostgresListener",
    "AsyncPostgresReplication",
)

__all__ = (
    "COMPANION_SPECS",
    "POSTGRES_EXPORTED_CLASSES",
    "STANDALONE_SPECS",
    "CompanionPackage",
    "CompanionWheelSpec",
    "StandalonePackage",
    "StandaloneWheelSpec",
    "WheelPackage",
    "main",
    "run_core_cli_smoke",
    "run_vtb_smoke",
    "verify_companion_package",
    "verify_companion_sdist_contents",
    "verify_companion_wheel_contents",
    "verify_core_wheel_excludes_companion",
    "verify_isolated_venv_contract",
    "verify_server_package",
    "verify_server_wheel",
    "verify_slim_core_package",
    "verify_slim_core_wheel",
    "verify_standalone_package",
)


class CompanionWheelSpec(msgspec.Struct, frozen=True, gc=False):
    """Packaging and isolated-venv verification specification for a companion extension."""

    package: CompanionPackage
    crate_dir: str
    module_name: str
    stub_entry: str
    binary_prefix: str
    core_sentinel: str
    install_target: str
    exports: tuple[str, ...]
    leaked_core_attr: str
    preinstall_probe: str
    postinstall_probe: str
    python_owner: Literal["core", "server"] = "core"
    forbidden_native_libs: tuple[str, ...] = ()
    required_entries: tuple[str, ...] = ()


class StandaloneWheelSpec(msgspec.Struct, frozen=True, gc=False):
    """Archive isolation specification for a standalone optional extension wheel."""

    package: StandalonePackage
    crate_dir: str
    wheel_glob: str
    extension_prefix: str
    forbid_python_files: bool = False


_POSTGRES_CLASSES_LITERAL = ", ".join(repr(name) for name in POSTGRES_EXPORTED_CLASSES)


def _companion_paths(package: CompanionPackage) -> tuple[str, str, str, str]:
    """Derive ``(crate_dir, module_name, stub_entry, binary_prefix)`` from crate manifests."""
    crate_name = crate_dir_for_package(package)
    crate_dir = f"crates/{crate_name}"
    module_name = extension_module_name(_REPO_ROOT / crate_dir / "Cargo.toml")
    return (
        crate_dir,
        module_name,
        extension_stub_entry(module_name),
        extension_binary_prefix(module_name),
    )


def _companion_spec(
    package: CompanionPackage,
    *,
    core_sentinel: str,
    exports: tuple[str, ...],
    leaked_core_attr: str,
    preinstall_probe: str,
    postinstall_probe: str,
    python_owner: Literal["core", "server"] = "core",
    forbidden_native_libs: tuple[str, ...] = (),
    required_entries: tuple[str, ...] = (),
) -> CompanionWheelSpec:
    """Build a ``CompanionWheelSpec`` whose paths and module name come from ``pyproject.toml``."""
    crate_dir, module_name, stub_entry, binary_prefix = _companion_paths(package)
    return CompanionWheelSpec(
        package=package,
        crate_dir=crate_dir,
        module_name=module_name,
        stub_entry=stub_entry,
        binary_prefix=binary_prefix,
        core_sentinel=core_sentinel,
        install_target=f"vertebra-core[{package}]",
        exports=exports,
        leaked_core_attr=leaked_core_attr,
        preinstall_probe=preinstall_probe,
        postinstall_probe=postinstall_probe,
        python_owner=python_owner,
        forbidden_native_libs=forbidden_native_libs,
        required_entries=required_entries,
    )


def _standalone_spec(
    package: StandalonePackage,
    *,
    forbid_python_files: bool = False,
) -> StandaloneWheelSpec:
    """Build a ``StandaloneWheelSpec`` whose paths come from ``pyproject.toml``."""
    crate_name = crate_dir_for_package(package)
    crate_dir = f"crates/{crate_name}"
    module_name = extension_module_name(_REPO_ROOT / crate_dir / "Cargo.toml")
    return StandaloneWheelSpec(
        package=package,
        crate_dir=crate_dir,
        wheel_glob=f"vertebra_{package}-*.whl",
        extension_prefix=extension_binary_prefix(module_name),
        forbid_python_files=forbid_python_files,
    )


COMPANION_SPECS: dict[CompanionPackage, CompanionWheelSpec] = {
    "storage": _companion_spec(
        "storage",
        core_sentinel="vertebra/storage/_sync.py",
        exports=("SyncObjectStore", "AsyncObjectStore", "FREE_THREADED", "GIL_USED"),
        leaked_core_attr="SyncObjectStore",
        preinstall_probe=(
            "from vertebra.storage import SyncObjectStore\n"
            "try:\n"
            "    SyncObjectStore('memory://')\n"
            "except MissingDependencyError as exc:\n"
            "    assert exc.install_package == 'vertebra-core[storage]', exc.install_package\n"
            "    assert 'vertebra-core[storage]' in exc.hint, exc.hint\n"
            "else:\n"
            "    raise AssertionError('SyncObjectStore did not raise MissingDependencyError')\n"
        ),
        postinstall_probe="assert mod.SyncObjectStore('memory://').scheme == 'memory'\n",
    ),
    "bigquery": _companion_spec(
        "bigquery",
        core_sentinel="vertebra/db/adapters/bigquery/driver.py",
        exports=("SyncBigQueryClient", "AsyncBigQueryClient", "FREE_THREADED", "GIL_USED"),
        leaked_core_attr="SyncBigQueryClient",
        preinstall_probe=(
            "from vertebra.db.adapters.bigquery import BigQueryConfig, SyncBigQueryDriver\n"
            "driver = SyncBigQueryDriver(BigQueryConfig(project_id='test-project'))\n"
            "try:\n"
            "    driver.execute('SELECT 1')\n"
            "except MissingDependencyError as exc:\n"
            "    assert exc.install_package == 'vertebra-core[bigquery]', exc.install_package\n"
            "    assert 'vertebra-core[bigquery]' in str(exc), str(exc)\n"
            "else:\n"
            "    raise AssertionError('SyncBigQueryDriver did not raise MissingDependencyError')\n"
        ),
        postinstall_probe="assert hasattr(mod, 'SyncBigQueryClient') and hasattr(mod, 'AsyncBigQueryClient')\n",
    ),
    "databricks": _companion_spec(
        "databricks",
        core_sentinel="vertebra/db/adapters/databricks/driver.py",
        exports=(
            "SyncDatabricksClient",
            "AsyncDatabricksClient",
            "SyncDatabricksCursor",
            "AsyncDatabricksCursor",
            "FREE_THREADED",
            "GIL_USED",
        ),
        leaked_core_attr="SyncDatabricksClient",
        preinstall_probe=(
            "from vertebra.db.adapters.databricks import DatabricksConfig, SyncDatabricksDriver\n"
            "driver = SyncDatabricksDriver(\n"
            "    DatabricksConfig(\n"
            "        host='example.cloud.databricks.com',\n"
            "        http_path='/sql/1.0/warehouses/wh1',\n"
            "        token='test-token-placeholder',\n"
            "    )\n"
            ")\n"
            "try:\n"
            "    driver.execute('SELECT 1')\n"
            "except MissingDependencyError as exc:\n"
            "    assert exc.install_package == 'vertebra-core[databricks]', exc.install_package\n"
            "    assert 'vertebra-core[databricks]' in str(exc), str(exc)\n"
            "else:\n"
            "    raise AssertionError('SyncDatabricksDriver did not raise MissingDependencyError')\n"
        ),
        postinstall_probe=(
            "assert hasattr(mod, 'SyncDatabricksClient') and hasattr(mod, 'AsyncDatabricksClient')\n"
            "assert mod.GIL_USED is False\n"
        ),
    ),
    "lake": _companion_spec(
        "lake",
        core_sentinel="vertebra/db/lake/catalog.py",
        exports=(
            "SyncLakeCatalog",
            "AsyncLakeCatalog",
            "SyncLakeTable",
            "AsyncLakeTable",
            "LakeSnapshot",
            "LakeArrowStream",
            "FREE_THREADED",
            "GIL_USED",
        ),
        leaked_core_attr="SyncLakeCatalog",
        forbidden_native_libs=("libduckdb", "libpq", "libclntsh"),
        preinstall_probe=(
            "from vertebra.db.lake import IcebergCatalogConfig, SyncLakeCatalog\n"
            "try:\n"
            "    SyncLakeCatalog(IcebergCatalogConfig(warehouse='memory://wh'))\n"
            "except MissingDependencyError as exc:\n"
            "    assert exc.install_package == 'vertebra-core[lake]', exc.install_package\n"
            "    assert 'vertebra-core[lake]' in str(exc), str(exc)\n"
            "else:\n"
            "    raise AssertionError('SyncLakeCatalog did not raise MissingDependencyError')\n"
        ),
        postinstall_probe=(
            "assert hasattr(mod, 'SyncLakeCatalog') and hasattr(mod, 'AsyncLakeCatalog')\n"
            "assert hasattr(mod, 'SyncLakeTable') and hasattr(mod, 'AsyncLakeTable')\n"
            "assert hasattr(mod, 'LakeSnapshot') and hasattr(mod, 'LakeArrowStream')\n"
            "assert mod.GIL_USED is False\n"
            "cat = mod.SyncLakeCatalog.iceberg_storage('memory://smoke-wh')\n"
            "assert cat.list_namespaces() == []\n"
            "cat.close()\n"
        ),
    ),
    "snowflake": _companion_spec(
        "snowflake",
        core_sentinel="vertebra/db/adapters/snowflake/driver.py",
        exports=(
            "SyncSnowflakeClient",
            "AsyncSnowflakeClient",
            "SyncSnowflakeCursor",
            "AsyncSnowflakeCursor",
            "FREE_THREADED",
            "GIL_USED",
        ),
        leaked_core_attr="SyncSnowflakeClient",
        preinstall_probe=(
            "from vertebra.db.adapters.snowflake import SnowflakeConfig, SyncSnowflakeDriver\n"
            "driver = SyncSnowflakeDriver(\n"
            "    SnowflakeConfig(\n"
            "        account='xy12345.us-east-1',\n"
            "        user='tester',\n"
            "        token='test-token-placeholder',\n"
            "    )\n"
            ")\n"
            "try:\n"
            "    driver.execute('SELECT 1')\n"
            "except MissingDependencyError as exc:\n"
            "    assert exc.install_package == 'vertebra-core[snowflake]', exc.install_package\n"
            "    assert 'vertebra-core[snowflake]' in str(exc), str(exc)\n"
            "else:\n"
            "    raise AssertionError('SyncSnowflakeDriver did not raise MissingDependencyError')\n"
        ),
        postinstall_probe=(
            "assert hasattr(mod, 'SyncSnowflakeClient') and hasattr(mod, 'AsyncSnowflakeClient')\n"
            "assert hasattr(mod, 'SyncSnowflakeCursor') and hasattr(mod, 'AsyncSnowflakeCursor')\n"
            "assert mod.GIL_USED is False\n"
        ),
    ),
    "db2": _companion_spec(
        "db2",
        core_sentinel="vertebra/db/adapters/db2/driver.py",
        exports=(
            "SyncDB2Client",
            "AsyncDB2Client",
            "SyncDB2Pool",
            "AsyncDB2Pool",
            "SyncDB2Cursor",
            "AsyncDB2Cursor",
            "SyncDB2LobReader",
            "AsyncDB2LobReader",
            "SyncDB2ArrowStream",
            "AsyncDB2ArrowStream",
            "FREE_THREADED",
            "GIL_USED",
        ),
        leaked_core_attr="SyncDB2Client",
        forbidden_native_libs=("libdb2", "libdb2o", "libdb2clixml4c", "libibm_db"),
        preinstall_probe=(
            "import asyncio\n"
            "import vertebra.db.adapters.db2 as db2_pkg\n"
            "from vertebra.db.adapters.db2 import AsyncDB2Driver, DB2Config, SyncDB2Driver\n"
            "assert pathlib.Path(db2_pkg.__file__).resolve().is_relative_to(venv_root), db2_pkg.__file__\n"
            "cfg = DB2Config(host='127.0.0.1', port=50000, database='testdb', user='db2inst1')\n"
            "def _expect_missing(label, probe):\n"
            "    try:\n"
            "        probe()\n"
            "    except MissingDependencyError as exc:\n"
            "        assert exc.package == 'vertebra-core[db2]', exc.package\n"
            "        assert exc.install_package == 'vertebra-core[db2]', exc.install_package\n"
            "        assert 'vertebra-core[db2]' in exc.hint, exc.hint\n"
            "        assert 'vertebra-core[db2]' in str(exc), str(exc)\n"
            "    else:\n"
            "        raise AssertionError(f'{label} did not raise MissingDependencyError')\n"
            "_expect_missing('SyncDB2Driver.connect', lambda: SyncDB2Driver(cfg).connect())\n"
            "_expect_missing('AsyncDB2Driver.connect', lambda: asyncio.run(AsyncDB2Driver(cfg).connect()))\n"
        ),
        postinstall_probe=(
            "assert isinstance(mod.__version__, str) and mod.__version__\n"
            "assert mod.GIL_USED is False\n"
            "sync_client = mod.SyncDB2Client(host='127.0.0.1', port=50000, database='testdb', user='db2inst1')\n"
            "async_client = mod.AsyncDB2Client(host='127.0.0.1', port=50000, database='testdb', user='db2inst1')\n"
            "sync_pool = mod.SyncDB2Pool(\n"
            "    host='127.0.0.1', port=50000, database='testdb', user='db2inst1', pool_min_size=0, pool_max_size=2\n"
            ")\n"
            "async_pool = mod.AsyncDB2Pool(\n"
            "    host='127.0.0.1', port=50000, database='testdb', user='db2inst1', pool_min_size=0, pool_max_size=2\n"
            ")\n"
            "assert sync_pool.max_size == 2\n"
            "assert async_pool.max_size == 2\n"
            "sync_client.close()\n"
            "sync_pool.close()\n"
            "assert sync_client.closed is True\n"
            "assert sync_pool.closed is True\n"
        ),
    ),
    "spanner": _companion_spec(
        "spanner",
        core_sentinel="vertebra/db/adapters/spanner/driver.py",
        exports=("SyncSpannerClient", "AsyncSpannerClient", "FREE_THREADED", "GIL_USED"),
        leaked_core_attr="SyncSpannerClient",
        preinstall_probe=(
            "from vertebra.db.adapters.spanner import SpannerConfig, SyncSpannerDriver\n"
            "driver = SyncSpannerDriver(SpannerConfig(project_id='p', instance_id='i', database_id='d'))\n"
            "try:\n"
            "    driver.execute('SELECT 1')\n"
            "except MissingDependencyError as exc:\n"
            "    assert exc.install_package == 'vertebra-core[spanner]', exc.install_package\n"
            "    assert 'vertebra-core[spanner]' in str(exc), str(exc)\n"
            "else:\n"
            "    raise AssertionError('SyncSpannerDriver did not raise MissingDependencyError')\n"
        ),
        postinstall_probe="assert hasattr(mod, 'SyncSpannerClient') and hasattr(mod, 'AsyncSpannerClient')\n",
    ),
    "bundler": _companion_spec(
        "bundler",
        core_sentinel="vertebra/build/_orchestrator.py",
        exports=("Bundler", "BundleConfig", "FREE_THREADED", "GIL_USED", "minify_css"),
        leaked_core_attr="Bundler",
        python_owner="server",
        preinstall_probe=(
            "from vertebra.utils.module_loader import ensure_module\n"
            "try:\n"
            "    ensure_module('vertebra.build._native', package='vertebra-core[bundler]', extra='bundler')\n"
            "except MissingDependencyError as exc:\n"
            "    assert exc.install_package == 'vertebra-core[bundler]', exc.install_package\n"
            "    assert 'vertebra-core[bundler]' in str(exc), str(exc)\n"
            "else:\n"
            "    raise AssertionError('ensure_module did not raise MissingDependencyError for bundler')\n"
        ),
        postinstall_probe="assert 'body{color:red;}' in mod.minify_css('body { color: red; }')\n",
    ),
    "wire": _companion_spec(
        "wire",
        core_sentinel="vertebra/extensions/wire/__init__.py",
        exports=(
            "PgWireServerHandle",
            "DeltaSharingServerHandle",
            "FlightServerHandle",
            "FlightSqlServerHandle",
            "FREE_THREADED",
            "GIL_USED",
        ),
        leaked_core_attr="PgWireServerHandle",
        preinstall_probe=(
            "from vertebra.extensions.wire import ensure_native_module\n"
            "try:\n"
            "    ensure_native_module()\n"
            "except MissingDependencyError as exc:\n"
            "    assert exc.install_package == 'vertebra-core[wire]', exc.install_package\n"
            "    assert 'vertebra-core[wire]' in str(exc), str(exc)\n"
            "else:\n"
            "    raise AssertionError('ensure_native_module did not raise MissingDependencyError for wire')\n"
        ),
        postinstall_probe=(
            "assert mod.GIL_USED is False\n"
            "assert all(hasattr(mod, name) for name in ('PgWireServerHandle', 'DeltaSharingServerHandle', 'FlightServerHandle', 'FlightSqlServerHandle'))\n"
        ),
    ),
    "oracle": _companion_spec(
        "oracle",
        core_sentinel="vertebra/db/adapters/oracle/driver.py",
        exports=(
            "SyncOracleClient",
            "AsyncOracleClient",
            "SyncOraclePool",
            "AsyncOraclePool",
            "FREE_THREADED",
            "GIL_USED",
        ),
        leaked_core_attr="SyncOracleClient",
        forbidden_native_libs=("libclntsh", "libnnz", "libodpic", "libociicus"),
        preinstall_probe=(
            "import vertebra.db.adapters.oracle as ora_pkg\n"
            "from vertebra.db.adapters.oracle.driver import AsyncOracleDriver, SyncOracleDriver\n"
            "assert pathlib.Path(ora_pkg.__file__).resolve().is_relative_to(venv_root), ora_pkg.__file__\n"
            "for cls in (SyncOracleDriver, AsyncOracleDriver):\n"
            "    try:\n"
            "        cls()\n"
            "    except MissingDependencyError as exc:\n"
            "        assert exc.package == 'vertebra-core[oracle]', exc.package\n"
            "        assert exc.install_package == 'vertebra-core[oracle]', exc.install_package\n"
            "        assert 'vertebra-core[oracle]' in exc.hint, exc.hint\n"
            "        assert 'vertebra-core[oracle]' in str(exc), str(exc)\n"
            "    else:\n"
            "        raise AssertionError(f'{cls.__name__} did not raise MissingDependencyError')\n"
        ),
        postinstall_probe=(
            "import socket\n"
            "from vertebra.db.driver import ConnectionFailure, InterfaceError\n"
            "assert mod.GIL_USED is False\n"
            "assert mod.ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED is False\n"
            "sync_client = mod.SyncOracleClient(host='localhost', service_name='FREEPDB1')\n"
            "async_client = mod.AsyncOracleClient(host='localhost', service_name='FREEPDB1')\n"
            "sync_pool = mod.SyncOraclePool(host='localhost', service_name='FREEPDB1', min_size=0, max_size=2)\n"
            "async_pool = mod.AsyncOraclePool(host='localhost', service_name='FREEPDB1', min_size=0, max_size=2)\n"
            "sync_client.set_session_attrs(client_identifier='wheel-check', module='vertebra')\n"
            "assert sync_pool.stats()['max_size'] == 2\n"
            "assert async_pool.stats()['max_size'] == 2\n"
            "try:\n"
            "    mod.SyncOracleClient(host='memory', service_name='FREEPDB1')\n"
            "except InterfaceError:\n"
            "    pass\n"
            "else:\n"
            "    raise AssertionError('SyncOracleClient accepted synthetic memory host')\n"
            "probe_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n"
            "probe_sock.bind(('127.0.0.1', 0))\n"
            "closed_port = int(probe_sock.getsockname()[1])\n"
            "probe_sock.close()\n"
            "dead_client = mod.SyncOracleClient(\n"
            "    host='127.0.0.1',\n"
            "    port=closed_port,\n"
            "    service_name='FREEPDB1',\n"
            "    connect_timeout=0.5,\n"
            ")\n"
            "try:\n"
            "    dead_client.connect()\n"
            "except ConnectionFailure as exc:\n"
            "    assert exc.sqlstate == '08006', exc.sqlstate\n"
            "    assert exc.is_transient is True\n"
            "else:\n"
            "    raise AssertionError('SyncOracleClient.connect() did not raise ConnectionFailure on dead port')\n"
            "finally:\n"
            "    dead_client.close()\n"
            "sync_client.close()\n"
            "sync_pool.close()\n"
            "assert sync_client.closed is True\n"
            "assert sync_pool.closed is True\n"
            "assert async_client.closed is False\n"
            "assert async_pool.closed is False\n"
        ),
    ),
    "postgres": _companion_spec(
        "postgres",
        core_sentinel="vertebra/db/adapters/postgres/driver.py",
        exports=POSTGRES_EXPORTED_CLASSES,
        leaked_core_attr="SyncPostgresClient",
        forbidden_native_libs=("libpq", "libecpg"),
        preinstall_probe=(
            "import asyncio\n"
            "import vertebra.db.adapters.postgres as pg_pkg\n"
            "from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, SyncPostgreSQLDriver\n"
            "assert pathlib.Path(pg_pkg.__file__).resolve().is_relative_to(venv_root), pg_pkg.__file__\n"
            "def _expect_missing(label, probe):\n"
            "    try:\n"
            "        probe()\n"
            "    except MissingDependencyError as exc:\n"
            "        assert exc.package == 'vertebra-core[postgres]', exc.package\n"
            "        assert exc.install_package == 'vertebra-core[postgres]', exc.install_package\n"
            "        assert 'vertebra-core[postgres]' in exc.hint, exc.hint\n"
            "        assert 'vertebra-core[postgres]' in str(exc), str(exc)\n"
            "    else:\n"
            "        raise AssertionError(f'{label} did not raise MissingDependencyError')\n"
            "_expect_missing('SyncPostgreSQLDriver.connect', lambda: SyncPostgreSQLDriver().connect())\n"
            "_expect_missing('AsyncPostgreSQLDriver.connect', lambda: asyncio.run(AsyncPostgreSQLDriver().connect()))\n"
        ),
        postinstall_probe=(
            "import socket\n"
            "from vertebra.db.driver import ConnectionFailure\n"
            f"expected_classes = ({_POSTGRES_CLASSES_LITERAL})\n"
            "assert isinstance(mod.__version__, str) and mod.__version__\n"
            "for cls_name in expected_classes:\n"
            "    cls = getattr(mod, cls_name, None)\n"
            "    assert isinstance(cls, type), f'Missing _postgres class {cls_name}'\n"
            "    assert not hasattr(_vertebra, cls_name), f'_vertebra leaked {cls_name}'\n"
            "sync_client = mod.SyncPostgresClient(user='postgres', database='postgres', sslmode='disable')\n"
            "async_client = mod.AsyncPostgresClient(user='postgres', database='postgres', sslmode='disable')\n"
            "sync_pool = mod.SyncPostgresPool(user='postgres', database='postgres', sslmode='disable', min_size=0, max_size=2)\n"
            "async_pool = mod.AsyncPostgresPool(user='postgres', database='postgres', sslmode='disable', min_size=0, max_size=2)\n"
            "sync_pool.validate_configuration(user='postgres', database='postgres', sslmode='disable', min_size=0, max_size=4)\n"
            "async_pool.validate_configuration(user='postgres', database='postgres', sslmode='disable', min_size=0, max_size=4)\n"
            "assert sync_pool.closed is False and async_pool.closed is False\n"
            "try:\n"
            "    mod.SyncPostgresClient(user='postgres', database='postgres', unix_socket='/tmp/.s.PGSQL.5432', sslmode='require')\n"
            "except ValueError:\n"
            "    pass\n"
            "else:\n"
            "    raise AssertionError('SyncPostgresClient accepted unix_socket with sslmode=require')\n"
            "probe_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n"
            "probe_sock.bind(('127.0.0.1', 0))\n"
            "closed_port = int(probe_sock.getsockname()[1])\n"
            "probe_sock.close()\n"
            "dead_client = mod.SyncPostgresClient(\n"
            "    user='postgres',\n"
            "    database='postgres',\n"
            "    host='127.0.0.1',\n"
            "    port=closed_port,\n"
            "    sslmode='disable',\n"
            "    connect_timeout=0.5,\n"
            ")\n"
            "try:\n"
            "    dead_client.connect()\n"
            "except ConnectionFailure as exc:\n"
            "    assert exc.is_transient is True\n"
            "else:\n"
            "    raise AssertionError('SyncPostgresClient.connect() did not raise ConnectionFailure on dead port')\n"
            "finally:\n"
            "    dead_client.close()\n"
            "sync_client.close()\n"
            "sync_pool.close()\n"
            "assert sync_client.closed is True\n"
            "assert sync_pool.closed is True\n"
            "assert async_client.closed is True\n"
            "assert async_pool.closed is False\n"
            "import importlib.util\n"
            "import vertebra.extensions.broker as broker_ext\n"
            "assert hasattr(broker_ext, 'BrokerConfig')\n"
            "assert 'vertebra.framework' not in sys.modules\n"
            "assert 'vertebra.extensions.broker.plugin' not in sys.modules\n"
            "assert importlib.util.find_spec('vertebra.extensions.broker.plugin') is None\n"
            "if importlib.util.find_spec('sqlalchemy') is not None:\n"
            "    import sqlalchemy\n"
            "    from sqlalchemy.dialects import registry\n"
            "    from sqlalchemy.engine import make_url\n"
            "    from vertebra.extensions.sqlalchemy.dialects.postgresql import SyncPostgreSQLDialect\n"
            "    assert registry.load('postgresql.vertebra') is SyncPostgreSQLDialect\n"
            "    pg_url = make_url('postgresql+vertebra://postgres:postgres@127.0.0.1:5432/postgres')\n"
            "    assert pg_url.get_dialect() is SyncPostgreSQLDialect\n"
            "    engine = sqlalchemy.create_engine(pg_url)\n"
            "    try:\n"
            "        assert engine.dialect.__class__ is SyncPostgreSQLDialect\n"
            "    finally:\n"
            "        engine.dispose()\n"
            "if importlib.util.find_spec('sqlspec') is not None:\n"
            "    from vertebra.extensions.sqlspec.adapters.postgres import PostgresAsyncConfig, PostgresSyncConfig\n"
            "    assert PostgresSyncConfig.__name__ == 'PostgresSyncConfig'\n"
            "    assert PostgresAsyncConfig.__name__ == 'PostgresAsyncConfig'\n"
        ),
    ),
}

STANDALONE_SPECS: dict[StandalonePackage, StandaloneWheelSpec] = {
    "sqlite": _standalone_spec("sqlite", forbid_python_files=False),
    "duckdb": _standalone_spec("duckdb", forbid_python_files=False),
    "mysql": _standalone_spec("mysql", forbid_python_files=True),
    "mssql": _standalone_spec("mssql", forbid_python_files=True),
    "redis": _standalone_spec("redis", forbid_python_files=True),
    "valkey": _standalone_spec("valkey", forbid_python_files=True),
    "mongodb": _standalone_spec("mongodb", forbid_python_files=True),
    "sybase": _standalone_spec("sybase", forbid_python_files=True),
}


def verify_core_wheel_excludes_companion(wheel_path: Path, *, package: CompanionPackage) -> None:
    """Assert `vertebra_core-*.whl` ships the Python wrapper without companion binaries or stubs."""
    spec = COMPANION_SPECS[package]
    verify_core_wheel_excludes(
        wheel_path,
        required_entries=spec.required_entries or (spec.core_sentinel,),
        stub_entry=spec.stub_entry,
        binary_prefix=spec.binary_prefix,
        package_label=package,
    )


def verify_companion_wheel_contents(wheel_path: Path, *, package: CompanionPackage) -> None:
    """Assert `vertebra_<pkg>-*.whl` ships solely its native binary, `.pyi` stub, and clean linkage."""
    spec = COMPANION_SPECS[package]
    verify_extension_wheel_contents(
        wheel_path,
        label=package,
        stub_entry=spec.stub_entry,
        binary_prefix=spec.binary_prefix,
        forbidden_libs=spec.forbidden_native_libs,
        link_temp_prefix=f"vtb-{package}-link-",
    )


def verify_companion_sdist_contents(sdist_path: Path, *, package: CompanionPackage) -> None:
    """Assert `vertebra_<pkg>-*.tar.gz` contains the crate manifest, build script, source, and stub."""
    spec = COMPANION_SPECS[package]
    verify_sdist_contents(
        sdist_path,
        label=package,
        required_suffixes=("Cargo.toml", "build.rs", "src/lib.rs", spec.stub_entry),
    )


_SERVER_ONLY_TOP_LEVEL_MODULES: tuple[str, ...] = (
    "vertebra.framework",
    "vertebra.server",
    "vertebra.cli",
    "vertebra.supervisor",
    "vertebra.agent",
    "vertebra.build",
    "vertebra.testing",
)


def verify_isolated_venv_contract(
    core_wheel: Path,
    companion_wheel: Path,
    *,
    package: CompanionPackage,
    server_wheel: Path | None = None,
) -> None:
    """Verify outside-checkout `vertebra-core` fails loud pre-install and works cleanly post-install."""
    spec = COMPANION_SPECS[package]
    preinstall_code = (
        "import importlib.util, pathlib, sys\n"
        "import vertebra\n"
        "from vertebra.typing import MissingDependencyError\n"
        "venv_root = pathlib.Path(sys.prefix).resolve()\n"
        "assert pathlib.Path(vertebra.__file__).resolve().is_relative_to(venv_root), vertebra.__file__\n"
        f"assert importlib.util.find_spec({spec.module_name!r}) is None\n"
        f"{spec.preinstall_probe}"
    )
    server_absence_probe = ""
    if server_wheel is None:
        server_absence_probe = (
            f"for server_mod in {_SERVER_ONLY_TOP_LEVEL_MODULES!r}:\n"
            "    try:\n"
            "        importlib.import_module(server_mod)\n"
            "    except ModuleNotFoundError:\n"
            "        pass\n"
            "    else:\n"
            "        raise AssertionError(f'{server_mod} unexpectedly imported without vertebra-server')\n"
        )
    postinstall_code = (
        "import importlib, pathlib, sys\n"
        f"mod = importlib.import_module({spec.module_name!r})\n"
        "from vertebra import _vertebra\n"
        "venv_root = pathlib.Path(sys.prefix).resolve()\n"
        "assert pathlib.Path(mod.__file__).resolve().is_relative_to(venv_root), mod.__file__\n"
        "assert mod.GIL_USED is False\n"
        "assert isinstance(mod.FREE_THREADED, bool)\n"
        f"for export_name in {spec.exports!r}:\n"
        "    assert hasattr(mod, export_name), export_name\n"
        f"assert not hasattr(_vertebra, {spec.leaked_core_attr!r})\n"
        f"{server_absence_probe}"
        f"{spec.postinstall_probe}"
    )
    extra_base_wheels = (server_wheel,) if server_wheel is not None else ()
    verify_isolated_wheel_pair(
        temp_prefix=f"vtb-{package}-venv-",
        core_wheel=core_wheel,
        ext_wheel=companion_wheel,
        preinstall_code=preinstall_code,
        postinstall_code=postinstall_code,
        extra_base_wheels=extra_base_wheels,
    )


def _venv_scripts_dir(venv_dir: Path) -> Path:
    return venv_dir / ("Scripts" if os.name == "nt" else "bin")


def _require_uv() -> str:
    uv_bin = shutil.which("uv")
    if uv_bin is None:
        msg = "`uv` executable not found on PATH for isolated wheel smoke verification"
        raise RuntimeError(msg)
    return uv_bin


def run_core_cli_smoke(core_wheel: Path) -> None:
    """Verify installing ``vertebra-core`` alone omits ``vtb`` and ``vertebra.main_cli()`` fails loudly."""
    uv_bin = _require_uv()
    with tempfile.TemporaryDirectory(prefix="vtb-core-cli-smoke-") as tmp:
        venv_dir = Path(tmp) / "venv"
        subprocess.run([uv_bin, "venv", "--python", sys.executable, str(venv_dir)], check=True)
        scripts_dir = _venv_scripts_dir(venv_dir)
        py_bin = scripts_dir / ("python.exe" if os.name == "nt" else "python")
        vtb_bin = scripts_dir / ("vtb.exe" if os.name == "nt" else "vtb")
        subprocess.run([uv_bin, "pip", "install", "--python", str(py_bin), str(core_wheel)], check=True)
        if vtb_bin.exists():
            msg = "Expected `vertebra-core` not to install the `vtb` console script"
            raise RuntimeError(msg)
        probe = subprocess.run(
            [str(py_bin), "-I", "-c", "import vertebra; vertebra.main_cli()"],
            capture_output=True,
            text=True,
            check=False,
        )
        if probe.returncode == 0 or "vertebra-server" not in probe.stderr:
            msg = "Expected `vertebra.main_cli()` to fail loudly when vertebra-server is not installed"
            raise RuntimeError(msg)
        _assert_modules_absent(py_bin, ("click", "rich", "rich_click"), label="vertebra-core")


def _assert_modules_absent(py_bin: Path, modules: "Sequence[str]", *, label: str) -> None:
    code = (
        "import importlib.util, sys; "
        f"found = [m for m in {tuple(modules)!r} if importlib.util.find_spec(m) is not None]; "
        "sys.exit(0 if not found else f'unexpected modules: {found}')"
    )
    probe = subprocess.run([str(py_bin), "-I", "-c", code], capture_output=True, text=True, check=False)
    if probe.returncode != 0:
        msg = f"Expected `{label}` bare install to omit optional CLI modules: {probe.stderr.strip()}"
        raise RuntimeError(msg)


def run_vtb_smoke(repo_root: Path, core_wheel: Path, server_wheel: Path) -> None:
    """Install core and server wheels in an isolated venv and run ``smoke_vtb_run.py``."""
    uv_bin = _require_uv()
    with tempfile.TemporaryDirectory(prefix="vtb-server-smoke-") as tmp:
        tmp_root = Path(tmp)
        venv_dir = tmp_root / "venv"
        workdir = tmp_root / "app"
        subprocess.run([uv_bin, "venv", "--python", sys.executable, str(venv_dir)], check=True)
        scripts_dir = _venv_scripts_dir(venv_dir)
        py_bin = scripts_dir / ("python.exe" if os.name == "nt" else "python")
        vtb_bin = scripts_dir / ("vtb.exe" if os.name == "nt" else "vtb")
        subprocess.run(
            [uv_bin, "pip", "install", "--python", str(py_bin), str(core_wheel), str(server_wheel)],
            cwd=repo_root,
            check=True,
        )
        _assert_modules_absent(py_bin, ("rich", "rich_click"), label="vertebra-server")
        subprocess.run(
            [
                sys.executable,
                str(repo_root / "tools" / "scripts" / "smoke_vtb_run.py"),
                "--vtb",
                str(vtb_bin),
                "--workdir",
                str(workdir),
            ],
            cwd=repo_root,
            check=True,
        )


def verify_slim_core_package(
    *,
    repo_root: Path,
    core_wheel: Path | None = None,
    wheel_dir: Path | None = None,
    smoke: bool = False,
) -> Path:
    """Build if needed and verify slim ``vertebra-core`` archive exclusions and dependencies."""
    if core_wheel is not None:
        verify_slim_core_wheel(core_wheel)
        if smoke:
            run_core_cli_smoke(core_wheel)
        return core_wheel
    resolved_core = _find_optional_archive(wheel_dir, "vertebra_core-*.whl")
    if resolved_core is not None:
        verify_slim_core_wheel(resolved_core)
        if smoke:
            run_core_cli_smoke(resolved_core)
        return resolved_core
    with tempfile.TemporaryDirectory(prefix="vtb-core-wheel-check-") as tmp:
        built_core = build_dist(repo_root, repo_root, Path(tmp) / "core", kind="wheel")
        verify_slim_core_wheel(built_core)
        if smoke:
            run_core_cli_smoke(built_core)
        return built_core


def verify_server_package(
    *,
    repo_root: Path,
    core_wheel: Path | None = None,
    server_wheel: Path | None = None,
    wheel_dir: Path | None = None,
    smoke: bool = False,
) -> None:
    """Build if needed and verify ``vertebra-core`` and ``vertebra-server`` split, pin, and non-overlap."""
    with tempfile.TemporaryDirectory(prefix="vtb-server-wheel-check-") as tmp:
        out_dir = Path(tmp)
        resolved_core = core_wheel or _find_optional_archive(wheel_dir, "vertebra_core-*.whl")
        if resolved_core is None:
            resolved_core = build_dist(repo_root, repo_root, out_dir / "core", kind="wheel")

        resolved_server = server_wheel or _find_optional_archive(wheel_dir, "vertebra_server-*.whl")
        if resolved_server is None:
            resolved_server = build_dist(
                repo_root,
                repo_root / "crates" / "vertebra-http",
                out_dir / "server",
                kind="wheel",
            )

        verify_slim_core_wheel(resolved_core)
        verify_server_wheel(resolved_server, resolved_core)
        if smoke:
            run_vtb_smoke(repo_root, resolved_core, resolved_server)


def verify_companion_package(
    package: CompanionPackage,
    *,
    repo_root: Path,
    core_wheel: Path | None = None,
    server_wheel: Path | None = None,
    wheel_dir: Path | None = None,
    sdist_dir: Path | None = None,
) -> None:
    """Build missing distributions and run full companion wheel, sdist, and isolated-venv checks."""
    spec = COMPANION_SPECS[package]
    with tempfile.TemporaryDirectory(prefix=f"vtb-{package}-wheel-check-") as tmp:
        out_dir = Path(tmp)
        resolved_core = core_wheel or _find_optional_archive(wheel_dir, "vertebra_core-*.whl")
        if resolved_core is None:
            resolved_core = build_dist(repo_root, repo_root, out_dir / "core", kind="wheel")

        resolved_server: Path | None = None
        if spec.python_owner == "server":
            resolved_server = server_wheel or _find_optional_archive(wheel_dir, "vertebra_server-*.whl")
            if resolved_server is None:
                resolved_server = build_dist(
                    repo_root,
                    repo_root / "crates" / "vertebra-http",
                    out_dir / "server",
                    kind="wheel",
                )

        companion_wheel = _find_prebuilt_archive(wheel_dir, f"vertebra_{package}-*.whl")
        if companion_wheel is None:
            companion_wheel = build_dist(
                repo_root,
                repo_root / spec.crate_dir,
                out_dir / f"{package}-whl",
                kind="wheel",
            )

        companion_sdist = _find_prebuilt_archive(sdist_dir, f"vertebra_{package}-*.tar.gz")
        if companion_sdist is None:
            companion_sdist = build_dist(
                repo_root,
                repo_root / spec.crate_dir,
                out_dir / f"{package}-sdist",
                kind="sdist",
            )

        if spec.python_owner == "server":
            assert resolved_server is not None
            verify_core_wheel_excludes(
                resolved_core,
                required_entries=(),
                stub_entry=spec.stub_entry,
                binary_prefix=spec.binary_prefix,
                package_label=package,
            )
            verify_core_wheel_excludes_companion(resolved_server, package=package)
        else:
            verify_core_wheel_excludes_companion(resolved_core, package=package)
        verify_companion_wheel_contents(companion_wheel, package=package)
        verify_companion_sdist_contents(companion_sdist, package=package)
        verify_isolated_venv_contract(
            resolved_core,
            companion_wheel,
            package=package,
            server_wheel=resolved_server,
        )


def verify_standalone_package(
    package: StandalonePackage,
    *,
    repo_root: Path,
    wheel_dir: Path | None = None,
) -> Path:
    """Build if needed and verify a standalone extension wheel archive layout."""
    spec = STANDALONE_SPECS[package]
    if wheel_dir is not None:
        return verify_standalone_extension_wheel(
            wheel_dir,
            wheel_glob=spec.wheel_glob,
            extension_prefix=spec.extension_prefix,
            forbid_python_files=spec.forbid_python_files,
        )

    with tempfile.TemporaryDirectory(prefix=f"vtb-{package}-wheel-check-") as tmp:
        out_dir = Path(tmp)
        build_dist(repo_root, repo_root / spec.crate_dir, out_dir, kind="wheel")
        return verify_standalone_extension_wheel(
            out_dir,
            wheel_glob=spec.wheel_glob,
            extension_prefix=spec.extension_prefix,
            forbid_python_files=spec.forbid_python_files,
        )


def main(argv: Sequence[str] | None = None) -> int:
    """Build or accept distributions for one package and verify wheel isolation."""
    valid_packages = get_args(WheelPackage)
    parser = argparse.ArgumentParser(description="Verify Vertebra companion and standalone wheel isolation.")
    parser.add_argument(
        "--package",
        choices=valid_packages,
        required=True,
        help="Package to verify.",
    )
    parser.add_argument(
        "--wheel-dir",
        type=Path,
        default=None,
        help="Directory containing prebuilt wheel archives.",
    )
    parser.add_argument(
        "--sdist-dir",
        type=Path,
        default=None,
        help="Directory containing prebuilt companion sdist archives.",
    )
    parser.add_argument(
        "--smoke",
        action="store_true",
        help="Run isolated-venv CLI smoke checks for core or server packages.",
    )
    args = parser.parse_args(argv)

    repo_root = _REPO_ROOT
    package: str = args.package
    if package == "core":
        verify_slim_core_package(repo_root=repo_root, wheel_dir=args.wheel_dir, smoke=args.smoke)
        sys.stdout.write("Verified slim vertebra-core wheel isolation.\n")
        return 0

    if package == "server":
        verify_server_package(repo_root=repo_root, wheel_dir=args.wheel_dir, smoke=args.smoke)
        sys.stdout.write("Verified vertebra-core and vertebra-server wheel split and isolation.\n")
        return 0

    if package in COMPANION_SPECS:
        verify_companion_package(
            package,
            repo_root=repo_root,
            wheel_dir=args.wheel_dir,
            sdist_dir=args.sdist_dir,
        )
        sys.stdout.write(f"Verified vertebra-core and vertebra-{package} wheel isolation and fail-loud contract.\n")
        return 0

    if package in STANDALONE_SPECS:
        verify_standalone_package(
            package,
            repo_root=repo_root,
            wheel_dir=args.wheel_dir,
        )
        sys.stdout.write(f"Verified standalone vertebra-{package} wheel layout.\n")
        return 0

    msg = f"Unknown wheel package {package!r}"
    raise ValueError(msg)


def _find_prebuilt_archive(directory: Path | None, pattern: str) -> Path | None:
    if directory is None:
        return None
    matches = sorted(directory.glob(pattern))
    if not matches:
        msg = f"No prebuilt archive matching {pattern!r} found in {directory}"
        raise FileNotFoundError(msg)
    return matches[-1]


def _find_optional_archive(directory: Path | None, pattern: str) -> Path | None:
    if directory is None:
        return None
    matches = sorted(directory.glob(pattern))
    return matches[-1] if matches else None


if __name__ == "__main__":
    raise SystemExit(main())
