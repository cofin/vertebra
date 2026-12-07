"""Import-boundary and source-scanner tests for `vertebra.extensions`.

Section 1 contains kept import-boundary gates:
- isolated SQLSpec adapter `core.py` driver/sibling/vendor import gate
- core SQLSpec adapter `data_dictionary.py` `sqlspec.adapters` import ban
- SQLSpec package public upstream imports gate
- SQLSpec package public driver/result seams gate
- Spanner SQLSpec adapter forbidden imports gate
- Litestar `StoreQueueBackend` zero-vendor-import gate
- Litestar queues `config.py` zero-function-scoped-import gate
- SQLSpec `provider/` zero-`sqlite3`-import gate
- BigQuery SQLSpec adapter zero-top-level-`pyarrow` gate

Section 2 contains PA-26 candidate style, `__slots__`, `__future__`, and tombstone scanners:
- `test_sqlspec_package_ast_headers_and_zero_comments`
- `test_core_adapter_data_dictionaries_future_annotations_and_slots`
- `test_sqlspec_proxy_and_provider_have_no_inspect_signature`
- `test_provider_declares_slots`
- `test_proxy_drivers_inherit_dispatch_hooks_declare_slots_and_drop_driver_transition`
- `test_postgres_and_oracle_event_litestar_stores_declare_slots`
- `test_agent_tool_exports_and_removed_database_module`
- `test_broker_transport_clean_break_no_salted_hash_or_in_memory_transport`
- `test_bigquery_module_future_annotations_slots_and_no_driver_instance`
"""

from __future__ import annotations

import ast
import importlib
import inspect
import io
import sys
import tokenize
from pathlib import Path
from typing import Any

import pytest

import vertebra.agent as vertebra_agent
from vertebra.agent.tools import build_tools
from vertebra.extensions.broker import transport as broker_transport_mod
from vertebra.extensions.sqlspec.adapters.bigquery import (
    BigQueryAsyncConfig,
    BigQueryAsyncConnectionContext,
    BigQueryAsyncDriver,
    BigQueryAsyncSessionContext,
    BigQuerySyncConfig,
    BigQuerySyncConnectionContext,
    BigQuerySyncDriver,
    BigQuerySyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncEventsBackend,
    OracleEventQueueStore,
    OracleLitestarStore,
    OracleSyncEventsBackend,
)
from vertebra.extensions.sqlspec.adapters.postgres import (
    PostgresAsyncEventsBackend,
    PostgresEventQueueStore,
    PostgresLitestarStore,
    PostgresSyncEventsBackend,
)
from vertebra.extensions.sqlspec.adapters.sqlite import SQLiteAsyncConfig, SQLiteSyncConfig
from vertebra.extensions.sqlspec.provider import (
    SQLSpecAsyncProvider,
    SQLSpecSyncProvider,
    _BaseSQLSpecProvider,
)
from vertebra.extensions.sqlspec.proxy import ProxyAsyncDriver, ProxySyncDriver

_SRC_PY_ROOT = Path(__file__).resolve().parents[3]
_SQLSPEC_PACKAGE_ROOT = _SRC_PY_ROOT / "vertebra" / "extensions" / "sqlspec"
_SQLSPEC_ADAPTERS_ROOT = _SQLSPEC_PACKAGE_ROOT / "adapters"
_SQLSPEC_MODULE_PATHS = tuple(sorted(_SQLSPEC_PACKAGE_ROOT.rglob("*.py")))
_SPANNER_ADAPTER_DIR = _SQLSPEC_ADAPTERS_ROOT / "spanner"


def _extract_imported_modules(source: str) -> list[str]:
    """Return every module name referenced by `import` or `from ... import` in `source`."""
    tree = ast.parse(source)
    imports = [alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names]
    from_imports = [
        node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module is not None
    ]
    return imports + from_imports


@pytest.mark.parametrize(
    "adapter_name",
    ["postgres", "oracle", "sqlite", "mysql", "mssql", "duckdb", "spanner", "bigquery"],
)
def test_isolated_adapter_core_has_no_driver_or_sibling_imports(adapter_name: str) -> None:
    """Adapter core modules import neither _driver nor sibling adapters, and isolated cores use future annotations."""
    core_path = _SQLSPEC_ADAPTERS_ROOT / adapter_name / "core.py"
    tree = ast.parse(core_path.read_text(encoding="utf-8"), filename=str(core_path))

    has_future_annotations = False
    forbidden_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod == "__future__" and any(alias.name == "annotations" for alias in node.names):
                has_future_annotations = True
            if "_driver" in mod:
                forbidden_modules.append(mod)
            if mod.startswith("vertebra.extensions.sqlspec.adapters."):
                target_adapter = mod.removeprefix("vertebra.extensions.sqlspec.adapters.").split(".")[0]
                if target_adapter != adapter_name:
                    forbidden_modules.append(mod)
            if adapter_name == "spanner" and (
                mod.startswith(("google.", "sqlspec.adapters.")) or mod == "google" or "bigquery" in mod
            ):
                forbidden_modules.append(mod)
            if node.level > 1 and mod:
                forbidden_modules.append(f"{'.' * node.level}{mod}")
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if "_driver" in alias.name or (
                    alias.name.startswith("vertebra.extensions.sqlspec.adapters.")
                    and alias.name.removeprefix("vertebra.extensions.sqlspec.adapters.").split(".")[0] != adapter_name
                ):
                    forbidden_modules.append(alias.name)
                if adapter_name == "spanner" and (
                    alias.name.startswith(("google.", "sqlspec.adapters."))
                    or alias.name == "google"
                    or "bigquery" in alias.name
                ):
                    forbidden_modules.append(alias.name)

    assert has_future_annotations is True
    assert forbidden_modules == []


@pytest.mark.parametrize(
    "adapter_name",
    ["postgres", "oracle", "sqlite", "mysql", "mssql", "duckdb", "bigquery", "spanner"],
)
def test_core_adapter_data_dictionaries_have_no_sqlspec_adapters_imports(adapter_name: str) -> None:
    """Data dictionary modules avoid importing from `sqlspec.adapters`."""
    dd_path = _SQLSPEC_ADAPTERS_ROOT / adapter_name / "data_dictionary.py"
    tree = ast.parse(dd_path.read_text(encoding="utf-8"), filename=str(dd_path))

    forbidden_imports: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod.startswith("sqlspec.adapters"):
                forbidden_imports.append(mod)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("sqlspec.adapters"):
                    forbidden_imports.append(alias.name)

    assert forbidden_imports == []


def test_sqlspec_adapters_use_public_upstream_imports_only() -> None:
    """Assert SQLSpec extension modules avoid private upstream helper modules and underscore symbols."""
    violations: list[str] = []
    root = _SQLSPEC_ADAPTERS_ROOT.parent
    for path in sorted(root.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.ImportFrom) or not node.module or not node.module.startswith("sqlspec"):
                continue
            parts = node.module.split(".")
            if any(part.startswith("_") for part in parts) or (len(parts) >= 2 and parts[1] == "adapters"):
                violations.append(f"{path.relative_to(root)}:{node.lineno}:{node.module}")
            private_names = [alias.name for alias in node.names if alias.name.startswith("_")]
            if private_names:
                violations.append(f"{path.relative_to(root)}:{node.lineno}:{node.module}:{private_names}")
    assert violations == []


@pytest.mark.parametrize(
    "module_path",
    _SQLSPEC_MODULE_PATHS,
    ids=lambda path: str(path.relative_to(_SQLSPEC_PACKAGE_ROOT)),
)
def test_sqlspec_package_uses_public_driver_and_result_seams(module_path: Path) -> None:
    """Every module under extensions/sqlspec avoids private sqlspec.driver/result imports and _cache_hit_* access."""
    source = module_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(module_path))
    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod.startswith(
                (
                    "sqlspec.driver._",
                    "sqlspec.core.result._",
                    "sqlspec.extensions.adk.artifact._types",
                    "sqlspec.extensions.adk.memory._types",
                )
            ):
                violations.append(f"private import: from {mod}")
            for alias in node.names:
                if alias.name == "cache_hit_hooks_unchanged":
                    violations.append("private helper import: cache_hit_hooks_unchanged")
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "ensure_module"
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
            and node.args[0].value
            in {
                "sqlspec.extensions.adk.artifact._types",
                "sqlspec.extensions.adk.memory._types",
            }
        ):
            violations.append(f"private ensure_module: {node.args[0].value}")
        elif isinstance(node, ast.Attribute) and node.attr in {"_cache_hit_executor", "_cache_hit_state"}:
            violations.append(f"private attribute access: .{node.attr}")
    assert violations == [], f"{module_path} uses private sqlspec internals: {violations}"


@pytest.mark.parametrize("module_path", sorted(_SPANNER_ADAPTER_DIR.glob("*.py")))
def test_spanner_package_has_no_forbidden_imports(module_path: Path) -> None:
    """Enforce zero Google client SDK, upstream sqlspec.adapters, or BigQuery imports."""
    imported = _extract_imported_modules(module_path.read_text(encoding="utf-8"))
    forbidden = [
        name
        for name in imported
        if name == "google" or name.startswith(("google.", "sqlspec.adapters")) or "bigquery" in name
    ]
    assert forbidden == []


def test_store_queue_backend_no_vendor_imports() -> None:
    """Verify StoreQueueBackend in backend.py has zero vendor database imports."""
    backend_path = _SRC_PY_ROOT / "vertebra" / "extensions" / "litestar" / "queues" / "backend.py"
    source = backend_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(backend_path))

    forbidden_prefixes = (
        "asyncpg",
        "psycopg",
        "psqlpy",
        "oracledb",
        "aiomysql",
        "asyncmy",
        "mysqlconnector",
        "sqlite3",
        "aiosqlite",
        "pymssql",
        "mssql_python",
    )

    imported_names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported_names.append(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported_names.append(node.module)

    for imp in imported_names:
        for prefix in forbidden_prefixes:
            assert not imp.startswith(prefix), f"Forbidden vendor import {imp} found in backend.py"


def test_queues_config_has_no_function_scoped_imports() -> None:
    """Verify src/py/vertebra/extensions/litestar/queues/config.py has zero function-scoped imports."""
    config_path = _SRC_PY_ROOT / "vertebra" / "extensions" / "litestar" / "queues" / "config.py"
    tree = ast.parse(config_path.read_text(encoding="utf-8"), filename=str(config_path))
    nested_imports: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for child in ast.walk(node):
                if isinstance(child, (ast.Import, ast.ImportFrom)):
                    nested_imports.append(ast.dump(child))
    assert nested_imports == []


def test_provider_has_no_sqlite3_imports() -> None:
    """Verify provider/ modules contain zero sqlite3 imports."""
    provider_path = Path(inspect.getfile(SQLSpecSyncProvider))
    provider_files = sorted(provider_path.parent.glob("*.py"))
    assert len(provider_files) >= 6
    imported_modules: list[str] = []
    for module_path in provider_files:
        tree = ast.parse(module_path.read_text(encoding="utf-8"), filename=str(module_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported_modules.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                imported_modules.append(node.module)

    assert not any(mod == "sqlite3" or mod.startswith("sqlite3.") for mod in imported_modules)


def test_bigquery_no_top_level_pyarrow() -> None:
    """Verify BigQuery SQLSpec adapter driver avoids top-level `pyarrow` imports."""
    pkg_dir = _SQLSPEC_ADAPTERS_ROOT / "bigquery"
    driver_text = (pkg_dir / "driver.py").read_text(encoding="utf-8")
    assert "import pyarrow" not in driver_text


@pytest.mark.parametrize(
    "module_path",
    _SQLSPEC_MODULE_PATHS,
    ids=lambda path: str(path.relative_to(_SQLSPEC_PACKAGE_ROOT)),
)
def test_sqlspec_package_ast_headers_and_zero_comments(module_path: Path) -> None:
    """Every module under extensions/sqlspec begins with docstring + future annotations, defines __all__, and has zero # comments."""
    source = module_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(module_path))
    assert ast.get_docstring(tree), f"{module_path} missing module docstring"
    assert len(tree.body) >= 2
    future_node = tree.body[1]
    assert isinstance(future_node, ast.ImportFrom)
    assert future_node.module == "__future__"
    assert any(alias.name == "annotations" for alias in future_node.names)
    has_all = any(
        (isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "__all__" for t in node.targets))
        or (isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.target.id == "__all__")
        for node in tree.body
    )
    assert has_all, f"{module_path} missing module-level __all__"
    comments = [
        (tok.start[0], tok.string)
        for tok in tokenize.generate_tokens(io.StringIO(source).readline)
        if tok.type == tokenize.COMMENT
    ]
    assert comments == [], f"{module_path} contains inline # comments: {comments}"


@pytest.mark.parametrize(
    ("adapter_name", "sync_name", "async_name"),
    [
        ("postgres", "PostgresSyncDataDictionary", "PostgresAsyncDataDictionary"),
        ("oracle", "OracleSyncDataDictionary", "OracleAsyncDataDictionary"),
        ("sqlite", "SQLiteSyncDataDictionary", "SQLiteAsyncDataDictionary"),
        ("mysql", "MySQLSyncDataDictionary", "MySQLAsyncDataDictionary"),
        ("mssql", "MSSQLSyncDataDictionary", "MSSQLAsyncDataDictionary"),
        ("duckdb", "DuckDBSyncDataDictionary", "DuckDBAsyncDataDictionary"),
        ("bigquery", "BigQuerySyncDataDictionary", "BigQueryAsyncDataDictionary"),
        ("spanner", "SpannerSyncDataDictionary", "SpannerAsyncDataDictionary"),
    ],
)
def test_core_adapter_data_dictionaries_future_annotations_and_slots(
    adapter_name: str,
    sync_name: str,
    async_name: str,
) -> None:
    """Data dictionaries declare future annotations and `__slots__`."""
    dd_path = _SQLSPEC_ADAPTERS_ROOT / adapter_name / "data_dictionary.py"
    tree = ast.parse(dd_path.read_text(encoding="utf-8"), filename=str(dd_path))

    has_future_annotations = False
    classes_missing_slots: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod == "__future__" and any(alias.name == "annotations" for alias in node.names):
                has_future_annotations = True
        elif isinstance(node, ast.ClassDef):
            has_slots = any(
                (
                    isinstance(stmt, ast.Assign)
                    and any(isinstance(target, ast.Name) and target.id == "__slots__" for target in stmt.targets)
                )
                or (
                    isinstance(stmt, ast.AnnAssign)
                    and isinstance(stmt.target, ast.Name)
                    and stmt.target.id == "__slots__"
                )
                for stmt in node.body
            )
            if not has_slots:
                classes_missing_slots.append(node.name)

    assert has_future_annotations is True
    assert classes_missing_slots == []

    dd_module = importlib.import_module(f"vertebra.extensions.sqlspec.adapters.{adapter_name}.data_dictionary")
    sync_cls = getattr(dd_module, sync_name)
    async_cls = getattr(dd_module, async_name)
    assert "__slots__" in sync_cls.__dict__
    assert "__slots__" in async_cls.__dict__


def _assert_no_inspect_signature(source_path: Path) -> None:
    """Assert that a Python source module does not reference inspect or inspect.signature."""
    tree = ast.parse(source_path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name != "inspect"
        elif isinstance(node, ast.ImportFrom):
            assert node.module != "inspect"
        elif (
            isinstance(node, ast.Attribute)
            and node.attr == "signature"
            and isinstance(node.value, ast.Name)
            and node.value.id == "inspect"
        ):
            raise AssertionError(f"Unexpected inspect.signature in {source_path}")


@pytest.mark.parametrize("target_name", ["provider", "proxy.py"])
def test_sqlspec_proxy_and_provider_have_no_inspect_signature(target_name: str) -> None:
    """Verify extensions/sqlspec provider and proxy modules avoid runtime inspect.signature calls."""
    target = _SQLSPEC_PACKAGE_ROOT / target_name
    paths = sorted(target.glob("*.py")) if target.is_dir() else [target]
    assert paths
    for source_path in paths:
        _assert_no_inspect_signature(source_path)


def test_provider_declares_slots() -> None:
    """Verify SQLSpec provider classes declare `__slots__` and omit instance `__dict__`."""
    for cls in (_BaseSQLSpecProvider, SQLSpecSyncProvider, SQLSpecAsyncProvider):
        assert "__slots__" in cls.__dict__

    sync_provider = SQLSpecSyncProvider()
    async_provider = SQLSpecAsyncProvider()
    assert not hasattr(sync_provider, "__dict__")
    assert not hasattr(async_provider, "__dict__")


def test_proxy_drivers_inherit_dispatch_hooks_declare_slots_and_drop_driver_transition() -> None:
    """Verify proxy drivers inherit execute/execute_many/select* from SQLSpec bases and declare __slots__."""
    for cls in (ProxySyncDriver, ProxyAsyncDriver):
        assert "__slots__" in cls.__dict__
        for forbidden_override in (
            "execute",
            "execute_many",
            "select",
            "select_one",
            "select_one_or_none",
            "select_value",
            "select_value_or_none",
            "select_with_total",
            "select_stream",
        ):
            assert forbidden_override not in cls.__dict__

    proxy_path = Path(inspect.getfile(ProxySyncDriver))
    tree = ast.parse(proxy_path.read_text(encoding="utf-8"), filename=str(proxy_path))
    imported_modules = [
        node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module is not None
    ]
    assert "vertebra.extensions.sqlspec._driver" not in imported_modules

    sync_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    async_cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False)
    try:
        sync_driver = ProxySyncDriver(SQLSpecSyncProvider(sync_cfg))
        async_driver = ProxyAsyncDriver(SQLSpecAsyncProvider(async_cfg))
        assert not hasattr(sync_driver, "__dict__")
        assert not hasattr(async_driver, "__dict__")
    finally:
        sync_cfg.close_pool()


@pytest.mark.parametrize(
    "cls",
    [
        PostgresEventQueueStore,
        PostgresSyncEventsBackend,
        PostgresAsyncEventsBackend,
        PostgresLitestarStore,
        OracleEventQueueStore,
        OracleSyncEventsBackend,
        OracleAsyncEventsBackend,
        OracleLitestarStore,
    ],
)
def test_postgres_and_oracle_event_litestar_stores_declare_slots(cls: type[Any]) -> None:
    """Every Postgres and Oracle event/Litestar store and backend declares __slots__ and future annotations."""
    assert "__slots__" in cls.__dict__
    module = sys.modules[cls.__module__]
    assert module.__file__ is not None
    tree = ast.parse(Path(module.__file__).read_text(encoding="utf-8"))
    future_imports = [node for node in tree.body if isinstance(node, ast.ImportFrom) and node.module == "__future__"]
    assert any(alias.name == "annotations" for node in future_imports for alias in node.names)


def test_agent_tool_exports_and_removed_database_module() -> None:
    """Agent package exports resolve to the tools package without adapter imports."""
    assert vertebra_agent.build_tools is build_tools
    source = Path(vertebra_agent.tools.__file__).read_text()
    imports = [node for node in ast.walk(ast.parse(source)) if isinstance(node, (ast.Import, ast.ImportFrom))]
    assert not any("vertebra.db.adapters" in ast.unparse(node) for node in imports)


def test_broker_transport_clean_break_no_salted_hash_or_in_memory_transport() -> None:
    """Verify broker transport avoids salted built-in hash() and drops SyncInMemoryBrokerTransport."""
    assert broker_transport_mod.__file__ is not None
    source_path = Path(broker_transport_mod.__file__)
    tree = ast.parse(source_path.read_text(encoding="utf-8"))
    hash_calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "hash"
    ]
    assert hash_calls == []

    with pytest.raises(ImportError):
        exec("from vertebra.extensions.broker import SyncInMemoryBrokerTransport", {})


def test_bigquery_module_future_annotations_slots_and_no_driver_instance() -> None:
    """Verify BigQuery SQLSpec adapter uses future annotations, `__slots__`, and drops `_driver_instance`."""
    pkg_dir = _SQLSPEC_ADAPTERS_ROOT / "bigquery"
    for filename in ("__init__.py", "_typing.py", "config.py", "driver.py"):
        text = (pkg_dir / filename).read_text(encoding="utf-8")
        assert "from __future__ import annotations" in text
    config_text = (pkg_dir / "config.py").read_text(encoding="utf-8")
    assert "_driver_instance" not in config_text

    for cls in (
        BigQuerySyncConnectionContext,
        BigQueryAsyncConnectionContext,
        BigQuerySyncSessionContext,
        BigQueryAsyncSessionContext,
        BigQuerySyncConfig,
        BigQueryAsyncConfig,
        BigQuerySyncDriver,
        BigQueryAsyncDriver,
    ):
        assert "__slots__" in cls.__dict__
