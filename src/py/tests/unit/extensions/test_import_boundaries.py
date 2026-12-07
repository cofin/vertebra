"""Import-boundary gate tests for `vertebra.extensions`.

Covers:
- isolated SQLSpec adapter `core.py` driver/sibling/vendor import gate
- core SQLSpec adapter `data_dictionary.py` `sqlspec.adapters` import ban
- SQLSpec package public upstream imports gate
- SQLSpec package public driver/result seams gate
- Spanner SQLSpec adapter forbidden imports gate
- Litestar `StoreQueueBackend` zero-vendor-import gate
- Litestar queues `config.py` zero-function-scoped-import gate
- SQLSpec `provider/` zero-`sqlite3`-import gate
- BigQuery SQLSpec adapter zero-top-level-`pyarrow` gate
"""

from __future__ import annotations

import ast
import inspect
from pathlib import Path

import pytest

from vertebra.extensions.sqlspec.provider import SQLSpecSyncProvider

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
