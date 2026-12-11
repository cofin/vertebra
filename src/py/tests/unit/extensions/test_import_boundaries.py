"""Import-boundary gate tests for `vertebra.extensions`.

Covers:
- isolated SQLSpec adapter `core.py` driver/sibling/vendor import gate
- core SQLSpec adapter `data_dictionary.py` `sqlspec.adapters` import ban
- SQLSpec package public upstream imports gate
- SQLSpec package public driver/result seams gate
- Spanner SQLSpec adapter forbidden imports gate
- Litestar `StoreQueueBackend` zero-vendor-import gate
- SQLSpec `provider/` zero-`sqlite3`-import gate
- BigQuery SQLSpec adapter zero-top-level-`pyarrow` gate
- Native SQLSpec plugin and CLI zero-`litestar` and zero-private-`sqlspec` import gate
- Native SQLSpec plugin and CLI import-closure zero-`litestar` gate over module-level imports and loader calls
"""

from __future__ import annotations

import ast
import functools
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
    """Adapter core modules import neither _driver nor sibling adapters."""
    core_path = _SQLSPEC_ADAPTERS_ROOT / adapter_name / "core.py"
    tree = ast.parse(core_path.read_text(encoding="utf-8"), filename=str(core_path))

    forbidden_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            mod = node.module or ""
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
            forbidden_imports.extend(alias.name for alias in node.names if alias.name.startswith("sqlspec.adapters"))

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
            violations.extend(
                "private helper import: cache_hit_hooks_unchanged"
                for alias in node.names
                if alias.name == "cache_hit_hooks_unchanged"
            )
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
            imported_names.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported_names.append(node.module)

    for imp in imported_names:
        for prefix in forbidden_prefixes:
            assert not imp.startswith(prefix), f"Forbidden vendor import {imp} found in backend.py"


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


def _is_forbidden_native_sqlspec_target(target: str) -> bool:
    """Return True when ``target`` references Litestar or a private ``sqlspec`` module."""
    if target == "litestar" or target.startswith("litestar."):
        return True
    if target == "sqlspec.extensions.litestar" or target.startswith("sqlspec.extensions.litestar."):
        return True
    if target == "sqlspec" or target.startswith("sqlspec."):
        return any(part.startswith("_") for part in target.split("."))
    return False


@pytest.mark.parametrize("module_name", ["native.py", "cli.py"])
def test_native_sqlspec_plugin_and_cli_have_zero_litestar_imports(module_name: str) -> None:
    """Verify native SQLSpec plugin and CLI avoid Litestar and private ``sqlspec`` imports."""
    module_path = _SQLSPEC_PACKAGE_ROOT / module_name
    source = module_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(module_path))

    dynamic_loaders = frozenset({"ensure_module", "import_optional", "import_string", "import_module", "__import__"})
    violations: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            violations.extend(
                f"{module_name}:{node.lineno}: import {alias.name}"
                for alias in node.names
                if _is_forbidden_native_sqlspec_target(alias.name)
            )
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if _is_forbidden_native_sqlspec_target(mod):
                violations.append(f"{module_name}:{node.lineno}: from {mod}")
            if mod == "sqlspec" or mod.startswith("sqlspec."):
                violations.extend(
                    f"{module_name}:{node.lineno}: from {mod} import {alias.name}"
                    for alias in node.names
                    if alias.name.startswith("_")
                )
        elif isinstance(node, ast.Call):
            callee = (
                node.func.id
                if isinstance(node.func, ast.Name)
                else node.func.attr
                if isinstance(node.func, ast.Attribute)
                else None
            )
            if callee not in dynamic_loaders:
                continue
            call_arg_nodes = [*node.args, *(kw.value for kw in node.keywords)]
            violations.extend(
                f"{module_name}:{node.lineno}: {callee}({arg_node.value!r})"
                for arg_node in call_arg_nodes
                if isinstance(arg_node, ast.Constant)
                and isinstance(arg_node.value, str)
                and _is_forbidden_native_sqlspec_target(arg_node.value)
            )

    assert violations == [], f"Forbidden imports in {module_name}: {violations}"


_NATIVE_SQLSPEC_ROOT_MODULES = ("vertebra.extensions.sqlspec.native", "vertebra.extensions.sqlspec.cli")
_MODULE_LEVEL_LOADERS = frozenset({"import_optional", "ensure_module", "import_module"})


def _vertebra_module_path(module: str) -> Path | None:
    """Return the source file of a ``vertebra`` module, or ``None`` for modules outside the package."""
    if module != "vertebra" and not module.startswith("vertebra."):
        return None
    base = _SRC_PY_ROOT.joinpath(*module.split("."))
    for candidate in (base.with_suffix(".py"), base / "__init__.py"):
        if candidate.is_file():
            return candidate
    return None


@functools.cache
def _parse_source(path: Path) -> ast.Module:
    """Parse a source file once per test session."""
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def _lazy_export_module(package: str, name: str) -> str | None:
    """Return the module a package's lazy export map loads for ``name``, or ``None`` when it has no entry.

    Packages built with ``lazy_exports`` map public names to ``"module"`` or ``("module", "attr")`` in a
    module-level dict literal, so ``from package import name`` imports that module through ``__getattr__``.
    Module paths may be string literals or module-level string constants.
    """
    path = _vertebra_module_path(package)
    if path is None:
        return None
    statements = _module_level_statements(_parse_source(path).body)
    constants = {
        target.id: stmt.value.value
        for stmt in statements
        if isinstance(stmt, ast.Assign) and isinstance(stmt.value, ast.Constant) and isinstance(stmt.value.value, str)
        for target in stmt.targets
        if isinstance(target, ast.Name)
    }
    for stmt in statements:
        for node in ast.walk(stmt):
            if not isinstance(node, ast.Dict):
                continue
            for key, target in zip(node.keys, node.values, strict=True):
                if not (isinstance(key, ast.Constant) and key.value == name):
                    continue
                first = target.elts[0] if isinstance(target, ast.Tuple) and target.elts else target
                if isinstance(first, ast.Constant) and isinstance(first.value, str):
                    return first.value
                if isinstance(first, ast.Name) and first.id in constants:
                    return constants[first.id]
    return None


def _with_parent_packages(module: str) -> list[str]:
    """Return ``module`` preceded by every parent package that importing it runs."""
    parts = module.split(".")
    return [".".join(parts[:end]) for end in range(1, len(parts) + 1)]


def _is_type_checking_test(test: ast.expr) -> bool:
    """Return True for an ``if TYPE_CHECKING:`` or ``if typing.TYPE_CHECKING:`` condition."""
    return (isinstance(test, ast.Name) and test.id == "TYPE_CHECKING") or (
        isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING"
    )


def _module_level_statements(body: list[ast.stmt]) -> list[ast.stmt]:
    """Return the simple statements that run at import time, skipping functions, classes, and TYPE_CHECKING bodies."""
    statements: list[ast.stmt] = []
    for node in body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            continue
        if isinstance(node, ast.If):
            if not _is_type_checking_test(node.test):
                statements.extend(_module_level_statements(node.body))
            statements.extend(_module_level_statements(node.orelse))
        elif isinstance(node, (ast.Try, ast.TryStar)):
            statements.extend(_module_level_statements(node.body))
            for handler in node.handlers:
                statements.extend(_module_level_statements(handler.body))
            statements.extend(_module_level_statements(node.orelse))
            statements.extend(_module_level_statements(node.finalbody))
        else:
            statements.append(node)
    return statements


def _eager_calls(node: ast.AST) -> list[ast.Call]:
    """Return every call inside ``node`` that runs when ``node`` runs, skipping lambdas, functions, and classes."""
    calls: list[ast.Call] = []
    for child in ast.iter_child_nodes(node):
        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            continue
        if isinstance(child, ast.Call):
            calls.append(child)
        calls.extend(_eager_calls(child))
    return calls


def _resolve_from_base(node: ast.ImportFrom, module: str, *, is_package: bool) -> str:
    """Return the absolute module named by a possibly relative ``from ... import`` statement."""
    if node.level == 0:
        return node.module or ""
    package_parts = module.split(".") if is_package else module.split(".")[:-1]
    base_parts = package_parts[: len(package_parts) - (node.level - 1)]
    if node.module:
        base_parts = [*base_parts, node.module]
    return ".".join(base_parts)


def _module_level_targets(tree: ast.Module, module: str, *, is_package: bool) -> list[str]:
    """Return every module that importing ``module`` names through module-level imports and loader calls."""
    targets: list[str] = []
    for stmt in _module_level_statements(tree.body):
        if isinstance(stmt, ast.Import):
            targets.extend(alias.name for alias in stmt.names)
            continue
        if isinstance(stmt, ast.ImportFrom):
            base = _resolve_from_base(stmt, module, is_package=is_package)
            targets.append(base)
            for alias in stmt.names:
                if alias.name == "*":
                    continue
                targets.append(f"{base}.{alias.name}")
                lazy_target = _lazy_export_module(base, alias.name)
                if lazy_target is not None:
                    targets.append(lazy_target)
            continue
        for call in _eager_calls(stmt):
            callee = (
                call.func.id
                if isinstance(call.func, ast.Name)
                else call.func.attr
                if isinstance(call.func, ast.Attribute)
                else None
            )
            if callee not in _MODULE_LEVEL_LOADERS:
                continue
            targets.extend(
                arg.value
                for arg in (*call.args, *(kw.value for kw in call.keywords))
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str)
            )
    return targets


def test_native_sqlspec_import_closure_has_no_litestar_modules() -> None:
    """Verify no module-level import or loader call reachable from native.py or cli.py names Litestar."""
    pending = [name for root in _NATIVE_SQLSPEC_ROOT_MODULES for name in _with_parent_packages(root)]
    visited: set[str] = set()
    violations: list[tuple[str, str]] = []
    while pending:
        module = pending.pop()
        if module in visited:
            continue
        visited.add(module)
        path = _vertebra_module_path(module)
        if path is None:
            continue
        for target in _module_level_targets(_parse_source(path), module, is_package=path.name == "__init__.py"):
            if _is_forbidden_native_sqlspec_target(target):
                violations.append((target, module))
            pending.extend(
                name
                for name in _with_parent_packages(target)
                if name not in visited and _vertebra_module_path(name) is not None
            )

    assert sorted(set(violations)) == []
