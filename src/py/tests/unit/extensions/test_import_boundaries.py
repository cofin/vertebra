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

import ast
import functools
import importlib.util
import inspect
import subprocess
import sys
from pathlib import Path

import pytest

from vertebra.extensions.sqlspec.provider import SQLSpecSyncProvider

pytestmark = pytest.mark.repo_meta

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


def _is_forbidden_adapter_core_import(target: str, adapter_name: str) -> bool:
    """Return whether ``target`` violates the isolated adapter core import boundary."""
    if target == "vertebra.extensions.sqlspec.driver" or target.startswith("vertebra.extensions.sqlspec.driver."):
        return True
    if target.startswith("vertebra.extensions.sqlspec.adapters."):
        target_adapter = target.removeprefix("vertebra.extensions.sqlspec.adapters.").split(".")[0]
        if target_adapter != adapter_name:
            return True
    return adapter_name == "spanner" and (
        target.startswith(("google.", "sqlspec.adapters.")) or target == "google" or "bigquery" in target
    )


@pytest.mark.parametrize(
    "adapter_name",
    [
        "postgres",
        "oracle",
        "sqlite",
        "mysql",
        "mssql",
        "duckdb",
        "spanner",
        "bigquery",
        "db2",
        "sybase",
        "databricks",
        "datafusion",
    ],
)
def test_isolated_adapter_core_has_no_driver_or_sibling_imports(adapter_name: str) -> None:
    """Adapter core modules import neither vertebra.extensions.sqlspec.driver nor sibling adapters."""
    core_path = _SQLSPEC_ADAPTERS_ROOT / adapter_name / "core.py"
    package_parts = core_path.relative_to(_SRC_PY_ROOT).with_suffix("").parts[:-1]
    tree = ast.parse(core_path.read_text(encoding="utf-8"), filename=str(core_path))

    forbidden_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            if node.level > 0:
                up = node.level - 1
                anchor = package_parts if up == 0 else (package_parts[:-up] if up <= len(package_parts) else ())
                base = ".".join((*anchor, node.module)) if node.module else ".".join(anchor)
            else:
                base = node.module or ""
            targets = [base] if base else []
            targets.extend(f"{base}.{alias.name}" if base else alias.name for alias in node.names if alias.name != "*")
            forbidden_modules.extend(
                target for target in targets if _is_forbidden_adapter_core_import(target, adapter_name)
            )
            if node.level > 1 and not base.startswith("vertebra."):
                forbidden_modules.append(f"{'.' * node.level}{node.module or ''}")
        elif isinstance(node, ast.Import):
            forbidden_modules.extend(
                alias.name for alias in node.names if _is_forbidden_adapter_core_import(alias.name, adapter_name)
            )

    assert forbidden_modules == []


@pytest.mark.parametrize(
    "adapter_name",
    [
        "postgres",
        "oracle",
        "sqlite",
        "mysql",
        "mssql",
        "duckdb",
        "bigquery",
        "spanner",
        "db2",
        "sybase",
        "databricks",
        "datafusion",
    ],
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


_DYNAMIC_LOADERS = frozenset({"ensure_module", "import_optional", "import_string", "import_module", "__import__"})


def _is_forbidden_native_sqlspec_target(target: str) -> bool:
    """Return True when ``target`` references Litestar or a private ``sqlspec`` module."""
    if target == "litestar" or target.startswith("litestar."):
        return True
    if target == "sqlspec.extensions.litestar" or target.startswith("sqlspec.extensions.litestar."):
        return True
    if target == "sqlspec" or target.startswith("sqlspec."):
        return any(part.startswith("_") for part in target.split("."))
    return False


@pytest.mark.parametrize(
    ("module_name", "module_path"),
    [
        ("native.py", _SQLSPEC_PACKAGE_ROOT / "native.py"),
        ("cli/sqlspec.py", _SRC_PY_ROOT / "vertebra" / "cli" / "sqlspec.py"),
    ],
    ids=["native.py", "cli/sqlspec.py"],
)
def test_native_sqlspec_plugin_and_cli_have_zero_litestar_imports(
    module_name: str,
    module_path: Path,
) -> None:
    """Verify native SQLSpec plugin and CLI avoid Litestar and private ``sqlspec`` imports."""
    source = module_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(module_path))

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
            if callee not in _DYNAMIC_LOADERS:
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


_NATIVE_SQLSPEC_ROOT_MODULES = ("vertebra.extensions.sqlspec.native", "vertebra.cli.sqlspec")


def _is_litestar_module(target: str) -> bool:
    """Return True when ``target`` names a Litestar module or the upstream SQLSpec Litestar extension."""
    return target in {"litestar", "sqlspec.extensions.litestar"} or target.startswith(
        ("litestar.", "sqlspec.extensions.litestar.")
    )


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
def _is_installed_module(module: str) -> bool:
    """Return True when an installed third-party ``module`` exists as a source file or package, importing nothing."""
    top, *rest = module.split(".")
    try:
        spec = importlib.util.find_spec(top)
    except (ImportError, ValueError):
        return False
    if spec is None:
        return False
    if not rest:
        return True
    for location in spec.submodule_search_locations or ():
        base = Path(location).joinpath(*rest)
        if (base / "__init__.py").is_file() or base.with_suffix(".py").is_file():
            return True
    return False


@functools.cache
def _parse_source(path: Path) -> ast.Module:
    """Parse a source file once per test session."""
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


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
    """Return the simple statements that run at import time.

    Compound statements (``if``, ``try``, ``with``, ``for``, ``while``, ``match``) contribute the simple
    statements of their bodies. Function and class bodies and ``if TYPE_CHECKING:`` bodies are skipped.
    """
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
        elif isinstance(node, (ast.With, ast.AsyncWith)):
            statements.extend(_module_level_statements(node.body))
        elif isinstance(node, (ast.For, ast.AsyncFor, ast.While)):
            statements.extend(_module_level_statements(node.body))
            statements.extend(_module_level_statements(node.orelse))
        elif isinstance(node, ast.Match):
            for case in node.cases:
                statements.extend(_module_level_statements(case.body))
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


def _callee_name(call: ast.Call) -> str | None:
    """Return the called name for ``name(...)`` or ``obj.name(...)``."""
    if isinstance(call.func, ast.Name):
        return call.func.id
    if isinstance(call.func, ast.Attribute):
        return call.func.attr
    return None


@functools.cache
def _lazy_export_map(path: Path) -> dict[str, str]:
    """Return the name-to-module map a module passes to ``lazy_exports(...)``.

    The map is the dict argument of the module-level ``lazy_exports`` call, given inline or as a
    module-level name such as ``_EXPORT_MAP``. Module paths may be string literals or module-level
    string constants. Other dicts in the module are ignored.
    """
    statements = _module_level_statements(_parse_source(path).body)
    assigned: dict[str, ast.expr] = {}
    for stmt in statements:
        if isinstance(stmt, ast.Assign):
            assigned.update((target.id, stmt.value) for target in stmt.targets if isinstance(target, ast.Name))
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None:
            assigned[stmt.target.id] = stmt.value

    def _resolve(node: ast.expr) -> ast.expr:
        return assigned.get(node.id, node) if isinstance(node, ast.Name) else node

    exports: dict[str, str] = {}
    for stmt in statements:
        for call in _eager_calls(stmt):
            if _callee_name(call) != "lazy_exports":
                continue
            for arg in call.args[1:3]:
                mapping = _resolve(arg)
                if not isinstance(mapping, ast.Dict):
                    continue
                for key, value in zip(mapping.keys, mapping.values, strict=True):
                    if not (isinstance(key, ast.Constant) and isinstance(key.value, str)):
                        continue
                    first = _resolve(value.elts[0] if isinstance(value, ast.Tuple) and value.elts else value)
                    if isinstance(first, ast.Constant) and isinstance(first.value, str):
                        exports[key.value] = first.value
    return exports


def _resolve_from_base(node: ast.ImportFrom, module: str, *, is_package: bool) -> str:
    """Return the absolute module named by a possibly relative ``from ... import`` statement."""
    if node.level == 0:
        return node.module or ""
    package_parts = module.split(".") if is_package else module.split(".")[:-1]
    base_parts = package_parts[: len(package_parts) - (node.level - 1)]
    if node.module:
        base_parts = [*base_parts, node.module]
    return ".".join(base_parts)


def _from_import_module(base: str, name: str) -> str | None:
    """Return the module ``from base import name`` loads besides ``base``, or ``None`` for a plain attribute.

    ``base.name`` counts only when it exists as a module file. Otherwise a ``vertebra`` package built with
    ``lazy_exports`` may load a submodule for ``name`` through ``__getattr__``.
    """
    candidate = f"{base}.{name}"
    if _vertebra_module_path(candidate) is not None:
        return candidate
    base_path = _vertebra_module_path(base)
    if base_path is not None:
        return _lazy_export_map(base_path).get(name)
    if base == "vertebra" or base.startswith("vertebra."):
        return None
    return candidate if _is_installed_module(candidate) else None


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
                loaded = None if alias.name == "*" else _from_import_module(base, alias.name)
                if loaded is not None:
                    targets.append(loaded)
            continue
        for call in _eager_calls(stmt):
            if _callee_name(call) not in _DYNAMIC_LOADERS:
                continue
            targets.extend(
                arg.value
                for arg in (*call.args, *(kw.value for kw in call.keywords))
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str)
            )
    return targets


@pytest.mark.parametrize(
    ("source", "flagged"),
    [
        ("import contextlib\nwith contextlib.suppress(ImportError):\n    import litestar\n", True),
        ('__import__("litestar")\n', True),
        ('import importlib\n_APP = importlib.import_module("litestar.app")\n', True),
        ('from vertebra.utils.module_loader import import_string\n_X = import_string("litestar.Litestar")\n', True),
        ("for _ in range(1):\n    import litestar\nelse:\n    pass\n", True),
        ("while False:\n    pass\nelse:\n    import litestar\n", True),
        ("match 1:\n    case _:\n        import litestar\n", True),
        ("from sqlspec.extensions import litestar\n", True),
        ("def load():\n    import litestar\n", False),
        ("from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    import litestar\n", False),
        ('_LOAD = lambda: __import__("litestar")\n', False),
        ("from sqlspec.config import litestar_settings\n", False),
    ],
)
def test_import_closure_walker_finds_module_level_litestar_loads(source: str, flagged: bool) -> None:
    """Verify the closure walker sees Litestar loads that run at import time and ignores deferred ones."""
    targets = _module_level_targets(ast.parse(source), "vertebra.probe", is_package=False)
    assert any(_is_litestar_module(target) for target in targets) is flagged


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
            if _is_litestar_module(target):
                violations.append((target, module))
            pending.extend(
                name
                for name in _with_parent_packages(target)
                if name not in visited and _vertebra_module_path(name) is not None
            )

    assert sorted(set(violations)) == []


@pytest.mark.parametrize(
    ("adapter_name", "config_symbol"),
    [
        ("db2", "DB2SyncConfig"),
        ("sybase", "SybaseSyncConfig"),
        ("databricks", "DatabricksSyncConfig"),
        ("datafusion", "DataFusionSyncConfig"),
    ],
)
def test_new_sqlspec_adapter_configs_import_without_server_or_litestar(
    adapter_name: str,
    config_symbol: str,
) -> None:
    """Verify new SQLSpec adapter configs import cleanly when framework, server, and Litestar are blocked."""
    script = (
        "import importlib, sys; "
        "sys.modules['vertebra.framework'] = None; "
        "sys.modules['vertebra.server'] = None; "
        "sys.modules['litestar'] = None; "
        f"mod = importlib.import_module('vertebra.extensions.sqlspec.adapters.{adapter_name}'); "
        f"cls = getattr(mod, '{config_symbol}'); "
        "assert cls is not None; "
        "assert 'vertebra.framework' not in {k for k, v in sys.modules.items() if v is not None}; "
        "assert 'vertebra.server' not in {k for k, v in sys.modules.items() if v is not None}; "
        "assert 'litestar' not in {k for k, v in sys.modules.items() if v is not None}"
    )
    proc = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert proc.returncode == 0, f"{adapter_name} import failed:\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
