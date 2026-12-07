"""Import-boundary, engine-purity, and repository source-scanner tests for `vertebra.db`.

Section 1 contains kept import-boundary and permanent architecture gates:
- capability export lazy-root and upward-import boundary gate
- `vertebra.db` AST upward-import boundary gate
- generic `vertebra.db` engine-purity gate and negative/positive verifier cases
- standalone `vertebra.db.dbapi` forbidden-import gate
- engine-agnostic `vertebra.db.arrow` import gate
- PostgreSQL async driver zero-`to_thread` gate
- Cargo manifest wheel-isolation gate (`vertebra-py` and `vertebra-db`)
- Oracle Rust crate zero-`dbapi` reference gate
- DuckDB adapter module zero-`to_thread` and zero-legacy-import gate

Section 2 contains PA-26 candidate style and tombstone scanners:
- `test_zero_type_ignore_override_annotations_in_db_drivers`
- `test_vertebra_drivers_directory_removed`
"""

from __future__ import annotations

import ast
import importlib
import inspect
import re
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest

import vertebra
import vertebra.db as vertebra_db
import vertebra.db.adapters.duckdb._async as duckdb_async_mod
import vertebra.db.adapters.duckdb._base as duckdb_base_mod
import vertebra.db.adapters.duckdb._sync as duckdb_sync_mod
import vertebra.db.adapters.duckdb.config as duckdb_config_mod
import vertebra.db.adapters.duckdb.core as duckdb_core_mod
import vertebra.db.adapters.duckdb.driver as duckdb_driver_mod
import vertebra.db.adapters.duckdb.pipeline as duckdb_pipeline_mod
import vertebra.db.driver as vertebra_db_driver
from vertebra.db import arrow as arrow_module
from vertebra.db.adapters.postgres import _async as async_pg_mod

_CAPABILITY_EXPORT_NAMES: tuple[str, ...] = (
    "AsyncChangeSource",
    "AsyncNotificationSource",
    "AsyncPipeline",
    "AsyncPipelineCapable",
    "AsyncQueueStore",
    "EmbeddingPushdown",
    "NotificationEvent",
    "QueueEntry",
    "SyncChangeSource",
    "SyncNotificationSource",
    "SyncPipeline",
    "SyncPipelineCapable",
    "SyncQueueStore",
)
_TEMPORARY_UPWARD_IMPORT_ALLOWLIST: frozenset[str] = frozenset()
_DBAPI_DIR = Path(__file__).resolve().parents[3] / "vertebra" / "db" / "dbapi"


@pytest.mark.parametrize("symbol_name", _CAPABILITY_EXPORT_NAMES)
def test_capability_exports_on_driver_and_lazy_db_root_with_zero_upward_imports(symbol_name: str) -> None:
    """Verify capability symbols export on db.driver and lazy db root without upward imports."""
    cap_mod = importlib.import_module("vertebra.db.driver.capabilities")
    assert symbol_name in cap_mod.__all__
    assert symbol_name in vertebra_db_driver.__all__
    assert symbol_name in vertebra_db.__all__
    assert getattr(vertebra_db_driver, symbol_name) is getattr(cap_mod, symbol_name)
    assert getattr(vertebra_db, symbol_name) is getattr(cap_mod, symbol_name)

    repo_root = Path(__file__).resolve().parents[5]
    cap_path = repo_root / "src/py/vertebra/db/driver/capabilities.py"
    tree = ast.parse(cap_path.read_text(encoding="utf-8"), filename=str(cap_path))
    imported_targets: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_targets.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported_targets.append(node.module)
    forbidden_prefixes = ("vertebra.embeddings", "vertebra.framework", "vertebra.agent", "vertebra.server")
    assert not any(
        mod == prefix or mod.startswith(f"{prefix}.") for mod in imported_targets for prefix in forbidden_prefixes
    )

    saved = {
        name: sys.modules.pop(name)
        for name in list(sys.modules)
        if name == "vertebra.db"
        or name.startswith("vertebra.db.")
        or name == "vertebra.embeddings"
        or name.startswith("vertebra.embeddings.")
    }
    try:
        fresh_db = importlib.import_module("vertebra.db")
        assert "vertebra.db.driver.capabilities" not in sys.modules
        resolved = getattr(fresh_db, symbol_name)
        assert resolved is not None
        assert "vertebra.db.driver.capabilities" in sys.modules
        assert not any(name == "vertebra.embeddings" or name.startswith("vertebra.embeddings.") for name in sys.modules)
    finally:
        for name in list(sys.modules):
            if (
                name == "vertebra.db"
                or name.startswith("vertebra.db.")
                or name == "vertebra.embeddings"
                or name.startswith("vertebra.embeddings.")
            ):
                sys.modules.pop(name, None)
        sys.modules.update(saved)
        if "vertebra.db" in saved:
            vertebra.__dict__["db"] = saved["vertebra.db"]


def _collect_ast_upward_import_violations(
    tree: ast.AST,
    pkg_parts: list[str],
    forbidden_prefixes: tuple[str, ...],
) -> list[str]:
    """Collect static and dynamic upward module targets inside `tree` matching `forbidden_prefixes`."""
    dynamic_import_callees = frozenset({"import_optional", "ensure_module", "import_string", "import_module"})
    violations: list[str] = []
    for node in ast.walk(tree):
        targets: list[str] = []
        if isinstance(node, ast.Import):
            targets.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                targets.append(node.module)
            elif node.level > 0:
                anchor = pkg_parts[: len(pkg_parts) - (node.level - 1)]
                base_mod = ".".join([*anchor, node.module] if node.module else anchor)
                targets.append(base_mod)
                for alias in node.names:
                    if alias.name != "*":
                        targets.append(f"{base_mod}.{alias.name}" if base_mod else alias.name)
        elif isinstance(node, ast.Call):
            callee = (
                node.func.id
                if isinstance(node.func, ast.Name)
                else (node.func.attr if isinstance(node.func, ast.Attribute) else "")
            )
            if callee in dynamic_import_callees:
                arg_expr: ast.expr | None = node.args[0] if node.args else None
                if arg_expr is None:
                    for kw in node.keywords:
                        if kw.arg in {"module_name", "name"}:
                            arg_expr = kw.value
                            break
                if isinstance(arg_expr, ast.Constant) and isinstance(arg_expr.value, str):
                    raw_target = arg_expr.value
                    if raw_target.startswith("vertebra."):
                        targets.append(raw_target)
                    elif raw_target.startswith("."):
                        dots = len(raw_target) - len(raw_target.lstrip("."))
                        rest = raw_target.lstrip(".")
                        anchor = pkg_parts[: max(0, len(pkg_parts) - (dots - 1))]
                        resolved = ".".join([*anchor, rest] if rest else anchor)
                        targets.append(resolved)
        for target in targets:
            if any(target == prefix or target.startswith(f"{prefix}.") for prefix in forbidden_prefixes):
                violations.append(target)
    return sorted(set(violations))


def test_vertebra_db_ast_upward_import_boundary_gate() -> None:
    """Enforce zero upward imports from vertebra.db into agent, framework, extensions, server, or embeddings."""
    db_root = Path(vertebra_db.__file__).resolve().parent
    src_root = db_root.parent.parent
    forbidden_prefixes = (
        "vertebra.agent",
        "vertebra.framework",
        "vertebra.extensions",
        "vertebra.server",
        "vertebra.embeddings",
    )
    assert _collect_ast_upward_import_violations(
        ast.parse('import_optional("vertebra.extensions.foo")'),
        ["vertebra", "db"],
        forbidden_prefixes,
    ) == ["vertebra.extensions.foo"]
    assert _collect_ast_upward_import_violations(
        ast.parse('ensure_module(module_name="vertebra.server.app")'),
        ["vertebra", "db"],
        forbidden_prefixes,
    ) == ["vertebra.server.app"]

    upward_imports_by_module: dict[str, list[str]] = {}

    for py_file in sorted(db_root.rglob("*.py")):
        rel_parts = list(py_file.relative_to(src_root).with_suffix("").parts)
        if rel_parts[-1] == "__init__":
            pkg_parts = rel_parts[:-1]
            module_name = ".".join(pkg_parts)
        else:
            pkg_parts = rel_parts[:-1]
            module_name = ".".join(rel_parts)

        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        violations = _collect_ast_upward_import_violations(tree, pkg_parts, forbidden_prefixes)
        if violations:
            upward_imports_by_module[module_name] = violations

    assert len(_TEMPORARY_UPWARD_IMPORT_ALLOWLIST) == 0
    unexpected = {
        mod: imports
        for mod, imports in upward_imports_by_module.items()
        if mod not in _TEMPORARY_UPWARD_IMPORT_ALLOWLIST
    }
    assert unexpected == {}

    stale_allowlist = _TEMPORARY_UPWARD_IMPORT_ALLOWLIST - set(upward_imports_by_module)
    assert stale_allowlist == set()


def _engine_purity_violations(source: str, *, registry: bool = False) -> list[str]:
    """Find adapter-bound execution and engine SQL outside declared generic seams."""
    tree = ast.parse(source)
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    registered: set[str] = set()
    allowed_nodes: set[ast.AST] = set()
    annotations: set[ast.AST] = set()
    checking: set[ast.AST] = set()
    docstrings: set[ast.AST] = set()
    for node in ast.walk(tree):
        if (
            isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
            and node.body
            and isinstance(node.body[0], ast.Expr)
            and isinstance(node.body[0].value, ast.Constant)
        ):
            docstrings.add(node.body[0].value)
        if isinstance(node, ast.If) and isinstance(node.test, ast.Name) and node.test.id == "TYPE_CHECKING":
            checking.update(child for statement in node.body for child in ast.walk(statement))
        annotation = None
        if isinstance(node, (ast.AnnAssign, ast.arg)):
            annotation = node.annotation
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            annotation = node.returns
        elif isinstance(node, ast.TypeAlias):
            annotation = node.value
        if annotation is not None:
            annotations.update(ast.walk(annotation))
        if node in tree.body and isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(
                isinstance(target, ast.Name) and target.id == "REGISTERED_CONFIG_TYPES" for target in targets
            ) and isinstance(node.value, ast.Tuple):
                for item in node.value.elts:
                    if isinstance(item, ast.Name):
                        registered.add(item.id)
                        allowed_nodes.add(item)
    violations: list[str] = []
    bindings: set[str] = set()
    sql_functions = re.compile(
        r"\b(?:pg_notify|pg_logical_emit_message|set_config)\s*\("
        r"|\b(?:DBMS_AQ|DBMS_SESSION|DBMS_VECTOR)\s*\."
        r"|\bML\s*\.\s*(?:GENERATE_EMBEDDING|PREDICT)\s*\(",
        re.IGNORECASE,
    )
    for node in ast.walk(tree):
        module = node.module if isinstance(node, ast.ImportFrom) else None
        if isinstance(node, ast.ImportFrom) and node.level and module and module.split(".")[0] == "adapters":
            module = f"vertebra.db.{module}"
        if isinstance(node, ast.ImportFrom) and module and module.startswith("vertebra.db.adapters"):
            for imported in node.names:
                name = imported.asname or imported.name
                bindings.add(name)
                config_registration = (
                    registry
                    and re.fullmatch(r"vertebra\.db\.adapters\.[^.]+\.config", module)
                    and parents.get(node) is tree
                    and name in registered
                )
                driver_annotation = (
                    registry and re.fullmatch(r"vertebra\.db\.adapters\.[^.]+\.driver", module) and node in checking
                )
                if not (config_registration or driver_annotation):
                    violations.append(f"line {node.lineno}: forbidden adapter import {node.module}.{imported.name}")
        elif isinstance(node, ast.Import):
            for imported in node.names:
                if imported.name.startswith("vertebra.db.adapters"):
                    violations.append(f"line {node.lineno}: forbidden adapter import {imported.name}")
        elif (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and node not in docstrings
            and node not in annotations
        ):
            if sql_functions.search(node.value):
                violations.append(f"line {node.lineno}: engine SQL construction")
        elif isinstance(node, ast.Call):
            function = node.func.id if isinstance(node.func, ast.Name) else getattr(node.func, "attr", "")
            if function in {"import_module", "__import__", "ensure_module", "import_optional"}:
                arguments = [*node.args, *(keyword.value for keyword in node.keywords)]
                if any(
                    isinstance(argument, ast.Constant)
                    and isinstance(argument.value, str)
                    and argument.value.startswith("vertebra.db.adapters")
                    for argument in arguments
                ):
                    violations.append(f"line {node.lineno}: runtime adapter loading")
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load) and node.id in bindings:
            parent = parents.get(node)
            construction = isinstance(parent, ast.Call) and parent.func is node
            if construction or (node not in annotations and node not in allowed_nodes):
                violations.append(f"line {node.lineno}: executable adapter binding {node.id}")
    return violations


def test_generic_db_engine_purity() -> None:
    """Generic database modules retain declarative registration and protocol-only execution."""
    root = Path(vertebra_db.__file__).parent
    failures = {
        str(path.relative_to(root)): issues
        for path in [*root.glob("*.py"), *(root / "driver").glob("*.py")]
        if (issues := _engine_purity_violations(path.read_text(), registry=path.name == "registry.py"))
    }
    assert failures == {}


@pytest.mark.parametrize(
    "source,registry",
    [
        ("from vertebra.db.adapters.postgres.driver import SyncPostgreSQLDriver", True),
        ("from vertebra.db.adapters.postgres.config import PostgreSQLConfig", False),
        ("from vertebra.db.adapters.postgres.config import PostgreSQLConfig\nREGISTERED_CONFIG_TYPES = ()", True),
        (
            "from vertebra.db.adapters.postgres.config import PostgreSQLConfig as Pg\nREGISTERED_CONFIG_TYPES = (Pg,)\nif isinstance(config, Pg):\n    pass",
            True,
        ),
        (
            "from vertebra.db.adapters.postgres.config import PostgreSQLConfig as Pg\nREGISTERED_CONFIG_TYPES = (Pg,)\nif type(config) is Pg:\n    pass",
            True,
        ),
        (
            "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from vertebra.db.adapters.postgres.driver import SyncPostgreSQLDriver as Pg\ndef make():\n    return Pg()",
            True,
        ),
        ('def build():\n    return "SELECT set_config($1, $2, $3)"', False),
        ('def load():\n    return ensure_module("vertebra.db.adapters.postgres.driver")', False),
    ],
)
def test_engine_purity_rejects_adapter_execution(source: str, registry: bool) -> None:
    """Representative import, alias, dispatch, construction, and SQL leaks are rejected."""
    assert _engine_purity_violations(source, registry=registry)


def test_engine_purity_accepts_annotations_metadata_and_polymorphic_loading() -> None:
    """Annotations, broker metadata, docstrings, and polymorphic config loaders remain valid."""
    assert not _engine_purity_violations(
        '''
"""Engine SQL documentation mentions set_config(value)."""
from typing import TYPE_CHECKING
from vertebra.db.adapters.postgres.config import PostgreSQLConfig as Pg
if TYPE_CHECKING:
    from vertebra.db.adapters.postgres.driver import SyncPostgreSQLDriver as Driver
type Config = Pg
type Native = Driver
REGISTERED_CONFIG_TYPES = (Pg,)
SCHEME_REGISTRY = {scheme: config for config in REGISTERED_CONFIG_TYPES for scheme in config.url_schemes}
POSTGRES_DIALECT_TAG = 1
def create(config: Pg) -> Driver:
    return config.build_sync_driver()
def load(self):
    return ensure_module(self.driver_module)
''',
        registry=True,
    )


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT pg_notify($1, $2)",
        "SELECT pg_logical_emit_message($1, $2, $3)",
        "SELECT set_config($1, $2, $3)",
        "BEGIN DBMS_AQ.ENQUEUE(...); END;",
        "BEGIN DBMS_SESSION.SET_CONTEXT(...); END;",
        "SELECT DBMS_VECTOR.UTL_TO_EMBEDDING(:value) FROM DUAL",
        "SELECT ML.GENERATE_EMBEDDING(MODEL endpoint)",
        "SELECT ML.PREDICT(MODEL endpoint)",
    ],
)
def test_engine_purity_rejects_engine_sql_construction(sql: str) -> None:
    """Every banned engine SQL family is rejected from executable string construction."""
    assert _engine_purity_violations(f"def build():\n    return {sql!r}")


def test_engine_purity_rejects_relative_adapter_import() -> None:
    """Relative imports cannot bypass the same generic-database boundary."""
    assert _engine_purity_violations("from .adapters.postgres.config import PostgreSQLConfig")


@pytest.mark.parametrize("filename", ["__init__.py", "_sync.py", "_async.py"])
def test_dbapi_source_has_no_forbidden_imports(filename: str) -> None:
    """Verify vertebra.db.dbapi AST contains zero sqlalchemy, extensions, or adapters imports."""
    src = (_DBAPI_DIR / filename).read_text(encoding="utf-8")
    tree = ast.parse(src)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                name = alias.name
                assert not name.startswith("sqlalchemy")
                assert not name.startswith("vertebra.extensions")
                assert not name.startswith("vertebra.db.adapters")
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            mod = node.module
            assert not mod.startswith("sqlalchemy")
            assert not mod.startswith("vertebra.extensions")
            assert not mod.startswith("vertebra.db.adapters")


def test_arrow_count_keeps_arrow_module_engine_agnostic() -> None:
    """Verify vertebra.db.arrow imports zero database adapter or PostgreSQL modules."""
    assert arrow_module.__file__ is not None
    source = Path(arrow_module.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    imported = [
        node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module is not None
    ] + [alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names]
    assert not any("postgres" in mod or "adapters" in mod for mod in imported)


def test_async_driver_has_zero_thread_offload() -> None:
    """``_async.py`` must execute natively with zero ``asyncio.to_thread`` wrappers."""
    source = inspect.getsource(async_pg_mod)
    assert "to_thread" not in source


def test_cargo_manifests_exclude_unconditional_gcp_and_tonic_dependencies() -> None:
    """Verify vertebra-py and default vertebra-db Cargo manifests do not enable google-cloud-* or tonic."""
    repo_root = Path(__file__).resolve().parents[5]
    py_manifest = tomllib.loads((repo_root / "src/rs/vertebra-py/Cargo.toml").read_text(encoding="utf-8"))
    db_manifest = tomllib.loads((repo_root / "src/rs/vertebra-db/Cargo.toml").read_text(encoding="utf-8"))

    py_deps = py_manifest.get("dependencies", {})
    assert not any(name.startswith("google-cloud-") or name == "tonic" for name in py_deps)

    db_features = db_manifest.get("features", {})
    assert db_features.get("default", []) == []
    assert "gcp" in db_features

    db_deps = db_manifest.get("dependencies", {})
    assert "google-cloud-bigquery" not in db_deps
    assert "google-cloud-spanner" not in db_deps
    assert "tonic" not in db_deps
    for name, spec in db_deps.items():
        if name.startswith("google-cloud-"):
            assert isinstance(spec, dict) and spec.get("optional") is True


def test_cursor_out_bind_no_dbapi_import_in_crate() -> None:
    """Verify the Oracle Rust crate holds no reference to vertebra.db.dbapi or dbapi."""
    crate_src = Path(__file__).resolve().parents[4] / "rs" / "vertebra-oracle" / "src"
    assert crate_src.is_dir()
    matches: list[str] = []
    for rs_file in sorted(crate_src.rglob("*.rs")):
        text = rs_file.read_text(encoding="utf-8")
        if "dbapi" in text or "vertebra.db.dbapi" in text:
            matches.append(str(rs_file))
    assert matches == []


@pytest.mark.parametrize(
    "module_obj",
    [
        duckdb_config_mod,
        duckdb_core_mod,
        duckdb_driver_mod,
        duckdb_pipeline_mod,
        duckdb_base_mod,
        duckdb_sync_mod,
        duckdb_async_mod,
    ],
    ids=["config", "core", "driver", "pipeline", "base", "sync", "async"],
)
def test_duckdb_adapter_modules_have_no_thread_offload_or_legacy_imports(
    module_obj: Any,
) -> None:
    """DuckDB adapter modules contain zero `asyncio.to_thread`, `sqlite3`, or PyPI `duckdb` imports."""
    source = Path(module_obj.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    imported_names = [alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names]
    imported_from = [
        node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module is not None
    ]
    attr_calls = [node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)]
    assert "sqlite3" not in imported_names
    assert "duckdb" not in imported_names
    assert "sqlite3" not in imported_from
    assert "duckdb" not in imported_from
    assert "to_thread" not in attr_calls


def test_zero_type_ignore_override_annotations_in_db_drivers() -> None:
    """PA-26 style scanner: verify zero `# type: ignore[override]` annotations remain in vertebra/db/driver and adapters."""
    repo_root = Path(__file__).resolve().parents[5]
    db_root = repo_root / "src/py/vertebra/db"
    forbidden = f"{chr(35)} type: ignore[override]"
    targets = [*sorted((db_root / "driver").glob("*.py")), *sorted((db_root / "adapters").glob("*/driver.py"))]
    assert targets
    offenders = [str(path.relative_to(repo_root)) for path in targets if forbidden in path.read_text(encoding="utf-8")]
    assert offenders == []


def test_vertebra_drivers_directory_removed() -> None:
    """PA-26 tombstone scanner: verify empty legacy src/py/vertebra/drivers directory has been deleted."""
    drivers_dir = Path(__file__).resolve().parents[3] / "vertebra" / "drivers"
    assert not drivers_dir.exists()
