"""Permanent import-boundary gates that no lint rule replaces.

Covers:
- framework extension subprocess isolation from siblings and alchemy
- framework extension cross-extension AST import ban
- database adapters upward import ban against ``vertebra.agent``
- Google embedder import boundary against ``vertebra.storage``
- Valkey queue backend isolation from ``vertebra.framework.queues.backends.redis``
- directory-private underscore module and package isolation
- top-level package layer ordering and neutral ``server`` boundary
- core-wheel extension static AST and runtime subprocess isolation boundaries
"""

import ast
import subprocess
import sys
from collections.abc import Collection, Iterator
from pathlib import Path

import pytest

pytestmark = pytest.mark.repo_meta

_REPO_ROOT = Path(__file__).resolve().parents[4]
_SRC_PY_ROOT = _REPO_ROOT / "src/py"
_VERTEBRA_ROOT = _SRC_PY_ROOT / "vertebra"
_EXTENSION_HOSTS: tuple[str, ...] = ("litestar", "starlette", "fastapi", "flask", "django")
_RESERVED_INTERNAL_MODULES: frozenset[str] = frozenset({"_sync", "_async", "_common", "_typing"})
_EXTENSION_STUBS: frozenset[str] = frozenset(
    {
        "_vertebra",
        "_storage",
        "_bundler",
        "_bigquery",
        "_databricks",
        "_db2",
        "_duckdb",
        "_mongodb",
        "_mssql",
        "_mysql",
        "_oracle",
        "_postgres",
        "_redis",
        "_spanner",
        "_sqlite",
        "_sybase",
        "_valkey",
        "_vertebra_shmcache",
    }
)
_PACKAGE_LAYER_RANK: dict[str, int] = {
    **dict.fromkeys(_EXTENSION_STUBS, 0),
    "typing": 0,
    "_typing": 0,
    "utils": 1,
    "storage": 2,
    "telemetry": 2,
    "wasm": 2,
    "db": 3,
    "cache": 4,
    "embeddings": 4,
    "framework": 5,
    "server": 5,
    "agent": 6,
    "build": 6,
    "testing": 6,
    "extensions": 7,
    "cli": 8,
    "supervisor": 8,
}
_NEUTRAL_SERVER_PREFIXES: tuple[str, ...] = (
    "vertebra.server.protocols",
    "vertebra.server.routing",
    "vertebra.server.offload",
    "vertebra.server.discovery",
    "vertebra.server.channels",
    "vertebra.server.loops",
    "vertebra.server.gil_audit",
)
_UPWARD_IMPORT_ALLOWLIST: frozenset[tuple[str, str]] = frozenset()
_SERVER_ONLY_EXTENSION_SUBPACKAGES: frozenset[str] = frozenset(
    {"apex", "django", "fastapi", "flask", "grpc", "litestar", "starlette", "web"}
)
_SERVER_ONLY_EXTENSION_MODULES: frozenset[str] = frozenset(
    {
        "alchemy/native.py",
        "alchemy/providers.py",
        "alchemy/exceptions.py",
        "sqlspec/native.py",
        "sqlspec/store.py",
        "sqlalchemy/store.py",
        "broker/plugin.py",
    }
)
_CORE_FORBIDDEN_TARGET_PREFIXES: tuple[str, ...] = (
    "vertebra.framework",
    "vertebra.server",
    "vertebra.cli",
    "vertebra.supervisor",
    "vertebra.agent",
    "vertebra.build",
    "vertebra.testing",
)
_SERVER_ONLY_EXTENSION_PREFIXES: tuple[str, ...] = tuple(
    sorted(
        {
            *(f"vertebra.extensions.{subpkg}" for subpkg in _SERVER_ONLY_EXTENSION_SUBPACKAGES),
            *(
                f"vertebra.extensions.{module_path.removesuffix('.py').replace('/', '.')}"
                for module_path in _SERVER_ONLY_EXTENSION_MODULES
            ),
        }
    )
)
_CORE_DIALECT_ISOLATION_CASES: tuple[tuple[str, str, str], ...] = (
    ("sqlalchemy-duckdb-dialect", "duckdb+vtb:///:memory:", "SyncDuckDBDialect"),
    ("sqlalchemy-bigquery-dialect", "bigquery+vtb://proj/ds", "SyncBigQueryDialect"),
    ("sqlalchemy-spanner-dialect", "spanner+vtb://proj/inst/db", "SyncSpannerDialect"),
    ("sqlalchemy-spangres-dialect", "spangres+vtb://proj/inst/db", "SyncSpangresDialect"),
    ("sqlalchemy-db2-dialect", "db2+vtb://host/db", "SyncDB2Dialect"),
    ("sqlalchemy-sybase-dialect", "sybase+vtb://host/db", "SyncSybaseDialect"),
    (
        "sqlalchemy-databricks-dialect",
        "databricks+vtb://host?http_path=/sql/1.0/warehouses/w",
        "SyncDatabricksDialect",
    ),
)
_BLOCKED_THIRD_PARTY_DIALECT_MODULES: tuple[str, ...] = (
    "duckdb_engine",
    "sqlalchemy_bigquery",
    "google.cloud.sqlalchemy_spanner",
)
_CORE_ISOLATION_CASES: tuple[tuple[str, str], ...] = (
    (
        "sqlalchemy-postgresql-dialect",
        (
            "import sqlalchemy\n"
            "engine = sqlalchemy.create_engine('postgresql+vertebra://user:pass@localhost/db')\n"
            "assert type(engine.dialect).__name__ == 'SyncPostgreSQLDialect'\n"
            "dialect_cls = sqlalchemy.dialects.registry.load('postgresql.vertebra')\n"
            "assert dialect_cls.__name__ == 'SyncPostgreSQLDialect'\n"
        ),
    ),
    (
        "sqlspec-postgres",
        (
            "import importlib\n"
            "mod = importlib.import_module('vertebra.extensions.sqlspec.adapters.postgres')\n"
            "assert mod.PostgresSyncConfig is not None\n"
            "assert mod.PostgresAsyncConfig is not None\n"
        ),
    ),
    (
        "sqlspec-sqlite",
        (
            "import importlib\n"
            "mod = importlib.import_module('vertebra.extensions.sqlspec.adapters.sqlite')\n"
            "assert mod.SQLiteSyncConfig is not None\n"
        ),
    ),
    (
        "sqlspec-proxy",
        (
            "import importlib\n"
            "mod = importlib.import_module('vertebra.extensions.sqlspec.plugin')\n"
            "assert mod.ProxyAsyncConfig is not None\n"
        ),
    ),
    (
        "alchemy-core",
        (
            "import importlib\n"
            "mod = importlib.import_module('vertebra.extensions.alchemy')\n"
            "assert mod.SyncAlchemyConfig is not None\n"
            "assert mod.SyncSessionBroker is not None\n"
            "assert 'BrokerPlugin' not in mod.__dict__\n"
        ),
    ),
    (
        "broker-core",
        (
            "import importlib\n"
            "mod = importlib.import_module('vertebra.extensions.broker')\n"
            "assert mod.SyncBrokerTransport is not None\n"
            "assert mod.AsyncBrokerTransport is not None\n"
            "assert 'BrokerPlugin' not in mod.__dict__\n"
        ),
    ),
)


@pytest.mark.parametrize("extension_name", _EXTENSION_HOSTS)
def test_framework_extension_imports_isolated_from_siblings_and_alchemy(extension_name: str) -> None:
    """Each framework extension imports when sibling extensions, alchemy, and unrelated hosts are blocked."""
    siblings = [name for name in _EXTENSION_HOSTS if name != extension_name]
    blocked_modules = [f"vertebra.extensions.{name}" for name in siblings] + [
        "vertebra.extensions.alchemy",
        *siblings,
    ]
    code = (
        "import importlib, sys\n"
        f"blocked = {blocked_modules!r}\n"
        "for mod in blocked:\n"
        "    sys.modules[mod] = None\n"
        f"mod = importlib.import_module('vertebra.extensions.{extension_name}')\n"
        "assert mod is not None\n"
        f"unexpected = [m for m in blocked if sys.modules.get(m) is not None]\n"
        "assert not unexpected, f'Unexpectedly imported blocked modules: {unexpected}'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def test_framework_extensions_do_not_import_each_other() -> None:
    """No framework extension imports another framework extension or vertebra.extensions.alchemy."""
    violations: list[str] = []
    for ext in _EXTENSION_HOSTS:
        forbidden = {f"vertebra.extensions.{other}" for other in _EXTENSION_HOSTS if other != ext} | {
            "vertebra.extensions.alchemy"
        }
        ext_dir = _REPO_ROOT / "src/py/vertebra/extensions" / ext
        py_files = sorted(ext_dir.rglob("*.py"))
        assert py_files, f"Expected extension files under {ext_dir}"
        for py_file in py_files:
            violations.extend(_find_forbidden_imports(py_file, forbidden))
    assert violations == []


def test_db_adapters_do_not_import_agent() -> None:
    """Database adapter modules never import upward from vertebra.agent."""
    adapters_root = _REPO_ROOT / "src/py/vertebra/db/adapters"
    py_files = sorted(adapters_root.rglob("*.py"))
    assert py_files, f"Expected adapter files under {adapters_root}"
    violations: list[str] = []
    for py_path in py_files:
        violations.extend(_find_forbidden_imports(py_path, ("vertebra.agent",)))
    assert violations == []


def test_google_embedder_does_not_import_storage() -> None:
    """Verify vertebra.embeddings._google imports token caches from vertebra._vertebra without vertebra.storage."""
    source_path = _REPO_ROOT / "src/py/vertebra/embeddings/_google.py"
    assert _find_forbidden_imports(source_path, ("vertebra.storage",)) == []
    imported_targets = {target for _, _, targets in _iter_imported_targets(source_path) for target in targets}
    assert "vertebra._vertebra" in imported_targets


def test_valkey_queue_backend_does_not_import_redis() -> None:
    """Verify vertebra.framework.queues.backends.valkey avoids redis queue module and redis imports."""
    source_path = _REPO_ROOT / "src/py/vertebra/framework/queues/backends/valkey.py"
    assert _find_forbidden_imports(source_path, ("vertebra.framework.queues.backends.redis", "redis")) == []


def test_vertebra_runtime_does_not_import_anyio() -> None:
    """No module under src/py/vertebra imports anyio; concurrency runs natively on asyncio."""
    py_files = sorted(_VERTEBRA_ROOT.rglob("*.py"))
    assert py_files, f"Expected runtime modules under {_VERTEBRA_ROOT}"
    violations: list[str] = []
    for py_path in py_files:
        violations.extend(_find_forbidden_imports(py_path, ("anyio",)))
    assert violations == []


def test_underscore_modules_private_to_directory() -> None:
    """Single-underscore modules and packages remain private to their containing directory or package scope."""
    py_files = sorted(_VERTEBRA_ROOT.rglob("*.py"))
    assert py_files, f"Expected Python modules under {_VERTEBRA_ROOT}"
    violations: list[str] = []
    for py_file in py_files:
        rel = py_file.relative_to(_REPO_ROOT)
        for lineno, rendered, targets in _iter_imported_targets(py_file):
            seen_targets: set[Path] = set()
            for target in sorted(targets):
                for target_file in _resolve_underscore_module_targets(target):
                    if target_file in seen_targets:
                        continue
                    seen_targets.add(target_file)
                    if not _is_allowed_underscore_import(py_file, target_file):
                        target_rel = target_file.relative_to(_REPO_ROOT)
                        violations.append(f"{rel}:{lineno}: {rendered} ({target} -> {target_rel})")
    assert violations == []


def test_top_level_packages_do_not_import_upward() -> None:
    """Top-level packages under vertebra only import same-or-lower layers and respect neutral server boundaries."""
    root_entrypoints = {_VERTEBRA_ROOT / "__init__.py", _VERTEBRA_ROOT / "__main__.py"}
    py_files = [py_file for py_file in sorted(_VERTEBRA_ROOT.rglob("*.py")) if py_file not in root_entrypoints]
    assert py_files, f"Expected Python modules under {_VERTEBRA_ROOT}"
    violations: list[str] = []
    matched: set[tuple[str, str]] = set()
    for py_file in py_files:
        rel = py_file.relative_to(_REPO_ROOT)
        importer_mod = _module_name_for_path(py_file)
        importer_parts = importer_mod.split(".")
        importer_pkg = importer_parts[1]
        if importer_pkg not in _PACKAGE_LAYER_RANK:
            pytest.fail(f"Unmapped top-level package {importer_pkg!r} for {rel}")
        importer_rank = _PACKAGE_LAYER_RANK[importer_pkg]
        is_neutral_server = _is_neutral_server_target(importer_mod)
        for lineno, rendered, targets in _iter_imported_targets(py_file):
            for target in sorted(targets):
                if not target.startswith("vertebra."):
                    continue
                target_parts = target.split(".")
                if len(target_parts) < 2:
                    continue
                target_pkg = target_parts[1]
                if target_pkg not in _PACKAGE_LAYER_RANK or target_pkg == importer_pkg:
                    continue
                target_rank = _PACKAGE_LAYER_RANK[target_pkg]
                if (
                    target_rank > importer_rank
                    or (
                        importer_pkg == "framework" and target_pkg == "server" and not _is_neutral_server_target(target)
                    )
                    or (is_neutral_server and target_pkg == "framework")
                ):
                    pair = (importer_mod, target_pkg)
                    if pair in _UPWARD_IMPORT_ALLOWLIST:
                        matched.add(pair)
                        continue
                    violations.append(f"{rel}:{lineno}: {rendered} ({importer_mod} -> {target})")
    assert violations == []
    assert _UPWARD_IMPORT_ALLOWLIST - matched == set()


def test_postgres_driver_imports_clear_of_framework_server_and_cli_deps() -> None:
    """Importing ``vertebra.db.adapters.postgres.driver`` loads no server/framework/CLI packages or deps."""
    forbidden_prefixes = (
        "vertebra.framework",
        "vertebra.server",
        "vertebra.cli",
        "vertebra.supervisor",
        "vertebra.extensions",
        "vertebra.agent",
        "vertebra.build",
        "yaml",
        "rich",
        "rich_click",
    )
    code = (
        "import importlib, sys\n"
        f"forbidden = {forbidden_prefixes!r}\n"
        "importlib.import_module('vertebra.db.adapters.postgres.driver')\n"
        "loaded = sorted(\n"
        "    name for name, mod in sys.modules.items()\n"
        "    if mod is not None and any(name == p or name.startswith(f'{p}.') for p in forbidden)\n"
        ")\n"
        "assert not loaded, f'Unexpected modules loaded by postgres driver: {loaded}'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def test_broker_extension_imports_clear_of_framework_and_server() -> None:
    """Importing ``vertebra.extensions.broker`` avoids framework/server while ``BrokerPlugin`` resolves lazily."""
    forbidden_prefixes = ("vertebra.framework", "vertebra.server")
    code = (
        "import importlib, sys\n"
        f"forbidden = {forbidden_prefixes!r}\n"
        "broker = importlib.import_module('vertebra.extensions.broker')\n"
        "loaded = sorted(\n"
        "    name for name, mod in sys.modules.items()\n"
        "    if mod is not None and any(name == p or name.startswith(f'{p}.') for p in forbidden)\n"
        ")\n"
        "assert not loaded, f'Unexpected framework/server modules loaded by broker: {loaded}'\n"
        "plugin_cls = broker.BrokerPlugin\n"
        "assert plugin_cls.__name__ == 'BrokerPlugin'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def test_core_shipped_extensions_do_not_import_server_layers() -> None:
    """Core-shipped extension modules never import server-only layers or server extensions at runtime."""
    py_files = _core_shipped_extension_files()
    assert py_files, f"Expected core-shipped extension modules under {_VERTEBRA_ROOT / 'extensions'}"
    forbidden = _CORE_FORBIDDEN_TARGET_PREFIXES + _SERVER_ONLY_EXTENSION_PREFIXES
    violations: list[str] = []
    for py_file in py_files:
        violations.extend(_find_forbidden_imports(py_file, forbidden, include_type_checking=False))
    assert violations == []


@pytest.mark.parametrize(
    ("case_name", "probe_code"),
    _CORE_ISOLATION_CASES,
    ids=[case_name for case_name, _ in _CORE_ISOLATION_CASES],
)
def test_core_data_extensions_import_isolated_from_server_layers(case_name: str, probe_code: str) -> None:
    """Core data extensions and SQLAlchemy dialects import when server and framework layers are blocked."""
    blocked = _CORE_FORBIDDEN_TARGET_PREFIXES + _SERVER_ONLY_EXTENSION_PREFIXES
    code = (
        "import sys\n"
        f"blocked = {blocked!r}\n"
        "for mod in blocked:\n"
        "    sys.modules[mod] = None\n"
        f"{probe_code}"
        "loaded = sorted(\n"
        "    name for name, mod in sys.modules.items()\n"
        "    if mod is not None and any(name == p or name.startswith(f'{p}.') for p in blocked)\n"
        ")\n"
        f"assert not loaded, f'Unexpectedly loaded blocked modules for {case_name}: {{loaded}}'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


@pytest.mark.parametrize(
    ("case_name", "url", "expected_dialect"),
    _CORE_DIALECT_ISOLATION_CASES,
    ids=[case_name for case_name, _, _ in _CORE_DIALECT_ISOLATION_CASES],
)
def test_core_sqlalchemy_dialects_resolve_isolated_from_server_and_third_party_packages(
    case_name: str,
    url: str,
    expected_dialect: str,
) -> None:
    """Native SQLAlchemy dialects resolve without server layers or third-party dialect packages."""
    blocked = _CORE_FORBIDDEN_TARGET_PREFIXES + _SERVER_ONLY_EXTENSION_PREFIXES + _BLOCKED_THIRD_PARTY_DIALECT_MODULES
    code = (
        "import sys\n"
        f"blocked = {blocked!r}\n"
        "for mod in blocked:\n"
        "    sys.modules[mod] = None\n"
        "import sqlalchemy\n"
        "import vertebra.extensions.sqlalchemy.dialects\n"
        f"engine = sqlalchemy.create_engine({url!r})\n"
        f"assert type(engine.dialect).__name__ == {expected_dialect!r}, type(engine.dialect).__name__\n"
        "loaded = sorted(\n"
        "    name for name, mod in sys.modules.items()\n"
        "    if mod is not None and any(name == p or name.startswith(f'{p}.') for p in blocked)\n"
        ")\n"
        f"assert not loaded, f'Unexpectedly loaded blocked modules for {case_name}: {{loaded}}'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def _module_name_for_path(py_file: Path) -> str:
    """Convert a Python source path under ``src/py`` into a dotted module name."""
    parts = list(py_file.relative_to(_SRC_PY_ROOT).with_suffix("").parts)
    if parts and parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def _resolve_underscore_module_targets(target: str) -> list[Path]:
    """Return on-disk module or package files for single-underscore components in ``target``."""
    if not target.startswith("vertebra."):
        return []
    parts = target.split(".")[1:]
    if not parts or parts[0] in _EXTENSION_STUBS:
        return []
    resolved: list[Path] = []
    cur = _VERTEBRA_ROOT
    for part in parts:
        cur = cur / part
        is_single_underscore = part.startswith("_") and not (part.startswith("__") and part.endswith("__"))
        mod_file = cur.with_suffix(".py")
        if mod_file.is_file():
            if is_single_underscore:
                resolved.append(mod_file)
            break
        pkg_init = cur / "__init__.py"
        if pkg_init.is_file():
            if is_single_underscore:
                resolved.append(pkg_init)
            continue
        break
    return resolved


def _underscore_scope_key(path: Path) -> tuple[str, ...]:
    """Return the top-level package or extension scope tuple for ``path``."""
    parts = path.relative_to(_VERTEBRA_ROOT).parts
    if len(parts) >= 2 and parts[0] == "extensions":
        return parts[:2]
    return parts[:1]


def _is_allowed_underscore_import(importer: Path, target_file: Path) -> bool:
    """Return whether ``importer`` may import the private ``target_file``."""
    if target_file == _VERTEBRA_ROOT / "_typing.py":
        return importer == _VERTEBRA_ROOT / "typing.py"
    if target_file.name == "__init__.py":
        if importer.is_relative_to(target_file.parent):
            return True
        containing_dir = target_file.parent.parent
    else:
        containing_dir = target_file.parent
    if importer.parent == containing_dir:
        return True
    if target_file.stem in _RESERVED_INTERNAL_MODULES:
        return _underscore_scope_key(importer) == _underscore_scope_key(target_file)
    return False


def _is_neutral_server_target(target: str) -> bool:
    """Return whether ``target`` belongs to the neutral ``vertebra.server`` layer."""
    return any(target == prefix or target.startswith(f"{prefix}.") for prefix in _NEUTRAL_SERVER_PREFIXES)


def _core_shipped_extension_files() -> list[Path]:
    """Return sorted Python modules under ``vertebra.extensions`` shipped in ``vertebra-core``."""
    extensions_root = _VERTEBRA_ROOT / "extensions"
    files: list[Path] = []
    for py_file in sorted(extensions_root.rglob("*.py")):
        rel = py_file.relative_to(extensions_root).as_posix()
        is_server_subpkg = "/" in rel and rel.split("/", maxsplit=1)[0] in _SERVER_ONLY_EXTENSION_SUBPACKAGES
        if is_server_subpkg or rel in _SERVER_ONLY_EXTENSION_MODULES:
            continue
        files.append(py_file)
    return files


def _is_type_checking_if(node: ast.If) -> bool:
    """Return whether ``node`` is an ``if TYPE_CHECKING:`` guard."""
    test = node.test
    return (isinstance(test, ast.Name) and test.id == "TYPE_CHECKING") or (
        isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING"
    )


def _iter_ast_nodes(node: ast.AST, *, include_type_checking: bool) -> Iterator[ast.AST]:
    """Yield AST nodes under ``node``, optionally skipping ``if TYPE_CHECKING:`` bodies."""
    if not include_type_checking and isinstance(node, ast.If) and _is_type_checking_if(node):
        for else_child in node.orelse:
            yield from _iter_ast_nodes(else_child, include_type_checking=False)
        return
    yield node
    for child in ast.iter_child_nodes(node):
        yield from _iter_ast_nodes(child, include_type_checking=include_type_checking)


def _iter_imported_targets(py_file: Path, *, include_type_checking: bool = True) -> list[tuple[int, str, set[str]]]:
    """Return ``(lineno, rendered, targets)`` for import statements in ``py_file``.

    Resolves both ``ast.Import`` and ``ast.ImportFrom`` statements, including relative
    imports (``node.level > 0``) and imported submodule attributes, to fully qualified
    names rooted at ``src/py``.
    """
    package_parts = py_file.relative_to(_SRC_PY_ROOT).with_suffix("").parts[:-1]
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    entries: list[tuple[int, str, set[str]]] = []
    for node in _iter_ast_nodes(tree, include_type_checking=include_type_checking):
        if isinstance(node, ast.Import):
            targets = {alias.name for alias in node.names}
            entries.append((node.lineno, ast.unparse(node), targets))
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                up = node.level - 1
                anchor = package_parts if up == 0 else (package_parts[:-up] if up <= len(package_parts) else ())
                base = ".".join((*anchor, node.module)) if node.module else ".".join(anchor)
            else:
                base = node.module or ""
            targets = {base} if base else set()
            for alias in node.names:
                if alias.name != "*":
                    targets.add(f"{base}.{alias.name}" if base else alias.name)
            entries.append((node.lineno, ast.unparse(node), targets))
    return entries


def _iter_runtime_imported_targets(py_file: Path) -> list[tuple[int, str, set[str]]]:
    """Return ``(lineno, rendered, targets)`` for runtime imports, skipping ``if TYPE_CHECKING:``."""
    return _iter_imported_targets(py_file, include_type_checking=False)


def _find_forbidden_imports(
    py_file: Path,
    forbidden: Collection[str],
    *,
    include_type_checking: bool = True,
) -> list[str]:
    """Return formatted violation strings for any import in ``py_file`` matching ``forbidden``."""
    rel = py_file.relative_to(_REPO_ROOT)
    violations: list[str] = []
    targets_iter = _iter_imported_targets(py_file) if include_type_checking else _iter_runtime_imported_targets(py_file)
    for lineno, rendered, targets in targets_iter:
        if any(target == prefix or target.startswith(f"{prefix}.") for target in targets for prefix in forbidden):
            violations.append(f"{rel}:{lineno}: {rendered}")
    return violations
