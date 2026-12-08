"""Permanent import-boundary gates that no lint rule replaces.

Covers:
- framework extension subprocess isolation from siblings and alchemy
- framework extension cross-extension AST import ban
- database adapters upward import ban against ``vertebra.agent``
- Google embedder import boundary against ``vertebra.storage``
- Valkey queue backend isolation from ``vertebra.framework.queues.redis``
"""

from __future__ import annotations

import ast
import subprocess
import sys
from collections.abc import Collection
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[4]
_EXTENSION_HOSTS: tuple[str, ...] = ("litestar", "starlette", "fastapi", "flask", "django")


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
    """Verify vertebra.framework.queues.valkey avoids redis queue module and redis imports."""
    source_path = _REPO_ROOT / "src/py/vertebra/framework/queues/valkey.py"
    assert _find_forbidden_imports(source_path, ("vertebra.framework.queues.redis", "redis")) == []


def _iter_imported_targets(py_file: Path) -> list[tuple[int, str, set[str]]]:
    """Return ``(lineno, rendered, targets)`` for every import statement in ``py_file``.

    Resolves both ``ast.Import`` and ``ast.ImportFrom`` statements, including relative
    imports (``node.level > 0``) and imported submodule attributes, to fully qualified
    names rooted at ``src/py``.
    """
    package_parts = py_file.relative_to(_REPO_ROOT / "src/py").with_suffix("").parts[:-1]
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    entries: list[tuple[int, str, set[str]]] = []
    for node in ast.walk(tree):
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


def _find_forbidden_imports(py_file: Path, forbidden: Collection[str]) -> list[str]:
    """Return formatted violation strings for any import in ``py_file`` matching ``forbidden``."""
    rel = py_file.relative_to(_REPO_ROOT)
    violations: list[str] = []
    for lineno, rendered, targets in _iter_imported_targets(py_file):
        if any(target == prefix or target.startswith(f"{prefix}.") for target in targets for prefix in forbidden):
            violations.append(f"{rel}:{lineno}: {rendered}")
    return violations
