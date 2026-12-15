"""Unit tests for tools.scripts.check_extras and optional dependency literal gates."""

import ast
import re
import tomllib
from pathlib import Path

import pytest
from tools.scripts import check_extras as check_extras_mod

pytestmark = pytest.mark.repo_meta

_REPO_ROOT = Path(__file__).resolve().parents[5]
_DEPENDENCY_CALLEES: frozenset[str] = frozenset({"ensure_module", "MissingDependencyError"})
_BRACKETED_DISTRIBUTION = re.compile(r"^(?P<dist>[A-Za-z0-9_.-]+)\[[^\]]+\]$")


def test_optional_dependency_literals_name_declared_extras() -> None:
    """Every optional-dependency literal under src/py/vertebra names a declared extra and a real package."""
    repo_root = _REPO_ROOT
    pyproject_data = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))
    declared = frozenset(pyproject_data["project"]["optional-dependencies"])
    violations = _optional_dependency_violations(
        repo_root / "src" / "py" / "vertebra",
        declared,
        relative_to=repo_root,
    )
    assert violations == []


def test_optional_dependency_gate_reports_each_malformed_literal(tmp_path: Path) -> None:
    """The gate flags undeclared extras, sentence packages, non-vertebra-core distributions, and bare extensions."""
    mod_file = tmp_path / "pkg" / "mod.py"
    mod_file.parent.mkdir(parents=True, exist_ok=True)
    mod_file.write_text(
        "\n".join(
            [
                'ensure_module("wasmtime", extra="wasm")',
                'module_loader.ensure_module("numpy", package="numpy is required", extra="arrow")',
                'MissingDependencyError("litestar-mcp", install_package="vertebra[mcp]", extra="mcp")',
                'MissingDependencyError("x", extra="sqlspec")',
                'ensure_module("y", extra=extra_name, install_package="psycopg[binary,pool]")',
                'print("z", extra="wasm")',
                'MissingDependencyError("pandas is required")',
                'MissingDependencyError("redis", install_package="redis is required")',
                'ensure_module("vertebra.agent.tools")',
                'ensure_module("vertebra._bundler", package="vertebra-core[bundler]", extra="bundler")',
                'MissingDependencyError("vertebra._storage", install_package="vertebra-core[storage]", extra="storage")',
                'MissingDependencyError("vertebra._vertebra.ArrowCursor", install_package="vertebra-core")',
                'ensure_module("pandas is required")',
                'ensure_module("vtb[mcp]")',
                'ensure_module("vertebra._bundler")',
                'MissingDependencyError("vertebra._storage")',
                'ensure_module(module_name="vertebra._bundler")',
                'ensure_module("vertebra._bundler", package=None)',
                'MissingDependencyError("vertebra._storage", install_package=None)',
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    violations = _optional_dependency_violations(
        tmp_path,
        frozenset({"arrow", "bundler", "mcp", "sqlspec", "storage"}),
        relative_to=tmp_path,
    )
    assert violations == [
        "pkg/mod.py:13::ensure_module module_name='pandas is required'",
        "pkg/mod.py:14::ensure_module module_name='vtb[mcp]'",
        "pkg/mod.py:15::ensure_module module_name='vertebra._bundler'",
        "pkg/mod.py:16::MissingDependencyError package='vertebra._storage'",
        "pkg/mod.py:17::ensure_module module_name='vertebra._bundler'",
        "pkg/mod.py:18::ensure_module module_name='vertebra._bundler'",
        "pkg/mod.py:19::MissingDependencyError package='vertebra._storage'",
        "pkg/mod.py:1::ensure_module extra='wasm'",
        "pkg/mod.py:2::ensure_module package='numpy is required'",
        "pkg/mod.py:3::MissingDependencyError install_package='vertebra[mcp]'",
        "pkg/mod.py:7::MissingDependencyError package='pandas is required'",
        "pkg/mod.py:8::MissingDependencyError install_package='redis is required'",
    ]


def _optional_dependency_violations(
    source_root: Path,
    declared: frozenset[str],
    *,
    relative_to: Path,
) -> list[str]:
    """Return malformed optional-dependency literals under ``source_root``.

    Args:
        source_root: Directory scanned recursively for ``*.py`` files.
        declared: Keys of ``[project.optional-dependencies]``.
        relative_to: Base directory for the reported paths.

    Returns:
        Sorted ``"<path>:<line>::<callee> <keyword>=<repr(value)>"`` entries, empty when every literal is valid.
    """
    entries: list[str] = []
    for path in sorted(source_root.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        rel_path = path.relative_to(relative_to).as_posix()
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                entries.extend(_call_dependency_violations(node, rel_path, declared))
    return sorted(entries)


def _is_non_none_kw(kw: ast.keyword, names: frozenset[str]) -> bool:
    """Return True when ``kw`` names an override in ``names`` whose value is not a literal ``None``."""
    return kw.arg in names and not (isinstance(kw.value, ast.Constant) and kw.value.value is None)


def _call_dependency_violations(
    node: ast.Call,
    rel_path: str,
    declared: frozenset[str],
) -> list[str]:
    """Check one ast.Call node for optional-dependency literal violations."""
    callee = _callee_name(node.func)
    if callee not in _DEPENDENCY_CALLEES:
        return []
    violations: list[str] = []
    has_install_override = any(_is_non_none_kw(kw, frozenset({"install_package", "extra"})) for kw in node.keywords)
    has_hint_override = has_install_override or any(_is_non_none_kw(kw, frozenset({"package"})) for kw in node.keywords)
    if node.args and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
        pos_val = node.args[0].value
        if callee == "MissingDependencyError" and (
            _is_invalid_package_literal(pos_val) or (pos_val.startswith("vertebra._") and not has_install_override)
        ):
            violations.append(f"{rel_path}:{node.lineno}::{callee} package={pos_val!r}")
        elif (
            callee == "ensure_module"
            and not has_hint_override
            and (_is_invalid_package_literal(pos_val) or pos_val.startswith("vertebra._"))
        ):
            violations.append(f"{rel_path}:{node.lineno}::{callee} module_name={pos_val!r}")
    for kw in node.keywords:
        if kw.arg is None or not isinstance(kw.value, ast.Constant) or not isinstance(kw.value.value, str):
            continue
        val = kw.value.value
        if kw.arg == "extra" and val not in declared:
            violations.append(f"{rel_path}:{node.lineno}::{callee} extra={val!r}")
        elif kw.arg == "install_package" and (_is_invalid_package_literal(val) or val.startswith("vertebra._")):
            violations.append(f"{rel_path}:{node.lineno}::{callee} install_package={val!r}")
        elif kw.arg == "package" and (
            _is_invalid_package_literal(val) or (val.startswith("vertebra._") and not has_install_override)
        ):
            violations.append(f"{rel_path}:{node.lineno}::{callee} package={val!r}")
        elif (
            callee == "ensure_module"
            and kw.arg == "module_name"
            and not has_hint_override
            and (_is_invalid_package_literal(val) or val.startswith("vertebra._"))
        ):
            violations.append(f"{rel_path}:{node.lineno}::{callee} module_name={val!r}")
    return violations


def _is_invalid_package_literal(value: str) -> bool:
    """Return True if a package or install_package literal contains whitespace or a non-vertebra-core bracketed dist."""
    if any(ch.isspace() for ch in value):
        return True
    match = _BRACKETED_DISTRIBUTION.match(value)
    if match is None:
        return False
    dist = match.group("dist")
    return (dist == "vtb" or dist.startswith("vertebra")) and dist != "vertebra-core"


def _callee_name(func: ast.expr) -> str | None:
    """Return the trailing name of a call target (``ast.Name.id`` or ``ast.Attribute.attr``)."""
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


@pytest.mark.parametrize(
    ("extra_toml", "source_body", "expected_fragment"),
    [
        (
            "",
            'from vertebra.utils.module_loader import import_optional\nimport_optional("missing_pkg")\n',
            "missing_pkg",
        ),
        (
            'unused_extra = ["unused-pkg>=1.0"]\n',
            "VALUE = 1\n",
            "unused_extra",
        ),
        (
            'extra_a = ["pkg-a>=1.0"]\n',
            'import importlib\nimportlib.import_module("zstandard")\n',
            "zstandard",
        ),
    ],
)
def test_check_extras_flags_unmapped_imports_and_unused_extras(
    tmp_path: Path,
    extra_toml: str,
    source_body: str,
    expected_fragment: str,
) -> None:
    """Verify check_extras flags both missing extras and extras lacking importers."""
    (tmp_path / "pyproject.toml").write_text(
        f'[project]\nname = "sample"\nversion = "0.1.0"\n[project.optional-dependencies]\n{extra_toml}',
        encoding="utf-8",
    )
    src_pkg = tmp_path / "src" / "py" / "vertebra"
    src_pkg.mkdir(parents=True)
    (src_pkg / "mod.py").write_text(source_body, encoding="utf-8")

    mismatches = check_extras_mod.find_extras_mismatches(tmp_path)
    assert mismatches
    assert any(expected_fragment in item for item in mismatches)
    assert check_extras_mod.main(["--repo-root", str(tmp_path)]) == 1
