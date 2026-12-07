"""Unit tests for companion extension wheel manifests, SQLAlchemy dialect entry points, and relocatable server wheel packaging."""

import tomllib
from pathlib import Path

import pytest
from sqlalchemy.engine.interfaces import Dialect

from vertebra.utils.module_loader import ensure_module

_REPO_ROOT = Path(__file__).resolve().parents[6]


@pytest.mark.parametrize(
    "target",
    ["cp312-*", "cp313-*", "cp314-*", "cp314t-*", "cp315-*", "cp315t-*"],
)
def test_release_workflow_python_315_matrix(target: str) -> None:
    """Verify release.yaml covers supported Python and free-threaded wheel targets."""
    repo_root = _REPO_ROOT
    release_yaml = (repo_root / ".github" / "workflows" / "release.yaml").read_text(encoding="utf-8")
    assert target in release_yaml


def test_pyproject_sqlalchemy_dialect_entry_points_set_is_complete() -> None:
    """Verify pyproject.toml declares the exact set of public SQLAlchemy dialect entry points."""
    repo_root = _REPO_ROOT
    pyproject_data = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))
    entry_points: dict[str, str] = pyproject_data["project"]["entry-points"]["sqlalchemy.dialects"]
    expected_keys = {
        f"{engine}.{suffix}"
        for engine in ("postgresql", "oracle", "mysql", "sqlite", "mssql", "duckdb", "bigquery", "spanner", "spangres")
        for suffix in ("vertebra", "vtb", "vertebra_async", "vtb_async")
    }
    assert set(entry_points.keys()) == expected_keys


@pytest.mark.parametrize(
    "engine",
    ["postgresql", "oracle", "mysql", "sqlite", "mssql", "duckdb", "bigquery", "spanner", "spangres"],
)
@pytest.mark.parametrize("suffix", ["vertebra", "vtb", "vertebra_async", "vtb_async"])
def test_pyproject_sqlalchemy_dialect_entry_points_resolve(engine: str, suffix: str) -> None:
    """Verify each public SQLAlchemy dialect alias resolves to a Dialect subclass."""
    repo_root = _REPO_ROOT
    pyproject_data = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))
    entry_points: dict[str, str] = pyproject_data["project"]["entry-points"]["sqlalchemy.dialects"]
    ep_name = f"{engine}.{suffix}"
    target_spec = entry_points[ep_name]
    mod_name, _, cls_name = target_spec.partition(":")
    module = ensure_module(mod_name)
    resolved_cls = getattr(module, cls_name)
    assert issubclass(resolved_cls, Dialect), ep_name
    assert "Vtb" not in cls_name


@pytest.mark.parametrize(
    ("pkg_slug", "expected_module"),
    [
        ("bigquery", "vertebra._bigquery"),
        ("bundler", "vertebra._bundler"),
        ("duckdb", "vertebra._duckdb"),
        ("mssql", "vertebra._mssql"),
        ("mysql", "vertebra._mysql"),
        ("oracle", "vertebra._oracle"),
        ("postgres", "vertebra._postgres"),
        ("redis", "vertebra._redis"),
        ("spanner", "vertebra._spanner"),
        ("sqlite", "vertebra._sqlite"),
        ("storage", "vertebra._storage"),
        ("valkey", "vertebra._valkey"),
    ],
)
def test_optional_extension_pyproject_isolation_and_bundler_extra(
    pkg_slug: str,
    expected_module: str,
) -> None:
    """Verify optional extension manifests isolate src/py/vertebra and exclude sibling stubs."""
    repo_root = _REPO_ROOT
    ext_toml = tomllib.loads(
        (repo_root / "src" / "rs" / f"vertebra-{pkg_slug}" / "pyproject.toml").read_text(encoding="utf-8")
    )
    project = ext_toml["project"]
    assert project["name"] == f"vertebra-{pkg_slug}"
    assert project["description"]
    assert project["license"] == {"text": "MIT"}
    maturin_cfg = ext_toml["tool"]["maturin"]
    assert maturin_cfg["python-source"] == "../../py"
    assert maturin_cfg["module-name"] == expected_module
    other_stubs = [
        f"**/py/vertebra/_{other}.pyi"
        for other in (
            "bigquery",
            "bundler",
            "duckdb",
            "mssql",
            "mysql",
            "oracle",
            "postgres",
            "redis",
            "spanner",
            "sqlite",
            "storage",
            "valkey",
            "vertebra",
        )
        if other != pkg_slug
    ]
    expected_prefix = [
        "**/py/vertebra/**/*.py",
        "**/py/vertebra/**/*.so",
        "**/py/vertebra/py.typed",
    ]
    assert maturin_cfg["exclude"] == [*expected_prefix, *other_stubs]
    assert all(not pattern.startswith("!") for pattern in maturin_cfg["exclude"])


def test_build_rs_and_maturin_wheel_include_for_relocatable_server() -> None:
    """Verify build.rs omits host rpath and pyproject.toml includes packaged server binaries in wheels."""
    repo_root = _REPO_ROOT
    build_rs = (repo_root / "src" / "rs" / "vertebra-http" / "build.rs").read_text(encoding="utf-8")
    assert "-Wl,-rpath" not in build_rs
    assert "pyo3_build_config::use_pyo3_cfgs()" in build_rs

    pyproject = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))
    maturin_include = pyproject["tool"]["maturin"]["include"]
    assert {"path": "src/py/vertebra/bin/*", "format": "wheel"} in maturin_include
