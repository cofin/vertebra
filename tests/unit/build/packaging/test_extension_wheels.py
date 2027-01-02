"""Unit tests for companion extension wheel manifests, SQLAlchemy dialect entry points, and relocatable server wheel packaging."""

import fnmatch
import tomllib
from pathlib import Path

import pytest
from sqlalchemy.engine.interfaces import Dialect

from vertebra.utils.module_loader import ensure_module

_REPO_ROOT = Path(__file__).resolve().parents[4]


def test_pyproject_sqlalchemy_dialect_entry_points_set_is_complete() -> None:
    """Verify pyproject.toml declares the exact set of public SQLAlchemy dialect entry points."""
    repo_root = _REPO_ROOT
    pyproject_data = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))
    entry_points: dict[str, str] = pyproject_data["project"]["entry-points"]["sqlalchemy.dialects"]
    expected_keys = {
        f"{engine}.{suffix}"
        for engine in (
            "postgresql",
            "oracle",
            "mysql",
            "sqlite",
            "mssql",
            "duckdb",
            "bigquery",
            "spanner",
            "spangres",
            "db2",
            "sybase",
            "databricks",
            "snowflake",
        )
        for suffix in ("vertebra", "vertebra_async")
    }
    assert set(entry_points.keys()) == expected_keys


@pytest.mark.parametrize(
    "engine",
    [
        "postgresql",
        "oracle",
        "mysql",
        "sqlite",
        "mssql",
        "duckdb",
        "bigquery",
        "spanner",
        "spangres",
        "db2",
        "sybase",
        "databricks",
        "snowflake",
    ],
)
@pytest.mark.parametrize("suffix", ["vertebra", "vertebra_async"])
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
    ("pkg_slug", "expected_module", "expected_stub"),
    [
        ("bigquery", "vertebra.db.adapters.bigquery._native", "vertebra/db/adapters/bigquery/_native.pyi"),
        ("bundler", "vertebra.build._native", "vertebra/build/_native.pyi"),
        ("databricks", "vertebra.db.adapters.databricks._native", "vertebra/db/adapters/databricks/_native.pyi"),
        ("db2", "vertebra.db.adapters.db2._native", "vertebra/db/adapters/db2/_native.pyi"),
        ("duckdb", "vertebra.db.adapters.duckdb._native", "vertebra/db/adapters/duckdb/_native.pyi"),
        ("lake", "vertebra.db.lake._native", "vertebra/db/lake/_native.pyi"),
        ("mongodb", "vertebra.db.adapters.mongodb._native", "vertebra/db/adapters/mongodb/_native.pyi"),
        ("mssql", "vertebra.db.adapters.mssql._native", "vertebra/db/adapters/mssql/_native.pyi"),
        ("mysql", "vertebra.db.adapters.mysql._native", "vertebra/db/adapters/mysql/_native.pyi"),
        ("oracle", "vertebra.db.adapters.oracle._native", "vertebra/db/adapters/oracle/_native.pyi"),
        ("postgres", "vertebra.db.adapters.postgres._native", "vertebra/db/adapters/postgres/_native.pyi"),
        ("redis", "vertebra.db.adapters.redis._native", "vertebra/db/adapters/redis/_native.pyi"),
        ("snowflake", "vertebra.db.adapters.snowflake._native", "vertebra/db/adapters/snowflake/_native.pyi"),
        ("spanner", "vertebra.db.adapters.spanner._native", "vertebra/db/adapters/spanner/_native.pyi"),
        ("sqlite", "vertebra.db.adapters.sqlite._native", "vertebra/db/adapters/sqlite/_native.pyi"),
        ("storage", "vertebra.storage._native", "vertebra/storage/_native.pyi"),
        ("sybase", "vertebra.db.adapters.sybase._native", "vertebra/db/adapters/sybase/_native.pyi"),
        ("valkey", "vertebra.db.adapters.valkey._native", "vertebra/db/adapters/valkey/_native.pyi"),
        ("wire", "vertebra.extensions.wire._native", "vertebra/extensions/wire/_native.pyi"),
    ],
)
def test_optional_extension_pyproject_isolation_and_bundler_extra(
    pkg_slug: str,
    expected_module: str,
    expected_stub: str,
) -> None:
    """Verify optional extension manifests isolate python/vertebra and ship only their own relocated stub."""
    repo_root = _REPO_ROOT
    ext_toml = tomllib.loads(
        (repo_root / "crates" / f"vertebra-{pkg_slug}" / "pyproject.toml").read_text(encoding="utf-8")
    )
    assert ext_toml["build-system"]["requires"] == ["maturin>=1.12,<2"]
    project = ext_toml["project"]
    assert project["name"] == f"vertebra-{pkg_slug}"
    assert project["description"]
    assert project["license"] == "MIT"
    assert project["authors"] == [{"name": "Cody Fincher"}]
    assert "Programming Language :: Python :: Free Threading :: 3 - Stable" in project["classifiers"]
    assert not any(c.startswith("License ::") for c in project["classifiers"])
    maturin_cfg = ext_toml["tool"]["maturin"]
    assert maturin_cfg["python-source"] == "../../python"
    assert maturin_cfg["python-packages"] == []
    assert maturin_cfg["module-name"] == expected_module
    assert maturin_cfg["include"] == [{"path": expected_stub, "format": ["sdist", "wheel"]}]
    excludes = maturin_cfg["exclude"]
    for required_exclude in (
        "**/__pycache__/**",
        "**/*.pyc",
        "**/python/vertebra/**/*.py",
        "**/python/vertebra/**/*.so",
        "**/python/vertebra/**/*.pyd",
        "**/python/vertebra/**/*.dylib",
        "**/python/vertebra/py.typed",
        "**/python/vertebra/_vertebra.pyi",
        "**/python/vertebra/_testing.py*",
    ):
        assert required_exclude in excludes
    assert all(not pattern.startswith("!") for pattern in excludes)
    assert (repo_root / "python" / expected_stub).is_file()


def test_build_rs_and_maturin_wheel_include_for_relocatable_server() -> None:
    """Verify build.rs omits host rpath and core/server manifests split packaged binaries."""
    repo_root = _REPO_ROOT
    build_rs = (repo_root / "crates" / "vertebra-http" / "build.rs").read_text(encoding="utf-8")
    assert "-Wl,-rpath" not in build_rs
    assert "pyo3_build_config::use_pyo3_cfgs()" in build_rs

    core_pyproject = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))
    core_exclude = core_pyproject["tool"]["maturin"]["exclude"]
    assert {"path": "python/vertebra/bin/**/*", "format": "wheel"} in core_exclude

    server_pyproject = tomllib.loads(
        (repo_root / "crates" / "vertebra-http" / "pyproject.toml").read_text(encoding="utf-8")
    )
    assert server_pyproject["tool"]["maturin"]["bindings"] == "bin"


def test_core_and_server_entry_points_are_partitioned() -> None:
    """Verify vertebra-core and vertebra-server declare non-overlapping entry-point groups."""
    repo_root = _REPO_ROOT
    core_project = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    server_project = tomllib.loads(
        (repo_root / "crates" / "vertebra-http" / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]

    assert "scripts" not in core_project
    assert set(core_project["entry-points"].keys()) == {"sqlalchemy.dialects"}

    expected_server_groups = {
        "vacpack.plugins",
        "vertebra.agent.host_adapters",
        "vertebra.cli.litestar",
        "vertebra.cli.plugins",
        "vertebra.server.lifespan_hooks",
    }
    assert set(server_project["entry-points"].keys()) == expected_server_groups
    assert server_project["entry-points"]["vacpack.plugins"] == {"vertebra": "vertebra.build.packaging:PackagingPlugin"}
    assert "pack" in core_project["optional-dependencies"]
    assert "pack" in server_project["optional-dependencies"]
    assert "scripts" not in server_project
    server_cargo = tomllib.loads((repo_root / "crates" / "vertebra-http" / "Cargo.toml").read_text(encoding="utf-8"))
    server_bins = {entry["name"] for entry in server_cargo.get("bin", [])}
    assert {"vertebra-server", "vtb"} <= server_bins


def test_vacpack_extra_and_test_group_pin_030_without_git_source() -> None:
    """Verify root and server manifests require vacpack>=0.3.0 from PyPI without git pins."""
    repo_root = _REPO_ROOT
    core_pyproject = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))
    server_pyproject = tomllib.loads(
        (repo_root / "crates" / "vertebra-http" / "pyproject.toml").read_text(encoding="utf-8")
    )

    assert core_pyproject["project"]["optional-dependencies"]["pack"] == ["vacpack>=0.3.0"]
    assert "vacpack>=0.3.0" in core_pyproject["dependency-groups"]["test-core"]
    assert "vacpack>=0.2.0" not in core_pyproject["dependency-groups"]["test-core"]
    assert server_pyproject["project"]["optional-dependencies"]["pack"] == ["vacpack>=0.3.0"]

    for manifest in (core_pyproject, server_pyproject):
        uv_sources = manifest.get("tool", {}).get("uv", {}).get("sources", {})
        vacpack_source = uv_sources.get("vacpack")
        if isinstance(vacpack_source, dict):
            assert not ({"git", "rev", "branch", "tag"} & vacpack_source.keys())
        else:
            assert vacpack_source is None


def _resolve_wheel_rule_paths(py_root: Path, raw_entries: list[str | dict[str, object]]) -> set[Path]:
    """Expand Maturin wheel include or exclude path globs relative to ``py_root`` into ``.py`` file paths."""
    matched: set[Path] = set()
    for entry in raw_entries:
        if isinstance(entry, dict):
            fmt = entry.get("format")
            if fmt is not None and fmt != "wheel" and not (isinstance(fmt, list) and "wheel" in fmt):
                continue
            pattern = str(entry["path"])
        else:
            pattern = str(entry)
        if "extensions" not in pattern:
            continue
        if pattern.startswith("python/"):
            pattern = pattern.removeprefix("python/")
        elif pattern.startswith("**/python/"):
            pattern = pattern.removeprefix("**/python/")
        if pattern.endswith("/**"):
            pattern = f"{pattern}/*"
        for candidate in py_root.glob(pattern):
            if candidate.is_file() and candidate.suffix == ".py":
                matched.add(candidate.resolve())
    return matched


def test_core_and_server_extension_manifests_partition_all_modules() -> None:
    """Verify core and server Maturin rules partition every Python file under vertebra/extensions/."""
    repo_root = _REPO_ROOT
    py_root = repo_root / "python"
    extensions_root = py_root / "vertebra" / "extensions"
    all_ext_files = {p.resolve() for p in extensions_root.rglob("*.py") if p.is_file()}
    assert all_ext_files

    core_maturin = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))["tool"]["maturin"]
    core_excluded = _resolve_wheel_rule_paths(py_root, core_maturin["exclude"])
    core_shipped = all_ext_files - core_excluded

    server_maturin = tomllib.loads(
        (repo_root / "crates" / "vertebra-http" / "pyproject.toml").read_text(encoding="utf-8")
    )["tool"]["maturin"]
    server_included = _resolve_wheel_rule_paths(py_root, server_maturin["include"])
    server_excluded = _resolve_wheel_rule_paths(py_root, server_maturin["exclude"])
    server_shipped_via_exclude = all_ext_files - server_excluded
    server_shipped_via_include = server_included - server_excluded

    assert server_shipped_via_include == server_shipped_via_exclude
    assert core_shipped & server_shipped_via_exclude == set()
    assert core_shipped | server_shipped_via_exclude == all_ext_files
    assert (extensions_root / "__init__.py").resolve() in core_shipped
    assert (extensions_root / "storage_common.py").resolve() in core_shipped
    assert (extensions_root / "broker" / "plugin.py").resolve() in server_shipped_via_exclude
    assert (extensions_root / "sqlalchemy" / "store.py").resolve() in server_shipped_via_exclude


@pytest.mark.parametrize("engine", ["db2", "sybase", "databricks", "datafusion", "snowflake"])
def test_server_wheel_excludes_new_sqlspec_adapter_packages(engine: str) -> None:
    """Verify vertebra-server excludes every module under the new SQLSpec adapter packages."""
    repo_root = _REPO_ROOT
    server_pyproject = tomllib.loads(
        (repo_root / "crates" / "vertebra-http" / "pyproject.toml").read_text(encoding="utf-8")
    )
    excludes: list[str] = [
        str(entry["path"]) if isinstance(entry, dict) else str(entry)
        for entry in server_pyproject["tool"]["maturin"]["exclude"]
    ]
    adapter_dir = repo_root / "python" / "vertebra" / "extensions" / "sqlspec" / "adapters" / engine
    py_files = sorted(adapter_dir.rglob("*.py"))
    assert py_files
    for py_file in py_files:
        posix_path = py_file.as_posix()
        assert any(fnmatch.fnmatch(posix_path, pattern) for pattern in excludes), (
            f"{posix_path} is not matched by vertebra-server tool.maturin.exclude"
        )


def test_server_wheel_keeps_sqlspec_native_and_store() -> None:
    """Verify vertebra-server keeps sqlspec native.py and store.py un-excluded."""
    repo_root = _REPO_ROOT
    server_pyproject = tomllib.loads(
        (repo_root / "crates" / "vertebra-http" / "pyproject.toml").read_text(encoding="utf-8")
    )
    excludes: list[str] = [
        str(entry["path"]) if isinstance(entry, dict) else str(entry)
        for entry in server_pyproject["tool"]["maturin"]["exclude"]
    ]
    for rel_posix in (
        "python/vertebra/extensions/sqlspec/native.py",
        "python/vertebra/extensions/sqlspec/store.py",
    ):
        assert not any(fnmatch.fnmatch((repo_root / rel_posix).as_posix(), pattern) for pattern in excludes), (
            f"{rel_posix} must not be excluded from vertebra-server"
        )


@pytest.mark.parametrize("engine", ["db2", "sybase", "databricks", "datafusion", "snowflake"])
def test_core_wheel_keeps_new_sqlspec_adapter_packages(engine: str) -> None:
    """Verify vertebra-core does not exclude any file under the new SQLSpec adapter packages."""
    repo_root = _REPO_ROOT
    core_pyproject = tomllib.loads((repo_root / "pyproject.toml").read_text(encoding="utf-8"))
    excludes: list[str] = [
        str(entry["path"]) if isinstance(entry, dict) else str(entry)
        for entry in core_pyproject["tool"]["maturin"]["exclude"]
    ]
    adapter_dir = repo_root / "python" / "vertebra" / "extensions" / "sqlspec" / "adapters" / engine
    py_files = sorted(adapter_dir.rglob("*.py"))
    assert py_files
    for py_file in py_files:
        rel_posix = py_file.relative_to(repo_root).as_posix()
        assert not any(fnmatch.fnmatch(rel_posix, pattern) for pattern in excludes), (
            f"{rel_posix} must remain in vertebra-core"
        )
