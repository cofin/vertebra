"""Contract tests for Makefile parallel runners, %-test engine targets, and CI parity."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[4]
MAKEFILE_PATH = REPO_ROOT / "Makefile"
CI_WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "ci.yml"

TEST_ENGINES: tuple[str, ...] = (
    "sqlite",
    "duckdb",
    "mysql",
    "mssql",
    "oracle",
    "postgres",
    "redis",
    "valkey",
    "databricks",
    "mongodb",
    "db2",
    "sybase",
    "bigquery",
    "spanner",
    "datafusion",
)

SQLSPEC_ENGINES: frozenset[str] = frozenset(
    {
        "sqlite",
        "duckdb",
        "mysql",
        "mssql",
        "oracle",
        "postgres",
        "databricks",
        "db2",
        "sybase",
        "bigquery",
        "spanner",
        "datafusion",
    }
)


def _resolve_gmake() -> str:
    """Resolve a GNU Make executable, preferring gmake on macOS."""
    gmake = shutil.which("gmake")
    if gmake:
        return gmake
    for candidate in ("/opt/homebrew/bin/gmake", "/usr/local/bin/gmake"):
        if Path(candidate).is_file():
            return candidate
    make = shutil.which("make")
    if make:
        return make
    msg = "GNU Make executable not found on PATH"
    raise RuntimeError(msg)


def _dry_run(target: str, *extra_args: str) -> str:
    """Run GNU Make in dry-run mode (-n) and return stdout."""
    make_bin = _resolve_gmake()
    result = subprocess.run(
        [make_bin, "-n", target, *extra_args],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"{make_bin} -n {target} failed:\n{result.stderr}"
    return result.stdout


def _pytest_lines(output: str) -> list[str]:
    """Extract pytest invocation lines from dry-run output."""
    return [line.strip() for line in output.splitlines() if "pytest" in line]


def test_py_test_runs_two_parallel_stages() -> None:
    """Verify py-test emits two parallel pytest stages mirroring CI and forwarding PYTEST_ARGS."""
    output = _dry_run("py-test", "PYTEST_ARGS=-x")
    pytest_cmds = _pytest_lines(output)
    assert len(pytest_cmds) == 2

    stage1, stage2 = pytest_cmds
    for cmd in (stage1, stage2):
        assert "-n auto --dist loadscope" in cmd
        assert " -x " in cmd

    for path in (
        "src/py/tests/unit",
        "src/py/tests/integration/server",
        "src/py/tests/integration/agent",
        "src/py/tests/integration/framework",
    ):
        assert path in stage1

    for path in (
        "src/py/tests/integration/db",
        "src/py/tests/integration/extensions",
        "src/py/tests/integration/embeddings",
    ):
        assert path in stage2


def test_makefile_avoids_retired_hardcoded_filenames() -> None:
    """Verify Makefile uses dynamic globs instead of retired event or queue filenames."""
    makefile_text = MAKEFILE_PATH.read_text(encoding="utf-8")
    assert "_events.py" not in makefile_text
    assert "test_queue_backends_and_channels.py" not in makefile_text
    assert "$(addsuffix -test,$(TEST_ENGINES)): %-test:" in makefile_text


@pytest.mark.parametrize("engine", TEST_ENGINES)
def test_all_engine_targets_dry_run_cleanly(engine: str) -> None:
    """Verify every engine target expands cleanly with dedicated and shared parallel suites."""
    output = _dry_run(f"{engine}-test")
    pytest_cmds = _pytest_lines(output)
    assert len(pytest_cmds) == 2

    dedicated_cmd, shared_cmd = pytest_cmds
    assert "-n auto --dist loadscope" in dedicated_cmd
    assert " -k " not in dedicated_cmd
    assert "-n auto --dist loadscope" in shared_cmd
    assert " -k " in shared_cmd

    adapter_dir = "redis_valkey" if engine in {"redis", "valkey"} else engine
    assert f"src/py/tests/unit/db/adapters/{adapter_dir}" in dedicated_cmd

    if engine in SQLSPEC_ENGINES:
        assert "src/py/tests/unit/extensions/sqlspec/adapters" in shared_cmd
        assert f"src/py/tests/unit/extensions/sqlspec/adapters/test_{engine}" in dedicated_cmd


def test_postgres_target_runs_rust_stubtest_and_python_suites() -> None:
    """Verify postgres-test runs cargo with Python env, stubtest, and Python suites."""
    output = _dry_run("postgres-test")
    assert "PYTHONHOME=" in output
    assert "cargo test -p vertebra-postgres --locked" in output
    assert "mypy.stubtest vertebra.db.adapters.postgres._native" in output

    dedicated_cmd, shared_cmd = _pytest_lines(output)
    assert "src/py/tests/unit/db/adapters/postgres" in dedicated_cmd
    assert "src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py" in dedicated_cmd
    assert "src/py/tests/unit/extensions/sqlspec/adapters" in shared_cmd
    assert "src/py/tests/unit/extensions/sqlalchemy/test_dialects.py" in shared_cmd
    assert "src/py/tests/unit/db/test_optional_driver_wheels.py" in shared_cmd


@pytest.mark.parametrize("engine", ["bigquery", "spanner"])
def test_gcp_engine_targets_include_cargo_stubtest_django_and_dialects(engine: str) -> None:
    """Verify bigquery-test and spanner-test cover Rust, stubtest, Django, and GCP dialects."""
    output = _dry_run(f"{engine}-test")
    assert f"cargo test -p vertebra-{engine} --locked" in output
    assert f"mypy.stubtest vertebra.db.adapters.{engine}._native" in output

    dedicated_cmd, shared_cmd = _pytest_lines(output)
    assert f"src/py/tests/unit/db/adapters/{engine}" in dedicated_cmd
    assert f"src/py/tests/unit/extensions/django/test_{engine}_backend.py" in dedicated_cmd
    assert "src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py" in shared_cmd


def test_datafusion_target_omits_cargo_and_stubtest() -> None:
    """Verify datafusion-test skips Rust and stubtest while running Python suites."""
    output = _dry_run("datafusion-test")
    assert "cargo test" not in output
    assert "mypy.stubtest" not in output

    dedicated_cmd, shared_cmd = _pytest_lines(output)
    assert "src/py/tests/unit/db/adapters/datafusion" in dedicated_cmd
    assert "src/py/tests/unit/extensions/sqlspec/adapters" in shared_cmd


def test_mysql_and_resp_targets_preserve_specialized_flags() -> None:
    """Verify mysql, redis, and valkey preserve crate feature flags and docker exclusion."""
    mysql_out = _dry_run("mysql-test")
    assert "cargo test -p vertebra-mysql -p vertebra-db --features gcp,vertebra-mysql/test-server" in mysql_out

    for engine in ("redis", "valkey"):
        out = _dry_run(f"{engine}-test")
        assert f"cargo test -p vertebra-resp -p vertebra-{engine} --locked" in out
        _, shared_cmd = _pytest_lines(out)
        assert "src/py/tests/unit/framework/test_channels.py" in shared_cmd
        assert f'-k "{engine} and not docker"' in shared_cmd


def test_ci_workflow_runs_integration_db_stage_in_parallel() -> None:
    """Verify canary-python and test-python-matrix run Stage 2 integration tests with xdist."""
    workflow: dict[str, Any] = yaml.safe_load(CI_WORKFLOW_PATH.read_text(encoding="utf-8"))
    jobs: dict[str, Any] = workflow["jobs"]

    stage2_paths = "src/py/tests/integration/db src/py/tests/integration/extensions src/py/tests/integration/embeddings"

    for job_name, expected_count in (("canary-python", 1), ("test-python-matrix", 2)):
        steps: list[dict[str, Any]] = jobs[job_name]["steps"]
        stage2_lines = [
            line.strip() for step in steps for line in str(step.get("run", "")).splitlines() if stage2_paths in line
        ]
        assert len(stage2_lines) == expected_count, (
            f"Expected {expected_count} Stage 2 integration pytest line(s) in {job_name}"
        )
        for line in stage2_lines:
            assert "-n auto --dist loadscope" in line
        assert any("--cov --cov-append --cov-report=" in line for line in stage2_lines)
