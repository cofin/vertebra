"""Repository contract tests for GitHub Actions CI scoping and diagnostics wiring."""

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, cast

import pytest
import yaml

pytestmark = pytest.mark.repo_meta

REPO_ROOT = Path(__file__).resolve().parents[4]
WORKFLOWS_DIR = REPO_ROOT / ".github" / "workflows"
DIAGNOSTICS_ACTION_PATH = REPO_ROOT / ".github" / "actions" / "dump-docker-diagnostics" / "action.yml"
DIAGNOSTICS_ACTION_REF = "$/.github/actions/dump-docker-diagnostics"
_SCOPE_FLAG_KEYS: tuple[str, ...] = (
    "F_CI",
    "F_DB_CORE",
    "F_DB_PG",
    "F_DB_MYSQL",
    "F_DB_MSSQL",
    "F_DB_ORACLE",
    "F_DB_RV",
    "F_DB_MONGO",
    "F_DB_DS",
)
_ALL_DB_MATRIX_ENGINES: tuple[str, ...] = (
    "duckdb",
    "sqlite",
    "mysql",
    "mariadb",
    "mssql",
    "redis",
    "valkey",
    "mongodb",
)
_HEREDOC_RE = re.compile(r"python3\s+-\s+<<'PY'\n(?P<body>.*)\nPY\s*$", re.DOTALL)
_WILDCARD_RE = re.compile(r"[*?\[\]]")
_PATH_FILTER_JOBS: tuple[str, ...] = (
    "build-ts",
    "build-native-canary",
    "canary-python",
    "build-native-matrix",
    "test-python-matrix",
    "verify-wheels",
)


def _load_yaml_mapping(path: Path) -> dict[str, Any]:
    """Load a YAML file and return its top-level mapping."""
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(loaded, dict)
    return cast("dict[str, Any]", loaded)


def _run_ci_scope(
    tmp_path: Path,
    *,
    event_name: str,
    ref_name: str,
    flags: dict[str, bool],
) -> dict[str, str]:
    """Execute the embedded ``scope`` script from ``.github/workflows/ci.yml`` and parse ``GITHUB_OUTPUT``."""
    ci_wf = _load_yaml_mapping(WORKFLOWS_DIR / "ci.yml")
    steps: list[dict[str, Any]] = ci_wf["jobs"]["changes"]["steps"]
    scope_step = next(step for step in steps if step.get("id") == "scope")
    match = _HEREDOC_RE.search(str(scope_step["run"]))
    assert match is not None, "Expected python3 heredoc in changes.scope step"

    output_file = tmp_path / "github_output"
    output_file.write_text("", encoding="utf-8")
    env = {
        "PATH": os.environ.get("PATH", ""),
        "EVENT_NAME": event_name,
        "REF_NAME": ref_name,
        "GITHUB_OUTPUT": str(output_file),
    }
    for key in _SCOPE_FLAG_KEYS:
        env[key] = "true" if flags.get(key, False) else "false"

    proc = subprocess.run(
        [sys.executable, "-c", match.group("body")],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=15,
    )
    assert proc.returncode == 0, proc.stderr
    parsed: dict[str, str] = {}
    for line in output_file.read_text(encoding="utf-8").splitlines():
        if "=" in line:
            name, value = line.split("=", 1)
            parsed[name] = value
    return parsed


@pytest.mark.parametrize(
    (
        "event_name",
        "ref_name",
        "flags",
        "expected_run_full",
        "expected_pg",
        "expected_oracle",
        "expected_pg_matrix",
        "expected_engines",
    ),
    [
        pytest.param(
            "push",
            "refs/heads/main",
            {},
            "false",
            "false",
            "false",
            ["14", "19"],
            (),
            id="main-non-db-change",
        ),
        pytest.param(
            "push",
            "refs/heads/main",
            {"F_DB_MONGO": True},
            "false",
            "true",
            "true",
            ["14", "19"],
            _ALL_DB_MATRIX_ENGINES,
            id="main-single-db-expands-all",
        ),
        pytest.param(
            "push",
            "refs/heads/main",
            {"F_CI": True},
            "false",
            "true",
            "true",
            ["14", "19"],
            _ALL_DB_MATRIX_ENGINES,
            id="main-ci-expands-all",
        ),
        pytest.param(
            "pull_request",
            "refs/pull/1/merge",
            {"F_DB_MONGO": True},
            "false",
            "false",
            "false",
            ["19"],
            ("mongodb",),
            id="pr-single-db",
        ),
        pytest.param(
            "pull_request",
            "refs/pull/1/merge",
            {"F_DB_PG": True},
            "false",
            "true",
            "false",
            ["19"],
            (),
            id="pr-postgres-only",
        ),
        pytest.param(
            "pull_request",
            "refs/pull/1/merge",
            {"F_DB_CORE": True},
            "false",
            "true",
            "true",
            ["19"],
            _ALL_DB_MATRIX_ENGINES,
            id="pr-db-core-expands-all",
        ),
        pytest.param(
            "workflow_dispatch",
            "refs/heads/main",
            {},
            "true",
            "true",
            "true",
            ["14", "19"],
            _ALL_DB_MATRIX_ENGINES,
            id="workflow-dispatch-full",
        ),
    ],
)
def test_ci_scope_resolution(
    tmp_path: Path,
    event_name: str,
    ref_name: str,
    flags: dict[str, bool],
    expected_run_full: str,
    expected_pg: str,
    expected_oracle: str,
    expected_pg_matrix: list[str],
    expected_engines: tuple[str, ...],
) -> None:
    """Verify ``changes.scope`` gates DB conformance on DB or CI changes, even on ``main`` pushes."""
    outputs = _run_ci_scope(tmp_path, event_name=event_name, ref_name=ref_name, flags=flags)

    assert "is_main" not in outputs
    assert outputs["run_full"] == expected_run_full
    assert outputs["run_postgres"] == expected_pg
    assert outputs["run_oracle"] == expected_oracle
    assert outputs["has_db_matrix"] == ("true" if expected_engines else "false")
    assert json.loads(outputs["pg_matrix"]) == expected_pg_matrix
    engines = tuple(row["engine"] for row in json.loads(outputs["db_matrix"]))
    assert engines == expected_engines


def test_ci_filters_and_main_job_conditions() -> None:
    """Verify ``README.md`` uses the lightweight metadata check and ``db_*`` filters stay accurate."""
    ci_wf = _load_yaml_mapping(WORKFLOWS_DIR / "ci.yml")
    changes_job: dict[str, Any] = ci_wf["jobs"]["changes"]
    assert "is_main" not in changes_job["outputs"]

    steps: list[dict[str, Any]] = changes_job["steps"]
    filter_step = next(step for step in steps if step.get("id") == "filter")
    filters: dict[str, list[str]] = yaml.safe_load(filter_step["with"]["filters"])

    assert "README.md" not in filters["python"]
    assert "README.md" not in filters["packaging"]
    assert "README.md" in filters["metadata"]
    assert "tools/scripts/check_package_metadata.py" in filters["metadata"]

    metadata_steps = [step for step in steps if "check_package_metadata.py" in str(step.get("run", ""))]
    assert len(metadata_steps) == 1
    assert "steps.filter.outputs.metadata == 'true'" in str(metadata_steps[0].get("if", ""))

    assert "src/py/vertebra/db/cloud/**" in filters["db_core"]
    assert "src/py/vertebra/db/dialer/**" not in filters["db_core"]
    assert "src/py/tests/_identifiers.py" in filters["db_core"]
    assert "src/py/tests/_support/**" in filters["db_core"]
    assert "src/py/vertebra/extensions/broker/**" in filters["db_postgres"]
    assert "src/py/vertebra/extensions/broker/**" in filters["db_mysql"]
    assert "src/py/tests/integration/extensions/test_django_mssql_live.py" in filters["db_mssql"]

    for filter_name, patterns in filters.items():
        if not filter_name.startswith("db_") and filter_name != "metadata":
            continue
        for raw_pattern in patterns:
            pattern = raw_pattern.removeprefix("!")
            if filter_name.startswith("db_"):
                assert pattern.startswith(("src/py/", "src/rs/", "conftest.py", "uv.lock")), (
                    f"{filter_name} entry {raw_pattern!r} does not activate python or rust build jobs"
                )
            wildcard_match = _WILDCARD_RE.search(pattern)
            static_prefix = pattern[: wildcard_match.start()] if wildcard_match else pattern
            if wildcard_match and not static_prefix.endswith("/"):
                static_prefix = static_prefix.rsplit("/", 1)[0] if "/" in static_prefix else ""
            if static_prefix:
                assert (REPO_ROOT / static_prefix.rstrip("/")).exists(), (
                    f"{filter_name} entry {raw_pattern!r} points to missing path {static_prefix!r}"
                )

    for job_id in _PATH_FILTER_JOBS:
        assert "is_main" not in str(ci_wf["jobs"][job_id].get("if", "")), (
            f"{job_id} should follow path filters instead of checking is_main"
        )


def test_dump_docker_diagnostics_action_is_valid_and_avoids_template_injection() -> None:
    """Verify the shared Docker diagnostics composite action binds inputs via ``env`` only."""
    action = _load_yaml_mapping(DIAGNOSTICS_ACTION_PATH)
    runs: dict[str, Any] = action["runs"]
    assert runs["using"] == "composite"
    steps: list[dict[str, Any]] = runs["steps"]
    assert steps

    combined_run = "\n".join(str(step.get("run", "")) for step in steps)
    assert "${{" not in combined_run
    assert "docker ps -a" in combined_run
    assert "docker events" in combined_run
    assert "INPUT_SINCE" in combined_run


@pytest.mark.parametrize(
    ("workflow_name", "job_id", "has_embedded_matrix"),
    [
        ("ci.yml", "postgres-conformance", False),
        ("ci.yml", "test-db-conformance", True),
        ("ci.yml", "conformance-oracle", False),
        ("ci-full.yml", "postgres-conformance-full", False),
        ("ci-full.yml", "db-conformance-full", True),
    ],
)
def test_docker_conformance_jobs_capture_diagnostics_on_failure(
    workflow_name: str,
    job_id: str,
    has_embedded_matrix: bool,
) -> None:
    """Verify every Docker-backed conformance job records a start time and dumps diagnostics on failure."""
    workflow = _load_yaml_mapping(WORKFLOWS_DIR / workflow_name)
    steps: list[dict[str, Any]] = workflow["jobs"][job_id]["steps"]

    record_indices = [idx for idx, step in enumerate(steps) if "DOCKER_EVENTS_SINCE=" in str(step.get("run", ""))]
    assert len(record_indices) == 1
    record_idx = record_indices[0]
    record_step = steps[record_idx]
    assert "${{" not in str(record_step.get("run", ""))

    run_indices = [
        idx
        for idx, step in enumerate(steps)
        if "make db-conformance" in str(step.get("run", ""))
        or "pytest src/py/tests/integration/" in str(step.get("run", ""))
    ]
    assert run_indices
    assert record_idx < run_indices[0]

    diag_step = steps[-1]
    assert diag_step.get("uses") == DIAGNOSTICS_ACTION_REF
    diag_if = str(diag_step.get("if", ""))
    assert "failure()" in diag_if
    assert "DOCKER_EVENTS_SINCE" in str(diag_step.get("with", {}).get("since", ""))
    if has_embedded_matrix:
        assert "sqlite" in diag_if and "duckdb" in diag_if
