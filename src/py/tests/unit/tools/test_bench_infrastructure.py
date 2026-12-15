"""Unit tests for benchmark infrastructure."""

import shlex
import subprocess
import sys
import textwrap
from collections.abc import Collection
from functools import cache
from pathlib import Path
from typing import Any

import pytest
import yaml
from tools.benchmarks import targets as bench_targets
from tools.benchmarks.runner import ServerRunner
from tools.benchmarks.scenarios import (
    DEFAULT_SCENARIOS,
    FULL_SCENARIOS,
    MULTIWORKER_SCENARIOS,
    SCENARIOS,
)
from tools.benchmarks.targets import (
    ALL_TARGETS,
    BASELINE_TARGETS,
    VERTEBRA_TARGETS,
)


@pytest.mark.parametrize(
    "target_registry",
    [ALL_TARGETS, VERTEBRA_TARGETS],
    ids=["all-targets", "vertebra-targets"],
)
def test_targets_vtb_shm_asgi_4w_registered(target_registry: Collection[str]) -> None:
    assert "vtb-shm-asgi-4w" in target_registry


def test_targets_vtb_shm_asgi_4w_port() -> None:
    target = ALL_TARGETS["vtb-shm-asgi-4w"]
    assert target.port == 8012


def test_targets_vtb_shm_asgi_4w_workers_env() -> None:
    target = ALL_TARGETS["vtb-shm-asgi-4w"]
    assert target.env["VERTEBRA_WORKERS"] == "4"


def test_targets_baseline_targets_defined() -> None:
    assert "granian-asgi" in BASELINE_TARGETS
    assert "uvicorn-httptools" in BASELINE_TARGETS
    assert "spikard" in BASELINE_TARGETS


def test_targets_no_port_collisions() -> None:
    ports = [t.port for t in ALL_TARGETS.values()]
    assert len(ports) == len(set(ports))


@pytest.mark.parametrize(
    ("scenario", "scenarios"),
    [
        ("plaintext", DEFAULT_SCENARIOS),
        ("echo", DEFAULT_SCENARIOS),
        ("io_10ms", DEFAULT_SCENARIOS),
        ("echo", MULTIWORKER_SCENARIOS),
        ("body_100k", FULL_SCENARIOS),
    ],
    ids=["default-plaintext", "default-echo", "default-io", "multiworker-echo", "full-body-100k"],
)
def test_scenarios_membership(scenario: str, scenarios: Collection[str]) -> None:
    assert scenario in scenarios


def test_scenarios_full_has_all_scenarios() -> None:
    assert len(FULL_SCENARIOS) == len(SCENARIOS)


def test_scenarios_body_100k_not_in_default() -> None:
    assert "body_100k" not in DEFAULT_SCENARIOS


@pytest.mark.parametrize(
    ("name", "expected_topology", "expected_workers"),
    [
        ("vtb-shm-native-1w", "shm", "1"),
        ("vtb-shm-native-4w", "shm", "4"),
        ("vtb-shm-native-8w", "shm", "8"),
        ("vtb-shm-asgi-1w", "shm", "1"),
        ("vtb-shm-asgi-4w", "shm", "4"),
        ("vtb-shm-asgi-8w", "shm", "8"),
        ("vtb-embedded-native-4w", "embedded", "4"),
        ("vtb-embedded-native-8w", "embedded", "8"),
    ],
)
def test_shm_and_embedded_multiworker_targets_pass_explicit_cli_flags(
    name: str,
    expected_topology: str,
    expected_workers: str,
) -> None:
    """Verify multi-worker benchmark targets pass explicit --topology and --workers CLI flags."""
    assert name in ALL_TARGETS
    cmd = ALL_TARGETS[name].cmd
    assert "--topology" in cmd
    assert cmd[cmd.index("--topology") + 1] == expected_topology
    assert "--workers" in cmd
    assert cmd[cmd.index("--workers") + 1] == expected_workers


def test_granian_rsgi_baseline_target_exists() -> None:
    """Verify granian-rsgi baseline benchmark target is registered."""
    assert "granian-rsgi" in BASELINE_TARGETS
    cmd = ALL_TARGETS["granian-rsgi"].cmd
    assert "--interface" in cmd
    assert cmd[cmd.index("--interface") + 1] == "rsgi"


def test_ft_env_prefers_315t_before_314t(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify _ft_env probes FT_PYTHON / 3.15t before falling back to 3.14t."""
    calls: list[str] = []

    def fake_which(name: str) -> str | None:
        return "/usr/bin/uv" if name == "uv" else None

    def fake_check_output(cmd: list[str], **_kwargs: object) -> str:
        version = cmd[-1]
        calls.append(version)
        if version == "3.15t":
            return "/opt/python/3.15t/bin/python3.15t\n"
        raise AssertionError(f"unexpected version probe: {version}")

    monkeypatch.delenv("FT_PYTHON", raising=False)
    monkeypatch.setattr("tools.benchmarks.targets.shutil.which", fake_which)
    monkeypatch.setattr("tools.benchmarks.targets.subprocess.check_output", fake_check_output)
    env = bench_targets._ft_env()
    assert calls == ["3.15t"]
    assert "3.15t" in env["LD_LIBRARY_PATH"]


_REPO_ROOT = Path(__file__).resolve().parents[5]


def test_bench_check_uses_checked_in_baseline_and_static_serving(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("NAME", raising=False)
    monkeypatch.delenv("BASELINE", raising=False)
    command = subprocess.run(
        ["make", "-n", "bench-check", "bench-baseline"], cwd=_REPO_ROOT, capture_output=True, text=True, check=True
    )
    args = shlex.split(command.stdout)
    name = args[args.index("--baseline") + 1]
    assert args[args.index("--name") + 1] == name == "pre-refactor"
    assert (_REPO_ROOT / "tools" / "benchmarks" / "baselines" / f"{name}.json").is_file()
    benches = {args[i + 1] for i, token in enumerate(args) if token == "--bench"}
    assert {"server_throughput", "static_serving", "sse_hub"} <= benches


@pytest.mark.parametrize(
    ("engine", "version", "expected_tokens", "forbidden_tokens"),
    [
        (
            "mysql",
            "8.4",
            (
                "VERTEBRA_CONFORMANCE_DOCKER=1",
                "VERTEBRA_CONFORMANCE_ENGINES=mysql",
                "VERTEBRA_CONFORMANCE_MYSQL_VERSION=8.4",
                "pytest src/py/tests/integration/db src/py/tests/integration/extensions -v -rs",
            ),
            ("VERTEBRA_CONFORMANCE_DUCKDB_HTTPFS",),
        ),
        (
            "mariadb",
            "11.4",
            (
                "VERTEBRA_CONFORMANCE_DOCKER=1",
                "VERTEBRA_CONFORMANCE_ENGINES=mariadb",
                "VERTEBRA_CONFORMANCE_MARIADB_VERSION=11.4",
                "pytest src/py/tests/integration/db src/py/tests/integration/extensions -v -rs",
            ),
            ("VERTEBRA_CONFORMANCE_DUCKDB_HTTPFS",),
        ),
        (
            "mssql",
            "2022",
            (
                "VERTEBRA_CONFORMANCE_DOCKER=1",
                "VERTEBRA_CONFORMANCE_ENGINES=mssql",
                "VERTEBRA_CONFORMANCE_MSSQL_VERSION=2022",
                "pytest src/py/tests/integration/db src/py/tests/integration/extensions -v -rs",
            ),
            ("VERTEBRA_CONFORMANCE_DUCKDB_HTTPFS",),
        ),
        (
            "oracle",
            "23ai",
            (
                "VERTEBRA_CONFORMANCE_DOCKER=1",
                "VERTEBRA_CONFORMANCE_ENGINES=oracle",
                "VERTEBRA_CONFORMANCE_ORACLE_VERSION=23ai",
                "pytest src/py/tests/integration/db src/py/tests/integration/extensions -v -rs",
            ),
            ("VERTEBRA_CONFORMANCE_DUCKDB_HTTPFS",),
        ),
        (
            "duckdb",
            "",
            (
                "VERTEBRA_CONFORMANCE_DOCKER=1",
                "VERTEBRA_CONFORMANCE_ENGINES=duckdb",
                "VERTEBRA_CONFORMANCE_DUCKDB_HTTPFS=1",
                "pytest src/py/tests/integration/db src/py/tests/integration/extensions -v -rs",
            ),
            ("VERTEBRA_CONFORMANCE_DUCKDB_VERSION",),
        ),
    ],
)
def test_db_conformance_dry_run_env_expansion(
    engine: str,
    version: str,
    expected_tokens: tuple[str, ...],
    forbidden_tokens: tuple[str, ...],
) -> None:
    """Verify ``make -n db-conformance`` expands engine, version, and DuckDB httpfs env variables."""
    cmd = ["make", "-n", "db-conformance", f"ENGINE={engine}"]
    if version:
        cmd.append(f"VERSION={version}")
    proc = subprocess.run(cmd, cwd=_REPO_ROOT, capture_output=True, text=True, check=True)
    for token in expected_tokens:
        assert token in proc.stdout
    for token in forbidden_tokens:
        assert token not in proc.stdout


def test_db_conformance_missing_engine_exits_two() -> None:
    """Verify ``make db-conformance`` without ``ENGINE`` exits ``2`` with the required usage error."""
    proc = subprocess.run(
        ["make", "db-conformance"],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 2
    assert "ENGINE is required: duckdb, mysql, mariadb, mssql, oracle" in proc.stderr


def _workflow_jobs(filename: str) -> dict[str, Any]:
    workflow_data = yaml.safe_load((_REPO_ROOT / ".github" / "workflows" / filename).read_text(encoding="utf-8"))
    jobs: dict[str, Any] = workflow_data["jobs"]
    return jobs


def _ci_jobs() -> dict[str, Any]:
    return _workflow_jobs("ci.yml")


def _python_env_inputs(job: dict[str, Any]) -> dict[str, Any]:
    step = next(step for step in job["steps"] if str(step.get("uses", "")).endswith("/setup-python-env"))
    inputs: dict[str, Any] = step["with"]
    return inputs


def _venv_cache_key(job: dict[str, Any]) -> str:
    step = next(
        step
        for step in job["steps"]
        if str(step.get("uses", "")).startswith(("actions/cache@", "actions/cache/restore@"))
        and step.get("with", {}).get("path") == ".venv"
    )
    return str(step["with"]["key"])


@pytest.mark.parametrize(
    ("job", "required_upstream"),
    [
        ("canary-python", "needs.build-native-canary.result == 'success'"),
        ("build-native-matrix", "needs.canary-python.result == 'success'"),
        ("test-python-matrix", "needs.build-native-matrix.result == 'success'"),
        ("verify-wheels", "needs.build-native-canary.result == 'success'"),
        ("postgres-conformance", "needs.build-native-canary.result == 'success'"),
        ("test-db-conformance", "needs.build-native-canary.result == 'success'"),
        ("conformance-oracle", "needs.build-native-canary.result == 'success'"),
    ],
)
def test_ci_jobs_behind_build_native_state_their_own_status_check(job: str, required_upstream: str) -> None:
    """Jobs behind native build stages check their upstream result explicitly when lint jobs are skipped.

    GitHub skips a job without a status function whenever any job up its ``needs`` chain was skipped,
    even when the job it needs directly succeeded.
    """
    condition = _ci_jobs()[job]["if"]
    assert "!cancelled()" in condition
    assert required_upstream in condition


@pytest.mark.parametrize(
    "guard",
    [
        "!contains(needs.*.result, 'failure')",
        "!contains(needs.*.result, 'cancelled')",
    ],
)
def test_ci_cleanup_artifacts_skips_failed_or_cancelled_runs(guard: str) -> None:
    """Keep ephemeral wheel artifacts when a job fails so failed jobs can be rerun."""
    condition = str(_ci_jobs()["cleanup-artifacts"]["if"])
    assert guard in condition


@pytest.mark.parametrize(
    ("producer", "consumer"),
    [
        ("build-native-canary", "canary-python"),
        ("build-native-canary", "postgres-conformance"),
        ("build-native-canary", "test-db-conformance"),
        ("build-native-canary", "conformance-oracle"),
        ("build-native-matrix", "test-python-matrix"),
    ],
)
def test_ci_matrix_jobs_restore_the_uv_cache_that_build_native_saves(producer: str, consumer: str) -> None:
    """Downstream test and conformance jobs restore the exact lockfile-keyed ``.venv`` cached by native builds."""
    jobs = _ci_jobs()
    saved_env = _python_env_inputs(jobs[producer])
    restored_env = _python_env_inputs(jobs[consumer])
    assert restored_env["python-version"] == saved_env["python-version"]
    assert saved_env["enable-cache"] is False
    assert restored_env["enable-cache"] is False
    assert restored_env["save-cache"] is False
    assert _venv_cache_key(jobs[consumer]) == _venv_cache_key(jobs[producer])


@pytest.mark.parametrize(
    ("workflow", "job"),
    [
        ("ci.yml", "test-rust"),
        ("ci-full.yml", "test-rust-macos"),
    ],
)
def test_ci_rust_test_jobs_provision_embedded_pyo3_python_dependencies(workflow: str, job: str) -> None:
    """Rust test jobs provision the Python packages imported by embedded PyO3 tests."""
    step = next(
        step
        for step in _workflow_jobs(workflow)[job]["steps"]
        if str(step.get("name", "")).startswith("Provision Python runtime")
    )
    run_cmd = str(step["run"])
    assert '"msgspec>=0.23.0"' in run_cmd
    assert '"anyio>=4.0"' in run_cmd
    assert '"pydantic>=2.9.0"' in run_cmd
    assert '"attrs>=24.0.0"' in run_cmd
    assert '"sqlalchemy>=2.1.0"' in run_cmd
    assert '"django>=6.0"' in run_cmd


@cache
def _extract_release_manifest_script() -> str:
    release_data = yaml.safe_load((_REPO_ROOT / ".github" / "workflows" / "release.yaml").read_text(encoding="utf-8"))
    validate_job = release_data["jobs"]["validate_release_manifest"]
    run_cmd = next(
        str(step["run"]) for step in validate_job["steps"] if "Reject upstream git pins" in step.get("name", "")
    )
    _, _, body = run_cmd.partition("<<'PY'\n")
    script, _, _ = body.partition("\nPY")
    return textwrap.dedent(script)


def test_release_workflow_guards_sdist_pypi_and_git_pins() -> None:
    """Verify release.yaml includes canary + grouped wheel builds, valkey sdist, release-only PyPI upload, and manifest checks."""
    release_data = yaml.safe_load((_REPO_ROOT / ".github" / "workflows" / "release.yaml").read_text(encoding="utf-8"))
    jobs = release_data["jobs"]

    assert "validate_release_manifest" in jobs["build_core_canary"]["needs"]
    assert "validate_release_manifest" in jobs["build_wheels"]["needs"]
    assert "build_core_canary" in jobs["build_wheels"]["needs"]
    assert "validate_release_manifest" in jobs["build_sdist"]["needs"]
    sdist_runs = "\n".join(str(step.get("run", "")) for step in jobs["build_sdist"]["steps"])
    assert "valkey" in sdist_runs
    assert jobs["upload_pypi"]["if"] == "github.event_name == 'release'"
    assert jobs["approve_release"]["environment"] == "release"
    smoke_runs = "\n".join(str(step.get("run", "")) for step in jobs["test_wheels"]["steps"])
    assert '--with "msgspec>=0.23.0"' in smoke_runs
    assert jobs["approve_release"]["if"] == "github.event_name == 'release'"
    assert "verify_dists" in jobs["approve_release"]["needs"]
    assert "approve_release" in jobs["upload_release"]["needs"]
    assert "approve_release" in jobs["upload_pypi"]["needs"]
    assert jobs["upload_pypi"]["environment"]["name"] == "pypi"

    canary_dirs = {
        str(step.get("with", {}).get("package-dir", ""))
        for step in jobs["build_core_canary"]["steps"]
        if str(step.get("uses", "")).startswith("pypa/cibuildwheel@")
    }
    wheel_packages: set[str] = set()
    if "." in canary_dirs:
        wheel_packages.add("core")
    if "src/rs/vertebra-http" in canary_dirs:
        wheel_packages.add("server")
    for group in jobs["build_wheels"]["strategy"]["matrix"]["group"]:
        for slot in ("p1_name", "p2_name", "p3_name", "p4_name"):
            pkg_name = str(group.get(slot, "")).strip()
            if pkg_name:
                wheel_packages.add(pkg_name)
    upload_packages = set(jobs["upload_pypi"]["strategy"]["matrix"]["package"])
    assert upload_packages == wheel_packages

    binaries_data = yaml.safe_load(
        (_REPO_ROOT / ".github" / "workflows" / "release-binaries.yml").read_text(encoding="utf-8")
    )
    bin_jobs = binaries_data["jobs"]
    assert "permissions" not in bin_jobs["build"]
    assert bin_jobs["upload_release"]["environment"] == "release"
    assert "github.event_name == 'release'" in str(bin_jobs["upload_release"]["if"])
    assert "build" in bin_jobs["upload_release"]["needs"]


@pytest.mark.parametrize(
    ("source_entry", "expected_rc"),
    [
        ('{ git = "https://example.com/repo.git", rev = "abc123" }', 1),
        ('{ git = "https://example.com/repo.git", branch = "main" }', 1),
        ('{ git = "https://example.com/repo.git", tag = "v1.0.0" }', 1),
        ('{ rev = "abc123" }', 1),
        ('{ path = "src/rs/vertebra-sqlite", editable = true }', 0),
    ],
)
def test_check_package_metadata_rejects_git_pins(
    tmp_path: Path,
    source_entry: str,
    expected_rc: int,
) -> None:
    """Verify the release manifest validator rejects git source pins and accepts local path sources."""
    (tmp_path / "pyproject.toml").write_text(
        f"[project]\nname = 'synthetic'\nversion = '0.1.0'\n\n[tool.uv.sources]\ndep = {source_entry}\n",
        encoding="utf-8",
    )
    script = _extract_release_manifest_script()
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == expected_rc


def test_server_runner_exits_with_utf8_and_non_utf8_binary_stderr() -> None:
    """Verify ServerRunner decodes mixed UTF-8 and invalid UTF-8 bytes on early child exit."""
    cmd = [
        sys.executable,
        "-c",
        "import sys; sys.stderr.buffer.write(b'fatal startup failure: \\xff\\xfe\\n'); sys.stderr.buffer.flush(); sys.exit(3)",
    ]
    runner = ServerRunner(cmd, host="127.0.0.1", port=59997)
    try:
        with pytest.raises(RuntimeError) as exc_info:
            runner.start()
        message = str(exc_info.value)
        assert "Server process exited with code 3" in message
        assert "fatal startup failure:" in message
        assert "\ufffd" in message
    finally:
        runner.stop()
