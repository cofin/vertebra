"""Unit contract tests for the offline SQLSpec microbenchmark CLI and telemetry schema."""

from pathlib import Path

import pytest
from tools.benchmarks.sqlspec_micro import (
    DEFAULT_CEILINGS_US,
    WORKLOAD_NAMES,
    SqlSpecMicroReport,
    main,
    verify_runtime_provenance,
)

from vertebra.utils.serializers import decode_json, encode_json_bytes


def test_sqlspec_micro_check_happy_path_and_json_schema(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Running ``sqlspec_micro --check --json-out`` exits 0 and emits valid telemetry for all 4 workloads."""
    json_out = tmp_path / "telemetry" / "sqlspec_micro.json"
    exit_code = main(
        [
            "--iterations",
            "10",
            "--rounds",
            "3",
            "--warmup",
            "1",
            "--check",
            "--json-out",
            str(json_out),
        ]
    )
    captured = capsys.readouterr()

    assert exit_code == 0, captured.err
    assert json_out.is_file()

    raw = decode_json(json_out.read_bytes())
    assert set(raw.keys()) == {
        "timestamp",
        "workloads",
        "all_passed",
        "commit",
        "host",
        "python_version",
        "gil_enabled",
    }
    assert raw["all_passed"] is True
    assert set(raw["workloads"].keys()) == set(WORKLOAD_NAMES)

    report = decode_json(json_out.read_bytes(), type=SqlSpecMicroReport)
    assert report.all_passed is True
    assert report.commit
    assert report.host
    assert report.python_version
    assert isinstance(report.gil_enabled, bool)
    for name in WORKLOAD_NAMES:
        sample = report.workloads[name]
        assert sample.name == name
        assert sample.iterations == 10
        assert sample.rounds == 3
        assert sample.median_us > 0.0
        assert sample.p95_us >= sample.median_us
        assert sample.ops_per_sec > 0.0
        assert sample.ceiling_us >= sample.median_us
        assert sample.passed is True
        assert f"[PASS] {name}:" in captured.out


def test_sqlspec_micro_check_fails_on_tightened_workload_budget(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Breaching an impossible per-workload ceiling returns exit code 1 and marks the workload failed."""
    json_out = tmp_path / "breach.json"
    exit_code = main(
        [
            "--iterations",
            "5",
            "--rounds",
            "2",
            "--warmup",
            "0",
            "--check",
            "--budget",
            "provide_session=0.0001",
            "--json-out",
            str(json_out),
        ]
    )
    captured = capsys.readouterr()

    assert exit_code == 1
    assert "provide_session" in captured.err
    assert "[FAIL] provide_session:" in captured.out

    report = decode_json(json_out.read_bytes(), type=SqlSpecMicroReport)
    assert report.all_passed is False
    assert report.workloads["provide_session"].passed is False


def test_sqlspec_micro_check_fails_all_workloads_on_impossible_global_budget(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Setting an impossible ``--max-median-us`` causes ``--check`` to fail every workload."""
    exit_code = main(
        [
            "--iterations",
            "5",
            "--rounds",
            "2",
            "--warmup",
            "0",
            "--check",
            "--max-median-us",
            "0.0001",
        ]
    )
    captured = capsys.readouterr()

    assert exit_code == 1
    for name in WORKLOAD_NAMES:
        assert f"[FAIL] {name}:" in captured.out
        assert name in captured.err


def test_sqlspec_micro_rejects_malformed_budget_argument(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Malformed or unknown ``--budget`` specifications exit with usage error code 2."""
    bad_syntax = main(["--budget", "not-a-pair"])
    assert bad_syntax == 2
    assert "Invalid --budget" in capsys.readouterr().err

    unknown_workload = main(["--budget", "nonexistent=100"])
    assert unknown_workload == 2
    assert "Unknown workload" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("option", "value"),
    [
        ("--iterations", "0"),
        ("--rounds", "-1"),
        ("--warmup", "-1"),
        ("--max-median-us", "nan"),
        ("--max-median-us", "inf"),
        ("--max-median-us", "0"),
    ],
)
def test_sqlspec_micro_rejects_invalid_measurement_options(option: str, value: str) -> None:
    """Reject invalid samples and budgets before opening a session."""
    assert main([option, value]) == 2


def test_sqlspec_micro_report_decodes_legacy_payload_without_metadata() -> None:
    """Older report payloads without metadata fields decode using safe defaults."""
    legacy_bytes = encode_json_bytes(
        {
            "timestamp": "2026-12-20T00:00:00+00:00",
            "workloads": {},
            "all_passed": True,
        }
    )
    report = decode_json(legacy_bytes, type=SqlSpecMicroReport)
    assert report.commit == "unknown"
    assert report.host == "unknown"
    assert report.python_version == "unknown"
    assert report.gil_enabled is None


def test_sqlspec_micro_default_ceilings_are_tightened() -> None:
    """Default per-workload ceilings stay bounded to realistic microsecond budgets."""
    assert DEFAULT_CEILINGS_US == {
        "provide_session": 1_000.0,
        "select_one_struct": 500.0,
        "execute_json_bytes": 500.0,
        "sqlspec_plugin_request": 2_000.0,
    }


@pytest.mark.parametrize(
    ("pkg_rel", "native_rel"),
    [
        ("src/py/vertebra/__init__.py", "src/py/vertebra/_vertebra.so"),
        (
            ".venv/lib/python3.14/site-packages/vertebra/__init__.py",
            ".venv/lib/python3.14/site-packages/vertebra/_vertebra.so",
        ),
        (
            ".venv-ft/lib/python3.14t/site-packages/vertebra/__init__.py",
            ".venv-ft/lib/python3.14t/site-packages/vertebra/_vertebra.so",
        ),
    ],
    ids=["checkout", "repo_venv_wheel", "repo_venv_ft_wheel"],
)
def test_verify_runtime_provenance_accepts_checkout_and_repo_venv(
    tmp_path: Path,
    pkg_rel: str,
    native_rel: str,
) -> None:
    """Accept modules resolved under the repo checkout or its local virtualenvs."""
    repo_root = tmp_path / "repo"
    pkg_file = repo_root / pkg_rel
    native_file = repo_root / native_rel
    pkg_file.parent.mkdir(parents=True, exist_ok=True)
    pkg_file.touch()
    native_file.touch()

    verify_runtime_provenance(
        repo_root,
        module_files={"vertebra": str(pkg_file), "vertebra._vertebra": str(native_file)},
    )


def test_verify_runtime_provenance_rejects_stray_or_missing_module(tmp_path: Path) -> None:
    """Reject modules loaded from an unrelated checkout/site-packages or lacking ``__file__``."""
    repo_root = tmp_path / "repo"
    stray_file = tmp_path / "other" / "site-packages" / "vertebra" / "_vertebra.so"
    stray_file.parent.mkdir(parents=True, exist_ok=True)
    stray_file.touch()
    local_pkg = repo_root / "src" / "py" / "vertebra" / "__init__.py"
    local_pkg.parent.mkdir(parents=True, exist_ok=True)
    local_pkg.touch()

    with pytest.raises(RuntimeError, match="outside expected roots"):
        verify_runtime_provenance(
            repo_root,
            module_files={"vertebra": str(local_pkg), "vertebra._vertebra": str(stray_file)},
        )

    with pytest.raises(RuntimeError, match="missing __file__"):
        verify_runtime_provenance(
            repo_root,
            module_files={"vertebra": str(local_pkg), "vertebra._vertebra": None},
        )
