"""Unit contract tests for the offline SQLSpec microbenchmark CLI and telemetry schema."""

from __future__ import annotations

from typing import TYPE_CHECKING

import msgspec
import pytest
from tools.benchmarks.sqlspec_micro import WORKLOAD_NAMES, SqlSpecMicroReport, main

if TYPE_CHECKING:
    from pathlib import Path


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

    raw = msgspec.json.decode(json_out.read_bytes())
    assert set(raw.keys()) == {"timestamp", "workloads", "all_passed"}
    assert raw["all_passed"] is True
    assert set(raw["workloads"].keys()) == set(WORKLOAD_NAMES)

    report = msgspec.json.decode(json_out.read_bytes(), type=SqlSpecMicroReport)
    assert report.all_passed is True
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

    report = msgspec.json.decode(json_out.read_bytes(), type=SqlSpecMicroReport)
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
