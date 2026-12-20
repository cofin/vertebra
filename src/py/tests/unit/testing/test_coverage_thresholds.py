"""Unit tests for polyglot Python JSON and Rust LCOV coverage threshold gates."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest
from tools.scripts.check_coverage_thresholds import (
    StrictPathRule,
    evaluate_python_coverage,
    evaluate_rust_lcov,
    main,
    parse_threshold_spec,
)

if TYPE_CHECKING:
    from pathlib import Path


def _write_python_coverage_json(
    tmp_path: Path,
    *,
    covered_lines: int = 900,
    num_statements: int = 1000,
    covered_branches: int = 160,
    num_branches: int = 200,
    files: dict[str, tuple[int, int]] | None = None,
) -> Path:
    """Write a synthetic coverage.py JSON artifact to ``tmp_path``."""
    file_entries = files or {
        "src/py/vertebra/extensions/sqlspec/driver/base.py": (95, 100),
        "src/py/vertebra/extensions/sqlspec/driver/sync.py": (92, 100),
        "src/py/vertebra/extensions/sqlspec/native.py": (91, 100),
    }
    payload = {
        "meta": {"version": "7.6.0", "branch_coverage": True},
        "files": {
            file_path: {
                "summary": {
                    "covered_lines": cov,
                    "num_statements": total,
                }
            }
            for file_path, (cov, total) in file_entries.items()
        },
        "totals": {
            "covered_lines": covered_lines,
            "num_statements": num_statements,
            "covered_branches": covered_branches,
            "num_branches": num_branches,
        },
    }
    target = tmp_path / "coverage.json"
    target.write_text(json.dumps(payload), encoding="utf-8")
    return target


def test_python_threshold_gate_passes_and_reports_percentages(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cov_json = _write_python_coverage_json(tmp_path)

    exit_code = main(
        [
            "--python-json",
            str(cov_json),
            "--min-line",
            "85",
            "--min-branch",
            "75",
            "--strict-path",
            "src/py/vertebra/extensions/sqlspec/driver:90",
            "--strict-path",
            "src/py/vertebra/extensions/sqlspec/native.py:90",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 0
    assert captured.err == ""
    assert "python global line: 90.00%" in captured.out
    assert "python global branch: 80.00%" in captured.out
    assert "python strict src/py/vertebra/extensions/sqlspec/driver: 93.50%" in captured.out
    assert "python strict src/py/vertebra/extensions/sqlspec/native.py: 91.00%" in captured.out


def test_python_threshold_gate_fails_on_low_branch_coverage(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cov_json = _write_python_coverage_json(tmp_path, covered_branches=140, num_branches=200)

    exit_code = main(
        [
            "--python-json",
            str(cov_json),
            "--min-line",
            "85",
            "--min-branch",
            "75",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 1
    assert "branch coverage 70.00%" in captured.err
    assert "75.00%" in captured.err


def test_python_threshold_gate_fails_on_strict_sqlspec_path(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cov_json = _write_python_coverage_json(
        tmp_path,
        files={
            "src/py/vertebra/extensions/sqlspec/driver/base.py": (80, 100),
            "src/py/vertebra/extensions/sqlspec/native.py": (95, 100),
        },
    )

    exit_code = main(
        [
            "--python-json",
            str(cov_json),
            "--min-line",
            "85",
            "--min-branch",
            "75",
            "--strict-path",
            "src/py/vertebra/extensions/sqlspec/driver:90",
            "--strict-path",
            "src/py/vertebra/extensions/sqlspec/native.py:90",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 1
    assert "src/py/vertebra/extensions/sqlspec/driver" in captured.err
    assert "80.00%" in captured.err


def test_python_threshold_gate_fails_on_missing_or_malformed_json(tmp_path: Path) -> None:
    missing_report = evaluate_python_coverage(
        tmp_path / "missing.json",
        min_line=85.0,
        min_branch=75.0,
    )
    assert not missing_report.passed
    assert "not found" in missing_report.failure_lines[0]

    broken = tmp_path / "broken.json"
    broken.write_text("{not-json", encoding="utf-8")
    broken_report = evaluate_python_coverage(broken, min_line=85.0, min_branch=75.0)
    assert not broken_report.passed
    assert "Failed to parse" in broken_report.failure_lines[0]

    unmatched_cov = _write_python_coverage_json(tmp_path)
    unmatched_report = evaluate_python_coverage(
        unmatched_cov,
        min_line=85.0,
        min_branch=75.0,
        strict_paths=(StrictPathRule(path="src/py/vertebra/nonexistent", min_line=90.0),),
    )
    assert not unmatched_report.passed
    assert "matched no measurable" in unmatched_report.failure_lines[0]


def test_rust_lcov_gate_passes_and_supports_crate_overrides(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    lcov = tmp_path / "lcov.info"
    lcov.write_text(
        "TN:\n"
        "SF:/workspace/src/rs/vertebra-core/src/lib.rs\n"
        "DA:1,1\n"
        "DA:2,1\n"
        "LF:10\n"
        "LH:9\n"
        "end_of_record\n"
        "SF:src/rs/vertebra-http/src/router.rs\n"
        "DA:1,1\n"
        "DA:2,1\n"
        "DA:3,1\n"
        "DA:4,0\n"
        "end_of_record\n",
        encoding="utf-8",
    )

    exit_code = main(
        [
            "--rust-lcov",
            str(lcov),
            "--min-crate-line",
            "70",
            "--crate-min-line",
            "vertebra-core:85",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 0
    assert captured.err == ""
    assert "rust crate vertebra-core: 90.00%" in captured.out
    assert "rust crate vertebra-http: 75.00%" in captured.out


def test_rust_lcov_gate_fails_when_crate_below_floor(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    lcov = tmp_path / "lcov.info"
    lcov.write_text(
        "SF:/workspace/src/rs/vertebra-core/src/lib.rs\n"
        "LF:10\n"
        "LH:9\n"
        "end_of_record\n"
        "SF:/workspace/src/rs/vertebra-http/src/server.rs\n"
        "LF:10\n"
        "LH:5\n"
        "end_of_record\n",
        encoding="utf-8",
    )

    exit_code = main(["--rust-lcov", str(lcov), "--min-crate-line", "70"])

    captured = capsys.readouterr()
    assert exit_code == 1
    assert "vertebra-http" in captured.err
    assert "50.00%" in captured.err


@pytest.mark.parametrize(
    ("content", "expected_fragment"),
    [
        ("", "no measurable line coverage records"),
        ("GARBAGE:123\n", "Unrecognized LCOV directive"),
        ("SF:src/rs/vertebra-core/src/lib.rs\nLF:5\nLH:4\n", "missing 'end_of_record'"),
        ("SF:src/rs/vertebra-core/src/lib.rs\nLF:2\nLH:5\nend_of_record\n", "LH (5) > LF (2)"),
    ],
)
def test_rust_lcov_gate_rejects_empty_and_malformed_inputs(
    tmp_path: Path,
    content: str,
    expected_fragment: str,
) -> None:
    lcov = tmp_path / "bad.info"
    lcov.write_text(content, encoding="utf-8")

    report = evaluate_rust_lcov(lcov, min_crate_line=70.0)
    assert not report.passed
    assert expected_fragment in report.failure_lines[0]


def test_rust_lcov_missing_file_fails_cleanly(tmp_path: Path) -> None:
    report = evaluate_rust_lcov(tmp_path / "absent.info", min_crate_line=70.0)
    assert not report.passed
    assert "not found" in report.failure_lines[0]


def test_cli_validation_rejects_missing_inputs_and_bad_specs(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 1
    assert "specify at least one" in capsys.readouterr().err

    with pytest.raises(ValueError, match="expected '<target>:<percentage>'"):
        parse_threshold_spec("no_colon")

    with pytest.raises(ValueError, match="between 0 and 100"):
        parse_threshold_spec("src/py/vertebra:120")
