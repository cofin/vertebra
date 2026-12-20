"""Unit tests for polyglot Python JSON and Rust LCOV coverage threshold gates."""

from pathlib import Path

import pytest
import tools.scripts.check_coverage_thresholds as coverage_thresholds
from tools.scripts.check_coverage_thresholds import (
    CrateCoverage,
    StrictPathRule,
    _extract_crate_name,
    build_parser,
    evaluate_python_coverage,
    evaluate_rust_lcov,
    main,
    parse_rust_lcov,
    parse_threshold_spec,
)

from vertebra.utils.serializers import encode_json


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
    target.write_text(encode_json(payload), encoding="utf-8")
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
        "LF:10\n"
        "LH:9\n"
        "end_of_record\n"
        "SF:src/rs/vertebra-http/src/router.rs\n"
        "DA:1,1\n"
        "DA:2,1\n"
        "DA:3,1\n"
        "DA:4,0\n"
        "end_of_record\n"
        "SF:src/rs/vertebra-redis/src/lib.rs\n"
        "DA:1,0\n"
        "DA:2,0\n"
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
            "--crate-min-line",
            "vertebra-redis:0",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 0
    assert captured.err == ""
    assert "rust crate vertebra-core: 90.00%" in captured.out
    assert "rust crate vertebra-http: 75.00%" in captured.out
    assert "rust crate vertebra-redis: 0.00%" in captured.out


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
        ("SF:src/rs/vertebra-core/src/lib.rs\nLF:5\nend_of_record\n", "Incomplete LCOV LF/LH summary"),
        ("SF:src/rs/vertebra-core/src/lib.rs\nLH:2\nend_of_record\n", "Incomplete LCOV LF/LH summary"),
        ("SF:src/rs/vertebra-core/src/lib.rs\nLF:0\nLH:0\nend_of_record\n", "no measurable line coverage records"),
        (
            (
                "SF:/workspace/src/rs/vertebra-test-support/src/lib.rs\nDA:1,1\nend_of_record\n"
                "SF:/workspace/src/rs/target/llvm-cov-target/debug/build/x/out/gen.rs\nDA:1,1\nend_of_record\n"
            ),
            "no measurable line coverage records",
        ),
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


@pytest.mark.parametrize("raw_pct", ["nan", "NaN", "inf", "-inf", "-0.1", "-10", "100.1", "120"])
def test_parse_threshold_spec_rejects_non_finite_and_out_of_range(raw_pct: str) -> None:
    """Reject NaN, infinity, and out-of-range percentages in ``target:pct`` specs."""
    with pytest.raises(ValueError, match="between 0 and 100"):
        parse_threshold_spec(f"vertebra-core:{raw_pct}")


@pytest.mark.parametrize(("raw_pct", "expected"), [("0", 0.0), ("0.0", 0.0), ("71", 71.0), ("100", 100.0)])
def test_parse_threshold_spec_accepts_boundary_percentages(raw_pct: str, expected: float) -> None:
    """Accept finite boundary thresholds from 0 through 100 inclusive."""
    assert parse_threshold_spec(f"vertebra-redis:{raw_pct}") == ("vertebra-redis", expected)


@pytest.mark.parametrize("flag", ["--min-line", "--min-branch", "--min-crate-line"])
@pytest.mark.parametrize("raw_value", ["nan", "inf", "-inf", "-1", "100.5"])
def test_cli_rejects_invalid_threshold_flags(flag: str, raw_value: str) -> None:
    """Reject non-finite and out-of-range values on every numeric CLI threshold flag."""
    parser = build_parser()
    with pytest.raises(SystemExit) as exc_info:
        parser.parse_args([f"{flag}={raw_value}"])
    assert exc_info.value.code == 2


@pytest.mark.parametrize("bad_value", [float("nan"), float("inf"), float("-inf"), -0.5, 101.0])
def test_evaluators_reject_invalid_numeric_thresholds(tmp_path: Path, bad_value: float) -> None:
    """Reject non-finite and out-of-range thresholds passed directly to evaluator functions."""
    cov_json = _write_python_coverage_json(tmp_path)
    assert not evaluate_python_coverage(cov_json, min_line=bad_value, min_branch=71.0).passed
    assert not evaluate_python_coverage(cov_json, min_line=85.0, min_branch=bad_value).passed
    assert not evaluate_python_coverage(
        cov_json,
        min_line=85.0,
        min_branch=71.0,
        strict_paths=(StrictPathRule(path="src/py/vertebra/extensions/sqlspec/native.py", min_line=bad_value),),
    ).passed

    lcov = tmp_path / "lcov.info"
    lcov.write_text("SF:src/rs/vertebra-core/src/lib.rs\nDA:1,1\nend_of_record\n", encoding="utf-8")
    assert not evaluate_rust_lcov(lcov, min_crate_line=bad_value).passed
    assert not evaluate_rust_lcov(lcov, min_crate_line=70.0, crate_overrides={"vertebra-core": bad_value}).passed


@pytest.mark.parametrize(
    ("covered_branches", "expected_exit"),
    [
        (142, 0),
        (141, 1),
    ],
    ids=["at_71_percent_passes", "below_71_percent_fails"],
)
def test_cli_default_min_branch_is_71(tmp_path: Path, covered_branches: int, expected_exit: int) -> None:
    """Default ``--min-branch`` enforces a 71.0% branch floor."""
    cov_json = _write_python_coverage_json(tmp_path, covered_branches=covered_branches, num_branches=200)
    assert main(["--python-json", str(cov_json)]) == expected_exit


@pytest.mark.parametrize(
    ("covered_lines", "num_statements", "covered_branches", "num_branches", "expected_fragment"),
    [
        (1001, 1000, 160, 200, "'covered_lines' (1001) > 'num_statements' (1000)"),
        (900, 1000, 201, 200, "'covered_branches' (201) > 'num_branches' (200)"),
        (-1, 1000, 160, 200, "Invalid or missing integer field 'covered_lines'"),
        (10, -5, 160, 200, "Invalid or missing integer field 'num_statements'"),
        (900, 1000, -2, 200, "Invalid or missing integer field 'covered_branches'"),
        (900, 1000, 0, -1, "Invalid or missing integer field 'num_branches'"),
    ],
)
def test_python_threshold_gate_rejects_invalid_total_counts(
    tmp_path: Path,
    covered_lines: int,
    num_statements: int,
    covered_branches: int,
    num_branches: int,
    expected_fragment: str,
) -> None:
    """Reject negative counts and ``covered > total`` in Python coverage totals."""
    cov_json = _write_python_coverage_json(
        tmp_path,
        covered_lines=covered_lines,
        num_statements=num_statements,
        covered_branches=covered_branches,
        num_branches=num_branches,
    )
    report = evaluate_python_coverage(cov_json, min_line=85.0, min_branch=71.0)
    assert not report.passed
    assert expected_fragment in report.failure_lines[0]


@pytest.mark.parametrize(
    ("file_counts", "expected_fragment"),
    [
        ((105, 100), "'covered_lines' (105) > 'num_statements' (100)"),
        ((-1, 100), "Invalid or missing integer field 'covered_lines'"),
        ((50, -1), "Invalid or missing integer field 'num_statements'"),
    ],
)
def test_python_threshold_gate_rejects_invalid_strict_file_counts(
    tmp_path: Path,
    file_counts: tuple[int, int],
    expected_fragment: str,
) -> None:
    """Reject negative counts and ``covered > total`` inside strict-path file summaries."""
    cov_json = _write_python_coverage_json(
        tmp_path,
        files={
            "src/py/vertebra/extensions/sqlspec/driver/base.py": file_counts,
            "src/py/vertebra/extensions/sqlspec/driver/sync.py": (95, 100),
        },
    )
    report = evaluate_python_coverage(
        cov_json,
        min_line=85.0,
        min_branch=71.0,
        strict_paths=(StrictPathRule(path="src/py/vertebra/extensions/sqlspec/driver", min_line=90.0),),
    )
    assert not report.passed
    assert any(expected_fragment in line for line in report.failure_lines)


@pytest.mark.parametrize(
    ("source_file", "expected_crate"),
    [
        ("/home/runner/work/vertebra/vertebra/src/rs/vertebra-core/src/lib.rs", "vertebra-core"),
        ("src/rs/vertebra-http/src/config/mod.rs", "vertebra-http"),
        (r"D:\a\vertebra\vertebra\src\rs\vertebra-postgres\src\wire.rs", "vertebra-postgres"),
        ("/workspace/src/rs/target/llvm-cov-target/debug/build/vertebra-http-123/out/proto.rs", None),
        ("/workspace/src/rs/target/debug/src/rs/vertebra-core/src/lib.rs", None),
        ("/workspace/src/rs/vertebra-test-support/src/lib.rs", None),
        ("/workspace/src/rs/vertebra-core/tests/it.rs", None),
        ("/workspace/src/rs/vertebra-http/src/tests/helpers.rs", None),
        ("/workspace/src/rs/vertebra-http/src/config/tests/mod.rs", None),
        ("/workspace/src/rs/vertebra-core/benches/spsc.rs", None),
        ("/workspace/src/rs/vertebra-core/build.rs", None),
        ("/workspace/src/rs/other-crate/src/lib.rs", None),
        ("/home/runner/.cargo/registry/src/index.crates.io/tokio-1.0/src/lib.rs", None),
    ],
)
def test_extract_crate_name_filters_non_production_paths(source_file: str, expected_crate: str | None) -> None:
    """Count only ``src/rs/vertebra-*/src/...`` production files excluding target, test-support, and tests."""
    assert _extract_crate_name(source_file) == expected_crate


def test_parse_rust_lcov_deduplicates_da_and_does_not_mix_lf_lh(tmp_path: Path) -> None:
    """Prefer ``DA:`` over ``LF:``/``LH:`` and take max hit count per ``(file, line)`` across duplicates."""
    lcov = tmp_path / "lcov.info"
    lcov.write_text(
        "SF:/workspace/src/rs/vertebra-core/src/lib.rs\n"
        "DA:1,0\n"
        "DA:1,3\n"
        "DA:2,0\n"
        "LF:100\n"
        "LH:10\n"
        "end_of_record\n"
        "SF:/workspace/src/rs/vertebra-core/src/lib.rs\n"
        "DA:1,0\n"
        "DA:2,2\n"
        "DA:3,0\n"
        "LF:50\n"
        "end_of_record\n"
        "SF:/workspace/src/rs/vertebra-core/src/lib.rs\n"
        "LF:99\n"
        "LH:99\n"
        "end_of_record\n"
        "SF:/workspace/src/rs/vertebra-core/src/summary.rs\n"
        "LF:10\n"
        "LH:4\n"
        "end_of_record\n"
        "SF:/workspace/src/rs/vertebra-core/src/summary.rs\n"
        "LF:10\n"
        "LH:7\n"
        "end_of_record\n"
        "SF:/workspace/src/rs/target/llvm-cov-target/debug/build/out.rs\n"
        "DA:1,0\n"
        "end_of_record\n"
        "SF:/workspace/src/rs/vertebra-test-support/src/lib.rs\n"
        "DA:1,0\n"
        "end_of_record\n"
        "SF:/workspace/src/rs/vertebra-core/tests/it.rs\n"
        "DA:1,0\n"
        "end_of_record\n",
        encoding="utf-8",
    )

    parsed = parse_rust_lcov(lcov)
    assert parsed == {
        "vertebra-core": CrateCoverage(crate="vertebra-core", lines_hit=9, lines_found=13),
    }


def test_evaluate_rust_lcov_rejects_unknown_crate_override(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fail when ``--crate-min-line`` references a crate absent from the parsed LCOV report."""
    lcov = tmp_path / "lcov.info"
    lcov.write_text("SF:src/rs/vertebra-core/src/lib.rs\nDA:1,1\nend_of_record\n", encoding="utf-8")

    exit_code = main(
        [
            "--rust-lcov",
            str(lcov),
            "--min-crate-line",
            "70",
            "--crate-min-line",
            "vertebra-missing:50",
        ]
    )
    captured = capsys.readouterr()
    assert exit_code == 1
    assert "Unknown Rust crate 'vertebra-missing'" in captured.err


@pytest.mark.parametrize(
    "parsed_crates",
    [
        {},
        {"vertebra-core": CrateCoverage(crate="vertebra-core", lines_hit=0, lines_found=0)},
    ],
    ids=["no_crates", "zero_lines_found"],
)
def test_evaluate_rust_lcov_fails_when_no_measurable_lines(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    parsed_crates: dict[str, CrateCoverage],
) -> None:
    """Fail closed when ``parse_rust_lcov`` yields no crates or zero total lines found."""
    monkeypatch.setattr(coverage_thresholds, "parse_rust_lcov", lambda _path: parsed_crates)
    report = evaluate_rust_lcov(tmp_path / "lcov.info", min_crate_line=70.0)
    assert not report.passed
    assert "no measurable line coverage records" in report.failure_lines[0]
