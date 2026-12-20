"""Schema validation tests for pre-optimization release and free-threaded benchmark baselines."""

import argparse
import json
import math
import os
from pathlib import Path
from typing import Final

import msgspec
import pytest
from tools.benchmarks.adapters.base import format_adapter_report_bytes, parse_adapter_report_bytes
from tools.benchmarks.baseline import (
    BaselineRecord,
    check_command,
    compare_baselines,
    compare_supplemental,
    find_criterion_estimates,
)

REPO_ROOT: Final[Path] = Path(__file__).resolve().parents[4]
BASELINES_DIR: Final[Path] = REPO_ROOT / "tools" / "benchmarks" / "baselines"
BASELINE_NAME: Final[str] = "pre-perf-20261219"
CORE_BASELINE_PATH: Final[Path] = BASELINES_DIR / f"{BASELINE_NAME}.json"
SUBDIR_BASELINES_PATH: Final[Path] = BASELINES_DIR / BASELINE_NAME

REQUIRED_ADAPTER_REPORTS: Final[tuple[tuple[str, str, str], ...]] = (
    ("sql-sqlite.json", "sql", "sqlite"),
    ("sql-duckdb.json", "sql", "duckdb"),
    ("sql-sqlspec-sqlite.json", "orm", "sqlspec:sqlite"),
    ("storage-memory.json", "storage", "memory"),
    ("storage-local.json", "storage", "local"),
)


def _assert_positive_finite_mapping(mapping: dict[str, float], label: str) -> None:
    """Assert that a metric dictionary is non-empty and contains only positive finite floats."""
    assert mapping, f"{label} must not be empty"
    for metric_name, value in mapping.items():
        assert isinstance(value, (int, float)), f"{label}[{metric_name!r}] must be numeric"
        assert math.isfinite(value), f"{label}[{metric_name!r}] must be finite (got {value!r})"
        assert value > 0.0, f"{label}[{metric_name!r}] must be > 0 (got {value!r})"


def test_core_baseline_schema_and_self_comparison() -> None:
    """Validate pre-perf-20261219.json decodes into BaselineRecord with finite metrics and zero self-regression."""
    assert CORE_BASELINE_PATH.is_file(), f"Missing core baseline artifact: {CORE_BASELINE_PATH}"
    assert (BASELINES_DIR / "pre-refactor.json").is_file(), "Existing pre-refactor.json must remain intact"

    raw = json.loads(CORE_BASELINE_PATH.read_text(encoding="utf-8"))
    record = msgspec.convert(raw, BaselineRecord)

    assert record.name == BASELINE_NAME
    assert record.commit
    assert record.commit != "unknown"
    assert record.timestamp

    _assert_positive_finite_mapping(record.criterion_ns_per_iter, "criterion_ns_per_iter")
    _assert_positive_finite_mapping(record.micro_ops_per_sec, "micro_ops_per_sec")
    _assert_positive_finite_mapping(record.micro_p99_ns, "micro_p99_ns")
    _assert_positive_finite_mapping(record.import_ms, "import_ms")

    assert compare_baselines(record, record) == []


@pytest.mark.parametrize(("filename", "expected_category", "expected_engine"), REQUIRED_ADAPTER_REPORTS)
def test_embedded_adapter_baseline_reports(
    filename: str,
    expected_category: str,
    expected_engine: str,
) -> None:
    """Validate every embedded SQL and Storage adapter baseline report against the v1 schema."""
    report_path = SUBDIR_BASELINES_PATH / filename
    assert report_path.is_file(), f"Missing adapter baseline artifact: {report_path}"

    report = parse_adapter_report_bytes(report_path.read_bytes())

    assert report.schema_version == 1
    assert report.category == expected_category
    assert report.engine == expected_engine
    assert report.cases, f"{filename} must contain at least one measured case"

    for entry in report.cases:
        assert entry.iterations > 0
        assert math.isfinite(entry.median_ms) and entry.median_ms > 0.0
        assert math.isfinite(entry.p99_ms) and entry.p99_ms > 0.0
        assert math.isfinite(entry.ops_per_sec) and entry.ops_per_sec > 0.0


def test_optional_cache_resp_report_if_present() -> None:
    """Validate cache-resp.json when a live broker was available during baseline capture."""
    cache_path = SUBDIR_BASELINES_PATH / "cache-resp.json"
    if not cache_path.is_file():
        return

    report = parse_adapter_report_bytes(cache_path.read_bytes())
    assert report.schema_version == 1
    assert report.category == "cache"
    assert report.cases
    for entry in report.cases:
        assert math.isfinite(entry.median_ms) and entry.median_ms > 0.0
        assert math.isfinite(entry.p99_ms) and entry.p99_ms > 0.0
        assert math.isfinite(entry.ops_per_sec) and entry.ops_per_sec > 0.0


def test_free_threaded_baseline_summary() -> None:
    """Validate ft-summary.json records free-threaded Python metadata and finite E2E throughput."""
    summary_path = SUBDIR_BASELINES_PATH / "ft-summary.json"
    assert summary_path.is_file(), f"Missing free-threaded summary artifact: {summary_path}"

    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert isinstance(summary, dict)
    assert isinstance(summary.get("commit"), str) and summary["commit"]
    assert isinstance(summary.get("python_version"), str) and summary["python_version"]
    assert summary.get("gil_enabled") is False
    assert isinstance(summary.get("host"), str) and summary["host"]
    assert isinstance(summary.get("cache_resp_status"), str) and summary["cache_resp_status"]

    e2e_results = summary.get("e2e_results")
    assert isinstance(e2e_results, list) and e2e_results
    for entry in e2e_results:
        assert isinstance(entry, dict)
        assert entry.get("gil_enabled") is False
        rps = entry.get("rps")
        p99_s = entry.get("latency_p99_s")
        assert isinstance(rps, (int, float)) and math.isfinite(rps) and rps > 0.0
        assert isinstance(p99_s, (int, float)) and math.isfinite(p99_s) and p99_s > 0.0
        assert entry.get("errors") == 0


def test_missing_invalid_and_incompatible_results_fail() -> None:
    """Reject incomplete runs even when all remaining measurements match."""
    record = msgspec.json.decode(CORE_BASELINE_PATH.read_bytes(), type=BaselineRecord)
    for value in (0.0, -1.0, math.inf, math.nan):
        invalid = dict.fromkeys(record.micro_ops_per_sec, value)
        assert compare_baselines(record, msgspec.structs.replace(record, micro_ops_per_sec=invalid))
    assert compare_baselines(record, msgspec.structs.replace(record, import_ms={}))
    assert compare_baselines(record, msgspec.structs.replace(record, micro_iterations=1))


def test_stale_criterion_estimate_is_excluded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Only consume estimates from the current Criterion invocation."""
    monkeypatch.delenv("CARGO_TARGET_DIR", raising=False)
    target = tmp_path / "src/rs/target"
    estimate = target / "criterion/case/new/estimates.json"
    estimate.parent.mkdir(parents=True)
    estimate.write_text('{"median":{"point_estimate":1}}')
    assert find_criterion_estimates(tmp_path) == {}
    os.utime(estimate, (1, 1))
    (target / ".criterion-start").touch()
    assert find_criterion_estimates(tmp_path) == {}
    estimate.touch()
    assert find_criterion_estimates(tmp_path) == {"case": 1.0}


def test_supplemental_reports_require_all_cases(tmp_path: Path) -> None:
    """Include independent adapter and GIL-disabled reports in the gate."""
    assert not compare_supplemental(SUBDIR_BASELINES_PATH, SUBDIR_BASELINES_PATH)
    assert compare_supplemental(SUBDIR_BASELINES_PATH, tmp_path)
    assert compare_supplemental(SUBDIR_BASELINES_PATH, SUBDIR_BASELINES_PATH, commit="other")
    assert compare_supplemental(tmp_path, SUBDIR_BASELINES_PATH)


def test_offline_check_rejects_reused_report(tmp_path: Path) -> None:
    """Reject identical input even for a baseline without supplemental reports."""
    directory = tmp_path / "tools/benchmarks/baselines"
    directory.mkdir(parents=True)
    report = directory / "ordinary.json"
    report.write_bytes(CORE_BASELINE_PATH.read_bytes())
    assert check_command(argparse.Namespace(baseline="ordinary", current=str(report)), tmp_path) == 1


def test_adapter_roundtrip_preserves_measurement_revision() -> None:
    """Loading old reports cannot attribute their measurements to this checkout."""
    historic = parse_adapter_report_bytes((SUBDIR_BASELINES_PATH / "sql-sqlite.json").read_bytes())
    assert historic.commit is None
    for report in (historic, msgspec.structs.replace(historic, commit="original")):
        assert parse_adapter_report_bytes(format_adapter_report_bytes(report)) == report
