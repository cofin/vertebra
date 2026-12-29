"""Schema validation and comparator tests for benchmark baseline artifacts."""

import argparse
import asyncio
import importlib
import importlib.util
import logging
import math
import os
import signal
import socket
import struct
import subprocess
import sys
import sysconfig
import threading
import time
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Final

import msgspec
import pytest
from tools.benchmarks import baseline as baseline_mod
from tools.benchmarks import micro as micro_mod
from tools.benchmarks.adapters.base import (
    AdapterBenchmarkCase,
    AdapterBenchmarkReport,
    format_adapter_report_bytes,
    parse_adapter_report_bytes,
)
from tools.benchmarks.apps import _data_backend as data_backend_mod
from tools.benchmarks.apps import data_native as data_native_mod
from tools.benchmarks.apps.data_native import create_native_data_app
from tools.benchmarks.apps.db import postgres as bench_postgres_mod
from tools.benchmarks.apps.vertebra_app import native_app as bench_native_app
from tools.benchmarks.baseline import (
    DEFAULT_BUILD_PROFILE,
    DEFAULT_LATENCY_THRESHOLD_PCT,
    DEFAULT_THROUGHPUT_THRESHOLD_PCT,
    BaselineRecord,
    FreeThreadedSummary,
    check_command,
    compare_baselines,
    compare_supplemental,
    find_criterion_estimates,
    find_unbaselined_metrics,
    record_command,
)
from tools.benchmarks.revision import get_git_commit
from tools.benchmarks.scenarios import SCENARIOS
from tools.benchmarks.targets import ALL_TARGETS

from vertebra._vertebra import TestResponseSink as NativeSink
from vertebra._vertebra import drive_native_batch, init_transport
from vertebra.utils.serializers import decode_json, encode_json_bytes, format_json

REPO_ROOT: Final[Path] = Path(__file__).resolve().parents[4]
BASELINES_DIR: Final[Path] = REPO_ROOT / "tools" / "benchmarks" / "baselines"
BASELINE_NAME: Final[str] = "pre-perf-20261219"
CORE_BASELINE_PATH: Final[Path] = BASELINES_DIR / f"{BASELINE_NAME}.json"
SUBDIR_BASELINES_PATH: Final[Path] = BASELINES_DIR / BASELINE_NAME
CANDIDATE_TIMESTAMP: Final[str] = "2026-12-21T00:00:00Z"

REQUIRED_ADAPTER_REPORTS: Final[tuple[tuple[str, str, str], ...]] = (
    ("sql-sqlite.json", "sql", "sqlite"),
    ("sql-duckdb.json", "sql", "duckdb"),
    ("sql-sqlspec-sqlite.json", "orm", "sqlspec:sqlite"),
    ("storage-memory.json", "storage", "memory"),
    ("storage-local.json", "storage", "local"),
)


def _assert_positive_finite_mapping(mapping: dict[str, float], label: str) -> None:
    """Assert that a metric dictionary is non-empty and contains only positive finite numbers."""
    assert mapping, f"{label} must not be empty"
    for metric_name, value in mapping.items():
        assert type(value) in (int, float), f"{label}[{metric_name!r}] must be numeric"
        assert math.isfinite(value), f"{label}[{metric_name!r}] must be finite (got {value!r})"
        assert value > 0.0, f"{label}[{metric_name!r}] must be > 0 (got {value!r})"


def _load_core_baseline() -> BaselineRecord:
    return decode_json(CORE_BASELINE_PATH.read_bytes(), type=BaselineRecord)


def _with_provenance(record: BaselineRecord) -> BaselineRecord:
    return msgspec.structs.replace(
        record,
        host="Linux-6.12 x86_64",
        platform="Linux",
        arch="x86_64",
        python_version="3.12.13",
        rustc_version="rustc 1.92.0",
        build_profile="release",
    )


def _check_args(
    *,
    baseline: str,
    current: str | None,
    iterations: int = 1000,
    allow_unbaselined: bool = False,
    require_supplemental: bool = False,
) -> argparse.Namespace:
    return argparse.Namespace(
        baseline=baseline,
        current=current,
        iterations=iterations,
        build_profile=DEFAULT_BUILD_PROFILE,
        throughput_threshold_pct=DEFAULT_THROUGHPUT_THRESHOLD_PCT,
        latency_threshold_pct=DEFAULT_LATENCY_THRESHOLD_PCT,
        allow_unbaselined=allow_unbaselined,
        require_supplemental=require_supplemental,
    )


def _write_fresh_supplemental(
    source: Path,
    dest: Path,
    *,
    commit: str | None = "candidate-sha",
    timestamp: str = CANDIDATE_TIMESTAMP,
) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    for path in sorted(source.glob("*.json")):
        payload: dict[str, Any] = decode_json(path.read_bytes())
        ts_key = "timestamp" if path.name == "ft-summary.json" else "generated_at"
        payload[ts_key] = timestamp
        if commit is None:
            payload.pop("commit", None)
        else:
            payload["commit"] = commit
        (dest / path.name).write_bytes(encode_json_bytes(payload))


def test_core_baseline_schema_and_self_comparison() -> None:
    """Validate pre-perf-20261219.json decodes into BaselineRecord with finite metrics and zero self-regression."""
    assert CORE_BASELINE_PATH.is_file(), f"Missing core baseline artifact: {CORE_BASELINE_PATH}"
    assert (BASELINES_DIR / "pre-refactor.json").is_file(), "Existing pre-refactor.json must remain intact"

    record = _load_core_baseline()

    assert record.name == BASELINE_NAME
    assert record.commit == "924529de8dd97986a500e6a7af74a568a3cd7f91"
    assert record.timestamp == "2026-12-20T01:01:35Z"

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


def test_cache_resp_artifact_matches_summary_status() -> None:
    """Fail loudly when cache-resp.json presence disagrees with ft-summary.json cache_resp_status."""
    summary = decode_json((SUBDIR_BASELINES_PATH / "ft-summary.json").read_bytes(), type=FreeThreadedSummary)
    cache_path = SUBDIR_BASELINES_PATH / "cache-resp.json"
    if summary.cache_resp_status == "skipped_no_broker":
        assert not cache_path.exists(), "cache-resp.json exists while cache_resp_status is skipped_no_broker"
    else:
        assert cache_path.is_file(), f"Expected cache-resp.json for status {summary.cache_resp_status!r}"
        report = parse_adapter_report_bytes(cache_path.read_bytes())
        assert report.schema_version == 1
        assert report.category == "cache"
        assert report.cases


def test_cache_resp_report_schema_roundtrip() -> None:
    """Validate cache-category adapter report parsing and positive finite metric checks."""
    sample = AdapterBenchmarkReport(
        schema_version=1,
        category="cache",
        engine="valkey",
        generated_at=CANDIDATE_TIMESTAMP,
        target_redacted="valkey://127.0.0.1:6379",
        gil_enabled=True,
        commit="candidate-sha",
        cases=(
            AdapterBenchmarkCase(
                case="get_1",
                driver="vertebra-valkey-sync",
                category="cache",
                driver_mode="sync_blocking",
                iterations=100,
                median_ms=0.05,
                p99_ms=0.12,
                ops_per_sec=20_000.0,
                gil_enabled=True,
            ),
        ),
    )
    parsed = parse_adapter_report_bytes(format_adapter_report_bytes(sample))
    assert parsed == sample


def test_free_threaded_baseline_summary() -> None:
    """Validate ft-summary.json records free-threaded Python metadata and finite E2E throughput."""
    summary_path = SUBDIR_BASELINES_PATH / "ft-summary.json"
    assert summary_path.is_file(), f"Missing free-threaded summary artifact: {summary_path}"

    summary = decode_json(summary_path.read_bytes(), type=FreeThreadedSummary)
    assert summary.commit == "924529de8dd97986a500e6a7af74a568a3cd7f91"
    assert summary.python_version == "3.15.2"
    assert summary.ft_python == "3.15t"
    assert summary.gil_enabled is False
    assert summary.host == "macOS-27.3-arm64-arm-64bit-Mach-O arm64"
    assert summary.cache_resp_status == "skipped_no_broker"
    assert len(summary.e2e_results) == 4

    for entry in summary.e2e_results:
        assert entry.gil_enabled is False
        assert math.isfinite(entry.rps) and entry.rps > 0.0
        assert math.isfinite(entry.latency_p99_s) and entry.latency_p99_s > 0.0
        assert entry.errors == 0


@pytest.mark.parametrize("value", [0.0, -1.0, math.inf, math.nan, True, False])
def test_invalid_metric_values_fail(value: Any) -> None:
    """Reject zero, negative, non-finite, and boolean measurements in baseline comparisons."""
    record = _load_core_baseline()
    first_key = next(iter(record.micro_ops_per_sec))
    invalid = {**record.micro_ops_per_sec, first_key: value}
    assert compare_baselines(record, msgspec.structs.replace(record, micro_ops_per_sec=invalid)) == [
        f"Invalid measurement [micro_ops_per_sec] {first_key}"
    ]
    assert compare_baselines(msgspec.structs.replace(record, micro_ops_per_sec=invalid), record) == [
        f"Invalid measurement [micro_ops_per_sec] {first_key}"
    ]


def test_missing_and_incompatible_iterations_fail() -> None:
    """Reject missing metrics and mismatched iteration counts with exact failure strings."""
    record = _load_core_baseline()
    expected_missing = [f"Missing measurement [import_ms] {name}" for name in record.import_ms]
    assert compare_baselines(record, msgspec.structs.replace(record, import_ms={})) == expected_missing
    assert compare_baselines(record, msgspec.structs.replace(record, micro_iterations=1)) == [
        "Incompatible microbenchmark iteration counts"
    ]


@pytest.mark.parametrize("field", ["host", "platform", "arch", "python_version", "rustc_version", "build_profile"])
def test_provenance_mismatch_fails(field: str) -> None:
    """Reject baseline comparisons when any host, platform, toolchain, or profile field differs."""
    base = _with_provenance(_load_core_baseline())
    assert compare_baselines(base, base) == []
    changed = msgspec.structs.replace(base, **{field: "different"})
    failures = compare_baselines(base, changed)
    assert len(failures) == 1
    assert failures[0].startswith(f"Incompatible provenance [{field}]:")


def test_legacy_baseline_without_provenance_rejects_populated_candidate() -> None:
    """Prevent silent cross-machine comparison against a legacy baseline missing provenance."""
    legacy = _load_core_baseline()
    candidate = _with_provenance(legacy)
    failures = compare_baselines(legacy, candidate)
    assert len(failures) == 6
    assert all(item.startswith("Incompatible provenance [") for item in failures)


def test_unbaselined_metrics_flagged_unless_allowed() -> None:
    """Surface newly added Criterion benchmarks by default and allow opting in."""
    record = _load_core_baseline()
    expanded = msgspec.structs.replace(
        record,
        criterion_ns_per_iter={
            **record.criterion_ns_per_iter,
            "spsc_waiter_cost::0": 10.0,
            "spsc_waiter_cost::1": 12.0,
        },
    )
    expected = [
        "Unbaselined measurement [criterion_ns_per_iter] spsc_waiter_cost::0",
        "Unbaselined measurement [criterion_ns_per_iter] spsc_waiter_cost::1",
    ]
    assert find_unbaselined_metrics(record, expanded) == expected
    assert compare_baselines(record, expanded) == expected
    assert compare_baselines(record, expanded, allow_unbaselined=True) == []


def test_stale_criterion_estimate_is_excluded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Only consume estimates from the current Criterion invocation."""
    monkeypatch.delenv("CARGO_TARGET_DIR", raising=False)
    target = tmp_path / "src/rs/target"
    estimate = target / "criterion/case/new/estimates.json"
    estimate.parent.mkdir(parents=True)
    estimate.write_text('{"median":{"point_estimate":1}}', encoding="utf-8")
    assert find_criterion_estimates(tmp_path) == {}
    os.utime(estimate, (1, 1))
    (target / ".criterion-start").touch()
    assert find_criterion_estimates(tmp_path) == {}
    estimate.touch()
    assert find_criterion_estimates(tmp_path) == {"case": 1.0}


@pytest.mark.parametrize("relative", [False, True])
def test_criterion_estimates_honors_cargo_target_dir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    relative: bool,
) -> None:
    """Read both estimates and .criterion-start from CARGO_TARGET_DIR instead of src/rs/target."""
    default_target = tmp_path / "src/rs/target"
    default_target.mkdir(parents=True)
    (default_target / ".criterion-start").touch()

    custom_target = tmp_path / "custom-target"
    estimate = custom_target / "criterion/group/bench/new/estimates.json"
    estimate.parent.mkdir(parents=True)
    estimate.write_text('{"median":{"point_estimate":42.5}}', encoding="utf-8")

    monkeypatch.setenv("CARGO_TARGET_DIR", "custom-target" if relative else str(custom_target))
    assert find_criterion_estimates(tmp_path) == {}

    marker = custom_target / ".criterion-start"
    marker.touch()
    os.utime(marker, (10, 10))
    os.utime(estimate, (20, 20))
    assert find_criterion_estimates(tmp_path) == {"group::bench": 42.5}


@pytest.mark.skipif(sys.platform == "win32", reason="Windows forbids ':' in directory names")
def test_criterion_duplicate_name_raises(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail loudly on colliding Criterion benchmark names."""
    monkeypatch.delenv("CARGO_TARGET_DIR", raising=False)
    target = tmp_path / "src/rs/target"
    first = target / "criterion/a/b/new/estimates.json"
    second = target / "criterion/a::b/new/estimates.json"
    first.parent.mkdir(parents=True)
    second.parent.mkdir(parents=True)
    first.write_text('{"median":{"point_estimate":1.0}}', encoding="utf-8")
    second.write_text('{"median":{"point_estimate":2.0}}', encoding="utf-8")
    marker = target / ".criterion-start"
    marker.touch()
    os.utime(marker, (1, 1))
    with pytest.raises(ValueError, match="Duplicate Criterion benchmark name 'a::b'"):
        find_criterion_estimates(tmp_path)


def test_criterion_bool_estimate_raises(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail loudly on boolean Criterion point estimates."""
    monkeypatch.delenv("CARGO_TARGET_DIR", raising=False)
    target = tmp_path / "src/rs/target"
    first = target / "criterion/a/b/new/estimates.json"
    first.parent.mkdir(parents=True)
    first.write_text('{"median":{"point_estimate":true}}', encoding="utf-8")
    marker = target / ".criterion-start"
    marker.touch()
    os.utime(marker, (1, 1))
    with pytest.raises(ValueError, match="Invalid Criterion point_estimate for 'a::b'"):
        find_criterion_estimates(tmp_path)


def test_supplemental_reports_require_freshness_and_all_cases(tmp_path: Path) -> None:
    """Enforce freshness, commit identity (even when commit=None), and complete report inventory."""
    fresh = tmp_path / "fresh"
    _write_fresh_supplemental(SUBDIR_BASELINES_PATH, fresh, commit="candidate-sha")
    assert compare_supplemental(SUBDIR_BASELINES_PATH, fresh, commit="candidate-sha") == []
    assert compare_supplemental(SUBDIR_BASELINES_PATH, fresh) == []

    self_failures = compare_supplemental(SUBDIR_BASELINES_PATH, SUBDIR_BASELINES_PATH)
    assert len(self_failures) == 6
    assert all(item.startswith("Stale or mismatched report ") for item in self_failures)

    no_commit = tmp_path / "no-commit"
    _write_fresh_supplemental(SUBDIR_BASELINES_PATH, no_commit, commit=None)
    no_commit_failures = compare_supplemental(SUBDIR_BASELINES_PATH, no_commit)
    assert len(no_commit_failures) == 6
    assert any("missing candidate commit" in item for item in no_commit_failures)

    stale = tmp_path / "stale"
    _write_fresh_supplemental(SUBDIR_BASELINES_PATH, stale, commit="candidate-sha", timestamp="2020-01-01T00:00:00Z")
    stale_failures = compare_supplemental(SUBDIR_BASELINES_PATH, stale)
    assert len(stale_failures) == 6
    assert all("timestamp is not newer than reference" in item for item in stale_failures)

    empty = tmp_path / "empty"
    empty.mkdir()
    missing_failures = compare_supplemental(SUBDIR_BASELINES_PATH, empty, commit="candidate-sha")
    assert len(missing_failures) == 6
    assert all(item.startswith("Missing report ") for item in missing_failures)

    mismatch = compare_supplemental(SUBDIR_BASELINES_PATH, fresh, commit="other")
    assert len(mismatch) == 6
    assert all("does not match expected 'other'" in item for item in mismatch)

    assert compare_supplemental(empty, fresh) == [f"Missing reference reports in {empty}"]


def test_supplemental_manifest_thresholds_and_malformed_reports(tmp_path: Path) -> None:
    """Honor manifest.json inventory, custom thresholds, and explicit errors on missing keys."""
    ref = tmp_path / "custom-ref"
    cand = tmp_path / "custom-cand"
    ref.mkdir()
    cand.mkdir()
    sqlite_bytes = (SUBDIR_BASELINES_PATH / "sql-sqlite.json").read_bytes()
    (ref / "sql-sqlite.json").write_bytes(sqlite_bytes)
    _write_fresh_supplemental(ref, cand, commit="cand-1")

    default_failures = compare_supplemental(ref, cand, commit="cand-1")
    assert "Missing reference report ft-summary.json" in default_failures
    assert len(default_failures) == 5

    (ref / "manifest.json").write_bytes(encode_json_bytes({"required": ["sql-sqlite.json"]}))
    assert compare_supplemental(ref, cand, commit="cand-1") == []

    slowed: dict[str, Any] = decode_json((cand / "sql-sqlite.json").read_bytes())
    slowed["cases"][0]["ops_per_sec"] *= 0.96
    (cand / "sql-sqlite.json").write_bytes(encode_json_bytes(slowed))
    default_reg = compare_supplemental(ref, cand, commit="cand-1")
    assert len(default_reg) == 1
    assert "REGRESSION sql-sqlite.json" in default_reg[0]
    assert compare_supplemental(ref, cand, commit="cand-1", throughput_threshold_pct=-5.0) == []

    missing_ts: dict[str, Any] = decode_json(sqlite_bytes)
    missing_ts.pop("generated_at")
    (cand / "sql-sqlite.json").write_bytes(encode_json_bytes(missing_ts))
    ts_failures = compare_supplemental(ref, cand, commit="cand-1")
    assert len(ts_failures) == 1
    assert "Invalid report" in ts_failures[0] and "generated_at" in ts_failures[0]

    missing_key: dict[str, Any] = decode_json(sqlite_bytes)
    missing_key["cases"][0].pop("case")
    (cand / "sql-sqlite.json").write_bytes(encode_json_bytes(missing_key))
    key_failures = compare_supplemental(ref, cand, commit="cand-1")
    assert len(key_failures) == 1
    assert "Invalid report" in key_failures[0] and "case" in key_failures[0]


def test_offline_check_rejects_reused_and_missing_report(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Reject identical input and missing --current files cleanly without raising FileNotFoundError."""
    directory = tmp_path / "tools/benchmarks/baselines"
    directory.mkdir(parents=True)
    report = directory / "ordinary.json"
    report.write_bytes(CORE_BASELINE_PATH.read_bytes())

    assert check_command(_check_args(baseline="ordinary", current=str(report)), tmp_path) == 1
    assert "Expected a newer measurement from an independent candidate revision" in capsys.readouterr().err

    missing = tmp_path / "does-not-exist.json"
    assert check_command(_check_args(baseline="ordinary", current=str(missing)), tmp_path) == 1
    assert f"Current report file {missing} does not exist" in capsys.readouterr().err

    base = _load_core_baseline()
    expanded = msgspec.structs.replace(
        base,
        commit="new-sha",
        timestamp=CANDIDATE_TIMESTAMP,
        criterion_ns_per_iter={**base.criterion_ns_per_iter, "spsc_waiter_cost::0": 9.0},
    )
    expanded_path = tmp_path / "expanded.json"
    expanded_path.write_text(format_json(expanded) + "\n", encoding="utf-8")
    assert check_command(_check_args(baseline="ordinary", current=str(expanded_path)), tmp_path) == 1
    assert "Unbaselined measurement [criterion_ns_per_iter] spsc_waiter_cost::0" in capsys.readouterr().err
    assert (
        check_command(_check_args(baseline="ordinary", current=str(expanded_path), allow_unbaselined=True), tmp_path)
        == 0
    )
    assert "INFO Unbaselined measurement [criterion_ns_per_iter] spsc_waiter_cost::0" in capsys.readouterr().out


def test_record_command_rejects_non_finite_metrics(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Refuse to write NaN metrics that JSON encoding would otherwise turn into null."""
    base = _with_provenance(_load_core_baseline())
    first_key = next(iter(base.import_ms))
    bad = msgspec.structs.replace(base, import_ms={**base.import_ms, first_key: math.nan})
    monkeypatch.setattr(baseline_mod, "collect_baseline", lambda *_args, **_kwargs: bad)

    args = argparse.Namespace(name="bad", skip_e2e=True, iterations=1000, build_profile="release")
    assert record_command(args, tmp_path) == 1
    assert f"Invalid measurement [import_ms] {first_key}" in capsys.readouterr().err
    assert not (tmp_path / "tools/benchmarks/baselines/bad.json").exists()

    monkeypatch.setattr(baseline_mod, "collect_baseline", lambda *_args, **_kwargs: base)
    good_args = argparse.Namespace(name="good", skip_e2e=True, iterations=1000, build_profile="release")
    assert record_command(good_args, tmp_path) == 0
    written = decode_json((tmp_path / "tools/benchmarks/baselines/good.json").read_bytes(), type=BaselineRecord)
    assert written == base


@pytest.mark.parametrize("commit", [None, "original"])
def test_adapter_roundtrip_preserves_measurement_revision(commit: str | None) -> None:
    """Loading old reports cannot attribute their measurements to this checkout."""
    historic = parse_adapter_report_bytes((SUBDIR_BASELINES_PATH / "sql-sqlite.json").read_bytes())
    assert historic.commit is None
    report = historic if commit is None else msgspec.structs.replace(historic, commit=commit)
    assert parse_adapter_report_bytes(format_adapter_report_bytes(report)) == report


def test_get_git_commit_marks_dirty_tree(tmp_path: Path) -> None:
    """Report clean SHA, append -dirty on uncommitted changes, and return unknown outside Git."""
    assert get_git_commit(tmp_path) == "unknown"

    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True, timeout=10)
    subprocess.run(["git", "config", "user.email", "bench@example.com"], cwd=tmp_path, check=True, timeout=10)
    subprocess.run(["git", "config", "user.name", "Bench"], cwd=tmp_path, check=True, timeout=10)
    tracked = tmp_path / "sample.txt"
    tracked.write_text("one\n", encoding="utf-8")
    subprocess.run(["git", "add", "sample.txt"], cwd=tmp_path, check=True, timeout=10)
    subprocess.run(["git", "commit", "-q", "--no-gpg-sign", "-m", "init"], cwd=tmp_path, check=True, timeout=10)

    clean = get_git_commit(tmp_path)
    assert len(clean) == 40
    assert not clean.endswith("-dirty")

    tracked.write_text("two\n", encoding="utf-8")
    assert get_git_commit(tmp_path) == f"{clean}-dirty"
    tracked.write_text("one\n", encoding="utf-8")
    (tmp_path / "untracked.txt").write_text("extra\n", encoding="utf-8")
    assert get_git_commit(tmp_path) == f"{clean}-dirty"


def test_async_bridge_probe_cli_selects_backend_and_emits_schema(capsys: pytest.CaptureFixture[str]) -> None:
    """Async bridge CLI isolates requested backend and emits all 7 workloads across both modes."""
    code = micro_mod.main(["--async-bridge-only", "--loop-backends", "asyncio", "--iterations", "4", "--json"])
    assert code == 0
    payload = decode_json(capsys.readouterr().out.encode("utf-8"), type=micro_mod.AsyncBridgeProbeResult)
    assert payload.backend_status == {"asyncio": "ok"}
    assert "asyncio" in payload.backend_loop_class["asyncio"]
    seen = {(sample.workload, sample.mode) for sample in payload.samples}
    expected = {
        (workload, mode)
        for workload in (
            "future_call_soon",
            "run_in_executor_int",
            "storage_head_memory",
            "sqlite_select_1",
            "mixed_storage_sqlite",
            "duckdb_select_1",
            "mixed_storage_sqlite_duckdb",
        )
        for mode in ("seq", "burst64")
    }
    assert seen == expected
    stdlib_workloads = {"future_call_soon", "run_in_executor_int"}
    for sample in payload.samples:
        assert sample.backend == "asyncio"
        if sample.workload in stdlib_workloads:
            assert sample.status == "ok"
        else:
            assert sample.status in {"ok", "skipped"}
        if sample.status == "ok":
            assert sample.wall_ns is not None and math.isfinite(sample.wall_ns) and sample.wall_ns >= 0.0
            assert sample.cpu_ns is not None and math.isfinite(sample.cpu_ns) and sample.cpu_ns >= 0.0
            assert sample.ops_per_sec is not None and math.isfinite(sample.ops_per_sec) and sample.ops_per_sec > 0.0
            assert isinstance(sample.thread_count, int) and sample.thread_count >= 1


def test_async_bridge_probe_records_error_on_worker_crash(monkeypatch: pytest.MonkeyPatch) -> None:
    """A crashed or silent worker subprocess is reported as error rather than skipped."""
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda cmd, **_kwargs: subprocess.CompletedProcess(args=cmd, returncode=1, stdout="", stderr="boom"),
    )
    result = micro_mod.run_async_bridge_probes(backends=("asyncio",), iterations=4, timeout_s=5.0)
    assert result.backend_status == {"asyncio": "error"}
    assert all(sample.status == "error" and sample.detail == "boom" for sample in result.samples)


def test_async_bridge_probe_times_out_hung_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    """A backend exceeding --backend-timeout-s records timeout without aborting sibling backends."""
    ok_result = micro_mod.AsyncBridgeProbeResult(
        timestamp="2026-12-27T00:00:00Z",
        python_version="3.12.0",
        platform=sys.platform,
        iterations=4,
        backend_status={"uvloop": "ok"},
        backend_loop_class={"uvloop": "uvloop.Loop"},
        samples=[
            micro_mod.AsyncBridgeProbeSample(
                backend="uvloop",
                workload="future_call_soon",
                mode="seq",
                status="ok",
                iterations=4,
                wall_ns=100.0,
                cpu_ns=90.0,
                ops_per_sec=10_000_000.0,
                thread_count=1,
            )
        ],
    )

    def _fake_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        backend = cmd[cmd.index("--async-bridge-worker") + 1]
        if backend == "asyncio":
            raise subprocess.TimeoutExpired(cmd=cmd, timeout=0.05)
        return subprocess.CompletedProcess(
            args=cmd,
            returncode=0,
            stdout=format_json(msgspec.to_builtins(ok_result)),
            stderr="",
        )

    monkeypatch.setattr(subprocess, "run", _fake_run)
    result = micro_mod.run_async_bridge_probes(backends=("asyncio", "uvloop"), iterations=4, timeout_s=0.05)
    assert result.backend_status == {"asyncio": "timeout", "uvloop": "ok"}
    asyncio_samples = [sample for sample in result.samples if sample.backend == "asyncio"]
    assert len(asyncio_samples) == 14
    assert all(sample.status == "timeout" for sample in asyncio_samples)


def test_require_release_rejects_mismatched_or_missing_cdylib(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Release extension check rejects missing or mismatched binaries and passes on exact matches."""
    loaded_dir = tmp_path / "loaded"
    release_dir = tmp_path / "target" / "release"
    loaded_dir.mkdir(parents=True)
    release_dir.mkdir(parents=True)

    mapping = {
        "vertebra._vertebra": "_vertebra",
        "vertebra.storage._native": "_storage",
        "vertebra.db.adapters.sqlite._native": "_sqlite",
    }
    loaded_files: dict[str, Path] = {}
    for mod_name, stem in mapping.items():
        loaded = loaded_dir / f"{stem}.so"
        loaded.write_bytes(f"release-{stem}".encode())
        loaded_files[mod_name] = loaded

    monkeypatch.delenv("CARGO_TARGET_DIR", raising=False)
    monkeypatch.setattr(
        importlib,
        "import_module",
        lambda name: SimpleNamespace(__file__=str(loaded_files[name])),
    )
    monkeypatch.setattr(micro_mod, "import_optional", lambda _name: None)

    with pytest.raises(RuntimeError, match="missing release cdylib"):
        micro_mod._verify_release_extensions(tmp_path, target_dir=tmp_path / "target")

    for stem in mapping.values():
        (release_dir / f"lib{stem}.so").write_bytes(f"release-{stem}".encode())

    micro_mod._verify_release_extensions(tmp_path, target_dir=tmp_path / "target")

    duckdb_loaded = loaded_dir / "_duckdb.so"
    duckdb_loaded.write_bytes(b"duckdb-debug")
    monkeypatch.setattr(
        micro_mod,
        "import_optional",
        lambda name: SimpleNamespace(__file__=str(duckdb_loaded)) if name.endswith("duckdb._native") else None,
    )
    with pytest.raises(RuntimeError, match="missing release cdylib"):
        micro_mod._verify_release_extensions(tmp_path, target_dir=tmp_path / "target")
    (release_dir / "lib_duckdb.so").write_bytes(b"duckdb-debug")
    micro_mod._verify_release_extensions(tmp_path, target_dir=tmp_path / "target")

    loaded_files["vertebra._vertebra"].write_bytes(b"debug-binary-bytes")
    with pytest.raises(RuntimeError, match="does not match release"):
        micro_mod._verify_release_extensions(tmp_path, target_dir=tmp_path / "target")

    monkeypatch.setenv("CARGO_TARGET_DIR", str(tmp_path / "target"))
    assert micro_mod.main(["--async-bridge-only", "--require-release"]) == 2


def _make_elf_with_build_id(build_id: bytes, *, trailing: bytes = b"") -> bytes:
    """Build a minimal 64-bit little-endian ELF image carrying a GNU build-ID note."""
    note_name = b"GNU\x00"
    padded_desc = build_id + b"\x00" * ((4 - (len(build_id) % 4)) % 4)
    note = struct.pack("<III", len(note_name), len(build_id), 3) + note_name + padded_desc
    phoff = 64
    phentsize = 56
    note_offset = phoff + phentsize
    header = bytearray(64)
    header[:6] = b"\x7fELF\x02\x01"
    struct.pack_into("<Q", header, 32, phoff)
    struct.pack_into("<HH", header, 54, phentsize, 1)
    phdr = struct.pack("<IIQQQQ", 4, 4, note_offset, note_offset, note_offset, len(note)) + b"\x00" * 16
    return bytes(header) + phdr + note + trailing


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="ELF build-ID check is Linux-only")
def test_require_release_accepts_matching_elf_build_id_after_patchelf(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Release check via CLI accepts patchelf-resized Linux libraries when GNU build IDs match."""
    loaded_dir = tmp_path / "loaded"
    release_dir = tmp_path / "target" / "release"
    loaded_dir.mkdir(parents=True)
    release_dir.mkdir(parents=True)
    loaded = loaded_dir / "_duckdb.so"
    release = release_dir / "lib_duckdb.so"
    loaded.write_bytes(_make_elf_with_build_id(b"\x01\x02\x03\x04" * 5, trailing=b"RPATH_PAD" * 8))
    release.write_bytes(_make_elf_with_build_id(b"\x01\x02\x03\x04" * 5))
    for stem in ("_vertebra", "_storage", "_sqlite"):
        (loaded_dir / f"{stem}.so").write_bytes(stem.encode())
        (release_dir / f"lib{stem}.so").write_bytes(stem.encode())

    monkeypatch.setenv("CARGO_TARGET_DIR", str(tmp_path / "target"))
    monkeypatch.setattr(
        importlib,
        "import_module",
        lambda name: SimpleNamespace(
            __file__=str(loaded_dir / f"_{name.split('.')[-2 if name.endswith('_native') else -1].lstrip('_')}.so")
        ),
    )
    monkeypatch.setattr(
        micro_mod,
        "import_optional",
        lambda name: SimpleNamespace(__file__=str(loaded)) if name.endswith("duckdb._native") else None,
    )
    monkeypatch.setattr(
        micro_mod,
        "run_async_bridge_probes",
        lambda **_kwargs: micro_mod.AsyncBridgeProbeResult(
            timestamp="2026-12-27T00:00:00Z",
            python_version="3.12.0",
            platform=sys.platform,
            iterations=1,
            backend_status={"asyncio": "ok"},
            backend_loop_class={},
            samples=[],
        ),
    )
    assert micro_mod.main(["--async-bridge-only", "--require-release", "--json"]) == 0

    release.write_bytes(_make_elf_with_build_id(b"\xff\xee\xdd\xcc" * 5))
    assert micro_mod.main(["--async-bridge-only", "--require-release", "--json"]) == 2


def test_scenarios_register_hello_async_yield0_and_ft_native_4w() -> None:
    """Verify FT HTTP baseline target, scenarios, and native routes are registered."""
    assert "vtb-ft-native-4w" in ALL_TARGETS
    assert ALL_TARGETS["vtb-ft-native-4w"].port == 8022
    assert "hello_async" in SCENARIOS
    assert SCENARIOS["hello_async"].path == "/hello-async"
    assert "yield0" in SCENARIOS
    assert SCENARIOS["yield0"].path == "/yield0"
    assert "io_10ms" in SCENARIOS
    registered_paths = {route.path for route in bench_native_app.routes}
    assert {"/hello-async", "/io10", "/yield0"} <= registered_paths


class _DuckDbProbePayload(msgspec.Struct, frozen=True):
    """Decoded subprocess payload for ``AsyncDuckDBClient.__aenter__`` verification."""

    awaitable: str
    names: list[str]


class _FakeRedisConfig(msgspec.Struct, frozen=True):
    """Minimal Redis config double matching ``RedisConfig(url=...)``."""

    url: str


def _pick_loopback_port() -> int:
    """Bind an ephemeral loopback TCP port and return its assigned port number."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_sqlite_subprocess_names_tokio_threads_and_uses_single_reactor() -> None:
    """Verify sqlite configures its Tokio runtime label and single-worker default."""
    if not sys.platform.startswith("linux") or importlib.util.find_spec("vertebra.db.adapters.sqlite._native") is None:
        pytest.skip("requires Linux and built vertebra.db.adapters.sqlite._native")
    env = os.environ.copy()
    env.pop("VERTEBRA_IO_THREADS", None)
    script = (
        "import asyncio; from pathlib import Path; "
        "from vertebra.db.adapters.sqlite._native import AsyncSQLiteClient; "
        "from vertebra.utils.serializers import encode_json\n"
        "async def main():\n"
        "    c = AsyncSQLiteClient(':memory:')\n"
        "    assert await c.fetch_value('SELECT 1') == 1\n"
        "    names = [p.read_text(encoding='utf-8').strip() for p in Path('/proc/self/task').glob('*/comm')]\n"
        "    await c.close()\n"
        "    print(encode_json(names))\n"
        "asyncio.run(main())\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, env=env, check=True, timeout=30
    )
    names = decode_json(proc.stdout.strip().splitlines()[-1], type=list[str])
    sqlite_threads = [name for name in names if name == "vtb-sqlite"]
    assert 1 <= len(sqlite_threads) <= 2, names
    assert "vtb-core-rt" not in names


def test_duckdb_aenter_returns_ready_awaitable_without_spawning_runtime() -> None:
    """Verify AsyncDuckDBClient.__aenter__ returns ReadyAwaitable without booting Tokio."""
    if not sys.platform.startswith("linux") or importlib.util.find_spec("vertebra.db.adapters.duckdb._native") is None:
        pytest.skip("requires Linux and built vertebra.db.adapters.duckdb._native")
    script = (
        "import asyncio; from pathlib import Path; "
        "from vertebra.db.adapters.duckdb._native import AsyncDuckDBClient; "
        "from vertebra.utils.serializers import encode_json\n"
        "async def main():\n"
        "    c = AsyncDuckDBClient(':memory:')\n"
        "    aw = c.__aenter__()\n"
        "    aw_name = type(aw).__name__\n"
        "    entered = await aw\n"
        "    assert entered is c\n"
        "    names = [p.read_text(encoding='utf-8').strip() for p in Path('/proc/self/task').glob('*/comm')]\n"
        "    await c.close()\n"
        "    print(encode_json({'awaitable': aw_name, 'names': names}))\n"
        "asyncio.run(main())\n"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True, timeout=30)
    payload = decode_json(proc.stdout.strip().splitlines()[-1], type=_DuckDbProbePayload)
    assert payload.awaitable == "ReadyAwaitable"
    assert "vtb-duckdb" not in payload.names
    assert "vtb-core-rt" not in payload.names


def test_embedded_server_names_vtb_http_and_omits_vtb_py() -> None:
    """Verify embedded vertebra-server exposes vtb-http workers without spawning vtb-py."""
    if not sys.platform.startswith("linux"):
        pytest.skip("requires Linux /proc thread inspection")
    server_bin = Path(sys.executable).parent / "vertebra-server"
    if not server_bin.is_file():
        pytest.skip("requires installed vertebra-server binary")
    port = _pick_loopback_port()
    env = os.environ.copy()
    for proxy_key in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "ALL_PROXY", "all_proxy"):
        env.pop(proxy_key, None)
    env.update(
        {
            "VERTEBRA_APP": "tools.benchmarks.apps.vertebra_app:native_app",
            "VERTEBRA_HOST": "127.0.0.1",
            "VERTEBRA_PORT": str(port),
            "VERTEBRA_TOPOLOGY": "embedded",
            "VERTEBRA_WORKERS": "0",
            "VERTEBRA_TOKIO_THREADS": "2",
            "VERTEBRA_LOG_LEVEL": "error",
            "PYTHONHOME": sys.base_prefix,
        }
    )
    existing_py_path = env.get("PYTHONPATH", "")
    py_entries = [str(REPO_ROOT / "src" / "py"), str(REPO_ROOT), *sys.path]
    if existing_py_path:
        py_entries.insert(0, existing_py_path)
    env["PYTHONPATH"] = os.pathsep.join(entry for entry in dict.fromkeys(py_entries) if entry)
    libdir = sysconfig.get_config_var("LIBDIR")
    if libdir:
        existing_ld = env.get("LD_LIBRARY_PATH", "")
        env["LD_LIBRARY_PATH"] = f"{libdir}{os.pathsep}{existing_ld}" if existing_ld else str(libdir)
    proc = subprocess.Popen([str(server_bin)], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        deadline = time.monotonic() + 10.0
        ready = False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                out, err = proc.communicate(timeout=5)
                msg = f"vertebra-server exited early ({proc.returncode}): {out.decode()} {err.decode()}"
                raise AssertionError(msg)
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/hello-async", timeout=0.5) as resp:
                    if resp.status == 200:
                        ready = True
                        break
            except OSError:
                time.sleep(0.05)
        assert ready, "vertebra-server did not serve /hello-async before timeout"
        names = [p.read_text(encoding="utf-8").strip() for p in Path(f"/proc/{proc.pid}/task").glob("*/comm")]
        assert names.count("vtb-http") == 2, names
        assert "vtb-py" not in names, names
        assert "vtb-core-rt" not in names, names
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=10)


async def test_data_backend_seeds_fixtures_and_wires_redis_cache_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify benchmark startup seeding, shutdown cleanup, 404/200 responses, and cache validation."""
    assert "redis_get" in SCENARIOS
    assert SCENARIOS["redis_get"].path == "/redis-get"

    if importlib.util.find_spec("vertebra.storage._native") is None:
        pytest.skip("requires built vertebra.storage._native")

    with pytest.raises(ValueError, match="cache_backend"):
        data_backend_mod.load_backend_config({"VTB_BENCH_CACHE_BACKEND": "rediss"})

    with pytest.raises(ValueError, match="cache_backend"):
        data_backend_mod.DataBackend(data_backend_mod.DataBackendConfig(cache_backend="rediss"))

    class _FakeRedisDriver:
        def __init__(self, config: _FakeRedisConfig) -> None:
            self.url = config.url
            self.store: dict[str, bytes] = {}
            self.closed = False
            created.append(self)

        async def get(self, key: str) -> bytes | None:
            return self.store.get(key)

        async def set(self, key: str, value: bytes | str) -> None:
            self.store[key] = value.encode() if isinstance(value, str) else value

        async def close(self) -> None:
            self.closed = True

    created: list[_FakeRedisDriver] = []

    def _fake_ensure_module(name: str) -> object:
        if name == "vertebra.db.adapters.redis.driver":
            return SimpleNamespace(AsyncRedisDriver=_FakeRedisDriver)
        if name == "vertebra.db.adapters.redis.config":
            return SimpleNamespace(RedisConfig=_FakeRedisConfig)
        return importlib.import_module(name)

    monkeypatch.setattr(data_backend_mod, "ensure_module", _fake_ensure_module)

    monkeypatch.delenv("VERTEBRA_LOOP", raising=False)
    redis_cfg = data_backend_mod.DataBackendConfig(
        storage_backend="memory",
        storage_bucket="test-seed-redis",
        cache_backend="redis",
        cache_dsn="redis://127.0.0.1:6399/0",
    )
    backend = data_backend_mod.DataBackend(redis_cfg)
    app = create_native_data_app(backend)
    route_map = {(route.method, route.path): route.handler for route in app.routes}
    assert {("GET", "/object/{key}"), ("GET", "/redis-get")} <= set(route_map)

    missing_resp = await route_map[("GET", "/redis-get")]()
    assert missing_resp.status == 404

    await app.startup()
    obj_resp = await route_map[("GET", "/object/{key}")]("bench-4k")
    assert obj_resp.status == 200
    assert len(obj_resp.body) == 4096
    redis_resp = await route_map[("GET", "/redis-get")]()
    assert redis_resp.status == 200
    assert bytes(redis_resp.body) == b"ok"

    await app.shutdown()
    assert len(created) == 1
    assert created[0].url == "redis://127.0.0.1:6399/0"
    assert created[0].closed is True

    mem_backend = data_backend_mod.DataBackend(
        data_backend_mod.DataBackendConfig(
            storage_backend="memory",
            storage_bucket="test-seed-mem",
            cache_backend="memory",
        )
    )
    mem_app = create_native_data_app(mem_backend)
    await mem_app.startup()
    assert await mem_backend.get_cache_key("bench:key") == b"ok"
    await mem_app.shutdown()


class _FakeHttpxLimits(msgspec.Struct, frozen=True):
    """Typed substitute for ``httpx2.Limits`` in benchmark route unit tests."""

    max_connections: int
    max_keepalive_connections: int


class _FakeUvloopEventLoop(asyncio.SelectorEventLoop):
    """Selector loop stub reporting a ``uvloop.loop`` module name."""


_FakeUvloopEventLoop.__module__ = "uvloop.loop"


@pytest.mark.parametrize(
    ("loop_factory", "requested", "should_raise"),
    [
        (asyncio.new_event_loop, "", False),
        (asyncio.new_event_loop, "auto", False),
        (asyncio.new_event_loop, "asyncio", False),
        (asyncio.new_event_loop, "asyncio:new_event_loop", False),
        (asyncio.new_event_loop, f"{asyncio.SelectorEventLoop.__module__}:new_event_loop", False),
        (asyncio.new_event_loop, "asyncio_custom", True),
        (asyncio.new_event_loop, ":new_event_loop", True),
        (asyncio.new_event_loop, "asyncio_extra:new_event_loop", True),
        (asyncio.new_event_loop, "uvloop", True),
        (asyncio.new_event_loop, "zuvloop", True),
        (asyncio.new_event_loop, "rloop", True),
        (asyncio.new_event_loop, "tools.benchmarks.proto_loop:new_event_loop", True),
        (_FakeUvloopEventLoop, "uvloop", False),
        (_FakeUvloopEventLoop, "rloop", True),
    ],
)
def test_data_native_verifies_expected_loop_env(
    monkeypatch: pytest.MonkeyPatch,
    loop_factory: type[asyncio.AbstractEventLoop] | Any,
    requested: str,
    should_raise: bool,
) -> None:
    """Reject silent fallback via VERTEBRA_LOOP during startup (before seeding) and GET /health."""
    if not should_raise and importlib.util.find_spec("vertebra.storage._native") is None:
        pytest.skip("requires built vertebra.storage._native")
    monkeypatch.setenv("VERTEBRA_LOOP", requested)
    if requested == f"{asyncio.SelectorEventLoop.__module__}:new_event_loop":
        loop_factory = asyncio.SelectorEventLoop

    async def _exercise() -> None:
        backend = data_backend_mod.DataBackend(
            data_backend_mod.DataBackendConfig(
                storage_backend="memory",
                storage_bucket="test-loop-check",
                cache_backend="memory",
            )
        )
        app = create_native_data_app(backend)
        routes = {(route.method, route.path): route.handler for route in app.routes}
        running = asyncio.get_running_loop()
        expected_name = f"{type(running).__module__}.{type(running).__qualname__}"
        if should_raise:
            with pytest.raises(RuntimeError, match="Expected event loop matching VERTEBRA_LOOP"):
                await app.startup()
            assert await backend.get_cache_key("bench:key") is None
            with pytest.raises(RuntimeError, match="Expected event loop matching VERTEBRA_LOOP"):
                await routes[("GET", "/health")]()
            return
        await app.startup()
        try:
            health_resp = await routes[("GET", "/health")]()
            assert health_resp.status == 200
            assert (b"content-type", b"application/json") in health_resp.headers
            assert decode_json(bytes(health_resp.body)) == {"status": "ok", "loop": expected_name}
        finally:
            await app.shutdown()

    with asyncio.Runner(loop_factory=loop_factory) as runner:
        runner.run(_exercise())


async def test_data_native_registers_httpx_asyncpg_and_loop_health(monkeypatch: pytest.MonkeyPatch) -> None:
    """Expose /httpx-get, /asyncpg-get, scenarios, and JSON /health with reuse and task promotion."""
    assert SCENARIOS["httpx_get"].path == "/httpx-get"
    assert SCENARIOS["asyncpg_get"].path == "/asyncpg-get"
    monkeypatch.delenv("VERTEBRA_LOOP", raising=False)
    monkeypatch.delenv("VTB_BENCH_UPSTREAM_URL", raising=False)

    unconfigured = create_native_data_app(data_backend_mod.DataBackend(data_backend_mod.DataBackendConfig()))
    unconfigured_routes = {(route.method, route.path): route.handler for route in unconfigured.routes}
    assert {("GET", "/httpx-get"), ("GET", "/asyncpg-get"), ("GET", "/health")} <= set(unconfigured_routes)
    httpx_503 = await unconfigured_routes[("GET", "/httpx-get")]()
    assert httpx_503.status == 503
    assert (b"content-type", b"text/plain") in httpx_503.headers
    assert b"VTB_BENCH_UPSTREAM_URL" in bytes(httpx_503.body)
    asyncpg_503 = await unconfigured_routes[("GET", "/asyncpg-get")]()
    assert asyncpg_503.status == 503
    assert (b"content-type", b"text/plain") in asyncpg_503.headers
    assert b"VTB_BENCH_DB_DSN" in bytes(asyncpg_503.body)
    health_resp = await unconfigured_routes[("GET", "/health")]()
    assert health_resp.status == 200
    assert (b"content-type", b"application/json") in health_resp.headers
    running = asyncio.get_running_loop()
    assert decode_json(bytes(health_resp.body)) == {
        "status": "ok",
        "loop": f"{type(running).__module__}.{type(running).__qualname__}",
    }

    if importlib.util.find_spec("vertebra.storage._native") is None:
        pytest.skip("requires built vertebra.storage._native")

    client_creations = 0
    driver_creations = 0
    closed_clients: list[bool] = []
    closed_drivers: list[bool] = []
    seen_urls: list[str] = []
    seen_row_ids: list[int] = []
    saw_task_in_get: list[bool] = []

    class _FakeHttpResponse:
        status_code = 201
        content = b"pong"

    class _FakeAsyncClient:
        def __init__(self, *, trust_env: bool, limits: _FakeHttpxLimits) -> None:
            nonlocal client_creations
            client_creations += 1
            assert trust_env is False
            assert limits == _FakeHttpxLimits(max_connections=128, max_keepalive_connections=128)

        async def get(self, url: str) -> _FakeHttpResponse:
            saw_task_in_get.append(asyncio.current_task() is not None)
            seen_urls.append(url)
            return _FakeHttpResponse()

        async def aclose(self) -> None:
            closed_clients.append(True)

    class _FakeAsyncpgDriver:
        def __init__(self, config: data_backend_mod.DataBackendConfig, *, pool_size: int) -> None:
            nonlocal driver_creations
            driver_creations += 1
            assert config.db_dsn == "postgresql://postgres:bench@127.0.0.1:5432/bench"
            assert pool_size == 40

        async def fetch_world_async(self, row_id: int) -> data_backend_mod.WorldRow:
            seen_row_ids.append(row_id)
            return data_backend_mod.WorldRow(id=row_id, randomNumber=7)

        async def aclose(self) -> None:
            closed_drivers.append(True)

    def _fake_ensure_module(name: str) -> object:
        if name == "httpx2":
            return SimpleNamespace(AsyncClient=_FakeAsyncClient, Limits=_FakeHttpxLimits)
        if name == "tools.benchmarks.apps.db.postgres":
            return SimpleNamespace(AsyncpgWorldDriver=_FakeAsyncpgDriver)
        return importlib.import_module(name)

    httpx_logger = logging.getLogger("httpx2")
    httpcore_logger = logging.getLogger("httpcore2")
    prev_httpx_level = httpx_logger.level
    prev_httpcore_level = httpcore_logger.level
    monkeypatch.setattr(data_native_mod, "ensure_module", _fake_ensure_module)
    monkeypatch.setenv("VTB_BENCH_UPSTREAM_URL", "http://127.0.0.1:8199/ok")
    cfg = data_backend_mod.DataBackendConfig(db_dsn="postgresql://postgres:bench@127.0.0.1:5432/bench")
    app = create_native_data_app(data_backend_mod.DataBackend(cfg))
    routes = {(route.method, route.path): route.handler for route in app.routes}

    await app.startup()
    try:
        init_transport()
        with NativeSink() as sink:
            inline_count = drive_native_batch([(101, routes[("GET", "/httpx-get")](), 200)], loop_obj=running)
            assert inline_count == 1
            responses = sink.responses
        assert len(responses) == 1
        assert responses[0].status == 201
        assert (b"content-type", b"text/plain") in responses[0].headers
        assert responses[0].body == b"pong"
        httpx_resp_2 = await routes[("GET", "/httpx-get")]()
        assert httpx_resp_2.status == 201
        assert seen_urls == ["http://127.0.0.1:8199/ok", "http://127.0.0.1:8199/ok"]
        assert saw_task_in_get == [True, True]
        assert httpx_logger.level == logging.WARNING
        assert httpcore_logger.level == logging.WARNING

        asyncpg_resp_1 = await routes[("GET", "/asyncpg-get")]()
        asyncpg_resp_2 = await routes[("GET", "/asyncpg-get")]()
        assert asyncpg_resp_1.status == 200
        assert (b"content-type", b"application/json") in asyncpg_resp_1.headers
        payload_1 = decode_json(bytes(asyncpg_resp_1.body))
        payload_2 = decode_json(bytes(asyncpg_resp_2.body))
        assert payload_1 == {"id": seen_row_ids[0], "randomNumber": 7}
        assert payload_2 == {"id": seen_row_ids[1], "randomNumber": 7}
        assert 1 <= payload_1["id"] <= data_backend_mod.WORLD_ROW_COUNT
        assert 1 <= payload_2["id"] <= data_backend_mod.WORLD_ROW_COUNT
        assert client_creations == 1
        assert driver_creations == 1
    finally:
        httpx_logger.setLevel(prev_httpx_level)
        httpcore_logger.setLevel(prev_httpcore_level)
        await app.shutdown()

    await app.shutdown()
    assert closed_clients == [True]
    assert closed_drivers == [True]


@pytest.mark.parametrize(
    ("fail_client", "fail_driver", "expected_msg"),
    [
        (True, False, "client boom"),
        (False, True, "driver boom"),
        (True, True, "driver boom"),
    ],
)
async def test_data_native_shutdown_isolates_errors(
    monkeypatch: pytest.MonkeyPatch,
    fail_client: bool,
    fail_driver: bool,
    expected_msg: str,
) -> None:
    """Continue closing the asyncpg driver and DataBackend when an earlier close raises."""
    if importlib.util.find_spec("vertebra.storage._native") is None:
        pytest.skip("requires built vertebra.storage._native")

    closed_order: list[str] = []

    class _FakeResp:
        status_code = 200
        content = b"ok"

    class _FakeClient:
        def __init__(self, *, trust_env: bool, limits: _FakeHttpxLimits) -> None:
            _ = (trust_env, limits)

        async def get(self, url: str) -> _FakeResp:
            _ = url
            return _FakeResp()

        async def aclose(self) -> None:
            closed_order.append("client")
            if fail_client:
                raise RuntimeError("client boom")

    class _FakeDriver:
        def __init__(self, config: data_backend_mod.DataBackendConfig, *, pool_size: int) -> None:
            _ = (config, pool_size)

        async def fetch_world_async(self, row_id: int) -> data_backend_mod.WorldRow:
            return data_backend_mod.WorldRow(id=row_id, randomNumber=1)

        async def aclose(self) -> None:
            closed_order.append("driver")
            if fail_driver:
                raise RuntimeError("driver boom")

    def _fake_ensure_module(name: str) -> object:
        if name == "httpx2":
            return SimpleNamespace(AsyncClient=_FakeClient, Limits=_FakeHttpxLimits)
        if name == "tools.benchmarks.apps.db.postgres":
            return SimpleNamespace(AsyncpgWorldDriver=_FakeDriver)
        return importlib.import_module(name)

    httpx_logger = logging.getLogger("httpx2")
    httpcore_logger = logging.getLogger("httpcore2")
    prev_levels = (httpx_logger.level, httpcore_logger.level)
    monkeypatch.delenv("VERTEBRA_LOOP", raising=False)
    monkeypatch.setenv("VTB_BENCH_UPSTREAM_URL", "http://127.0.0.1:8199/ok")
    monkeypatch.setattr(data_native_mod, "ensure_module", _fake_ensure_module)

    class _TrackedDataBackend(data_backend_mod.DataBackend):
        async def aclose(self) -> None:
            closed_order.append("backend")
            await super().aclose()

    backend = _TrackedDataBackend(
        data_backend_mod.DataBackendConfig(db_dsn="postgresql://postgres:bench@127.0.0.1:5432/bench")
    )
    app = create_native_data_app(backend)
    routes = {(route.method, route.path): route.handler for route in app.routes}
    await app.startup()
    try:
        await routes[("GET", "/httpx-get")]()
        await routes[("GET", "/asyncpg-get")]()
        with pytest.raises(RuntimeError, match=expected_msg):
            await app.shutdown()
        assert closed_order == ["client", "driver", "backend"]
    finally:
        httpx_logger.setLevel(prev_levels[0])
        httpcore_logger.setLevel(prev_levels[1])


@pytest.mark.parametrize("close_stopped_loop", [False, True])
async def test_loop_aware_shutdown_closes_running_foreign_loop_and_warns_stopped(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    close_stopped_loop: bool,
) -> None:
    """Close running foreign-loop httpx2 clients and asyncpg pools and warn on stopped or closed loops."""
    if importlib.util.find_spec("vertebra.storage._native") is None:
        pytest.skip("requires built vertebra.storage._native")

    main_loop = asyncio.get_running_loop()
    foreign_loop = asyncio.new_event_loop()
    foreign_ready = threading.Event()
    stopped_loop = asyncio.new_event_loop()

    def _run_foreign() -> None:
        asyncio.set_event_loop(foreign_loop)
        foreign_loop.call_soon(foreign_ready.set)
        foreign_loop.run_forever()

    worker_thread = threading.Thread(target=_run_foreign, daemon=True)
    worker_thread.start()
    foreign_ready.wait(timeout=5.0)

    closed_client_loops: list[asyncio.AbstractEventLoop] = []
    closed_pool_loops: list[asyncio.AbstractEventLoop] = []

    class _FakeResp:
        status_code = 200
        content = b"ok"

    class _FakeClient:
        def __init__(self, *, trust_env: bool, limits: _FakeHttpxLimits) -> None:
            _ = (trust_env, limits)

        async def get(self, url: str) -> _FakeResp:
            _ = url
            return _FakeResp()

        async def aclose(self) -> None:
            closed_client_loops.append(asyncio.get_running_loop())

    class _FakePool:
        def __init__(self, owner: asyncio.AbstractEventLoop) -> None:
            self.owner = owner

        async def close(self) -> None:
            running = asyncio.get_running_loop()
            assert running is self.owner
            closed_pool_loops.append(running)

    def _fake_ensure_module(name: str) -> object:
        if name == "httpx2":
            return SimpleNamespace(AsyncClient=_FakeClient, Limits=_FakeHttpxLimits)
        return importlib.import_module(name)

    httpx_logger = logging.getLogger("httpx2")
    httpcore_logger = logging.getLogger("httpcore2")
    prev_levels = (httpx_logger.level, httpcore_logger.level)
    monkeypatch.delenv("VERTEBRA_LOOP", raising=False)
    monkeypatch.setenv("VTB_BENCH_UPSTREAM_URL", "http://127.0.0.1:8199/ok")
    monkeypatch.setattr(data_native_mod, "ensure_module", _fake_ensure_module)
    backend = data_backend_mod.DataBackend(
        data_backend_mod.DataBackendConfig(db_dsn="postgresql://postgres:bench@127.0.0.1:5432/bench")
    )
    app = create_native_data_app(backend)
    routes = {(route.method, route.path): route.handler for route in app.routes}

    driver = bench_postgres_mod.AsyncpgWorldDriver(backend.config, pool_size=4)
    driver._async_pools[main_loop] = _FakePool(main_loop)
    driver._async_pools[foreign_loop] = _FakePool(foreign_loop)
    driver._async_pools[stopped_loop] = _FakePool(stopped_loop)

    await app.startup()
    try:
        await routes[("GET", "/httpx-get")]()
        await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(routes[("GET", "/httpx-get")](), foreign_loop))
        stopped_thread = threading.Thread(
            target=stopped_loop.run_until_complete,
            args=(routes[("GET", "/httpx-get")](),),
            daemon=True,
        )
        stopped_thread.start()
        stopped_thread.join(timeout=5.0)
        assert not stopped_thread.is_alive()
        if close_stopped_loop:
            stopped_loop.close()
        with caplog.at_level(logging.WARNING, logger="tools.benchmarks.apps.db.core"):
            await app.shutdown()
            await driver.aclose()
        assert set(closed_client_loops) == {main_loop, foreign_loop}
        assert set(closed_pool_loops) == {main_loop, foreign_loop}
        expected_state = "closed" if close_stopped_loop else "not running"
        assert f"httpx2.AsyncClient because its owning event loop is {expected_state}" in caplog.text
        assert f"asyncpg.Pool because its owning event loop is {expected_state}" in caplog.text
    finally:
        httpx_logger.setLevel(prev_levels[0])
        httpcore_logger.setLevel(prev_levels[1])
        foreign_loop.call_soon_threadsafe(foreign_loop.stop)
        worker_thread.join(timeout=5.0)
        foreign_loop.close()
        if not stopped_loop.is_closed():
            stopped_loop.close()


async def test_data_native_fast_paths_schema_type_and_fetch_json_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise `select(..., schema_type=...)` and `fetch_json_bytes` routes on `create_native_data_app`."""
    if importlib.util.find_spec("vertebra.db.adapters.sqlite._native") is None:
        pytest.skip("requires built vertebra.db.adapters.sqlite._native")
    if importlib.util.find_spec("vertebra.storage._native") is None:
        pytest.skip("requires built vertebra.storage._native")

    monkeypatch.delenv("VERTEBRA_LOOP", raising=False)
    assert SCENARIOS["async_db_json"].path == "/async-db-json?min=10&max=50&limit=50"

    backend = data_backend_mod.DataBackend(
        data_backend_mod.DataBackendConfig(
            db_backend="sqlite",
            db_adapter="native",
            db_dsn=":memory:",
            storage_backend="memory",
            cache_backend="memory",
        )
    )
    app = create_native_data_app(backend)
    routes = {(route.method, route.path): route.handler for route in app.routes}
    await app.startup()
    try:
        db_resp = await routes[("GET", "/db")]()
        assert db_resp.status == 200
        world = decode_json(bytes(db_resp.body))
        assert set(world) == {"id", "randomNumber"}

        fortunes_resp = await routes[("GET", "/fortunes")]()
        assert fortunes_resp.status == 200
        assert b"Additional fortune added at request time." in bytes(fortunes_resp.body)

        async_db_resp = await routes[("GET", "/async-db")](min="10", max="50", limit="5")
        assert async_db_resp.status == 200
        envelope = decode_json(bytes(async_db_resp.body))
        assert envelope["count"] == len(envelope["items"])
        assert 1 <= envelope["count"] <= 5
        assert set(envelope["items"][0]["rating"]) == {"score", "count"}

        raw_json_resp = await routes[("GET", "/async-db-json")](min="10", max="50", limit="5")
        assert raw_json_resp.status == 200
        rows = decode_json(bytes(raw_json_resp.body))
        assert isinstance(rows, list)
        assert len(rows) == envelope["count"]
        assert rows[0]["id"] == envelope["items"][0]["id"]
    finally:
        await app.shutdown()
