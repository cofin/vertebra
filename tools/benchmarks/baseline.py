"""Performance baseline record and regression comparator."""

import argparse
import math
import os
import platform
import subprocess
import sys
import sysconfig
import time
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import Final, TypeGuard

import msgspec

from tools.benchmarks.adapters.base import AdapterBenchmarkReport, parse_adapter_report_bytes
from tools.benchmarks.micro import run_all_micro_benchmarks
from tools.benchmarks.revision import get_git_commit
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, format_json

DEFAULT_THROUGHPUT_THRESHOLD_PCT: Final[float] = -3.0
DEFAULT_LATENCY_THRESHOLD_PCT: Final[float] = 5.0
DEFAULT_BUILD_PROFILE: Final[str] = "release"
SUPPLEMENTAL_MANIFEST_NAME: Final[str] = "manifest.json"
DEFAULT_REQUIRED_SUPPLEMENTAL_REPORTS: Final[tuple[str, ...]] = (
    "ft-summary.json",
    "sql-sqlite.json",
    "sql-duckdb.json",
    "sql-sqlspec-sqlite.json",
    "storage-memory.json",
    "storage-local.json",
)
_METRIC_CATEGORIES: Final[tuple[str, ...]] = (
    "micro_ops_per_sec",
    "e2e_rps",
    "criterion_ns_per_iter",
    "micro_p99_ns",
    "import_ms",
)
_THROUGHPUT_CATEGORIES: Final[frozenset[str]] = frozenset({"micro_ops_per_sec", "e2e_rps"})
_PROVENANCE_FIELDS: Final[tuple[str, ...]] = (
    "host",
    "platform",
    "arch",
    "python_version",
    "rustc_version",
    "build_profile",
)


class BaselineRecord(msgspec.Struct, frozen=True):
    """Immutable baseline performance recording with optional host and toolchain provenance."""

    name: str
    commit: str
    timestamp: str
    criterion_ns_per_iter: dict[str, float]
    micro_ops_per_sec: dict[str, float]
    micro_p99_ns: dict[str, float]
    import_ms: dict[str, float]
    e2e_rps: dict[str, float]
    micro_iterations: int = 1000
    host: str | None = None
    platform: str | None = None
    arch: str | None = None
    python_version: str | None = None
    rustc_version: str | None = None
    build_profile: str | None = None
    supplemental_reports: tuple[str, ...] = ()


class SupplementalManifest(msgspec.Struct, frozen=True):
    """Required report inventory for a supplemental benchmark baseline directory."""

    required: tuple[str, ...]


class FreeThreadedResult(msgspec.Struct, frozen=True):
    """Single free-threaded end-to-end workload measurement in ``ft-summary.json``."""

    target: str
    topology: str
    scenario: str
    protocol: str
    concurrency: int
    duration: int | float
    rps: float
    latency_p50_s: float
    latency_p95_s: float
    latency_p99_s: float
    errors: int
    gil_enabled: bool


class FreeThreadedSummary(msgspec.Struct, frozen=True):
    """Free-threaded benchmark summary payload stored in ``ft-summary.json``."""

    commit: str
    timestamp: str
    python_version: str
    ft_python: str
    gil_enabled: bool
    host: str
    e2e_results: tuple[FreeThreadedResult, ...]
    name: str | None = None
    cache_resp_status: str | None = None


def find_criterion_estimates(repo_root: Path) -> dict[str, float]:
    """Search the resolved ``CARGO_TARGET_DIR`` for fresh Criterion ``estimates.json`` files.

    Raises:
        ValueError: If two Criterion directories collapse to the same benchmark name or a
            ``point_estimate`` is not a positive finite number.
    """
    target = _resolve_cargo_target_dir(repo_root)
    marker = target / ".criterion-start"
    if not marker.is_file():
        return {}
    started = marker.stat().st_mtime_ns

    cdir = target / "criterion"
    if not cdir.is_dir():
        return {}

    results: dict[str, float] = {}
    seen_benchmarks: set[str] = set()

    for est_path in sorted(cdir.rglob("estimates.json")):
        if est_path.parent.name != "new" or est_path.stat().st_mtime_ns < started:
            continue
        rel_parts = est_path.parent.parent.relative_to(cdir).parts
        bench_name = "::".join(rel_parts)
        if bench_name in seen_benchmarks:
            msg = f"Duplicate Criterion benchmark name {bench_name!r} at {est_path}"
            raise ValueError(msg)
        seen_benchmarks.add(bench_name)

        raw = decode_json(est_path.read_bytes())
        if not isinstance(raw, dict):
            msg = f"Invalid Criterion estimates payload at {est_path}"
            raise ValueError(msg)
        for key in ("median", "Median", "mean", "Mean"):
            sec = raw.get(key)
            if isinstance(sec, dict) and "point_estimate" in sec:
                point = sec["point_estimate"]
                if not _is_positive_finite(point):
                    msg = f"Invalid Criterion point_estimate for {bench_name!r} at {est_path}: {point!r}"
                    raise ValueError(msg)
                results[bench_name] = float(point)
                break

    return results


def find_latest_e2e_results(repo_root: Path) -> dict[str, float]:
    """Query DuckDB benchmark results if available, returning latest target:scenario rps."""
    db_path = repo_root / "tools/benchmarks/results/benchmarks.duckdb"
    if not db_path.exists():
        return {}

    duckdb_mod = import_optional("duckdb")
    if duckdb_mod is None:
        return {}

    conn = duckdb_mod.connect(str(db_path), read_only=True)
    try:
        query = (
            "SELECT target, scenario, rps FROM benchmark_results "
            "WHERE run_id = (SELECT run_id FROM benchmark_runs ORDER BY started_at DESC LIMIT 1)"
        )
        rows = conn.execute(query).fetchall()
        return {f"{row[0]}::{row[1]}": float(row[2]) for row in rows}
    finally:
        conn.close()


def collect_baseline(
    name: str,
    repo_root: Path,
    *,
    skip_e2e: bool = False,
    micro_iterations: int = 1000,
    build_profile: str = DEFAULT_BUILD_PROFILE,
) -> BaselineRecord:
    """Collect Criterion, micro-benchmarks, import times, e2e metrics, and provenance."""
    commit = get_git_commit(repo_root)
    timestamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    criterion_metrics = find_criterion_estimates(repo_root)

    suite = run_all_micro_benchmarks(iterations=micro_iterations)
    micro_ops = {k: v.ops_per_sec for k, v in suite.samples.items()}
    micro_p99 = {k: v.p99_ns for k, v in suite.samples.items()}
    import_timings = suite.import_ms

    e2e_metrics = {} if skip_e2e else find_latest_e2e_results(repo_root)
    arch = platform.machine() or "unknown"
    platform_label = platform.platform() or "unknown"
    host = f"{platform_label} {arch}"
    py_suffix = "t" if sysconfig.get_config_var("Py_GIL_DISABLED") else ""
    python_version = f"{platform.python_version()}{py_suffix}"

    return BaselineRecord(
        name=name,
        commit=commit,
        timestamp=timestamp,
        criterion_ns_per_iter=criterion_metrics,
        micro_ops_per_sec=micro_ops,
        micro_p99_ns=micro_p99,
        import_ms=import_timings,
        e2e_rps=e2e_metrics,
        micro_iterations=micro_iterations,
        host=host,
        platform=platform.system() or "unknown",
        arch=arch,
        python_version=python_version,
        rustc_version=_get_rustc_version(repo_root),
        build_profile=build_profile,
    )


def find_unbaselined_metrics(baseline: BaselineRecord, current: BaselineRecord) -> list[str]:
    """Return sorted messages for metrics present in ``current`` but absent from ``baseline``."""
    extras: list[str] = []
    for category in _METRIC_CATEGORIES:
        previous: dict[str, float] = getattr(baseline, category)
        measured: dict[str, float] = getattr(current, category)
        extras.extend(
            f"Unbaselined measurement [{category}] {name}" for name in sorted(measured.keys() - previous.keys())
        )
    return extras


def compare_baselines(
    baseline: BaselineRecord,
    current: BaselineRecord,
    *,
    throughput_threshold_pct: float = DEFAULT_THROUGHPUT_THRESHOLD_PCT,
    latency_threshold_pct: float = DEFAULT_LATENCY_THRESHOLD_PCT,
    allow_unbaselined: bool = False,
) -> list[str]:
    """Compare current measurements against baseline, checking provenance, completeness, and regressions."""
    regressions: list[str] = []

    for field in _PROVENANCE_FIELDS:
        base_val: str | None = getattr(baseline, field)
        cur_val: str | None = getattr(current, field)
        if base_val != cur_val:
            regressions.append(f"Incompatible provenance [{field}]: baseline={base_val!r}, current={cur_val!r}")

    if baseline.micro_iterations != current.micro_iterations or baseline.micro_iterations <= 0:
        regressions.append("Incompatible microbenchmark iteration counts")

    for category in _METRIC_CATEGORIES:
        previous: dict[str, float] = getattr(baseline, category)
        measured: dict[str, float] = getattr(current, category)
        if not previous and category != "e2e_rps":
            regressions.append(f"Missing baseline measurements [{category}]")
        throughput = category in _THROUGHPUT_CATEGORIES
        threshold = throughput_threshold_pct if throughput else latency_threshold_pct
        for name, original in previous.items():
            value = measured.get(name)
            if value is None:
                regressions.append(f"Missing measurement [{category}] {name}")
            elif not (_is_positive_finite(original) and _is_positive_finite(value)):
                regressions.append(f"Invalid measurement [{category}] {name}")
            else:
                pct = ((value - original) / original) * 100.0
                if pct < threshold if throughput else pct > threshold:
                    regressions.append(
                        f"REGRESSION [{category}] {name}: {pct:+.2f}% exceeds {threshold:+.2f}% threshold"
                    )

    if not allow_unbaselined:
        regressions.extend(find_unbaselined_metrics(baseline, current))

    return regressions


def compare_supplemental(
    reference: Path,
    candidate: Path,
    *,
    commit: str | None = None,
    throughput_threshold_pct: float = DEFAULT_THROUGHPUT_THRESHOLD_PCT,
    latency_threshold_pct: float = DEFAULT_LATENCY_THRESHOLD_PCT,
    required_reports: Sequence[str] | None = None,
) -> list[str]:
    """Check each archived free-threaded and adapter workload against its original configuration.

    Always verifies candidate revision freshness and commit identity. When ``commit`` is ``None``,
    each candidate report must still carry a non-empty, non-``unknown`` commit distinct from the
    reference report and consistent across all candidate reports in the directory.
    """
    failures: list[str] = []
    reports = sorted(path for path in reference.glob("*.json") if path.name != SUPPLEMENTAL_MANIFEST_NAME)
    if not reports:
        return [f"Missing reference reports in {reference}"]

    expected_names, manifest_error = _resolve_required_reports(reference, required_reports)
    if manifest_error is not None:
        failures.append(manifest_error)
    else:
        failures.extend(
            f"Missing reference report {name}" for name in expected_names if not (reference / name).is_file()
        )

    observed_commit: str | None = commit
    for path in reports:
        current = candidate / path.name
        if not current.is_file():
            failures.append(f"Missing report {current}")
            continue
        if path.name == "ft-summary.json":
            report_failures, seen_commit = _compare_ft_summary(
                path,
                current,
                expected_commit=observed_commit,
                throughput_threshold_pct=throughput_threshold_pct,
                latency_threshold_pct=latency_threshold_pct,
            )
        else:
            report_failures, seen_commit = _compare_adapter_file(
                path,
                current,
                expected_commit=observed_commit,
                throughput_threshold_pct=throughput_threshold_pct,
                latency_threshold_pct=latency_threshold_pct,
            )
        failures.extend(report_failures)
        if observed_commit is None and seen_commit is not None:
            observed_commit = seen_commit
    return failures


def record_command(args: argparse.Namespace, repo_root: Path) -> int:
    """Handle baseline record command."""
    out_dir = repo_root / "tools/benchmarks/baselines"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / f"{args.name}.json"

    if out_file.exists():
        sys.stderr.write(f"Refusing to overwrite baseline {out_file}\n")
        return 1
    record = collect_baseline(
        args.name,
        repo_root,
        skip_e2e=args.skip_e2e,
        micro_iterations=args.iterations,
        build_profile=args.build_profile,
    )
    invalid = _validate_record_metrics(record)
    if invalid:
        sys.stderr.write("Refusing to record baseline with invalid metrics:\n")
        for issue in invalid:
            sys.stderr.write(f"{issue}\n")
        return 1

    out_file.write_text(format_json(record, indent=2) + "\n", encoding="utf-8")
    sys.stdout.write(f"Recorded baseline '{args.name}' to {out_file}\n")
    return 0


def check_command(args: argparse.Namespace, repo_root: Path) -> int:
    """Handle baseline check command."""
    baseline_dir = repo_root / "tools/benchmarks/baselines"
    baseline_file = baseline_dir / f"{args.baseline}.json"

    if not baseline_file.is_file():
        sys.stderr.write(f"Baseline file {baseline_file} does not exist\n")
        return 1

    try:
        baseline = decode_json(baseline_file.read_bytes(), type=BaselineRecord)
    except msgspec.MsgspecError as exc:
        sys.stderr.write(f"Invalid baseline file {baseline_file}: {exc}\n")
        return 1

    if args.current:
        cur_path = Path(args.current)
        if not cur_path.is_file():
            sys.stderr.write(f"Current report file {cur_path} does not exist\n")
            return 1
        try:
            current = decode_json(cur_path.read_bytes(), type=BaselineRecord)
        except msgspec.MsgspecError as exc:
            sys.stderr.write(f"Invalid current report file {cur_path}: {exc}\n")
            return 1
    else:
        current = collect_baseline(
            "current",
            repo_root,
            skip_e2e=not baseline.e2e_rps,
            micro_iterations=args.iterations,
            build_profile=args.build_profile,
        )

    unbaselined = find_unbaselined_metrics(baseline, current)
    if args.allow_unbaselined and unbaselined:
        for entry in unbaselined:
            sys.stdout.write(f"INFO {entry}\n")

    regressions = compare_baselines(
        baseline,
        current,
        throughput_threshold_pct=args.throughput_threshold_pct,
        latency_threshold_pct=args.latency_threshold_pct,
        allow_unbaselined=args.allow_unbaselined,
    )

    if current.commit in {"", "unknown", baseline.commit} or not _newer(current.timestamp, baseline.timestamp):
        regressions.append("Expected a newer measurement from an independent candidate revision")

    supplemental = baseline_dir / args.baseline
    if supplemental.is_dir() or baseline.supplemental_reports or args.require_supplemental:
        candidate = (
            Path(args.current).with_suffix("") if args.current else repo_root / "tools/benchmarks/results/current"
        )
        required = baseline.supplemental_reports or None
        regressions.extend(
            compare_supplemental(
                supplemental,
                candidate,
                commit=current.commit,
                throughput_threshold_pct=args.throughput_threshold_pct,
                latency_threshold_pct=args.latency_threshold_pct,
                required_reports=required,
            )
        )

    if regressions:
        sys.stderr.write("Benchmark check FAILED with regressions:\n")
        for reg in regressions:
            sys.stderr.write(f"{reg}\n")
        return 1

    sys.stdout.write(f"Benchmark check PASSED: all metrics within thresholds compared to '{args.baseline}'.\n")
    return 0


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for recording and verifying benchmark baselines."""
    parser = argparse.ArgumentParser(description="Vertebra benchmark baseline utility")
    subparsers = parser.add_subparsers(dest="subcommand", required=True)

    rec = subparsers.add_parser("record", help="Record current measurements as a named baseline")
    rec.add_argument("--name", required=True, help="Baseline name (e.g. pre-refactor)")
    rec.add_argument("--skip-e2e", action="store_true", help="Skip querying DuckDB e2e runs")
    rec.add_argument("--iterations", type=int, default=1000, help="Micro-benchmark iterations")
    rec.add_argument("--build-profile", default=DEFAULT_BUILD_PROFILE, help="Build profile label stored in provenance")

    chk = subparsers.add_parser("check", help="Compare current measurements against a named baseline")
    chk.add_argument("--baseline", required=True, help="Baseline name to compare against")
    chk.add_argument("--current", help="Optional path to current JSON file instead of measuring live")
    chk.add_argument("--iterations", type=int, default=1000, help="Micro-benchmark iterations")
    chk.add_argument("--build-profile", default=DEFAULT_BUILD_PROFILE, help="Build profile label for live checks")
    chk.add_argument(
        "--throughput-threshold-pct",
        type=float,
        default=DEFAULT_THROUGHPUT_THRESHOLD_PCT,
        help="Minimum allowed throughput delta percentage (default: -3.0)",
    )
    chk.add_argument(
        "--latency-threshold-pct",
        type=float,
        default=DEFAULT_LATENCY_THRESHOLD_PCT,
        help="Maximum allowed latency delta percentage (default: 5.0)",
    )
    chk.add_argument(
        "--allow-unbaselined",
        action="store_true",
        help="Report newly added unbaselined metrics without failing the check",
    )
    chk.add_argument(
        "--require-supplemental",
        action="store_true",
        help="Fail when the baseline has no sibling supplemental report directory",
    )

    args = parser.parse_args(argv)
    repo_root = Path.cwd()

    if args.subcommand == "record":
        return record_command(args, repo_root)
    if args.subcommand == "check":
        return check_command(args, repo_root)

    return 0


def _resolve_cargo_target_dir(repo_root: Path) -> Path:
    raw_target = os.environ.get("CARGO_TARGET_DIR")
    target = Path(raw_target) if raw_target else repo_root / "src/rs/target"
    return target if target.is_absolute() else repo_root / target


def _get_rustc_version(repo_root: Path) -> str:
    try:
        res = subprocess.run(
            ["rustc", "--version"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError:
        return "unknown"
    version = res.stdout.strip()
    return version if res.returncode == 0 and version else "unknown"


def _is_positive_finite(value: object) -> TypeGuard[int | float]:
    if isinstance(value, (int, float)) and type(value) in (int, float):
        return math.isfinite(value) and value > 0
    return False


def _validate_record_metrics(record: BaselineRecord) -> list[str]:
    issues: list[str] = []
    for category in _METRIC_CATEGORIES:
        mapping: dict[str, float] = getattr(record, category)
        for name, value in mapping.items():
            if not _is_positive_finite(value):
                issues.append(f"Invalid measurement [{category}] {name}: {value!r}")
    return issues


def _newer(current: str, previous: str) -> bool:
    try:
        candidate = datetime.fromisoformat(current)
        reference = datetime.fromisoformat(previous)
    except ValueError:
        return False
    return candidate.tzinfo is not None and reference.tzinfo is not None and candidate > reference


def _normalize_report_name(name: str) -> str:
    return name if name.endswith(".json") else f"{name}.json"


def _resolve_required_reports(
    reference: Path,
    required_reports: Sequence[str] | None,
) -> tuple[tuple[str, ...], str | None]:
    if required_reports is not None:
        return tuple(_normalize_report_name(name) for name in required_reports), None
    manifest_path = reference / SUPPLEMENTAL_MANIFEST_NAME
    if not manifest_path.is_file():
        return DEFAULT_REQUIRED_SUPPLEMENTAL_REPORTS, None
    try:
        manifest = decode_json(manifest_path.read_bytes(), type=SupplementalManifest)
    except msgspec.MsgspecError as exc:
        return (), f"Invalid supplemental manifest {manifest_path}: {exc}"
    return tuple(_normalize_report_name(name) for name in manifest.required), None


def _check_report_freshness(
    current_path: Path,
    *,
    before_commit: str | None,
    after_commit: str | None,
    expected_commit: str | None,
    before_timestamp: str,
    after_timestamp: str,
) -> str | None:
    if after_commit is None or after_commit in {"", "unknown"}:
        return f"Stale or mismatched report {current_path}: missing candidate commit"
    if expected_commit is not None and (expected_commit in {"", "unknown"} or after_commit != expected_commit):
        return (
            f"Stale or mismatched report {current_path}: commit {after_commit!r} "
            f"does not match expected {expected_commit!r}"
        )
    if before_commit is not None and after_commit == before_commit:
        return f"Stale or mismatched report {current_path}: candidate commit matches reference {before_commit!r}"
    if not _newer(after_timestamp, before_timestamp):
        return f"Stale or mismatched report {current_path}: timestamp is not newer than reference"
    return None


def _check_metric_delta(
    label: str,
    metric: str,
    old: object,
    new: object,
    *,
    throughput: bool,
    throughput_threshold_pct: float,
    latency_threshold_pct: float,
) -> str | None:
    if not (_is_positive_finite(old) and _is_positive_finite(new)):
        return f"Invalid {label} {metric}"
    pct = ((new - old) / old) * 100.0
    threshold = throughput_threshold_pct if throughput else latency_threshold_pct
    if pct < threshold if throughput else pct > threshold:
        return f"REGRESSION {label} {metric}: {pct:+.2f}% exceeds {threshold:+.2f}% threshold"
    return None


def _compare_ft_summary(
    reference_path: Path,
    current_path: Path,
    *,
    expected_commit: str | None,
    throughput_threshold_pct: float,
    latency_threshold_pct: float,
) -> tuple[list[str], str | None]:
    try:
        before = decode_json(reference_path.read_bytes(), type=FreeThreadedSummary)
    except msgspec.MsgspecError as exc:
        return [f"Invalid report {reference_path}: {exc}"], None
    try:
        after = decode_json(current_path.read_bytes(), type=FreeThreadedSummary)
    except msgspec.MsgspecError as exc:
        return [f"Invalid report {current_path}: {exc}"], None

    freshness_error = _check_report_freshness(
        current_path,
        before_commit=before.commit,
        after_commit=after.commit,
        expected_commit=expected_commit,
        before_timestamp=before.timestamp,
        after_timestamp=after.timestamp,
    )
    if freshness_error is not None:
        return [freshness_error], None

    before_header = (before.python_version, before.ft_python, before.host, before.gil_enabled)
    after_header = (after.python_version, after.ft_python, after.host, after.gil_enabled)
    if before_header != after_header:
        return [f"Incompatible configuration {reference_path.name}"], after.commit

    if not before.e2e_results:
        return [f"Empty reference {reference_path.name}"], after.commit

    failures: list[str] = []
    for row in before.e2e_results:
        label = f"{reference_path.name} {row.target} {row.scenario}"
        row_key = (row.target, row.topology, row.scenario, row.protocol, row.concurrency, row.duration, row.gil_enabled)
        matches = [
            entry
            for entry in after.e2e_results
            if (
                entry.target,
                entry.topology,
                entry.scenario,
                entry.protocol,
                entry.concurrency,
                entry.duration,
                entry.gil_enabled,
            )
            == row_key
        ]
        if len(matches) != 1:
            failures.append(f"Missing or ambiguous measurement {label}")
            continue
        sample = matches[0]
        if sample.errors != 0 or sample.gil_enabled is not False:
            failures.append(f"Invalid free-threaded run {label}")
        for metric, old_val, new_val, is_throughput in (
            ("rps", row.rps, sample.rps, True),
            ("latency_p50_s", row.latency_p50_s, sample.latency_p50_s, False),
            ("latency_p95_s", row.latency_p95_s, sample.latency_p95_s, False),
            ("latency_p99_s", row.latency_p99_s, sample.latency_p99_s, False),
        ):
            issue = _check_metric_delta(
                label,
                metric,
                old_val,
                new_val,
                throughput=is_throughput,
                throughput_threshold_pct=throughput_threshold_pct,
                latency_threshold_pct=latency_threshold_pct,
            )
            if issue is not None:
                failures.append(issue)
    return failures, after.commit


def _load_adapter_report(path: Path) -> tuple[AdapterBenchmarkReport | None, str | None]:
    try:
        return parse_adapter_report_bytes(path.read_bytes()), None
    except (msgspec.MsgspecError, ValueError) as exc:
        return None, f"Invalid report {path}: {exc}"


def _compare_adapter_file(
    reference_path: Path,
    current_path: Path,
    *,
    expected_commit: str | None,
    throughput_threshold_pct: float,
    latency_threshold_pct: float,
) -> tuple[list[str], str | None]:
    before, before_error = _load_adapter_report(reference_path)
    if before is None:
        return [before_error or f"Invalid report {reference_path}"], None
    after, after_error = _load_adapter_report(current_path)
    if after is None:
        return [after_error or f"Invalid report {current_path}"], None

    freshness_error = _check_report_freshness(
        current_path,
        before_commit=before.commit,
        after_commit=after.commit,
        expected_commit=expected_commit,
        before_timestamp=before.generated_at,
        after_timestamp=after.generated_at,
    )
    if freshness_error is not None:
        return [freshness_error], None

    failures: list[str] = []
    if before.engine == "local":
        if not after.target_redacted.startswith("file://"):
            failures.append(f"Incompatible storage backend {reference_path.name}")
    elif before.target_redacted != after.target_redacted:
        failures.append(f"Incompatible target {reference_path.name}")

    before_header = (before.schema_version, before.category, before.engine, before.gil_enabled)
    after_header = (after.schema_version, after.category, after.engine, after.gil_enabled)
    if before_header != after_header:
        failures.append(f"Incompatible configuration {reference_path.name}")
        return failures, after.commit

    if not before.cases:
        failures.append(f"Empty reference {reference_path.name}")
        return failures, after.commit

    for row in before.cases:
        label = f"{reference_path.name} {row.case} {row.driver}"
        row_key = (row.case, row.driver, row.driver_mode, row.threads, row.iterations, row.gil_enabled)
        matches = [
            entry
            for entry in after.cases
            if (entry.case, entry.driver, entry.driver_mode, entry.threads, entry.iterations, entry.gil_enabled)
            == row_key
        ]
        if len(matches) != 1:
            failures.append(f"Missing or ambiguous measurement {label}")
            continue
        sample = matches[0]
        for metric, old_val, new_val, is_throughput in (
            ("ops_per_sec", row.ops_per_sec, sample.ops_per_sec, True),
            ("median_ms", row.median_ms, sample.median_ms, False),
            ("p99_ms", row.p99_ms, sample.p99_ms, False),
        ):
            issue = _check_metric_delta(
                label,
                metric,
                old_val,
                new_val,
                throughput=is_throughput,
                throughput_threshold_pct=throughput_threshold_pct,
                latency_threshold_pct=latency_threshold_pct,
            )
            if issue is not None:
                failures.append(issue)
    return failures, after.commit


if __name__ == "__main__":
    raise SystemExit(main())
