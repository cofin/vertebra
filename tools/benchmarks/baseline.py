"""Performance baseline record and regression comparator."""

import argparse
import json
import math
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import msgspec

from tools.benchmarks.micro import run_all_micro_benchmarks
from tools.benchmarks.revision import get_git_commit
from vertebra.utils.module_loader import import_optional


class BaselineRecord(msgspec.Struct, frozen=True):
    """Immutable baseline performance recording."""

    name: str
    commit: str
    timestamp: str
    criterion_ns_per_iter: dict[str, float]
    micro_ops_per_sec: dict[str, float]
    micro_p99_ns: dict[str, float]
    import_ms: dict[str, float]
    e2e_rps: dict[str, float]
    micro_iterations: int = 1000


def find_criterion_estimates(repo_root: Path) -> dict[str, float]:
    """Search for Criterion estimates.json files and parse median/mean ns per iter."""
    results: dict[str, float] = {}

    target = Path(os.environ.get("CARGO_TARGET_DIR", repo_root / "src/rs/target"))
    search_dirs = [target / "criterion"]
    marker = repo_root / "src/rs/target/.criterion-start"
    if not marker.is_file():
        return {}
    started = marker.stat().st_mtime_ns

    seen_benchmarks: set[str] = set()

    for cdir in search_dirs:
        if not cdir.is_dir():
            continue
        for est_path in cdir.rglob("estimates.json"):
            if est_path.parent.name != "new" or est_path.stat().st_mtime_ns < started:
                continue
            rel_parts = est_path.parent.parent.relative_to(cdir).parts
            bench_name = "::".join(rel_parts)
            if bench_name in seen_benchmarks:
                continue

            raw = json.loads(est_path.read_text(encoding="utf-8"))
            val: float | None = None
            for key in ("median", "Median", "mean", "Mean"):
                sec = raw.get(key)
                if isinstance(sec, dict) and "point_estimate" in sec:
                    val = float(sec["point_estimate"])
                    break
            if val is not None:
                results[bench_name] = val
                seen_benchmarks.add(bench_name)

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
) -> BaselineRecord:
    """Collect Criterion, micro-benchmarks, import times, and e2e metrics into a BaselineRecord."""
    commit = get_git_commit(repo_root)
    timestamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    criterion_metrics = find_criterion_estimates(repo_root)

    suite = run_all_micro_benchmarks(iterations=micro_iterations)
    micro_ops = {k: v.ops_per_sec for k, v in suite.samples.items()}
    micro_p99 = {k: v.p99_ns for k, v in suite.samples.items()}
    import_timings = suite.import_ms

    e2e_metrics = {} if skip_e2e else find_latest_e2e_results(repo_root)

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
    )


def compare_baselines(
    baseline: BaselineRecord,
    current: BaselineRecord,
    *,
    throughput_threshold_pct: float = -3.0,
    latency_threshold_pct: float = 5.0,
) -> list[str]:
    """Compare current measurements against baseline, identifying any regressions."""
    regressions: list[str] = []

    if baseline.micro_iterations != current.micro_iterations or baseline.micro_iterations <= 0:
        regressions.append("Incompatible microbenchmark iteration counts")
    for category in ("micro_ops_per_sec", "e2e_rps", "criterion_ns_per_iter", "micro_p99_ns", "import_ms"):
        previous: dict[str, float] = getattr(baseline, category)
        measured: dict[str, float] = getattr(current, category)
        if not previous and category != "e2e_rps":
            regressions.append(f"Missing baseline measurements [{category}]")
        throughput = category in {"micro_ops_per_sec", "e2e_rps"}
        threshold = throughput_threshold_pct if throughput else latency_threshold_pct
        for name, original in previous.items():
            value = measured.get(name)
            if value is None:
                regressions.append(f"Missing measurement [{category}] {name}")
            elif not (math.isfinite(original) and math.isfinite(value) and original > 0 and value > 0):
                regressions.append(f"Invalid measurement [{category}] {name}")
            else:
                pct = ((value - original) / original) * 100.0
                if pct < threshold if throughput else pct > threshold:
                    regressions.append(
                        f"REGRESSION [{category}] {name}: {pct:+.2f}% exceeds {threshold:+.2f}% threshold"
                    )

    return regressions


def _newer(current: str, previous: str) -> bool:
    try:
        candidate = datetime.fromisoformat(current)
        reference = datetime.fromisoformat(previous)
    except (TypeError, ValueError):
        return False
    return candidate.tzinfo is not None and reference.tzinfo is not None and candidate > reference


def compare_supplemental(reference: Path, candidate: Path, *, commit: str | None = None) -> list[str]:
    """Check each archived free-threaded and adapter workload with its original configuration."""
    failures: list[str] = []
    reports = sorted(reference.glob("*.json"))
    if not reports:
        return [f"Missing reference reports in {reference}"]
    if reference.name == "pre-perf-20261219":
        required = ("ft-summary", "sql-sqlite", "sql-duckdb", "sql-sqlspec-sqlite", "storage-memory", "storage-local")
        failures.extend(
            f"Missing reference report {name}" for name in required if not (reference / f"{name}.json").is_file()
        )
    for path in reports:
        current = candidate / path.name
        if not current.is_file():
            failures.append(f"Missing report {current}")
            continue
        before, after = (json.loads(item.read_bytes()) for item in (path, current))
        identity: tuple[str, ...]
        metrics: tuple[str, ...]
        if commit is not None:
            timestamp = "timestamp" if path.name == "ft-summary.json" else "generated_at"
            if after.get("commit") != commit or not _newer(after.get(timestamp, ""), before[timestamp]):
                failures.append(f"Stale or mismatched report {current}")
                continue
        if path.name == "ft-summary.json":
            header = ("python_version", "ft_python", "host", "gil_enabled")
            cases = "e2e_results"
            identity = ("target", "topology", "scenario", "protocol", "concurrency", "duration", "gil_enabled")
            metrics = ("rps", "latency_p50_s", "latency_p95_s", "latency_p99_s")
        else:
            header = ("schema_version", "category", "engine", "gil_enabled")
            if before.get("engine") == "local":
                if not str(after.get("target_redacted", "")).startswith("file://"):
                    failures.append(f"Incompatible storage backend {path.name}")
            elif before.get("target_redacted") != after.get("target_redacted"):
                failures.append(f"Incompatible target {path.name}")
            cases = "cases"
            identity = ("case", "driver", "driver_mode", "threads", "iterations", "gil_enabled")
            metrics = ("ops_per_sec", "median_ms", "p99_ms")
        if any(k not in before or before[k] != after.get(k) for k in header):
            failures.append(f"Incompatible configuration {path.name}")
            continue
        if not before.get(cases):
            failures.append(f"Empty reference {path.name}")
        for row in before[cases]:
            label = f"{path.name} {row[identity[0]]} {row.get('scenario', row.get('driver'))}"
            matches = [r for r in after.get(cases, []) if all(r.get(k) == row[k] for k in identity)]
            if len(matches) != 1:
                failures.append(f"Missing or ambiguous measurement {label}")
                continue
            sample = matches[0]
            if cases == "e2e_results" and (sample.get("errors") != 0 or sample.get("gil_enabled") is not False):
                failures.append(f"Invalid free-threaded run {label}")
            for metric in metrics:
                old, new = row.get(metric), sample.get(metric)
                if any(type(v) not in (int, float) or not math.isfinite(v) or v <= 0 for v in (old, new)):
                    failures.append(f"Invalid {label} {metric}")
                elif new < old * 0.97 if metric in {"rps", "ops_per_sec"} else new > old * 1.05:
                    failures.append(f"REGRESSION {label} {metric}: {(new / old - 1):+.2%}")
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
    )

    data = msgspec.to_builtins(record)
    out_file.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    sys.stdout.write(f"Recorded baseline '{args.name}' to {out_file}\n")
    return 0


def check_command(args: argparse.Namespace, repo_root: Path) -> int:
    """Handle baseline check command."""
    baseline_dir = repo_root / "tools/benchmarks/baselines"
    baseline_file = baseline_dir / f"{args.baseline}.json"

    if not baseline_file.exists():
        sys.stderr.write(f"Baseline file {baseline_file} does not exist\n")
        return 1

    baseline_data = json.loads(baseline_file.read_text(encoding="utf-8"))
    baseline = msgspec.convert(baseline_data, BaselineRecord)

    if args.current:
        cur_path = Path(args.current)
        cur_data = json.loads(cur_path.read_text(encoding="utf-8"))
        current = msgspec.convert(cur_data, BaselineRecord)
    else:
        current = collect_baseline(
            "current",
            repo_root,
            skip_e2e=not baseline.e2e_rps,
            micro_iterations=args.iterations,
        )

    regressions = compare_baselines(baseline, current)

    if current.commit in {"", "unknown", baseline.commit} or not _newer(current.timestamp, baseline.timestamp):
        regressions.append("Expected a newer measurement from an independent candidate revision")

    supplemental = baseline_dir / args.baseline
    if supplemental.is_dir() or args.baseline == "pre-perf-20261219":
        candidate = (
            Path(args.current).with_suffix("") if args.current else repo_root / "tools/benchmarks/results/current"
        )
        regressions.extend(compare_supplemental(supplemental, candidate, commit=current.commit))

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

    chk = subparsers.add_parser("check", help="Compare current measurements against a named baseline")
    chk.add_argument("--baseline", required=True, help="Baseline name to compare against")
    chk.add_argument("--current", help="Optional path to current JSON file instead of measuring live")
    chk.add_argument("--iterations", type=int, default=1000, help="Micro-benchmark iterations")

    args = parser.parse_args(argv)
    repo_root = Path.cwd()

    if args.subcommand == "record":
        return record_command(args, repo_root)
    if args.subcommand == "check":
        return check_command(args, repo_root)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
