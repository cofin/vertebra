"""Deterministic offline SQLSpec microbenchmark harness and regression gate."""

import argparse
import datetime as dt
import math
import platform
import statistics
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Annotated

import msgspec

import vertebra
import vertebra._vertebra as _vertebra_native
from tools.benchmarks.adapters.base import detect_gil_enabled
from vertebra.extensions.sqlspec.adapters.sqlite import SQLiteSyncConfig, SQLiteSyncDriver
from vertebra.extensions.sqlspec.native import SQLSpecPlugin
from vertebra.framework.app import Vertebra
from vertebra.framework.di import Dependency
from vertebra.framework.routing.router import get
from vertebra.testing import SyncTestClient
from vertebra.utils.serializers import decode_json, format_json

_REPO_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_CEILINGS_US: dict[str, float] = {
    "provide_session": 1_000.0,
    "select_one_struct": 500.0,
    "execute_json_bytes": 500.0,
    "sqlspec_plugin_request": 2_000.0,
}

WORKLOAD_NAMES: tuple[str, ...] = (
    "provide_session",
    "select_one_struct",
    "execute_json_bytes",
    "sqlspec_plugin_request",
)


class BenchItem(msgspec.Struct, frozen=True):
    """Row schema hydrated by the ``select_one_struct`` microbenchmark."""

    id: int
    name: str
    score: float


class WorkloadSample(msgspec.Struct, frozen=True, kw_only=True):
    """Latency and throughput telemetry for a single SQLSpec microbenchmark workload."""

    name: str
    iterations: int
    rounds: int
    median_us: float
    p95_us: float
    ops_per_sec: float
    ceiling_us: float
    passed: bool


class SqlSpecMicroReport(msgspec.Struct, frozen=True, kw_only=True):
    """Structured JSON report emitted by ``tools.benchmarks.sqlspec_micro``."""

    timestamp: str
    workloads: dict[str, WorkloadSample]
    all_passed: bool
    commit: str = "unknown"
    host: str = "unknown"
    python_version: str = "unknown"
    gil_enabled: bool | None = None


def _resolve_git_commit(repo_root: Path = _REPO_ROOT) -> str:
    """Return the current Git ``HEAD`` commit SHA or ``'unknown'`` when unavailable."""
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError:
        return "unknown"
    commit = result.stdout.strip()
    if result.returncode == 0 and commit:
        return commit
    return "unknown"


def verify_runtime_provenance(
    repo_root: Path = _REPO_ROOT,
    *,
    module_files: Mapping[str, str | None] | None = None,
) -> None:
    """Verify ``vertebra`` and ``vertebra._vertebra`` resolve inside this checkout or its virtualenv.

    Accepts checkout sources under ``src/py/vertebra``, repo-local ``.venv`` and ``.venv-ft``
    directories (including symlinked worktree virtualenvs and CI wheels installed into ``.venv``),
    and an active virtualenv located inside ``repo_root``.
    """
    resolved_root = repo_root.resolve()
    allowed_roots: list[Path] = [
        (resolved_root / "src" / "py" / "vertebra").resolve(),
        (resolved_root / ".venv").resolve(),
        (resolved_root / ".venv-ft").resolve(),
    ]
    active_prefix = Path(sys.prefix).resolve()
    base_prefix = Path(sys.base_prefix).resolve()
    if (
        active_prefix != base_prefix
        and active_prefix.is_relative_to(resolved_root)
        and active_prefix not in allowed_roots
    ):
        allowed_roots.append(active_prefix)

    targets: Mapping[str, str | None] = (
        {
            "vertebra": getattr(vertebra, "__file__", None),
            "vertebra._vertebra": getattr(_vertebra_native, "__file__", None),
        }
        if module_files is None
        else module_files
    )
    for name, raw_file in targets.items():
        if not raw_file:
            msg = f"Module {name!r} is missing __file__; cannot verify benchmark provenance"
            raise RuntimeError(msg)
        resolved_file = Path(raw_file).resolve()
        if not any(resolved_file.is_relative_to(root) for root in allowed_roots):
            roots_display = ", ".join(str(root) for root in allowed_roots)
            msg = f"Module {name!r} resolved to {resolved_file}, outside expected roots ({roots_display})"
            raise RuntimeError(msg)


def _measure_callable(
    fn: Callable[[], None],
    *,
    iterations: int,
    rounds: int,
    warmup_rounds: int,
) -> tuple[float, float, float]:
    """Run warmup and timed rounds, returning ``(median_us, p95_us, ops_per_sec)``."""
    for _ in range(warmup_rounds):
        for _ in range(iterations):
            fn()

    per_op_us: list[float] = []
    for _ in range(rounds):
        start_ns = time.perf_counter_ns()
        for _ in range(iterations):
            fn()
        elapsed_ns = time.perf_counter_ns() - start_ns
        per_op_us.append((elapsed_ns / iterations) / 1_000.0)

    ordered = sorted(per_op_us)
    median_us = statistics.median(ordered)
    p95_idx = max(0, math.ceil(len(ordered) * 0.95) - 1)
    p95_us = ordered[p95_idx]
    ops_per_sec = 1_000_000.0 / median_us if median_us > 0 else 0.0
    return median_us, p95_us, ops_per_sec


def _build_sample(
    name: str,
    fn: Callable[[], None],
    *,
    iterations: int,
    rounds: int,
    warmup_rounds: int,
    ceiling_us: float,
) -> WorkloadSample:
    """Measure ``fn`` and evaluate it against ``ceiling_us``."""
    median_us, p95_us, ops_per_sec = _measure_callable(
        fn,
        iterations=iterations,
        rounds=rounds,
        warmup_rounds=warmup_rounds,
    )
    return WorkloadSample(
        name=name,
        iterations=iterations,
        rounds=rounds,
        median_us=round(median_us, 3),
        p95_us=round(p95_us, 3),
        ops_per_sec=round(ops_per_sec, 2),
        ceiling_us=ceiling_us,
        passed=median_us <= ceiling_us,
    )


def benchmark_provide_session(
    *,
    iterations: int,
    rounds: int,
    warmup_rounds: int,
    ceiling_us: float,
) -> WorkloadSample:
    """Benchmark opening and closing an in-memory SQLite SQLSpec session."""
    config = SQLiteSyncConfig(path=":memory:", share_pool=False)

    def run() -> None:
        with config.provide_session() as session:
            if session.dialect != "sqlite":
                msg = f"Unexpected provide_session() dialect: {session.dialect!r}"
                raise RuntimeError(msg)

    run()
    return _build_sample(
        "provide_session",
        run,
        iterations=iterations,
        rounds=rounds,
        warmup_rounds=warmup_rounds,
        ceiling_us=ceiling_us,
    )


def benchmark_select_one_struct(
    *,
    iterations: int,
    rounds: int,
    warmup_rounds: int,
    ceiling_us: float,
) -> WorkloadSample:
    """Benchmark ``session.select_one(..., schema_type=BenchItem)`` against in-memory SQLite."""
    config = SQLiteSyncConfig(path=":memory:", share_pool=False)
    with config.provide_session() as session:
        session.execute("CREATE TABLE bench_items (id INTEGER PRIMARY KEY, name TEXT, score REAL)")
        session.execute("INSERT INTO bench_items (id, name, score) VALUES (?, ?, ?)", (1, "alpha", 42.5))

        def run() -> None:
            item = session.select_one(
                "SELECT id, name, score FROM bench_items WHERE id = ?",
                (1,),
                schema_type=BenchItem,
            )
            if item.id != 1 or item.name != "alpha":
                msg = f"Unexpected BenchItem payload: {item!r}"
                raise RuntimeError(msg)

        run()
        return _build_sample(
            "select_one_struct",
            run,
            iterations=iterations,
            rounds=rounds,
            warmup_rounds=warmup_rounds,
            ceiling_us=ceiling_us,
        )


def benchmark_execute_json_bytes(
    *,
    iterations: int,
    rounds: int,
    warmup_rounds: int,
    ceiling_us: float,
) -> WorkloadSample:
    """Benchmark ``session.execute(..., return_format='json_bytes')`` against in-memory SQLite."""
    config = SQLiteSyncConfig(path=":memory:", share_pool=False)
    with config.provide_session() as session:
        session.execute("CREATE TABLE bench_items (id INTEGER PRIMARY KEY, name TEXT, score REAL)")
        session.execute("INSERT INTO bench_items (id, name, score) VALUES (?, ?, ?)", (1, "alpha", 42.5))

        verified = session.execute(
            "SELECT id, name, score FROM bench_items WHERE id = ?",
            (1,),
            return_format="json_bytes",
        )
        decoded = decode_json(verified.body)
        if decoded != [{"id": 1, "name": "alpha", "score": 42.5}]:
            msg = f"Unexpected json_bytes payload: {decoded!r}"
            raise RuntimeError(msg)

        def run() -> None:
            response = session.execute(
                "SELECT id, name, score FROM bench_items WHERE id = ?",
                (1,),
                return_format="json_bytes",
            )
            if not response.body:
                msg = "execute(return_format='json_bytes') returned empty body"
                raise RuntimeError(msg)

        return _build_sample(
            "execute_json_bytes",
            run,
            iterations=iterations,
            rounds=rounds,
            warmup_rounds=warmup_rounds,
            ceiling_us=ceiling_us,
        )


def benchmark_sqlspec_plugin_request(
    *,
    iterations: int,
    rounds: int,
    warmup_rounds: int,
    ceiling_us: float,
) -> WorkloadSample:
    """Benchmark end-to-end Vertebra ``SQLSpecPlugin`` request DI and query execution overhead."""
    config = SQLiteSyncConfig(path=":memory:", share_pool=False)

    @get("/items/{item_id:int}")
    def get_item(item_id: int, db_session: Annotated[SQLiteSyncDriver, Dependency()]) -> dict[str, object]:
        row = db_session.select_one(
            "SELECT ? AS id, 'alpha' AS name, 42.5 AS score",
            (item_id,),
            schema_type=BenchItem,
        )
        return {"id": row.id, "name": row.name, "score": row.score}

    app = Vertebra(route_handlers=[get_item], plugins=[SQLSpecPlugin(config)])
    with SyncTestClient(app=app) as client:
        first = client.get("/items/1")
        if first.status_code != 200 or first.json() != {"id": 1, "name": "alpha", "score": 42.5}:
            msg = f"Unexpected SQLSpecPlugin response: status={first.status_code} body={first.text!r}"
            raise RuntimeError(msg)

        def run() -> None:
            response = client.get("/items/1")
            if response.status_code != 200:
                msg = f"SQLSpecPlugin request failed with status {response.status_code}"
                raise RuntimeError(msg)

        return _build_sample(
            "sqlspec_plugin_request",
            run,
            iterations=iterations,
            rounds=rounds,
            warmup_rounds=warmup_rounds,
            ceiling_us=ceiling_us,
        )


def run_suite(
    *,
    iterations: int = 100,
    rounds: int = 5,
    warmup_rounds: int = 1,
    ceilings_us: Mapping[str, float] | None = None,
) -> SqlSpecMicroReport:
    """Run all four offline SQLSpec microbenchmark workloads and return a structured report."""
    verify_runtime_provenance()
    resolved = dict(DEFAULT_CEILINGS_US)
    if ceilings_us is not None:
        resolved.update(ceilings_us)

    samples = {
        "provide_session": benchmark_provide_session(
            iterations=iterations,
            rounds=rounds,
            warmup_rounds=warmup_rounds,
            ceiling_us=resolved["provide_session"],
        ),
        "select_one_struct": benchmark_select_one_struct(
            iterations=iterations,
            rounds=rounds,
            warmup_rounds=warmup_rounds,
            ceiling_us=resolved["select_one_struct"],
        ),
        "execute_json_bytes": benchmark_execute_json_bytes(
            iterations=iterations,
            rounds=rounds,
            warmup_rounds=warmup_rounds,
            ceiling_us=resolved["execute_json_bytes"],
        ),
        "sqlspec_plugin_request": benchmark_sqlspec_plugin_request(
            iterations=iterations,
            rounds=rounds,
            warmup_rounds=warmup_rounds,
            ceiling_us=resolved["sqlspec_plugin_request"],
        ),
    }
    return SqlSpecMicroReport(
        timestamp=dt.datetime.now(tz=dt.UTC).isoformat(),
        workloads=samples,
        all_passed=all(sample.passed for sample in samples.values()),
        commit=_resolve_git_commit(),
        host=platform.node() or "unknown",
        python_version=platform.python_version(),
        gil_enabled=detect_gil_enabled(),
    )


def _parse_budget_overrides(entries: Sequence[str], max_median_us: float | None) -> dict[str, float]:
    """Parse ``--budget name=us`` and ``--max-median-us`` CLI overrides."""
    overrides: dict[str, float] = {}
    if max_median_us is not None:
        if not math.isfinite(max_median_us) or max_median_us <= 0:
            msg = "--max-median-us must be a positive finite number"
            raise ValueError(msg)
        for name in WORKLOAD_NAMES:
            overrides[name] = max_median_us
    for raw in entries:
        if "=" not in raw:
            msg = f"Invalid --budget entry {raw!r}; expected NAME=MICROSECONDS"
            raise ValueError(msg)
        name, raw_limit = raw.split("=", 1)
        if name not in DEFAULT_CEILINGS_US:
            msg = f"Unknown workload {name!r}; expected one of {', '.join(WORKLOAD_NAMES)}"
            raise ValueError(msg)
        limit = float(raw_limit)
        if limit <= 0 or not math.isfinite(limit):
            msg = f"Budget for {name!r} must be a positive finite number, got {raw_limit!r}"
            raise ValueError(msg)
        overrides[name] = limit
    return overrides


def _build_parser() -> argparse.ArgumentParser:
    """Create the CLI argument parser for ``tools.benchmarks.sqlspec_micro``."""
    parser = argparse.ArgumentParser(description="Run deterministic offline SQLSpec microbenchmarks.")
    parser.add_argument("--iterations", type=int, default=100, help="Operations per timed round.")
    parser.add_argument("--rounds", type=int, default=5, help="Number of timed rounds.")
    parser.add_argument("--warmup", type=int, default=1, help="Number of warmup rounds.")
    parser.add_argument(
        "--check",
        action="store_true",
        help="Exit with status 1 if any workload median_us exceeds its configured ceiling.",
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=None,
        help="Optional path to write the structured JSON telemetry report.",
    )
    parser.add_argument(
        "--budget",
        action="append",
        default=[],
        metavar="NAME=US",
        help="Override upper-bound ceiling in microseconds for a specific workload.",
    )
    parser.add_argument(
        "--max-median-us",
        type=float,
        default=None,
        help="Override upper-bound ceiling in microseconds for all workloads.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for running and gating SQLSpec microbenchmarks."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.iterations <= 0 or args.rounds <= 0 or args.warmup < 0:
        sys.stderr.write("sqlspec_micro: iterations and rounds must be positive and warmup must be nonnegative\n")
        return 2
    try:
        overrides = _parse_budget_overrides(args.budget, args.max_median_us)
    except ValueError as exc:
        sys.stderr.write(f"sqlspec_micro: {exc}\n")
        return 2

    report = run_suite(
        iterations=args.iterations,
        rounds=args.rounds,
        warmup_rounds=args.warmup,
        ceilings_us=overrides,
    )
    if args.json_out is not None:
        payload = format_json(report, indent=2).encode("utf-8")
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_bytes(payload + b"\n")

    for name in WORKLOAD_NAMES:
        sample = report.workloads[name]
        status = "PASS" if sample.passed else "FAIL"
        sys.stdout.write(
            f"[{status}] {sample.name}: median={sample.median_us:.2f}us "
            f"p95={sample.p95_us:.2f}us ops/s={sample.ops_per_sec:.1f} "
            f"(ceiling={sample.ceiling_us:.2f}us)\n"
        )

    if args.check and not report.all_passed:
        failing = [name for name, sample in report.workloads.items() if not sample.passed]
        sys.stderr.write(f"sqlspec_micro: ceiling breached for {', '.join(failing)}\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
