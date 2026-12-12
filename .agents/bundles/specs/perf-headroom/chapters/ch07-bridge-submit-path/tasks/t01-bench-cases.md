---
type: Task
id: "perf-headroom:ch07:t01"
chapter_id: ch07-bridge-submit-path
title: Benchmark cases for the bridge submit path
description: Add micro cases for a native msgspec.Struct return and Request.path access, and a Criterion case for the supervisor's ring drain, so the chapter's performance tasks each have a benchmark.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - tools/benchmarks/micro.py
  - src/rs/vertebra-core/benches/shm_transport.rs
  - src/rs/vertebra-core/src/transport/ring_pair.rs
  - src/py/tests/unit/tools/test_benchmarks_cli.py
  - src/py/vertebra/_vertebra.pyi
files:
  - tools/benchmarks/micro.py
  - src/rs/vertebra-core/benches/shm_transport.rs
  - src/py/tests/unit/tools/test_benchmarks_cli.py
tests:
  - src/py/tests/unit/tools/test_benchmarks_cli.py
estimated_loc: 100
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: micro
    resource: repo:tools/benchmarks/micro.py::run_all_micro_benchmarks
    title: "Micro-benchmark registry"
  - id: shm-bench
    resource: repo:src/rs/vertebra-core/benches/shm_transport.rs
    title: "response_ring Criterion group"
  - id: drain
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair.rs::TieredRingSet
    title: "drain_frames_with, the supervisor's reader"
  - id: bench-test
    resource: repo:src/py/tests/unit/tools/test_benchmarks_cli.py
    title: "Micro-benchmark key test"
tags: [benchmarks, worker-bridge]
---

# ch07:t01 — Benchmark Cases for the Bridge Submit Path

## Objective & Scope Boundary

Add the benchmarks that the chapter's performance tasks need and that do not exist today.[^micro][^shm-bench] No product code changes.

| New case | Measures | Used by |
| --- | --- | --- |
| `drive_native_struct_return` (micro) | `drive_native_batch` finalizing eight plain `msgspec.Struct` returns: two type probes and one JSON header per item | t03, t08 |
| `request_path_access` (micro) | `Request.path` on a slab-backed request | t10 |
| `response_ring/send_drain_frames/{64,1024}` (Criterion) | Send one response, then drain it with `TieredRingSet::drain_frames_with`, the supervisor's reader[^drain] | t04 |

`dispatch_compiled_batch`, `request_headers_materialization`, and `response_ring/send_recv_response` already exist and serve t05, t11, and t04.

ch04 and ch12 run later in the stack and add their own cases to `micro.py`; they rebase on this task's text.

## Bounded Read Manifest

- `tools/benchmarks/micro.py`: `benchmark_dispatch_compiled_batch`, `benchmark_request_headers_materialization`, `_time_callable`, `MicroBenchSample`, `run_all_micro_benchmarks`.
- `src/rs/vertebra-core/benches/shm_transport.rs`: `bench_response_ring`.
- `src/py/vertebra/_vertebra.pyi`: `drive_native_batch`.

## Contracts & Edge Cases

- Annotation rule, done first: `micro.py` and `test_benchmarks_cli.py` both start with `from __future__ import annotations`. Remove it from both, quote any forward reference Mypy then reports, and run Mypy on both files and the key test before adding the cases.
- `benchmark_drive_native_struct_return(iterations: int = 2000) -> MicroBenchSample`:
  - Calls `init_transport()` first, as `benchmark_dispatch_compiled_batch` does.
  - Uses a module-level `_BenchItem(msgspec.Struct, frozen=True, gc=False)` with `item_id: int` and `name: str`, and no `to_fastpath_tuple` or `iter_tasks`.
  - Uses a module-level `async def _bench_item_handler(item_id: int) -> _BenchItem` that returns without awaiting.
  - `run()` calls `drive_native_batch([(i + 1, _bench_item_handler(i), 200) for i in range(8)])`.
  - It raises `RuntimeError` before timing if one call does not return `8`.
- `benchmark_request_path_access(iterations: int = 2000) -> MicroBenchSample` builds `Request.from_parts("GET", "/api/v1/users/42/orders")` once; `run()` reads `req.path`.
- Both functions join the `benchmarks` tuple in `run_all_micro_benchmarks`, after `benchmark_dispatch_compiled_async_batch`.
- `bench_response_ring` gains `BenchmarkId::new("send_drain_frames", body_size)` for body sizes 64 and 1024. Each iteration sends with `set.send_response(42, 200, headers, &body)` and drains with `set.drain_frames_with(1, |frame| { black_box(frame.body.len()); })`, using `std::hint::black_box`.
- No inline `#` comments in Python; Google-style docstrings on the new functions.

## Test Matrix

| Test | Change |
| --- | --- |
| `test_micro_benchmarks_emit_expected_keys` in `test_benchmarks_cli.py`[^bench-test] | Add `"drive_native_struct_return"` and `"request_path_access"` to `expected_samples` |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check tools/benchmarks/micro.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync ruff format --check tools/benchmarks/micro.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync mypy tools/benchmarks/micro.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync pytest src/py/tests/unit/tools/test_benchmarks_cli.py -q --tb=short -k micro_benchmarks_emit_expected_keys
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core --benches -- -D warnings && cargo bench -p vertebra-core --bench shm_transport -- --test response_ring)
```

Record one run of each new case in the commit body as the chapter's starting numbers: the two micro cases with `"$PYO3_PYTHON" -c "from tools.benchmarks.micro import <fn>; print(<fn>(iterations=20000))"`, and `send_drain_frames` with `(cd src/rs && cargo bench -p vertebra-core --bench shm_transport -- response_ring --noplot)`.

## Acceptance Criteria

- `from __future__ import annotations` is gone from both Python files, and Mypy is clean on them.
- Both micro cases appear in `run_all_micro_benchmarks` output and in the key test.
- `cargo bench ... -- --test response_ring` runs `send_drain_frames/64` and `send_drain_frames/1024`.
- No product file changes.

[^micro]: repo:tools/benchmarks/micro.py::run_all_micro_benchmarks
[^shm-bench]: repo:src/rs/vertebra-core/benches/shm_transport.rs — `bench_response_ring`
[^drain]: repo:src/rs/vertebra-core/src/transport/ring_pair.rs::TieredRingSet — `drain_frames_with`
[^bench-test]: repo:src/py/tests/unit/tools/test_benchmarks_cli.py — `test_micro_benchmarks_emit_expected_keys`
