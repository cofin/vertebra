---
type: Task
id: "live-state-viewer-projection:t03"
chapter_id: null
title: Add no-projector and projected room broadcast micro-benchmarks
description: Register live_room_broadcast_unprojected and live_room_broadcast_projected samples in make bench-micro so the no-projector fast path has a measured baseline.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - tools/benchmarks/micro.py
  - src/py/tests/unit/tools/test_benchmarks_cli.py
  - src/py/vertebra/framework/live.py
  - .agents/bundles/specs/live-state-viewer-projection/spec.md
files:
  - tools/benchmarks/micro.py
tests:
  - src/py/tests/unit/tools/test_benchmarks_cli.py
estimated_loc: 90
plan_revision: 2
plan_commit: 06acb8fb6
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: micro-bench
    resource: repo:tools/benchmarks/micro.py::run_all_micro_benchmarks
    title: Python micro-benchmark registry
  - id: live-room
    resource: repo:src/py/vertebra/framework/live.py::LiveStateRoom
    title: LiveStateRoom.broadcast_pending under benchmark
tags: [benchmarks, live-state, performance]
---

# t03 — Add no-projector and projected room broadcast micro-benchmarks

## Objective & Scope Boundary

Cover the benchmark half of R3. Add `benchmark_live_room_broadcast_unprojected` and `benchmark_live_room_broadcast_projected` to `tools/benchmarks/micro.py`, using the signatures in root `spec.md` section 2.2, and register both in `run_all_micro_benchmarks`[^micro-bench]. No production code changes.

## Bounded Read Manifest

- `tools/benchmarks/micro.py`: `MicroBenchSample`, `_time_callable`, `benchmark_cache_memory_get_set` as the shape to copy, and the `benchmarks` tuple in `run_all_micro_benchmarks`.
- `src/py/tests/unit/tools/test_benchmarks_cli.py`: `test_micro_benchmarks_emit_expected_keys` and the single-sample test near `benchmark_cache_memory_get_set`.
- `src/py/vertebra/framework/live.py`: `LiveState`, `LiveStateRoom.__init__`, `attach_viewer`, and `broadcast_pending`[^live-room].

## Contracts & Edge Cases

- Define a module-level `_BenchBoard(LiveState)` with `count: int = 0`.
- Add a private `_drive_ready[T](coro: Coroutine[Any, Any, T]) -> T`. It calls `coro.send(None)` and returns `StopIteration.value`. If the coroutine yields, it closes the coroutine and raises `RuntimeError("coroutine suspended during micro-benchmark")`. Import `Coroutine` from `collections.abc`.
- Use an `async def _sink(channel: str, payload: bytes) -> None` publisher that never awaits.
- Unprojected bench: build `LiveStateRoom("bench", _BenchBoard(), publish_fn=_sink)`. Each `run()` does `state.count += 1`, then `_drive_ready(room.broadcast_pending())`. Before timing, probe once and raise `RuntimeError` unless exactly one frame comes back.
- Projected bench: use the same state shape with `project_delta=lambda frame, _principal: frame`, and attach four `Principal(subject=f"viewer-{i}")` viewers with the default key. Run the same `run()` and the same probe.
- Sample names: `live_room_broadcast_unprojected` and `live_room_broadcast_projected`.
- Room `_history` grows by one entry per iteration. That is acceptable at bench iteration counts; do not clear private state.
- No inline `#` comments. Use a Google-style docstring on each public bench function.

## Test Matrix

| Test | Asserts |
| --- | --- |
| `test_micro_benchmarks_emit_expected_keys` (update) | `expected_samples` includes both new names |
| `test_live_room_broadcast_benchmarks_report_samples` (new) | Each bench at `iterations=2` returns a sample whose `name` matches and whose `median_ns` and `ops_per_sec` are positive |

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/micro.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync ruff format --check tools/benchmarks/micro.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync mypy tools/benchmarks/micro.py
uv run --no-sync pytest src/py/tests/unit/tools/test_benchmarks_cli.py -q --tb=short
```

`make bench-micro` is optional and is not part of the gate. Comparing `live_room_broadcast_unprojected` before and after t01 confirms the fast path did not regress.

## Acceptance Criteria

- `run_all_micro_benchmarks(iterations=5)` reports both samples.
- The benchmarks call only public `LiveStateRoom` and `LiveState` APIs and start no event loop.

[^micro-bench]: repo:tools/benchmarks/micro.py::run_all_micro_benchmarks
[^live-room]: repo:src/py/vertebra/framework/live.py::LiveStateRoom
