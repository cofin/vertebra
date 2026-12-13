---
type: Task
id: "ch04:t24"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Fix Makefile bench-check baseline, add static_serving, and point Criterion router bench at resolve_method"
description: "Fix Makefile bench-baseline and bench-check default from pre-cleanup to pre-refactor, add static_serving to make rs-bench, and point Criterion bench_router_lookup at Router::resolve_method."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "Makefile:45-65"
  - "Makefile:620-650"
  - "src/rs/vertebra-http/benches/server_throughput.rs:1-45"
  - "src/py/tests/unit/tools/test_bench_infrastructure.py:1-90"
files:
  - Makefile
  - src/rs/vertebra-http/benches/server_throughput.rs
tests:
  - src/py/tests/unit/tools/test_bench_infrastructure.py
estimated_loc: 65
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 7a0a950c
sources:
  - id: http-bench
    resource: "repo:src/rs/vertebra-http/benches/server_throughput.rs::bench_router_lookup"
    title: "Criterion router lookup benchmark"
tags:
  - benchmarks
  - criterion
  - makefile
---

# ch04:t24 — Fix `Makefile` `bench-check` Baseline, Add `static_serving`, and Point Criterion Router Bench at `resolve_method`

## Objective & Scope Boundary

Fix three benchmark harness defects identified in the performance audit: change `Makefile`'s broken `pre-cleanup` default baseline to `pre-refactor` (matching `tools/benchmarks/baselines/pre-refactor.json`), include `cargo bench -p vertebra-http --bench static_serving` in `make rs-bench`, and point `bench_router_lookup` in `src/rs/vertebra-http/benches/server_throughput.rs` at the live `Router::resolve_method` hot path instead of unused `Router::lookup`[^http-bench].

## Bounded Read Manifest

- `Makefile:45-65` — `NAME` / `BASELINE` defaults and benchmark help text.
- `Makefile:620-650` — `rs-bench`, `bench-baseline`, and `bench-check` recipes.
- `src/rs/vertebra-http/benches/server_throughput.rs:1-45` — `bench_router_lookup` setup and `router.lookup(...)` call.
- `src/py/tests/unit/tools/test_bench_infrastructure.py:1-90` — benchmark infrastructure unit checks.

## Contracts & Edge Cases

- **`Makefile`**:
  - Update default baseline variable for `bench-baseline` and `bench-check` from `pre-cleanup` to `pre-refactor` (matching the checked-in `tools/benchmarks/baselines/pre-refactor.json` file).
  - Add `cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench static_serving` (matching the existing `rs-bench` working-directory and flag style) into `rs-bench`.
- **`src/rs/vertebra-http/benches/server_throughput.rs`**:
  - Update `bench_router_lookup` to register routes with HTTP methods (matching production `Router` registration) and benchmark `black_box(router.resolve_method(&http::Method::GET, black_box("/api/v1/resource/50")))` so Criterion measures the real production dispatch path rather than the unused methodless `lookup` helper.
- **Test (`src/py/tests/unit/tools/test_bench_infrastructure.py`)**:
  - Add a unit test verifying `Makefile`'s `bench-check` default baseline exists under `tools/benchmarks/baselines/<default>.json` and that `static_serving` appears in `Makefile`'s `rs-bench` target.
- **Edge cases**: Ensure `cargo bench --no-run` compiles all `vertebra-http` benches cleanly (`server_throughput` and `static_serving`) with workspace features enabled.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Criterion bench compile & test mode | `server_throughput.rs` | `cargo bench -p vertebra-http --bench server_throughput --bench static_serving -- --test` exits `0`. |
| Baseline file existence and `rs-bench` coverage | `test_bench_infrastructure.py` | Default `BASELINE` in `Makefile` resolves to an existing JSON file under `tools/benchmarks/baselines/`, and `rs-bench` runs `static_serving`. |

## Verification

```bash
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench server_throughput --bench static_serving -- --test
uv run --no-sync pytest src/py/tests/unit/tools/test_bench_infrastructure.py -q --tb=short
uv run --no-sync ruff check src/py/tests/unit/tools/test_bench_infrastructure.py
```

## Acceptance Criteria

- [x] `Makefile` defaults `bench-baseline` and `bench-check` to `pre-refactor` and runs `static_serving` inside `make rs-bench`.
- [x] `bench_router_lookup` calls `Router::resolve_method` on the production HTTP dispatch path.
- [x] Criterion `--test` run and `test_bench_infrastructure.py` pass cleanly.
