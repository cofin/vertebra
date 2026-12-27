---
type: Task
id: "native-completion-bridge:ch01:t01"
chapter_id: ch01-runtime-footprint
title: "Tune default async-IO Tokio worker count with seeded storage and wired Redis"
description: "Seed bench-4k, wire AsyncRedisDriver in _data_backend.py, sweep VERTEBRA_IO_THREADS=2,4,8,16 at c=64 on vtb-data-embedded-native-1w, and pick the smallest async-IO default within 5% of 16."
status: stable
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "native-completion-bridge:ch01:t04"
read_set:
  - "src/rs/vertebra-core/src/py_async.rs:175-210"
  - "tools/benchmarks/targets.py:685-700"
  - "tools/benchmarks/apps/data_native.py:120-146"
  - "tools/benchmarks/apps/_data_backend.py:195-245"
  - "tools/benchmarks/apps/_data_backend.py:495-535"
  - "tools/benchmarks/apps/_data_backend.py:690-740"
  - "tools/benchmarks/scenarios.py:115-130"
files:
  - src/rs/vertebra-core/src/py_async.rs
  - tools/benchmarks/apps/_data_backend.py
  - tools/benchmarks/apps/data_native.py
  - tools/benchmarks/scenarios.py
  - docs/getting-started/configuration.md
  - .agents/bundles/research/custom_event_loop_20261223.md
tests:
  - src/rs/vertebra-core/src/py_async.rs
  - src/py/tests/unit/test_perf_baseline_artifacts.py
estimated_loc: 155
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
claimed_by: null
claimed_at: null
commit: 5426e6d69
sources:
  - id: py-async-bridge
    resource: repo:src/rs/vertebra-core/src/py_async.rs::PendingCompletion
    title: "Per-extension Tokio runtime worker initialization"
  - id: bench-targets
    resource: repo:tools/benchmarks/targets.py
    title: "Native data benchmark target vtb-data-embedded-native-1w"
tags:
  - runtime
  - tokio
  - benchmarks
completed_at: 2026-12-27T18:20:02Z
blocked_reason: null
---

# Tune default async-IO Tokio worker count with seeded storage and wired Redis

## Objective & Scope Boundary
Runs AFTER `t04` so per-wheel threads (`vtb-storage`, `vtb-postgres`, `vtb-redis`) are distinct in `/proc` during the sweep.[^py-async-bridge][^bench-targets]
Fix two benchmark gaps first. Seed `"bench-4k"` at startup so `object_get_4k` returns 200 (not 404) and support `local` or HTTP object-store backends for real async I/O. Wire `AsyncRedisDriver` into `DataBackend` (`tools/benchmarks/apps/_data_backend.py`) using existing `VTB_BENCH_CACHE_BACKEND=redis` and `VTB_BENCH_CACHE_DSN`.
Sweep `VERTEBRA_IO_THREADS=2,4,8,16` at `-c 64` on `vtb-data-embedded-native-1w` and choose the smallest async-IO default within 5% of 16 on both throughput and p99.

## Bounded Read Manifest
- `src/rs/vertebra-core/src/py_async.rs:175-210` — `runtime_handle()` and default async-IO worker count.
- `tools/benchmarks/targets.py:685-700` — `vtb-data-embedded-native-1w` (port `8101`).
- `tools/benchmarks/apps/_data_backend.py:195-245,495-535,690-740` — `cache_backend`, `cache_dsn`, `_ensure_stores`, `aclose`.
- `tools/benchmarks/apps/data_native.py:120-146` — `/object/{key}`, `/async-db`, startup/shutdown hooks.
- `tools/benchmarks/scenarios.py:115-130` — `object_get_4k`.

## Contracts & Edge Cases
- In `tools/benchmarks/apps/_data_backend.py`:
  - Wire lazy `AsyncRedisDriver` when `self.config.cache_backend == "redis"` using `self.config.cache_dsn`, expose `get_cache_key(key: str)` and `seed_bench_fixtures()` (putting 4 KiB into `"bench-4k"` and `b"ok"` into Redis `"bench:key"`), and close the Redis driver in `aclose()`.
- In `tools/benchmarks/apps/data_native.py`:
  - Seed `"bench-4k"` and `"bench:key"` during `@app.on_startup` so `GET /object/bench-4k` and `GET /redis-get` never 404.
  - Add `@app.get("/redis-get")` calling `await resolved_backend.get_cache_key("bench:key")`.
- In `tools/benchmarks/scenarios.py`: add `"redis_get": Scenario(path="/redis-get", description="Redis GET single key")`.
- Because `tools/benchmarks/cli.py:311` appends to `-o`, remove each target `tokio-workers-$n.jsonl` before capturing.
- Run storage against a real async I/O object-store backend (`floci_s3` / `local` / `rustfs` when available; note explicitly if `memory://` fallback was used).
- Note Tokio's blocking pool shares the wheel thread name, so total `vtb-*` threads include blocking workers alongside async reactor workers.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Fixture seeding | Startup + `GET /object/bench-4k` + `GET /redis-get` | HTTP 200 (zero 404s) |
| Default worker sweep | `VERTEBRA_IO_THREADS=2,4,8,16` at `-c 64` | Smallest count within 5% of 16 on throughput and p99 selected |
| Explicit override | `VERTEBRA_IO_THREADS=3` | Runtime uses 3 worker threads |

## Verification
- For `n` in `2 4 8 16`: `rm -f tools/benchmarks/baselines/tokio-workers-$n.jsonl && VERTEBRA_IO_THREADS=$n VTB_BENCH_STORAGE_BACKEND="${STORAGE_BACKEND:-floci_s3}" VTB_BENCH_DB_BACKEND=postgres VTB_BENCH_DB_DSN="$PG_DSN" VTB_BENCH_CACHE_BACKEND=redis VTB_BENCH_CACHE_DSN="$REDIS_URL" uv run --no-sync --group bench --group postgres-bench python -m tools.benchmarks run -t vtb-data-embedded-native-1w -s object_get_4k,async_db,redis_get -c 64 -o tools/benchmarks/baselines/tokio-workers-$n.jsonl`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features pyo3 py_async`
- `(cd src/rs && cargo clippy -p vertebra-core --features pyo3 --all-targets -- -D warnings)`
- `uv run --no-sync pytest src/py/tests/unit/test_perf_baseline_artifacts.py -q --tb=short`

## Acceptance Criteria
- [x] `"bench-4k"` and Redis `"bench:key"` seed cleanly (zero 404s) and `DataBackend.aclose()` closes `AsyncRedisDriver`.
- [x] Freshly truncated sweep JSONL files exist for 2, 4, 8, and 16 workers and summary table is recorded in `.agents/bundles/research/custom_event_loop_20261223.md`.
- [x] `VERTEBRA_IO_THREADS` per-wheel behavior is documented in `docs/getting-started/configuration.md`.
