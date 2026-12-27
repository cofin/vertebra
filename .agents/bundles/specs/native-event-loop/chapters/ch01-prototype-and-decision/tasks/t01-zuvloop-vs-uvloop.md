---
type: Task
id: "native-event-loop:ch01:t01"
chapter_id: ch01-prototype-and-decision
title: "Benchmark asyncio, uvloop, rloop, and zuvloop across 3.12 and 3.15t with <15% early exit"
description: "Provision .venv-ft loops and FT adapters, add /httpx-get and /asyncpg-get with managed local upstream, capture >=5 repeated release runs per backend (asyncio, uvloop, rloop, zuvloop), and run the <15% early-exit check."
status: stable
worksheet_format: compact
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on: []
read_set:
  - "tools/benchmarks/targets.py:254-276"
  - "tools/benchmarks/targets.py:685-700"
  - "tools/benchmarks/targets.py:795-820"
  - "tools/benchmarks/apps/data_native.py:1-146"
  - "tools/benchmarks/scenarios.py:65-130"
  - "pyproject.toml:180-195"
  - "pyproject.toml:240-255"
  - "pyproject.toml:285-305"
files:
  - tools/benchmarks/apps/data_native.py
  - tools/benchmarks/scenarios.py
  - .agents/bundles/research/custom_event_loop_20261223.md
tests:
  - src/py/tests/unit/test_perf_baseline_artifacts.py
estimated_loc: 140
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bench-targets
    resource: repo:tools/benchmarks/targets.py
    title: "Native data targets vtb-data-embedded-native-1w and vtb-ft-data-native-1t"
  - id: research-dossier
    resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
    title: "Research dossier"
tags:
  - benchmarks
  - event-loop
---

# Benchmark asyncio, uvloop, rloop, and zuvloop across 3.12 and 3.15t with <15% early exit

## Objective & Scope Boundary
Prerequisites `free-threaded-worker-loops` (including the `cli/launch.py` `--loop` fix so `vtb run` preserves `VERTEBRA_LOOP`) and `native-completion-bridge` (`ch01-runtime-footprint`) are complete. Sequence running `ch01:t01` after `runtime-perf-di-and-litestar3:ch01` runtime hot-path fixes.
Add `/httpx-get` and `/asyncpg-get` routes and scenarios, and provision `.venv-ft` with `uvloop`, `rloop`, `zuvloop`, and FT adapter wheels (`_sqlite`, `_postgres`, `_redis`, `_storage`). Record any unavailable wheel plainly. Capture release-build numbers for `asyncio`, `uvloop`, `rloop`, and `zuvloop` across Python 3.12 and 3.15t (plus 3.14t for R3), then check the early-exit threshold.[^bench-targets][^research-dossier]

## Bounded Read Manifest
- `tools/benchmarks/targets.py:254-276,685-700,795-820`: `_ft_data_env`, `vtb-data-embedded-native-1w` (3.12), and `vtb-ft-data-native-1t` (3.15t / 3.14t).
- `tools/benchmarks/apps/data_native.py:1-146`: existing data routes plus `redis_get` from Spec B `ch01:t01`.
- `tools/benchmarks/scenarios.py:65-130`: `db`, `async_db`, and `redis_get`.
- `pyproject.toml:180-195,240-255,285-305`: `httpx2`, `zuvloop; python_version >= '3.14'`, `bench`, and `postgres-bench` (`asyncpg`).

## Contracts & Edge Cases
- Assert and log the actual active loop class (`type(asyncio.get_running_loop()).__module__`) during startup (or expose in `/health` JSON) so silent fallback to stdlib `asyncio` fails loudly.
- Provision `.venv-ft` by installing `uvloop`, `rloop`, and `zuvloop` alongside `--group test-loops`, `httpx2`, `asyncpg`, and release FT `.so` builds of `vertebra-sqlite`, `vertebra-postgres`, `vertebra-redis`, and `vertebra-storage` before Python 3.15t runs (avoiding 3.12 `.venv` contamination). If a wheel for `uvloop`, `rloop`, or `zuvloop` is unavailable on a target interpreter (for example, `zuvloop` requires `python_version >= '3.14'`), record the missing wheel plainly in the results table instead of falling back silently.
- Start a managed local loopback HTTP echo server (such as a lightweight async or thread responder on `127.0.0.1:8199` passed via `VTB_BENCH_UPSTREAM_URL`) so `/httpx-get` (`httpx2`) never connects to an absent port.
- Split invocations by `VTB_BENCH_DB_BACKEND` and truncate `-o` JSONL before every run (`rm -f ...`):
  - Sqlite run: `VTB_BENCH_DB_BACKEND=sqlite` with `-s db`.
  - Postgres + Redis + third-party run: `VTB_BENCH_DB_BACKEND=postgres VTB_BENCH_DB_DSN="$PG_DSN" VTB_BENCH_CACHE_BACKEND=redis VTB_BENCH_CACHE_DSN="$REDIS_URL" VTB_BENCH_UPSTREAM_URL="http://127.0.0.1:8199/ok"` with `-s async_db,redis_get,httpx_get,asyncpg_get`.
- Run >= 5 repeats per cell; compare medians and record spread. Spread > 3% is inconclusive (not a pass).
- **Early-exit check**: combine `native-completion-bridge:ch01:t03` (`bridge_stage_costs`) with these baseline numbers. If total loop-scheduling CPU under the best of `uvloop` and `zuvloop` is under 15% of per-request CPU on sqlite, Redis, and Postgres (and `CompletionRingCapsule` plus evolved `TaskAwaitable` have not shipped), skip `t02` and `t04`. Advance directly to `t03` and record the "no custom loop" ADR.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Route registration & loop assertion | `native_data_app` | Exposes `/httpx-get` (`httpx2`), `/asyncpg-get` (`asyncpg`), and reports actual loop class |
| Backend comparison | `VERTEBRA_LOOP=asyncio\|uvloop\|rloop\|zuvloop` on 3.12 and 3.15t (plus 3.14t if installed) | Truncated per-backend medians and spread across >=5 runs, or unavailable wheels recorded plainly |

## Verification
- `uv run --no-sync pytest src/py/tests/unit/test_perf_baseline_artifacts.py -q --tb=short`
- Python 3.12 (`asyncio`, `uvloop`, `rloop`; record `zuvloop` unavailable because `python_version >= '3.14'`): for `run` in `1 2 3 4 5`, truncate `-o` and run sqlite (`-t vtb-data-embedded-native-1w -s db -c 64`) and Postgres/Redis/clients (`-t vtb-data-embedded-native-1w -s async_db,redis_get,httpx_get,asyncpg_get -c 64`).
- Python 3.15t (`asyncio`, `uvloop`, `rloop`, and `zuvloop`; also capture 3.14t if needed for R3): same two backend invocations with `FT_PYTHON=3.15t` and `-t vtb-ft-data-native-1t` (`VERTEBRA_LOOP_SHARDS=1` ensured by Spec 1 `t04`), recording any unavailable wheel plainly.

## Acceptance Criteria
- [ ] Cross-spec prerequisites (`free-threaded-worker-loops` and `native-completion-bridge` `ch01-runtime-footprint`) are completed and `runtime-perf-di-and-litestar3:ch01` hot-path fixes have landed before running.
- [ ] Actual active loop class is logged and verified (zero silent `asyncio` fallback); medians and spread (>=5 runs/cell) for `asyncio`, `uvloop`, `rloop`, and `zuvloop` (or unavailable wheel notes) are saved in `.agents/bundles/research/custom_event_loop_20261223.md`.
- [ ] Explicit early-exit decision (< 15% loop-scheduling share) is recorded before starting `t02`.
