---
type: Task
id: "ch02:t02"
chapter_id: ch02-benchmark-endpoints-and-matrix
title: "Add fortunes/async_db scenarios, 5 SHM Postgres ablation targets, and CLI presets"
description: "Register fortunes and async_db scenarios, add 5 Topology.SHM PostgreSQL ablation targets on ports 8171-8175 (including SQLSpec ProxyAsyncConfig SHM targets) with PG_ABLATION_TARGETS, and wire pg-ablation and scenario presets into cli.py."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - "tools/benchmarks/scenarios.py:1-175"
  - "tools/benchmarks/targets.py:205-245"
  - "tools/benchmarks/targets.py:320-365"
  - "tools/benchmarks/targets.py:995-1120"
  - "tools/benchmarks/cli.py:25-65"
  - "tools/benchmarks/cli.py:342-368"
  - "tools/benchmarks/cli.py:490-535"
files:
  - tools/benchmarks/scenarios.py
  - tools/benchmarks/targets.py
  - tools/benchmarks/cli.py
tests: []
estimated_loc: 145
plan_revision: 4
plan_commit: 5a018240
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch02-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch02-benchmark-endpoints-and-matrix/spec.md"
    title: "Chapter 02 concrete contracts"
  - id: targets
    resource: "repo:tools/benchmarks/targets.py::ALL_TARGETS"
    title: "Benchmark target registry"
tags:
  - benchmarks
  - matrix
  - postgres
  - sqlspec
---

# `ch02:t02` — Add fortunes/async_db scenarios, 5 SHM Postgres ablation targets, and CLI presets

## Objective & Scope Boundary

Add `fortunes` and `async_db` scenarios in `scenarios.py`, the 5 four-worker `Topology.SHM` PostgreSQL ablation targets on ports `8171`–`8175` and `PG_ABLATION_TARGETS` in `targets.py`[^targets], and matching CLI presets in `cli.py` per `ch02` spec[^ch02-spec].

## Bounded Read Manifest

- `tools/benchmarks/scenarios.py` — `SCENARIOS` and preset lists.
- `tools/benchmarks/targets.py` — `_shm_broker_env`, `_vtb_data`, `ALL_TARGETS`, category lists.
- `tools/benchmarks/cli.py` — `_resolve_scenarios`, `_resolve_targets`, `run` help text.

## Contracts & Edge Cases

- `scenarios.py`: add `"fortunes"` (`/fortunes`) and `"async_db"` (`/async-db?min=10&max=50&limit=50`) to `SCENARIOS`, plus `FORTUNE_SCENARIOS`, `HTTP_ARENA_DB_SCENARIOS`, and `TFB_FULL_SCENARIOS`.
- `targets.py`:
  - Add `append_dsn_param: bool = True` to `_shm_broker_env` (forwarded from `_vtb_data`) so native `vertebra-postgres` broker targets keep `?shm_broker=true` while upstream SQLSpec `ProxyAsyncConfig` broker targets leave `VTB_BENCH_DB_DSN` clean for `asyncpg` and `psycopg`.
  - Add 5 new `Topology.SHM` 4-worker targets (`category="pg-ablation"`, ports `8171`–`8175`): `vtb-data-shm-asyncpg-4w`, `vtb-data-shm-psycopg-4w`, `vtb-data-sqlspec-asyncpg-4w`, `vtb-data-sqlspec-asyncpg-shm-broker-4w`, `vtb-data-sqlspec-psycopg-shm-broker-4w`.
  - Export `PG_ABLATION_TARGETS` combining the 5 new targets with existing `vtb-data-shm-native-4w`, `vtb-data-shm-native-4w-broker`, `vtb-data-sqlspec-native-4w`, `vtb-data-sqlspec-shm-4w-broker`, `vtb-data-aa-native-4w`, `vtb-data-aa-shm-4w-broker`, and `granian-asgi-data-{stdlib,sqlspec,aa}`.
- `cli.py`: map `"pg-ablation"` -> `PG_ABLATION_TARGETS` in `_resolve_targets` and `"fortunes"`, `"async_db"`, `"http_arena_db"`, `"tfb_full"` in `_resolve_scenarios`.
- Preserve all existing target names and ports `8000`–`8170` unchanged.

## Test Matrix

Covered in `ch02:t03` (`test_matrix_targets_and_scenarios.py` and `test_cli_matrix_filters.py`).

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/scenarios.py tools/benchmarks/targets.py tools/benchmarks/cli.py && uv run --no-sync mypy tools/benchmarks/scenarios.py tools/benchmarks/targets.py tools/benchmarks/cli.py
```

## Acceptance Criteria

- Every target port in `ALL_TARGETS` is unique (`8171`–`8175` added with zero collisions).
- `vtb-data-sqlspec-asyncpg-shm-broker-4w` and `vtb-data-sqlspec-psycopg-shm-broker-4w` have `broker_mode == "shm_broker"` and do not append `?shm_broker=true` to `VTB_BENCH_DB_DSN`.
- `python -m tools.benchmarks list-targets` and `list-scenarios` include the new presets.
