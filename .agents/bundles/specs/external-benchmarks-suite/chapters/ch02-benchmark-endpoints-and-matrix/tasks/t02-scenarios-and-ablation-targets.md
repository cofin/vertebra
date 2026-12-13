---
type: Task
id: "ch02:t02"
chapter_id: ch02-benchmark-endpoints-and-matrix
title: "Add fortunes/async_db scenarios, 2D Postgres ablation targets, and CLI presets"
description: "Register fortunes and async_db scenarios, add PG_ABLATION_TARGETS on ports 8171-8178, and wire pg-ablation and scenario presets into cli.py."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - "tools/benchmarks/scenarios.py:1-175"
  - "tools/benchmarks/targets.py:990-1120"
  - "tools/benchmarks/cli.py:25-65"
  - "tools/benchmarks/cli.py:440-535"
files:
  - tools/benchmarks/scenarios.py
  - tools/benchmarks/targets.py
  - tools/benchmarks/cli.py
tests: []
estimated_loc: 150
plan_revision: 3
plan_commit: 78303f46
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
---

# `ch02:t02` — Add fortunes/async_db scenarios, 2D Postgres ablation targets, and CLI presets

## Objective & Scope Boundary

Add `fortunes` and `async_db` scenarios in `scenarios.py`, the 8 PostgreSQL ablation targets on ports `8171`–`8178` in `targets.py`[^targets], and matching CLI presets in `cli.py` per `ch02` spec[^ch02-spec].

## Bounded Read Manifest

- `tools/benchmarks/scenarios.py` — `SCENARIOS` and preset lists.
- `tools/benchmarks/targets.py` — `_vtb_data`, `ALL_TARGETS`, category lists.
- `tools/benchmarks/cli.py` — `_resolve_scenarios`, `_resolve_targets`, `run` help text.

## Contracts & Edge Cases

- `scenarios.py`: add `"fortunes"` and `"async_db"` to `SCENARIOS`, plus `FORTUNE_SCENARIOS`, `HTTP_ARENA_DB_SCENARIOS`, and `TFB_FULL_SCENARIOS` matching `ch02` spec[^ch02-spec].
- `targets.py`: add the 8 `PG_ABLATION_TARGETS` on ports `8171`–`8178` with exact `_DATA_*` apps and `extra_env` (`VTB_BENCH_DB_ADAPTER` + `VTB_BENCH_DB_ADAPTER_FLAVOR`) mappings from `ch02` spec[^ch02-spec].
- `cli.py`: map `"pg-ablation"` -> `PG_ABLATION_TARGETS` and `"fortunes"`, `"async_db"`, `"http_arena_db"`, `"tfb_full"` in `_resolve_scenarios`.
- Preserve all existing target names and ports `8000`–`8170` unchanged.

## Test Matrix

Covered in `ch02:t03` (`test_matrix_targets_and_scenarios.py`).

## Verification

```bash
uv run --no-sync ruff check tools/benchmarks/scenarios.py tools/benchmarks/targets.py tools/benchmarks/cli.py && uv run --no-sync mypy tools/benchmarks/scenarios.py tools/benchmarks/targets.py tools/benchmarks/cli.py
```

## Acceptance Criteria

- Every target port in `ALL_TARGETS` is unique (`8171`–`8178` added cleanly).
- `python -m tools.benchmarks list-targets` and `list-scenarios` display the new presets cleanly.

[^ch02-spec]: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch02-benchmark-endpoints-and-matrix/spec.md
[^targets]: repo:tools/benchmarks/targets.py::ALL_TARGETS
