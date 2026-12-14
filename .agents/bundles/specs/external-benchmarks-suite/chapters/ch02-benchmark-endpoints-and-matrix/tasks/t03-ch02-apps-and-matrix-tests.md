---
type: Task
id: "ch02:t03"
chapter_id: ch02-benchmark-endpoints-and-matrix
title: "Update native, gateway, matrix, and CLI unit tests for compliant endpoints and Postgres ablation"
description: "Extend test_data_apps_native.py, test_data_apps_gateways.py, test_matrix_targets_and_scenarios.py, and test_cli_matrix_filters.py to verify dynamic /json, /plaintext, /fortunes, /async-db ({items, count}), Server headers, and ports 8171-8175."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch02:t01"
  - "ch02:t02"
read_set:
  - "src/py/tests/unit/tools/test_data_apps_native.py:1-160"
  - "src/py/tests/unit/tools/test_data_apps_gateways.py:1-160"
  - "src/py/tests/unit/tools/test_data_apps_frameworks.py:1-160"
  - "src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py:1-160"
  - "src/py/tests/unit/tools/test_cli_matrix_filters.py:1-120"
files: []
tests:
  - src/py/tests/unit/tools/test_data_apps_native.py
  - src/py/tests/unit/tools/test_data_apps_gateways.py
  - src/py/tests/unit/tools/test_data_apps_frameworks.py
  - src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py
  - src/py/tests/unit/tools/test_cli_matrix_filters.py
estimated_loc: 190
plan_revision: 4
plan_commit: 5a018240
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch02-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch02-benchmark-endpoints-and-matrix/spec.md"
    title: "Chapter 02 concrete contracts"
  - id: matrix-tests
    resource: "repo:src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py"
    title: "Matrix target and scenario tests"
tags:
  - tests
  - benchmarks
  - matrix
---

# `ch02:t03` — Update native, gateway, matrix, and CLI unit tests for compliant endpoints and Postgres ablation

## Objective & Scope Boundary

Update offline benchmark unit tests (`test_data_apps_native.py`, `test_data_apps_gateways.py`, `test_matrix_targets_and_scenarios.py`[^matrix-tests], `test_cli_matrix_filters.py`) to verify `ch02:t01` and `ch02:t02` additions[^ch02-spec].

## Bounded Read Manifest

- `src/py/tests/unit/tools/test_data_apps_native.py` — Native data app assertions.
- `src/py/tests/unit/tools/test_data_apps_gateways.py` — ASGI/RSGI/WSGI app assertions.
- `src/py/tests/unit/tools/test_data_apps_frameworks.py` — Framework baseline `/json` dynamic serialization assertions (Litestar, FastAPI, BlackSheep, Flask, Django ASGI/WSGI).
- `src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py` — Port uniqueness and preset assertions.
- `src/py/tests/unit/tools/test_cli_matrix_filters.py` — CLI target/scenario preset resolution assertions.

## Contracts & Edge Cases

- Assert `/plaintext`, `/fortunes` (HTML content-type + XSS escaping), `/async-db?min=&max=&limit=` (`{"items": [...], "count": N}` with 9-column item shape, nested `rating`, `tags` list, and `[1, 50]` limit clamping), and optional `server` response header across native, ASGI, RSGI, and WSGI apps.
- Assert `/json` calls `encode_json_hello()` dynamically on native, gateway, and framework baseline apps.
- Assert the 5 new targets on ports `8171`–`8175` have unique ports, exact `broker_mode`, clean DSNs (no `?shm_broker=true`) on the two SQLSpec proxy SHM targets, and resolve via `pg-ablation` and new scenario presets in `cli.py`.

## Test Matrix

- `test_native_plaintext_fortunes_async_db_and_server_header`
- `test_gateways_plaintext_fortunes_async_db_and_server_header`
- `test_pg_ablation_targets_ports_dsn_and_presets`
- `test_cli_resolves_pg_ablation_and_external_scenarios`

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_data_apps_native.py src/py/tests/unit/tools/test_data_apps_gateways.py src/py/tests/unit/tools/test_data_apps_frameworks.py src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py src/py/tests/unit/tools/test_cli_matrix_filters.py -q --tb=short
```

## Acceptance Criteria

- All updated benchmark app, matrix, and CLI tests pass offline without skipping.
- Zero port collisions or broken existing assertions across `ORIGINAL_TARGET_PORTS` and `FRAMEWORK_TARGETS`.
