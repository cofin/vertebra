---
type: Task
id: "ch02:t03"
chapter_id: ch02-benchmark-endpoints-and-matrix
title: "Update native, gateway, and matrix unit tests for compliant endpoints and Postgres ablation"
description: "Extend test_data_apps_native.py, test_data_apps_gateways.py, and test_matrix_targets_and_scenarios.py to verify /json, /plaintext, /fortunes, /async-db, Server headers, and ports 8171-8178."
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
  - "src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py:1-160"
files: []
tests:
  - src/py/tests/unit/tools/test_data_apps_native.py
  - src/py/tests/unit/tools/test_data_apps_gateways.py
  - src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py
estimated_loc: 180
plan_revision: 3
plan_commit: 78303f46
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

# `ch02:t03` — Update native, gateway, and matrix unit tests for compliant endpoints and Postgres ablation

## Objective & Scope Boundary

Update existing offline benchmark unit tests (`test_data_apps_native.py`, `test_data_apps_gateways.py`, `test_matrix_targets_and_scenarios.py`[^matrix-tests]) to cover `ch02:t01` and `ch02:t02` additions[^ch02-spec].

## Bounded Read Manifest

- `src/py/tests/unit/tools/test_data_apps_native.py` — Native data app assertions.
- `src/py/tests/unit/tools/test_data_apps_gateways.py` — ASGI/RSGI/WSGI app assertions.
- `src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py` — Port uniqueness & preset assertions.

## Contracts & Edge Cases

- Assert `/plaintext`, `/fortunes` (HTML content-type + XSS escaping), `/async-db` (price filtering + limit clamping), and optional `server` response header across native, ASGI, RSGI, and WSGI apps.
- Assert `/json` returns `{"message": "Hello, World!"}` dynamically without relying on static byte identity.
- Assert `PG_ABLATION_TARGETS` (`8171`–`8178`) have unique ports, valid adapters (`asyncpg`, `psycopg`, `sqlspec-upstream`, `advanced_alchemy-vanilla`), and appear in `pg-ablation` CLI resolution.

## Test Matrix

- `test_native_plaintext_fortunes_async_db_and_server_header`
- `test_gateways_plaintext_fortunes_async_db_and_server_header`
- `test_pg_ablation_targets_ports_and_presets`

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/tools/test_data_apps_native.py src/py/tests/unit/tools/test_data_apps_gateways.py src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py src/py/tests/unit/tools/test_cli_matrix_filters.py -q --tb=short
```

## Acceptance Criteria

- All updated benchmark app and matrix tests pass offline without skipping.
- Zero port collisions or broken existing assertions across `ORIGINAL_TARGET_PORTS`.

[^ch02-spec]: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch02-benchmark-endpoints-and-matrix/spec.md
[^matrix-tests]: repo:src/py/tests/unit/tools/test_matrix_targets_and_scenarios.py
