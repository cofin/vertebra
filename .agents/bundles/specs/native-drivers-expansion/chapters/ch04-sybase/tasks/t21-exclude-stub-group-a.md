---
type: Task
id: "ch04-sybase:t21"
chapter_id: ch04-sybase
title: "Exclude _sybase.pyi from bigquery, bundler, and duckdb manifests"
description: "Add **/py/vertebra/_sybase.pyi to the maturin exclude list of vertebra-bigquery, vertebra-bundler, and vertebra-duckdb."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch04-sybase:t16"
read_set:
  - "src/rs/vertebra-bigquery/pyproject.toml:35-65"
  - "src/rs/vertebra-bundler/pyproject.toml:35-65"
  - "src/rs/vertebra-duckdb/pyproject.toml:35-65"
files:
  - src/rs/vertebra-bigquery/pyproject.toml
  - src/rs/vertebra-bundler/pyproject.toml
  - src/rs/vertebra-duckdb/pyproject.toml
tests: []
estimated_loc: 3
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: optional-wheels-test
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Sibling wheel manifest stub exclusion assertion"
tags:
  - sybase
  - packaging
  - maturin
---

# Exclude `_sybase.pyi` from `bigquery`, `bundler`, and `duckdb` manifests

## Objective & Scope Boundary

Add `"**/py/vertebra/_sybase.pyi"` in alphabetical order to `[tool.maturin].exclude` in `vertebra-bigquery`, `vertebra-bundler`, and `vertebra-duckdb` so sibling wheels never leak `_sybase.pyi`.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/pyproject.toml:35-65`
- `src/rs/vertebra-bundler/pyproject.toml:35-65`
- `src/rs/vertebra-duckdb/pyproject.toml:35-65`

## Contracts & Edge Cases

- Insert `"**/py/vertebra/_sybase.pyi",` in sorted order between `_storage.pyi` and `_valkey.pyi` inside `[tool.maturin].exclude` in each manifest.
- Do not modify any version pin, include rule, or other exclude entry.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Exclusion present | All 3 `pyproject.toml` files | `"**/py/vertebra/_sybase.pyi"` in `[tool.maturin].exclude` |
| Valid TOML | `tomllib.loads` on each file | Parses cleanly with no duplicate entries |

## Verification

Verify all three TOML manifests parse cleanly and include the new exclusion.

```bash
uv run --no-sync python -c "import pathlib, tomllib; [assert_ok := ('**/py/vertebra/_sybase.pyi' in tomllib.loads(pathlib.Path(f'src/rs/vertebra-{n}/pyproject.toml').read_text())['tool']['maturin']['exclude']) or (_ for _ in ()).throw(AssertionError(n)) for n in ('bigquery','bundler','duckdb')]"
```

## Acceptance Criteria

- [ ] All three manifests exclude `"**/py/vertebra/_sybase.pyi"` in sorted order.
- [ ] No other fields or version pins change.
