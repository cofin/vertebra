---
type: Task
id: "ch02-mongodb:t17"
chapter_id: ch02-mongodb
title: "Exclude _mongodb.pyi from bigquery, bundler, and duckdb wheel manifests"
description: "Insert **/py/vertebra/_mongodb.pyi in alphabetical order inside [tool.maturin].exclude for bigquery, bundler, and duckdb pyproject.toml files."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t16"
read_set:
  - "src/rs/vertebra-bigquery/pyproject.toml:40-62"
  - "src/rs/vertebra-bundler/pyproject.toml:40-62"
  - "src/rs/vertebra-duckdb/pyproject.toml:40-62"
files:
  - src/rs/vertebra-bigquery/pyproject.toml
  - src/rs/vertebra-bundler/pyproject.toml
  - src/rs/vertebra-duckdb/pyproject.toml
tests: []
estimated_loc: 6
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: packaging-tests
    resource: src/py/tests/unit/build/test_packaging_and_pgo.py
    title: "Exact alphabetical stub exclude list check"
tags:
  - packaging
  - maturin
  - mongodb
---

# t17 — Exclude `_mongodb.pyi` from `bigquery`, `bundler`, and `duckdb` wheel manifests

## Objective & Scope Boundary

Add `"**/py/vertebra/_mongodb.pyi"` in alphabetical order inside `[tool.maturin].exclude` for `vertebra-bigquery`, `vertebra-bundler`, and `vertebra-duckdb` so sibling wheels never ship `_mongodb.pyi` [^packaging-tests]. Runs in parallel with `t18`, `t19`, and `t20`.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/pyproject.toml:40-62` — `[tool.maturin].exclude` list.
- `src/rs/vertebra-bundler/pyproject.toml:40-62` — `[tool.maturin].exclude` list.
- `src/rs/vertebra-duckdb/pyproject.toml:40-62` — `[tool.maturin].exclude` list.

## Contracts & Edge Cases

- Insert `"**/py/vertebra/_mongodb.pyi",` immediately before `"**/py/vertebra/_mssql.pyi",` (preserving alphabetical order required by `test_optional_extension_pyproject_isolation_and_bundler_extra`).
- In `vertebra-duckdb`, `_duckdb.pyi` is absent from its own exclude list, so `_mongodb.pyi` sits between `_databricks.pyi` and `_mssql.pyi`.
- Leave all other keys and comments untouched.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Valid TOML & ordering | Parse all 3 manifests via `tomllib` | Each includes `**/py/vertebra/_mongodb.pyi` in sorted stub suffix |

## Verification

```bash
# Confirm TOML validity and sorted stub exclusions across group A
uv run --no-sync python -c 'import tomllib; checks = [(ex := tomllib.load(open(f"src/rs/vertebra-{n}/pyproject.toml", "rb"))["tool"]["maturin"]["exclude"], "**/py/vertebra/_mongodb.pyi" in ex and ex[3:] == sorted(ex[3:])) for n in ("bigquery", "bundler", "duckdb")]; assert all(ok for _, ok in checks)'
```

## Acceptance Criteria

- [ ] All three manifests contain `"**/py/vertebra/_mongodb.pyi"` before `"**/py/vertebra/_mssql.pyi"`.
- [ ] All three `[tool.maturin].exclude` stub tails remain strictly sorted.

[^packaging-tests]: `src/py/tests/unit/build/test_packaging_and_pgo.py` — Exact alphabetical stub exclusion assertion.
