---
type: Task
id: "ch02-mongodb:t19"
chapter_id: ch02-mongodb
title: "Exclude _mongodb.pyi from postgres, redis, and spanner wheel manifests"
description: "Insert **/py/vertebra/_mongodb.pyi in alphabetical order inside [tool.maturin].exclude for postgres, redis, and spanner pyproject.toml files."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t16"
read_set:
  - "src/rs/vertebra-postgres/pyproject.toml:40-62"
  - "src/rs/vertebra-redis/pyproject.toml:44-60"
  - "src/rs/vertebra-spanner/pyproject.toml:40-62"
files:
  - src/rs/vertebra-postgres/pyproject.toml
  - src/rs/vertebra-redis/pyproject.toml
  - src/rs/vertebra-spanner/pyproject.toml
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

# t19 — Exclude `_mongodb.pyi` from `postgres`, `redis`, and `spanner` wheel manifests

## Objective & Scope Boundary

Add `"**/py/vertebra/_mongodb.pyi"` in alphabetical order inside `[tool.maturin].exclude` for `vertebra-postgres`, `vertebra-redis`, and `vertebra-spanner` [^packaging-tests]. Runs in parallel with `t17`, `t18`, and `t20`.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/pyproject.toml:40-62` — `[tool.maturin].exclude` list.
- `src/rs/vertebra-redis/pyproject.toml:44-60` — `[tool.maturin].exclude` list.
- `src/rs/vertebra-spanner/pyproject.toml:40-62` — `[tool.maturin].exclude` list.

## Contracts & Edge Cases

- Insert `"**/py/vertebra/_mongodb.pyi",` between `"**/py/vertebra/_duckdb.pyi",` and `"**/py/vertebra/_mssql.pyi",` in each manifest.
- Leave all other keys untouched.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Valid TOML & ordering | Parse all 3 manifests via `tomllib` | Each includes `**/py/vertebra/_mongodb.pyi` in sorted stub suffix |

## Verification

```bash
# Confirm TOML validity and sorted stub exclusions across group C
uv run --no-sync python -c 'import tomllib; checks = [(ex := tomllib.load(open(f"src/rs/vertebra-{n}/pyproject.toml", "rb"))["tool"]["maturin"]["exclude"], "**/py/vertebra/_mongodb.pyi" in ex and ex[3:] == sorted(ex[3:])) for n in ("postgres", "redis", "spanner")]; assert all(ok for _, ok in checks)'
```

## Acceptance Criteria

- [ ] All three manifests contain `"**/py/vertebra/_mongodb.pyi"` between `_duckdb.pyi` and `_mssql.pyi`.
- [ ] All three `[tool.maturin].exclude` stub tails remain strictly sorted.

[^packaging-tests]: `src/py/tests/unit/build/test_packaging_and_pgo.py` — Exact alphabetical stub exclusion assertion.
