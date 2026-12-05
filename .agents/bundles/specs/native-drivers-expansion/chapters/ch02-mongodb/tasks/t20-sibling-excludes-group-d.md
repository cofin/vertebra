---
type: Task
id: "ch02-mongodb:t20"
chapter_id: ch02-mongodb
title: "Exclude _mongodb.pyi from sqlite, storage, and valkey wheel manifests"
description: "Insert **/py/vertebra/_mongodb.pyi in alphabetical order inside [tool.maturin].exclude for sqlite, storage, and valkey pyproject.toml files."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t16"
read_set:
  - "src/rs/vertebra-sqlite/pyproject.toml:40-62"
  - "src/rs/vertebra-storage/pyproject.toml:40-62"
  - "src/rs/vertebra-valkey/pyproject.toml:40-62"
files:
  - src/rs/vertebra-sqlite/pyproject.toml
  - src/rs/vertebra-storage/pyproject.toml
  - src/rs/vertebra-valkey/pyproject.toml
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

# t20 — Exclude `_mongodb.pyi` from `sqlite`, `storage`, and `valkey` wheel manifests

## Objective & Scope Boundary

Add `"**/py/vertebra/_mongodb.pyi"` in alphabetical order inside `[tool.maturin].exclude` for `vertebra-sqlite`, `vertebra-storage`, and `vertebra-valkey` [^packaging-tests]. Runs in parallel with `t17`, `t18`, and `t19`.

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/pyproject.toml:40-62` — `[tool.maturin].exclude` list.
- `src/rs/vertebra-storage/pyproject.toml:40-62` — `[tool.maturin].exclude` list.
- `src/rs/vertebra-valkey/pyproject.toml:40-62` — `[tool.maturin].exclude` list.

## Contracts & Edge Cases

- Insert `"**/py/vertebra/_mongodb.pyi",` between `"**/py/vertebra/_duckdb.pyi",` and `"**/py/vertebra/_mssql.pyi",` in each manifest.
- Leave all other keys untouched.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Valid TOML & ordering | Parse all 3 manifests via `tomllib` | Each includes `**/py/vertebra/_mongodb.pyi` in sorted stub suffix |

## Verification

```bash
# Confirm TOML validity and sorted stub exclusions across group D
uv run --no-sync python -c 'import tomllib; checks = [(ex := tomllib.load(open(f"src/rs/vertebra-{n}/pyproject.toml", "rb"))["tool"]["maturin"]["exclude"], "**/py/vertebra/_mongodb.pyi" in ex and ex[3:] == sorted(ex[3:])) for n in ("sqlite", "storage", "valkey")]; assert all(ok for _, ok in checks)'
```

## Acceptance Criteria

- [ ] All three manifests contain `"**/py/vertebra/_mongodb.pyi"` between `_duckdb.pyi` and `_mssql.pyi`.
- [ ] All three `[tool.maturin].exclude` stub tails remain sorted.

[^packaging-tests]: `src/py/tests/unit/build/test_packaging_and_pgo.py` — Exact alphabetical stub exclusion assertion.
