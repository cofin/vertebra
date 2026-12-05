---
type: Task
id: "ch03-db2:t26"
chapter_id: ch03-db2
title: "Exclude _db2.pyi from sibling wheels batch 4"
description: "Insert **/py/vertebra/_db2.pyi alphabetically into [tool.maturin].exclude for redis, spanner, and sqlite wheels."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch03-db2:t22"
read_set:
  - "src/rs/vertebra-redis/pyproject.toml:37-62"
  - "src/rs/vertebra-spanner/pyproject.toml:37-62"
  - "src/rs/vertebra-sqlite/pyproject.toml:37-62"
files:
  - src/rs/vertebra-redis/pyproject.toml
  - src/rs/vertebra-spanner/pyproject.toml
  - src/rs/vertebra-sqlite/pyproject.toml
tests: []
estimated_loc: 12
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
  - id: packaging-test
    resource: src/py/tests/unit/build/test_packaging_and_pgo.py
    title: "Exact alphabetical sibling stub exclusion assertion"
tags:
  - db2
  - packaging
  - wheels
---

# Exclude `_db2.pyi` from sibling wheels batch 4

## Objective & Scope Boundary

Add `"**/py/vertebra/_db2.pyi"` in alphabetical order to `[tool.maturin].exclude` inside `vertebra-redis`, `vertebra-spanner`, and `vertebra-sqlite` so `maturin build` never bundles `_db2.pyi` into those companion wheels [^packaging-test]. Do not alter any other table in these manifests.

## Bounded Read Manifest

- `src/rs/vertebra-redis/pyproject.toml:37-62`
- `src/rs/vertebra-spanner/pyproject.toml:37-62`
- `src/rs/vertebra-sqlite/pyproject.toml:37-62`

## Contracts & Edge Cases

- Place `"**/py/vertebra/_db2.pyi"` between `"**/py/vertebra/_databricks.pyi"` and `"**/py/vertebra/_duckdb.pyi"`.
- Preserve the three leading wildcard entries (`**/*.py`, `**/*.so`, `py.typed`) unchanged.
- Never insert duplicate entries or negation globs.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Exact sorted exclusion | Each of the 3 `pyproject.toml` files | Contains `"**/py/vertebra/_db2.pyi"` in exact alphabetical stub order. |

## Verification

Confirm valid TOML and alphabetical position across all three manifests:

```bash
uv run --no-sync python -c "import tomllib, pathlib; [ex.index('**/py/vertebra/_db2.pyi') for p in ('redis','spanner','sqlite') for ex in [tomllib.loads(pathlib.Path(f'src/rs/vertebra-{p}/pyproject.toml').read_text())['tool']['maturin']['exclude']]]"
```

## Acceptance Criteria

- All three sibling manifests exclude `"**/py/vertebra/_db2.pyi"` in alphabetical position.
- Zero unrelated lines change.

[^packaging-test]: `src/py/tests/unit/build/test_packaging_and_pgo.py` — Enforces strict sorted `[tool.maturin].exclude` lists.
