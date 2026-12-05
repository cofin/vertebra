---
type: Task
id: "ch01-databricks:t23"
chapter_id: ch01-databricks
title: "Exclude _databricks.pyi in sibling manifests (group C)"
description: "Add **/py/vertebra/_databricks.pyi to tool.maturin.exclude in vertebra-postgres, vertebra-redis, and vertebra-spanner manifests."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch01-databricks:t12"
read_set:
  - "src/rs/vertebra-postgres/pyproject.toml:44-60"
  - "src/rs/vertebra-redis/pyproject.toml:44-60"
  - "src/rs/vertebra-spanner/pyproject.toml:44-60"
files:
  - src/rs/vertebra-postgres/pyproject.toml
  - src/rs/vertebra-redis/pyproject.toml
  - src/rs/vertebra-spanner/pyproject.toml
tests: []
estimated_loc: 10
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: postgres-pyproject
    resource: src/rs/vertebra-postgres/pyproject.toml
    title: "Sibling wheel manifest exclude list"
tags:
  - databricks
  - packaging
---

# Exclude _databricks.pyi in sibling manifests (group C)

## Objective & Scope Boundary

Add `"**/py/vertebra/_databricks.pyi"` to `[tool.maturin].exclude` in `vertebra-postgres`, `vertebra-redis`, and `vertebra-spanner` manifests so sibling wheels never leak the Databricks stub (`REQ-01`).

Leave all other manifest lines unchanged.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/pyproject.toml:44-60` — Existing alphabetical stub exclusions.
- `src/rs/vertebra-redis/pyproject.toml:44-60` — Existing alphabetical stub exclusions.
- `src/rs/vertebra-spanner/pyproject.toml:44-60` — Existing alphabetical stub exclusions.

## Contracts & Edge Cases

- Insert `"**/py/vertebra/_databricks.pyi",` in alphabetical order between `_bundler.pyi` and `_duckdb.pyi` in each manifest.
- Preserve trailing commas and TOML formatting.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `tomllib` parse across all 3 files | Valid TOML containing `"**/py/vertebra/_databricks.pyi"` in `exclude` |

## Verification

Parse all three manifests and confirm `_databricks.pyi` is excluded.

```bash
uv run --no-sync python -c "import tomllib, pathlib; [None if '**/py/vertebra/_databricks.pyi' in tomllib.loads(pathlib.Path(p).read_text())['tool']['maturin']['exclude'] else (_ for _ in ()).throw(AssertionError(p)) for p in ('src/rs/vertebra-postgres/pyproject.toml','src/rs/vertebra-redis/pyproject.toml','src/rs/vertebra-spanner/pyproject.toml')]"
```

## Acceptance Criteria

- All three sibling `pyproject.toml` files exclude `"**/py/vertebra/_databricks.pyi"`.
- TOML parsing succeeds with zero unrelated diff lines.

[^postgres-pyproject]: `src/rs/vertebra-postgres/pyproject.toml` — Sibling manifest exclusion list.
