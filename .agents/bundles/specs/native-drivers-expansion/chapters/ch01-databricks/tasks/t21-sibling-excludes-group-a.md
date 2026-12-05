---
type: Task
id: "ch01-databricks:t21"
chapter_id: ch01-databricks
title: "Exclude _databricks.pyi in sibling manifests (group A)"
description: "Add **/py/vertebra/_databricks.pyi to tool.maturin.exclude in vertebra-bigquery, vertebra-bundler, and vertebra-duckdb manifests."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch01-databricks:t12"
read_set:
  - "src/rs/vertebra-bigquery/pyproject.toml:44-60"
  - "src/rs/vertebra-bundler/pyproject.toml:44-60"
  - "src/rs/vertebra-duckdb/pyproject.toml:44-60"
files:
  - src/rs/vertebra-bigquery/pyproject.toml
  - src/rs/vertebra-bundler/pyproject.toml
  - src/rs/vertebra-duckdb/pyproject.toml
tests: []
estimated_loc: 10
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-pyproject
    resource: src/rs/vertebra-bigquery/pyproject.toml
    title: "Sibling wheel manifest exclude list"
tags:
  - databricks
  - packaging
---

# Exclude _databricks.pyi in sibling manifests (group A)

## Objective & Scope Boundary

Add `"**/py/vertebra/_databricks.pyi"` to `[tool.maturin].exclude` in `vertebra-bigquery`, `vertebra-bundler`, and `vertebra-duckdb` manifests so sibling wheels never leak the Databricks stub (`REQ-01`).

Leave all other manifest lines unchanged.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/pyproject.toml:44-60` — Existing alphabetical stub exclusions.
- `src/rs/vertebra-bundler/pyproject.toml:44-60` — Existing alphabetical stub exclusions.
- `src/rs/vertebra-duckdb/pyproject.toml:44-60` — Existing alphabetical stub exclusions.

## Contracts & Edge Cases

- Insert `"**/py/vertebra/_databricks.pyi",` in alphabetical order between `_bundler.pyi` and `_duckdb.pyi` (or before the next alphabetical stub in each file).
- Preserve trailing commas and TOML formatting.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `tomllib` parse across all 3 files | Valid TOML containing `"**/py/vertebra/_databricks.pyi"` in `exclude` |

## Verification

Parse all three manifests and confirm `_databricks.pyi` is excluded.

```bash
uv run --no-sync python -c "import tomllib, pathlib; [assert_ok for p in ('src/rs/vertebra-bigquery/pyproject.toml','src/rs/vertebra-bundler/pyproject.toml','src/rs/vertebra-duckdb/pyproject.toml') for assert_ok in [None] if '**/py/vertebra/_databricks.pyi' in tomllib.loads(pathlib.Path(p).read_text())['tool']['maturin']['exclude'] or (_ for _ in ()).throw(AssertionError(p))]"
```

## Acceptance Criteria

- All three sibling `pyproject.toml` files exclude `"**/py/vertebra/_databricks.pyi"`.
- TOML parsing succeeds with zero unrelated diff lines.

[^bigquery-pyproject]: `src/rs/vertebra-bigquery/pyproject.toml` — Sibling manifest exclusion list.
