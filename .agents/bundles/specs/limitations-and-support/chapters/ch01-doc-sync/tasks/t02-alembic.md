---
type: Task
id: "t02"
chapter_id: ch01-doc-sync
title: "Describe direct BigQuery registration"
description: "Describe direct BigQuery registration against the current implementation."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/extensions/alchemy-limitations.md:85-104"
  - "src/py/vertebra/extensions/sqlalchemy/alembic/impl.py:1-45"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/duckdb/dialect.py:147-163"
  - "src/py/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl"
files:
  - ".agents/bundles/knowledge/domains/extensions/alchemy-limitations.md"
tests: []
estimated_loc: 7
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: alembic
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl"
    title: "Describe direct BigQuery registration"
tags: [documentation, compatibility]
---
# Describe direct BigQuery registration

## Objective & Scope Boundary

Describe direct BigQuery registration. Edit only the listed documentation. Use existing suites without changing tests.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/extensions/alchemy-limitations.md:85-104`
- `src/py/vertebra/extensions/sqlalchemy/alembic/impl.py:1-45`
- `src/py/vertebra/extensions/sqlalchemy/dialects/duckdb/dialect.py:147-163`
- `src/py/vertebra/extensions/sqlalchemy/alembic/impl.py::BigQueryAlembicImpl`

## Contracts & Edge Cases

Replace the import guard claim with direct `DefaultImpl` registration under `bigquery`. Cite the class in sources and in the truth block. Remove the unsupported import-order guarantee. Leave the DuckDB `PGDialect` and memory URL explanations intact. [^alembic]

## Test Matrix

Check module imports and Alembic lookup. The record contains no `sqlalchemy_bigquery.base` pre-import and still explains the encoded memory URL.

## Verification

Run the focused checks and compare the edited passages with the cases above.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/sqlalchemy/test_alembic.py src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
git diff --check -- .agents/bundles/knowledge/domains/extensions/alchemy-limitations.md
```

## Acceptance Criteria

- [ ] The text matches each case above. Each changed knowledge claim cites its implementation.
- [ ] The focused checks pass. Report skipped cases separately from verified behavior.
