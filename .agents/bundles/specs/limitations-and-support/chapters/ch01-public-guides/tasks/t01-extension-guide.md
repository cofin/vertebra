---
type: Task
id: "t01"
chapter_id: ch01-public-guides
title: "Correct dialect, transaction, and Django guidance"
description: "Correct dialect, transaction, and Django guidance against the current implementation."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: documentation_validation
depends_on: []
read_set:
  - "docs/usage/extensions.md:206-244"
  - "docs/usage/extensions.md:352-359"
  - "pyproject.toml:44-91"
  - "src/py/vertebra/extensions/django/plugin.py:24-30"
  - "src/py/vertebra/extensions/django/plugin.py:291-306"
  - "src/py/vertebra/db/dbapi/_sync.py:299-316"
  - "src/py/vertebra/db/adapters/bigquery/config.py:29-40"
  - "src/py/vertebra/db/adapters/spanner/config.py:31-42"
  - "src/py/vertebra/db/adapters/databricks/driver.py:87-107"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/spanner/dialect.py::SpangresDialectMixin"
files:
  - "docs/usage/extensions.md"
tests: []
estimated_loc: 34
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 53b0e2f2
sources:
  - id: extension-guide
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/spanner/dialect.py::SpangresDialectMixin"
    title: "Correct dialect, transaction, and Django guidance"
tags: [documentation, compatibility]
---
# Correct dialect, transaction, and Django guidance

## Objective & Scope Boundary

Correct dialect, transaction, and Django guidance. Edit only the listed documentation. Use existing suites without changing tests.

## Bounded Read Manifest

- `docs/usage/extensions.md:206-244`
- `docs/usage/extensions.md:352-359`
- `pyproject.toml:44-91`
- `src/py/vertebra/extensions/django/plugin.py:24-30`
- `src/py/vertebra/extensions/django/plugin.py:291-306`
- `src/py/vertebra/db/dbapi/_sync.py:299-316`
- `src/py/vertebra/db/adapters/bigquery/config.py:29-40`
- `src/py/vertebra/db/adapters/spanner/config.py:31-42`
- `src/py/vertebra/db/adapters/databricks/driver.py:87-107`
- `src/py/vertebra/extensions/sqlalchemy/dialects/spanner/dialect.py::SpangresDialectMixin`

## Contracts & Edge Cases

Remove the upstream dialect install tabs. Require the corresponding native driver and framework dependencies. List all registered engines including Db2, Sybase, and Databricks. Show the `+vertebra` and `+vtb` URL suffixes and their `_async` forms. Describe BigQuery session transactions and Spanner and Spangres transactions with autocommit disabled. Spangres rejects two-phase operations with `NotSupportedError`. Databricks transactions require Thrift. Replace the Django exclusion with the self-contained `postgresql`, `mysql`, `sqlite3`, `oracle`, `duckdb`, `bigquery`, `spanner`, and `mssql` backends. Spangres uses `spanner`. [^extension-guide]

Also add Db2, Sybase, and Databricks to the Alembic implementation list at `docs/usage/extensions.md:242` matching `alembic/impl.py:16-24`.

## Test Matrix

Check registration against the entry points and Django settings against the plugin. Ordinary commit and rollback remain distinct from XA rejection. No third-party dialect or Django Spanner package appears as a prerequisite.

## Verification

Run the focused checks and compare the edited passages with the cases above.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py src/py/tests/unit/extensions/django/test_plugin.py src/py/tests/unit/extensions/django/test_duckdb_backend.py src/py/tests/unit/extensions/django/test_bigquery_backend.py src/py/tests/unit/extensions/django/test_mssql_backend.py src/py/tests/unit/extensions/django/test_spanner_backend.py
git diff --check -- docs/usage/extensions.md
```

## Acceptance Criteria

- [ ] The text matches each case above. Each changed knowledge claim cites its implementation.
- [ ] The focused checks pass. Report skipped cases separately from verified behavior.
