---
type: Task
id: "t05"
chapter_id: ch01-doc-sync
title: "Qualify DuckDB catalog reuse and transaction support"
description: "Qualify DuckDB catalog reuse and transaction support against the current implementation."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: documentation_validation
depends_on: []
read_set:
  - ".agents/bundles/knowledge/domains/data/database-driver-limitations.md:235-241"
  - ".agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md:94-99"
  - "src/py/vertebra/db/adapters/databricks/driver.py:87-107"
  - "src/rs/vertebra-duckdb/src/inner.rs:624-634"
  - "src/rs/vertebra-duckdb/src/inner.rs:676-695"
  - "src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner"
files:
  - ".agents/bundles/knowledge/domains/data/database-driver-limitations.md"
tests: []
estimated_loc: 16
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: driver-record
    resource: "repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner"
    title: "Qualify DuckDB catalog reuse and transaction support"
tags: [documentation, compatibility]
---
# Qualify DuckDB catalog reuse and transaction support

## Objective & Scope Boundary

Qualify DuckDB catalog reuse and transaction support. Edit only the listed documentation. Use existing suites without changing tests.

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/data/database-driver-limitations.md:235-241`
- `.agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md:94-99`
- `src/py/vertebra/db/adapters/databricks/driver.py:87-107`
- `src/rs/vertebra-duckdb/src/inner.rs:624-634`
- `src/rs/vertebra-duckdb/src/inner.rs:676-695`
- `src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner`

## Contracts & Edge Cases

Replace the named-memory guarantee. The native opener sends both plain and suffixed memory names to an anonymous in-memory connection. Clones in one pool do not establish sharing between independent opens. Retain native driver and transaction restrictions and separate vendor checks from offline tests. [^driver-record]

## Test Matrix

Compare independent opens with clone creation. Do not document cross-open reuse until the next chapter proves shared rows and no file. Check BigQuery session transactions, Spanner transactions, and Databricks REST rejection against the driver tests.

## Verification

Run the focused checks and compare the edited passages with the cases above.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/db/adapters/duckdb/test_driver.py src/py/tests/unit/db/adapters/bigquery/test_driver.py src/py/tests/unit/db/adapters/spanner/test_transactions.py src/py/tests/unit/db/adapters/databricks/test_driver.py
git diff --check -- .agents/bundles/knowledge/domains/data/database-driver-limitations.md
```

## Acceptance Criteria

- [ ] The text matches each case above. Each changed knowledge claim cites its implementation.
- [ ] The focused checks pass. Report skipped cases separately from verified behavior.
