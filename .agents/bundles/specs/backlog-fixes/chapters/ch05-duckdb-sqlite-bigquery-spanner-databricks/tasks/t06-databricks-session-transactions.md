---
type: Task
id: "ch05:t06"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Add Databricks session transaction lifecycle and clear mode errors (#467)"
description: "Implement begin, commit, rollback, and clear NotSupportedError mode checks on SyncDatabricksDriver and AsyncDatabricksDriver and update DatabricksConfig."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/databricks/config.py:25-45"
  - "src/py/vertebra/db/adapters/databricks/config.py:78-88"
  - "src/py/vertebra/db/adapters/databricks/driver.py:298-350"
  - "src/py/vertebra/db/adapters/databricks/driver.py:710-780"
files:
  - src/py/vertebra/db/adapters/databricks/config.py
  - src/py/vertebra/db/adapters/databricks/driver.py
tests:
  - src/py/tests/unit/db/adapters/databricks/test_config.py
  - src/py/tests/unit/db/adapters/databricks/test_driver.py
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: dbx-config
    resource: repo:src/py/vertebra/db/adapters/databricks/config.py::DatabricksConfig
    title: "Databricks configuration and protocol/autocommit flags"
  - id: dbx-driver
    resource: repo:src/py/vertebra/db/adapters/databricks/driver.py::SyncDatabricksDriver
    title: "Databricks sync/async Python driver methods"
tags:
  - databricks
  - transactions
  - dbapi
completed_at: 2026-12-16T01:48:35Z
blocked_reason: null
---

# Task ch05:t06 — Add Databricks session transaction lifecycle and clear mode errors (#467)

## Objective & Scope Boundary

Implement explicit transaction/session lifecycle methods (`begin()`, `commit()`, `rollback()`, `in_transaction`) on `SyncDatabricksDriver` and `AsyncDatabricksDriver` (`databricks/driver.py`)[^dbx-driver] and update `DatabricksConfig.requires_statement_autocommit` (`databricks/config.py`)[^dbx-config] with clear errors when an engine mode does not support transactions. Covers the Databricks part of GitHub issue `#467` (shared DB-API wiring is `ch05:t07`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/databricks/config.py:25-45` (`DatabricksConfig` class vars) and `78-88` (`protocol`, `disposition`)
- `src/py/vertebra/db/adapters/databricks/driver.py:298-350` (`SyncDatabricksDriver.__init__`, `close`, `cursor`)
- `src/py/vertebra/db/adapters/databricks/driver.py:710-780` (`AsyncDatabricksDriver` lifecycle and `cursor`)

## Contracts & Edge Cases

- Set `DatabricksConfig.requires_statement_autocommit = False` so DB-API allows `autocommit=False` when targeting session-capable Databricks modes (updating `test_config.py` accordingly).
- Track `_in_transaction: bool` on `SyncDatabricksDriver` and `AsyncDatabricksDriver` (exposed via `@property def in_transaction(self) -> bool`), implementing `begin()`, `commit()`, and `rollback()` (sync and async) using Databricks SQL session transaction statements (`BEGIN TRANSACTION` / `COMMIT` / `ROLLBACK` or session pin on Thrift, and raising a clear `NotSupportedError` when `protocol == "rest"` stateless mode cannot support multi-statement transactions/rollbacks).
- Ensure `close()` rolls back any active transaction cleanly before closing the native client.

## Test Matrix

- Update `src/py/tests/unit/db/adapters/databricks/test_config.py` for `requires_statement_autocommit` and protocol validation.
- Extend `src/py/tests/unit/db/adapters/databricks/test_driver.py` with `@pytest.mark.parametrize("mode", ["sync", "async"])` tests verifying `begin()`, `commit()`, `rollback()`, `in_transaction` transitions on Thrift/session doubles, and clear `NotSupportedError` in unsupported stateless REST mode.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/databricks/ src/py/tests/unit/db/adapters/databricks/ && uv run --no-sync mypy src/py/vertebra/db/adapters/databricks/ src/py/tests/unit/db/adapters/databricks/ && uv run --no-sync pytest src/py/tests/unit/db/adapters/databricks/test_config.py src/py/tests/unit/db/adapters/databricks/test_driver.py -q --tb=short
```

## Acceptance Criteria

- `SyncDatabricksDriver` and `AsyncDatabricksDriver` expose `begin()`, `commit()`, `rollback()`, and `in_transaction` with clear `NotSupportedError` when the active mode does not support transactions.
- `ruff`, `mypy`, and Databricks config/driver unit tests pass cleanly.
