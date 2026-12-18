---
type: Task
id: "ch05:t10"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Wire create_session on BigQuery drivers and tenant settings in SQLSpec session mode (#468)"
description: "Expose create_session on Sync/AsyncBigQueryDriver.cursor(), preserve session_enabled in SQLSpec BigQuery configs, and apply session-scoped tenant settings when session mode is active."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t09"
read_set:
  - "src/py/vertebra/db/adapters/bigquery/driver.py:349-374"
  - "src/py/vertebra/db/adapters/bigquery/driver.py:1060-1087"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/_typing.py:107-128"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py:75-86"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py:113-191"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py:305-369"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:113-185"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:340-371"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:480-545"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:710-739"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:820-828"
files:
  - src/py/vertebra/db/adapters/bigquery/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
tests:
  - src/py/tests/unit/db/adapters/bigquery/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
estimated_loc: 185
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: bq-driver
    resource: repo:src/py/vertebra/db/adapters/bigquery/driver.py::SyncBigQueryDriver.cursor
    title: "BigQuery Python driver cursor factory"
  - id: sqlspec-bq-cfg
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py::BigQuerySyncConfig
    title: "SQLSpec BigQuery configuration and session_enabled flag"
  - id: sqlspec-bq
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py::BigQuerySyncDriver
    title: "SQLSpec BigQuery sync/async driver tenant checks"
tags:
  - bigquery
  - session
  - sqlspec
  - tenancy
completed_at: 2026-12-16T02:10:09Z
blocked_reason: null
---

# Task ch05:t10 — Wire create_session on BigQuery drivers and tenant settings in SQLSpec session mode (#468)

## Objective & Scope Boundary

Expose `create_session: bool = False` on `SyncBigQueryDriver.cursor()` and `AsyncBigQueryDriver.cursor()` (`bigquery/driver.py`)[^bq-driver], preserve `session_enabled` in `BigQuerySyncConfig` / `BigQueryAsyncConfig` (`sqlspec/adapters/bigquery/config.py`)[^sqlspec-bq-cfg], and propagate session-scoped tenant settings when BigQuery session mode is active (`sqlspec/adapters/bigquery/driver.py`)[^sqlspec-bq]. Completes GitHub issue `#468`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/bigquery/driver.py:349-374` (`SyncBigQueryDriver.cursor`) and `1060-1087` (`AsyncBigQueryDriver.cursor`)
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/_typing.py:107-128` (`BigQueryDriverFeatures`)
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py:75-86`, `113-191`, and `305-369` (`_BIGQUERY_FEATURE_KEYS`, `_BigQueryConfigMixin._prepare_setup`, `session_enabled`)
- `src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py:113-185`, `340-371`, `480-545`, `710-739`, `820-828` (`prepare_statement`, `with_cursor`, `dispatch_execute*`, `dry_run`, `execute_stack`, `_reject_tenant_id`)

## Contracts & Edge Cases

- Add `create_session: bool = False` to `SyncBigQueryDriver.cursor()` and `AsyncBigQueryDriver.cursor()` (and their `ClientProtocol` signatures), forwarding it only when truthy or when supported by the native client, and updating `self._session_id` if a cursor/session call establishes one.
- Add `session_enabled: NotRequired[bool]` and `tenant_session_key: NotRequired[str]` to `BigQueryDriverFeatures` (`src/py/vertebra/extensions/sqlspec/adapters/bigquery/_typing.py:107-128`) and `"session_enabled"` / `"tenant_session_key"` to `_BigQueryConfigMixin._BIGQUERY_FEATURE_KEYS` (`src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py:75-86`). In `_BigQueryConfigMixin._prepare_setup` (`src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py:305-369`), resolve `session_enabled` from the explicit keyword argument, `connection_config` / `config` mapping, or `driver_features`, and persist `features["session_enabled"]` (and `features["tenant_session_key"]` when provided) so `BigQuerySyncDriver` and `BigQueryAsyncDriver` receive them on every path (including DSN configs where `resolve_bigquery_config` builds only the immutable `BigQueryConfig`).
- Define the exact tenant session-context seam in `BigQuerySyncDriver` and `BigQueryAsyncDriver` (`sqlspec/adapters/bigquery/driver.py`):
  - Add `_session_mode_active(self) -> bool` returning `bool(self.driver_features.get("session_enabled")) or bool(getattr(self.connection, "session_id", None))`.
  - When `tenant_id is not None` and `not self._session_mode_active()`, keep raising `NotSupportedError` so stateless calls remain guarded.
  - In `prepare_statement`, when `tenant_id is not None` and `self._session_mode_active()` is `True`, consume `tenant_id` from `kwargs` and store it as pending tenant state for the upcoming cursor execution instead of calling `_reject_tenant_id`.
  - In `with_cursor` (and before dispatching statements in `dispatch_execute`, `dispatch_execute_many`, `dispatch_execute_script`, and `execute_stack`), when a pending `tenant_id` is present:
    - Open the cursor with `create_session=True` if `getattr(self.connection, "session_id", None)` is `None` so the first call establishes a BigQuery session and records `session_id` on `self.connection`.
    - Validate `key = str(self.driver_features.get("tenant_session_key") or "tenant_id")` against `^[A-Za-z_][A-Za-z0-9_]*$` (raising `ImproperConfigurationError` on invalid identifiers).
    - Track declared variable keys per `session_id` on the driver; emit `DECLARE <key> STRING DEFAULT @tenant_id` once per session and `SET <key> = @tenant_id` on subsequent tenant switches, passing `{"tenant_id": str(tenant_id)}`, then record cursor metadata and clear the pending tenant state.
  - In `dry_run(..., tenant_id=...)`, always reject non-`None` `tenant_id` with `NotSupportedError` explaining that BigQuery dry runs are metadata-only and cannot execute `DECLARE`/`SET` session statements.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/bigquery/test_driver.py` with sync/async tests for `driver.cursor(create_session=True)`.
- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py` verifying `session_enabled=True` preserves session mode and applies tenant settings in BigQuery session mode while `session_enabled=False` continues rejecting `tenant_id`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/bigquery/driver.py src/py/vertebra/extensions/sqlspec/adapters/bigquery/ src/py/tests/unit/db/adapters/bigquery/test_driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py && uv run --no-sync mypy src/py/vertebra/db/adapters/bigquery/driver.py src/py/vertebra/extensions/sqlspec/adapters/bigquery/ && uv run --no-sync pytest src/py/tests/unit/db/adapters/bigquery/test_driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py -q --tb=short
```

## Acceptance Criteria

- Issue `#468` criteria pass: `create_session` works on BigQuery cursors and drivers, and SQLSpec tenant settings propagate when BigQuery session mode is active.
- `ruff`, `mypy`, `test_driver.py`, and `test_bigquery.py` pass with zero errors.

## Notes & Discoveries

- `SyncBigQueryDriver.cursor()` and `AsyncBigQueryDriver.cursor()` must return the native `SyncBigQueryCursor` / `AsyncBigQueryCursor` directly (`test_bigquery_dbapi_cursor_is_native` asserts `isinstance(cursor, SyncBigQueryCursor)`), forwarding `create_session=True` only when truthy and supported by the client's `cursor` signature, and leaving `session_id=None` when `create_session=True` so the Rust client does not raise `InterfaceError` for combining both.
- `MockBigQueryRestServer` in `_doubles.py` does not inspect `configuration.query.createSession` on `/jobs` or carry `sessionInfo` on `GET /queries/{job_id}` (where Rust routes `DECLARE` statements), so `test_bigquery.py` uses an inline session-aware HTTP handler for end-to-end `DECLARE`/`SET` verification.
- Verification ran `ruff check`, `ruff format --check`, `mypy`, `pyright`, `test_driver.py`, `test_bigquery.py` (167 passed), and `test_cursor.py` (27 passed) against local HTTP test servers; live GCP BigQuery and the workspace-wide `make lint` / full chapter test suite were not run by this executor.
