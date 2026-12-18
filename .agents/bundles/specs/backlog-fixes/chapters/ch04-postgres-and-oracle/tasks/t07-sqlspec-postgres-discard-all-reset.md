---
type: Task
id: "ch04:t07"
chapter_id: ch04-postgres-and-oracle
title: "Add DISCARD ALL reset option for SQLSpec Postgres pools (#458)"
description: "Add configurable session reset strategy (RESET ALL, DISCARD ALL, or disabled) to PostgresDriverFeatures and PostgresSyncConnectionContext/PostgresAsyncConnectionContext while preserving RESET ALL as default."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py:100-171"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py:82-145"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:156-185"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py:110-165"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
estimated_loc: 90
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: sqlspec-pg-typing
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py::PostgresSyncConnectionContext
    title: "SQLSpec PostgreSQL sync/async connection reset contexts"
  - id: sqlspec-pg-config
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py::PostgresSyncConfig
    title: "SQLSpec PostgreSQL adapter configuration"
tags:
  - sqlspec
  - postgres
  - pool-reset
completed_at: 2026-12-16T01:09:10Z
blocked_reason: null
---

# Task ch04:t07 — Add DISCARD ALL reset option for SQLSpec Postgres pools (#458)

## Objective & Scope Boundary

Add a configurable PostgreSQL session reset option (`session_reset_statement`: `"RESET ALL"`, `"DISCARD ALL"`, or `None`) in `PostgresDriverFeatures` and `PostgresSyncConnectionContext` / `PostgresAsyncConnectionContext`[^sqlspec-pg-typing], wired through `PostgresSyncConfig` / `PostgresAsyncConfig`[^sqlspec-pg-config]. Covers GitHub issue `#458` only.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py:100-171` (`PostgresDriverFeatures`, `PostgresSyncConnectionContext`, `PostgresAsyncConnectionContext`)
- `src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py:82-145` (`_PostgresConfigMixin.__init__`, feature resolution)
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:156-185` (`_reset_conn` invocation)
- `src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py:110-165`

## Contracts & Edge Cases

- Add `session_reset_statement: NotRequired[Literal["RESET ALL", "DISCARD ALL"] | None]` (and validate `"RESET ALL"`, `"DISCARD ALL"`, or `None` case-insensitively, raising `ImproperConfigurationError` on invalid strings) in `PostgresDriverFeatures` and `config.py`.
- Default to `"RESET ALL"` when `reset_session_on_release=True` and `session_reset_statement` is omitted so existing behavior is preserved.
- In `PostgresSyncConnectionContext._reset_conn` and `PostgresAsyncConnectionContext._reset_conn`, read `session_reset_statement` from `self._config.driver_features`:
  - If `None`, skip emitting a reset statement (even if `reset_session_on_release=True`).
  - If `"DISCARD ALL"`, call `_reset_connection_sync(conn, "DISCARD ALL")` / `await _reset_connection_async(conn, "DISCARD ALL")`.
  - If `"RESET ALL"`, call `_reset_connection_sync(conn, "RESET ALL")` / `await _reset_connection_async(conn, "RESET ALL")`.
- Preserve `session_reset_statement` across `derive_direct_config()` and `derive_pool()`.

## Test Matrix

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py` with `@pytest.mark.parametrize` coverage over `(is_async, strategy)`:
  - Default `reset_session_on_release=True` emits `"RESET ALL"`.
  - `session_reset_statement="DISCARD ALL"` emits `"DISCARD ALL"` on both sync and async connection/session release.
  - `session_reset_statement=None` skips reset SQL while still rolling back open transactions, and invalid values raise `ImproperConfigurationError`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/postgres/_typing.py src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py -q --tb=short
```

## Acceptance Criteria

- Issue `#458` criteria pass: `DISCARD ALL` is emitted when configured, `RESET ALL` remains default, and sync/async unit tests pass.
- `ruff`, `mypy`, and `test_postgres.py` pass with zero errors.
