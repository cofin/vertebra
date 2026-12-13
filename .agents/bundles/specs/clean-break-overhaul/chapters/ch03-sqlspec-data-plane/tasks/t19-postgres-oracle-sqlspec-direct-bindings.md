---
type: Task
id: "ch03:t19"
chapter_id: ch03-sqlspec-data-plane
title: "Bind direct execute_with_description and execute_dml cache-hit executors and execute @overloads on Oracle SQLSpec drivers"
description: "Wire OracleSyncDriver and OracleAsyncDriver _cache_hit_callables() directly to native execute_with_description and execute_dml when no OUT binds are present, mirror BaseSyncDriver/BaseAsyncDriver execute @overload signatures on Oracle drivers, and add a characterization assertion verifying PostgresSyncDriver and PostgresAsyncDriver inherit direct base bindings."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03:t15"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py:225-260"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py:385-425"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py:570-605"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py:735-765"
  - "src/py/vertebra/db/adapters/oracle/_sync.py:490-555"
  - "src/py/vertebra/db/adapters/oracle/_async.py:490-555"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py:1-140"
  - "src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py:1-140"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
estimated_loc: 110
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 45ba6b69
sources:
  - id: oracle-sqlspec-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py::OracleSyncDriver"
    title: "Oracle SQLSpec sync and async driver bindings"
  - id: pg-sqlspec-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py::PostgresSyncDriver"
    title: "PostgreSQL SQLSpec sync and async driver inheriting BaseSyncDriver direct bindings"
tags:
  - sqlspec
  - oracle
  - postgres
  - cached-executor
---

# Task ch03:t19: Bind direct `execute_with_description` and `execute_dml` cache-hit executors and `execute` `@overloads` on Oracle SQLSpec drivers

## Objective & Scope Boundary

Wire `OracleSyncDriver` and `OracleAsyncDriver` to bind directly to native Rust-backed `execute_with_description` and `execute_dml` single-call entry points during cached-statement execution, bypassing Python cursor checkout when no OUT binds are present[^oracle-sqlspec-driver]. Mirror `BaseSyncDriver.execute` and `BaseAsyncDriver.execute` `@overload` signatures on Oracle drivers so `return_format` forwards cleanly under `mypy --strict`. Keep a characterization test verifying `PostgresSyncDriver` and `PostgresAsyncDriver` inherit direct base bindings without redundant overrides[^pg-sqlspec-driver].

In scope:
- Updating `OracleSyncDriver._cache_hit_callables()` and `OracleAsyncDriver._cache_hit_callables()` in `src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py` to call `self.native_driver.execute_with_description` and `execute_dml` directly on standard cached queries. Fall back to `_cached_fetch_rows` / `_cached_run_dml` only when `params` contains Oracle `OutBind` descriptors or single-call bindings are absent.
- Adding `@overload` signatures on `OracleSyncDriver.execute` (lines 227–239) and `OracleAsyncDriver.execute` (lines 575–587) matching `ch03:t16` (`return_format: None = None -> SQLResult`, `return_format: Literal["json_bytes"] -> RawJsonResponse`, `return_format: Literal["msgpack_bytes"] -> RawMsgPackResponse`) and rejecting `suspend_on_success=True` combined with a non-`None` `return_format` with `ValueError`.
- Unit tests in `test_oracle.py` and a characterization test in `test_postgres.py` verifying inherited `BaseSyncDriver._cache_hit_callables` / `BaseAsyncDriver._cache_hit_callables` behavior without adding redundant overrides to `postgres/driver.py`.

Out of scope:
- Editing `src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py` (`PostgresSyncDriver` and `PostgresAsyncDriver` do not override `dispatch_execute` or `with_cursor` and already inherit `_single_call_pair(self.native_driver, "execute_with_description", "execute_dml")` from `BaseSyncDriver` / `BaseAsyncDriver`).
- Changing Postgres or Oracle `core.py` `StatementConfig` (owned by `ch03:t22`–`ch03:t23`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py:225-260`: `OracleSyncDriver.execute`.
- `src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py:385-425`: `OracleSyncDriver._cache_hit_callables`, `_cached_fetch_rows`, `_cached_run_dml`.
- `src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py:570-605`: `OracleAsyncDriver.execute`.
- `src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py:735-765`: `OracleAsyncDriver._cache_hit_callables`, `_cached_fetch_rows`, `_cached_run_dml`.
- `src/py/vertebra/db/adapters/oracle/_sync.py:490-555`: `SyncOracleDriver.execute_dml` and `execute_with_description`.
- `src/py/vertebra/db/adapters/oracle/_async.py:490-555`: `AsyncOracleDriver.execute_dml` and `execute_with_description`.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py:1-140`: Oracle SQLSpec adapter tests.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py:1-140`: Postgres SQLSpec adapter tests.

## Contracts & Edge Cases

1. **Oracle (`OracleSyncDriver` & `OracleAsyncDriver`) direct bindings**:
   - Inspect `BaseSyncDriver._single_call_pair(self.native_driver, "execute_with_description", "execute_dml")`.
   - When available, bind lightweight wrappers that check `_has_out_binds(params)` (fast `isinstance` scan when `params` is non-empty):
     - If no OUT binds are present, invoke `native_fetch(sql, params)` / `native_dml(sql, params)` directly (zero `checkout_cursor()` wrapper allocation) and clear `self._last_out_binds = {}`.
     - If OUT binds are present, delegate to `self._cached_fetch_rows` / `self._cached_run_dml` so `_record_out_binds(cursor)` continues populating OUT bind values.
   - Normalize `rowcount` and `lastrowid` identically to `BaseSyncDriver._normalize_rowcount` and `_normalize_last_inserted_id`.
2. **Oracle `execute` `@overload` parity with `ch03:t16`**:
   - Mirror the three `@overload` signatures from `BaseSyncDriver.execute` / `BaseAsyncDriver.execute` (`return_format: None = None -> SQLResult` omitting `response_status` so `:status` named SQL bind kwargs are never shadowed, `return_format: Literal["json_bytes"], ..., response_status: int = 200 -> RawJsonResponse`, and `return_format: Literal["msgpack_bytes"], ..., response_status: int = 200 -> RawMsgPackResponse`) alongside `suspend_on_success: bool = False`.
   - When `not suspend_on_success`, forward `return_format`, `json_decode_mode` and the original `**kwargs` to `super().execute(...)`. Preserve `response_status` as a bind for ordinary SQL and use it as a status only in response mode.
   - When `suspend_on_success=True` and `return_format is not None`: raise `ValueError("return_format cannot be combined with suspend_on_success=True")`.
3. **Postgres characterization**:
   - Do not add redundant `_cache_hit_owner` / `_cache_hit_callables` overrides on `PostgresSyncDriver` / `PostgresAsyncDriver`; assert via `test_postgres.py` that inherited `BaseSyncDriver._cache_hit_callables` / `BaseAsyncDriver._cache_hit_callables` already bind `execute_with_description` and `execute_dml`.

## Test Matrix

- `src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py`:
  - Verify `OracleSyncDriver` and `OracleAsyncDriver` invoke native `execute_with_description` and `execute_dml` directly on standard cached queries without calling `checkout_cursor()`.
  - Verify queries containing Oracle `OutBind` parameters fall back to cursor execution and still record OUT bind values.
  - Verify `OracleSyncDriver.execute(..., return_format="json_bytes")` and async counterpart forward through `super().execute(...)` cleanly and reject `suspend_on_success=True` combined with `return_format`.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py`:
  - Characterization assertion confirming `PostgresSyncDriver` and `PostgresAsyncDriver` inherit direct `execute_with_description` and `execute_dml` cached-statement bindings without invoking `cursor()`.

Implement against the shared t16 configuration and projection classes. Run combined acceptance before chapter completion.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/oracle/driver.py src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py -q --tb=short
```

## Acceptance Criteria

- [ ] `OracleSyncDriver` and `OracleAsyncDriver` invoke native `execute_with_description` and `execute_dml` directly when no OUT binds are present while preserving OUT-bind capture when present.
- [ ] `OracleSyncDriver.execute` and `OracleAsyncDriver.execute` declare `@overload` signatures matching `BaseSyncDriver.execute` / `BaseAsyncDriver.execute` and pass `mypy`.
- [ ] `PostgresSyncDriver` and `PostgresAsyncDriver` retain zero redundant overrides and pass characterization assertions for inherited direct bindings.
- [ ] `ruff check`, `mypy`, `test_oracle.py`, and `test_postgres.py` pass.
