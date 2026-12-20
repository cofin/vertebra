---
type: Task
id: "ch01:t09"
chapter_id: ch01-fixtures-and-test-doubles
title: "Migrate SQLSpec core suites and collapse inline SQLSpec core fakes"
description: "Migrate all 9 SQLSpec core unit test modules onto tests._support.{sql,broker} and replace repeated inline session, config, driver, rollback, and broker fake classes without weakening assertions."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch01:t02"
  - "ch01:t07"
read_set:
  - src/py/tests/_support/sql.py
  - src/py/tests/_support/broker.py
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
  - src/py/tests/unit/extensions/sqlspec/test_provider.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
  - src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
files:
  - src/py/tests/unit/extensions/sqlspec/test_arrow.py
  - src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_events.py
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
  - src/py/tests/unit/extensions/sqlspec/test_provider.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
  - src/py/tests/unit/extensions/sqlspec/test_reconcile.py
  - src/py/tests/unit/extensions/sqlspec/test_stacks.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_arrow.py
  - src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_events.py
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
  - src/py/tests/unit/extensions/sqlspec/test_provider.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
  - src/py/tests/unit/extensions/sqlspec/test_reconcile.py
  - src/py/tests/unit/extensions/sqlspec/test_stacks.py
estimated_loc: 900
plan_revision: 3
plan_commit: f9db7db3
commit: 6435f98d
last_verified_at: "2026-12-20T00:48:30Z"
last_verified_commit: 6435f98d
verification_evidence: "ruff check, pytest 1040 passed across 9 SQLSpec core suites (-584 net LOC)"
claimed_by: null
claimed_at: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: sqlspec-driver-test
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_driver.py
    title: "SQLSpec core driver unit suite with 15+ inline connection/pool/tx fakes"
  - id: sqlspec-plugin-test
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
    title: "Native SQLSpec plugin suite with 14+ inline config/session/lifecycle fakes"
  - id: sqlspec-provider-test
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_provider.py
    title: "SQLSpec provider suite with inline broker and rollback fakes"
  - id: sqlspec-proxy-test
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_proxy.py
    title: "SQLSpec proxy suite with inline broker, lease, and session fakes"
  - id: sqlspec-cache-test
    resource: repo:src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
    title: "SQLSpec cache-hit suite with 8 inline spy driver/cursor fakes"
tags:
  - testing
  - sqlspec
  - test-doubles
  - refactoring
---

# ch01:t09 — Migrate SQLSpec core suites and collapse inline SQLSpec core fakes

## Objective & Scope Boundary

Migrate all 9 SQLSpec core unit test files away from `tests.unit.extensions.sqlspec._doubles` and `tests.unit.db._doubles` onto `tests._support`, `tests._support.sql`, and `tests._support.broker`. Collapse repeated inline fake classes across `test_driver.py`[^sqlspec-driver-test], `test_native_sqlspec_plugin.py`[^sqlspec-plugin-test], `test_provider.py`[^sqlspec-provider-test], `test_proxy.py`[^sqlspec-proxy-test], `test_cache_hit.py`[^sqlspec-cache-test], `test_reconcile.py`, `test_events.py`, and `test_stacks.py` onto the shared protocol-verified bases in `tests._support.sql` and `tests._support.broker`.

Do not alter `unit/extensions/sqlspec/adapters/*` (`ch01:t10`), do not delete `unit/extensions/sqlspec/_doubles.py` (`ch01:t11`), and do not parametrize sync/async test twins yet (`ch04`).

## Bounded Read Manifest

- `src/py/tests/_support/sql.py` and `src/py/tests/_support/broker.py` (created by `ch01:t02` and `ch01:t07`)
- `src/py/tests/unit/extensions/sqlspec/test_driver.py`[^sqlspec-driver-test]
- `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py`[^sqlspec-plugin-test]
- `src/py/tests/unit/extensions/sqlspec/test_provider.py` and `test_proxy.py`[^sqlspec-provider-test][^sqlspec-proxy-test]
- `src/py/tests/unit/extensions/sqlspec/test_cache_hit.py`, `test_arrow.py`, `test_events.py`, `test_reconcile.py`, and `test_stacks.py`[^sqlspec-cache-test]

## Contracts & Edge Cases

- **Broker fake unification**: Replace inline `RecordingLease`, `SyncBrokerDouble`, `AsyncBrokerDouble`, `_NoQuarantineBroker`, `_CancelBrokerDouble`, `_EventLoopAsyncBroker`, `_ProtocolSyncBroker`, `_ProtocolAsyncBroker`, and `_BlockingSyncLeaseSource` in `test_provider.py`[^sqlspec-provider-test] and `test_proxy.py`[^sqlspec-proxy-test] with `tests._support.broker` classes.
- **Driver/config/session fake unification**: Replace inline `_TxRecording*Native`, `_Resettable*Native`, `_RollbackOnly*Conn`, `_ExecuteOnly*Conn`, `_SyncPoolDouble`/`_AsyncPoolDouble`, `_RecordingSession`, `_Recording*Config`, `_Failing*Session`, `_Failing*Config`, `_Lifecycle*PoolConfig`, and `_NoTransactionSyncConfig`/`_NoPoolAsyncTestConfig` across `test_driver.py`[^sqlspec-driver-test] and `test_native_sqlspec_plugin.py`[^sqlspec-plugin-test] with shared classes from `tests._support.sql`.
- **Keep test-specific DTOs and negative edge stubs local**: Retain domain models (`_HydratedStruct`, `_HydratedPydanticModel`, `ItemRow`, `StrictPositiveRow`) and intentionally malformed negative stubs (`_WeakReferenceableConn`, `_SlottedConn`, `Unreadable`) inline where their class shape is the assertion subject.
- **Zero weakened assertions**: Total test count and every negative-path failure/cancellation/quarantine assertion across all 9 files must remain intact.

## Test Matrix

| Suite | Observable Assertion |
|---|---|
| `test_driver.py`, `test_stacks.py`, `test_arrow.py` | Transaction lifecycle, reset hooks, savepoints, native bind stacks, hydration, and Arrow streaming pass |
| `test_native_sqlspec_plugin.py`, `test_provider.py`, `test_proxy.py` | Plugin lifecycle, pool teardown, broker lease acquisition, quarantine, cancellation, and rollback failure handling pass |
| `test_cache_hit.py`, `test_events.py`, `test_reconcile.py` | Cache-hit metrics, event dispatch/fallback, and reconciliation tests pass |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/extensions/sqlspec/test_arrow.py src/py/tests/unit/extensions/sqlspec/test_cache_hit.py src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/sqlspec/test_events.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/extensions/sqlspec/test_provider.py src/py/tests/unit/extensions/sqlspec/test_proxy.py src/py/tests/unit/extensions/sqlspec/test_reconcile.py src/py/tests/unit/extensions/sqlspec/test_stacks.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_arrow.py src/py/tests/unit/extensions/sqlspec/test_cache_hit.py src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/sqlspec/test_events.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/extensions/sqlspec/test_provider.py src/py/tests/unit/extensions/sqlspec/test_proxy.py src/py/tests/unit/extensions/sqlspec/test_reconcile.py src/py/tests/unit/extensions/sqlspec/test_stacks.py -n auto -q --tb=short
```

## Acceptance Criteria

- [ ] Zero imports from `tests.unit.extensions.sqlspec._doubles` or `tests.unit.db._doubles` remain in the 9 SQLSpec core test files.
- [ ] Repeated inline broker, session, config, pool, and rollback fake classes are replaced with `tests._support.{sql,broker}` classes.
- [ ] All 9 SQLSpec core suites pass under `pytest -n auto` with identical or stronger assertions.

[^sqlspec-driver-test]: `src/py/tests/unit/extensions/sqlspec/test_driver.py`
[^sqlspec-plugin-test]: `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py`
[^sqlspec-provider-test]: `src/py/tests/unit/extensions/sqlspec/test_provider.py`
[^sqlspec-proxy-test]: `src/py/tests/unit/extensions/sqlspec/test_proxy.py`
[^sqlspec-cache-test]: `src/py/tests/unit/extensions/sqlspec/test_cache_hit.py`
