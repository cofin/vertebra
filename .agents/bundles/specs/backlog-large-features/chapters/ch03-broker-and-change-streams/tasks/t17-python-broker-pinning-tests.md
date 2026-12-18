---
type: Task
id: "ch03:t17"
chapter_id: ch03-broker-and-change-streams
title: "Add Python multi-worker pool_size > 1 broker isolation and lease-expiry tests (#417)"
description: "Verify interleaved two-worker transactions, commit, rollback, and BrokerHost lease-expiry/SIGKILL rollback with pool_size > 1 across non-Postgres broker capsules in Python."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: integration_acceptance
depends_on:
  - "ch03:t10"
  - "ch03:t11"
  - "ch03:t12"
  - "ch03:t13"
  - "ch03:t14"
  - "ch03:t15"
  - "ch03:t16"
read_set:
  - "src/py/tests/unit/extensions/broker/test_shm_broker.py:475-545"
  - "src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py:350-480"
  - "src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py:565-681"
files: []
tests:
  - src/py/tests/unit/extensions/broker/test_shm_broker.py
  - src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py
estimated_loc: 150
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: broker-shm-tests
    resource: "repo:src/py/tests/unit/extensions/broker/test_shm_broker.py"
    title: "Unit tests for BrokerHost and BrokerEngineRegistry"
  - id: broker-mp-tests
    resource: "repo:src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py::test_multiprocess_duckdb_pool_sharing_sigkill_rollback_and_eviction"
    title: "Multiprocess worker pool sharing and SIGKILL rollback tests"
tags:
  - broker
  - python
  - integration
  - issue-417
completed_at: 2026-12-17T19:34:31Z
blocked_reason: null
---

# Task ch03:t17 — Add Python multi-worker pool_size > 1 broker isolation and lease-expiry tests (#417)

## Objective & Scope Boundary

Verify GitHub issue `#417` acceptance criteria from Python after rebuilding all 7 native capsules (`t10`–`t16`). Interleaved transactions from two workers on one pool with `pool_size > 1` must stay isolated per lease, and expired or SIGKILL-reclaimed leases must roll back pinned transactions [^broker-shm-tests] [^broker-mp-tests].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/broker/test_shm_broker.py:475-545` (`BrokerHost` recovery tests)
- `src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py:350-480` (`test_multiprocess_duckdb_pool_sharing_sigkill_rollback_and_eviction`)
- `src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py:565-681` (`test_docker_multiprocess_pool_sharing`)

## Contracts & Edge Cases

- **`src/py/tests/unit/extensions/broker/test_shm_broker.py`**:
  - Parametrize over embedded engines (`sqlite` file-backed WAL and `duckdb`) with `BrokerConfig(pool_size=2, max_overflow=0, lease_ttl_ms=...)`:
    - On `duckdb`, Worker A (`lease_1`) runs `DBRPCOp.BEGIN` + `INSERT` concurrently while Worker B (`lease_2`) runs `DBRPCOp.BEGIN` + `SELECT` and `INSERT` on the same `pool_id`; assert Worker B cannot observe Worker A's uncommitted row, Worker A's `ROLLBACK` leaves Worker B's `COMMIT` intact, and stale `lease_1.generation` frames fail after `reap_expired` / `BrokerHost.on_worker_exit`.
    - On `sqlite` file-backed WAL, while Worker A (`lease_1`) holds an uncommitted `DBRPCOp.BEGIN` (`DEFERRED`) + `INSERT`, constrain concurrent Worker B (`lease_2`) to `DBRPCOp.BEGIN` (`DEFERRED`) + `SELECT` and assert Worker B cannot observe Worker A's uncommitted row. After Worker A rolls back (or expires), verify Worker B's `INSERT` + `COMMIT` succeeds and stale `lease_1.generation` frames fail after `reap_expired` / `BrokerHost.on_worker_exit`.
- **`src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py`**:
  - Exercise `pool_size=2` (and `pool_size=4`) in multiprocess `BrokerHost` pool sharing for DuckDB and SQLite (and extend `test_docker_multiprocess_pool_sharing` for `mysql` with `pool_size=2` when `VERTEBRA_CONFORMANCE_DOCKER=1` / `VERTEBRA_CONFORMANCE_MYSQL_DSN` is opted in), verifying concurrent interleaved transactions and SIGKILL rollback with `pool_size > 1`.
- Follow project Python style: omit `from __future__ import annotations`, zero inline `#` comments, PEP 585/604 types.

## Test Matrix

- `src/py/tests/unit/extensions/broker/test_shm_broker.py`: Two-worker interleaved transaction isolation, commit/rollback, and lease-expiry rollback with `pool_size=2` across SQLite and DuckDB capsules.
- `src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py`: Multiprocess `pool_size=2` DuckDB/SQLite worker isolation + SIGKILL rollback, and env-gated live MySQL `pool_size=2` parity.

## Verification

```bash
make dev && uv run --no-sync ruff check src/py/tests/unit/extensions/broker/test_shm_broker.py src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py && uv run --no-sync mypy src/py/tests/unit/extensions/broker/test_shm_broker.py src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py && uv run --no-sync pytest src/py/tests/unit/extensions/broker/test_shm_broker.py src/py/tests/integration/extensions/test_multiprocess_pool_sharing.py -q --tb=short
```

## Acceptance Criteria

- Two workers interleaving `Begin`/`Execute`/`Commit`/`Rollback` on one pool with `pool_size > 1` stay isolated, and expired/killed leases roll back uncommitted work.
- `make dev`, Ruff, Mypy, `test_shm_broker.py`, and `test_multiprocess_pool_sharing.py` pass with zero errors.
