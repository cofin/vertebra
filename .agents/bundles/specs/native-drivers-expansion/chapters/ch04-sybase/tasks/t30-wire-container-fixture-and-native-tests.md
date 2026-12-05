---
type: Task
id: "ch04-sybase:t30"
chapter_id: ch04-sybase
title: "Wire Sybase container fixture, ConformanceGate, and native tests"
description: "Register pytest_databases.docker.sybase in conftest.py, add vtb_sybase_config with 300s startup timeout, allow sybase in ConformanceGate, and create test_sybase_native.py."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t29"
read_set:
  - "src/py/tests/conftest.py:20-39"
  - "src/py/tests/integration/conftest.py:444-460"
  - "src/py/tests/integration/conformance_gate.py:22-35"
  - "src/py/tests/integration/db/test_mssql_native.py:1-65"
files:
  - src/py/tests/conftest.py
  - src/py/tests/integration/conftest.py
  - src/py/tests/integration/conformance_gate.py
tests:
  - src/py/tests/integration/db/test_sybase_native.py
  - src/py/tests/unit/db/test_conformance_gate.py
estimated_loc: 140
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: conftest
    resource: src/py/tests/conftest.py
    title: "Pytest database container fixture plugin list"
  - id: integration-conftest
    resource: src/py/tests/integration/conftest.py
    title: "Reference vtb_mssql_config container fixture"
  - id: conformance-gate
    resource: src/py/tests/integration/conformance_gate.py
    title: "ConformanceGate.SUPPORTED_ENGINES registry"
tags:
  - sybase
  - wiring
  - conformance
  - docker
---

# Wire Sybase container fixture, `ConformanceGate`, and native tests

## Objective & Scope Boundary

Register `pytest_databases.docker.sybase` (`datagrip/sybase:16.0`, `300` s default startup timeout) in `src/py/tests/conftest.py`, add `vtb_sybase_config` to `src/py/tests/integration/conftest.py`, add `"sybase"` to `ConformanceGate.SUPPORTED_ENGINES`, and write `src/py/tests/integration/db/test_sybase_native.py`.

## Bounded Read Manifest

- `src/py/tests/conftest.py:20-39`
- `src/py/tests/integration/conftest.py:444-460`
- `src/py/tests/integration/conformance_gate.py:22-35`
- `src/py/tests/integration/db/test_mssql_native.py:1-65`

## Contracts & Edge Cases

- `src/py/tests/conftest.py`: add `"pytest_databases.docker.sybase",` to `_CANDIDATE_DB_PLUGINS`.
- `src/py/tests/integration/conformance_gate.py`: add `"sybase"` to `ConformanceGate.SUPPORTED_ENGINES`.
- `src/py/tests/unit/db/test_conformance_gate.py`: update the exact `Allowed engines: ...` regex assertion to include `sybase` alphabetically between `sqlite` and `valkey`.
- `src/py/tests/integration/conftest.py`:
  - Add `@pytest.fixture def vtb_sybase_config(sybase_service: SybaseService) -> SybaseConfig` returning `SybaseConfig(host=sybase_service.host, port=sybase_service.port, user=sybase_service.user, password=sybase_service.password, database=sybase_service.database)`.
  - Ensure `sybase_startup_timeout` defaults to `300` seconds (honoring `SYBASE_STARTUP_TIMEOUT` already provided by `pytest_databases.docker.sybase` for `datagrip/sybase:16.0`).
- `src/py/tests/integration/db/test_sybase_native.py`:
  - Mark module with `pytestmark = [pytest.mark.driver_engine("sybase")]`.
  - Resolve `SybaseConfig` from `VERTEBRA_CONFORMANCE_SYBASE_DSN` or `vtb_sybase_config` when `VERTEBRA_CONFORMANCE_DOCKER == "1"` or `"sybase"` is in `VERTEBRA_CONFORMANCE_ENGINES`; otherwise skip with clear message.
  - Cover live SAP ASE behaviors:
    - Autocommit DDL execution without ASE Error `2762` (`CREATE TABLE` / `DROP TABLE` outside `BEGIN TRANSACTION`).
    - Explicit `transaction()` commit and rollback (both sync and async).
    - `TDS_DYNAMIC` parameterized query + cached reuse.
    - Exact `numeric`/`decimal`, `money`, `unichar`, `date`, `datetime`, `bigdatetime`, and `NULL` round-trip.
    - Zero-row `select_to_arrow` preserving Arrow schema fields.
    - `connect_database("master")` per-database connection helper.
    - `SyncSybaseCursor` / `AsyncSybaseCursor` PEP 249 `description`, `fetchone`, `fetchmany`, `fetchall`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Plugin registered | `pytest_plugins` when `pytest_databases` installed | Contains `"pytest_databases.docker.sybase"` |
| Engine selector accepts sybase | `ConformanceGate.from_environ({"VERTEBRA_CONFORMANCE_ENGINES": "sybase"})` | Succeeds without `ValueError` |
| Offline skip behavior | Run `test_sybase_native.py` without Docker env | Cleanly skips without attempting socket dial |
| Live container suite | `make db-conformance ENGINE=sybase` (opt-in) | All live SAP ASE tests pass zero-skip |

## Verification

Verify plugin loading, `ConformanceGate` acceptance, Ruff lint, and offline collection of `test_sybase_native.py`.

```bash
uv run --no-sync ruff check src/py/tests/conftest.py src/py/tests/integration/conftest.py src/py/tests/integration/conformance_gate.py src/py/tests/integration/db/test_sybase_native.py
uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate.py -q --tb=short
uv run --no-sync pytest src/py/tests/integration/db/test_sybase_native.py --collect-only -q
uv run --no-sync python -c "from src.py.tests.integration.conformance_gate import ConformanceGate; assert 'sybase' in ConformanceGate.SUPPORTED_ENGINES" 2>/dev/null || PYTHONPATH="src/py:." uv run --no-sync python -c "import tests.integration.conformance_gate as g; assert 'sybase' in g.ConformanceGate.SUPPORTED_ENGINES"
```

## Acceptance Criteria

- [ ] `pytest_databases.docker.sybase` is registered in `src/py/tests/conftest.py`.
- [ ] `vtb_sybase_config` maps `SybaseService` fields cleanly onto `SybaseConfig`.
- [ ] `ConformanceGate.SUPPORTED_ENGINES` includes `"sybase"`.
- [ ] `test_sybase_native.py` collects cleanly offline and uses `@pytest.mark.anyio` with zero inline `#` comments.
