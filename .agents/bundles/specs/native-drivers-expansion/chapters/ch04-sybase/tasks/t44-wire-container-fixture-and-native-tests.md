---
type: Task
id: "ch04-sybase:t44"
chapter_id: ch04-sybase
title: "Wire the Sybase container fixture, ConformanceGate, and native tests"
description: "Register pytest_databases.docker.sybase, add vtb_sybase_config, allow sybase in ConformanceGate, and create test_sybase_native.py."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t43"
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
estimated_loc: 150
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: conftest
    resource: src/py/tests/conftest.py
    title: "Pytest database container plugin list"
  - id: integration-conftest
    resource: src/py/tests/integration/conftest.py::vtb_mssql_config
    title: "Reference container config fixture"
  - id: conformance-gate
    resource: src/py/tests/integration/conformance_gate.py::ConformanceGate
    title: "Supported conformance engine registry"
  - id: pytest-databases-sybase
    resource: https://github.com/litestar-org/pytest-databases/blob/main/pytest_databases/docker/sybase.py
    title: "Sybase container service (datagrip/sybase:16.0, port 5000)"
tags:
  - sybase
  - wiring
  - conformance
  - docker
---

# Wire the Sybase container fixture, ConformanceGate, and native tests

## Objective & Scope Boundary

Use the existing `pytest_databases.docker.sybase` fixture (`datagrip/sybase:16.0`, port `5000`, startup timeout `300`); no new pytest-databases extension. [^conftest] [^integration-conftest] [^conformance-gate] [^pytest-databases-sybase]

## Bounded Read Manifest

- `src/py/tests/conftest.py:20-39`
- `src/py/tests/integration/conftest.py:444-460`
- `src/py/tests/integration/conformance_gate.py:22-35`
- `src/py/tests/integration/db/test_mssql_native.py:1-65`

## Contracts & Edge Cases

- `src/py/tests/conftest.py`: add `"pytest_databases.docker.sybase"` to `_CANDIDATE_DB_PLUGINS`.
- `conformance_gate.py`: add `"sybase"` to `SUPPORTED_ENGINES`; `test_conformance_gate.py` updates the allowed-engines assertion with `sybase` between `sqlite` and `valkey`.
- `integration/conftest.py`: `vtb_sybase_config(sybase_service: SybaseService) -> SybaseConfig` maps host, port, user, password, and database. The fixture's own `sybase_startup_timeout` (default `300`, `SYBASE_STARTUP_TIMEOUT`) applies unchanged.
- `test_sybase_native.py`: `pytestmark = [pytest.mark.driver_engine("sybase")]`; resolves config from `VERTEBRA_CONFORMANCE_SYBASE_DSN` or `vtb_sybase_config` when `VERTEBRA_CONFORMANCE_DOCKER == "1"` or `sybase` is in `VERTEBRA_CONFORMANCE_ENGINES`, else skips. Covers autocommit DDL without Sybase error 2762, sync and async `transaction()` commit and rollback, cached dynamic statements, exact `numeric`, `money`, `unichar`, `date`, `datetime`, `bigdatetime`, and `NULL` round trips, zero-row `select_to_arrow`, `connect_database("master")`, and cursor `description`, `fetchone`, `fetchmany`, `fetchall`. Async tests use `@pytest.mark.anyio`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Engine selector | `VERTEBRA_CONFORMANCE_ENGINES=sybase` | Accepted |
| Offline skip | No Docker env | `test_sybase_native.py` skips without dialing |
| Live suite | `make db-conformance ENGINE=sybase` on amd64 | Runs at `/flow:finish` |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/conftest.py src/py/tests/integration/conftest.py src/py/tests/integration/conformance_gate.py src/py/tests/integration/db/test_sybase_native.py
uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate.py -q --tb=short
uv run --no-sync pytest src/py/tests/integration/db/test_sybase_native.py -q --tb=short
```

## Acceptance Criteria

- [ ] The plugin, fixture, and gate entry are registered.
- [ ] `test_sybase_native.py` skips cleanly offline; the live run happens once on amd64 at `/flow:finish`.

[^conftest]: `src/py/tests/conftest.py` — Pytest database container plugin list.
[^integration-conftest]: `src/py/tests/integration/conftest.py::vtb_mssql_config` — Reference container config fixture.
[^conformance-gate]: `src/py/tests/integration/conformance_gate.py::ConformanceGate` — Supported conformance engine registry.
[^pytest-databases-sybase]: `https://github.com/litestar-org/pytest-databases/blob/main/pytest_databases/docker/sybase.py` — Sybase container service (datagrip/sybase:16.0, port 5000).
