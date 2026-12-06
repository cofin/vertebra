---
type: Task
id: "ch03-db2:t32"
chapter_id: ch03-db2
title: "Register Db2 Docker fixture and conformance matrix"
description: "Enable pytest_databases.docker.db2, add db2 to ConformanceGate and ServiceVersionMatrix, and add the vtb_db2_config fixture."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: integration_acceptance
depends_on:
  - "ch03-db2:t28"
read_set:
  - "src/py/tests/conftest.py::_CANDIDATE_DB_PLUGINS"
  - "src/py/tests/integration/conformance_gate.py::ConformanceGate"
  - "src/py/tests/integration/conformance_gate.py::ServiceVersionMatrix"
  - "src/py/tests/integration/conftest.py::vtb_oracle_config"
files:
  - src/py/tests/conftest.py
  - src/py/tests/integration/conformance_gate.py
  - src/py/tests/integration/conftest.py
tests:
  - src/py/tests/unit/db/test_conformance_gate.py
estimated_loc: 70
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: conftest-root
    resource: src/py/tests/conftest.py
    title: "Candidate pytest_databases plugin list"
  - id: conformance-matrix
    resource: src/py/tests/integration/conformance_gate.py::ServiceVersionMatrix
    title: "Allowed conformance engines and version fixture map"
  - id: conftest-int
    resource: src/py/tests/integration/conftest.py
    title: "Integration container config fixture factory"
tags:
  - db2
  - python
  - testing
  - docker
---

# Register Db2 Docker fixture and conformance matrix

## Objective & Scope Boundary

Wire `pytest_databases.docker.db2` (`icr.io/db2_community/db2:12.1.5.0`, `amd64` only) into the fixture plugins and conformance runner [^conftest-root] [^conformance-matrix] [^conftest-int]. Keep the MongoDB entries from `ch02-mongodb`.

## Bounded Read Manifest

- `src/py/tests/conftest.py::_CANDIDATE_DB_PLUGINS`
- `conformance_gate.py::ConformanceGate` and `::ServiceVersionMatrix`
- `src/py/tests/integration/conftest.py::vtb_oracle_config`

## Contracts & Edge Cases

- `src/py/tests/conftest.py`: add `"pytest_databases.docker.db2"` to `_CANDIDATE_DB_PLUGINS`.
- `conformance_gate.py`: add `"db2"` to `SUPPORTED_ENGINES`, `"db2": {"12.1": "db2_service"}` to `FIXTURES`, and `"db2": "12.1"` to `DEFAULTS`.
- `test_conformance_gate.py`: update the `Allowed engines: ...` assertion and add a `db2` default-version case.
- `integration/conftest.py`: `vtb_db2_config(request) -> Db2Config` skips on non-`amd64` hosts, resolves the fixture through `ServiceVersionMatrix.fixture_name("db2", os.environ)`, and maps `Db2Service` fields (`host`, `port`, `db_name`, `username`, `password`), quoting credentials in `dsn`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Matrix lookup | `fixture_name("db2", {})` | `"db2_service"`. |
| Bad version | `VERTEBRA_CONFORMANCE_DB2_VERSION=9.7` | `pytest.UsageError` listing `12.1`. |
| Allowlist | `VERTEBRA_CONFORMANCE_ENGINES=db2` | Gate active with `{"db2"}`. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/conftest.py src/py/tests/integration/conformance_gate.py src/py/tests/integration/conftest.py
uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate.py -q --tb=short
```

## Acceptance Criteria

- `db2` resolves to `db2_service` with default version `12.1`.
- `vtb_db2_config` guards non-`amd64` hosts.

[^conftest-root]: `src/py/tests/conftest.py` — Candidate pytest_databases plugin list.
[^conformance-matrix]: `src/py/tests/integration/conformance_gate.py::ServiceVersionMatrix` — Allowed conformance engines and version fixture map.
[^conftest-int]: `src/py/tests/integration/conftest.py` — Integration container config fixture factory.
