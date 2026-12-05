---
type: Task
id: "ch03-db2:t29"
chapter_id: ch03-db2
title: "Register Db2 Docker fixture plugin and conformance engine matrix"
description: "Enable pytest_databases.docker.db2 in tests/conftest.py, add db2 to ConformanceGate/ServiceVersionMatrix, and add vtb_db2_config fixture."
worksheet_format: compact
status: draft
state: pending
priority: P2
verification_strategy: integration_acceptance
depends_on:
  - "ch03-db2:t21"
read_set:
  - "src/py/tests/conftest.py:20-39"
  - "src/py/tests/integration/conformance_gate.py:22-33"
  - "src/py/tests/integration/conformance_gate.py:147-185"
  - "src/py/tests/integration/conftest.py:12-36"
  - "src/py/tests/integration/conftest.py:430-460"
files:
  - src/py/tests/conftest.py
  - src/py/tests/integration/conformance_gate.py
  - src/py/tests/integration/conftest.py
tests:
  - src/py/tests/unit/db/test_conformance_gate.py
estimated_loc: 70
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

# Register Db2 Docker fixture plugin and conformance engine matrix

## Objective & Scope Boundary

Wire `pytest_databases.docker.db2` (`icr.io/db2_community/db2:12.1.5.0`, `amd64` only) into the pytest fixture plugins and zero-skip conformance runner across `src/py/tests/conftest.py`, `src/py/tests/integration/conformance_gate.py`, and `src/py/tests/integration/conftest.py` [^conftest-root] [^conformance-matrix] [^conftest-int]. Preserve `mongodb` entries added by `ch02-mongodb`. Use Google docstrings and zero inline `#` comments.

## Bounded Read Manifest

- `src/py/tests/conftest.py:20-39`
- `src/py/tests/integration/conformance_gate.py:22-33`, `147-185`
- `src/py/tests/integration/conftest.py:12-36`, `430-460`

## Contracts & Edge Cases

- `src/py/tests/conftest.py`: add `"pytest_databases.docker.db2"` to `_CANDIDATE_DB_PLUGINS`. Existing `importlib.util.find_spec` guard keeps pytest working if `pytest-databases` is absent.
- `src/py/tests/integration/conformance_gate.py`:
  - Add `"db2"` to `ConformanceGate.SUPPORTED_ENGINES`.
  - Add `"db2": {"12.1": "db2_service"}` to `ServiceVersionMatrix.FIXTURES` and `"db2": "12.1"` to `ServiceVersionMatrix.DEFAULTS`.
- `src/py/tests/unit/db/test_conformance_gate.py`:
  - Update the exact `Allowed engines: ...` regex assertion (adding `db2` before `duckdb`) and add `db2` default-version coverage.
- `src/py/tests/integration/conftest.py`:
  - Import `Db2Config` from `vertebra.db.adapters.db2` and `Db2Service` from `pytest_databases.docker.db2` under `if TYPE_CHECKING:`.
  - Add `@pytest.fixture def vtb_db2_config(request: pytest.FixtureRequest) -> Db2Config`:
    - Checks `platform.machine().lower() in {"x86_64", "amd64"}` and calls `pytest.skip("IBM Db2 Community Edition container requires linux/amd64")` on non-`amd64` hosts when invoked directly.
    - Resolves `fixture_name = ServiceVersionMatrix.fixture_name("db2", os.environ)`, reads `db2_service: Db2Service = request.getfixturevalue(fixture_name)`.
    - Returns `Db2Config(host=db2_service.host, port=db2_service.port, database=db2_service.db_name, user=db2_service.username, password=db2_service.password, dsn=f"db2://{db2_service.username}:{db2_service.password}@{db2_service.host}:{db2_service.port}/{db2_service.db_name}")`.
- Note: `Db2Service` uses `db_name` and `username` (not `database` and `user`). URL-encode credentials with `urllib.parse.quote` inside `dsn`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Plugin discovery | `pytest --collect-only` on `test_db2_config.py` | Loads without import error. |
| Matrix lookup | `ServiceVersionMatrix.fixture_name("db2", {})` | Returns `"db2_service"`. |
| Unsupported version | `VERTEBRA_CONFORMANCE_DB2_VERSION=9.7` | Raises `pytest.UsageError` listing `12.1`. |
| Engine allowlist | `ConformanceGate.from_environ({"VERTEBRA_CONFORMANCE_ENGINES": "db2"})` | Active with `{"db2"}`. |

## Verification

Run Ruff and check `ConformanceGate` / `ServiceVersionMatrix` resolution:

```bash
uv run --no-sync ruff check src/py/tests/conftest.py src/py/tests/integration/conformance_gate.py src/py/tests/integration/conftest.py
uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate.py -q --tb=short
uv run --no-sync python -c "from tests.integration.conformance_gate import ConformanceGate, ServiceVersionMatrix; assert ServiceVersionMatrix.fixture_name('db2', {}) == 'db2_service'; assert 'db2' in ConformanceGate.SUPPORTED_ENGINES"
```

## Acceptance Criteria

- `pytest_databases.docker.db2` is registered conditionally in `src/py/tests/conftest.py`.
- `ConformanceGate` and `ServiceVersionMatrix` recognize `db2` with default version `12.1` (`db2_service`).
- `vtb_db2_config` maps `Db2Service` fields (`db_name`, `username`, `password`, `host`, `port`) with `amd64` host guard.

[^conftest-root]: `src/py/tests/conftest.py` — Candidate container fixture plugin tuple.
[^conformance-matrix]: `src/py/tests/integration/conformance_gate.py::ServiceVersionMatrix` — Versioned container fixture map.
[^conftest-int]: `src/py/tests/integration/conftest.py` — Container-backed config fixtures.
