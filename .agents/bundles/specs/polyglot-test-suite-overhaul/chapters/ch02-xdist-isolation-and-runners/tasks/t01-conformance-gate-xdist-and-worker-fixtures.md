---
type: Task
id: "ch02:t01"
chapter_id: ch02-xdist-isolation-and-runners
title: "Fix ConformanceGate xdist aggregation and add worker table-prefix fixtures"
description: "Move ConformanceGate aggregation to controller pytest_runtest_logreport, skip per-worker sessionfinish gating, and add worker_table_prefix and unique_table_name fixtures."
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/tests/integration/conftest.py
  - src/py/tests/integration/conformance_gate.py
  - src/py/tests/unit/db/test_postgres_zero_skip_gate.py
files:
  - src/py/tests/integration/conftest.py
  - src/py/tests/integration/conformance_gate.py
tests:
  - src/py/tests/unit/db/test_conformance_gate_xdist.py
estimated_loc: 180
plan_revision: 3
plan_commit: f9db7db3
commit: fddab8fd
last_verified_at: "2026-12-20T01:03:30Z"
last_verified_commit: fddab8fd
verification_evidence: "ruff check/format, pytest -n 2 41 passed (test_conformance_gate_xdist + test_postgres_zero_skip_gate)"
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
  - id: int-conftest
    resource: repo:src/py/tests/integration/conftest.py
    title: "Integration ConformanceGate hooks and Docker service fixtures"
  - id: conformance-gate
    resource: repo:src/py/tests/integration/conformance_gate.py
    title: "ConformanceGate recording and failure reporting logic"
  - id: pg-gate-test
    resource: repo:src/py/tests/unit/db/test_postgres_zero_skip_gate.py
    title: "Existing PostgreSQL zero-skip gate unit test"
tags:
  - pytest
  - xdist
  - conformance-gate
  - isolation
---

# ch02:t01 — Fix ConformanceGate xdist aggregation and add worker table-prefix fixtures

## Objective & Scope Boundary

Fix `ConformanceGate` in `src/py/tests/integration/conftest.py` (`pytest_runtest_makereport` and `pytest_sessionfinish`)[^int-conftest] so zero-skip enforcement works identically under serial pytest and multi-worker `pytest -n auto`. Add `worker_table_prefix` and `unique_table_name` fixtures to isolate the 11 non-Postgres Docker services while leaving PostgreSQL's `xdist_postgres_isolation_level() -> "template"` unchanged.

Out of scope: modifying individual integration test files (owned by `ch02:t03` and `ch02:t04`) or root `src/py/tests/conftest.py` (owned by `ch02:t02`).

## Bounded Read Manifest

- `src/py/tests/integration/conftest.py` — inspect `pytest_configure`, `pytest_runtest_makereport`, `pytest_sessionfinish`, `pytest_terminal_summary`, and the 11 non-Postgres service fixtures[^int-conftest].
- `src/py/tests/integration/conformance_gate.py` — inspect `ConformanceGate.record`, `item_engines`, and `failures`[^conformance-gate].
- `src/py/tests/unit/db/test_postgres_zero_skip_gate.py` — match existing gate test style[^pg-gate-test].

## Contracts & Edge Cases

Implement the contracts defined in `chapters/ch02-xdist-isolation-and-runners/spec.md` Section 2:

- **`pytest_runtest_makereport`**: When `gate.active`, attach `(_CONFORMANCE_ENGINES_PROP, sorted(ConformanceGate.item_engines(item)))` onto `report.user_properties` (deduplicated per report) instead of calling `gate.record(...)` directly.
- **Controller aggregation**: Register `_ConformanceGateControllerPlugin(gate)` in `pytest_configure(config)` only when `gate.active and not hasattr(config, "workerinput")`. Its `pytest_runtest_logreport(report)` extracts `_CONFORMANCE_ENGINES_PROP` from `report.user_properties` and calls `gate.record(report.nodeid, frozenset(engines), report)`.
- **Worker `pytest_sessionfinish`**: Skip gating when `hasattr(session.config, "workerinput")` so an xdist worker receiving 0 gated tests does not fail the run.
- **Controller failure enforcement**: Both `pytest_sessionfinish` and `pytest_terminal_summary` evaluate controller `gate.failures()` so skips, xfails, or 0 total gated runs across all workers still fail with `ExitCode.TESTS_FAILED`.
- **Naming fixtures**: Implement `make_unique_identifier`, session-scoped `worker_table_prefix(worker_id)`, and function-scoped `unique_table_name(worker_table_prefix)`.
- **Edge cases**:
  - Serial runs (`not hasattr(config, "workerinput")`) invoke both `makereport` and `logreport` in one process; removing direct `gate.record` from `makereport` prevents double-counting.
  - Setup failures or skips before `call` still carry `_CONFORMANCE_ENGINES_PROP` because `makereport` tags `setup`, `call`, and `teardown` reports.
  - Long stems under `max_len=24` (Oracle AQ) or `max_len=30` (Sybase/Db2) truncate only the middle stem, keeping `vtb_<wid>_` and `_<hex6>` intact and valid under `^[A-Za-z][A-Za-z0-9_]*$`.

## Test Matrix

Add `src/py/tests/unit/db/test_conformance_gate_xdist.py` covering:

| Scenario | Input / Setup | Expected Outcome |
|---|---|---|
| Empty worker shard + active worker shard | Controller receives passing reports from `gw0` and 0 gated reports from `gw1`; worker `sessionfinish` has `workerinput` | Worker `sessionfinish` stays `OK`; controller `failures()` is empty |
| Worker skip or xfail | Controller `logreport` receives skipped/xfailed `TestReport` carrying `_CONFORMANCE_ENGINES_PROP` | Controller `failures()` non-empty; session exit status becomes `TESTS_FAILED` |
| Zero total gated runs | Active gate with 0 matching reports across all workers | Controller `failures()` flags zero executed tests |
| Serial execution parity | Single-process `makereport` -> `logreport` without `workerinput` | Each test recorded once; no duplicate count |
| `make_unique_identifier` / fixtures | `worker_id` in `{"master", "gw0", "gw-1"}`, `max_len=24`, `uppercase=True`, long stem | Valid SQL identifier `<= max_len`, unique across successive calls |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/integration/conftest.py src/py/tests/integration/conformance_gate.py src/py/tests/unit/db/test_conformance_gate_xdist.py && uv run --no-sync pytest src/py/tests/unit/db/test_conformance_gate_xdist.py src/py/tests/unit/db/test_postgres_zero_skip_gate.py -n 2 -q --tb=short
```

## Acceptance Criteria

- [ ] `ConformanceGate` aggregates reports exclusively on the controller via `pytest_runtest_logreport` using `report.user_properties`.
- [ ] `pytest_sessionfinish` skips gating on xdist workers (`hasattr(session.config, "workerinput")`).
- [ ] `worker_table_prefix` and `unique_table_name` fixtures are available in `src/py/tests/integration/conftest.py` and satisfy Oracle AQ (24-char uppercase) and Sybase/Db2 (30-char) limits.
- [ ] All tests in `test_conformance_gate_xdist.py` and `test_postgres_zero_skip_gate.py` pass under `-n 2`.

[^int-conftest]: `src/py/tests/integration/conftest.py`
[^conformance-gate]: `src/py/tests/integration/conformance_gate.py`
[^pg-gate-test]: `src/py/tests/unit/db/test_postgres_zero_skip_gate.py`
