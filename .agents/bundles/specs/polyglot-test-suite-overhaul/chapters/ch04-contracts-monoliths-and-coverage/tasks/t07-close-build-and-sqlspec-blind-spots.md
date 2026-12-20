---
type: Task
id: "ch04:t07"
chapter_id: ch04-contracts-monoliths-and-coverage
title: "Close low-coverage branch blind spots in build and sqlspec modules"
description: "Add targeted behavioral branch tests covering build/ (spa, packaging/standalone, _orchestrator, codegen/watch) and sqlspec (postgres/oracle events, litestar, bigquery core)."
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch04:t02"
read_set:
  - src/py/vertebra/build/spa.py
  - src/py/vertebra/build/packaging/standalone.py
  - src/py/vertebra/build/_orchestrator.py
  - src/py/vertebra/build/codegen/watch.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py
  - src/py/vertebra/extensions/sqlspec/litestar.py
  - src/py/tests/_support/__init__.py
  - src/py/tests/_support/sql.py
  - src/py/tests/unit/extensions/sqlspec/conftest.py
files:
  - src/py/tests/unit/build/test_build_pipeline_branches.py
  - src/py/tests/unit/extensions/sqlspec/test_events_litestar_bq_branches.py
tests:
  - src/py/tests/unit/build/test_build_pipeline_branches.py
  - src/py/tests/unit/extensions/sqlspec/test_events_litestar_bq_branches.py
estimated_loc: 850
plan_revision: 3
plan_commit: f9db7db3
commit: 7c062f16
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: ch04-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: test-audit
    resource: ../../../research/polyglot-test-suite-overhaul_20261219.md
    title: "Polyglot test suite overhaul primary-source audit"
  - id: sqlspec-contract
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py::AdapterContractCase
    title: "Data-driven SQLSpec adapter contract harness"
tags:
  - coverage
  - sqlspec
  - build
  - branch-testing
---

# ch04:t07 — Close low-coverage branch blind spots in build and sqlspec modules

## Objective & Scope Boundary

Close the two largest verified low-coverage pools (`C4-R7`) identified in the audit baseline[^ch04-spec][^test-audit]:

1. `src/py/vertebra/build/` (`3,061` missed statements): `spa.py` (`15.7%`), `packaging/standalone.py` (`28.0%`), `_orchestrator.py` (`36.6%`), and `codegen/watch.py` (`23.8%`) via `test_build_pipeline_branches.py`[^test-audit].
2. `src/py/vertebra/extensions/sqlspec/` (`4,591` missed statements): `adapters/postgres/events.py` (`43.2%`), `litestar.py` (`55.3%`), `adapters/oracle/events.py` (`59.6%`), and `adapters/bigquery/core.py` (`64.8%`) via `test_events_litestar_bq_branches.py`[^test-audit].

Do not duplicate cross-adapter contract checks already covered in `test_adapter_contract.py` (`ch04:t02`)[^sqlspec-contract], and do not edit files owned by `ch04:t01`–`ch04:t05` or `ch04:t08`.

## Bounded Read Manifest

- `src/py/vertebra/build/` — `spa.py`, `packaging/standalone.py`, `_orchestrator.py`, and `codegen/watch.py`.
- `src/py/vertebra/extensions/sqlspec/` — `adapters/postgres/events.py`, `adapters/oracle/events.py`, `adapters/bigquery/core.py`, and `litestar.py`.
- `src/py/tests/_support/__init__.py`, `src/py/tests/_support/sql.py`, and `src/py/tests/unit/extensions/sqlspec/conftest.py` — Shared doubles (`ch01`), canonical `settle(mode, value)` / `enter_context(mode, cm)` (`ch01:t01`), and `mode` fixture (`ch04:t01`).

## Contracts & Edge Cases

- Test observable behavior and error semantics rather than trivial mock pass-throughs: assert emitted files/manifests, subprocess exit/error propagation, debounce/restart transitions, generated SQL/bind values, and raised exception types.
- Use `tmp_path` and `monkeypatch` for all filesystem, watcher, and environment interactions so tests remain safe under `pytest -n auto`.
- Guard optional native imports (`vertebra.db.adapters.postgres._native`, `vertebra.db.adapters.oracle._native`, `vertebra.db.adapters.bigquery._native`, `litestar`) with `pytest.importorskip` where required.
- Use the `mode` fixture from `unit/extensions/sqlspec/conftest.py` together with canonical `settle(mode, value)` and `enter_context(mode, cm)` (imported from `tests._support` or re-exported by `conftest.py`) for sync/async event queue and Litestar store branches so both paths execute without duplication.

## Test Matrix

| Target Module | Uncovered Branches to Exercise | Key Negative / Error Paths |
|---|---|---|
| `build/spa.py` & `build/packaging/standalone.py` | Asset fingerprinting, HTML fallback injection, standalone binary/wheel layout assembly, manifest emission | Missing entrypoint, invalid manifest JSON, unwritable output dir |
| `build/_orchestrator.py` | Multi-stage dependency graph ordering, incremental skip/rebuild, parallel step fan-out | Subprocess failure cancellation, circular/missing target |
| `build/codegen/watch.py` | File change filtering, debounce window coalescing, graceful stop signal | Deleted watch root, callback exception recovery |
| `sqlspec` `adapters/postgres/events.py` & `adapters/oracle/events.py` | Schema-qualified DDL, partial/companion index branches, LISTEN/NOTIFY or polling claim/ack/nack/dead-letter | Invalid table identifier, poisoned payload decode, rollback on ack error |
| `sqlspec` `litestar.py` & `adapters/bigquery/core.py` | Session store TTL/expiry cleanup, plugin config wiring, BigQuery query job/parameter coercion and Arrow/row conversion | Expired/missing session key, unsupported parameter type, BigQuery error mapping |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/build/test_build_pipeline_branches.py src/py/tests/unit/extensions/sqlspec/test_events_litestar_bq_branches.py \
  && uv run --no-sync mypy src/py/tests/unit/build/test_build_pipeline_branches.py src/py/tests/unit/extensions/sqlspec/test_events_litestar_bq_branches.py \
  && uv run --no-sync pytest src/py/tests/unit/build/test_build_pipeline_branches.py src/py/tests/unit/extensions/sqlspec/test_events_litestar_bq_branches.py --cov=src/py/vertebra/build --cov=src/py/vertebra/extensions/sqlspec --cov-branch --cov-report=term-missing:skip-covered -q --tb=short
```

## Acceptance Criteria

- Both new branch-coverage suites pass under `ruff check`, `mypy`, and `pytest -n auto`.
- Line and branch coverage measurably increases across `build/{spa.py,packaging/standalone.py,_orchestrator.py,codegen/watch.py}` and `sqlspec` (`adapters/postgres/events.py`, `adapters/oracle/events.py`, `litestar.py`, `adapters/bigquery/core.py`) toward the `ch04:t10` thresholds (`>= 85%` global line / `>= 75%` global branch, `>= 90%` on `sqlspec/driver/` and `native.py`).
- Every added test asserts concrete outputs, state transitions, or raised exception contracts.

[^ch04-spec]: `../spec.md`
[^test-audit]: `../../../research/polyglot-test-suite-overhaul_20261219.md`
[^sqlspec-contract]: `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py::AdapterContractCase`
