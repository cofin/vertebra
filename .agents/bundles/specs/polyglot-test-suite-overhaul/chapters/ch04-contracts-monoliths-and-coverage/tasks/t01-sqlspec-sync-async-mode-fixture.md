---
type: Task
id: "ch04:t01"
chapter_id: ch04-contracts-monoliths-and-coverage
title: "Add shared sync/async mode fixture and parametrize core SQLSpec suites"
description: "Define the mode fixture in unit/extensions/sqlspec/conftest.py (re-exporting canonical settle and enter_context from tests._support) and fold duplicated sync/async twins across five core SQLSpec unit suites."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/py/tests/_support/__init__.py
  - src/py/tests/_support/sql.py
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
  - src/py/tests/unit/extensions/sqlspec/test_provider.py
  - src/py/tests/unit/extensions/sqlspec/test_storage.py
  - src/py/tests/unit/extensions/sqlspec/test_events.py
files:
  - src/py/tests/unit/extensions/sqlspec/conftest.py
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
  - src/py/tests/unit/extensions/sqlspec/test_provider.py
  - src/py/tests/unit/extensions/sqlspec/test_storage.py
  - src/py/tests/unit/extensions/sqlspec/test_events.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
  - src/py/tests/unit/extensions/sqlspec/test_provider.py
  - src/py/tests/unit/extensions/sqlspec/test_storage.py
  - src/py/tests/unit/extensions/sqlspec/test_events.py
estimated_loc: 900
plan_revision: 3
plan_commit: f9db7db3
commit: fe3a6a4b
last_verified_at: "2026-12-20T01:32:00Z"
last_verified_commit: fe3a6a4b
verification_evidence: "ruff check/format, mypy 6 files clean, pytest -n auto 720 passed (-274 LOC)"
claimed_by: null
claimed_at: null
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
  - id: sqlspec-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/_doubles.py
    title: "Core SQLSpec unit test doubles"
tags:
  - sqlspec
  - pytest
  - parametrization
  - testing
---

# ch04:t01 — Add shared sync/async mode fixture and parametrize core SQLSpec suites

## Objective & Scope Boundary

Implement the shared sync/async `mode` fixture (`C4-R1`) in `src/py/tests/unit/extensions/sqlspec/conftest.py` (defining ONLY `mode` and importing/re-exporting canonical `settle(mode, value)` and `enter_context(mode, cm)` from `tests._support`) and collapse duplicated sync/async test twins across `test_driver.py`, `test_proxy.py`, `test_provider.py`, `test_storage.py`, and `test_events.py`[^ch04-spec][^test-audit]. Keep shared doubles sourced from `ch01`'s `src/py/tests/_support/sql.py` (which replaces `_doubles.py`)[^sqlspec-doubles]. Do not touch `adapters/` files owned by `ch04:t02` or coverage configs owned by `ch04:t10`.

## Bounded Read Manifest

- `src/py/tests/_support/__init__.py` — Canonical `settle(mode, value)` and `enter_context(mode, cm)` helpers created by `ch01:t01`.
- `src/py/tests/_support/sql.py` — Protocol-verified SQLSpec doubles created by `ch01`.
- `src/py/tests/unit/extensions/sqlspec/test_driver.py` — `2,479`-LOC core driver sync/async twin suite[^test-audit].
- `src/py/tests/unit/extensions/sqlspec/test_proxy.py` — `2,374`-LOC proxy sync/async twin suite[^test-audit].
- `src/py/tests/unit/extensions/sqlspec/test_provider.py` — `1,176`-LOC provider sync/async twin suite[^test-audit].
- `src/py/tests/unit/extensions/sqlspec/test_storage.py` — `1,864`-LOC storage sync/async twin suite[^test-audit].
- `src/py/tests/unit/extensions/sqlspec/test_events.py` — Core event queue sync/async twin suite[^test-audit].

## Contracts & Edge Cases

Follow the **Sync/Async Mode Helper Contract** defined in Chapter 04 `spec.md` Section 2[^ch04-spec]:

- `unit/extensions/sqlspec/conftest.py` defines ONLY the `mode` fixture (yielding `"sync"` and `"async"` with explicit pytest ids `sync` and `async`) and imports/re-exports canonical `settle(mode, value)` and `enter_context(mode, cm)` from `tests._support` without duplicating their implementations.
- All call sites follow the canonical parameter order `settle(mode, value)` and `enter_context(mode, cm)` defined in `src/py/tests/_support/__init__.py` (relying on its strict awaitable and context-manager protocol assertions).
- Preserve genuinely mode-specific behaviors (such as async cancellation, `asyncio.gather` concurrency, or sync-only thread locks) as dedicated single-mode tests instead of forcing awkward conditionals.

## Test Matrix

| Suite | Parametrized Behaviors | Preserved Mode-Specific Cases |
|---|---|---|
| `test_driver.py` | Execute, fetch, row coercion, transactions, cursor cleanup, error mapping | Async task cancellation and sync cursor finalization |
| `test_proxy.py` | Statement routing, parameter forwarding, retry/close semantics | Concurrent async fan-out |
| `test_provider.py` | Session/connection leasing, scope teardown, DI resolution | Sync thread-local vs async task-local isolation |
| `test_storage.py` | Pipeline read/write, batch streaming, error cleanup | Async generator backpressure |
| `test_events.py` | Publish, claim, ack, nack, dead-letter, schema DDL | Async listener shutdown |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/extensions/sqlspec/conftest.py src/py/tests/unit/extensions/sqlspec/test_{driver,proxy,provider,storage,events}.py \
  && uv run --no-sync mypy src/py/tests/unit/extensions/sqlspec/conftest.py src/py/tests/unit/extensions/sqlspec/test_{driver,proxy,provider,storage,events}.py \
  && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_{driver,proxy,provider,storage,events}.py -n auto -q --tb=short
```

## Acceptance Criteria

- `conftest.py` defines only `mode`, re-exports canonical `settle` and `enter_context` from `tests._support`, and passes strict `mypy` and `ruff`.
- Every duplicated sync/async pair across the five core SQLSpec files uses `mode`, `settle(mode, value)`, and `enter_context(mode, cm)` with zero lost assertions or negative-path checks.
- Collected `(sync, async)` case count equals or exceeds the pre-refactor test coverage across all five suites under `pytest -n auto`.

[^ch04-spec]: `../spec.md`
[^test-audit]: `../../../research/polyglot-test-suite-overhaul_20261219.md`
[^sqlspec-doubles]: `src/py/tests/unit/extensions/sqlspec/_doubles.py`
