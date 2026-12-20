---
type: Task
id: "ch04:t02"
chapter_id: ch04-contracts-monoliths-and-coverage
title: "Consolidate SQLSpec adapter event suites and invariants into AdapterContractCase"
description: "Fold 6 per-adapter *_events.py files and repeated cross-adapter invariants across 12 adapter suites into AdapterContractCase saving 4,000-6,000 LOC."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch04:t01"
read_set:
  - src/py/tests/_support/__init__.py
  - src/py/tests/unit/extensions/sqlspec/conftest.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - src/py/tests/_support/sql.py
files:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py
estimated_loc: 1400
plan_revision: 3
plan_commit: f9db7db3
commit: 8e2fc33f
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
  - id: sqlspec-adapter-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py
    title: "SQLSpec adapter unit test doubles"
tags:
  - sqlspec
  - contracts
  - pytest
  - deduplication
---

# ch04:t02 — Consolidate SQLSpec adapter event suites and invariants into AdapterContractCase

## Objective & Scope Boundary

Extend `AdapterContractCase` in `test_adapter_contract.py` (`C4-R2`) to absorb all six `adapters/test_{bigquery,databricks,datafusion,db2,spanner,sybase}_events.py` files (`2,126 LOC`) and repeated cross-adapter invariants across the 12 `adapters/test_<engine>.py` suites (`14,175 LOC`), deleting the six standalone event test files[^ch04-spec][^test-audit][^sqlspec-contract]. Reuse the `mode` fixture from `unit/extensions/sqlspec/conftest.py` (`ch04:t01`), canonical `settle(mode, value)` and `enter_context(mode, cm)` from `tests._support`, and shared SQL doubles from `ch01` (replacing adapter `_doubles.py`)[^sqlspec-adapter-doubles]. Do not touch core SQLSpec tests (`ch04:t01`) or new branch-coverage blind-spot suites (`ch04:t07`).

## Bounded Read Manifest

- `src/py/tests/_support/__init__.py` — Canonical `settle(mode, value)` and `enter_context(mode, cm)` helpers from `ch01:t01`.
- `src/py/tests/unit/extensions/sqlspec/conftest.py` — Shared `mode` fixture (re-exporting `tests._support.{settle,enter_context}`) from `ch04:t01`.
- `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py` — Existing 12-engine `ENGINE_CASES` harness and `ReconcileVariantExpectation`[^sqlspec-contract].
- `src/py/tests/_support/sql.py` — Unified protocol-verified SQL doubles from `ch01`.

## Contracts & Edge Cases

Follow **Extended `AdapterContractCase` & `EventStoreContractExpectation`** in Chapter 04 `spec.md` Section 2[^ch04-spec]:

- Add `EventStoreContractExpectation` covering queue table/schema resolution, DDL creation, publish/claim/ack/nack/dead-letter SQL assertions, channel filters, and sync/async parity via `mode`.
- Expand `test_adapter_statement_config_isolates_codecs` from 7 engines to all 12 engines inside `AdapterContractCase`.
- Fold repeated cross-adapter invariants into parameterized contract tests: `statement_config`, `session` lifecycle + `mark_closed` + strict cleanup error chaining (deduplicating `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py::test_adapter_connection_and_spanner_session_strict_cleanup_never_swallows_errors` with `mode` and canonical `enter_context(mode, cm)`), `pool` lifecycle, `isolation` levels, `arrow` conversion, `profile`/`DriverFeatures`, `data_dictionary` metadata queries, `exception` mapping, and `litestar`/`event`/`reconcile` store hooks[^test-audit].
- Keep optional wheel isolation intact via `case.ensure_available()` (`pytest.importorskip`) and preserve every vendor-specific test inside its slimmed `adapters/test_<engine>.py` file.

## Test Matrix

| Contract Dimension | Engines Covered | Mode Parametrization |
|---|---|---|
| Event queue store DDL + publish/claim/ack/nack | All 12 (absorbing 6 `*_events.py` files) | `sync` and `async` via `mode` |
| Statement config & codec isolation | All 12 (up from 7) | Engine-level |
| Session, `mark_closed`, strict cleanup chaining | All 12 | `sync` and `async` via `mode` |
| Pool, isolation, Arrow, profile, data dictionary | All applicable engines per `AdapterContractCase` | `sync` and `async` via `mode` |
| Vendor-specific adapter quirks | Retained in each `adapters/test_<engine>.py` | `mode` where twins exist |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/extensions/sqlspec/adapters \
  && uv run --no-sync mypy src/py/tests/unit/extensions/sqlspec/adapters \
  && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters -n auto -q --tb=short
```

## Acceptance Criteria

- All six `adapters/test_{bigquery,databricks,datafusion,db2,spanner,sybase}_events.py` files are deleted and every behavioral assertion from them executes inside `test_adapter_contract.py`.
- Net Python LOC across `src/py/tests/unit/extensions/sqlspec/adapters/` drops by `4,000`–`6,000 LOC` while every engine suite passes with zero assertion regressions.
- Per-adapter `test_<engine>.py` files contain only engine-specific behavior and use `mode` instead of duplicated sync/async test twins.

[^ch04-spec]: `../spec.md`
[^test-audit]: `../../../research/polyglot-test-suite-overhaul_20261219.md`
[^sqlspec-contract]: `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py::AdapterContractCase`
[^sqlspec-adapter-doubles]: `src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py`
