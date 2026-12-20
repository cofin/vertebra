---
type: Task
id: "ch01:t11"
chapter_id: ch01-fixtures-and-test-doubles
title: "Retire remaining SQL *_doubles.py modules and enforce _support hygiene gate"
description: "Delete the 8 remaining legacy SQL/DB/SQLSpec *_doubles.py files after all parallel migrations finish and add test_support_hygiene.py enforcing zero *_doubles.py regression, zero private production imports in _support, and cross-package protocol checks."
status: stable
state: completed
priority: high
verification_strategy: static_validation
worksheet_format: compact
depends_on:
  - "ch01:t03"
  - "ch01:t04"
  - "ch01:t05"
  - "ch01:t06"
  - "ch01:t08"
  - "ch01:t09"
  - "ch01:t10"
read_set:
  - src/py/tests/_support/__init__.py
  - src/py/tests/_support/broker.py
  - src/py/tests/_support/http.py
  - src/py/tests/_support/resp_server.py
  - src/py/tests/_support/sql.py
  - src/py/tests/_support/storage.py
  - src/py/tests/_support/wasm.py
files:
  - src/py/tests/unit/db/_doubles.py
  - src/py/tests/unit/db/adapters/bigquery/_doubles.py
  - src/py/tests/unit/db/adapters/mssql/_doubles.py
  - src/py/tests/unit/db/adapters/mysql/_doubles.py
  - src/py/tests/unit/db/adapters/oracle/_doubles.py
  - src/py/tests/unit/db/adapters/spanner/_doubles.py
  - src/py/tests/unit/extensions/sqlspec/_doubles.py
  - src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py
tests:
  - src/py/tests/unit/test_support_hygiene.py
estimated_loc: 140
plan_revision: 3
plan_commit: f9db7db3
commit: 571af80a
last_verified_at: "2026-12-20T00:55:00Z"
last_verified_commit: 571af80a
verification_evidence: "0 legacy *_doubles.py remaining, ruff check/format, mypy 14 files clean, pytest 2463 passed"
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
  - id: test-audit
    resource: ../../../research/polyglot-test-suite-overhaul_20261219.md
    title: "Audit inventory of 20 *_doubles.py files (8,961 LOC) targeted for retirement"
  - id: db-doubles
    resource: repo:src/py/tests/unit/db/_doubles.py
    title: "Legacy DB doubles module retired in final cleanup"
  - id: sqlspec-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/_doubles.py
    title: "Legacy SQLSpec core doubles module retired in final cleanup"
  - id: sqlspec-adapter-doubles
    resource: repo:src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py
    title: "Legacy SQLSpec adapter doubles module retired in final cleanup"
tags:
  - testing
  - hygiene
  - test-doubles
  - protocols
---

# ch01:t11 — Retire remaining SQL *_doubles.py modules and enforce _support hygiene gate

## Objective & Scope Boundary

Delete the final 8 legacy SQL, DB, and SQLSpec `*_doubles.py` modules[^db-doubles][^sqlspec-doubles][^sqlspec-adapter-doubles] completing retirement of all 20 `*_doubles.py` files identified in the audit[^test-audit]. Add `src/py/tests/unit/test_support_hygiene.py` enforcing zero remaining `*_doubles.py` files, zero stale imports of `tests.unit.conftest` or `*_doubles`, and cross-package protocol conformance across `tests._support.{broker,http,resp_server,sql,storage,wasm}`.

Leave `src/py/tests/unit/db/adapters/postgres/_doubles/` untouched (only its `ports.py` import was updated in `ch01:t08`).

## Bounded Read Manifest

- `src/py/tests/_support/{__init__,broker,http,resp_server,sql,storage,wasm}.py` (created in `ch01:t01`–`ch01:t07`)

## Contracts & Edge Cases

- **Complete deletion**: Remove all 8 files listed in `files:` and confirm `git ls-files 'src/py/tests/**/*_doubles.py'` returns 0 files.
- **Static AST hygiene assertions (`src/py/tests/unit/test_support_hygiene.py`)**:
  - Assert zero `*_doubles.py` files exist under `src/py/tests/` (specifically matching filename suffix `_doubles.py`, without rejecting the `postgres/_doubles/` package directory).
  - Assert `src/py/tests/unit/conftest.py` does not exist and zero files under `src/py/tests/` import `tests.unit.conftest` or any legacy `*_doubles` module, explicitly exempting `tests.unit.db.adapters.postgres._doubles` (and its submodules) from the import AST scan.
  - Assert every module in `src/py/tests/_support/` is importable without side effects and imports zero private Python production modules or helpers (such as `vertebra.extensions.broker._lease` or `_make_handler_id`), while allowlisting native PyO3 extension modules (`vertebra._vertebra` and nested `vertebra.*._native` modules such as `vertebra.db.adapters.postgres._native`, `vertebra.db.adapters.oracle._native`, `vertebra.db.adapters.spanner._native`, `vertebra.build._native`, `vertebra.storage._native`) and ensuring broker protocols (`SyncBrokerLeaseSource`, `AsyncBrokerLeaseSource`) import from public `vertebra.extensions.broker`.
- **Cross-package protocol conformance checks**: Verify broker, queue, notification, change-source, and SQL driver doubles across `tests._support.{broker,sql}` pass `assert_conforms_protocol` against their target public Vertebra `Protocol` / ABC classes imported from public packages (`vertebra.extensions.broker`, `vertebra.framework.queues.backends.resp`, `vertebra.db.driver.capabilities`).

## Test Matrix

| Check | File | Observable Assertion |
|---|---|---|
| Zero legacy `*_doubles.py` files & imports | `src/py/tests/unit/test_support_hygiene.py` | AST scan over `src/py/tests/**/*.py` finds 0 `*_doubles.py` files and 0 stale `*_doubles` or `tests.unit.conftest` imports (exempting `tests.unit.db.adapters.postgres._doubles`) |
| `_support` public import boundary | `src/py/tests/unit/test_support_hygiene.py` | Every `_support/*.py` module imports cleanly, allowlists native PyO3 `vertebra._vertebra` and `vertebra.*._native` extension modules, imports broker protocols from public `vertebra.extensions.broker`, and rejects private Python production submodules/helpers |
| Cross-package protocol verification | `src/py/tests/unit/test_support_hygiene.py` | `RecordingBroker`, `AsyncRecordingBroker`, `FakeRedisStreamClient`, `InMemoryAsyncNotificationSource`, `StatefulAsyncQueueStore`, and SQL driver doubles pass `assert_conforms_protocol` |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/conftest.py src/py/tests/integration/conftest.py src/py/tests/_support src/py/tests/unit/test_support_hygiene.py
uv run --no-sync mypy src/py/tests/_support
uv run --no-sync pytest src/py/tests/unit/test_fixture_isolation.py src/py/tests/unit/test_support_sql_contracts.py src/py/tests/unit/test_support_hygiene.py src/py/tests/unit/extensions/sqlspec -n auto -q --tb=short
```

## Acceptance Criteria

- [ ] All 8 legacy SQL/DB/SQLSpec `*_doubles.py` files are deleted, bringing total `*_doubles.py` files under `src/py/tests/` from 20 to 0.
- [ ] `src/py/tests/unit/test_support_hygiene.py` passes and guards against future `*_doubles.py` sprawl and private production imports.
- [ ] The `< 60s` fast chapter gate in `spec.md` passes cleanly.

[^test-audit]: `../../../research/polyglot-test-suite-overhaul_20261219.md`
[^db-doubles]: `src/py/tests/unit/db/_doubles.py`
[^sqlspec-doubles]: `src/py/tests/unit/extensions/sqlspec/_doubles.py`
[^sqlspec-adapter-doubles]: `src/py/tests/unit/extensions/sqlspec/adapters/_doubles.py`
