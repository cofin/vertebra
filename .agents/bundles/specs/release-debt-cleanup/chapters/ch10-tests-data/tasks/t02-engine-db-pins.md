---
type: Task
id: "ch10-tests-data:t02"
chapter_id: ch10-tests-data
title: "Delete engine db tombstone and structure-pin tests"
description: "Remove removed-symbol and structure-pin tests from per-engine db test files."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_vector_wire_codecs.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_vector_wire_codecs.py
tests:
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_vector_wire_codecs.py
estimated_loc: 350
plan_revision: 1
plan_commit: 83450587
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
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md
    title: "Scout audit of database and extension tests"
tags:
  - tests
  - database
  - tombstones
---

# Delete engine db tombstone and structure-pin tests

## Objective & Scope Boundary

Delete tombstone tests and runtime structure pins from the per-engine db test files. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_duckdb_driver.py`
- `src/py/tests/unit/db/test_enterprise_olap_drivers.py`
- `src/py/tests/unit/db/test_mssql_driver.py`
- `src/py/tests/unit/db/test_mysql_driver.py`
- `src/py/tests/unit/db/test_oracle_adapter.py`
- `src/py/tests/unit/db/test_sqlite_driver.py`
- `src/py/tests/unit/db/test_spanner.py`
- `src/py/tests/unit/db/test_spanner_queue_and_cdc.py`
- `src/py/tests/unit/db/test_redis_valkey_driver.py`
- `src/py/tests/unit/db/test_bigquery.py`
- `src/py/tests/unit/db/test_async_broker_lease.py`
- `src/py/tests/unit/db/test_vector_wire_codecs.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Delete `test_enterprise_olap_drivers.py::test_core_probe_helpers_removed` and `::test_mssql_and_sqlite_probe_helpers_removed`.
- Delete `test_sqlite_driver.py::test_sqlite_driver_probe_helpers_removed` and `::test_sqlite_driver_slots_drop_lastrowid`.
- Audit the remaining `assert not hasattr(`, `__slots__`, and `assert issubclass(` sites in the listed files with the pin rules below.
- `test_optional_driver_wheels.py` is on the keep list and is not edited.
- Delete a test, or the assertion lines inside a test, when it only checks that a removed name stays removed: `assert not hasattr(module, "<old name>")`, `pytest.raises(ImportError)` on a deleted import, or a removed-symbol table.
- Delete runtime structure pins: `"__slots__" in cls.__dict__`, `assert not hasattr(obj, "__dict__")`, TypedDict key-set equality, and `assert issubclass(ours, upstream_base)` when a behavior test in the file already passes the object through the upstream API.
- Replace PEP 562 `assert getattr(pkg, name) is not None` loops with one identity check against the defining module, or delete them when an import test already covers the name.
- When a test mixes a pin with behavior assertions, delete only the pin lines and keep the test.
- Leave every test that reads source text, an AST, `inspect.getsource`, or a repository file. Tasks `t28` and `t29` collect those for PA-26.
- Keep everything on the chapter keep list[^chapter-spec]: boundary `raises(ValueError|TypeError)`, `MissingDependencyError` with `sys.modules[...] = None`, subprocess lazy-import tests, and capability-protocol `isinstance` tests.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Probe tombstones removed | `git grep -n 'probe_helpers_removed' src/py/tests/unit/db` | No hits. |
| Engine suites pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_duckdb_driver.py src/py/tests/unit/db/test_enterprise_olap_drivers.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_sqlite_driver.py src/py/tests/unit/db/test_redis_valkey_driver.py -q --tb=short -n auto
uv run --no-sync pytest src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_spanner.py src/py/tests/unit/db/test_spanner_queue_and_cdc.py src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_async_broker_lease.py src/py/tests/unit/db/test_vector_wire_codecs.py -q --tb=short -n auto
```

## Acceptance Criteria

- No listed file asserts that a removed name stays absent.
- Runtime structure pins are gone from the listed files.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
