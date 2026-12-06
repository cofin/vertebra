---
type: Task
id: "ch10-tests-data:t03"
chapter_id: ch10-tests-data
title: "Delete Postgres tombstone and structure-pin tests"
description: "Remove removed-symbol and structure-pin tests from Postgres and DataFusion db test files."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
  - src/py/tests/unit/db/test_pg_gateway.py
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_notification_source.py
  - src/py/tests/unit/db/test_postgres_options_and_binds.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
  - src/py/tests/unit/db/test_pg_gateway.py
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_notification_source.py
  - src/py/tests/unit/db/test_postgres_options_and_binds.py
tests:
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
  - src/py/tests/unit/db/test_pg_gateway.py
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_notification_source.py
  - src/py/tests/unit/db/test_postgres_options_and_binds.py
estimated_loc: 200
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
  - postgres
  - tombstones
---

# Delete Postgres tombstone and structure-pin tests

## Objective & Scope Boundary

Delete tombstone tests and runtime structure pins from the Postgres-family db test files. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py`
- `src/py/tests/unit/db/test_pg_gateway.py`
- `src/py/tests/unit/db/test_postgres_driver.py`
- `src/py/tests/unit/db/test_postgres_native_pools.py`
- `src/py/tests/unit/db/test_postgres_native_queries.py`
- `src/py/tests/unit/db/test_postgres_notification_source.py`
- `src/py/tests/unit/db/test_postgres_options_and_binds.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Delete `test_pg_dataplane_and_datafusion.py::test_datafusion_removed_pgwire_and_vendor_wrappers_absent` and `::test_datafusion_removed_vendor_wrapper_absent`.
- `test_pg_dataplane_and_datafusion.py::test_vertebra_drivers_directory_removed` reads the repository tree; leave it for `t28`.
- Audit the remaining `assert not hasattr(`, `__slots__`, and `assert issubclass(` sites in the listed files with the pin rules below.
- Delete a test, or the assertion lines inside a test, when it only checks that a removed name stays removed: `assert not hasattr(module, "<old name>")`, `pytest.raises(ImportError)` on a deleted import, or a removed-symbol table.
- Delete runtime structure pins: `"__slots__" in cls.__dict__`, `assert not hasattr(obj, "__dict__")`, TypedDict key-set equality, and `assert issubclass(ours, upstream_base)` when a behavior test in the file already passes the object through the upstream API.
- Replace PEP 562 `assert getattr(pkg, name) is not None` loops with one identity check against the defining module, or delete them when an import test already covers the name.
- When a test mixes a pin with behavior assertions, delete only the pin lines and keep the test.
- Leave every test that reads source text, an AST, `inspect.getsource`, or a repository file. Tasks `t28` and `t29` collect those for PA-26.
- Keep everything on the chapter keep list[^chapter-spec]: boundary `raises(ValueError|TypeError)`, `MissingDependencyError` with `sys.modules[...] = None`, subprocess lazy-import tests, and capability-protocol `isinstance` tests.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| DataFusion tombstones removed | `git grep -n 'removed_vendor_wrapper' src/py/tests/unit/db` | No hits. |
| Postgres suites pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py src/py/tests/unit/db/test_pg_gateway.py src/py/tests/unit/db/test_postgres_driver.py src/py/tests/unit/db/test_postgres_native_pools.py src/py/tests/unit/db/test_postgres_native_queries.py src/py/tests/unit/db/test_postgres_notification_source.py src/py/tests/unit/db/test_postgres_options_and_binds.py -q --tb=short -n auto
```

## Acceptance Criteria

- No listed file asserts that a removed name stays absent.
- Runtime structure pins are gone from the listed files.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
