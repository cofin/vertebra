---
type: Task
id: "ch10-tests-data:t42"
chapter_id: ch10-tests-data
title: "Move capability, registry, contract, and DB-API tests"
description: "Split the capabilities file and move the unified contracts, lease, registry, and DB-API files into mirrored paths."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t41"
read_set:
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_registry_shared_broker.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/driver/test_capabilities.py
  - src/py/tests/unit/db/test_registry.py
  - src/py/tests/unit/db/driver/test_contracts.py
  - src/py/tests/unit/db/driver/test_lease.py
  - src/py/tests/unit/db/dbapi/test_dbapi.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_registry_shared_broker.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/driver/test_capabilities.py
  - src/py/tests/unit/db/test_registry.py
  - src/py/tests/unit/db/driver/test_contracts.py
  - src/py/tests/unit/db/driver/test_lease.py
  - src/py/tests/unit/db/dbapi/__init__.py
  - src/py/tests/unit/db/dbapi/test_dbapi.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
  - .agents/bundles/knowledge/decisions/adr-002-two-tier-shm-database-and-arrow-data-plane.md
tests:
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_registry_shared_broker.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/driver/test_capabilities.py
  - src/py/tests/unit/db/test_registry.py
  - src/py/tests/unit/db/driver/test_contracts.py
  - src/py/tests/unit/db/driver/test_lease.py
  - src/py/tests/unit/db/dbapi/test_dbapi.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
estimated_loc: 4700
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
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix cited source paths"
tags:
  - tests
  - database
  - layout
---

# Move capability, registry, contract, and DB-API tests

## Objective & Scope Boundary

Mirror `vertebra/db/{driver,dbapi}/` and `vertebra/db/registry.py` in tests. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py`
- `src/py/tests/unit/db/test_registry_shared_broker.py`
- `src/py/tests/unit/db/test_db_unified_driver_contracts.py`
- `src/py/tests/unit/db/test_async_broker_lease.py`
- `src/py/tests/unit/db/test_dbapi_standalone.py`
- `src/py/tests/unit/db/driver/test_capabilities.py`
- `src/py/tests/unit/db/test_registry.py`
- `src/py/tests/unit/db/driver/test_contracts.py`
- `src/py/tests/unit/db/driver/test_lease.py`
- `src/py/tests/unit/db/dbapi/test_dbapi.py`
- `src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `test_db_capabilities_and_purity_gates.py`: capability tests to `driver/test_capabilities.py`; `test_*registry*` and `test_pool_key_*` to `db/test_registry.py`, merged with `test_registry_shared_broker.py`; `test_sqlspec_bases_reuse_one_exception_handler` to `extensions/test_sqlspec_driver_dispatch.py`; DB-API exception identity to `dbapi/test_dbapi.py`.
- `test_db_unified_driver_contracts.py` becomes `driver/test_contracts.py`. Its lease tests move to `driver/test_lease.py`, merged with `test_async_broker_lease.py`.
- `test_dbapi_standalone.py` becomes `dbapi/test_dbapi.py`.
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Mirrored files | `pytest src/py/tests/unit/db/driver/ src/py/tests/unit/db/dbapi/ src/py/tests/unit/db/test_registry.py` | Pass with the moved count. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/db/driver/ src/py/tests/unit/db/dbapi/ src/py/tests/unit/db/test_registry.py -q --tb=short -n auto
```

## Acceptance Criteria

- Only keep-list files, `_doubles.py`, `_pipeline_contract.py`, `test_import_boundaries.py`, and mirrored `test_<module>.py` files remain at the `db/` root.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
