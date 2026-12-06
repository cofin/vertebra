---
type: Task
id: "ch10-tests-data:t46"
chapter_id: ch10-tests-data
title: "Split SQLAlchemy, alchemy, and storage extension tests"
description: "Move SQLAlchemy dialect, pool, and GCP dialect tests, alchemy cache tests, and storage tests into mirrored directories."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t45"
read_set:
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_async_adapter.py
  - src/py/tests/unit/extensions/sqlalchemy/test_types.py
  - src/py/tests/unit/extensions/sqlalchemy/test_alembic.py
  - src/py/tests/unit/extensions/sqlalchemy/test_pool.py
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/sqlalchemy/__init__.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_async_adapter.py
  - src/py/tests/unit/extensions/sqlalchemy/test_types.py
  - src/py/tests/unit/extensions/sqlalchemy/test_alembic.py
  - src/py/tests/unit/extensions/sqlalchemy/test_pool.py
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
  - src/py/tests/unit/extensions/alchemy/__init__.py
  - src/py/tests/unit/extensions/alchemy/test_cache.py
  - src/py/tests/unit/extensions/alchemy/test_storage.py
  - src/py/tests/unit/extensions/sqlspec/test_storage.py
  - src/py/tests/unit/extensions/django/__init__.py
  - src/py/tests/unit/extensions/django/test_storage.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - .agents/bundles/research/upstream-sqlspec-direct-arrow-write.md
tests:
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_async_adapter.py
  - src/py/tests/unit/extensions/sqlalchemy/test_types.py
  - src/py/tests/unit/extensions/sqlalchemy/test_alembic.py
  - src/py/tests/unit/extensions/sqlalchemy/test_pool.py
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
  - src/py/tests/unit/extensions/alchemy/test_cache.py
  - src/py/tests/unit/extensions/alchemy/test_storage.py
  - src/py/tests/unit/extensions/sqlspec/test_storage.py
  - src/py/tests/unit/extensions/django/test_storage.py
estimated_loc: 7000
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
  - sqlalchemy
  - layout
---

# Split SQLAlchemy, alchemy, and storage extension tests

## Objective & Scope Boundary

Mirror `vertebra/extensions/{sqlalchemy,alchemy}/` and split storage tests by host. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py`
- `src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py`
- `src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py`
- `src/py/tests/unit/extensions/test_alchemy_cache_backend.py`
- `src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py`
- `src/py/tests/unit/extensions/test_data_storage_integrations.py`
- `src/py/tests/unit/extensions/sqlalchemy/test_dialects.py`
- `src/py/tests/unit/extensions/sqlalchemy/test_async_adapter.py`
- `src/py/tests/unit/extensions/sqlalchemy/test_types.py`
- `src/py/tests/unit/extensions/sqlalchemy/test_alembic.py`
- `src/py/tests/unit/extensions/sqlalchemy/test_pool.py`
- `src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `test_sqlalchemy_vtb_dialects_and_dbapi.py`: dialect tests to `sqlalchemy/test_dialects.py`, DB-API adapter tests to `test_async_adapter.py`, type tests to `test_types.py`, Alembic tests to `test_alembic.py`.
- The broker-pool half of `test_sqlalchemy_and_sqlspec_broker_proxy.py` goes to `sqlalchemy/test_pool.py`; the file is then empty and deleted.
- SQLAlchemy dialect tests in `test_gcp_adapters_and_sqlalchemy.py` go to `sqlalchemy/test_gcp_dialects.py`.
- `test_alchemy_cache_backend.py` and the alchemy cache tests in `test_extensions_cache_adk_and_events.py` merge into `alchemy/test_cache.py`; that ADK file is then empty and deleted.
- `test_data_storage_integrations.py` splits by host: `alchemy/test_storage.py`, `sqlspec/test_storage.py`, `django/test_storage.py`, and one `test_storage.py` per other host directory it covers.
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Directory suites | `pytest src/py/tests/unit/extensions/sqlalchemy/ src/py/tests/unit/extensions/alchemy/` | Pass with the moved count. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/ src/py/tests/unit/extensions/alchemy/ src/py/tests/unit/extensions/sqlspec/test_storage.py -q --tb=short -n auto
```

## Acceptance Criteria

- The SQLAlchemy, alchemy, and storage grab-bags no longer exist at the `extensions/` root.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
