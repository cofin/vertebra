---
type: Task
id: "ch10-tests-data:t36"
chapter_id: ch10-tests-data
title: "Split SQLAlchemy, alchemy, storage, GCP, and drop-in tests"
description: "Split SQLAlchemy, alchemy, and storage extension tests into mirrored directories and dissolve the remaining GCP and drop-in test files."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t35"
read_set:
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - .agents/bundles/research/upstream-sqlspec-direct-arrow-write.md
  - .agents/bundles/product/product-guidelines.md
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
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
  - src/py/tests/unit/extensions/alchemy/test_exports.py
  - src/py/tests/unit/extensions/sqlspec/test_storage.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/django/__init__.py
  - src/py/tests/unit/extensions/django/test_storage.py
  - src/py/tests/unit/db/adapters/bigquery/test_tools.py
  - src/py/tests/unit/db/adapters/spanner/test_tools.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - .agents/bundles/research/upstream-sqlspec-direct-arrow-write.md
  - .agents/bundles/product/product-guidelines.md
tests:
  - src/py/tests/unit/extensions/sqlalchemy/
  - src/py/tests/unit/extensions/alchemy/
  - src/py/tests/unit/extensions/sqlspec/
  - src/py/tests/unit/extensions/django/test_storage.py
  - src/py/tests/unit/db/adapters/bigquery/
  - src/py/tests/unit/db/adapters/spanner/
estimated_loc: 2200
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 94421fea
last_reviewed_commit: bc69d87d
verification_evidence: "SQLAlchemy, alchemy, storage, and GCP suites split into mirrored packages; 9187 collected, 2731 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 94421fea
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix with cited test source paths"
tags:
  - tests
  - sqlalchemy
  - alchemy
  - layout
---

# Split SQLAlchemy, alchemy, storage, GCP, and drop-in tests

## Objective & Scope Boundary

Split SQLAlchemy, alchemy, and storage integration tests into `extensions/{sqlalchemy,alchemy,sqlspec,django}/`, and dissolve the remaining contents of `test_gcp_adapters_and_sqlalchemy.py` and `test_drop_in_names_and_generics.py`. This task follows the chapter rules[^chapter-spec] and the root spec[^root-spec].

## Bounded Read Manifest

- All source extension files listed in `files:`
- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`[^test-matrix]
- `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md`
- `.agents/bundles/research/upstream-sqlspec-direct-arrow-write.md`
- `.agents/bundles/product/product-guidelines.md`

## Contracts & Edge Cases

- Create empty `__init__.py` in `extensions/sqlalchemy/`, `extensions/alchemy/`, and `extensions/django/`.
- `test_sqlalchemy_vtb_dialects_and_dbapi.py` -> `sqlalchemy/test_dialects.py`, `sqlalchemy/test_async_adapter.py`, `sqlalchemy/test_types.py`, `sqlalchemy/test_alembic.py`.
- Move the broker-pool half of `test_sqlalchemy_and_sqlspec_broker_proxy.py` to `sqlalchemy/test_pool.py` and delete the emptied file.
- Merge `test_alchemy_cache_backend.py` and the alchemy cache remainder of `test_extensions_cache_adk_and_events.py` into `alchemy/test_cache.py` and delete the emptied ADK file.
- Split `test_data_storage_integrations.py` by host: `alchemy/test_storage.py`, `sqlspec/test_storage.py`, `django/test_storage.py`, and one `test_storage.py` per other host directory it covers.
- Dissolve `test_gcp_adapters_and_sqlalchemy.py`: SQLAlchemy dialect tests -> `sqlalchemy/test_gcp_dialects.py`; agent/provider tool tests importing `vertebra.db.adapters.<engine>.tools` -> `db/adapters/{bigquery,spanner}/test_tools.py`; remaining `test_bigquery_*` and `test_spanner_*` -> `sqlspec/adapters/test_{bigquery,spanner}.py`. If an agent-tool test imports only `vertebra.agent`, note it in the commit message for ch11 without creating files under `tests/unit/agent/`.
- Dissolve `test_drop_in_names_and_generics.py`: alchemy and advanced-alchemy name tests -> `alchemy/test_exports.py`; cloud-auth tests -> engine `test_config.py` files.
- Move test functions verbatim and update every reference (`git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'`), including `polyglot-test-matrix.md`[^test-matrix], `sqlspec-alchemy-and-dialects.md`, `upstream-sqlspec-direct-arrow-write.md`, and `product-guidelines.md`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Count preserved | `pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q \| tail -1` before vs after | Equal. |
| Suites pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy src/py/tests/unit/extensions/alchemy src/py/tests/unit/extensions/sqlspec src/py/tests/unit/extensions/django/test_storage.py src/py/tests/unit/db/adapters/bigquery src/py/tests/unit/db/adapters/spanner -q --tb=short -n auto
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- SQLAlchemy and alchemy suites live in mirrored directories with `__init__.py` present.
- `test_gcp_adapters_and_sqlalchemy.py`, `test_drop_in_names_and_generics.py`, `test_data_storage_integrations.py`, and `test_extensions_cache_adk_and_events.py` are dissolved with zero lost tests.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix with cited test source paths.
