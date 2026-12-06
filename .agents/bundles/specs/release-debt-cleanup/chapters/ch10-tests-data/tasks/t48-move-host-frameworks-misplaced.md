---
type: Task
id: "ch10-tests-data:t48"
chapter_id: ch10-tests-data
title: "Move host-framework tests and misplaced files"
description: "Move each host-framework plugin suite into its own directory and relocate codegen, Vite, and worker-lanes tests."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t47"
read_set:
  - src/py/tests/unit/extensions/test_django_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_grpc_service.py
  - src/py/tests/unit/extensions/test_oracle_apex.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_autowire.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_email.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_frontend.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_django_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_grpc_service.py
  - src/py/tests/unit/extensions/test_oracle_apex.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_autowire.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_email.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_frontend.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_security.py
  - src/py/tests/unit/extensions/test_codegen_suite.py
  - src/py/tests/unit/extensions/test_vite_and_docs_portal.py
  - src/py/tests/unit/extensions/test_worker_lanes.py
  - src/py/tests/unit/extensions/django/test_cache.py
  - src/py/tests/unit/extensions/django/test_tasks.py
  - src/py/tests/unit/extensions/django/test_orm.py
  - src/py/tests/unit/extensions/django/test_plugin.py
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
  - src/py/tests/unit/extensions/flask/test_plugin.py
  - src/py/tests/unit/extensions/starlette/test_plugin.py
  - src/py/tests/unit/extensions/grpc/test_routes.py
  - src/py/tests/unit/extensions/apex/test_apex.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
  - src/py/tests/unit/extensions/litestar/test_email.py
  - src/py/tests/unit/extensions/litestar/test_mcp.py
  - src/py/tests/unit/extensions/litestar/test_queues.py
  - src/py/tests/unit/extensions/litestar/test_security.py
  - src/py/tests/unit/build/codegen/__init__.py
  - src/py/tests/unit/build/codegen/test_codegen_suite.py
  - src/py/tests/unit/framework/test_vite_and_docs_portal.py
  - src/py/tests/unit/server/test_lanes.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/decisions/adr-005-persistent-object-store-ttl-envelopes.md
  - .agents/bundles/knowledge/domains/extensions/oracle-apex.md
tests:
  - src/py/tests/unit/extensions/test_django_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_grpc_service.py
  - src/py/tests/unit/extensions/test_oracle_apex.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_autowire.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_email.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_frontend.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_security.py
  - src/py/tests/unit/extensions/test_codegen_suite.py
  - src/py/tests/unit/extensions/test_vite_and_docs_portal.py
  - src/py/tests/unit/extensions/test_worker_lanes.py
  - src/py/tests/unit/extensions/django/test_cache.py
  - src/py/tests/unit/extensions/django/test_tasks.py
  - src/py/tests/unit/extensions/django/test_orm.py
  - src/py/tests/unit/extensions/django/test_plugin.py
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
  - src/py/tests/unit/extensions/flask/test_plugin.py
  - src/py/tests/unit/extensions/starlette/test_plugin.py
  - src/py/tests/unit/extensions/grpc/test_routes.py
  - src/py/tests/unit/extensions/apex/test_apex.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
  - src/py/tests/unit/extensions/litestar/test_email.py
  - src/py/tests/unit/extensions/litestar/test_mcp.py
  - src/py/tests/unit/extensions/litestar/test_queues.py
  - src/py/tests/unit/extensions/litestar/test_security.py
  - src/py/tests/unit/build/codegen/test_codegen_suite.py
  - src/py/tests/unit/framework/test_vite_and_docs_portal.py
  - src/py/tests/unit/server/test_lanes.py
estimated_loc: 9000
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
  - extensions
  - layout
---

# Move host-framework tests and misplaced files

## Objective & Scope Boundary

Give every host framework a test directory and move tests that do not test extensions code out of `extensions/`. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_django_plugin.py`
- `src/py/tests/unit/extensions/test_fastapi_plugin.py`
- `src/py/tests/unit/extensions/test_flask_plugin.py`
- `src/py/tests/unit/extensions/test_starlette_plugin.py`
- `src/py/tests/unit/extensions/test_grpc_service.py`
- `src/py/tests/unit/extensions/test_oracle_apex.py`
- `src/py/tests/unit/extensions/test_litestar_plugin.py`
- `src/py/tests/unit/extensions/test_litestar_ecosystem_autowire.py`
- `src/py/tests/unit/extensions/test_litestar_ecosystem_email.py`
- `src/py/tests/unit/extensions/test_litestar_ecosystem_frontend.py`
- `src/py/tests/unit/extensions/test_litestar_ecosystem_mcp.py`
- `src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `test_<host>_plugin.py` becomes `<host>/test_plugin.py` for FastAPI, Flask, and Starlette. Django splits by module: `test_django_storage_*` joins `django/test_storage.py`, `test_django_cache_*` goes to `django/test_cache.py`, task tests to `django/test_tasks.py`, ORM and DB tests to `django/test_orm.py`, the rest to `django/test_plugin.py`.
- `test_grpc_service.py` becomes `grpc/test_routes.py`; `test_oracle_apex.py` becomes `apex/test_apex.py`.
- `test_litestar_plugin.py`, `test_litestar_ecosystem_autowire.py`, and `test_litestar_ecosystem_frontend.py` merge into `litestar/test_plugin.py`; the email, MCP, queues, and security files become `litestar/test_<name>.py`.
- Misplaced files leave `extensions/`: `test_codegen_suite.py` to `src/py/tests/unit/build/codegen/test_codegen_suite.py`, with an empty `src/py/tests/unit/build/codegen/__init__.py`, because it tests `vertebra.build.codegen` and ch11 `t19` moves the rest of `unit/codegen/` to the same directory; `test_vite_and_docs_portal.py` to `src/py/tests/unit/framework/test_vite_and_docs_portal.py`, `test_worker_lanes.py` to `src/py/tests/unit/server/test_lanes.py`. ch11 appends to these files and never recreates them.
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Extensions root | `ls src/py/tests/unit/extensions/test_*.py` | Only `test_import_boundaries.py`. |
| Counts | Collect-only over `src/py/tests/unit` | Total unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/extensions/django src/py/tests/unit/extensions/flask src/py/tests/unit/extensions/litestar/ src/py/tests/unit/server/test_lanes.py src/py/tests/unit/build/codegen/test_codegen_suite.py -q --tb=short -n auto
```

## Acceptance Criteria

- Every extension test file sits in a directory that mirrors its source package.
- The three misplaced files live under `build/codegen/`, `framework/`, and `server/`.
- `git grep -n 'unit/codegen/test_codegen_suite'` returns nothing.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
