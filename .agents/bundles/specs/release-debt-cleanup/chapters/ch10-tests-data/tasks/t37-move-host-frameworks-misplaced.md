---
type: Task
id: "ch10-tests-data:t37"
chapter_id: ch10-tests-data
title: "Move host-framework tests and misplaced files"
description: "Move Django, FastAPI, Flask, Starlette, gRPC, APEX, and Litestar tests into mirrored extension directories and relocate three misplaced files out of extensions/."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t36"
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
  - src/py/tests/unit/extensions/test_litestar_ecosystem_security.py
  - src/py/tests/unit/extensions/test_codegen_suite.py
  - src/py/tests/unit/extensions/test_vite_and_docs_portal.py
  - src/py/tests/unit/extensions/test_worker_lanes.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/decisions/adr-005-persistent-object-store-ttl-envelopes.md
  - .agents/bundles/knowledge/domains/extensions/oracle-apex.md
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
  - src/py/tests/unit/extensions/django/__init__.py
  - src/py/tests/unit/extensions/django/test_storage.py
  - src/py/tests/unit/extensions/django/test_cache.py
  - src/py/tests/unit/extensions/django/test_tasks.py
  - src/py/tests/unit/extensions/django/test_orm.py
  - src/py/tests/unit/extensions/django/test_plugin.py
  - src/py/tests/unit/extensions/fastapi/__init__.py
  - src/py/tests/unit/extensions/fastapi/test_plugin.py
  - src/py/tests/unit/extensions/flask/__init__.py
  - src/py/tests/unit/extensions/flask/test_plugin.py
  - src/py/tests/unit/extensions/starlette/__init__.py
  - src/py/tests/unit/extensions/starlette/test_plugin.py
  - src/py/tests/unit/extensions/grpc/__init__.py
  - src/py/tests/unit/extensions/grpc/test_routes.py
  - src/py/tests/unit/extensions/apex/__init__.py
  - src/py/tests/unit/extensions/apex/test_apex.py
  - src/py/tests/unit/extensions/litestar/__init__.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
  - src/py/tests/unit/extensions/litestar/test_autowire.py
  - src/py/tests/unit/extensions/litestar/test_frontend.py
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
  - src/py/tests/unit/extensions/django/
  - src/py/tests/unit/extensions/fastapi/
  - src/py/tests/unit/extensions/flask/
  - src/py/tests/unit/extensions/starlette/
  - src/py/tests/unit/extensions/grpc/
  - src/py/tests/unit/extensions/apex/
  - src/py/tests/unit/extensions/litestar/
  - src/py/tests/unit/build/codegen/test_codegen_suite.py
  - src/py/tests/unit/framework/test_vite_and_docs_portal.py
  - src/py/tests/unit/server/test_lanes.py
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
last_verified_commit: 77fe92be
last_reviewed_commit: bc69d87d
verification_evidence: "Host-framework suites and 3 misplaced files moved to mirrored packages; 9187 collected, 546 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 77fe92be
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
  - extensions
  - layout
---

# Move host-framework tests and misplaced files

## Objective & Scope Boundary

Move Django, FastAPI, Flask, Starlette, gRPC, APEX, and Litestar extension tests into mirrored package directories with `__init__.py` files, and relocate three misplaced test files out of `unit/extensions/` into `build/codegen/`, `framework/`, and `server/`. This task follows the chapter rules[^chapter-spec] and the root spec[^root-spec].

## Bounded Read Manifest

- All 16 source extension test files listed in `files:`
- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`[^test-matrix]
- `.agents/bundles/knowledge/decisions/adr-005-persistent-object-store-ttl-envelopes.md`
- `.agents/bundles/knowledge/domains/extensions/oracle-apex.md`

## Contracts & Edge Cases

- Ensure empty `__init__.py` exists in all seven host-framework directories (`extensions/{django,fastapi,flask,starlette,grpc,apex,litestar}/__init__.py`; `django/__init__.py` already exists from `t36`) so pytest never shadows `django`, `flask`, or `litestar` on `sys.path`.
- `test_<host>_plugin.py` -> `<host>/test_plugin.py` for FastAPI, Flask, and Starlette.
- Split `test_django_plugin.py` by module: `test_django_storage_*` appends to `django/test_storage.py` (created in `t36`), `test_django_cache_*` -> `django/test_cache.py`, task tests -> `django/test_tasks.py`, ORM/DB tests -> `django/test_orm.py`, remainder -> `django/test_plugin.py`.
- `test_grpc_service.py` -> `grpc/test_routes.py`; `test_oracle_apex.py` -> `apex/test_apex.py`.
- Litestar files map 1:1 to their modules: `test_litestar_plugin.py` -> `litestar/test_plugin.py`, `test_litestar_ecosystem_autowire.py` -> `litestar/test_autowire.py`, `test_litestar_ecosystem_frontend.py` -> `litestar/test_frontend.py`, `test_litestar_ecosystem_email.py` -> `litestar/test_email.py`, `test_litestar_ecosystem_mcp.py` -> `litestar/test_mcp.py`, `test_litestar_ecosystem_queues.py` -> `litestar/test_queues.py`, `test_litestar_ecosystem_security.py` -> `litestar/test_security.py`.
- Misplaced files leave `extensions/`:
  - `test_codegen_suite.py` -> `src/py/tests/unit/build/codegen/test_codegen_suite.py` with empty `src/py/tests/unit/build/codegen/__init__.py` (`ch11-tests-core:t19` moves the rest of `unit/codegen/` beside it).
  - `test_vite_and_docs_portal.py` -> `src/py/tests/unit/framework/test_vite_and_docs_portal.py`.
  - `test_worker_lanes.py` -> `src/py/tests/unit/server/test_lanes.py`.
- Move test functions verbatim and update every reference (`git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'`), including `polyglot-test-matrix.md`[^test-matrix], `adr-005`, and `oracle-apex.md`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Count preserved | `pytest src/py/tests/unit/extensions src/py/tests/unit/build/codegen/test_codegen_suite.py src/py/tests/unit/framework/test_vite_and_docs_portal.py src/py/tests/unit/server/test_lanes.py --collect-only -q \| tail -1` before vs after | Equal. |
| Suites pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/django src/py/tests/unit/extensions/fastapi src/py/tests/unit/extensions/flask src/py/tests/unit/extensions/starlette src/py/tests/unit/extensions/grpc src/py/tests/unit/extensions/apex src/py/tests/unit/extensions/litestar src/py/tests/unit/build/codegen/test_codegen_suite.py src/py/tests/unit/framework/test_vite_and_docs_portal.py src/py/tests/unit/server/test_lanes.py -q --tb=short -n auto
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- All seven host-framework directories exist with `__init__.py` and mirrored test files.
- Only `test_import_boundaries.py` remains directly under `src/py/tests/unit/extensions/`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix with cited test source paths.
