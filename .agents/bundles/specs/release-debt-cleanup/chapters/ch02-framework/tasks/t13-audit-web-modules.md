---
type: Task
id: "ch02-framework:t13"
chapter_id: ch02-framework
title: "Audit and cut openapi, stores, vite, dev, htmx, and inertia"
description: "Audit openapi.py, stores.py, vite.py, dev.py, htmx.py, and inertia/__init__.py, which the scout did not open, and apply equivalent R1-R4 cuts within the chapter keep list."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/openapi.py"
  - "src/py/vertebra/framework/stores.py"
  - "src/py/vertebra/framework/vite.py"
  - "src/py/vertebra/framework/dev.py"
  - "src/py/vertebra/framework/htmx.py"
  - "src/py/vertebra/framework/inertia/__init__.py"
files:
  - src/py/vertebra/framework/openapi.py
  - src/py/vertebra/framework/stores.py
  - src/py/vertebra/framework/vite.py
  - src/py/vertebra/framework/dev.py
  - src/py/vertebra/framework/htmx.py
  - src/py/vertebra/framework/inertia/__init__.py
tests:
  - src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py
  - src/py/tests/unit/framework/test_cache_store.py
  - src/py/tests/unit/framework/test_vite.py
  - src/py/tests/unit/framework/test_dev_middleware.py
  - src/py/tests/unit/framework/test_inertia_middleware.py
estimated_loc: 250
plan_revision: 1
plan_commit: 83450587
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
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and requirements R1-R9"
tags:
  - framework
  - frontend
  - audit
---

# Audit and cut openapi, stores, vite, dev, htmx, and inertia

## Objective & Scope Boundary

Class `equivalent` only [^scout-framework]. Look for:

- R1: `isinstance`, `hasattr`, `getattr` with default, and `callable` on values our code or our stubs type; `Any` on our own types.
- R2: `except Exception` and `suppress(Exception)` around our own code that is not cleanup, a user-callback boundary, or a fail-closed auth path.
- R3: sync and async twins and near-verbatim copies; share only members that perform no I/O.
- R4: private symbols with no caller (prove with `git grep -n -F` plus `__all__`, docs, and dynamic dispatch).
- Single-class module helpers that should become private methods.
- The `stores.py` Redis and Valkey store twin: merge only members that perform no I/O, as in `t06`.

Apply only equivalent cuts. List every public-change candidate in the commit message for a new register row; do not apply it.

## Bounded Read Manifest

- Files in `read_set`
- `git grep -n` for each candidate dead symbol across `src/py`, `docs`, and `__all__`

## Contracts & Edge Cases

- `inertia/__init__.py` reads `request.query_string`, `query`, and `raw_query` and may receive host-framework requests. Keep those probes unless every caller passes the native `Request`; record the finding.
- OpenAPI schema generation walks user types; reflection over user annotations stays.
- Vite manifest JSON and dev-server responses are external input; their checks stay.

## Test Matrix

| Case | Test |
| --- | --- |
| OpenAPI and AsyncAPI documents unchanged | `test_openapi_asyncapi_plugins.py` |
| Store get, set, expire on each backend | `test_cache_store.py` |
| Vite manifest and dev proxy | `test_vite.py`, `test_dev_middleware.py` |
| Inertia responses and HTMX headers | `test_inertia_middleware.py` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py src/py/tests/unit/framework/test_cache_store.py src/py/tests/unit/framework/test_vite.py src/py/tests/unit/framework/test_dev_middleware.py src/py/tests/unit/framework/test_inertia_middleware.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- Each file has been read in full and every R1-R4 hit is either cut or kept with a reason in the commit message.
- No public signature changes.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and requirements R1-R9.
