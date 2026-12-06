---
type: Task
id: "ch06-host-frameworks:t20"
chapter_id: ch06-host-frameworks
title: "Split _web/asgi_starlette.py by concern"
description: "Pure move of the shared Starlette and FastAPI helpers into _web/state.py, _web/offload.py, _web/vite.py, and _web/docs.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t03"
  - "ch06-host-frameworks:t06"
read_set:
  - "src/py/vertebra/extensions/_web/asgi_starlette.py"
files:
  - src/py/vertebra/extensions/_web/asgi_starlette.py
  - src/py/vertebra/extensions/_web/state.py
  - src/py/vertebra/extensions/_web/offload.py
  - src/py/vertebra/extensions/_web/vite.py
  - src/py/vertebra/extensions/_web/docs.py
  - src/py/vertebra/extensions/starlette/plugin.py
  - src/py/vertebra/extensions/fastapi/plugin.py
  - src/py/vertebra/extensions/starlette/vite.py
  - src/py/vertebra/extensions/starlette/__init__.py
  - src/py/vertebra/extensions/fastapi/__init__.py
tests:
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_vite_and_docs_portal.py
estimated_loc: 560
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: d4440eeb
last_reviewed_commit: null
verification_evidence: "_web/asgi_starlette.py split into state/offload/vite/docs and deleted (0 refs), 281 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: d4440eeb
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md
    title: "Scout audit: Host-Framework Extensions"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec requirements R1-R9 and Owner Approval Register"
tags:
  - cleanup
  - file-split
  - starlette
  - fastapi
---

# Split _web/asgi_starlette.py by concern

## Objective & Scope Boundary

`_web/asgi_starlette.py` mixes app state, offload extraction, Vite, and docs helpers, and its module docstring no longer matches [^scout]. Split it and delete the old file.

| New module | Symbols |
| --- | --- |
| `_web/state.py` | `ensure_app_state`, `set_state_item`, `get_state_item`, `set_app_state_attr`, `attach_state_channels`, `attach_state_storage`, `join_mount_path` |
| `_web/offload.py` | `OffloadToggles` (from t03), `mount_has_wrapped_middleware`, `_has_static_blocking_middleware`, `_walk_asgi_static_mounts`, `extract_asgi_static_mounts`, `build_openapi_offload_spec`, `extract_asgi_openapi_spec`, `offload_asgi_middlewares`, `has_non_offloadable_asgi_middleware` |
| `_web/vite.py` | `BaseViteExtension` |
| `_web/docs.py` | `mount_starlette_docs_routes` |

## Bounded Read Manifest

- `_web/asgi_starlette.py` (full file).
- `git grep -n 'asgi_starlette' -- src/py` for every importer.

## Contracts & Edge Cases

- `_web` is private, so no aliases stay behind. Every importer moves to the new path in this task, including any test imports.
- Each new module gets a one-line docstring that matches its contents.
- `fastapi` modules still must not import `vertebra.extensions.starlette`.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Starlette and FastAPI plugin suites | listed files | Pass with only import-path edits |
| Docs portal and Vite helpers | `test_vite_and_docs_portal.py` | Passes unchanged |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py src/py/tests/unit/extensions/test_vite_and_docs_portal.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

`git grep -n 'asgi_starlette' -- src/py` returns nothing.

## Acceptance Criteria

- `_web/asgi_starlette.py` is deleted.
- No logic change.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
