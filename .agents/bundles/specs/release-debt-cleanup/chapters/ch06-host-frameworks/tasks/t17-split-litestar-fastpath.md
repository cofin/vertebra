---
type: Task
id: "ch06-host-frameworks:t17"
chapter_id: ch06-host-frameworks
title: "Split litestar/fastpath.py into private modules"
description: "Pure move of Litestar handler introspection, direct signature plan, and response serialization out of litestar/fastpath.py into _handlers.py, _direct_plan.py, and _responses.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch06-host-frameworks:t02"
  - "ch06-host-frameworks:t04"
read_set:
  - "src/py/vertebra/extensions/litestar/fastpath.py"
files:
  - src/py/vertebra/extensions/litestar/fastpath.py
  - src/py/vertebra/extensions/litestar/_handlers.py
  - src/py/vertebra/extensions/litestar/_direct_plan.py
  - src/py/vertebra/extensions/litestar/_responses.py
tests:
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
  - src/py/tests/unit/server/test_litestar_rust_offload.py
  - src/py/tests/unit/server/test_litestar_routing_acceleration.py
estimated_loc: 900
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T12:00:00Z"
last_verified_commit: e9890f7e
last_reviewed_commit: null
verification_evidence: "litestar/fastpath.py split into _handlers/_direct_plan/_responses (fastpath.py 492L <500), 111 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T12:00:00Z"
commit: e9890f7e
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
  - litestar
---

# Split litestar/fastpath.py into private modules

## Objective & Scope Boundary

Split `litestar/fastpath.py` (1,293 lines) along the scout seams [^scout]. This is a pure move with import updates only.

| New module | Symbols moved |
| --- | --- |
| `litestar/_handlers.py` | `_has_lifecycle_hook` through `_handler_has_custom_response_metadata`, plus `_iter_app_plugins`, `_get_default_litestar_codecs`, `_DEFAULT_CODECS_LOCK`, `_callable_identity`, `_has_custom_litestar_app_codecs` |
| `litestar/_direct_plan.py` | `_extract_json_body_annotation` through `_execute_direct_signature_plan`, plus `_RESERVED_CONNECTION_KWARGS` and `_CUSTOM_RESPONSE_RETURN_NAMES` |
| `litestar/_responses.py` | `_serialize_litestar_response`, `_close_scope_upload_files`, `_offload_sse_response`, `_ensure_content_length_header`, `_can_pathsend_file_response` |

`fastpath.py` keeps `CompiledRoute`, `FastPath`, `preseed_scope_body`, `compile_fastpath_routes`, `dispatch_handler_direct`, `_compile_routes_from_table`, and the `ASGIResponse`/`ScopeState` binding.

Out of scope: the `_get_handler_*` helpers in `litestar/offload.py`. They stay in `offload.py`; t21 removes them from `offload.__all__`.

## Bounded Read Manifest

- `litestar/fastpath.py` (full file).
- `git grep -n 'litestar.fastpath import' -- src/py` for importers.

## Contracts & Edge Cases

- Names keep their leading underscore inside the new private modules. Drop the underscore only where a name is imported across modules, and update the importer in the same commit.
- `fastpath.__all__` is unchanged.
- Tests that import moved private names update their import path.
- No function-local imports. Use `TYPE_CHECKING` for type-only cycles.

## Test Matrix

| Case | Test file | Expectation |
| --- | --- | --- |
| Whole Litestar suite | listed files | Passes with only import-path edits |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_litestar_plugin.py src/py/tests/unit/server/test_litestar_direct_fastpath.py src/py/tests/unit/server/test_litestar_rust_offload.py src/py/tests/unit/server/test_litestar_routing_acceleration.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions src/py/tests/unit/extensions src/py/tests/unit/server
```

`wc -l src/py/vertebra/extensions/litestar/fastpath.py` reports under 500 lines.

## Acceptance Criteria

- No logic change in the diff beyond imports and renames.
- `litestar/fastpath.py` is under 500 lines.

Provenance: [^root-spec].

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-host-frameworks.md` — Scout audit: Host-Framework Extensions.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec requirements R1-R9 and Owner Approval Register.
