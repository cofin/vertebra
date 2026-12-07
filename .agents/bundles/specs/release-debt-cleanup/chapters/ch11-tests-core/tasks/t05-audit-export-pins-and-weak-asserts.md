---
type: Task
id: "ch11-tests-core:t05"
chapter_id: ch11-tests-core
title: "Cut enumerated export pins, weak asserts, and embedder pins"
description: "Delete 19 whole low-signal tests and 12 embedded export-pin or weak-assert blocks across 24 concrete test files, including the three Google embedder pin cuts."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch11-tests-core:t01"
  - "ch11-tests-core:t02"
  - "ch11-tests-core:t03"
read_set:
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
  - src/py/tests/unit/agent/test_mcp_event_binding.py
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/agent/test_workflow_store.py
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
  - src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/cli/test_cli_banner.py
  - src/py/tests/unit/embeddings/test_google_embedders.py
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/framework/test_dev_middleware.py
  - src/py/tests/unit/framework/test_di_context.py
  - src/py/tests/unit/framework/test_di_provider.py
  - src/py/tests/unit/framework/test_inertia_middleware.py
  - src/py/tests/unit/framework/test_ssr.py
  - src/py/tests/unit/framework/test_typing.py
  - src/py/tests/unit/framework/test_vite.py
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/storage/test_gcs_token_refresh.py
  - src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
  - src/py/tests/unit/test_utils_init.py
  - src/py/tests/unit/test_utils_json.py
  - .agents/skills/review-core/references/test-strength.md
files:
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
  - src/py/tests/unit/agent/test_mcp_event_binding.py
  - src/py/tests/unit/agent/test_core_and_observability.py
  - src/py/tests/unit/agent/test_workflow_store.py
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
  - src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/cli/test_cli_banner.py
  - src/py/tests/unit/embeddings/test_google_embedders.py
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/framework/test_dev_middleware.py
  - src/py/tests/unit/framework/test_di_context.py
  - src/py/tests/unit/framework/test_di_provider.py
  - src/py/tests/unit/framework/test_inertia_middleware.py
  - src/py/tests/unit/framework/test_ssr.py
  - src/py/tests/unit/framework/test_typing.py
  - src/py/tests/unit/framework/test_vite.py
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/storage/test_gcs_token_refresh.py
  - src/py/tests/unit/storage/test_storage_arrow_and_streaming.py
  - src/py/tests/unit/test_utils_init.py
  - src/py/tests/unit/test_utils_json.py
tests:
  - src/py/tests/unit/agent/
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/cli/test_cli_banner.py
  - src/py/tests/unit/embeddings/test_google_embedders.py
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/framework/
  - src/py/tests/unit/server/
  - src/py/tests/unit/storage/
  - src/py/tests/unit/test_utils_init.py
  - src/py/tests/unit/test_utils_json.py
estimated_loc: 280
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T08:15:41Z"
last_verified_commit: e43efc78
last_reviewed_commit: 5883c08c
verification_evidence: "Fast Chapter Gate green (ruff, strict mypy 442/442 files, 15,999 collected, 374 passed, review_setup validate)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T08:29:44Z"
commit: e43efc78
sources:
  - id: scout-tests-other
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md
    title: "Scout audit: Core, Agent, and Integration Tests"
  - id: test-strength
    resource: .agents/skills/review-core/references/test-strength.md
    title: "Strong and weak test criteria and canonical test layout"
tags:
  - tests
  - tombstones
  - test-signal
---

# Cut enumerated export pins, weak asserts, and embedder pins

## Objective & Scope Boundary

Cut the exact 19 whole low-signal tests and 12 embedded export-pin or weak-assert line ranges identified across 24 unit test files, including the Google embedder pin lines [^scout-tests-other] [^test-strength]. No blind directory sweep and no edits under `src/py/tests/integration/`.

Class: `equivalent`.

## Bounded Read Manifest

- The 24 concrete test files listed in `files:` at the exact line ranges enumerated below.
- `.agents/skills/review-core/references/test-strength.md` [^test-strength].

## Contracts & Edge Cases

- Whole-test deletions (19 tests across 16 files):
  - `src/py/tests/unit/agent/test_mcp_core_and_plugin.py:183-196, 1780-1784`
  - `src/py/tests/unit/agent/test_mcp_event_binding.py:218-222`
  - `src/py/tests/unit/agent/test_core_and_observability.py:2794-2818`
  - `src/py/tests/unit/agent/test_workflow_store.py:235-238`
  - `src/py/tests/unit/build/test_packaging_and_pgo.py:355-363`
  - `src/py/tests/unit/cli/test_cli_banner.py:332-342`
  - `src/py/tests/unit/framework/test_dev_middleware.py:27-29`
  - `src/py/tests/unit/framework/test_di_context.py:82-135`
  - `src/py/tests/unit/framework/test_inertia_middleware.py:486-489`
  - `src/py/tests/unit/framework/test_ssr.py:96-98`
  - `src/py/tests/unit/framework/test_typing.py:58-59, 92-105, 123-147`
  - `src/py/tests/unit/framework/test_vite.py:312-314`
  - `src/py/tests/unit/server/test_litestar_direct_fastpath.py:1299-1317`
  - `src/py/tests/unit/server/test_runner.py:142-153`
  - `src/py/tests/unit/storage/test_storage_arrow_and_streaming.py:1550-1559`
  - `src/py/tests/unit/test_utils_init.py:134-144`
- Embedded line cuts (12 files; keep surrounding behavior assertions intact):
  - `src/py/tests/unit/agent/test_core_and_observability.py:2148-2149`
  - `src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py:451-452`
  - `src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py:272`
  - `src/py/tests/unit/agent/test_runtime_and_workflows.py:2450`
  - `src/py/tests/unit/build/test_packaging_and_pgo.py:524`
  - `src/py/tests/unit/embeddings/test_google_embedders.py:88-95, 415-418, 721-722`
  - `src/py/tests/unit/ffi/test_ffi.py:234`
  - `src/py/tests/unit/framework/test_di_provider.py:278, 383`
  - `src/py/tests/unit/framework/test_typing.py:186-188`
  - `src/py/tests/unit/server/test_litestar_direct_fastpath.py:1191, 1248-1249, 1266-1267`
  - `src/py/tests/unit/storage/test_gcs_token_refresh.py:1016-1025, 1311-1316`
  - `src/py/tests/unit/test_utils_json.py:190-191`
- Explicit high-signal keep list (never delete):
  - `is not None` lines followed by attribute/field reads that narrow types for mypy.
  - Package-level export identity checks that remain the sole test for documented top-level exports (for example PA-18 public names).
  - `importorskip`, `skipif`, `test_freethreaded_gil.py` thread tests, `test_import_map.py` parity tests, `docs/test_examples.py`, conformance apps, subprocess import-isolation tests, `unit/test_import_boundaries.py`, and `unit/test_conftest_shm_cleanup.py`.
- If an earlier chapter (ch01, ch02, ch07) shifted line numbers or already deleted a listed target, match by test/assertion content and skip targets already removed.
- Drop imports that become unused after cuts.

## Test Matrix

| Area | Expectation |
| --- | --- |
| All 24 edited files | Pass; collected count drops only by the 19 deleted tests (minus any already removed by ch01-ch07). |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit && uv run --no-sync ruff format --check src/py/tests/unit
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_mcp_event_binding.py src/py/tests/unit/agent/test_core_and_observability.py src/py/tests/unit/agent/test_workflow_store.py src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_mcp_skills_and_ui_extensions.py src/py/tests/unit/agent/test_runtime_and_workflows.py src/py/tests/unit/build/test_packaging_and_pgo.py src/py/tests/unit/cli/test_cli_banner.py src/py/tests/unit/embeddings/test_google_embedders.py src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/framework/test_dev_middleware.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_di_provider.py src/py/tests/unit/framework/test_inertia_middleware.py src/py/tests/unit/framework/test_ssr.py src/py/tests/unit/framework/test_typing.py src/py/tests/unit/framework/test_vite.py src/py/tests/unit/server/test_litestar_direct_fastpath.py src/py/tests/unit/server/test_runner.py src/py/tests/unit/storage/test_gcs_token_refresh.py src/py/tests/unit/storage/test_storage_arrow_and_streaming.py src/py/tests/unit/test_utils_init.py src/py/tests/unit/test_utils_json.py -n auto -q --tb=short
```

## Acceptance Criteria

- All 19 listed whole tests and 12 embedded pin/weak-assert blocks are removed (or noted as already gone from earlier chapters).
- No file outside the 24 listed files is modified, and no remaining test has zero assertions.

[^scout-tests-other]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-other.md` — Scout audit: Core, Agent, and Integration Tests.
[^test-strength]: `.agents/skills/review-core/references/test-strength.md` — Strong and weak test criteria and canonical test layout.
