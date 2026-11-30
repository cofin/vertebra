---
type: Task
id: "ch01-vertebra-app-plugins-and-cli:t12"
chapter_id: ch01-vertebra-app-plugins-and-cli
title: "Migrate Remaining Unit and Integration Tests to Vertebra"
description: "Replace remaining App imports and instantiations with Vertebra across the 28 remaining unit and integration test files."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch01-vertebra-app-plugins-and-cli:t02"
read_set:
  - "src/py/tests/unit/framework/test_typing.py:1-60"
  - "src/py/tests/unit/server/test_runner.py:1-60"
  - "src/py/tests/integration/server/conftest.py:1-60"
files: []
tests:
  - src/py/tests/integration/agent/a2a_conformance_app.py
  - src/py/tests/integration/agent/mcp_conformance_app.py
  - src/py/tests/integration/server/conftest.py
  - src/py/tests/integration/server/test_a2a_grpc_ingress.py
  - src/py/tests/integration/server/test_realtime_ingress.py
  - src/py/tests/unit/agent/test_runtime_and_workflows.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/cli/test_ai_cli.py
  - src/py/tests/unit/cli/test_cli_js.py
  - src/py/tests/unit/cli/test_mcp_cli.py
  - src/py/tests/unit/cli/test_realtime_offload.py
  - src/py/tests/unit/codegen/test_codegen_manifest.py
  - src/py/tests/unit/codegen/test_codegen_typescript.py
  - src/py/tests/unit/codegen/test_codegen_valibot.py
  - src/py/tests/unit/codegen/test_codegen_zod.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_vite_and_docs_portal.py
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/framework/test_dev_middleware.py
  - src/py/tests/unit/framework/test_hmr_routing.py
  - src/py/tests/unit/framework/test_orchestrator.py
  - src/py/tests/unit/framework/test_typing.py
  - src/py/tests/unit/framework/test_wasm_static_assets.py
  - src/py/tests/unit/server/test_asgi_sse.py
  - src/py/tests/unit/server/test_discovery_documents.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
  - src/py/tests/unit/test_utils_init.py
estimated_loc: 145
plan_revision: 2
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:02:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: vtb-app
    resource: src/py/vertebra/framework/_app.py::App
    title: "Application container rename scope"
tags:
  - tests
  - vertebra-app
commit: 713518f2
---

# t12: Migrate Remaining Unit and Integration Tests to Vertebra

## Objective & Scope Boundary

Complete the mechanical `App` -> `Vertebra` import and instantiation migration across the 28 remaining unit and integration test files not owned by `t02`–`t11` or `t13`–`t16`.

Out of scope: modifying test behavior beyond the `App` -> `Vertebra` rename, or editing files owned by other tasks.

## Bounded Read Manifest

- `src/py/tests/unit/framework/test_typing.py:1-60`
- `src/py/tests/unit/server/test_runner.py:1-60`
- `src/py/tests/integration/server/conftest.py:1-60`
- Use `git grep -n -E '\bApp\b'` on the listed 28 test files to inspect every line before editing.

## Contracts & Edge Cases

- Replace `from vertebra import App`, `from vertebra.framework import App`, `from vertebra.framework._app import App`, and `App(...)` calls with `Vertebra`.
- Preserve unrelated identifiers containing `App` (for example `AppAssociations`, `AsgiMCPApp`, `WsgiMCPApp`, `Starlette`, or React component names like `"App"` in SSR/HMR tests).
- Check `test_utils_init.py` and `test_typing.py` carefully for assertions on `vertebra.__all__` and update `"App"` assertions to `"Vertebra"`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Unit tests pass | `pytest` on all 23 migrated unit test files | All tests pass with zero `ImportError` or `AttributeError` |
| Integration test import check | Ruff check on the 5 integration test files | Zero unresolved `App` imports |
| Zero stray `App` imports | `git grep -E 'from vertebra(\.framework(\._app)?)? import.*\bApp\b' src/py/` | Zero matches after `t02`–`t14` land |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_runtime_and_workflows.py src/py/tests/unit/build/test_packaging_and_pgo.py src/py/tests/unit/cli/test_ai_cli.py src/py/tests/unit/cli/test_cli_js.py src/py/tests/unit/cli/test_mcp_cli.py src/py/tests/unit/cli/test_realtime_offload.py src/py/tests/unit/codegen/test_codegen_manifest.py src/py/tests/unit/codegen/test_codegen_typescript.py src/py/tests/unit/codegen/test_codegen_valibot.py src/py/tests/unit/codegen/test_codegen_zod.py src/py/tests/unit/extensions/test_fastapi_plugin.py src/py/tests/unit/extensions/test_vite_and_docs_portal.py src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/framework/test_dev_middleware.py src/py/tests/unit/framework/test_hmr_routing.py src/py/tests/unit/framework/test_orchestrator.py src/py/tests/unit/framework/test_typing.py src/py/tests/unit/framework/test_wasm_static_assets.py src/py/tests/unit/server/test_asgi_sse.py src/py/tests/unit/server/test_discovery_documents.py src/py/tests/unit/server/test_runner.py src/py/tests/unit/telemetry/test_telemetry_and_platform.py src/py/tests/unit/test_utils_init.py -q
uv run --no-sync ruff check src/py/tests/integration/agent/a2a_conformance_app.py src/py/tests/integration/agent/mcp_conformance_app.py src/py/tests/integration/server/conftest.py src/py/tests/integration/server/test_a2a_grpc_ingress.py src/py/tests/integration/server/test_realtime_ingress.py
```

## Acceptance Criteria

- All 23 unit test files pass under `pytest` and all 5 integration test files pass Ruff with zero legacy `vertebra.App` references.
