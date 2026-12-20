---
type: Task
id: "ch04:t05"
chapter_id: ch04-contracts-monoliths-and-coverage
title: "Absorb 34 tiny 1-3 test unit files into owning domain modules"
description: "Merge all 34 verified 1-3 test files (5,648 LOC) under src/py/tests/unit/ into their owning domain modules without losing collected tests or breaking xdist isolation."
status: stable
state: completed
priority: medium
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch04:t02"
  - "ch04:t03"
  - "ch04:t04"
read_set:
  - src/py/tests/unit/agent/core/test_cursor.py
  - src/py/tests/unit/agent/core/test_context.py
  - src/py/tests/unit/agent/mcp/core/test_skills.py
  - src/py/tests/unit/agent/mcp/core/test_tools.py
  - src/py/tests/unit/agent/mcp/core/test_subscriptions.py
  - src/py/tests/unit/agent/mcp/core/test_resources.py
  - src/py/tests/unit/agent/mcp/test_stdio.py
  - src/py/tests/unit/agent/mcp/test_multi_transport_client.py
  - src/py/tests/unit/agent/providers/test_anthropic.py
  - src/py/tests/unit/agent/providers/test_ollama.py
  - src/py/tests/unit/agent/providers/test_chat.py
  - src/py/tests/unit/agent/test_async_confirmation_callers.py
  - src/py/tests/unit/agent/test_confirmation.py
  - src/py/tests/unit/build/codegen/test_codegen_inertia.py
  - src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py
  - src/py/tests/unit/build/codegen/test_codegen_json_schema.py
  - src/py/tests/unit/build/codegen/test_codegen_openapi.py
  - src/py/tests/unit/build/codegen/test_codegen_suite.py
  - src/py/tests/unit/build/codegen/test_codegen_procedure_binding.py
  - src/py/tests/unit/build/codegen/test_codegen_procedures.py
  - src/py/tests/unit/build/codegen/test_codegen_validators.py
  - src/py/tests/unit/build/codegen/test_codegen_zod.py
  - src/py/tests/unit/db/adapters/bigquery/test_object_tables.py
  - src/py/tests/unit/db/adapters/bigquery/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_queue.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/sqlite/test_config.py
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
  - src/py/tests/unit/extensions/apex/test_apex_sync.py
  - src/py/tests/unit/extensions/apex/test_apex.py
  - src/py/tests/unit/extensions/grpc/test_grpc_proto.py
  - src/py/tests/unit/extensions/grpc/test_grpc_framing.py
  - src/py/tests/unit/extensions/grpc/test_grpc_web_dispatch.py
  - src/py/tests/unit/extensions/grpc/test_grpc_web_wire.py
  - src/py/tests/unit/extensions/litestar/test_agent.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
  - src/py/tests/unit/extensions/sqlspec/test_reconcile.py
  - src/py/tests/unit/extensions/sqlspec/test_stacks.py
  - src/py/tests/unit/framework/security/test_oidc.py
  - src/py/tests/unit/framework/security/test_token_endpoints.py
  - src/py/tests/unit/framework/security/test_surface.py
  - src/py/tests/unit/framework/security/test_config.py
  - src/py/tests/unit/framework/test_autowire.py
  - src/py/tests/unit/framework/test_plugins.py
  - src/py/tests/unit/framework/test_compression_middleware_cache.py
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
  - src/py/tests/unit/server/test_platform_metrics.py
  - src/py/tests/unit/server/test_platform.py
  - src/py/tests/unit/server/test_realtime_grants.py
  - src/py/tests/unit/server/test_realtime_dispatch.py
  - src/py/tests/unit/server/test_stream_trailers.py
  - src/py/tests/unit/server/test_stream_backpressure.py
  - src/py/tests/unit/server/test_transport_and_request_fastpaths.py
  - src/py/tests/unit/server/test_responses_fastpaths.py
  - src/py/tests/unit/telemetry/test_db_propagation.py
  - src/py/tests/unit/telemetry/test_otel.py
  - src/py/tests/unit/testing/test_client_proxy_headers.py
  - src/py/tests/unit/testing/test_client_request_app.py
  - src/py/tests/unit/utils/test_deprecation_and_correlation.py
  - src/py/tests/unit/utils/test_weak_cache.py
  - src/py/tests/unit/utils/test_utils_core.py
files:
  - src/py/tests/unit/agent/core/test_cursor.py
  - src/py/tests/unit/agent/core/test_context.py
  - src/py/tests/unit/agent/mcp/core/test_skills.py
  - src/py/tests/unit/agent/mcp/core/test_tools.py
  - src/py/tests/unit/agent/mcp/core/test_subscriptions.py
  - src/py/tests/unit/agent/mcp/core/test_resources.py
  - src/py/tests/unit/agent/mcp/test_stdio.py
  - src/py/tests/unit/agent/mcp/test_multi_transport_client.py
  - src/py/tests/unit/agent/providers/test_anthropic.py
  - src/py/tests/unit/agent/providers/test_ollama.py
  - src/py/tests/unit/agent/providers/test_chat.py
  - src/py/tests/unit/agent/test_async_confirmation_callers.py
  - src/py/tests/unit/agent/test_confirmation.py
  - src/py/tests/unit/build/codegen/test_codegen_inertia.py
  - src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py
  - src/py/tests/unit/build/codegen/test_codegen_json_schema.py
  - src/py/tests/unit/build/codegen/test_codegen_openapi.py
  - src/py/tests/unit/build/codegen/test_codegen_suite.py
  - src/py/tests/unit/build/codegen/test_codegen_procedure_binding.py
  - src/py/tests/unit/build/codegen/test_codegen_procedures.py
  - src/py/tests/unit/build/codegen/test_codegen_validators.py
  - src/py/tests/unit/build/codegen/test_codegen_zod.py
  - src/py/tests/unit/db/adapters/bigquery/test_object_tables.py
  - src/py/tests/unit/db/adapters/bigquery/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_queue.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/sqlite/test_config.py
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
  - src/py/tests/unit/extensions/apex/test_apex_sync.py
  - src/py/tests/unit/extensions/apex/test_apex.py
  - src/py/tests/unit/extensions/grpc/test_grpc_proto.py
  - src/py/tests/unit/extensions/grpc/test_grpc_framing.py
  - src/py/tests/unit/extensions/grpc/test_grpc_web_dispatch.py
  - src/py/tests/unit/extensions/grpc/test_grpc_web_wire.py
  - src/py/tests/unit/extensions/litestar/test_agent.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
  - src/py/tests/unit/extensions/sqlspec/test_reconcile.py
  - src/py/tests/unit/extensions/sqlspec/test_stacks.py
  - src/py/tests/unit/framework/security/test_oidc.py
  - src/py/tests/unit/framework/security/test_token_endpoints.py
  - src/py/tests/unit/framework/security/test_surface.py
  - src/py/tests/unit/framework/security/test_config.py
  - src/py/tests/unit/framework/test_autowire.py
  - src/py/tests/unit/framework/test_plugins.py
  - src/py/tests/unit/framework/test_compression_middleware_cache.py
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
  - src/py/tests/unit/server/test_platform_metrics.py
  - src/py/tests/unit/server/test_platform.py
  - src/py/tests/unit/server/test_realtime_grants.py
  - src/py/tests/unit/server/test_realtime_dispatch.py
  - src/py/tests/unit/server/test_stream_trailers.py
  - src/py/tests/unit/server/test_stream_backpressure.py
  - src/py/tests/unit/server/test_transport_and_request_fastpaths.py
  - src/py/tests/unit/server/test_responses_fastpaths.py
  - src/py/tests/unit/telemetry/test_db_propagation.py
  - src/py/tests/unit/telemetry/test_otel.py
  - src/py/tests/unit/testing/test_client_proxy_headers.py
  - src/py/tests/unit/testing/test_client_request_app.py
  - src/py/tests/unit/utils/test_deprecation_and_correlation.py
  - src/py/tests/unit/utils/test_weak_cache.py
  - src/py/tests/unit/utils/test_utils_core.py
tests:
  - src/py/tests/unit/agent/core/test_context.py
  - src/py/tests/unit/agent/mcp/core/test_tools.py
  - src/py/tests/unit/agent/mcp/core/test_resources.py
  - src/py/tests/unit/agent/mcp/test_multi_transport_client.py
  - src/py/tests/unit/agent/providers/test_chat.py
  - src/py/tests/unit/agent/test_confirmation.py
  - src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py
  - src/py/tests/unit/build/codegen/test_codegen_suite.py
  - src/py/tests/unit/build/codegen/test_codegen_procedures.py
  - src/py/tests/unit/build/codegen/test_codegen_zod.py
  - src/py/tests/unit/db/adapters/bigquery/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
  - src/py/tests/unit/extensions/apex/test_apex.py
  - src/py/tests/unit/extensions/grpc/test_grpc_framing.py
  - src/py/tests/unit/extensions/grpc/test_grpc_web_wire.py
  - src/py/tests/unit/extensions/litestar/test_plugin.py
  - src/py/tests/unit/extensions/sqlspec/test_stacks.py
  - src/py/tests/unit/framework/security/test_token_endpoints.py
  - src/py/tests/unit/framework/security/test_config.py
  - src/py/tests/unit/framework/test_plugins.py
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
  - src/py/tests/unit/server/test_platform.py
  - src/py/tests/unit/server/test_realtime_dispatch.py
  - src/py/tests/unit/server/test_stream_backpressure.py
  - src/py/tests/unit/server/test_responses_fastpaths.py
  - src/py/tests/unit/telemetry/test_otel.py
  - src/py/tests/unit/testing/test_client_request_app.py
  - src/py/tests/unit/utils/test_utils_core.py
estimated_loc: 900
plan_revision: 3
plan_commit: f9db7db3
commit: 99374ad5
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: ch04-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: test-audit
    resource: ../../../research/polyglot-test-suite-overhaul_20261219.md
    title: "Polyglot test suite overhaul primary-source audit"
  - id: makefile
    resource: repo:Makefile
    title: "Workspace per-engine unit test directory selectors"
tags:
  - pytest
  - consolidation
  - maintainability
  - testing
---

# ch04:t05 — Absorb 34 tiny 1-3 test unit files into owning domain modules

## Objective & Scope Boundary

Eliminate small-file sprawl (`C4-R5`) by merging all 34 AST-verified tiny (`1`–`3` `test_*` functions, `5,648 LOC`) files under `src/py/tests/unit/` into their concrete owning domain modules and deleting the absorbed tiny files[^ch04-spec][^test-audit]. Keep edits strictly limited to the concrete files listed in `files:` (zero overlap with `ch04:t01`–`ch04:t04`, `ch04:t07`–`ch04:t10`, or frozen `test_optional_driver_wheels.py`); never merge across different optional-dependency boundaries or into `Makefile`-excluded paths[^makefile].

## Bounded Read Manifest

- **Agent & MCP (7 tiny files)**: `agent/core/test_cursor.py` -> `test_context.py`, `agent/mcp/core/test_skills.py` -> `test_tools.py`, `agent/mcp/core/test_subscriptions.py` -> `test_resources.py`, `agent/mcp/test_stdio.py` -> `test_multi_transport_client.py`, `agent/providers/{test_anthropic,test_ollama}.py` -> `test_chat.py`, `agent/test_async_confirmation_callers.py` -> `test_confirmation.py`.
- **Build Codegen (6 tiny files)**: `build/codegen/test_codegen_inertia.py` -> `test_codegen_inertia_and_asyncapi.py`, `build/codegen/{test_codegen_json_schema,test_codegen_openapi}.py` -> `test_codegen_suite.py`, `build/codegen/test_codegen_procedure_binding.py` -> `test_codegen_procedures.py` (combined 5 tests), `build/codegen/test_codegen_validators.py` -> `test_codegen_zod.py`.
- **DB Adapters (3 tiny files)**: `db/adapters/bigquery/test_object_tables.py` -> `test_driver.py`, `db/adapters/duckdb/test_queue.py` -> `test_driver.py`, `db/adapters/sqlite/test_config.py` -> `test_driver.py`.
- **Extensions (5 tiny files)**: `extensions/apex/test_apex_sync.py` -> `test_apex.py`, `extensions/grpc/test_grpc_proto.py` -> `test_grpc_framing.py`, `extensions/grpc/test_grpc_web_dispatch.py` -> `test_grpc_web_wire.py`, `extensions/litestar/test_agent.py` -> `test_plugin.py`, `extensions/sqlspec/test_reconcile.py` -> `test_stacks.py`.
- **Framework & Security (4 tiny files)**: `framework/security/test_oidc.py` -> `test_token_endpoints.py`, `framework/security/test_surface.py` -> `test_config.py`, `framework/test_autowire.py` -> `test_plugins.py`, `framework/test_compression_middleware_cache.py` -> `test_native_middleware_and_logging.py`.
- **Server, Telemetry, Testing & Utils (9 tiny files)**: `server/test_platform_metrics.py` -> `test_platform.py`, `server/test_realtime_grants.py` -> `test_realtime_dispatch.py`, `server/test_stream_trailers.py` -> `test_stream_backpressure.py`, `server/test_transport_and_request_fastpaths.py` -> `test_responses_fastpaths.py`, `telemetry/test_db_propagation.py` -> `test_otel.py`, `testing/test_client_proxy_headers.py` -> `test_client_request_app.py` (combined 4 tests), `utils/{test_deprecation_and_correlation,test_weak_cache}.py` -> `test_utils_core.py`.

## Contracts & Edge Cases

- **Verified 34-file absorption**: Merge all 34 verified tiny files listed above (deleting all 32 absorbed source files and consolidating the two tiny pairs `test_codegen_procedure_binding.py` + `test_codegen_procedures.py` and `test_client_proxy_headers.py` + `test_client_request_app.py` to `>= 4` `test_*` functions each). Newly added focused contract/hygiene suites from `ch01`/`ch02`/`ch04` (`test_support_sql_contracts.py`, `test_support_hygiene.py`, `test_integration_*_isolation_contract.py`, `test_env_cwd_isolation.py`, `test_microbench_contract.py`) and vendor adapter modules slimmed by `ch04:t02` (`adapters/test_*.py`) are not pre-existing sprawl and are excluded from the absorbed-file deletion check.
- **Optional dependency isolation**: Never fold a test guarded by `pytest.importorskip("<optional_ext>")` into an unguarded core module where skipping at module level would drop core tests; place it inside the matching engine/extension module or use function-level markers.
- **Fixture & monkeypatch hygiene**: Deduplicate repeated inline fixtures using `ch01`'s `tests/_support/` helpers and preserve `ch02`'s xdist isolation (zero raw `os.environ` or `os.chdir()` mutations).
- **Test-count invariant**: Record collected test count before and after absorption via `pytest --collect-only -q`; total collected behavioral test items must not decrease.

## Test Matrix

| Absorption Check | Method | Expected Outcome |
|---|---|---|
| Tiny-file absorption check | Verify all 32 absorbed source files are absent on disk and both merged tiny pairs (`test_codegen_procedures.py`, `test_client_request_app.py`) define `>= 4` `test_*` functions | Zero pre-existing absorbed tiny files remain; both merged pairs exceed the 3-test threshold |
| Zero lost test cases | Compare `pytest src/py/tests/unit --collect-only -q` before vs after | Post-count `>=` pre-count (accounting for intentional parametrization) |
| Owning suite execution | Run `pytest -n auto` across all 29 owning target modules listed in `tests:` | Every absorbed test passes under `-n auto` |
| Typing & lint hygiene | `ruff check` + `mypy` on all 29 owning target modules | Zero unused imports, shadowed fixture names, or type errors |

## Verification

```bash
uv run --no-sync python -c 'import ast, pathlib; root = pathlib.Path("src/py/tests/unit"); absorbed = ["agent/core/test_cursor.py","agent/mcp/core/test_skills.py","agent/mcp/core/test_subscriptions.py","agent/mcp/test_stdio.py","agent/providers/test_anthropic.py","agent/providers/test_ollama.py","agent/test_async_confirmation_callers.py","build/codegen/test_codegen_inertia.py","build/codegen/test_codegen_json_schema.py","build/codegen/test_codegen_openapi.py","build/codegen/test_codegen_procedure_binding.py","build/codegen/test_codegen_validators.py","db/adapters/bigquery/test_object_tables.py","db/adapters/duckdb/test_queue.py","db/adapters/sqlite/test_config.py","extensions/apex/test_apex_sync.py","extensions/grpc/test_grpc_proto.py","extensions/grpc/test_grpc_web_dispatch.py","extensions/litestar/test_agent.py","extensions/sqlspec/test_reconcile.py","framework/security/test_oidc.py","framework/security/test_surface.py","framework/test_autowire.py","framework/test_compression_middleware_cache.py","server/test_platform_metrics.py","server/test_realtime_grants.py","server/test_stream_trailers.py","server/test_transport_and_request_fastpaths.py","telemetry/test_db_propagation.py","testing/test_client_proxy_headers.py","utils/test_deprecation_and_correlation.py","utils/test_weak_cache.py"]; remaining = [p for p in absorbed if (root / p).exists()]; assert not remaining, remaining; merged = ["build/codegen/test_codegen_procedures.py","testing/test_client_request_app.py"]; counts = {p: sum(isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name.startswith("test_") for n in ast.walk(ast.parse((root / p).read_text()))) for p in merged}; assert all(c >= 4 for c in counts.values()), counts; print("absorbed_ok=True", counts)' \
  && uv run --no-sync ruff check src/py/tests/unit/agent src/py/tests/unit/build/codegen src/py/tests/unit/db/adapters/bigquery src/py/tests/unit/db/adapters/duckdb src/py/tests/unit/db/adapters/sqlite src/py/tests/unit/extensions/apex src/py/tests/unit/extensions/grpc src/py/tests/unit/extensions/litestar src/py/tests/unit/extensions/sqlspec/test_stacks.py src/py/tests/unit/framework src/py/tests/unit/server src/py/tests/unit/telemetry src/py/tests/unit/testing/test_client_request_app.py src/py/tests/unit/utils/test_utils_core.py \
  && uv run --no-sync pytest src/py/tests/unit/agent/core/test_context.py src/py/tests/unit/agent/mcp/core/test_tools.py src/py/tests/unit/agent/mcp/core/test_resources.py src/py/tests/unit/agent/mcp/test_multi_transport_client.py src/py/tests/unit/agent/providers/test_chat.py src/py/tests/unit/agent/test_confirmation.py src/py/tests/unit/build/codegen/test_codegen_inertia_and_asyncapi.py src/py/tests/unit/build/codegen/test_codegen_suite.py src/py/tests/unit/build/codegen/test_codegen_procedures.py src/py/tests/unit/build/codegen/test_codegen_zod.py src/py/tests/unit/db/adapters/bigquery/test_driver.py src/py/tests/unit/db/adapters/duckdb/test_driver.py src/py/tests/unit/db/adapters/sqlite/test_driver.py src/py/tests/unit/extensions/apex/test_apex.py src/py/tests/unit/extensions/grpc/test_grpc_framing.py src/py/tests/unit/extensions/grpc/test_grpc_web_wire.py src/py/tests/unit/extensions/litestar/test_plugin.py src/py/tests/unit/extensions/sqlspec/test_stacks.py src/py/tests/unit/framework/security/test_token_endpoints.py src/py/tests/unit/framework/security/test_config.py src/py/tests/unit/framework/test_plugins.py src/py/tests/unit/framework/test_native_middleware_and_logging.py src/py/tests/unit/server/test_platform.py src/py/tests/unit/server/test_realtime_dispatch.py src/py/tests/unit/server/test_stream_backpressure.py src/py/tests/unit/server/test_responses_fastpaths.py src/py/tests/unit/telemetry/test_otel.py src/py/tests/unit/testing/test_client_request_app.py src/py/tests/unit/utils/test_utils_core.py -n auto -q --tb=short
```

## Acceptance Criteria

- All 32 absorbed source tiny files under `src/py/tests/unit/` are removed on disk and both merged tiny pairs (`test_codegen_procedures.py`, `test_client_request_app.py`) contain `>= 4` `test_*` functions.
- Every absorbed test keeps its full observable assertions, optional-dependency guards, and xdist safety.
- All 29 owning target modules pass `ruff check`, `mypy`, and `pytest -n auto`.

[^ch04-spec]: `../spec.md`
[^test-audit]: `../../../research/polyglot-test-suite-overhaul_20261219.md`
[^makefile]: `Makefile`
