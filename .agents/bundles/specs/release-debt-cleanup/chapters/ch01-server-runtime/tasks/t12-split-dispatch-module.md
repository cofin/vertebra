---
type: Task
id: "ch01-server-runtime:t12"
chapter_id: ch01-server-runtime
title: "Split server/_dispatch.py into five modules"
description: "Pure move of server/_dispatch.py into _handler_spec.py, _guards.py, _args.py, _responses.py, and a smaller _dispatch.py, updating every importer and the server API reference."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch01-server-runtime:t11"
read_set:
  - "src/py/vertebra/server/_dispatch.py"
  - "docs/reference/server.md"
  - ".agents/bundles/knowledge/patterns/python/module-and-class-layout.md"
files:
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_guards.py
  - src/py/vertebra/server/_args.py
  - src/py/vertebra/server/_responses.py
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/supervisor/_worker.py
  - docs/reference/server.md
  - tools/benchmarks/micro.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
  - src/py/tests/unit/agent/test_mcp_native_mount.py
  - src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py
  - src/py/tests/unit/cli/test_cli_commands.py
  - src/py/tests/unit/docs/test_examples.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_grpc_service.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_app_associations.py
  - src/py/tests/unit/framework/test_framework_subdomains.py
  - src/py/tests/unit/framework/test_inertia_middleware.py
  - src/py/tests/unit/framework/test_oauth_pkce.py
  - src/py/tests/unit/framework/test_params.py
  - src/py/tests/unit/framework/test_passkeys.py
  - src/py/tests/unit/framework/test_realtime_auth.py
  - src/py/tests/unit/framework/test_ssr.py
  - src/py/tests/unit/framework/test_typing.py
  - src/py/tests/unit/server/test_asgi.py
  - src/py/tests/unit/server/test_asgi_sse.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/server/test_e2e.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_lazy_mounts.py
  - src/py/tests/unit/server/test_routing.py
  - src/py/tests/unit/server/test_rsgi_protocol.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
tests:
  - src/py/tests/unit/server
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/docs/test_examples.py
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
  - src/py/tests/unit/agent
  - src/py/tests/unit/extensions/test_grpc_service.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/test_benchmarks_cli.py
estimated_loc: 3300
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
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout file organization section"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Module layout rules"
tags:
  - server
  - layout
  - refactor
---

# Split `server/_dispatch.py` into five modules

## Objective & Scope Boundary

Move code out of `server/_dispatch.py` along the seams in the chapter spec's module table [^scout]. This is a pure move: no logic edits, no renames, no compatibility re-exports. Class: `equivalent`. `estimated_loc` counts moved lines. The split runs on the current code, so the buffered branch, `vr_cls`, and `error_handler` move with their functions; blocked tasks `t06` to `t09` cut them later on the new paths.

R10 note: test files outside `server/`, `supervisor/`, and `utils/`, and `tools/benchmarks/micro.py`, change only in their import lines and patch targets.

## Bounded Read Manifest

- `src/py/vertebra/server/_dispatch.py` after `t11`.
- All importers and patch targets: `git grep -n "server._dispatch\|server import _dispatch" src docs tools`.
- `docs/reference/server.md` entries for `HandlerSpec` and `BatchDispatchPlan`.
- `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` [^layout-pattern].

## Contracts & Edge Cases

- `_handler_spec.py`: `HandlerSpec`, `_GuardArg` and other compile-time structs, `compile_handler_spec`, `compile_handler_table`, `_compile_handler_spec_core` and its builders, `_wrap_inertia_handler_spec`, `_seed_post_guard_request_attrs`, and the upload helpers `_iter_request_upload_resources`, `_close_request_uploads_sync`, and `_close_request_uploads_async`.
- `_guards.py`: guard plan structs and builders, `_reject_sync_guard_result`, `_enforce_guards_sync`, `_enforce_guards_async`, `_resolve_security_context_sync`, `_resolve_security_context_async`.
- `_args.py`: seed resolution and the argument assemblers.
- `_responses.py`: `_coerce_response`, header and streaming helpers, special-return detection, `_submit_coerced`, `_submit_exception`, `_submit_with_before_send`, `_AsyncErrorStub`, `_guard_native_coro`, `_await_async_item`, `_resolve_exception_context`, and `_CONTEXT_CACHE`.
- `_dispatch.py` keeps `BatchDispatchPlan`, `partition_batch`, `dispatch_batch`, `_schedule_coros`, the worker executor functions, handler-id constants, the batch-timeout resolver, the buffered-branch helpers (`_invoke_sync_handler`, `_invoke_async_handler`, `_coerce_async_result`, `_dispatch_wsgi_concurrent`, `_handle_unmatched_buffered`), and the test-only helpers `_handler_meta`, `_resolve_handler_args`, `_call_handler`, and `build_error_response`.
- A name not listed above stays in `_dispatch.py` unless only one target module uses it.
- Imports flow from `_dispatch` toward the other four modules, and none of them imports `_dispatch`. `_handler_spec` may import `_args`, `_guards`, and `_responses`. If a cycle appears, put the type-only import under `TYPE_CHECKING`. Never add a function-local import.
- Each new module gets a one-line docstring and an `__all__` of its public names only; a module without public names gets `__all__ = ()`. Other modules import private names by name.
- `_dispatch.py::__all__` keeps public names only: `BatchDispatchPlan`, `dispatch_batch`, `get_worker_executor`, `partition_batch`, `shutdown_worker_executor`, plus `build_error_response` until `t06` deletes it. Underscore names in `__all__` are private, so dropping them needs no register row.
- Update importers and `monkeypatch` targets in `worker.py`, `supervisor/_worker.py`, `tools/benchmarks/micro.py`, and the test files in `files:` to the new module paths.
- `docs/reference/server.md`: change `vertebra.server._dispatch.HandlerSpec` to `vertebra.server._handler_spec.HandlerSpec`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Server suite | `src/py/tests/unit/server` | Same pass count as before the move |
| Import graph | `python -c "import vertebra.server.worker"` | No cycle |
| Size | `wc -l src/py/vertebra/server/_dispatch.py` | Under 1,200 lines |

## Verification

```bash
uv run --no-sync python -c "import vertebra.server.worker, vertebra.supervisor._worker"
uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/framework src/py/tests/unit/agent src/py/tests/unit/docs/test_examples.py src/py/tests/unit/telemetry/test_telemetry_and_platform.py src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/cli/test_cli_commands.py src/py/tests/unit/extensions/test_grpc_service.py src/py/tests/unit/extensions/test_litestar_plugin.py src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py src/py/tests/unit/test_benchmarks_cli.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/server src/py/vertebra/supervisor src/py/tests/unit tools/benchmarks
```

## Acceptance Criteria

- Each of the five modules is under 1,200 lines.
- `git diff --stat` shows moves with no logic changes beyond import lines and `__all__` tuples.
- `server/_dispatch.py::__all__` lists no name starting with `_`.
- The listed tests and Ruff pass.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout file organization section.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Module layout rules.
