---
type: Task
id: "ch01-server-runtime:t11"
chapter_id: ch01-server-runtime
title: "Collapse invoker ladders and optimize hot-path dispatch"
description: "Specialize _invoke_sync_scoped and _invoke_compiled_async by (has_guards, has_req_scope, has_handler_scope), pre-merge effective_ctx per route once in Worker.run, move _BACKGROUND_STREAM_TASKS onto per-loop EventLoopPool slots, merge _assemble_*_args, and keep the sync-native result ladder inline."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch01-server-runtime:t09"
read_set:
  - "src/py/vertebra/server/_dispatch.py::_compile_handler_spec_core"
  - "src/py/vertebra/server/_dispatch.py::_assemble_non_di_args"
  - "src/py/vertebra/server/_dispatch.py::_assemble_sync_fast_args"
  - "src/py/vertebra/server/_dispatch.py::_assemble_scoped_sync_args"
  - "src/py/vertebra/server/_dispatch.py::_assemble_scoped_async_args"
  - "src/py/vertebra/server/_dispatch.py::_BACKGROUND_STREAM_TASKS"
  - "src/py/vertebra/server/_dispatch.py::_resolve_exception_context"
  - "src/py/vertebra/server/_dispatch.py::_submit_coerced"
  - "src/py/vertebra/server/_dispatch.py::_await_async_item"
  - "src/py/vertebra/server/worker.py::Worker.run"
  - "src/py/vertebra/server/worker.py::Worker._process_batch"
  - "src/py/vertebra/server/_loops.py::EventLoopPool"
  - "src/py/vertebra/server/_exception_policy.py::handle_exception_sync"
  - "src/py/vertebra/server/_exception_policy.py::handle_exception_async"
files:
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/_exception_policy.py
  - src/py/vertebra/server/_loops.py
tests:
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_exception_policy.py
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/framework/test_app.py
estimated_loc: 380
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: 2d868ae1
last_reviewed_commit: null
verification_evidence: "pytest 315 passed, ruff/mypy/pyright exit 0, dispatch_compiled_async_batch +56.9% (22.1k ops/s), di_guard_invoke +11.2% (110.7k ops/s)"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: 2d868ae1
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout finding 10"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R3 and the call-frame edge case"
tags:
  - server
  - hot-path
  - duplication
  - free-threaded
---

# Collapse invoker ladders and optimize hot-path dispatch

## Objective & Scope Boundary

`_compile_handler_spec_core` writes the guard and DI scope ladder three times and branches per request on compile-time constants about 14 times (`x(request) if x is not None else _EMPTY_PARAM_MAP`) [^scout]. Four `_assemble_*_args` functions overlap, per-request exception context merging contends on the global `_CONTEXT_CACHE` dict under free-threaded 3.14t/3.15t, and `_BACKGROUND_STREAM_TASKS` (`_dispatch.py:1653-1664`) uses a process-global set. Collapse duplication per R3 [^root-spec] and apply the hot-path specializations before `t12` splits `server/_dispatch.py`. Class: `equivalent`. This task runs after `t06`–`t09`, so buffered dispatch, `vr_cls`, `error_handler`, and request probes are already removed.

## Bounded Read Manifest

- `src/py/vertebra/server/_dispatch.py::_compile_handler_spec_core` and its inner invokers `_invoke_no_args`, `_resolve_sync_args`, `_invoke_async_no_di_flat`, `_invoke_sync_fast`, `_invoke_sync_scoped`, `_invoke_compiled_async`.
- `_assemble_non_di_args`, `_assemble_sync_fast_args`, `_assemble_scoped_sync_args`, `_assemble_scoped_async_args`.
- `_resolve_security_context_sync` and `_resolve_security_context_async`; `_enforce_guards_sync` and `_enforce_guards_async`.
- `_CONTEXT_CACHE`, `_resolve_exception_context`, `_BACKGROUND_STREAM_TASKS` (`_dispatch.py:1653-1664`), `_submit_coerced`, `_await_async_item`, and the sync-native loop in `Worker._process_batch` and `Worker.run`.
- `src/py/vertebra/server/_loops.py::EventLoopPool`.
- `_exception_policy.py::handle_exception_sync`, `handle_exception_async`, `apply_before_send_sync`, `apply_before_send_async`.

## Contracts & Edge Cases

- Split `_compile_handler_spec_core` into three private steps: resolve registry and scopes, plan parameters, and one builder function per invoker kind. Each builder returns the invoker closure.
- Specialize `_invoke_sync_scoped` and `_invoke_compiled_async` builders by `(has_guards, has_req_scope, has_handler_scope)` so unguarded routes skip runtime guard checks and unnecessary `try/finally` frames.
- Pick per-parameter readers at compile time: when a reader is `None`, bind `_EMPTY_PARAM_MAP` or a constant-returning closure once, so the invoker body has no `if x is not None` per request.
- Merge `_assemble_*_args` into one sync assembler and one async assembler that differ only in awaiting scoped providers. Keep separate bodies where merging needs a flag checked per request.
- Sync and async twins (`_resolve_security_context_*`, `_enforce_guards_*`, `handle_exception_*`, `apply_before_send_*`): move every non-I/O step into shared helpers; keep the two thin entry points.
- Pre-merge `effective_ctx` per route once in `Worker.run` (attaching the merged context directly onto the compiled route table / `HandlerSpec` lookup), eliminating per-request `_CONTEXT_CACHE` dict lookups and 3.14t/3.15t contention; delete `_CONTEXT_CACHE` and `_CONTEXT_CACHE_LIMIT`.
- Move `_BACKGROUND_STREAM_TASKS` (`_dispatch.py:1653-1664`) off the process-global set onto per-loop / `EventLoopPool` slots (each loop owns its active stream-task set, eliminating cross-thread global set contention on free-threaded Python).
- Perf guard: do NOT extract `_route_sync_result(...)` as a per-request call frame inside `Worker._process_batch`'s sync-native inner loop; keep the sync result ladder inline in `Worker._process_batch` and `dispatch_batch`.
- Do not break any public signature on `HandlerSpec` or `EventLoopPool`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| 0-arg sync and async handlers | Compiled specs | Same invoker kind and output |
| Unguarded vs guarded DI-scoped handlers | Specialized `(has_guards, has_req_scope, has_handler_scope)` builders | Unguarded routes skip guard/scope overhead; guarded routes enforce and close scopes |
| Pre-merged route exception context | Worker with base context + route exception handler | Merged once in `Worker.run`, zero `_CONTEXT_CACHE` lookups per request |
| Streaming background tasks | Concurrent streams across `EventLoopPool(size=2)` | Tracked on per-loop slots, cleaned up on task completion |
| Sync result kinds | `bytes`, `str`, `Response`, dict, special return | Inline ladder produces identical submit path |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/framework/test_app.py -q --tb=short
make bench-micro
```

Run `make bench-micro` before the edit and after it, and record the `dispatch_compiled_batch`, `dispatch_compiled_async_batch`, `params_extract_invoke`, and `di_guard_invoke` results in `verification_evidence`.

## Acceptance Criteria

- `_compile_handler_spec_core` is under 150 lines, and each invoker builder is under 120 lines.
- `_CONTEXT_CACHE` and process-global `_BACKGROUND_STREAM_TASKS` are gone from `server/_dispatch.py`.
- The sync-native result ladder remains inline in `Worker._process_batch` (no per-request `_route_sync_result` call frame).
- `git grep -c "_EMPTY_PARAM_MAP" src/py/vertebra/server/_dispatch.py` drops to the compile-time bindings only.
- The listed tests pass unchanged and `make bench-micro` shows no regression in the four cases above.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout finding 10.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R3 and the call-frame edge case.
