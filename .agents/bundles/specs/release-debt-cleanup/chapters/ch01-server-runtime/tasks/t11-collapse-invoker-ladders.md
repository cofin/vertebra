---
type: Task
id: "ch01-server-runtime:t11"
chapter_id: ch01-server-runtime
title: "Collapse invoker and coercion ladders"
description: "Write the guard and DI scope ladder in _compile_handler_spec_core once, select compile-time constants at compile time, merge the _assemble_*_args copies, and share the result-coercion ladder between Worker._process_batch and dispatch_batch."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch01-server-runtime:t02"
read_set:
  - "src/py/vertebra/server/_dispatch.py::_compile_handler_spec_core"
  - "src/py/vertebra/server/_dispatch.py::_assemble_non_di_args"
  - "src/py/vertebra/server/_dispatch.py::_assemble_sync_fast_args"
  - "src/py/vertebra/server/_dispatch.py::_assemble_scoped_sync_args"
  - "src/py/vertebra/server/_dispatch.py::_assemble_scoped_async_args"
  - "src/py/vertebra/server/_dispatch.py::_submit_coerced"
  - "src/py/vertebra/server/_dispatch.py::_await_async_item"
  - "src/py/vertebra/server/worker.py::Worker._process_batch"
  - "src/py/vertebra/server/_exception_policy.py::handle_exception_sync"
  - "src/py/vertebra/server/_exception_policy.py::handle_exception_async"
files:
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/_exception_policy.py
tests:
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_exception_policy.py
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/framework/test_app.py
estimated_loc: 350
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
    title: "Scout finding 10"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R3 and the call-frame edge case"
tags:
  - server
  - hot-path
  - duplication
---

# Collapse invoker and coercion ladders

## Objective & Scope Boundary

`_compile_handler_spec_core` writes the guard and DI scope ladder three times and branches per request on compile-time constants about 14 times (`x(request) if x is not None else _EMPTY_PARAM_MAP`) [^scout]. Four `_assemble_*_args` functions overlap, and the result-coercion ladder exists in `Worker._process_batch`, `dispatch_batch`, `_submit_coerced`, and `_await_async_item`. Collapse them per R3 [^root-spec]. Class: `equivalent`. This task runs on the current code, before the blocked PA tasks. Shared helpers keep forwarding `vr_cls`, `error_handler`, and the request probes unchanged; `t06` to `t09` remove them later.

## Bounded Read Manifest

- `src/py/vertebra/server/_dispatch.py::_compile_handler_spec_core` and its inner invokers `_invoke_no_args`, `_resolve_sync_args`, `_invoke_async_no_di_flat`, `_invoke_sync_fast`, `_invoke_sync_scoped`, `_invoke_compiled_async`.
- `_assemble_non_di_args`, `_assemble_sync_fast_args`, `_assemble_scoped_sync_args`, `_assemble_scoped_async_args`.
- `_resolve_security_context_sync` and `_resolve_security_context_async`; `_enforce_guards_sync` and `_enforce_guards_async`.
- `_submit_coerced`, `_await_async_item`, the sync-native loop in `dispatch_batch`, and the merged loop in `Worker._process_batch`.
- `_exception_policy.py::handle_exception_sync`, `handle_exception_async`, `apply_before_send_sync`, `apply_before_send_async`.

## Contracts & Edge Cases

- Split `_compile_handler_spec_core` into three private steps: resolve registry and scopes, plan parameters, and one builder function per invoker kind. Each builder returns the invoker closure.
- Pick per-parameter readers at compile time: when a reader is `None`, bind `_EMPTY_PARAM_MAP` or a constant-returning closure once, so the invoker body has no `if x is not None` per request.
- Merge `_assemble_*_args` into one sync assembler and one async assembler that differ only in awaiting scoped providers. Keep separate bodies where merging needs a flag checked per request.
- Sync and async twins (`_resolve_security_context_*`, `_enforce_guards_*`, `handle_exception_*`, `apply_before_send_*`): move every non-I/O step into shared helpers; keep the two thin entry points.
- Result coercion: one private `_route_sync_result(raw, req_id, status, ctx, raw_items, ...)` used by both `Worker._process_batch` and `dispatch_batch`, if `make bench-micro` shows no regression. If it regresses, keep both inline copies and record the numbers here.
- Do not change any `HandlerSpec` field or public signature.
- Leave the buffered `if not async_mode:` branch of `dispatch_batch` as it is; `t06` deletes it.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| 0-arg sync and async handlers | Compiled specs | Same invoker kind and output |
| DI-scoped sync and async handlers | Request-scoped providers | Providers resolved and closed |
| Guarded handler | Guard allows and denies | Same responses |
| Typed `Request` seed | Single `Request` parameter | Fast invoker selected |
| Sync result kinds | `bytes`, `str`, `Response`, dict, special return | Same submit path as before |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/framework/test_app.py -q --tb=short
make bench-micro
```

Run `make bench-micro` before the edit and after it, and record the `dispatch_compiled_batch`, `params_extract_invoke`, and `di_guard_invoke` results in `verification_evidence`.

## Acceptance Criteria

- `_compile_handler_spec_core` is under 150 lines, and each invoker builder is under 120 lines.
- `git grep -c "_EMPTY_PARAM_MAP" src/py/vertebra/server/_dispatch.py` drops to the compile-time bindings only.
- The listed tests pass unchanged and `make bench-micro` shows no regression in the three cases above.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout finding 10.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R3 and the call-frame edge case.
