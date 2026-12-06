---
type: Task
id: "ch01-server-runtime:t06"
chapter_id: ch01-server-runtime
title: "Delete buffered dispatch and test-only helpers (PA-01)"
description: "Remove dispatch_batch(async_mode=False) and its helpers, and delete _handler_meta, _resolve_handler_args, _call_handler, and build_error_response from server/_dispatch.py before splitting the module."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch01-server-runtime:t02"
read_set:
  - "src/py/vertebra/server/_dispatch.py::dispatch_batch"
  - "src/py/vertebra/server/_dispatch.py::_invoke_sync_handler"
  - "src/py/vertebra/server/_dispatch.py::_invoke_async_handler"
  - "src/py/vertebra/server/_dispatch.py::_coerce_async_result"
  - "src/py/vertebra/server/_dispatch.py::_dispatch_wsgi_concurrent"
  - "src/py/vertebra/server/_dispatch.py::_handle_unmatched_buffered"
  - "src/py/vertebra/server/_dispatch.py::_handler_meta"
  - "src/py/vertebra/server/_dispatch.py::build_error_response"
  - "src/py/vertebra/server/worker.py::Worker._process_batch"
  - "tools/benchmarks/micro.py::run_all_micro_benchmarks"
files:
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/worker.py
  - tools/benchmarks/micro.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
  - src/py/tests/unit/server/test_e2e.py
  - src/py/tests/unit/server/test_rsgi_protocol.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
  - src/py/tests/unit/docs/test_examples.py
  - src/py/tests/unit/server/test_asgi_sse.py
  - src/py/tests/unit/ffi/test_ffi.py
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/domains/server/dispatch-and-runtime-logging-limitations.md
  - .agents/bundles/knowledge/architecture/runtime/platform-and-lifecycle.md
tests:
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/server/test_litestar_direct_fastpath.py
  - src/py/tests/unit/server/test_e2e.py
  - src/py/tests/unit/server/test_rsgi_protocol.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
  - src/py/tests/unit/docs/test_examples.py
  - src/py/tests/unit/server/test_asgi_sse.py
  - src/py/tests/unit/ffi/test_ffi.py
  - src/py/tests/unit/test_benchmarks_cli.py
estimated_loc: 900
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: 805926ed
last_reviewed_commit: null
verification_evidence: "pytest 622 passed, ruff/mypy exit 0, zero async_mode/buffered-helper hits in dispatch"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: 805926ed
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout findings 1 and 2"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register row PA-01"
tags:
  - server
  - dispatch
  - dead-code
  - public-api
---

# Delete buffered dispatch and test-only helpers (PA-01)

## Objective & Scope Boundary

The only production caller passes `async_mode=True` (`Worker._process_batch`) [^scout]. Delete the buffered branch and everything only it or tests reach. This task implements the first half of approved PA-01 [^root-spec]; `t07` implements the `vr_cls` half. Class: `behavior_change`, public. About 300 source lines go before `t11` and `t12` split `server/_dispatch.py`.

R10 note: `tools/benchmarks/micro.py` belongs to `ch12-tooling-enforcement`. This task updates its `dispatch_batch` call because the signature changes.

## Bounded Read Manifest

- `src/py/vertebra/server/_dispatch.py`: `__all__`, `_UNSET_BATCH_TIMEOUT`, `dispatch_batch`, `_invoke_sync_handler`, `_invoke_async_handler`, `_coerce_async_result`, `_dispatch_wsgi_concurrent`, `_handle_unmatched_buffered`, `_handler_meta`, `_resolve_handler_args`, `_call_handler`, `build_error_response`.
- `src/py/vertebra/server/worker.py::Worker._process_batch` call site.
- `tools/benchmarks/micro.py` `dispatch_compiled_batch` and `dispatch_compiled_async_batch` cases.
- Each test file in `files:` at the lines that call these names (`git grep -n "dispatch_batch(\|_call_handler\|_handler_meta\|_resolve_handler_args\|build_error_response\|_invoke_sync_handler" src/py/tests`).

## Contracts & Edge Cases

- New signature: `dispatch_batch(partitioned: BatchDispatchPlan, mount_runners: Sequence[tuple[str, Any, str]], scheduler: EventLoopPool, *, mount_lookup=None, submit=None, submit_raw=None, error_handler=None, executor=None, exception_context=None) -> None`. Drop `handlers`, `async_mode`, and `batch_timeout`. `vr_cls` stays until `t07`.
- Delete `_UNSET_BATCH_TIMEOUT`. Keep `_DEFAULT_ASGI_BATCH_TIMEOUT_SECONDS` and `_resolve_asgi_batch_timeout`, because `_AsgiMountRunner` uses them.
- After deletion, run `git grep -n` for each removed helper's callees (`_coerce_async_result`, `_has_custom_not_found`, the `concurrent.futures` import) across `server/` and delete any that lose their last caller.
- Delete `_handler_meta`, `_resolve_handler_args`, `_call_handler`, and `build_error_response`, and drop them from `server/_dispatch.py::__all__`. Rewrite `test_examples.py` to call `handle_exception_sync` or the compiled `HandlerSpec.invoker`, whichever the docs example exercises.
- Test rewrite rule: a buffered test that asserts a returned response list becomes an async-mode test that captures responses through `submit=` and `submit_raw=` callbacks and an `EventLoopPool(size=1)`. Add one shared fixture in the test module that needs it most. Import it elsewhere only if a `conftest.py` already exists in that directory.
- Delete buffered tests that only re-cover what an async-mode test in the same file already covers.
- Update `worker.py::Worker._process_batch` and the `micro.py` cases to the new call.
- Add one entry to `docs/changelog/index.md` for the removed `async_mode` and `batch_timeout` arguments, and mirror it in `CHANGELOG.md` if that file carries release notes.
- Knowledge: drop `async_mode=True` from the `before_send` limitation in `dispatch-and-runtime-logging-limitations.md`, and remove the buffered-batch wording from `platform-and-lifecycle.md`, in present tense.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Sync handler through async mode | Captured `submit_raw` | One raw item with handler body |
| Async handler | Captured `submit` | Response submitted after loop drains |
| ASGI, RSGI, WSGI mounts | Mount ids from `t02` | Each mount answers through `submit` |
| Unmatched request | No handler, no mount | 404 submitted |
| Custom not-found | Context with not-found handler | Custom response submitted |
| Docs example | `test_examples.py` error-response example | Same status and body as before |
| Benchmark suite | `test_benchmarks_cli.py` | Passes with the new call |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_litestar_direct_fastpath.py src/py/tests/unit/server/test_e2e.py src/py/tests/unit/server/test_rsgi_protocol.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/telemetry/test_telemetry_and_platform.py src/py/tests/unit/docs/test_examples.py src/py/tests/unit/server/test_asgi_sse.py src/py/tests/unit/ffi/test_ffi.py src/py/tests/unit/test_benchmarks_cli.py -q --tb=short
make bench-micro
```

Run `make bench-micro` before the edit and after it, and record the `dispatch_compiled_batch` and `dispatch_compiled_async_batch` results in `verification_evidence`.

## Acceptance Criteria

- `git grep -n "async_mode=\|_call_handler\|_handler_meta\|_resolve_handler_args\|build_error_response\|_invoke_sync_handler" src docs tools .agents/bundles/knowledge ':!docs/changelog'` returns no hits outside `test_db_unified_driver_contracts.py`, whose `async_mode` belongs to a database double.
- The changelog carries one PA-01 entry for the buffered path.
- The listed tests pass and `make bench-micro` shows no regression in `dispatch_compiled_batch` or `dispatch_compiled_async_batch`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout findings 1 and 2.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register row PA-01.
