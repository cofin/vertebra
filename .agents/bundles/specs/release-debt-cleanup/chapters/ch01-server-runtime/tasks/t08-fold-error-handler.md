---
type: Task
id: "ch01-server-runtime:t08"
chapter_id: ch01-server-runtime
title: "Fold error_handler into ExceptionDispatchContext (PA-02)"
description: "Make ExceptionDispatchContext the single carrier of the worker error handler, remove the separate error_handler argument from dispatch helpers, and prepare route contexts for compile-time merging."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch01-server-runtime:t07"
read_set:
  - "src/py/vertebra/server/worker.py::Worker.__init__"
  - "src/py/vertebra/server/worker.py::_build_exception_context"
  - "src/py/vertebra/server/worker.py::run_worker"
  - "src/py/vertebra/server/_dispatch.py::_resolve_exception_context"
  - "src/py/vertebra/server/_dispatch.py::_await_async_item"
  - "src/py/vertebra/server/_dispatch.py::dispatch_batch"
  - "src/py/vertebra/server/_exception_policy.py::ExceptionDispatchContext"
files:
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/_exception_policy.py
  - tools/benchmarks/micro.py
  - docs/changelog/index.md
  - CHANGELOG.md
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_exception_policy.py
tests:
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_exception_policy.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/test_benchmarks_cli.py
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: 6f299858
last_reviewed_commit: null
verification_evidence: "pytest 713 passed, ruff/mypy exit 0, zero error_handler hits in _dispatch.py"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: 6f299858
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout finding 9"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register row PA-02"
  - id: changelog
    resource: docs/changelog/index.md
    title: "Documented error_handler callback contract"
tags:
  - server
  - errors
  - public-api
---

# Fold `error_handler` into `ExceptionDispatchContext` (PA-02)

## Objective & Scope Boundary

`Worker.__init__` already folds `error_handler` into `self._exception_context` through `_build_exception_context`, then passes it again on its own [^scout]. `_resolve_exception_context` re-merges both through `_CONTEXT_CACHE`. Make the context the only carrier under approved PA-02 [^root-spec]. This task runs after `t07`, before `t11` and `t12` split `server/_dispatch.py`. Class: `behavior_change`, public, because `Worker(error_handler=...)` and `run_worker(error_handler=...)` are documented [^changelog].

## Bounded Read Manifest

- `src/py/vertebra/server/worker.py`: `_build_exception_context`, `Worker.__init__` (`_error_handler` slot), `Worker._process_batch` (`can_use_drive_native`, `dispatch_batch` call), `run_worker`.
- `src/py/vertebra/server/_dispatch.py`: `_CONTEXT_CACHE`, `_CONTEXT_CACHE_LIMIT`, `_resolve_exception_context`, `_await_async_item`, `_guard_native_coro`, `dispatch_batch`, `HandlerSpec.exception_context`.
- `src/py/vertebra/server/_exception_policy.py::ExceptionDispatchContext` (`error_handler` field, `has_custom_pipeline`).
- `test_worker_exceptions.py` test using `legacy_error_handler`; `test_hotpath_dispatch_and_freethreaded.py` test using `custom_error_handler`.

## Contracts & Edge Cases

- Approved PA-02 contract: `Worker(error_handler=...)` and `run_worker(error_handler=...)` keep their keyword. The keyword only seeds `ExceptionDispatchContext.error_handler`. The callback contract `error_handler(request, exc)` stays.
- Delete the `Worker._error_handler` slot. `can_use_drive_native` reads `not self._exception_context.has_custom_pipeline`; confirm `has_custom_pipeline` is true when `error_handler` is set, and add that to the property if not.
- Delete the `error_handler` parameter from `dispatch_batch`, `_await_async_item`, and every private dispatch helper that forwards it.
- `_resolve_exception_context(base, route_ctx)` merges a route context onto the base without an `error_handler` argument; `t11` eliminates the remaining per-request `_CONTEXT_CACHE` lookup by pre-merging `effective_ctx` per route once in `Worker.run`.
- Remove the "legacy error_handler" wording in `_exception_policy.py` and in test names.
- Update the `micro.py` `dispatch_batch` call if it passes `error_handler`. R10 note: `tools/benchmarks/micro.py` belongs to `ch12-tooling-enforcement`.
- Add one entry to `docs/changelog/index.md` stating that `Worker(error_handler=...)` seeds `ExceptionDispatchContext`, and mirror it in `CHANGELOG.md` if that file carries release notes.
- Knowledge: remove the `error_handler is None` wording from `hot-path-and-async-dispatch.md` in present tense.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Worker with `error_handler` | Handler raises | `error_handler(request, exc)` result submitted |
| App with route exception handlers and worker `error_handler` | Route handler raises | Route handler wins, as today |
| No custom pipeline | Async handler, one loop | `drive_native_batch` path used |
| `error_handler` set | Async handler | `_await_async_item` path used |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/test_benchmarks_cli.py -q --tb=short
make bench-micro
```

Run `make bench-micro` before the edit and after it, and record the `dispatch_compiled_batch` and `dispatch_compiled_async_batch` results in `verification_evidence`.

## Acceptance Criteria

- `git grep -n "error_handler" src/py/vertebra/server/_dispatch.py` returns no hits.
- `git grep -n "error_handler is None" .agents/bundles/knowledge` returns no hits.
- `Worker._error_handler` is deleted and `has_custom_pipeline` covers `error_handler`.
- The listed tests pass and `make bench-micro` shows no regression in `dispatch_compiled_batch` or `dispatch_compiled_async_batch`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout finding 9.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register row PA-02.
[^changelog]: `docs/changelog/index.md` — Documented error_handler callback contract.
