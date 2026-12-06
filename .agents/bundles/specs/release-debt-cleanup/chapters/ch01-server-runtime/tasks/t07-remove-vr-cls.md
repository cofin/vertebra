---
type: Task
id: "ch01-server-runtime:t07"
chapter_id: ch01-server-runtime
title: "Remove vr_cls threading (PA-01)"
description: "Delete the vr_cls response-class parameter from server/_dispatch.py, server/worker.py, server/_exception_policy.py, supervisor/_worker.py, framework/_exceptions.py, and framework/problem_details.py, and use the native Response directly."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch01-server-runtime:t06"
read_set:
  - "src/py/vertebra/server/_dispatch.py::_coerce_response"
  - "src/py/vertebra/server/_dispatch.py::_submit_coerced"
  - "src/py/vertebra/server/_dispatch.py::_await_async_item"
  - "src/py/vertebra/server/_dispatch.py::_guard_native_coro"
  - "src/py/vertebra/server/_dispatch.py::dispatch_batch"
  - "src/py/vertebra/server/_exception_policy.py::handle_exception_sync"
  - "src/py/vertebra/server/_exception_policy.py::apply_before_send_sync"
  - "src/py/vertebra/server/_exception_policy.py::_coerce_with_callback"
  - "src/py/vertebra/server/_exception_policy.py::_default_coerce_response"
  - "src/py/vertebra/framework/_exceptions.py::create_exception_response"
  - "src/py/vertebra/framework/_exceptions.py::create_debug_response"
  - "src/py/vertebra/framework/problem_details.py::create_problem_details_response"
  - "src/py/vertebra/supervisor/_worker.py"
files:
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/_exception_policy.py
  - src/py/vertebra/server/worker.py
  - src/py/vertebra/supervisor/_worker.py
  - src/py/vertebra/framework/_exceptions.py
  - src/py/vertebra/framework/problem_details.py
  - tools/benchmarks/micro.py
  - src/py/tests/unit/server/test_exception_policy.py
  - src/py/tests/unit/server/test_e2e.py
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
  - src/py/tests/unit/framework/test_exceptions.py
  - src/py/tests/unit/framework/test_problem_details.py
  - docs/changelog/index.md
  - CHANGELOG.md
tests:
  - src/py/tests/unit/server/test_exception_policy.py
  - src/py/tests/unit/server/test_e2e.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/telemetry/test_telemetry_and_platform.py
  - src/py/tests/unit/framework/test_exceptions.py
  - src/py/tests/unit/framework/test_problem_details.py
  - src/py/tests/unit/test_benchmarks_cli.py
estimated_loc: 300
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
verification_evidence: "pytest 713 passed, ruff/mypy exit 0, zero vr_cls hits"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: 6f299858
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout finding 3"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register row PA-01 and the vr_cls ordering row"
tags:
  - server
  - hot-path
  - dispatch
  - public-api
---

# Remove `vr_cls` threading (PA-01)

## Objective & Scope Boundary

Every production call passes `Response` as `vr_cls`, yet each request pays for `isinstance(raw, vr_cls)`, `vr_cls is Response`, and `hasattr(vr_cls, "error")` with a `try` [^scout]. Delete the parameter and use `Response` from `vertebra._vertebra` directly. This is the second half of approved PA-01 [^root-spec], running before `t11` and `t12` split `server/_dispatch.py`. Class: `behavior_change`, public.

This task owns `vr_cls` in the framework too. `framework/_exceptions.py::create_exception_response` and `create_debug_response` are in `vertebra.framework.__all__`, and `framework/problem_details.py::create_problem_details_response` is public. The root ordering table gives these to ch01, and `ch02-framework:t07` leaves them alone.

R10 note: `framework/_exceptions.py`, `framework/problem_details.py`, their tests, and `tools/benchmarks/micro.py` sit outside this chapter's scope. This task edits them only to remove `vr_cls`.

## Bounded Read Manifest

- Every `vr_cls` occurrence: `git grep -n vr_cls src/py/vertebra tools`. Before `t12`, the server hits sit in `server/_dispatch.py`, `server/worker.py`, and `server/_exception_policy.py`.
- `src/py/vertebra/supervisor/_worker.py` call `_coerce_response(result, 0, Response)`.
- `src/py/vertebra/server/worker.py` calls that pass `Response` positionally to `_submit_exception`, `_submit_coerced`, `_await_async_item`, and `_submit_with_before_send`.
- `src/py/vertebra/framework/_exceptions.py`: `create_exception_response`, `create_debug_response`. `src/py/vertebra/framework/problem_details.py::create_problem_details_response`.
- `test_exception_policy.py` custom-coerce test that takes `vr_cls`.

## Contracts & Edge Cases

- New signatures drop `vr_cls`: `_coerce_response(raw, request_id, *, status_code=200)`, `handle_exception_sync(exc, request, ctx, *, coerce_response=...)`, `handle_exception_async(...)`, `apply_before_send_sync(response, request, hooks)`, `apply_before_send_async(...)`, `_build_fallback_500(request, exc, *, debug)`, `dispatch_batch(...)`, and every private helper that forwarded it.
- The `coerce_response` keyword of `handle_exception_sync` and `handle_exception_async` takes callbacks of shape `(raw, request_id, *, status_code=...)`. Update `_coerce_with_callback` and `_default_coerce_response` to match.
- `create_exception_response(request, exc, ...)`, `create_debug_response(request, exc)`, and `create_problem_details_response(...)` drop `vr_cls` and build `Response` directly. Their other parameters stay.
- Replace `hasattr(vr_cls, "error")` plus `try` with `Response.error(status, request_id)`.
- Replace `isinstance(x, vr_cls)` with `isinstance(x, Response)`; handler return values are user data, so the check itself stays.
- `_PLAIN_RETURN_TYPES` and `_DIRECT_SUBMIT_TYPES` stay as module constants.
- The two tests that pass a `Response` alias as `vr_cls` switch to `Response`.
- Update the `micro.py` `dispatch_batch` call if it passes `vr_cls`.
- Add one entry to `docs/changelog/index.md` naming the three framework functions and the server helpers, and mirror it in `CHANGELOG.md` if that file carries release notes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Handler returns `Response` | Sync and async handlers | Submitted with request id set |
| Handler raises `HTTPException` | `handle_exception_sync` | Status and body unchanged |
| Secondary handler failure | Error handler raises | Fallback 500 built with `Response` |
| Custom coerce callback | `coerce_response=` callback with `(raw, request_id, *, status_code)` | Callback result used |
| Supervisor coercion | `supervisor/_worker.py` result | `Response` built without `vr_cls` |
| Framework exception response | `create_exception_response(request, exc)` | Same status, headers, and body |
| Problem details response | `create_problem_details_response(...)` | Same status and body |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/server/test_exception_policy.py src/py/tests/unit/server/test_e2e.py src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/telemetry/test_telemetry_and_platform.py src/py/tests/unit/framework/test_exceptions.py src/py/tests/unit/framework/test_problem_details.py src/py/tests/unit/test_benchmarks_cli.py -q --tb=short
make bench-micro
```

Run `make bench-micro` before the edit and after it, and record the `dispatch_compiled_batch`, `dispatch_compiled_async_batch`, and `di_guard_invoke` results in `verification_evidence`.

## Acceptance Criteria

- `git grep -n vr_cls src tools docs .agents/bundles/knowledge ':!docs/changelog'` returns no hits.
- The changelog carries one PA-01 entry for `vr_cls`.
- The listed tests pass and `make bench-micro` shows no regression in `dispatch_compiled_batch`, `dispatch_compiled_async_batch`, or `di_guard_invoke`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout finding 3.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register row PA-01 and the vr_cls ordering row.
