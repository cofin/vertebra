---
type: Task
id: "perf-headroom:ch04:t10"
chapter_id: ch04-python-request-path
title: Middleware endpoints skip per-request partials and no-op awaits
description: The worker and route middleware endpoints build their exception coercer only on error, skip isawaitable for exact plain types, await the storage resolve only for Structs, and skip the special sentinel probe for memo types.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch04:t01", "perf-headroom:ch04:t05", "perf-headroom:ch04:t09"]
read_set:
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_responses.py
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
files:
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/_handler_spec.py
tests:
  - src/py/tests/unit/framework/test_native_middleware_and_logging.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
estimated_loc: 205
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: worker-pipeline
    resource: repo:src/py/vertebra/server/_dispatch.py::_compile_worker_middleware_pipeline
    title: "Worker middleware endpoint"
  - id: worker-request
    resource: repo:src/py/vertebra/server/_dispatch.py::_run_worker_middleware_request
    title: "Worker middleware request runner"
  - id: route-mw
    resource: repo:src/py/vertebra/server/_handler_spec.py::_wrap_route_middleware_spec
    title: "Route middleware endpoint"
  - id: resolve
    resource: repo:src/py/vertebra/server/_handler_spec.py::_resolve_async_storage_for_middleware
    title: "Async storage resolve"
  - id: sentinel
    resource: repo:src/py/vertebra/server/_responses.py::_make_special_middleware_sentinel
    title: "Special-return sentinel probe"
tags: [middleware, dispatch, performance]
---

# ch04:t10 — Middleware Endpoints Skip Per-Request Partials and No-Op Awaits

## Objective & Scope Boundary

Requests through app or route middleware stop paying for an unused `functools.partial`, an `inspect.isawaitable` call, a no-op coroutine, and a sentinel probe when the handler returns plain data (R4.6).
Three endpoints change: `_worker_endpoint` inside `_compile_worker_middleware_pipeline` [^worker-pipeline], `_run_worker_middleware_request` [^worker-request], and `_route_endpoint` inside `_wrap_route_middleware_spec` [^route-mw].
`_mount_pipeline.py`, `_vertebra_mount.py`, and `worker.py` call `_run_worker_middleware_request`, and `_vertebra_mount.py` and `worker.py` call `_compile_worker_middleware_pipeline`; their signatures and behaviour stay, so those callers are unaffected.

## Bounded Read Manifest

- `src/py/vertebra/server/_dispatch.py` — re-read `_compile_worker_middleware_pipeline._worker_endpoint` and `_run_worker_middleware_request` on the rebased tree, and `rg -n "_run_worker_middleware_request" src/py/vertebra` for its callers.
- `src/py/vertebra/server/_handler_spec.py` — re-read `_wrap_route_middleware_spec._route_endpoint` and `_resolve_async_storage_for_middleware` [^resolve].
- `src/py/vertebra/server/_responses.py::_make_special_middleware_sentinel` [^sentinel] and `_PLAIN_JSON_TYPES` from t08.

## Contracts & Edge Cases

1. Annotation step, as the chapter spec defines it: drop `from __future__ import annotations` from `_handler_spec.py`; quote `TYPE_CHECKING`-only names, the enclosing class, and names defined later in the module. Its nested functions are per-route invokers and endpoints built at compile time, so no nested-annotation check applies, but their annotations are evaluated when a route compiles. Run Mypy on it, then `uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/framework -q -x` once, before step 2. `_dispatch.py` has no such import, and t09 quoted the annotations on `_worker_endpoint`; the edits below keep them quoted.
2. Add `_NEVER_AWAITABLE_TYPES: Final = frozenset({dict, list, str, bytes, bytearray, memoryview, int, float, bool, type(None), Response})` to `_handler_spec.py`. `_dispatch.py` imports it beside `_resolve_async_storage_for_middleware`.
3. In all three endpoints, build the coercer partial inside the `except` block that uses it. It still captures the `bg_tasks` or `collected` list read at the top of the endpoint, so error responses keep the same background-task list.
4. Replace `if inspect.isawaitable(raw):` with `if type(raw) not in _NEVER_AWAITABLE_TYPES and inspect.isawaitable(raw):` in `_worker_endpoint` and `_route_endpoint`.
5. Guard each `_resolve_async_storage_for_middleware` call with `if isinstance(raw, msgspec.Struct):`. It changes only `BackgroundResponse` and `StreamingStorageResponse`, and both are Structs.
6. Guard each `_make_special_middleware_sentinel` block with `type(raw) not in _PLAIN_JSON_TYPES`. Every memo type makes that probe return `None` today, so the guard changes no response. If t08 restored its before files and `_PLAIN_JSON_TYPES` does not exist, the guard is `type(raw) is not dict and type(raw) is not list`.
7. `_handler_spec.py` imports `_PLAIN_JSON_TYPES` by name, so add `vertebra.server._handler_spec._PLAIN_JSON_TYPES` to the `fresh_json_type_memo` fixture in `test_hotpath_dispatch_and_freethreaded.py`, set to the same `plain` dict as the other modules. Skip this when step 6 uses the `dict`/`list` guard; drop it when the keep rule restores this task's before files.
8. `_resolve_async_storage_for_middleware`, `_coerce_middleware_response`, and `handle_exception_async` keep their signatures.

## Test Matrix

In `test_native_middleware_and_logging.py`, through an app with one app middleware and one route middleware:

| Test | Assertion |
| --- | --- |
| Handler error with `type_encoders` | The error response body uses the route's encoder, as before |
| Error in app middleware | `_run_worker_middleware_request` still returns the base context's error response |
| Sync handler returning an awaitable | The awaited value is the response body |
| Async storage result under middleware | A `StreamingStorageResponse` backed by an async store is loaded and served |
| `BackgroundResponse` wrapping storage | Storage resolved, background task runs once |
| Plain Struct and `dict` | JSON body and status unchanged |
| `TopicSubscription` under middleware | Still served through the sentinel path |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/server/_dispatch.py src/py/vertebra/server/_handler_spec.py src/py/tests/unit/framework/test_native_middleware_and_logging.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
uv run --no-sync mypy src/py/vertebra/server/_dispatch.py src/py/vertebra/server/_handler_spec.py
uv run --no-sync pytest src/py/tests/unit/framework/test_native_middleware_and_logging.py src/py/tests/unit/server/test_dispatch_handler_spec.py src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py -q --tb=short
```

Then run the chapter's nested-annotation check with `CHECK_FILE=src/py/vertebra/server/_dispatch.py`; it must still pass after the `_worker_endpoint` edits.

Benchmark: `app_middleware_request` and `route_middleware_invoke` with the chapter's measurement protocol. The keep rule applies to the four trims together: they stay if either case improves by more than the spread and neither is slower than its before median by more than the spread.

## Acceptance Criteria

- `_handler_spec.py` no longer carries `from __future__ import annotations`.
- Every row passes.
- The trims stay under the rule above, or are restored with the result recorded. The commit body records both cases.

[^worker-pipeline]: repo:src/py/vertebra/server/_dispatch.py::_compile_worker_middleware_pipeline
[^worker-request]: repo:src/py/vertebra/server/_dispatch.py::_run_worker_middleware_request
[^route-mw]: repo:src/py/vertebra/server/_handler_spec.py::_wrap_route_middleware_spec
[^resolve]: repo:src/py/vertebra/server/_handler_spec.py::_resolve_async_storage_for_middleware
[^sentinel]: repo:src/py/vertebra/server/_responses.py::_make_special_middleware_sentinel
