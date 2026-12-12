---
type: Task
id: "perf-headroom:ch04:t06"
chapter_id: ch04-python-request-path
title: Exact dict and list skip the async and coerced ladders
description: _await_async_item and _submit_coerced send an exact dict or list straight to the JSON submit instead of walking _dispatch_special_return.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch04:t02"]
read_set:
  - src/py/vertebra/server/_responses.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/server/_server_doubles.py
  - tools/benchmarks/micro.py
files:
  - src/py/vertebra/server/_responses.py
tests:
  - src/py/tests/unit/server/test_dispatch.py
estimated_loc: 140
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: await-item
    resource: repo:src/py/vertebra/server/_responses.py::_await_async_item
    title: "Async result submit"
  - id: submit-coerced
    resource: repo:src/py/vertebra/server/_responses.py::_submit_coerced
    title: "Coerced result submit"
  - id: ladder
    resource: repo:src/py/vertebra/server/_responses.py::_dispatch_special_return
    title: "Special-return ladder"
  - id: dispatch
    resource: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
    title: "Callers on the sync_thread and async paths"
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Measured ladder cost"
  - id: thread-case
    resource: repo:tools/benchmarks/micro.py::benchmark_dispatch_compiled_thread_batch
    title: "Thread-offloaded batch case from t02"
tags: [dispatch, json, performance]
---

# ch04:t06 — Exact `dict` and `list` Skip the Async and Coerced Ladders

## Objective & Scope Boundary

Async handlers off the native batch driver and thread-offloaded sync handlers stop spending about 1.7 µs per `dict` result in the special-return ladder (R4.1) [^headroom].
The change touches only `_await_async_item` [^await-item] and `_submit_coerced` [^submit-coerced]. t08 later generalizes the guard to the memo.

## Bounded Read Manifest

- `src/py/vertebra/server/_responses.py` — re-read `_await_async_item`, `_submit_coerced`, `_runs_before_send`, `_is_potential_special_return`, and `_dispatch_special_return` [^ladder].
- `src/py/vertebra/server/_dispatch.py::dispatch_batch` — the `sync_thread` loop and the `async_native` loop that reach these functions [^dispatch].
- `src/py/tests/unit/server/_server_doubles.py` — `_dispatch_collect`, `_SubmitCollector`.
- `tools/benchmarks/micro.py::benchmark_dispatch_compiled_thread_batch` — reaches `_submit_coerced` through the `sync_thread` loop with an inline executor [^thread-case].

## Contracts & Edge Cases

1. Annotation step: `_responses.py` already lacks `from __future__ import annotations`, and its `TYPE_CHECKING`-only names are quoted. Confirm with `! rg -n '^from __future__' src/py/vertebra/server/_responses.py`, record that the step is skipped, and run Mypy on `_responses.py` once before step 2. `_responses.py` defines no function inside a per-request function.
2. `_await_async_item`: directly after the `ctx.before_send and _runs_before_send(raw)` branch, add `raw_type = type(raw)` and `if raw_type is dict or raw_type is list:`. That branch calls `active_submit_raw(request_id, status_code, encode_json_bytes(raw), _JSON_CONTENT_TYPE_COMPACT)` when `active_submit_raw` is not `None`, else `active_submit(_coerce_response(raw, request_id, status_code=status_code))`, then returns.
3. The new branch has no `before_send` notify: `_runs_before_send` is `True` for every exact `dict` and `list`, so any configured hook already took the branch above.
4. `_submit_coerced`: as its first statement, the same exact-type check runs the existing JSON tail (raw submit or `_coerce_response`), then `_invoke_on_complete(on_complete, scheduler=scheduler)`, then returns.
5. A `dict` or `list` subclass still walks the ladder, so a subclass that defines `__aiter__` still streams.
6. The exception path is unchanged: an encode error inside the new branch reaches the same `except Exception` handler.

## Test Matrix

In `test_dispatch.py`, through `dispatch_batch` with the `submit=` and `submit_raw=` seams:

| Test | Assertion |
| --- | --- |
| Async `dict` | Status from the route, body equals `encode_json_bytes(result)`, `content-type: application/json` |
| Async `list` with `submit_raw` | `submit_raw` receives `(request_id, status, json_bytes, _JSON_CONTENT_TYPE_COMPACT)` |
| Async `dict` subclass with `__aiter__` | Response is streamed, as before |
| Async `dict` with a `before_send` hook | Hook runs once and its header is on the response |
| `sync_to_thread` `dict` | JSON body and status through `_submit_coerced` |
| `sync_to_thread` `dict` raising on encode | Same `500` as before |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/server/_responses.py src/py/tests/unit/server/test_dispatch.py
uv run --no-sync mypy src/py/vertebra/server/_responses.py
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py src/py/tests/unit/testing/test_background_response_and_direct_submit.py -q --tb=short
```

Benchmark: with the chapter's measurement protocol, `dispatch_compiled_async_batch` measures the `_await_async_item` guard and `dispatch_compiled_thread_batch` measures the `_submit_coerced` guard. The keep rule applies to each guard against its own case.

## Acceptance Criteria

- `_responses.py` still carries no `from __future__ import annotations`.
- Every row passes.
- `dispatch_compiled_async_batch` and `dispatch_compiled_thread_batch` each improve by more than the spread, or that guard is restored with the result recorded. The commit body records both cases.

[^await-item]: repo:src/py/vertebra/server/_responses.py::_await_async_item
[^submit-coerced]: repo:src/py/vertebra/server/_responses.py::_submit_coerced
[^ladder]: repo:src/py/vertebra/server/_responses.py::_dispatch_special_return
[^dispatch]: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
[^thread-case]: repo:tools/benchmarks/micro.py::benchmark_dispatch_compiled_thread_batch
