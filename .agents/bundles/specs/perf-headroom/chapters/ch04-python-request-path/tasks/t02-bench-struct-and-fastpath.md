---
type: Task
id: "perf-headroom:ch04:t02"
chapter_id: ch04-python-request-path
title: Benchmarks for Struct batches, thread-offloaded batches, and the wrapped ASGI fastpath
description: Add micro-benchmark cases for sync and async batches that return a plain msgspec Struct, for a sync_to_thread batch run through an inline executor, and for a Starlette app served through wrap_asgi_fastpath with a native AsgiProtocol send.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: ["perf-headroom:ch04:t01"]
read_set:
  - tools/benchmarks/micro.py
  - src/py/tests/unit/tools/test_benchmarks_cli.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/_fastpath.py
  - src/py/vertebra/_vertebra.pyi
files:
  - tools/benchmarks/micro.py
tests:
  - src/py/tests/unit/tools/test_benchmarks_cli.py
estimated_loc: 230
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: micro-sync
    resource: repo:tools/benchmarks/micro.py::benchmark_dispatch_compiled_batch
    title: "Sync native batch benchmark to mirror"
  - id: micro-async
    resource: repo:tools/benchmarks/micro.py::benchmark_dispatch_compiled_async_batch
    title: "Async batch benchmark to mirror"
  - id: micro-host
    resource: repo:tools/benchmarks/micro.py::benchmark_host_fastpath_dispatch
    title: "Starlette fastpath benchmark to mirror"
  - id: drive-ready
    resource: repo:tools/benchmarks/micro.py::_drive_ready
    title: "Loop-free coroutine driver"
  - id: sync-thread
    resource: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
    title: "sync_thread loop and its executor parameter"
  - id: fastpath
    resource: repo:src/py/vertebra/server/_fastpath.py::wrap_asgi_fastpath
    title: "Wrapped ASGI fastpath"
  - id: stubs
    resource: repo:src/py/vertebra/_vertebra.pyi
    title: "AsgiProtocol constructor and send_raw_response"
tags: [benchmarks, dispatch, msgspec, asgi]
---

# ch04:t02 — Benchmarks for Struct Batches, Thread-Offloaded Batches, and the Wrapped ASGI Fastpath

## Objective & Scope Boundary

Struct-returning batches, thread-offloaded batches, and the wrapped ASGI fastpath get micro-benchmark cases, so t06, t08, t09, and t11 have before numbers (R4.10).
`benchmark_host_fastpath_dispatch` calls the dispatcher directly and never reaches `send_asgi_direct` [^micro-host], so the wrapped path needs its own case.
No case today reaches `_submit_coerced` through the `sync_thread` loop of `dispatch_batch` [^sync-thread]; `dispatch_compiled_thread_batch` does, with no thread hand-off in the timing.

## Bounded Read Manifest

- `tools/benchmarks/micro.py` — `benchmark_dispatch_compiled_batch` [^micro-sync], `benchmark_dispatch_compiled_async_batch` [^micro-async], `benchmark_host_fastpath_dispatch` [^micro-host], `_drive_ready` [^drive-ready], and the `_BenchItem` Struct ch07:t01 added.
- `src/py/vertebra/server/_dispatch.py::dispatch_batch` — the `partitioned.sync_thread` loop, `_dispatch_sync_item`, and the `executor` parameter.
- `src/py/vertebra/server/_fastpath.py` — `wrap_asgi_fastpath` and its `has_native_send_state and has_prebuffered_body` branch [^fastpath].
- `src/py/vertebra/_vertebra.pyi` — `AsgiProtocol.__new__`, `receive`, `send_raw_response`, `started`, `take_response` [^stubs].
- `src/py/vertebra/extensions/_web/fastpath_base.py` — `wrap_asgi`.

## Contracts & Edge Cases

1. Reuse ch07:t01's module-level `_BenchItem` Struct; re-read its fields and confirm it has no `to_fastpath_tuple` or `iter_tasks`. Do not define a second Struct.
2. Add `_InlineExecutor(ThreadPoolExecutor)` whose `submit(fn, /, *args, **kwargs)` runs `fn(*args, **kwargs)` on the calling thread and returns a completed `Future` holding the result or the exception.
3. Add these cases with Google-style docstrings and register them in `run_all_micro_benchmarks` after t01's cases:

| Function | Sample name | Shape |
| --- | --- | --- |
| `benchmark_dispatch_compiled_struct_batch` | `dispatch_compiled_struct_batch` | Copy of `benchmark_dispatch_compiled_batch`; the handler returns a `_BenchItem` |
| `benchmark_dispatch_compiled_async_struct_batch` | `dispatch_compiled_async_struct_batch` | Copy of `benchmark_dispatch_compiled_async_batch`; the guarded async handler returns a `_BenchItem` |
| `benchmark_dispatch_compiled_thread_batch` | `dispatch_compiled_thread_batch` | Eight requests to `@get("/bench/thread/{item_id}", sync_to_thread=True)` returning a `dict`; `run()` calls `dispatch_batch(plan, (), None, submit=on_submit, submit_raw=on_submit_raw, executor=inline)` with counting callbacks as in the async case |
| `benchmark_asgi_fastpath_wrapped` | `asgi_fastpath_wrapped` | `StarletteDirectRouteDispatcher.from_app(app).wrap_asgi(app)` for the app in `benchmark_host_fastpath_dispatch`; each run builds `AsgiProtocol(b"", 1)` and drives `wrapped(req.asgi_scope(), protocol.receive, protocol)` |

- The sync Struct case keeps native submit, so it runs the production sync ladder in `dispatch_batch`. The async Struct case and the thread case use the `submit=` seam, which stays (root Non-Goal); they run `_await_async_item` and `_submit_coerced`.
- The thread case probe raises `RuntimeError` unless `compiled[hid].sync_to_thread` is true, `partition_batch` puts all eight requests in `sync_thread`, and the callbacks count eight JSON submits.
- `asgi_fastpath_wrapped` probes once with `_drive_ready`. When the probe completes, `run()` uses `_drive_ready`, so the timing carries no event-loop step. When the probe raises (the coroutine suspends or needs a running loop), `run()` uses a dedicated loop and `loop.run_until_complete`, as `benchmark_host_fastpath_dispatch` does, and the commit body says so.
- The fastpath probe reads `protocol.take_response()` and checks status `200` and a JSON body with `"item_id"`. Verify the `AsgiProtocol` constructor arguments against the stub first.
- `asgi_fastpath_wrapped` raises `RuntimeError` when Starlette is missing, as `benchmark_host_fastpath_dispatch` does.
4. Record original-tree numbers for the four cases, five runs each, in the commit body.

## Test Matrix

In `test_benchmarks_cli.py`:

| Test | Assertion |
| --- | --- |
| `test_micro_benchmarks_emit_expected_keys` | Expected set gains the four names |
| New `test_struct_batch_benchmarks_submit_json` | `benchmark_dispatch_compiled_struct_batch(iterations=2)` with a spy on `_dispatch.submit_batch_raw`, as `test_dispatch_compiled_batch_uses_native_batch_submit` does, sees only JSON items with `_JSON_CONTENT_TYPE_COMPACT` |
| New parametrized `test_thread_and_wrapped_benchmarks_report_samples` | `benchmark_dispatch_compiled_thread_batch` and `benchmark_asgi_fastpath_wrapped` at `iterations=2` return their names with positive timings |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check tools/benchmarks/micro.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync mypy tools/benchmarks/micro.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync pytest src/py/tests/unit/tools/test_benchmarks_cli.py -q --tb=short
```

## Acceptance Criteria

- `micro.py` defines one `_BenchItem`.
- Every row passes, and the commit body lists original-tree numbers for all four cases and how `asgi_fastpath_wrapped` is driven.

[^micro-sync]: repo:tools/benchmarks/micro.py::benchmark_dispatch_compiled_batch
[^micro-async]: repo:tools/benchmarks/micro.py::benchmark_dispatch_compiled_async_batch
[^micro-host]: repo:tools/benchmarks/micro.py::benchmark_host_fastpath_dispatch
[^drive-ready]: repo:tools/benchmarks/micro.py::_drive_ready
[^sync-thread]: repo:src/py/vertebra/server/_dispatch.py::dispatch_batch
[^fastpath]: repo:src/py/vertebra/server/_fastpath.py::wrap_asgi_fastpath
[^stubs]: repo:src/py/vertebra/_vertebra.pyi
