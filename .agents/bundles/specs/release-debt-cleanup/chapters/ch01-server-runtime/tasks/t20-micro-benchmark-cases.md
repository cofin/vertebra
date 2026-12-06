---
type: Task
id: "ch01-server-runtime:t20"
chapter_id: ch01-server-runtime
title: "Add micro-benchmark cases for dispatch, cache, and broker paths"
description: "Add seven micro-benchmark cases to tools/benchmarks/micro.py covering native compiled-handler sync and async batch dispatch, params extraction, DI and guard invocation, Starlette FastPath, SyncCacheStore memory hit/miss, and LeaseBroker checkout, then record the pre-cleanup baseline on a consistent build profile."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "tools/benchmarks/micro.py::run_all_micro_benchmarks"
  - "tools/benchmarks/micro.py::benchmark_asgi_dispatch_batch"
  - "tools/benchmarks/micro.py::_time_callable"
  - "src/py/tests/unit/test_benchmarks_cli.py::test_micro_benchmarks_emit_expected_keys"
  - "src/py/vertebra/server/_dispatch.py::partition_batch"
  - "src/py/vertebra/server/_dispatch.py::dispatch_batch"
  - "src/py/vertebra/server/_dispatch.py::compile_handler_table"
  - "src/py/vertebra/server/worker.py::Worker._process_batch"
  - "src/py/vertebra/extensions/starlette/fastpath.py::FastPath"
  - "src/py/vertebra/cache/__init__.py::SyncCacheStore"
  - "src/py/vertebra/_vertebra.pyi::LeaseBroker"
  - "src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py"
files:
  - tools/benchmarks/micro.py
  - src/py/tests/unit/test_benchmarks_cli.py
tests:
  - src/py/tests/unit/test_benchmarks_cli.py
estimated_loc: 280
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: 4b00a0cd
last_reviewed_commit: null
verification_evidence: "pytest test_benchmarks_cli.py 9/9, ruff/mypy/pyright exit 0, pre-cleanup baseline recorded on debug maturin develop profile and bench-check PASSED"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: 4b00a0cd
sources:
  - id: micro
    resource: tools/benchmarks/micro.py
    title: "Python micro-benchmark suite run by make bench-micro"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Hot-path benchmark rule and R10 scope ownership"
tags:
  - benchmarks
  - hot-path
  - dispatch
  - cache
  - broker
---

# Add micro-benchmark cases for dispatch, cache, and broker paths

## Objective & Scope Boundary

`make bench-micro` measures header materialization, scope building, `Response` construction, serializers, `AsgiRunner` batches, Arrow, and provider streaming [^micro]. Add seven cases covering the hot paths that chapters 1, 2, 6, and 8 modify, then record the `pre-cleanup` baseline on a consistent build profile. Class: `equivalent`; measurement only.

R10 note: `tools/benchmarks/micro.py` and `src/py/tests/unit/test_benchmarks_cli.py` belong to `ch12-tooling-enforcement`. This task edits them because every hot-path check in this spec depends on the new cases [^root-spec]. `ch12-tooling-enforcement` leaves these cases in place, and `ch12:t16` aligns the `Makefile` default `BASELINE=pre-cleanup` and Criterion re-run.

This task runs before every other hot-path task in the spec.

## Bounded Read Manifest

- `tools/benchmarks/micro.py`: `_time_callable`, `benchmark_asgi_dispatch_batch` as the model, and `run_all_micro_benchmarks`.
- `src/py/tests/unit/test_benchmarks_cli.py::test_micro_benchmarks_emit_expected_keys` for the expected sample names.
- `src/py/vertebra/server/_dispatch.py`: `compile_handler_table`, `partition_batch`, `dispatch_batch`, `_invoke_compiled_async`, `_await_async_item`.
- `src/py/vertebra/server/worker.py::Worker._process_batch` for the native batch submit path (`use_native_batch_submit = True` via `submit_response_raw`).
- Guard and DI setup in `src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py`.
- `src/py/vertebra/extensions/starlette/fastpath.py::FastPath.from_app` and `dispatch`.
- `src/py/vertebra/cache/__init__.py::SyncCacheStore` and `src/py/vertebra/_vertebra.pyi::LeaseBroker`.

## Contracts & Edge Cases

Each case follows `benchmark_asgi_dispatch_batch`: build fixtures outside the timed callable, time only the call, and return a `MicroBenchSample`.

| Sample name | Timed call | Covers |
| --- | --- | --- |
| `dispatch_compiled_batch` | Native sync batch fast path (`use_native_batch_submit = True` via `submit_response_raw` / `Worker._process_batch` or native sink) over 8 native requests to one compiled sync handler | Partitioning, native batch fast loop, inline sync result coercion |
| `dispatch_compiled_async_batch` | Async handler batch dispatch driving `_invoke_compiled_async` and `_await_async_item` over 8 native requests on `EventLoopPool(size=1)` | Async invoker, coroutine scheduling, async response submission |
| `params_extract_invoke` | Compiled `HandlerSpec` invoker for a handler taking one path, one query, and one header parameter | `RequestParams.extract_and_validate` and argument assembly |
| `di_guard_invoke` | Compiled `HandlerSpec` invoker for a handler with one guard and one request-scoped provider | Guard enforcement, security context, DI kwargs |
| `host_fastpath_dispatch` | Starlette `FastPath.dispatch(scope, receive, send)` for one opted-in route using `Request.asgi_scope()` | ASGI host fast path |
| `cache_memory_get_set` | `SyncCacheStore` in-memory `set` + `get` hit and `get` miss cycle | Sync memory cache hot path |
| `broker_lease_checkout` | `LeaseBroker` lease acquire and release checkout cycle | Shared-memory lease broker hot path |

- `dispatch_compiled_batch` must exercise the real native batch fast path (`use_native_batch_submit = True` via `submit_response_raw` / `Worker._process_batch` or a native sink), never a custom Python `submit_raw` callable that bypasses the native batch loop.
- Build requests with `Request.from_parts(..., handler_id=...)` and compile handlers with `compile_handler_table`.
- Create `EventLoopPool(size=1)`, the `host_fastpath_dispatch` loop, `SyncCacheStore`, and `LeaseBroker` outside timed callables and close/clean up after timing.
- Call `dispatch_batch` through its current signature; `t06`, `t07`, and `t08` update this call when they simplify the signature.
- Import Starlette at module level through `import_optional`, matching existing optional dependencies in `tools/benchmarks/micro.py`.
- Register all seven cases in `run_all_micro_benchmarks` and add all seven names to the expected set in `test_micro_benchmarks_emit_expected_keys`.
- Build-profile parity: build with a consistent profile (`make build` for release parity, or record the exact profile used — debug `make dev` vs release `make build` — in `verification_evidence`) before running `make bench-baseline NAME=pre-cleanup`, and use the same build profile for every `make bench-check BASELINE=pre-cleanup` comparison so numbers compare like-for-like.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Suite keys | `run_all_micro_benchmarks(iterations=5)` | Fifteen sample names, each with `median_ns > 0` |
| Native sync dispatch path | `dispatch_compiled_batch` | Exercises `use_native_batch_submit = True` over 8 requests |
| Async dispatch path | `dispatch_compiled_async_batch` | Submits 8 async responses through `_invoke_compiled_async` / `_await_async_item` |
| Cache and broker paths | `cache_memory_get_set`, `broker_lease_checkout` | Hit/miss and acquire/release succeed with `median_ns > 0` |
| Fast path output | One `host_fastpath_dispatch` call | Returns a `(status, headers, body)` tuple, not `None` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/test_benchmarks_cli.py -q --tb=short
uv run --no-sync ruff check tools/benchmarks/micro.py src/py/tests/unit/test_benchmarks_cli.py
make bench-micro
make bench-baseline NAME=pre-cleanup
make bench-check BASELINE=pre-cleanup
```

Run `make build` (or record the exact `make dev` profile if iterating in debug mode) before recording the baseline, and use the identical profile for every subsequent `make bench-check BASELINE=pre-cleanup`. Record the `make bench-micro` output for all seven new cases and the build profile in `verification_evidence`.

## Acceptance Criteria

- `make bench-micro` prints all seven new sample names.
- `dispatch_compiled_batch` exercises the native batch fast path (`use_native_batch_submit = True`).
- The `pre-cleanup` baseline exists, contains all seven new samples, and passes `make bench-check BASELINE=pre-cleanup` on the same build profile.
- The listed test and Ruff pass.

[^micro]: `tools/benchmarks/micro.py` — Python micro-benchmark suite run by make bench-micro.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Hot-path benchmark rule and R10 scope ownership.
