---
type: Task
id: "ch01-server-runtime:t20"
chapter_id: ch01-server-runtime
title: "Add micro-benchmark cases for dispatch paths"
description: "Add micro-benchmark cases to tools/benchmarks/micro.py for compiled-handler dispatch through partition_batch and dispatch_batch, params extraction, the DI and guard invoker, and the Starlette FastPath, then record the pre-cleanup baseline."
worksheet_format: compact
status: stable
state: pending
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
  - "src/py/vertebra/extensions/starlette/fastpath.py::FastPath"
  - "src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py"
files:
  - tools/benchmarks/micro.py
  - src/py/tests/unit/test_benchmarks_cli.py
tests:
  - src/py/tests/unit/test_benchmarks_cli.py
estimated_loc: 180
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
---

# Add micro-benchmark cases for dispatch paths

## Objective & Scope Boundary

`make bench-micro` measures header materialization, scope building, `Response` construction, serializers, `AsgiRunner` batches, Arrow, and provider streaming [^micro]. No case calls the code that the hot-path tasks in chapters 1, 2, and 6 change. This task adds four cases, then records the baseline those tasks compare against. Class: `equivalent`; it adds measurement only.

R10 note: `tools/benchmarks/micro.py` and `src/py/tests/unit/test_benchmarks_cli.py` belong to `ch12-tooling-enforcement`. This task edits them because every hot-path check in this spec depends on the new cases [^root-spec]. `ch12-tooling-enforcement` leaves these cases in place.

This task runs before every other task in the spec.

## Bounded Read Manifest

- `tools/benchmarks/micro.py`: `_time_callable`, `benchmark_asgi_dispatch_batch` as the model, and `run_all_micro_benchmarks`.
- `src/py/tests/unit/test_benchmarks_cli.py::test_micro_benchmarks_emit_expected_keys` for the expected sample names.
- `src/py/vertebra/server/_dispatch.py`: `compile_handler_table`, `partition_batch`, `dispatch_batch`.
- Guard and DI setup in `src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py`, to copy how a handler gets a guard and a request-scoped provider.
- `src/py/vertebra/extensions/starlette/fastpath.py::FastPath.from_app` and `dispatch`.

## Contracts & Edge Cases

Each case follows the shape of `benchmark_asgi_dispatch_batch`: build fixtures outside the timed callable, time only the call, and return a `MicroBenchSample`.

| Sample name | Timed call | Covers |
| --- | --- | --- |
| `dispatch_compiled_batch` | `partition_batch` then `dispatch_batch(..., async_mode=True)` over 8 native requests to one compiled sync handler, with `submit_raw` capturing into a list | Partitioning, invoker selection, result coercion |
| `params_extract_invoke` | The compiled `HandlerSpec` invoker for a handler that takes one path, one query, and one header parameter | `RequestParams.extract_and_validate` and argument assembly |
| `di_guard_invoke` | The compiled `HandlerSpec` invoker for a handler with one guard and one request-scoped provider | Guard enforcement, security context, DI kwargs |
| `host_fastpath_dispatch` | Starlette `FastPath.dispatch(scope, receive, send)` for one opted-in route, with the scope from `Request.asgi_scope()` | ASGI host fast path |

- Build requests with `Request.from_parts(..., handler_id=...)` and compile handlers with `compile_handler_table`.
- Use an `EventLoopPool(size=1)` for `dispatch_batch`. Create it, and the event loop that drives `host_fastpath_dispatch`, outside the timed callable. Close both after timing.
- Call `dispatch_batch` through its current signature. Blocked tasks `t06`, `t07`, and `t08` update this call when they change the signature.
- Starlette comes from the dev install (`uv sync --all-extras`). Import it at module level through `import_optional`, as the module already does for optional dependencies.
- Register the four cases in `run_all_micro_benchmarks` and add their names to the expected set in `test_micro_benchmarks_emit_expected_keys`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Suite keys | `run_all_micro_benchmarks(iterations=5)` | Twelve sample names, each with `median_ns > 0` |
| Dispatch case output | Captured `submit_raw` list after one call | Eight items |
| Fast path case output | One `dispatch` call | Returns a `(status, headers, body)` tuple, not `None` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/test_benchmarks_cli.py -q --tb=short
uv run --no-sync ruff check tools/benchmarks/micro.py src/py/tests/unit/test_benchmarks_cli.py
make bench-micro
make bench-baseline NAME=pre-cleanup
```

Run `make dev` before this task. Record the `make bench-micro` output for the four new cases in `verification_evidence`.

## Acceptance Criteria

- `make bench-micro` prints the four new sample names.
- The `pre-cleanup` baseline exists and contains the four new samples.
- The listed test and Ruff pass.

[^micro]: `tools/benchmarks/micro.py` — Python micro-benchmark suite run by make bench-micro.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Hot-path benchmark rule and R10 scope ownership.
