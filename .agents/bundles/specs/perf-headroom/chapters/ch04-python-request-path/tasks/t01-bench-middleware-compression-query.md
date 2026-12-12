---
type: Task
id: "perf-headroom:ch04:t01"
chapter_id: ch04-python-request-path
title: Benchmarks for middleware, compression, and query parsing
description: Add six micro-benchmark cases covering the worker middleware pipeline, route middleware, the zstd and brotli compression fallback, and single- and multi-value query parsing, and record original-tree numbers for them and for five existing cases.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - tools/benchmarks/micro.py
  - src/py/tests/unit/tools/test_benchmarks_cli.py
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/framework/middleware/_builtin.py
  - src/py/vertebra/framework/params/_request.py
  - .agents/bundles/specs/perf-headroom/chapters/ch07-bridge-submit-path/tasks/t01-bench-cases.md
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
  - id: micro
    resource: repo:tools/benchmarks/micro.py::run_all_micro_benchmarks
    title: "Micro-benchmark registry"
  - id: bench-tests
    resource: repo:src/py/tests/unit/tools/test_benchmarks_cli.py::test_micro_benchmarks_emit_expected_keys
    title: "Expected sample names"
  - id: worker-mw
    resource: repo:src/py/vertebra/server/_dispatch.py::_run_worker_middleware_request
    title: "Worker middleware request runner"
  - id: compression
    resource: repo:src/py/vertebra/framework/middleware/_builtin.py::CompressionMiddleware
    title: "Python compression fallback"
  - id: query
    resource: repo:src/py/vertebra/framework/params/_request.py::_parse_query_multi_dict
    title: "Query parsers"
  - id: ch07-bench
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch07-bridge-submit-path/tasks/t01-bench-cases.md
    title: "ch07 cases added to the same files first"
tags: [benchmarks, middleware, compression, query]
---

# ch04:t01 — Benchmarks for Middleware, Compression, and Query Parsing

## Objective & Scope Boundary

The middleware pipeline, the compression fallback, and query parsing get micro-benchmark cases, so t04, t05, and t10 have before numbers (R4.10) [^micro].
This task also records the original-tree numbers the chapter's annotation step compares against. It changes no code under `src/py/vertebra`.

## Bounded Read Manifest

- `tools/benchmarks/micro.py` — `_time_callable`, `_drive_ready`, `benchmark_params_extract_invoke`, `benchmark_dispatch_compiled_batch`, `run_all_micro_benchmarks`, and the two cases and `_BenchItem` ch07:t01 added [^ch07-bench].
- `src/py/tests/unit/tools/test_benchmarks_cli.py` — `test_micro_benchmarks_emit_expected_keys` as ch07:t01 left it, and the per-case tests below it [^bench-tests].
- `src/py/vertebra/server/_dispatch.py` — re-read `_compile_worker_middleware_pipeline` and `_run_worker_middleware_request` [^worker-mw]; stop for `/flow:revise` if either has moved or changed signature since the plan commit.
- `src/py/vertebra/framework/middleware/_builtin.py::CompressionMiddleware.__call__` [^compression].
- `src/py/vertebra/framework/params/_request.py` — `_parse_query_dict`, `_parse_query_multi_dict` [^query].

## Contracts & Edge Cases

1. Annotation step: ch07:t01 drops `from __future__ import annotations` from `micro.py` and `test_benchmarks_cli.py`. Confirm with `rg -n "^from __future__" tools/benchmarks/micro.py src/py/tests/unit/tools/test_benchmarks_cli.py`; if either still has it, drop it, quote what Mypy reports, and run Mypy and the test module before adding cases.
2. Rebase on ch07:t01: keep its two cases, their registry entries, and their expected names; add the cases below after them.
3. Add these functions, each `(iterations: int = 2000) -> MicroBenchSample` with a Google-style docstring, each with a probe that raises `RuntimeError` on an unexpected result before timing, as the existing cases do.

| Function | Sample name | Timed call |
| --- | --- | --- |
| `benchmark_app_middleware_request` | `app_middleware_request` | `_drive_ready(_run_worker_middleware_request(pipeline, req, ctx, sink))` with one pass-through async app middleware around a sync `dict` route; `pipeline` from `_compile_worker_middleware_pipeline((mw,), compiled, ctx, None)`, `ctx = ExceptionDispatchContext()` |
| `benchmark_route_middleware_invoke` | `route_middleware_invoke` | `_drive_ready(invoker(req))` for a sync `dict` route declared with `middleware=[mw]` |
| `benchmark_compression_middleware_zstd` | `compression_middleware_zstd` | `_drive_ready(mw(req, call_next))`; `CompressionConfig(backend="zstd", minimum_size=256)`, `accept-encoding: zstd`, `call_next` returns a new 2 KB `application/json` `Response` |
| `benchmark_compression_middleware_brotli` | `compression_middleware_brotli` | Same with `backend="brotli"` and `accept-encoding: br` |
| `benchmark_query_parse` | `query_parse` | `_parse_query_dict("page=2&limit=25&sort=name&order=asc")` |
| `benchmark_query_parse_multi` | `query_parse_multi` | `_parse_query_multi_dict("tag=a&tag=b&page=2&limit=25")` |

- Re-read the argument order of `_compile_worker_middleware_pipeline` and `_run_worker_middleware_request` before writing the calls above; build them with the signatures as they stand.
- The 2 KB body is `encode_json_bytes` of a fixed list of 40 small dicts; the probe checks its length is between 1,800 and 2,600 bytes.
- The compression probe accepts status `200` with `content-encoding` equal to the backend token or absent, because neither module may be installed.
- The middleware probes check status `200` and the JSON body. A coroutine that suspends makes `_drive_ready` raise; switch that case to a dedicated event loop as `benchmark_host_fastpath_dispatch` does.
- Register all six in `run_all_micro_benchmarks` after `benchmark_params_extract_invoke`.
4. Record original-tree numbers on the tree as it stands before any ch04 source change: five runs each with the chapter's measurement command for the six new cases and for `dispatch_compiled_batch`, `dispatch_compiled_async_batch`, `params_extract_invoke`, `di_guard_invoke`, and `serializers_msgpack_json`. The commit body lists the eleven medians and spreads.

## Test Matrix

In `test_benchmarks_cli.py`:

| Test | Assertion |
| --- | --- |
| `test_micro_benchmarks_emit_expected_keys` | Expected set keeps ch07's names and gains the six names |
| New parametrized `test_request_path_benchmarks_report_samples` | Each new function at `iterations=2` returns its name, `iterations == 2`, `median_ns > 0`, `ops_per_sec > 0` |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check tools/benchmarks/micro.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync mypy tools/benchmarks/micro.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync pytest src/py/tests/unit/tools/test_benchmarks_cli.py -q --tb=short
```

## Acceptance Criteria

- Neither file carries `from __future__ import annotations`.
- Every row passes, and the commit body lists original-tree numbers for all eleven cases.

[^micro]: repo:tools/benchmarks/micro.py::run_all_micro_benchmarks
[^bench-tests]: repo:src/py/tests/unit/tools/test_benchmarks_cli.py::test_micro_benchmarks_emit_expected_keys
[^worker-mw]: repo:src/py/vertebra/server/_dispatch.py::_run_worker_middleware_request
[^compression]: repo:src/py/vertebra/framework/middleware/_builtin.py::CompressionMiddleware
[^query]: repo:src/py/vertebra/framework/params/_request.py::_parse_query_multi_dict
[^ch07-bench]: repo:.agents/bundles/specs/perf-headroom/chapters/ch07-bridge-submit-path/tasks/t01-bench-cases.md
