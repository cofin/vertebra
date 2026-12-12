---
type: Task
id: "perf-headroom:ch04:t03"
chapter_id: ch04-python-request-path
title: Benchmarks for scoped DI and mounted apps
description: Add micro-benchmark cases for unguarded and guarded request-scoped DI invokers that build a DIContext, and for a mounted Vertebra app answering a route hit and a 404.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: ["perf-headroom:ch04:t02"]
read_set:
  - tools/benchmarks/micro.py
  - src/py/tests/unit/tools/test_benchmarks_cli.py
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_guards.py
  - src/py/vertebra/server/_vertebra_mount.py
files:
  - tools/benchmarks/micro.py
tests:
  - src/py/tests/unit/tools/test_benchmarks_cli.py
estimated_loc: 190
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: micro-di
    resource: repo:tools/benchmarks/micro.py::benchmark_di_guard_invoke
    title: "Existing DI benchmark to mirror"
  - id: scoped-unguarded
    resource: repo:src/py/vertebra/server/_handler_spec.py::_build_sync_scoped_unguarded
    title: "Unguarded scoped sync invoker"
  - id: scoped-guarded
    resource: repo:src/py/vertebra/server/_guards.py::_build_sync_scoped_guarded_req
    title: "Guarded scoped sync invoker"
  - id: mount
    resource: repo:src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner
    title: "Mounted app runner"
tags: [benchmarks, di, mounts]
---

# ch04:t03 — Benchmarks for Scoped DI and Mounted Apps

## Objective & Scope Boundary

Scoped DI and mounted-app routing get micro-benchmark cases, so t12, t13, and t14 have before numbers and original-tree numbers (R4.10).
`benchmark_di_guard_invoke` uses plain sync providers, which can compile to an `_invoke_sync_fast` invoker that builds no `DIContext` [^micro-di]. The new DI cases use generator providers, which force a scoped invoker.

## Bounded Read Manifest

- `tools/benchmarks/micro.py::benchmark_di_guard_invoke` [^micro-di].
- `src/py/vertebra/server/_handler_spec.py::_build_sync_scoped_unguarded` and its `_name_invoker` names [^scoped-unguarded].
- `src/py/vertebra/server/_guards.py::_build_sync_scoped_guarded_req` [^scoped-guarded].
- `src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner` — re-read `__init__` and `handle`, and build the runner with the constructor as it stands [^mount]. The constructor takes `app`, and keyword-only `prefix`, `joined_prefix`, `context`, `middlewares`, `children`, `parent_middlewares`, `parent_context`, and `executor`.

## Contracts & Edge Cases

1. Add these cases:

| Function | Sample name | Shape |
| --- | --- | --- |
| `benchmark_di_scoped_invoke` | `di_scoped_invoke` | Unguarded sync route with `tenant: Annotated[str, Dependency("tenant")]`; `Provider(provide_tenant, scope="request")` where `provide_tenant(request)` is a generator that yields the `x-tenant` header and increments a `teardowns` counter local to the case in its `finally` block |
| `benchmark_di_scoped_guarded_invoke` | `di_scoped_guarded_invoke` | Same route plus `guards=(allow_guard,)` with `allow_guard(request) -> True` |
| `benchmark_mounted_app_route_hit` | `mounted_app_route_hit` | `MountedAppRunner` at prefix `/api` over an app with 24 `GET /r0` to `/r23` routes returning `dict`; times `handle` for `GET /api/r12` |
| `benchmark_mounted_app_not_found` | `mounted_app_not_found` | Same runner; times `handle` for `GET /api/missing` |

- Both DI probes call the invoker once and raise `RuntimeError` unless the payload is `{"tenant": "acme"}` and `teardowns` rose by exactly one. A teardown runs only when the invoker builds and closes a `DIContext`; an invoker name check would also accept `_invoke_unscoped`, which builds none.
- The mount cases drive `runner.handle(request)` with `_drive_ready`. If it suspends, use a dedicated event loop as `benchmark_host_fastpath_dispatch` does.
- Each mount run builds its request with `Request.from_parts`, because `handle` writes `request.state`.
- `handle` strips the prefix by slicing and does not check it, because the worker routes only paths under the prefix to the runner. Every benchmark path therefore starts with `/api`.
- The mount probes check status `200` with the route's JSON, and status `404`.
- Register the four cases in `run_all_micro_benchmarks` after t02's cases, with Google-style docstrings.
2. Record original-tree numbers for the four cases, five runs each, in the commit body.

## Test Matrix

In `test_benchmarks_cli.py`:

| Test | Assertion |
| --- | --- |
| `test_micro_benchmarks_emit_expected_keys` | Expected set gains the four names |
| New parametrized `test_scoped_di_and_mount_benchmarks_report_samples` | Each function at `iterations=2` returns its name and positive timings |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check tools/benchmarks/micro.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync mypy tools/benchmarks/micro.py src/py/tests/unit/tools/test_benchmarks_cli.py
uv run --no-sync pytest src/py/tests/unit/tools/test_benchmarks_cli.py -q --tb=short
```

## Acceptance Criteria

- Every row passes, both DI probes confirm one teardown per call, and the commit body lists original-tree numbers for all four cases.
- `run_all_micro_benchmarks` registers 33 cases: 17 before ch07, 2 from ch07:t01, and 14 from t01 to t03. The commit body states the count for t15.

[^micro-di]: repo:tools/benchmarks/micro.py::benchmark_di_guard_invoke
[^scoped-unguarded]: repo:src/py/vertebra/server/_handler_spec.py::_build_sync_scoped_unguarded
[^scoped-guarded]: repo:src/py/vertebra/server/_guards.py::_build_sync_scoped_guarded_req
[^mount]: repo:src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner
