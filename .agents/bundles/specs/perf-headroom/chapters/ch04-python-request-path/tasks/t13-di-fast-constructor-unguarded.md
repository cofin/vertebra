---
type: Task
id: "perf-headroom:ch04:t13"
chapter_id: ch04-python-request-path
title: Unguarded scoped invokers use the DI fast constructor
description: Switch the unguarded sync and async scoped invokers in _handler_spec.py and the scoped argument resolver in _args.py from DIContext(...) to DIContext._compiled with per-route scope plans.
status: stable
state: pending
priority: P3
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch04:t10", "perf-headroom:ch04:t12"]
read_set:
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_args.py
  - src/py/vertebra/framework/di/_context.py
  - src/py/tests/unit/server/test_dispatch_handler_spec.py
files:
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_args.py
tests:
  - src/py/tests/unit/server/test_dispatch_handler_spec.py
estimated_loc: 180
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sync-unguarded
    resource: repo:src/py/vertebra/server/_handler_spec.py::_build_sync_scoped_unguarded
    title: "Unguarded scoped sync invokers"
  - id: async-unguarded
    resource: repo:src/py/vertebra/server/_handler_spec.py::_build_async_scoped_unguarded
    title: "Unguarded scoped async invokers"
  - id: arg-resolver
    resource: repo:src/py/vertebra/server/_args.py::_build_scoped_sync_arg_resolver
    title: "Scoped sync argument resolver"
  - id: compiled
    resource: repo:src/py/vertebra/framework/di/_context.py::DIContext
    title: "DIContext._compiled from t12"
tags: [di, performance]
---

# ch04:t13 — Unguarded Scoped Invokers Use the DI Fast Constructor

## Objective & Scope Boundary

Unguarded routes with request or handler scopes use the constructor t12 adds (R4.8) [^compiled].
The change covers `_build_sync_scoped_unguarded` [^sync-unguarded], `_build_async_scoped_unguarded` [^async-unguarded], and `_build_scoped_sync_arg_resolver` [^arg-resolver].

## Bounded Read Manifest

- `src/py/vertebra/server/_handler_spec.py` — re-read both builders and each `DIContext(` call inside them.
- `src/py/vertebra/server/_args.py::_build_scoped_sync_arg_resolver` and each `DIContext(` call inside it.
- `src/py/vertebra/framework/di/_context.py` — `_ScopePlan` and `DIContext._compiled` as t12 left them.
- `src/py/tests/unit/server/test_dispatch_handler_spec.py` — scoped invoker tests.

## Contracts & Edge Cases

1. Annotation step, as the chapter spec defines it: drop `from __future__ import annotations` from `_args.py`; quote `TYPE_CHECKING`-only names, the enclosing class, and names defined later in the module. Its nested functions are per-route resolvers and invokers built at compile time, so no nested-annotation check applies, but their annotations are evaluated when a route compiles. Run Mypy on it, then `uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/framework -q -x` once, before step 2. `_handler_spec.py` lost the import in t10.
2. Each builder creates its `_ScopePlan` objects once, as t12 does in `_guards.py`, and binds them as closure defaults beside `_reg`.
3. Each `DIContext(...)` call becomes `DIContext._compiled(plan, parent, seeds, request_params)`, with the same parent, seeds, and request parameters. `with` and `async with` blocks stay as they are.
4. Search `rg -n "DIContext\(" src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_args.py src/py/vertebra/server/_guards.py` returns no hits afterwards; every call in these files sits in a scoped invoker builder today.
5. Each plan's `seed_keys` is the key set `_build_request_seeds` returns for that route, so the chapter spec's precondition holds.
6. If t12's keep rule restored its before files, `_ScopePlan` and `_compiled` do not exist: run step 1 and the tests only, change no constructor call, and record that R4.8 completed with t12's restored result.

## Test Matrix

In `test_dispatch_handler_spec.py`:

| Test | Assertion |
| --- | --- |
| Request scope, sync and async | A request-scoped generator provider yields per request and tears down once per request |
| Request plus handler scope | The handler-scoped provider sees the request-scoped value |
| Lazy seed under a scoped invoker | A provider that calls `ctx.seed(...)` on one request does not change `missing_seeds` on the next |
| Route seed | A handler that injects `Route` receives the bound route |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_args.py src/py/tests/unit/server/test_dispatch_handler_spec.py
uv run --no-sync mypy src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_args.py
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch_handler_spec.py src/py/tests/unit/framework/test_di_context.py -q --tb=short
```

Benchmark: `di_scoped_invoke` with the chapter's measurement protocol. The keep rule applies.

## Acceptance Criteria

- `_args.py` no longer carries `from __future__ import annotations`.
- Every row passes and the search in step 4 is clean.
- `di_scoped_invoke` improves by more than the spread, or the conversion is restored with the result recorded. The commit body records the case.

[^sync-unguarded]: repo:src/py/vertebra/server/_handler_spec.py::_build_sync_scoped_unguarded
[^async-unguarded]: repo:src/py/vertebra/server/_handler_spec.py::_build_async_scoped_unguarded
[^arg-resolver]: repo:src/py/vertebra/server/_args.py::_build_scoped_sync_arg_resolver
[^compiled]: repo:src/py/vertebra/framework/di/_context.py::DIContext
