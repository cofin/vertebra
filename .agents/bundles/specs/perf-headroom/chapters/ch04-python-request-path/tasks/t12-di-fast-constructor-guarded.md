---
type: Task
id: "perf-headroom:ch04:t12"
chapter_id: ch04-python-request-path
title: DI fast constructor and guarded invokers
description: Add _ScopePlan and the private DIContext._compiled constructor, make the missing-seed set copy-on-write and the seeds view lazy, and switch the guarded scoped invokers to the fast constructor.
status: stable
state: pending
priority: P3
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch04:t03"]
read_set:
  - src/py/vertebra/framework/di/_context.py
  - src/py/vertebra/framework/di/_registry.py
  - src/py/vertebra/server/_guards.py
  - src/py/vertebra/server/_args.py
  - src/py/tests/unit/framework/test_di_context.py
files:
  - src/py/vertebra/framework/di/_context.py
  - src/py/vertebra/server/_guards.py
tests:
  - src/py/tests/unit/framework/test_di_context.py
estimated_loc: 250
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: context
    resource: repo:src/py/vertebra/framework/di/_context.py::DIContext
    title: "DIContext constructor, seed, and rebind_registry"
  - id: scope-seeds
    resource: repo:src/py/vertebra/framework/di/_registry.py::DIRegistry.scope_seeds
    title: "Declared seed lookup"
  - id: guarded-sync
    resource: repo:src/py/vertebra/server/_guards.py::_build_sync_scoped_guarded_req
    title: "Guarded scoped sync invokers"
  - id: guarded-async
    resource: repo:src/py/vertebra/server/_guards.py::_build_async_scoped_guarded_req
    title: "Guarded scoped async invokers"
  - id: request-seeds
    resource: repo:src/py/vertebra/server/_args.py::_build_request_seeds
    title: "Per-request seed mapping"
tags: [di, performance, free-threading]
---

# ch04:t12 — DI Fast Constructor and Guarded Invokers

## Objective & Scope Boundary

Guarded routes with request or handler scopes build each `DIContext` without a seed-dict copy, a registry seed lookup, a missing-set comprehension, or an eager `MappingProxyType` (R4.8) [^context].
This task adds the private constructor and converts the four guarded scoped builders in `_guards.py`. t13 converts the unguarded builders in `_handler_spec.py` and `_args.py`.

## Bounded Read Manifest

- `src/py/vertebra/framework/di/_context.py` — re-read `DIContext.__slots__`, `__init__`, `seeds`, `missing_seeds`, `seed`, `rebind_registry`, `enter_nested`, `_infer_scope`, `_EMPTY_SEEDS_MAP`, `_EMPTY_SEEDS_VIEW`.
- `src/py/vertebra/framework/di/_registry.py::DIRegistry.scope_seeds` [^scope-seeds].
- `src/py/vertebra/server/_guards.py` — `_build_sync_scoped_guarded_req`, `_build_sync_scoped_guarded`, `_build_async_scoped_guarded_req`, `_build_async_scoped_guarded`, and every `DIContext(` call inside them [^guarded-sync] [^guarded-async].
- `src/py/vertebra/server/_args.py::_build_request_seeds` — returns a fresh dict per request or the empty seed map [^request-seeds].

## Symbol & Signature Contracts

- `_ScopePlan` and `DIContext._compiled` follow the chapter spec's DI section, including its precondition: the seeds passed to `_compiled` have exactly the key set `plan.seed_keys`. `_ScopePlan.state()` reads `self._state` and returns it when set; otherwise it freezes the registry if needed, computes `declared = registry.scope_seeds(scope_index)` and `missing = frozenset(declared - seed_keys) or None`, and stores `(declared, missing)`.
- `DIContext._compiled(plan, parent, seeds, request_params)`:
  1. `declared, missing = plan.state()`;
  2. raise `DIContextClosedError` with today's message when `parent is not None and parent._closed`;
  3. `seed_dict = seeds if type(seeds) is dict and seeds else (dict(seeds) if seeds else _EMPTY_SEEDS_MAP)`;
  4. `self = cls.__new__(cls)` and assign every slot with the values `__init__` would assign, leaving `_seeds_view = None`.
- `_seeds_view` becomes `MappingProxyType[DependencyKey, Any] | None`. The `seeds` property builds and stores the view when it is `None`, returning `_EMPTY_SEEDS_VIEW` for `_EMPTY_SEEDS_MAP`. `__init__` keeps building it eagerly.
- `_missing_seeds` becomes `frozenset[DependencyKey] | None`. `__init__` and `rebind_registry` store a `frozenset`. `seed()` assigns `self._missing_seeds = self._missing_seeds.difference(seeds) or None` instead of `difference_update`.
- `seed()` sets `_seeds_view = None` when it replaces `_EMPTY_SEEDS_MAP` with a new dict.
- In `_guards.py`, each builder creates its `_ScopePlan` objects once, from `plan.req_scope_index`, `plan.handler_scope_index`, and the seed keys implied by `plan.seed_request`, `plan.seed_route`, and `plan.bound_route`. Each `DIContext(...)` call becomes `DIContext._compiled(...)`, and each `with` or `async with` block is unchanged.
- `DIContext.__init__` keeps its signature, validation, and error messages.

## Edge Cases & Error Semantics

- Two contexts from one plan share the `missing` frozenset. `seed()` on one replaces its own reference and leaves the other unchanged.
- A seeds `MappingProxyType` or other mapping is copied, as today. Only an exact non-empty `dict` is adopted; `_build_request_seeds` builds a new one per request.
- Registry freezing still happens on the first request, because `_ScopePlan` reads nothing until `state()` runs.
- Two threads computing `state()` at once store equal tuples; the single attribute write publishes both values together.
- A closed parent raises `DIContextClosedError` from `_compiled` with the same message as `__init__`.
- `missing_seeds` still returns a `frozenset`; `frozenset(frozenset_value)` returns the same object.

## Annotation Step

As the chapter spec defines it, on `_context.py`, `_guards.py`, and `test_di_context.py`:

- Drop `from __future__ import annotations`; quote `TYPE_CHECKING`-only names, the enclosing class, and names defined later in the module. `PreparedDIContext` annotates `DIContext`, which is defined below it. Place `_ScopePlan` above `DIContext`, or quote `"_ScopePlan"` in `_compiled`'s signature.
- Quote the annotations on `DIContext._resolve_plan_async._factory`, which is defined each time an async provider resolves. The builder closures in `_guards.py` are per-route and need no quoting beyond the rules above, but evaluate their annotations when a route compiles.
- Run Mypy on the three files, the nested-annotation check with `CHECK_FILE=src/py/vertebra/framework/di/_context.py`, and `uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/framework -q -x` once. The nested-annotation check is the proof that `_factory`'s annotations are quoted.
- Run `di_scoped_guarded_invoke` five times. The step is done only when its median is not slower than t03's original-tree number by more than the spread. Its provider is a sync generator, so `_factory` is never created and the comparison guards only against a general regression from the edit.
- Then the constructor change.

## Public-Seam Test Blueprint

In `test_di_context.py`:

| Test | Assertion |
| --- | --- |
| Same state as the public constructor | For seeds `None`, `{}`, a full seed dict, a partial seed dict, and a `MappingProxyType`, each case builds its own `_ScopePlan(registry, scope, i, seed_keys=frozenset(seeds or ()))`; a context from `_compiled(plan, ...)` and one from `DIContext(..., scope_index=i, allow_lazy_seeds=True)` with the same seeds agree on `scope`, `scope_index`, `seeds`, `missing_seeds`, `parent`, and resolved values |
| Copy-on-write | Two contexts from one plan; `seed()` on the first empties its `missing_seeds`; the second still reports the full set |
| Lazy view after `seed()` | A `_compiled` context with no seeds, then `seed({Request: req})`: `seeds` contains the request |
| Closed parent | `_compiled` under a closed parent raises `DIContextClosedError` |
| Freeze timing | Building a `_ScopePlan` leaves an unfrozen registry unfrozen; the first `_compiled` call freezes it |
| Guarded scoped route | A guarded route with a request-scoped generator provider returns the provider's value and runs its teardown once, sync and async |

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/framework/di/_context.py src/py/vertebra/server/_guards.py src/py/tests/unit/framework/test_di_context.py
uv run --no-sync mypy src/py/vertebra/framework/di/_context.py src/py/vertebra/server/_guards.py
uv run --no-sync pytest src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py -q --tb=short
```

Benchmark: `di_scoped_guarded_invoke` and `di_guard_invoke` with the chapter's measurement protocol. The keep rule applies to `di_scoped_guarded_invoke`; `di_guard_invoke` must not be slower than its before median by more than the spread.

## Acceptance Criteria

- `_context.py`, `_guards.py`, and `test_di_context.py` no longer carry `from __future__ import annotations`, and the nested-annotation check passes for `_context.py`.
- No public name changes, so no stub changes.
- Every row passes.
- `di_scoped_guarded_invoke` improves by more than the spread, or the constructor change is restored with the result recorded. The commit body records both cases and the annotation-step run.

## Notes & Discoveries

- If the keep rule restores the before files, `_ScopePlan` and `DIContext._compiled` do not exist. t13 then runs only its annotation step on `_args.py` and its tests, makes no constructor change, and records that R4.8 completed with t12's restored result.

[^context]: repo:src/py/vertebra/framework/di/_context.py::DIContext
[^scope-seeds]: repo:src/py/vertebra/framework/di/_registry.py::DIRegistry.scope_seeds
[^guarded-sync]: repo:src/py/vertebra/server/_guards.py::_build_sync_scoped_guarded_req
[^guarded-async]: repo:src/py/vertebra/server/_guards.py::_build_async_scoped_guarded_req
[^request-seeds]: repo:src/py/vertebra/server/_args.py::_build_request_seeds
