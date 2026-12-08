---
type: Task
id: "ch02-framework:t04"
chapter_id: ch02-framework
title: "Share DI seed/kwarg code and add lock-free cell fast path"
description: "Add a lock-free _CELL_READY fast path in _resolve_plan_sync and _resolve_plan_async, precompute ProviderPlan.has_params, merge DIContext._resolve_seed_param into _resolve_seed_fast with positional args, share kwarg loops if non-regressing, and inline _invoke_callable."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/di/_context.py::DIContext._resolve_plan_sync"
  - "src/py/vertebra/framework/di/_context.py::DIContext._resolve_plan_async"
  - "src/py/vertebra/framework/di/_context.py::DIContext._resolve_seed_param"
  - "src/py/vertebra/framework/di/_context.py::_resolve_seed_fast"
  - "src/py/vertebra/framework/di/_context.py::DIContext._build_kwargs_sync"
  - "src/py/vertebra/framework/di/_context.py::_invoke_callable"
  - "src/py/vertebra/framework/di/_core.py::ProviderPlan"
files:
  - src/py/vertebra/framework/di/_context.py
  - src/py/vertebra/framework/di/_core.py
  - src/py/tests/unit/framework/test_di_provider.py
tests:
  - src/py/tests/unit/framework/test_di_context.py
  - src/py/tests/unit/framework/test_di_provider.py
  - src/py/tests/unit/framework/test_di_registry.py
estimated_loc: 180
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: d948255f
last_reviewed_commit: null
verification_evidence: "di_guard_invoke 113.9k ops/s (+4.7%), lock-free _CELL_READY fast path, 183 tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: d948255f
sources:
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
tags:
  - framework
  - di
  - hot-path
  - free-threaded
---

# Share DI seed/kwarg code and add lock-free cell fast path

## Objective & Scope Boundary

Class `equivalent` [^scout-framework].

- **P0 free-threaded optimization (`_resolve_plan_sync` and `_resolve_plan_async`, `di/_context.py:809-856`):** check `cell = owner._cells.get(plan.key); if cell is not None and cell._state == _CELL_READY: return cell._value` lock-free BEFORE acquiring `owner._lock`, `cell._cond`, or allocating any lambda or async closure.
- **Precompute `plan.has_params: bool`:** add a precomputed `has_params: bool` field on `ProviderPlan` (`_context.py:937,955`) so provider instantiation checks one boolean instead of testing multiple parameter tuples on every call.
- **Seed resolver consolidation (perf guard):** merge `DIContext._resolve_seed_param` and module `_resolve_seed_fast` into one implementation, passing `parent, seeds` positionally (NOT keyword-only) so hot callers avoid keyword argument parsing overhead.
- **Kwarg builder sharing (perf guard):** `_build_kwargs_sync` and `_build_kwargs_async` repeat the default, seed, and request-param loops. Share them only if `di_guard_invoke` does not regress; keep the kwarg loops inline if `di_guard_invoke` regresses and record the benchmark numbers.
- **Inline `_invoke_callable`:** replace `_invoke_callable(fn, kwargs)` at its call sites with `fn(**kwargs)` when that is not slower in `make bench-micro`; otherwise keep it and record the result.
- Keep `di/_core.py::_safe_get_type_hints` unchanged: both `except Exception` blocks evaluate user annotations, which can raise any exception type (chapter keep list). The DI plugin `has_typed_init` probe near `_build_binding` also stays.

## Bounded Read Manifest

- `src/py/vertebra/framework/di/_context.py::DIContext` (`_resolve_plan_sync`, `_resolve_plan_async` lines 809–856, lines 937 and 955, seed, kwargs, instantiate methods)
- `src/py/vertebra/framework/di/_context.py::_resolve_seed_fast`, `_invoke_callable`
- `src/py/vertebra/framework/di/_core.py::ProviderPlan` (for adding `has_params: bool` only)

## Contracts & Edge Cases

- Lock-free `_CELL_READY` fast path preserves publication ordering: `_state = _CELL_READY` is only written after `_value` is assigned under lock, so a lock-free reader observing `_CELL_READY` always reads the published `_value`.
- `MissingSeedError` still names the owning scope; `ScopeMismatchError` messages stay.
- Request-param defaults with `default_factory` keep their current handling.
- `except BaseException` teardown blocks stay (keep list).
- Write a characterization test first for a provider whose annotation names a class defined inside a test function, and test concurrent reads of a ready app-scoped provider hitting the lock-free `_CELL_READY` path.
- Run `make bench-micro` before the change and after it, and record the `di_guard_invoke` medians in `verification_evidence`. A regression beyond the `make bench-check BASELINE=pre-cleanup` threshold reverts the commit and blocks the task with the numbers.

## Test Matrix

| Case | Test |
| --- | --- |
| Lock-free `_CELL_READY` read on sync and async app-scoped providers | `test_di_context.py`, `test_di_provider.py` |
| Seed present, fallback mode, skip mode, missing seed | `test_di_context.py` |
| Outer-scope seed and narrower-scope mismatch | `test_di_context.py` |
| Provider annotated with a function-local class resolves | new case in `test_di_provider.py` |
| Registry plans with `plan.has_params` | `test_di_registry.py` |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_di_provider.py src/py/tests/unit/framework/test_di_registry.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
make bench-micro
```

## Acceptance Criteria

- `_resolve_plan_sync` and `_resolve_plan_async` return `cell._value` lock-free when `cell._state == _CELL_READY` before touching `owner._lock` or allocating closures.
- `ProviderPlan.has_params` is precomputed at plan build time.
- One seed resolver exists in `di/_context.py` with positional `parent, seeds` parameters.
- `_safe_get_type_hints` in `di/_core.py` is unchanged.
- `make bench-micro` shows no regression beyond threshold in `di_guard_invoke`.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
