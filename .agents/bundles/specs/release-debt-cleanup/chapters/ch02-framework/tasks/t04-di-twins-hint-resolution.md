---
type: Task
id: "ch02-framework:t04"
chapter_id: ch02-framework
title: "Share DI seed and kwarg code"
description: "Merge DIContext._resolve_seed_param into _resolve_seed_fast, share the non-I/O loops of the kwarg builders, and inline _invoke_callable."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/framework/di/_context.py::DIContext._resolve_seed_param"
  - "src/py/vertebra/framework/di/_context.py::_resolve_seed_fast"
  - "src/py/vertebra/framework/di/_context.py::DIContext._build_kwargs_sync"
  - "src/py/vertebra/framework/di/_context.py::_invoke_callable"
files:
  - src/py/vertebra/framework/di/_context.py
  - src/py/tests/unit/framework/test_di_provider.py
tests:
  - src/py/tests/unit/framework/test_di_context.py
  - src/py/tests/unit/framework/test_di_provider.py
  - src/py/tests/unit/framework/test_di_registry.py
estimated_loc: 150
plan_revision: 1
plan_commit: 83450587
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
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
tags:
  - framework
  - di
  - hot-path
---

# Share DI seed and kwarg code

## Objective & Scope Boundary

Class `equivalent` [^scout-framework].

- `DIContext._resolve_seed_param` and module `_resolve_seed_fast` resolve one seed and apply mode `1` (fallback) or `2` (skip) or raise `MissingSeedError`. Make one implementation and call it from both `_build_kwargs_*` methods and the fast path.
- `_build_kwargs_sync` and `_build_kwargs_async` repeat the default, seed, and request-param loops. Move those loops into one private method; each twin keeps only its dependency loop. If the extra frame regresses the benchmark, keep the loops inline and record the numbers in the commit.
- Replace `_invoke_callable(fn, kwargs)` at its call sites with `fn(**kwargs)` when that is not slower in `make bench-micro`; otherwise keep it and record the result.
- Leave `di/_core.py` alone. `_safe_get_type_hints` keeps both `except Exception` blocks because it evaluates user annotations, which can raise any exception type (chapter keep list). The DI plugin `has_typed_init` probe near `_build_binding` also stays.

## Bounded Read Manifest

- `src/py/vertebra/framework/di/_context.py::DIContext` (seed, kwargs, instantiate methods)
- `src/py/vertebra/framework/di/_context.py::_resolve_seed_fast`, `_invoke_callable`

## Contracts & Edge Cases

- `MissingSeedError` still names the owning scope; `ScopeMismatchError` messages stay.
- Request-param defaults with `default_factory` keep their current handling.
- `except BaseException` teardown blocks stay (keep list).
- Write a characterization test first for a provider whose annotation names a class defined inside a test function, so seed and kwarg resolution for local types stays covered.
- Run `make bench-micro` before the change and after it, and record the `di_guard_invoke` medians in the commit message. `ch01-server-runtime:t20` adds these cases. A regression beyond the `make bench-check` threshold reverts the commit and blocks the task with the numbers.

## Test Matrix

| Case | Test |
| --- | --- |
| Seed present, fallback mode, skip mode, missing seed | `test_di_context.py` |
| Outer-scope seed and narrower-scope mismatch | `test_di_context.py` |
| Provider annotated with a function-local class resolves | new case in `test_di_provider.py` |
| Registry plans unchanged | `test_di_registry.py` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_di_provider.py src/py/tests/unit/framework/test_di_registry.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- One seed resolver exists in `di/_context.py`.
- `di/_core.py` is unchanged.
- `make bench-micro` shows no regression beyond threshold in `di_guard_invoke`.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
