---
type: Task
id: "ch04:t16"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Internal DIContext._create_fast constructor for compiled request and guard scopes"
description: "Add DIContext._create_fast bypassing redundant validation and eager MappingProxyType allocation, and wire it into compiled handler and guard request invokers."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/di/_context.py:106-260"
  - "src/py/vertebra/server/_handler_spec.py:655-735"
  - "src/py/vertebra/server/_guards.py:765-830"
  - "src/py/tests/unit/framework/test_di_context.py:1-140"
files:
  - src/py/vertebra/framework/di/_context.py
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_guards.py
tests:
  - src/py/tests/unit/framework/test_di_context.py
estimated_loc: 160
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: di-context
    resource: "repo:src/py/vertebra/framework/di/_context.py::DIContext"
    title: "Scoped dependency injection context"
  - id: handler-spec
    resource: "repo:src/py/vertebra/server/_handler_spec.py"
    title: "Compiled handler DI invoker"
  - id: server-guards
    resource: "repo:src/py/vertebra/server/_guards.py"
    title: "Request guard DI scope creation"
tags:
  - di
  - python-framework
  - performance
---

# ch04:t16 — Internal `DIContext._create_fast` Constructor for Compiled Request and Guard Scopes

## Objective & Scope Boundary

Eliminate per-request `is_frozen`, `validate_scope`, `dict(seeds)` copy, and eager `MappingProxyType` allocation inside request-scoped DI execution by adding an internal `DIContext._create_fast` constructor[^di-context]. It initializes all 16 real `DIContext.__slots__` attributes (13 base fields plus `ch03:t01`'s 3 teardown/attachment fields) and wires into compiled request invokers (`_handler_spec.py`) and scoped guard invokers (`_guards.py`)[^handler-spec][^server-guards]. Keep public `DIContext.__init__` validation untouched for untrusted/user callers.

## Bounded Read Manifest

- `src/py/vertebra/framework/di/_context.py:106-260` — `DIContext.__slots__`, `__init__`, `.seeds` property, and `seed()`.
- `src/py/vertebra/server/_handler_spec.py:655-735` — compiled sync and async DI scope creation sites (`scope_index`, `request_params`, `allow_lazy_seeds=True`).
- `src/py/vertebra/server/_guards.py:765-830` — guard DI scope creation sites (`scope_index`, `request_params`, `allow_lazy_seeds=True`).
- `src/py/tests/unit/framework/test_di_context.py:1-140` — `DIContext` lifecycle, seeds, attachments, teardown callbacks, and parent scope tests.

## Contracts & Edge Cases

- **`DIContext._create_fast` (`framework/di/_context.py`)**:
  - `"_seeds_view"` is already present in `DIContext.__slots__` (`src/py/vertebra/framework/di/_context.py:121`). Widen its attribute annotation to `MappingProxyType[DependencyKey, Any] | None`, set `self._seeds_view = _EMPTY_SEEDS_VIEW if seed_dict is _EMPTY_SEEDS_MAP else None` inside `_create_fast`, and materialize `MappingProxyType(self._seeds)` lazily inside `@property def seeds(self) -> MappingProxyType[DependencyKey, Any]:` when `self._seeds_view is None`. Keep `DIContext.seed(...)` updating `self._seeds_view = None` (or `MappingProxyType(self._seeds)`) when transitioning from `_EMPTY_SEEDS_MAP`.
  - Add internal classmethod matching live `DIRegistry`/`scope`/`scope_index`/`request_params` types:
    ```python
    @classmethod
    def _create_fast(
        cls,
        registry: DIRegistry,
        scope: str,
        scope_index: int,
        *,
        parent: DIContext | None = None,
        seeds: dict[DependencyKey, Any] | None = None,
        request_params: Mapping[ParamKey, Any] | None = None,
    ) -> DIContext:
    ```
    Construct via `ctx = cls.__new__(cls)` and initialize ALL 16 real `__slots__` directly:
    - `seed_dict = seeds if seeds is not None else _EMPTY_SEEDS_MAP`
    - `declared_seeds = registry.scope_seeds(scope_index)`
    - `missing_seeds = ({key for key in declared_seeds if key not in seed_dict} or None) if declared_seeds else None`
    - `ctx._registry = registry`
    - `ctx._scope = scope`
    - `ctx._scope_index = scope_index`
    - `ctx._parent = parent`
    - `ctx._declared_seeds = declared_seeds`
    - `ctx._missing_seeds = missing_seeds`
    - `ctx._seeds = seed_dict`
    - `ctx._seeds_view = _EMPTY_SEEDS_VIEW if seed_dict is _EMPTY_SEEDS_MAP else None`
    - `ctx._request_params = request_params if request_params is not None else _EMPTY_PARAMS`
    - `ctx._lock = threading.Lock() if parent is None else None`
    - `ctx._cells = None`
    - `ctx._teardown = None`
    - `ctx._closed = False`
    - `ctx._attachments = None` (`ch03:t01`)
    - `ctx._response_status = None` (`ch03:t01`)
    - `ctx._teardown_callbacks = None` (`ch03:t01`)
  - Preserve full validation in public `DIContext.__init__` (`is_frozen`, `validate_scope`, closed-parent check, `MissingSeedError`, defensive `dict(seeds)` copy).
- **Caller wiring (`_handler_spec.py`, `_guards.py`)**:
  - Replace request-time `DIContext(_reg, "request", parent=_app_ctx, seeds=seeds, request_params=validated, scope_index=_req_idx, allow_lazy_seeds=True)` and `DIContext(_reg, "handler", parent=..., scope_index=_h_idx, allow_lazy_seeds=True)` calls inside already-validated compiled invokers and guard runners with `DIContext._create_fast(_reg, "request", _req_idx, parent=_app_ctx, seeds=seeds, request_params=validated)` and `DIContext._create_fast(_reg, "handler", _h_idx, parent=...)` (passing `request_params=validated` where handler-only invokers pass it). Note `_build_request_seeds` already constructs a fresh per-request `dict` (or `_EMPTY_SEEDS_MAP` when empty).
- **Edge cases**:
  - Accessing `ctx.seeds` on a fast-created context returns an immutable `MappingProxyType` backed by `ctx._seeds`, matching `DIContext(...)`; subsequent `.seeds` reads reuse the cached `_seeds_view`.
  - Every attribute declared in `DIContext.__slots__` (all 16 slots including `ch03:t01`'s `_attachments`, `_response_status`, and `_teardown_callbacks`) is bound before `_create_fast` returns, so route-scoped `SQLSpecPlugin` attachments and LIFO teardown callbacks execute identically to `DIContext(...)`.
  - Zero inline `#` comments in Python; use PEP 585/604 types.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| `_create_fast` full 16-slot parity with `__init__` | `test_di_context.py` | Every attribute in `DIContext.__slots__` is initialized without `AttributeError`; `.seeds` returns lazy `MappingProxyType`; `seed()`, `set_attachment()`, `response_status`, and sync/async `add_teardown()` callbacks execute cleanly. |
| Compiled handler and guard DI resolution | `test_di_context.py` | Scoped dependencies, `request_params`, parent-scope fallback, and seeds resolve identically through `_handler_spec.py` and `_guards.py`. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_di_context.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/di/_context.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_guards.py src/py/tests/unit/framework/test_di_context.py
uv run --no-sync mypy src/py/vertebra/framework/di/_context.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_guards.py
```

## Acceptance Criteria

- [ ] `DIContext._create_fast` accepts `(cls, registry, scope, scope_index, *, parent=None, seeds=None, request_params=None)` and initializes all 16 real `__slots__` (including `_attachments`, `_response_status`, `_teardown_callbacks`) with lazy `MappingProxyType` on `.seeds`.
- [ ] Compiled handler invokers (`_handler_spec.py`) and guard runners (`_guards.py`) use `DIContext._create_fast`.
- [ ] Public `DIContext(...)` validation remains intact and Pytest, Ruff, and Mypy pass cleanly.
