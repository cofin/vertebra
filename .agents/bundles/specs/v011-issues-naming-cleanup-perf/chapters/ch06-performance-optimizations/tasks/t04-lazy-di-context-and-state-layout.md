---
type: Task
id: "ch06-performance-optimizations:t04"
chapter_id: ch06-performance-optimizations
title: "Lazily initialize child DIContext fields and add __slots__ to LiveState and State"
description: "Keep eager _lock on root DIContext scopes, defer _lock/_cells/_teardown and empty _missing_seeds on child scopes with striped close synchronization, and add __slots__ to LiveState and State."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch06-performance-optimizations:t01"
read_set:
  - "src/py/vertebra/framework/di/_context.py:105-280"
  - "src/py/vertebra/framework/di/_context.py:390-455"
  - "src/py/vertebra/framework/di/_context.py:670-730"
  - "src/py/vertebra/framework/di/_context.py:835-915"
  - "src/py/vertebra/framework/live.py:182-266"
  - "src/py/vertebra/framework/_app.py:80-95"
  - "src/py/tests/unit/framework/test_di_context.py:1-120"
  - "src/py/tests/unit/framework/test_live_state.py:1-120"
files:
  - src/py/vertebra/framework/di/_context.py
  - src/py/vertebra/framework/live.py
  - src/py/vertebra/framework/_app.py
tests:
  - src/py/tests/unit/framework/test_di_context.py
  - src/py/tests/unit/framework/test_live_state.py
estimated_loc: 165
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-di-context
    resource: src/py/vertebra/framework/di/_context.py
    title: "Scoped DIContext runtime container"
  - id: src-live
    resource: src/py/vertebra/framework/live.py
    title: "LiveState and LiveStateRoom wire protocol"
  - id: src-app
    resource: src/py/vertebra/framework/_app.py
    title: "Vertebra application container and State dict"
tags:
  - performance
  - di
  - live-state
  - python
completed_at: 2026-12-10T00:48:32Z
blocked_reason: null
---

# Task t04: Lazily Initialize Child `DIContext` Fields and Add `__slots__` to `LiveState` and `State`

## Objective & Scope Boundary

Cut per-request object allocation overhead on `DIContext`, `LiveState`, and `State` (`perf-10` part 1, `REQ-17`) in `src/py/vertebra/framework/di/_context.py` [^src-di-context], `src/py/vertebra/framework/live.py` [^src-live], and `src/py/vertebra/framework/_app.py` [^src-app]. Run after `t01` finishes `_app.py` import changes. Preserve all `ch03` `LiveState.field_name` and `LiveStateRoom` projection additions in `live.py`.

## Bounded Read Manifest

- `src/py/vertebra/framework/di/_context.py:105-280`: Inspect `DIContext.__slots__`, `__init__`, `missing_seeds`, `seed`, `update_request_params`, and `enter_nested`.
- `src/py/vertebra/framework/di/_context.py:390-455`: Inspect `has_solved`, `get`, and `rebind_registry` accesses to `_cells`, `_lock`, and `_missing_seeds`.
- `src/py/vertebra/framework/di/_context.py:670-730`: Inspect `_get_or_create_cell`, `_append_teardown`, `_resolve_plan_sync`, and `_resolve_plan_async`.
- `src/py/vertebra/framework/di/_context.py:835-915`: Inspect `_close_sync`, `_close_async`, and module empty singletons.
- `src/py/vertebra/framework/live.py:182-266`: Inspect `LiveState` attributes, `__init__`, and `__setattr__`.
- `src/py/vertebra/framework/_app.py:80-95`: Inspect `class State(dict[str, Any])`.
- `src/py/tests/unit/framework/test_di_context.py:1-120` and `src/py/tests/unit/framework/test_live_state.py:1-120`: Inspect existing DI and `LiveState` tests.

## Symbol & Signature Contracts

Update `src/py/vertebra/framework/di/_context.py` [^src-di-context]:

- Add module-level striped guards `_LOCK_INIT_GUARDS: Final[tuple[threading.Lock, ...]] = tuple(threading.Lock() for _ in range(64))` and `_EMPTY_FROZEN_SEEDS: Final[frozenset[DependencyKey]] = frozenset()` for race-free lazy lock initialization and close synchronization under free-threaded Python `3.14t`/`3.15t`.
- In `DIContext.__init__`:
  - Set `self._missing_seeds: set[DependencyKey] | None = missing_seeds or None` so empty seed sets allocate nothing.
  - Eagerly allocate `self._lock: threading.Lock | None = threading.Lock() if parent is None else None` so root scopes (`app` scope, created once per worker) never contend on `_LOCK_INIT_GUARDS` and always lock directly.
  - Lazily initialize `self._cells: dict[DependencyKey, _ProviderCell] | None = None` and `self._teardown: list[_TeardownEntry] | None = None`.
- Add private helper `DIContext._ensure_lock(self) -> threading.Lock`:
  - Read `lock = self._lock` and return it immediately when not `None`.
  - Otherwise acquire `with _LOCK_INIT_GUARDS[(id(self) >> 4) & 63]:`, allocate `self._lock = threading.Lock()` if still `None`, and return `self._lock`.
- Update all `DIContext` methods touching `_lock`, `_cells`, `_teardown`, and `_missing_seeds`:
  - `missing_seeds` property: return `frozenset(self._missing_seeds) if self._missing_seeds else _EMPTY_FROZEN_SEEDS`.
  - `seed`: acquire `with self._ensure_lock():`. After updating `self._seeds`, guard `if self._missing_seeds is not None:` before calling `self._missing_seeds.difference_update(seeds.keys())`, and set `self._missing_seeds = None` when emptied.
  - `rebind_registry`: acquire `with self._ensure_lock():`. Compute `missing = {key for key in new_declared if key not in self._seeds}` and store `self._missing_seeds = missing or None`.
  - `update_request_params`: acquire `with self._ensure_lock():`.
  - `_get_or_create_cell`: acquire `with self._ensure_lock():`. Check `if self._closed: raise DIContextClosedError(...)` under the lock, lazily initialize `self._cells = {}` if `None`, and return or insert `_ProviderCell()`.
  - `_append_teardown`: acquire `with self._ensure_lock():`. Check `if self._closed: raise DIContextClosedError(...)` under the lock, lazily initialize `self._teardown = []` if `None`, and append `entry`.
  - `has_solved`, `get`, `_resolve_plan_sync`, and `_resolve_plan_async`: guard reads with `cells = ctx._cells; cell = cells.get(key) if cells is not None else None` (or `owner._cells`).
  - `_close_sync` and `_close_async`:
    - Never skip synchronization when concurrent close and solve or seed calls are possible.
    - Read `lock = self._lock`. When `lock is None` (only possible on child scopes where `self._parent is not None`), acquire `with _LOCK_INIT_GUARDS[(id(self) >> 4) & 63]:` and re-read `lock = self._lock`.
    - If `lock is None` under that guard, no thread has created `_lock`, `_cells`, or `_teardown`; set `self._closed = True` and return immediately without allocating a `threading.Lock`, `dict`, or `list`.
    - Otherwise acquire `with lock:`, return early if `self._closed`, set `self._closed = True`, snapshot and clear `self._teardown` if present, and clear `self._cells` if present before unwinding outside the lock.

Update `src/py/vertebra/framework/live.py` [^src-live]:

- Add `__slots__ = ("__dict__", "_field_names", "_field_timestamps", "_hlc", "_pending_deltas")` to `LiveState`. Keep `"__dict__"` so both direct `LiveState(ready=True)` instances and reactive subclasses store dynamic fields while internal attributes use C descriptors.

Update `src/py/vertebra/framework/_app.py` [^src-app]:

- Add `__slots__ = ()` to `class State(dict[str, Any]):` so `Vertebra.state` instances do not allocate an unused instance `__dict__`.

## Edge Cases & Error Semantics

- **Concurrent close vs solve on root and child scopes**: Root scopes eagerly hold `self._lock` and never skip locking. Child scopes synchronize `self._lock is None` closes under the exact same striped guard used by `_ensure_lock()`, and `_get_or_create_cell` plus `_append_teardown` reject `self._closed` under `self._lock`, preventing leaked generators under `3.14t`/`3.15t`.
- **Closing an unused child request `DIContext`**: Entering and exiting `with DIContext(registry, "request", parent=app_ctx):` allocates zero `threading.Lock`, `_cells`, or `_teardown` objects. It still marks `ctx.closed is True` and rejects post-close solves with `DIContextClosedError`.
- **Lazy seed completion and `rebind_registry`**: Calling `seed()` until every missing seed is provided resets `self._missing_seeds` to `None`, and calling `rebind_registry()` preserves the `None`-when-empty invariant for strict Mypy and Pyright.
- **`LiveState` direct instantiation and subclasses**: Verify both `LiveState(ready=True)` and `class Sub(LiveState)` with class-body defaults and `@live_action` methods work identically, with `_hlc` absent from `instance.__dict__`.
- **`State` dict behavior**: Verify `State({"a": 1})` supports all `dict` operations and `not hasattr(State(), "__dict__")`.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/framework/test_di_context.py`:

- Assert a root `DIContext` (`parent=None`) initializes `_lock` eagerly while `_cells` and `_teardown` stay `None`. Assert a child request `DIContext` (`parent=app_ctx`) starts with `_lock`, `_cells`, `_teardown`, and empty `_missing_seeds` all `None`, and closing it unused keeps all four `None` while flipping `closed` to `True`.
- Verify `seed()` drains and resets `_missing_seeds` to `None`, and `rebind_registry()` sets `_missing_seeds` to `None` when no declared seeds are missing.
- Add multi-threaded barrier tests on both shared root and shared child `DIContext` scopes exercising concurrent `solve_sync()` calls and racing `close()` against `solve_sync()` on a generator provider. Assert either clean teardown or `DIContextClosedError` with zero leaked generators.

Update `src/py/tests/unit/framework/test_live_state.py`:

- Assert `LiveState` declares `_hlc`, `_field_timestamps`, `_pending_deltas`, and `_field_names` in `__slots__` (absent from `instance.__dict__`), while `LiveState(ready=True)` and reactive subclasses retain full snapshot, delta, and projection behavior.
- Assert `State` defines `__slots__ = ()` and instances have no `__dict__`.

## Verification

Run targeted tests, static checks, and the DI microbenchmark:

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_live_state.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework/di/_context.py src/py/vertebra/framework/live.py src/py/vertebra/framework/_app.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_live_state.py
uv run --no-sync mypy src/py/vertebra/framework/di/_context.py src/py/vertebra/framework/live.py src/py/vertebra/framework/_app.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_live_state.py
uv run --no-sync pyright src/py/vertebra/framework/di/_context.py src/py/vertebra/framework/live.py src/py/vertebra/framework/_app.py
uv run --no-sync python -c "from tools.benchmarks.micro import benchmark_di_guard_invoke; print(benchmark_di_guard_invoke(iterations=500))"
```

## Acceptance Criteria

- [ ] Root `DIContext` scopes allocate `_lock` eagerly; child request scopes skip allocating `_lock`, `_cells`, `_teardown`, and empty `_missing_seeds` until first needed.
- [ ] `_close_sync`, `_close_async`, `_get_or_create_cell`, and `_append_teardown` are race-free across concurrent threads on both root and child contexts.
- [ ] `seed()` and `rebind_registry()` handle `set | None` `_missing_seeds` cleanly under strict Mypy and Pyright.
- [ ] `LiveState` stores its 4 internal attributes in `__slots__` while supporting `LiveState(ready=True)` and subclasses, and `State` declares `__slots__ = ()`.
- [ ] All targeted pytest, Ruff, Mypy, and Pyright checks pass.

## Notes & Discoveries

- `src/py/tests/unit/framework/security/test_security_platform_e2e.py:1137` instantiates `LiveState(ready=True)` directly, which is why `"__dict__"` must stay in `LiveState.__slots__`.
- Guarded `_instantiate_sync` and `_instantiate_async` with a `self._closed` check and generator teardown on `DIContextClosedError` from `_append_teardown` so racing `close()` against a generator provider never leaks an entered generator.
- Verified with Python 3.12 in `.venv` (95 targeted tests, Ruff, Mypy, Pyright, and `benchmark_di_guard_invoke`); free-threaded `3.14t`/`3.15t` execution was not run in this task session.

[^src-di-context]: `src/py/vertebra/framework/di/_context.py` — Scoped DIContext runtime container.
[^src-live]: `src/py/vertebra/framework/live.py` — LiveState and LiveStateRoom wire protocol.
[^src-app]: `src/py/vertebra/framework/_app.py` — Vertebra application container and State dict.
