---
type: Task
id: "ch02:t02"
chapter_id: ch02-serializers-bridge-caches
title: "Flip BaseStruct/FrozenBaseStruct to gc=True & lock _typing.py and TypeDispatcher caches"
description: "Switch BaseStruct and FrozenBaseStruct default from gc=False to gc=True, synchronize _dependency_cache and lazy __getattr__ in _typing.py, and synchronize TypeDispatcher._cache in utils/dispatch.py."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/_typing.py:136-160"
  - "src/py/vertebra/_typing.py:209-265"
  - "src/py/vertebra/_typing.py:283-391"
  - "src/py/vertebra/utils/dispatch.py:1-68"
  - "src/py/tests/unit/test_typing.py:55-105"
files:
  - src/py/vertebra/_typing.py
  - src/py/vertebra/utils/dispatch.py
tests:
  - src/py/tests/unit/test_typing.py
estimated_loc: 135
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: typing-structs
    resource: "repo:src/py/vertebra/_typing.py::BaseStruct"
    title: "Canonical BaseStruct, FrozenBaseStruct, and dependency cache"
  - id: utils-dispatch
    resource: "repo:src/py/vertebra/utils/dispatch.py::TypeDispatcher"
    title: "MRO-cached TypeDispatcher"
tags:
  - gc-safety
  - free-threaded
  - typing
  - caches
completed_at: 2026-12-12T20:34:24Z
blocked_reason: null
---

## Objective & Scope Boundary

Flip `BaseStruct` and `FrozenBaseStruct` (and their camelized subclasses) in `src/py/vertebra/_typing.py` to `gc=True` by default so user subclasses holding cyclic containers cannot leak, and lock shared mutable caches in `_typing.py` (`_dependency_cache`, `_DEPENDENCY_CACHE_GENERATION`, lazy `__getattr__`) and `src/py/vertebra/utils/dispatch.py` (`TypeDispatcher._cache`) for free-threaded safety (`#344`)[^typing-structs][^utils-dispatch].

Out of scope: `test_serializers.py` `BaseStruct` assertion updates (`ch02:t05`, which runs after `ch02:t02` via `ch02:t04`), and explicit `gc=False` sweeps in other modules (`ch02:t21`–`ch02:t26`).

## Bounded Read Manifest

- `src/py/vertebra/_typing.py:136-160` — `OptionalDependency` generation caching.
- `src/py/vertebra/_typing.py:209-265` — `module_available`, `reset_dependency_cache`, and `_dependency_cache`.
- `src/py/vertebra/_typing.py:283-391` — `TYPE_CHECKING` and runtime `__getattr__` definitions of `BaseStruct`, `CamelizedBaseStruct`, `FrozenBaseStruct`, `FrozenCamelizedStruct`.
- `src/py/vertebra/utils/dispatch.py:1-68` — `TypeDispatcher.__slots__`, `register`, `register_all`, `get`, `clear_cache`.
- `src/py/tests/unit/test_typing.py:55-105` — existing typing and lazy-import tests.

## Contracts & Edge Cases

1. **GC-safe `BaseStruct` and `FrozenBaseStruct` (`src/py/vertebra/_typing.py`)**[^typing-structs]:
   - Remove `gc=False` from `BaseStruct`, `FrozenBaseStruct` under `if TYPE_CHECKING:` (lines 287, 297) and `_BaseStruct`, `_FrozenBaseStruct` inside `__getattr__` (lines 320, 330). Update their docstrings from "GC-free" to describe default cyclic-GC tracking.
   - Resulting `__struct_config__` for `BaseStruct`, `CamelizedBaseStruct`, `FrozenBaseStruct`, and `FrozenCamelizedStruct`: `gc is True`, `omit_defaults is True`, `repr_omit_defaults is True`, with `frozen is True` on the frozen pair and camelCase rename on the camelized pair.
   - Subclasses that explicitly pass `gc=False` remain supported.
2. **Thread-safe `_typing.py` caches**[^typing-structs]:
   - Add `_DEPENDENCY_CACHE_LOCK: Final[threading.Lock] = threading.Lock()` and `_LAZY_ATTR_LOCK: Final[threading.Lock] = threading.Lock()`.
   - Replace in-place `_dependency_cache` mutations with immutable dict snapshot swaps under `_DEPENDENCY_CACHE_LOCK`: lock-free fast read `cached = _dependency_cache.get(module_name)` on hit; on miss or `reset_dependency_cache`, acquire `_DEPENDENCY_CACHE_LOCK`, construct `updated = dict(_dependency_cache)`, mutate `updated` (or empty `{}` on full reset), bump `_DEPENDENCY_CACHE_GENERATION` inside the lock on reset, and rebind `_dependency_cache = updated`.
   - Guard lazy attribute initialization inside `__getattr__` with `_LAZY_ATTR_LOCK` (double-checking `if name in globals(): return globals()[name]` inside the lock) so concurrent threads importing `BaseStruct` or `BaseModel` under free-threaded Python produce the exact same class object identity.
3. **Thread-safe `TypeDispatcher` (`src/py/vertebra/utils/dispatch.py`)**[^utils-dispatch]:
   - Add `_lock` to `__slots__` initialized to `threading.Lock()`.
   - Lock-free reads on `self._exact_map.get(target_type)` and `self._cache.get(target_type, _MISS)` using immutable dict snapshot swaps on writes:
     - `register` and `register_all` acquire `self._lock`, build `updated_exact = dict(self._exact_map)`, apply updates, replace `self._exact_map = updated_exact`, and replace `self._cache = {}`.
     - `get` on cache miss computes MRO match against `exact_map = self._exact_map`, then under `self._lock` verifies `self._exact_map is exact_map` before installing `updated_cache = dict(self._cache); updated_cache[target_type] = resolved; self._cache = updated_cache` (so a concurrent `register` cannot have stale entries written back).
     - `clear_cache` acquires `self._lock` and replaces `self._cache = {}`.

## Test Matrix

- `test_typing.py`:
  - `BaseStruct`, `CamelizedBaseStruct`, `FrozenBaseStruct`, and `FrozenCamelizedStruct` all report `__struct_config__.gc is True` and `gc.is_tracked(instance) is True`.
  - Self-referential cycles through a `BaseStruct` subclass and a `FrozenBaseStruct` holding a `dict[str, Any]` are collected by `gc.collect()` (verified via `weakref.ref` returning `None`).
  - Explicit `class AcyclicChild(FrozenBaseStruct, frozen=True, gc=False): x: int` still opts out (`gc.is_tracked` is `False`).
  - 8-thread `threading.Barrier` test exercising concurrent `module_available`, `reset_dependency_cache`, `OptionalDependency.__bool__`, and `TypeDispatcher.register`/`get`/`clear_cache` with zero `RuntimeError` or stale-cache errors.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/_typing.py src/py/vertebra/utils/dispatch.py src/py/tests/unit/test_typing.py
uv run --no-sync ruff format --check src/py/vertebra/_typing.py src/py/vertebra/utils/dispatch.py src/py/tests/unit/test_typing.py
uv run --no-sync mypy src/py/vertebra/_typing.py src/py/vertebra/utils/dispatch.py src/py/tests/unit/test_typing.py
uv run --no-sync pytest src/py/tests/unit/test_typing.py -q --tb=short
```

## Acceptance Criteria

- `BaseStruct`, `CamelizedBaseStruct`, `FrozenBaseStruct`, and `FrozenCamelizedStruct` default to `gc=True` and break cyclic references on `gc.collect()`.
- `_dependency_cache`, lazy `__getattr__` resolution, and `TypeDispatcher._cache` use lock-protected immutable snapshot swaps with zero unsynchronized dict mutation.
- All ruff, mypy, and pytest checks exit `0`.
