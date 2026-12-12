---
type: Task
id: "ch02:t20"
chapter_id: ch02-serializers-bridge-caches
title: "Lock remaining shared module caches & adopt is_struct in sqlspec config"
description: "Synchronize and bound _ADAPTER_INIT_PARAMS_CACHE in sqlspec/_driver/config.py, _DIRECT_SCHEMA_EDITOR_CLASSES in django/db/backends/__init__.py, and _VITE_BRIDGES in framework/vite.py for free-threaded safety."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t01"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_driver/config.py:430-445"
  - "src/py/vertebra/extensions/sqlspec/_driver/config.py:520-605"
  - "src/py/vertebra/extensions/sqlspec/_driver/config.py:1165-1184"
  - "src/py/vertebra/extensions/django/db/backends/__init__.py:460-510"
  - "src/py/vertebra/framework/vite.py:280-315"
  - "src/py/vertebra/framework/vite.py:368-373"
files:
  - src/py/vertebra/extensions/sqlspec/_driver/config.py
  - src/py/vertebra/extensions/django/db/backends/__init__.py
  - src/py/vertebra/framework/vite.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_config_generics.py
  - src/py/tests/unit/extensions/django/test_plugin.py
estimated_loc: 115
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: sqlspec-config
    resource: "repo:src/py/vertebra/extensions/sqlspec/_driver/config.py::_adapter_init_param_names"
    title: "SQLSpec adapter init-parameter reflection cache"
  - id: django-backends
    resource: "repo:src/py/vertebra/extensions/django/db/backends/__init__.py::_direct_schema_editor_class"
    title: "Django direct schema editor subclass cache"
  - id: framework-vite
    resource: "repo:src/py/vertebra/framework/vite.py::_VITE_BRIDGES"
    title: "Vite bridge process registry"
tags:
  - free-threaded
  - caches
  - msgspec
  - sqlspec
  - django
completed_at: 2026-12-12T20:37:19Z
blocked_reason: null
---

## Objective & Scope Boundary

Lock and cap the remaining three unlocked shared module-level caches discovered in the free-threaded audit (`_ADAPTER_INIT_PARAMS_CACHE` in `extensions/sqlspec/_driver/config.py`, `_DIRECT_SCHEMA_EDITOR_CLASSES` in `extensions/django/db/backends/__init__.py`, and `_VITE_BRIDGES` in `framework/vite.py`, `#344`) and adopt `msgspec.inspect.is_struct` across `sqlspec/_driver/config.py` (`#345`)[^sqlspec-config][^django-backends][^framework-vite].

Out of scope: `_typing.py`/`utils/dispatch.py` (`ch02:t02`), `utils/schema.py` (`ch02:t03`), and `TypeCodecRegistry` (`ch02:t05`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_driver/config.py:430-445, 520-605, 1165-1184` — `isinstance(..., msgspec.Struct)` checks and `_ADAPTER_INIT_PARAMS_CACHE`.
- `src/py/vertebra/extensions/django/db/backends/__init__.py:460-510` — `_DIRECT_SCHEMA_EDITOR_CLASSES` and `_direct_schema_editor_class`.
- `src/py/vertebra/framework/vite.py:280-315, 368-373` — `_VITE_BRIDGES` register/get/clear helpers.

## Contracts & Edge Cases

1. **`src/py/vertebra/extensions/sqlspec/_driver/config.py`**[^sqlspec-config]:
   - Add `_ADAPTER_INIT_PARAMS_LOCK: Final[threading.Lock] = threading.Lock()` and `_MAX_ADAPTER_INIT_CACHE: Final[int] = 512`.
   - Use lock-free `.get(adapter_cls)` on hit and lock-protected immutable dict snapshot swap under `_ADAPTER_INIT_PARAMS_LOCK` with FIFO eviction at 512 entries on miss (handling unhashable `TypeError` cleanly).
   - Replace `isinstance(..., msgspec.Struct)` at lines 434, 522, 546, and 600 with `is_struct(...)` from `msgspec.inspect`.
2. **`src/py/vertebra/extensions/django/db/backends/__init__.py`**[^django-backends]:
   - Add `_DIRECT_SCHEMA_EDITOR_LOCK: Final[threading.Lock] = threading.Lock()` and `_MAX_DIRECT_SCHEMA_EDITOR_CACHE: Final[int] = 128`.
   - Use lock-free `.get(base_cls)` on hit and double-checked lock-protected immutable dict snapshot swap under `_DIRECT_SCHEMA_EDITOR_LOCK` on miss so concurrent threads receive the exact same dynamically generated subclass.
3. **`src/py/vertebra/framework/vite.py`**[^framework-vite]:
   - Add `_VITE_BRIDGES_LOCK: Final[threading.Lock] = threading.Lock()`.
   - Synchronize `_VITE_BRIDGES` registration, lookup error formatting (`sorted(_VITE_BRIDGES)`), and clear operations with `_VITE_BRIDGES_LOCK` using immutable snapshot swaps so concurrent reads never hit `RuntimeError: dictionary changed size during iteration`.

## Test Matrix

- `test_config_generics.py`: 8-thread `threading.Barrier` test hammering `_adapter_init_param_names` across 520 dynamic adapter classes asserting `len(_ADAPTER_INIT_PARAMS_CACHE) <= 512` and zero exceptions.
- `test_plugin.py` (Django): 8-thread `threading.Barrier` test verifying `_direct_schema_editor_class(BaseEditor)` returns the exact same class identity across concurrent callers, plus concurrent `_VITE_BRIDGES` register/get/clear check.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/_driver/config.py src/py/vertebra/extensions/django/db/backends/__init__.py src/py/vertebra/framework/vite.py
uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/_driver/config.py src/py/vertebra/extensions/django/db/backends/__init__.py src/py/vertebra/framework/vite.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/_driver/config.py src/py/vertebra/extensions/django/db/backends/__init__.py src/py/vertebra/framework/vite.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_config_generics.py src/py/tests/unit/extensions/django/test_plugin.py -q --tb=short
```

## Acceptance Criteria

- `_ADAPTER_INIT_PARAMS_CACHE`, `_DIRECT_SCHEMA_EDITOR_CLASSES`, and `_VITE_BRIDGES` are synchronized with `threading.Lock` and immutable snapshot swaps (with caps on the two type-keyed caches).
- `sqlspec/_driver/config.py` uses `msgspec.inspect.is_struct`.
- All ruff, mypy, and pytest checks exit `0`.
