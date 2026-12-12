---
type: Task
id: "ch02:t01"
chapter_id: ch02-serializers-bridge-caches
title: "Bump msgspec>=0.23.0, adopt is_struct/is_struct_type & cache NumPy handles"
description: "Raise the msgspec floor to >=0.23.0 in pyproject.toml, delegate type_guards Struct checks to msgspec.inspect.is_struct/is_struct_type, and cache NumPy array/scalar types under a lock in _numpy.py."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "pyproject.toml:10-20"
  - "pyproject.toml:199-209"
  - "src/py/vertebra/utils/type_guards.py:10-26"
  - "src/py/vertebra/utils/type_guards.py:120-139"
  - "src/py/vertebra/utils/serializers/_numpy.py:1-26"
  - "src/py/vertebra/utils/serializers/_schema.py:43-62"
  - "src/py/tests/unit/utils/test_utils_core.py:345-405"
files:
  - pyproject.toml
  - src/py/vertebra/utils/type_guards.py
  - src/py/vertebra/utils/serializers/_numpy.py
tests:
  - src/py/tests/unit/utils/test_utils_core.py
estimated_loc: 85
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: pyproject
    resource: "repo:pyproject.toml"
    title: "Project dependencies and doc group"
  - id: type-guards
    resource: "repo:src/py/vertebra/utils/type_guards.py::is_msgspec_struct"
    title: "Runtime msgspec Struct type guards"
  - id: serializers-numpy
    resource: "repo:src/py/vertebra/utils/serializers/_numpy.py::numpy_array_enc_hook"
    title: "NumPy array and scalar serialization hook"
tags:
  - msgspec
  - type-guards
  - numpy
  - serializers
completed_at: 2026-12-12T20:33:26Z
blocked_reason: null
---

## Objective & Scope Boundary

Raise the minimum `msgspec` version to `>=0.23.0`, adopt `msgspec.inspect.is_struct` and `msgspec.inspect.is_struct_type` in `vertebra.utils.type_guards`, and cache resolved NumPy `(ndarray, generic)` class handles under a lock in `vertebra.utils.serializers._numpy` (`#345`)[^pyproject][^type-guards][^serializers-numpy].

Out of scope: downstream serializer pools (`ch02:t04`), `utils/schema.py` (`ch02:t03`), and `uv.lock` regeneration (`ch08`).

## Bounded Read Manifest

- `pyproject.toml:10-20` and `pyproject.toml:199-209` — `[project].dependencies` and `[dependency-groups].doc` `msgspec` pins.
- `src/py/vertebra/utils/type_guards.py:10-26, 120-139` — imports, `is_msgspec_struct`, and `is_msgspec_struct_type`.
- `src/py/vertebra/utils/serializers/_numpy.py:1-26` — `numpy_array_enc_hook` calling `import_optional("numpy")` on every invocation.
- `src/py/vertebra/utils/serializers/_schema.py:43-62` — `_UUID_CACHE_LOCK` / `_UUIDTypeCache` double-checked caching pattern to mirror.
- `src/py/tests/unit/utils/test_utils_core.py:345-405` — existing utility and serializer helper tests.

## Contracts & Edge Cases

1. **`pyproject.toml`**[^pyproject]:
   - Update `"msgspec>=0.18"` to `"msgspec>=0.23.0"` in both `[project].dependencies` (line 14) and `[dependency-groups].doc` (line 202).
2. **`src/py/vertebra/utils/type_guards.py`**[^type-guards]:
   - Import `is_struct` and `is_struct_type` from `msgspec.inspect`.
   - `is_msgspec_struct(obj: Any) -> TypeGuard[Struct]` returns `is_struct(obj) or is_struct_type(obj)` (preserving the documented contract that accepts both `Struct` classes and instances without `try/except TypeError` or `issubclass`).
   - `is_msgspec_struct_type(obj: Any) -> TypeGuard[type[Struct]]` returns `is_struct_type(obj)`.
   - `get_msgspec_rename_config` uses `is_struct_type(target)` instead of `is_msgspec_struct(target)`.
3. **`src/py/vertebra/utils/serializers/_numpy.py`**[^serializers-numpy]:
   - Add `_UNLOADED_NUMPY_TYPES: Final[object] = object()`, `_NUMPY_CACHE_LOCK: Final[threading.Lock] = threading.Lock()`, and `_NumpyTypeCache` storing `types: tuple[type[Any], type[Any]] | None | object = _UNLOADED_NUMPY_TYPES` plus helper `_resolve_numpy_types() -> tuple[type[Any], type[Any]] | None` and `reset_numpy_type_cache() -> None` (or reset hook for tests).
   - When `NUMPY_INSTALLED` is `False`, return `value` immediately without acquiring `_NUMPY_CACHE_LOCK` (do not poison the cache if `reset_dependency_cache("numpy")` later changes availability, or key cache invalidation against `NUMPY_INSTALLED` / clear in tests). Specifically: check `if not NUMPY_INSTALLED: return value` first, then read `_NumpyTypeCache.types` lock-free; on `_UNLOADED_NUMPY_TYPES`, acquire `_NUMPY_CACHE_LOCK`, double-check, resolve `import_optional("numpy")`, store `(np.ndarray, np.generic)` if available else `None`.
   - `numpy_array_enc_hook(value: Any) -> Any` checks `isinstance(value, ndarray_cls)` -> `value.tolist()` and `isinstance(value, generic_cls)` -> `value.item()`, otherwise returns `value`.
   - Zero inline `#` comments; Google-style docstrings only.

## Test Matrix

- `test_utils_core.py`:
  - `is_msgspec_struct` returns `True` for both a `Struct` class and instance, `False` for `dict`, `dataclass`, `int`, `list[int]`, and `object()`.
  - `is_msgspec_struct_type` returns `True` only for a `Struct` subclass, `False` for a `Struct` instance, `dict`, `GenericAlias`, and `None`.
  - `numpy_array_enc_hook` converts `np.ndarray` and `np.int64` when NumPy is installed, calls `import_optional` at most once across repeated invocations (verified via spy/counter), returns non-NumPy objects unchanged, and behaves cleanly under 8-thread concurrent barrier calls.
  - `pyproject.toml` declares `msgspec>=0.23.0` in both `[project].dependencies` and `[dependency-groups].doc`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/utils/type_guards.py src/py/vertebra/utils/serializers/_numpy.py src/py/tests/unit/utils/test_utils_core.py
uv run --no-sync ruff format --check src/py/vertebra/utils/type_guards.py src/py/vertebra/utils/serializers/_numpy.py src/py/tests/unit/utils/test_utils_core.py
uv run --no-sync mypy src/py/vertebra/utils/type_guards.py src/py/vertebra/utils/serializers/_numpy.py src/py/tests/unit/utils/test_utils_core.py
uv run --no-sync pytest src/py/tests/unit/utils/test_utils_core.py -q --tb=short
```

## Acceptance Criteria

- Both `msgspec` specifiers in `pyproject.toml` are `msgspec>=0.23.0`.
- `is_msgspec_struct` and `is_msgspec_struct_type` delegate to `msgspec.inspect.is_struct` and `msgspec.inspect.is_struct_type` with zero `issubclass(..., Struct)` calls remaining in `type_guards.py`.
- `numpy_array_enc_hook` resolves `(np.ndarray, np.generic)` once under `_NUMPY_CACHE_LOCK` and passes repeated-call and concurrent-thread tests.
- All ruff, mypy, and pytest checks exit `0`.
