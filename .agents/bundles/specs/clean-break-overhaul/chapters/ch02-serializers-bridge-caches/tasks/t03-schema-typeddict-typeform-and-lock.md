---
type: Task
id: "ch02:t03"
chapter_id: ch02-serializers-bridge-caches
title: "Adopt TypeForm, TypedDict msgspec.convert & lock _MSGSPEC_FIELD_CACHE in utils/schema.py"
description: "Annotate to_schema and to_value_type with TypeForm, upgrade TypedDict hydration via msgspec.convert, and protect _MSGSPEC_FIELD_CACHE with a lock and immutable snapshot swap."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t01"
  - "ch02:t02"
read_set:
  - "src/py/vertebra/utils/schema.py:1-75"
  - "src/py/vertebra/utils/schema.py:108-166"
  - "src/py/vertebra/utils/schema.py:341-418"
  - "src/py/tests/unit/utils/test_dispatch_schema_converters.py:80-130"
files:
  - src/py/vertebra/utils/schema.py
tests:
  - src/py/tests/unit/utils/test_dispatch_schema_converters.py
estimated_loc: 130
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: utils-schema
    resource: "repo:src/py/vertebra/utils/schema.py::to_schema"
    title: "Schema hydration and msgspec field plan cache"
tags:
  - msgspec
  - schema
  - typeddict
  - free-threaded
completed_at: 2026-12-12T20:42:15Z
blocked_reason: null
---

## Objective & Scope Boundary

Upgrade `src/py/vertebra/utils/schema.py` to use `TypeForm` annotations for `to_schema` and `to_value_type`, validate and coerce `TypedDict` targets through `msgspec.convert` (using `msgspec>=0.23.0` non-dict `Mapping` support plus attribute extraction for `Struct`/dataclass/ORM instances), and synchronize `_MSGSPEC_FIELD_CACHE` for free-threaded safety (`#344`, `#345`)[^utils-schema].

Out of scope: serializer pool internals (`ch02:t04`–`ch02:t05`) and Rust bridge vectorcall (`ch02:t08`–`ch02:t09`).

## Bounded Read Manifest

- `src/py/vertebra/utils/schema.py:1-75` — imports, `_MSGSPEC_FIELD_CACHE`, and `to_schema` overloads.
- `src/py/vertebra/utils/schema.py:108-166` — `to_value_type` signature and `TypedDict` branch.
- `src/py/vertebra/utils/schema.py:341-418` — `_msgspec_field_plan` cache eviction and `_hydrate_single_schema` `TypedDict` branch.
- `src/py/tests/unit/utils/test_dispatch_schema_converters.py:80-130` — existing schema hydration fixtures and tests.

## Contracts & Edge Cases

1. **`TypeForm` annotations (`src/py/vertebra/utils/schema.py`)**[^utils-schema]:
   - Import `TypeForm` inside `if TYPE_CHECKING:` (`from typing_extensions import TypeForm`) and quote `"TypeForm[T]"` in overload signatures so runtime execution has zero dependency on `typing_extensions` and stays ready for future-annotation removal in `ch08`.
   - Add `TypeForm[T]` overloads on `to_schema` (`schema_type: "TypeForm[T]"`) and `to_value_type` (`value_type: "TypeForm[T]"`) alongside existing `None` / `Any` overloads so unions, `TypedDict`, and parameterized generics type-check cleanly under `mypy --strict` and `pyright`.
2. **`TypedDict` conversion via `msgspec.convert` (`_hydrate_single_schema` and `to_value_type`)**:
   - Note verified on live `msgspec 0.23.0`: `msgspec.convert(obj, type=TD, strict=False)` natively validates and coerces both `dict` and non-dict `Mapping` instances (`MappingProxyType`, custom `Mapping` subclasses), whereas `Struct`, `@dataclass`, and arbitrary attribute-bearing objects raise `ValidationError: Expected object` even with `from_attributes=True`.
   - Implement `_convert_typed_dict(item: Any, schema_type: Any) -> Any`:
     - If `isinstance(item, Mapping)`: return `msgspec.convert(item, type=schema_type, strict=False, from_attributes=True)`.
     - If `is_msgspec_struct(item)`: convert via `msgspec.convert(msgspec.to_builtins(item), type=schema_type, strict=False, from_attributes=True)`.
     - If `is_dataclass_instance(item)`: convert via `msgspec.convert(dataclass_to_dict(item), type=schema_type, strict=False, from_attributes=True)`.
     - Otherwise extract declared `TypedDict` keys (`getattr(schema_type, "__required_keys__", frozenset()) | getattr(schema_type, "__optional_keys__", frozenset())`) from `item` via `getattr` (preserving missing optional keys cleanly) when attributes exist, falling back to `dict(item)` if iterable of pairs, and pass the resulting mapping to `msgspec.convert(..., type=schema_type, strict=False, from_attributes=True)`.
   - Use `_convert_typed_dict` in both `_hydrate_single_schema` and `to_value_type` so `TypedDict` field types are coerced and required keys validated instead of returning an unvalidated `dict(item)`.
3. **Free-threaded `_MSGSPEC_FIELD_CACHE` locking**:
   - Add `_MSGSPEC_FIELD_CACHE_LOCK: Final[threading.Lock] = threading.Lock()`.
   - Replace unsynchronized `_MSGSPEC_FIELD_CACHE.pop(next(iter(...)))` with lock-free read `cached = _MSGSPEC_FIELD_CACHE.get(schema_type)` and lock-protected immutable dict snapshot swap under `_MSGSPEC_FIELD_CACHE_LOCK`, enforcing `_SCHEMA_CACHE_MAX_SIZE = 1024`.

## Test Matrix

- `test_dispatch_schema_converters.py`:
  - `to_schema` and `to_value_type` hydrate `TypedDict` from `dict`, `MappingProxyType`, custom `Mapping`, `msgspec.Struct`, `@dataclass`, and plain attribute-bearing objects, coercing scalar fields (`"42"` -> `42`) and raising `msgspec.ValidationError` when a required key is missing or invalid.
  - 8-thread `threading.Barrier` test exercising `to_schema` across 1,050 dynamic `msgspec.defstruct` classes simultaneously, asserting zero `RuntimeError` and `len(_MSGSPEC_FIELD_CACHE) <= 1024`.
  - Concurrent `TypeDispatcher` lookup and registration test in the same module confirms safe MRO dispatch.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/utils/schema.py src/py/tests/unit/utils/test_dispatch_schema_converters.py
uv run --no-sync ruff format --check src/py/vertebra/utils/schema.py src/py/tests/unit/utils/test_dispatch_schema_converters.py
uv run --no-sync mypy src/py/vertebra/utils/schema.py src/py/tests/unit/utils/test_dispatch_schema_converters.py
uv run --no-sync pyright src/py/vertebra/utils/schema.py
uv run --no-sync pytest src/py/tests/unit/utils/test_dispatch_schema_converters.py -q --tb=short
```

## Acceptance Criteria

- `to_schema` and `to_value_type` accept `TypeForm` targets and pass `mypy --strict` and bare `pyright`.
- `TypedDict` hydration validates and coerces `Mapping`, `Struct`, `dataclass`, and attribute-bearing inputs cleanly via `msgspec.convert`.
- `_MSGSPEC_FIELD_CACHE` is lock-protected with immutable snapshot swaps and stays capped at 1,024 entries under concurrent access.
- All ruff, mypy, pyright, and pytest checks exit `0`.
