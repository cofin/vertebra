---
type: Task
id: "ch02:t11"
chapter_id: ch02-serializers-bridge-caches
title: "Remove per-row tuple rebuilds in sqlspec/_driver/base.py and django/orm.py"
description: "Pass dict and tuple rows directly into C-API hydrate_rows_vectorcall/hydrate_one_vectorcall/orm_to_struct_vectorcall without rebuilding intermediate Python tuples per row."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch02:t01"
  - "ch02:t10"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_driver/base.py:860-878"
  - "src/py/vertebra/extensions/django/orm.py:1-112"
  - "src/py/tests/unit/extensions/django/test_orm.py:55-75"
  - "src/py/tests/unit/extensions/sqlspec/test_driver.py:1-80"
files:
  - src/py/vertebra/extensions/sqlspec/_driver/base.py
  - src/py/vertebra/extensions/django/orm.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/django/test_orm.py
estimated_loc: 105
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: sqlspec-driver-base
    resource: "repo:src/py/vertebra/extensions/sqlspec/_driver/base.py::BaseSyncDriver"
    title: "SQLSpec base driver row hydration"
  - id: django-orm
    resource: "repo:src/py/vertebra/extensions/django/orm.py::rows_to_structs"
    title: "Django ORM and row-to-Struct projection bridge"
tags:
  - vectorcall
  - sqlspec
  - django
  - zero-copy
completed_at: 2026-12-12T21:19:31Z
blocked_reason: null
---

## Objective & Scope Boundary

Eliminate Python-side per-row `tuple(...)` rebuild comprehensions in `BaseSyncDriver._hydrate_rows_schema` (`src/py/vertebra/extensions/sqlspec/_driver/base.py`) and `model_to_struct` / `models_to_structs` / `rows_to_structs` (`src/py/vertebra/extensions/django/orm.py`), letting Rust `hydrate_rows_vectorcall`, `hydrate_one_vectorcall`, and `orm_to_struct_vectorcall` hydrate `dict`, `Mapping`, `tuple`, `list`, and ORM sequences directly (`#341`, `#345`)[^sqlspec-driver-base][^django-orm].

Out of scope: direct DB-to-HTTP `return_format` / `select` overrides (`ch03-sqlspec-data-plane`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/_driver/base.py:860-878` — `BaseSyncDriver._hydrate_rows_schema`.
- `src/py/vertebra/extensions/django/orm.py:1-112` — `model_to_struct`, `models_to_structs`, `rows_to_structs`, `ORMBridge`, `_struct_fields`.
- `src/py/tests/unit/extensions/sqlspec/test_driver.py:1-80` — driver schema hydration tests.
- `src/py/tests/unit/extensions/django/test_orm.py:55-75` — Django `ORMBridge` / `OrderRecord` tests.

## Contracts & Edge Cases

1. **`src/py/vertebra/extensions/sqlspec/_driver/base.py`**[^sqlspec-driver-base]:
   - Import `is_typed_dict` from `vertebra.utils.type_guards`.
   - In `BaseSyncDriver._hydrate_rows_schema(rows: list[Any], schema_type: type[Any] | None) -> list[Any]`:
     - Keep fast early exit: `if not rows or schema_type is None or schema_type is dict: return rows`.
     - Check `if is_typed_dict(schema_type): return cast("list[Any]", msgspec.convert(rows, type=GenericAlias(list, (schema_type,))))` **BEFORE** calling `isinstance(first, schema_type)` and **BEFORE** `plan.hydrate_rows(rows)` so `TypedDict` schemas never raise `TypeError` on `isinstance` and never route into `hydrate_rows_vectorcall`.
     - Check `first = rows[0]` and `if isinstance(first, schema_type): return rows`.
     - Compile `plan = TypeCodecRegistry.compile(schema_type)`:
       - When `type(first) is dict or isinstance(first, dict)`: call `return plan.hydrate_rows(rows)` directly (removing `cols = tuple(first.keys()); tuple_rows = [tuple(row.get(col) for col in cols) for row in rows]`). `hydrate_rows_vectorcall` handles exact `PyDict` items via `PyObject_VectorcallDict` or cached `pydantic_validate_python` directly in C without Python tuple reconstruction.
       - When `isinstance(first, Mapping)` (non-`dict` `Mapping` rows): call `return plan.hydrate_rows(rows, tuple(first.keys()))` using Rust's `PyMapping_Check` vectorcall path directly without rebuilding tuples.
       - Keep `msgspec.convert(rows, type=GenericAlias(list, (schema_type,)))` fallback for non-mapping row inputs.
2. **`src/py/vertebra/extensions/django/orm.py`**[^django-orm]:
   - Import `hydrate_one_vectorcall` alongside `hydrate_rows_vectorcall` and `orm_to_struct_vectorcall`, and use `msgspec.inspect.is_struct_type(struct_type)` instead of `issubclass(struct_type, msgspec.Struct)`.
   - `model_to_struct`:
     - When `isinstance(instance, Mapping)` and `is_struct_type(struct_type)`:
       - Compute `field_set = frozenset(field_names)`.
       - If `isinstance(instance, dict)`: call `hydrate_one_vectorcall(struct_type, instance, field_names)` directly ONLY when `instance.keys() <= field_set` (exact key-subset check, never length equality alone). Whenever `instance` has any key outside `field_set` (whether `fields` is `None` or explicitly provided), project `{name: instance[name] for name in field_names if name in instance}` (or `{name: instance.get(name) for name in field_names}` if preserving explicit `None` for missing required keys; specifically verify against existing `model_to_struct` projection semantics) before calling `hydrate_one_vectorcall` so `PyObject_VectorcallDict` never raises `TypeError` for unexpected keyword arguments.
       - If `instance` is a non-`dict` `Mapping`: pass `instance` directly to `hydrate_one_vectorcall(struct_type, instance, field_names)` because Rust's `PyMapping_Check` path fetches only `kwnames = field_names`.
   - `models_to_structs`:
     - When `is_struct_type(struct_type)`: materialize `items = instances if isinstance(instances, (list, tuple)) else list(instances)`; if empty return `[]`; if `isinstance(items[0], Mapping)`, delegate directly to `rows_to_structs(items, struct_type, columns=field_names)`; otherwise call `cast("list[T]", orm_to_struct_vectorcall(struct_type, items, field_names))` in ONE batch FFI call instead of a per-item Python loop.
   - `rows_to_structs`:
     - When `is_struct_type(struct_type)`:
       - For `tuple`/`list` rows (`isinstance(first, (tuple, list))`): pass `rows` directly to `hydrate_rows_vectorcall(struct_type, rows, field_names)` with zero `[tuple(r) for r in rows]` rebuild, using `ch02:t09`'s `ColumnPermutationPlan` positional vectorcall.
       - For `Mapping` rows (`isinstance(first, Mapping)`): compute `field_set = frozenset(field_names)`. Pass `rows` directly to `hydrate_rows_vectorcall(struct_type, rows, field_names)` ONLY when every `dict` row satisfies `r.keys() <= field_set`, checking actual key membership across rows rather than `columns is None` or length equality. When any `dict` row has extra keys outside `field_set` (including a later row with extra keys, extra columns with `columns=None`, or a same-length dict with mismatched keys), project extra-key dicts (`{name: r[name] for name in field_names if name in r}`) before calling `hydrate_rows_vectorcall`.
     - For Pydantic or plain classes, avoid unnecessary `[tuple(r) for r in rows]` when `first` is already a `tuple`/`list`.

## Test Matrix

- `test_driver.py`:
  - `BaseSyncDriver._hydrate_rows_schema` hydrates `list[dict]` into `msgspec.Struct` (including defaults and permuted keys), `pydantic.BaseModel`, `@dataclass`, and `TypedDict` (verifying `is_typed_dict` routes cleanly to `msgspec.convert` before `isinstance` without raising `TypeError`).
  - Heterogeneous dicts with omitted optional fields use the `Struct` field defaults accurately.
- `test_orm.py`:
  - `rows_to_structs` hydrates `list[tuple]` (identity and permuted column order), `list[list]`, and `list[dict]` into `OrderRecord` without per-row tuple copying on matching rows. Cover extra columns with `columns=None`, explicit `columns` subsets, same-length dicts with mismatched keys, and batches where a later row carries an extra column.
  - `model_to_struct` and `models_to_structs` hydrate single and batch Django-like model objects and mappings cleanly (including dicts with extra keys when `fields=None` or explicit, plus Pydantic and plain classes).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/_driver/base.py src/py/vertebra/extensions/django/orm.py src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/django/test_orm.py
uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/_driver/base.py src/py/vertebra/extensions/django/orm.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/_driver/base.py src/py/vertebra/extensions/django/orm.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_driver.py src/py/tests/unit/extensions/django/test_orm.py -q --tb=short
```

## Acceptance Criteria

- Neither `BaseSyncDriver._hydrate_rows_schema` nor `src/py/vertebra/extensions/django/orm.py::rows_to_structs` contains `[tuple(...) for ... in rows]` per-row tuple rebuild loops on standard `dict`/`tuple`/`list` rows.
- `models_to_structs` batches ORM object sequences in one `orm_to_struct_vectorcall` call.
- `django/orm.py` uses `msgspec.inspect.is_struct_type`.
- All ruff, mypy, and pytest checks exit `0`.
