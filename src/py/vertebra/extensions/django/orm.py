"""Zero-copy C-API ORM-to-Struct projection bridge for Django Models and QuerySets."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any, cast

from msgspec.inspect import is_struct_type

from vertebra._vertebra import hydrate_one_vectorcall, hydrate_rows_vectorcall, orm_to_struct_vectorcall

__all__ = (
    "ORMBridge",
    "model_to_struct",
    "models_to_structs",
    "rows_to_structs",
)


def model_to_struct[T](instance: Any, struct_type: type[T], *, fields: Sequence[str] | None = None) -> T:
    """Project a single Django Model instance or mapping into ``struct_type`` via ``PyObject_Vectorcall``."""
    field_names = tuple(fields) if fields is not None else _struct_fields(struct_type)
    if isinstance(instance, Mapping):
        if is_struct_type(struct_type):
            if isinstance(instance, dict):
                field_set = frozenset(field_names)
                if instance.keys() <= field_set:
                    return cast("T", hydrate_one_vectorcall(struct_type, instance, field_names))
                projected = {name: instance[name] for name in field_names if name in instance}
                return cast("T", hydrate_one_vectorcall(struct_type, projected, field_names))
            return cast("T", hydrate_one_vectorcall(struct_type, instance, field_names))
        data = {name: instance[name] for name in field_names if name in instance} if field_names else dict(instance)
        validate_fn = getattr(struct_type, "model_validate", None)
        if callable(validate_fn):
            return cast("T", validate_fn(data))
        return struct_type(**data)
    if is_struct_type(struct_type):
        return cast("T", orm_to_struct_vectorcall(struct_type, instance, field_names))
    data = {name: getattr(instance, name) for name in field_names}
    validate_fn = getattr(struct_type, "model_validate", None)
    if callable(validate_fn):
        return cast("T", validate_fn(data))
    return struct_type(**data)


def models_to_structs[T](
    instances: Iterable[Any],
    struct_type: type[T],
    *,
    fields: Sequence[str] | None = None,
) -> list[T]:
    """Project an iterable of Django Model instances into a list of ``struct_type``."""
    field_names = tuple(fields) if fields is not None else _struct_fields(struct_type)
    if is_struct_type(struct_type):
        items = instances if isinstance(instances, (list, tuple)) else list(instances)
        if not items:
            return []
        if isinstance(items[0], Mapping):
            return rows_to_structs(items, struct_type, columns=field_names)
        return cast("list[T]", orm_to_struct_vectorcall(struct_type, items, field_names))
    return [model_to_struct(inst, struct_type, fields=field_names) for inst in instances]


def rows_to_structs[T](
    rows: Sequence[Sequence[Any] | Mapping[str, Any]],
    struct_type: type[T],
    *,
    columns: Sequence[str] | None = None,
) -> list[T]:
    """Hydrate raw database tuples or dicts into ``struct_type`` via ``hydrate_rows_vectorcall``."""
    if not rows:
        return []
    first = rows[0]
    field_names = tuple(columns) if columns is not None else _struct_fields(struct_type)
    if is_struct_type(struct_type):
        if isinstance(first, (tuple, list)):
            return hydrate_rows_vectorcall(struct_type, rows, field_names)
        if isinstance(first, Mapping):
            field_set = frozenset(field_names)
            if all(not isinstance(r, dict) or r.keys() <= field_set for r in rows):
                return hydrate_rows_vectorcall(struct_type, rows, field_names)
            projected_rows = [
                {name: r[name] for name in field_names if name in r}
                if isinstance(r, dict) and not (r.keys() <= field_set)
                else r
                for r in rows
            ]
            return hydrate_rows_vectorcall(struct_type, projected_rows, field_names)
        return hydrate_rows_vectorcall(struct_type, [tuple(r) for r in rows], field_names)
    validate_fn = getattr(struct_type, "model_validate", None)
    if isinstance(first, Mapping):
        mapping_rows = cast("Sequence[Mapping[str, Any]]", rows)
        if callable(validate_fn):
            if field_names:
                return [cast("T", validate_fn({col: r[col] for col in field_names if col in r})) for r in mapping_rows]
            return [cast("T", validate_fn(dict(r))) for r in mapping_rows]
        if field_names:
            return [struct_type(**{col: r[col] for col in field_names if col in r}) for r in mapping_rows]
        return [struct_type(**dict(r)) for r in mapping_rows]
    seq_rows = cast("Sequence[Sequence[Any]]", rows)
    if callable(validate_fn):
        return [cast("T", validate_fn(dict(zip(field_names, row, strict=False)))) for row in seq_rows]
    return [struct_type(**dict(zip(field_names, row, strict=False))) for row in seq_rows]


class ORMBridge:
    """High-level helper binding Django Model and QuerySet projections to ``msgspec.Struct``."""

    __slots__ = ()

    @staticmethod
    def to_struct[T](instance: Any, struct_type: type[T], *, fields: Sequence[str] | None = None) -> T:
        """Convert one Django model instance into ``struct_type``."""
        return model_to_struct(instance, struct_type, fields=fields)

    @staticmethod
    def to_structs[T](
        instances: Iterable[Any],
        struct_type: type[T],
        *,
        fields: Sequence[str] | None = None,
    ) -> list[T]:
        """Convert multiple Django model instances into ``list[struct_type]``."""
        return models_to_structs(instances, struct_type, fields=fields)

    @staticmethod
    def from_rows[T](
        rows: Sequence[Sequence[Any] | Mapping[str, Any]],
        struct_type: type[T],
        *,
        columns: Sequence[str] | None = None,
    ) -> list[T]:
        """Hydrate raw rows into ``list[struct_type]``."""
        return rows_to_structs(rows, struct_type, columns=columns)


def _struct_fields(struct_type: type[Any]) -> tuple[str, ...]:
    """Return the ordered field names of a ``msgspec.Struct`` or Pydantic ``BaseModel``."""
    if hasattr(struct_type, "__struct_fields__"):
        return tuple(struct_type.__struct_fields__)
    if hasattr(struct_type, "model_fields"):
        return tuple(struct_type.model_fields.keys())
    return ()
