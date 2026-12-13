"""Zero-copy C-API ORM-to-Struct projection bridge for Django Models and QuerySets."""

import dataclasses
import threading
from collections.abc import Iterable, Mapping, Sequence
from types import GenericAlias
from typing import Any, Final, cast

from msgspec.inspect import is_struct_type

from vertebra._vertebra import hydrate_one_vectorcall, hydrate_rows_vectorcall, orm_to_struct_vectorcall
from vertebra.typing import LazyLoadError
from vertebra.utils.schema import can_vectorcall_hydrate_schema, to_schema
from vertebra.utils.serializers import get_pydantic_type_adapter
from vertebra.utils.type_guards import is_pydantic_model

__all__ = (
    "ORMBridge",
    "model_to_struct",
    "models_to_structs",
    "rows_to_structs",
)

_LAZY_PLAN_CACHE_MAX_SIZE: Final[int] = 1024
_LAZY_PLAN_LOCK: Final[threading.Lock] = threading.Lock()
type _RelationCheck = tuple[str, str, str | None]
type _DjangoLazyPlan = tuple[tuple[str, ...], tuple[_RelationCheck, ...], tuple[str, ...]]
_LAZY_PLAN_CACHE: dict[tuple[type[Any], tuple[str, ...]], _DjangoLazyPlan] = {}


def model_to_struct[T](
    instance: Any,
    struct_type: type[T],
    *,
    fields: Sequence[str] | None = None,
    no_lazy_load: bool = True,
) -> T:
    """Project a single Django Model instance or mapping into ``struct_type`` via ``PyObject_Vectorcall``."""
    field_names = tuple(fields) if fields is not None else _struct_fields(struct_type)
    vectorcall_ok = can_vectorcall_hydrate_schema(struct_type)
    target_cls: Any = struct_type
    if isinstance(instance, Mapping):
        if vectorcall_ok:
            return hydrate_one_vectorcall(struct_type, instance, field_names)
        if is_pydantic_model(target_cls) and not dataclasses.is_dataclass(target_cls):
            validator = cast("Any", struct_type).__pydantic_validator__
            if fields is not None:
                projected = {name: instance[name] for name in field_names if name in instance}
                return cast("T", validator.validate_python(projected))
            payload = instance if type(instance) is dict else dict(instance)
            return cast("T", validator.validate_python(payload))
        if hasattr(target_cls, "__pydantic_validator__"):
            dc_payload = (
                instance
                if (type(instance) is dict and fields is None)
                else (
                    {name: instance[name] for name in field_names if name in instance}
                    if field_names
                    else dict(instance)
                )
            )
            return cast("T", cast("Any", struct_type).__pydantic_validator__.validate_python(dc_payload))
        if is_struct_type(target_cls):
            if fields is not None:
                return to_schema(
                    {name: instance[name] for name in field_names if name in instance},
                    schema_type=struct_type,
                )
            return to_schema(instance, schema_type=struct_type)
        data = {name: instance[name] for name in field_names if name in instance} if field_names else dict(instance)
        return struct_type(**data)

    if vectorcall_ok:
        rust_no_lazy_load = _prepare_vectorcall_lazy_check(instance, field_names, no_lazy_load=no_lazy_load)
        return cast(
            "T",
            orm_to_struct_vectorcall(struct_type, instance, field_names, no_lazy_load=rust_no_lazy_load),
        )

    if no_lazy_load:
        _check_django_lazy_loads(instance, field_names, check_deferred=True)
    if is_pydantic_model(target_cls) and not dataclasses.is_dataclass(target_cls):
        validator = cast("Any", struct_type).__pydantic_validator__
        if fields is None:
            return cast("T", validator.validate_python(instance, from_attributes=True))
        return cast("T", validator.validate_python({name: getattr(instance, name) for name in field_names}))
    if hasattr(target_cls, "__pydantic_validator__"):
        return cast(
            "T",
            cast("Any", struct_type).__pydantic_validator__.validate_python(
                {name: getattr(instance, name) for name in field_names}
            ),
        )
    if is_struct_type(target_cls):
        if fields is not None:
            return to_schema({name: getattr(instance, name) for name in field_names}, schema_type=struct_type)
        source_obj: object = instance
        return to_schema(source_obj, schema_type=struct_type)
    return struct_type(**{name: getattr(instance, name) for name in field_names})


def models_to_structs[T](
    instances: Iterable[Any],
    struct_type: type[T],
    *,
    fields: Sequence[str] | None = None,
    no_lazy_load: bool = True,
) -> list[T]:
    """Project an iterable of Django Model instances into a list of ``struct_type``."""
    field_names = tuple(fields) if fields is not None else _struct_fields(struct_type)
    items = instances if isinstance(instances, (list, tuple)) else list(instances)
    if not items:
        return []
    if isinstance(items[0], Mapping):
        return rows_to_structs(items, struct_type, columns=field_names if fields is not None else None)
    if can_vectorcall_hydrate_schema(struct_type):
        rust_no_lazy_load = _prepare_batch_vectorcall_lazy_check(items, field_names, no_lazy_load=no_lazy_load)
        return orm_to_struct_vectorcall(struct_type, items, field_names, no_lazy_load=rust_no_lazy_load)
    if no_lazy_load:
        for item in items:
            _check_django_lazy_loads(item, field_names, check_deferred=True)
    target_cls: Any = struct_type
    if is_pydantic_model(target_cls) and not dataclasses.is_dataclass(target_cls):
        adapter = get_pydantic_type_adapter(GenericAlias(list, (struct_type,)))
        if fields is None:
            return cast("list[T]", adapter.validate_python(items, from_attributes=True))
        return cast(
            "list[T]",
            adapter.validate_python([{name: getattr(inst, name) for name in field_names} for inst in items]),
        )
    if hasattr(target_cls, "__pydantic_validator__"):
        adapter = get_pydantic_type_adapter(GenericAlias(list, (struct_type,)))
        return cast(
            "list[T]",
            adapter.validate_python([{name: getattr(inst, name) for name in field_names} for inst in items]),
        )
    if is_struct_type(target_cls):
        if fields is not None:
            return cast(
                "list[T]",
                to_schema(
                    [{name: getattr(inst, name) for name in field_names} for inst in items],
                    schema_type=struct_type,
                ),
            )
        return cast("list[T]", to_schema(items, schema_type=struct_type))
    return [model_to_struct(inst, struct_type, fields=field_names, no_lazy_load=False) for inst in items]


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
    if can_vectorcall_hydrate_schema(struct_type):
        if isinstance(first, (tuple, list, Mapping)):
            return hydrate_rows_vectorcall(struct_type, rows, field_names)
        return hydrate_rows_vectorcall(struct_type, [tuple(r) for r in rows], field_names)
    target_cls: Any = struct_type
    if is_pydantic_model(target_cls) or hasattr(target_cls, "__pydantic_validator__"):
        adapter = get_pydantic_type_adapter(GenericAlias(list, (struct_type,)))
        if isinstance(first, Mapping):
            mapping_rows = cast("Sequence[Mapping[str, Any]]", rows)
            if columns is not None:
                projected = [{col: r[col] for col in field_names if col in r} for r in mapping_rows]
                return cast("list[T]", adapter.validate_python(projected))
            if is_pydantic_model(target_cls) and not dataclasses.is_dataclass(target_cls):
                return cast("list[T]", adapter.validate_python(mapping_rows, from_attributes=True))
            dict_rows: Sequence[Any] = (
                mapping_rows if all(type(r) is dict for r in mapping_rows) else [dict(r) for r in mapping_rows]
            )
            return cast("list[T]", adapter.validate_python(dict_rows))
        seq_rows = cast("Sequence[Sequence[Any]]", rows)
        return cast(
            "list[T]",
            adapter.validate_python([dict(zip(field_names, row, strict=False)) for row in seq_rows]),
        )
    if is_struct_type(target_cls):
        if isinstance(first, Mapping):
            mapping_rows = cast("Sequence[Mapping[str, Any]]", rows)
            if columns is not None:
                projected_structs = [{col: r[col] for col in field_names if col in r} for r in mapping_rows]
                return cast("list[T]", to_schema(projected_structs, schema_type=struct_type))
            return cast("list[T]", to_schema(mapping_rows, schema_type=struct_type))
        seq_rows = cast("Sequence[Sequence[Any]]", rows)
        return cast(
            "list[T]",
            to_schema([dict(zip(field_names, row, strict=False)) for row in seq_rows], schema_type=struct_type),
        )
    if isinstance(first, Mapping):
        mapping_rows = cast("Sequence[Mapping[str, Any]]", rows)
        if field_names:
            return [struct_type(**{col: r[col] for col in field_names if col in r}) for r in mapping_rows]
        return [struct_type(**dict(r)) for r in mapping_rows]
    seq_rows = cast("Sequence[Sequence[Any]]", rows)
    return [struct_type(**dict(zip(field_names, row, strict=False))) for row in seq_rows]


class ORMBridge:
    """High-level helper binding Django Model and QuerySet projections to ``msgspec.Struct``."""

    __slots__ = ()

    @staticmethod
    def to_struct[T](
        instance: Any,
        struct_type: type[T],
        *,
        fields: Sequence[str] | None = None,
        no_lazy_load: bool = True,
    ) -> T:
        """Convert one Django model instance into ``struct_type``."""
        return model_to_struct(instance, struct_type, fields=fields, no_lazy_load=no_lazy_load)

    @staticmethod
    def to_structs[T](
        instances: Iterable[Any],
        struct_type: type[T],
        *,
        fields: Sequence[str] | None = None,
        no_lazy_load: bool = True,
    ) -> list[T]:
        """Convert multiple Django model instances into ``list[struct_type]``."""
        return models_to_structs(instances, struct_type, fields=fields, no_lazy_load=no_lazy_load)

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
    """Return the ordered field names of a Struct, Pydantic model, dataclass, or attrs class."""
    if hasattr(struct_type, "__struct_fields__"):
        return tuple(struct_type.__struct_fields__)
    if hasattr(struct_type, "model_fields"):
        return tuple(struct_type.model_fields.keys())
    if dataclasses.is_dataclass(struct_type):
        return tuple(f.name for f in dataclasses.fields(struct_type) if f.init)
    if hasattr(struct_type, "__attrs_attrs__"):
        return tuple(a.name for a in struct_type.__attrs_attrs__ if a.init)
    return ()


def _django_lazy_plan(model_cls: type[Any], field_names: tuple[str, ...]) -> _DjangoLazyPlan:
    """Return a cached Django model lazy-load inspection plan for ``(model_cls, field_names)``."""
    global _LAZY_PLAN_CACHE
    cache_key = (model_cls, field_names)
    try:
        cached = _LAZY_PLAN_CACHE.get(cache_key)
    except TypeError:
        cached = None
    if cached is not None:
        return cached

    meta = getattr(model_cls, "_meta", None)
    concrete_attnames: set[str] | tuple[()] = (
        {f.attname for f in meta.concrete_fields} if meta is not None and hasattr(meta, "concrete_fields") else ()
    )
    deferred_fields: list[str] = []
    cached_relations: list[_RelationCheck] = []
    prefetched_relations: list[str] = []

    for name in field_names:
        desc = getattr(model_cls, name, None)
        if desc is not None and hasattr(desc, "is_cached"):
            rel_field = getattr(desc, "field", None)
            rel_target = rel_field if rel_field is not None else getattr(desc, "related", None)
            cache_name = str(getattr(rel_target, "cache_name", name))
            fk_attname = getattr(rel_field, "attname", None) if rel_field is not None else None
            cached_relations.append((name, cache_name, fk_attname))
        elif desc is not None and hasattr(desc, "related_manager_cls"):
            prefetched_relations.append(name)
        elif (
            desc is not None and type(desc).__name__ in ("DeferredAttribute", "ForeignKeyDeferredAttribute")
        ) or name in concrete_attnames:
            deferred_fields.append(name)

    plan: _DjangoLazyPlan = (
        tuple(deferred_fields),
        tuple(cached_relations),
        tuple(prefetched_relations),
    )
    try:
        with _LAZY_PLAN_LOCK:
            existing = _LAZY_PLAN_CACHE.get(cache_key)
            if existing is not None:
                return existing
            updated = dict(_LAZY_PLAN_CACHE)
            while len(updated) >= _LAZY_PLAN_CACHE_MAX_SIZE:
                updated.pop(next(iter(updated)), None)
            updated[cache_key] = plan
            _LAZY_PLAN_CACHE = updated
    except TypeError:
        pass
    return plan


def _check_django_lazy_loads(
    instance: Any,
    field_names: tuple[str, ...],
    *,
    check_deferred: bool = True,
) -> None:
    """Raise ``LazyLoadError`` when accessing ``field_names`` on ``instance`` would trigger lazy loading."""
    state = getattr(instance, "_state", None)
    if state is None:
        return
    model_cls = type(instance)
    if hasattr(model_cls, "_meta"):
        deferred_fields, cached_relations, prefetched_relations = _django_lazy_plan(model_cls, field_names)
        inst_dict = instance.__dict__
        if check_deferred and deferred_fields:
            for name in deferred_fields:
                if name not in inst_dict:
                    raise LazyLoadError(f"Cannot access deferred Django field '{name}' with no_lazy_load=True")
        if cached_relations:
            fields_cache = getattr(state, "fields_cache", None)
            for field_name, cache_name, fk_attname in cached_relations:
                if fields_cache is None or cache_name not in fields_cache:
                    if fk_attname is not None and fk_attname in inst_dict and inst_dict[fk_attname] is None:
                        continue
                    raise LazyLoadError(f"Cannot access unloaded Django relation '{field_name}' with no_lazy_load=True")
        if prefetched_relations:
            prefetched = getattr(instance, "_prefetched_objects_cache", None)
            for name in prefetched_relations:
                if prefetched is None or name not in prefetched:
                    raise LazyLoadError(f"Cannot access unloaded Django relation '{name}' with no_lazy_load=True")
        return

    if check_deferred:
        get_deferred = getattr(instance, "get_deferred_fields", None)
        if callable(get_deferred):
            deferred: Any = get_deferred()
            for name in field_names:
                if name in deferred:
                    raise LazyLoadError(f"Cannot access deferred Django field '{name}' with no_lazy_load=True")
    fields_cache = getattr(state, "fields_cache", None)
    inst_dict = instance.__dict__
    for name in field_names:
        if name in inst_dict:
            continue
        if fields_cache is not None and name in fields_cache:
            continue
        if isinstance(getattr(model_cls, name, None), property):
            continue
        raise LazyLoadError(f"Cannot access unloaded Django attribute '{name}' with no_lazy_load=True")


def _prepare_vectorcall_lazy_check(
    instance: Any,
    field_names: tuple[str, ...],
    *,
    no_lazy_load: bool,
) -> bool:
    """Enforce Django relation checks ahead of C-API vectorcall and return the Rust ``no_lazy_load`` flag."""
    if not no_lazy_load or getattr(instance, "_state", None) is None:
        return no_lazy_load
    model_cls = type(instance)
    if hasattr(model_cls, "_meta"):
        _, cached_relations, prefetched_relations = _django_lazy_plan(model_cls, field_names)
        if not cached_relations and not prefetched_relations:
            return True
        _check_django_lazy_loads(instance, field_names, check_deferred=True)
        return False
    _check_django_lazy_loads(instance, field_names, check_deferred=True)
    return False


def _prepare_batch_vectorcall_lazy_check(
    items: Sequence[Any],
    field_names: tuple[str, ...],
    *,
    no_lazy_load: bool,
) -> bool:
    """Enforce Django relation checks across a batch ahead of C-API vectorcall."""
    if not no_lazy_load or getattr(items[0], "_state", None) is None:
        return no_lazy_load
    first_type = type(items[0])
    if hasattr(first_type, "_meta"):
        _, cached_relations, prefetched_relations = _django_lazy_plan(first_type, field_names)
        if not cached_relations and not prefetched_relations:
            return True
        for item in items:
            _check_django_lazy_loads(item, field_names, check_deferred=True)
        return False
    for item in items:
        _check_django_lazy_loads(item, field_names, check_deferred=True)
    return False
