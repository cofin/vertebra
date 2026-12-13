"""Native Pydantic v2 detection, forward-ref rebuild, and batched OpenAPI JSON Schema generation."""

import contextlib
import dataclasses
import inspect
import types
import typing
from collections.abc import Iterable, Mapping, Sequence
from typing import Annotated, Any, Literal, TypeAliasType

from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import get_pydantic_type_adapter
from vertebra.utils.type_guards import unwrap_type_alias

__all__ = (
    "SchemaMode",
    "build_pydantic_json_schemas",
    "is_pydantic_schema_type",
    "rebuild_pydantic_types",
)

SchemaMode = Literal["validation", "serialization"]

_PYDANTIC_CLASS_ATTRS: tuple[str, ...] = (
    "__pydantic_core_schema__",
    "__pydantic_validator__",
    "__pydantic_serializer__",
    "__get_pydantic_core_schema__",
    "__pydantic_complete__",
)
_PYDANTIC_CONTAINER_ORIGINS: tuple[Any, ...] = (
    typing.Union,
    types.UnionType,
    list,
    tuple,
    set,
    frozenset,
    dict,
    Sequence,
    Mapping,
    Iterable,
)


def _has_pydantic_class_marker(candidate: type[Any]) -> bool:
    """Return True when ``candidate`` exposes a Pydantic v2 schema or codec attribute."""
    return any(hasattr(candidate, attr) for attr in _PYDANTIC_CLASS_ATTRS)


def _is_pydantic_schema_type_inner(annotation: Any, seen: set[int]) -> bool:
    """Recursively inspect ``annotation`` for Pydantic v2 markers with cycle protection."""
    obj_id = id(annotation)
    if obj_id in seen:
        return False
    seen.add(obj_id)

    if isinstance(annotation, TypeAliasType):
        unwrapped = unwrap_type_alias(annotation)
        if unwrapped is annotation or isinstance(unwrapped, TypeAliasType):
            return False
        return _is_pydantic_schema_type_inner(unwrapped, seen)

    origin = typing.get_origin(annotation)
    if origin is Annotated:
        annotated_args = typing.get_args(annotation)
        if not annotated_args:
            return False
        return _is_pydantic_schema_type_inner(annotated_args[0], seen)

    if inspect.isclass(annotation):
        return _has_pydantic_class_marker(annotation)

    if origin is not None:
        if _is_pydantic_schema_type_inner(origin, seen):
            return True
        if origin in _PYDANTIC_CONTAINER_ORIGINS:
            return any(
                _is_pydantic_schema_type_inner(arg, seen) for arg in typing.get_args(annotation) if arg is not Ellipsis
            )

    return False


def is_pydantic_schema_type(annotation: Any) -> bool:
    """Return True when ``annotation`` contains or resolves to a Pydantic v2 schema type.

    Inspects ``BaseModel`` subclasses, ``@pydantic.dataclasses.dataclass`` types, custom
    ``__get_pydantic_core_schema__`` types, PEP 695 ``TypeAliasType`` aliases, ``Annotated``
    wrappers, unions, and generic containers without importing ``pydantic``.
    """
    return _is_pydantic_schema_type_inner(annotation, set())


def _rebuild_pydantic_types_inner(annotation: Any, seen: set[int]) -> None:
    """Traverse ``annotation`` and rebuild incomplete Pydantic models or dataclasses."""
    obj_id = id(annotation)
    if obj_id in seen:
        return
    seen.add(obj_id)

    if isinstance(annotation, TypeAliasType):
        unwrapped = unwrap_type_alias(annotation)
        if unwrapped is annotation or isinstance(unwrapped, TypeAliasType):
            return
        _rebuild_pydantic_types_inner(unwrapped, seen)
        return

    origin = typing.get_origin(annotation)
    if origin is Annotated:
        annotated_args = typing.get_args(annotation)
        if annotated_args:
            _rebuild_pydantic_types_inner(annotated_args[0], seen)
        return

    if inspect.isclass(annotation):
        if getattr(annotation, "__pydantic_complete__", True) is False:
            model_rebuild = getattr(annotation, "model_rebuild", None)
            if callable(model_rebuild):
                with contextlib.suppress(Exception):
                    model_rebuild(raise_errors=False)
            elif dataclasses.is_dataclass(annotation) and hasattr(annotation, "__pydantic_validator__"):
                pydantic_dc = import_optional("pydantic.dataclasses")
                rebuild_dataclass = getattr(pydantic_dc, "rebuild_dataclass", None)
                if callable(rebuild_dataclass):
                    with contextlib.suppress(Exception):
                        rebuild_dataclass(annotation, raise_errors=False)

        generic_meta = getattr(annotation, "__pydantic_generic_metadata__", None)
        if isinstance(generic_meta, Mapping):
            for arg in generic_meta.get("args", ()):
                _rebuild_pydantic_types_inner(arg, seen)
        return

    if origin is not None:
        _rebuild_pydantic_types_inner(origin, seen)
        for arg in typing.get_args(annotation):
            if arg is not Ellipsis:
                _rebuild_pydantic_types_inner(arg, seen)


def rebuild_pydantic_types(annotation: Any) -> None:
    """Rebuild incomplete Pydantic models and dataclasses referenced by ``annotation``.

    Args:
        annotation: Type annotation, alias, union, or generic container to inspect.
    """
    _rebuild_pydantic_types_inner(annotation, set())


def _extract_json_schema_outputs(
    schema_map: Mapping[tuple[str, SchemaMode], Mapping[str, Any]],
    top_level: Mapping[str, Any],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Convert ``TypeAdapter.json_schemas`` return values into plain mutable dictionaries."""
    raw_defs = top_level.get("$defs")
    definitions: dict[str, dict[str, Any]] = (
        {str(name): dict(schema) for name, schema in raw_defs.items()} if isinstance(raw_defs, Mapping) else {}
    )
    keyed_schemas: dict[str, dict[str, Any]] = {key: dict(schema) for (key, _mode), schema in schema_map.items()}
    return keyed_schemas, definitions


def build_pydantic_json_schemas(
    entries: Sequence[tuple[str, SchemaMode, Any]],
    *,
    ref_template: str = "#/components/schemas/{model}",
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Build OpenAPI JSON Schemas and component definitions for a batch of Pydantic entries.

    Args:
        entries: Sequence of ``(key, mode, annotation)`` tuples where ``mode`` is
            ``"validation"`` or ``"serialization"``.
        ref_template: JSON Schema ``$ref`` template forwarded to
            ``pydantic.TypeAdapter.json_schemas``.

    Returns:
        A tuple ``(keyed_schemas, definitions)`` mapping each resolved entry key to its schema
        and each component schema name (including ``-Input`` / ``-Output`` splits when modes
        diverge) to its component definition.
    """
    if not entries:
        return {}, {}

    pydantic_mod = ensure_module("pydantic", package="pydantic")
    type_adapter_cls: Any = pydantic_mod.TypeAdapter
    schema_errors: tuple[type[BaseException], ...] = (
        pydantic_mod.PydanticUserError,
        pydantic_mod.PydanticUndefinedAnnotation,
        TypeError,
    )

    resolved_entries: list[tuple[str, SchemaMode, Any]] = []
    for key, mode, annotation in entries:
        rebuild_pydantic_types(annotation)
        try:
            adapter = get_pydantic_type_adapter(annotation)
        except schema_errors:
            continue
        resolved_entries.append((key, mode, adapter))

    if not resolved_entries:
        return {}, {}

    try:
        schema_map, top_level = type_adapter_cls.json_schemas(resolved_entries, ref_template=ref_template)
    except schema_errors:
        valid_entries: list[tuple[str, SchemaMode, Any]] = []
        single_schemas: dict[str, dict[str, Any]] = {}
        single_defs: dict[str, dict[str, Any]] = {}
        for entry in resolved_entries:
            try:
                one_map, one_top = type_adapter_cls.json_schemas((entry,), ref_template=ref_template)
            except schema_errors:
                continue
            valid_entries.append(entry)
            one_keyed, one_defs = _extract_json_schema_outputs(one_map, one_top)
            single_schemas.update(one_keyed)
            single_defs.update(one_defs)

        if not valid_entries:
            return {}, {}
        if len(valid_entries) == 1:
            return single_schemas, single_defs
        try:
            schema_map, top_level = type_adapter_cls.json_schemas(valid_entries, ref_template=ref_template)
        except schema_errors:
            return single_schemas, single_defs

    return _extract_json_schema_outputs(schema_map, top_level)
