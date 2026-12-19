"""Layered parameter containers, merging, and consumer overlay helpers."""

from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final

from vertebra.framework.params.declaration import ParamDeclaration
from vertebra.framework.params.markers import (
    _CONSTRAINT_FIELDS,
    _DOC_FIELDS,
    CookieParameter,
    HeaderParameter,
    ParamConflictError,
    ParameterKwarg,
    PathParameter,
    QueryParameter,
    _ascii_lower,
)
from vertebra.typing import Empty

if TYPE_CHECKING:
    from collections.abc import Iterator

    from vertebra.framework.params.markers import ParameterLocation, ParamKey

__all__ = (
    "LayerParameters",
    "apply_layer_parameters",
    "coerce_layer_parameters",
    "merge_parameter_kwargs",
)


class LayerParameters:
    """Immutable sequence-only container of layered ``ParameterKwarg`` definitions with ``.over()`` merging."""

    __slots__ = ("_by_key", "_items")
    __hash__ = None  # type: ignore[assignment]

    def __init__(self, parameters: Sequence[ParameterKwarg] = ()) -> None:
        """Validate sequence-only parameter items, require explicit names, and reject duplicates."""
        raw_parameters: Any = parameters
        if isinstance(raw_parameters, (Mapping, str, bytes, bytearray)):
            msg = "Layer parameters must be provided as a sequence of ParameterKwarg instances, not a mapping or string"
            raise TypeError(msg)
        if not isinstance(raw_parameters, Sequence):
            msg = (
                f"Layer parameters must be a sequence of ParameterKwarg instances, got {type(raw_parameters).__name__}"
            )
            raise TypeError(msg)

        by_key: dict[ParamKey, ParameterKwarg] = {}
        items: list[ParameterKwarg] = []
        for item in raw_parameters:
            if not isinstance(item, ParameterKwarg):
                msg = f"Layer parameter entries must be ParameterKwarg instances, got {item!r}"
                raise TypeError(msg)
            if item.param_type is None:
                msg = f"Layer parameter {item!r} must declare an explicit param_type (use QueryParameter, HeaderParameter, CookieParameter, or PathParameter)"
                raise ParamConflictError(msg)
            if not item.name:
                msg = f"Layer {item.param_type} parameter requires an explicit non-empty name"
                raise ParamConflictError(msg)
            key = (item.param_type, _ascii_lower(item.name) if item.param_type == "header" else item.name)
            if key in by_key:
                msg = f"Duplicate layer {key[0]} parameter {item.name!r}"
                raise ParamConflictError(msg)
            by_key[key] = item
            items.append(item)

        self._items: tuple[ParameterKwarg, ...] = tuple(items)
        self._by_key: MappingProxyType[ParamKey, ParameterKwarg] = MappingProxyType(by_key)

    def over(self, outer: "LayerParameters | Sequence[ParameterKwarg] | None") -> "LayerParameters":
        """Return a new ``LayerParameters`` layering ``self`` (inner) on top of ``outer``."""
        if outer is None:
            return self
        outer_layer = outer if isinstance(outer, LayerParameters) else LayerParameters(outer)
        if not outer_layer._items:
            return self
        if not self._items:
            return outer_layer

        merged_map: dict[ParamKey, ParameterKwarg] = dict(outer_layer._by_key)
        for item in self._items:
            key = item.param_key
            if key is None:
                continue
            existing = merged_map.get(key)
            if existing is None:
                merged_map[key] = item
            else:
                merged_map[key] = merge_parameter_kwargs(existing, item)
        return LayerParameters._from_validated(tuple(merged_map.values()), merged_map)

    def get(self, location: "ParameterLocation", wire_name: str) -> ParameterKwarg | None:
        """Look up a layer parameter by ``(location, wire_name)`` using ASCII case-folding for headers."""
        key = (location, _ascii_lower(wire_name) if location == "header" else wire_name)
        return self._by_key.get(key)

    def as_tuple(self) -> tuple[ParameterKwarg, ...]:
        """Return all layer parameters as an ordered tuple."""
        return self._items

    def __iter__(self) -> "Iterator[ParameterKwarg]":
        """Iterate over contained ``ParameterKwarg`` definitions in declaration order."""
        return iter(self._items)

    def __len__(self) -> int:
        """Return the number of declared layer parameters."""
        return len(self._items)

    def __bool__(self) -> bool:
        """Return True when at least one layer parameter is declared."""
        return bool(self._items)

    def __contains__(self, key: object) -> bool:
        """Return True when a ``ParamKey`` exists in this layer."""
        if isinstance(key, tuple) and len(key) == 2 and isinstance(key[0], str) and isinstance(key[1], str):
            norm_key = (key[0], _ascii_lower(key[1]) if key[0] == "header" else key[1])
            return norm_key in self._by_key
        return False

    def __eq__(self, other: object) -> bool:
        """Compare layer parameters by their ordered tuples."""
        if isinstance(other, LayerParameters):
            return self._items == other._items
        return NotImplemented

    def __repr__(self) -> str:
        """Return a readable representation of contained layer parameters."""
        return f"LayerParameters({list(self._items)!r})"

    @classmethod
    def _from_validated(
        cls,
        items: tuple[ParameterKwarg, ...],
        by_key: "dict[ParamKey, ParameterKwarg]",
    ) -> "LayerParameters":
        """Construct a ``LayerParameters`` from already validated entries."""
        instance = cls.__new__(cls)
        instance._items = items
        instance._by_key = MappingProxyType(by_key)
        return instance


def coerce_layer_parameters(
    parameters: LayerParameters | Sequence[ParameterKwarg] | None,
) -> LayerParameters:
    """Normalize a ``LayerParameters``, sequence of ``ParameterKwarg``, or ``None``."""
    if parameters is None:
        return _EMPTY_LAYER_PARAMETERS
    if isinstance(parameters, LayerParameters):
        return parameters
    raw_parameters: Any = parameters
    if (
        not raw_parameters
        and isinstance(raw_parameters, Sequence)
        and not isinstance(raw_parameters, (str, bytes, bytearray))
    ):
        return _EMPTY_LAYER_PARAMETERS
    return LayerParameters(parameters)


def merge_parameter_kwargs(base: ParameterKwarg, override: ParameterKwarg) -> ParameterKwarg:
    """Merge ``override`` (inner/consumer) over ``base`` (outer/layer) for constraint and doc fields."""
    target_cls = type(override) if type(override) is not ParameterKwarg else type(base)
    resolved_param_type = override.param_type if override.param_type is not None else base.param_type
    resolved_name = override.name if override.name is not None else base.name
    resolved_annotation = override.annotation if override.annotation is not Empty else base.annotation
    resolved_default = override.default if override.default is not Empty else base.default
    resolved_required = override.required if override.required is not None else base.required
    resolved_include = override.include_in_schema if override.include_in_schema is False else base.include_in_schema
    resolved_doc_only = override.documentation_only or base.documentation_only

    kwargs: dict[str, Any] = {
        "name": resolved_name,
        "param_type": resolved_param_type,
        "annotation": resolved_annotation,
        "default": resolved_default,
        "required": resolved_required,
        "include_in_schema": resolved_include,
        "documentation_only": resolved_doc_only,
    }
    for field in (*_CONSTRAINT_FIELDS, *_DOC_FIELDS):
        override_val = getattr(override, field)
        kwargs[field] = override_val if override_val is not None else getattr(base, field)

    if target_cls in (QueryParameter, HeaderParameter, CookieParameter, PathParameter):
        kwargs.pop("param_type", None)
    return target_cls(**kwargs)


def apply_layer_parameters(
    consumer_declarations: Sequence[ParamDeclaration],
    layer_parameters: LayerParameters | Sequence[ParameterKwarg] | None,
) -> tuple[ParamDeclaration, ...]:
    """Overlay layer parameter definitions onto consumer declarations and append typed orphan parameters."""
    layer = coerce_layer_parameters(layer_parameters)
    if not layer:
        return tuple(consumer_declarations)

    matched_keys: set[ParamKey] = set()
    result: list[ParamDeclaration] = []

    for decl in consumer_declarations:
        if decl.location == "body":
            result.append(decl)
            continue
        layer_kw = layer.get(decl.location, decl.wire_name)
        if layer_kw is None:
            result.append(decl)
            continue
        matched_keys.add(decl.param_key)
        merged_constraints = (
            merge_parameter_kwargs(layer_kw, decl.constraints) if decl.constraints is not None else layer_kw
        )
        effective_has_default = decl.has_default
        effective_default = decl.default
        if not effective_has_default and decl.default_factory is None:
            if merged_constraints.default is not Empty:
                effective_has_default = True
                effective_default = merged_constraints.default
            elif merged_constraints.required is False:
                effective_has_default = True
                effective_default = None
        result.append(
            ParamDeclaration(
                param_name=decl.param_name,
                location=decl.location,
                wire_name=decl.wire_name,
                annotation=decl.annotation,
                constraints=merged_constraints,
                media_type=decl.media_type,
                has_default=effective_has_default,
                default=effective_default,
                default_factory=decl.default_factory,
                skip_validation=decl.skip_validation,
            )
        )

    for layer_kw in layer:
        key = layer_kw.param_key
        if key is None or key in matched_keys:
            continue
        if layer_kw.documentation_only:
            continue
        if layer_kw.annotation is Empty:
            msg = (
                f"Orphan layer {key[0]} parameter {layer_kw.name!r} has no consumer and requires "
                "an explicit annotation=... or documentation_only=True"
            )
            raise ParamConflictError(msg)
        has_default = layer_kw.default is not Empty or layer_kw.required is False
        default_val = layer_kw.default if layer_kw.default is not Empty else None
        result.append(
            ParamDeclaration(
                param_name=layer_kw.name or key[1],
                location=key[0],
                wire_name=key[1],
                annotation=layer_kw.annotation,
                constraints=layer_kw,
                has_default=has_default,
                default=default_val,
            )
        )

    return tuple(result)


_EMPTY_LAYER_PARAMETERS: Final[LayerParameters] = LayerParameters()
