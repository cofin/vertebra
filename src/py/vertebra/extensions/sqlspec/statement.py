"""Isolated statement configurations shared by adapter cores and drivers."""

from collections.abc import Callable, Collection, Mapping
from copy import copy, deepcopy
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Final, NamedTuple

from sqlspec.core import ParameterStyle, ParameterStyleConfig, StatementConfig, build_statement_config_from_profile
from sqlspec.core.cache import get_cache_config

from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from sqlspec.core import DriverParameterProfile

__all__ = (
    "DeclaredJsonCoercer",
    "build_cached_statement_config",
    "coerce_declared_json",
    "native_statement_config",
)


class DeclaredJsonCoercer:
    """Value-comparable callable adapting a custom JSON serializer for ``declared_json_coercer``."""

    __slots__ = ("serializer",)

    def __init__(self, serializer: Callable[[Any], str]) -> None:
        self.serializer = serializer

    def __call__(self, value: Any, declared_type: str) -> Any:
        _ = declared_type
        if value is None or isinstance(value, str):
            return value
        return self.serializer(value)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, DeclaredJsonCoercer):
            return bool(self.serializer == other.serializer)
        return NotImplemented

    def __hash__(self) -> int:
        return hash((DeclaredJsonCoercer, self.serializer))


def coerce_declared_json(value: Any, declared_type: str) -> Any:
    """Serialize non-string declared JSON and JSONB values for parameter binding."""
    _ = declared_type
    if value is None or isinstance(value, str):
        return value
    return encode_json(value)


_SUPPORTS_DECLARED_JSON_COERCER: Final[bool] = hasattr(
    ParameterStyleConfig(ParameterStyle.QMARK), "declared_json_coercer"
)


class _StatementTemplate(NamedTuple):
    """Reuse parameter planning while each driver owns its mutable SQLSpec state."""

    dialect: str
    caching: bool
    parameters: ParameterStyleConfig
    options: dict[str, Any] | None = None

    def build(self) -> StatementConfig:
        """SQLSpec's copy protocol rebuilds the parameter style and its coercion map."""
        parameters = copy(self.parameters)
        if self.options:
            return StatementConfig(parameter_config=parameters, **deepcopy(self.options))
        return StatementConfig(parameter_config=parameters, dialect=self.dialect, enable_caching=self.caching)


@lru_cache(maxsize=128)
def _profile_template(
    dialect: str,
    profile: "DriverParameterProfile | Callable[[], DriverParameterProfile]",
    caching: bool,
    declared_json_coercer: Callable[[Any, str], Any] | None = None,
) -> _StatementTemplate:
    resolved = profile() if callable(profile) else profile
    parameter_overrides: dict[str, Any] | None = None
    if declared_json_coercer is not None and _SUPPORTS_DECLARED_JSON_COERCER:
        parameter_overrides = {"declared_json_coercer": declared_json_coercer}
    config = build_statement_config_from_profile(
        resolved,
        parameter_overrides=parameter_overrides,
        statement_overrides={"dialect": dialect, "enable_caching": caching},
        json_serializer=encode_json,
        json_deserializer=decode_json,
    )
    options = None
    if resolved.statement_kwargs:
        options = {k: v for k, v in resolved.statement_kwargs.items() if v is not None}
        options.update(dialect=dialect, enable_caching=caching)
    return _StatementTemplate(dialect, caching, config.parameter_config, options)


def build_cached_statement_config(
    dialect: str,
    profile: "DriverParameterProfile | Callable[[], DriverParameterProfile]",
    *,
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str], Any] | None = None,
    custom_type_coercions: Mapping[type[Any], Callable[[Any], Any]] | None = None,
    output_transformer: Callable[[str, Any], tuple[str, Any]] | None = None,
    declared_json_coercer: Callable[[Any, str], Any] | None = None,
    **extra_overrides: Any,
) -> StatementConfig:
    """Build an isolated SQLSpec configuration from a profile or a zero-argument profile factory."""
    caching = bool(get_cache_config().compiled_cache_enabled)
    if (
        json_serializer is None
        and json_deserializer is None
        and custom_type_coercions is None
        and output_transformer is None
        and not extra_overrides
        and _can_cache_key(profile)
        and _can_cache_key(declared_json_coercer)
    ):
        return _profile_template(dialect, profile, caching, declared_json_coercer).build()

    parameters: dict[str, Any] = {}
    if custom_type_coercions is not None:
        parameters["type_coercion_map"] = custom_type_coercions
    if output_transformer is not None:
        parameters["output_transformer"] = output_transformer
    if declared_json_coercer is not None and _SUPPORTS_DECLARED_JSON_COERCER:
        parameters["declared_json_coercer"] = declared_json_coercer
    return build_statement_config_from_profile(
        profile() if callable(profile) else profile,
        parameter_overrides=parameters,
        statement_overrides={"dialect": dialect, "enable_caching": caching, **extra_overrides},
        json_serializer=encode_json if json_serializer is None else json_serializer,
        json_deserializer=decode_json if json_deserializer is None else json_deserializer,
    )


def _can_cache_key(key: object) -> bool:
    try:
        hash(key)
    except TypeError:
        return False
    return True


def _build_parameter_style_config(
    *,
    default_style: ParameterStyle,
    supported_styles: Collection[ParameterStyle],
    execution_style: ParameterStyle | None,
    supported_execution_styles: Collection[ParameterStyle],
    preserve_parameter_format: bool,
    allow_mixed_parameter_styles: bool,
    type_coercion_map: Mapping[type[Any], Callable[[Any], Any]] | None,
    json_serializer: Callable[[Any], str],
    json_deserializer: Callable[[str], Any],
    declared_json_coercer: Callable[[Any, str], Any] | None,
) -> ParameterStyleConfig:
    extra_kwargs: dict[str, Any] = {}
    if declared_json_coercer is not None and _SUPPORTS_DECLARED_JSON_COERCER:
        extra_kwargs["declared_json_coercer"] = declared_json_coercer
    return ParameterStyleConfig(
        default_parameter_style=default_style,
        supported_parameter_styles=supported_styles,
        default_execution_parameter_style=execution_style,
        supported_execution_parameter_styles=supported_execution_styles,
        preserve_parameter_format=preserve_parameter_format,
        allow_mixed_parameter_styles=allow_mixed_parameter_styles,
        type_coercion_map=type_coercion_map,
        json_serializer=json_serializer,
        json_deserializer=json_deserializer,
        **extra_kwargs,
    )


@lru_cache(maxsize=128)
def _native_template(
    dialect: str,
    execution_style: ParameterStyle | None,
    default_style: ParameterStyle,
    inputs: frozenset[ParameterStyle],
    outputs: frozenset[ParameterStyle],
    preserve: bool,
    mixed: bool,
    coercions: tuple[tuple[type[Any], Callable[[Any], Any]], ...],
    caching: bool,
    declared_json_coercer: Callable[[Any, str], Any] | None = None,
) -> _StatementTemplate:
    return _StatementTemplate(
        dialect,
        caching,
        _build_parameter_style_config(
            default_style=default_style,
            supported_styles=inputs,
            execution_style=execution_style,
            supported_execution_styles=outputs,
            preserve_parameter_format=preserve,
            allow_mixed_parameter_styles=mixed,
            type_coercion_map=dict(coercions),
            json_serializer=encode_json,
            json_deserializer=decode_json,
            declared_json_coercer=declared_json_coercer,
        ),
    )


def native_statement_config(
    dialect: str,
    parameter_style: ParameterStyle | None,
    *,
    default_style: ParameterStyle = ParameterStyle.QMARK,
    supported_styles: Collection[ParameterStyle] | None = None,
    supported_execution_styles: Collection[ParameterStyle] | None = None,
    preserve_parameter_format: bool = True,
    allow_mixed_parameter_styles: bool = False,
    type_coercion_map: Mapping[type[Any], Callable[[Any], Any]] | None = None,
    enable_caching: bool | None = None,
    declared_json_coercer: Callable[[Any, str], Any] | None = None,
    **overrides: Any,
) -> StatementConfig:
    """Build an isolated configuration for a native adapter's bind syntax."""
    caching = bool(get_cache_config().compiled_cache_enabled if enable_caching is None else enable_caching)
    if supported_styles is None:
        if parameter_style is None:
            supported_styles = tuple(ParameterStyle)
        elif parameter_style == ParameterStyle.NAMED_COLON:
            supported_styles = (ParameterStyle.QMARK, ParameterStyle.NAMED_COLON)
        else:
            supported_styles = (default_style, parameter_style)
    if supported_execution_styles is None:
        supported_execution_styles = tuple(ParameterStyle) if parameter_style is None else (parameter_style,)

    coercions = tuple(type_coercion_map.items()) if type_coercion_map else ()
    if not overrides and _can_cache_key(coercions) and _can_cache_key(declared_json_coercer):
        template_fn: Callable[..., _StatementTemplate] = _native_template
        return template_fn(
            dialect,
            parameter_style,
            default_style,
            frozenset(supported_styles),
            frozenset(supported_execution_styles),
            preserve_parameter_format,
            allow_mixed_parameter_styles,
            coercions,
            caching,
            declared_json_coercer,
        ).build()
    if "parameter_config" not in overrides:
        overrides["parameter_config"] = _build_parameter_style_config(
            default_style=default_style,
            supported_styles=supported_styles,
            execution_style=parameter_style,
            supported_execution_styles=supported_execution_styles,
            preserve_parameter_format=preserve_parameter_format,
            allow_mixed_parameter_styles=allow_mixed_parameter_styles,
            type_coercion_map=type_coercion_map,
            json_serializer=overrides.pop("json_serializer", encode_json),
            json_deserializer=overrides.pop("json_deserializer", decode_json),
            declared_json_coercer=declared_json_coercer,
        )
    return StatementConfig(dialect=dialect, enable_caching=caching, **overrides)
