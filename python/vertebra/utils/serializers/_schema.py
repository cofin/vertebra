"""Msgspec base structs and struct field dumping helpers for serializers."""

import enum
import os
import threading
import uuid as _uuid_mod
from collections.abc import Callable, Iterable
from decimal import Decimal
from typing import Any, ClassVar, Final, Literal, cast

import msgspec
import msgspec.inspect

from vertebra import typing as vertebra_typing
from vertebra.typing import (
    PYDANTIC_INSTALLED,
    UUID_UTILS_INSTALLED,
    BaseStruct,
    CamelizedBaseStruct,
    FrozenBaseStruct,
    FrozenCamelizedStruct,
)
from vertebra.utils.module_loader import import_optional_attr
from vertebra.utils.serializers._numpy import numpy_array_enc_hook
from vertebra.utils.type_guards import (
    dataclass_to_dict,
    is_attrs_instance,
    is_dataclass_instance,
)

__all__ = (
    "BaseStruct",
    "CamelizedBaseStruct",
    "DecimalFormat",
    "EncoderOrder",
    "FrozenBaseStruct",
    "FrozenCamelizedStruct",
    "JsonUuidFormat",
    "MsgPackUuidFormat",
    "get_thread_json_encoder",
    "get_thread_msgpack_encoder",
    "is_uuid_instance",
    "normalize_fallback_value",
    "resolve_uuid_utils_type",
    "schema",
    "schema_components",
)

type DecimalFormat = Literal["string", "number"] | Callable[[Decimal], Any]
type JsonUuidFormat = Literal["canonical", "hex"]
type MsgPackUuidFormat = Literal["canonical", "hex", "bytes"]
type EncoderOrder = Literal["deterministic", "sorted"] | None

_MAX_THREAD_ENCODERS: Final[int] = 64
_UNLOADED_UUID_TYPE: Final[object] = object()
_UUID_CACHE_LOCK: Final[threading.Lock] = threading.Lock()


class _ThreadEncoderPool(threading.local):
    """Per-thread cache of configured msgspec JSON and MsgPack encoders."""

    default_json_encoder: msgspec.json.Encoder | None
    default_msgpack_encoder: msgspec.msgpack.Encoder | None
    json_encoders: dict[tuple[Any, Any, str, EncoderOrder], msgspec.json.Encoder]
    msgpack_encoders: dict[tuple[Any, Any, str], msgspec.msgpack.Encoder]

    def __init__(self) -> None:
        self.default_json_encoder = None
        self.default_msgpack_encoder = None
        self.json_encoders = {}
        self.msgpack_encoders = {}


THREAD_ENCODER_POOL: Final[_ThreadEncoderPool] = _ThreadEncoderPool()


def get_thread_json_encoder(
    *,
    enc_hook: Callable[[Any], Any] | None = None,
    decimal_format: DecimalFormat = "string",
    uuid_format: JsonUuidFormat = "canonical",
    order: EncoderOrder = None,
) -> msgspec.json.Encoder:
    """Return a thread-local msgspec JSON encoder for the requested configuration."""
    pool = THREAD_ENCODER_POOL.json_encoders
    key: tuple[Any, Any, str, EncoderOrder] = (enc_hook, decimal_format, uuid_format, order)
    try:
        encoder = pool.get(key)
    except TypeError:
        return msgspec.json.Encoder(
            enc_hook=enc_hook,
            decimal_format=decimal_format,
            uuid_format=uuid_format,
            order=order,
        )
    if encoder is not None:
        return encoder
    encoder = msgspec.json.Encoder(
        enc_hook=enc_hook,
        decimal_format=decimal_format,
        uuid_format=uuid_format,
        order=order,
    )
    if len(pool) >= _MAX_THREAD_ENCODERS:
        del pool[next(iter(pool))]
    pool[key] = encoder
    return encoder


def get_thread_msgpack_encoder(
    *,
    enc_hook: Callable[[Any], Any] | None = None,
    decimal_format: DecimalFormat = "string",
    uuid_format: MsgPackUuidFormat = "canonical",
) -> msgspec.msgpack.Encoder:
    """Return a thread-local msgspec MsgPack encoder for the requested configuration."""
    pool = THREAD_ENCODER_POOL.msgpack_encoders
    key: tuple[Any, Any, str] = (enc_hook, decimal_format, uuid_format)
    try:
        encoder = pool.get(key)
    except TypeError:
        return msgspec.msgpack.Encoder(
            enc_hook=enc_hook,
            decimal_format=decimal_format,
            uuid_format=uuid_format,
        )
    if encoder is not None:
        return encoder
    encoder = msgspec.msgpack.Encoder(
        enc_hook=enc_hook,
        decimal_format=decimal_format,
        uuid_format=uuid_format,
    )
    if len(pool) >= _MAX_THREAD_ENCODERS:
        del pool[next(iter(pool))]
    pool[key] = encoder
    return encoder


def resolve_uuid_utils_type() -> type[Any] | None:
    """Lazy-resolve and cache the uuid-utils UUID type when installed."""
    cached = _UUIDTypeCache.uuid_utils_type
    if cached is not _UNLOADED_UUID_TYPE:
        return cast("type[Any] | None", cached)
    with _UUID_CACHE_LOCK:
        cached = _UUIDTypeCache.uuid_utils_type
        if cached is not _UNLOADED_UUID_TYPE:
            return cast("type[Any] | None", cached)
        if not UUID_UTILS_INSTALLED:
            _UUIDTypeCache.uuid_utils_type = None
            return None
        resolved = cast("type[Any] | None", import_optional_attr("uuid_utils", "UUID"))
        _UUIDTypeCache.uuid_utils_type = resolved
        return resolved


def is_uuid_instance(value: Any) -> bool:
    """Return True when value is an instance of stdlib UUID or uuid_utils.UUID."""
    if isinstance(value, _uuid_mod.UUID):
        return True
    uuid_type = resolve_uuid_utils_type()
    return uuid_type is not None and isinstance(value, uuid_type)


def normalize_fallback_value(value: Any, *, format_name: str) -> Any:
    """Convert shared non-native values into serializer-compatible objects."""
    if isinstance(value, enum.Enum):
        return value.value
    if isinstance(value, (str, os.PathLike, Decimal)) or is_uuid_instance(value):
        return str(value)
    pydantic_ser = getattr(type(value), "__pydantic_serializer__", None)
    if pydantic_ser is not None:
        return pydantic_ser.to_python(value, mode="json")
    if is_dataclass_instance(value):
        return dataclass_to_dict(value)
    if is_attrs_instance(value):
        return vertebra_typing.attrs_asdict(value, recurse=True)
    if msgspec.inspect.is_struct(value):
        return _dump_msgspec_fields(value)
    if PYDANTIC_INSTALLED and isinstance(value, vertebra_typing.BaseModel):
        return value.model_dump(mode="json")
    numpy_value = numpy_array_enc_hook(value)
    if numpy_value is not value:
        return numpy_value

    msg = f"unsupported {format_name} value: {type(value).__name__}"
    raise TypeError(msg)


def schema(
    type: Any,
    *,
    schema_hook: Callable[[type], dict[str, Any]] | None = None,
    ref_template: str = "#/$defs/{name}",
) -> dict[str, Any]:
    """Generate a normalized JSON Schema dictionary for a single type."""
    return dict(
        msgspec.json.schema(
            type,
            schema_hook=schema_hook,
            ref_template=ref_template,
        )
    )


def schema_components(
    types: Iterable[Any],
    *,
    schema_hook: Callable[[type], dict[str, Any]] | None = None,
    ref_template: str = "#/$defs/{name}",
) -> tuple[tuple[dict[str, Any], ...], dict[str, Any]]:
    """Extract normalized JSON Schema components and component definitions for types."""
    type_tuple = tuple(types)
    if not type_tuple:
        return (), {}
    schemas, defs = msgspec.json.schema_components(
        type_tuple,
        schema_hook=schema_hook,
        ref_template=ref_template,
    )
    normalized_schemas = tuple(dict(schema) for schema in schemas)
    normalized_defs = {str(name): dict(component) for name, component in defs.items()}
    return normalized_schemas, normalized_defs


class _UUIDTypeCache:
    """Module-scoped cache for the optional uuid_utils.UUID class."""

    uuid_utils_type: ClassVar[type[Any] | object | None] = _UNLOADED_UUID_TYPE


def _dump_msgspec_fields(value: Any) -> dict[str, Any]:
    """Dump fields of a msgspec Struct into a dictionary."""
    return {field_name: value.__getattribute__(field_name) for field_name in value.__struct_fields__}
