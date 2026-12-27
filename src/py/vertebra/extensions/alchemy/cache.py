"""Advanced Alchemy cache regions over ``vertebra.cache``, serializers, and config wiring."""

import datetime as dt
import decimal
import enum
import os
import pathlib
import threading
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from types import GenericAlias
from typing import TYPE_CHECKING, Any, Final, Literal, Self, cast, overload

import msgspec

from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import import_module
from vertebra.utils.schema import can_vectorcall_hydrate_schema
from vertebra.utils.serializers import (
    TypeCodecRegistry,
    decode_json,
    decode_msgpack,
    encode_json_bytes,
    encode_msgpack_bytes,
    get_pydantic_type_adapter,
    normalize_fallback_value,
)
from vertebra.utils.type_guards import is_dataclass, is_pydantic_model

try:
    from advanced_alchemy.cache import NO_VALUE, CacheConfig, CacheManager, setup_cache_listeners
    from advanced_alchemy.filters import LimitOffsetFilter
    from advanced_alchemy.service import CursorPagination, OffsetPagination, ResultConverter, find_filter
    from sqlalchemy import inspect as sa_inspect
    from sqlalchemy.engine import Row
except ImportError as exc:
    raise MissingDependencyError(
        "advanced-alchemy",
        install_package="advanced-alchemy",
    ) from exc

if TYPE_CHECKING:
    from advanced_alchemy.base import ModelProtocol
    from advanced_alchemy.filters import StatementFilter
    from advanced_alchemy.repository.typing import ModelOrRowMappingT
    from advanced_alchemy.utils.serialization import ModelDTOT
    from sqlalchemy import ColumnElement, RowMapping

__all__ = (
    "NO_VALUE",
    "AsyncCacheRegion",
    "CacheConfig",
    "CacheManager",
    "SchemaServiceMixin",
    "SyncCacheRegion",
    "create_cache_config",
    "msgspec_model_deserializer",
    "msgspec_model_serializer",
    "setup_cache_listeners",
)


class _BaseCacheRegion[StoreT]:
    """Shared expiration state and configuration for sync and async cache regions."""

    __slots__ = ("_expiration_time", "_store")

    _expiration_time: int
    _store: StoreT

    def __init__(self, store: StoreT, *, expiration_time: int = 3600) -> None:
        """Initialize a cache region backed by ``store``."""
        self._store = store
        self._expiration_time = expiration_time

    def configure(
        self,
        backend: str = "",
        expiration_time: int | None = None,
        arguments: Mapping[str, object] | None = None,
        **kwargs: object,
    ) -> Self:
        """Update region expiration configuration and return ``self``."""
        _ = (backend, arguments, kwargs)
        if expiration_time is not None:
            self._expiration_time = expiration_time
        return self

    def _ttl(self, expiration_time: int | None = None) -> float | None:
        """Resolve effective store TTL seconds for ``expiration_time`` or the region default."""
        return _normalize_ttl(self._expiration_time if expiration_time is None else expiration_time)


class SyncCacheRegion(_BaseCacheRegion[SyncCacheStore]):
    """Synchronous cache region implementing Advanced Alchemy's ``SyncCacheRegionProtocol``."""

    __slots__ = ()

    def get(self, key: str, expiration_time: int | None = None) -> object:
        """Fetch and decode ``key``, returning upstream ``NO_VALUE`` on miss."""
        _ = expiration_time
        raw = self._store.get(key)
        return NO_VALUE if raw is None else decode_msgpack(raw)

    def get_or_create[T](
        self,
        key: str,
        creator: Callable[[], T],
        expiration_time: int | None = None,
    ) -> T:
        """Return the cached value for ``key`` or invoke ``creator`` and store its result."""
        raw = self._store.get(key)
        if raw is not None:
            return cast("T", decode_msgpack(raw))
        value = creator()
        self._store.set(key, encode_msgpack_bytes(value), ttl=self._ttl(expiration_time))
        return value

    def set(self, key: str, value: object) -> None:
        """Encode and store ``value`` under ``key`` using the region default TTL."""
        self._store.set(key, encode_msgpack_bytes(value), ttl=self._ttl())

    def delete(self, key: str) -> None:
        """Remove ``key`` from the underlying store."""
        self._store.delete(key)

    def invalidate(self) -> None:
        """Clear every key under the store namespace."""
        self._store.clear()


class AsyncCacheRegion(_BaseCacheRegion[AsyncCacheStore]):
    """Asynchronous cache region implementing Advanced Alchemy's ``AsyncCacheRegionProtocol``."""

    __slots__ = ()

    async def get(self, key: str, expiration_time: int | None = None) -> object:
        """Asynchronously fetch and decode ``key``, returning upstream ``NO_VALUE`` on miss."""
        _ = expiration_time
        raw = await self._store.get(key)
        return NO_VALUE if raw is None else decode_msgpack(raw)

    async def get_or_create[T](
        self,
        key: str,
        creator: Callable[[], Awaitable[T]],
        expiration_time: int | None = None,
    ) -> T:
        """Asynchronously return the cached value for ``key`` or await ``creator`` and store it."""
        raw = await self._store.get(key)
        if raw is not None:
            return cast("T", decode_msgpack(raw))
        value = await creator()
        await self._store.set(key, encode_msgpack_bytes(value), ttl=self._ttl(expiration_time))
        return value

    async def set(self, key: str, value: object) -> None:
        """Asynchronously encode and store ``value`` under ``key`` using the region default TTL."""
        await self._store.set(key, encode_msgpack_bytes(value), ttl=self._ttl())

    async def delete(self, key: str) -> None:
        """Asynchronously remove ``key`` from the underlying store."""
        await self._store.delete(key)

    async def invalidate(self) -> None:
        """Asynchronously clear every key under the store namespace."""
        await self._store.clear()


def msgspec_model_serializer(
    value: object,
    *,
    format: Literal["msgpack", "json"] = "msgpack",
) -> bytes:
    """Serialize a SQLAlchemy model or schema value to MessagePack or JSON bytes via msgspec."""
    model_meta = _mapped_model_columns(value.__class__)
    encode_value = _encode_column_value if format == "json" else _encode_msgpack_column_value

    if model_meta is not None:
        model_name, table_name, column_keys = model_meta
        state = getattr(value, "_sa_instance_state", None)
        unloaded = state.unloaded if state is not None else ()
        inst_dict = state.dict if state is not None else None
        data: dict[str, object] = {
            _MODEL_KEY: model_name,
            _TABLE_KEY: table_name,
        }
        for key in column_keys:
            if key in unloaded:
                continue
            raw_val = inst_dict[key] if inst_dict is not None and key in inst_dict else getattr(value, key)
            data[key] = encode_value(raw_val)
        payload: object = data
    else:
        payload = encode_value(value)

    if format == "json":
        return encode_json_bytes(payload)
    return encode_msgpack_bytes(payload, enc_hook=_msgpack_enc_hook)


def msgspec_model_deserializer[T](
    data: bytes,
    schema_type: type[T] | None = None,
    *,
    format: Literal["msgpack", "json"] = "msgpack",
) -> T | object:
    """Deserialize MessagePack or JSON bytes into a detached SQLAlchemy model, schema, or raw value."""
    is_json = format == "json"
    raw_obj: object = decode_json(data) if is_json else decode_msgpack(data, ext_hook=_decode_msgpack_ext)
    if is_json:
        raw_obj = _decode_column_value(raw_obj)

    if schema_type is None:
        if isinstance(raw_obj, dict):
            parsed = _ensure_str_keys(cast("dict[object, object]", raw_obj), known_str=is_json)
            parsed.pop(_MODEL_KEY, None)
            parsed.pop(_TABLE_KEY, None)
            return parsed
        return raw_obj

    if not isinstance(raw_obj, dict):
        return msgspec.convert(raw_obj, type=schema_type)

    parsed = _ensure_str_keys(cast("dict[object, object]", raw_obj), known_str=is_json)
    serialized_model = parsed.pop(_MODEL_KEY, None)
    parsed.pop(_TABLE_KEY, None)

    if _mapped_model_columns(schema_type) is not None:
        if serialized_model and serialized_model != schema_type.__name__:
            msg = f"Cannot deserialize {serialized_model} data as {schema_type.__name__}"
            raise ValueError(msg)
        return schema_type(**parsed)

    if can_vectorcall_hydrate_schema(schema_type):
        plan = TypeCodecRegistry.compile(schema_type)
        if plan.kind in ("msgspec", "dataclass", "attrs"):
            return cast("T", plan.hydrate_one(parsed))
    return msgspec.convert(parsed, type=schema_type)


class SchemaServiceMixin:
    """Mixin for Advanced Alchemy repository services accelerating ``to_schema`` via C-API vectorcall."""

    __slots__ = ()

    @overload
    def to_schema(
        self,
        data: "ModelOrRowMappingT",
        *,
        schema_type: None = None,
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "ModelOrRowMappingT": ...

    @overload
    def to_schema(
        self,
        data: "ModelProtocol | RowMapping | Row[*tuple[Any, ...]] | Mapping[str, object]",
        *,
        schema_type: "type[ModelDTOT]",
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "ModelDTOT": ...

    @overload
    def to_schema(
        self,
        data: "ModelOrRowMappingT",
        total: int | None = None,
        *,
        schema_type: None = None,
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "ModelOrRowMappingT": ...

    @overload
    def to_schema(
        self,
        data: "ModelProtocol | RowMapping | Row[*tuple[Any, ...]] | Mapping[str, object]",
        total: int | None = None,
        *,
        schema_type: "type[ModelDTOT]",
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "ModelDTOT": ...

    @overload
    def to_schema(
        self,
        data: "ModelOrRowMappingT",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: None = None,
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "ModelOrRowMappingT": ...

    @overload
    def to_schema(
        self,
        data: "ModelProtocol | RowMapping | Row[*tuple[Any, ...]] | Mapping[str, object]",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: "type[ModelDTOT]",
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "ModelDTOT": ...

    @overload
    def to_schema(
        self,
        data: "Sequence[Row[*tuple[Any, ...]]]",
        total: int,
        *,
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "OffsetPagination[Row[*tuple[Any, ...]]]": ...

    @overload
    def to_schema(
        self,
        data: "Sequence[ModelOrRowMappingT]",
        *,
        schema_type: None = None,
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "OffsetPagination[ModelOrRowMappingT]": ...

    @overload
    def to_schema(
        self,
        data: "Sequence[ModelProtocol] | Sequence[RowMapping] | Sequence[Row[*tuple[Any, ...]]] | Sequence[Mapping[str, object]]",
        *,
        schema_type: "type[ModelDTOT]",
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "OffsetPagination[ModelDTOT]": ...

    @overload
    def to_schema(
        self,
        data: "Sequence[ModelOrRowMappingT]",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: None = None,
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "OffsetPagination[ModelOrRowMappingT]": ...

    @overload
    def to_schema(
        self,
        data: "Sequence[ModelProtocol] | Sequence[RowMapping] | Sequence[Row[*tuple[Any, ...]]] | Sequence[Mapping[str, object]]",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: "type[ModelDTOT]",
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "OffsetPagination[ModelDTOT]": ...

    @overload
    def to_schema(
        self,
        data: "Sequence[ModelOrRowMappingT]",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: None = None,
        pagination_type: Literal["cursor"],
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "CursorPagination[ModelOrRowMappingT]": ...

    @overload
    def to_schema(
        self,
        data: "Sequence[ModelProtocol] | Sequence[RowMapping] | Sequence[Row[*tuple[Any, ...]]] | Sequence[Mapping[str, object]]",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: "type[ModelDTOT]",
        pagination_type: Literal["cursor"],
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "CursorPagination[ModelDTOT]": ...

    @overload
    def to_schema(
        self,
        data: "Sequence[ModelOrRowMappingT]",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: None = None,
        pagination_type: Literal["limit_offset"],
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "OffsetPagination[ModelOrRowMappingT]": ...

    @overload
    def to_schema(
        self,
        data: "Sequence[ModelProtocol] | Sequence[RowMapping] | Sequence[Row[*tuple[Any, ...]]] | Sequence[Mapping[str, object]]",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: "type[ModelDTOT]",
        pagination_type: Literal["limit_offset"],
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "OffsetPagination[ModelDTOT]": ...

    @overload
    def to_schema(
        self,
        data: CursorPagination[Any],
        *,
        schema_type: "type[ModelDTOT]",
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "CursorPagination[ModelDTOT]": ...

    @overload
    def to_schema(
        self,
        data: "Sequence[ModelProtocol | RowMapping | Row[*tuple[Any, ...]] | Mapping[str, object] | None]",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: Any,
        pagination_type: Literal["cursor"],
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "CursorPagination[Any]": ...

    @overload
    def to_schema(
        self,
        data: "Sequence[ModelProtocol | RowMapping | Row[*tuple[Any, ...]] | Mapping[str, object] | None]",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: Any,
        pagination_type: Literal["limit_offset"] | None = None,
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "OffsetPagination[Any]": ...

    @overload
    def to_schema(
        self,
        data: "ModelProtocol | RowMapping | Row[*tuple[Any, ...]] | Mapping[str, object] | None",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: Any,
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> Any: ...

    def to_schema(
        self,
        data: "ModelOrRowMappingT | Sequence[ModelOrRowMappingT] | Sequence[ModelProtocol | RowMapping | Row[*tuple[Any, ...]] | Mapping[str, object] | None] | ModelProtocol | RowMapping | Row[*tuple[Any, ...]] | Mapping[str, object] | CursorPagination[Any] | None",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: Any = None,
        pagination_type: Literal["limit_offset", "cursor"] | None = None,
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> Any:
        """Convert ORM model instance(s) into ``schema_type``, ``OffsetPagination``, or ``CursorPagination``."""
        _ = format
        if isinstance(data, CursorPagination):
            return _project_cursor_page(self, data, schema_type)

        cursor_page = ResultConverter._to_cursor_page(
            cast("ResultConverter", self),
            data,
            filters if filters is not None else (),
            None,
            pagination_type,
        )
        if cursor_page is not None:
            return _project_cursor_page(self, cursor_page, schema_type)

        if schema_type is None:
            if _is_batch_sequence(data):
                return cast(
                    "OffsetPagination[ModelOrRowMappingT]",
                    _build_pagination(list(cast("Sequence[Any]", data)), filters, total),
                )
            return cast("ModelOrRowMappingT", data)

        if isinstance(schema_type, type):
            if _is_batch_sequence(data):
                seq_data = cast("Sequence[Any]", data)
                items = seq_data if type(seq_data) is list else list(seq_data)
                if not any(item is None for item in items):
                    projected_seq: list[Any] | None = _project_sequence(items, schema_type)
                    if projected_seq is not None:
                        return _build_pagination(projected_seq, filters, total)
            elif data is not None and _is_pydantic_base_model(schema_type):
                validator = cast("Any", schema_type).__pydantic_validator__
                return validator.validate_python(data, from_attributes=True)
            elif data is not None and can_vectorcall_hydrate_schema(schema_type):
                plan = TypeCodecRegistry.compile(schema_type)
                if plan.kind in ("msgspec", "dataclass", "attrs"):
                    if isinstance(data, (Row, Mapping)):
                        return plan.hydrate_one(data)
                    if hasattr(data, "__dict__"):
                        return plan.orm_to_struct(data)

        converter_fn: Any = ResultConverter.to_schema
        return converter_fn(
            self,
            data,
            total=total,
            filters=filters,
            schema_type=schema_type,
            pagination_type=pagination_type,
        )


def create_cache_config(
    url: str = "memory://",
    *,
    l1_url: str | None = None,
    expiration_time: int = 3600,
    key_prefix: str = "vtb:aa:",
    capacity: int = 2048,
) -> CacheConfig:
    """Create an Advanced Alchemy ``CacheConfig`` backed by ``SyncCacheStore`` and ``SyncCacheRegion``."""
    store = SyncCacheStore(
        url,
        l1_url=l1_url,
        capacity=capacity,
        default_ttl=_normalize_ttl(expiration_time),
        key_prefix=key_prefix,
    )
    region = SyncCacheRegion(store, expiration_time=expiration_time)

    def _region_factory(config: CacheConfig) -> SyncCacheRegion:
        return region.configure(
            config.backend,
            expiration_time=config.expiration_time,
            arguments=config.arguments,
        )

    return CacheConfig(
        backend=url,
        expiration_time=expiration_time,
        arguments={
            "url": url,
            "l1_url": l1_url,
            "capacity": capacity,
            "key_prefix": key_prefix,
        },
        key_prefix=key_prefix,
        enabled=True,
        serializer=msgspec_model_serializer,
        deserializer=msgspec_model_deserializer,
        region_factory=_region_factory,
    )


_MODEL_KEY = "__aa_model__"
_TABLE_KEY = "__aa_table__"
_PRIMITIVE_TYPES: Final[frozenset[type[Any]]] = frozenset((str, int, float, bool, bytes, type(None)))
_EXT_UUID: Final[int] = 1
_EXT_DATETIME: Final[int] = 2
_EXT_DATE: Final[int] = 3
_EXT_TIME: Final[int] = 4
_EXT_DECIMAL: Final[int] = 5
_EXT_SET: Final[int] = 6
_EXT_FROZENSET: Final[int] = 7
_EXT_PATH: Final[int] = 8
_EXT_ENUM: Final[int] = 9
_EXT_TIMEDELTA: Final[int] = 10
_MODEL_COLUMNS_CACHE_MAX_SIZE: Final[int] = 1024
_MODEL_COLUMNS_CACHE_LOCK: Final[threading.Lock] = threading.Lock()
_MODEL_COLUMNS_CACHE: dict[type[Any], tuple[str, str, tuple[str, ...]]] = {}


def _ensure_str_keys(raw_mapping: dict[object, object], *, known_str: bool) -> dict[str, object]:
    """Return ``raw_mapping`` without copying when keys are already ``str``."""
    if known_str or all(type(k) is str for k in raw_mapping):
        return cast("dict[str, object]", raw_mapping)
    return {str(k): v for k, v in raw_mapping.items()}


def _mapped_model_columns(model_cls: type[Any]) -> tuple[str, str, tuple[str, ...]] | None:
    """Return cached ``(model_name, table_name, column_keys)`` for a SQLAlchemy mapped class, or ``None``."""
    global _MODEL_COLUMNS_CACHE
    cached = _MODEL_COLUMNS_CACHE.get(model_cls)
    if cached is not None:
        return cached
    if not hasattr(model_cls, "__mapper__"):
        return None
    mapper = sa_inspect(model_cls, raiseerr=False)
    if mapper is None:
        return None
    column_keys = tuple(
        attr.key
        for attr in mapper.column_attrs
        if not any(getattr(col, "_insert_sentinel", False) for col in attr.columns)
    )
    meta = (
        model_cls.__name__,
        str(getattr(model_cls, "__tablename__", model_cls.__name__)),
        column_keys,
    )
    with _MODEL_COLUMNS_CACHE_LOCK:
        existing = _MODEL_COLUMNS_CACHE.get(model_cls)
        if existing is not None:
            return existing
        updated = dict(_MODEL_COLUMNS_CACHE)
        if len(updated) >= _MODEL_COLUMNS_CACHE_MAX_SIZE:
            del updated[next(iter(updated))]
        updated[model_cls] = meta
        _MODEL_COLUMNS_CACHE = updated
    return meta


def _normalize_ttl(expiration_time: int | None) -> float | None:
    """Normalize upstream cache region expiration seconds into store TTL seconds."""
    if expiration_time is None or expiration_time <= 0:
        return None
    return float(expiration_time)


def _resolve_enum_type(target_path: str) -> type[enum.Enum]:
    """Import and validate an ``enum.Enum`` subclass from a ``module:qualname`` reference."""
    module_name, separator, qualname = target_path.partition(":")
    parts = qualname.split(".")
    if not separator or not module_name or not qualname or "<locals>" in qualname or any(not part for part in parts):
        msg = f"Invalid Enum type reference: {target_path!r}"
        raise ValueError(msg)
    try:
        target: object = import_module(module_name)
        for part in parts:
            target = getattr(target, part)
    except (ImportError, AttributeError) as exc:
        msg = f"Cannot resolve Enum type {target_path!r}"
        raise ValueError(msg) from exc
    if not (isinstance(target, type) and issubclass(target, enum.Enum)):
        msg = f"Resolved target {target_path!r} is not an Enum subclass"
        raise ValueError(msg)
    return target


def _decode_timedelta_parts(raw: object, label: str) -> dt.timedelta:
    """Validate and construct a ``timedelta`` from a 3-integer sequence payload."""
    if (
        not isinstance(raw, list)
        or len(raw) != 3
        or not all(isinstance(part, int) and not isinstance(part, bool) for part in raw)
    ):
        msg = f"Invalid {label} payload: {raw!r}"
        raise ValueError(msg)
    return dt.timedelta(days=raw[0], seconds=raw[1], microseconds=raw[2])


def _decode_enum_parts(raw: object, label: str, *, decode_val: Callable[[object], object] | None = None) -> enum.Enum:
    """Validate and construct an ``Enum`` member from a ``[path, value]`` sequence payload."""
    if not isinstance(raw, list) or len(raw) != 2 or not isinstance(raw[0], str):
        msg = f"Invalid {label} payload: {raw!r}"
        raise ValueError(msg)
    enum_cls = _resolve_enum_type(raw[0])
    return enum_cls(decode_val(raw[1]) if decode_val is not None else raw[1])


def _msgpack_enc_hook(value: object) -> object:
    """Delegate unsupported MessagePack values to column Ext encoding or standard fallback."""
    encoded = _encode_msgpack_column_value(value)
    if encoded is not value:
        return encoded
    return normalize_fallback_value(value, format_name="MessagePack")


def _encode_msgpack_column_value(value: object) -> object:
    """Convert non-primitive column values into compact MessagePack ``Ext`` payloads."""
    if type(value) in _PRIMITIVE_TYPES:
        return value
    if isinstance(value, uuid.UUID):
        return msgspec.msgpack.Ext(_EXT_UUID, value.bytes)
    if isinstance(value, dt.datetime):
        return msgspec.msgpack.Ext(_EXT_DATETIME, value.isoformat().encode("ascii"))
    if isinstance(value, dt.date):
        return msgspec.msgpack.Ext(_EXT_DATE, value.isoformat().encode("ascii"))
    if isinstance(value, dt.time):
        return msgspec.msgpack.Ext(_EXT_TIME, value.isoformat().encode("ascii"))
    if isinstance(value, dt.timedelta):
        return msgspec.msgpack.Ext(
            _EXT_TIMEDELTA,
            msgspec.msgpack.encode((value.days, value.seconds, value.microseconds)),
        )
    if isinstance(value, decimal.Decimal):
        return msgspec.msgpack.Ext(_EXT_DECIMAL, str(value).encode("ascii"))
    if isinstance(value, pathlib.PurePath):
        return msgspec.msgpack.Ext(_EXT_PATH, os.fspath(value).encode("utf-8"))
    if isinstance(value, enum.Enum):
        cls = type(value)
        payload = (f"{cls.__module__}:{cls.__qualname__}", _encode_msgpack_column_value(value.value))
        return msgspec.msgpack.Ext(_EXT_ENUM, msgspec.msgpack.encode(payload, enc_hook=_msgpack_enc_hook))
    if isinstance(value, (set, frozenset)):
        ext_code = _EXT_SET if isinstance(value, set) else _EXT_FROZENSET
        items = [_encode_msgpack_column_value(item) for item in value]
        return msgspec.msgpack.Ext(ext_code, msgspec.msgpack.encode(items, enc_hook=_msgpack_enc_hook))
    if isinstance(value, list):
        return [_encode_msgpack_column_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_encode_msgpack_column_value(item) for item in value)
    if isinstance(value, dict):
        return {k: _encode_msgpack_column_value(v) for k, v in value.items()}
    return value


_MSGPACK_SCALAR_DECODERS: Final[dict[int, Callable[[bytes], object]]] = {
    _EXT_UUID: lambda b: uuid.UUID(bytes=b),
    _EXT_DATETIME: lambda b: dt.datetime.fromisoformat(b.decode("ascii")),
    _EXT_DATE: lambda b: dt.date.fromisoformat(b.decode("ascii")),
    _EXT_TIME: lambda b: dt.time.fromisoformat(b.decode("ascii")),
    _EXT_DECIMAL: lambda b: decimal.Decimal(b.decode("ascii")),
    _EXT_PATH: lambda b: pathlib.Path(b.decode("utf-8")),
}

_JSON_SCALAR_DECODERS: Final[dict[str, Callable[[object], object]]] = {
    "__vtb_uuid__": lambda v: uuid.UUID(str(v)),
    "__vtb_dt__": lambda v: dt.datetime.fromisoformat(str(v)),
    "__vtb_date__": lambda v: dt.date.fromisoformat(str(v)),
    "__vtb_time__": lambda v: dt.time.fromisoformat(str(v)),
    "__vtb_dec__": lambda v: decimal.Decimal(str(v)),
    "__vtb_path__": lambda v: pathlib.Path(str(v)),
}


def _decode_msgpack_ext(code: int, data: memoryview) -> object:
    """Restore compact MessagePack ``Ext`` payloads back to Python domain types."""
    if (scalar_decoder := _MSGPACK_SCALAR_DECODERS.get(code)) is not None:
        return scalar_decoder(bytes(data))
    if code == _EXT_TIMEDELTA:
        return _decode_timedelta_parts(decode_msgpack(data), "MessagePack timedelta")
    if code in (_EXT_SET, _EXT_FROZENSET):
        decoded_items = decode_msgpack(data, ext_hook=_decode_msgpack_ext)
        if not isinstance(decoded_items, list):
            kind = "set" if code == _EXT_SET else "frozenset"
            msg = f"Invalid MessagePack {kind} payload: {decoded_items!r}"
            raise ValueError(msg)
        return set(decoded_items) if code == _EXT_SET else frozenset(decoded_items)
    if code == _EXT_ENUM:
        return _decode_enum_parts(decode_msgpack(data, ext_hook=_decode_msgpack_ext), "MessagePack Enum")
    msg = f"Unsupported MessagePack extension code: {code}"
    raise NotImplementedError(msg)


def _encode_column_value(value: object) -> object:
    """Convert non-primitive column values into msgspec-serializable markers."""
    if type(value) in _PRIMITIVE_TYPES:
        return value
    if isinstance(value, uuid.UUID):
        return {"__vtb_uuid__": str(value)}
    if isinstance(value, dt.datetime):
        return {"__vtb_dt__": value.isoformat()}
    if isinstance(value, dt.date):
        return {"__vtb_date__": value.isoformat()}
    if isinstance(value, dt.time):
        return {"__vtb_time__": value.isoformat()}
    if isinstance(value, dt.timedelta):
        return {"__vtb_td__": [value.days, value.seconds, value.microseconds]}
    if isinstance(value, decimal.Decimal):
        return {"__vtb_dec__": str(value)}
    if isinstance(value, pathlib.PurePath):
        return {"__vtb_path__": os.fspath(value)}
    if isinstance(value, enum.Enum):
        cls = type(value)
        return {"__vtb_enum__": [f"{cls.__module__}:{cls.__qualname__}", _encode_column_value(value.value)]}
    if isinstance(value, (set, frozenset)):
        marker = "__vtb_set__" if isinstance(value, set) else "__vtb_frozenset__"
        return {marker: [_encode_column_value(item) for item in value]}
    if isinstance(value, (list, tuple)):
        return [_encode_column_value(item) for item in value]
    if isinstance(value, dict):
        return {k: _encode_column_value(v) for k, v in value.items()}
    return value


def _decode_column_value(value: object) -> object:
    """Restore special column markers back to Python domain types."""
    if isinstance(value, list):
        return [_decode_column_value(item) for item in value]
    if isinstance(value, dict):
        if len(value) == 1:
            ((key, inner),) = cast("dict[str, object]", value).items()
            if (scalar_decoder := _JSON_SCALAR_DECODERS.get(key)) is not None:
                return scalar_decoder(inner)
            if key == "__vtb_td__":
                return _decode_timedelta_parts(inner, "timedelta marker")
            if key == "__vtb_enum__":
                return _decode_enum_parts(inner, "Enum marker", decode_val=_decode_column_value)
            if key in ("__vtb_set__", "__vtb_frozenset__"):
                if not isinstance(inner, list):
                    kind = "set" if key == "__vtb_set__" else "frozenset"
                    msg = f"Invalid {kind} marker payload: {inner!r}"
                    raise ValueError(msg)
                items = (_decode_column_value(item) for item in inner)
                return set(items) if key == "__vtb_set__" else frozenset(items)
        return {k: _decode_column_value(v) for k, v in value.items()}
    return value


def _project_cursor_page(
    converter: object,
    page: CursorPagination[Any],
    schema_type: Any,
) -> CursorPagination[Any]:
    """Project cursor pagination items when ``schema_type`` is provided, otherwise return ``page``."""
    if schema_type is None:
        return page
    return CursorPagination(
        items=_project_sequence_items(converter, list(page.items), schema_type),
        limit=page.limit,
        next_cursor=page.next_cursor,
        previous_cursor=page.previous_cursor,
        has_next=page.has_next,
        has_previous=page.has_previous,
    )


def _build_pagination[T](
    items: list[T],
    filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None",
    total: int | None,
) -> OffsetPagination[T]:
    """Build an ``OffsetPagination`` using ``LimitOffsetFilter`` from ``filters`` and explicit ``total``."""
    limit_offset = find_filter(LimitOffsetFilter, filters=filters or ())
    return OffsetPagination(
        items=items,
        limit=limit_offset.limit if limit_offset is not None else len(items),
        offset=limit_offset.offset if limit_offset is not None else 0,
        total=len(items) if total is None else total,
    )


def _is_batch_sequence(data: object) -> bool:
    """Return True when ``data`` is a batch sequence rather than a string, bytes-like, or SQLAlchemy ``Row``."""
    return isinstance(data, Sequence) and not isinstance(data, (str, bytes, bytearray, Row))


def _is_pydantic_base_model(schema_type: object) -> bool:
    """Return True when ``schema_type`` is a Pydantic ``BaseModel`` subclass rather than a dataclass."""
    return is_pydantic_model(schema_type) and not is_dataclass(schema_type)


def _project_sequence[T](items: list[Any], schema_type: type[T]) -> list[T] | None:
    """Project a sequence of ORM models, rows, or mappings via vectorcall or cached TypeAdapter."""
    if _is_pydantic_base_model(schema_type):
        if not items:
            return []
        adapter = get_pydantic_type_adapter(GenericAlias(list, (schema_type,)))
        return cast("list[T]", adapter.validate_python(items, from_attributes=True))
    if not can_vectorcall_hydrate_schema(schema_type):
        return None
    plan = TypeCodecRegistry.compile(schema_type)
    if plan.kind not in ("msgspec", "dataclass", "attrs"):
        return None
    if not items:
        return []
    first = items[0]
    if isinstance(first, (Row, Mapping)):
        return cast("list[T]", plan.hydrate_rows(items))
    if hasattr(first, "__dict__"):
        return cast("list[T]", plan.orm_to_struct(items))
    return None


def _project_sequence_items[T](
    converter: object,
    items: list[Any],
    schema_type: type[T],
) -> list[T]:
    """Project sequence items via ``_project_sequence``, falling back to ``ResultConverter.to_schema``."""
    projected = _project_sequence(items, schema_type)
    if projected is not None:
        return projected
    converter_fn: Any = ResultConverter.to_schema
    page = converter_fn(converter, items, schema_type=schema_type)
    return list(page.items)
