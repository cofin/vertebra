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


class SyncCacheRegion:
    """Synchronous cache region implementing Advanced Alchemy's ``SyncCacheRegionProtocol``."""

    __slots__ = ("_expiration_time", "_store")

    _expiration_time: int
    _store: SyncCacheStore

    def __init__(self, store: SyncCacheStore, *, expiration_time: int = 3600) -> None:
        """Initialize a synchronous cache region backed by ``store``."""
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

    def get(self, key: str, expiration_time: int | None = None) -> object:
        """Fetch and decode ``key``, returning upstream ``NO_VALUE`` on miss."""
        _ = expiration_time
        raw = self._store.get(key)
        if raw is None:
            return NO_VALUE
        return decode_msgpack(raw)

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
        resolved_expiration = self._expiration_time if expiration_time is None else expiration_time
        self._store.set(key, encode_msgpack_bytes(value), ttl=_normalize_ttl(resolved_expiration))
        return value

    def set(self, key: str, value: object) -> None:
        """Encode and store ``value`` under ``key`` using the region default TTL."""
        self._store.set(key, encode_msgpack_bytes(value), ttl=_normalize_ttl(self._expiration_time))

    def delete(self, key: str) -> None:
        """Remove ``key`` from the underlying store."""
        self._store.delete(key)

    def invalidate(self) -> None:
        """Clear every key under the store namespace."""
        self._store.clear()


class AsyncCacheRegion:
    """Asynchronous cache region implementing Advanced Alchemy's ``AsyncCacheRegionProtocol``."""

    __slots__ = ("_expiration_time", "_store")

    _expiration_time: int
    _store: AsyncCacheStore

    def __init__(self, store: AsyncCacheStore, *, expiration_time: int = 3600) -> None:
        """Initialize an asynchronous cache region backed by ``store``."""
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

    async def get(self, key: str, expiration_time: int | None = None) -> object:
        """Asynchronously fetch and decode ``key``, returning upstream ``NO_VALUE`` on miss."""
        _ = expiration_time
        raw = await self._store.get(key)
        if raw is None:
            return NO_VALUE
        return decode_msgpack(raw)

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
        resolved_expiration = self._expiration_time if expiration_time is None else expiration_time
        await self._store.set(key, encode_msgpack_bytes(value), ttl=_normalize_ttl(resolved_expiration))
        return value

    async def set(self, key: str, value: object) -> None:
        """Asynchronously encode and store ``value`` under ``key`` using the region default TTL."""
        await self._store.set(key, encode_msgpack_bytes(value), ttl=_normalize_ttl(self._expiration_time))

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
            raw_dict = cast("dict[object, object]", raw_obj)
            return {str(k): v for k, v in raw_dict.items() if k not in (_MODEL_KEY, _TABLE_KEY)}
        return raw_obj

    if not isinstance(raw_obj, dict):
        return msgspec.convert(raw_obj, type=schema_type)

    raw_mapping = cast("dict[object, object]", raw_obj)
    parsed: dict[str, object] = {str(k): v for k, v in raw_mapping.items()}
    serialized_model = parsed.pop(_MODEL_KEY, None)
    parsed.pop(_TABLE_KEY, None)

    if sa_inspect(schema_type, raiseerr=False) is not None:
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

    def to_schema(
        self,
        data: "ModelOrRowMappingT | Sequence[ModelOrRowMappingT] | ModelProtocol | Sequence[ModelProtocol] | RowMapping | Sequence[RowMapping] | Row[*tuple[Any, ...]] | Sequence[Row[*tuple[Any, ...]]] | Mapping[str, object] | Sequence[Mapping[str, object]] | CursorPagination[Any]",
        total: int | None = None,
        filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None" = None,
        *,
        schema_type: "type[ModelDTOT] | None" = None,
        pagination_type: Literal["limit_offset", "cursor"] | None = None,
        format: Literal["msgpack", "json"] = "msgpack",
    ) -> "ModelOrRowMappingT | OffsetPagination[ModelOrRowMappingT] | ModelDTOT | OffsetPagination[ModelDTOT] | CursorPagination[ModelOrRowMappingT] | CursorPagination[ModelDTOT] | OffsetPagination[Row[*tuple[Any, ...]]] | Row[*tuple[Any, ...]]":
        """Convert ORM model instance(s) into ``schema_type``, ``OffsetPagination``, or ``CursorPagination``."""
        _ = format
        if isinstance(data, CursorPagination):
            if schema_type is None:
                return cast("CursorPagination[ModelOrRowMappingT]", data)
            projected_cursor_items = _project_sequence_items(self, list(data.items), schema_type)
            return cast(
                "CursorPagination[ModelDTOT]",
                CursorPagination(
                    items=projected_cursor_items,
                    limit=data.limit,
                    next_cursor=data.next_cursor,
                    previous_cursor=data.previous_cursor,
                    has_next=data.has_next,
                    has_previous=data.has_previous,
                ),
            )

        resolved_filters = filters if filters is not None else ()
        cursor_page = ResultConverter._to_cursor_page(
            cast("ResultConverter", self),
            data,
            resolved_filters,
            None,
            pagination_type,
        )
        if cursor_page is not None:
            if schema_type is None:
                return cast("CursorPagination[ModelOrRowMappingT]", cursor_page)
            projected_items = _project_sequence_items(self, list(cursor_page.items), schema_type)
            return cast(
                "CursorPagination[ModelDTOT]",
                CursorPagination(
                    items=projected_items,
                    limit=cursor_page.limit,
                    next_cursor=cursor_page.next_cursor,
                    previous_cursor=cursor_page.previous_cursor,
                    has_next=cursor_page.has_next,
                    has_previous=cursor_page.has_previous,
                ),
            )
        if schema_type is None:
            if _is_batch_sequence(data):
                return cast(
                    "OffsetPagination[ModelOrRowMappingT]",
                    _build_pagination(list(cast("Sequence[Any]", data)), filters, total),
                )
            return cast("ModelOrRowMappingT", data)

        if _is_batch_sequence(data):
            seq_data = cast("Sequence[Any]", data)
            items = seq_data if type(seq_data) is list else list(seq_data)
            projected_seq = _project_sequence(items, schema_type)
            if projected_seq is not None:
                return cast("OffsetPagination[ModelDTOT]", _build_pagination(projected_seq, filters, total))
        elif _is_pydantic_base_model(schema_type):
            validator = cast("Any", schema_type).__pydantic_validator__
            return cast("ModelDTOT", validator.validate_python(data, from_attributes=True))
        elif can_vectorcall_hydrate_schema(schema_type):
            plan = TypeCodecRegistry.compile(schema_type)
            if plan.kind in ("msgspec", "dataclass", "attrs"):
                if isinstance(data, (Row, Mapping)):
                    return cast("ModelDTOT", plan.hydrate_one(data))
                if hasattr(data, "__dict__"):
                    return cast("ModelDTOT", plan.orm_to_struct(data))

        converter_fn: Any = ResultConverter.to_schema
        return cast(
            "ModelDTOT | OffsetPagination[ModelDTOT] | CursorPagination[ModelDTOT]",
            converter_fn(
                self,
                data,
                total=total,
                filters=filters,
                schema_type=schema_type,
                pagination_type=pagination_type,
            ),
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


def _msgpack_enc_hook(value: object) -> object:
    """Delegate unsupported MessagePack values to column Ext encoding or standard fallback."""
    encoded = _encode_msgpack_column_value(value)
    if encoded is not value:
        return encoded
    return normalize_fallback_value(value, format_name="MessagePack")


def _encode_msgpack_column_value(value: object) -> object:
    """Convert non-primitive column values into compact MessagePack ``Ext`` payloads."""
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
        return msgspec.msgpack.Ext(
            _EXT_ENUM,
            msgspec.msgpack.encode(payload, enc_hook=_msgpack_enc_hook),
        )
    if isinstance(value, set):
        items = [_encode_msgpack_column_value(item) for item in value]
        return msgspec.msgpack.Ext(
            _EXT_SET,
            msgspec.msgpack.encode(items, enc_hook=_msgpack_enc_hook),
        )
    if isinstance(value, frozenset):
        items = [_encode_msgpack_column_value(item) for item in value]
        return msgspec.msgpack.Ext(
            _EXT_FROZENSET,
            msgspec.msgpack.encode(items, enc_hook=_msgpack_enc_hook),
        )
    if isinstance(value, list):
        return [_encode_msgpack_column_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_encode_msgpack_column_value(item) for item in value)
    if isinstance(value, dict):
        return {k: _encode_msgpack_column_value(v) for k, v in value.items()}
    return value


def _decode_msgpack_ext(code: int, data: memoryview) -> object:
    """Restore compact MessagePack ``Ext`` payloads back to Python domain types."""
    if code == _EXT_UUID:
        return uuid.UUID(bytes=bytes(data))
    if code == _EXT_DATETIME:
        return dt.datetime.fromisoformat(bytes(data).decode("ascii"))
    if code == _EXT_DATE:
        return dt.date.fromisoformat(bytes(data).decode("ascii"))
    if code == _EXT_TIME:
        return dt.time.fromisoformat(bytes(data).decode("ascii"))
    if code == _EXT_TIMEDELTA:
        decoded_td = decode_msgpack(data)
        if (
            not isinstance(decoded_td, list)
            or len(decoded_td) != 3
            or not all(isinstance(part, int) and not isinstance(part, bool) for part in decoded_td)
        ):
            msg = f"Invalid MessagePack timedelta payload: {decoded_td!r}"
            raise ValueError(msg)
        return dt.timedelta(days=decoded_td[0], seconds=decoded_td[1], microseconds=decoded_td[2])
    if code == _EXT_DECIMAL:
        return decimal.Decimal(bytes(data).decode("ascii"))
    if code == _EXT_SET:
        decoded_items = decode_msgpack(data, ext_hook=_decode_msgpack_ext)
        if not isinstance(decoded_items, list):
            msg = f"Invalid MessagePack set payload: {decoded_items!r}"
            raise ValueError(msg)
        return set(decoded_items)
    if code == _EXT_FROZENSET:
        decoded_items = decode_msgpack(data, ext_hook=_decode_msgpack_ext)
        if not isinstance(decoded_items, list):
            msg = f"Invalid MessagePack frozenset payload: {decoded_items!r}"
            raise ValueError(msg)
        return frozenset(decoded_items)
    if code == _EXT_PATH:
        return pathlib.Path(bytes(data).decode("utf-8"))
    if code == _EXT_ENUM:
        decoded_enum = decode_msgpack(data, ext_hook=_decode_msgpack_ext)
        if not isinstance(decoded_enum, list) or len(decoded_enum) != 2 or not isinstance(decoded_enum[0], str):
            msg = f"Invalid MessagePack Enum payload: {decoded_enum!r}"
            raise ValueError(msg)
        enum_cls = _resolve_enum_type(decoded_enum[0])
        return enum_cls(decoded_enum[1])
    msg = f"Unsupported MessagePack extension code: {code}"
    raise NotImplementedError(msg)


def _encode_column_value(value: object) -> object:
    """Convert non-primitive column values into msgspec-serializable markers."""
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
        return {
            "__vtb_enum__": [
                f"{cls.__module__}:{cls.__qualname__}",
                _encode_column_value(value.value),
            ]
        }
    if isinstance(value, set):
        return {"__vtb_set__": [_encode_column_value(item) for item in value]}
    if isinstance(value, frozenset):
        return {"__vtb_frozenset__": [_encode_column_value(item) for item in value]}
    if isinstance(value, list):
        return [_encode_column_value(item) for item in value]
    if isinstance(value, tuple):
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
            typed_dict = cast("dict[str, object]", value)
            if "__vtb_uuid__" in typed_dict:
                return uuid.UUID(str(typed_dict["__vtb_uuid__"]))
            if "__vtb_dt__" in typed_dict:
                return dt.datetime.fromisoformat(str(typed_dict["__vtb_dt__"]))
            if "__vtb_date__" in typed_dict:
                return dt.date.fromisoformat(str(typed_dict["__vtb_date__"]))
            if "__vtb_time__" in typed_dict:
                return dt.time.fromisoformat(str(typed_dict["__vtb_time__"]))
            if "__vtb_td__" in typed_dict:
                raw_td = typed_dict["__vtb_td__"]
                if (
                    not isinstance(raw_td, list)
                    or len(raw_td) != 3
                    or not all(isinstance(part, int) and not isinstance(part, bool) for part in raw_td)
                ):
                    msg = f"Invalid timedelta marker payload: {raw_td!r}"
                    raise ValueError(msg)
                return dt.timedelta(days=raw_td[0], seconds=raw_td[1], microseconds=raw_td[2])
            if "__vtb_dec__" in typed_dict:
                return decimal.Decimal(str(typed_dict["__vtb_dec__"]))
            if "__vtb_path__" in typed_dict:
                return pathlib.Path(str(typed_dict["__vtb_path__"]))
            if "__vtb_enum__" in typed_dict:
                raw_enum = typed_dict["__vtb_enum__"]
                if not isinstance(raw_enum, list) or len(raw_enum) != 2 or not isinstance(raw_enum[0], str):
                    msg = f"Invalid Enum marker payload: {raw_enum!r}"
                    raise ValueError(msg)
                enum_cls = _resolve_enum_type(raw_enum[0])
                return enum_cls(_decode_column_value(raw_enum[1]))
            if "__vtb_set__" in typed_dict:
                raw_set = typed_dict["__vtb_set__"]
                if not isinstance(raw_set, list):
                    msg = f"Invalid set marker payload: {raw_set!r}"
                    raise ValueError(msg)
                return {_decode_column_value(item) for item in raw_set}
            if "__vtb_frozenset__" in typed_dict:
                raw_frozenset = typed_dict["__vtb_frozenset__"]
                if not isinstance(raw_frozenset, list):
                    msg = f"Invalid frozenset marker payload: {raw_frozenset!r}"
                    raise ValueError(msg)
                return frozenset(_decode_column_value(item) for item in raw_frozenset)
        return {k: _decode_column_value(v) for k, v in value.items()}
    return value


def _build_pagination[T](
    items: list[T],
    filters: "Sequence[StatementFilter | ColumnElement[bool]] | Sequence[StatementFilter] | None",
    total: int | None,
) -> OffsetPagination[T]:
    """Build an ``OffsetPagination`` using ``LimitOffsetFilter`` from ``filters`` and explicit ``total``."""
    limit_offset = find_filter(LimitOffsetFilter, filters=filters or ())
    limit = limit_offset.limit if limit_offset is not None else len(items)
    offset = limit_offset.offset if limit_offset is not None else 0
    resolved_total = len(items) if total is None else total
    return OffsetPagination(
        items=items,
        limit=limit,
        offset=offset,
        total=resolved_total,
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
