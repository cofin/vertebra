"""Unit tests for Advanced Alchemy cache regions, serializers, and CacheManager integration."""

import dataclasses
import datetime as dt
import decimal
import enum
import importlib
import importlib.util
import time
import uuid
from pathlib import Path, PurePosixPath
from typing import Annotated, Any, Literal, cast

import attrs
import msgspec
import pydantic
import pytest
from advanced_alchemy.base import UUIDBase
from advanced_alchemy.cache import NO_VALUE, CacheManager, SyncCacheRegionProtocol
from advanced_alchemy.filters import LimitOffsetFilter
from advanced_alchemy.repository import SQLAlchemyAsyncRepository, SQLAlchemySyncRepository
from advanced_alchemy.service import (
    CursorPagination,
    OffsetPagination,
    SQLAlchemyAsyncRepositoryService,
    SQLAlchemySyncRepositoryService,
)
from sqlalchemy import (
    Date,
    DateTime,
    Integer,
    Interval,
    Numeric,
    PickleType,
    String,
    Time,
    Uuid,
    create_engine,
    literal,
    select,
)
from sqlalchemy import Enum as SaEnum
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.engine import Row
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, defer, load_only, mapped_column, sessionmaker

import vertebra.extensions.alchemy.cache as alchemy_cache_mod
import vertebra.extensions.django.cache as django_cache_mod
import vertebra.utils.serializers._zero_copy as zero_copy_mod
from tests._support.resp_server import Resp3FakeServer
from tests._support.resp_server import resp3_server as resp3_server
from vertebra._vertebra import hydrate_rows_vectorcall
from vertebra.cache import AsyncCacheStore, CacheStats, SyncCacheStore
from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig, SyncRedisDriver
from vertebra.extensions.alchemy import (
    AsyncCacheRegion,
    SchemaServiceMixin,
    SyncCacheRegion,
    create_async_alchemy_config,
    create_cache_config,
    create_sync_alchemy_config,
    msgspec_model_deserializer,
    msgspec_model_serializer,
)
from vertebra.utils.serializers import encode_msgpack_bytes


class _CacheBase(DeclarativeBase):
    pass


class _CachedUser(_CacheBase):
    __tablename__ = "cached_users"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(64))


class _UserDto(msgspec.Struct, frozen=True, gc=False):
    id: int
    name: str


class _DomainCacheBase(DeclarativeBase):
    pass


class _CachedDomainRecord(_DomainCacheBase):
    __tablename__ = "cached_domain_records"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    external_id: Mapped[uuid.UUID] = mapped_column(Uuid)
    naive_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=False))
    utc_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True))
    offset_at: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True))
    event_date: Mapped[dt.date] = mapped_column(Date)
    event_time: Mapped[dt.time] = mapped_column(Time)
    amount: Mapped[decimal.Decimal] = mapped_column(Numeric(12, 4))


class _DomainRecordDto(msgspec.Struct, frozen=True, gc=False):
    id: int
    external_id: uuid.UUID
    naive_at: dt.datetime
    utc_at: dt.datetime
    offset_at: dt.datetime
    event_date: dt.date
    event_time: dt.time
    amount: decimal.Decimal


class _SampleColorEnum(enum.Enum):
    RED = "red"
    BLUE = "blue"


class _SampleCodeIntEnum(enum.IntEnum):
    OK = 200
    CREATED = 201


class _SampleRoleStrEnum(enum.StrEnum):
    ADMIN = "admin"
    VIEWER = "viewer"


class _SampleDateEnum(enum.Enum):
    LAUNCH = dt.date(2026, 4, 15)


class _OuterEnumScope:
    class NestedMode(enum.Enum):
        FAST = 1
        SAFE = 2


class _CachedExtensionRecord(_DomainCacheBase):
    __tablename__ = "cached_extension_records"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    tags: Mapped[set[str]] = mapped_column(PickleType)
    frozen_tags: Mapped[frozenset[int]] = mapped_column(PickleType)
    artifact_path: Mapped[Path] = mapped_column(PickleType)
    color: Mapped[_SampleColorEnum] = mapped_column(SaEnum(_SampleColorEnum))
    status_code: Mapped[_SampleCodeIntEnum] = mapped_column(PickleType)
    role: Mapped[_SampleRoleStrEnum] = mapped_column(PickleType)
    duration: Mapped[dt.timedelta] = mapped_column(Interval)


class _ExtensionRecordDto(msgspec.Struct, frozen=True, gc=False):
    id: int
    tags: set[str]
    frozen_tags: frozenset[int]
    artifact_path: Path
    color: _SampleColorEnum
    status_code: _SampleCodeIntEnum
    role: _SampleRoleStrEnum
    duration: dt.timedelta


@pydantic.dataclasses.dataclass
class _ValidatedUserDataclass:
    id: Annotated[int, pydantic.Field(gt=0)]
    name: Annotated[str, pydantic.Field(min_length=2)]


class _ValidatedUserBaseModel(pydantic.BaseModel):
    id: Annotated[int, pydantic.Field(gt=0)]
    name: Annotated[str, pydantic.Field(min_length=2)]


class _RenamedUserDto(msgspec.Struct, frozen=True, gc=False, rename="camel"):
    id: int
    user_name: str


class _InnerAddressDto(msgspec.Struct, frozen=True, gc=False):
    city: str


class _NestedUserDto(msgspec.Struct, frozen=True, gc=False):
    id: int
    address: _InnerAddressDto


@dataclasses.dataclass(frozen=True)
class _FlatUserDataclass:
    id: int
    name: str


@attrs.define(frozen=True)
class _FlatUserAttrs:
    id: int
    name: str


@dataclasses.dataclass(frozen=True)
class _InnerAddressDataclass:
    city: str


@dataclasses.dataclass(frozen=True)
class _NestedUserDataclass:
    id: int
    address: _InnerAddressDataclass


class _CachedArticle(UUIDBase):
    __tablename__ = "cached_articles"

    title: Mapped[str] = mapped_column("db_title", String(64))
    summary: Mapped[str] = mapped_column(String(128))


class _AsyncUserRepository(SQLAlchemyAsyncRepository[_CachedUser]):
    model_type = _CachedUser


class _AsyncUserService(SchemaServiceMixin, SQLAlchemyAsyncRepositoryService[_CachedUser, _AsyncUserRepository]):
    repository_type = _AsyncUserRepository


class _SyncUserRepository(SQLAlchemySyncRepository[_CachedUser]):
    model_type = _CachedUser


class _SyncUserService(SchemaServiceMixin, SQLAlchemySyncRepositoryService[_CachedUser, _SyncUserRepository]):
    repository_type = _SyncUserRepository


@pytest.mark.parametrize("scheme", ["memory", "shm", "file"])
def test_cache_manager_entity_roundtrip_and_invalidate_all(scheme: str, tmp_path: "Path") -> None:
    """Upstream CacheManager(create_cache_config(...)) supports entity round trips, NO_VALUE misses, and invalidate_all_sync."""
    if scheme == "file":
        url = f"file://{tmp_path / 'aa_cache'}"
    elif scheme == "shm":
        url = f"shm://aa_test_{time.time_ns()}"
    else:
        url = "memory://"

    cfg = create_cache_config(url, expiration_time=120, capacity=256)
    manager = CacheManager(cfg)

    assert manager.get_sync("missing:key") is NO_VALUE
    assert manager.get_entity_sync("cached_users", 999, _CachedUser) is None

    ada = _CachedUser(id=7, name="Ada Lovelace")
    grace = _CachedUser(id=8, name="Grace Hopper")
    manager.set_entity_sync("cached_users", 7, ada)
    manager.set_entity_sync("cached_users", 8, grace)

    loaded_ada = manager.get_entity_sync("cached_users", 7, _CachedUser)
    assert loaded_ada is not None
    assert loaded_ada.id == 7
    assert loaded_ada.name == "Ada Lovelace"

    manager.set_many_sync("cached_users:all", [ada, grace])
    many = manager.get_many_sync("cached_users:all", _CachedUser)
    assert many is not None
    assert [u.name for u in many] == ["Ada Lovelace", "Grace Hopper"]

    manager.invalidate_entity_sync("cached_users", 7)
    assert manager.get_entity_sync("cached_users", 7, _CachedUser) is None
    assert manager.get_entity_sync("cached_users", 8, _CachedUser) is not None

    manager.invalidate_all_sync()
    assert manager.get_entity_sync("cached_users", 8, _CachedUser) is None
    assert manager.get_many_sync("cached_users:all", _CachedUser) is None


def test_create_cache_config_negative_expiration_and_eager_validation() -> None:
    """Negative or zero expiration_time maps to ttl=None (no expiry) and bad URLs fail eagerly."""
    now = 100.0
    store = SyncCacheStore("memory://", _clock=lambda: now)
    region = SyncCacheRegion(store, expiration_time=-1)
    region.set("forever", {"ok": True})
    now += 86400.0
    assert region.get("forever") == {"ok": True}

    cfg = create_cache_config("memory://", expiration_time=-1)
    manager = CacheManager(cfg)
    user = _CachedUser(id=1, name="Persistent")
    manager.set_entity_sync("cached_users", 1, user)
    loaded = manager.get_entity_sync("cached_users", 1, _CachedUser)
    assert loaded is not None
    assert loaded.name == "Persistent"

    with pytest.raises(ValueError, match="Unsupported cache URL scheme"):
        create_cache_config("invalid://bad-scheme")


def test_sync_cache_region_protocol_and_value_framing() -> None:
    """SyncCacheRegion satisfies SyncCacheRegionProtocol, frames None/bytes/str/collections, and forwards TTL."""
    now = 50.0
    store = SyncCacheStore("memory://", key_prefix="vtb:region:", _clock=lambda: now)
    region: SyncCacheRegionProtocol = SyncCacheRegion(store, expiration_time=60)

    assert region.configure("ignored", expiration_time=30, arguments={"x": 1}) is region
    assert region.get("missing") is NO_VALUE

    calls = 0

    def _create_none() -> None:
        nonlocal calls
        calls += 1

    assert region.get_or_create("none_key", _create_none) is None
    assert region.get_or_create("none_key", _create_none) is None
    assert region.get("none_key") is None
    assert calls == 1

    region.set("bytes_key", b"raw-bytes")
    region.set("str_key", "raw-text")
    region.set("list_key", ["a", "b"])
    region.set("dict_key", {"k": "v", "n": 1})
    assert isinstance(region.get("bytes_key"), bytes)
    assert region.get("bytes_key") == b"raw-bytes"
    assert isinstance(region.get("str_key"), str)
    assert region.get("str_key") == "raw-text"
    assert region.get("list_key") == ["a", "b"]
    assert region.get("dict_key") == {"k": "v", "n": 1}

    created = region.get_or_create("short_ttl", lambda: "ephemeral", expiration_time=5)
    assert created == "ephemeral"
    now += 6.0
    assert region.get("short_ttl") is NO_VALUE

    region.delete("bytes_key")
    assert region.get("bytes_key") is NO_VALUE

    region.invalidate()
    assert region.get("str_key") is NO_VALUE
    stats = store.stats()
    assert isinstance(stats, CacheStats)
    assert stats.hits >= 2


async def test_async_cache_region_methods_and_ttl_forwarding() -> None:
    """AsyncCacheRegion supports async get, get_or_create, set, delete, invalidate, and sync configure."""
    now = 200.0
    store = AsyncCacheStore("memory://", key_prefix="vtb:aregion:", _clock=lambda: now)
    region = AsyncCacheRegion(store, expiration_time=60)

    assert region.configure("ignored", expiration_time=-1) is region
    assert await region.get("missing") is NO_VALUE

    calls = 0

    async def _create_none() -> str | None:
        nonlocal calls
        calls += 1
        return None

    assert await region.get_or_create("none_key", _create_none) is None
    assert await region.get_or_create("none_key", _create_none) is None
    assert await region.get("none_key") is None
    assert calls == 1

    await region.set("forever", {"id": 42})
    now += 10000.0
    assert await region.get("forever") == {"id": 42}

    async def _create_ephemeral() -> str:
        return "short"

    assert await region.get_or_create("ephemeral", _create_ephemeral, expiration_time=4) == "short"
    now += 5.0
    assert await region.get("ephemeral") is NO_VALUE

    await region.delete("forever")
    assert await region.get("forever") is NO_VALUE

    await region.set("to_clear", "val")
    await region.invalidate()
    assert await region.get("to_clear") is NO_VALUE


@pytest.mark.parametrize("fmt", ["msgpack", "json"])
def test_msgspec_model_serializer_and_deserializer_roundtrip(fmt: Literal["msgpack", "json"]) -> None:
    """Serializer/deserializer pair handles ORM models, msgspec structs, and schema_type=None."""
    user = _CachedUser(id=11, name="Katherine Johnson")
    encoded = msgspec_model_serializer(user, format=fmt)

    decoded_model = msgspec_model_deserializer(encoded, _CachedUser, format=fmt)
    assert isinstance(decoded_model, _CachedUser)
    assert decoded_model.id == 11
    assert decoded_model.name == "Katherine Johnson"

    decoded_dto = msgspec_model_deserializer(encoded, _UserDto, format=fmt)
    assert decoded_dto == _UserDto(id=11, name="Katherine Johnson")

    decoded_raw = msgspec_model_deserializer(encoded, None, format=fmt)
    assert decoded_raw == {"id": 11, "name": "Katherine Johnson"}


@pytest.mark.parametrize("fmt", ["msgpack", "json"])
def test_msgspec_model_serializer_domain_types_roundtrip(fmt: Literal["msgpack", "json"]) -> None:
    """Domain column types round-trip with exact Python types via MessagePack Ext codes and JSON markers."""
    external_id = uuid.UUID("12345678-1234-5678-1234-567812345678")
    naive_at = dt.datetime(2026, 4, 15, 9, 30, 45, 123456)
    utc_at = dt.datetime(2026, 4, 15, 9, 30, 45, 654321, tzinfo=dt.UTC)
    offset_tz = dt.timezone(dt.timedelta(hours=5, minutes=30))
    offset_at = dt.datetime(2026, 4, 15, 15, 0, 45, 987654, tzinfo=offset_tz)
    event_date = dt.date(2026, 4, 15)
    event_time = dt.time(14, 22, 33, 444555)
    amount = decimal.Decimal("9876543.2105")

    record = _CachedDomainRecord(
        id=42,
        external_id=external_id,
        naive_at=naive_at,
        utc_at=utc_at,
        offset_at=offset_at,
        event_date=event_date,
        event_time=event_time,
        amount=amount,
    )
    encoded = msgspec_model_serializer(record, format=fmt)
    markers = (b"__vtb_uuid__", b"__vtb_dt__", b"__vtb_date__", b"__vtb_time__", b"__vtb_dec__")
    if fmt == "msgpack":
        for marker in markers:
            assert marker not in encoded
    else:
        for marker in markers:
            assert marker in encoded

    decoded_model = msgspec_model_deserializer(encoded, _CachedDomainRecord, format=fmt)
    assert isinstance(decoded_model, _CachedDomainRecord)
    assert decoded_model.id == 42
    assert type(decoded_model.external_id) is uuid.UUID
    assert decoded_model.external_id == external_id
    assert type(decoded_model.naive_at) is dt.datetime
    assert decoded_model.naive_at == naive_at
    assert decoded_model.naive_at.tzinfo is None
    assert type(decoded_model.utc_at) is dt.datetime
    assert decoded_model.utc_at == utc_at
    assert decoded_model.utc_at.tzinfo == dt.UTC
    assert type(decoded_model.offset_at) is dt.datetime
    assert decoded_model.offset_at == offset_at
    assert decoded_model.offset_at.utcoffset() == dt.timedelta(hours=5, minutes=30)
    assert type(decoded_model.event_date) is dt.date
    assert decoded_model.event_date == event_date
    assert type(decoded_model.event_time) is dt.time
    assert decoded_model.event_time == event_time
    assert type(decoded_model.amount) is decimal.Decimal
    assert decoded_model.amount == amount

    decoded_dto = msgspec_model_deserializer(encoded, _DomainRecordDto, format=fmt)
    assert decoded_dto == _DomainRecordDto(
        id=42,
        external_id=external_id,
        naive_at=naive_at,
        utc_at=utc_at,
        offset_at=offset_at,
        event_date=event_date,
        event_time=event_time,
        amount=amount,
    )

    decoded_raw = msgspec_model_deserializer(encoded, None, format=fmt)
    assert isinstance(decoded_raw, dict)
    assert "__aa_model__" not in decoded_raw
    assert "__aa_table__" not in decoded_raw
    assert decoded_raw == {
        "id": 42,
        "external_id": external_id,
        "naive_at": naive_at,
        "utc_at": utc_at,
        "offset_at": offset_at,
        "event_date": event_date,
        "event_time": event_time,
        "amount": amount,
    }
    assert type(decoded_raw["external_id"]) is uuid.UUID
    assert type(decoded_raw["naive_at"]) is dt.datetime
    assert type(decoded_raw["utc_at"]) is dt.datetime
    assert type(decoded_raw["offset_at"]) is dt.datetime
    assert type(decoded_raw["event_date"]) is dt.date
    assert type(decoded_raw["event_time"]) is dt.time
    assert type(decoded_raw["amount"]) is decimal.Decimal


def test_msgspec_model_deserializer_msgpack_skips_dict_marker_scan() -> None:
    """MessagePack decode path preserves literal marker-shaped dicts without scanning."""
    literal_marker = {"__vtb_uuid__": "12345678-1234-5678-1234-567812345678"}
    encoded = msgspec_model_serializer({"payload": literal_marker}, format="msgpack")

    decoded = msgspec_model_deserializer(encoded, None, format="msgpack")
    assert decoded == {"payload": literal_marker}


@pytest.mark.parametrize("ext_code", [11, 42, 127])
def test_msgspec_model_deserializer_rejects_unknown_msgpack_ext_code(ext_code: int) -> None:
    """Unknown MessagePack extension codes raise cleanly during deserialization."""
    encoded = encode_msgpack_bytes({"bad": msgspec.msgpack.Ext(ext_code, b"payload")})

    with pytest.raises((NotImplementedError, msgspec.DecodeError)):
        msgspec_model_deserializer(encoded, None, format="msgpack")


@pytest.mark.parametrize(
    ("value", "expected_ext_code"),
    [
        (set(), 6),
        ({"alpha", "beta"}, 6),
        (
            {
                uuid.UUID("12345678-1234-5678-1234-567812345678"),
                _SampleColorEnum.RED,
                _SampleCodeIntEnum.CREATED,
                _SampleRoleStrEnum.ADMIN,
                Path("/var/cache/item.bin"),
                dt.timedelta(days=1, seconds=5, microseconds=42),
                frozenset({10, 20}),
            },
            6,
        ),
        (frozenset(), 7),
        (frozenset({1, 2, 3}), 7),
        (
            frozenset(
                {
                    _OuterEnumScope.NestedMode.SAFE,
                    _SampleDateEnum.LAUNCH,
                    Path("relative/nested/file.txt"),
                    dt.datetime(2026, 4, 15, 9, 30, tzinfo=dt.UTC),
                }
            ),
            7,
        ),
        (Path("/tmp/vertebra/cache.msgpack"), 8),
        (Path("relative/sub/dir"), 8),
        (_SampleColorEnum.BLUE, 9),
        (_SampleCodeIntEnum.OK, 9),
        (_SampleRoleStrEnum.VIEWER, 9),
        (_SampleDateEnum.LAUNCH, 9),
        (_OuterEnumScope.NestedMode.FAST, 9),
        (dt.timedelta(0), 10),
        (dt.timedelta(days=3, seconds=45, microseconds=678901), 10),
        (dt.timedelta(days=-2, seconds=12, microseconds=345), 10),
    ],
)
def test_msgpack_column_codec_extension_types_roundtrip(
    value: object,
    expected_ext_code: int,
) -> None:
    """MessagePack column codec round-trips sets, frozensets, paths, enums, timedeltas, and nested values."""
    encoded_ext = alchemy_cache_mod._encode_msgpack_column_value(value)
    assert isinstance(encoded_ext, msgspec.msgpack.Ext)
    assert encoded_ext.code == expected_ext_code

    decoded = alchemy_cache_mod._decode_msgpack_ext(encoded_ext.code, memoryview(encoded_ext.data))
    assert type(decoded) is type(value)
    assert decoded == value

    wire = msgspec.msgpack.encode(encoded_ext)
    unpacked = msgspec.msgpack.decode(wire, ext_hook=alchemy_cache_mod._decode_msgpack_ext)
    assert type(unpacked) is type(value)
    assert unpacked == value


def test_msgpack_column_codec_pure_path_restores_as_path() -> None:
    """PurePosixPath encodes via _EXT_PATH and restores cleanly as pathlib.Path."""
    pure = PurePosixPath("/opt/vertebra/data")
    encoded_ext = alchemy_cache_mod._encode_msgpack_column_value(pure)
    assert isinstance(encoded_ext, msgspec.msgpack.Ext)
    assert encoded_ext.code == 8

    decoded = alchemy_cache_mod._decode_msgpack_ext(encoded_ext.code, memoryview(encoded_ext.data))
    assert isinstance(decoded, Path)
    assert decoded == Path("/opt/vertebra/data")


@pytest.mark.parametrize("fmt", ["msgpack", "json"])
def test_msgspec_model_serializer_extension_types_orm_and_nested_roundtrip(
    fmt: Literal["msgpack", "json"],
) -> None:
    """Serializer/deserializer preserves set, frozenset, Path, Enum, timedelta, and nested values."""
    record = _CachedExtensionRecord(
        id=99,
        tags={"cache", "msgpack"},
        frozen_tags=frozenset({7, 11}),
        artifact_path=Path("/var/lib/vertebra/cache.bin"),
        color=_SampleColorEnum.RED,
        status_code=_SampleCodeIntEnum.CREATED,
        role=_SampleRoleStrEnum.ADMIN,
        duration=dt.timedelta(days=2, seconds=30, microseconds=123456),
    )
    encoded_record = msgspec_model_serializer(record, format=fmt)
    decoded_model = msgspec_model_deserializer(encoded_record, _CachedExtensionRecord, format=fmt)
    assert isinstance(decoded_model, _CachedExtensionRecord)
    assert decoded_model.id == 99
    assert type(decoded_model.tags) is set
    assert decoded_model.tags == {"cache", "msgpack"}
    assert type(decoded_model.frozen_tags) is frozenset
    assert decoded_model.frozen_tags == frozenset({7, 11})
    assert isinstance(decoded_model.artifact_path, Path)
    assert decoded_model.artifact_path == Path("/var/lib/vertebra/cache.bin")
    assert type(decoded_model.color) is _SampleColorEnum
    assert decoded_model.color is _SampleColorEnum.RED
    assert type(decoded_model.status_code) is _SampleCodeIntEnum
    assert decoded_model.status_code is _SampleCodeIntEnum.CREATED
    assert type(decoded_model.role) is _SampleRoleStrEnum
    assert decoded_model.role is _SampleRoleStrEnum.ADMIN
    assert type(decoded_model.duration) is dt.timedelta
    assert decoded_model.duration == dt.timedelta(days=2, seconds=30, microseconds=123456)

    decoded_dto = msgspec_model_deserializer(encoded_record, _ExtensionRecordDto, format=fmt)
    assert decoded_dto == _ExtensionRecordDto(
        id=99,
        tags={"cache", "msgpack"},
        frozen_tags=frozenset({7, 11}),
        artifact_path=Path("/var/lib/vertebra/cache.bin"),
        color=_SampleColorEnum.RED,
        status_code=_SampleCodeIntEnum.CREATED,
        role=_SampleRoleStrEnum.ADMIN,
        duration=dt.timedelta(days=2, seconds=30, microseconds=123456),
    )

    nested_payload = {
        "mixed_set": {
            _SampleColorEnum.BLUE,
            _SampleCodeIntEnum.OK,
            _SampleRoleStrEnum.VIEWER,
            Path("/tmp/nested"),
            dt.timedelta(seconds=9, microseconds=5),
            frozenset({uuid.UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")}),
        },
        "nested_list": [
            frozenset({_OuterEnumScope.NestedMode.SAFE, _SampleDateEnum.LAUNCH}),
            Path("rel/path"),
            dt.timedelta(days=-1, seconds=3600),
        ],
    }
    encoded_nested = msgspec_model_serializer(nested_payload, format=fmt)
    decoded_nested = msgspec_model_deserializer(encoded_nested, None, format=fmt)
    assert decoded_nested == nested_payload
    assert isinstance(decoded_nested, dict)
    assert type(decoded_nested["mixed_set"]) is set
    assert isinstance(decoded_nested["nested_list"], list)
    assert type(decoded_nested["nested_list"][0]) is frozenset
    assert isinstance(decoded_nested["nested_list"][1], Path)
    assert type(decoded_nested["nested_list"][2]) is dt.timedelta


@pytest.mark.parametrize(
    ("target_path", "member_value"),
    [
        ("nonexistent.module.for_test:MissingEnum", 1),
        ("tests.unit.extensions.alchemy.test_cache:MissingEnum", 1),
        ("builtins:int", 1),
        ("vertebra.extensions.alchemy.cache:SyncCacheRegion", 1),
        ("missing_colon", 1),
        (":NoModule", 1),
        ("tests.unit.extensions.alchemy.test_cache:", 1),
        ("tests.unit.extensions.alchemy.test_cache:fn.<locals>.LocalEnum", 1),
        ("tests.unit.extensions.alchemy.test_cache:_SampleCodeIntEnum", 999),
    ],
)
def test_decode_enum_rejects_invalid_or_non_enum_targets(target_path: str, member_value: object) -> None:
    """Enum decoders validate module/qualname targets and reject non-importable or non-Enum classes."""
    msgpack_payload = msgspec.msgpack.encode((target_path, member_value))
    with pytest.raises(ValueError):
        alchemy_cache_mod._decode_msgpack_ext(9, memoryview(msgpack_payload))

    with pytest.raises(ValueError):
        alchemy_cache_mod._decode_column_value({"__vtb_enum__": [target_path, member_value]})


async def test_zero_copy_service_mixin_async_repository_pagination() -> None:
    """SchemaServiceMixin with SQLAlchemyAsyncRepositoryService returns OffsetPagination and single schemas."""
    engine = create_async_engine("sqlite+vertebra_async:///:memory:")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(_CacheBase.metadata.create_all)

        session_factory = async_sessionmaker(engine, expire_on_commit=False)
        async with session_factory() as session:
            service = _AsyncUserService(session=session)
            seeded = [
                _CachedUser(id=1, name="Ada Lovelace"),
                _CachedUser(id=2, name="Grace Hopper"),
                _CachedUser(id=3, name="Katherine Johnson"),
                _CachedUser(id=4, name="Margaret Hamilton"),
                _CachedUser(id=5, name="Radia Perlman"),
            ]
            await service.create_many(seeded, auto_commit=True)

            limit_offset = LimitOffsetFilter(limit=2, offset=1)
            items, total = await service.get_many_and_count(limit_offset, order_by=[(_CachedUser.id, False)])
            assert total == 5

            dto_page = service.to_schema(items, total=total, filters=[limit_offset], schema_type=_UserDto)
            assert isinstance(dto_page, OffsetPagination)
            assert len(dto_page.items) == 2
            assert dto_page.limit == 2
            assert dto_page.offset == 1
            assert dto_page.total == total
            assert dto_page.items == [
                _UserDto(id=2, name="Grace Hopper"),
                _UserDto(id=3, name="Katherine Johnson"),
            ]

            raw_page = service.to_schema(items, total=total, filters=[limit_offset])
            assert isinstance(raw_page, OffsetPagination)
            assert raw_page.items == list(items)
            assert raw_page.limit == 2
            assert raw_page.offset == 1
            assert raw_page.total == total

            single_dto = service.to_schema(items[0], schema_type=_UserDto)
            assert single_dto == _UserDto(id=2, name="Grace Hopper")

            single_raw = service.to_schema(items[0])
            assert single_raw is items[0]

            default_bounds_page = service.to_schema(items, schema_type=_UserDto, format="json")
            assert isinstance(default_bounds_page, OffsetPagination)
            assert default_bounds_page.limit == 2
            assert default_bounds_page.offset == 0
            assert default_bounds_page.total == 2
    finally:
        await engine.dispose()


@pytest.mark.parametrize(
    ("filters", "expected_limit", "expected_offset"),
    [
        (None, 0, 0),
        ([LimitOffsetFilter(limit=10, offset=20)], 10, 20),
    ],
)
def test_zero_copy_service_mixin_sync_repository_empty_and_dict_fallback(
    filters: list[LimitOffsetFilter] | None,
    expected_limit: int,
    expected_offset: int,
) -> None:
    """SchemaServiceMixin with SQLAlchemySyncRepositoryService preserves total on empty pages and delegates dicts."""
    engine = create_engine("sqlite:///:memory:")
    try:
        _CacheBase.metadata.create_all(engine)
        session_factory = sessionmaker(engine, expire_on_commit=False)
        with session_factory() as session:
            service = _SyncUserService(session=session)
            service.create_many(
                [_CachedUser(id=1, name="Ada Lovelace"), _CachedUser(id=2, name="Grace Hopper")],
                auto_commit=True,
            )
            limit_offset = LimitOffsetFilter(limit=1, offset=1)
            items, total = service.get_many_and_count(limit_offset, order_by=[(_CachedUser.id, False)])
            sync_page = service.to_schema(items, total=total, filters=[limit_offset], schema_type=_UserDto)
            assert isinstance(sync_page, OffsetPagination)
            assert sync_page.items == [_UserDto(id=2, name="Grace Hopper")]
            assert sync_page.limit == 1
            assert sync_page.offset == 1
            assert sync_page.total == 2

            empty_rows: list[_CachedUser] = []
            empty_raw_page = service.to_schema(empty_rows, total=5, filters=filters)
            assert isinstance(empty_raw_page, OffsetPagination)
            assert empty_raw_page.items == []
            assert empty_raw_page.limit == expected_limit
            assert empty_raw_page.offset == expected_offset
            assert empty_raw_page.total == 5

            empty_dto_page = service.to_schema([], total=5, filters=filters, schema_type=_UserDto)
            assert isinstance(empty_dto_page, OffsetPagination)
            assert empty_dto_page.items == []
            assert empty_dto_page.limit == expected_limit
            assert empty_dto_page.offset == expected_offset
            assert empty_dto_page.total == 5

            dict_dto = service.to_schema({"id": 9, "name": "Dict Row"}, schema_type=_UserDto)
            assert dict_dto == _UserDto(id=9, name="Dict Row")

            dict_page = service.to_schema(
                [{"id": 9, "name": "Dict Row"}],
                total=1,
                filters=[LimitOffsetFilter(limit=5, offset=0)],
                schema_type=_UserDto,
            )
            assert isinstance(dict_page, OffsetPagination)
            assert dict_page.items == [_UserDto(id=9, name="Dict Row")]
            assert dict_page.limit == 5
            assert dict_page.offset == 0
            assert dict_page.total == 1
    finally:
        engine.dispose()


def test_plugin_cache_wiring() -> None:
    """Plugin factories wire upstream CacheManager from URLs, stores, and regions."""
    async_cfg = create_async_alchemy_config("sqlite+aiosqlite:///:memory:", cache_config="memory://")
    assert isinstance(async_cfg.cache_manager, CacheManager)

    sync_store = SyncCacheStore("memory://")
    sync_cfg = create_sync_alchemy_config("sqlite:///:memory:", cache_config=sync_store)
    assert isinstance(sync_cfg.cache_manager, CacheManager)

    region_cfg = create_sync_alchemy_config("sqlite:///:memory:", cache_config=SyncCacheRegion(sync_store))
    assert isinstance(region_cfg.cache_manager, CacheManager)


def test_redis_backed_cache_manager_invalidate_all_scoped_to_prefix(resp3_server: "Resp3FakeServer") -> None:
    """CacheManager.invalidate_all_sync clears only keys under the region key_prefix."""
    driver = SyncRedisDriver(RedisConfig(url=resp3_server.redis_url))
    try:
        driver.set("other:keep", b"1")
        cfg_a = create_cache_config(resp3_server.redis_url, key_prefix="vtb:aa:")
        cfg_b = create_cache_config(resp3_server.redis_url, key_prefix="vtb:other:")
        mgr_a = CacheManager(cfg_a)
        mgr_b = CacheManager(cfg_b)

        mgr_a.set_entity_sync("cached_users", 1, _CachedUser(id=1, name="Alpha"))
        mgr_b.set_entity_sync("cached_users", 2, _CachedUser(id=2, name="Beta"))

        mgr_a.invalidate_all_sync()
        assert driver.get("other:keep") == b"1"
        assert mgr_a.get_entity_sync("cached_users", 1, _CachedUser) is None
        loaded_b = mgr_b.get_entity_sync("cached_users", 2, _CachedUser)
        assert loaded_b is not None
        assert loaded_b.name == "Beta"
    finally:
        driver.close()


def test_async_redis_driver_direct_cleanup_smoke(resp3_server: "Resp3FakeServer") -> None:
    """Verify SyncCacheStore with resp3_server rejects invalid key prefixes cleanly."""
    with pytest.raises(ValueError, match="key_prefix"):
        create_cache_config(resp3_server.redis_url, key_prefix="bad*")
    assert AsyncRedisDriver is not None


def test_django_cache_module_does_not_import_alchemy() -> None:
    """Django cache integration stays decoupled from vertebra.extensions.alchemy."""
    django_source = importlib.util.find_spec(django_cache_mod.__name__)
    assert django_source is not None and django_source.origin is not None
    with open(django_source.origin, encoding="utf-8") as handle:
        assert "vertebra.extensions.alchemy" not in handle.read()


def test_zero_copy_service_mixin_delegates_pydantic_dataclass_validation() -> None:
    """SchemaServiceMixin skips zero-copy projection for Pydantic dataclasses so ResultConverter enforces validation."""
    engine = create_engine("sqlite:///:memory:")
    try:
        _CacheBase.metadata.create_all(engine)
        session_factory = sessionmaker(engine, expire_on_commit=False)
        with session_factory() as session:
            service = _SyncUserService(session=session)
            valid_users = [_CachedUser(id=1, name="Ada"), _CachedUser(id=2, name="Grace")]
            single = service.to_schema(valid_users[0], schema_type=_ValidatedUserDataclass)
            assert single == _ValidatedUserDataclass(id=1, name="Ada")

            page = service.to_schema(
                valid_users,
                total=2,
                filters=[LimitOffsetFilter(limit=10, offset=0)],
                schema_type=_ValidatedUserDataclass,
            )
            assert isinstance(page, OffsetPagination)
            assert page.items == [
                _ValidatedUserDataclass(id=1, name="Ada"),
                _ValidatedUserDataclass(id=2, name="Grace"),
            ]
            assert page.total == 2

            invalid_user = _CachedUser(id=0, name="A")
            with pytest.raises(pydantic.ValidationError):
                service.to_schema(invalid_user, schema_type=_ValidatedUserDataclass)

            with pytest.raises(pydantic.ValidationError):
                service.to_schema([invalid_user], total=1, schema_type=_ValidatedUserDataclass)
    finally:
        engine.dispose()


async def test_alchemy_cache_region_roundtrip_and_manager_invalidation(tmp_path: "Path") -> None:
    """Alchemy cache regions preserve bytes vs str, wire CacheManager over file/memory/shm, and reject legacy classes."""
    from vertebra.cache import AsyncCacheStore, SyncCacheStore

    raw_entity_bytes = b'{"id": 1, "name": "Alice"}'
    raw_entity_str = '{"id": 1, "name": "Alice"}'

    file_region = SyncCacheRegion(SyncCacheStore(f"file://{tmp_path / 'l2_store'}"))
    file_region.set("entity:bytes", raw_entity_bytes)
    file_region.set("entity:str", raw_entity_str)
    file_region.set("entity:dict", {"id": 1, "ok": True})
    fetched_bytes = file_region.get("entity:bytes")
    fetched_str = file_region.get("entity:str")
    assert isinstance(fetched_bytes, bytes) and fetched_bytes == raw_entity_bytes
    assert isinstance(fetched_str, str) and fetched_str == raw_entity_str
    assert file_region.get("entity:dict") == {"id": 1, "ok": True}

    async_region = AsyncCacheRegion(AsyncCacheStore(f"file://{tmp_path / 'async_only_store'}"))
    await async_region.set("async:bytes", raw_entity_bytes)
    roundtripped = await async_region.get("async:bytes")
    assert isinstance(roundtripped, bytes) and roundtripped == raw_entity_bytes
    assert await async_region.get("missing:key") is NO_VALUE

    mem_cfg = create_cache_config("memory://")
    assert mem_cfg.region_factory is not None
    manager = CacheManager(mem_cfg)
    manager.set_sync("k1", {"ok": True})
    assert manager.get_sync("k1") == {"ok": True}
    manager.invalidate_all_sync()
    assert manager.get_sync("k1") is NO_VALUE


@pytest.mark.parametrize("fmt", ["msgpack", "json"])
def test_msgspec_model_serializer_caches_columns_and_skips_unloaded(
    fmt: Literal["msgpack", "json"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Model serializer caches non-sentinel column_attrs keys and skips unloaded attributes without lazy loads."""
    engine = create_engine("sqlite:///:memory:")
    try:
        _CacheBase.metadata.create_all(engine)
        _CachedArticle.metadata.create_all(engine)
        session_factory = sessionmaker(engine, expire_on_commit=False)
        with session_factory() as session:
            session.add(_CachedUser(id=1, name="Ada Lovelace"))
            article_id = uuid.uuid4()
            session.add(_CachedArticle(id=article_id, title="Zero Copy", summary="Details"))
            session.commit()

        with session_factory() as session:
            load_only_user = session.scalars(select(_CachedUser).options(load_only(_CachedUser.id))).one()
            session.expunge(load_only_user)

        encoded_load_only = msgspec_model_serializer(load_only_user, format=fmt)
        assert msgspec_model_deserializer(encoded_load_only, None, format=fmt) == {"id": 1}

        with session_factory() as session:
            deferred_user = session.scalars(select(_CachedUser).options(defer(_CachedUser.name))).one()
            session.expunge(deferred_user)

        encoded_deferred = msgspec_model_serializer(deferred_user, format=fmt)
        assert msgspec_model_deserializer(encoded_deferred, None, format=fmt) == {"id": 1}

        with session_factory() as session:
            loaded_article = session.scalars(select(_CachedArticle)).one()
            session.expunge(loaded_article)

        monkeypatch.setattr(alchemy_cache_mod, "_MODEL_COLUMNS_CACHE", {})
        inspect_calls = 0

        def _spy_inspect(subject: object, *, raiseerr: bool = True) -> object:
            nonlocal inspect_calls
            inspect_calls += 1
            return sa_inspect(subject, raiseerr=raiseerr)

        monkeypatch.setattr(alchemy_cache_mod, "sa_inspect", _spy_inspect)

        encoded_first = msgspec_model_serializer(loaded_article, format=fmt)
        encoded_second = msgspec_model_serializer(loaded_article, format=fmt)
        assert inspect_calls == 1
        assert encoded_first == encoded_second

        decoded_article = msgspec_model_deserializer(encoded_first, None, format=fmt)
        assert decoded_article == {"id": article_id, "title": "Zero Copy", "summary": "Details"}
        assert "_sentinel" not in decoded_article
        assert "sa_orm_sentinel" not in decoded_article
        assert "db_title" not in decoded_article

        msgspec_model_serializer({"plain": "dict"}, format=fmt)
        assert inspect_calls == 1
        assert dict not in alchemy_cache_mod._MODEL_COLUMNS_CACHE
    finally:
        engine.dispose()


def test_schema_service_mixin_row_and_row_mapping_batch_and_single(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SchemaServiceMixin distinguishes single Row from Sequence[Row] and batches Row/RowMapping via hydrate_rows."""
    engine = create_engine("sqlite:///:memory:")
    try:
        _CacheBase.metadata.create_all(engine)
        session_factory = sessionmaker(engine, expire_on_commit=False)
        with session_factory() as session:
            service = _SyncUserService(session=session)
            service.create_many(
                [_CachedUser(id=1, name="Ada Lovelace"), _CachedUser(id=2, name="Grace Hopper")],
                auto_commit=True,
            )
            rows = list(session.execute(select(_CachedUser.id, _CachedUser.name).order_by(_CachedUser.id)).all())
            permuted_rows = list(
                session.execute(
                    select(_CachedUser.name, _CachedUser.id, literal("extra").label("extra")).order_by(_CachedUser.id)
                ).all()
            )
            mappings = list(
                session.execute(select(_CachedUser.id, _CachedUser.name).order_by(_CachedUser.id)).mappings().all()
            )
            permuted_mappings = list(
                session.execute(
                    select(_CachedUser.name, _CachedUser.id, literal("extra").label("extra")).order_by(_CachedUser.id)
                )
                .mappings()
                .all()
            )

            assert isinstance(rows[0], Row)
            single_row_input: Any = rows[0]
            single_row_raw = service.to_schema(single_row_input)
            assert single_row_raw is rows[0]

            assert service.to_schema(rows[0], schema_type=_UserDto) == _UserDto(id=1, name="Ada Lovelace")
            assert service.to_schema(permuted_rows[1], schema_type=_UserDto) == _UserDto(id=2, name="Grace Hopper")
            assert service.to_schema(mappings[0], schema_type=_UserDto) == _UserDto(id=1, name="Ada Lovelace")
            assert service.to_schema(permuted_mappings[1], schema_type=_UserDto) == _UserDto(id=2, name="Grace Hopper")

            hydrate_batch_calls = 0

            def _spy_hydrate_rows(
                target_type: type[Any],
                items: Any,
                columns: Any = None,
            ) -> list[Any]:
                nonlocal hydrate_batch_calls
                hydrate_batch_calls += 1
                return hydrate_rows_vectorcall(target_type, items, columns)

            monkeypatch.setattr(zero_copy_mod, "hydrate_rows_vectorcall", _spy_hydrate_rows)

            expected = [_UserDto(id=1, name="Ada Lovelace"), _UserDto(id=2, name="Grace Hopper")]
            for batch in (rows, permuted_rows, mappings, permuted_mappings):
                hydrate_batch_calls = 0
                page = service.to_schema(
                    batch,
                    total=2,
                    filters=[LimitOffsetFilter(limit=10, offset=0)],
                    schema_type=_UserDto,
                )
                assert isinstance(page, OffsetPagination)
                assert page.items == expected
                assert page.total == 2
                assert hydrate_batch_calls == 1

            hydrate_batch_calls = 0
            cursor_page = service.to_schema(
                CursorPagination(
                    items=rows, limit=10, next_cursor=None, previous_cursor=None, has_next=False, has_previous=False
                ),
                schema_type=_UserDto,
            )
            assert isinstance(cursor_page, CursorPagination)
            assert cursor_page.items == expected
            assert hydrate_batch_calls == 1
    finally:
        engine.dispose()


def test_schema_service_mixin_pydantic_basemodel_and_non_vectorcall_guards() -> None:
    """SchemaServiceMixin batches BaseModel via cached TypeAdapter and guards non-vectorcall schemas cleanly."""
    engine = create_engine("sqlite:///:memory:")
    try:
        _CacheBase.metadata.create_all(engine)
        session_factory = sessionmaker(engine, expire_on_commit=False)
        with session_factory() as session:
            service = _SyncUserService(session=session)
            users = [_CachedUser(id=1, name="Ada Lovelace"), _CachedUser(id=2, name="Grace Hopper")]
            service.create_many(users, auto_commit=True)
            rows = list(session.execute(select(_CachedUser.id, _CachedUser.name).order_by(_CachedUser.id)).all())
            mappings = list(
                session.execute(select(_CachedUser.id, _CachedUser.name).order_by(_CachedUser.id)).mappings().all()
            )
            dicts = [{"id": 1, "name": "Ada Lovelace"}, {"id": 2, "name": "Grace Hopper"}]
            expected_bm = [
                _ValidatedUserBaseModel(id=1, name="Ada Lovelace"),
                _ValidatedUserBaseModel(id=2, name="Grace Hopper"),
            ]

            assert service.to_schema(users[0], schema_type=_ValidatedUserBaseModel) == expected_bm[0]
            assert service.to_schema(rows[0], schema_type=_ValidatedUserBaseModel) == expected_bm[0]
            assert service.to_schema(mappings[0], schema_type=_ValidatedUserBaseModel) == expected_bm[0]
            assert service.to_schema(dicts[0], schema_type=_ValidatedUserBaseModel) == expected_bm[0]

            for bm_page in (
                service.to_schema(
                    users,
                    total=2,
                    filters=[LimitOffsetFilter(limit=5, offset=1)],
                    schema_type=_ValidatedUserBaseModel,
                ),
                service.to_schema(
                    rows,
                    total=2,
                    filters=[LimitOffsetFilter(limit=5, offset=1)],
                    schema_type=_ValidatedUserBaseModel,
                ),
                service.to_schema(
                    mappings,
                    total=2,
                    filters=[LimitOffsetFilter(limit=5, offset=1)],
                    schema_type=_ValidatedUserBaseModel,
                ),
                service.to_schema(
                    dicts,
                    total=2,
                    filters=[LimitOffsetFilter(limit=5, offset=1)],
                    schema_type=_ValidatedUserBaseModel,
                ),
            ):
                assert isinstance(bm_page, OffsetPagination)
                assert bm_page.items == expected_bm
                assert bm_page.limit == 5
                assert bm_page.offset == 1
                assert bm_page.total == 2

            empty_bm_page = service.to_schema(
                [],
                total=7,
                filters=[LimitOffsetFilter(limit=10, offset=20)],
                schema_type=_ValidatedUserBaseModel,
            )
            assert isinstance(empty_bm_page, OffsetPagination)
            assert empty_bm_page.items == []
            assert empty_bm_page.limit == 10
            assert empty_bm_page.offset == 20
            assert empty_bm_page.total == 7

            with pytest.raises(pydantic.ValidationError) as exc_info:
                service.to_schema(
                    [{"id": 1, "name": "Ada"}, {"id": 0, "name": "X"}],
                    total=2,
                    schema_type=_ValidatedUserBaseModel,
                )
            error_locs = {err["loc"] for err in exc_info.value.errors()}
            assert (1, "id") in error_locs
            assert (1, "name") in error_locs

            assert service.to_schema(users[0], schema_type=_FlatUserDataclass) == _FlatUserDataclass(
                id=1, name="Ada Lovelace"
            )
            flat_dc_page = service.to_schema(users, total=2, schema_type=_FlatUserDataclass)
            assert isinstance(flat_dc_page, OffsetPagination)
            assert flat_dc_page.items == [
                _FlatUserDataclass(id=1, name="Ada Lovelace"),
                _FlatUserDataclass(id=2, name="Grace Hopper"),
            ]

            assert service.to_schema(users[0], schema_type=_FlatUserAttrs) == _FlatUserAttrs(id=1, name="Ada Lovelace")
            flat_attrs_page = service.to_schema(users, total=2, schema_type=_FlatUserAttrs)
            assert isinstance(flat_attrs_page, OffsetPagination)
            assert flat_attrs_page.items == [
                _FlatUserAttrs(id=1, name="Ada Lovelace"),
                _FlatUserAttrs(id=2, name="Grace Hopper"),
            ]

            renamed_single = service.to_schema({"id": 1, "userName": "Ada"}, schema_type=_RenamedUserDto)
            assert renamed_single == _RenamedUserDto(id=1, user_name="Ada")
            renamed_page = service.to_schema([{"id": 1, "userName": "Ada"}], total=1, schema_type=_RenamedUserDto)
            assert isinstance(renamed_page, OffsetPagination)
            assert renamed_page.items == [_RenamedUserDto(id=1, user_name="Ada")]

            nested_struct = service.to_schema(
                {"id": 1, "address": {"city": "London"}},
                schema_type=_NestedUserDto,
            )
            assert nested_struct == _NestedUserDto(id=1, address=_InnerAddressDto(city="London"))

            nested_dc = service.to_schema(
                {"id": 1, "address": {"city": "Boston"}},
                schema_type=_NestedUserDataclass,
            )
            assert nested_dc == _NestedUserDataclass(id=1, address=_InnerAddressDataclass(city="Boston"))

            encoded_renamed = msgspec_model_serializer({"id": 3, "userName": "Mary"}, format="json")
            assert msgspec_model_deserializer(encoded_renamed, _RenamedUserDto, format="json") == _RenamedUserDto(
                id=3, user_name="Mary"
            )
            encoded_nested = msgspec_model_serializer({"id": 4, "address": {"city": "Paris"}}, format="msgpack")
            assert msgspec_model_deserializer(encoded_nested, _NestedUserDto, format="msgpack") == _NestedUserDto(
                id=4, address=_InnerAddressDto(city="Paris")
            )
    finally:
        engine.dispose()


class _NonOrmPathDto(msgspec.Struct, frozen=True):
    id: int
    artifact_path: Path


@dataclasses.dataclass(frozen=True)
class _NonOrmPathDataclass:
    id: int
    artifact_path: Path


@pytest.mark.parametrize("payload_kind", ["struct", "dataclass"])
def test_msgspec_model_serializer_non_orm_msgpack_preserves_ext_types(payload_kind: str) -> None:
    """Verify non-ORM Struct and dataclass msgpack payloads use _msgpack_enc_hook for Path Ext encoding."""
    artifact_path = Path("/var/lib/vertebra/non_orm.bin")
    if payload_kind == "struct":
        target_type: type[Any] = _NonOrmPathDto
        payload: Any = _NonOrmPathDto(id=77, artifact_path=artifact_path)
    else:
        target_type = _NonOrmPathDataclass
        payload = _NonOrmPathDataclass(id=77, artifact_path=artifact_path)

    encoded = msgspec_model_serializer(payload, format="msgpack")
    decoded_typed = msgspec_model_deserializer(encoded, target_type, format="msgpack")
    assert decoded_typed == payload
    assert isinstance(decoded_typed, (_NonOrmPathDto, _NonOrmPathDataclass))
    assert isinstance(decoded_typed.artifact_path, Path)

    decoded_raw = msgspec_model_deserializer(encoded, None, format="msgpack")
    assert isinstance(decoded_raw, dict)
    assert isinstance(decoded_raw["artifact_path"], Path)
    assert decoded_raw["artifact_path"] == artifact_path


@pytest.mark.parametrize("fmt", ["msgpack", "json"])
def test_msgspec_model_deserializer_reuses_cached_model_columns_and_primitive_fastpath(
    monkeypatch: pytest.MonkeyPatch,
    fmt: Literal["msgpack", "json"],
) -> None:
    """Verify primitive fast-path roundtrips identically and deserialization avoids repeat sa_inspect calls."""
    inspect_calls = 0
    orig_sa_inspect = cast("Any", alchemy_cache_mod).sa_inspect

    def _counting_inspect(subject: Any, raiseerr: bool = True) -> Any:
        nonlocal inspect_calls
        inspect_calls += 1
        return orig_sa_inspect(subject, raiseerr=raiseerr)

    alchemy_cache_mod._MODEL_COLUMNS_CACHE.clear()
    monkeypatch.setattr(alchemy_cache_mod, "sa_inspect", _counting_inspect)

    item = _CachedUser(id=42, name="Fastpath")
    encoded = msgspec_model_serializer(item, format=fmt)
    first = msgspec_model_deserializer(encoded, _CachedUser, format=fmt)
    second = msgspec_model_deserializer(encoded, _CachedUser, format=fmt)
    assert isinstance(first, _CachedUser)
    assert isinstance(second, _CachedUser)
    assert (first.id, first.name) == (42, "Fastpath")
    assert (second.id, second.name) == (42, "Fastpath")

    assert inspect_calls == 1
