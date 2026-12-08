"""Unit tests for SyncMongoDBDriver and AsyncMongoDBDriver lifecycle, BSON helpers, queries, and overloads."""

from __future__ import annotations

import importlib
import sys
import types
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Literal, assert_type, cast

import pytest

from vertebra._vertebra import DataError, InterfaceError
from vertebra.db.adapters.mongodb._async import AsyncMongoDBDriver
from vertebra.db.adapters.mongodb._base import _MongoDBDriverBase
from vertebra.db.adapters.mongodb._sync import SyncMongoDBDriver
from vertebra.db.adapters.mongodb.config import MongoDBConfig
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver import AsyncDatabaseDriver, SyncDatabaseDriver
from vertebra.typing import ImproperConfigurationError, MissingDependencyError, reset_dependency_cache
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vertebra._mongodb import (
        AsyncMongoDBCursor,
        AsyncMongoDBRawCursor,
        SyncMongoDBCursor,
        SyncMongoDBRawCursor,
    )


def _make_driver(mode: Literal["sync", "async"], config: MongoDBConfig | None = None) -> Any:
    """Construct a synchronous or asynchronous MongoDB driver for parametrized tests."""
    if mode == "sync":
        return SyncMongoDBDriver(config)
    return AsyncMongoDBDriver(config)


async def _call_driver(mode: Literal["sync", "async"], result: Any) -> Any:
    """Await a driver result when running in async mode, or return it directly in sync mode."""
    if mode == "async":
        return await result
    return result


class _FakeInt32:
    """Minimal Int32 stand-in when the native wheel is not yet compiled."""

    __slots__ = ("value",)

    def __init__(self, value: int) -> None:
        self.value = value


class _FakeInt64:
    """Minimal Int64 stand-in when the native wheel is not yet compiled."""

    __slots__ = ("value",)

    def __init__(self, value: int) -> None:
        self.value = value


def _build_stub_bson_module() -> types.ModuleType:
    """Build a thread-safe in-memory stub mimicking vertebra._mongodb BSON helpers."""
    mod = types.ModuleType("vertebra._mongodb")
    calls: list[dict[str, Any]] = []

    def _encode_bson(doc: Mapping[str, Any]) -> bytes:
        return encode_json_bytes(dict(doc))

    def _decode_bson(
        data: bytes,
        preserve_int_types: bool = False,
        preserve_binary: bool = False,
        uuid_representation: str = "standard",
    ) -> dict[str, Any]:
        calls.append(
            {
                "preserve_int_types": preserve_int_types,
                "preserve_binary": preserve_binary,
                "uuid_representation": uuid_representation,
            }
        )
        decoded = cast("dict[str, Any]", decode_json(data))
        if preserve_int_types:
            wrapped: dict[str, Any] = {}
            for key, val in decoded.items():
                if isinstance(val, int) and not isinstance(val, bool):
                    wrapped[key] = _FakeInt32(val) if -(2**31) <= val <= (2**31 - 1) else _FakeInt64(val)
                else:
                    wrapped[key] = val
            return wrapped
        return decoded

    def _bson_size(doc: Mapping[str, Any]) -> int:
        return len(_encode_bson(doc))

    mod.__dict__.update(
        {
            "Int32": _FakeInt32,
            "Int64": _FakeInt64,
            "encode_bson": _encode_bson,
            "decode_bson": _decode_bson,
            "bson_size": _bson_size,
            "decode_calls": calls,
        }
    )
    return mod


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_driver_is_non_sql_and_sets_dialect_tag(mode: Literal["sync", "async"]) -> None:
    """MongoDB drivers inherit _MongoDBDriverBase without SQL base classes and expose dialect tag 14."""
    driver = _make_driver(mode, MongoDBConfig())
    assert isinstance(driver, _MongoDBDriverBase)
    assert not isinstance(driver, SyncDatabaseDriver)
    assert not isinstance(driver, AsyncDatabaseDriver)
    assert driver.dialect == "mongodb"
    assert driver.dialect_tag == 14
    assert driver.closed is False
    assert callable(_assert_cursor_overload_narrowing)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_raises_missing_dependency_when_wheel_absent(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing vertebra._mongodb wheel raises MissingDependencyError naming vertebra-core[mongodb]."""
    monkeypatch.setitem(sys.modules, "vertebra._mongodb", None)
    reset_dependency_cache("vertebra._mongodb")
    driver = _make_driver(mode, MongoDBConfig())
    try:
        with pytest.raises(MissingDependencyError, match=r"vertebra-core\[mongodb\]"):
            await _call_driver(mode, driver.ping())
    finally:
        reset_dependency_cache("vertebra._mongodb")


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_lifecycle_close_and_context_manager(mode: Literal["sync", "async"]) -> None:
    """Driver construction requires no network, context exit closes idempotently, and closed calls raise InterfaceError."""
    driver = _make_driver(mode, MongoDBConfig())
    assert not driver.closed

    if mode == "sync":
        with driver as active:
            assert active is driver
            assert not active.closed
        assert driver.closed
        driver.close()
        assert driver.closed
    else:
        async with driver as active:
            assert active is driver
            assert not active.closed
        assert driver.closed
        await driver.close()
        assert driver.closed

    with pytest.raises(InterfaceError):
        await _call_driver(mode, driver.ping())
    with pytest.raises(InterfaceError):
        await _call_driver(mode, driver.run_command({"ping": 1}))


@pytest.mark.anyio
async def test_async_driver_aclose_and_context_manager() -> None:
    """AsyncMongoDBDriver closes on async with exit, allows repeated aclose(), and rejects subsequent calls."""
    driver = AsyncMongoDBDriver(MongoDBConfig())
    async with driver as active:
        assert active is driver
        assert not active.closed
    assert driver.closed

    await driver.aclose()
    await driver.aclose()
    assert driver.closed

    with pytest.raises(InterfaceError):
        await driver.ping()


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_driver_bson_helpers_respect_config_flags(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """BSON helpers forward preserve_int_types, preserve_binary, and uuid_representation from config."""
    try:
        native_mod: Any = importlib.import_module("vertebra._mongodb")
        int32_cls = native_mod.Int32
        int64_cls = native_mod.Int64
        stub_calls: list[dict[str, Any]] | None = None
    except ImportError:
        native_mod = _build_stub_bson_module()
        int32_cls = native_mod.Int32
        int64_cls = native_mod.Int64
        stub_calls = native_mod.decode_calls
        monkeypatch.setitem(sys.modules, "vertebra._mongodb", native_mod)
        reset_dependency_cache("vertebra._mongodb")

    try:
        cfg = MongoDBConfig(
            preserve_int_types=True,
            preserve_binary=True,
            uuid_representation="unspecified",
        )
        driver = _make_driver(mode, cfg)
        payload = {"small": 7, "big": 2**40}
        encoded = driver.encode_bson(payload)
        assert driver.bson_size(payload) == len(encoded)
        decoded = driver.decode_bson(encoded)
        assert isinstance(decoded["small"], int32_cls)
        assert isinstance(decoded["big"], int64_cls)
        if stub_calls is not None:
            assert stub_calls[-1] == {
                "preserve_int_types": True,
                "preserve_binary": True,
                "uuid_representation": "unspecified",
            }
    finally:
        reset_dependency_cache("vertebra._mongodb")


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_driver_bson_helpers_threaded(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent threads safely round-trip encode_bson, decode_bson, and bson_size."""
    injected = False
    try:
        importlib.import_module("vertebra._mongodb")
    except ImportError:
        stub_mod = _build_stub_bson_module()
        monkeypatch.setitem(sys.modules, "vertebra._mongodb", stub_mod)
        reset_dependency_cache("vertebra._mongodb")
        injected = True

    try:
        driver = _make_driver(mode, MongoDBConfig())

        def _roundtrip(idx: int) -> tuple[int, dict[str, Any]]:
            doc = {"idx": idx, "label": f"item-{idx}"}
            raw = driver.encode_bson(doc)
            size = driver.bson_size(doc)
            assert size == len(raw)
            return idx, driver.decode_bson(raw)

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(_roundtrip, range(24)))

        assert [(idx, decoded["idx"], decoded["label"]) for idx, decoded in results] == [
            (i, i, f"item-{i}") for i in range(24)
        ]
    finally:
        if injected:
            reset_dependency_cache("vertebra._mongodb")


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_rejects_malformed_raw_command(mode: Literal["sync", "async"]) -> None:
    """run_raw_command rejects truncated or malformed BSON frames with DataError without network I/O."""
    driver = _make_driver(mode, MongoDBConfig())
    with pytest.raises(DataError):
        await _call_driver(mode, driver.run_raw_command(b"\x01\x02"))


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_query_empty_collection_raises(mode: Literal["sync", "async"]) -> None:
    """find, aggregate, find_arrow, and aggregate_arrow reject empty collection names with ImproperConfigurationError."""
    driver = _make_driver(mode, MongoDBConfig())
    with pytest.raises(ImproperConfigurationError):
        await _call_driver(mode, driver.find(""))
    with pytest.raises(ImproperConfigurationError):
        await _call_driver(mode, driver.aggregate("", []))
    with pytest.raises(ImproperConfigurationError):
        await _call_driver(mode, driver.find_arrow(""))
    with pytest.raises(ImproperConfigurationError):
        await _call_driver(mode, driver.aggregate_arrow("", []))


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_query_methods_closed_raise_interface_error(mode: Literal["sync", "async"]) -> None:
    """find, aggregate, find_arrow, and aggregate_arrow raise InterfaceError on closed drivers."""
    driver = _make_driver(mode, MongoDBConfig())
    if mode == "sync":
        driver.close()
    else:
        await driver.aclose()

    with pytest.raises(InterfaceError):
        await _call_driver(mode, driver.find("items"))
    with pytest.raises(InterfaceError):
        await _call_driver(mode, driver.aggregate("items", []))
    with pytest.raises(InterfaceError):
        await _call_driver(mode, driver.find_arrow("items"))
    with pytest.raises(InterfaceError):
        await _call_driver(mode, driver.aggregate_arrow("items", []))


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_arrow_bad_schema_raises(mode: Literal["sync", "async"]) -> None:
    """find_arrow and aggregate_arrow reject malformed schemas with ImproperConfigurationError."""
    driver = _make_driver(mode, MongoDBConfig())
    bad_schema: Any = [("a", 1)]
    with pytest.raises(ImproperConfigurationError):
        await _call_driver(mode, driver.find_arrow("c", schema=bad_schema))
    with pytest.raises(ImproperConfigurationError):
        await _call_driver(mode, driver.aggregate_arrow("c", [], schema=bad_schema))


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_driver_arrow_wraps_native_cursor(mode: Literal["sync", "async"]) -> None:
    """find_arrow and aggregate_arrow wrap native cursors into vertebra.db.arrow.ArrowCursor."""
    sentinel = object()

    class _FakeArrowClient:
        def find_arrow(self, *_args: Any, **_kwargs: Any) -> Any:
            return sentinel

        def aggregate_arrow(self, *_args: Any, **_kwargs: Any) -> Any:
            return sentinel

    class _FakeAsyncArrowClient:
        async def find_arrow(self, *_args: Any, **_kwargs: Any) -> Any:
            return sentinel

        async def aggregate_arrow(self, *_args: Any, **_kwargs: Any) -> Any:
            return sentinel

    driver = _make_driver(mode, MongoDBConfig())
    driver._client = _FakeArrowClient() if mode == "sync" else _FakeAsyncArrowClient()

    find_cur = await _call_driver(mode, driver.find_arrow("items"))
    agg_cur = await _call_driver(mode, driver.aggregate_arrow("items", []))
    assert isinstance(find_cur, ArrowCursor)
    assert isinstance(agg_cur, ArrowCursor)


async def _assert_cursor_overload_narrowing(
    sync_driver: SyncMongoDBDriver,
    async_driver: AsyncMongoDBDriver,
) -> None:
    """Static type-checker verification that raw=True/False overloads narrow cursor types."""
    assert_type(sync_driver.run_cursor_command({"listCollections": 1}), SyncMongoDBCursor)
    assert_type(sync_driver.run_cursor_command({"listCollections": 1}, raw=False), SyncMongoDBCursor)
    assert_type(sync_driver.run_cursor_command({"listCollections": 1}, raw=True), SyncMongoDBRawCursor)

    assert_type(sync_driver.find("users"), SyncMongoDBCursor)
    assert_type(sync_driver.find("users", raw=False), SyncMongoDBCursor)
    assert_type(sync_driver.find("users", raw=True), SyncMongoDBRawCursor)

    assert_type(sync_driver.aggregate("users", []), SyncMongoDBCursor)
    assert_type(sync_driver.aggregate(None, [], raw=False), SyncMongoDBCursor)
    assert_type(sync_driver.aggregate("users", [], raw=True), SyncMongoDBRawCursor)

    assert_type(await async_driver.run_cursor_command({"listCollections": 1}), AsyncMongoDBCursor)
    assert_type(await async_driver.run_cursor_command({"listCollections": 1}, raw=False), AsyncMongoDBCursor)
    assert_type(await async_driver.run_cursor_command({"listCollections": 1}, raw=True), AsyncMongoDBRawCursor)

    assert_type(await async_driver.find("users"), AsyncMongoDBCursor)
    assert_type(await async_driver.find("users", raw=False), AsyncMongoDBCursor)
    assert_type(await async_driver.find("users", raw=True), AsyncMongoDBRawCursor)

    assert_type(await async_driver.aggregate("users", []), AsyncMongoDBCursor)
    assert_type(await async_driver.aggregate(None, [], raw=False), AsyncMongoDBCursor)
    assert_type(await async_driver.aggregate("users", [], raw=True), AsyncMongoDBRawCursor)
