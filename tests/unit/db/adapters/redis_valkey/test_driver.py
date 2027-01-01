"""Unit tests for native RESP3 wire parser, pooled Redis/Valkey drivers, stores, auth, TLS, and Sentinel."""

import asyncio
import collections
import contextlib
import functools
import hashlib
import importlib
import os
import socket
import threading
import time
from collections.abc import Callable, Sequence
from datetime import timedelta
from typing import Any, Literal, cast

import pytest

import vertebra.db.adapters.redis as redis_pkg
import vertebra.db.adapters.redis._native as native_redis
import vertebra.db.adapters.redis.core as redis_core_mod
import vertebra.db.adapters.redis.driver as redis_async_mod
import vertebra.db.adapters.redis.driver as redis_driver_barrel
import vertebra.db.adapters.redis.driver as redis_sync_mod
import vertebra.db.adapters.redis.notify as redis_notify_mod
import vertebra.db.adapters.valkey as valkey_pkg
import vertebra.db.adapters.valkey._native as native_valkey
import vertebra.db.adapters.valkey.core as valkey_core_mod
import vertebra.db.adapters.valkey.driver as valkey_async_mod
import vertebra.db.adapters.valkey.driver as valkey_driver_mod
import vertebra.db.adapters.valkey.driver as valkey_sync_mod
from tests._support import settle
from tests._support.broker import AsyncRecordingBroker, RecordingBroker
from tests._support.resp_server import Resp3FakeServer
from tests._support.resp_server import resp3_server as resp3_server
from vertebra.db import DatabaseError, DatabaseRegistry, ProgrammingError
from vertebra.db.adapters.redis import (
    AsyncRedisDriver,
    RedisConfig,
    SyncRedisDriver,
)
from vertebra.db.adapters.redis.notify import (
    AsyncRedisNotificationSource,
    RedisNotifyConfig,
)
from vertebra.db.adapters.valkey import (
    AsyncValkeyDriver,
    RESP3Error,
    RESP3Parser,
    SyncValkeyDriver,
    ValkeyConfig,
)
from vertebra.db.cloud import AZURE_REDIS_SCOPE, AzureEntraTokenProvider
from vertebra.db.driver import CommonDriverMixin
from vertebra.db.driver import RESP3Error as DriverRESP3Error
from vertebra.db.driver.resp import BaseRESPConfig
from vertebra.db.driver.resp import ClusterRedirect as SharedClusterRedirect
from vertebra.db.driver.resp import RESP3Error as SharedRESP3Error
from vertebra.extensions.litestar.store import MemoryStore
from vertebra.extensions.starlette import CacheStore
from vertebra.framework.stores import KeyValueStore
from vertebra.typing import (
    ImproperConfigurationError,
    VertebraError,
)
from vertebra.utils.concurrency import checkpoint


class _FakeValkeyClientConfig:
    """Fake native ``ValkeyClientConfig`` capturing keyword arguments and URL."""

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.url: str = kwargs["url"]


class _FakeRedisClient:
    """Fake native ``SyncRedisClient`` recording construction, command execution, and close state."""

    def __init__(self, *, _module: "_FakeRedisModule | None" = None, **kwargs: Any) -> None:
        self._module = _module
        self.kwargs = kwargs
        self.url: str = kwargs.get("url", "")
        self.closed = False
        if _module is not None:
            _module.constructed_clients.append(self)

    def execute_command(self, cmd: Any) -> Any:
        """Record a probe command and delegate to the module's configured handler."""
        if self._module is not None:
            self._module.probe_clients.append(self)
            if self._module.on_execute is not None:
                return self._module.on_execute(self, cmd)
        return None

    def close(self) -> None:
        """Mark the fake client closed."""
        self.closed = True


class _FakeAsyncRedisClient(_FakeRedisClient):
    """Fake native ``AsyncRedisClient`` supporting async command execution and reconnect."""

    def __init__(
        self,
        *,
        _module: "_FakeRedisModule | None" = None,
        reconnected_passwords: list[str | None] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(_module=_module, **kwargs)
        self.reconnected_passwords = reconnected_passwords if reconnected_passwords is not None else []

    async def execute_command(self, cmd: Any) -> Any:
        """Execute a probe command asynchronously."""
        return super().execute_command(cmd)

    async def reconnect(self, password: str | None = None) -> None:
        """Yield once and record the rotated password passed to reconnect."""
        await asyncio.sleep(0)
        self.reconnected_passwords.append(password)


class _FakeRedisModule:
    """Fake native ``vertebra.db.adapters.redis._native`` module binding sync and async clients to per-test state."""

    def __init__(
        self,
        *,
        on_execute: Callable[[_FakeRedisClient, Any], Any] | None = None,
    ) -> None:
        self.constructed_clients: list[Any] = []
        self.probe_clients: list[Any] = []
        self.on_execute = on_execute
        self.SyncRedisClient = functools.partial(_FakeRedisClient, _module=self)
        self.AsyncRedisClient = functools.partial(_FakeAsyncRedisClient, _module=self)


class _FakeValkeyClient:
    """Fake native ``SyncValkeyClient`` validating ``ValkeyClientConfig`` and recording commands."""

    def __init__(self, cfg: Any, *, _module: "_FakeValkeyModule | None" = None) -> None:
        if not isinstance(cfg, _FakeValkeyClientConfig):
            msg = f"Expected ValkeyClientConfig, got {type(cfg).__name__}"
            raise TypeError(msg)
        self._module = _module
        self.cfg = cfg
        self.url: str = cfg.url
        self.closed = False
        if _module is not None:
            _module.constructed_clients.append(self)

    def execute_command(self, *parts: Any) -> Any:
        """Record a probe command and delegate to the module's configured handler."""
        if self._module is not None:
            self._module.probe_clients.append(self)
            if self._module.on_execute is not None:
                return self._module.on_execute(self, parts)
        return None

    def close(self) -> None:
        """Mark the fake client closed."""
        self.closed = True


class _FakeAsyncValkeyClient:
    """Fake native ``AsyncValkeyClient`` validating ``ValkeyClientConfig`` and recording async commands."""

    def __init__(self, cfg: Any, *, _module: "_FakeValkeyModule | None" = None) -> None:
        if not isinstance(cfg, _FakeValkeyClientConfig):
            msg = f"Expected ValkeyClientConfig, got {type(cfg).__name__}"
            raise TypeError(msg)
        self._module = _module
        self.cfg = cfg
        self.url: str = cfg.url
        self.closed = False
        if _module is not None:
            _module.constructed_clients.append(self)

    async def execute_command(self, *parts: Any) -> Any:
        """Record a probe command asynchronously and delegate to the module's configured handler."""
        if self._module is not None:
            self._module.probe_clients.append(self)
            if self._module.on_execute is not None:
                return self._module.on_execute(self, parts)
        return None

    async def close(self) -> None:
        """Mark the fake async client closed."""
        self.closed = True


class _FakeValkeyModule:
    """Fake native ``vertebra.db.adapters.valkey._native`` module binding sync and async clients to per-test state."""

    ValkeyClientConfig = _FakeValkeyClientConfig

    def __init__(
        self,
        *,
        on_execute: Callable[[Any, tuple[Any, ...]], Any] | None = None,
    ) -> None:
        self.constructed_clients: list[Any] = []
        self.probe_clients: list[Any] = []
        self.on_execute = on_execute
        self.SyncValkeyClient = functools.partial(_FakeValkeyClient, _module=self)
        self.AsyncValkeyClient = functools.partial(_FakeAsyncValkeyClient, _module=self)


class _DummyNotifyClient:
    """Minimal notification client double for reader-detachment error handling tests."""

    def publish(self, channel: str, message: bytes | str) -> Any:
        """No-op publish."""
        _ = (channel, message)
        return None

    def listener(self) -> Any:
        """Return no listener."""
        return None


class _FailingRemoveReaderLoop:
    """Event loop double whose ``remove_reader`` raises a configured exception."""

    def __init__(self, exc: Exception) -> None:
        self._exc = exc

    def remove_reader(self, fd: int) -> bool:
        """Raise the configured exception on reader detachment."""
        _ = fd
        raise self._exc


_REDIS_DRIVER_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncRedisDriver,
    "async": AsyncRedisDriver,
}


_VALKEY_DRIVER_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncValkeyDriver,
    "async": AsyncValkeyDriver,
}


_ENGINE_DRIVER_CLASSES: dict[tuple[Literal["redis", "valkey"], Literal["sync", "async"]], type[Any]] = {
    ("redis", "sync"): SyncRedisDriver,
    ("redis", "async"): AsyncRedisDriver,
    ("valkey", "sync"): SyncValkeyDriver,
    ("valkey", "async"): AsyncValkeyDriver,
}


def test_resp3_wire_parser_decodes_primitives_and_collections() -> None:
    """RESP3Parser must decode simple strings, integers, doubles, booleans, nulls, arrays, and maps."""
    val, offset = RESP3Parser.parse_frame(b"+OK\r\n")
    assert val == "OK"
    assert offset == 5

    val, offset = RESP3Parser.parse_frame(b":42\r\n")
    assert val == 42
    assert offset == 5

    val, offset = RESP3Parser.parse_frame(b",3.14\r\n")
    assert abs(val - 3.14) < 1e-6
    assert offset == 7

    val, offset = RESP3Parser.parse_frame(b"#t\r\n")
    assert val is True
    assert offset == 4

    val, offset = RESP3Parser.parse_frame(b"#f\r\n")
    assert val is False
    assert offset == 4

    val, offset = RESP3Parser.parse_frame(b"_\r\n")
    assert val is None
    assert offset == 3

    val, offset = RESP3Parser.parse_frame(b"$5\r\nhello\r\n")
    assert val == b"hello"
    assert offset == 11

    val, offset = RESP3Parser.parse_frame(b"$-1\r\n")
    assert val is None
    assert offset == 5

    val, offset = RESP3Parser.parse_frame(b"*2\r\n$4\r\necho\r\n$5\r\nworld\r\n")
    assert val == [b"echo", b"world"]
    assert offset == 25

    val, offset = RESP3Parser.parse_frame(b"%1\r\n+status\r\n:200\r\n")
    assert val == {"status": 200}
    assert offset == 19


def test_resp3_wire_parser_decodes_push_and_raises_errors() -> None:
    """RESP3Parser must decode push frames as ('push', items) and raise RESP3Error on error frames."""
    raw_push = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$6\r\nuser:1\r\n"
    val, offset = RESP3Parser.parse_frame(raw_push)
    assert val == ("push", [b"invalidate", [b"user:1"]])
    assert offset == len(raw_push)

    with pytest.raises(RESP3Error, match="ERR unknown command"):
        RESP3Parser.parse_frame(b"-ERR unknown command\r\n")

    with pytest.raises(RESP3Error, match="NOSCRIPT No matching script"):
        RESP3Parser.parse_frame(b"-NOSCRIPT No matching script\r\n")


def test_encode_hello3_handshake_parameters() -> None:
    """SyncValkeyDriver.encode_hello3_handshake must accept username, password, and client_name."""
    raw = SyncValkeyDriver.encode_hello3_handshake(
        username="alice",
        password="secret",
        client_name="test-client",
    )
    assert b"HELLO" in raw
    assert b"3" in raw
    assert b"AUTH" in raw
    assert b"alice" in raw
    assert b"secret" in raw
    assert b"SETNAME" in raw
    assert b"test-client" in raw


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_redis_driver_store_operations(
    mode: Literal["sync", "async"],
    resp3_server: "Resp3FakeServer",
) -> None:
    """Sync and Async Redis drivers over RESP3 support get, set, delete, pttl, publish, eval_script, pipeline, and flushdb."""
    driver = _REDIS_DRIVER_CLASSES[mode](RedisConfig(url=resp3_server.redis_url))
    try:
        await settle(mode, driver.set("k1", "v1", ex=60))
        assert await settle(mode, driver.get("k1")) == b"v1"
        ttl = await settle(mode, driver.pttl("k1"))
        assert 0 < ttl <= 60000

        pipe_results = await settle(
            mode,
            driver.execute_pipeline(
                [
                    ("SET", "k2", "v2"),
                    ("GET", "k2"),
                    ("DEL", "k1"),
                ]
            ),
        )
        assert pipe_results == ["OK", b"v2", 1]
        assert await settle(mode, driver.get("k1")) is None
        assert await settle(mode, driver.get("k2")) == b"v2"

        assert await settle(mode, driver.publish("news", "headline")) == 0

        res = await settle(mode, driver.eval_script("return redis.call('get', KEYS[1])", keys=["k2"]))
        assert res == b"v2"
        assert [c[0] for c in resp3_server.commands if c[0] in (b"EVALSHA", b"EVAL")] == [b"EVALSHA", b"EVAL"]

        await settle(mode, driver.flushdb())
        assert await settle(mode, driver.get("k2")) is None
        assert await settle(mode, driver.pttl("k2")) == -2
    finally:
        await settle(mode, driver.close())


async def test_resp3_wire_loopback_server_execution_and_invalidation() -> None:
    """AsyncValkeyDriver over real loopback socket executes commands and handles push invalidations."""
    stored_kv: dict[str, bytes] = {}
    cached_scripts: set[str] = set()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buf = bytearray()
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while True:
                try:
                    frame, next_offset = RESP3Parser.parse_frame(buf, 0)
                except ValueError:
                    break
                del buf[:next_offset]
                if isinstance(frame, list) and frame:
                    cmd = (frame[0].decode("ascii") if isinstance(frame[0], bytes) else str(frame[0])).upper()
                    if cmd == "HELLO":
                        writer.write(b"%2\r\n+server\r\n+valkey\r\n+proto\r\n:3\r\n")
                    elif cmd == "CLIENT":
                        writer.write(b">2\r\n$10\r\ninvalidate\r\n*1\r\n$4\r\nwire\r\n")
                        writer.write(b"+OK\r\n")
                    elif cmd == "SET":
                        k = frame[1].decode("utf-8") if isinstance(frame[1], bytes) else str(frame[1])
                        v = frame[2] if isinstance(frame[2], bytes) else str(frame[2]).encode("utf-8")
                        stored_kv[k] = v
                        writer.write(b"+OK\r\n")
                    elif cmd == "GET":
                        k = frame[1].decode("utf-8") if isinstance(frame[1], bytes) else str(frame[1])
                        got_v = stored_kv.get(k)
                        if got_v is None:
                            writer.write(b"_\r\n")
                        else:
                            writer.write(f"${len(got_v)}\r\n".encode("ascii") + got_v + b"\r\n")
                    elif cmd == "PTTL":
                        writer.write(b":5000\r\n")
                    elif cmd == "DEL":
                        writer.write(b":1\r\n")
                    elif cmd == "FLUSHDB":
                        stored_kv.clear()
                        writer.write(b"+OK\r\n")
                    elif cmd == "EVALSHA":
                        sha = frame[1].decode("utf-8") if isinstance(frame[1], bytes) else str(frame[1])
                        if sha not in cached_scripts:
                            writer.write(b"-NOSCRIPT No matching script\r\n")
                        else:
                            writer.write(b"+script_ok\r\n")
                    elif cmd == "EVAL":
                        script = frame[1].decode("utf-8") if isinstance(frame[1], bytes) else str(frame[1])
                        sha = hashlib.sha1(script.encode("utf-8")).hexdigest()
                        cached_scripts.add(sha)
                        writer.write(b"+script_ok\r\n")
                    else:
                        writer.write(b"+OK\r\n")
                    await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    driver = AsyncValkeyDriver(ValkeyConfig(url=f"valkey://127.0.0.1:{port}/0", enable_client_side_caching=True))
    invalidated_keys: list[list[str]] = []
    invalidated_event = asyncio.Event()

    def _on_invalidation(keys: Sequence[str]) -> None:
        invalidated_keys.append(list(keys))
        invalidated_event.set()

    driver.add_invalidation_listener(_on_invalidation)

    await driver.set("wire", "testval")
    assert await driver.get("wire") == b"testval"

    assert await driver.pttl("wire") == 5000

    eval_res = await driver.eval_script("return 1")
    assert eval_res == "script_ok"

    await driver.execute_command("CLIENT", "TRACKING", "ON")
    await asyncio.wait_for(invalidated_event.wait(), timeout=5.0)
    assert ["wire"] in invalidated_keys
    assert "wire" not in driver.cached_keys

    await driver.close()
    server.close()
    await server.wait_closed()


def test_valkey_subclasses_redis_and_handles_invalidation_push(resp3_server: "Resp3FakeServer") -> None:
    """SyncValkeyDriver must evict keys on invalidation push frames."""
    driver = SyncValkeyDriver(ValkeyConfig(url=resp3_server.valkey_url, enable_client_side_caching=True))
    driver.set("user:1", "alice")
    assert driver.get("user:1") == b"alice"
    assert "user:1" in driver.cached_keys

    invalidated: list[list[str]] = []
    driver.add_invalidation_listener(lambda keys: invalidated.append(list(keys)))

    evicted = driver.handle_invalidation_push(["user:1", "user:2"])
    assert evicted == 1
    assert "user:1" not in driver.cached_keys
    assert invalidated == [["user:1", "user:2"]]
    driver.close()


async def test_valkey_resp3_client_tracking_and_litestar_integration(resp3_server: "Resp3FakeServer") -> None:
    """MemoryStore must propagate delete_all, expires_in, and Valkey push invalidations."""
    store = MemoryStore.from_valkey(resp3_server.valkey_url)
    await store.set("k1", "val1", expires_in=30)
    assert await store.get("k1") == b"val1"
    ttl = await store.expires_in("k1")
    assert ttl is not None and 0 < ttl <= 30

    vdriver = store.driver
    assert isinstance(vdriver, AsyncValkeyDriver)
    vdriver.handle_invalidation_push(["vertebra:k1"])
    assert store._cache._l1 is None or await store._cache._l1.get("k1") is None

    await store.delete_all()
    assert await store.get("k1") is None
    assert await store.expires_in("k1") is None
    if store.driver is not None:
        await store.driver.close()


async def test_key_value_store_batch_and_namespace(resp3_server: "Resp3FakeServer") -> None:
    """Key/value caching preserves batch operations and namespaced key isolation over Valkey."""
    kv = KeyValueStore.from_valkey(resp3_server.valkey_url)
    await kv.set("a", "1")
    await kv.set_many({"b": "2", "c": "3"})

    batch = await kv.get_many(["a", "b", "c", "d"])
    assert batch["a"] == b"1"
    assert batch["b"] == b"2"
    assert batch["c"] == b"3"
    assert batch["d"] is None

    ns = kv.namespace("tenant:1")
    await ns.set("user", "bob")
    assert await ns.get("user") == b"bob"
    await kv.close()


async def test_resp3_loopback_server_pipeline_evalsha_and_valkey_push_invalidation() -> None:
    """Valkey caching and pub/sub execute against a synchronized loopback RESP3 server."""
    stored_kv: dict[str, bytes] = {}
    cached_scripts: set[str] = set()

    subscriber_writers: list[asyncio.StreamWriter] = []
    subscription_ready = asyncio.Event()
    published_frames: list[tuple[str, bytes]] = []

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buf = bytearray()
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while True:
                try:
                    frame, next_offset = RESP3Parser.parse_frame(buf, 0)
                except ValueError:
                    break
                del buf[:next_offset]
                if isinstance(frame, list) and frame:
                    cmd = (frame[0].decode("ascii") if isinstance(frame[0], bytes) else str(frame[0])).upper()
                    if cmd == "HELLO":
                        writer.write(b"%2\r\n+server\r\n+valkey\r\n+proto\r\n:3\r\n")
                    elif cmd == "CLIENT":
                        writer.write(b">2\r\n$10\r\ninvalidate\r\n*1\r\n$6\r\nuser:1\r\n")
                        writer.write(b"+OK\r\n")
                    elif cmd == "SET":
                        k = frame[1].decode("utf-8") if isinstance(frame[1], bytes) else str(frame[1])
                        v = frame[2] if isinstance(frame[2], bytes) else str(frame[2]).encode("utf-8")
                        stored_kv[k] = v
                        writer.write(b"+OK\r\n")
                    elif cmd == "GET":
                        k = frame[1].decode("utf-8") if isinstance(frame[1], bytes) else str(frame[1])
                        got_v = stored_kv.get(k)
                        if got_v is None:
                            writer.write(b"_\r\n")
                        else:
                            writer.write(f"${len(got_v)}\r\n".encode("ascii") + got_v + b"\r\n")
                    elif cmd == "PTTL":
                        writer.write(b":5000\r\n")
                    elif cmd == "DEL":
                        writer.write(b":1\r\n")
                    elif cmd == "FLUSHDB":
                        stored_kv.clear()
                        writer.write(b"+OK\r\n")
                    elif cmd == "EVALSHA":
                        sha = frame[1].decode("utf-8") if isinstance(frame[1], bytes) else str(frame[1])
                        if sha not in cached_scripts:
                            writer.write(b"-NOSCRIPT No matching script\r\n")
                        else:
                            writer.write(b"+script_ok\r\n")
                    elif cmd == "EVAL":
                        script = frame[1].decode("utf-8") if isinstance(frame[1], bytes) else str(frame[1])
                        sha = hashlib.sha1(script.encode("utf-8")).hexdigest()
                        cached_scripts.add(sha)
                        writer.write(b"+script_ok\r\n")
                    elif cmd == "SUBSCRIBE":
                        subscriber_writers.append(writer)
                        writer.write(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nevents\r\n:1\r\n")
                    elif cmd == "PUBLISH":
                        ch = frame[1].decode("utf-8") if isinstance(frame[1], bytes) else str(frame[1])
                        msg = frame[2] if isinstance(frame[2], bytes) else str(frame[2]).encode("utf-8")
                        published_frames.append((ch, msg))
                        for sub_w in subscriber_writers:
                            sub_w.write(
                                f"*3\r\n$7\r\nmessage\r\n${len(ch)}\r\n{ch}\r\n${len(msg)}\r\n".encode("ascii")
                                + msg
                                + b"\r\n"
                            )
                            await sub_w.drain()
                        writer.write(b":1\r\n")
                    elif cmd == "UNKNOWN":
                        writer.write(b"-ERR unknown command\r\n")
                    else:
                        writer.write(b"+OK\r\n")
                    await writer.drain()
                    if cmd == "SUBSCRIBE":
                        subscription_ready.set()
        writer.close()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    valkey_url = f"valkey://127.0.0.1:{port}/0"

    driver = AsyncValkeyDriver(ValkeyConfig(url=valkey_url, enable_client_side_caching=True))
    invalidated_keys: list[list[str]] = []
    driver.add_invalidation_listener(lambda keys: invalidated_keys.append(list(keys)))

    kv = KeyValueStore(driver=driver)
    await kv.set("user:1", "alice")
    await kv.set_many({"user:2": "bob", "user:3": "carol"})

    batch = await kv.get_many(["user:1", "user:2", "user:3", "missing"])
    assert batch["user:1"] == b"alice"
    assert batch["user:2"] == b"bob"
    assert batch["user:3"] == b"carol"
    assert batch["missing"] is None

    eval_result = await driver.eval_script("return 42")
    assert eval_result == "script_ok"

    await driver.execute_command("CLIENT", "TRACKING", "ON")
    assert ["user:1"] in invalidated_keys

    with pytest.raises((RESP3Error, ProgrammingError), match="ERR unknown command"):
        await driver.execute_command("UNKNOWN")

    stream = driver.subscribe("events").__aiter__()
    next_message: asyncio.Task[tuple[str, bytes]] = asyncio.create_task(stream.__anext__())
    await asyncio.wait_for(subscription_ready.wait(), timeout=2)
    assert len(subscriber_writers) == 1
    assert await driver.publish("events", b"remote_data\x00\xff") == 1
    assert await asyncio.wait_for(next_message, timeout=2) == ("events", b"remote_data\x00\xff")
    assert published_frames == [("events", b"remote_data\x00\xff")]
    await stream.aclose()

    await kv.close()
    await driver.close()
    for w in subscriber_writers:
        w.close()
    server.close()
    await server.wait_closed()


_STORE_CLASSES: list[type[Any]] = [KeyValueStore, MemoryStore]


_STORE_IDS = ["framework", "litestar"]


async def test_redis_driver_scan_unlink_and_px(resp3_server: "Resp3FakeServer") -> None:
    """The RESP3 driver supports PX TTLs, prefix SCAN, and UNLINK."""
    driver = AsyncRedisDriver(RedisConfig(url=resp3_server.redis_url))
    await driver.set("cache:a", b"1", px=250)
    await driver.set("cache:b", b"2")
    await driver.set("other:c", b"3")
    assert 0 < await driver.pttl("cache:a") <= 250
    cursor, keys = await driver.scan(0, match="cache:*")
    assert cursor == 0
    assert sorted(keys) == ["cache:a", "cache:b"]
    assert await driver.unlink("cache:a", "cache:b") == 2
    assert await driver.get("cache:a") is None
    assert await driver.get("other:c") == b"3"
    with pytest.raises(ValueError, match="ex or px"):
        await driver.set("k", b"v", ex=1, px=1000)
    await driver.close()


@pytest.mark.parametrize("store_cls", _STORE_CLASSES, ids=_STORE_IDS)
async def test_store_delete_all_removes_only_its_prefix(
    store_cls: type[Any],
    resp3_server: "Resp3FakeServer",
) -> None:
    """delete_all removes the store's prefixed keys and leaves other keys in the database."""
    driver = AsyncRedisDriver(RedisConfig(url=resp3_server.redis_url))
    await driver.set("other:keep", b"x")
    store = store_cls(driver=driver)
    await store.set("a", "1")
    await store.set("b", "2", expires_in=60)
    await store.delete_all()
    assert await driver.get("other:keep") == b"x"
    assert await driver.get("vertebra:a") is None
    assert await store.get("a") is None
    assert await store.get("b") is None
    await driver.close()


@pytest.mark.parametrize("store_cls", _STORE_CLASSES, ids=_STORE_IDS)
async def test_store_sends_sub_second_ttl_as_milliseconds(
    store_cls: type[Any],
    resp3_server: "Resp3FakeServer",
) -> None:
    """A 250 ms expiry reaches the driver as a PX TTL instead of EX 0."""
    driver = AsyncRedisDriver(RedisConfig(url=resp3_server.redis_url))
    store = store_cls(driver=driver)
    await store.set("short", "v", expires_in=timedelta(milliseconds=250))
    assert 0 < await driver.pttl("vertebra:short") <= 250
    assert await store.get("short") == b"v"
    await driver.close()


@pytest.mark.parametrize("store_cls", _STORE_CLASSES, ids=_STORE_IDS)
@pytest.mark.parametrize("backed", [False, True], ids=["local", "driver"])
async def test_store_expires_in_returns_none_without_expiry(
    store_cls: type[Any],
    backed: bool,
    resp3_server: "Resp3FakeServer",
) -> None:
    """expires_in returns None for keys without expiry and for missing keys."""
    driver = AsyncRedisDriver(RedisConfig(url=resp3_server.redis_url)) if backed else None
    writer = store_cls(driver=driver)
    await writer.set("forever", "v")
    reader = store_cls(driver=driver) if backed else writer
    assert await reader.expires_in("forever") is None
    assert await reader.expires_in("missing") is None
    if driver is not None:
        await driver.close()


@pytest.mark.parametrize("store_cls", _STORE_CLASSES, ids=_STORE_IDS)
@pytest.mark.parametrize("expires_in", [0, -5, timedelta(0)], ids=["zero", "negative", "zero-delta"])
async def test_store_rejects_non_positive_ttl(store_cls: type[Any], expires_in: int | timedelta) -> None:
    """A zero or negative expiry raises before the key is written."""
    store = store_cls()
    with pytest.raises(ValueError, match="expires_in must be a positive duration"):
        await store.set("k", "v", expires_in=expires_in)
    assert await store.get("k") is None


@pytest.mark.parametrize("store_cls", _STORE_CLASSES, ids=_STORE_IDS)
def test_store_rejects_invalid_key_prefix(store_cls: type[Any]) -> None:
    """Key prefixes containing glob characters are rejected."""
    with pytest.raises(ValueError, match="key_prefix"):
        store_cls(key_prefix="cache*")


@pytest.mark.parametrize(
    ("cfg", "expected_len", "expected_prefix"),
    [
        (RedisConfig(url="redis://localhost:6379/0"), 2, ("redis", "redis://localhost:6379/0")),
        (ValkeyConfig(url="valkey://localhost:6379/0"), 2, ("valkey", "valkey://localhost:6379/0")),
        (
            RedisConfig(url="redis://localhost:6379/0", username="alice"),
            13,
            ("redis", "redis://localhost:6379/0", "alice", 3),
        ),
        (
            RedisConfig(url="redis://localhost:6379/0", protocol=2),
            13,
            ("redis", "redis://localhost:6379/0", "", 2),
        ),
        (
            RedisConfig(url="redis://localhost:6379/0", topology="sentinel", sentinel_master_name="mymaster"),
            13,
            ("redis", "redis://localhost:6379/0", "", 3, "sentinel", "mymaster"),
        ),
        (
            RedisConfig(url="redis://localhost:6379/0", enable_client_tracking=True),
            13,
            ("redis", "redis://localhost:6379/0"),
        ),
        (
            ValkeyConfig(url="valkey://localhost:6379/0", enable_client_side_caching=False),
            13,
            ("valkey", "valkey://localhost:6379/0"),
        ),
        (
            ValkeyConfig(url="valkey://localhost:6379/0", client_tracking_prefixes=("tenant:",)),
            13,
            ("valkey", "valkey://localhost:6379/0"),
        ),
        (
            RedisConfig(url="redis://localhost:6379/0", enable_gcp_iam_auth=True),
            13,
            ("redis", "redis://localhost:6379/0"),
        ),
        (
            ValkeyConfig(
                url="valkey://localhost:6379/0",
                memorystore_instance_id="projects/p/locations/r/instances/i",
            ),
            13,
            ("valkey", "valkey://localhost:6379/0"),
        ),
    ],
    ids=[
        "redis-default",
        "valkey-default",
        "redis-username",
        "redis-resp2",
        "redis-sentinel",
        "redis-tracking-on",
        "valkey-tracking-off",
        "valkey-tracking-prefixes",
        "redis-gcp-iam",
        "valkey-memorystore-id",
    ],
)
def test_redis_and_valkey_pool_key_compact_defaults_and_option_expansion(
    cfg: RedisConfig | ValkeyConfig,
    expected_len: int,
    expected_prefix: tuple[Any, ...],
) -> None:
    """Default RedisConfig and ValkeyConfig emit compact 2-tuples while non-default options expand to 13-tuples."""
    key = cfg.pool_key()
    assert len(key) == expected_len
    assert key[: len(expected_prefix)] == expected_prefix


@pytest.mark.parametrize(
    ("cfg_cls", "url", "sync_cls", "async_cls"),
    [
        (RedisConfig, "redis://127.0.0.1:6379/0", SyncRedisDriver, AsyncRedisDriver),
        (ValkeyConfig, "valkey://127.0.0.1:6379/0", SyncValkeyDriver, AsyncValkeyDriver),
    ],
    ids=["redis", "valkey"],
)
async def test_redis_and_valkey_build_drivers_propagate_broker(
    cfg_cls: type[RedisConfig] | type[ValkeyConfig],
    url: str,
    sync_cls: type[SyncRedisDriver],
    async_cls: type[AsyncRedisDriver],
) -> None:
    """build_sync_driver and build_async_driver propagate explicit config.broker or registry._broker."""

    class _StubBroker:
        def acquire(self) -> Any:
            return None

        def release(self, lease: Any) -> None:
            return None

        def quarantine(self, lease: Any) -> None:
            return None

    reg_broker: Any = _StubBroker()
    registry = DatabaseRegistry(broker=reg_broker)
    cfg_from_reg = cfg_cls(url=url)
    sync_drv = cfg_from_reg.build_sync_driver(registry)
    async_drv = cfg_from_reg.build_async_driver(registry)
    try:
        assert isinstance(sync_drv, sync_cls)
        assert isinstance(async_drv, async_cls)
        assert sync_drv.broker is reg_broker
        assert async_drv.broker is reg_broker
    finally:
        sync_drv.close()
        await async_drv.close()

    explicit_broker: Any = _StubBroker()
    cfg_explicit = cfg_cls(url=url, broker=explicit_broker)
    sync_exp = cfg_explicit.build_sync_driver(registry)
    async_exp = cfg_explicit.build_async_driver(registry)
    try:
        assert sync_exp.broker is explicit_broker
        assert async_exp.broker is explicit_broker
    finally:
        sync_exp.close()
        await async_exp.close()


@pytest.mark.parametrize(
    "factory",
    [
        pytest.param(lambda: SyncRedisDriver(RedisConfig(url="memory://")), id="sync-redis"),
        pytest.param(lambda: AsyncRedisDriver(RedisConfig(url="MEMORY://")), id="async-redis"),
        pytest.param(lambda: SyncValkeyDriver(ValkeyConfig(url="memory://")), id="sync-valkey"),
        pytest.param(lambda: AsyncValkeyDriver(ValkeyConfig(url="memory://")), id="async-valkey"),
        pytest.param(lambda: KeyValueStore.from_valkey("memory://"), id="kv-valkey"),
        pytest.param(lambda: KeyValueStore.from_redis("memory://"), id="kv-redis"),
        pytest.param(lambda: MemoryStore.from_valkey("memory://"), id="litestar-valkey"),
        pytest.param(lambda: MemoryStore.from_redis("memory://"), id="litestar-redis"),
        pytest.param(lambda: CacheStore.from_valkey("memory://"), id="starlette-valkey"),
        pytest.param(lambda: CacheStore.from_redis("memory://"), id="starlette-redis"),
    ],
)
def test_redis_drivers_and_store_factories_reject_memory_url(factory: Callable[[], object]) -> None:
    """Redis and Valkey drivers and store/cache factories reject memory:// URLs with ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="memory://"):
        factory()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_valkey_9_hash_field_expiration(
    mode: Literal["sync", "async"],
    resp3_server: "Resp3FakeServer",
) -> None:
    """Sync and Async Valkey drivers execute Valkey 9.0 hash-field expiration commands."""
    key = f"myhash_{mode}"
    driver = _VALKEY_DRIVER_CLASSES[mode](ValkeyConfig(url=resp3_server.valkey_url))
    try:
        await settle(mode, driver.execute_command("HSET", key, "f1", "v1", "f2", "v2", "f3", "v3"))

        res = await settle(mode, driver.hexpire(key, 60, "f1"))
        assert res == [1]
        assert (await settle(mode, driver.httl(key, "f1")))[0] > 0

        res = await settle(mode, driver.hpexpire(key, 60000, "f2"))
        assert res == [1]
        assert (await settle(mode, driver.hpttl(key, "f2")))[0] > 0

        target_time = int(time.time()) + 120
        res = await settle(mode, driver.hexpireat(key, target_time, "f1"))
        assert res == [1]

        target_time_ms = int(time.time() * 1000) + 120000
        res = await settle(mode, driver.hpexpireat(key, target_time_ms, "f2"))
        assert res == [1]

        persist_res = await settle(mode, driver.hpersist(key, "f1", "f2", "f3"))
        assert persist_res == [1, 1, -1]
        assert await settle(mode, driver.httl(key, "f1")) == [-1]
    finally:
        await settle(mode, driver.close())


def test_valkey_client_capa_negotiation(resp3_server: "Resp3FakeServer") -> None:
    """Valkey driver negotiates CLIENT CAPA redirect during connection establishment."""
    cfg = ValkeyConfig(url=resp3_server.valkey_url)
    driver = SyncValkeyDriver(cfg)
    try:
        driver.set("capa_key", "capa_val")
        assert driver.get("capa_key") == b"capa_val"
        commands = [cmd[0].decode("ascii", errors="replace").upper() for cmd in resp3_server.commands]
        assert "CLIENT" in commands
    finally:
        driver.close()


async def test_async_redis_driver_reconnect_awaits_native_client() -> None:
    """AsyncRedisDriver.reconnect awaits the native AsyncRedisClient.reconnect coroutine."""
    reconnected_passwords: list[str | None] = []
    fake_client: Any = _FakeAsyncRedisClient(reconnected_passwords=reconnected_passwords)
    driver = AsyncRedisDriver.__new__(AsyncRedisDriver)
    driver.config = RedisConfig()
    driver._active_listener = None
    driver._client = fake_client
    await driver.reconnect(password="rotated-token")
    assert reconnected_passwords == ["rotated-token"]
    await driver.close()


async def test_async_redis_notification_source_nonblocking_notifier_fd(monkeypatch: pytest.MonkeyPatch) -> None:
    """AsyncRedisNotificationSource uses submit_*subscribe, notifier_fd, and drain_* without blocking calls."""
    monkeypatch.setattr(redis_notify_mod, "ensure_module", lambda *_args, **_kwargs: object())
    r_fd, w_fd = os.pipe()
    os.set_blocking(r_fd, False)

    class _FakeNonBlockingListener:
        def __init__(self, *, fail_subscribe: bool = False) -> None:
            self.closed = False
            self.submitted_channels: list[list[str]] = []
            self.subscribed = asyncio.Event()
            self._fail_subscribe = fail_subscribe
            self._next_op_id = 0
            self._completions: collections.deque[tuple[int, bool, str | None]] = collections.deque()
            self._messages: collections.deque[tuple[str, str, bytes, str | None]] = collections.deque()

        def notifier_fd(self) -> int:
            return r_fd

        def submit_subscribe(self, channels: list[str]) -> int:
            self._next_op_id += 1
            op_id = self._next_op_id
            self.submitted_channels.append(list(channels))
            if self._fail_subscribe:
                self._completions.append((op_id, False, "ERR acl denied"))
            else:
                self._completions.append((op_id, True, None))
            os.write(w_fd, b"\x01")
            self.subscribed.set()
            return op_id

        def subscribe(self, _channels: list[str]) -> None:
            raise AssertionError("Blocking subscribe must not be called when notifier_fd is active")

        def next_message(self, _timeout_ms: int) -> Any:
            raise AssertionError("Blocking next_message must not be called when notifier_fd is active")

        def drain_completions(self) -> list[tuple[int, bool, str | None]]:
            items = list(self._completions)
            self._completions.clear()
            return items

        def drain_messages(self) -> list[tuple[str, str, bytes, str | None]]:
            items = list(self._messages)
            self._messages.clear()
            return items

        def push_message(self, channel: str, payload: bytes) -> None:
            self._messages.append(("message", channel, payload, None))
            os.write(w_fd, b"\x01")

        def close(self) -> None:
            self.closed = True

    class _FakeClient:
        def __init__(self, listener: _FakeNonBlockingListener) -> None:
            self._listener = listener

        def listener(self) -> _FakeNonBlockingListener:
            return self._listener

    try:
        ok_listener = _FakeNonBlockingListener()
        client_arg: Any = _FakeClient(ok_listener)
        source = AsyncRedisNotificationSource(
            config=RedisNotifyConfig(channels=("jobs",), timeout_ms=25),
            client=client_arg,
        )

        async def _consume_one() -> tuple[str, bytes]:
            async for item in source.listen():
                return item.channel, item.payload
            msg = "Stream ended unexpectedly"
            raise AssertionError(msg)

        first_event_task: asyncio.Task[tuple[str, bytes]] = asyncio.create_task(_consume_one())
        await asyncio.wait_for(ok_listener.subscribed.wait(), timeout=5.0)
        reader_registered = source._reader_registered
        assert reader_registered is True
        assert ok_listener.submitted_channels == [["jobs"]]
        ok_listener.push_message("jobs", b"wakeup-1")
        ch_name, payload_bytes = await asyncio.wait_for(first_event_task, timeout=1.0)
        assert ch_name == "jobs"
        assert payload_bytes == b"wakeup-1"
        await source.aclose()
        assert source._reader_registered is False
        assert ok_listener.closed is True

        err_listener = _FakeNonBlockingListener(fail_subscribe=True)
        err_client_arg: Any = _FakeClient(err_listener)
        err_source = AsyncRedisNotificationSource(
            config=RedisNotifyConfig(channels=("restricted",), timeout_ms=25),
            client=err_client_arg,
        )
        with pytest.raises(ProgrammingError, match="ERR acl denied"):
            await err_source.listen().__anext__()
        await err_source.aclose()
    finally:
        os.close(r_fd)
        os.close(w_fd)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_valkey_discover_sentinel_master_passes_valkey_client_config(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SyncValkeyDriver and AsyncValkeyDriver discover_sentinel_master pass ValkeyClientConfig instances."""
    expected_host, expected_port = ("10.0.0.9", 6380) if mode == "sync" else ("10.0.0.11", 6381)

    def _on_execute(client: Any, parts: tuple[Any, ...]) -> list[bytes]:
        assert parts[:2] == ("SENTINEL", "get-master-addr-by-name")
        if "26379" in client.url:
            raise ConnectionError("seed 1 down")
        return [expected_host.encode("ascii"), str(expected_port).encode("ascii")]

    fake_valkey_mod = _FakeValkeyModule(on_execute=_on_execute)
    monkeypatch.setattr(valkey_sync_mod, "ensure_module", lambda *_args, **_kwargs: fake_valkey_mod)
    monkeypatch.setattr(valkey_async_mod, "ensure_module", lambda *_args, **_kwargs: fake_valkey_mod)

    valkey_cfg = ValkeyConfig(
        url="valkey://127.0.0.1:6379/0",
        topology="sentinel",
        sentinel_master_name="mymaster",
        sentinel_nodes=(("127.0.0.1", 26379), ("127.0.0.1", 26380)),
        username="svc",
        password="secret",
        client_name="vtb-sentinel",
    )

    driver = _VALKEY_DRIVER_CLASSES[mode](valkey_cfg)
    initial_client: Any = driver._client
    assert await settle(mode, driver.discover_sentinel_master()) == (expected_host, expected_port)
    assert initial_client.closed is True
    active_client: Any = driver._client
    assert active_client is fake_valkey_mod.constructed_clients[-1]
    assert active_client.cfg.url == f"valkey://{expected_host}:{expected_port}/0"
    assert active_client.cfg.kwargs["username"] == "svc"
    assert active_client.cfg.kwargs["password"] == "secret"
    await settle(mode, driver.close())


def test_shared_resp3_error_subclass_and_offset() -> None:
    """Shared RESP3Error subclasses DatabaseError and VertebraError while preserving next_offset."""
    assert DriverRESP3Error is SharedRESP3Error
    assert valkey_core_mod.RESP3Error is DriverRESP3Error
    assert valkey_core_mod.ClusterRedirect is SharedClusterRedirect
    assert issubclass(SharedRESP3Error, DatabaseError)
    assert issubclass(SharedRESP3Error, VertebraError)
    assert issubclass(valkey_core_mod.RESP3Error, DatabaseError)

    err = SharedRESP3Error("ERR boom", next_offset=17)
    assert isinstance(err, DatabaseError)
    assert isinstance(err, VertebraError)
    assert str(err) == "ERR boom"
    assert err.next_offset == 17
    assert SharedRESP3Error("ERR default").next_offset == 0


@pytest.mark.parametrize(
    ("pkg", "barrel", "symbol_name", "module_path"),
    [
        pytest.param(
            redis_pkg,
            redis_driver_barrel,
            "SyncRedisDriver",
            "vertebra.db.adapters.redis.driver",
            id="sync-redis-driver",
        ),
        pytest.param(
            redis_pkg,
            redis_driver_barrel,
            "AsyncRedisDriver",
            "vertebra.db.adapters.redis.driver",
            id="async-redis-driver",
        ),
        pytest.param(
            valkey_pkg,
            valkey_driver_mod,
            "SyncValkeyDriver",
            "vertebra.db.adapters.valkey.driver",
            id="sync-valkey-driver",
        ),
        pytest.param(
            valkey_pkg,
            valkey_driver_mod,
            "AsyncValkeyDriver",
            "vertebra.db.adapters.valkey.driver",
            id="async-valkey-driver",
        ),
    ],
)
def test_driver_split_preserves_import_identity(
    pkg: Any,
    barrel: Any,
    symbol_name: str,
    module_path: str,
) -> None:
    """Sync and Async Redis/Valkey drivers maintain object identity across package, barrel, and split modules."""
    direct_mod = importlib.import_module(module_path)
    pkg_obj = getattr(pkg, symbol_name)
    barrel_obj = getattr(barrel, symbol_name)
    direct_obj = getattr(direct_mod, symbol_name)
    assert pkg_obj is barrel_obj
    assert barrel_obj is direct_obj


@pytest.mark.parametrize(
    ("backend", "topology"),
    [
        pytest.param("redis", "standalone", id="redis-standalone"),
        pytest.param("redis", "sentinel", id="redis-sentinel"),
        pytest.param("valkey", "standalone", id="valkey-standalone"),
        pytest.param("valkey", "sentinel", id="valkey-sentinel"),
    ],
)
async def test_native_non_cluster_clients_return_empty_slot_map(
    backend: str,
    topology: str,
) -> None:
    """Standalone and Sentinel native Redis/Valkey clients return empty slot maps without blocking."""
    if backend == "redis":
        sentinel_name = "mymaster" if topology == "sentinel" else None
        sentinel_nodes = [("127.0.0.1", 26379)] if topology == "sentinel" else []
        sync_client = native_redis.SyncRedisClient(
            "redis://127.0.0.1:6379/0",
            topology=topology,
            sentinel_master_name=sentinel_name,
            sentinel_nodes=sentinel_nodes,
        )
        async_client = native_redis.AsyncRedisClient(
            "redis://127.0.0.1:6379/0",
            topology=topology,
            sentinel_master_name=sentinel_name,
            sentinel_nodes=sentinel_nodes,
        )
        try:
            assert sync_client.slot_map() == {}
            assert async_client.slot_map() == {}
        finally:
            sync_client.close()
            async_client.close()
        return

    cfg = native_valkey.ValkeyClientConfig(
        url="valkey://127.0.0.1:6379/0",
        sentinel_service_name="mymaster" if topology == "sentinel" else None,
        sentinel_nodes=["127.0.0.1:26379"] if topology == "sentinel" else None,
    )
    sync_valkey = native_valkey.SyncValkeyClient(cfg)
    async_valkey = native_valkey.AsyncValkeyClient(cfg)
    try:
        assert sync_valkey.slot_map() == {}
        assert async_valkey.slot_map() == {}
    finally:
        sync_valkey.close()
        await async_valkey.close()


@pytest.mark.parametrize("engine", ["redis", "valkey"])
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("use_tls", [False, True], ids=["plain", "tls"])
async def test_discover_sentinel_master_preserves_tls_tracking_and_iam(
    monkeypatch: pytest.MonkeyPatch,
    engine: Literal["redis", "valkey"],
    mode: Literal["sync", "async"],
    use_tls: bool,
) -> None:
    """discover_sentinel_master preserves TLS scheme, tracking, IAM, protocol, and pool size across reconnects."""

    def token_provider() -> str:
        return "test-token-placeholder"

    def _on_redis_execute(client: _FakeRedisClient, cmd: Any) -> list[bytes]:
        assert cmd[:2] == ["SENTINEL", "get-master-addr-by-name"]
        if "26379" in client.url:
            raise ConnectionError("seed 1 down")
        return [b"10.0.0.21", b"6382"]

    def _on_valkey_execute(client: Any, parts: tuple[Any, ...]) -> list[bytes]:
        assert parts[:2] == ("SENTINEL", "get-master-addr-by-name")
        if "26379" in client.url:
            raise ConnectionError("seed 1 down")
        return [b"10.0.0.22", b"6383"]

    fake_mod: _FakeRedisModule | _FakeValkeyModule
    if engine == "redis":
        fake_mod = _FakeRedisModule(on_execute=_on_redis_execute)
        monkeypatch.setattr(redis_sync_mod, "ensure_module", lambda *_a, **_kw: fake_mod)
        monkeypatch.setattr(redis_async_mod, "ensure_module", lambda *_a, **_kw: fake_mod)
        scheme = "rediss" if use_tls else "redis"
        cfg: Any = RedisConfig(
            url=f"{scheme}://127.0.0.1:6379/2",
            username="svc",
            password="test-token-placeholder",
            client_name="vtb-sentinel-tls",
            protocol=3,
            topology="sentinel",
            sentinel_master_name="mymaster",
            sentinel_nodes=(("127.0.0.1", 26379), ("127.0.0.1", 26380)),
            enable_client_side_caching=True,
            client_tracking_prefixes=("user:", "order:"),
            client_cache_capacity=2048,
            client_cache_ttl_seconds=12.5,
            enable_gcp_iam_auth=True,
            iam_token_provider=token_provider,
            max_connections=64,
        )
    else:
        fake_mod = _FakeValkeyModule(on_execute=_on_valkey_execute)
        monkeypatch.setattr(valkey_sync_mod, "ensure_module", lambda *_a, **_kw: fake_mod)
        monkeypatch.setattr(valkey_async_mod, "ensure_module", lambda *_a, **_kw: fake_mod)
        scheme = "valkeys" if use_tls else "valkey"
        cfg = ValkeyConfig(
            url=f"{scheme}://127.0.0.1:6379/2",
            username="svc",
            password="test-token-placeholder",
            client_name="vtb-sentinel-tls",
            protocol=3,
            topology="sentinel",
            sentinel_master_name="mymaster",
            sentinel_nodes=(("127.0.0.1", 26379), ("127.0.0.1", 26380)),
            enable_client_side_caching=True,
            client_tracking_prefixes=("user:", "order:"),
            client_cache_capacity=2048,
            client_cache_ttl_seconds=12.5,
            enable_gcp_iam_auth=True,
            iam_token_provider=token_provider,
            max_connections=64,
        )

    driver: Any = _ENGINE_DRIVER_CLASSES[engine, mode](cfg)
    initial_client = driver._client
    discovered = await settle(mode, driver.discover_sentinel_master())

    expected_addr = ("10.0.0.21", 6382) if engine == "redis" else ("10.0.0.22", 6383)
    assert discovered == expected_addr
    assert initial_client.closed is True
    assert all(probe.url.startswith(f"{scheme}://") for probe in fake_mod.probe_clients)
    assert all(probe.closed is True for probe in fake_mod.probe_clients)
    assert driver.config.url == f"{scheme}://{expected_addr[0]}:{expected_addr[1]}/2"
    assert driver.config.uses_tls is use_tls

    active_client = fake_mod.constructed_clients[-1]
    assert driver._client is active_client
    if engine == "redis":
        kwargs = active_client.kwargs
        assert kwargs["url"] == f"{scheme}://10.0.0.21:6382/2"
        assert kwargs["username"] == "svc"
        assert kwargs["password"] == "test-token-placeholder"
        assert kwargs["protocol"] == 3
        assert kwargs["enable_client_side_caching"] is True
        assert kwargs["client_tracking_prefixes"] == ["user:", "order:"]
        assert kwargs["client_cache_capacity"] == 2048
        assert kwargs["client_cache_ttl_seconds"] == 12.5
        assert kwargs["enable_gcp_iam_auth"] is True
        assert kwargs["max_connections"] == 64
        assert driver.config.iam_token_provider is token_provider
    else:
        kwargs = active_client.cfg.kwargs
        assert kwargs["url"] == f"{scheme}://10.0.0.22:6383/2"
        assert kwargs["username"] == "svc"
        assert kwargs["password"] == "test-token-placeholder"
        assert kwargs["protocol_resp3"] is True
        assert kwargs["client_tracking_enabled"] is True
        assert kwargs["client_tracking_prefixes"] == ["user:", "order:"]
        assert kwargs["client_tracking_capacity"] == 2048
        assert kwargs["client_tracking_ttl_ms"] == 12500
        assert kwargs["enable_gcp_memorystore_iam"] is True
        assert kwargs["token_provider"] is token_provider
        assert kwargs["pool_max_size"] == 64

    rediscovered = await settle(mode, driver.discover_sentinel_master())
    assert rediscovered == expected_addr
    await settle(mode, driver.close())


@pytest.mark.parametrize("engine", ["redis", "valkey"])
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("empty_nodes", [False, True], ids=["all-fail", "empty-nodes"])
async def test_discover_sentinel_master_raises_last_failure_and_preserves_client(
    monkeypatch: pytest.MonkeyPatch,
    engine: Literal["redis", "valkey"],
    mode: Literal["sync", "async"],
    empty_nodes: bool,
) -> None:
    """discover_sentinel_master chains ImproperConfigurationError from the last failure without closing _client."""

    def _on_fail(client: Any, _cmd: Any) -> Any:
        if "26379" in client.url:
            raise ConnectionError("seed 1 down")
        raise TimeoutError("seed 2 timed out")

    nodes: tuple[tuple[str, int], ...] = () if empty_nodes else (("127.0.0.1", 26379), ("127.0.0.1", 26380))
    fake_mod: _FakeRedisModule | _FakeValkeyModule
    if engine == "redis":
        fake_mod = _FakeRedisModule(on_execute=_on_fail)
        monkeypatch.setattr(redis_sync_mod, "ensure_module", lambda *_a, **_kw: fake_mod)
        monkeypatch.setattr(redis_async_mod, "ensure_module", lambda *_a, **_kw: fake_mod)
        cfg: Any = RedisConfig(
            url="rediss://127.0.0.1:6379/0",
            topology="sentinel",
            sentinel_master_name="mymaster",
            sentinel_nodes=nodes,
        )
    else:
        fake_mod = _FakeValkeyModule(on_execute=_on_fail)
        monkeypatch.setattr(valkey_sync_mod, "ensure_module", lambda *_a, **_kw: fake_mod)
        monkeypatch.setattr(valkey_async_mod, "ensure_module", lambda *_a, **_kw: fake_mod)
        cfg = ValkeyConfig(
            url="valkeys://127.0.0.1:6379/0",
            topology="sentinel",
            sentinel_master_name="mymaster",
            sentinel_nodes=nodes,
        )

    driver: Any = _ENGINE_DRIVER_CLASSES[engine, mode](cfg)
    initial_client = driver._client
    with pytest.raises(ImproperConfigurationError, match="mymaster") as exc_info:
        await settle(mode, driver.discover_sentinel_master())

    if empty_nodes:
        assert exc_info.value.__cause__ is None
        assert not fake_mod.probe_clients
    else:
        assert isinstance(exc_info.value.__cause__, TimeoutError)
        assert "seed 2 timed out" in str(exc_info.value.__cause__)
        assert len(fake_mod.probe_clients) == 2
        assert all(probe.closed is True for probe in fake_mod.probe_clients)

    assert initial_client.closed is False
    assert driver._client is initial_client
    await settle(mode, driver.close())


@pytest.mark.parametrize(
    ("cfg_cls", "scheme"),
    [
        pytest.param(RedisConfig, "redis", id="redis"),
        pytest.param(ValkeyConfig, "valkey", id="valkey"),
    ],
)
@pytest.mark.parametrize(
    ("explicit_scope", "expected_scope"),
    [
        (None, AZURE_REDIS_SCOPE),
        ("https://custom.redis.example/.default", "https://custom.redis.example/.default"),
    ],
)
def test_redis_and_valkey_azure_entra_config_scope_redaction_and_conflict(
    cfg_cls: type[RedisConfig] | type[ValkeyConfig],
    scheme: str,
    explicit_scope: str | None,
    expected_scope: str,
) -> None:
    """Configs auto-scope AzureEntraTokenProvider to AZURE_REDIS_SCOPE, redact secrets, and reject dual IAM setups."""
    seen_scopes: list[str] = []

    def _fetch(scope: str) -> tuple[str, float]:
        seen_scopes.append(scope)
        return ("test-token-placeholder", 5000.0)

    provider = AzureEntraTokenProvider(
        tenant_id="contoso.onmicrosoft.com",
        client_id="cache-client",
        client_secret="test-client-secret-placeholder",
        scope=explicit_scope,
        fetcher=_fetch,
        clock=lambda: 1000.0,
    )
    cfg = cfg_cls(
        url=f"{scheme}://oid-123:test-url-secret-placeholder@cache.redis.azure.net:6380/0",
        username="oid-123",
        password="test-password-placeholder",
        token_provider=provider,
    )
    assert cfg.token_provider is not None
    assert cfg.token_provider.scope == expected_scope

    rendered = repr(cfg)
    assert "AzureEntraTokenProvider" in rendered
    assert "test-client-secret-placeholder" not in rendered
    assert "test-url-secret-placeholder" not in rendered
    assert "test-password-placeholder" not in rendered

    other_provider = AzureEntraTokenProvider(
        tenant_id="contoso.onmicrosoft.com",
        client_id="other-cache-client",
        client_secret="test-client-secret-placeholder",
        fetcher=_fetch,
        clock=lambda: 1000.0,
    )
    other_cfg = cfg_cls(url=f"{scheme}://localhost:6379/0", username="oid-123", token_provider=other_provider)
    assert cfg.pool_key() != other_cfg.pool_key()

    token = cfg.token_provider.resolve_sync()
    assert token == "test-token-placeholder"
    assert seen_scopes == [expected_scope]
    assert "test-token-placeholder" not in repr(cfg)

    with pytest.raises(ImproperConfigurationError, match="Cannot combine GCP IAM authentication"):
        cfg_cls(
            url=f"{scheme}://localhost:6379/0",
            username="oid-123",
            enable_gcp_iam_auth=True,
            token_provider=provider,
        )

    with pytest.raises(ImproperConfigurationError, match="Cannot combine GCP IAM authentication"):
        cfg_cls(
            url=f"{scheme}://localhost:6379/0",
            username="oid-123",
            iam_auth_enabled=True,
            token_provider=provider,
        )

    with pytest.raises(ImproperConfigurationError, match="Cannot configure both token_provider and iam_token_provider"):
        cfg_cls(
            url=f"{scheme}://localhost:6379/0",
            username="oid-123",
            token_provider=provider,
            iam_token_provider=other_provider,
        )


@pytest.mark.parametrize("engine", ["redis", "valkey"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_redis_and_valkey_drivers_azure_entra_wire_auth_refresh_and_auth_retry(
    engine: Literal["redis", "valkey"],
    mode: Literal["sync", "async"],
) -> None:
    """Sync and Async Redis/Valkey drivers pass Entra bearer tokens on wire, refresh pre-expiry, and retry WRONGPASS."""
    now = [1000.0]
    seen_scopes: list[str] = []
    issued: list[str] = []
    revoked_tokens: set[str] = set()
    auth_headers: list[tuple[str, str]] = []
    store: dict[bytes, bytes] = {}
    stop_event = threading.Event()
    server_socks: list[socket.socket] = []

    def _sync_fetch(scope: str) -> dict[str, Any]:
        seen_scopes.append(scope)
        tok = f"test-token-placeholder-{len(issued) + 1}"
        issued.append(tok)
        return {"access_token": tok, "expires_in": 600}

    async def _async_fetch(scope: str) -> dict[str, Any]:
        await asyncio.sleep(0)
        return _sync_fetch(scope)

    provider = AzureEntraTokenProvider(
        tenant_id="contoso.onmicrosoft.com",
        client_id="cache-client",
        client_secret="test-client-secret-placeholder",
        refresh_margin_seconds=120.0,
        clock=lambda: now[0],
        fetcher=_async_fetch if mode == "async" else _sync_fetch,
    )

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(16)
    srv.settimeout(0.2)
    port = srv.getsockname()[1]

    def _handle_conn(conn: socket.socket) -> None:
        server_socks.append(conn)
        buf = bytearray()
        authed_token: str | None = None
        try:
            while not stop_event.is_set():
                try:
                    chunk = conn.recv(4096)
                except TimeoutError:
                    continue
                except OSError:
                    break
                if not chunk:
                    break
                buf.extend(chunk)
                while buf:
                    try:
                        frame, next_offset = RESP3Parser.parse_frame(buf, 0)
                    except ValueError:
                        break
                    del buf[:next_offset]
                    if not isinstance(frame, list) or not frame:
                        continue
                    parts = [p.decode("utf-8", errors="replace") if isinstance(p, bytes) else str(p) for p in frame]
                    cmd = parts[0].upper()
                    if cmd == "HELLO":
                        if "AUTH" in parts:
                            idx = parts.index("AUTH")
                            auth_user = parts[idx + 1]
                            auth_pass = parts[idx + 2]
                            auth_headers.append((auth_user, auth_pass))
                            authed_token = auth_pass
                            if auth_pass in revoked_tokens:
                                conn.sendall(b"-WRONGPASS invalid or revoked Entra token\r\n")
                                continue
                        conn.sendall(f"%2\r\n+server\r\n+{engine}\r\n+proto\r\n:3\r\n".encode("ascii"))
                    elif cmd == "AUTH":
                        auth_user = parts[1] if len(parts) > 2 else "default"
                        auth_pass = parts[2] if len(parts) > 2 else parts[1]
                        auth_headers.append((auth_user, auth_pass))
                        authed_token = auth_pass
                        if auth_pass in revoked_tokens:
                            conn.sendall(b"-WRONGPASS invalid or revoked Entra token\r\n")
                        else:
                            conn.sendall(b"+OK\r\n")
                    elif authed_token in revoked_tokens:
                        conn.sendall(b"-WRONGPASS invalid or revoked Entra token\r\n")
                    elif cmd == "CLIENT":
                        conn.sendall(b"+OK\r\n")
                    elif cmd == "PING":
                        conn.sendall(b"+PONG\r\n")
                    elif cmd == "SET":
                        raw_k = frame[1] if isinstance(frame[1], bytes) else str(frame[1]).encode("utf-8")
                        raw_v = frame[2] if isinstance(frame[2], bytes) else str(frame[2]).encode("utf-8")
                        store[raw_k] = raw_v
                        conn.sendall(b"+OK\r\n")
                    elif cmd == "GET":
                        raw_k = frame[1] if isinstance(frame[1], bytes) else str(frame[1]).encode("utf-8")
                        val = store.get(raw_k)
                        if val is None:
                            conn.sendall(b"$-1\r\n")
                        else:
                            conn.sendall(f"${len(val)}\r\n".encode("ascii") + val + b"\r\n")
                    else:
                        conn.sendall(b"+OK\r\n")
        finally:
            conn.close()

    def _accept_loop() -> None:
        while not stop_event.is_set():
            try:
                conn, _ = srv.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            conn.settimeout(0.2)
            threading.Thread(target=_handle_conn, args=(conn,), daemon=True).start()

    accept_thread = threading.Thread(target=_accept_loop, daemon=True)
    accept_thread.start()

    try:
        if engine == "redis":
            cfg: Any = RedisConfig(
                url=f"redis://127.0.0.1:{port}/0",
                username="oid-123",
                token_provider=provider,
            )
        else:
            cfg = ValkeyConfig(
                url=f"valkey://127.0.0.1:{port}/0",
                username="oid-123",
                token_provider=provider,
                enable_client_side_caching=False,
                enable_client_tracking=False,
            )
        driver: Any = _ENGINE_DRIVER_CLASSES[engine, mode](cfg)

        try:
            assert driver.config.token_provider is not None
            assert driver.config.token_provider.scope == AZURE_REDIS_SCOPE

            await settle(mode, driver.set("k1", "v1"))
            assert await settle(mode, driver.get("k1")) == b"v1"
            assert issued == ["test-token-placeholder-1"]
            assert auth_headers[-1] == ("oid-123", "test-token-placeholder-1")

            now[0] = 1480.0
            assert await settle(mode, driver.get("k1")) == b"v1"
            assert len(issued) == 2
            assert auth_headers[-1] == ("oid-123", "test-token-placeholder-2")

            now[0] = 1970.0
            await settle(mode, driver.reconnect())
            assert len(issued) == 3
            assert auth_headers[-1] == ("oid-123", "test-token-placeholder-3")

            revoked_tokens.add("test-token-placeholder-3")
            assert await settle(mode, driver.get("k1")) == b"v1"
            assert len(issued) == 4
            assert auth_headers[-1] == ("oid-123", "test-token-placeholder-4")

            assert seen_scopes == [AZURE_REDIS_SCOPE] * 4
            for tok in issued:
                assert tok not in repr(driver.config)
            assert "test-client-secret-placeholder" not in repr(driver.config)
        finally:
            await settle(mode, driver.close())
    finally:
        stop_event.set()
        srv.close()
        for sock in server_socks:
            sock.close()
        accept_thread.join(timeout=2.0)


@pytest.mark.parametrize("engine", ["redis", "valkey"])
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("use_tls", [False, True], ids=["plain", "tls"])
async def test_discover_sentinel_master_preserves_azure_entra_token_provider_and_refreshes(
    monkeypatch: pytest.MonkeyPatch,
    engine: Literal["redis", "valkey"],
    mode: Literal["sync", "async"],
    use_tls: bool,
) -> None:
    """discover_sentinel_master preserves Entra token_provider on config and passes refreshed bearer passwords."""
    now = [1000.0]
    issued: list[str] = []

    def _sync_fetch(scope: str) -> dict[str, Any]:
        assert scope == AZURE_REDIS_SCOPE
        tok = f"test-token-placeholder-{len(issued) + 1}"
        issued.append(tok)
        return {"access_token": tok, "expires_in": 600}

    async def _async_fetch(scope: str) -> dict[str, Any]:
        await asyncio.sleep(0)
        return _sync_fetch(scope)

    provider = AzureEntraTokenProvider(
        tenant_id="contoso.onmicrosoft.com",
        client_id="sentinel-client",
        client_secret="test-client-secret-placeholder",
        refresh_margin_seconds=120.0,
        clock=lambda: now[0],
        fetcher=_async_fetch if mode == "async" else _sync_fetch,
    )

    def _on_redis_execute(_client: _FakeRedisClient, cmd: Any) -> list[bytes]:
        assert cmd[:2] == ["SENTINEL", "get-master-addr-by-name"]
        return [b"10.0.0.41", b"6384"]

    def _on_valkey_execute(_client: Any, _parts: tuple[Any, ...]) -> list[bytes]:
        return [b"10.0.0.42", b"6385"]

    fake_mod: _FakeRedisModule | _FakeValkeyModule
    if engine == "redis":
        fake_mod = _FakeRedisModule(on_execute=_on_redis_execute)
        monkeypatch.setattr(redis_sync_mod, "ensure_module", lambda *_a, **_kw: fake_mod)
        monkeypatch.setattr(redis_async_mod, "ensure_module", lambda *_a, **_kw: fake_mod)
        scheme = "rediss" if use_tls else "redis"
        cfg: Any = RedisConfig(
            url=f"{scheme}://127.0.0.1:6379/2",
            username="oid-123",
            topology="sentinel",
            sentinel_master_name="mymaster",
            sentinel_nodes=(("127.0.0.1", 26379),),
            token_provider=provider,
        )
    else:
        fake_mod = _FakeValkeyModule(on_execute=_on_valkey_execute)
        monkeypatch.setattr(valkey_sync_mod, "ensure_module", lambda *_a, **_kw: fake_mod)
        monkeypatch.setattr(valkey_async_mod, "ensure_module", lambda *_a, **_kw: fake_mod)
        scheme = "valkeys" if use_tls else "valkey"
        cfg = ValkeyConfig(
            url=f"{scheme}://127.0.0.1:6379/2",
            username="oid-123",
            topology="sentinel",
            sentinel_master_name="mymaster",
            sentinel_nodes=(("127.0.0.1", 26379),),
            token_provider=provider,
        )

    driver: Any = _ENGINE_DRIVER_CLASSES[engine, mode](cfg)
    discovered = await settle(mode, driver.discover_sentinel_master())
    expected_addr = ("10.0.0.41", 6384) if engine == "redis" else ("10.0.0.42", 6385)
    assert discovered == expected_addr
    assert isinstance(driver.config.token_provider, AzureEntraTokenProvider)
    assert driver.config.token_provider.scope == AZURE_REDIS_SCOPE

    master_client = fake_mod.constructed_clients[-1]
    if engine == "redis":
        assert master_client.kwargs["username"] == "oid-123"
        assert master_client.kwargs["password"] == "test-token-placeholder-1"
        assert master_client.kwargs["enable_gcp_iam_auth"] is False
    else:
        assert master_client.cfg.kwargs["username"] == "oid-123"
        assert master_client.cfg.kwargs["password"] == "test-token-placeholder-1"
        assert master_client.cfg.kwargs["enable_gcp_memorystore_iam"] is False

    now[0] = 1480.0
    rediscovered = await settle(mode, driver.discover_sentinel_master())
    assert rediscovered == expected_addr
    refreshed_client = fake_mod.constructed_clients[-1]
    if engine == "redis":
        assert refreshed_client.kwargs["username"] == "oid-123"
        assert refreshed_client.kwargs["password"] == "test-token-placeholder-2"
    else:
        assert refreshed_client.cfg.kwargs["username"] == "oid-123"
        assert refreshed_client.cfg.kwargs["password"] == "test-token-placeholder-2"

    await settle(mode, driver.close())


@pytest.mark.parametrize(
    ("config_cls", "url", "kwargs", "expected"),
    [
        (RedisConfig, "redis://cache.internal:6379/0", {}, "compatible"),
        (RedisConfig, "redis://cache.internal:6379/0", {"tls_profile": "compatible"}, "compatible"),
        (RedisConfig, "rediss://cache.internal:6380/0", {"tls_profile": "strict"}, "strict"),
        (RedisConfig, "rediss://cache.internal:6380/0", {"tls_profile": " Strict "}, "strict"),
        (ValkeyConfig, "valkey://cache.internal:6379/0", {}, "compatible"),
        (ValkeyConfig, "valkeys://cache.internal:6380/0", {"tls_profile": "strict"}, "strict"),
    ],
)
def test_resp_config_tls_profile_accepted_combinations(
    config_cls: type[Any],
    url: str,
    kwargs: dict[str, Any],
    expected: str,
) -> None:
    """`RedisConfig` and `ValkeyConfig` accept `compatible` everywhere and `strict` on a TLS URL."""
    assert config_cls(url=url, **kwargs).tls_profile == expected


@pytest.mark.parametrize(
    ("config_cls", "url", "tls_profile", "match_pattern"),
    [
        (RedisConfig, "rediss://cache.internal:6380/0", "modern", "expected `compatible` or `strict`"),
        (RedisConfig, "redis://cache.internal:6379/0", "strict", "requires a TLS connection"),
        (RedisConfig, "unix:///var/run/redis.sock", "strict", "requires a TLS connection"),
        (ValkeyConfig, "valkeys://cache.internal:6380/0", "modern", "expected `compatible` or `strict`"),
        (ValkeyConfig, "valkey://cache.internal:6379/0", "strict", "requires a TLS connection"),
        (ValkeyConfig, "unix:///var/run/valkey.sock", "strict", "requires a TLS connection"),
    ],
)
def test_resp_config_tls_profile_rejected_combinations(
    config_cls: type[Any],
    url: str,
    tls_profile: str,
    match_pattern: str,
) -> None:
    """`RedisConfig` and `ValkeyConfig` reject an unknown profile and `strict` on a connection without TLS."""
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        config_cls(url=url, tls_profile=tls_profile)


@pytest.mark.parametrize(
    ("url", "kwargs", "expected"),
    [
        ("valkey://cache.internal:6379/0", {}, "compatible"),
        ("valkeys://cache.internal:6380/0", {"tls_profile": "strict"}, "strict"),
        ("valkey://cache.internal:6379/0", {"tls": True, "tls_profile": "strict"}, "strict"),
        ("valkeys://cache.internal:6380/0?tls_profile=strict", {}, "strict"),
    ],
)
def test_native_valkey_config_tls_profile_accepted(url: str, kwargs: dict[str, Any], expected: str) -> None:
    """Native `ValkeyClientConfig` reports the TLS profile selected by the keyword or the URL parameter."""
    assert native_valkey.ValkeyClientConfig(url=url, **kwargs).tls_profile == expected


@pytest.mark.parametrize(
    ("url", "kwargs", "match_pattern"),
    [
        ("valkeys://cache.internal:6380/0", {"tls_profile": "modern"}, "expected `compatible` or `strict`"),
        ("valkey://cache.internal:6379/0", {"tls_profile": "strict"}, "requires a TLS connection"),
        ("valkey://cache.internal:6379/0", {"tls": False, "tls_profile": "strict"}, "requires a TLS connection"),
        ("unix:///var/run/valkey.sock", {"tls_profile": "strict"}, "requires a TLS connection"),
        ("valkey://cache.internal:6379/0?tls_profile=strict", {}, "requires a TLS connection"),
    ],
)
def test_native_valkey_config_tls_profile_rejected(url: str, kwargs: dict[str, Any], match_pattern: str) -> None:
    """Native `ValkeyClientConfig` rejects an unknown profile and `strict` on a connection without TLS."""
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        native_valkey.ValkeyClientConfig(url=url, **kwargs)


@pytest.mark.parametrize("client_cls_name", ["SyncRedisClient", "AsyncRedisClient"])
@pytest.mark.parametrize(
    ("url", "tls_profile", "match_pattern"),
    [
        ("rediss://cache.internal:6380/0", "modern", "expected `compatible` or `strict`"),
        ("redis://cache.internal:6379/0", "strict", "requires a TLS connection"),
        ("unix:///var/run/redis.sock", "strict", "requires a TLS connection"),
    ],
)
def test_native_redis_client_tls_profile_rejected(
    client_cls_name: str,
    url: str,
    tls_profile: str,
    match_pattern: str,
) -> None:
    """Native Redis clients reject an unknown profile and `strict` on a connection without TLS."""
    client_cls = getattr(native_redis, client_cls_name)
    with pytest.raises(ImproperConfigurationError, match=match_pattern):
        client_cls(url, tls_profile=tls_profile)


@pytest.mark.parametrize("client_cls_name", ["SyncRedisClient", "AsyncRedisClient"])
@pytest.mark.parametrize(
    ("url", "tls_profile"),
    [
        ("redis://cache.internal:6379/0", "compatible"),
        ("rediss://cache.internal:6380/0", "compatible"),
        ("rediss://cache.internal:6380/0", "strict"),
    ],
)
def test_native_redis_client_tls_profile_accepted(client_cls_name: str, url: str, tls_profile: str) -> None:
    """Native Redis clients accept `compatible` everywhere and `strict` on a `rediss://` URL."""
    client = getattr(native_redis, client_cls_name)(url, tls_profile=tls_profile)
    assert client.closed is False


def test_resp_adapters_forward_tls_profile_to_native_clients() -> None:
    """Redis kwargs and the native Valkey config built by the adapters carry the configured TLS profile."""
    redis_cfg = RedisConfig(url="rediss://cache.internal:6380/0", tls_profile="strict")
    assert redis_core_mod.build_redis_client_kwargs(redis_cfg)["tls_profile"] == "strict"
    valkey_cfg = ValkeyConfig(url="valkeys://cache.internal:6380/0", tls_profile="strict")
    native_cfg = valkey_core_mod.build_valkey_client_config(native_valkey, valkey_cfg)
    assert native_cfg.tls_profile == "strict"


@pytest.mark.parametrize(
    "expected_exc",
    [
        OSError("bad fd"),
        RuntimeError("loop closed"),
        ValueError("invalid fd"),
    ],
)
async def test_async_redis_notify_detach_reader_suppresses_expected_loop_errors(expected_exc: Exception) -> None:
    """AsyncRedisNotificationSource.aclose suppresses OSError, RuntimeError, and ValueError from remove_reader."""
    source = AsyncRedisNotificationSource(client=cast("Any", _DummyNotifyClient()))
    source._reader_registered = True
    source._notifier_fd = 99
    source._loop = cast("Any", _FailingRemoveReaderLoop(expected_exc))
    await source.aclose()
    assert source._reader_registered is False
    assert source._notifier_fd == -1
    assert source._loop is None


async def test_async_redis_notify_detach_reader_propagates_unexpected_errors() -> None:
    """AsyncRedisNotificationSource.aclose propagates unexpected errors outside OSError/RuntimeError/ValueError."""
    source = AsyncRedisNotificationSource(client=cast("Any", _DummyNotifyClient()))
    source._reader_registered = True
    source._notifier_fd = 99
    source._loop = cast("Any", _FailingRemoveReaderLoop(TypeError("unexpected remove_reader bug")))
    with pytest.raises(TypeError, match="unexpected remove_reader bug"):
        await source.aclose()


def test_build_redis_client_kwargs_uses_effective_tracking_enabled() -> None:
    """build_redis_client_kwargs enables client-side caching when enable_client_tracking is True."""
    cfg = RedisConfig(enable_client_tracking=True)
    assert redis_core_mod.build_redis_client_kwargs(cfg)["enable_client_side_caching"] is True


async def test_async_redis_notification_source_pauses_and_resumes_reader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AsyncRedisNotificationSource pauses fd reads at max_queue_size and resumes below low water."""
    monkeypatch.setattr(redis_notify_mod, "ensure_module", lambda *_args, **_kwargs: object())
    r_fd, w_fd = os.pipe()
    os.set_blocking(r_fd, False)

    class _BackpressureListener:
        def __init__(self) -> None:
            self.closed = False
            self._next_op_id = 0
            self._completions: collections.deque[tuple[int, bool, str | None]] = collections.deque()
            self._messages: collections.deque[tuple[str, str, bytes, str | None]] = collections.deque()

        def notifier_fd(self) -> int:
            return r_fd

        def submit_subscribe(self, _channels: list[str]) -> int:
            self._next_op_id += 1
            self._completions.append((self._next_op_id, True, None))
            os.write(w_fd, b"\x01")
            return self._next_op_id

        def drain_completions(self) -> list[tuple[int, bool, str | None]]:
            items = list(self._completions)
            self._completions.clear()
            return items

        def drain_messages(self) -> list[tuple[str, str, bytes, str | None]]:
            items = list(self._messages)
            self._messages.clear()
            return items

        def close(self) -> None:
            self.closed = True

    class _BackpressureClient:
        def __init__(self, listener: _BackpressureListener) -> None:
            self._listener = listener

        def listener(self) -> _BackpressureListener:
            return self._listener

    loop = asyncio.get_running_loop()
    orig_add_reader = loop.add_reader
    orig_remove_reader = loop.remove_reader
    reader_events: list[str] = []

    def _spy_add(fd: int, callback: Callable[..., Any], *args: Any) -> None:
        if fd == r_fd:
            reader_events.append("add")
        orig_add_reader(fd, callback, *args)

    def _spy_remove(fd: int) -> bool:
        if fd == r_fd:
            reader_events.append("remove")
        return orig_remove_reader(fd)

    monkeypatch.setattr(loop, "add_reader", _spy_add)
    monkeypatch.setattr(loop, "remove_reader", _spy_remove)

    listener = _BackpressureListener()
    source = AsyncRedisNotificationSource(
        config=RedisNotifyConfig(channels=("jobs",), timeout_ms=25),
        client=cast("Any", _BackpressureClient(listener)),
        max_queue_size=4,
    )
    try:
        stream = source.listen()
        listener._messages.extend(("message", "jobs", f"m-{idx}".encode(), None) for idx in range(4))
        ev1 = await asyncio.wait_for(stream.__anext__(), timeout=1.0)
        assert ev1.payload == b"m-0"
        assert source._reader_paused is True
        assert reader_events == ["add", "remove"]

        ev2 = await asyncio.wait_for(stream.__anext__(), timeout=1.0)
        assert ev2.payload == b"m-1"
        assert source._reader_paused is True

        ev3 = await asyncio.wait_for(stream.__anext__(), timeout=1.0)
        assert ev3.payload == b"m-2"
        assert not cast("Any", source)._reader_paused
        assert reader_events == ["add", "remove", "add"]
        await source.aclose()
    finally:
        os.close(r_fd)
        os.close(w_fd)


def _read_resp_array(conn: socket.socket, buf: bytearray) -> list[bytes] | None:
    """Read and decode a single RESP multibulk array frame from a blocking TCP socket."""
    while True:
        newline_idx = buf.find(b"\r\n")
        if newline_idx != -1:
            header = bytes(buf[:newline_idx])
            if not header.startswith(b"*"):
                raise ValueError(f"Expected RESP array header, got {header!r}")
            count = int(header[1:])
            pos = newline_idx + 2
            parts: list[bytes] = []
            complete = True
            for _ in range(count):
                len_end = buf.find(b"\r\n", pos)
                if len_end == -1:
                    complete = False
                    break
                bulk_header = bytes(buf[pos:len_end])
                if not bulk_header.startswith(b"$"):
                    raise ValueError(f"Expected bulk string header, got {bulk_header!r}")
                length = int(bulk_header[1:])
                val_start = len_end + 2
                val_end = val_start + length
                if len(buf) < val_end + 2:
                    complete = False
                    break
                parts.append(bytes(buf[val_start:val_end]))
                pos = val_end + 2
            if complete:
                del buf[:pos]
                return parts
        chunk = conn.recv(4096)
        if not chunk:
            return None
        buf.extend(chunk)


@contextlib.contextmanager
def _tcp_resp_server(on_client: Callable[[socket.socket, threading.Event], None]) -> Any:
    """Run a threaded loopback TCP server invoking `on_client` per accepted socket."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(8)
    listener.settimeout(0.05)
    port = int(listener.getsockname()[1])
    stop_event = threading.Event()

    def _serve() -> None:
        workers: list[threading.Thread] = []
        while not stop_event.is_set():
            try:
                conn, _ = listener.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            worker = threading.Thread(target=on_client, args=(conn, stop_event), daemon=True)
            worker.start()
            workers.append(worker)
        for worker in workers:
            worker.join(timeout=1.0)

    thread = threading.Thread(target=_serve, daemon=True)
    thread.start()
    try:
        yield port
    finally:
        stop_event.set()
        with contextlib.suppress(OSError):
            listener.close()
        thread.join(timeout=2.0)


@contextlib.contextmanager
def _sentinel_primary_server() -> Any:
    """Run a local RESP primary socket server supporting HELLO, CLIENT, PING, ROLE, SET, and GET."""
    values: dict[bytes, bytes] = {}
    lock = threading.Lock()

    def _handle_client(conn: socket.socket, stop_event: threading.Event) -> None:
        conn.settimeout(1.0)
        buf = bytearray()
        try:
            while not stop_event.is_set():
                try:
                    args = _read_resp_array(conn, buf)
                except TimeoutError:
                    continue
                if args is None:
                    break
                cmd = args[0].decode("ascii", errors="replace").upper()
                if cmd == "HELLO":
                    conn.sendall(b"%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n")
                elif cmd == "CLIENT":
                    if len(args) >= 2 and args[1].upper() == b"ID":
                        conn.sendall(b":42\r\n")
                    else:
                        conn.sendall(b"+OK\r\n")
                elif cmd == "SUBSCRIBE" and len(args) >= 2:
                    channel = args[1]
                    conn.sendall(
                        b"*3\r\n$9\r\nsubscribe\r\n$"
                        + str(len(channel)).encode("ascii")
                        + b"\r\n"
                        + channel
                        + b"\r\n:1\r\n"
                    )
                elif cmd == "PING":
                    conn.sendall(b"+PONG\r\n")
                elif cmd == "ROLE":
                    conn.sendall(b"*1\r\n$6\r\nmaster\r\n")
                elif cmd == "SET" and len(args) >= 3:
                    with lock:
                        values[args[1]] = args[2]
                    conn.sendall(b"+OK\r\n")
                elif cmd == "GET" and len(args) >= 2:
                    with lock:
                        val = values.get(args[1])
                    if val is None:
                        conn.sendall(b"$-1\r\n")
                    else:
                        conn.sendall(b"$" + str(len(val)).encode("ascii") + b"\r\n" + val + b"\r\n")
                else:
                    conn.sendall(b"-ERR unknown command\r\n")
        finally:
            with contextlib.suppress(OSError):
                conn.close()

    with _tcp_resp_server(_handle_client) as port:
        yield port


@contextlib.contextmanager
def _sentinel_auth_server(
    *,
    primary_port: int,
    expected_username: str | None,
    expected_password: str,
    master_name: str = "mymaster",
) -> Any:
    """Run a local RESP Sentinel socket server validating AUTH/HELLO credentials."""
    seen_commands: list[list[bytes]] = []
    lock = threading.Lock()

    def _handle_client(conn: socket.socket, stop_event: threading.Event) -> None:
        conn.settimeout(1.0)
        buf = bytearray()
        authenticated = False
        try:
            while not stop_event.is_set():
                try:
                    args = _read_resp_array(conn, buf)
                except TimeoutError:
                    continue
                if args is None:
                    break
                with lock:
                    seen_commands.append(args)
                cmd = args[0].decode("ascii", errors="replace").upper()
                if cmd == "HELLO":
                    expected_user = (expected_username or "default").encode("utf-8")
                    if (
                        len(args) >= 5
                        and args[2].upper() == b"AUTH"
                        and args[3] == expected_user
                        and args[4] == expected_password.encode("utf-8")
                    ):
                        authenticated = True
                        conn.sendall(b"%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n")
                    else:
                        conn.sendall(b"-WRONGPASS invalid username-password pair\r\n")
                elif cmd == "AUTH":
                    expected_args = (
                        [b"AUTH", expected_username.encode("utf-8"), expected_password.encode("utf-8")]
                        if expected_username
                        else [b"AUTH", expected_password.encode("utf-8")]
                    )
                    if [args[0].upper(), *args[1:]] == expected_args:
                        authenticated = True
                        conn.sendall(b"+OK\r\n")
                    else:
                        conn.sendall(b"-WRONGPASS invalid username-password pair\r\n")
                elif cmd == "SENTINEL":
                    if not authenticated:
                        conn.sendall(b"-NOAUTH Authentication required.\r\n")
                    elif (
                        len(args) >= 3
                        and args[1].lower() == b"get-master-addr-by-name"
                        and args[2] == master_name.encode()
                    ):
                        port_bytes = str(primary_port).encode("ascii")
                        conn.sendall(
                            b"*2\r\n$9\r\n127.0.0.1\r\n$"
                            + str(len(port_bytes)).encode("ascii")
                            + b"\r\n"
                            + port_bytes
                            + b"\r\n"
                        )
                    else:
                        conn.sendall(b"$-1\r\n")
                elif cmd == "PING":
                    conn.sendall(b"+PONG\r\n")
                else:
                    conn.sendall(b"-ERR unsupported sentinel command\r\n")
        finally:
            with contextlib.suppress(OSError):
                conn.close()

    with _tcp_resp_server(_handle_client) as port:
        yield port, seen_commands


@pytest.mark.parametrize("config_cls", [BaseRESPConfig, RedisConfig, ValkeyConfig])
@pytest.mark.parametrize(
    ("sentinel_username", "sentinel_password"),
    [
        (None, "test-token-placeholder"),
        ("sentinel-user", "test-token-placeholder"),
        ("", None),
    ],
    ids=["password-only", "acl-user-and-pass", "empty-user-unset"],
)
def test_resp_config_accepts_sentinel_credentials_and_redacts_repr(
    config_cls: type[BaseRESPConfig],
    sentinel_username: str | None,
    sentinel_password: str | None,
) -> None:
    """BaseRESPConfig, RedisConfig, and ValkeyConfig accept Sentinel creds, fingerprint pool_key, and redact repr."""
    scheme = "valkey" if config_cls is ValkeyConfig else "redis"
    cfg = config_cls(
        url=f"{scheme}://localhost:6379/0",
        topology="sentinel",
        sentinel_master_name="mymaster",
        sentinel_username=sentinel_username,
        sentinel_password=sentinel_password,
    )
    assert cfg.sentinel_username == sentinel_username
    assert cfg.sentinel_password == sentinel_password
    rendered = repr(cfg)
    assert "test-token-placeholder" not in rendered

    key = cfg.pool_key()
    assert "test-token-placeholder" not in repr(key)
    if sentinel_username or sentinel_password is not None:
        assert key[-2:] == (sentinel_username or "", sentinel_password is not None)
    else:
        assert len(key) == 13


@pytest.mark.parametrize("config_cls", [BaseRESPConfig, RedisConfig, ValkeyConfig])
@pytest.mark.parametrize("sentinel_password", [None, ""])
def test_resp_config_rejects_sentinel_username_without_password(
    config_cls: type[BaseRESPConfig],
    sentinel_password: str | None,
) -> None:
    """BaseRESPConfig, RedisConfig, and ValkeyConfig reject non-empty sentinel_username without sentinel_password."""
    with pytest.raises(ImproperConfigurationError, match="sentinel_username requires sentinel_password"):
        config_cls(
            topology="sentinel",
            sentinel_master_name="mymaster",
            sentinel_username="sentinel-user",
            sentinel_password=sentinel_password,
        )


@pytest.mark.parametrize("client_cls_name", ["SyncRedisClient", "AsyncRedisClient"])
@pytest.mark.parametrize("sentinel_password", [None, ""])
def test_native_redis_client_rejects_sentinel_username_without_password(
    client_cls_name: str,
    sentinel_password: str | None,
) -> None:
    """SyncRedisClient and AsyncRedisClient reject non-empty sentinel_username without sentinel_password."""
    client_cls = getattr(native_redis, client_cls_name)
    with pytest.raises(ImproperConfigurationError, match="sentinel_username requires sentinel_password"):
        client_cls(
            "redis://127.0.0.1:6379/0",
            topology="sentinel",
            sentinel_master_name="mymaster",
            sentinel_nodes=[("127.0.0.1", 26379)],
            sentinel_username="sentinel-user",
            sentinel_password=sentinel_password,
        )


@pytest.mark.parametrize("client_cls_name", ["SyncRedisClient", "AsyncRedisClient"])
@pytest.mark.parametrize("protocol", [3, 2], ids=["resp3", "resp2"])
@pytest.mark.parametrize(
    ("sentinel_username", "sentinel_password"),
    [
        (None, "test-token-placeholder"),
        ("sentinel-user", "test-token-placeholder"),
    ],
    ids=["password-only", "acl-user-and-pass"],
)
async def test_native_redis_client_authenticates_against_local_sentinel_socket(
    resp3_server: "Resp3FakeServer",
    client_cls_name: str,
    protocol: int,
    sentinel_username: str | None,
    sentinel_password: str,
) -> None:
    """SyncRedisClient and AsyncRedisClient authenticate to Sentinel with forwarded credentials and reach primary."""
    with _sentinel_auth_server(
        primary_port=resp3_server.port,
        expected_username=sentinel_username,
        expected_password=sentinel_password,
    ) as (sentinel_port, seen_commands):
        client_cls = getattr(native_redis, client_cls_name)
        client = client_cls(
            "redis://127.0.0.1:6379/0",
            protocol=protocol,
            topology="sentinel",
            sentinel_master_name="mymaster",
            sentinel_nodes=[("127.0.0.1", sentinel_port)],
            sentinel_username=sentinel_username,
            sentinel_password=sentinel_password,
        )
        try:
            if client_cls_name == "SyncRedisClient":
                client.connect()
                assert client.set("sentinel-auth-key", f"ok-{protocol}") is True
                assert client.get("sentinel-auth-key") == f"ok-{protocol}".encode()
            else:
                await client.connect()
                assert await client.set("sentinel-auth-key", f"ok-{protocol}") is True
                assert await client.get("sentinel-auth-key") == f"ok-{protocol}".encode()
        finally:
            client.close()

        assert any(cmd[0].upper() == b"SENTINEL" for cmd in seen_commands)
        if protocol == 3:
            expected_user = (sentinel_username or "default").encode("utf-8")
            assert any(
                cmd[0].upper() == b"HELLO"
                and len(cmd) >= 5
                and cmd[3] == expected_user
                and cmd[4] == sentinel_password.encode("utf-8")
                for cmd in seen_commands
            )
        else:
            expected_auth = (
                [b"AUTH", sentinel_username.encode("utf-8"), sentinel_password.encode("utf-8")]
                if sentinel_username
                else [b"AUTH", sentinel_password.encode("utf-8")]
            )
            assert any([cmd[0].upper(), *cmd[1:]] == expected_auth for cmd in seen_commands)


@pytest.mark.parametrize("client_cls_name", ["SyncRedisClient", "AsyncRedisClient"])
async def test_native_redis_client_sentinel_wrong_password_fails(
    resp3_server: "Resp3FakeServer",
    client_cls_name: str,
) -> None:
    """SyncRedisClient and AsyncRedisClient fail Sentinel discovery when Sentinel rejects forwarded credentials."""
    with _sentinel_auth_server(
        primary_port=resp3_server.port,
        expected_username="sentinel-user",
        expected_password="test-token-placeholder",
    ) as (sentinel_port, _seen_commands):
        client_cls = getattr(native_redis, client_cls_name)
        client = client_cls(
            "redis://127.0.0.1:6379/0",
            topology="sentinel",
            sentinel_master_name="mymaster",
            sentinel_nodes=[("127.0.0.1", sentinel_port)],
            sentinel_username="sentinel-user",
            sentinel_password="wrong-token-placeholder",
        )
        try:
            with pytest.raises(DatabaseError, match="WRONGPASS"):
                if client_cls_name == "SyncRedisClient":
                    client.connect()
                else:
                    await client.connect()
        finally:
            client.close()


@pytest.mark.parametrize("dialect", ["redis", "valkey"])
def test_resp_adapters_forward_sentinel_credentials_to_native_configs(
    dialect: Literal["redis", "valkey"],
) -> None:
    """build_redis_client_kwargs and _build_valkey_client_config forward sentinel_username and sentinel_password."""
    if dialect == "redis":
        cfg = RedisConfig(
            url="redis://127.0.0.1:6379/0",
            topology="sentinel",
            sentinel_master_name="mymaster",
            sentinel_nodes=(("127.0.0.1", 26379),),
            sentinel_username="sentinel-user",
            sentinel_password="test-token-placeholder",
        )
        kwargs = redis_core_mod.build_redis_client_kwargs(cfg)
        assert kwargs["sentinel_username"] == "sentinel-user"
        assert kwargs["sentinel_password"] == "test-token-placeholder"
        return

    valkey_cfg = ValkeyConfig(
        url="valkey://127.0.0.1:6379/0",
        topology="sentinel",
        sentinel_master_name="mymaster",
        sentinel_nodes=(("127.0.0.1", 26379),),
        sentinel_username="sentinel-user",
        sentinel_password="test-token-placeholder",
    )
    native_cfg = valkey_core_mod.build_valkey_client_config(native_valkey, valkey_cfg)
    assert isinstance(native_cfg, native_valkey.ValkeyClientConfig)
    assert native_cfg.sentinel_service_name == "mymaster"


@pytest.mark.parametrize("dialect", ["redis", "valkey"])
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("protocol", [3, 2], ids=["resp3", "resp2"])
@pytest.mark.parametrize(
    ("sentinel_username", "sentinel_password"),
    [
        (None, "test-token-placeholder"),
        ("sentinel-user", "test-token-placeholder"),
    ],
    ids=["password-only", "acl-user-and-pass"],
)
async def test_resp_drivers_forward_sentinel_credentials_to_native_handshake(
    dialect: Literal["redis", "valkey"],
    mode: Literal["sync", "async"],
    protocol: Literal[2, 3],
    sentinel_username: str | None,
    sentinel_password: str,
) -> None:
    """Sync and Async Redis/Valkey drivers pass Sentinel credentials into native Sentinel handshakes."""
    with (
        _sentinel_primary_server() as primary_port,
        _sentinel_auth_server(
            primary_port=primary_port,
            expected_username=sentinel_username,
            expected_password=sentinel_password,
        ) as (sentinel_port, seen_commands),
    ):
        driver: SyncRedisDriver | AsyncRedisDriver | SyncValkeyDriver | AsyncValkeyDriver
        if dialect == "redis":
            redis_cfg = RedisConfig(
                url="redis://127.0.0.1:6379/0",
                protocol=protocol,
                topology="sentinel",
                sentinel_master_name="mymaster",
                sentinel_nodes=(("127.0.0.1", sentinel_port),),
                sentinel_username=sentinel_username,
                sentinel_password=sentinel_password,
            )
            driver = SyncRedisDriver(redis_cfg) if mode == "sync" else AsyncRedisDriver(redis_cfg)
        else:
            valkey_cfg = ValkeyConfig(
                url="valkey://127.0.0.1:6379/0",
                protocol=protocol,
                topology="sentinel",
                sentinel_master_name="mymaster",
                sentinel_nodes=(("127.0.0.1", sentinel_port),),
                sentinel_username=sentinel_username,
                sentinel_password=sentinel_password,
            )
            driver = SyncValkeyDriver(valkey_cfg) if mode == "sync" else AsyncValkeyDriver(valkey_cfg)

        key = f"sentinel-driver-{dialect}-{mode}-{protocol}"
        try:
            await settle(mode, driver.set(key, b"sentinel-ok"))
            assert await settle(mode, driver.get(key)) == b"sentinel-ok"
        finally:
            await settle(mode, driver.close())

        assert any(cmd[0].upper() == b"SENTINEL" for cmd in seen_commands)
        if protocol == 3:
            expected_user = (sentinel_username or "default").encode("utf-8")
            assert any(
                cmd[0].upper() == b"HELLO"
                and len(cmd) >= 5
                and cmd[3] == expected_user
                and cmd[4] == sentinel_password.encode("utf-8")
                for cmd in seen_commands
            )
        else:
            expected_auth = (
                [b"AUTH", sentinel_username.encode("utf-8"), sentinel_password.encode("utf-8")]
                if sentinel_username
                else [b"AUTH", sentinel_password.encode("utf-8")]
            )
            assert any([cmd[0].upper(), *cmd[1:]] == expected_auth for cmd in seen_commands)


@pytest.mark.parametrize("dialect", ["redis", "valkey"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_resp_drivers_sentinel_wrong_password_fails(
    resp3_server: "Resp3FakeServer",
    dialect: Literal["redis", "valkey"],
    mode: Literal["sync", "async"],
) -> None:
    """Sync and Async Redis/Valkey drivers surface WRONGPASS when Sentinel rejects forwarded credentials."""
    with _sentinel_auth_server(
        primary_port=resp3_server.port,
        expected_username="sentinel-user",
        expected_password="test-token-placeholder",
    ) as (sentinel_port, _seen_commands):
        driver: SyncRedisDriver | AsyncRedisDriver | SyncValkeyDriver | AsyncValkeyDriver
        if dialect == "redis":
            redis_cfg = RedisConfig(
                url="redis://127.0.0.1:6379/0",
                topology="sentinel",
                sentinel_master_name="mymaster",
                sentinel_nodes=(("127.0.0.1", sentinel_port),),
                sentinel_username="sentinel-user",
                sentinel_password="wrong-token-placeholder",
            )
            driver = SyncRedisDriver(redis_cfg) if mode == "sync" else AsyncRedisDriver(redis_cfg)
        else:
            valkey_cfg = ValkeyConfig(
                url="valkey://127.0.0.1:6379/0",
                topology="sentinel",
                sentinel_master_name="mymaster",
                sentinel_nodes=(("127.0.0.1", sentinel_port),),
                sentinel_username="sentinel-user",
                sentinel_password="wrong-token-placeholder",
            )
            driver = SyncValkeyDriver(valkey_cfg) if mode == "sync" else AsyncValkeyDriver(valkey_cfg)

        try:
            with pytest.raises(DatabaseError, match="WRONGPASS"):
                await settle(mode, driver.get("sentinel-wrong-pass"))
        finally:
            await settle(mode, driver.close())


@pytest.mark.parametrize(
    ("read_from_replicas", "enable_capa_redirect"),
    [
        (False, False),
        (True, False),
        (False, True),
        (True, True),
    ],
    ids=["defaults", "replicas-only", "capa-only", "both"],
)
@pytest.mark.parametrize("config_shape", ["url", "cluster_nodes"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_redis_routing_flags_forward_to_sync_and_async_client_factories(
    monkeypatch: pytest.MonkeyPatch,
    read_from_replicas: bool,
    enable_capa_redirect: bool,
    config_shape: Literal["url", "cluster_nodes"],
    mode: Literal["sync", "async"],
) -> None:
    """read_from_replicas and enable_capa_redirect reach both Redis client factories without altering max_redirections."""
    fake_mod = _FakeRedisModule()
    monkeypatch.setattr(redis_sync_mod, "ensure_module", lambda *_args, **_kwargs: fake_mod)

    if config_shape == "url":
        cfg = RedisConfig.from_url(
            "redis://127.0.0.1:6379/0",
            read_from_replicas=read_from_replicas,
            enable_capa_redirect=enable_capa_redirect,
            max_redirections=7,
        )
    else:
        cfg = RedisConfig(
            url="redis://127.0.0.1:7000/0",
            topology="cluster",
            cluster_nodes=(("127.0.0.1", 7000), ("127.0.0.1", 7001)),
            read_from_replicas=read_from_replicas,
            enable_capa_redirect=enable_capa_redirect,
            max_redirections=0,
        )

    expected_retries = 7 if config_shape == "url" else 0
    kwargs = redis_core_mod.build_redis_client_kwargs(cfg)
    assert kwargs["read_from_replicas"] is read_from_replicas
    assert kwargs["enable_capa_redirect"] is enable_capa_redirect
    assert kwargs["max_redirections"] == expected_retries

    driver: SyncRedisDriver | AsyncRedisDriver = SyncRedisDriver(cfg) if mode == "sync" else AsyncRedisDriver(cfg)
    try:
        assert len(fake_mod.constructed_clients) == 1
        client_kwargs = fake_mod.constructed_clients[0].kwargs
        assert client_kwargs["read_from_replicas"] is read_from_replicas
        assert client_kwargs["enable_capa_redirect"] is enable_capa_redirect
        assert client_kwargs["max_redirections"] == expected_retries
    finally:
        if mode == "async":
            await cast("AsyncRedisDriver", driver).aclose()
        else:
            cast("SyncRedisDriver", driver).close()


def test_redis_routing_flags_native_construction_pool_key_and_valkey_isolation() -> None:
    """Native Redis clients accept routing flags, pool_key separates all combinations, and Valkey stays unchanged."""
    default_cfg = RedisConfig(url="redis://127.0.0.1:6379/0")
    assert default_cfg.read_from_replicas is False
    assert default_cfg.enable_capa_redirect is False
    assert default_cfg.pool_key() == ("redis", "redis://127.0.0.1:6379/0")

    combos = [
        RedisConfig(
            url="redis://127.0.0.1:6379/0",
            read_from_replicas=r,
            enable_capa_redirect=c,
        )
        for r in (False, True)
        for c in (False, True)
    ]
    keys = [cfg.pool_key() for cfg in combos]
    assert len(set(keys)) == 4

    cluster_combos = [
        RedisConfig(
            url="redis://127.0.0.1:7000/0",
            topology="cluster",
            cluster_nodes=(("127.0.0.1", 7000),),
            read_from_replicas=r,
            enable_capa_redirect=c,
        )
        for r in (False, True)
        for c in (False, True)
    ]
    assert len({cfg.pool_key() for cfg in cluster_combos}) == 4

    for cfg in combos:
        kwargs = redis_core_mod.build_redis_client_kwargs(cfg)
        sync_client = native_redis.SyncRedisClient(**kwargs)
        async_client = native_redis.AsyncRedisClient(**kwargs)
        try:
            assert sync_client.closed is False
            assert async_client.closed is False
        finally:
            sync_client.close()
            async_client.close()

    valkey_cfg = ValkeyConfig(url="valkey://127.0.0.1:6379/0", max_redirections=3)
    assert not hasattr(valkey_cfg, "read_from_replicas")
    assert not hasattr(valkey_cfg, "enable_capa_redirect")
    assert valkey_cfg.pool_key() == ("valkey", "valkey://127.0.0.1:6379/0")
    native_valkey_cfg = valkey_core_mod.build_valkey_client_config(native_valkey, valkey_cfg)
    assert isinstance(native_valkey_cfg, native_valkey.ValkeyClientConfig)
    with pytest.raises(TypeError):
        ValkeyConfig(url="valkey://127.0.0.1:6379/0", **cast("Any", {"read_from_replicas": True}))
    with pytest.raises(TypeError):
        ValkeyConfig(url="valkey://127.0.0.1:6379/0", **cast("Any", {"enable_capa_redirect": True}))


@pytest.mark.parametrize("engine", ["redis", "valkey"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_resp_hot_commands_bypass_run_with_client_when_no_token_provider(
    monkeypatch: pytest.MonkeyPatch,
    resp3_server: "Resp3FakeServer",
    engine: Literal["redis", "valkey"],
    mode: Literal["sync", "async"],
) -> None:
    """Hot RESP commands dispatch directly to self._client without _run_with_client or _call_with_retry."""
    cfg: Any = (
        RedisConfig(url=resp3_server.redis_url)
        if engine == "redis"
        else ValkeyConfig(url=resp3_server.valkey_url, enable_client_side_caching=False, enable_client_tracking=False)
    )
    driver_cls = _ENGINE_DRIVER_CLASSES[engine, mode]
    driver: Any = driver_cls(cfg)
    assert driver._token_provider is None

    def _forbidden(*_args: Any, **_kwargs: Any) -> Any:
        msg = "Hot RESP command must bypass _run_with_client and _call_with_retry when _token_provider is None"
        raise AssertionError(msg)

    monkeypatch.setattr(driver_cls, "_run_with_client", _forbidden)
    monkeypatch.setattr(driver_cls, "_call_with_retry", _forbidden)
    try:
        await settle(mode, driver.set("direct:k", "direct:v", ex=30))
        assert await settle(mode, driver.get("direct:k")) == b"direct:v"
        assert 0 < await settle(mode, driver.pttl("direct:k")) <= 30000
        assert await settle(mode, driver.publish("direct:ch", b"msg")) == 0
        assert (
            await settle(mode, driver.eval_script("return redis.call('get', KEYS[1])", keys=["direct:k"]))
            == b"direct:v"
        )
        cursor, keys = await settle(mode, driver.scan(0, match="direct:*"))
        assert cursor == 0
        assert "direct:k" in keys
        assert await settle(mode, driver.delete("direct:k")) is True
        assert await settle(mode, driver.get("direct:k")) is None
        await settle(mode, driver.set("direct:u", "1"))
        assert await settle(mode, driver.unlink("direct:u")) == 1
        pipe_res = await settle(mode, driver.execute_pipeline([("SET", "direct:p", "2"), ("GET", "direct:p")]))
        assert pipe_res == ["OK", b"2"]
        await settle(mode, driver.flushdb())
        assert await settle(mode, driver.get("direct:p")) is None
    finally:
        await settle(mode, driver.close())


def test_resp_effective_database_token_provider_uses_attribute_checks() -> None:
    """BaseRESPConfig.effective_database_token_provider checks resolve_sync/resolve_async without Protocol reflection."""

    class _DuckTokenProvider:
        def resolve_sync(self, *, force_refresh: bool = False) -> str:
            _ = force_refresh
            return "tok"

        async def resolve_async(self, *, force_refresh: bool = False) -> str:
            _ = force_refresh
            return "tok"

    duck = _DuckTokenProvider()
    cfg = RedisConfig(url="redis://127.0.0.1:6379/0", token_provider=duck)
    resolved_provider: object = cfg.effective_database_token_provider
    assert resolved_provider is duck

    plain_callable_cfg = RedisConfig(url="redis://127.0.0.1:6379/0", token_provider=lambda: "tok")
    assert plain_callable_cfg.effective_database_token_provider is None

    empty_cfg = RedisConfig(url="redis://127.0.0.1:6379/0")
    assert empty_cfg.effective_database_token_provider is None


def test_sync_resp_concurrent_auth_retry_serializes_apply_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent sync threads hitting auth rejection serialize _apply_token and reconnect once."""

    class _ConcurrentTokenProvider:
        def __init__(self) -> None:
            self._lock = threading.Lock()
            self._token = "tok-1"
            self.force_refresh_calls = 0
            self.invalidate_calls = 0

        def invalidate(self) -> None:
            with self._lock:
                self.invalidate_calls += 1

        def resolve_sync(self, *, force_refresh: bool = False) -> str:
            with self._lock:
                if force_refresh:
                    self.force_refresh_calls += 1
                    self._token = f"tok-{self.force_refresh_calls + 1}"
                return self._token

        async def resolve_async(self, *, force_refresh: bool = False) -> str:
            return self.resolve_sync(force_refresh=force_refresh)

    worker_count = 4
    wrongpass_barrier = threading.Barrier(worker_count, timeout=5.0)
    reconnect_lock = threading.Lock()
    active_reconnects = 0
    max_active_reconnects = 0

    class _ConcurrentFakeSyncClient:
        def __init__(self, **kwargs: Any) -> None:
            self.password: str | None = kwargs.get("password")
            self.reconnect_calls: list[str | None] = []
            self.closed = False

        def get(self, key: str) -> bytes | None:
            if self.password == "tok-1":
                wrongpass_barrier.wait()
                msg = "WRONGPASS invalid username-password pair"
                raise DatabaseError(msg)
            return f"{key}:{self.password}".encode()

        def reconnect(self, password: str | None = None) -> None:
            nonlocal active_reconnects, max_active_reconnects
            with reconnect_lock:
                active_reconnects += 1
                max_active_reconnects = max(max_active_reconnects, active_reconnects)
            try:
                self.reconnect_calls.append(password)
                self.password = password
            finally:
                with reconnect_lock:
                    active_reconnects -= 1

        def close(self) -> None:
            self.closed = True

    class _FakeMod:
        SyncRedisClient = _ConcurrentFakeSyncClient

    monkeypatch.setattr(redis_sync_mod, "ensure_module", lambda *_a, **_kw: _FakeMod)
    provider = _ConcurrentTokenProvider()
    driver = SyncRedisDriver(RedisConfig(url="redis://127.0.0.1:6379/0", username="u", token_provider=provider))
    assert driver._client_token == "tok-1"

    barrier = threading.Barrier(worker_count)
    results: list[bytes | None] = [None] * worker_count
    errors: list[BaseException] = []

    def _worker(idx: int) -> None:
        try:
            barrier.wait(timeout=2.0)
            results[idx] = driver.get("k")
        except (DatabaseError, RuntimeError, AssertionError, threading.BrokenBarrierError) as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(worker_count)]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=5.0)

    assert not errors
    assert results == [b"k:tok-2"] * worker_count
    assert provider.force_refresh_calls == 1
    assert provider.invalidate_calls == 1
    assert cast("Any", driver._client).reconnect_calls == ["tok-2"]
    assert max_active_reconnects == 1
    assert driver._client_token == "tok-2"
    driver.close()


async def test_async_resp_concurrent_auth_retry_serializes_apply_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent async tasks hitting auth rejection serialize _apply_token and swap clients once."""

    class _ConcurrentAsyncTokenProvider:
        def __init__(self) -> None:
            self._token = "tok-1"
            self.force_refresh_calls = 0
            self.invalidate_calls = 0

        def invalidate(self) -> None:
            self.invalidate_calls += 1

        def resolve_sync(self, *, force_refresh: bool = False) -> str:
            if force_refresh:
                self.force_refresh_calls += 1
                self._token = f"tok-{self.force_refresh_calls + 1}"
            return self._token

        async def resolve_async(self, *, force_refresh: bool = False) -> str:
            await checkpoint()
            return self.resolve_sync(force_refresh=force_refresh)

    created_clients: list[Any] = []
    wrongpass_barrier = asyncio.Barrier(4)

    class _ConcurrentFakeAsyncValkeyClient:
        def __init__(self, cfg: Any) -> None:
            self.password: str | None = cfg.kwargs.get("password")
            self.close_calls = 0
            created_clients.append(self)

        async def get(self, key: str) -> bytes | None:
            if self.password != "tok-2":
                await asyncio.wait_for(wrongpass_barrier.wait(), timeout=5.0)
                msg = "WRONGPASS invalid username-password pair"
                raise DatabaseError(msg)
            return f"{key}:{self.password}".encode()

        async def close(self) -> None:
            await checkpoint()
            self.close_calls += 1

    class _FakeMod:
        ValkeyClientConfig = _FakeValkeyClientConfig
        AsyncValkeyClient = _ConcurrentFakeAsyncValkeyClient

    monkeypatch.setattr(valkey_async_mod, "ensure_module", lambda *_a, **_kw: _FakeMod)
    provider = _ConcurrentAsyncTokenProvider()
    driver = AsyncValkeyDriver(ValkeyConfig(url="valkey://127.0.0.1:6379/0", username="u", token_provider=provider))
    await driver._apply_token("tok-1")
    assert driver._client_token == "tok-1"
    initial_count = len(created_clients)

    results = await asyncio.gather(*(driver.get("k") for _ in range(4)))
    assert results == [b"k:tok-2"] * 4
    assert provider.force_refresh_calls == 1
    assert provider.invalidate_calls == 1
    assert len(created_clients) == initial_count + 1
    assert created_clients[initial_count - 1].close_calls == 1
    assert driver._client_token == "tok-2"
    await driver.close()


@pytest.mark.parametrize("engine", ["redis", "valkey"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_resp_attach_broker_updates_broker_kind_and_rejects_invalid(
    resp3_server: "Resp3FakeServer",
    engine: Literal["redis", "valkey"],
    mode: Literal["sync", "async"],
) -> None:
    """attach_broker classifies the broker into _broker_kind and rejects unsupported broker types."""
    cfg: Any = (
        RedisConfig(url=resp3_server.redis_url)
        if engine == "redis"
        else ValkeyConfig(url=resp3_server.valkey_url, enable_client_side_caching=False, enable_client_tracking=False)
    )
    driver: Any = _ENGINE_DRIVER_CLASSES[engine, mode](cfg)
    try:
        broker: object = driver._broker
        assert broker is None
        assert driver._broker_kind == CommonDriverMixin._classify_driver_broker(None)

        sync_broker = RecordingBroker()
        driver.attach_broker(sync_broker)
        broker = driver._broker
        assert broker is sync_broker
        assert driver._broker_kind == CommonDriverMixin._classify_driver_broker(sync_broker)
        assert driver._broker_kind != CommonDriverMixin._classify_driver_broker(None)

        async_broker = AsyncRecordingBroker()
        driver.attach_broker(async_broker)
        broker = driver._broker
        assert broker is async_broker
        assert driver._broker_kind == CommonDriverMixin._classify_driver_broker(async_broker)

        with pytest.raises(TypeError, match="Unsupported broker type"):
            driver.attach_broker(object())
        broker = driver._broker
        assert broker is async_broker
        assert driver._broker_kind == CommonDriverMixin._classify_driver_broker(async_broker)
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("body_fails", [False, True], ids=["clean-exit", "error-exit"])
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("engine", ["redis", "valkey"])
async def test_resp_driver_context_manager_closes_and_propagates_errors(
    resp3_server: "Resp3FakeServer",
    monkeypatch: pytest.MonkeyPatch,
    engine: Literal["redis", "valkey"],
    mode: Literal["sync", "async"],
    body_fails: bool,
) -> None:
    """Drivers enter as themselves, close once on exit, and let body exceptions through."""
    driver_cls = _ENGINE_DRIVER_CLASSES[engine, mode]
    driver = driver_cls(
        RedisConfig(url=resp3_server.redis_url) if engine == "redis" else ValkeyConfig(url=resp3_server.valkey_url)
    )
    closed: list[Any] = []
    original_close = driver_cls.close

    def _recording_close(self: Any) -> Any:
        closed.append(self)
        return original_close(self)

    monkeypatch.setattr(driver_cls, "close", _recording_close)

    async def _use(entered: Any) -> None:
        assert entered is driver
        assert await settle(mode, entered.set("ctx", b"1")) is not False
        assert closed == []
        if body_fails:
            raise RuntimeError("body failed")

    with pytest.raises(RuntimeError, match="body failed") if body_fails else contextlib.nullcontext():
        if mode == "sync":
            with driver as entered:
                await _use(entered)
        else:
            async with driver as entered:
                await _use(entered)
    assert closed == [driver]


@pytest.mark.parametrize(
    ("caching", "tracking", "expected"),
    [(True, True, True), (True, False, False), (False, True, False), (False, False, False)],
)
def test_valkey_client_tracking_requires_both_flags(caching: bool, tracking: bool, expected: bool) -> None:
    """The native client enables tracking only when caching and tracking are both on."""
    config = ValkeyConfig(
        url="valkey://127.0.0.1:6379/0", enable_client_side_caching=caching, enable_client_tracking=tracking
    )
    native_config = valkey_core_mod.build_valkey_client_config(native_valkey, config)
    assert config.effective_tracking_enabled is expected
    assert native_config.client_tracking_enabled is expected
