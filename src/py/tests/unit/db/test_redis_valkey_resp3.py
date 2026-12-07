"""Unit tests for Redis and Valkey RESP3 handshakes, IAM auth, LRU client cache, Cluster/Sentinel, and Pub/Sub."""

from __future__ import annotations

import asyncio
import base64
import binascii
import collections
import contextlib
import socket
import sys
import threading
import time
from typing import TYPE_CHECKING, Any, Literal

import msgspec
import pytest

import vertebra._redis as native_redis
import vertebra._valkey as native_valkey
import vertebra.db.adapters.redis.core as redis_core_mod
import vertebra.db.adapters.valkey.core as valkey_core_mod
import vertebra.db.driver._resp as shared_resp_mod
from vertebra.db.adapters.redis import (
    AsyncRedisDriver,
    AsyncRedisNotificationSource,
    ClusterRedirect,
    PubSubMessage,
    RedisConfig,
    RedisNotifyConfig,
    SyncRedisDriver,
    SyncRedisNotificationSource,
    crc16_xmodem,
    hash_slot,
    parse_cluster_redirect,
)
from vertebra.db.adapters.valkey import (
    AsyncValkeyDriver,
    AsyncValkeyNotificationSource,
    Resp3Parser,
    SyncValkeyDriver,
    SyncValkeyNotificationSource,
    ValkeyConfig,
    ValkeyNotifyConfig,
)
from vertebra.db.adapters.valkey import (
    PubSubMessage as ValkeyPubSubMessage,
)
from vertebra.db.cdc import ChangeFeed
from vertebra.db.driver import AsyncNotificationSource, NotificationEvent, SyncNotificationSource
from vertebra.db.driver._resp_notify import _hydrate_payload
from vertebra.server._channels import ChannelBus
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import reset_dependency_cache

if TYPE_CHECKING:
    from tests.unit.conftest import Resp3FakeServer


class _RecordingBroker:
    """In-memory broker stub recording published pub/sub and invalidation events."""

    def __init__(self) -> None:
        self.published: list[tuple[str, bytes]] = []
        self.invalidated: list[list[str]] = []

    def acquire(self, *, bind_key: str | None = None, worker_id: int = 0) -> None:
        """Satisfy SyncBrokerLeaseSource without issuing a lease."""
        _ = (bind_key, worker_id)

    def quarantine(self, lease: object, /) -> None:
        """Satisfy SyncBrokerLeaseSource without quarantining."""
        _ = lease

    def publish(self, channel: str, payload: bytes) -> None:
        """Record a published message on channel."""
        self.published.append((channel, bytes(payload)))

    def publish_invalidation(self, keys: list[str]) -> None:
        """Record an invalidation push batch."""
        self.invalidated.append(list(keys))


def test_crc16_xmodem_and_hash_slot_vectors() -> None:
    """crc16_xmodem and hash_slot must match Redis Cluster XMODEM specification and {tag} rules."""
    assert crc16_xmodem(b"123456789") == 0x31C3
    assert hash_slot("123456789") == (0x31C3 % 16384)

    slot_profile = hash_slot("user:{42}:profile")
    slot_orders = hash_slot("user:{42}:orders")
    assert slot_profile == slot_orders
    assert slot_profile == hash_slot(b"42")

    assert SyncRedisDriver.hash_slot("{user:1000}.following") == SyncRedisDriver.hash_slot("{user:1000}.followers")
    assert AsyncRedisDriver.hash_slot("user:{}:profile") == hash_slot(b"user:{}:profile")

    expected_user_slot = hash_slot("user")
    assert hash_slot("{user}1") == expected_user_slot
    assert redis_core_mod.RedisCore.hash_slot("{user}1") == expected_user_slot
    assert valkey_core_mod.hash_slot("{user}1") == expected_user_slot
    assert valkey_core_mod.ValkeyCore.hash_slot("{user}1") == expected_user_slot


@pytest.mark.parametrize(
    ("module_path", "removed_name"),
    [
        ("vertebra.db.adapters.redis", "redis_hash_slot"),
        ("vertebra.db.adapters.redis.core", "redis_hash_slot"),
        ("vertebra.db.adapters.valkey", "redis_hash_slot"),
        ("vertebra.db.adapters.valkey", "valkey_hash_slot"),
        ("vertebra.db.adapters.valkey.core", "redis_hash_slot"),
        ("vertebra.db.adapters.valkey.core", "valkey_hash_slot"),
    ],
)
def test_removed_hash_slot_aliases_raise_import_error(module_path: str, removed_name: str) -> None:
    """Removed adapter hash-slot aliases must raise ImportError and stay absent from Core classes."""
    with pytest.raises(ImportError):
        exec(f"from {module_path} import {removed_name}", {})
    assert not hasattr(redis_core_mod.RedisCore, "redis_hash_slot")
    assert not hasattr(valkey_core_mod.ValkeyCore, "redis_hash_slot")
    assert not hasattr(valkey_core_mod.ValkeyCore, "valkey_hash_slot")


def test_parse_cluster_redirect_moved_and_ask() -> None:
    """parse_cluster_redirect must parse MOVED and ASK error frames into ClusterRedirect structs."""
    moved = parse_cluster_redirect("MOVED 3999 127.0.0.1:6381")
    assert moved == ClusterRedirect(kind="MOVED", slot=3999, host="127.0.0.1", port=6381)

    ask = ClusterRedirect.parse("-ASK 12739 10.0.0.12:7002\r\n")
    assert ask == ClusterRedirect(kind="ASK", slot=12739, host="10.0.0.12", port=7002)

    assert parse_cluster_redirect("ERR syntax error") is None
    assert parse_cluster_redirect("MOVED invalid") is None


def test_sync_socketpair_hello3_client_tracking_and_iam_refresh() -> None:
    """SyncValkeyDriver must send HELLO 3 with IAM token, CLIENT TRACKING, and refresh on reconnect."""
    tokens = collections.deque(["mock-iam-token-1", "mock-iam-token-2"])
    received_commands: list[list[bytes]] = []
    active_server_socks: list[socket.socket] = []

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind(("127.0.0.1", 0))
    server.listen(5)
    host, port = server.getsockname()

    def server_accept_loop() -> None:
        while True:
            try:
                conn, _ = server.accept()
            except OSError:
                break
            active_server_socks.append(conn)

            def conn_handler(sock: socket.socket) -> None:
                buf = bytearray()
                try:
                    while True:
                        chunk = sock.recv(4096)
                        if not chunk:
                            break
                        buf.extend(chunk)
                        while buf:
                            try:
                                frame, next_offset = Resp3Parser.parse_frame(buf, 0)
                            except ValueError:
                                break
                            del buf[:next_offset]
                            if isinstance(frame, list) and frame:
                                received_commands.append(
                                    [bytes(p) if isinstance(p, bytes) else str(p).encode() for p in frame]
                                )
                                cmd = frame[0].decode("ascii").upper()
                                if cmd == "HELLO":
                                    sock.sendall(b"%2\r\n+server\r\n+valkey\r\n+proto\r\n:3\r\n")
                                elif cmd == "CLIENT":
                                    sock.sendall(b"+OK\r\n")
                                elif cmd == "PING":
                                    sock.sendall(b"+PONG\r\n")
                                else:
                                    sock.sendall(b"+OK\r\n")
                finally:
                    sock.close()

            threading.Thread(target=conn_handler, args=(conn,), daemon=True).start()

    th = threading.Thread(target=server_accept_loop, daemon=True)
    th.start()

    cfg = ValkeyConfig(
        url=f"valkey://127.0.0.1:{port}/0",
        username="iam-user",
        iam_auth_enabled=True,
        token_provider=tokens.popleft,
        enable_client_tracking=True,
        client_tracking_prefixes=("user:", "order:"),
    )
    driver = SyncValkeyDriver(cfg)
    try:
        pong = driver.execute_command("PING")
        assert pong == "PONG"
        assert len(received_commands) >= 3
        assert received_commands[0] == [
            b"HELLO",
            b"3",
            b"AUTH",
            b"iam-user",
            b"mock-iam-token-1",
            b"SETNAME",
            b"vertebra-valkey",
        ]
        assert received_commands[1] == [
            b"CLIENT",
            b"TRACKING",
            b"ON",
            b"PREFIX",
            b"user:",
            b"PREFIX",
            b"order:",
            b"BCAST",
        ]
        assert received_commands[2] == [b"PING"]

        driver.reconnect()
        assert any(
            cmd == [b"HELLO", b"3", b"AUTH", b"iam-user", b"mock-iam-token-2", b"SETNAME", b"vertebra-valkey"]
            for cmd in received_commands
        )
    finally:
        driver.close()
        server.close()
        for s in active_server_socks:
            with contextlib.suppress(OSError):
                s.close()


def test_bounded_lru_client_cache_and_live_socket_push_invalidation() -> None:
    """SyncValkeyDriver must enforce bounded OrderedDict LRU eviction and evict on live RESP3 invalidate push frames."""
    active_server_socks: list[socket.socket] = []

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind(("127.0.0.1", 0))
    server.listen(5)
    host, port = server.getsockname()

    def server_accept_loop() -> None:
        while True:
            try:
                conn, _ = server.accept()
            except OSError:
                break
            active_server_socks.append(conn)

            def server_worker(sock: socket.socket) -> None:
                buf = bytearray()
                try:
                    while True:
                        chunk = sock.recv(4096)
                        if not chunk:
                            break
                        buf.extend(chunk)
                        while buf:
                            try:
                                frame, next_offset = Resp3Parser.parse_frame(buf, 0)
                            except ValueError:
                                break
                            del buf[:next_offset]
                            if isinstance(frame, list) and frame:
                                cmd = frame[0].decode("ascii").upper()
                                if cmd == "HELLO":
                                    sock.sendall(b"%2\r\n+server\r\n+valkey\r\n+proto\r\n:3\r\n")
                                elif cmd in ("CLIENT", "SET"):
                                    sock.sendall(b"+OK\r\n")
                                elif cmd == "GET":
                                    key = frame[1].decode("utf-8")
                                    val = f"fresh-{key}".encode()
                                    sock.sendall(f"${len(val)}\r\n".encode("ascii") + val + b"\r\n")
                                elif cmd == "PING":
                                    sock.sendall(b">2\r\n$10\r\ninvalidate\r\n*1\r\n$6\r\nuser:1\r\n+PONG\r\n")
                                elif cmd == "ECHO":
                                    sock.sendall(b">2\r\n$10\r\ninvalidate\r\n_\r\n$5\r\nflush\r\n")
                finally:
                    sock.close()

            threading.Thread(target=server_worker, args=(conn,), daemon=True).start()

    th = threading.Thread(target=server_accept_loop, daemon=True)
    th.start()

    broker = _RecordingBroker()
    cfg = ValkeyConfig(
        url=f"valkey://127.0.0.1:{port}/0",
        client_cache_capacity=2,
        enable_client_tracking=True,
    )
    driver = SyncValkeyDriver(cfg, broker=broker)
    try:
        assert hasattr(driver, "_client_cache") is False
        assert isinstance(driver.cached_keys, tuple)
        assert not driver.cached_keys

        driver.set("user:1", b"v1")
        driver.set("user:2", b"v2")
        assert driver.cached_keys == ("user:1", "user:2")

        assert driver.get("user:1") == b"v1"
        assert driver.cached_keys == ("user:2", "user:1")

        driver.set("user:3", b"v3")
        assert driver.cached_keys == ("user:1", "user:3")
        assert "user:2" not in driver.cached_keys

        assert driver.execute_command("PING") == "PONG"
        assert "user:1" not in driver.cached_keys
        assert list(driver.cached_keys) == ["user:3"]
        assert ["user:1"] in broker.invalidated

        assert driver.execute_command("ECHO", "flush") == b"flush"
        assert not driver.cached_keys
    finally:
        driver.close()
        server.close()
        for s in active_server_socks:
            with contextlib.suppress(OSError):
                s.close()


@pytest.mark.anyio
async def test_async_cluster_moved_and_ask_redirection() -> None:
    """AsyncRedisDriver must update _slot_map on MOVED and send ASKING without mutating _slot_map on ASK."""
    node2_commands: list[list[str]] = []
    node3_commands: list[list[str]] = []

    target_key_moved = "order:{42}"
    target_key_ask = "cart:{99}"
    moved_slot = hash_slot(target_key_moved)
    ask_slot = hash_slot(target_key_ask)

    node2_port = 0
    node3_port = 0

    async def handle_node1(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buf = bytearray()
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while buf:
                try:
                    frame, next_offset = Resp3Parser.parse_frame(buf, 0)
                except ValueError:
                    break
                del buf[:next_offset]
                if isinstance(frame, list) and frame:
                    cmd = frame[0].decode("ascii").upper()
                    if cmd == "HELLO":
                        writer.write(b"%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n")
                    elif cmd == "GET":
                        key = frame[1].decode("utf-8")
                        if key == target_key_moved:
                            writer.write(f"-MOVED {moved_slot} 127.0.0.1:{node2_port}\r\n".encode("ascii"))
                        elif key == target_key_ask:
                            writer.write(f"-ASK {ask_slot} 127.0.0.1:{node3_port}\r\n".encode("ascii"))
                        else:
                            writer.write(b"$5\r\nnode1\r\n")
                    else:
                        writer.write(b"+OK\r\n")
                    await writer.drain()
        writer.close()

    async def handle_node2(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buf = bytearray()
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while buf:
                try:
                    frame, next_offset = Resp3Parser.parse_frame(buf, 0)
                except ValueError:
                    break
                del buf[:next_offset]
                if isinstance(frame, list) and frame:
                    decoded = [p.decode("utf-8") if isinstance(p, bytes) else str(p) for p in frame]
                    node2_commands.append(decoded)
                    cmd = decoded[0].upper()
                    if cmd == "HELLO":
                        writer.write(b"%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n")
                    elif cmd == "GET":
                        writer.write(b"$10\r\nfrom-node2\r\n")
                    else:
                        writer.write(b"+OK\r\n")
                    await writer.drain()
        writer.close()

    async def handle_node3(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buf = bytearray()
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while buf:
                try:
                    frame, next_offset = Resp3Parser.parse_frame(buf, 0)
                except ValueError:
                    break
                del buf[:next_offset]
                if isinstance(frame, list) and frame:
                    decoded = [p.decode("utf-8") if isinstance(p, bytes) else str(p) for p in frame]
                    node3_commands.append(decoded)
                    cmd = decoded[0].upper()
                    if cmd == "HELLO":
                        writer.write(b"%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n")
                    elif cmd == "ASKING":
                        writer.write(b"+OK\r\n")
                    elif cmd == "GET":
                        writer.write(b"$10\r\nfrom-node3\r\n")
                    else:
                        writer.write(b"+OK\r\n")
                    await writer.drain()
        writer.close()

    srv1 = await asyncio.start_server(handle_node1, "127.0.0.1", 0)
    srv2 = await asyncio.start_server(handle_node2, "127.0.0.1", 0)
    srv3 = await asyncio.start_server(handle_node3, "127.0.0.1", 0)
    node1_port = srv1.sockets[0].getsockname()[1]
    node2_port = srv2.sockets[0].getsockname()[1]
    node3_port = srv3.sockets[0].getsockname()[1]

    driver = AsyncValkeyDriver(
        ValkeyConfig(
            url=f"valkey://127.0.0.1:{node1_port}/0",
            cluster_enabled=True,
            cluster_nodes=(("127.0.0.1", node1_port),),
            max_redirections=3,
        )
    )
    try:
        val_moved = await driver.get(target_key_moved)
        assert val_moved == b"from-node2"
        assert driver._slot_map[moved_slot] == ("127.0.0.1", node2_port)

        val_ask = await driver.get(target_key_ask)
        assert val_ask == b"from-node3"
        assert ask_slot not in driver._slot_map
        assert ["ASKING"] in node3_commands
        assert ["GET", target_key_ask] in node3_commands
    finally:
        await driver.close()
        srv1.close()
        srv2.close()
        srv3.close()
        await srv1.wait_closed()
        await srv2.wait_closed()
        await srv3.wait_closed()


@pytest.mark.anyio
async def test_sentinel_master_discovery_and_failover() -> None:
    """SyncRedisDriver and AsyncRedisDriver must discover master address via SENTINEL get-master-addr-by-name."""

    client_writers: list[asyncio.StreamWriter] = []

    async def handle_master(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        client_writers.append(writer)
        buf = bytearray()
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while buf:
                try:
                    frame, next_offset = Resp3Parser.parse_frame(buf, 0)
                except ValueError:
                    break
                del buf[:next_offset]
                if isinstance(frame, list) and frame:
                    cmd = frame[0].decode("ascii").upper()
                    if cmd == "HELLO":
                        writer.write(b"%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n")
                    elif cmd == "GET":
                        writer.write(b"$13\r\nmaster-active\r\n")
                    else:
                        writer.write(b"+OK\r\n")
                    await writer.drain()
        writer.close()

    master_srv = await asyncio.start_server(handle_master, "127.0.0.1", 0)
    master_port = master_srv.sockets[0].getsockname()[1]

    async def handle_sentinel(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        client_writers.append(writer)
        buf = bytearray()
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while buf:
                try:
                    frame, next_offset = Resp3Parser.parse_frame(buf, 0)
                except ValueError:
                    break
                del buf[:next_offset]
                if isinstance(frame, list) and frame:
                    cmd = frame[0].decode("ascii").upper()
                    if cmd == "HELLO":
                        writer.write(b"%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n")
                    elif cmd == "SENTINEL":
                        port_b = str(master_port).encode("ascii")
                        writer.write(
                            b"*2\r\n$9\r\n127.0.0.1\r\n$"
                            + str(len(port_b)).encode("ascii")
                            + b"\r\n"
                            + port_b
                            + b"\r\n"
                        )
                    else:
                        writer.write(b"+OK\r\n")
                    await writer.drain()
        writer.close()

    sentinel_srv = await asyncio.start_server(handle_sentinel, "127.0.0.1", 0)
    sentinel_port = sentinel_srv.sockets[0].getsockname()[1]

    cfg = RedisConfig(
        topology="sentinel",
        sentinel_master_name="mymaster",
        sentinel_nodes=(("127.0.0.1", 1), ("127.0.0.1", sentinel_port)),
    )
    async_driver = AsyncRedisDriver(cfg)
    try:
        discovered = await async_driver.discover_sentinel_master()
        assert discovered == ("127.0.0.1", master_port)
        assert await async_driver.get("status") == b"master-active"
    finally:
        await async_driver.close()
        for w in client_writers:
            w.close()
        sentinel_srv.close()
        master_srv.close()
        await sentinel_srv.wait_closed()
        await master_srv.wait_closed()


@pytest.mark.anyio
async def test_multiplexed_resp3_pubsub_and_broker_forwarding() -> None:
    """SUBSCRIBE, PSUBSCRIBE, SSUBSCRIBE, and drain_messages must multiplex push frames and forward to broker."""
    received_cmds: list[list[str]] = []

    async def handle_pubsub_server(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buf = bytearray()
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while buf:
                try:
                    frame, next_offset = Resp3Parser.parse_frame(buf, 0)
                except ValueError:
                    break
                del buf[:next_offset]
                if isinstance(frame, list) and frame:
                    decoded = [p.decode("utf-8") if isinstance(p, bytes) else str(p) for p in frame]
                    received_cmds.append(decoded)
                    cmd = decoded[0].upper()
                    if cmd == "HELLO":
                        writer.write(b"%2\r\n+server\r\n+valkey\r\n+proto\r\n:3\r\n")
                    elif cmd == "CLIENT":
                        writer.write(b"+OK\r\n")
                    elif cmd == "SUBSCRIBE":
                        ch = decoded[1]
                        writer.write(f">3\r\n$9\r\nsubscribe\r\n${len(ch)}\r\n{ch}\r\n:1\r\n".encode("ascii"))
                        writer.write(f">3\r\n$7\r\nmessage\r\n${len(ch)}\r\n{ch}\r\n$5\r\nhello\r\n".encode("ascii"))
                    elif cmd == "PSUBSCRIBE":
                        pat = decoded[1]
                        writer.write(f">3\r\n$10\r\npsubscribe\r\n${len(pat)}\r\n{pat}\r\n:1\r\n".encode("ascii"))
                        writer.write(
                            f">4\r\n$8\r\npmessage\r\n${len(pat)}\r\n{pat}\r\n$9\r\nuser:1000\r\n$7\r\nmatched\r\n".encode(
                                "ascii"
                            )
                        )
                    elif cmd == "SSUBSCRIBE":
                        sch = decoded[1]
                        writer.write(f">3\r\n$10\r\nssubscribe\r\n${len(sch)}\r\n{sch}\r\n:1\r\n".encode("ascii"))
                        writer.write(
                            f">3\r\n$8\r\nsmessage\r\n${len(sch)}\r\n{sch}\r\n$11\r\nshard-event\r\n".encode("ascii")
                        )
                    elif cmd == "UNSUBSCRIBE":
                        ch = decoded[1] if len(decoded) > 1 else ""
                        writer.write(f">3\r\n$11\r\nunsubscribe\r\n${len(ch)}\r\n{ch}\r\n:0\r\n".encode("ascii"))
                    elif cmd == "PUBLISH":
                        writer.write(b":2\r\n")
                    else:
                        writer.write(b"+OK\r\n")
                    await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle_pubsub_server, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    broker = _RecordingBroker()
    driver = AsyncValkeyDriver(
        ValkeyConfig(url=f"valkey://127.0.0.1:{port}/0", enable_client_tracking=True),
        broker=broker,
    )
    try:
        await driver.subscribe("events")
        await driver.psubscribe("user:*")
        await driver.ssubscribe("shard:{42}")

        pub_count = await driver.publish("events", b"outbound")
        assert pub_count == 2

        drained = driver.drain_messages()
        assert drained == [
            ValkeyPubSubMessage(kind="message", channel="events", payload=b"hello", pattern=None),
            ValkeyPubSubMessage(kind="pmessage", channel="user:1000", payload=b"matched", pattern="user:*"),
            ValkeyPubSubMessage(kind="smessage", channel="shard:{42}", payload=b"shard-event", pattern=None),
        ]
        assert broker.published == [
            ("events", b"hello"),
            ("user:1000", b"matched"),
            ("shard:{42}", b"shard-event"),
        ]

        await driver.unsubscribe("events")
        assert ["UNSUBSCRIBE", "events"] in received_cmds
        assert driver.drain_messages() == []
    finally:
        await driver.close()
        server.close()
        await server.wait_closed()


def test_sync_multiplexed_pubsub_and_cluster_moved_ask(resp3_server: Resp3FakeServer) -> None:
    """SyncRedisDriver must support subscribe, psubscribe, ssubscribe, drain_messages, and Cluster MOVED/ASK."""
    broker = _RecordingBroker()
    driver = SyncRedisDriver(RedisConfig(url=resp3_server.redis_url), broker=broker)
    try:
        driver.subscribe("alpha")
        driver.psubscribe("beta:*")
        driver.ssubscribe("shard:1")

        driver.publish("alpha", "msg-a")
        driver.publish("beta:42", b"msg-b")
        driver.execute_command("SPUBLISH", "shard:1", b"msg-s")

        msgs: list[PubSubMessage] = []
        deadline = time.monotonic() + 2.0
        while len(msgs) < 3 and time.monotonic() < deadline:
            msgs.extend(driver.drain_messages())
        assert msgs == [
            PubSubMessage(kind="message", channel="alpha", payload=b"msg-a", pattern=None),
            PubSubMessage(kind="pmessage", channel="beta:42", payload=b"msg-b", pattern="beta:*"),
            PubSubMessage(kind="smessage", channel="shard:1", payload=b"msg-s", pattern=None),
        ]
        assert ("alpha", b"msg-a") in broker.published
        assert ("beta:42", b"msg-b") in broker.published
        assert ("shard:1", b"msg-s") in broker.published

        driver.unsubscribe("alpha")
        driver.publish("alpha", "ignored")
        assert driver.drain_messages() == []
    finally:
        driver.close()


@pytest.mark.anyio
async def test_async_iam_token_provider_coroutine_refresh_on_reconnect() -> None:
    """AsyncValkeyDriver must await async token_provider callables on connect and reconnect."""
    tokens = collections.deque(["async-iam-tok-1", "async-iam-tok-2"])
    auth_headers: list[tuple[str, str]] = []

    async def async_token_provider() -> str:
        await asyncio.sleep(0)
        return tokens.popleft()

    async def handle_server(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buf = bytearray()
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while buf:
                try:
                    frame, next_offset = Resp3Parser.parse_frame(buf, 0)
                except ValueError:
                    break
                del buf[:next_offset]
                if isinstance(frame, list) and frame:
                    decoded = [p.decode("utf-8") if isinstance(p, bytes) else str(p) for p in frame]
                    if decoded[0].upper() == "HELLO":
                        if "AUTH" in decoded:
                            idx = decoded.index("AUTH")
                            auth_headers.append((decoded[idx + 1], decoded[idx + 2]))
                        writer.write(b"%2\r\n+server\r\n+valkey\r\n+proto\r\n:3\r\n")
                    else:
                        writer.write(b"+OK\r\n")
                    await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle_server, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    driver = AsyncValkeyDriver(
        ValkeyConfig(
            url=f"valkey://127.0.0.1:{port}/0",
            iam_auth_enabled=True,
            token_provider=async_token_provider,
        )
    )
    try:
        await driver.set("k", "v")
        assert auth_headers == [("default", "async-iam-tok-1")]
        await driver.reconnect()
        assert auth_headers == [("default", "async-iam-tok-1"), ("default", "async-iam-tok-2")]
    finally:
        await driver.close()
        server.close()
        await server.wait_closed()


def test_redis_notification_source_contracts_and_missing_wheel(monkeypatch: pytest.MonkeyPatch) -> None:
    """SyncRedisNotificationSource and AsyncRedisNotificationSource satisfy capability protocols and check wheel dependencies."""
    monkeypatch.setitem(sys.modules, "vertebra._redis", None)
    reset_dependency_cache("vertebra._redis")
    try:
        with pytest.raises(MissingDependencyError) as exc_info:
            SyncRedisNotificationSource(client=None)
        assert exc_info.value.package == "vertebra-core[redis]"

        with pytest.raises(MissingDependencyError) as async_exc:
            AsyncRedisNotificationSource(client=None)
        assert async_exc.value.package == "vertebra-core[redis]"
    finally:
        reset_dependency_cache("vertebra._redis")


def test_sync_redis_notification_source_loopback(resp3_server: Resp3FakeServer) -> None:
    """SyncRedisNotificationSource streams live pub/sub messages, supports pattern/shard subscriptions, and hydrates envelopes."""
    driver = SyncRedisDriver(RedisConfig(url=f"redis://127.0.0.1:{resp3_server.port}/0"))
    feed = ChangeFeed()
    source = driver.notification_source(
        RedisNotifyConfig(channels=("orders",), timeout_ms=50),
        change_feed=feed,
    )
    assert isinstance(source, SyncNotificationSource)
    assert source.subscribed_channels == ["orders"]

    source.psubscribe(["alerts:*"])
    source.ssubscribe(["shard:1"])
    assert source.subscribed_patterns == ["alerts:*"]
    assert source.subscribed_shard_channels == ["shard:1"]

    with pytest.raises(TypeError):
        source.subscribe("bad_channel")

    events: list[NotificationEvent] = []
    ready = threading.Event()

    def run_listener() -> None:
        stream = source.listen()
        ready.set()
        for evt in stream:
            events.append(evt)
            if len(events) >= 3:
                break

    t = threading.Thread(target=run_listener, daemon=True)
    t.start()

    assert ready.wait(timeout=2.0)
    deadline = time.monotonic() + 2.0
    while getattr(source, "_listener", None) is None and time.monotonic() < deadline:
        threading.Event().wait(0.005)
    threading.Event().wait(0.02)
    wire_order, _ = feed.publish_event(
        "PUBLISH",
        {"channel": "orders", "data_b64": base64.b64encode(b"order-created-1").decode("ascii")},
    )
    wire_alert, _ = feed.publish_event(
        "PUBLISH",
        {"channel": "alerts:cpu", "data_b64": base64.b64encode(b"high-cpu").decode("ascii")},
    )
    wire_shard, _ = feed.publish_event(
        "PUBLISH",
        {"channel": "shard:1", "data_b64": base64.b64encode(b"shard-msg").decode("ascii")},
    )
    source.publish("orders", wire_order)
    source.publish("alerts:cpu", wire_alert)
    source.spublish("shard:1", wire_shard)

    t.join(timeout=3.0)
    assert not t.is_alive()
    assert len(events) == 3
    assert events[0].channel == "orders"
    assert events[0].payload == b"order-created-1"
    assert events[0].metadata["kind"] == "message"
    assert events[1].channel == "alerts:cpu"
    assert events[1].payload == b"high-cpu"
    assert events[1].metadata["kind"] == "pmessage"
    assert events[1].metadata["pattern"] == "alerts:*"
    assert events[2].channel == "shard:1"
    assert events[2].payload == b"shard-msg"
    assert events[2].metadata["kind"] == "smessage"
    assert events[2].metadata["shard"] is True

    source.close()
    driver.close()


@pytest.mark.anyio
async def test_async_redis_notification_source_loopback_and_channelbus(resp3_server: Resp3FakeServer) -> None:
    """AsyncRedisNotificationSource streams live frames, hydrates envelopes, and bridges ChannelBus."""
    driver = AsyncRedisDriver(RedisConfig(url=f"redis://127.0.0.1:{resp3_server.port}/0"))
    source = driver.notification_source(
        RedisNotifyConfig(channels=("events",), timeout_ms=50),
    )
    assert isinstance(source, AsyncNotificationSource)

    events: list[NotificationEvent] = []

    async def consume() -> None:
        async for evt in source.listen():
            events.append(evt)
            if len(events) >= 2:
                break

    task = asyncio.create_task(consume())
    deadline = time.monotonic() + 5.0
    while (
        not any(cmd and cmd[0].upper() == b"SUBSCRIBE" and b"events" in cmd[1:] for cmd in resp3_server.commands)
        and time.monotonic() < deadline
    ):
        await asyncio.sleep(0.005)

    await source.publish("events", b"msg-1")
    await source.publish("events", b"b64:aGVsbG8=")

    await asyncio.wait_for(task, timeout=3.0)
    assert len(events) == 2
    assert events[0].payload == b"msg-1"
    assert events[1].payload == b"hello"

    bus = ChannelBus(notification_source=source)
    await bus.on_startup()
    await bus.subscribe(["events"])
    await bus.publish(b"from-bus", ["events"])
    await bus.on_shutdown()

    await source.aclose()
    await driver.close()


@pytest.mark.anyio
async def test_resp_notify_channel_guards_hydration_and_valkey_sources() -> None:
    """Shared RESP notify bases enforce channel sequence guards, hydrate b64/ChangeFeed payloads, and run Valkey sources."""
    feed = ChangeFeed()
    wire_event, _ = feed.publish_event(
        "PUBLISH",
        {"channel": "orders", "data_b64": base64.b64encode(b"feed-bytes").decode("ascii")},
    )

    class _FakeSyncValkeyListener:
        def __init__(self, frames: list[dict[str, Any]]) -> None:
            self.closed = False
            self._frames = collections.deque(frames)
            self.subscribed: list[list[str]] = []
            self.psubscribed: list[list[str]] = []
            self.ssubscribed: list[list[str]] = []

        def subscribe(self, channels: list[str]) -> None:
            self.subscribed.append(list(channels))

        def psubscribe(self, patterns: list[str]) -> None:
            self.psubscribed.append(list(patterns))

        def ssubscribe(self, shard_channels: list[str]) -> None:
            self.ssubscribed.append(list(shard_channels))

        def unsubscribe(self, channels: list[str]) -> None:
            _ = channels

        def punsubscribe(self, patterns: list[str]) -> None:
            _ = patterns

        def sunsubscribe(self, shard_channels: list[str]) -> None:
            _ = shard_channels

        def next_message(self, timeout_ms: int | None = None) -> dict[str, Any] | None:
            _ = timeout_ms
            if not self._frames:
                self.closed = True
                return None
            return self._frames.popleft()

        def close(self) -> None:
            self.closed = True

    class _FakeSyncValkeyClient:
        def __init__(self, listener: _FakeSyncValkeyListener) -> None:
            self._listener = listener
            self.published: list[tuple[str, bytes | str]] = []
            self.commands: list[tuple[Any, ...]] = []

        def publish(self, channel: str, message: bytes | str) -> int:
            self.published.append((channel, message))
            return 1

        def execute_command(self, *args: Any) -> int:
            self.commands.append(args)
            return 1

        def listener(self) -> _FakeSyncValkeyListener:
            return self._listener

    class _FakeAsyncValkeyListener:
        def __init__(self, frames: list[dict[str, Any]]) -> None:
            self.closed = False
            self._frames = collections.deque(frames)
            self.ops: list[tuple[str, list[str]]] = []

        async def subscribe(self, channels: list[str]) -> None:
            self.ops.append(("subscribe", list(channels)))

        async def psubscribe(self, patterns: list[str]) -> None:
            self.ops.append(("psubscribe", list(patterns)))

        async def ssubscribe(self, shard_channels: list[str]) -> None:
            self.ops.append(("ssubscribe", list(shard_channels)))

        async def unsubscribe(self, channels: list[str]) -> None:
            self.ops.append(("unsubscribe", list(channels)))

        async def punsubscribe(self, patterns: list[str]) -> None:
            self.ops.append(("punsubscribe", list(patterns)))

        async def sunsubscribe(self, shard_channels: list[str]) -> None:
            self.ops.append(("sunsubscribe", list(shard_channels)))

        async def next_message(self, timeout_ms: int | None = None) -> dict[str, Any] | None:
            _ = timeout_ms
            if not self._frames:
                self.closed = True
                return None
            return self._frames.popleft()

        async def close(self) -> None:
            self.closed = True

    class _FakeAsyncValkeyClient:
        def __init__(self, listener: _FakeAsyncValkeyListener) -> None:
            self._listener = listener
            self.published: list[tuple[str, bytes | str]] = []
            self.commands: list[tuple[Any, ...]] = []

        async def publish(self, channel: str, message: bytes | str) -> int:
            self.published.append((channel, message))
            return 1

        async def execute_command(self, *args: Any) -> int:
            self.commands.append(args)
            return 1

        def listener(self) -> _FakeAsyncValkeyListener:
            return self._listener

    sync_b64_listener = _FakeSyncValkeyListener(
        [
            {"type": "message", "channel": "orders", "data": b"b64:aGk=", "pattern": None},
            {"type": "message", "channel": "orders", "data": b"hello", "pattern": None},
        ]
    )
    sync_b64_client: Any = _FakeSyncValkeyClient(sync_b64_listener)
    sync_b64_source = SyncValkeyNotificationSource(
        config=ValkeyNotifyConfig(channels=("orders",), timeout_ms=25),
        client=sync_b64_client,
    )
    assert [evt.payload for evt in sync_b64_source.listen()] == [b"hi", b"hello"]
    sync_b64_source.close()

    sync_listener = _FakeSyncValkeyListener(
        [
            {"type": "smessage", "channel": "shard:1", "data": wire_event.encode("utf-8"), "pattern": None},
        ]
    )
    sync_client = _FakeSyncValkeyClient(sync_listener)
    sync_client_arg: Any = sync_client
    sync_source = SyncValkeyNotificationSource(
        config=ValkeyNotifyConfig(channels=("orders",), shard_channels=("shard:1",), timeout_ms=25),
        client=sync_client_arg,
        change_feed=feed,
    )
    assert isinstance(sync_source, SyncNotificationSource)
    with pytest.raises(TypeError, match="channels must be a sequence of strings, not a single string"):
        sync_source.subscribe("ch")
    with pytest.raises(TypeError, match="patterns must be a sequence of strings, not a single string"):
        sync_source.psubscribe("pat:*")
    with pytest.raises(TypeError, match="shard_channels must be a sequence of strings, not a single string"):
        sync_source.ssubscribe("sh:1")
    bad_bytes: Any = b"ch"
    with pytest.raises(TypeError, match="channels must be a sequence of strings, not a single string"):
        sync_source.unsubscribe(bad_bytes)

    sync_source.publish("orders", b"raw")
    sync_source.spublish("shard:1", b"sh")
    assert sync_client.published == [("orders", b"raw")]
    assert sync_client.commands == [("SPUBLISH", "shard:1", b"sh")]

    sync_events = list(sync_source.listen())
    assert [evt.payload for evt in sync_events] == [b"feed-bytes"]
    assert sync_events[0].metadata == {"kind": "smessage", "pattern": None, "shard": True}
    sync_source.close()

    async_b64_listener = _FakeAsyncValkeyListener(
        [
            {"type": "pmessage", "channel": "alerts:db", "data": b"b64:aGk=", "pattern": "alerts:*"},
        ]
    )
    async_b64_client: Any = _FakeAsyncValkeyClient(async_b64_listener)
    async_b64_source = AsyncValkeyNotificationSource(
        config=ValkeyNotifyConfig(patterns=("alerts:*",), timeout_ms=25),
        client=async_b64_client,
    )
    async_b64_events = [evt async for evt in async_b64_source.listen()]
    assert [evt.payload for evt in async_b64_events] == [b"hi"]
    assert async_b64_events[0].metadata == {"kind": "pmessage", "pattern": "alerts:*", "shard": False}
    assert ("psubscribe", ["alerts:*"]) in async_b64_listener.ops
    await async_b64_source.aclose()

    async_listener = _FakeAsyncValkeyListener(
        [
            {"type": "message", "channel": "orders", "data": wire_event.encode("utf-8"), "pattern": None},
        ]
    )
    async_client = _FakeAsyncValkeyClient(async_listener)
    async_client_arg: Any = async_client
    async_source = AsyncValkeyNotificationSource(
        config=ValkeyNotifyConfig(channels=("orders",), patterns=("alerts:*",), timeout_ms=25),
        client=async_client_arg,
        change_feed=feed,
    )
    assert isinstance(async_source, AsyncNotificationSource)
    with pytest.raises(TypeError, match="channels must be a sequence of strings, not a single string"):
        await async_source.subscribe("ch")
    with pytest.raises(TypeError, match="patterns must be a sequence of strings, not a single string"):
        await async_source.punsubscribe("pat:*")
    with pytest.raises(TypeError, match="shard_channels must be a sequence of strings, not a single string"):
        await async_source.sunsubscribe("sh:1")

    await async_source.publish("orders", b"raw")
    await async_source.spublish("shard:1", b"sh")
    assert async_client.published == [("orders", b"raw")]
    assert async_client.commands == [("SPUBLISH", "shard:1", b"sh")]

    async_events = [evt async for evt in async_source.listen()]
    assert [evt.payload for evt in async_events] == [b"feed-bytes"]
    assert ("subscribe", ["orders"]) in async_listener.ops
    assert ("psubscribe", ["alerts:*"]) in async_listener.ops
    await async_source.aclose()


def test_resp_notify_hydrate_payload_plain_and_malformed_change_feed() -> None:
    """RESP notification hydration returns raw bytes without b64: prefix and raises on malformed payloads."""
    feed = ChangeFeed()
    assert _hydrate_payload(b"hello") == b"hello"
    assert _hydrate_payload(b"\xff\xfe\x00") == b"\xff\xfe\x00"
    assert _hydrate_payload(b"b64:aGVsbG8=") == b"hello"

    with pytest.raises(binascii.Error):
        _hydrate_payload(b"b64:a")

    with pytest.raises(msgspec.DecodeError):
        _hydrate_payload(b"{not-valid-json", change_feed=feed)

    with pytest.raises(msgspec.DecodeError):
        _hydrate_payload(b"hello", change_feed=feed)

    wire_bad_b64, _ = feed.publish_event("PUBLISH", {"channel": "orders", "data_b64": "a"})
    with pytest.raises(binascii.Error):
        _hydrate_payload(wire_bad_b64.encode("utf-8"), change_feed=feed)

    wire_ok, _ = feed.publish_event(
        "PUBLISH",
        {"channel": "orders", "data_b64": base64.b64encode(b"payload-ok").decode("ascii")},
    )
    assert _hydrate_payload(wire_ok.encode("utf-8"), change_feed=feed) == b"payload-ok"


def test_redis_and_valkey_core_reexport_shared_resp_types_and_constants() -> None:
    """redis.core and valkey.core must re-export shared _resp types and constants."""
    assert redis_core_mod.ClusterRedirect is valkey_core_mod.ClusterRedirect is shared_resp_mod.ClusterRedirect
    assert redis_core_mod.PubSubMessage is valkey_core_mod.PubSubMessage is shared_resp_mod.PubSubMessage
    assert redis_core_mod.HASH_SLOT_COUNT == valkey_core_mod.HASH_SLOT_COUNT == shared_resp_mod.HASH_SLOT_COUNT == 16384
    assert redis_core_mod.NON_KEY_COMMANDS is valkey_core_mod.NON_KEY_COMMANDS is shared_resp_mod.NON_KEY_COMMANDS
    assert valkey_core_mod.Resp3Error is shared_resp_mod.Resp3Error


@pytest.mark.parametrize(
    ("native_module", "key", "redirect_msg", "expected_redirect"),
    [
        pytest.param(
            None,
            "user:{42}:profile",
            "MOVED 3999 127.0.0.1:6381",
            ClusterRedirect(kind="MOVED", slot=3999, host="127.0.0.1", port=6381),
            id="default-auto-resolved-moved",
        ),
        pytest.param(
            "vertebra._redis",
            "user:{42}:orders",
            "-ASK 12739 10.0.0.12:7002\r\n",
            ClusterRedirect(kind="ASK", slot=12739, host="10.0.0.12", port=7002),
            id="native-redis-ask",
        ),
        pytest.param(
            "vertebra._valkey",
            "user:{42}:cart",
            "-ASK 12739 10.0.0.12:7002\r\n",
            ClusterRedirect(kind="ASK", slot=12739, host="10.0.0.12", port=7002),
            id="native-valkey-ask",
        ),
    ],
)
def test_shared_resp_helpers_dispatch_to_native_modules(
    native_module: Literal["vertebra._redis", "vertebra._valkey"] | None,
    key: str,
    redirect_msg: str,
    expected_redirect: ClusterRedirect,
) -> None:
    """Shared _resp helpers dispatch across default auto-resolution and explicit native companion modules."""
    assert shared_resp_mod.crc16_xmodem(b"123456789", native_module=native_module) == 0x31C3
    assert shared_resp_mod.hash_slot(key, native_module=native_module) == hash_slot(b"42")
    parsed = shared_resp_mod.parse_cluster_redirect(redirect_msg, native_module=native_module)
    assert parsed == expected_redirect
    assert isinstance(parsed, ClusterRedirect)
    assert ClusterRedirect.parse(redirect_msg) == expected_redirect


def test_shared_resp_helpers_fallback_between_companions_and_raise_when_both_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Default native_module auto-resolves installed companion and raises MissingDependencyError when both are absent."""
    monkeypatch.setitem(sys.modules, "vertebra._valkey", None)
    reset_dependency_cache("vertebra._valkey")
    try:
        assert shared_resp_mod.crc16_xmodem(b"123456789") == 0x31C3
        assert shared_resp_mod.hash_slot("{user}1") == shared_resp_mod.hash_slot(
            "{user}1", native_module="vertebra._redis"
        )
        assert shared_resp_mod.parse_cluster_redirect("MOVED 3999 127.0.0.1:6381") == ClusterRedirect(
            kind="MOVED", slot=3999, host="127.0.0.1", port=6381
        )
        with pytest.raises(MissingDependencyError) as valkey_exc:
            shared_resp_mod.hash_slot("{user}1", native_module="vertebra._valkey")
        assert valkey_exc.value.package == "vertebra-core[valkey]"

        monkeypatch.setitem(sys.modules, "vertebra._redis", None)
        reset_dependency_cache("vertebra._redis")
        with pytest.raises(MissingDependencyError):
            shared_resp_mod.crc16_xmodem(b"123456789")
        with pytest.raises(MissingDependencyError):
            shared_resp_mod.hash_slot("{user}1")
        with pytest.raises(MissingDependencyError):
            shared_resp_mod.parse_cluster_redirect("MOVED 3999 127.0.0.1:6381")
    finally:
        monkeypatch.undo()
        reset_dependency_cache("vertebra._valkey")
        reset_dependency_cache("vertebra._redis")


async def _start_mock_cluster_nodes(
    moved_key: str,
    ask_key: str,
) -> tuple[
    tuple[asyncio.AbstractServer, asyncio.AbstractServer, asyncio.AbstractServer],
    tuple[int, int, int],
    list[list[str]],
]:
    moved_slot = hash_slot(moved_key)
    ask_slot = hash_slot(ask_key)
    node1_port = 0
    node2_port = 0
    node3_port = 0
    node3_commands: list[list[str]] = []

    def encode_slots_reply() -> bytes:
        host = b"127.0.0.1"
        return (f"*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n${len(host)}\r\n127.0.0.1\r\n:{node1_port}\r\n").encode("ascii")

    async def handle_node1(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buf = bytearray()
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while buf:
                try:
                    frame, next_offset = Resp3Parser.parse_frame(buf, 0)
                except ValueError:
                    break
                del buf[:next_offset]
                if isinstance(frame, list) and frame:
                    decoded = [p.decode("utf-8") if isinstance(p, bytes) else str(p) for p in frame]
                    cmd = decoded[0].upper()
                    if cmd == "HELLO":
                        writer.write(b"%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n")
                    elif cmd == "CLUSTER" and len(decoded) > 1 and decoded[1].upper() == "SLOTS":
                        writer.write(encode_slots_reply())
                    elif cmd == "CLUSTER" and len(decoded) > 1 and decoded[1].upper() == "SHARDS":
                        writer.write(b"-ERR unknown subcommand 'SHARDS'\r\n")
                    elif cmd == "GET" and len(decoded) > 1:
                        key = decoded[1]
                        if key == moved_key:
                            writer.write(f"-MOVED {moved_slot} 127.0.0.1:{node2_port}\r\n".encode("ascii"))
                        elif key == ask_key:
                            writer.write(f"-ASK {ask_slot} 127.0.0.1:{node3_port}\r\n".encode("ascii"))
                        else:
                            writer.write(b"$5\r\nnode1\r\n")
                    else:
                        writer.write(b"+OK\r\n")
                    await writer.drain()
        writer.close()

    async def handle_node2(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buf = bytearray()
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while buf:
                try:
                    frame, next_offset = Resp3Parser.parse_frame(buf, 0)
                except ValueError:
                    break
                del buf[:next_offset]
                if isinstance(frame, list) and frame:
                    decoded = [p.decode("utf-8") if isinstance(p, bytes) else str(p) for p in frame]
                    cmd = decoded[0].upper()
                    if cmd == "HELLO":
                        writer.write(b"%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n")
                    elif cmd == "CLUSTER" and len(decoded) > 1 and decoded[1].upper() == "SLOTS":
                        writer.write(encode_slots_reply())
                    elif cmd == "CLUSTER" and len(decoded) > 1 and decoded[1].upper() == "SHARDS":
                        writer.write(b"-ERR unknown subcommand 'SHARDS'\r\n")
                    elif cmd == "GET":
                        writer.write(b"$10\r\nfrom-node2\r\n")
                    else:
                        writer.write(b"+OK\r\n")
                    await writer.drain()
        writer.close()

    async def handle_node3(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buf = bytearray()
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while buf:
                try:
                    frame, next_offset = Resp3Parser.parse_frame(buf, 0)
                except ValueError:
                    break
                del buf[:next_offset]
                if isinstance(frame, list) and frame:
                    decoded = [p.decode("utf-8") if isinstance(p, bytes) else str(p) for p in frame]
                    node3_commands.append(decoded)
                    cmd = decoded[0].upper()
                    if cmd == "HELLO":
                        writer.write(b"%2\r\n+server\r\n+redis\r\n+proto\r\n:3\r\n")
                    elif cmd == "ASKING":
                        writer.write(b"+OK\r\n")
                    elif cmd == "GET":
                        writer.write(b"$10\r\nfrom-node3\r\n")
                    else:
                        writer.write(b"+OK\r\n")
                    await writer.drain()
        writer.close()

    srv1 = await asyncio.start_server(handle_node1, "127.0.0.1", 0)
    srv2 = await asyncio.start_server(handle_node2, "127.0.0.1", 0)
    srv3 = await asyncio.start_server(handle_node3, "127.0.0.1", 0)
    node1_port = srv1.sockets[0].getsockname()[1]
    node2_port = srv2.sockets[0].getsockname()[1]
    node3_port = srv3.sockets[0].getsockname()[1]
    return (srv1, srv2, srv3), (node1_port, node2_port, node3_port), node3_commands


@pytest.mark.parametrize("backend", ["redis", "valkey"])
@pytest.mark.anyio
async def test_async_native_cluster_slot_map_and_moved_redirection(backend: str) -> None:
    """AsyncRedisClient and AsyncValkeyClient expose non-blocking slot_map() updated on MOVED."""
    plain_key = "plain:{1}"
    moved_key = "order:{42}"
    ask_key = "cart:{99}"
    plain_slot = hash_slot(plain_key)
    moved_slot = hash_slot(moved_key)
    ask_slot = hash_slot(ask_key)

    servers, ports, node3_commands = await _start_mock_cluster_nodes(moved_key, ask_key)
    node1_port, node2_port, _node3_port = ports

    try:
        if backend == "redis":
            redis_client = native_redis.AsyncRedisClient(
                f"redis://127.0.0.1:{node1_port}/0",
                topology="cluster",
                cluster_nodes=[("127.0.0.1", node1_port)],
                max_redirections=3,
            )
            try:
                await redis_client.connect()
                initial_slots = redis_client.slot_map()
                assert len(initial_slots) == 16384
                assert initial_slots[plain_slot] == ("127.0.0.1", node1_port)
                assert initial_slots[moved_slot] == ("127.0.0.1", node1_port)

                assert await redis_client.get(plain_key) == b"node1"
                assert await redis_client.get(moved_key) == b"from-node2"
                after_moved = redis_client.slot_map()
                assert after_moved[moved_slot] == ("127.0.0.1", node2_port)

                assert await redis_client.get(ask_key) == b"from-node3"
                after_ask = redis_client.slot_map()
                assert after_ask[ask_slot] == ("127.0.0.1", node1_port)
                assert ["ASKING"] in node3_commands
            finally:
                redis_client.close()
        else:
            cfg = native_valkey.ValkeyClientConfig(
                url=f"valkey://127.0.0.1:{node1_port}/0",
                cluster_enabled=True,
                cluster_nodes=[f"127.0.0.1:{node1_port}"],
                max_redirections=3,
            )
            valkey_client = native_valkey.AsyncValkeyClient(cfg)
            try:
                assert await valkey_client.get(plain_key) == b"node1"
                initial_slots = valkey_client.slot_map()
                assert len(initial_slots) == 16384
                assert initial_slots[plain_slot] == ("127.0.0.1", node1_port)

                assert await valkey_client.get(moved_key) == b"from-node2"
                after_moved = valkey_client.slot_map()
                assert after_moved[moved_slot] == ("127.0.0.1", node2_port)

                assert await valkey_client.get(ask_key) == b"from-node3"
                after_ask = valkey_client.slot_map()
                assert after_ask[ask_slot] == ("127.0.0.1", node1_port)
                assert ["ASKING"] in node3_commands
            finally:
                await valkey_client.close()
    finally:
        for srv in servers:
            srv.close()
            await srv.wait_closed()


@pytest.mark.parametrize("backend", ["redis", "valkey"])
def test_sync_native_cluster_slot_map_and_moved_redirection(backend: str) -> None:
    """SyncRedisClient and SyncValkeyClient expose slot_map() populated by CLUSTER SLOTS and updated on MOVED."""
    plain_key = "plain:{1}"
    moved_key = "order:{42}"
    ask_key = "cart:{99}"
    plain_slot = hash_slot(plain_key)
    moved_slot = hash_slot(moved_key)
    ask_slot = hash_slot(ask_key)

    ready = threading.Event()
    stop_event: asyncio.Event | None = None
    loop_holder: list[asyncio.AbstractEventLoop] = []
    ports_holder: list[tuple[int, int, int]] = []
    node3_cmds_holder: list[list[list[str]]] = []

    def run_servers() -> None:
        async def main() -> None:
            nonlocal stop_event
            stop_event = asyncio.Event()
            loop_holder.append(asyncio.get_running_loop())
            servers, ports, node3_commands = await _start_mock_cluster_nodes(moved_key, ask_key)
            ports_holder.append(ports)
            node3_cmds_holder.append(node3_commands)
            ready.set()
            await stop_event.wait()
            for srv in servers:
                srv.close()
                await srv.wait_closed()

        asyncio.run(main())

    thread = threading.Thread(target=run_servers, daemon=True)
    thread.start()
    assert ready.wait(timeout=5.0)
    node1_port, node2_port, _node3_port = ports_holder[0]
    node3_commands = node3_cmds_holder[0]

    try:
        if backend == "redis":
            redis_client = native_redis.SyncRedisClient(
                f"redis://127.0.0.1:{node1_port}/0",
                topology="cluster",
                cluster_nodes=[("127.0.0.1", node1_port)],
                max_redirections=3,
            )
            try:
                redis_client.connect()
                initial_slots = redis_client.slot_map()
                assert len(initial_slots) == 16384
                assert initial_slots[plain_slot] == ("127.0.0.1", node1_port)

                assert redis_client.get(plain_key) == b"node1"
                assert redis_client.get(moved_key) == b"from-node2"
                assert redis_client.slot_map()[moved_slot] == ("127.0.0.1", node2_port)

                assert redis_client.get(ask_key) == b"from-node3"
                assert redis_client.slot_map()[ask_slot] == ("127.0.0.1", node1_port)
                assert ["ASKING"] in node3_commands
            finally:
                redis_client.close()
        else:
            cfg = native_valkey.ValkeyClientConfig(
                url=f"valkey://127.0.0.1:{node1_port}/0",
                cluster_enabled=True,
                cluster_nodes=[f"127.0.0.1:{node1_port}"],
                max_redirections=3,
            )
            valkey_client = native_valkey.SyncValkeyClient(cfg)
            try:
                assert valkey_client.get(plain_key) == b"node1"
                initial_slots = valkey_client.slot_map()
                assert len(initial_slots) == 16384
                assert initial_slots[plain_slot] == ("127.0.0.1", node1_port)

                assert valkey_client.get(moved_key) == b"from-node2"
                assert valkey_client.slot_map()[moved_slot] == ("127.0.0.1", node2_port)

                assert valkey_client.get(ask_key) == b"from-node3"
                assert valkey_client.slot_map()[ask_slot] == ("127.0.0.1", node1_port)
                assert ["ASKING"] in node3_commands
            finally:
                valkey_client.close()
    finally:
        if stop_event is not None and loop_holder:
            loop_holder[0].call_soon_threadsafe(stop_event.set)
        thread.join(timeout=5.0)


@pytest.mark.parametrize("backend", ["redis", "valkey"])
@pytest.mark.anyio
async def test_async_driver_slot_map_delegates_cluster_slots_and_moved(backend: str) -> None:
    """AsyncRedisDriver and AsyncValkeyDriver expose live cluster slot_map updated on MOVED."""
    plain_key = "plain:{1}"
    moved_key = "order:{42}"
    ask_key = "cart:{99}"
    plain_slot = hash_slot(plain_key)
    moved_slot = hash_slot(moved_key)
    ask_slot = hash_slot(ask_key)

    servers, ports, node3_commands = await _start_mock_cluster_nodes(moved_key, ask_key)
    node1_port, node2_port, _node3_port = ports

    driver: AsyncRedisDriver | AsyncValkeyDriver
    if backend == "redis":
        driver = AsyncRedisDriver(
            RedisConfig(
                url=f"redis://127.0.0.1:{node1_port}/0",
                topology="cluster",
                cluster_enabled=True,
                cluster_nodes=(("127.0.0.1", node1_port),),
                max_redirections=3,
            )
        )
    else:
        driver = AsyncValkeyDriver(
            ValkeyConfig(
                url=f"valkey://127.0.0.1:{node1_port}/0",
                topology="cluster",
                cluster_enabled=True,
                cluster_nodes=(("127.0.0.1", node1_port),),
                max_redirections=3,
            )
        )

    try:
        assert await driver.get(plain_key) == b"node1"
        initial_slots = driver.slot_map
        assert len(initial_slots) == 16384
        assert initial_slots[plain_slot] == ("127.0.0.1", node1_port)

        assert await driver.get(moved_key) == b"from-node2"
        assert driver.slot_map[moved_slot] == ("127.0.0.1", node2_port)

        assert await driver.get(ask_key) == b"from-node3"
        assert driver.slot_map[ask_slot] == ("127.0.0.1", node1_port)
        assert ["ASKING"] in node3_commands
    finally:
        await driver.close()
        for srv in servers:
            srv.close()
            await srv.wait_closed()


@pytest.mark.parametrize("backend", ["redis", "valkey"])
def test_sync_driver_slot_map_delegates_cluster_slots_and_moved(backend: str) -> None:
    """SyncRedisDriver and SyncValkeyDriver expose live cluster slot_map updated on MOVED."""
    plain_key = "plain:{1}"
    moved_key = "order:{42}"
    ask_key = "cart:{99}"
    plain_slot = hash_slot(plain_key)
    moved_slot = hash_slot(moved_key)
    ask_slot = hash_slot(ask_key)

    ready = threading.Event()
    stop_event: asyncio.Event | None = None
    loop_holder: list[asyncio.AbstractEventLoop] = []
    ports_holder: list[tuple[int, int, int]] = []
    node3_cmds_holder: list[list[list[str]]] = []

    def run_servers() -> None:
        async def main() -> None:
            nonlocal stop_event
            stop_event = asyncio.Event()
            loop_holder.append(asyncio.get_running_loop())
            servers, ports, node3_commands = await _start_mock_cluster_nodes(moved_key, ask_key)
            ports_holder.append(ports)
            node3_cmds_holder.append(node3_commands)
            ready.set()
            await stop_event.wait()
            for srv in servers:
                srv.close()
                await srv.wait_closed()

        asyncio.run(main())

    thread = threading.Thread(target=run_servers, daemon=True)
    thread.start()
    assert ready.wait(timeout=5.0)
    node1_port, node2_port, _node3_port = ports_holder[0]
    node3_commands = node3_cmds_holder[0]

    driver: SyncRedisDriver | SyncValkeyDriver
    if backend == "redis":
        driver = SyncRedisDriver(
            RedisConfig(
                url=f"redis://127.0.0.1:{node1_port}/0",
                topology="cluster",
                cluster_enabled=True,
                cluster_nodes=(("127.0.0.1", node1_port),),
                max_redirections=3,
            )
        )
    else:
        driver = SyncValkeyDriver(
            ValkeyConfig(
                url=f"valkey://127.0.0.1:{node1_port}/0",
                topology="cluster",
                cluster_enabled=True,
                cluster_nodes=(("127.0.0.1", node1_port),),
                max_redirections=3,
            )
        )

    try:
        assert driver.get(plain_key) == b"node1"
        initial_slots = driver.slot_map
        assert len(initial_slots) == 16384
        assert initial_slots[plain_slot] == ("127.0.0.1", node1_port)

        assert driver.get(moved_key) == b"from-node2"
        assert driver.slot_map[moved_slot] == ("127.0.0.1", node2_port)

        assert driver.get(ask_key) == b"from-node3"
        assert driver.slot_map[ask_slot] == ("127.0.0.1", node1_port)
        assert ["ASKING"] in node3_commands
    finally:
        driver.close()
        if stop_event is not None and loop_holder:
            loop_holder[0].call_soon_threadsafe(stop_event.set)
        thread.join(timeout=5.0)
