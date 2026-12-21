"""Unit tests for the Python-to-Rust Pub/Sub publish bridge across Embedded and SHM modes."""

import importlib
import mmap
import os
import struct
import sys
from collections.abc import Buffer, Callable
from pathlib import Path
from typing import Any, Final, cast

import pytest

import vertebra._vertebra as _native
from vertebra._vertebra import (
    LeaseBroker,
    _reset_transport_mode,
    discovery_publish,
    discovery_withdraw,
    init_transport,
    sse_drain_detached,
)
from vertebra.server.channels import pubsub_publish


@pytest.fixture(autouse=True)
def _reset_transport_mode_fixture() -> Any:
    _reset_transport_mode()
    yield
    _reset_transport_mode()


_SHM_PUBSUB_CHANNEL: Final[str] = "__vtb_pubsub__"
_SHM_DISCOVERY_CHANNEL: Final[str] = "__vtb_discovery__"
_CHAN_MAX_PAYLOAD_BYTES: Final[int] = 256
_MAX_PUBSUB_MESSAGE_BYTES: Final[int] = 16 * 1024 * 1024
_U16_MAX: Final[int] = 65535
_SHM_PUBSUB_OVERFLOW_MAGIC: Final[bytes] = b"\xff\xffVPSO"
_SHM_PUBSUB_OVERFLOW_HEADER_BYTES: Final[int] = len(_SHM_PUBSUB_OVERFLOW_MAGIC) + 4 + 2
_POSIXSHMEM: Final[Any | None] = importlib.import_module("_posixshmem") if sys.platform != "win32" else None


def _native_pubsub_publish() -> Callable[[str, Buffer | str, str | None], int | None]:
    return cast(
        "Callable[[str, Buffer | str, str | None], int | None]",
        vars(_native)["pubsub_publish"],
    )


def _decode_shm_pubsub_frame(raw: bytes) -> tuple[str, str | None, bytes]:
    topic_len, key_len = struct.unpack("<HH", raw[:4])
    topic_end = 4 + topic_len
    key_end = topic_end + key_len
    topic = raw[4:topic_end].decode("utf-8")
    key = raw[topic_end:key_end].decode("utf-8") if key_len > 0 else None
    return topic, key, raw[key_end:]


def _decode_shm_pubsub_channel_frame(raw: bytes) -> tuple[bool, str, str | None, bytes]:
    if not raw.startswith(_SHM_PUBSUB_OVERFLOW_MAGIC):
        topic, key, body = _decode_shm_pubsub_frame(raw)
        return False, topic, key, body

    assert len(raw) >= _SHM_PUBSUB_OVERFLOW_HEADER_BYTES
    magic_len = len(_SHM_PUBSUB_OVERFLOW_MAGIC)
    encoded_len, name_len = struct.unpack("<IH", raw[magic_len:_SHM_PUBSUB_OVERFLOW_HEADER_BYTES])
    assert len(raw) == _SHM_PUBSUB_OVERFLOW_HEADER_BYTES + name_len
    name = raw[_SHM_PUBSUB_OVERFLOW_HEADER_BYTES:].decode("utf-8")

    if name.startswith("/tmp/vtb-") or sys.platform == "win32":
        path = Path(name)
        try:
            encoded = path.read_bytes()[:encoded_len]
        finally:
            path.unlink(missing_ok=True)
    else:
        assert _POSIXSHMEM is not None
        fd = _POSIXSHMEM.shm_open(name, os.O_RDONLY, mode=0o600)
        try:
            with mmap.mmap(fd, encoded_len, prot=mmap.PROT_READ) as mapped:
                encoded = bytes(mapped)
        finally:
            os.close(fd)
            _POSIXSHMEM.shm_unlink(name)

    topic, key, body = _decode_shm_pubsub_frame(encoded)
    return True, topic, key, body


@pytest.mark.parametrize("via_channels_wrapper", [False, True])
@pytest.mark.parametrize(
    ("payload_factory", "expected_bytes"),
    [
        (lambda: "hello-text", b"hello-text"),
        (lambda: b"hello-bytes", b"hello-bytes"),
        (lambda: bytearray(b"hello-bytearray"), b"hello-bytearray"),
        (lambda: memoryview(b"hello-readonly-view"), b"hello-readonly-view"),
        (lambda: memoryview(bytearray(b"hello-writable-view")), b"hello-writable-view"),
    ],
)
@pytest.mark.parametrize("idempotency_key", [None, "idem-key-1"])
def test_pubsub_publish_shm_mode_frames_and_delivers_payloads(
    monkeypatch: pytest.MonkeyPatch,
    via_channels_wrapper: bool,
    payload_factory: Callable[[], Buffer | str],
    expected_bytes: bytes,
    idempotency_key: str | None,
) -> None:
    """Verify SHM mode encodes pubsub frames onto ``__vtb_pubsub__`` for all buffer and string inputs."""
    broker = LeaseBroker(pool_size=2, max_overflow=1, stmt_capacity=8)
    assert broker.shm_fd is not None
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.setenv("VERTEBRA_BROKER_SHM_FD", str(broker.shm_fd))
    monkeypatch.setenv("VERTEBRA_BROKER_SHM_SIZE", str(broker.shm_size))

    publish_fn = pubsub_publish if via_channels_wrapper else _native_pubsub_publish()
    result = publish_fn("orders.created", payload_factory(), idempotency_key)
    assert result is None

    frames = broker.drain_channel(_SHM_PUBSUB_CHANNEL)
    assert len(frames) == 1
    channel_name, raw_payload, _ts, lease_id = frames[0]
    assert channel_name == _SHM_PUBSUB_CHANNEL
    assert lease_id is None
    decoded_topic, decoded_key, decoded_body = _decode_shm_pubsub_frame(raw_payload)
    assert decoded_topic == "orders.created"
    assert decoded_key == idempotency_key
    assert decoded_body == expected_bytes


@pytest.mark.parametrize(
    ("topic", "payload", "expected_bytes", "idempotency_key", "expect_overflow"),
    [
        ("t", b"x" * (_CHAN_MAX_PAYLOAD_BYTES - 5), b"x" * (_CHAN_MAX_PAYLOAD_BYTES - 5), None, False),
        (
            "t",
            b"x" * (_CHAN_MAX_PAYLOAD_BYTES - 13),
            b"x" * (_CHAN_MAX_PAYLOAD_BYTES - 13),
            "idem-key",
            False,
        ),
        ("t", b"x" * (_CHAN_MAX_PAYLOAD_BYTES - 4), b"x" * (_CHAN_MAX_PAYLOAD_BYTES - 4), None, True),
        ("orders", "p" * 300, b"p" * 300, "idem-300", True),
        ("orders", b"a" * 4096, b"a" * 4096, None, True),
        ("orders", bytearray(b"b" * 65536), b"b" * 65536, "idem-64k", True),
    ],
)
def test_pubsub_publish_shm_mode_inline_and_overflow_frames(
    monkeypatch: pytest.MonkeyPatch,
    topic: str,
    payload: Buffer | str,
    expected_bytes: bytes,
    idempotency_key: str | None,
    expect_overflow: bool,
) -> None:
    """Verify SHM mode keeps <= 256 B frames inline and overflows larger payloads up to 16 MiB."""
    broker = LeaseBroker(pool_size=2, max_overflow=1, stmt_capacity=8)
    assert broker.shm_fd is not None
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.setenv("VERTEBRA_BROKER_SHM_FD", str(broker.shm_fd))
    monkeypatch.setenv("VERTEBRA_BROKER_SHM_SIZE", str(broker.shm_size))

    assert pubsub_publish(topic, payload, idempotency_key) is None
    frames = broker.drain_channel(_SHM_PUBSUB_CHANNEL)
    assert len(frames) == 1
    channel_name, raw_payload, _ts, lease_id = frames[0]
    assert channel_name == _SHM_PUBSUB_CHANNEL
    assert lease_id is None
    if not expect_overflow:
        assert not raw_payload.startswith(_SHM_PUBSUB_OVERFLOW_MAGIC)
        assert len(raw_payload) <= _CHAN_MAX_PAYLOAD_BYTES

    is_overflow, decoded_topic, decoded_key, decoded_body = _decode_shm_pubsub_channel_frame(raw_payload)
    assert is_overflow is expect_overflow
    assert decoded_topic == topic
    assert decoded_key == idempotency_key
    assert decoded_body == expected_bytes


@pytest.mark.parametrize(
    ("topic", "payload", "idempotency_key"),
    [
        ("t", b"x" * (_MAX_PUBSUB_MESSAGE_BYTES - 4), None),
        ("t", b"x" * (_MAX_PUBSUB_MESSAGE_BYTES - 10), "long-key"),
        ("x" * (_U16_MAX + 1), b"ok", None),
        ("t", b"ok", "k" * (_U16_MAX + 1)),
    ],
)
@pytest.mark.parametrize("with_broker", [True, False])
def test_pubsub_publish_shm_mode_rejects_oversized_messages_and_fields(
    monkeypatch: pytest.MonkeyPatch,
    with_broker: bool,
    topic: str,
    payload: bytes,
    idempotency_key: str | None,
) -> None:
    """Verify SHM mode rejects messages above 16 MiB or fields above u16::MAX with ValueError."""
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    broker: LeaseBroker | None = None
    if with_broker:
        broker = LeaseBroker(pool_size=2, max_overflow=1, stmt_capacity=8)
        assert broker.shm_fd is not None
        monkeypatch.setenv("VERTEBRA_BROKER_SHM_FD", str(broker.shm_fd))
        monkeypatch.setenv("VERTEBRA_BROKER_SHM_SIZE", str(broker.shm_size))
    else:
        monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
        monkeypatch.delenv("VERTEBRA_BROKER_SHM_SIZE", raising=False)

    with pytest.raises(ValueError):
        pubsub_publish(topic, payload, idempotency_key)
    if broker is not None:
        assert broker.drain_channel(_SHM_PUBSUB_CHANNEL) == []


@pytest.mark.parametrize("payload", ["p" * 300, b"a" * 4096, b"b" * 65536])
def test_pubsub_publish_shm_mode_without_broker_fd_skips_overflow_allocation(
    monkeypatch: pytest.MonkeyPatch,
    payload: bytes | str,
) -> None:
    """Verify SHM mode without VERTEBRA_BROKER_SHM_FD validates payloads without allocating SHM."""
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_SIZE", raising=False)

    assert pubsub_publish("orders", payload, "no-broker-key") is None


def test_init_transport_shm_missing_env_raises_runtime_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ``init_transport('shm')`` attempts SHM initialization and reports missing env vars."""
    monkeypatch.delenv("VERTEBRA_REQ_RING_FD", raising=False)

    with pytest.raises(RuntimeError, match="failed to init SHM transport") as exc_info:
        init_transport("shm")
    assert "SHM transport is not supported on this platform" not in str(exc_info.value)


@pytest.mark.parametrize(
    "body",
    [
        b'{"ok":true}',
        bytearray(b'{"v":2}'),
    ],
)
def test_shm_discovery_publish_and_sse_drain_detached_with_broker_shm_fd(
    monkeypatch: pytest.MonkeyPatch,
    body: Buffer,
) -> None:
    """Verify SHM discovery publish/withdraw and ``sse_drain_detached`` with ``LeaseBroker.shm_fd``."""
    broker = LeaseBroker(pool_size=2, max_overflow=1, stmt_capacity=8)
    assert broker.shm_fd is not None
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.setenv("VERTEBRA_BROKER_SHM_FD", str(broker.shm_fd))
    monkeypatch.setenv("VERTEBRA_BROKER_SHM_SIZE", str(broker.shm_size))

    assert discovery_publish("/.well-known/mcp.json", body, "application/json") is True
    frames = broker.drain_channel(_SHM_DISCOVERY_CHANNEL)
    assert len(frames) == 1
    assert frames[0][0] == _SHM_DISCOVERY_CHANNEL

    assert discovery_withdraw("/.well-known/mcp.json") is True
    withdraw_frames = broker.drain_channel(_SHM_DISCOVERY_CHANNEL)
    assert len(withdraw_frames) == 1
    assert withdraw_frames[0][0] == _SHM_DISCOVERY_CHANNEL

    assert sse_drain_detached() == []


@pytest.mark.parametrize("payload", ["embedded-text", b"x" * 512])
def test_pubsub_publish_embedded_mode_allows_large_payload_without_sink(
    monkeypatch: pytest.MonkeyPatch,
    payload: bytes | str,
) -> None:
    """Verify Embedded mode routes through ``BatchBridge`` and tolerates payloads larger than 256 bytes."""
    monkeypatch.delenv("VERTEBRA_TRANSPORT_MODE", raising=False)
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_SIZE", raising=False)
    init_transport("inprocess")

    assert pubsub_publish("alerts", payload, "embedded-key") is None


def test_init_transport_inprocess_pins_transport_mode_against_env_mutation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Once ``init_transport('inprocess')`` runs, mutating ``VERTEBRA_TRANSPORT_MODE`` does not switch to SHM."""
    broker = LeaseBroker(pool_size=2, max_overflow=1, stmt_capacity=8)
    assert broker.shm_fd is not None
    init_transport("inprocess")
    monkeypatch.setenv("VERTEBRA_TRANSPORT_MODE", "shm")
    monkeypatch.setenv("VERTEBRA_BROKER_SHM_FD", str(broker.shm_fd))
    monkeypatch.setenv("VERTEBRA_BROKER_SHM_SIZE", str(broker.shm_size))

    assert pubsub_publish("pinned.topic", b"inprocess-only", None) is None
    assert broker.drain_channel(_SHM_PUBSUB_CHANNEL) == []
