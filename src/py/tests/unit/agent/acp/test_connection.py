"""Unit tests for bidirectional ACPConnection framing, cancellation, and error bounds."""

from __future__ import annotations

from typing import Any

import anyio
import pytest

from vertebra.agent.acp.connection import (
    ACPConnection,
    ACPProtocolError,
    create_memory_acp_pair,
)
from vertebra.agent.acp.models import ACP_REQUEST_CANCELLED
from vertebra.utils.serializers import decode_json, encode_json_bytes


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("raw_frame", "expected_code"),
    [
        (b'[{"jsonrpc":"2.0","id":1,"method":"ping"}]', -32600),
        (b'{"jsonrpc":"2.0","id":null,"method":"ping"}', -32600),
        (b"{not-valid-json", -32700),
        (b'{"jsonrpc":"2.0","id":1,"method":"ping","params":[1,2,3]}', -32602),
    ],
    ids=["batch-array", "null-id", "parse-error", "non-object-params"],
)
async def test_acp_connection_rejects_invalid_frames(raw_frame: bytes, expected_code: int) -> None:
    """ACPConnection rejects batch arrays, null IDs, invalid JSON, and non-object params."""
    client_t, server_t = create_memory_acp_pair()

    async def on_request(method: str, params: dict[str, Any]) -> Any:
        return {"method": method, "params": params}

    server = ACPConnection(server_t, on_request=on_request)

    async with anyio.create_task_group() as tg:
        tg.start_soon(server.run)
        await client_t.send(raw_frame)
        async for reply_bytes in client_t.receive():
            reply = decode_json(reply_bytes)
            assert reply["error"]["code"] == expected_code
            break
        await client_t.aclose()


@pytest.mark.anyio
async def test_acp_connection_enforces_max_message_bytes() -> None:
    """Frames larger than max_message_bytes receive -32600 without invoking handlers."""
    client_t, server_t = create_memory_acp_pair()
    called = False

    async def on_request(_method: str, _params: dict[str, Any]) -> Any:
        nonlocal called
        called = True
        return {}

    server = ACPConnection(server_t, on_request=on_request, max_message_bytes=128)
    oversized = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "echo", "params": {"text": "a" * 300}})

    async with anyio.create_task_group() as tg:
        tg.start_soon(server.run)
        await client_t.send(oversized)
        async for reply_bytes in client_t.receive():
            reply = decode_json(reply_bytes)
            assert reply["error"]["code"] == -32600
            assert "exceeded max size" in reply["error"]["message"]
            break
        await client_t.aclose()

    assert not called


@pytest.mark.anyio
async def test_acp_connection_bidirectional_rpc_and_cancellation() -> None:
    """Server can invoke client RPCs mid-request, and inbound request scopes cancel with -32800."""
    client_t, server_t = create_memory_acp_pair()
    slow_started = anyio.Event()

    async def client_request(method: str, params: dict[str, Any]) -> Any:
        assert method == "client/check"
        return {"ok": True, "echo": params["value"]}

    client = ACPConnection(client_t, on_request=client_request)

    async def server_request(method: str, params: dict[str, Any]) -> Any:
        if method == "roundtrip":
            nested = await server.send_request("client/check", {"value": params["value"]})
            return {"nested": nested}
        if method == "slow":
            slow_started.set()
            await anyio.sleep(30)
            return {"never": True}
        raise ACPProtocolError(-32601, f"Unknown method {method}")

    server = ACPConnection(server_t, on_request=server_request)

    async with anyio.create_task_group() as tg:
        tg.start_soon(server.run)
        tg.start_soon(client.run)

        roundtrip = await client.send_request("roundtrip", {"value": "hello"})
        assert roundtrip == {"nested": {"ok": True, "echo": "hello"}}

        cancelled_error: ACPProtocolError | None = None

        async def run_slow() -> None:
            nonlocal cancelled_error
            try:
                await client.send_request("slow", {})
            except ACPProtocolError as exc:
                cancelled_error = exc

        tg.start_soon(run_slow)
        await slow_started.wait()
        assert server.cancel_inbound_request(2) is True
        while cancelled_error is None:
            await anyio.sleep(0.01)

        assert cancelled_error.code == ACP_REQUEST_CANCELLED
        await client.aclose()
        await server.aclose()


@pytest.mark.anyio
async def test_acp_connection_fails_pending_outbound_on_eof() -> None:
    """Closing the transport wakes pending outbound send_request callers with ACP_REQUEST_CANCELLED."""
    client_t, server_t = create_memory_acp_pair()
    client = ACPConnection(client_t)

    async def close_peer() -> None:
        await anyio.sleep(0.02)
        await server_t.aclose()

    async with anyio.create_task_group() as tg:
        tg.start_soon(client.run)
        tg.start_soon(close_peer)
        with pytest.raises(ACPProtocolError) as exc_info:
            await client.send_request("never_answered", {})
        assert exc_info.value.code == ACP_REQUEST_CANCELLED
