"""Unit tests for bidirectional ACPConnection framing, cancellation, and error bounds."""

import asyncio
import logging
from typing import Any

import pytest

from tests.async_helpers import sleep_forever, wait_all_tasks_blocked
from vertebra.agent.acp.connection import (
    ACPConnection,
    ACPProtocolError,
    create_memory_acp_pair,
)
from vertebra.agent.acp.models import ACP_REQUEST_CANCELLED
from vertebra.utils.concurrency import TaskGroup, create_memory_channel
from vertebra.utils.serializers import decode_json, encode_json_bytes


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

    async with TaskGroup() as tg:
        tg.start_soon(server.run)
        await client_t.send(raw_frame)
        async for reply_bytes in client_t.receive():
            reply = decode_json(reply_bytes)
            assert reply["error"]["code"] == expected_code
            break
        await client_t.aclose()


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

    async with TaskGroup() as tg:
        tg.start_soon(server.run)
        await client_t.send(oversized)
        async for reply_bytes in client_t.receive():
            reply = decode_json(reply_bytes)
            assert reply["error"]["code"] == -32600
            assert "exceeded max size" in reply["error"]["message"]
            break
        await client_t.aclose()

    assert not called


async def test_acp_connection_bidirectional_rpc_and_cancellation() -> None:
    """Server can invoke client RPCs mid-request, and inbound request scopes cancel with -32800."""
    client_t, server_t = create_memory_acp_pair()
    slow_started = asyncio.Event()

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
            await sleep_forever()
        raise ACPProtocolError(-32601, f"Unknown method {method}")

    server = ACPConnection(server_t, on_request=server_request)

    async with TaskGroup() as tg:
        tg.start_soon(server.run)
        tg.start_soon(client.run)

        roundtrip = await client.send_request("roundtrip", {"value": "hello"})
        assert roundtrip == {"nested": {"ok": True, "echo": "hello"}}

        cancelled_error: ACPProtocolError | None = None
        slow_done = asyncio.Event()

        async def run_slow() -> None:
            nonlocal cancelled_error
            try:
                await client.send_request("slow", {})
            except ACPProtocolError as exc:
                cancelled_error = exc
            finally:
                slow_done.set()

        tg.start_soon(run_slow)
        await slow_started.wait()
        assert server.cancel_inbound_request(2) is True
        await slow_done.wait()
        assert cancelled_error is not None
        assert cancelled_error.code == ACP_REQUEST_CANCELLED
        await client.aclose()
        await server.aclose()


async def test_acp_connection_fails_pending_outbound_on_eof() -> None:
    """Closing the transport wakes pending outbound send_request callers with ACP_REQUEST_CANCELLED."""
    client_t, server_t = create_memory_acp_pair()
    client = ACPConnection(client_t)

    async def close_peer() -> None:
        await wait_all_tasks_blocked()
        await server_t.aclose()

    async with TaskGroup() as tg:
        tg.start_soon(client.run)
        tg.start_soon(close_peer)
        with pytest.raises(ACPProtocolError) as exc_info:
            await client.send_request("never_answered", {})
        assert exc_info.value.code == ACP_REQUEST_CANCELLED


async def test_acp_connection_cancels_outbound_immediately_and_fires_on_disconnect() -> None:
    """Peer disconnect cancels in-flight outbound RPCs inside active inbound handlers immediately."""
    client_t, server_t = create_memory_acp_pair()
    handler_started = asyncio.Event()
    disconnect_fired = asyncio.Event()
    outbound_error: ACPProtocolError | None = None

    async def server_request(method: str, _params: dict[str, Any]) -> Any:
        nonlocal outbound_error
        if method == "needs_permission":
            handler_started.set()
            try:
                await server.send_request("session/request_permission", {"sessionId": "s1"}, timeout_s=300.0)
            except ACPProtocolError as exc:
                outbound_error = exc
                return {"stopReason": "cancelled"}
        return {}

    server = ACPConnection(server_t, on_request=server_request)

    async with asyncio.timeout(2.0):
        async with TaskGroup() as tg:
            tg.start_soon(lambda: server.run(on_disconnect=disconnect_fired.set))
            await client_t.send(encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "needs_permission"}))
            await handler_started.wait()
            await wait_all_tasks_blocked()
            await client_t.aclose()
            await disconnect_fired.wait()

    assert outbound_error is not None
    assert outbound_error.code == ACP_REQUEST_CANCELLED


async def test_acp_connection_cancel_outbound_for_scope_isolates_sessions() -> None:
    """cancel_outbound_for_scope fails only matching scoped RPCs and leaves other scopes intact."""
    client_t, server_t = create_memory_acp_pair()
    received_reqs: dict[str, int] = {}
    both_received = asyncio.Event()

    async def peer_loop() -> None:
        async for raw in server_t.receive():
            msg = decode_json(raw)
            sid = msg["params"]["sessionId"]
            received_reqs[sid] = msg["id"]
            if len(received_reqs) == 2:
                both_received.set()

    conn = ACPConnection(client_t)
    results: dict[str, Any] = {}
    both_done = asyncio.Event()

    async def call_scoped(scope: str) -> None:
        try:
            results[scope] = await conn.send_request("client/op", {"sessionId": scope}, scope_key=scope)
        except ACPProtocolError as exc:
            results[scope] = exc
        finally:
            if len(results) == 2:
                both_done.set()

    async with TaskGroup() as tg:
        tg.start_soon(conn.run)
        tg.start_soon(peer_loop)
        tg.start_soon(call_scoped, "sess-a")
        tg.start_soon(call_scoped, "sess-b")
        await both_received.wait()

        assert conn.cancel_outbound_for_scope("sess-a", reason="cancelled-a") == 1
        await server_t.send(encode_json_bytes({"jsonrpc": "2.0", "id": received_reqs["sess-b"], "result": {"ok": "b"}}))
        await both_done.wait()

        await conn.aclose()
        await server_t.aclose()

    assert isinstance(results["sess-a"], ACPProtocolError)
    assert results["sess-a"].code == ACP_REQUEST_CANCELLED
    assert results["sess-b"] == {"ok": "b"}


async def test_acp_connection_dispatches_notifications_in_fifo_order_before_response_returns() -> None:
    """Queued async notifications execute strictly in order and flush before send_request returns."""
    client_t, server_t = create_memory_acp_pair()
    observed: list[int] = []
    in_flight = 0
    max_concurrent = 0

    async def on_notification(method: str, params: dict[str, Any]) -> None:
        nonlocal in_flight, max_concurrent
        assert method == "session/update"
        in_flight += 1
        max_concurrent = max(max_concurrent, in_flight)
        seq = int(params["seq"])
        await asyncio.sleep(0.02 if seq == 0 else 0.002)
        observed.append(seq)
        in_flight -= 1

    async def server_loop() -> None:
        async for raw in server_t.receive():
            msg = decode_json(raw)
            for seq in range(5):
                await server_t.send(
                    encode_json_bytes({"jsonrpc": "2.0", "method": "session/update", "params": {"seq": seq}})
                )
            await server_t.send(encode_json_bytes({"jsonrpc": "2.0", "id": msg["id"], "result": {"done": True}}))
            break

    client = ACPConnection(client_t, on_notification=on_notification)
    async with TaskGroup() as tg:
        tg.start_soon(client.run)
        tg.start_soon(server_loop)
        result = await client.send_request("session/prompt", {})
        assert result == {"done": True}
        assert observed == [0, 1, 2, 3, 4]
        assert max_concurrent == 1
        await client.aclose()
        await server_t.aclose()


async def test_acp_connection_bounded_notification_channel_preserves_barrier(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """ACPConnection drops overflowing notifications with a warning and preserves retained order and barrier."""
    client_t, server_t = create_memory_acp_pair(max_buffer_size=32)
    observed: list[int] = []
    first_entered = asyncio.Event()
    release_first = asyncio.Event()

    async def on_notification(method: str, params: dict[str, Any]) -> None:
        assert method == "session/update"
        seq = int(params["seq"])
        if seq == 0:
            first_entered.set()
            await release_first.wait()
        observed.append(seq)

    with pytest.raises(ValueError, match="max_queued_notifications"):
        ACPConnection(client_t, max_queued_notifications=0)

    client = ACPConnection(client_t, on_notification=on_notification, max_queued_notifications=2)

    async def server_loop() -> None:
        async for raw in server_t.receive():
            msg = decode_json(raw)
            await server_t.send(encode_json_bytes({"jsonrpc": "2.0", "method": "session/update", "params": {"seq": 0}}))
            await asyncio.wait_for(first_entered.wait(), timeout=2.0)
            for seq in range(1, 8):
                await server_t.send(
                    encode_json_bytes({"jsonrpc": "2.0", "method": "session/update", "params": {"seq": seq}})
                )
            await server_t.send(encode_json_bytes({"jsonrpc": "2.0", "id": msg["id"], "result": {"ok": True}}))
            loop = asyncio.get_running_loop()
            while not client._pending_barriers:
                tick: asyncio.Future[None] = loop.create_future()
                loop.call_soon(tick.set_result, None)
                await tick
            release_first.set()
            break

    with caplog.at_level(logging.WARNING, logger="vertebra.agent.acp.connection"):
        async with TaskGroup() as tg:
            tg.start_soon(client.run)
            tg.start_soon(server_loop)
            result = await asyncio.wait_for(client.send_request("session/prompt", {}), timeout=2.0)
            assert result == {"ok": True}
            assert observed == [0, 1, 2]
            await client.aclose()
            await server_t.aclose()

    assert "Dropped ACP notification session/update because queue is full" in caplog.text


async def test_acp_connection_full_queue_notification_send_request_does_not_deadlock() -> None:
    """A notification handler calling send_request completes even when the notification queue is full."""
    client_t, server_t = create_memory_acp_pair(max_buffer_size=32)
    first_entered = asyncio.Event()
    burst_sent = asyncio.Event()
    nested_done = asyncio.Event()
    nested_results: list[Any] = []
    client_holder: list[ACPConnection] = []

    async def on_notification(_method: str, params: dict[str, Any]) -> None:
        if int(params["seq"]) == 0:
            first_entered.set()
            await burst_sent.wait()
            reply = await client_holder[0].send_request("client/ping", {}, timeout_s=2.0)
            nested_results.append(reply)
            nested_done.set()

    client = ACPConnection(client_t, on_notification=on_notification, max_queued_notifications=1)
    client_holder.append(client)

    async def server_loop() -> None:
        await server_t.send(encode_json_bytes({"jsonrpc": "2.0", "method": "session/update", "params": {"seq": 0}}))
        await asyncio.wait_for(first_entered.wait(), timeout=2.0)
        for seq in range(1, 6):
            await server_t.send(
                encode_json_bytes({"jsonrpc": "2.0", "method": "session/update", "params": {"seq": seq}})
            )
        burst_sent.set()
        async for raw in server_t.receive():
            msg = decode_json(raw)
            if msg.get("method") == "client/ping":
                await server_t.send(encode_json_bytes({"jsonrpc": "2.0", "id": msg["id"], "result": {"pong": True}}))
                break

    async with TaskGroup() as tg:
        tg.start_soon(client.run)
        tg.start_soon(server_loop)
        await asyncio.wait_for(nested_done.wait(), timeout=2.0)
        assert nested_results == [{"pong": True}]
        await client.aclose()
        await server_t.aclose()


async def test_acp_connection_enqueue_barrier_clears_on_cancellation() -> None:
    """Cancelling a blocked _enqueue_barrier discards and sets the barrier event."""
    client_t, server_t = create_memory_acp_pair()
    conn = ACPConnection(client_t)
    send_stream: Any
    recv_stream: Any
    send_stream, recv_stream = create_memory_channel(1)
    send_stream.send_nowait(("session/update", {}))
    barrier = asyncio.Event()
    conn._pending_barriers.add(barrier)
    try:
        task = asyncio.create_task(conn._enqueue_barrier(send_stream, barrier))
        loop = asyncio.get_running_loop()
        tick: asyncio.Future[None] = loop.create_future()
        loop.call_soon(tick.set_result, None)
        await tick
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert barrier.is_set()
        assert barrier not in conn._pending_barriers
    finally:
        await send_stream.aclose()
        await recv_stream.aclose()
        await client_t.aclose()
        await server_t.aclose()
