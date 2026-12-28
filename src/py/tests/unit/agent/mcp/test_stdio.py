"""Unit tests for StdioMCPTransport non-blocking notification dispatch and re-entrant RPC safety."""

import asyncio
import io
import logging
import sys
from collections.abc import AsyncIterator, Mapping
from types import SimpleNamespace
from typing import Any

import pytest

from tests.unit._wire import WireRequest, WireResponse, WireServer
from vertebra.agent.mcp.protocol import CLIENT_CAPABILITIES_META, CLIENT_INFO_META, PROTOCOL_VERSION_META
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.stdio import run_stdio_server
from vertebra.agent.mcp.stdio_bridge import BridgeResponse, PooledBridgeTransport, StaticTokenSource, _StdioRelay
from vertebra.agent.mcp.transports._mixin import MAX_SERVER_REQUEST_TASKS
from vertebra.agent.mcp.transports.stdio import StdioMCPTransport
from vertebra.utils.http_client import AsyncHttpClient, HttpClientError
from vertebra.utils.serializers import decode_json, encode_json_bytes

_REENTRANT_STDIO_SERVER = """
import json, sys

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    frame = json.loads(line)
    method = frame.get("method")
    req_id = frame.get("id")
    if method == "initialize":
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2025-11-25",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "reentrant-stdio", "version": "1.0"},
            },
        }
        sys.stdout.write(json.dumps(resp) + "\\n")
        sys.stdout.flush()
    elif method == "tools/call":
        name = frame["params"]["name"]
        if name == "trigger":
            notif = {
                "jsonrpc": "2.0",
                "method": "notifications/message",
                "params": {"level": "info", "data": "call-nested"},
            }
            sys.stdout.write(json.dumps(notif) + "\\n")
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": "triggered"}], "isError": False},
            }
            sys.stdout.write(json.dumps(resp) + "\\n")
            sys.stdout.flush()
        elif name == "nested":
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": "nested-ok"}], "isError": False},
            }
            sys.stdout.write(json.dumps(resp) + "\\n")
            sys.stdout.flush()
"""


async def test_stdio_notification_callback_can_issue_reentrant_call_tool_without_deadlock() -> None:
    """Verify notification callbacks offloaded from _read_stdout_loop can invoke call_tool() without deadlocking."""
    nested_done = asyncio.Event()
    nested_results: list[dict[str, Any]] = []
    transport_ref: list[StdioMCPTransport] = []

    async def _on_notification(frame: dict[str, Any]) -> None:
        if frame.get("method") == "notifications/message":
            result = await transport_ref[0].call_tool("nested", {})
            nested_results.append(result)
            nested_done.set()

    transport = StdioMCPTransport(
        [sys.executable, "-u", "-c", _REENTRANT_STDIO_SERVER],
        timeout_s=5.0,
        on_notification=_on_notification,
    )
    transport_ref.append(transport)

    async with transport:
        trigger_res = await transport.call_tool("trigger", {})
        assert trigger_res["content"][0]["text"] == "triggered"
        async with asyncio.timeout(3.0):
            await nested_done.wait()

    assert len(nested_results) == 1
    assert nested_results[0]["content"][0]["text"] == "nested-ok"


async def test_stdio_transport_caps_server_requests_and_ignores_post_close_enqueue(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """StdioMCPTransport drops server requests past MAX_SERVER_REQUEST_TASKS and ignores post-close enqueue."""
    seen: list[dict[str, Any]] = []
    transport = StdioMCPTransport([sys.executable, "-c", ""], on_notification=seen.append)
    gate = asyncio.Event()
    handled_ids: list[int] = []

    async def _slow_handle(frame: dict[str, Any]) -> None:
        handled_ids.append(int(frame["id"]))
        await asyncio.wait_for(gate.wait(), timeout=5.0)

    monkeypatch.setattr(transport, "_handle_server_request", _slow_handle)

    reader = asyncio.StreamReader()
    for idx in range(MAX_SERVER_REQUEST_TASKS + 3):
        reader.feed_data(encode_json_bytes({"jsonrpc": "2.0", "id": idx, "method": "ping"}) + b"\n")
    reader.feed_eof()

    try:
        with caplog.at_level(logging.WARNING, logger="vertebra.agent.mcp.transports.stdio"):
            await asyncio.wait_for(transport._read_stdout_loop(reader), timeout=5.0)
            assert len(transport._callback_tasks) == MAX_SERVER_REQUEST_TASKS
            assert "server-request limit reached" in caplog.text
    finally:
        gate.set()
        await asyncio.wait_for(transport.aclose(), timeout=5.0)
    assert len(handled_ids) <= MAX_SERVER_REQUEST_TASKS

    transport._enqueue_notification({"jsonrpc": "2.0", "method": "notifications/message", "params": {}})
    assert transport._notifications._task is None
    assert transport._notifications._queue.empty()
    assert seen == []


@pytest.mark.parametrize(
    ("method", "negotiated_version", "session_id", "initial_meta", "expected_meta"),
    [
        (
            "initialize",
            None,
            None,
            {
                PROTOCOL_VERSION_META: "2026-07-28",
                CLIENT_INFO_META: {"name": "c"},
                CLIENT_CAPABILITIES_META: {},
            },
            None,
        ),
        (
            "initialize",
            None,
            None,
            {PROTOCOL_VERSION_META: "2026-07-28", "custom": "keep"},
            {"custom": "keep"},
        ),
        (
            "tools/call",
            "2025-11-25",
            "sess-2025",
            {
                PROTOCOL_VERSION_META: "2026-07-28",
                CLIENT_INFO_META: {"name": "c"},
                CLIENT_CAPABILITIES_META: {},
            },
            None,
        ),
        (
            "tools/call",
            None,
            "sess-active",
            {PROTOCOL_VERSION_META: "2026-07-28", "custom": "keep"},
            {"custom": "keep"},
        ),
        (
            "tools/call",
            "2026-07-28",
            None,
            {"custom": "keep"},
            {
                PROTOCOL_VERSION_META: "2026-07-28",
                CLIENT_INFO_META: {"name": "vertebra-bridge"},
                CLIENT_CAPABILITIES_META: {},
                "custom": "keep",
            },
        ),
    ],
)
def test_stdio_relay_prepare_request_meta_hygiene(
    method: str,
    negotiated_version: str | None,
    session_id: str | None,
    initial_meta: dict[str, Any],
    expected_meta: dict[str, Any] | None,
) -> None:
    """_prepare_request strips stateless _meta keys on initialize and 2025-* sessions while keeping them on 2026-07-28."""

    async def _noop_transport(_url: str, _headers: dict[str, str], _body: bytes) -> bytes:
        return b""

    relay = _StdioRelay(
        url="http://example.test/mcp",
        token_source=StaticTokenSource("test-token-placeholder"),
        timeout_s=5.0,
        max_message_bytes=1_048_576,
        stdin=None,
        stdout=None,
        transport=_noop_transport,
        reconnect_base_delay_s=0.1,
    )
    relay._negotiated_version = negotiated_version
    relay._active_session_id = session_id

    frame: dict[str, Any] = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": {"name": "echo", "_meta": dict(initial_meta)},
    }
    prepared = relay._prepare_request(encode_json_bytes(frame), frame, method)
    assert prepared is not None
    payload, _, _ = prepared
    out_frame = decode_json(payload)
    out_params = out_frame["params"]
    if expected_meta is None:
        assert "_meta" not in out_params
    else:
        out_meta = out_params["_meta"]
        for key, value in expected_meta.items():
            if key == CLIENT_INFO_META:
                assert out_meta[key]["name"] == value["name"]
            else:
                assert out_meta[key] == value


async def test_pooled_bridge_transport_routes_tasks_result_to_long_read_client() -> None:
    """PooledBridgeTransport uses a lazily created long-read client for tasks/result and closes both on aclose."""

    async def request(_req: WireRequest) -> WireResponse:
        return WireResponse(
            status=200,
            headers=(("Content-Type", "application/json"),),
            chunks=(encode_json_bytes({"jsonrpc": "2.0", "id": 1, "result": {"ok": True}}),),
        )

    async with WireServer(request) as server:
        transport = PooledBridgeTransport()
        initial_client: AsyncHttpClient | None = None
        active_long_read: AsyncHttpClient | None = None
        try:
            normal_resp = await transport.request(
                "POST",
                f"{server.url}/rpc",
                {"Content-Type": "application/json", "Mcp-Method": "tools/list"},
                b"{}",
                5.0,
            )
            assert normal_resp.status == 200
            initial_client = transport._client
            assert initial_client is not None
            initial_long_read = transport._long_read_client
            assert initial_long_read is None

            long_resp = await transport.request(
                "POST",
                f"{server.url}/rpc",
                {"Content-Type": "application/json", "Mcp-Method": "tasks/result"},
                b"{}",
                5.0,
            )
            assert long_resp.status == 200
            assert decode_json(long_resp.body) == {"jsonrpc": "2.0", "id": 1, "result": {"ok": True}}
            active_long_read = transport._long_read_client
            assert active_long_read is not None
            assert active_long_read is not initial_client
        finally:
            await transport.aclose()

        assert transport._client is None
        assert transport._long_read_client is None
        assert initial_client.closed
        assert active_long_read.closed

        only_long = PooledBridgeTransport()
        only_long_ref: AsyncHttpClient | None = None
        try:
            await only_long.request(
                "POST",
                f"{server.url}/rpc",
                {"Content-Type": "application/json", "Mcp-Method": "tasks/result"},
                b"{}",
                5.0,
            )
            only_long_ref = only_long._long_read_client
            assert only_long._client is None
            assert only_long_ref is not None
        finally:
            await only_long.aclose()
        assert only_long._long_read_client is None
        assert only_long_ref.closed

        injected = AsyncHttpClient(trust_env=False)
        try:
            borrowed = PooledBridgeTransport(client=injected)
            borrowed_resp = await borrowed.request(
                "POST",
                f"{server.url}/rpc",
                {"Content-Type": "application/json", "Mcp-Method": "tasks/result"},
                b"{}",
                5.0,
            )
            assert borrowed_resp.status == 200
            assert borrowed._long_read_client is None
            await borrowed.aclose()
            assert not injected.closed
        finally:
            injected.close()


async def test_stdio_relay_tasks_result_does_not_block_stdin_and_handles_transport_errors() -> None:
    """In-flight tasks/result runs asynchronously so subsequent requests, errors, and EOF teardown stay responsive."""
    init_done = asyncio.Event()
    result_started = asyncio.Event()
    result_done = asyncio.Event()
    cancel_done = asyncio.Event()
    error_done = asyncio.Event()
    release_result = asyncio.Event()
    deleted = asyncio.Event()
    emitted: list[dict[str, Any]] = []

    class _FakeTransport:
        async def request(
            self,
            method: str,
            url: str,
            headers: Mapping[str, str],
            body: bytes,
            timeout_s: float,
        ) -> BridgeResponse:
            _ = url, headers, timeout_s
            if method == "GET":
                return BridgeResponse(status=405, headers={})
            if method == "DELETE":
                deleted.set()
                return BridgeResponse(status=204, headers={})
            frame = decode_json(body)
            rpc_method = frame.get("method")
            req_id = frame.get("id")
            if rpc_method == "initialize":
                return BridgeResponse(
                    status=200,
                    headers={"Content-Type": "application/json", "Mcp-Session-Id": "sess-relay"},
                    body=encode_json_bytes(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {"protocolVersion": "2025-11-25", "capabilities": {}},
                        }
                    ),
                )
            if rpc_method == "tasks/result":
                task_id = frame["params"]["taskId"]
                if task_id == "task-error":
                    raise HttpClientError("connection reset")
                result_started.set()
                await release_result.wait()
                return BridgeResponse(
                    status=200,
                    headers={"Content-Type": "application/json"},
                    body=encode_json_bytes(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {"content": [{"type": "text", "text": "completed"}]},
                        }
                    ),
                )
            if rpc_method == "tasks/cancel":
                assert result_started.is_set()
                return BridgeResponse(
                    status=200,
                    headers={"Content-Type": "application/json"},
                    body=encode_json_bytes({"jsonrpc": "2.0", "id": req_id, "result": {"status": "cancelled"}}),
                )
            return BridgeResponse(status=202, headers={})

    async def _stdout(raw: bytes) -> None:
        frame = decode_json(raw)
        emitted.append(frame)
        if frame.get("id") == 1:
            init_done.set()
        elif frame.get("id") == 2:
            result_done.set()
        elif frame.get("id") == 3:
            cancel_done.set()
        elif frame.get("id") == 4:
            error_done.set()

    async def _stdin() -> AsyncIterator[bytes]:
        yield encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"protocolVersion": "2025-11-25"},
            }
        )
        await asyncio.wait_for(init_done.wait(), timeout=2.0)
        yield encode_json_bytes(
            {"jsonrpc": "2.0", "id": 2, "method": "tasks/result", "params": {"taskId": "task-block"}}
        )
        await asyncio.wait_for(result_started.wait(), timeout=2.0)
        yield encode_json_bytes(
            {"jsonrpc": "2.0", "id": 3, "method": "tasks/cancel", "params": {"taskId": "task-block"}}
        )
        await asyncio.wait_for(cancel_done.wait(), timeout=2.0)
        assert not any(frame.get("id") == 2 for frame in emitted)
        yield encode_json_bytes(
            {"jsonrpc": "2.0", "id": 4, "method": "tasks/result", "params": {"taskId": "task-error"}}
        )
        release_result.set()
        await asyncio.wait_for(asyncio.gather(result_done.wait(), error_done.wait()), timeout=2.0)

    relay = _StdioRelay(
        url="http://example.test/mcp",
        token_source=StaticTokenSource("test-token-placeholder"),
        timeout_s=5.0,
        max_message_bytes=1_048_576,
        stdin=_stdin(),
        stdout=_stdout,
        transport=_FakeTransport(),
        reconnect_base_delay_s=0.1,
    )
    assert await asyncio.wait_for(relay.run(), timeout=2.0) == 0
    by_id = {frame["id"]: frame for frame in emitted}
    assert by_id[3]["result"] == {"status": "cancelled"}
    assert by_id[2]["result"] == {"content": [{"type": "text", "text": "completed"}]}
    assert by_id[4]["error"]["code"] == -32603
    assert "HttpClientError" in by_id[4]["error"]["message"]
    assert deleted.is_set()
    assert relay._active_posts == {}

    eof_started = asyncio.Event()
    eof_release = asyncio.Event()
    eof_deleted = asyncio.Event()

    class _BlockingResultTransport:
        async def request(
            self,
            method: str,
            url: str,
            headers: Mapping[str, str],
            body: bytes,
            timeout_s: float,
        ) -> BridgeResponse:
            _ = url, headers, timeout_s
            if method == "GET":
                return BridgeResponse(status=405, headers={})
            if method == "DELETE":
                eof_deleted.set()
                return BridgeResponse(status=204, headers={})
            frame = decode_json(body)
            if frame.get("method") == "initialize":
                return BridgeResponse(
                    status=200,
                    headers={"Content-Type": "application/json", "Mcp-Session-Id": "sess-eof"},
                    body=encode_json_bytes(
                        {
                            "jsonrpc": "2.0",
                            "id": frame["id"],
                            "result": {"protocolVersion": "2025-11-25", "capabilities": {}},
                        }
                    ),
                )
            eof_started.set()
            await eof_release.wait()
            return BridgeResponse(status=200, headers={"Content-Type": "application/json"}, body=b"{}")

    eof_init = asyncio.Event()

    async def _eof_stdout(raw: bytes) -> None:
        if decode_json(raw).get("id") == 1:
            eof_init.set()

    async def _eof_stdin() -> AsyncIterator[bytes]:
        yield encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"protocolVersion": "2025-11-25"},
            }
        )
        await asyncio.wait_for(eof_init.wait(), timeout=2.0)
        yield encode_json_bytes({"jsonrpc": "2.0", "id": 9, "method": "tasks/result", "params": {"taskId": "task-eof"}})
        await asyncio.wait_for(eof_started.wait(), timeout=2.0)

    eof_relay = _StdioRelay(
        url="http://example.test/mcp",
        token_source=StaticTokenSource("test-token-placeholder"),
        timeout_s=5.0,
        max_message_bytes=1_048_576,
        stdin=_eof_stdin(),
        stdout=_eof_stdout,
        transport=_BlockingResultTransport(),
        reconnect_base_delay_s=0.1,
    )
    try:
        assert await asyncio.wait_for(eof_relay.run(), timeout=2.0) == 0
        assert eof_deleted.is_set()
        assert eof_relay._active_posts == {}
    finally:
        eof_release.set()


async def test_run_stdio_server_bounds_default_stdin_line_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    """Default stdin reads cap each line at max_message_bytes and discard oversized tails."""
    oversized = b'{"jsonrpc":"2.0","id":1,"method":"ping","pad":"' + (b"a" * 512) + b'"}\n'
    valid = encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": "ping"}) + b"\n"
    raw_stream = io.BytesIO(oversized + valid)
    seen_limits: list[int | None] = []

    class _BoundedRecordingStream:
        def readline(self, size: int = -1) -> bytes:
            seen_limits.append(size)
            return raw_stream.readline(size)

    monkeypatch.setattr(sys, "stdin", SimpleNamespace(buffer=_BoundedRecordingStream()))
    outputs: list[dict[str, Any]] = []

    async def _capture(payload: bytes) -> None:
        outputs.append(decode_json(payload))

    core = MCPCore()
    try:
        rc = await run_stdio_server(core, stdout=_capture, max_message_bytes=128)
        assert rc == 0
    finally:
        await core.aclose()

    assert seen_limits and all(limit is not None and limit > 0 for limit in seen_limits)
    assert any(msg.get("error", {}).get("code") == -32600 for msg in outputs)
    assert any(msg.get("id") == 2 and "result" in msg for msg in outputs)


async def test_run_stdio_server_accepts_exact_max_bytes_crlf_line(monkeypatch: pytest.MonkeyPatch) -> None:
    """A CRLF-terminated message whose stripped payload equals max_message_bytes is not truncated."""
    payload = encode_json_bytes({"jsonrpc": "2.0", "id": 7, "method": "ping"})
    raw_stream = io.BytesIO(payload + b"\r\n")
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(buffer=raw_stream))
    outputs: list[dict[str, Any]] = []

    async def _capture(data: bytes) -> None:
        outputs.append(decode_json(data))

    core = MCPCore()
    try:
        rc = await run_stdio_server(core, stdout=_capture, max_message_bytes=len(payload))
        assert rc == 0
    finally:
        await core.aclose()

    assert len(outputs) == 1
    assert outputs[0].get("id") == 7
    assert "result" in outputs[0]
