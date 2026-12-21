"""Unit tests for StdioMCPTransport non-blocking notification dispatch and re-entrant RPC safety."""

import asyncio
import logging
import sys
from typing import Any

import pytest

from vertebra.agent.mcp.transports._mixin import MAX_SERVER_REQUEST_TASKS
from vertebra.agent.mcp.transports.stdio import StdioMCPTransport
from vertebra.utils.serializers import encode_json_bytes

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
