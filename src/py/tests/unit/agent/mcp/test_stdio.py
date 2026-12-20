"""Unit tests for StdioMCPTransport non-blocking notification dispatch and re-entrant RPC safety."""

import asyncio
import sys
from typing import Any

from vertebra.agent.mcp.transports.stdio import StdioMCPTransport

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
