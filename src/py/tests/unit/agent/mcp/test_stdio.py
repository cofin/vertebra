"""Unit tests for MCP stdio server elicitation routing and continuation isolation."""

import asyncio
from collections.abc import AsyncIterator
from typing import Any

from vertebra.agent.core.context import (
    current_agent_context,
)
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import (
    MCPConfig,
    MCPCore,
    MCPInputRequest,
    MCPInputRequired,
    ToolRegistry,
)
from vertebra.agent.mcp.mrtr import CONTINUATION_CONTEXT_KEY
from vertebra.agent.mcp.stdio import run_stdio_server
from vertebra.utils.concurrency import MemoryReceiveStream, MemorySendStream, TaskGroup, create_memory_channel
from vertebra.utils.serializers import decode_json, encode_json_bytes


async def test_mcp_stdio_routes_client_elicitation_responses_for_confirmation_and_input_required() -> None:
    """Verify run_stdio_server routes client JSON-RPC responses back to awaiting confirmation and MCPInputRequired calls."""
    executed: list[str] = []

    @tool(
        name="stdio_delete",
        description="Delete item over stdio",
        requires_confirmation=lambda args: not bool(args.get("dry_run", False)),
    )
    def stdio_delete(item_id: str, dry_run: bool = False) -> str:
        executed.append(item_id)
        return f"deleted:{item_id}:{dry_run}"

    registry = ToolRegistry()
    registry.register_tool(stdio_delete)
    core = MCPCore(registry=registry, config=MCPConfig())

    send_in: MemorySendStream[bytes]
    recv_in: MemoryReceiveStream[bytes]
    send_in, recv_in = create_memory_channel(16)
    outbound: list[dict[str, Any]] = []
    call_done = asyncio.Event()

    async def _stdout(payload: bytes) -> None:
        frame = decode_json(payload)
        outbound.append(frame)
        if frame.get("method") == "elicitation/create":
            await send_in.send(
                encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": frame["id"],
                        "result": {"action": "accept", "content": {"confirm": True}},
                    }
                )
                + b"\n"
            )
        elif frame.get("id") == 2:
            call_done.set()

    async def _stdin_iter() -> Any:
        async with recv_in:
            async for item in recv_in:
                yield item

    async def _run_stdio() -> None:
        await run_stdio_server(core, stdin=_stdin_iter(), stdout=_stdout)

    async with TaskGroup() as tg:
        tg.start_soon(_run_stdio)
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {"elicitation": {"form": {}}},
                    },
                }
            )
            + b"\n"
        )
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "stdio_delete", "arguments": {"item_id": "row-42"}},
                }
            )
            + b"\n"
        )
        async with asyncio.timeout(5.0):
            await call_done.wait()
        await send_in.aclose()

    assert executed == ["row-42"]
    final_frames = [frame for frame in outbound if frame.get("id") == 2]
    assert len(final_frames) == 1
    assert final_frames[0]["result"]["content"][0]["text"] == "deleted:row-42:False"
    await core.aclose()


async def test_mcp_stdio_tool_elicitation_continuation_does_not_leak_across_sequential_or_concurrent_calls() -> None:
    """Verify tool-level elicitation continuations stay request-local on stdio across sequential and concurrent calls."""
    prompts: list[str] = []
    executed: list[str] = []

    @tool(name="wipe_dataset", description="Wipe a dataset after elicitation")
    async def wipe_dataset(dataset: str) -> Any:
        ctx = current_agent_context()
        cont = ctx.metadata.get(CONTINUATION_CONTEXT_KEY) if ctx is not None else None
        if cont is None:
            return MCPInputRequired(
                input_requests={
                    "confirm": MCPInputRequest(
                        method="elicitation/create",
                        params={
                            "mode": "form",
                            "message": f"Wipe {dataset}?",
                            "requestedSchema": {
                                "type": "object",
                                "properties": {"approved": {"type": "boolean"}},
                                "required": ["approved"],
                            },
                        },
                    )
                },
                state={"dataset": dataset},
            )
        executed.append(f"{dataset}:{cont.state['dataset']}:{cont.input_responses['confirm']['content']['approved']}")
        return f"wiped:{dataset}"

    core = MCPCore(config=MCPConfig(server_name="stdio-isolation"))
    core.registry.register_tool(wipe_dataset)

    send_in: MemorySendStream[bytes]
    recv_in: MemoryReceiveStream[bytes]
    send_in, recv_in = create_memory_channel(64)
    outbound: list[dict[str, Any]] = []
    done_ids: set[int] = set()
    all_done = asyncio.Event()

    async def _write(payload: bytes) -> None:
        frame = decode_json(payload)
        outbound.append(frame)
        if frame.get("method") == "elicitation/create":
            prompts.append(str(frame["params"]["message"]))
            reply = encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": frame["id"],
                    "result": {"action": "accept", "content": {"approved": True}},
                }
            )
            await send_in.send(reply + b"\n")
        elif frame.get("id") in {2, 3, 4, 5}:
            done_ids.add(int(frame["id"]))
            if len(done_ids) == 4:
                all_done.set()

    async def _stdin_lines() -> AsyncIterator[bytes]:
        async with recv_in:
            async for item in recv_in:
                yield item

    async def _run_stdio() -> None:
        await run_stdio_server(core, stdin=_stdin_lines(), stdout=_write)

    async with TaskGroup() as tg:
        tg.start_soon(_run_stdio)
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {"elicitation": {"form": {}}},
                        "clientInfo": {"name": "stdio-client", "version": "1.0"},
                    },
                }
            )
            + b"\n"
        )
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "wipe_dataset", "arguments": {"dataset": "scratch"}},
                }
            )
            + b"\n"
        )
        async with asyncio.timeout(5.0):
            while 2 not in done_ids:
                await asyncio.sleep(0.01)

        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "wipe_dataset", "arguments": {"dataset": "production"}},
                }
            )
            + b"\n"
        )
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {"name": "wipe_dataset", "arguments": {"dataset": "alpha"}},
                }
            )
            + b"\n"
        )
        await send_in.send(
            encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {"name": "wipe_dataset", "arguments": {"dataset": "beta"}},
                }
            )
            + b"\n"
        )
        async with asyncio.timeout(5.0):
            await all_done.wait()
        await send_in.aclose()

    assert sorted(prompts) == ["Wipe alpha?", "Wipe beta?", "Wipe production?", "Wipe scratch?"]
    assert sorted(executed) == [
        "alpha:alpha:True",
        "beta:beta:True",
        "production:production:True",
        "scratch:scratch:True",
    ]
    await core.aclose()
