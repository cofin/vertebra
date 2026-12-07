"""Shared MCP request, session, registry, and stream test helpers."""

import inspect
from typing import Any, cast

import pytest

from vertebra.agent.core.context import (
    AgentContext,
)
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import (
    MCPCore,
    MCPHttpRequest,
    MCPHttpResponse,
)
from vertebra.agent.mcp.client import MCP_NAME_FIELDS
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.utils.serializers import decode_json, encode_json_bytes


def _stateless_request(
    method: str,
    *,
    params: dict[str, Any] | None = None,
    request_id: int | None = 1,
) -> tuple[dict[str, str], bytes]:
    fields = dict(params or {})
    fields["_meta"] = {**stateless_request_meta(), **fields.get("_meta", {})}
    headers = {"Accept": MCP_HTTP_ACCEPT, "MCP-Protocol-Version": MCP_PROTOCOL_VERSION, "Mcp-Method": method}
    name_field = MCP_NAME_FIELDS.get(method)
    if name_field is not None and isinstance(fields.get(name_field), str):
        headers["Mcp-Name"] = fields[name_field]
    frame: dict[str, Any] = {"jsonrpc": "2.0", "method": method, "params": fields}
    if request_id is not None:
        frame["id"] = request_id
    return headers, encode_json_bytes(frame)


async def _post_mcp(
    core: MCPCore,
    body: bytes | dict[str, Any],
    *,
    headers: dict[str, str] | None = None,
    context: AgentContext | None = None,
) -> MCPHttpResponse:
    supplied = headers or {}
    raw = body if isinstance(body, bytes) else encode_json_bytes(body)
    decoded = decode_json(raw)
    version = supplied.get("MCP-Protocol-Version", MCP_PROTOCOL_VERSION)
    if (
        version == MCP_PROTOCOL_VERSION
        and isinstance(decoded, dict)
        and decoded.get("method") != "notifications/initialized"
    ):
        defaults, raw = _stateless_request(
            decoded["method"], params=decoded.get("params"), request_id=decoded.get("id")
        )
        supplied = {**defaults, **supplied}
    return await core.handle(MCPHttpRequest(method="POST", path="/mcp", headers=supplied, body=raw, context=context))


async def _rpc_payload(
    core: MCPCore,
    method: str,
    params: dict[str, Any] | None = None,
    *,
    context: AgentContext | None = None,
    request_id: int = 1,
) -> dict[str, Any]:
    """Encode a JSON-RPC frame, dispatch it through ``MCPCore.handle_payload``, and decode the reply."""
    frame: dict[str, Any] = {"jsonrpc": "2.0", "id": request_id, "method": method}
    if params is not None:
        frame["params"] = params
    raw = await core.handle_payload(encode_json_bytes(frame), context=context)
    assert raw is not None
    return cast("dict[str, Any]", decode_json(raw))


def _registry_tool(name: str, description: str = "Tool") -> Any:
    def run(value: str = "") -> str:
        return value

    run.__name__ = name
    return tool(name=name, description=description)(run)


def _no_signature_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_: Any, **__: Any) -> Any:
        raise AssertionError("inspect.signature called on the request path")

    monkeypatch.setattr(inspect, "signature", refuse)


async def _aclose(stream: Any) -> None:
    """Close an async SSE stream iterator."""
    await stream.aclose()


async def _init_session(
    core: MCPCore,
    *,
    context: AgentContext | None = None,
    version: str = "2025-11-25",
    capabilities: dict[str, Any] | None = None,
) -> str:
    params: dict[str, Any] = {"protocolVersion": version}
    if capabilities is not None:
        params["capabilities"] = capabilities
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=context,
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": params}),
        )
    )
    assert resp.status == 200
    return resp.headers["Mcp-Session-Id"]
