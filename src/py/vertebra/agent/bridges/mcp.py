"""Expose local and remote A2A skills as callable MCP tools."""

import re
from collections.abc import Awaitable, Callable
from typing import Any, Literal, Self, cast
from urllib.parse import urlsplit
from uuid import uuid4

from vertebra.agent.a2a.models import (
    A2ASendOptions,
    AgentCard,
    AgentInterface,
    AgentSkill,
    DataPart,
    Message,
    Part,
    TextPart,
)
from vertebra.agent.a2a.service import A2AService, serialize_struct
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.telemetry.genai import inject_w3c_trace_context
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = ["MCPToolBridge", "a2a_card_to_mcp_tools"]

type _Dialect = Literal["1.0", "0.3"]
type _Transport = Callable[[dict[str, Any], dict[str, str]], Awaitable[dict[str, Any]]]


class MCPToolBridge:
    """Translate local or remote A2A skills into callable MCP tools.

    An instance exposes the remote skills of ``card`` as ``tools``. Without ``transport`` or
    ``client`` it owns one native pooled HTTP client, created on the first tool call and shared by
    every event loop.
    Call ``aclose`` or use the instance as an asynchronous context manager to release it.
    """

    def __init__(
        self,
        card: AgentCard,
        *,
        transport: _Transport | None = None,
        prefix: str | None = None,
        endpoint: str | None = None,
        client: AsyncHttpRequester | None = None,
        dialect: _Dialect = "1.0",
        tenant: str = "",
    ) -> None:
        self._client = client
        self._owned_client: AsyncHttpClient | None = None
        self.tools: list[Tool] = _remote_tools(card, transport, self._http_client, prefix, endpoint, dialect, tenant)

    async def aclose(self) -> None:
        """Close the native client this bridge created.

        An injected client is never closed. A later tool call creates a new owned client, and a
        second ``aclose`` does nothing.
        """
        owned, self._owned_client = self._owned_client, None
        if owned is not None:
            owned.close()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    @classmethod
    def from_a2a_service(cls, service: A2AService, *, prefix: str | None = None) -> list[Tool]:
        """Convert skills on an in-process service into MCP tools with local task results."""
        card = service.config.agent_card
        if card is None:
            return []

        async def send(message: Message, context: AgentContext | None) -> dict[str, Any]:
            with service.telemetry.span_rpc("a2a", "SendMessage", headers=_trace_headers(context)):
                task = await service.send_message(message, context, options=A2ASendOptions(history_length=0))
            return serialize_struct(task)

        return [_tool_for_skill(skill, send, prefix) for skill in card.skills]

    @classmethod
    def from_agent_card(
        cls,
        card: AgentCard,
        transport: _Transport | None = None,
        *,
        prefix: str | None = None,
        endpoint: str | None = None,
        client: AsyncHttpRequester | None = None,
        dialect: _Dialect = "1.0",
        tenant: str = "",
    ) -> list[Tool]:
        """Build remote skill tools that send through a caller-supplied transport or client.

        Raises:
            ValueError: When neither ``transport`` nor ``client`` is passed. ``MCPToolBridge(card)``
                owns a pooled client and closes it in ``aclose``.
        """
        if transport is None and client is None:
            raise ValueError("Pass transport= or client=, or use MCPToolBridge(card) to own a pooled client")
        return _remote_tools(
            card, transport, lambda: cast("AsyncHttpRequester", client), prefix, endpoint, dialect, tenant
        )

    def _http_client(self) -> AsyncHttpRequester:
        """Return the injected client or the one native client this bridge owns."""
        if self._client is not None:
            return self._client
        if self._owned_client is None:
            self._owned_client = AsyncHttpClient(follow_redirects=False)
        return self._owned_client


def a2a_card_to_mcp_tools(
    card: AgentCard,
    transport: _Transport | None = None,
    *,
    prefix: str | None = None,
    endpoint: str | None = None,
    client: AsyncHttpRequester | None = None,
    dialect: _Dialect = "1.0",
    tenant: str = "",
) -> list[Tool]:
    """Convert AgentCard skills into MCP tools using the requested A2A interface.

    Raises:
        ValueError: When neither ``transport`` nor ``client`` is passed.
    """
    return MCPToolBridge.from_agent_card(
        card, transport, prefix=prefix, endpoint=endpoint, client=client, dialect=dialect, tenant=tenant
    )


type _SendSkill = Callable[[Message, AgentContext | None], Awaitable[dict[str, Any]]]
_VERSIONS = {"1.0": re.compile(r"1\.0(?:\.[0-9]+)?"), "0.3": re.compile(r"0\.3(?:\.[0-9]+)?")}


def _trace_headers(context: AgentContext | None, params: dict[str, Any] | None = None) -> dict[str, str]:
    trace = TraceContext.current()
    if trace is None and context is not None and isinstance(context.trace_context, TraceContext):
        trace = context.trace_context
    headers: dict[str, str] = {}
    if trace is not None:
        inject_w3c_trace_context(trace, headers=headers, rpc_params=params)
    return headers


def _select_interface(
    card: AgentCard,
    endpoint: str | None,
    dialect: _Dialect,
    tenant: str,
) -> AgentInterface | None:
    return next(
        (
            iface
            for iface in card.supported_interfaces
            if iface.url
            and iface.protocol_binding == "JSONRPC"
            and _VERSIONS[dialect].fullmatch(iface.protocol_version) is not None
            and (endpoint is None or iface.url == endpoint)
            and (not tenant or not iface.tenant or iface.tenant == tenant)
        ),
        None,
    )


def _http_transport(url: str | None, get_client: Callable[[], AsyncHttpRequester]) -> _Transport:
    target = urlsplit(url or "")
    if target.scheme not in ("http", "https") or target.hostname is None or url is None:
        raise ValueError("An absolute HTTP JSON-RPC endpoint is required for the A2A bridge")

    async def request(payload: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
        response = await get_client().request(
            "POST",
            url,
            headers={"Content-Type": "application/json", "Accept": "application/json", **headers},
            body=encode_json_bytes(payload),
        )
        response.raise_for_status()
        envelope = decode_json(response.content)
        if not isinstance(envelope, dict):
            raise ValueError("Invalid A2A JSON-RPC response")
        return envelope

    return request


def _official_codec() -> tuple[Any, Any]:
    sdk = ensure_module("vertebra.agent.a2a.sdk", package="a2a-sdk", extra="a2a")
    json_format = ensure_module("google.protobuf.json_format", package="a2a-sdk", extra="a2a")
    return sdk, json_format


def _official_result(response: dict[str, Any], request_id: str, sdk: Any, json_format: Any) -> dict[str, Any]:
    if response.get("jsonrpc") != "2.0" or response.get("id") != request_id:
        raise ValueError("Invalid A2A JSON-RPC response")
    if "error" in response:
        if not isinstance(response["error"], dict) or "result" in response:
            raise ValueError("Invalid A2A JSON-RPC response")
        return {"error": response["error"]}
    result = response.get("result")
    if not isinstance(result, dict):
        raise ValueError("Invalid A2A SendMessage result")
    parsed = json_format.ParseDict(result, sdk.proto.SendMessageResponse(), ignore_unknown_fields=True)
    if (variant := parsed.WhichOneof("payload")) is None:
        raise ValueError("Invalid A2A SendMessage result")
    sdk.validate_proto_required_fields(parsed)
    return cast("dict[str, Any]", json_format.MessageToDict(getattr(parsed, variant)))


def _tool_for_skill(skill: AgentSkill, send: _SendSkill, prefix: str | None) -> Tool:
    name = f"{prefix}_{skill.id}" if prefix else skill.id
    description = skill.description or skill.name or f"A2A skill {skill.id}"
    input_schema: dict[str, Any] = {
        "type": "object",
        "properties": {
            "prompt": {"type": "string", "description": "Instruction or prompt for the skill"},
            "context_id": {"type": "string", "description": "Optional conversational context ID"},
            "data": {"type": "object", "description": "Optional structured parameters"},
        },
        "required": ["prompt"],
    }

    async def invoke(
        prompt: str,
        context_id: str | None = None,
        data: dict[str, Any] | None = None,
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        parts: list[Part] = [TextPart(text=prompt)]
        if data is not None:
            parts.append(DataPart(data=data))
        message = Message(
            message_id=str(uuid4()),
            role="user",
            parts=tuple(parts),
            context_id=context_id,
            metadata={"skill_id": skill.id},
        )
        return await send(message, context if context is not None else AgentContext.current())

    invoke.__name__ = name
    invoke.__doc__ = description
    return Tool(invoke, name=name, title=skill.name or name, description=description, input_schema=input_schema)


def _remote_tools(
    card: AgentCard,
    transport: _Transport | None,
    get_client: Callable[[], AsyncHttpRequester],
    prefix: str | None,
    endpoint: str | None,
    dialect: _Dialect,
    tenant: str,
) -> list[Tool]:
    if not card.skills:
        return []
    if dialect not in ("1.0", "0.3"):
        raise ValueError("Unknown A2A bridge dialect")
    interface = _select_interface(card, endpoint, dialect, tenant)
    if interface is not None:
        endpoint = endpoint or interface.url
        tenant = tenant or interface.tenant or ""
    post = transport if transport is not None else _http_transport(endpoint, get_client)

    async def send_v03(message: Message, context: AgentContext | None) -> dict[str, Any]:
        params = {"message": serialize_struct(message), "contextId": message.context_id}
        response = await post(
            {"jsonrpc": "2.0", "id": str(uuid4()), "method": "message/send", "params": params},
            _trace_headers(context, params),
        )
        return (
            {"error": response["error"]}
            if "error" in response
            else cast("dict[str, Any]", response.get("result", response))
        )

    async def send_official(message: Message, context: AgentContext | None) -> dict[str, Any]:
        sdk, json_format = _official_codec()
        request_id = str(uuid4())
        request = sdk.proto.SendMessageRequest(tenant=tenant, message=sdk.message_to_wire(message))
        response = await post(
            {
                "jsonrpc": "2.0",
                "id": request_id,
                "method": "SendMessage",
                "params": json_format.MessageToDict(request),
            },
            {"A2A-Version": "1.0", **_trace_headers(context)},
        )
        return _official_result(response, request_id, sdk, json_format)

    send = send_official if dialect == "1.0" else send_v03
    return [_tool_for_skill(skill, send, prefix) for skill in card.skills]
