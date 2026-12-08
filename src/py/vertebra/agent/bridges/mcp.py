"""Expose agents and local or remote A2A/MCP capabilities as callable MCP servers and tools."""

import re
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from typing import Any, Final, Literal, Self, cast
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
from vertebra.agent.agents import Agent, AgentGroup
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool, ToolSpec, is_app_only_tool
from vertebra.agent.mcp.client import MCPStreamableHttpClient
from vertebra.agent.mcp.controllers import PromptController, SkillController
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.skills import Skill, SkillCatalog
from vertebra.telemetry.genai import inject_w3c_trace_context
from vertebra.telemetry.otel import TraceContext
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = [
    "DiscoveredMCPTools",
    "MCPToolBridge",
    "a2a_card_to_mcp_tools",
    "agent_to_mcp",
    "discover_mcp_tools",
    "mcp_to_tools",
]

_MAX_DISCOVERY_PAGES: Final = 1000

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


def agent_to_mcp(
    agent: Agent | AgentGroup,
    *,
    path: str = "/mcp",
    config: MCPConfig | None = None,
    skill_catalog: SkillCatalog | None = None,
) -> MCPCore:
    """Expose an ``Agent`` or ``AgentGroup`` and its skills and tools as an ``MCPCore`` service."""
    effective_config = (
        config
        if config is not None
        else MCPConfig(
            server_name=agent.name,
            instructions=agent.description if isinstance(agent, Agent) else "",
            path=path,
        )
    )
    registry = ToolRegistry(infer_http_method_annotations=effective_config.infer_http_method_annotations)
    members = agent.list_agents() if isinstance(agent, AgentGroup) else [agent]
    seen_tools: set[str] = set()
    seen_skills: set[str] = set()
    discovered_skills: list[Skill] = []

    for member in members:
        for item in member.skills:
            if isinstance(item, Skill):
                if item.name not in seen_skills:
                    seen_skills.add(item.name)
                    discovered_skills.append(item)
            elif (isinstance(item, type) and issubclass(item, (SkillController, PromptController))) or isinstance(
                item, (SkillController, PromptController)
            ):
                _register_agent_controller(registry, item, seen_tools)

    for member in members:
        for tool_obj in member.tools:
            if tool_obj.name not in seen_tools:
                seen_tools.add(tool_obj.name)
                registry.register_tool(tool_obj)

    catalog: SkillCatalog | None = skill_catalog
    if discovered_skills:
        if catalog is None:
            catalog = SkillCatalog(skills=tuple(discovered_skills))
        else:
            for skill in discovered_skills:
                catalog.register_skill(skill)

    return MCPCore(config=effective_config, registry=registry, skill_catalog=catalog)


def mcp_to_tools(
    client: MCPStreamableHttpClient | MCPCore | Any,
    *,
    tools: Sequence[Any] | None = None,
    include_app_only: bool = False,
) -> list[Tool]:
    """Project an in-process ``MCPCore`` or remote MCP client tool list into callable ``Tool`` instances."""
    if isinstance(client, MCPCore):
        return [
            t for t in client.registry.list_tools(exposure="mcp") if include_app_only or not is_app_only_tool(t.spec)
        ]
    if not tools:
        return []

    projected: list[Tool] = []
    for entry in tools:
        tool_obj = _remote_tool_from_entry(client, entry)
        if include_app_only or not is_app_only_tool(tool_obj.spec):
            projected.append(tool_obj)
    return projected


class DiscoveredMCPTools(list[Tool]):
    """List of discovered remote MCP tools with explicit cleanup for URL-created clients."""

    def __init__(self, tools: Iterable[Tool] = (), *, client: MCPStreamableHttpClient | None = None) -> None:
        super().__init__(tools)
        self._owned_client = client

    async def aclose(self) -> None:
        """Close the client created by ``discover_mcp_tools`` when initialized from a URL string."""
        owned, self._owned_client = self._owned_client, None
        if owned is not None:
            await owned.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()


async def discover_mcp_tools(
    client_or_url: MCPStreamableHttpClient | str,
    *,
    include_app_only: bool = False,
    bearer_token: str | None = None,
    timeout_s: float = 30.0,
) -> DiscoveredMCPTools:
    """Discover remote MCP tools via ``tools/list`` and return callable ``Tool`` wrappers.

    Prefer passing a caller-owned ``MCPStreamableHttpClient`` (for example via
    ``async with MCPStreamableHttpClient(...) as client:``) so transport lifetime stays explicit.
    When ``client_or_url`` is a URL string, the returned ``DiscoveredMCPTools`` list owns the
    created client; call ``await tools.aclose()`` or use it as an async context manager when done.
    """
    owned = isinstance(client_or_url, str)
    client = (
        MCPStreamableHttpClient(client_or_url, bearer_token=bearer_token, timeout_s=timeout_s)
        if isinstance(client_or_url, str)
        else client_or_url
    )
    try:
        result = await client.list_tools()
        discovered: list[Any] = list(result.get("tools", ()))
        cursor = result.get("nextCursor")
        seen_cursors: set[str] = set()
        pages = 1
        while isinstance(cursor, str) and cursor and pages < _MAX_DISCOVERY_PAGES:
            if cursor in seen_cursors:
                break
            seen_cursors.add(cursor)
            pages += 1
            page = await client.list_tools(cursor=cursor)
            discovered.extend(page.get("tools", ()))
            cursor = page.get("nextCursor")
        projected = mcp_to_tools(client, tools=discovered, include_app_only=include_app_only)
        if owned and not projected:
            await client.aclose()
            return DiscoveredMCPTools()
    except BaseException:
        if owned:
            await client.aclose()
        raise
    return DiscoveredMCPTools(projected, client=client if owned else None)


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


def _register_agent_controller(
    registry: ToolRegistry,
    controller: PromptController | type[PromptController],
    seen_tools: set[str],
) -> None:
    inst = controller() if isinstance(controller, type) else controller
    if isinstance(inst, SkillController):
        for tool_obj in inst.get_tools():
            if tool_obj.name not in seen_tools:
                seen_tools.add(tool_obj.name)
                registry.register_tool(tool_obj)
        for resource_entry in inst.get_resources():
            registry.register_resource(resource_entry)
        for template_entry in inst.get_resource_templates():
            registry.register_resource_template(template_entry)
        ctrl_id = inst.skill_id or inst.prefix or inst.__class__.__name__
        registry.skill_controllers.setdefault(ctrl_id, inst)
    for prompt_entry in inst.get_prompts():
        registry.register_prompt(prompt_entry)


def _remote_tool_from_entry(client: Any, entry: Any) -> Tool:
    if isinstance(entry, Tool):
        spec = entry.spec
        tool_name = spec.name
        title = spec.title
        description = spec.description
        input_schema: dict[str, Any] = dict(spec.input_schema)
        output_schema = dict(spec.output_schema) if spec.output_schema is not None else None
        annotations: Any = spec.annotations
        meta = dict(spec.meta) if spec.meta is not None else None
    elif isinstance(entry, ToolSpec):
        tool_name = entry.name
        title = entry.title
        description = entry.description
        input_schema = dict(entry.input_schema)
        output_schema = dict(entry.output_schema) if entry.output_schema is not None else None
        annotations = entry.annotations
        meta = dict(entry.meta) if entry.meta is not None else None
    elif isinstance(entry, Mapping):
        tool_name = str(entry["name"])
        title = str(entry.get("title") or "")
        description = str(entry.get("description") or "")
        raw_input = entry.get("inputSchema") if "inputSchema" in entry else entry.get("input_schema")
        input_schema = dict(raw_input) if isinstance(raw_input, Mapping) else {"type": "object", "properties": {}}
        raw_output = entry.get("outputSchema") if "outputSchema" in entry else entry.get("output_schema")
        output_schema = dict(raw_output) if isinstance(raw_output, Mapping) else None
        annotations = entry.get("annotations")
        raw_meta = entry.get("_meta") if "_meta" in entry else entry.get("meta")
        meta = dict(raw_meta) if isinstance(raw_meta, Mapping) else None
    else:
        msg = f"Unsupported MCP tool descriptor type: {type(entry).__name__}"
        raise TypeError(msg)

    async def _invoke(**kwargs: Any) -> Any:
        response = await client.call_tool(tool_name, kwargs)
        return _unpack_mcp_tool_result(response)

    _invoke.__name__ = tool_name
    _invoke.__doc__ = description
    return Tool(
        _invoke,
        name=tool_name,
        title=title,
        description=description,
        input_schema=input_schema,
        output_schema=output_schema,
        annotations=annotations,
        meta=meta,
    )


def _unpack_mcp_tool_result(result: Any) -> Any:
    if not isinstance(result, Mapping):
        return result
    if result.get("isError"):
        return dict(result)
    if "structuredContent" in result and result["structuredContent"] is not None:
        return result["structuredContent"]
    content = result.get("content")
    if isinstance(content, Sequence) and not isinstance(content, (str, bytes)):
        texts = [
            str(block["text"])
            for block in content
            if isinstance(block, Mapping) and block.get("type") == "text" and "text" in block
        ]
        if texts and len(texts) == len(content):
            return texts[0] if len(texts) == 1 else "\n".join(texts)
    return dict(result)
