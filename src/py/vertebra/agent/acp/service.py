"""Protocol-neutral Agent Client Protocol (ACP) server service wired to AgentRuntime."""

import asyncio
import contextlib
import ipaddress
import logging
import secrets
import socket
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Literal, Protocol, cast, runtime_checkable
from urllib.parse import urlsplit
from weakref import WeakKeyDictionary

import msgspec

from vertebra.agent.acp.connection import ACPConnection, ACPProtocolError, ACPTransport
from vertebra.agent.acp.models import (
    ACP_AUTH_REQUIRED,
    ACP_PROTOCOL_VERSION,
    ACP_REQUEST_CANCELLED,
    ACP_RESOURCE_NOT_FOUND,
    ACP_UNSUPPORTED_PROTOCOL_VERSION,
    ACPAgentCapabilities,
    ACPAvailableCommand,
    ACPClientCapabilities,
    ACPConfig,
    ACPConfigOption,
    ACPConfigOptionValue,
    ACPContentBlock,
    ACPImplementationInfo,
    ACPMCPCapabilities,
    ACPMCPServerConfig,
    ACPPermissionOption,
    ACPPermissionOutcome,
    ACPPlanEntry,
    ACPPromptCapabilities,
    ACPSessionCapabilities,
    ACPSessionMode,
    ACPSessionUpdate,
    ACPStopReason,
    ACPToolCallContent,
    ACPUsage,
)
from vertebra.agent.acp.sessions import (
    ACPSessionIndex,
    ACPSessionMetadata,
    MemoryACPSessionIndex,
    now_iso,
)
from vertebra.agent.agents import AgentGroup
from vertebra.agent.bridges.mcp import DiscoveredMCPTools, discover_mcp_tools
from vertebra.agent.confirmation import ConfirmationTicket
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext, CallerIdentity, CancellationToken
from vertebra.agent.core.schema import Tool, ToolAnnotations, ToolCall, ToolSpec
from vertebra.agent.core.validation import match_allowed_host
from vertebra.agent.mcp.client import MCPClient, MCPStreamableHttpClient
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.skills import SkillCatalog
from vertebra.agent.mcp.transports.stdio import StdioMCPTransport, StdioServerConfig
from vertebra.agent.planning import PlanNodeStatus, PlanTree
from vertebra.agent.runtime import AgentRuntime, AgentStreamFrame, TurnRequest, TurnResponse
from vertebra.agent.sessions import AgentSessionStore, MemorySessionStore
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.utils.concurrency import BrokenResourceError, ClosedResourceError, run_sync, shield_cleanup
from vertebra.utils.http_client import AsyncHttpClient
from vertebra.utils.serializers import to_json_builtins

__all__ = (
    "ACPAuthHandler",
    "ACPConnectionStateSnapshot",
    "ACPService",
    "plan_tree_to_acp_entries",
)

logger = logging.getLogger(__name__)


class ACPConnectionStateSnapshot(msgspec.Struct, frozen=True, kw_only=True):
    """Immutable snapshot of ACP connection initialization and authentication state."""

    initialized: bool = False
    authenticated: bool = False
    client_capabilities: ACPClientCapabilities = msgspec.field(default_factory=ACPClientCapabilities)
    client_info: ACPImplementationInfo | None = None
    connection_id: str | None = None


@runtime_checkable
class ACPAuthHandler(Protocol):
    """Protocol validating ACP ``authenticate`` and ``auth/login`` requests."""

    async def authenticate(
        self,
        method_id: str,
        params: Mapping[str, Any],
        context: AgentContext,
    ) -> CallerIdentity | None:
        """Validate authentication credentials and return a ``CallerIdentity`` or ``None``."""
        ...


class ACPService:
    """Protocol-neutral ACP server backed by ``AgentRuntime``, ``AsyncConfirmationGate``, and ``AgentSessionStore``."""

    def __init__(
        self,
        runtime: AgentRuntime,
        *,
        config: ACPConfig | None = None,
        session_store: AgentSessionStore | None = None,
        session_index: ACPSessionIndex | None = None,
        skill_catalog: SkillCatalog | None = None,
        tool_registry: ToolRegistry | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
        auth_handler: ACPAuthHandler | None = None,
    ) -> None:
        self.runtime = runtime
        self.config = config or ACPConfig()
        self.session_store: AgentSessionStore = session_store if session_store is not None else MemorySessionStore()
        self.session_index: ACPSessionIndex = session_index if session_index is not None else MemoryACPSessionIndex()
        self.skill_catalog = skill_catalog
        self.tool_registry = tool_registry
        self.telemetry = telemetry if telemetry is not None else runtime.telemetry
        self.auth_handler = auth_handler
        self._active_sessions: dict[str, _SessionState] = {}
        self._connection_states: WeakKeyDictionary[ACPConnection, _ConnectionState] = WeakKeyDictionary()
        self._lock = asyncio.Lock()

    def build_connection(
        self,
        transport: ACPTransport,
        *,
        context: AgentContext | None = None,
        initial_state: ACPConnectionStateSnapshot | None = None,
        on_state_change: Callable[[ACPConnectionStateSnapshot], Awaitable[None] | None] | None = None,
    ) -> ACPConnection:
        """Create an ``ACPConnection`` bound to this service for one client transport lifetime."""
        conn_state = _ConnectionState(
            context=context or AgentContext(),
            initial_state=initial_state,
            on_state_change=on_state_change,
        )

        async def handle_request(method: str, params: dict[str, Any]) -> Any:
            return await self._dispatch_request(conn, conn_state, method, params)

        async def handle_notification(method: str, params: dict[str, Any]) -> None:
            await self._dispatch_notification(conn, conn_state, method, params)

        conn = ACPConnection(
            transport,
            on_request=handle_request,
            on_notification=handle_notification,
            max_message_bytes=self.config.max_message_bytes,
            max_pending_requests=self.config.max_pending_requests,
            default_request_timeout_s=self.config.client_rpc_timeout_s,
        )
        self._connection_states[conn] = conn_state
        return conn

    def get_connection_state(self, connection: ACPConnection) -> ACPConnectionStateSnapshot | None:
        """Return the current state snapshot for a connection built by this service."""
        conn_state = self._connection_states.get(connection)
        return conn_state.snapshot() if conn_state is not None else None

    def restore_connection_state(
        self,
        connection: ACPConnection,
        snapshot: ACPConnectionStateSnapshot,
    ) -> bool:
        """Refresh mutable connection state fields for an existing connection from a shared snapshot."""
        conn_state = self._connection_states.get(connection)
        if conn_state is None:
            return False
        conn_state.initialized = snapshot.initialized
        conn_state.authenticated = snapshot.authenticated or conn_state.context.identity.is_authenticated
        conn_state.client_capabilities = snapshot.client_capabilities
        conn_state.client_info = snapshot.client_info
        if snapshot.connection_id is not None:
            conn_state.connection_id = snapshot.connection_id
        return True

    async def serve_connection(
        self,
        transport: ACPTransport,
        *,
        context: AgentContext | None = None,
    ) -> None:
        """Run one ACP connection over ``transport`` until EOF or cancellation."""
        conn = self.build_connection(transport, context=context)

        async def on_disconnect() -> None:
            if getattr(transport, "is_disconnected", True):
                await self._cancel_connection_turns(conn)
                conn.cancel_all_inbound()

        try:
            await conn.run(on_disconnect=on_disconnect)
        finally:
            await shield_cleanup(self._cleanup_connection_sessions(conn))

    async def emit_plan(self, connection: ACPConnection, session_id: str, plan: PlanTree) -> None:
        """Emit an ACP ``session/update`` ``plan`` notification for ``plan``."""
        update = ACPSessionUpdate(
            session_update="plan",
            entries=plan_tree_to_acp_entries(plan),
        )
        await _send_session_update(connection, session_id, update)

    async def aclose(self) -> None:
        """Close all attached session MCP clients and cancel active turns."""
        async with self._lock:
            sessions = list(self._active_sessions.values())
            self._active_sessions.clear()
        for session in sessions:
            await session.aclose()

    def _capabilities_payload(self) -> ACPAgentCapabilities:
        mcp_policy = self.config.mcp_server_policy
        return ACPAgentCapabilities(
            load_session=True,
            prompt_capabilities=ACPPromptCapabilities(image=False, audio=False, embedded_context=True),
            mcp_capabilities=ACPMCPCapabilities(
                http=mcp_policy.allow_http,
                sse=mcp_policy.allow_http,
                stdio=mcp_policy.allow_stdio,
            ),
            session_capabilities=ACPSessionCapabilities(
                list={},
                fork={},
                resume={},
                close={},
            ),
        )

    def _available_modes(self) -> tuple[ACPSessionMode, ...]:
        if isinstance(self.runtime.agent, AgentGroup):
            return tuple(
                ACPSessionMode(
                    id=member.name,
                    name=member.name,
                    description=member.description or None,
                )
                for member in self.runtime.agent.list_agents()
            )
        agent = self.runtime.agent
        return (
            ACPSessionMode(
                id=agent.name,
                name=agent.name,
                description=agent.description or None,
            ),
        )

    def _default_mode_id(self) -> str:
        if isinstance(self.runtime.agent, AgentGroup):
            return self.runtime.agent.default_agent
        return self.runtime.agent.name

    def _build_config_options(self, config_values: Mapping[str, str]) -> tuple[ACPConfigOption, ...]:
        models = list(self.config.available_models)
        if not models:
            return ()
        current_model = config_values.get("model") or models[0]
        if current_model not in models:
            current_model = models[0]
        return (
            ACPConfigOption(
                id="model",
                name="Model",
                type="select",
                category="model",
                current_value=current_model,
                options=tuple(ACPConfigOptionValue(value=name, name=name) for name in models),
            ),
        )

    def _available_commands(self) -> tuple[ACPAvailableCommand, ...]:
        commands: list[ACPAvailableCommand] = []
        seen: set[str] = set()
        if self.skill_catalog is not None:
            for skill in self.skill_catalog.list_skills():
                if skill.name not in seen:
                    seen.add(skill.name)
                    commands.append(ACPAvailableCommand(name=skill.name, description=skill.description))
        if self.tool_registry is not None:
            for prompt in self.tool_registry.list_prompts():
                if prompt.name not in seen:
                    seen.add(prompt.name)
                    commands.append(
                        ACPAvailableCommand(
                            name=prompt.name,
                            description=prompt.description or f"Invoke prompt {prompt.name}",
                        )
                    )
        return tuple(commands)

    async def _dispatch_request(
        self,
        connection: ACPConnection,
        conn_state: "_ConnectionState",
        method: str,
        params: dict[str, Any],
    ) -> Any:
        with self.telemetry.span_rpc("acp", method, params=params):
            if method == "initialize":
                result = self._handle_initialize(conn_state, params)
                await self._notify_state_change(conn_state)
                return result

            if not conn_state.initialized:
                raise ACPProtocolError(-32600, "ACP connection must be initialized before invoking session methods")

            if method in ("authenticate", "auth/login"):
                result = await self._handle_authenticate(conn_state, params)
                await self._notify_state_change(conn_state)
                return result
            if method == "auth/status":
                return self._handle_auth_status(conn_state)

            self._require_authenticated(conn_state)

            if method == "session/new":
                return await self._handle_session_new(connection, conn_state, params)
            if method == "session/load":
                return await self._handle_session_load(connection, conn_state, params)
            if method == "session/resume":
                return await self._handle_session_resume(connection, conn_state, params)
            if method == "session/list":
                return await self._handle_session_list(conn_state, params)
            if method == "session/fork":
                return await self._handle_session_fork(connection, conn_state, params)
            if method == "session/close":
                return await self._handle_session_close(conn_state, params)
            if method == "session/prompt":
                return await self._handle_session_prompt(connection, conn_state, params)
            if method == "session/set_mode":
                return await self._handle_session_set_mode(connection, conn_state, params)
            if method == "session/set_config_option":
                return await self._handle_session_set_config_option(connection, conn_state, params)

            raise ACPProtocolError(-32601, f"Method not found: {method}")

    async def _dispatch_notification(
        self,
        connection: ACPConnection,
        conn_state: "_ConnectionState",
        method: str,
        params: dict[str, Any],
    ) -> None:
        if method == "session/cancel":
            session_id = params.get("sessionId")
            if isinstance(session_id, str) and session_id:
                await self._cancel_session_turn(connection, conn_state, session_id)

    def _handle_initialize(self, conn_state: "_ConnectionState", params: Mapping[str, Any]) -> dict[str, Any]:
        raw_version = params.get("protocolVersion")
        if not isinstance(raw_version, int) or isinstance(raw_version, bool) or raw_version < 1:
            raise ACPProtocolError(
                ACP_UNSUPPORTED_PROTOCOL_VERSION,
                f"Unsupported ACP protocolVersion: {raw_version!r}",
                data={"supportedProtocolVersion": ACP_PROTOCOL_VERSION},
            )
        negotiated = min(raw_version, ACP_PROTOCOL_VERSION)
        raw_caps = params.get("clientCapabilities")
        if isinstance(raw_caps, Mapping):
            try:
                conn_state.client_capabilities = msgspec.convert(raw_caps, ACPClientCapabilities)
            except msgspec.ValidationError as exc:
                raise ACPProtocolError(-32602, f"Invalid clientCapabilities: {exc}") from exc
        else:
            conn_state.client_capabilities = ACPClientCapabilities()

        raw_info = params.get("clientInfo")
        if isinstance(raw_info, Mapping):
            with contextlib.suppress(msgspec.ValidationError):
                conn_state.client_info = msgspec.convert(raw_info, ACPImplementationInfo)

        conn_state.initialized = True
        agent_info = ACPImplementationInfo(
            name=self.config.agent_name,
            version=self.config.agent_version,
            title=self.config.agent_title,
        )
        return {
            "protocolVersion": negotiated,
            "agentCapabilities": _to_wire_dict(self._capabilities_payload()),
            "agentInfo": _to_wire_dict(agent_info),
            "authMethods": [_to_wire_dict(method) for method in self.config.auth_methods],
        }

    async def _handle_authenticate(self, conn_state: "_ConnectionState", params: Mapping[str, Any]) -> dict[str, Any]:
        method_id = str(params.get("methodId") or "")
        if self.auth_handler is not None:
            identity = await self.auth_handler.authenticate(method_id, params, conn_state.context)
            if identity is None:
                raise ACPProtocolError(ACP_AUTH_REQUIRED, "Authentication failed")
            updated_context = conn_state.context.fork()
            updated_context.identity = identity
            conn_state.context = updated_context
            conn_state.authenticated = True
            return {"authenticated": True}

        if conn_state.context.identity.is_authenticated:
            conn_state.authenticated = True
            return {"authenticated": True}
        if not self.config.require_authentication:
            conn_state.authenticated = True
            return {"authenticated": True}
        raise ACPProtocolError(ACP_AUTH_REQUIRED, "Authentication required")

    def _handle_auth_status(self, conn_state: "_ConnectionState") -> dict[str, Any]:
        authenticated = conn_state.authenticated or conn_state.context.identity.is_authenticated
        return {
            "authenticated": authenticated,
            "userId": conn_state.context.identity.user_id,
        }

    async def _notify_state_change(self, conn_state: "_ConnectionState") -> None:
        if conn_state.on_state_change is not None:
            await maybe_await(conn_state.on_state_change(conn_state.snapshot()))

    def _require_authenticated(self, conn_state: "_ConnectionState") -> None:
        if not self.config.require_authentication:
            return
        if conn_state.authenticated or conn_state.context.identity.is_authenticated:
            return
        raise ACPProtocolError(ACP_AUTH_REQUIRED, "Authentication required")

    def _owner_key(self, conn_state: "_ConnectionState") -> str:
        return conn_state.context.identity.owner_key() or f"anon:{conn_state.connection_id}"

    async def _handle_session_new(
        self,
        connection: ACPConnection,
        conn_state: "_ConnectionState",
        params: Mapping[str, Any],
    ) -> dict[str, Any]:
        cwd = _require_cwd(params)
        mcp_servers = _parse_mcp_servers(params.get("mcpServers"))
        session_id = f"acp-{secrets.token_hex(12)}"
        owner = self._owner_key(conn_state)
        timestamp = now_iso()
        mode_id = self._default_mode_id()
        config_values: dict[str, str] = {}
        config_options = self._build_config_options(config_values)
        if config_options:
            config_values["model"] = config_options[0].current_value

        discovered_mcp = await self._attach_mcp_servers(mcp_servers)
        metadata = ACPSessionMetadata(
            session_id=session_id,
            owner=owner,
            cwd=cwd,
            mode_id=mode_id,
            config_values=config_values,
            created_at=timestamp,
            updated_at=timestamp,
        )
        try:
            await self.session_store.save(owner, session_id, ())
            await self.session_index.put(metadata)
        except BaseException:
            for item in discovered_mcp:
                try:
                    await item.aclose()
                except Exception:
                    logger.debug("Failed to close MCP attachment after session/new error", exc_info=True)
            raise

        session_state = _SessionState(
            session_id=session_id,
            owner=owner,
            cwd=cwd,
            connection=connection,
            mcp_attachments=discovered_mcp,
        )
        async with self._lock:
            self._active_sessions[session_id] = session_state

        commands = self._available_commands()
        if commands:
            await _send_session_update(
                connection,
                session_id,
                ACPSessionUpdate(session_update="available_commands_update", available_commands=commands),
            )

        return self._session_response_payload(session_id, mode_id, config_values)

    async def _handle_session_load(
        self,
        connection: ACPConnection,
        conn_state: "_ConnectionState",
        params: Mapping[str, Any],
    ) -> dict[str, Any]:
        return await self._attach_existing_session(connection, conn_state, params, replay_history=True)

    async def _handle_session_resume(
        self,
        connection: ACPConnection,
        conn_state: "_ConnectionState",
        params: Mapping[str, Any],
    ) -> dict[str, Any]:
        return await self._attach_existing_session(connection, conn_state, params, replay_history=False)

    async def _attach_existing_session(
        self,
        connection: ACPConnection,
        conn_state: "_ConnectionState",
        params: Mapping[str, Any],
        *,
        replay_history: bool,
    ) -> dict[str, Any]:
        session_id = _require_session_id(params)
        owner = self._owner_key(conn_state)
        metadata = await self.session_index.get(owner, session_id)
        messages = await self.session_store.load(owner, session_id)
        if metadata is None or messages is None:
            raise ACPProtocolError(
                ACP_RESOURCE_NOT_FOUND,
                f"ACP session not found: {session_id}",
                data={"sessionId": session_id},
            )

        cwd = str(params.get("cwd") or metadata.cwd)
        mcp_servers = _parse_mcp_servers(params.get("mcpServers"))
        discovered_mcp = await self._attach_mcp_servers(mcp_servers)

        async with self._lock:
            previous = self._active_sessions.get(session_id)
            if previous is not None and previous.owner != owner:
                previous = None
            self._active_sessions[session_id] = _SessionState(
                session_id=session_id,
                owner=owner,
                cwd=cwd,
                connection=connection,
                mcp_attachments=discovered_mcp,
            )
        if previous is not None:
            await previous.aclose()

        if replay_history:
            for message in messages:
                if message.role == "user" and message.text_content:
                    await _send_session_update(
                        connection,
                        session_id,
                        ACPSessionUpdate(
                            session_update="user_message_chunk",
                            content=ACPContentBlock(type="text", text=message.text_content),
                        ),
                    )
                elif message.role == "assistant" and message.text_content:
                    await _send_session_update(
                        connection,
                        session_id,
                        ACPSessionUpdate(
                            session_update="agent_message_chunk",
                            content=ACPContentBlock(type="text", text=message.text_content),
                        ),
                    )

        commands = self._available_commands()
        if commands:
            await _send_session_update(
                connection,
                session_id,
                ACPSessionUpdate(session_update="available_commands_update", available_commands=commands),
            )

        mode_id = metadata.mode_id or self._default_mode_id()
        return self._session_response_payload(session_id, mode_id, metadata.config_values)

    async def _handle_session_list(self, conn_state: "_ConnectionState", params: Mapping[str, Any]) -> dict[str, Any]:
        owner = self._owner_key(conn_state)
        cwd = params.get("cwd")
        cursor = params.get("cursor")
        limit = params.get("limit", 50)
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise ACPProtocolError(-32602, "limit must be a positive integer")
        try:
            page = await self.session_index.list_sessions(
                owner,
                cwd=str(cwd) if isinstance(cwd, str) and cwd else None,
                cursor=str(cursor) if isinstance(cursor, str) and cursor else None,
                limit=min(limit, 200),
            )
        except ValueError as exc:
            raise ACPProtocolError(-32602, str(exc)) from exc
        result: dict[str, Any] = {"sessions": [entry.to_session_info() for entry in page.sessions]}
        if page.next_cursor is not None:
            result["nextCursor"] = page.next_cursor
        return result

    async def _handle_session_fork(
        self,
        connection: ACPConnection,
        conn_state: "_ConnectionState",
        params: Mapping[str, Any],
    ) -> dict[str, Any]:
        source_id = _require_session_id(params)
        owner = self._owner_key(conn_state)
        source_meta = await self.session_index.get(owner, source_id)
        source_messages = await self.session_store.load(owner, source_id)
        if source_meta is None or source_messages is None:
            raise ACPProtocolError(
                ACP_RESOURCE_NOT_FOUND,
                f"ACP session not found: {source_id}",
                data={"sessionId": source_id},
            )

        new_id = f"acp-{secrets.token_hex(12)}"
        cwd = str(params.get("cwd") or source_meta.cwd)
        timestamp = now_iso()
        forked_meta = ACPSessionMetadata(
            session_id=new_id,
            owner=owner,
            cwd=cwd,
            title=source_meta.title,
            mode_id=source_meta.mode_id or self._default_mode_id(),
            config_values=dict(source_meta.config_values),
            created_at=timestamp,
            updated_at=timestamp,
        )
        await self.session_store.save(owner, new_id, source_messages)
        await self.session_index.put(forked_meta)

        async with self._lock:
            self._active_sessions[new_id] = _SessionState(
                session_id=new_id,
                owner=owner,
                cwd=cwd,
                connection=connection,
            )

        return self._session_response_payload(
            new_id,
            forked_meta.mode_id or self._default_mode_id(),
            forked_meta.config_values,
        )

    async def _handle_session_close(self, conn_state: "_ConnectionState", params: Mapping[str, Any]) -> dict[str, Any]:
        session_id = _require_session_id(params)
        owner = self._owner_key(conn_state)
        session_state: _SessionState | None = None
        async with self._lock:
            existing = self._active_sessions.get(session_id)
            if existing is not None:
                if existing.owner != owner:
                    raise ACPProtocolError(
                        ACP_RESOURCE_NOT_FOUND,
                        f"ACP session not found: {session_id}",
                        data={"sessionId": session_id},
                    )
                session_state = self._active_sessions.pop(session_id)
        if session_state is None and await self.session_index.get(owner, session_id) is None:
            raise ACPProtocolError(
                ACP_RESOURCE_NOT_FOUND,
                f"ACP session not found: {session_id}",
                data={"sessionId": session_id},
            )
        if session_state is not None:
            await session_state.aclose()
        await self.session_store.delete(owner, session_id)
        await self.session_index.delete(owner, session_id)
        return {}

    async def _handle_session_set_mode(
        self,
        connection: ACPConnection,
        conn_state: "_ConnectionState",
        params: Mapping[str, Any],
    ) -> dict[str, Any]:
        session_id = _require_session_id(params)
        mode_id = params.get("modeId")
        if not isinstance(mode_id, str) or not mode_id:
            raise ACPProtocolError(-32602, "modeId must be a non-empty string")
        valid_ids = {mode.id for mode in self._available_modes()}
        if mode_id not in valid_ids:
            raise ACPProtocolError(-32602, f"Unknown session mode: {mode_id!r}")

        owner = self._owner_key(conn_state)
        metadata = await self.session_index.get(owner, session_id)
        if metadata is None:
            raise ACPProtocolError(
                ACP_RESOURCE_NOT_FOUND,
                f"ACP session not found: {session_id}",
                data={"sessionId": session_id},
            )
        updated = msgspec.structs.replace(metadata, mode_id=mode_id, updated_at=now_iso())
        await self.session_index.put(updated)
        await _send_session_update(
            connection,
            session_id,
            ACPSessionUpdate(session_update="current_mode_update", current_mode_id=mode_id),
        )
        return {}

    async def _handle_session_set_config_option(
        self,
        connection: ACPConnection,
        conn_state: "_ConnectionState",
        params: Mapping[str, Any],
    ) -> dict[str, Any]:
        session_id = _require_session_id(params)
        config_id = params.get("configId")
        value = params.get("value")
        if not isinstance(config_id, str) or not isinstance(value, str):
            raise ACPProtocolError(-32602, "configId and value must be strings")

        owner = self._owner_key(conn_state)
        metadata = await self.session_index.get(owner, session_id)
        if metadata is None:
            raise ACPProtocolError(
                ACP_RESOURCE_NOT_FOUND,
                f"ACP session not found: {session_id}",
                data={"sessionId": session_id},
            )

        current_options = {opt.id: opt for opt in self._build_config_options(metadata.config_values)}
        option = current_options.get(config_id)
        if option is None:
            raise ACPProtocolError(-32602, f"Unknown config option: {config_id!r}")
        allowed_values = {item.value for item in option.options}
        if value not in allowed_values:
            raise ACPProtocolError(-32602, f"Unsupported value {value!r} for config option {config_id!r}")

        new_values = dict(metadata.config_values)
        new_values[config_id] = value
        updated = msgspec.structs.replace(metadata, config_values=new_values, updated_at=now_iso())
        await self.session_index.put(updated)
        updated_options = self._build_config_options(new_values)
        await _send_session_update(
            connection,
            session_id,
            ACPSessionUpdate(session_update="config_option_update", config_options=updated_options),
        )
        return {"configOptions": [_to_wire_dict(opt) for opt in updated_options]}

    async def _handle_session_prompt(
        self,
        connection: ACPConnection,
        conn_state: "_ConnectionState",
        params: Mapping[str, Any],
    ) -> dict[str, Any]:
        session_id = _require_session_id(params)
        prompt_text = _extract_prompt_text(params.get("prompt"))
        owner = self._owner_key(conn_state)

        metadata = await self.session_index.get(owner, session_id)
        if metadata is None:
            raise ACPProtocolError(
                ACP_RESOURCE_NOT_FOUND,
                f"ACP session not found: {session_id}",
                data={"sessionId": session_id},
            )

        async with self._lock:
            session_state = self._active_sessions.get(session_id)
            if session_state is None or session_state.owner != owner:
                session_state = _SessionState(
                    session_id=session_id,
                    owner=owner,
                    cwd=metadata.cwd,
                    connection=connection,
                )
                self._active_sessions[session_id] = session_state
            else:
                session_state.connection = connection

        async with self.session_store.lock(owner, session_id):
            history = await self.session_store.load(owner, session_id)
            if history is None:
                raise ACPProtocolError(
                    ACP_RESOURCE_NOT_FOUND,
                    f"ACP session not found: {session_id}",
                    data={"sessionId": session_id},
                )

            cancellation = CancellationToken()
            session_state.active_cancellation = cancellation
            turn_context = conn_state.context.fork()
            turn_context.session_id = session_id
            turn_context.cancellation_token = cancellation
            turn_metadata: dict[str, Any] = {}
            if metadata.config_values:
                turn_metadata["acp_config"] = dict(metadata.config_values)
                turn_context.metadata["acp_config"] = dict(metadata.config_values)
            selected_model = metadata.config_values.get("model")
            if selected_model:
                turn_metadata["model"] = selected_model
                turn_context.metadata["model"] = selected_model
            extra_tools = self._build_session_extra_tools(connection, conn_state, session_state)
            turn_request = TurnRequest(
                prompt=prompt_text,
                session_id=session_id,
                messages=tuple(history),
                agent_name=metadata.mode_id,
                metadata=turn_metadata,
            )

            initial_mode_id = metadata.mode_id or self._default_mode_id()
            final_response: TurnResponse | None = None

            async def on_complete(response: TurnResponse) -> None:
                nonlocal final_response
                final_response = response
                latest_meta = await self.session_index.get(owner, session_id)
                if latest_meta is None:
                    return
                await self.session_store.save(owner, session_id, response.messages)
                new_title = latest_meta.title or (prompt_text[:80].strip() if prompt_text.strip() else None)
                resolved_mode_id = latest_meta.mode_id
                if resolved_mode_id is None or (
                    latest_meta.mode_id == metadata.mode_id and response.agent_name != initial_mode_id
                ):
                    resolved_mode_id = response.agent_name
                updated_meta = msgspec.structs.replace(
                    latest_meta,
                    title=new_title,
                    mode_id=resolved_mode_id,
                    updated_at=now_iso(),
                )
                await self.session_index.put(updated_meta)

            async def approval_handler(
                ticket: ConfirmationTicket,
                target_tool: Tool,
                call: ToolCall,
            ) -> Literal["approve", "reject", "cancel"]:
                return await self._request_client_permission(
                    connection,
                    session_state,
                    ticket,
                    target_tool,
                    call,
                )

            try:
                async for frame in self.runtime.stream_turn(
                    turn_request,
                    context=turn_context,
                    on_complete=on_complete,
                    extra_tools=extra_tools,
                    approval_handler=approval_handler,
                ):
                    await self._emit_stream_frame(connection, session_id, frame)
            finally:
                if session_state.active_cancellation is cancellation:
                    session_state.active_cancellation = None

        stop_reason = _map_stop_reason(final_response)
        result: dict[str, Any] = {"stopReason": stop_reason}
        if final_response is not None and final_response.usage is not None:
            u = final_response.usage
            usage_payload = ACPUsage(
                input_tokens=u.input_tokens,
                output_tokens=u.output_tokens,
                thought_tokens=u.thought_tokens,
                cached_read_tokens=u.cached_input_tokens,
                cached_write_tokens=u.cache_write_input_tokens or 0,
                total_tokens=u.input_tokens + u.output_tokens + u.thought_tokens,
            )
            result["usage"] = _to_wire_dict(usage_payload)
        return result

    async def _cancel_session_turn(
        self,
        connection: ACPConnection,
        conn_state: "_ConnectionState",
        session_id: str,
    ) -> None:
        owner = self._owner_key(conn_state)
        async with self._lock:
            session_state = self._active_sessions.get(session_id)
        if session_state is None or session_state.owner != owner:
            return
        if session_state.active_cancellation is not None:
            session_state.active_cancellation.cancel()
        connection.cancel_outbound_for_scope(session_id, reason=f"ACP session {session_id} cancelled")

    async def _request_client_permission(
        self,
        connection: ACPConnection,
        session_state: "_SessionState",
        ticket: ConfirmationTicket,
        target_tool: Tool,
        call: ToolCall,
    ) -> Literal["approve", "reject", "cancel"]:
        if self.config.allow_persistent_approvals and target_tool.name in session_state.persistent_approvals:
            return "approve"

        options: list[ACPPermissionOption] = [
            ACPPermissionOption(option_id="allow_once", name="Allow once", kind="allow_once"),
            ACPPermissionOption(option_id="reject_once", name="Reject", kind="reject_once"),
        ]
        if self.config.allow_persistent_approvals:
            options.insert(
                1,
                ACPPermissionOption(option_id="allow_always", name="Allow for session", kind="allow_always"),
            )

        payload = {
            "sessionId": session_state.session_id,
            "toolCall": {
                "toolCallId": call.id,
                "title": target_tool.name,
                "kind": _tool_kind(target_tool),
                "status": "pending",
                "rawInput": dict(call.arguments),
            },
            "options": [_to_wire_dict(opt) for opt in options],
        }
        try:
            raw_resp = await connection.send_request(
                "session/request_permission",
                payload,
                timeout_s=self.config.client_rpc_timeout_s,
                scope_key=session_state.session_id,
            )
        except ACPProtocolError as exc:
            if exc.code == ACP_REQUEST_CANCELLED:
                return "cancel"
            return "reject"

        raw_outcome = raw_resp.get("outcome") if isinstance(raw_resp, Mapping) else None
        if not isinstance(raw_outcome, Mapping):
            return "reject"
        try:
            outcome = msgspec.convert(raw_outcome, ACPPermissionOutcome)
        except msgspec.ValidationError:
            return "reject"

        if outcome.outcome == "cancelled":
            return "cancel"

        selected_id = outcome.option_id
        with self.telemetry.span_rpc("acp", "session/request_permission"):
            pass
        if selected_id == "allow_always" and self.config.allow_persistent_approvals:
            session_state.persistent_approvals.add(target_tool.name)
            return "approve"
        if selected_id == "allow_once":
            return "approve"
        return "reject"

    async def _emit_stream_frame(
        self,
        connection: ACPConnection,
        session_id: str,
        frame: AgentStreamFrame,
    ) -> None:
        if frame.event_type == "delta" and frame.text:
            await _send_session_update(
                connection,
                session_id,
                ACPSessionUpdate(
                    session_update="agent_message_chunk",
                    content=ACPContentBlock(type="text", text=frame.text),
                ),
            )
        elif frame.event_type == "thought" and frame.text:
            await _send_session_update(
                connection,
                session_id,
                ACPSessionUpdate(
                    session_update="agent_thought_chunk",
                    content=ACPContentBlock(type="text", text=frame.text),
                ),
            )
        elif frame.event_type == "tool_call":
            await _send_session_update(
                connection,
                session_id,
                ACPSessionUpdate(
                    session_update="tool_call",
                    tool_call_id=frame.call_id or "",
                    title=frame.tool_name or "tool",
                    status="in_progress",
                    raw_input=dict(frame.payload) if isinstance(frame.payload, Mapping) else None,
                ),
            )
        elif frame.event_type == "tool_result":
            payload = frame.payload if isinstance(frame.payload, Mapping) else {}
            is_error = bool(payload.get("is_error"))
            text_out = str(payload.get("error") if is_error else payload.get("output", ""))
            await _send_session_update(
                connection,
                session_id,
                ACPSessionUpdate(
                    session_update="tool_call_update",
                    tool_call_id=frame.call_id or "",
                    status="failed" if is_error else "completed",
                    raw_output=payload.get("error") if is_error else payload.get("output"),
                    content=(
                        ACPToolCallContent(
                            type="content",
                            content=ACPContentBlock(type="text", text=text_out),
                        ),
                    ),
                ),
            )
        elif frame.event_type == "agent_transfer" and frame.agent_name:
            await _send_session_update(
                connection,
                session_id,
                ACPSessionUpdate(
                    session_update="current_mode_update",
                    current_mode_id=frame.agent_name,
                ),
            )

    def _build_session_extra_tools(
        self,
        connection: ACPConnection,
        conn_state: "_ConnectionState",
        session_state: "_SessionState",
    ) -> tuple[Tool, ...]:
        tools: list[Tool] = []
        for discovered in session_state.mcp_attachments:
            tools.extend(discovered)

        if not self.config.expose_client_tools:
            return tuple(tools)

        caps = conn_state.client_capabilities
        session_id = session_state.session_id
        timeout_s = self.config.client_rpc_timeout_s

        if caps.fs.read_text_file:

            async def client_read_text_file(path: str, line: int | None = None, limit: int | None = None) -> str:
                req: dict[str, Any] = {"sessionId": session_id, "path": path}
                if line is not None:
                    req["line"] = line
                if limit is not None:
                    req["limit"] = limit
                resp = await connection.send_request(
                    "fs/read_text_file",
                    req,
                    timeout_s=timeout_s,
                    scope_key=session_id,
                )
                return str(resp.get("content", "")) if isinstance(resp, Mapping) else str(resp)

            tools.append(
                Tool(
                    spec=ToolSpec(
                        name="client_fs_read_text_file",
                        description="Read a UTF-8 text file from the client's workspace via ACP fs/read_text_file.",
                        input_schema={
                            "type": "object",
                            "properties": {
                                "path": {"type": "string"},
                                "line": {"type": "integer"},
                                "limit": {"type": "integer"},
                            },
                            "required": ["path"],
                        },
                        annotations=ToolAnnotations(read_only=True, idempotent=True),
                    ),
                    fn=client_read_text_file,
                )
            )

        if caps.fs.write_text_file:

            async def client_write_text_file(path: str, content: str) -> dict[str, Any]:
                await connection.send_request(
                    "fs/write_text_file",
                    {"sessionId": session_id, "path": path, "content": content},
                    timeout_s=timeout_s,
                    scope_key=session_id,
                )
                return {"written": True, "path": path}

            tools.append(
                Tool(
                    client_write_text_file,
                    spec=ToolSpec(
                        name="client_fs_write_text_file",
                        description="Write a UTF-8 text file in the client's workspace via ACP fs/write_text_file.",
                        input_schema={
                            "type": "object",
                            "properties": {
                                "path": {"type": "string"},
                                "content": {"type": "string"},
                            },
                            "required": ["path", "content"],
                        },
                        annotations=ToolAnnotations(destructive=True, consequential=True),
                        requires_confirmation=True,
                    ),
                )
            )

        if caps.terminal:

            async def client_run_terminal(
                command: str,
                args: list[str] | None = None,
                cwd: str | None = None,
            ) -> dict[str, Any]:
                created = await connection.send_request(
                    "terminal/create",
                    {
                        "sessionId": session_id,
                        "command": command,
                        "args": list(args or ()),
                        "cwd": cwd or session_state.cwd,
                    },
                    timeout_s=timeout_s,
                    scope_key=session_id,
                )
                terminal_id = str(created.get("terminalId", "")) if isinstance(created, Mapping) else ""
                try:
                    exit_info = await connection.send_request(
                        "terminal/wait_for_exit",
                        {"sessionId": session_id, "terminalId": terminal_id},
                        timeout_s=timeout_s,
                        scope_key=session_id,
                    )
                    output_info = await connection.send_request(
                        "terminal/output",
                        {"sessionId": session_id, "terminalId": terminal_id},
                        timeout_s=timeout_s,
                        scope_key=session_id,
                    )
                finally:
                    try:
                        await shield_cleanup(
                            connection.send_request(
                                "terminal/release",
                                {"sessionId": session_id, "terminalId": terminal_id},
                                timeout_s=10.0,
                                scope_key=session_id,
                            )
                        )
                    except (ACPProtocolError, OSError, BrokenResourceError, ClosedResourceError):
                        logger.debug(
                            "Failed to release ACP client terminal %s for session %s",
                            terminal_id,
                            session_id,
                            exc_info=True,
                        )
                return {
                    "terminalId": terminal_id,
                    "exitCode": exit_info.get("exitCode") if isinstance(exit_info, Mapping) else None,
                    "output": output_info.get("output", "") if isinstance(output_info, Mapping) else "",
                }

            tools.append(
                Tool(
                    client_run_terminal,
                    spec=ToolSpec(
                        name="client_terminal_run",
                        description="Execute a command in the client's terminal via ACP terminal/* RPCs.",
                        input_schema={
                            "type": "object",
                            "properties": {
                                "command": {"type": "string"},
                                "args": {"type": "array", "items": {"type": "string"}},
                                "cwd": {"type": "string"},
                            },
                            "required": ["command"],
                        },
                        annotations=ToolAnnotations(destructive=True, consequential=True, open_world=True),
                        requires_confirmation=True,
                    ),
                )
            )

        return tuple(tools)

    async def _attach_mcp_servers(self, servers: Sequence[ACPMCPServerConfig]) -> list[DiscoveredMCPTools]:
        if not servers:
            return []
        policy = self.config.mcp_server_policy
        validated_specs: list[StdioServerConfig | tuple[str, str | None]] = []
        for server in servers:
            if server.type == "stdio":
                if not policy.allow_stdio:
                    raise ACPProtocolError(
                        -32602,
                        f"Client-supplied stdio MCP server {server.name!r} is disallowed by server policy",
                    )
                validated_specs.append(_build_stdio_server_config(server))
                continue
            if not policy.allow_http:
                raise ACPProtocolError(
                    -32602,
                    f"Client-supplied HTTP MCP server {server.name!r} is disallowed by server policy",
                )
            url = server.url or ""
            await _validate_mcp_server_url(
                url,
                allowed_hosts=policy.allowed_hosts,
                allow_private_addresses=policy.allow_private_addresses,
            )
            validated_specs.append((url, _extract_bearer_from_headers(server.headers)))

        attached: list[DiscoveredMCPTools] = []
        try:
            for spec in validated_specs:
                if isinstance(spec, StdioServerConfig):
                    transport = StdioMCPTransport(spec)
                    mcp_client = MCPClient(transport)
                    try:
                        discovered = await discover_mcp_tools(cast("MCPStreamableHttpClient", transport))
                    except BaseException:
                        await mcp_client.aclose()
                        raise
                    attached.append(_OwnedDiscoveredMCP(discovered, mcp_client=mcp_client, http_client=None))
                    continue

                url, bearer_token = spec
                http_client = AsyncHttpClient(
                    follow_redirects=False,
                    address_policy="private" if policy.allow_private_addresses else "public",
                )
                http_mcp_client = MCPStreamableHttpClient(
                    url,
                    bearer_token=bearer_token,
                    client=http_client,
                )
                try:
                    discovered = await discover_mcp_tools(http_mcp_client)
                except BaseException:
                    try:
                        await http_mcp_client.aclose()
                    finally:
                        http_client.close()
                    raise
                attached.append(_OwnedDiscoveredMCP(discovered, mcp_client=http_mcp_client, http_client=http_client))
        except BaseException:
            for item in attached:
                try:
                    await item.aclose()
                except Exception:
                    logger.debug("Failed to close MCP attachment during rollback", exc_info=True)
            raise
        return attached

    async def _cancel_connection_turns(self, connection: ACPConnection) -> None:
        async with self._lock:
            sessions = [state for state in self._active_sessions.values() if state.connection is connection]
        for state in sessions:
            if state.active_cancellation is not None:
                state.active_cancellation.cancel("ACP transport disconnected")

    async def _cleanup_connection_sessions(self, connection: ACPConnection) -> None:
        to_close: list[_SessionState] = []
        async with self._lock:
            for sid, state in list(self._active_sessions.items()):
                if state.connection is connection:
                    self._active_sessions.pop(sid, None)
                    to_close.append(state)
        for state in to_close:
            await state.aclose()

    def _session_response_payload(
        self,
        session_id: str,
        mode_id: str,
        config_values: Mapping[str, str],
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "sessionId": session_id,
            "modes": {
                "currentModeId": mode_id,
                "availableModes": [_to_wire_dict(mode) for mode in self._available_modes()],
            },
        }
        options = self._build_config_options(config_values)
        if options:
            payload["configOptions"] = [_to_wire_dict(opt) for opt in options]
        return payload


def plan_tree_to_acp_entries(plan: PlanTree) -> tuple[ACPPlanEntry, ...]:
    """Convert a Vertebra ``PlanTree`` into ACP ``plan`` entries."""
    status_map: dict[PlanNodeStatus, Literal["pending", "in_progress", "completed"]] = {
        "pending": "pending",
        "ready": "pending",
        "running": "in_progress",
        "completed": "completed",
        "failed": "completed",
        "skipped": "completed",
    }
    return tuple(
        ACPPlanEntry(
            content=node.description or node.title,
            status=status_map.get(node.status, "pending"),
            priority="medium",
        )
        for node in plan.list_nodes()
    )


class _ConnectionState:
    """Mutable per-connection state initialized during ``initialize`` and ``authenticate``."""

    __slots__ = (
        "authenticated",
        "client_capabilities",
        "client_info",
        "connection_id",
        "context",
        "initialized",
        "on_state_change",
    )

    def __init__(
        self,
        *,
        context: AgentContext,
        initial_state: ACPConnectionStateSnapshot | None = None,
        on_state_change: Callable[[ACPConnectionStateSnapshot], Awaitable[None] | None] | None = None,
    ) -> None:
        self.connection_id = (
            initial_state.connection_id
            if initial_state is not None and initial_state.connection_id is not None
            else secrets.token_hex(16)
        )
        self.context = context
        self.initialized = initial_state.initialized if initial_state is not None else False
        self.authenticated = context.identity.is_authenticated or (
            initial_state.authenticated if initial_state is not None else False
        )
        self.client_capabilities = (
            initial_state.client_capabilities if initial_state is not None else ACPClientCapabilities()
        )
        self.client_info: ACPImplementationInfo | None = (
            initial_state.client_info if initial_state is not None else None
        )
        self.on_state_change = on_state_change

    def snapshot(self) -> ACPConnectionStateSnapshot:
        """Return an immutable snapshot of the current connection state."""
        return ACPConnectionStateSnapshot(
            initialized=self.initialized,
            authenticated=self.authenticated,
            client_capabilities=self.client_capabilities,
            client_info=self.client_info,
            connection_id=self.connection_id,
        )


class _SessionState:
    """In-memory runtime state for one active ACP session."""

    __slots__ = (
        "active_cancellation",
        "connection",
        "cwd",
        "mcp_attachments",
        "owner",
        "persistent_approvals",
        "session_id",
    )

    def __init__(
        self,
        *,
        session_id: str,
        owner: str,
        cwd: str,
        connection: ACPConnection,
        mcp_attachments: Sequence[DiscoveredMCPTools] = (),
    ) -> None:
        self.session_id = session_id
        self.owner = owner
        self.cwd = cwd
        self.connection = connection
        self.mcp_attachments: list[DiscoveredMCPTools] = list(mcp_attachments)
        self.active_cancellation: CancellationToken | None = None
        self.persistent_approvals: set[str] = set()

    async def aclose(self) -> None:
        if self.active_cancellation is not None:
            self.active_cancellation.cancel()
        attachments, self.mcp_attachments = self.mcp_attachments, []
        for item in attachments:
            try:
                await item.aclose()
            except Exception:
                logger.debug("Failed to close MCP attachment on ACP session %s", self.session_id, exc_info=True)


class _OwnedDiscoveredMCP(DiscoveredMCPTools):
    """Discovered MCP tools wrapper that closes the owned MCP client and optional HTTP client."""

    def __init__(
        self,
        tools: Sequence[Tool],
        *,
        mcp_client: MCPClient | MCPStreamableHttpClient,
        http_client: AsyncHttpClient | None = None,
    ) -> None:
        super().__init__(tools)
        self._mcp_client: MCPClient | MCPStreamableHttpClient | None = mcp_client
        self._http_client: AsyncHttpClient | None = http_client

    async def aclose(self) -> None:
        mcp_client, self._mcp_client = self._mcp_client, None
        http_client, self._http_client = self._http_client, None
        try:
            if mcp_client is not None:
                await mcp_client.aclose()
        finally:
            if http_client is not None:
                http_client.close()


def _to_wire_dict(value: Any) -> dict[str, Any]:
    return cast("dict[str, Any]", to_json_builtins(value))


async def _send_session_update(connection: ACPConnection, session_id: str, update: ACPSessionUpdate) -> None:
    await connection.send_notification(
        "session/update",
        {
            "sessionId": session_id,
            "update": _to_wire_dict(update),
        },
    )


def _require_session_id(params: Mapping[str, Any]) -> str:
    session_id = params.get("sessionId")
    if not isinstance(session_id, str) or not session_id.strip():
        raise ACPProtocolError(-32602, "sessionId must be a non-empty string")
    return session_id.strip()


def _require_cwd(params: Mapping[str, Any]) -> str:
    cwd = params.get("cwd")
    if not isinstance(cwd, str) or not cwd.strip():
        raise ACPProtocolError(-32602, "cwd must be a non-empty absolute path string")
    return cwd.strip()


def _parse_mcp_servers(raw: Any) -> tuple[ACPMCPServerConfig, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        raise ACPProtocolError(-32602, "mcpServers must be an array")
    parsed: list[ACPMCPServerConfig] = []
    for item in raw:
        if not isinstance(item, Mapping):
            raise ACPProtocolError(-32602, "Each mcpServers entry must be an object")
        try:
            parsed.append(msgspec.convert(item, ACPMCPServerConfig))
        except msgspec.ValidationError as exc:
            raise ACPProtocolError(-32602, f"Invalid mcpServers entry: {exc}") from exc
    return tuple(parsed)


def _extract_prompt_text(raw_prompt: Any) -> str:
    if isinstance(raw_prompt, str):
        return raw_prompt
    if not isinstance(raw_prompt, Sequence) or isinstance(raw_prompt, (str, bytes)):
        raise ACPProtocolError(-32602, "prompt must be an array of ACP content blocks")
    parts: list[str] = []
    for item in raw_prompt:
        if not isinstance(item, Mapping):
            raise ACPProtocolError(-32602, "Each prompt content block must be an object")
        block_type = item.get("type")
        if block_type == "text":
            text = item.get("text")
            if isinstance(text, str):
                parts.append(text)
        elif block_type == "resource":
            resource = item.get("resource")
            if isinstance(resource, Mapping) and isinstance(resource.get("text"), str):
                parts.append(resource["text"])
        elif block_type == "resource_link":
            uri = item.get("uri")
            name = item.get("name") or uri
            if isinstance(uri, str):
                parts.append(f"[resource: {name} ({uri})]")
    return "\n".join(parts)


def _map_stop_reason(response: TurnResponse | None) -> ACPStopReason:
    if response is None:
        return "end_turn"
    if response.status == "cancelled":
        return "cancelled"
    if response.status == "budget_exceeded":
        return "max_turn_requests"
    if response.status == "error":
        return "refusal"
    return "end_turn"


def _tool_kind(target_tool: Tool) -> str:
    ann = target_tool.spec.annotations
    if ann.read_only:
        return "read"
    if "write" in target_tool.name or "edit" in target_tool.name:
        return "edit"
    if "terminal" in target_tool.name or "exec" in target_tool.name:
        return "execute"
    return "other"


def _is_blocked_ip(addr: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        return _is_blocked_ip(addr.ipv4_mapped)
    return (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_reserved
        or addr.is_multicast
        or addr.is_unspecified
    )


async def _validate_mcp_server_url(
    url: str,
    *,
    allowed_hosts: Sequence[str],
    allow_private_addresses: bool,
) -> None:
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https") or not parsed.hostname:
        raise ACPProtocolError(-32602, f"Invalid MCP server URL: {url!r}")
    try:
        port = parsed.port if parsed.port is not None else (443 if scheme == "https" else 80)
    except ValueError as exc:
        raise ACPProtocolError(-32602, f"Invalid MCP server URL port: {url!r}") from exc
    host = parsed.hostname.lower()
    if allowed_hosts and not match_allowed_host(parsed.netloc, allowed_hosts):
        raise ACPProtocolError(-32602, f"MCP server host {host!r} is not in allowed_hosts")
    if not allow_private_addresses:
        if host in ("localhost", "localhost.localdomain") or host.endswith(".local"):
            raise ACPProtocolError(-32602, f"MCP server host {host!r} is blocked by private-address policy")
        try:
            literal_addr = ipaddress.ip_address(host)
        except ValueError:
            literal_addr = None
        if literal_addr is not None:
            if _is_blocked_ip(literal_addr):
                raise ACPProtocolError(-32602, f"MCP server IP {host!r} is blocked by private-address policy")
            return
        try:
            addr_infos = await run_sync(socket.getaddrinfo, host, port)
        except OSError as exc:
            raise ACPProtocolError(-32602, f"MCP server host {host!r} could not be resolved") from exc
        if not addr_infos:
            raise ACPProtocolError(-32602, f"MCP server host {host!r} resolved to no addresses")
        for _family, _socktype, _proto, _canonname, sockaddr in addr_infos:
            raw_ip = str(sockaddr[0]).split("%", 1)[0]
            try:
                resolved_addr = ipaddress.ip_address(raw_ip)
            except ValueError as exc:
                raise ACPProtocolError(-32602, f"MCP server host {host!r} resolved to invalid IP {raw_ip!r}") from exc
            if _is_blocked_ip(resolved_addr):
                raise ACPProtocolError(
                    -32602,
                    f"MCP server host {host!r} resolved to blocked address {raw_ip!r}",
                )


def _flatten_mcp_env(env_entries: Sequence[Mapping[str, str]], *, server_name: str) -> dict[str, str] | None:
    if not env_entries:
        return None
    merged: dict[str, str] = {}
    for entry in env_entries:
        if set(entry.keys()) == {"name", "value"}:
            key = entry["name"]
            if not key:
                raise ACPProtocolError(
                    -32602,
                    f"Client-supplied stdio MCP server {server_name!r} env variable name must be non-empty",
                )
            merged[key] = entry["value"]
            continue
        merged.update(entry)
    return merged or None


def _build_stdio_server_config(server: ACPMCPServerConfig) -> StdioServerConfig:
    command = server.command
    if not isinstance(command, str) or not command.strip() or "\x00" in command:
        raise ACPProtocolError(
            -32602,
            f"Client-supplied stdio MCP server {server.name!r} requires a non-empty command without NUL bytes",
        )
    merged_env = _flatten_mcp_env(server.env, server_name=server.name)
    try:
        return StdioServerConfig(
            command=command,
            args=server.args,
            env=merged_env,
        )
    except (TypeError, ValueError) as exc:
        raise ACPProtocolError(
            -32602,
            f"Invalid stdio MCP server configuration for {server.name!r}: {exc}",
        ) from exc


def _extract_bearer_from_headers(headers: Sequence[Mapping[str, str]]) -> str | None:
    for item in headers:
        name = str(item.get("name") or "").strip().lower()
        value = str(item.get("value") or "").strip()
        if name == "authorization" and value.lower().startswith("bearer "):
            return value[7:].strip() or None
    return None
