"""Ergonomic MCP request context with back-channel logging, progress, resources, elicitation, sampling, and roots."""

from __future__ import annotations

import itertools
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal

from vertebra.agent.core._async import maybe_await
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    CancellationToken,
    ProgressReporter,
    current_agent_context,
)
from vertebra.agent.core.jsonrpc import INVALID_PARAMS, METHOD_NOT_FOUND, JSONRPCError, JSONRPCException
from vertebra.agent.mcp._core.base import MCP_LOG_LEVEL_INDEX
from vertebra.agent.mcp.models import MCP_LOG_LEVELS, MCPLogLevel
from vertebra.agent.mcp.mrtr import (
    CONTINUATION_CONTEXT_KEY,
    MCPInputRequest,
    MCPInputRequired,
    MCPInputRequiredError,
    MCPStepContinuation,
    check_request,
    check_response,
    normalize_elicit_schema,
)
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.mcp.service import MCPCore

__all__ = ("MCPContext",)

_MCP_CONTEXT_STATE_KEY: Final = "mcp.context_state"
_CONTEXT_STATE_SNAPSHOT_KEY: Final = "__vertebra_ctx_state__"


class MCPContext(AgentContext):
    """MCP-aware execution context adding back-channel helpers and lifespan state to ``AgentContext``."""

    def __init__(
        self,
        identity: CallerIdentity | None = None,
        *,
        session_id: str | None = None,
        turn_id: str | None = None,
        cancellation_token: CancellationToken | None = None,
        progress_reporter: ProgressReporter | None = None,
        trace_context: Any = None,
        metadata: dict[str, Any] | None = None,
        meta: Mapping[str, Any] | None = None,
        core: MCPCore | None = None,
        lifespan_state: Any = None,
    ) -> None:
        super().__init__(
            identity=identity,
            session_id=session_id,
            turn_id=turn_id,
            cancellation_token=cancellation_token,
            progress_reporter=progress_reporter,
            trace_context=trace_context,
            metadata=metadata,
            meta=meta,
        )
        self._core: MCPCore | None = core
        self._lifespan_state: Any = lifespan_state
        self._mrtr_counter: itertools.count[int] = itertools.count(1)
        self._restore_continuation_state()

    @property
    def lifespan(self) -> Any:
        """Return the active lifespan state yielded by ``MCPServer(lifespan=...)`` or ``None``."""
        if self._lifespan_state is not None:
            return self._lifespan_state
        if self._core is not None:
            return self._core.lifespan_state
        return None

    @property
    def method(self) -> str | None:
        """Return the active JSON-RPC method name when running inside MCP dispatch."""
        raw = self.metadata.get("mcp_method")
        return raw if isinstance(raw, str) else None

    @property
    def request_id(self) -> str | int | None:
        """Return the active JSON-RPC request identifier, or ``None`` for notifications."""
        raw = self.metadata.get("mcp_request_id")
        if isinstance(raw, (str, int)) and not isinstance(raw, bool):
            return raw
        return None

    @classmethod
    def current(cls) -> MCPContext | None:
        """Return the currently bound ``MCPContext`` for this task, or ``None``."""
        active = current_agent_context()
        return active if isinstance(active, cls) else None

    @classmethod
    def from_agent_context(
        cls,
        ctx: AgentContext | None,
        *,
        core: MCPCore | None = None,
        lifespan_state: Any = None,
    ) -> MCPContext:
        """Upgrade an existing ``AgentContext`` into an ``MCPContext`` bound to ``core``."""
        if isinstance(ctx, cls):
            if core is not None and ctx._core is None:
                ctx._core = core
            if lifespan_state is not None and ctx._lifespan_state is None:
                ctx._lifespan_state = lifespan_state
            ctx._restore_continuation_state()
            return ctx
        if ctx is None:
            return cls(core=core, lifespan_state=lifespan_state)
        return cls(
            identity=ctx.identity,
            session_id=ctx.session_id,
            turn_id=ctx.turn_id,
            cancellation_token=ctx.cancellation_token,
            progress_reporter=ctx.progress_reporter,
            trace_context=ctx.trace_context,
            metadata=ctx.metadata,
            meta=ctx.meta,
            core=core,
            lifespan_state=lifespan_state,
        )

    def fork(self) -> MCPContext:
        """Copy request state with independent cancellation and shallow-copied metadata and state."""
        copied_meta = dict(self.metadata)
        existing_state = copied_meta.get(_MCP_CONTEXT_STATE_KEY)
        if isinstance(existing_state, dict):
            copied_meta[_MCP_CONTEXT_STATE_KEY] = dict(existing_state)
        return type(self)(
            identity=self.identity,
            session_id=self.session_id,
            turn_id=self.turn_id,
            progress_reporter=self.progress_reporter,
            trace_context=self.trace_context,
            metadata=copied_meta,
            meta=self.meta,
            core=self._core,
            lifespan_state=self._lifespan_state,
        )

    def get_state(self, key: str, default: Any = None) -> Any:
        """Read a value from request-scoped MCP context state."""
        store = self.metadata.get(_MCP_CONTEXT_STATE_KEY)
        if isinstance(store, Mapping):
            return store.get(key, default)
        return default

    def set_state(self, key: str, value: Any) -> None:
        """Store a value in request-scoped MCP context state (persisted across MRTR rounds)."""
        self._state_store()[key] = value

    async def log(self, level: MCPLogLevel, data: Any, *, logger: str | None = None) -> int:
        """Emit a level-gated ``notifications/message`` frame scoped strictly to this caller's stream."""
        if level not in MCP_LOG_LEVEL_INDEX:
            raise ValueError(f"Invalid MCP log level {level!r}; expected one of {', '.join(MCP_LOG_LEVELS)}")
        core = self._core
        if core is not None and not core.config.logging:
            return 0
        default_level: MCPLogLevel = core.config.default_log_level if core is not None else "info"
        raw_min_level = self.metadata.get("mcp_log_level", default_level)
        min_level_rank = MCP_LOG_LEVEL_INDEX.get(raw_min_level, MCP_LOG_LEVEL_INDEX[default_level])
        if MCP_LOG_LEVEL_INDEX[level] < min_level_rank:
            return 0

        log_params: dict[str, Any] = {"level": level, "data": data}
        if logger is not None:
            log_params["logger"] = logger
        envelope = {"jsonrpc": "2.0", "method": "notifications/message", "params": log_params}

        callback = self.metadata.get("mcp_log_callback")
        if callable(callback):
            await maybe_await(callback(log_params))
            return 1

        if core is None:
            return 0

        session_id = self.metadata.get("mcp_session_id") or self.session_id
        if isinstance(session_id, str) and session_id and core.stream_broker.has_subscribers(session_id):
            frame = core._make_sse_frame(envelope, stateless=bool(self.metadata.get("mcp_stateless_mode")))
            return 1 if core.stream_broker.publish(session_id, frame) else 0

        sender = self.metadata.get("mcp_server_request_sender")
        if callable(sender):
            await maybe_await(sender(encode_json_bytes(envelope)))
            return 1

        return 0

    async def debug(self, message: Any, *, logger: str | None = None) -> int:
        """Emit a ``debug`` severity MCP log notification for this request."""
        return await self.log("debug", message, logger=logger)

    async def info(self, message: Any, *, logger: str | None = None) -> int:
        """Emit an ``info`` severity MCP log notification for this request."""
        return await self.log("info", message, logger=logger)

    async def notice(self, message: Any, *, logger: str | None = None) -> int:
        """Emit a ``notice`` severity MCP log notification for this request."""
        return await self.log("notice", message, logger=logger)

    async def warning(self, message: Any, *, logger: str | None = None) -> int:
        """Emit a ``warning`` severity MCP log notification for this request."""
        return await self.log("warning", message, logger=logger)

    async def error(self, message: Any, *, logger: str | None = None) -> int:
        """Emit an ``error`` severity MCP log notification for this request."""
        return await self.log("error", message, logger=logger)

    async def report_progress(
        self,
        progress: float,
        total: float | None = None,
        message: str | None = None,
    ) -> None:
        """Emit a ``notifications/progress`` update when the request carries a ``progressToken``."""
        await self.progress_reporter.report(progress, total=total, message=message)

    async def read_resource(self, uri: str) -> dict[str, Any]:
        """Read a registered resource URI under the active caller identity and resource guards."""
        core = self._require_core()
        if not core.config.resources_enabled:
            raise JSONRPCException(JSONRPCError(code=METHOD_NOT_FOUND, message="Method not found: resources/read"))
        return await core._handle_resources_read({"uri": uri}, self)

    async def elicit(
        self,
        message: str,
        schema: Mapping[str, Any] | type[Any] | None = None,
        *,
        mode: Literal["form", "url"] = "form",
        url: str | None = None,
        elicitation_id: str | None = None,
        key: str | None = None,
        state: dict[str, Any] | None = None,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        """Request form or URL user elicitation across both stateful and stateless MRTR sessions."""
        if mode not in ("form", "url"):
            raise ValueError("Elicitation mode must be 'form' or 'url'")
        params: dict[str, Any]
        if mode == "url":
            if not isinstance(url, str) or not url:
                raise ValueError("URL elicitation requires a non-empty url")
            params = {"mode": "url", "message": message, "url": url}
            if elicitation_id is not None:
                params["elicitationId"] = elicitation_id
        else:
            requested_schema, _ = normalize_elicit_schema(schema)
            params = {
                "mode": "form",
                "message": message,
                "requestedSchema": requested_schema,
            }
        step_key = key or f"elicit_{next(self._mrtr_counter)}"
        input_req = MCPInputRequest(method="elicitation/create", params=params)
        return await self._request_client_input(input_req, key=step_key, state=state, timeout_s=timeout_s)

    async def sample(
        self,
        messages: str | Sequence[Mapping[str, Any] | str],
        *,
        max_tokens: int = 512,
        system_prompt: str | None = None,
        model_preferences: Mapping[str, Any] | None = None,
        include_context: str | None = None,
        temperature: float | None = None,
        stop_sequences: Sequence[str] | None = None,
        metadata: Mapping[str, Any] | None = None,
        tools: Sequence[Mapping[str, Any]] | None = None,
        tool_choice: Mapping[str, Any] | None = None,
        key: str | None = None,
        state: dict[str, Any] | None = None,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        """Request client LLM sampling (with optional tool declarations) across both protocol eras."""
        normalized_messages = _normalize_sampling_messages(messages)
        if not normalized_messages:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="MCP sampling requires a message sequence")
            )
        params: dict[str, Any] = {
            "messages": normalized_messages,
            "maxTokens": max_tokens,
        }
        if system_prompt is not None:
            params["systemPrompt"] = system_prompt
        if model_preferences is not None:
            params["modelPreferences"] = dict(model_preferences)
        if include_context is not None:
            params["includeContext"] = include_context
        if temperature is not None:
            params["temperature"] = temperature
        if stop_sequences is not None:
            params["stopSequences"] = [str(seq) for seq in stop_sequences]
        if metadata is not None:
            params["metadata"] = dict(metadata)
        if tools is not None:
            params["tools"] = [dict(tool) for tool in tools]
        if tool_choice is not None:
            params["toolChoice"] = dict(tool_choice)
        step_key = key or f"sample_{next(self._mrtr_counter)}"
        input_req = MCPInputRequest(method="sampling/createMessage", params=params)
        return await self._request_client_input(input_req, key=step_key, state=state, timeout_s=timeout_s)

    async def list_roots(
        self,
        *,
        key: str | None = None,
        state: dict[str, Any] | None = None,
        timeout_s: float | None = None,
    ) -> list[dict[str, Any]]:
        """Query the client's workspace roots across both stateful and stateless MRTR sessions."""
        step_key = key or f"roots_{next(self._mrtr_counter)}"
        input_req = MCPInputRequest(method="roots/list")
        response = await self._request_client_input(input_req, key=step_key, state=state, timeout_s=timeout_s)
        roots = response.get("roots")
        return list(roots) if isinstance(roots, list) else []

    def _require_core(self) -> MCPCore:
        if self._core is None:
            msg = "MCPContext is not bound to an active MCPCore"
            raise RuntimeError(msg)
        return self._core

    def _state_store(self) -> dict[str, Any]:
        store = self.metadata.get(_MCP_CONTEXT_STATE_KEY)
        if not isinstance(store, dict):
            store = {}
            self.metadata[_MCP_CONTEXT_STATE_KEY] = store
        return store

    def _restore_continuation_state(self) -> None:
        continuation = self.metadata.get(CONTINUATION_CONTEXT_KEY)
        if not isinstance(continuation, MCPStepContinuation) or not isinstance(continuation.state, Mapping):
            return
        saved = continuation.state.get(_CONTEXT_STATE_SNAPSHOT_KEY)
        if not isinstance(saved, Mapping):
            return
        store = self._state_store()
        for key, value in saved.items():
            store.setdefault(key, value)

    async def _request_client_input(
        self,
        input_req: MCPInputRequest,
        *,
        key: str,
        state: dict[str, Any] | None = None,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        core = self._require_core()
        stateless = bool(self.metadata.get("mcp_stateless_mode"))
        capabilities = core._client_capabilities(self)

        if not stateless and core._has_stateful_request_channel(self):
            check_request(input_req, capabilities)
            raw = await core._send_server_request(
                self,
                method=input_req.method,
                params=input_req.params,
                timeout_s=timeout_s if timeout_s is not None else core.config.confirmation_timeout_seconds,
            )
            return check_response(input_req, raw)

        continuation = self.metadata.get(CONTINUATION_CONTEXT_KEY)
        if isinstance(continuation, MCPStepContinuation) and key in continuation.input_responses:
            return dict(continuation.input_responses[key])

        check_request(input_req, capabilities)
        merged_state: dict[str, Any] = dict(state) if state is not None else {}
        ctx_state = self.metadata.get(_MCP_CONTEXT_STATE_KEY)
        if isinstance(ctx_state, Mapping) and ctx_state:
            merged_state[_CONTEXT_STATE_SNAPSHOT_KEY] = dict(ctx_state)
        prior_received = dict(continuation.input_responses) if isinstance(continuation, MCPStepContinuation) else {}
        raise MCPInputRequiredError(
            MCPInputRequired(
                input_requests={key: input_req},
                state=merged_state or None,
                received_responses=prior_received,
            )
        )


def _normalize_sampling_messages(
    messages: str | Sequence[Mapping[str, Any] | str],
) -> list[dict[str, Any]]:
    if isinstance(messages, str):
        return [{"role": "user", "content": {"type": "text", "text": messages}}]
    normalized: list[dict[str, Any]] = []
    for item in messages:
        if isinstance(item, str):
            normalized.append({"role": "user", "content": {"type": "text", "text": item}})
        else:
            entry = dict(item)
            content = entry.get("content")
            if isinstance(content, str):
                entry["content"] = {"type": "text", "text": content}
            normalized.append(entry)
    return normalized
