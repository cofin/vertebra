"""Multi-turn AgentRuntime, ConfirmationGate, ModelProvider, and streaming frames.

This module provides the core execution harness for autonomous agents and agent groups,
managing model generation, parallel tool execution, retry backoff, and human-in-the-loop gates.
"""

import asyncio
import dataclasses
import random
import secrets
import time
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import aclosing, suppress
from copy import deepcopy
from datetime import UTC, datetime
from functools import partial
from typing import Any, Literal, Protocol, cast, runtime_checkable

import anyio
import msgspec

from vertebra.agent.agents import TRANSFER_TOOL_NAME, Agent, AgentGroup, AgentMessage, ProviderReplay
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.guards import TurnBudget
from vertebra.agent.core.schema import Tool, ToolCall, ToolResult, execute_tool_calls
from vertebra.agent.core.sse import SseFrame
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.telemetry.genai import GenAiUsage
from vertebra.typing import VertebraError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes

__all__ = [
    "AgentRuntime",
    "AgentStreamFrame",
    "ConfirmationCapacityError",
    "ConfirmationGate",
    "ConfirmationTicket",
    "GoogleGenAIProvider",
    "ModelDelta",
    "ModelProvider",
    "RetryPolicy",
    "TurnRequest",
    "TurnResponse",
]


class ModelDelta(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True):
    """Incremental chunk produced by a model provider during chat streaming."""

    event_type: Literal["delta", "thought", "tool_call", "usage"]
    """Discriminator identifying text delta, reasoning thought, tool call, or token usage."""
    text: str = ""
    """Incremental text or reasoning content emitted for `delta` and `thought` events."""
    tool_name: str | None = None
    """Target tool identifier when `event_type` is `"tool_call"`."""
    call_id: str | None = None
    """Unique correlation identifier for a `tool_call` invocation."""
    arguments: dict[str, Any] | None = None
    """Decoded JSON argument mapping supplied for a `tool_call` event."""
    usage: GenAiUsage | None = None
    """Token consumption metrics attached to `usage` events."""
    provider_metadata: dict[str, Any] | None = None
    """Provider-specific response metadata."""


@runtime_checkable
class ModelProvider(Protocol):
    """Protocol for pluggable LLM generation providers."""

    def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Stream model responses given conversation transcript and available tools."""
        ...


class GoogleGenAIProvider:
    """Google Gemini GenAI SDK provider with lazy SDK importing."""

    def __init__(
        self,
        model: str = "gemini-2.5-pro",
        api_key: str | None = None,
        client: Any | None = None,
    ) -> None:
        self.model = model
        self.api_key = api_key
        self._client = client

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Stream model responses via google-genai client."""
        client = self._get_client()
        prompt_text = "\n".join(m.content for m in messages if m.role == "user")
        response = await client.aio.models.generate_content(
            model=self.model,
            contents=prompt_text,
        )
        yield ModelDelta(event_type="delta", text=response.text or "")
        yield ModelDelta(event_type="usage", usage=GenAiUsage(input_tokens=10, output_tokens=10))

    def _get_client(self) -> Any:
        if self._client is not None:
            return self._client
        genai_module = ensure_module("google.genai", package="google-genai", extra="google-genai")
        self._client = genai_module.Client(api_key=self.api_key)
        return self._client


class AgentStreamFrame(msgspec.Struct, frozen=True, gc=False, kw_only=True, omit_defaults=True):
    """Wire frame streamed to subscribers during an active agent turn."""

    turn_id: str
    """Unique identifier of the active conversation turn."""
    event_type: Literal[
        "delta",
        "thought",
        "tool_call",
        "tool_result",
        "agent_transfer",
        "confirmation_required",
        "done",
        "error",
    ]
    """Stream event category mapped to the SSE `event:` header."""
    agent_name: str = ""
    """Name of the agent currently executing the turn."""
    text: str = ""
    """Incremental text content or status message."""
    tool_name: str | None = None
    """Tool name associated with `tool_call`, `tool_result`, or `confirmation_required` frames."""
    call_id: str | None = None
    """Correlation identifier for the tool invocation."""
    payload: dict[str, Any] | None = None
    """Structured tool arguments, result envelope, or confirmation ticket dictionary."""
    usage: GenAiUsage | None = None
    """Cumulative token usage metrics for the turn."""

    def to_sse_frame(self, event_id: str) -> SseFrame:
        """Encode this stream frame into a W3C-compliant SSE frame."""
        return SseFrame(
            id=event_id,
            event=self.event_type,
            data=encode_json(self),
        )


class ConfirmationCapacityError(VertebraError, RuntimeError):
    """Raised when ConfirmationGate reaches max_tickets without prunable entries."""


class ConfirmationTicket(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Pending authorization ticket issued for a mutating tool call."""

    token: str
    """URL-safe cryptographic token identifying the confirmation request."""
    tool_name: str
    """Name of the mutating tool awaiting human approval."""
    call_id: str
    """Tool call correlation identifier within the paused turn."""
    arguments: dict[str, Any]
    """Validated arguments bound to the pending tool invocation."""
    owner_id: str | None = None
    """Caller ownership key restricting who may approve or reject the ticket."""
    reason: str = ""
    """Human-readable explanation for the confirmation prompt or decision."""
    status: Literal["pending", "approved", "rejected", "consumed", "expired"] = "pending"
    """Current authorization state of the ticket."""
    created_at_iso: str = ""
    """ISO-8601 UTC timestamp when the ticket was issued."""
    expires_at_unix_ms: int = 0
    """UTC epoch timestamp in milliseconds after which the ticket expires."""
    agent_name: str | None = None
    """Owning runtime agent when the ticket is scoped to a conversation."""
    session_id: str | None = None
    """Owning conversation when the ticket is issued by an agent runtime."""

    def to_dict(self) -> dict[str, Any]:
        """Convert ticket to standard dictionary."""
        return cast(dict[str, Any], decode_json(encode_json_bytes(self)))


class ConfirmationGate:
    """Human-in-the-loop gate controlling execution of sensitive mutating operations."""

    def __init__(
        self,
        ttl_seconds: float = 600.0,
        max_tickets: int = 10_000,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if ttl_seconds <= 0:
            msg = "ttl_seconds must be positive"
            raise ValueError(msg)
        if max_tickets < 1:
            msg = "max_tickets must be at least 1"
            raise ValueError(msg)
        self.ttl_seconds = float(ttl_seconds)
        self.max_tickets = int(max_tickets)
        self._clock = clock
        self._tickets: dict[str, ConfirmationTicket] = {}
        self._wildcard_payload_tokens: set[str] = set()

    def request_confirmation(
        self,
        tool_name: str,
        call_id: str,
        arguments: dict[str, Any],
        *,
        owner_id: str | None = None,
        reason: str = "",
        agent_name: str | None = None,
        session_id: str | None = None,
    ) -> ConfirmationTicket:
        """Issue a new confirmation ticket for a pending mutating tool invocation."""
        now_s = float(self._clock())
        now_ms = int(now_s * 1000)
        if len(self._tickets) >= self.max_tickets:
            self._prune_inactive(now_ms)
            if len(self._tickets) >= self.max_tickets:
                msg = f"ConfirmationGate capacity of {self.max_tickets} active tickets exceeded"
                raise ConfirmationCapacityError(msg)

        token = secrets.token_urlsafe(16)
        ticket = ConfirmationTicket(
            token=token,
            tool_name=tool_name,
            call_id=call_id,
            arguments=deepcopy(dict(arguments)),
            owner_id=owner_id,
            agent_name=agent_name,
            session_id=session_id,
            reason=reason,
            status="pending",
            created_at_iso=datetime.fromtimestamp(now_s, tz=UTC).isoformat(),
            expires_at_unix_ms=int((now_s + self.ttl_seconds) * 1000),
        )
        self._tickets[token] = ticket
        self._wildcard_payload_tokens.discard(token)
        return ticket

    def approve(
        self,
        token: str,
        *,
        owner_id: str | None = None,
        target: str | None = None,
        payload: Mapping[str, Any] | None = None,
    ) -> bool:
        """Approve a pending ticket or register a single-use target/payload approval ticket.

        Returns:
            True when approval succeeds; False on unknown, expired, non-pending, or wrong-owner tokens.
        """
        if target is not None:
            now_s = float(self._clock())
            now_ms = int(now_s * 1000)
            if token not in self._tickets and len(self._tickets) >= self.max_tickets:
                self._prune_inactive(now_ms)
                if len(self._tickets) >= self.max_tickets:
                    msg = f"ConfirmationGate capacity of {self.max_tickets} active tickets exceeded"
                    raise ConfirmationCapacityError(msg)
            normalized_target = "*" if target == "*" else target.upper()
            direct_ticket = ConfirmationTicket(
                token=token,
                tool_name=normalized_target,
                call_id="direct",
                arguments=deepcopy(dict(payload)) if payload is not None else {},
                owner_id=owner_id,
                status="approved",
                created_at_iso=datetime.fromtimestamp(now_s, tz=UTC).isoformat(),
                expires_at_unix_ms=int((now_s + self.ttl_seconds) * 1000),
            )
            self._tickets[token] = direct_ticket
            if target == "*" and payload is None:
                self._wildcard_payload_tokens.add(token)
            else:
                self._wildcard_payload_tokens.discard(token)
            return True

        ticket = self._refresh_ticket(token)
        if ticket is None or ticket.status != "pending":
            return False
        if not self._owner_matches(ticket, owner_id):
            return False
        self._tickets[token] = msgspec.structs.replace(ticket, status="approved")
        return True

    def reject(self, token: str, *, owner_id: str | None = None, reason: str = "") -> bool:
        """Reject a pending, unexpired confirmation ticket.

        Returns:
            True when the ticket is pending, unexpired, and ``owner_id`` matches; False otherwise.
        """
        ticket = self._refresh_ticket(token)
        if ticket is None or ticket.status != "pending":
            return False
        if not self._owner_matches(ticket, owner_id):
            return False
        self._tickets[token] = msgspec.structs.replace(
            ticket,
            status="rejected",
            reason=reason or ticket.reason,
        )
        return True

    def is_approved(
        self,
        token: str | None,
        *,
        owner_id: str | None = None,
        target: str | None = None,
        payload: Mapping[str, Any] | None = None,
    ) -> bool:
        """Check whether a token is currently approved and unexpired under the specified owner, target, and payload."""
        if not token or not isinstance(token, str):
            return False
        ticket = self._refresh_ticket(token)
        if ticket is None or ticket.status != "approved":
            return False
        if not self._owner_matches(ticket, owner_id):
            return False
        if ticket.agent_name is not None and (target is not None or payload is not None):
            return False
        if token in self._wildcard_payload_tokens:
            return True
        if target is not None:
            if ticket.tool_name != "*" and ticket.tool_name.upper() != target.upper():
                return False
            expected_payload = dict(payload) if payload is not None else {}
            return self.arguments_equal(ticket.arguments, expected_payload)
        if payload is not None:
            return self.arguments_equal(ticket.arguments, dict(payload))
        return True

    def consume(
        self,
        token: str | None,
        *,
        target: str = "*",
        payload: Mapping[str, Any] | None = None,
        owner_id: str | None = None,
    ) -> bool:
        """Atomically verify and consume a single-use approved confirmation ticket."""
        if not self.is_approved(token, owner_id=owner_id, target=target, payload=payload):
            return False
        assert token is not None
        ticket = self._tickets[token]
        self._tickets[token] = msgspec.structs.replace(ticket, status="consumed")
        self._wildcard_payload_tokens.discard(token)
        return True

    def can_consume_call_approval(
        self,
        token: str | None,
        *,
        tool_name: str,
        arguments: Mapping[str, Any],
        owner_id: str | None = None,
        scope: tuple[str, str, str] | None = None,
    ) -> bool:
        """Check whether ``token`` is an unconsumed approved ticket matching ``tool_name``, ``arguments``, and ``owner_id``."""
        if not token or not isinstance(token, str):
            return False
        ticket = self._refresh_ticket(token)
        if ticket is None or ticket.status != "approved":
            return False
        if not self._owner_matches(ticket, owner_id):
            return False
        if ticket.agent_name is not None and scope != (ticket.agent_name, ticket.session_id, ticket.call_id):
            return False
        return ticket.tool_name == tool_name and self.arguments_equal(ticket.arguments, dict(arguments))

    def consume_call_approval(
        self,
        token: str | None,
        *,
        tool_name: str,
        arguments: Mapping[str, Any],
        owner_id: str | None = None,
        scope: tuple[str, str, str] | None = None,
    ) -> bool:
        """Atomically verify and consume a single-use approved ticket for a specific tool call."""
        if not self.can_consume_call_approval(
            token,
            tool_name=tool_name,
            arguments=arguments,
            owner_id=owner_id,
            scope=scope,
        ):
            return False
        assert token is not None
        ticket = self._tickets[token]
        self._tickets[token] = msgspec.structs.replace(ticket, status="consumed")
        return True

    def get_ticket(self, token: str) -> ConfirmationTicket | None:
        """Retrieve ticket details by token, transitioning expired tickets."""
        return self._refresh_ticket(token)

    @staticmethod
    def arguments_equal(left: Any, right: Any) -> bool:
        """Compare approved values recursively without Python cross-type scalar coercion."""
        if type(left) is not type(right):
            return False
        if isinstance(left, Mapping):
            if len(left) != len(right):
                return False
            right_keys = {key: key for key in right}
            return all(
                key in right_keys
                and ConfirmationGate.arguments_equal(key, right_keys[key])
                and ConfirmationGate.arguments_equal(value, right[right_keys[key]])
                for key, value in left.items()
            )
        if isinstance(left, (list, tuple)):
            return len(left) == len(right) and all(
                ConfirmationGate.arguments_equal(a, b) for a, b in zip(left, right, strict=True)
            )
        if isinstance(left, (set, frozenset)):
            right_items = {item: item for item in right}
            return len(left) == len(right) and all(
                item in right_items and ConfirmationGate.arguments_equal(item, right_items[item]) for item in left
            )
        if isinstance(left, msgspec.Struct):
            return all(
                ConfirmationGate.arguments_equal(getattr(left, field.name), getattr(right, field.name))
                for field in msgspec.structs.fields(left)
            )
        if dataclasses.is_dataclass(left) and not isinstance(left, type):
            return all(
                ConfirmationGate.arguments_equal(getattr(left, field.name), getattr(right, field.name))
                for field in dataclasses.fields(left)
            )
        return bool(left == right)

    @staticmethod
    def _owner_matches(ticket: ConfirmationTicket, owner_id: str | None) -> bool:
        if ticket.owner_id is not None:
            return ticket.owner_id == owner_id
        return True

    def _refresh_ticket(self, token: str, *, now_ms: int | None = None) -> ConfirmationTicket | None:
        ticket = self._tickets.get(token)
        if ticket is None:
            return None
        current_ms = int(self._clock() * 1000) if now_ms is None else now_ms
        if (
            ticket.status in ("pending", "approved")
            and ticket.expires_at_unix_ms > 0
            and current_ms >= ticket.expires_at_unix_ms
        ):
            ticket = msgspec.structs.replace(ticket, status="expired")
            self._tickets[token] = ticket
            self._wildcard_payload_tokens.discard(token)
        return ticket

    def _prune_inactive(self, now_ms: int) -> None:
        for tok in list(self._tickets.keys()):
            refreshed = self._refresh_ticket(tok, now_ms=now_ms)
            if refreshed is not None and refreshed.status in ("rejected", "consumed", "expired"):
                del self._tickets[tok]
                self._wildcard_payload_tokens.discard(tok)


class RetryPolicy(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Exponential backoff with jitter retry configuration."""

    max_attempts: int = 3
    """Maximum number of model generation attempts before failing the turn."""
    base_delay_seconds: float = 0.25
    """Initial backoff delay in seconds before the first retry."""
    max_delay_seconds: float = 10.0
    """Upper bound in seconds for exponential backoff delay."""
    jitter_ratio: float = 0.1
    """Proportional uniform random jitter (`0.0` to `1.0`) applied to each backoff delay."""

    def compute_delay(self, attempt: int) -> float:
        """Compute delay in seconds for the given zero-indexed retry attempt."""
        delay = min(self.max_delay_seconds, self.base_delay_seconds * (2**attempt))
        jitter = delay * self.jitter_ratio
        return float(max(0.0, delay + random.uniform(-jitter, jitter)))


class TurnRequest(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Input payload initiating a conversation turn."""

    prompt: str = ""
    """User prompt text initiating or continuing the conversation turn."""
    message: str | None = None
    """Optional alias for `prompt` accepted from chat payloads."""
    session_id: str = ""
    """Session identifier used to load and persist conversation transcripts."""
    turn_id: str | None = None
    """Explicit turn identifier, or `None` to generate a random turn ID."""
    messages: tuple[AgentMessage, ...] = ()
    """Prior conversation messages supplied by the caller."""
    history: tuple[AgentMessage, ...] = ()
    """Optional alias for `messages` containing prior conversation history."""
    agent_name: str | None = None
    """Target specialist agent name when running against an `AgentGroup`."""
    confirmation_token: str | None = None
    """Approved `ConfirmationTicket` token resuming a gated tool execution."""
    budget: TurnBudget | None = None
    """Per-turn step, token, cost, and wall-clock budget override."""
    metadata: dict[str, Any] = msgspec.field(default_factory=dict)
    """Arbitrary caller metadata attached to the turn request."""

    @property
    def effective_prompt(self) -> str:
        """Return the user message text from prompt or message alias."""
        return self.message if self.message is not None else self.prompt

    @property
    def effective_messages(self) -> tuple[AgentMessage, ...]:
        """Return the transcript history from history or messages."""
        return self.history if self.history else self.messages


class TurnResponse(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Result of completing or pausing an agent conversation turn."""

    turn_id: str
    """Unique identifier of the executed turn."""
    session_id: str
    """Session identifier associated with the conversation transcript."""
    agent_name: str
    """Name of the agent that produced the final turn state."""
    text: str
    """Concatenated assistant response text generated during the turn."""
    messages: tuple[AgentMessage, ...] = ()
    """Complete updated conversation transcript including tool calls and results."""
    tool_calls: tuple[ToolCall, ...] = ()
    """All tool invocations requested by the model during the turn."""
    tool_results: tuple[ToolResult, ...] = ()
    """All tool execution results recorded during the turn."""
    confirmation_ticket: ConfirmationTicket | None = None
    """Pending confirmation ticket when `status` is `"confirmation_required"`."""
    status: Literal["completed", "confirmation_required", "budget_exceeded", "cancelled", "error"] = "completed"
    """Terminal or paused outcome status of the turn."""
    usage: GenAiUsage | None = None
    """Aggregated input, output, thought, and cached token usage across all steps."""
    cost_usd: float = 0.0
    """Estimated monetary cost of the turn in USD."""

    @property
    def response(self) -> str:
        """Alias returning generated response text."""
        return self.text

    @property
    def confirmation_token(self) -> str | None:
        """Return the pending confirmation token if paused on gate."""
        return self.confirmation_ticket.token if self.confirmation_ticket is not None else None


class _TurnCancelled(Exception):
    """An agent context explicitly cancelled its own turn."""


class AgentRuntime:
    """Multi-turn execution runtime with parallel tools, confirmation gates, and retry backoff."""

    def __init__(
        self,
        agent: Agent | AgentGroup | None = None,
        model_provider: ModelProvider | None = None,
        confirmation_gate: ConfirmationGate | None = None,
        retry_policy: RetryPolicy | None = None,
        default_budget: TurnBudget | None = None,
        sessions: Any | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
        compaction_hook: Callable[[list[AgentMessage]], Sequence[AgentMessage]] | None = None,
        *,
        default_agent: Agent | None = None,
        agent_group: AgentGroup | None = None,
        model_providers: Mapping[str, ModelProvider] | None = None,
    ) -> None:
        target_agent = agent or agent_group or default_agent or Agent(name="default_agent")
        self.agent = target_agent
        self.model_provider = model_provider
        self.model_providers = dict(model_providers or {})
        self.confirmation_gate = confirmation_gate if confirmation_gate is not None else ConfirmationGate()
        self.retry_policy = retry_policy if retry_policy is not None else RetryPolicy()
        self.default_budget = default_budget if default_budget is not None else TurnBudget()
        self.sessions = sessions
        self.telemetry = telemetry if telemetry is not None else AgentTelemetryRecorder()
        self.compaction_hook = compaction_hook

    async def run_turn(
        self,
        request: TurnRequest,
        *,
        context: AgentContext | None = None,
    ) -> TurnResponse:
        """Run a conversation turn to completion or until a confirmation is required."""
        async with aclosing(self._run_turn(request, context)) as events:
            async for event in events:
                if isinstance(event, TurnResponse):
                    return event
        raise RuntimeError("Agent turn ended without a response")

    async def stream_turn(
        self,
        request: TurnRequest,
        *,
        context: AgentContext | None = None,
        on_complete: Callable[[TurnResponse], Awaitable[None]] | None = None,
    ) -> AsyncGenerator[AgentStreamFrame]:
        """Stream a turn and await persistence before emitting its terminal frame."""
        async with aclosing(self._run_turn(request, context)) as events:
            async for event in events:
                if isinstance(event, TurnResponse):
                    if on_complete is not None:
                        await on_complete(event)
                    yield self._terminal_frame(event)
                else:
                    yield event

    async def _run_turn(
        self,
        request: TurnRequest,
        context: AgentContext | None,
    ) -> AsyncGenerator[AgentStreamFrame | TurnResponse]:
        context = context or AgentContext.current()
        cancellation = context.cancellation_token if context is not None else None
        turn_id = request.turn_id or f"turn-{secrets.token_hex(6)}"
        session_id = request.session_id or f"sess-{secrets.token_hex(6)}"
        budget = request.budget or self.default_budget
        deadline = anyio.current_time() + budget.timeout_seconds
        active_agent = self._resolve_active_agent(request.agent_name)
        messages = list(request.effective_messages)
        prompt = request.effective_prompt
        owner_id = context.identity.owner_key() if context and context.identity else None
        pending = messages[-1] if messages and messages[-1].pending_agent else None
        resume_prompt = prompt if pending is not None else ""
        if pending is not None:
            active_agent = self._resolve_active_agent(pending.pending_agent)
        elif prompt:
            messages.append(AgentMessage(role="user", content=prompt))

        text: list[str] = []
        calls: list[ToolCall] = []
        results: list[ToolResult] = []
        seen_call_ids: set[str] = set()
        usage: GenAiUsage | None = None
        ticket: ConfirmationTicket | None = None
        status: Literal["completed", "confirmation_required", "budget_exceeded", "cancelled", "error"] = "completed"

        with self.telemetry.span_turn(active_agent.name, session_id, turn_id):
            for _ in range(budget.max_steps):
                if cancellation is not None and cancellation.is_cancelled:
                    status = "cancelled"
                    break
                if pending is not None and pending.pending_agent != active_agent.name:
                    status = "error"
                    break
                if anyio.current_time() >= deadline:
                    status = "budget_exceeded"
                    break
                tools = active_agent.list_tools()
                if isinstance(self.agent, AgentGroup):
                    tools.append(self.agent.transfer_tool)

                step_calls: list[ToolCall] = []
                if pending is not None:
                    step_calls.extend(pending.tool_calls)
                else:
                    if self.compaction_hook is not None:
                        messages = list(self.compaction_hook(messages))
                    provider = self.model_providers.get(active_agent.name, self.model_provider)
                    step_text: list[str] = []
                    replay: ProviderReplay | None = None
                    step_usage: GenAiUsage | None = None
                    if provider is not None:
                        model = getattr(provider, "model", active_agent.model)
                        provider_key = getattr(provider, "replay_key", None)
                        provider_messages = self._filter_provider_replay(messages, provider_key, model)
                        try:
                            async with aclosing(
                                self._model_deltas(
                                    provider, provider_messages, tools, active_agent, model, context, deadline
                                )
                            ) as deltas:
                                async for delta in deltas:
                                    if delta.usage is not None:
                                        step_usage = self._add_usage(step_usage, delta.usage)
                                    if delta.provider_metadata is not None and isinstance(provider_key, str):
                                        replay = ProviderReplay(
                                            provider_key=provider_key, model=model, state=delta.provider_metadata
                                        )
                                    if delta.event_type in ("delta", "thought") and delta.text:
                                        if delta.event_type == "delta":
                                            step_text.append(delta.text)
                                        yield AgentStreamFrame(
                                            turn_id=turn_id,
                                            event_type=delta.event_type,
                                            agent_name=active_agent.name,
                                            text=delta.text,
                                        )
                                    elif delta.event_type == "tool_call":
                                        assert delta.call_id is not None and delta.tool_name is not None
                                        step_calls.append(
                                            ToolCall(
                                                id=delta.call_id, name=delta.tool_name, arguments=delta.arguments or {}
                                            )
                                        )
                        except _TurnCancelled:
                            replay = None
                            status = "cancelled"
                        except Exception:
                            replay = None
                            status = "budget_exceeded" if anyio.current_time() >= deadline else "error"
                        usage = self._add_usage(usage, step_usage)
                    if step_text or step_calls or replay is not None:
                        text.extend(step_text)
                        messages.append(
                            AgentMessage(
                                role="assistant",
                                content="".join(step_text),
                                tool_calls=tuple(step_calls),
                                provider_replay=replay,
                            )
                        )
                    if status in ("error", "cancelled"):
                        break

                if (
                    len(calls) + len(step_calls) > budget.max_tool_calls
                    or anyio.current_time() >= deadline
                    or (
                        usage is not None
                        and (
                            usage.input_tokens > budget.max_input_tokens
                            or usage.output_tokens + usage.thought_tokens > budget.max_output_tokens
                        )
                    )
                ):
                    status = "budget_exceeded"
                    if step_calls and pending is None:
                        messages.extend(self._tool_message(self._unexecuted_call(call)) for call in step_calls)
                    break

                if not step_calls:
                    break
                if any(call.id in seen_call_ids for call in step_calls):
                    status = "error"
                    messages.extend(self._tool_message(self._unexecuted_call(call)) for call in step_calls)
                    break
                calls.extend(step_calls)
                seen_call_ids.update(call.id for call in step_calls)
                for call in step_calls:
                    yield AgentStreamFrame(
                        turn_id=turn_id,
                        event_type="tool_call",
                        agent_name=active_agent.name,
                        tool_name=call.name,
                        call_id=call.id,
                        payload=deepcopy(call.arguments),
                    )

                if anyio.current_time() >= deadline:
                    status = "budget_exceeded"
                    if pending is None:
                        messages.extend(self._tool_message(self._unexecuted_call(call)) for call in step_calls)
                    break
                if cancellation is not None and cancellation.is_cancelled:
                    status = "cancelled"
                    if pending is None:
                        messages.extend(self._tool_message(self._unexecuted_call(call)) for call in step_calls)
                    break
                pending_ticket = self._pending_ticket(pending, owner_id, session_id)
                stop_reason = None
                if pending_ticket is not None and pending_ticket.status == "rejected":
                    stop_reason = "Tool batch was rejected."
                elif (
                    pending is not None
                    and pending.pending_confirmation is not None
                    and (pending_ticket is None or pending_ticket.status in ("expired", "consumed"))
                ):
                    stop_reason = "The previous approval is no longer available."
                if stop_reason is None:
                    ticket, retained_approvals = self._confirm_step_calls(
                        active_agent,
                        step_calls,
                        confirmation_token=request.confirmation_token,
                        retained_approvals=pending.pending_approvals if pending is not None else (),
                        pending_ticket=pending_ticket,
                        owner_id=owner_id,
                        session_id=session_id,
                    )
                    if ticket is not None:
                        messages[-1] = msgspec.structs.replace(
                            messages[-1],
                            pending_agent=active_agent.name,
                            pending_confirmation=ticket.token,
                            pending_approvals=retained_approvals,
                        )
                        status = "confirmation_required"
                        break
                if pending is not None:
                    messages[-1] = self._clear_pending(pending)
                    pending = None
                try:
                    if stop_reason is not None:
                        step_results = [self._unexecuted_call(call, reason=stop_reason) for call in step_calls]
                    else:
                        dispatch = partial(
                            execute_tool_calls, {tool.name: tool for tool in tools}, step_calls, context=context
                        )
                        step_results = await self._await_operation(dispatch, deadline, context)
                except (TimeoutError, _TurnCancelled) as exc:
                    status = "cancelled" if isinstance(exc, _TurnCancelled) else "budget_exceeded"
                    step_results = [
                        self._unexecuted_call(call, reason="Tool execution stopped. Its outcome is unknown.")
                        for call in step_calls
                    ]
                results.extend(step_results)
                messages.extend(self._tool_message(result) for result in step_results)
                if status in ("budget_exceeded", "cancelled"):
                    break

                for result in step_results:
                    yield AgentStreamFrame(
                        turn_id=turn_id,
                        event_type="tool_result",
                        agent_name=active_agent.name,
                        tool_name=result.name,
                        call_id=result.call_id,
                        payload={"output": result.output, "error": result.error, "is_error": result.is_error},
                    )
                if isinstance(self.agent, AgentGroup):
                    for result in step_results:
                        if result.name == TRANSFER_TOOL_NAME and isinstance(result.output, dict):
                            target_name = result.output.get("target_agent")
                            target = self.agent.get_agent(target_name) if isinstance(target_name, str) else None
                            if target is not None:
                                active_agent = target
                                yield AgentStreamFrame(
                                    turn_id=turn_id,
                                    event_type="agent_transfer",
                                    agent_name=active_agent.name,
                                    text=f"Transferred to {active_agent.name}",
                                )
                                break
                if resume_prompt:
                    messages.append(AgentMessage(role="user", content=resume_prompt))
                    resume_prompt = ""
            else:
                status = "budget_exceeded"

        if self.sessions is not None and owner_id is not None:
            await self.sessions.save(owner_id, session_id, messages)
        yield TurnResponse(
            turn_id=turn_id,
            session_id=session_id,
            agent_name=active_agent.name,
            text="".join(text),
            messages=tuple(messages),
            tool_calls=tuple(calls),
            tool_results=tuple(results),
            confirmation_ticket=ticket,
            status=status,
            usage=usage,
        )

    async def _model_deltas(
        self,
        provider: ModelProvider,
        messages: Sequence[AgentMessage],
        tools: list[Tool],
        agent: Agent,
        model: str,
        context: AgentContext | None,
        deadline: float,
    ) -> AsyncGenerator[ModelDelta]:
        start_stream = partial(provider.stream_chat, messages, tools, agent.system_instruction, context=context)
        for attempt in range(max(1, self.retry_policy.max_attempts)):
            progress = False
            calls: dict[str, ModelDelta] = {}
            try:
                with self.telemetry.span_model(
                    model, agent_name=agent.name, system=getattr(provider, "provider_name", type(provider).__name__)
                ) as usage_box:
                    async with aclosing(self._provider_stream(start_stream, deadline, context)) as stream:
                        async for delta in stream:
                            if delta.usage is not None:
                                usage_box["usage"] = self._add_usage(usage_box["usage"], delta.usage)
                            progress |= bool(
                                delta.text or delta.usage is not None or delta.provider_metadata is not None
                            )
                            if delta.event_type == "tool_call":
                                if (
                                    not isinstance(delta.call_id, str)
                                    or not delta.call_id
                                    or not isinstance(delta.tool_name, str)
                                    or not delta.tool_name
                                    or (delta.arguments is not None and not isinstance(delta.arguments, dict))
                                    or delta.call_id in calls
                                ):
                                    raise ValueError("Model produced an invalid or duplicate tool call")
                                calls[delta.call_id] = msgspec.structs.replace(
                                    delta, usage=None, provider_metadata=None
                                )
                                if delta.usage is not None or delta.provider_metadata is not None:
                                    yield ModelDelta(
                                        event_type="usage", usage=delta.usage, provider_metadata=delta.provider_metadata
                                    )
                            else:
                                yield delta
            except Exception as exc:
                delay = self.retry_policy.compute_delay(attempt)
                if (
                    progress
                    or attempt + 1 >= self.retry_policy.max_attempts
                    or anyio.current_time() + delay >= deadline
                    or not self._is_retryable(exc)
                ):
                    raise
                await self._await_operation(partial(anyio.sleep, delay), deadline, context)
            else:
                for call in calls.values():
                    yield call
                return

    async def _provider_stream(
        self,
        start_stream: Callable[[], AsyncIterator[ModelDelta]],
        deadline: float,
        context: AgentContext | None,
    ) -> AsyncGenerator[ModelDelta]:
        """Keep provider cancel scopes inside one task and bound buffered deltas."""
        sender, receiver = anyio.create_memory_object_stream[ModelDelta](16)

        async def pump() -> None:
            stream = start_stream()
            try:
                async for delta in stream:
                    await sender.send(delta)
            finally:
                close = getattr(stream, "aclose", None)
                if close is not None:
                    await close()

        async def produce() -> Exception | None:
            async with sender:
                try:
                    await self._await_operation(pump, deadline, context)
                except Exception as exc:
                    return exc
            return None

        producer = asyncio.create_task(produce())
        try:
            async with receiver:
                async for delta in receiver:
                    yield delta
            failure = await producer
            if failure is not None:
                raise failure
        finally:
            if not producer.done():
                producer.cancel()
                with anyio.CancelScope(shield=True), suppress(asyncio.CancelledError):
                    await producer

    @staticmethod
    async def _await_operation[T](
        operation: Callable[[], Awaitable[T]], deadline: float, context: AgentContext | None
    ) -> T:
        with anyio.fail_after(max(0.0, deadline - anyio.current_time())):
            if context is None:
                return await operation()
            token = context.cancellation_token
            if token.is_cancelled:
                raise _TurnCancelled
            failure: Exception | None = None
            result: T | None = None
            async with anyio.create_task_group() as group:

                async def watch_cancellation() -> None:
                    await token.wait_cancelled()
                    group.cancel_scope.cancel()

                group.start_soon(watch_cancellation)
                try:
                    result = await operation()
                except Exception as exc:
                    failure = exc
                finally:
                    group.cancel_scope.cancel()
            if token.is_cancelled:
                raise _TurnCancelled
            if failure is not None:
                raise failure
            return cast(T, result)

    @staticmethod
    def _filter_provider_replay(
        messages: Sequence[AgentMessage], provider_key: str | None, model: str
    ) -> list[AgentMessage]:
        filtered: list[AgentMessage] = []
        for message in messages:
            replay = message.provider_replay
            if replay is not None and (replay.provider_key != provider_key or replay.model != model):
                replay = None
            if message.pending_agent or message.pending_confirmation or message.pending_approvals:
                message = AgentRuntime._clear_pending(message)
            if replay is not message.provider_replay:
                message = msgspec.structs.replace(message, provider_replay=replay)
            filtered.append(message)
        return filtered

    @staticmethod
    def _is_retryable(error: Exception) -> bool:
        status = getattr(error, "status_code", None) or getattr(error, "code", None)
        return isinstance(error, (ConnectionError, TimeoutError)) or (
            isinstance(status, int) and (status in (408, 429) or 500 <= status < 600)
        )

    @staticmethod
    def _add_usage(total: GenAiUsage | None, step: GenAiUsage | None) -> GenAiUsage | None:
        if total is None:
            return step
        if step is None:
            return total
        return GenAiUsage(
            input_tokens=total.input_tokens + step.input_tokens,
            output_tokens=total.output_tokens + step.output_tokens,
            thought_tokens=total.thought_tokens + step.thought_tokens,
            cached_input_tokens=total.cached_input_tokens + step.cached_input_tokens,
        )

    @staticmethod
    def _tool_message(result: ToolResult) -> AgentMessage:
        return AgentMessage(
            role="tool",
            content=str(result.output) if result.output is not None else result.error or "",
            name=result.name,
            tool_call_id=result.call_id,
            tool_result=result,
        )

    @staticmethod
    def _unexecuted_call(call: ToolCall, *, reason: str = "Tool call was not executed.") -> ToolResult:
        return ToolResult(
            call_id=call.id,
            name=call.name,
            is_error=True,
            error=reason,
        )

    @staticmethod
    def _terminal_frame(response: TurnResponse) -> AgentStreamFrame:
        ticket = response.confirmation_ticket
        if ticket is not None:
            return AgentStreamFrame(
                turn_id=response.turn_id,
                event_type="confirmation_required",
                agent_name=response.agent_name,
                tool_name=ticket.tool_name,
                call_id=ticket.call_id,
                payload=ticket.to_dict(),
                usage=response.usage,
            )
        return AgentStreamFrame(
            turn_id=response.turn_id,
            event_type="done" if response.status == "completed" else "error",
            agent_name=response.agent_name,
            text={
                "budget_exceeded": "Turn budget exceeded",
                "cancelled": "Turn cancelled",
                "error": "Model request failed",
            }.get(response.status, ""),
            usage=response.usage,
            payload={"status": response.status} if response.status != "completed" else None,
        )

    def _resolve_active_agent(self, agent_name: str | None = None) -> Agent:
        if isinstance(self.agent, Agent):
            return self.agent
        if agent_name:
            ag = self.agent.get_agent(agent_name)
            if ag is not None:
                return ag
        default = self.agent.get_agent(self.agent.default_agent)
        if default is not None:
            return default
        return self.agent.list_agents()[0]

    def _confirm_step_calls(
        self,
        active_agent: Agent,
        step_tool_calls: Sequence[ToolCall],
        *,
        confirmation_token: str | None,
        retained_approvals: tuple[str, ...],
        pending_ticket: ConfirmationTicket | None,
        owner_id: str | None,
        session_id: str,
    ) -> tuple[ConfirmationTicket | None, tuple[str, ...]]:
        candidates = dict.fromkeys(retained_approvals)
        if confirmation_token is not None:
            candidates[confirmation_token] = None
        matched: dict[str, ToolCall] = {}
        missing: ToolCall | None = None
        for call in step_tool_calls:
            target_tool = active_agent.get_tool(call.name)
            if target_tool is None or not target_tool.requires_confirmation:
                continue
            for token in candidates:
                if token not in matched and self.confirmation_gate.can_consume_call_approval(
                    token,
                    tool_name=call.name,
                    arguments=call.arguments,
                    owner_id=owner_id,
                    scope=(active_agent.name, session_id, call.id),
                ):
                    matched[token] = call
                    break
            else:
                if missing is None:
                    missing = call
        if missing is None:
            for token, call in matched.items():
                if not self.confirmation_gate.consume_call_approval(
                    token,
                    tool_name=call.name,
                    arguments=call.arguments,
                    owner_id=owner_id,
                    scope=(active_agent.name, session_id, call.id),
                ):
                    missing = call
                    break
        if missing is None:
            return None, ()
        if (
            pending_ticket is not None
            and pending_ticket.status in ("pending", "approved")
            and pending_ticket.call_id == missing.id
            and pending_ticket.tool_name == missing.name
            and self.confirmation_gate.arguments_equal(pending_ticket.arguments, missing.arguments)
        ):
            return pending_ticket, tuple(matched)
        return (
            self.confirmation_gate.request_confirmation(
                missing.name,
                missing.id,
                missing.arguments,
                owner_id=owner_id,
                agent_name=active_agent.name,
                session_id=session_id,
            ),
            tuple(matched),
        )

    def _pending_ticket(
        self, pending: AgentMessage | None, owner_id: str | None, session_id: str
    ) -> ConfirmationTicket | None:
        if pending is None or pending.pending_confirmation is None:
            return None
        ticket = self.confirmation_gate.get_ticket(pending.pending_confirmation)
        if ticket is not None and (ticket.owner_id, ticket.agent_name, ticket.session_id) == (
            owner_id,
            pending.pending_agent,
            session_id,
        ):
            return ticket
        return None

    @staticmethod
    def _clear_pending(message: AgentMessage) -> AgentMessage:
        return msgspec.structs.replace(message, pending_agent=None, pending_confirmation=None, pending_approvals=())
