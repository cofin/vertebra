"""Multi-turn AgentRuntime, ModelProvider protocols, and turn streaming frames.

This module provides the core execution harness for autonomous agents and agent groups,
managing model generation, parallel tool execution, retry backoff, and human-in-the-loop gates.
"""

import asyncio
import inspect
import logging
import math
import random
import secrets
import time
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import AsyncExitStack, suppress
from copy import deepcopy
from functools import lru_cache, partial
from typing import Any, Final, Literal, Protocol, cast, runtime_checkable

import anyio
import msgspec

from vertebra.agent import confirmation as _confirmation
from vertebra.agent.agents import (
    TRANSFER_TOOL_NAME,
    Agent,
    AgentGroup,
    AgentMessage,
    ProviderReplay,
    bind_active_provider,
    build_finish_task_tool,
    validate_schema_payload,
)
from vertebra.agent.core.awaitables import maybe_await
from vertebra.agent.core.context import AgentContext, CancellationToken
from vertebra.agent.core.guards import TurnBudget
from vertebra.agent.core.schema import Tool, ToolArgumentError, ToolCall, ToolResult, execute_tool_calls
from vertebra.agent.core.sse import SseFrame
from vertebra.agent.core.validation import (
    require_non_negative_finite,
    require_positive_int,
)
from vertebra.agent.hooks import (
    HookContext,
    ModelCallRequest,
    ModelCallResponse,
    RuntimeHook,
)
from vertebra.agent.providers.types import ServiceTier
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import encode_json

__all__ = [
    "GENERATION_OPTIONS_CONTEXT_KEY",
    "AgentRuntime",
    "AgentStreamFrame",
    "BatchedModelProvider",
    "GenerationOptions",
    "ModelDelta",
    "ModelProvider",
    "RetryPolicy",
    "ToolApprovalHandler",
    "TurnRequest",
    "TurnResponse",
]

GENERATION_OPTIONS_CONTEXT_KEY: Final = "agent.generation_options"
"""Metadata key on ``AgentContext.metadata`` holding per-turn ``GenerationOptions``."""

type ToolApprovalHandler = Callable[
    [_confirmation.ConfirmationTicket, Tool, ToolCall],
    Awaitable[Literal["approve", "reject", "cancel"]],
]


class ModelDelta(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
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
    """Opaque state for replay to the originating provider."""
    response_model: str | None = None
    """Model identifier resolved by the provider."""
    finish_reason: str | None = None
    """Provider terminal reason or status."""
    cost_usd: float | None = None
    """Cost reported by the provider in USD."""
    raw_started: bool = False
    """The provider stream received its first upstream chunk."""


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


@runtime_checkable
class BatchedModelProvider(Protocol):
    """Protocol for providers that deliver every ready delta per wake."""

    def stream_chat_batches(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[Sequence[ModelDelta]]:
        """Stream batches holding every delta that is ready at each wake, in upstream order."""
        ...


class AgentStreamFrame(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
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
        "workflow_progress",
        "request_input",
        "screening_flush",
        "screening_replaced",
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

    def __post_init__(self) -> None:
        """Validate positive attempt count, non-negative finite delays, and jitter ratio."""
        require_positive_int(self.max_attempts, "RetryPolicy.max_attempts")
        require_non_negative_finite(self.base_delay_seconds, "RetryPolicy.base_delay_seconds")
        require_non_negative_finite(self.max_delay_seconds, "RetryPolicy.max_delay_seconds")
        if (
            isinstance(self.jitter_ratio, bool)
            or not math.isfinite(self.jitter_ratio)
            or not (0.0 <= self.jitter_ratio <= 1.0)
        ):
            raise ValueError("RetryPolicy.jitter_ratio must be a finite number between 0.0 and 1.0")

    def compute_delay(self, attempt: int) -> float:
        """Compute delay in seconds for the given zero-indexed retry attempt."""
        delay = min(self.max_delay_seconds, self.base_delay_seconds * (2**attempt))
        jitter = delay * self.jitter_ratio
        return float(max(0.0, delay + random.uniform(-jitter, jitter)))


@runtime_checkable
class _AsyncClosable(Protocol):
    """Protocol for providers or hooks exposing an asynchronous ``aclose`` lifecycle method."""

    def aclose(self) -> Awaitable[None]:
        """Release resources asynchronously."""
        ...


@runtime_checkable
class _SyncClosable(Protocol):
    """Protocol for providers or hooks exposing a synchronous ``close`` lifecycle method."""

    def close(self) -> None:
        """Release resources synchronously."""
        ...


class GenerationOptions(msgspec.Struct, frozen=True, kw_only=True, omit_defaults=True):
    """Validated per-turn sampling and output generation controls."""

    temperature: float | None = None
    """Sampling temperature as a non-negative finite float."""
    top_p: float | None = None
    """Nucleus sampling probability mass in the half-open interval ``(0.0, 1.0]``."""
    top_k: int | None = None
    """Top-k sampling candidate pool size as a positive integer."""
    max_tokens: int | None = None
    """Maximum number of output tokens to generate as a positive integer."""
    stop_sequences: tuple[str, ...] | None = None
    """Tuple of non-empty stop sequences terminating model generation."""
    seed: int | None = None
    """Optional deterministic sampling seed."""
    output_schema: dict[str, Any] | None = None
    """Optional JSON Schema dictionary constraining structured model output."""
    service_tier: ServiceTier | None = None
    """Optional provider service tier selection."""
    tool_choice: Literal["auto", "none", "required"] | str | None = None
    """Optional tool selection policy or explicit tool name."""
    prompt_cache_key: str | None = None
    """Optional provider prompt cache key."""
    extra: dict[str, Any] = msgspec.field(default_factory=dict)
    """Provider-specific extension parameters."""

    def __post_init__(self) -> None:
        """Validate optional sampling bounds and non-empty stop sequences."""
        if self.temperature is not None:
            require_non_negative_finite(self.temperature, "GenerationOptions.temperature")
        if self.max_tokens is not None:
            require_positive_int(self.max_tokens, "GenerationOptions.max_tokens")
        if self.top_p is not None and (
            isinstance(self.top_p, bool) or not math.isfinite(self.top_p) or not (0.0 < self.top_p <= 1.0)
        ):
            raise ValueError("GenerationOptions.top_p must be a finite number in (0.0, 1.0]")
        if self.top_k is not None:
            require_positive_int(self.top_k, "GenerationOptions.top_k")
        if self.stop_sequences is not None and any(not seq for seq in self.stop_sequences):
            raise ValueError("GenerationOptions.stop_sequences must contain only non-empty strings")

    @staticmethod
    def schema_from(struct_type: type[msgspec.Struct]) -> dict[str, Any]:
        """Derive a JSON Schema dictionary from a ``msgspec.Struct`` type."""
        return msgspec.json.schema(struct_type)


class TurnRequest(msgspec.Struct, frozen=True, kw_only=True):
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
    dynamic_context: dict[str, Any] | None = None
    """Optional dynamic context mapping forwarded only when explicitly enabled."""
    generation_options: GenerationOptions | None = None
    """Optional per-turn generation controls passed to model providers."""
    service_tier: ServiceTier | None = None
    """Optional per-turn service tier override forwarded to capable providers."""

    @property
    def effective_prompt(self) -> str:
        """Return the user message text from prompt or message alias."""
        return self.message if self.message is not None else self.prompt

    @property
    def effective_messages(self) -> tuple[AgentMessage, ...]:
        """Return the transcript history from history or messages."""
        return self.history or self.messages


class TurnResponse(msgspec.Struct, frozen=True, kw_only=True):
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
    confirmation_ticket: _confirmation.ConfirmationTicket | None = None
    """Pending confirmation ticket when `status` is `"confirmation_required"`."""
    status: Literal["completed", "confirmation_required", "budget_exceeded", "cancelled", "error"] = "completed"
    """Terminal or paused outcome status of the turn."""
    usage: GenAiUsage | None = None
    """Aggregated input, output, thought, and cached token usage across all steps."""
    cost_usd: float | None = None
    """Total reported or estimated cost of the turn, when every model step is priced."""

    @property
    def response(self) -> str:
        """Alias returning generated response text."""
        return self.text

    @property
    def confirmation_token(self) -> str | None:
        """Return the pending confirmation token if paused on gate."""
        return self.confirmation_ticket.token if self.confirmation_ticket is not None else None


class AgentRuntime:
    """Multi-turn execution runtime with parallel tools, confirmation gates, and retry backoff."""

    def __init__(
        self,
        agent: Agent | AgentGroup | None = None,
        model_provider: ModelProvider | BatchedModelProvider | None = None,
        confirmation_gate: _confirmation.ConfirmationGate | None = None,
        retry_policy: RetryPolicy | None = None,
        default_budget: TurnBudget | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
        compaction_hook: Callable[[list[AgentMessage]], Sequence[AgentMessage]] | None = None,
        *,
        default_agent: Agent | None = None,
        agent_group: AgentGroup | None = None,
        model_providers: Mapping[str, ModelProvider | BatchedModelProvider] | None = None,
        hooks: Sequence[RuntimeHook] = (),
    ) -> None:
        target_agent = agent or agent_group or default_agent or Agent(name="default_agent")
        self.agent = target_agent
        self.model_provider = model_provider
        self.model_providers = dict(model_providers or {})
        self.confirmation_gate = (
            confirmation_gate if confirmation_gate is not None else _confirmation.ConfirmationGate()
        )
        self.retry_policy = retry_policy if retry_policy is not None else RetryPolicy()
        self.default_budget = default_budget if default_budget is not None else TurnBudget()
        self.telemetry = telemetry if telemetry is not None else AgentTelemetryRecorder()
        self.compaction_hook = compaction_hook
        self.hooks: tuple[RuntimeHook, ...] = tuple(hooks)
        self._closed = False

    async def aclose(self) -> None:
        """Close each unique managed model provider and hook once and remain idempotent on repeat calls."""
        if self._closed:
            return
        self._closed = True
        seen: set[int] = set()
        unique_closables: list[_AsyncClosable | _SyncClosable] = []
        for resource in (self.model_provider, *self.model_providers.values(), *self.hooks):
            if resource is None:
                continue
            resource_id = id(resource)
            if resource_id in seen:
                continue
            seen.add(resource_id)
            if isinstance(resource, (_AsyncClosable, _SyncClosable)):
                unique_closables.append(resource)
        async with AsyncExitStack() as stack:
            for closable in reversed(unique_closables):
                if isinstance(closable, _AsyncClosable):
                    stack.push_async_callback(closable.aclose)
                else:
                    stack.callback(closable.close)

    async def run_turn(
        self,
        request: TurnRequest,
        *,
        context: AgentContext | None = None,
        extra_tools: Sequence[Tool] = (),
        approval_handler: ToolApprovalHandler | None = None,
    ) -> TurnResponse:
        """Run a conversation turn to completion or until a confirmation is required."""
        return await self._run_turn(
            request,
            context,
            None,
            streaming=False,
            extra_tools=tuple(extra_tools),
            approval_handler=approval_handler,
        )

    async def stream_turn(
        self,
        request: TurnRequest,
        *,
        context: AgentContext | None = None,
        on_complete: Callable[[TurnResponse], Awaitable[None]] | None = None,
        extra_tools: Sequence[Tool] = (),
        approval_handler: ToolApprovalHandler | None = None,
    ) -> AsyncGenerator[AgentStreamFrame]:
        """Stream a turn and await persistence before emitting its terminal frame."""
        relay = _TurnRelay()
        resolved_context = context or AgentContext.current()
        initial_ctx = self._build_hook_context(request, resolved_context, streaming=True)
        ctx_box: list[HookContext] = [initial_ctx]
        state_holder: list[_TurnState] = []
        completed_called = False

        async def produce() -> TurnResponse:
            try:
                return await self._run_turn(
                    request,
                    resolved_context,
                    relay,
                    streaming=True,
                    extra_tools=tuple(extra_tools),
                    approval_handler=approval_handler,
                    hook_ctx=initial_ctx,
                    ctx_box=ctx_box,
                    state_holder=state_holder,
                )
            finally:
                relay.close()

        producer = asyncio.create_task(produce())
        try:
            while frames := await relay.take():
                for frame in frames:
                    for emitted in await self._apply_on_event(frame, ctx_box[0]):
                        yield emitted
            response = await producer
            if on_complete is not None:
                completed_called = True
                await on_complete(response)
            for emitted in await self._apply_on_event(self._terminal_frame(response), ctx_box[0]):
                yield emitted
        finally:
            if not producer.done():
                producer.cancel()
            with anyio.CancelScope(shield=True):
                if not producer.done():
                    with suppress(asyncio.CancelledError):
                        await producer
                elif not producer.cancelled():
                    producer.exception()
                if not completed_called and on_complete is not None and state_holder:
                    state = state_holder[0]
                    if producer.cancelled() or state.status == "cancelled":
                        state.status = "cancelled"
                        self._seal_dangling_tool_calls(state)
                        cancelled_response = await self._run_after_run_hooks(
                            self._finish_turn(state),
                            ctx_box[0],
                        )
                        completed_called = True
                        await on_complete(cancelled_response)

    async def _run_turn(
        self,
        request: TurnRequest,
        context: AgentContext | None,
        relay: "_TurnRelay | None",
        *,
        streaming: bool = False,
        extra_tools: tuple[Tool, ...] = (),
        approval_handler: ToolApprovalHandler | None = None,
        hook_ctx: HookContext | None = None,
        ctx_box: list[HookContext] | None = None,
        state_holder: list["_TurnState"] | None = None,
    ) -> TurnResponse:
        resolved_context = context or AgentContext.current()
        active_ctx = hook_ctx or self._build_hook_context(request, resolved_context, streaming=streaming)
        if ctx_box is not None:
            ctx_box[0] = active_ctx
        state: _TurnState | None = None
        try:
            for hook in self.hooks:
                updated_request = await maybe_await(hook.before_run(request, active_ctx))
                if updated_request is not None:
                    request = updated_request
            state = self._start_turn(
                request,
                resolved_context,
                relay,
                extra_tools=extra_tools,
                approval_handler=approval_handler,
                hook_ctx=active_ctx,
                ctx_box=ctx_box,
            )
            if state_holder is not None:
                state_holder.append(state)
            turn_outcome: dict[str, str] = {}
            with self.telemetry.span_turn(
                state.active_agent.name, state.session_id, state.turn_id, outcome=turn_outcome
            ):
                for step_index in range(state.budget.max_steps):
                    state.update_hook_context(step_index=step_index, agent_name=state.active_agent.name)
                    if state.cancellation is not None and state.cancellation.is_cancelled:
                        state.status = "cancelled"
                        break
                    if state.pending is not None and state.pending.pending_agent != state.active_agent.name:
                        state.status = "error"
                        break
                    if anyio.current_time() >= state.deadline:
                        state.status = "budget_exceeded"
                        break
                    if isinstance(self.agent, AgentGroup):
                        tools = list(self.agent.get_agent_tools(state.active_agent.name))
                    elif state.active_agent.mode == "task":
                        tools = [*state.active_agent.list_tools(), build_finish_task_tool(state.active_agent)]
                    else:
                        tools = state.active_agent.list_tools()
                    if state.extra_tools:
                        existing_names = {tool.name for tool in tools}
                        tools.extend(tool for tool in state.extra_tools if tool.name not in existing_names)

                    step_provider = self.model_providers.get(state.active_agent.name, self.model_provider)
                    with bind_active_provider(step_provider):
                        if state.pending is not None:
                            step_calls = list(state.pending.tool_calls)
                        else:
                            step_calls = await self._model_step(state, tools)
                            if state.status in ("error", "cancelled"):
                                break

                        if self._budget_exceeded(state, step_calls):
                            state.status = "budget_exceeded"
                            if step_calls and state.pending is None:
                                state.messages.extend(
                                    self._tool_message(self._unexecuted_call(call)) for call in step_calls
                                )
                            break

                        if not step_calls:
                            break
                        if not await self._execute_step_calls(state, tools, step_calls):
                            break
                        if state.active_agent.mode == "single_turn":
                            break
                else:
                    state.status = "budget_exceeded"
                if state.status == "cancelled":
                    self._seal_dangling_tool_calls(state)
                turn_outcome["status"] = state.status

            response = self._finish_turn(state)
            return await self._run_after_run_hooks(response, state.hook_ctx)
        except asyncio.CancelledError:
            if state is not None:
                state.status = "cancelled"
                self._seal_dangling_tool_calls(state)
            raise
        except Exception as exc:
            recovery_ctx = state.hook_ctx if state is not None else active_ctx
            for hook in self.hooks:
                recovered = await maybe_await(hook.on_run_error(exc, recovery_ctx))
                if recovered is not None:
                    return recovered
            raise

    def _build_hook_context(
        self,
        request: TurnRequest,
        context: AgentContext | None,
        *,
        streaming: bool,
    ) -> HookContext:
        turn_id = request.turn_id or f"turn-{secrets.token_hex(6)}"
        session_id = request.session_id or f"sess-{secrets.token_hex(6)}"
        active_agent = self._resolve_active_agent(request.agent_name)
        return HookContext(
            turn_id=turn_id,
            session_id=session_id,
            agent_name=active_agent.name,
            streaming=streaming,
            agent_context=context,
        )

    async def _run_after_run_hooks(self, response: TurnResponse, hook_ctx: HookContext) -> TurnResponse:
        for hook in self.hooks:
            updated = await maybe_await(hook.after_run(response, hook_ctx))
            if updated is not None:
                response = updated
        return response

    async def _apply_on_event(
        self,
        frame: AgentStreamFrame,
        hook_ctx: HookContext,
    ) -> tuple[AgentStreamFrame, ...]:
        if not self.hooks:
            return (frame,)
        frames: list[AgentStreamFrame] = [frame]
        for hook in self.hooks:
            next_frames: list[AgentStreamFrame] = []
            for item in frames:
                outcome = await maybe_await(hook.on_event(item, hook_ctx))
                if outcome is None:
                    next_frames.append(item)
                elif isinstance(outcome, AgentStreamFrame):
                    next_frames.append(outcome)
                else:
                    next_frames.extend(outcome)
            frames = next_frames
            if not frames:
                return ()
        return tuple(frames)

    def _start_turn(
        self,
        request: TurnRequest,
        context: AgentContext | None,
        relay: "_TurnRelay | None",
        *,
        extra_tools: tuple[Tool, ...] = (),
        approval_handler: ToolApprovalHandler | None = None,
        hook_ctx: HookContext | None = None,
        ctx_box: list[HookContext] | None = None,
    ) -> "_TurnState":
        resolved_context = context or AgentContext.current()
        cancellation = resolved_context.cancellation_token if resolved_context is not None else None
        turn_id = (
            request.turn_id or (hook_ctx.turn_id if hook_ctx is not None else None) or f"turn-{secrets.token_hex(6)}"
        )
        session_id = (
            request.session_id
            or (hook_ctx.session_id if hook_ctx is not None else None)
            or f"sess-{secrets.token_hex(6)}"
        )
        budget = request.budget or self.default_budget
        deadline = anyio.current_time() + budget.timeout_seconds
        active_agent = self._resolve_active_agent(request.agent_name)
        messages = list(request.effective_messages)
        prompt = request.effective_prompt
        owner_id = resolved_context.identity.owner_key() if resolved_context is not None else None
        pending = messages[-1] if messages and messages[-1].pending_agent else None
        resume_prompt = prompt if pending is not None else ""
        if pending is not None:
            active_agent = self._resolve_active_agent(pending.pending_agent)
        elif prompt:
            messages.append(AgentMessage(role="user", content=prompt))
        resolved_hook_ctx = (
            msgspec.structs.replace(
                hook_ctx,
                turn_id=turn_id,
                session_id=session_id,
                agent_name=active_agent.name,
                agent_context=resolved_context,
            )
            if hook_ctx is not None
            else HookContext(
                turn_id=turn_id,
                session_id=session_id,
                agent_name=active_agent.name,
                streaming=relay is not None,
                agent_context=resolved_context,
            )
        )
        if pending is not None and pending.metadata:
            for key, value in pending.metadata.items():
                resolved_hook_ctx.state[key] = dict(value) if isinstance(value, Mapping) else value
        if ctx_box is not None:
            ctx_box[0] = resolved_hook_ctx
        return _TurnState(
            turn_id=turn_id,
            session_id=session_id,
            budget=budget,
            deadline=deadline,
            active_agent=active_agent,
            messages=messages,
            context=resolved_context,
            cancellation=cancellation,
            owner_id=owner_id,
            pending=pending,
            resume_prompt=resume_prompt,
            confirmation_token=request.confirmation_token,
            relay=relay,
            extra_tools=extra_tools,
            approval_handler=approval_handler,
            generation_options=request.generation_options,
            service_tier=request.service_tier,
            dynamic_context=request.dynamic_context,
            hook_ctx=resolved_hook_ctx,
            ctx_box=ctx_box,
        )

    async def _model_step(self, state: "_TurnState", tools: list[Tool]) -> list[ToolCall]:
        if self.compaction_hook is not None:
            state.messages = list(self.compaction_hook(state.messages))
        provider = self.model_providers.get(state.active_agent.name, self.model_provider)
        state.step_text = []
        state.replay = None
        step_calls: list[ToolCall] = []
        if provider is not None:
            provider_model = getattr(provider, "model", None)
            state.model = (
                provider_model if isinstance(provider_model, str) and provider_model else state.active_agent.model
            )
            state.provider_key = getattr(provider, "replay_key", None)
            state.active_provider = provider
            provider_messages = self._filter_provider_replay(state.messages, state.provider_key, state.model)
            resolved_tier: ServiceTier | None = state.service_tier
            if resolved_tier is None and state.generation_options is not None:
                resolved_tier = state.generation_options.service_tier
            model_request = ModelCallRequest(
                messages=tuple(provider_messages),
                tools=tuple(tools),
                system_instruction=state.active_agent.system_instruction,
                generation_options=state.generation_options,
                service_tier=resolved_tier,
                dynamic_context=state.dynamic_context,
            )
            for hook in self.hooks:
                updated_request = await maybe_await(hook.before_model(model_request, state.hook_ctx))
                if updated_request is not None:
                    model_request = updated_request

            observation: dict[str, Any] = {}
            recovered_response: ModelCallResponse | None = None
            while True:
                state.step_text = []
                state.replay = None
                step_calls = []
                observation = {}
                validation_error: ToolArgumentError | None = None
                try:
                    with self.telemetry.span_model(
                        state.model,
                        agent_name=state.active_agent.name,
                        system=getattr(provider, "provider_name", type(provider).__name__),
                        operation=getattr(provider, "operation", "chat"),
                        streaming=True,
                    ) as observation:
                        effective_generation = model_request.generation_options
                        effective_tier = model_request.service_tier or (
                            effective_generation.service_tier if effective_generation is not None else None
                        )
                        for delta in await self._consume_model(
                            provider,
                            model_request.messages,
                            list(model_request.tools),
                            model_request.system_instruction,
                            state.context,
                            state.deadline,
                            observation,
                            state.on_delta,
                            state.relay,
                            generation_options=effective_generation,
                            service_tier=effective_tier,
                            session_id=state.session_id,
                            turn_id=state.turn_id,
                        ):
                            assert delta.call_id is not None and delta.tool_name is not None
                            step_calls.append(
                                ToolCall(
                                    id=delta.call_id,
                                    name=delta.tool_name,
                                    arguments=delta.arguments or {},
                                )
                            )
                        if state.active_agent.mode == "single_turn" and state.active_agent.output_schema is not None:
                            try:
                                validate_schema_payload(
                                    "".join(state.step_text),
                                    state.active_agent.output_schema,
                                    param_name=state.active_agent.name,
                                )
                            except ToolArgumentError as exc:
                                validation_error = exc
                                raise ValueError(str(exc)) from exc
                    break
                except _TurnCancelled:
                    state.replay = None
                    state.status = "cancelled"
                    break
                except Exception as exc:
                    recovery: ModelCallResponse | ModelCallRequest | None = None
                    for hook in self.hooks:
                        candidate = await maybe_await(hook.on_model_error(exc, model_request, state.hook_ctx))
                        if candidate is not None:
                            recovery = candidate
                            break
                    if isinstance(recovery, ModelCallRequest):
                        state.usage = self._add_usage(state.usage, observation.get("usage"))
                        state.model_costs.append(observation.get("resolved_cost_usd"))
                        model_request = recovery
                        continue
                    if isinstance(recovery, ModelCallResponse):
                        recovered_response = recovery
                        break
                    if validation_error is not None:
                        state.usage = self._add_usage(state.usage, observation.get("usage"))
                        state.model_costs.append(observation.get("resolved_cost_usd"))
                        raise validation_error from None
                    _LOGGER.exception("Model provider step failed during turn %s", state.turn_id)
                    state.replay = None
                    state.status = "budget_exceeded" if anyio.current_time() >= state.deadline else "error"
                    break

            provider_model = getattr(provider, "model", None)
            if isinstance(provider_model, str) and provider_model:
                state.model = provider_model
            state.provider_key = getattr(provider, "replay_key", None)
            state.active_provider = None

            if recovered_response is not None:
                step_calls = list(recovered_response.tool_calls)
                state.step_text = [recovered_response.text] if recovered_response.text else []
                if recovered_response.usage is not None:
                    observation["usage"] = recovered_response.usage
                if recovered_response.finish_reason is not None:
                    observation["finish_reason"] = recovered_response.finish_reason
                if recovered_response.provider_metadata is not None and isinstance(state.provider_key, str):
                    state.replay = ProviderReplay(
                        provider_key=state.provider_key,
                        model=state.model,
                        state=recovered_response.provider_metadata,
                    )
                if state.relay is not None and recovered_response.text:
                    state.relay.push(
                        AgentStreamFrame(
                            turn_id=state.turn_id,
                            event_type="delta",
                            agent_name=state.active_agent.name,
                            text=recovered_response.text,
                        )
                    )

            state.usage = self._add_usage(state.usage, observation.get("usage"))
            state.model_costs.append(observation.get("resolved_cost_usd"))

            if state.status not in ("error", "cancelled") and self.hooks:
                model_response = ModelCallResponse(
                    text="".join(state.step_text),
                    tool_calls=tuple(step_calls),
                    usage=observation.get("usage"),
                    finish_reason=observation.get("finish_reason"),
                    provider_metadata=state.replay.state if state.replay is not None else None,
                )
                for hook in self.hooks:
                    updated_response = await maybe_await(hook.after_model(model_response, state.hook_ctx))
                    if updated_response is not None:
                        model_response = updated_response
                step_calls = list(model_response.tool_calls)
                state.step_text = [model_response.text] if model_response.text else []
                if model_response.provider_metadata is not None and isinstance(state.provider_key, str):
                    state.replay = ProviderReplay(
                        provider_key=state.provider_key,
                        model=state.model,
                        state=model_response.provider_metadata,
                    )

        if state.step_text or step_calls or state.replay is not None:
            assistant_metadata: dict[str, Any] = {}
            mac_keys = {getattr(hook, "metadata_key", None) for hook in self.hooks}
            mac_keys.add("tool_call_macs")
            for key in mac_keys:
                if isinstance(key, str) and key in state.hook_ctx.state:
                    raw_val = state.hook_ctx.state[key]
                    if isinstance(raw_val, Mapping):
                        assistant_metadata[key] = dict(raw_val)
            state.text.extend(state.step_text)
            state.messages.append(
                AgentMessage(
                    role="assistant",
                    content="".join(state.step_text),
                    tool_calls=tuple(step_calls),
                    metadata=assistant_metadata,
                    provider_replay=state.replay,
                )
            )
        return step_calls

    async def _execute_step_calls(
        self,
        state: "_TurnState",
        tools: list[Tool],
        step_calls: list[ToolCall],
    ) -> bool:
        if any(call.id in state.seen_call_ids for call in step_calls):
            state.status = "error"
            state.messages.extend(self._tool_message(self._unexecuted_call(call)) for call in step_calls)
            return False

        tools_by_name = {tool.name: tool for tool in tools}
        effective_calls: list[ToolCall] = []
        pre_results: dict[int, ToolResult] = {}
        forced_confirm_ids: set[str] = set()
        confirm_reasons: dict[str, str] = {}

        for index, raw_call in enumerate(step_calls):
            current_call = raw_call
            target_tool = tools_by_name.get(current_call.name)
            hook_result: ToolResult | None = None
            for hook in self.hooks:
                outcome = await maybe_await(hook.before_tool(current_call, target_tool, state.hook_ctx))
                if outcome is None:
                    continue
                if isinstance(outcome, ToolCall):
                    current_call = outcome
                    target_tool = tools_by_name.get(current_call.name)
                    continue
                if outcome.call is not None:
                    current_call = outcome.call
                    target_tool = tools_by_name.get(current_call.name)
                if outcome.action == "allow":
                    continue
                if outcome.action == "confirm":
                    forced_confirm_ids.add(current_call.id)
                    if outcome.reason:
                        confirm_reasons[current_call.id] = outcome.reason
                    continue
                if outcome.action == "block":
                    hook_result = ToolResult(
                        call_id=current_call.id,
                        name=current_call.name,
                        is_error=True,
                        error=outcome.reason or "Tool call blocked by hook.",
                    )
                    break
                if outcome.action == "replace":
                    hook_result = (
                        outcome.result
                        if outcome.result is not None
                        else ToolResult(
                            call_id=current_call.id,
                            name=current_call.name,
                            output=outcome.reason or None,
                        )
                    )
                    break
            effective_calls.append(current_call)
            if hook_result is not None:
                pre_results[index] = hook_result

        state.calls.extend(effective_calls)
        state.seen_call_ids.update(call.id for call in effective_calls)
        await self._emit_tool_calls(state, effective_calls)

        if anyio.current_time() >= state.deadline:
            state.status = "budget_exceeded"
            if state.pending is None:
                state.messages.extend(self._tool_message(self._unexecuted_call(call)) for call in effective_calls)
            return False
        if state.cancellation is not None and state.cancellation.is_cancelled:
            state.status = "cancelled"
            if state.pending is None:
                state.messages.extend(self._tool_message(self._unexecuted_call(call)) for call in effective_calls)
            return False

        executable_indices = [idx for idx in range(len(effective_calls)) if idx not in pre_results]
        executable_calls = [effective_calls[idx] for idx in executable_indices]

        stop_reason: str | None = None
        if executable_calls:
            stop_reason = await self._authorize_step_calls(
                state,
                tools,
                executable_calls,
                forced_confirm_ids=forced_confirm_ids,
                confirm_reasons=confirm_reasons,
            )
            if state.status in ("confirmation_required", "cancelled", "budget_exceeded"):
                if state.status != "confirmation_required":
                    unexecuted = [
                        self._unexecuted_call(call, reason=stop_reason or "Tool call was not executed.")
                        for call in executable_calls
                    ]
                    state.results.extend(unexecuted)
                    state.messages.extend(self._tool_message(result) for result in unexecuted)
                return False

        if state.pending is not None:
            state.messages[-1] = self._clear_pending(state.pending)
            state.pending = None

        exec_results: list[ToolResult] = []
        if executable_calls:
            try:
                if stop_reason is not None:
                    exec_results = [self._unexecuted_call(call, reason=stop_reason) for call in executable_calls]
                else:
                    dispatch = partial(
                        execute_tool_calls,
                        tools_by_name,
                        executable_calls,
                        context=state.context,
                        span_for_call=partial(self.telemetry.span_tool, agent_name=state.active_agent.name),
                    )
                    exec_results = await self._await_operation(dispatch, state.deadline, state.context)
            except (TimeoutError, _TurnCancelled) as exc:
                state.status = "cancelled" if isinstance(exc, _TurnCancelled) else "budget_exceeded"
                exec_results = [
                    self._unexecuted_call(call, reason="Tool execution stopped. Its outcome is unknown.")
                    for call in executable_calls
                ]
            except Exception as exc:
                if not self.hooks:
                    raise
                recovered_results: list[ToolResult] = []
                for call in executable_calls:
                    recovered: ToolResult | None = None
                    for hook in self.hooks:
                        candidate = await maybe_await(hook.on_tool_error(call, exc, state.hook_ctx))
                        if candidate is not None:
                            recovered = candidate
                            break
                    if recovered is None:
                        raise
                    recovered_results.append(recovered)
                exec_results = recovered_results

            if state.status not in ("budget_exceeded", "cancelled") and self.hooks:
                for pos, call in enumerate(executable_calls):
                    current_result = exec_results[pos]
                    for hook in self.hooks:
                        updated_result = await maybe_await(hook.after_tool(call, current_result, state.hook_ctx))
                        if updated_result is not None:
                            current_result = updated_result
                    exec_results[pos] = current_result

        exec_iter = iter(exec_results)
        step_results = [
            pre_results[idx] if idx in pre_results else next(exec_iter) for idx in range(len(effective_calls))
        ]
        state.results.extend(step_results)
        state.messages.extend(self._tool_message(result) for result in step_results)
        if state.status in ("budget_exceeded", "cancelled"):
            return False

        await self._emit_tool_results(state, step_results)
        self._apply_agent_transfer(state, step_results)
        had_resume_prompt = bool(state.resume_prompt)
        if state.resume_prompt:
            state.messages.append(AgentMessage(role="user", content=state.resume_prompt))
            state.resume_prompt = ""

        if (
            not had_resume_prompt
            and step_results
            and all(result.skip_summarization and not result.is_error for result in step_results)
        ):
            summary_parts = [text for result in step_results if (text := self._format_tool_output_text(result.output))]
            combined = "\n".join(summary_parts)
            if combined:
                state.text.append(combined)
                if state.relay is not None:
                    state.relay.push(
                        AgentStreamFrame(
                            turn_id=state.turn_id,
                            event_type="delta",
                            agent_name=state.active_agent.name,
                            text=combined,
                        )
                    )
            return False
        return True

    async def _authorize_step_calls(
        self,
        state: "_TurnState",
        tools: Sequence[Tool],
        step_calls: list[ToolCall],
        *,
        forced_confirm_ids: Collection[str] = (),
        confirm_reasons: Mapping[str, str] | None = None,
    ) -> str | None:
        tools_by_name = {tool.name: tool for tool in tools}
        calls_by_id = {call.id: call for call in step_calls}
        pending = state.pending
        pending_ticket = await self._pending_ticket(pending, state.owner_id, state.session_id)
        if pending_ticket is not None and pending_ticket.status == "rejected":
            return "Tool batch was rejected."
        if (
            pending is not None
            and pending.pending_confirmation is not None
            and (pending_ticket is None or pending_ticket.status in ("expired", "consumed"))
        ):
            return "The previous approval is no longer available."

        retained_approvals = pending.pending_approvals if pending is not None else ()
        confirmation_token = state.confirmation_token

        if state.approval_handler is not None:
            while True:
                ticket, retained_approvals = await self._confirm_step_calls(
                    state.active_agent,
                    step_calls,
                    tools_by_name=tools_by_name,
                    confirmation_token=confirmation_token,
                    retained_approvals=retained_approvals,
                    pending_ticket=pending_ticket,
                    owner_id=state.owner_id,
                    session_id=state.session_id,
                    context=state.context,
                    forced_confirm_ids=forced_confirm_ids,
                    confirm_reasons=confirm_reasons,
                )
                if ticket is None:
                    return None
                target_tool = tools_by_name.get(ticket.tool_name)
                target_call = calls_by_id.get(ticket.call_id)
                if target_tool is None or target_call is None:
                    await self.confirmation_gate.areject(ticket.token, owner_id=state.owner_id)
                    return "Tool batch was rejected."
                try:
                    decision = await self._await_operation(
                        partial(state.approval_handler, ticket, target_tool, target_call),
                        state.deadline,
                        state.context,
                    )
                except (TimeoutError, _TurnCancelled) as exc:
                    await self.confirmation_gate.areject(ticket.token, owner_id=state.owner_id)
                    state.status = "cancelled" if isinstance(exc, _TurnCancelled) else "budget_exceeded"
                    return "Turn cancelled." if isinstance(exc, _TurnCancelled) else "Turn budget exceeded."
                if decision == "approve":
                    if not await self.confirmation_gate.aapprove(ticket.token, owner_id=state.owner_id):
                        return "The previous approval is no longer available."
                    retained_approvals = (*retained_approvals, ticket.token)
                    confirmation_token = None
                    pending_ticket = None
                    continue
                await self.confirmation_gate.areject(ticket.token, owner_id=state.owner_id)
                if decision == "cancel":
                    state.status = "cancelled"
                    if state.cancellation is not None:
                        state.cancellation.cancel()
                    return "Turn cancelled."
                return "Tool batch was rejected."

        ticket, retained_approvals = await self._confirm_step_calls(
            state.active_agent,
            step_calls,
            tools_by_name=tools_by_name,
            confirmation_token=confirmation_token,
            retained_approvals=retained_approvals,
            pending_ticket=pending_ticket,
            owner_id=state.owner_id,
            session_id=state.session_id,
            context=state.context,
            forced_confirm_ids=forced_confirm_ids,
            confirm_reasons=confirm_reasons,
        )
        if ticket is not None:
            state.ticket = ticket
            state.messages[-1] = msgspec.structs.replace(
                state.messages[-1],
                pending_agent=state.active_agent.name,
                pending_confirmation=ticket.token,
                pending_approvals=retained_approvals,
            )
            state.status = "confirmation_required"
        return None

    def _apply_agent_transfer(self, state: "_TurnState", step_results: Sequence[ToolResult]) -> None:
        if not (isinstance(self.agent, AgentGroup) and state.active_agent.name == self.agent.default_agent):
            return
        for result in step_results:
            if (
                result.name == TRANSFER_TOOL_NAME
                and not result.is_error
                and isinstance(result.output, dict)
                and result.output.get("transferred") is True
            ):
                target_name = result.output.get("target_agent")
                target = self.agent.get_agent(target_name) if isinstance(target_name, str) else None
                if target is not None:
                    state.active_agent = target
                    state.update_hook_context(agent_name=state.active_agent.name)
                    if state.relay is not None:
                        state.relay.push(
                            AgentStreamFrame(
                                turn_id=state.turn_id,
                                event_type="agent_transfer",
                                agent_name=state.active_agent.name,
                                text=f"Transferred to {state.active_agent.name}",
                            )
                        )
                    break

    @staticmethod
    def _finish_turn(state: "_TurnState") -> TurnResponse:
        return TurnResponse(
            turn_id=state.turn_id,
            session_id=state.session_id,
            agent_name=state.active_agent.name,
            text="".join(state.text),
            messages=tuple(state.messages),
            tool_calls=tuple(state.calls),
            tool_results=tuple(state.results),
            confirmation_ticket=state.ticket,
            status=state.status,
            usage=state.usage,
            cost_usd=sum(cost for cost in state.model_costs if cost is not None)
            if state.model_costs and None not in state.model_costs
            else None,
        )

    @staticmethod
    def _budget_exceeded(state: "_TurnState", step_calls: Sequence[ToolCall]) -> bool:
        budget = state.budget
        usage = state.usage
        return (
            len(state.calls) + len(step_calls) > budget.max_tool_calls
            or anyio.current_time() >= state.deadline
            or (
                usage is not None
                and (
                    usage.input_tokens > budget.max_input_tokens
                    or usage.output_tokens + usage.thought_tokens > budget.max_output_tokens
                )
            )
        )

    @staticmethod
    async def _emit_tool_calls(state: "_TurnState", step_calls: Sequence[ToolCall]) -> None:
        relay = state.relay
        if relay is None:
            return
        for call in step_calls:
            relay.push(
                AgentStreamFrame(
                    turn_id=state.turn_id,
                    event_type="tool_call",
                    agent_name=state.active_agent.name,
                    tool_name=call.name,
                    call_id=call.id,
                    payload=deepcopy(call.arguments),
                )
            )
        if relay.congested:
            await relay.wait_drained()

    @staticmethod
    async def _emit_tool_results(state: "_TurnState", step_results: Sequence[ToolResult]) -> None:
        relay = state.relay
        if relay is None:
            return
        for result in step_results:
            relay.push(
                AgentStreamFrame(
                    turn_id=state.turn_id,
                    event_type="tool_result",
                    agent_name=state.active_agent.name,
                    tool_name=result.name,
                    call_id=result.call_id,
                    payload={"output": result.output, "error": result.error, "is_error": result.is_error},
                )
            )
        if relay.congested:
            await relay.wait_drained()

    async def _consume_model(
        self,
        provider: ModelProvider | BatchedModelProvider,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        instruction: str,
        context: AgentContext | None,
        deadline: float,
        observation: dict[str, Any],
        on_delta: Callable[[ModelDelta], None],
        relay: "_TurnRelay | None",
        *,
        generation_options: GenerationOptions | None = None,
        service_tier: ServiceTier | None = None,
        session_id: str = "",
        turn_id: str = "",
    ) -> list[ModelDelta]:
        """Drive one model step with retries and return its validated tool calls."""
        start_batches: Callable[..., AsyncIterator[Sequence[ModelDelta]]] | None = getattr(
            provider, "stream_chat_batches", None
        )
        target_method = start_batches if start_batches is not None else cast("ModelProvider", provider).stream_chat
        accepts_context, accepts_gen_opts, accepts_service_tier = _provider_kwarg_caps(target_method)
        provider_context = (
            context
            if accepts_gen_opts
            else self._provider_context(
                context,
                generation_options,
                session_id=session_id,
                turn_id=turn_id,
            )
        )
        call_kwargs: dict[str, Any] = {}
        if accepts_context:
            call_kwargs["context"] = provider_context
        if accepts_gen_opts:
            call_kwargs["generation_options"] = generation_options
        if accepts_service_tier:
            call_kwargs["service_tier"] = service_tier

        start = time.perf_counter()
        attempt_index = 0
        while True:
            observation["attempt"] = attempt_index + 1
            attempt = _ModelAttempt()
            consume = partial(
                self._consume_model_stream,
                provider,
                start_batches,
                messages,
                tools,
                instruction,
                call_kwargs,
                start,
                attempt,
                observation,
                on_delta,
                relay,
            )
            try:
                await self._await_operation(consume, deadline, context)
            except Exception as exc:
                delay = self.retry_policy.compute_delay(attempt_index)
                if (
                    attempt.progress
                    or attempt_index + 1 >= self.retry_policy.max_attempts
                    or anyio.current_time() + delay >= deadline
                    or not self._is_retryable(exc)
                ):
                    raise
                await self._await_operation(partial(anyio.sleep, delay), deadline, context)
                attempt_index += 1
            else:
                return list(attempt.calls.values())

    async def _consume_model_stream(
        self,
        provider: ModelProvider | BatchedModelProvider,
        start_batches: Callable[..., AsyncIterator[Sequence[ModelDelta]]] | None,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        instruction: str,
        call_kwargs: Mapping[str, Any],
        start: float,
        attempt: "_ModelAttempt",
        observation: dict[str, Any],
        on_delta: Callable[[ModelDelta], None],
        relay: "_TurnRelay | None",
    ) -> None:
        stream: AsyncIterator[Any] = (
            cast("Any", cast("ModelProvider", provider).stream_chat)(messages, tools, instruction, **call_kwargs)
            if start_batches is None
            else cast("Any", start_batches)(messages, tools, instruction, **call_kwargs)
        )
        accept = self._accept_model_delta
        try:
            if start_batches is None:
                async for delta in stream:
                    if "time_to_first_chunk_seconds" not in observation:
                        observation["time_to_first_chunk_seconds"] = time.perf_counter() - start
                    accept(delta, attempt, observation, on_delta)
                    if relay is not None and relay.congested:
                        await relay.wait_drained()
            else:
                async for batch in stream:
                    if batch and "time_to_first_chunk_seconds" not in observation:
                        observation["time_to_first_chunk_seconds"] = time.perf_counter() - start
                    for delta in batch:
                        accept(delta, attempt, observation, on_delta)
                    if relay is not None and relay.congested:
                        await relay.wait_drained()
        finally:
            close = getattr(stream, "aclose", None)
            if close is not None:
                await close()

    @classmethod
    def _accept_model_delta(
        cls,
        delta: ModelDelta,
        attempt: "_ModelAttempt",
        observation: dict[str, Any],
        on_delta: Callable[[ModelDelta], None],
    ) -> None:
        if delta.raw_started:
            return
        if delta.usage is not None:
            observation["usage"] = cls._add_usage(observation["usage"], delta.usage)
        if delta.response_model is not None:
            observation["response_model"] = delta.response_model
        if delta.finish_reason is not None:
            observation["finish_reason"] = delta.finish_reason
        if delta.cost_usd is not None:
            observation["cost_usd"] = delta.cost_usd
        if not attempt.progress and (
            delta.text or delta.usage is not None or delta.provider_metadata is not None or delta.cost_usd is not None
        ):
            attempt.progress = True
        if delta.event_type != "tool_call":
            on_delta(delta)
            return
        if (
            not isinstance(delta.call_id, str)
            or not delta.call_id
            or not isinstance(delta.tool_name, str)
            or not delta.tool_name
            or delta.call_id in attempt.calls
        ):
            raise ValueError("Model produced an invalid or duplicate tool call")
        attempt.calls[delta.call_id] = msgspec.structs.replace(delta, provider_metadata=None)
        if delta.provider_metadata is not None:
            on_delta(ModelDelta(event_type="usage", provider_metadata=delta.provider_metadata))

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
                    _LOGGER.debug("Agent runtime operation raised exception", exc_info=True)
                    failure = exc
                finally:
                    group.cancel_scope.cancel()
            if token.is_cancelled:
                raise _TurnCancelled
            if failure is not None:
                raise failure
            return cast("T", result)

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
            cache_write_input_tokens=(total.cache_write_input_tokens or 0) + (step.cache_write_input_tokens or 0)
            if total.cache_write_input_tokens is not None or step.cache_write_input_tokens is not None
            else None,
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

    async def _confirm_step_calls(
        self,
        active_agent: Agent,
        step_tool_calls: Sequence[ToolCall],
        *,
        tools_by_name: Mapping[str, Tool] | None = None,
        confirmation_token: str | None,
        retained_approvals: tuple[str, ...],
        pending_ticket: _confirmation.ConfirmationTicket | None,
        owner_id: str | None,
        session_id: str,
        context: AgentContext | None = None,
        forced_confirm_ids: Collection[str] = (),
        confirm_reasons: Mapping[str, str] | None = None,
    ) -> tuple[_confirmation.ConfirmationTicket | None, tuple[str, ...]]:
        candidates = dict.fromkeys(retained_approvals)
        if confirmation_token is not None:
            candidates[confirmation_token] = None
        matched: dict[str, ToolCall] = {}
        missing: ToolCall | None = None
        for call in step_tool_calls:
            target_tool = (
                tools_by_name.get(call.name) if tools_by_name is not None else active_agent.get_tool(call.name)
            )
            needs_confirm = call.id in forced_confirm_ids or (
                target_tool is not None and await target_tool.should_confirm(call.arguments, context)
            )
            if not needs_confirm:
                continue
            for token in candidates:
                if token not in matched and await self.confirmation_gate.acan_consume_call_approval(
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
            if await self.confirmation_gate.aconsume_call_approvals(
                [
                    (token, call.name, call.arguments, (active_agent.name, session_id, call.id))
                    for token, call in matched.items()
                ],
                owner_id=owner_id,
            ):
                return None, ()
            missing = next(iter(matched.values()))
        if (
            pending_ticket is not None
            and pending_ticket.status in ("pending", "approved")
            and pending_ticket.call_id == missing.id
            and pending_ticket.tool_name == missing.name
            and self.confirmation_gate.arguments_equal(pending_ticket.arguments, missing.arguments)
        ):
            return pending_ticket, tuple(matched)
        return (
            await self.confirmation_gate.arequest_confirmation(
                missing.name,
                missing.id,
                missing.arguments,
                owner_id=owner_id,
                reason=confirm_reasons.get(missing.id, "") if confirm_reasons is not None else "",
                agent_name=active_agent.name,
                session_id=session_id,
            ),
            tuple(matched),
        )

    async def _pending_ticket(
        self, pending: AgentMessage | None, owner_id: str | None, session_id: str
    ) -> _confirmation.ConfirmationTicket | None:
        if pending is None or pending.pending_confirmation is None:
            return None
        ticket = await self.confirmation_gate.aget_ticket(pending.pending_confirmation)
        if ticket is not None and (ticket.owner_id, ticket.agent_name, ticket.session_id) == (
            owner_id,
            pending.pending_agent,
            session_id,
        ):
            return ticket
        return None

    @classmethod
    def _seal_dangling_tool_calls(
        cls,
        state: "_TurnState",
        reason: str = "Tool execution cancelled.",
    ) -> None:
        """Append synthetic cancelled ``ToolResult`` messages for unclosed tool calls and clear pending flags."""
        closed_call_ids: set[str] = set()
        for index, message in enumerate(state.messages):
            if message.pending_agent or message.pending_confirmation or message.pending_approvals:
                state.messages[index] = cls._clear_pending(message)
            if message.role == "tool":
                if message.tool_call_id is not None:
                    closed_call_ids.add(message.tool_call_id)
                if message.tool_result is not None:
                    closed_call_ids.add(message.tool_result.call_id)

        recorded_result_ids = {result.call_id for result in state.results}
        pending_seals: list[ToolResult] = []
        for message in state.messages:
            if message.role != "assistant" or not message.tool_calls:
                continue
            for call in message.tool_calls:
                if call.id in closed_call_ids:
                    continue
                closed_call_ids.add(call.id)
                sealed = ToolResult(
                    call_id=call.id,
                    name=call.name,
                    is_error=True,
                    error=reason,
                )
                pending_seals.append(sealed)
                if call.id not in recorded_result_ids:
                    state.results.append(sealed)
                    recorded_result_ids.add(call.id)

        for sealed in pending_seals:
            state.messages.append(cls._tool_message(sealed))
        state.pending = None

    @staticmethod
    def _format_tool_output_text(output: Any) -> str:
        if output is None:
            return ""
        if isinstance(output, str):
            return output
        return encode_json(output)

    @staticmethod
    def _provider_context(
        context: AgentContext | None,
        generation_options: GenerationOptions | None,
        *,
        session_id: str,
        turn_id: str,
    ) -> AgentContext | None:
        if generation_options is None:
            return context
        if context is None:
            return AgentContext(
                session_id=session_id or None,
                turn_id=turn_id or None,
                metadata={GENERATION_OPTIONS_CONTEXT_KEY: generation_options},
            )
        forked = context.fork()
        forked.cancellation_token = context.cancellation_token
        forked.metadata[GENERATION_OPTIONS_CONTEXT_KEY] = generation_options
        return forked

    @staticmethod
    def _clear_pending(message: AgentMessage) -> AgentMessage:
        return msgspec.structs.replace(message, pending_agent=None, pending_confirmation=None, pending_approvals=())


_LOGGER = logging.getLogger(__name__)


class _TurnCancelled(Exception):
    """An agent context explicitly cancelled its own turn."""


class _TurnRelay:
    """Frame queue between one turn producer and one stream consumer on one event loop."""

    __slots__ = ("_closed", "_items", "_limit", "_reader", "_writer")

    def __init__(self, limit: int = 64) -> None:
        self._closed = False
        self._items: deque[AgentStreamFrame] = deque()
        self._limit = limit
        self._reader: asyncio.Future[None] | None = None
        self._writer: asyncio.Future[None] | None = None

    @property
    def congested(self) -> bool:
        """Whether the queue holds at least `limit` frames."""
        return len(self._items) >= self._limit

    def push(self, frame: AgentStreamFrame) -> None:
        """Queue a frame and wake a parked consumer."""
        self._items.append(frame)
        reader = self._reader
        if reader is not None:
            self._reader = None
            if not reader.done():
                reader.set_result(None)

    async def wait_drained(self) -> None:
        """Park the producer until the consumer takes the queue or the relay closes."""
        while len(self._items) >= self._limit and not self._closed:
            writer = self._writer = asyncio.get_running_loop().create_future()
            try:
                await writer
            finally:
                if self._writer is writer:
                    self._writer = None

    def close(self) -> None:
        """Mark the end of the turn and wake both sides."""
        self._closed = True
        for waiter in (self._reader, self._writer):
            if waiter is not None and not waiter.done():
                waiter.set_result(None)
        self._reader = self._writer = None

    async def take(self) -> Sequence[AgentStreamFrame]:
        """Return every queued frame, or an empty sequence once the relay is closed and empty."""
        items = self._items
        while not items:
            if self._closed:
                return ()
            reader = self._reader = asyncio.get_running_loop().create_future()
            try:
                await reader
            finally:
                if self._reader is reader:
                    self._reader = None
        frames = tuple(items)
        items.clear()
        writer = self._writer
        if writer is not None:
            self._writer = None
            if not writer.done():
                writer.set_result(None)
        return frames


class _TurnState:
    """Mutable per-turn state shared across AgentRuntime execution steps."""

    __slots__ = (
        "active_agent",
        "active_provider",
        "approval_handler",
        "budget",
        "calls",
        "cancellation",
        "confirmation_token",
        "context",
        "ctx_box",
        "deadline",
        "dynamic_context",
        "extra_tools",
        "generation_options",
        "hook_ctx",
        "messages",
        "model",
        "model_costs",
        "owner_id",
        "pending",
        "provider_key",
        "relay",
        "replay",
        "results",
        "resume_prompt",
        "seen_call_ids",
        "service_tier",
        "session_id",
        "status",
        "step_text",
        "text",
        "ticket",
        "turn_id",
        "usage",
    )

    def __init__(
        self,
        *,
        turn_id: str,
        session_id: str,
        budget: TurnBudget,
        deadline: float,
        active_agent: Agent,
        messages: list[AgentMessage],
        context: AgentContext | None,
        cancellation: CancellationToken | None,
        owner_id: str | None,
        pending: AgentMessage | None,
        resume_prompt: str,
        confirmation_token: str | None,
        relay: _TurnRelay | None,
        extra_tools: tuple[Tool, ...] = (),
        approval_handler: ToolApprovalHandler | None = None,
        generation_options: GenerationOptions | None = None,
        service_tier: ServiceTier | None = None,
        dynamic_context: dict[str, Any] | None = None,
        hook_ctx: HookContext,
        ctx_box: list[HookContext] | None = None,
    ) -> None:
        self.turn_id = turn_id
        self.session_id = session_id
        self.budget = budget
        self.deadline = deadline
        self.active_agent = active_agent
        self.active_provider: Any = None
        self.messages = messages
        self.context = context
        self.cancellation = cancellation
        self.owner_id = owner_id
        self.pending = pending
        self.resume_prompt = resume_prompt
        self.confirmation_token = confirmation_token
        self.relay = relay
        self.extra_tools = extra_tools
        self.approval_handler = approval_handler
        self.generation_options: GenerationOptions | None = generation_options
        self.service_tier: ServiceTier | None = service_tier
        self.dynamic_context: dict[str, Any] | None = dynamic_context
        self.hook_ctx = hook_ctx
        self.ctx_box = ctx_box
        self.text: list[str] = []
        self.calls: list[ToolCall] = []
        self.results: list[ToolResult] = []
        self.seen_call_ids: set[str] = set()
        self.usage: GenAiUsage | None = None
        self.model_costs: list[float | None] = []
        self.ticket: _confirmation.ConfirmationTicket | None = None
        self.status: Literal["completed", "confirmation_required", "budget_exceeded", "cancelled", "error"] = (
            "completed"
        )
        self.step_text: list[str] = []
        self.replay: ProviderReplay | None = None
        self.provider_key: Any = None
        self.model = active_agent.model

    def update_hook_context(self, *, step_index: int | None = None, agent_name: str | None = None) -> None:
        """Update the active ``HookContext`` while preserving its shared ``state`` dictionary."""
        updates: dict[str, Any] = {}
        if step_index is not None and step_index != self.hook_ctx.step_index:
            updates["step_index"] = step_index
        if agent_name is not None and agent_name != self.hook_ctx.agent_name:
            updates["agent_name"] = agent_name
        if updates:
            self.hook_ctx = msgspec.structs.replace(self.hook_ctx, **updates)
            if self.ctx_box is not None:
                self.ctx_box[0] = self.hook_ctx

    def on_delta(self, delta: ModelDelta) -> None:
        """Record text, replay metadata, and stream frames for one model delta."""
        if delta.provider_metadata is not None:
            provider = self.active_provider
            if provider is not None:
                provider_model = getattr(provider, "model", None)
                if isinstance(provider_model, str) and provider_model:
                    self.model = provider_model
                provider_key = getattr(provider, "replay_key", None)
                if isinstance(provider_key, str):
                    self.provider_key = provider_key
            if isinstance(self.provider_key, str):
                self.replay = ProviderReplay(
                    provider_key=self.provider_key,
                    model=self.model,
                    state=delta.provider_metadata,
                )
        event_type = delta.event_type
        if (event_type == "delta" or event_type == "thought") and delta.text:
            if event_type == "delta":
                self.step_text.append(delta.text)
            relay = self.relay
            if relay is not None:
                relay.push(
                    AgentStreamFrame(
                        turn_id=self.turn_id,
                        event_type=event_type,
                        agent_name=self.active_agent.name,
                        text=delta.text,
                    )
                )


@lru_cache(maxsize=512)
def _cached_provider_kwarg_caps(target: Any) -> tuple[bool, bool, bool]:
    signature = inspect.signature(target)
    params = signature.parameters
    if any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()):
        return True, True, True
    kw_kinds = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    return (
        "context" in params and params["context"].kind in kw_kinds,
        "generation_options" in params and params["generation_options"].kind in kw_kinds,
        "service_tier" in params and params["service_tier"].kind in kw_kinds,
    )


def _provider_kwarg_caps(method: Any) -> tuple[bool, bool, bool]:
    key = getattr(method, "__func__", method)
    try:
        return _cached_provider_kwarg_caps(key)
    except TypeError:
        signature = inspect.signature(method)
        params = signature.parameters
        if any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values()):
            return True, True, True
        kw_kinds = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
        return (
            "context" in params and params["context"].kind in kw_kinds,
            "generation_options" in params and params["generation_options"].kind in kw_kinds,
            "service_tier" in params and params["service_tier"].kind in kw_kinds,
        )


class _ModelAttempt:
    """Mutable per-attempt progress and validated tool calls for one model stream."""

    __slots__ = ("calls", "progress")

    def __init__(self) -> None:
        self.calls: dict[str, ModelDelta] = {}
        self.progress = False
