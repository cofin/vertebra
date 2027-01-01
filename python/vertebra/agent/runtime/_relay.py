"""Shared turn types, model protocols, streaming relay, and per-turn state for AgentRuntime."""

import asyncio
import math
import random
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from typing import Any, Final, Literal, Protocol, runtime_checkable

import msgspec

from vertebra.agent import confirmation as confirmation_module
from vertebra.agent.agents import Agent, AgentMessage, ProviderReplay
from vertebra.agent.core.context import AgentContext, CancellationToken
from vertebra.agent.core.guards import TurnBudget
from vertebra.agent.core.schema import Tool, ToolCall, ToolResult
from vertebra.agent.core.sse import SseFrame
from vertebra.agent.core.validation import require_non_negative_finite, require_positive_int
from vertebra.agent.hooks import HookContext
from vertebra.agent.providers.types import ServiceTier
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import encode_json, schema

__all__ = (
    "GENERATION_OPTIONS_CONTEXT_KEY",
    "AgentStreamFrame",
    "BatchedModelProvider",
    "GenerationOptions",
    "ModelAttempt",
    "ModelDelta",
    "ModelProvider",
    "RetryPolicy",
    "ToolApprovalHandler",
    "TurnCancelled",
    "TurnRequest",
    "TurnResponse",
    "TurnState",
)

GENERATION_OPTIONS_CONTEXT_KEY: Final = "agent.generation_options"
"""Metadata key on ``AgentContext.metadata`` holding per-turn ``GenerationOptions``."""

type ToolApprovalHandler = Callable[
    [confirmation_module.ConfirmationTicket, Tool, ToolCall],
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
        return schema(struct_type)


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
    confirmation_ticket: confirmation_module.ConfirmationTicket | None = None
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


@runtime_checkable
class AsyncClosable(Protocol):
    """Protocol for providers or hooks exposing an asynchronous ``aclose`` lifecycle method."""

    def aclose(self) -> Awaitable[None]:
        """Release resources asynchronously."""
        ...


@runtime_checkable
class SyncClosable(Protocol):
    """Protocol for providers or hooks exposing a synchronous ``close`` lifecycle method."""

    def close(self) -> None:
        """Release resources synchronously."""
        ...


class TurnCancelled(Exception):
    """An agent context explicitly cancelled its own turn."""


class TurnRelay:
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


class TurnState:
    """Mutable per-turn state shared across AgentRuntime execution steps."""

    __slots__ = (
        "active_agent",
        "active_provider",
        "approval_handler",
        "budget",
        "buffered_deltas",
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
        relay: TurnRelay | None,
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
        self.buffered_deltas: list[AgentStreamFrame] | None = None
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
        self.ticket: confirmation_module.ConfirmationTicket | None = None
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
        if event_type in {"delta", "thought"} and delta.text:
            frame_type: Literal["delta", "thought"] = "delta" if event_type == "delta" else "thought"
            if frame_type == "delta":
                self.step_text.append(delta.text)
            relay = self.relay
            if relay is not None:
                frame = AgentStreamFrame(
                    turn_id=self.turn_id,
                    event_type=frame_type,
                    agent_name=self.active_agent.name,
                    text=delta.text,
                )
                if frame_type == "delta" and self.buffered_deltas is not None:
                    self.buffered_deltas.append(frame)
                else:
                    relay.push(frame)


class ModelAttempt:
    """Mutable per-attempt progress and validated tool calls for one model stream."""

    __slots__ = ("calls", "progress")

    def __init__(self) -> None:
        self.calls: dict[str, ModelDelta] = {}
        self.progress = False
