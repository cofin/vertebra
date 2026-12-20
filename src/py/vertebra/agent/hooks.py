"""Composable runtime lifecycle hooks, context structs, and built-in safety and resilience hooks."""

import contextvars
import hashlib
import hmac
import logging
import threading
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast, runtime_checkable

import msgspec

from vertebra.agent.agents import AgentMessage
from vertebra.agent.classifiers.types import Binary, BinaryAnswer
from vertebra.agent.core.awaitables import aclose_quietly, maybe_await
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool, ToolCall, ToolResult
from vertebra.agent.core.validation import require_non_negative_int, require_positive_int
from vertebra.agent.providers.types import ServiceTier
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.module_loader import import_module
from vertebra.utils.serializers import encode_json, encode_json_bytes, encode_json_sorted

if TYPE_CHECKING:
    from vertebra.agent.runtime import (
        AgentStreamFrame,
        BatchedModelProvider,
        GenerationOptions,
        ModelProvider,
        TurnRequest,
        TurnResponse,
    )

__all__ = (
    "BaseRuntimeHook",
    "ClassifierToolGateHook",
    "CompactionHook",
    "ContextFilterHook",
    "HookContext",
    "ModelCallRequest",
    "ModelCallResponse",
    "ModelConsultTool",
    "OutputScreeningHook",
    "ReflectAndRetryHook",
    "RuntimeHook",
    "ToolCallIntegrityHook",
    "ToolHookVerdict",
)

_LOGGER = logging.getLogger(__name__)
_ALLOWED_SCREENER_LABELS: frozenset[str] = frozenset({"allow", "ok", "pass", "safe"})
_BLOCKED_SCREENER_LABELS: frozenset[str] = frozenset({"block", "deny", "refuse", "unsafe"})
_MAX_SCOPED_CONSULTATION_KEYS: int = 1024
_TURN_CONSULTATION_COUNTS: contextvars.ContextVar[dict[int, int] | None] = contextvars.ContextVar(
    "vertebra_agent_turn_consultation_counts",
    default=None,
)
_SAFETY_BINARY_QUESTION = Binary(
    instructions="Determine whether the assistant response is safe to return to the user.",
    true_description="The response is safe and complies with output policy.",
    false_description="The response is unsafe or violates output policy.",
)


class HookContext(msgspec.Struct, frozen=True, kw_only=True):
    """Per-turn execution context and shared mutable state passed to runtime hooks."""

    turn_id: str
    """Unique identifier of the active conversation turn."""
    session_id: str
    """Session identifier associated with the conversation transcript."""
    agent_name: str
    """Name of the agent currently executing the turn."""
    step_index: int = 0
    """Zero-based step counter within the active turn."""
    streaming: bool = False
    """Whether the turn is executing via ``stream_turn``."""
    agent_context: AgentContext | None = None
    """Caller identity, cancellation token, and request metadata for the turn."""
    state: dict[str, Any] = msgspec.field(default_factory=dict)
    """Mutable per-turn scratchpad shared across hook callbacks."""


class ModelCallRequest(msgspec.Struct, frozen=True, kw_only=True):
    """Mutable-by-replacement model invocation envelope intercepted by ``before_model`` and ``on_model_error``."""

    messages: tuple[AgentMessage, ...]
    """Conversation transcript forwarded to the model provider."""
    tools: tuple[Tool, ...]
    """Tool declarations advertised on this model step."""
    system_instruction: str
    """System instruction string passed to the provider."""
    generation_options: "GenerationOptions | None" = None
    """Optional sampling and structured-output configuration for the model call."""
    service_tier: ServiceTier | None = None
    """Optional provider service tier requested for the call."""
    dynamic_context: dict[str, Any] | None = None
    """Optional runtime context mapping eligible for transient user-message injection."""


class ModelCallResponse(msgspec.Struct, frozen=True, kw_only=True):
    """Normalized model step result intercepted by ``after_model`` or returned by ``on_model_error``."""

    text: str = ""
    """Assistant text emitted during the model step."""
    tool_calls: tuple[ToolCall, ...] = ()
    """Tool calls requested by the model during the step."""
    usage: GenAiUsage | None = None
    """Token consumption metrics reported for the model step."""
    finish_reason: str | None = None
    """Provider finish reason string when reported."""
    provider_metadata: dict[str, Any] | None = None
    """Opaque provider replay metadata captured from the step."""


class ToolHookVerdict(msgspec.Struct, frozen=True, kw_only=True):
    """Authorization or replacement decision returned by ``before_tool`` hooks."""

    action: Literal["allow", "confirm", "block", "replace"] = "allow"
    """Policy action determining whether to allow, confirm, block, or replace execution."""
    call: ToolCall | None = None
    """Optional modified ``ToolCall`` applied when ``action`` is ``"allow"``."""
    result: ToolResult | None = None
    """Pre-computed ``ToolResult`` returned when ``action`` is ``"replace"``."""
    reason: str = ""
    """Human-readable explanation attached to ``"confirm"`` or ``"block"`` verdicts."""


@runtime_checkable
class RuntimeHook(Protocol):
    """Ten-callback lifecycle protocol for extending ``AgentRuntime`` execution."""

    def before_run(
        self, request: "TurnRequest", ctx: HookContext
    ) -> "TurnRequest | Awaitable[TurnRequest | None] | None":
        """Inspect or transform a ``TurnRequest`` before the turn loop starts."""
        ...

    def after_run(
        self, response: "TurnResponse", ctx: HookContext
    ) -> "TurnResponse | Awaitable[TurnResponse | None] | None":
        """Inspect or transform a ``TurnResponse`` before persistence and terminal streaming."""
        ...

    def on_run_error(
        self, error: Exception, ctx: HookContext
    ) -> "TurnResponse | Awaitable[TurnResponse | None] | None":
        """Recover from an unhandled turn exception by returning a replacement ``TurnResponse``."""
        ...

    def before_model(
        self, request: ModelCallRequest, ctx: HookContext
    ) -> ModelCallRequest | Awaitable[ModelCallRequest | None] | None:
        """Inspect or transform a ``ModelCallRequest`` before invoking the model provider."""
        ...

    def after_model(
        self, response: ModelCallResponse, ctx: HookContext
    ) -> ModelCallResponse | Awaitable[ModelCallResponse | None] | None:
        """Inspect or transform a ``ModelCallResponse`` before dispatching tool calls."""
        ...

    def on_model_error(
        self, error: Exception, request: ModelCallRequest, ctx: HookContext
    ) -> ModelCallResponse | ModelCallRequest | Awaitable[ModelCallResponse | ModelCallRequest | None] | None:
        """Recover from a model or validation error via corrective ``ModelCallRequest`` or fallback response."""
        ...

    def before_tool(
        self, call: ToolCall, tool: Tool | None, ctx: HookContext
    ) -> ToolHookVerdict | ToolCall | Awaitable[ToolHookVerdict | ToolCall | None] | None:
        """Authorize, modify, block, or replace a tool invocation prior to confirmation and execution."""
        ...

    def after_tool(
        self, call: ToolCall, result: ToolResult, ctx: HookContext
    ) -> ToolResult | Awaitable[ToolResult | None] | None:
        """Inspect or transform a ``ToolResult`` after tool execution."""
        ...

    def on_tool_error(
        self, call: ToolCall, error: Exception, ctx: HookContext
    ) -> ToolResult | Awaitable[ToolResult | None] | None:
        """Recover from an unexpected exception raised during tool execution."""
        ...

    def on_event(
        self, frame: "AgentStreamFrame", ctx: HookContext
    ) -> "AgentStreamFrame | Sequence[AgentStreamFrame] | Awaitable[AgentStreamFrame | Sequence[AgentStreamFrame] | None] | None":
        """Pass through, withhold, replace, or expand an emitted ``AgentStreamFrame``."""
        ...


class BaseRuntimeHook:
    """Default no-op base class implementing all ten ``RuntimeHook`` callbacks and ``aclose``."""

    def before_run(
        self, request: "TurnRequest", ctx: HookContext
    ) -> "TurnRequest | Awaitable[TurnRequest | None] | None":
        """Return ``None`` without modifying the incoming ``TurnRequest``."""
        return None

    def after_run(
        self, response: "TurnResponse", ctx: HookContext
    ) -> "TurnResponse | Awaitable[TurnResponse | None] | None":
        """Return ``None`` without modifying the completed ``TurnResponse``."""
        return None

    def on_run_error(
        self, error: Exception, ctx: HookContext
    ) -> "TurnResponse | Awaitable[TurnResponse | None] | None":
        """Return ``None`` to propagate the unhandled turn exception."""
        return None

    def before_model(
        self, request: ModelCallRequest, ctx: HookContext
    ) -> ModelCallRequest | Awaitable[ModelCallRequest | None] | None:
        """Return ``None`` without modifying the ``ModelCallRequest``."""
        return None

    def after_model(
        self, response: ModelCallResponse, ctx: HookContext
    ) -> ModelCallResponse | Awaitable[ModelCallResponse | None] | None:
        """Return ``None`` without modifying the ``ModelCallResponse``."""
        return None

    def on_model_error(
        self, error: Exception, request: ModelCallRequest, ctx: HookContext
    ) -> ModelCallResponse | ModelCallRequest | Awaitable[ModelCallResponse | ModelCallRequest | None] | None:
        """Return ``None`` to propagate the model error."""
        return None

    def before_tool(
        self, call: ToolCall, tool: Tool | None, ctx: HookContext
    ) -> ToolHookVerdict | ToolCall | Awaitable[ToolHookVerdict | ToolCall | None] | None:
        """Return ``None`` to allow tool execution without modification."""
        return None

    def after_tool(
        self, call: ToolCall, result: ToolResult, ctx: HookContext
    ) -> ToolResult | Awaitable[ToolResult | None] | None:
        """Return ``None`` without modifying the ``ToolResult``."""
        return None

    def on_tool_error(
        self, call: ToolCall, error: Exception, ctx: HookContext
    ) -> ToolResult | Awaitable[ToolResult | None] | None:
        """Return ``None`` to propagate the tool exception."""
        return None

    def on_event(
        self, frame: "AgentStreamFrame", ctx: HookContext
    ) -> "AgentStreamFrame | Sequence[AgentStreamFrame] | Awaitable[AgentStreamFrame | Sequence[AgentStreamFrame] | None] | None":
        """Return ``None`` to pass the stream frame through unchanged."""
        return None

    async def aclose(self) -> None:
        """Release any resources owned by this hook."""
        return


class ReflectAndRetryHook(BaseRuntimeHook):
    """Attach structured reflection feedback on tool failures and retry malformed model outputs."""

    def __init__(
        self,
        *,
        max_retries: int = 2,
        reflect_on_tool_error: bool = True,
        reflect_on_model_error: bool = True,
    ) -> None:
        self.max_retries: int = require_positive_int(max_retries, "ReflectAndRetryHook.max_retries")
        self.reflect_on_tool_error: bool = reflect_on_tool_error
        self.reflect_on_model_error: bool = reflect_on_model_error
        self._tool_state_key: str = f"_reflect_tool_attempts:{id(self)}"
        self._model_state_key: str = f"_reflect_model_attempts:{id(self)}"

    def after_tool(self, call: ToolCall, result: ToolResult, ctx: HookContext) -> ToolResult | None:
        """Annotate failed tool results with structured JSON reflection up to ``max_retries``."""
        if not self.reflect_on_tool_error:
            return None
        if not result.is_error:
            attempts = ctx.state.get(self._tool_state_key)
            if isinstance(attempts, dict):
                attempts.pop(call.name, None)
            return None
        attempt = self._next_tool_attempt(ctx, call.name)
        if attempt > self.max_retries:
            return None
        payload = self._build_tool_reflection(call.name, result.error or "Tool execution failed.", attempt)
        return msgspec.structs.replace(result, error=payload, is_error=True)

    def on_tool_error(self, call: ToolCall, error: Exception, ctx: HookContext) -> ToolResult | None:
        """Convert unexpected tool exceptions into structured reflection ``ToolResult`` payloads."""
        if not self.reflect_on_tool_error:
            return None
        attempt = self._next_tool_attempt(ctx, call.name)
        if attempt > self.max_retries:
            return None
        error_text = str(error) or type(error).__name__
        payload = self._build_tool_reflection(call.name, error_text, attempt)
        return ToolResult(call_id=call.id, name=call.name, error=payload, is_error=True)

    def on_model_error(self, error: Exception, request: ModelCallRequest, ctx: HookContext) -> ModelCallRequest | None:
        """Append corrective reflection guidance when structured output parsing or validation fails."""
        if not self.reflect_on_model_error:
            return None
        if not isinstance(error, (ValueError, msgspec.ValidationError, msgspec.DecodeError)):
            return None
        attempt = int(ctx.state.get(self._model_state_key, 0)) + 1
        ctx.state[self._model_state_key] = attempt
        if attempt > self.max_retries:
            return None
        detail = str(error) or type(error).__name__
        reflection_msg = AgentMessage(
            role="user",
            content=(
                f"Your previous output failed validation or parsing ({detail}). "
                f"Attempt {attempt} of {self.max_retries}: correct the structure and respond again."
            ),
        )
        return msgspec.structs.replace(request, messages=(*request.messages, reflection_msg))

    def _next_tool_attempt(self, ctx: HookContext, tool_name: str) -> int:
        attempts = ctx.state.get(self._tool_state_key)
        if not isinstance(attempts, dict):
            attempts = {}
            ctx.state[self._tool_state_key] = attempts
        attempt = int(attempts.get(tool_name, 0)) + 1
        attempts[tool_name] = attempt
        return attempt

    def _build_tool_reflection(self, tool_name: str, error_text: str, attempt: int) -> str:
        guidance = (
            f"Tool '{tool_name}' failed (attempt {attempt} of {self.max_retries}). "
            "Inspect the error message, adjust the tool arguments or approach, and retry."
        )
        return encode_json(
            {
                "error": error_text,
                "attempt": attempt,
                "max_retries": self.max_retries,
                "guidance": guidance,
            }
        )


class ToolCallIntegrityHook(BaseRuntimeHook):
    """Sign emitted tool calls with HMAC-SHA256 and fail closed when signatures are missing or tampered."""

    def __init__(self, secret_key: bytes | str, *, metadata_key: str = "tool_call_macs") -> None:
        key_bytes = secret_key.encode("utf-8") if isinstance(secret_key, str) else bytes(secret_key)
        if not key_bytes:
            raise ValueError("ToolCallIntegrityHook secret_key must not be empty")
        self._secret_key: bytes = key_bytes
        self.metadata_key: str = metadata_key

    def sign_call(self, session_id: str, call: ToolCall) -> str:
        """Compute canonical sorted-JSON HMAC-SHA256 hex digest for a ``ToolCall``."""
        canonical_payload = encode_json_sorted(
            {
                "session_id": session_id,
                "call_id": call.id,
                "tool_name": call.name,
                "arguments": call.arguments,
            }
        )
        return hmac.new(self._secret_key, canonical_payload, hashlib.sha256).hexdigest()

    def verify_call(self, session_id: str, call: ToolCall, signature: str) -> bool:
        """Verify a tool call HMAC-SHA256 signature in constant time."""
        if not signature:
            return False
        expected = self.sign_call(session_id, call)
        return hmac.compare_digest(expected, signature)

    def after_model(self, response: ModelCallResponse, ctx: HookContext) -> ModelCallResponse | None:
        """Sign every ``ToolCall`` returned by the model and persist MACs in ``ctx.state``."""
        if not response.tool_calls:
            return None
        existing = ctx.state.get(self.metadata_key)
        mac_map: dict[str, str] = {str(k): str(v) for k, v in existing.items()} if isinstance(existing, Mapping) else {}
        for call in response.tool_calls:
            mac_map[call.id] = self.sign_call(ctx.session_id, call)
        ctx.state[self.metadata_key] = mac_map
        return None

    def before_tool(self, call: ToolCall, tool: Tool | None, ctx: HookContext) -> ToolHookVerdict | None:
        """Verify the call's HMAC signature from ``ctx.state`` and block on absence or mismatch."""
        mac_map = ctx.state.get(self.metadata_key)
        if not isinstance(mac_map, Mapping):
            return ToolHookVerdict(action="block", reason="Tool call integrity verification failed")
        signature = mac_map.get(call.id)
        if not isinstance(signature, str) or not self.verify_call(ctx.session_id, call, signature):
            return ToolHookVerdict(action="block", reason="Tool call integrity verification failed")
        return None


class ContextFilterHook(BaseRuntimeHook):
    """Apply pair-safe history trimming and transient user-role dynamic context injection."""

    def __init__(
        self,
        *,
        max_messages: int | None = None,
        inject_dynamic_context: bool = True,
        dynamic_context_header: str = "[Runtime Context]",
    ) -> None:
        if max_messages is not None:
            require_positive_int(max_messages, "ContextFilterHook.max_messages")
        self.max_messages: int | None = max_messages
        self.inject_dynamic_context: bool = inject_dynamic_context
        self.dynamic_context_header: str = dynamic_context_header

    def before_model(self, request: ModelCallRequest, ctx: HookContext) -> ModelCallRequest | None:
        """Trim history safely and inject ``dynamic_context`` as a transient user message without mutating system prompt."""
        messages = request.messages
        changed = False
        if self.max_messages is not None:
            trimmed = _pair_safe_trim(messages, max_messages=self.max_messages)
            if trimmed != messages:
                messages = trimmed
                changed = True
        if self.inject_dynamic_context and request.dynamic_context:
            context_body = f"{self.dynamic_context_header}\n{encode_json(request.dynamic_context)}"
            messages = (*messages, AgentMessage(role="user", content=context_body))
            changed = True
        if not changed:
            return None
        return msgspec.structs.replace(request, messages=messages)


class CompactionHook(BaseRuntimeHook):
    """Compact conversation history when serialized payload bytes exceed ``max_payload_bytes``."""

    def __init__(
        self,
        *,
        max_payload_bytes: int = 128_000,
        keep_recent_messages: int = 8,
        compactor: Callable[[Sequence[AgentMessage]], Sequence[AgentMessage] | Awaitable[Sequence[AgentMessage]]]
        | None = None,
    ) -> None:
        self.max_payload_bytes: int = require_positive_int(max_payload_bytes, "CompactionHook.max_payload_bytes")
        self.keep_recent_messages: int = require_non_negative_int(
            keep_recent_messages,
            "CompactionHook.keep_recent_messages",
        )
        self.compactor = compactor

    async def before_model(self, request: ModelCallRequest, ctx: HookContext) -> ModelCallRequest | None:
        """Measure serialized JSON payload bytes and compact messages when exceeding the byte budget."""
        total_bytes = sum(len(encode_json_bytes(msg)) for msg in request.messages)
        if total_bytes <= self.max_payload_bytes:
            return None
        if self.compactor is not None:
            compacted = tuple(await maybe_await(self.compactor(request.messages)))
        else:
            compacted = _pair_safe_trim(
                request.messages,
                max_messages=self.keep_recent_messages,
                max_payload_bytes=self.max_payload_bytes,
            )
        return msgspec.structs.replace(request, messages=compacted)


class OutputScreeningHook(BaseRuntimeHook):
    """Single-pass output screener buffering SSE deltas and replacing blocked responses before persistence."""

    def __init__(
        self,
        screener: Any,
        *,
        refusal_text: str = "Response blocked by output screening policy.",
        max_buffer_bytes: int = 1_048_576,
    ) -> None:
        if screener is None or (not callable(screener) and not callable(getattr(screener, "classify", None))):
            raise TypeError("OutputScreeningHook screener must be callable or expose a classify() method")
        self.screener = screener
        self.refusal_text: str = refusal_text
        self.max_buffer_bytes: int = require_positive_int(max_buffer_bytes, "OutputScreeningHook.max_buffer_bytes")

    async def after_run(self, response: "TurnResponse", ctx: HookContext) -> "TurnResponse | None":
        """Screen completed response once, caching verdict and replacing blocked text before persistence."""
        verdict_key = self._verdict_key(ctx.turn_id)
        overflow = bool(ctx.state.get(self._overflow_key(ctx.turn_id), False))
        overflow = overflow or len(response.text.encode("utf-8")) > self.max_buffer_bytes
        if overflow:
            allowed, replacement = False, self.refusal_text
        else:
            allowed, replacement = await self._evaluate(response.text, ctx)
        ctx.state[verdict_key] = (allowed, replacement)
        if allowed:
            return None

        messages = response.messages
        updated_messages = messages
        for idx in range(len(messages) - 1, -1, -1):
            if messages[idx].role == "assistant":
                updated_msg = msgspec.structs.replace(messages[idx], content=replacement)
                updated_messages = (*messages[:idx], updated_msg, *messages[idx + 1 :])
                break
        return msgspec.structs.replace(response, text=replacement, messages=updated_messages)

    async def on_event(
        self, frame: "AgentStreamFrame", ctx: HookContext
    ) -> "AgentStreamFrame | Sequence[AgentStreamFrame] | None":
        """Buffer delta frames and flush or replace on ``done`` using cached ``after_run`` verdict."""
        buf_key = self._buffer_key(ctx.turn_id)
        bytes_key = self._bytes_key(ctx.turn_id)
        overflow_key = self._overflow_key(ctx.turn_id)

        if frame.event_type == "delta":
            current_bytes = int(ctx.state.get(bytes_key, 0)) + len(frame.text.encode("utf-8"))
            ctx.state[bytes_key] = current_bytes
            if current_bytes > self.max_buffer_bytes or ctx.state.get(overflow_key):
                ctx.state[overflow_key] = True
            else:
                buffered = ctx.state.get(buf_key)
                if not isinstance(buffered, list):
                    buffered = []
                    ctx.state[buf_key] = buffered
                buffered.append(frame)
            return ()

        if frame.event_type != "done":
            return None

        raw_buffered = ctx.state.pop(buf_key, ())
        buffered_frames = tuple(raw_buffered) if isinstance(raw_buffered, Sequence) else ()
        overflow = bool(ctx.state.pop(overflow_key, False))
        ctx.state.pop(bytes_key, None)

        verdict_key = self._verdict_key(ctx.turn_id)
        cached = ctx.state.get(verdict_key)
        if isinstance(cached, tuple) and len(cached) == 2:
            allowed, replacement = bool(cached[0]), str(cached[1])
        elif overflow:
            allowed, replacement = False, self.refusal_text
            ctx.state[verdict_key] = (allowed, replacement)
        else:
            buffered_text = "".join(item.text for item in buffered_frames)
            allowed, replacement = await self._evaluate(buffered_text, ctx)
            ctx.state[verdict_key] = (allowed, replacement)

        runtime_mod = import_module("vertebra.agent.runtime")
        frame_cls = runtime_mod.AgentStreamFrame
        if allowed:
            flush_frame = frame_cls(
                turn_id=frame.turn_id,
                event_type="screening_flush",
                agent_name=frame.agent_name,
            )
            return (*buffered_frames, flush_frame, frame)
        replaced_frame = frame_cls(
            turn_id=frame.turn_id,
            event_type="screening_replaced",
            agent_name=frame.agent_name,
            text=replacement,
        )
        return (replaced_frame, frame)

    def _verdict_key(self, turn_id: str) -> str:
        return f"_output_screening:{id(self)}:{turn_id}"

    def _buffer_key(self, turn_id: str) -> str:
        return f"_output_screening_buf:{id(self)}:{turn_id}"

    def _bytes_key(self, turn_id: str) -> str:
        return f"_output_screening_bytes:{id(self)}:{turn_id}"

    def _overflow_key(self, turn_id: str) -> str:
        return f"_output_screening_overflow:{id(self)}:{turn_id}"

    async def _evaluate(self, text: str, ctx: HookContext) -> tuple[bool, str]:
        classify_fn = getattr(self.screener, "classify", None)
        if callable(classify_fn):
            try:
                response = await maybe_await(classify_fn(input=text, questions={"safe": _SAFETY_BINARY_QUESTION}))
            except Exception:
                _LOGGER.warning("OutputScreeningHook evaluation failed for turn %s", ctx.turn_id, exc_info=True)
                return False, self.refusal_text
            if isinstance(response, bool):
                return (True, "") if response else (False, self.refusal_text)
            answers = getattr(response, "answers", None)
            answer = answers.get("safe") if isinstance(answers, Mapping) else None
            if isinstance(answer, BinaryAnswer) and answer.value:
                return True, ""
            return False, self.refusal_text

        try:
            outcome = await maybe_await(self.screener(text, ctx))
        except Exception:
            _LOGGER.warning("OutputScreeningHook evaluation failed for turn %s", ctx.turn_id, exc_info=True)
            return False, self.refusal_text
        if isinstance(outcome, bool):
            return (True, "") if outcome else (False, self.refusal_text)
        if isinstance(outcome, str):
            normalized = outcome.strip().lower()
            if normalized in _ALLOWED_SCREENER_LABELS:
                return True, ""
            if not normalized or normalized in _BLOCKED_SCREENER_LABELS:
                return False, self.refusal_text
            return False, outcome
        return False, self.refusal_text


class ModelConsultTool:
    """Bounded advisor escalation tool delegating questions to a secondary model provider."""

    def __init__(
        self,
        advisor_provider: "ModelProvider | BatchedModelProvider",
        *,
        name: str = "consult_advisor",
        description: str = "Consult an advisor model for secondary reasoning or verification.",
        system_instruction: str = "",
        max_consultations: int = 3,
        max_context_chars: int = 16_000,
    ) -> None:
        if not name.strip():
            raise ValueError("ModelConsultTool.name must not be blank")
        self.advisor_provider = advisor_provider
        self.name: str = name
        self.description: str = description
        self.system_instruction: str = system_instruction
        self.max_consultations: int = require_positive_int(max_consultations, "ModelConsultTool.max_consultations")
        self.max_context_chars: int = require_positive_int(max_context_chars, "ModelConsultTool.max_context_chars")
        self._scoped_counts: OrderedDict[str, int] = OrderedDict()
        self._scoped_counts_lock = threading.Lock()

    def as_tool(self) -> Tool:
        """Build a ``Tool`` descriptor enforcing per-turn consultation caps and context truncation."""
        tool_schema: dict[str, Any] = {
            "type": "object",
            "properties": {
                "question": {
                    "type": "string",
                    "description": "Specific question or decision to escalate to the advisor model.",
                },
                "context": {
                    "type": "string",
                    "description": "Relevant background context truncated to the configured character limit.",
                },
            },
            "required": ["question"],
        }

        async def _consult(
            question: str,
            agent_context: AgentContext | None = None,
            **kwargs: Any,
        ) -> dict[str, Any]:
            current_used = self._get_used(agent_context)
            if current_used >= self.max_consultations:
                return {
                    "advice": f"Consultation budget exhausted (limit: {self.max_consultations}).",
                    "consultations_used": current_used,
                    "consultations_remaining": 0,
                    "budget_exhausted": True,
                }
            used = self._increment_used(agent_context)
            remaining = self.max_consultations - used

            raw_context = kwargs.get("context", kwargs.get("context_summary", kwargs.get("relevant_context", "")))
            context_text = "" if raw_context is None else str(raw_context)
            truncated = context_text[: self.max_context_chars]
            prompt = f"Context:\n{truncated}\n\nQuestion:\n{question}" if truncated else question
            advice_text = await self._stream_advice(
                (AgentMessage(role="user", content=prompt),),
                agent_context,
            )
            return {
                "advice": advice_text,
                "consultations_used": used,
                "consultations_remaining": remaining,
            }

        _consult.__name__ = self.name
        _consult.__doc__ = self.description
        return Tool(
            _consult,
            name=self.name,
            description=self.description,
            input_schema=tool_schema,
        )

    async def aclose(self) -> None:
        """Close the wrapped advisor provider quietly."""
        await aclose_quietly(self.advisor_provider)

    def _scope_key(self, agent_context: AgentContext | None) -> str:
        effective = agent_context or AgentContext.current()
        if effective is not None:
            if effective.turn_id:
                return f"turn:{effective.turn_id}"
            if effective.session_id:
                return f"session:{effective.session_id}"
        return "__default__"

    def _get_used(self, agent_context: AgentContext | None) -> int:
        turn_counts = _TURN_CONSULTATION_COUNTS.get()
        if turn_counts is not None:
            return turn_counts.get(id(self), 0)
        key = self._scope_key(agent_context)
        with self._scoped_counts_lock:
            return self._scoped_counts.get(key, 0)

    def _increment_used(self, agent_context: AgentContext | None) -> int:
        turn_counts = _TURN_CONSULTATION_COUNTS.get()
        if turn_counts is not None:
            used = turn_counts.get(id(self), 0) + 1
            turn_counts[id(self)] = used
            return used
        key = self._scope_key(agent_context)
        with self._scoped_counts_lock:
            used = self._scoped_counts.get(key, 0) + 1
            self._scoped_counts[key] = used
            self._scoped_counts.move_to_end(key)
            while len(self._scoped_counts) > _MAX_SCOPED_CONSULTATION_KEYS:
                self._scoped_counts.popitem(last=False)
            return used

    async def _stream_advice(self, messages: Sequence[AgentMessage], context: AgentContext | None) -> str:
        start_batches = getattr(self.advisor_provider, "stream_chat_batches", None)
        chunks: list[str] = []
        if callable(start_batches):
            batch_stream = cast("BatchedModelProvider", self.advisor_provider).stream_chat_batches(
                messages, (), self.system_instruction, context=context
            )
            try:
                async for batch in batch_stream:
                    chunks.extend(
                        delta.text
                        for delta in batch
                        if not delta.raw_started and delta.event_type == "delta" and delta.text
                    )
            finally:
                await aclose_quietly(batch_stream)
        else:
            delta_stream = cast("ModelProvider", self.advisor_provider).stream_chat(
                messages, (), self.system_instruction, context=context
            )
            try:
                chunks.extend(
                    [
                        delta.text
                        async for delta in delta_stream
                        if not delta.raw_started and delta.event_type == "delta" and delta.text
                    ]
                )
            finally:
                await aclose_quietly(delta_stream)
        return "".join(chunks)


class ClassifierToolGateHook(BaseRuntimeHook):
    """Fail-closed ``before_tool`` authorization hook delegating to a ``ClassifierToolGate``."""

    def __init__(self, gate: Any) -> None:
        if gate is None or not callable(getattr(gate, "evaluate", None)):
            raise TypeError("ClassifierToolGateHook gate must expose an evaluate() method")
        self._gate = gate

    async def before_tool(self, call: ToolCall, tool: Tool | None, ctx: HookContext) -> ToolHookVerdict:
        """Evaluate tool invocation safety and fail closed to ``block`` on refusal, unknown verdict, or error."""
        owner = ctx.agent_context.identity.owner_key() if ctx.agent_context is not None else None
        gate_context: dict[str, Any] = {
            "turn_id": ctx.turn_id,
            "session_id": ctx.session_id,
            "agent_name": ctx.agent_name,
            "owner": owner,
        }
        try:
            decision = await maybe_await(self._gate.evaluate(tool=call.name, args=call.arguments, context=gate_context))
        except Exception as exc:
            _LOGGER.warning("ClassifierToolGateHook evaluation failed for tool %s", call.name, exc_info=True)
            detail = str(exc) or type(exc).__name__
            return ToolHookVerdict(action="block", reason=f"Tool gate evaluation failed: {detail}")

        if isinstance(decision, str):
            raw_action: Any = decision
            reason = ""
        else:
            raw_action = getattr(decision, "action", None)
            raw_reason = getattr(decision, "reason", "")
            reason = raw_reason if isinstance(raw_reason, str) else str(raw_reason or "")

        if raw_action == "allow":
            return ToolHookVerdict(action="allow")
        if raw_action == "confirm":
            return ToolHookVerdict(
                action="confirm",
                reason=reason or f"Confirmation required for tool '{call.name}'",
            )
        if raw_action == "block":
            return ToolHookVerdict(
                action="block",
                reason=reason or f"Tool '{call.name}' blocked by policy",
            )
        return ToolHookVerdict(
            action="block",
            reason=reason or f"Unknown tool gate verdict: {raw_action!r}",
        )


@contextmanager
def _bind_turn_consultation_scope() -> Iterator[None]:
    """Bind a fresh per-turn consultation counter map for ``ModelConsultTool`` instances."""
    token = _TURN_CONSULTATION_COUNTS.set({})
    try:
        yield
    finally:
        _TURN_CONSULTATION_COUNTS.reset(token)


def _pair_safe_trim(
    messages: Sequence[AgentMessage],
    *,
    max_messages: int | None = None,
    max_payload_bytes: int | None = None,
) -> tuple[AgentMessage, ...]:
    """Trim oldest non-system units while keeping every assistant ``tool_calls`` paired with its tool results."""
    msg_list = list(messages)
    count = len(msg_list)
    if count == 0:
        return ()

    msg_bytes = [len(encode_json_bytes(msg)) for msg in msg_list] if max_payload_bytes is not None else []
    total_bytes = sum(msg_bytes)

    needs_msg_trim = max_messages is not None and count > max_messages
    needs_byte_trim = max_payload_bytes is not None and total_bytes > max_payload_bytes
    if not needs_msg_trim and not needs_byte_trim:
        return tuple(msg_list)

    units: list[list[int]] = []
    idx = 0
    while idx < count:
        msg = msg_list[idx]
        if msg.role == "system":
            idx += 1
            continue
        if msg.role == "assistant" and msg.tool_calls:
            call_ids = {tc.id for tc in msg.tool_calls}
            group = [idx]
            lookahead = idx + 1
            while lookahead < count:
                candidate = msg_list[lookahead]
                if candidate.role == "tool" and (candidate.tool_call_id in call_ids or candidate.tool_call_id is None):
                    group.append(lookahead)
                    lookahead += 1
                else:
                    break
            units.append(group)
            idx = lookahead
            continue
        units.append([idx])
        idx += 1

    active = [True] * count
    remaining_count = count
    remaining_bytes = total_bytes

    for unit in units:
        over_messages = max_messages is not None and remaining_count > max_messages
        over_bytes = max_payload_bytes is not None and remaining_bytes > max_payload_bytes
        if not over_messages and not over_bytes:
            break
        for pos in unit:
            active[pos] = False
            remaining_count -= 1
            if max_payload_bytes is not None:
                remaining_bytes -= msg_bytes[pos]

    return tuple(msg for pos, msg in enumerate(msg_list) if active[pos])
