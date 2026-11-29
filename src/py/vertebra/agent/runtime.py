"""Multi-turn AgentRuntime, ConfirmationGate, ModelProvider, and streaming frames.

This module provides the core execution harness for autonomous agents and agent groups,
managing model generation, parallel tool execution, retry backoff, and human-in-the-loop gates.
"""

import asyncio
import dataclasses
import os
import random
import secrets
import threading
import time
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import aclosing, suppress
from copy import deepcopy
from datetime import UTC, datetime
from functools import partial
from typing import Any, Literal, Protocol, cast, runtime_checkable

import anyio
import msgspec

from vertebra.agent.agents import (
    DEFAULT_AGENT_MODEL,
    TRANSFER_TOOL_NAME,
    Agent,
    AgentGroup,
    AgentMessage,
    ProviderReplay,
)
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
    "BatchedModelProvider",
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


class GoogleGenAIProvider:
    """Stream Gemini responses through the Developer or Vertex AI API."""

    def __init__(
        self,
        model: str | None = None,
        api_key: str | None = None,
        client: Any | None = None,
        *,
        vertexai: bool | None = None,
        project: str | None = None,
        location: str | None = None,
        api_mode: Literal["generate_content", "interactions"] = "generate_content",
        thinking: bool = False,
        replay_scope: str | None = None,
    ) -> None:
        if api_mode not in ("generate_content", "interactions"):
            raise ValueError("Unknown Gemini API mode")
        self.model = model if model is not None else ("gemini-4-neon" if thinking else DEFAULT_AGENT_MODEL)
        self._thinking_level = ("HIGH" if thinking else "LOW") if model is None else None
        sdk_config = getattr(client, "_api_client", None)
        sdk_vertex = getattr(client, "vertexai", getattr(sdk_config, "vertexai", None))
        sdk_project = getattr(sdk_config, "project", None)
        sdk_location = getattr(sdk_config, "location", None)
        if (
            (vertexai is not None and sdk_vertex is not None and vertexai != sdk_vertex)
            or (project and sdk_project and project != sdk_project)
            or (location and sdk_location and location != sdk_location)
        ):
            raise ValueError("Google provider configuration does not match the injected SDK client")
        unknown_backend = (
            client is not None and sdk_vertex is None and not (vertexai is not None or project or location)
        )
        if vertexai is None:
            env_vertex = os.getenv("GOOGLE_GENAI_USE_ENTERPRISE", os.getenv("GOOGLE_GENAI_USE_VERTEXAI", ""))
            vertexai = (
                bool(sdk_vertex)
                if sdk_vertex is not None
                else bool(project or location or env_vertex.lower() in ("true", "1"))
            )
        if vertexai:
            project = project or sdk_project or os.getenv("GOOGLE_CLOUD_PROJECT")
            location = location or sdk_location or os.getenv("GOOGLE_CLOUD_LOCATION")
            if (
                api_mode == "interactions" or self.model in (DEFAULT_AGENT_MODEL, "gemini-4-neon")
            ) and location not in ("global", "us", "eu"):
                raise ValueError("Vertex AI requires a location of global, us, or eu for the selected API or model")
            if api_key is not None and (project is not None or location is not None):
                raise ValueError("Use Google Cloud credentials with a Vertex AI project or location")
        elif project is not None or location is not None:
            raise ValueError("A Google Cloud project or location requires Vertex AI")
        self.api_key = api_key
        self.vertexai = vertexai
        self.project = project
        self.location = location
        self.api_mode = api_mode
        self.provider_name = "gcp.vertex_ai" if vertexai else "gcp.gen_ai" if unknown_backend else "gcp.gemini"
        self.operation = "generate_content"
        scope = replay_scope if replay_scope is not None else (secrets.token_hex(8) if client is not None else "")
        self.replay_key = f"{self.provider_name}:{api_mode}:{project or ''}:{location or ''}:{scope}"
        self._client = client
        self._owns_client = client is None

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Stream text, complete tool calls, and measured usage with opaque replay."""
        client = self._get_client()
        aio = getattr(client, "aio", client)
        instruction = "\n\n".join(
            part for part in (system_instruction, *(msg.content for msg in messages if msg.role == "system")) if part
        )
        stream = (
            self._stream_interactions(aio, messages, tools, instruction)
            if self.api_mode == "interactions"
            else self._stream_generate_content(aio, messages, tools, instruction)
        )
        async with aclosing(stream):
            async for delta in stream:
                yield delta

    async def aclose(self) -> None:
        """Close an internally constructed SDK client."""
        if self._owns_client and self._client is not None:
            client, self._client = self._client, None
            try:
                await client.aio.aclose()
            finally:
                client.close()

    def _get_client(self) -> Any:
        if self._client is not None:
            return self._client
        genai_module = ensure_module("google.genai", package="google-genai", extra="google-genai")
        self._client = genai_module.Client(
            api_key=self.api_key,
            enterprise=self.vertexai,
            project=self.project,
            location=self.location,
            http_options={"retry_options": {"attempts": 1}},
        )
        return self._client

    async def _stream_generate_content(
        self, aio: Any, messages: Sequence[AgentMessage], tools: Sequence[Tool], instruction: str
    ) -> AsyncGenerator[ModelDelta]:
        declarations = [
            {"name": tool.name, "description": tool.description, "parameters_json_schema": tool.input_schema}
            for tool in tools
        ]
        config: dict[str, Any] = {"automatic_function_calling": {"disable": True}}
        if self._thinking_level is not None:
            config["thinking_config"] = {"thinking_level": self._thinking_level}
        if declarations:
            config["tools"] = [{"function_declarations": declarations}]
        if instruction:
            config["system_instruction"] = instruction
        stream = await aio.models.generate_content_stream(
            model=self.model, contents=self._generate_content_history(messages), config=config
        )
        usage = None
        finish_reason = None
        response_model = None
        first_chunk = True
        parts: list[dict[str, Any]] = []
        pending_text: list[str] = []
        pending_thought: bool | None = None
        calls: list[ModelDelta] = []
        call_ids: dict[str, str | None] = {}
        async with aclosing(stream):
            async for chunk in stream:
                if first_chunk:
                    first_chunk = False
                    yield ModelDelta(event_type="usage", raw_started=True)
                usage = chunk.usage_metadata if chunk.usage_metadata is not None else usage
                response_model = chunk.model_version or response_model
                if chunk.prompt_feedback is not None and chunk.prompt_feedback.block_reason is not None:
                    finish_reason = chunk.prompt_feedback.block_reason.value
                for candidate in (chunk.candidates or ())[:1]:
                    if candidate.finish_reason is not None:
                        finish_reason = candidate.finish_reason.value
                    for part in (candidate.content.parts or ()) if candidate.content is not None else ():
                        dumped = part.model_dump(mode="json", exclude_none=True)
                        thought: bool | None = (
                            bool(dumped.get("thought"))
                            if "text" in dumped and dumped.keys() <= {"text", "thought"}
                            else None
                        )
                        if thought != pending_thought:
                            if pending_thought is not None:
                                parts.append(self._text_run_part(pending_text, pending_thought))
                                pending_text = []
                            pending_thought = thought
                        if thought is None:
                            parts.append(dumped)
                        else:
                            pending_text.append(dumped["text"])
                        if part.text:
                            yield ModelDelta(event_type="thought" if part.thought else "delta", text=part.text)
                        call = part.function_call
                        if call is not None:
                            if not call.name or call.partial_args or call.will_continue:
                                raise ValueError("Gemini returned an incomplete function call")
                            call_id = call.id or f"google-{secrets.token_hex(8)}"
                            call_ids[call_id] = call.id
                            calls.append(
                                ModelDelta(
                                    event_type="tool_call",
                                    tool_name=call.name,
                                    call_id=call_id,
                                    arguments=call.args or {},
                                )
                            )

        if pending_thought is not None:
            parts.append(self._text_run_part(pending_text, pending_thought))
        measured = None
        if usage is not None:
            input_tokens = usage.prompt_token_count
            if input_tokens is not None:
                input_tokens += usage.tool_use_prompt_token_count or 0
            measured = self._usage(
                input_tokens, usage.candidates_token_count, usage.thoughts_token_count, usage.cached_content_token_count
            )
        yield ModelDelta(
            event_type="usage",
            usage=measured,
            response_model=response_model,
            finish_reason=finish_reason,
            provider_metadata={"parts": parts, "call_ids": call_ids} if finish_reason == "STOP" and parts else None,
        )
        if finish_reason != "STOP":
            raise ValueError("Gemini GenerateContent did not complete successfully")
        for call in calls:
            yield call

    @staticmethod
    def _text_run_part(fragments: list[str], thought: bool) -> dict[str, Any]:
        """Build one replay part from a run of adjacent unsigned text fragments."""
        part: dict[str, Any] = {"text": "".join(fragments)}
        if thought:
            part["thought"] = True
        return part

    def _generate_content_history(self, messages: Sequence[AgentMessage]) -> list[dict[str, Any]]:
        contents: list[dict[str, Any]] = []
        call_ids: dict[str, str | None] = {}
        previous_role = None
        for message in messages:
            if message.role == "system":
                continue
            replay = self._replay(message)
            if replay is not None and message.role == "assistant":
                contents.append({"role": "model", "parts": replay["parts"]})
                call_ids.update(replay["call_ids"])
            elif message.role == "tool":
                name, call_id, value, is_error = self._tool_result(message)
                response = {"name": name, "response": {"error" if is_error else "output": value}}
                native_id = call_ids.get(call_id, call_id)
                if native_id:
                    response["id"] = native_id
                part = {"function_response": response}
                if previous_role == "tool":
                    contents[-1]["parts"].append(part)
                else:
                    contents.append({"role": "user", "parts": [part]})
            else:
                parts: list[dict[str, Any]] = [{"text": message.content}] if message.content else []
                parts.extend(
                    {"function_call": {"id": call.id, "name": call.name, "args": call.arguments}}
                    for call in message.tool_calls
                )
                if parts:
                    contents.append({"role": "model" if message.role == "assistant" else "user", "parts": parts})
            previous_role = message.role
        return contents

    async def _stream_interactions(
        self, aio: Any, messages: Sequence[AgentMessage], tools: Sequence[Tool], instruction: str
    ) -> AsyncGenerator[ModelDelta]:
        config = {"generation_config": {"thinking_level": self._thinking_level.lower()}} if self._thinking_level else {}
        stream = await aio.interactions.create(
            model=self.model,
            input=self._interaction_history(messages),
            tools=[
                {
                    "type": "function",
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.input_schema,
                }
                for tool in tools
            ],
            system_instruction=instruction,
            store=False,
            stream=True,
            **config,
        )
        steps: dict[int, dict[str, Any]] = {}
        arguments: dict[int, list[str]] = {}
        text_fragments: dict[int, list[str]] = {}
        open_steps: set[int] = set()
        ordered_steps: list[dict[str, Any]] = []
        usage_snapshots: list[GenAiUsage | None] = []
        streamed_text: list[str] = []
        terminal = None
        response_model = None
        first_chunk = True
        async with stream:
            async for event in stream:
                if first_chunk:
                    first_chunk = False
                    yield ModelDelta(event_type="usage", raw_started=True)
                match event.event_type:
                    case "step.start":
                        step = event.step.model_dump(mode="json", exclude_none=True)
                        steps[event.index] = step
                        text_fragments.pop(event.index, None)
                        open_steps.add(event.index)
                        if initial_text := self._interaction_text([step]):
                            streamed_text.append(initial_text)
                            yield ModelDelta(event_type="delta", text=initial_text)
                    case "step.delta":
                        part = event.delta
                        step = steps[event.index]
                        match part.type:
                            case "text":
                                if part.text:
                                    fragments = text_fragments.get(event.index)
                                    if fragments is None:
                                        content = step.setdefault("content", [])
                                        if content and content[-1]["type"] == "text":
                                            fragments = [content[-1]["text"]]
                                        else:
                                            content.append({"type": "text", "text": ""})
                                            fragments = []
                                        text_fragments[event.index] = fragments
                                    fragments.append(part.text)
                                    streamed_text.append(part.text)
                                    yield ModelDelta(event_type="delta", text=part.text)
                            case "thought_signature":
                                step["signature"] = part.signature
                            case "thought_summary":
                                if part.content is not None:
                                    step.setdefault("summary", []).append(
                                        part.content.model_dump(mode="json", exclude_none=True)
                                    )
                                    if part.content.type == "text" and part.content.text:
                                        yield ModelDelta(event_type="thought", text=part.content.text)
                            case "arguments_delta":
                                arguments.setdefault(event.index, []).append(part.arguments or "")
                    case "step.stop":
                        open_steps.remove(event.index)
                        if (fragments := text_fragments.pop(event.index, None)) is not None:
                            steps[event.index]["content"][-1]["text"] = "".join(fragments)
                        if event.index in arguments:
                            decoded = decode_json("".join(arguments.pop(event.index)) or "{}")
                            if not isinstance(decoded, dict):
                                raise ValueError("Gemini Interactions function arguments must be a JSON object")
                            steps[event.index]["arguments"] = decoded
                    case "interaction.created":
                        response_model = event.interaction.model
                    case "interaction.completed":
                        terminal = event.interaction
                        if open_steps and terminal.steps is None:
                            raise ValueError("Gemini Interactions completed with unfinished steps")
                        hop_steps = (
                            [
                                item.model_dump(mode="json", exclude_none=True)
                                for item in terminal.steps
                                if item.type != "user_input"
                            ]
                            if terminal.steps is not None
                            else [steps[index] for index in sorted(steps)]
                        )
                        if terminal.steps is not None:
                            complete_text = self._interaction_text(hop_steps)
                            published_text = "".join(streamed_text)
                            if not complete_text.startswith(published_text):
                                raise ValueError("Gemini Interactions terminal text differs from streamed text")
                            if missing_text := complete_text[len(published_text) :]:
                                yield ModelDelta(event_type="delta", text=missing_text)
                        ordered_steps.extend(hop_steps)
                        usage = terminal.usage
                        usage_snapshots.append(
                            self._usage(
                                usage.total_input_tokens,
                                usage.total_output_tokens,
                                usage.total_thought_tokens,
                                usage.total_cached_tokens,
                            )
                            if usage is not None
                            else None
                        )
                        steps.clear()
                        arguments.clear()
                        text_fragments.clear()
                        open_steps.clear()
                        streamed_text.clear()
                    case "error":
                        raise ValueError("Gemini Interactions returned a stream error")
        if terminal is None:
            raise ValueError("Gemini Interactions stream ended before completion")
        calls = [step for step in ordered_steps if step["type"] == "function_call"]
        success = not open_steps and terminal.status == ("requires_action" if calls else "completed")
        reports = [usage for usage in usage_snapshots if usage is not None]
        measured = (
            GenAiUsage(
                input_tokens=sum(usage.input_tokens for usage in reports),
                output_tokens=sum(usage.output_tokens for usage in reports),
                thought_tokens=sum(usage.thought_tokens for usage in reports),
                cached_input_tokens=sum(usage.cached_input_tokens for usage in reports),
            )
            if len(reports) == len(usage_snapshots)
            else None
        )
        yield ModelDelta(
            event_type="usage",
            response_model=terminal.model or response_model,
            finish_reason=terminal.status,
            usage=measured,
            provider_metadata={"steps": ordered_steps} if success and ordered_steps else None,
        )
        if not success:
            raise ValueError("Gemini Interactions did not complete successfully")
        for call in calls:
            yield ModelDelta(
                event_type="tool_call",
                tool_name=call["name"],
                call_id=call["id"],
                arguments=call["arguments"],
            )

    @staticmethod
    def _interaction_text(steps: Sequence[dict[str, Any]]) -> str:
        return "".join(
            part["text"]
            for step in steps
            if step["type"] == "model_output"
            for part in step.get("content", ())
            if part["type"] == "text"
        )

    def _interaction_history(self, messages: Sequence[AgentMessage]) -> list[dict[str, Any]]:
        steps: list[dict[str, Any]] = []
        for message in messages:
            replay = self._replay(message)
            if replay is not None and message.role == "assistant":
                steps.extend(replay["steps"])
            elif message.role == "tool":
                name, call_id, value, is_error = self._tool_result(message)
                steps.append(
                    {
                        "type": "function_result",
                        "call_id": call_id,
                        "name": name,
                        "is_error": is_error,
                        "result": msgspec.to_builtins(value) if isinstance(value, (str, dict)) else encode_json(value),
                    }
                )
            elif message.role in ("user", "assistant"):
                if message.content:
                    kind = "user_input" if message.role == "user" else "model_output"
                    steps.append({"type": kind, "content": [{"type": "text", "text": message.content}]})
                steps.extend(
                    {"type": "function_call", "name": call.name, "id": call.id, "arguments": call.arguments}
                    for call in message.tool_calls
                )
        return steps

    def _replay(self, message: AgentMessage) -> dict[str, Any] | None:
        replay = message.provider_replay
        if replay is not None and replay.provider_key == self.replay_key and replay.model == self.model:
            return replay.state
        return None

    @staticmethod
    def _tool_result(message: AgentMessage) -> tuple[str, str, Any, bool]:
        result = message.tool_result
        if result is not None:
            return result.name, result.call_id, result.error if result.is_error else result.output, result.is_error
        return message.name or "", message.tool_call_id or "", message.content, False

    @staticmethod
    def _usage(
        input_tokens: int | None, output_tokens: int | None, thought_tokens: int | None, cached_tokens: int | None
    ) -> GenAiUsage | None:
        if input_tokens is None or output_tokens is None:
            return None
        return GenAiUsage(
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            thought_tokens=thought_tokens or 0,
            cached_input_tokens=cached_tokens or 0,
        )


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
        self._lock = threading.Lock()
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
        bound_arguments = deepcopy(dict(arguments))
        token = secrets.token_urlsafe(16)
        with self._lock:
            now_s = float(self._clock())
            self._reserve_slot_locked(int(now_s * 1000))
            ticket = ConfirmationTicket(
                token=token,
                tool_name=tool_name,
                call_id=call_id,
                arguments=bound_arguments,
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
            bound_payload = deepcopy(dict(payload)) if payload is not None else {}
            normalized_target = "*" if target == "*" else target.upper()
            with self._lock:
                now_s = float(self._clock())
                if token not in self._tickets:
                    self._reserve_slot_locked(int(now_s * 1000))
                self._tickets[token] = ConfirmationTicket(
                    token=token,
                    tool_name=normalized_target,
                    call_id="direct",
                    arguments=bound_payload,
                    owner_id=owner_id,
                    status="approved",
                    created_at_iso=datetime.fromtimestamp(now_s, tz=UTC).isoformat(),
                    expires_at_unix_ms=int((now_s + self.ttl_seconds) * 1000),
                )
                if target == "*" and payload is None:
                    self._wildcard_payload_tokens.add(token)
                else:
                    self._wildcard_payload_tokens.discard(token)
                return True

        with self._lock:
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
        with self._lock:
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
        with self._lock:
            return self._approved_locked(token, owner_id=owner_id, target=target, payload=payload)

    def consume(
        self,
        token: str | None,
        *,
        target: str = "*",
        payload: Mapping[str, Any] | None = None,
        owner_id: str | None = None,
    ) -> bool:
        """Atomically verify and consume a single-use approved confirmation ticket."""
        with self._lock:
            if not self._approved_locked(token, owner_id=owner_id, target=target, payload=payload):
                return False
            assert token is not None
            self._tickets[token] = msgspec.structs.replace(self._tickets[token], status="consumed")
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
        with self._lock:
            return self._call_approval_locked(token, tool_name, arguments, owner_id, scope)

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
        with self._lock:
            if not self._call_approval_locked(token, tool_name, arguments, owner_id, scope):
                return False
            assert token is not None
            self._tickets[token] = msgspec.structs.replace(self._tickets[token], status="consumed")
            return True

    def consume_call_approvals(
        self,
        approvals: Sequence[tuple[str, str, Mapping[str, Any], tuple[str, str, str] | None]],
        *,
        owner_id: str | None = None,
    ) -> bool:
        """Atomically verify and consume a batch of single-use approved tickets, all or nothing.

        Args:
            approvals: One ``(token, tool_name, arguments, scope)`` tuple per tool call.
            owner_id: Caller ownership key every ticket must match.

        Returns:
            True when every tuple passes the ``can_consume_call_approval`` rules and all tokens are
            distinct, in which case every ticket is marked consumed. False otherwise, with no ticket
            consumed. An empty batch returns True.
        """
        with self._lock:
            if len({approval[0] for approval in approvals}) != len(approvals):
                return False
            for token, tool_name, arguments, scope in approvals:
                if not self._call_approval_locked(token, tool_name, arguments, owner_id, scope):
                    return False
            for approval in approvals:
                token = approval[0]
                self._tickets[token] = msgspec.structs.replace(self._tickets[token], status="consumed")
            return True

    def get_ticket(self, token: str) -> ConfirmationTicket | None:
        """Retrieve ticket details by token, transitioning expired tickets."""
        with self._lock:
            return self._refresh_ticket(token)

    @staticmethod
    def arguments_equal(left: Any, right: Any) -> bool:
        """Compare approved values recursively without Python cross-type scalar coercion.

        The gate calls this while holding its ticket lock, so a user-defined ``__eq__`` reached
        through the compared values must not call back into the gate.
        """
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

    def _approved_locked(
        self,
        token: str | None,
        *,
        owner_id: str | None,
        target: str | None,
        payload: Mapping[str, Any] | None,
    ) -> bool:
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

    def _call_approval_locked(
        self,
        token: str | None,
        tool_name: str,
        arguments: Mapping[str, Any],
        owner_id: str | None,
        scope: tuple[str, str, str] | None,
    ) -> bool:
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

    def _reserve_slot_locked(self, now_ms: int) -> None:
        if len(self._tickets) < self.max_tickets:
            return
        self._prune_inactive(now_ms)
        if len(self._tickets) >= self.max_tickets:
            msg = f"ConfirmationGate capacity of {self.max_tickets} active tickets exceeded"
            raise ConfirmationCapacityError(msg)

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

    def push(self, frame: AgentStreamFrame) -> None:
        """Queue a frame and wake a parked consumer."""
        self._items.append(frame)
        reader = self._reader
        if reader is not None:
            self._reader = None
            if not reader.done():
                reader.set_result(None)

    @property
    def congested(self) -> bool:
        """Whether the queue holds at least `limit` frames."""
        return len(self._items) >= self._limit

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


class AgentRuntime:
    """Multi-turn execution runtime with parallel tools, confirmation gates, and retry backoff."""

    def __init__(
        self,
        agent: Agent | AgentGroup | None = None,
        model_provider: ModelProvider | BatchedModelProvider | None = None,
        confirmation_gate: ConfirmationGate | None = None,
        retry_policy: RetryPolicy | None = None,
        default_budget: TurnBudget | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
        compaction_hook: Callable[[list[AgentMessage]], Sequence[AgentMessage]] | None = None,
        *,
        default_agent: Agent | None = None,
        agent_group: AgentGroup | None = None,
        model_providers: Mapping[str, ModelProvider | BatchedModelProvider] | None = None,
    ) -> None:
        target_agent = agent or agent_group or default_agent or Agent(name="default_agent")
        self.agent = target_agent
        self.model_provider = model_provider
        self.model_providers = dict(model_providers or {})
        self.confirmation_gate = confirmation_gate if confirmation_gate is not None else ConfirmationGate()
        self.retry_policy = retry_policy if retry_policy is not None else RetryPolicy()
        self.default_budget = default_budget if default_budget is not None else TurnBudget()
        self.telemetry = telemetry if telemetry is not None else AgentTelemetryRecorder()
        self.compaction_hook = compaction_hook

    async def run_turn(
        self,
        request: TurnRequest,
        *,
        context: AgentContext | None = None,
    ) -> TurnResponse:
        """Run a conversation turn to completion or until a confirmation is required."""
        return await self._run_turn(request, context, None)

    async def stream_turn(
        self,
        request: TurnRequest,
        *,
        context: AgentContext | None = None,
        on_complete: Callable[[TurnResponse], Awaitable[None]] | None = None,
    ) -> AsyncGenerator[AgentStreamFrame]:
        """Stream a turn and await persistence before emitting its terminal frame."""
        relay = _TurnRelay()

        async def produce() -> TurnResponse:
            try:
                return await self._run_turn(request, context, relay)
            finally:
                relay.close()

        producer = asyncio.create_task(produce())
        try:
            while frames := await relay.take():
                for frame in frames:
                    yield frame
            response = await producer
            if on_complete is not None:
                await on_complete(response)
            yield self._terminal_frame(response)
        finally:
            if not producer.done():
                producer.cancel()
                with anyio.CancelScope(shield=True), suppress(asyncio.CancelledError):
                    await producer
            elif not producer.cancelled():
                producer.exception()

    async def _run_turn(
        self,
        request: TurnRequest,
        context: AgentContext | None,
        relay: _TurnRelay | None,
    ) -> TurnResponse:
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
        model_costs: list[float | None] = []
        ticket: ConfirmationTicket | None = None
        status: Literal["completed", "confirmation_required", "budget_exceeded", "cancelled", "error"] = "completed"
        step_text: list[str] = []
        replay: ProviderReplay | None = None
        provider_key: Any = None
        model = active_agent.model

        def on_delta(delta: ModelDelta) -> None:
            nonlocal replay
            if delta.provider_metadata is not None and isinstance(provider_key, str):
                replay = ProviderReplay(provider_key=provider_key, model=model, state=delta.provider_metadata)
            event_type = delta.event_type
            if (event_type == "delta" or event_type == "thought") and delta.text:
                if event_type == "delta":
                    step_text.append(delta.text)
                if relay is not None:
                    relay.push(
                        AgentStreamFrame(
                            turn_id=turn_id,
                            event_type=event_type,
                            agent_name=active_agent.name,
                            text=delta.text,
                        )
                    )

        turn_outcome: dict[str, str] = {}
        with self.telemetry.span_turn(active_agent.name, session_id, turn_id, outcome=turn_outcome):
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
                    step_text = []
                    replay = None
                    if provider is not None:
                        model = getattr(provider, "model", active_agent.model)
                        provider_key = getattr(provider, "replay_key", None)
                        provider_messages = self._filter_provider_replay(messages, provider_key, model)
                        observation: dict[str, Any] = {}
                        try:
                            with self.telemetry.span_model(
                                model,
                                agent_name=active_agent.name,
                                system=getattr(provider, "provider_name", type(provider).__name__),
                                operation=getattr(provider, "operation", "chat"),
                                streaming=True,
                            ) as observation:
                                for delta in await self._consume_model(
                                    provider,
                                    provider_messages,
                                    tools,
                                    active_agent,
                                    context,
                                    deadline,
                                    observation,
                                    on_delta,
                                    relay,
                                ):
                                    assert delta.call_id is not None and delta.tool_name is not None
                                    step_calls.append(
                                        ToolCall(
                                            id=delta.call_id,
                                            name=delta.tool_name,
                                            arguments=delta.arguments or {},
                                        )
                                    )
                        except _TurnCancelled:
                            replay = None
                            status = "cancelled"
                        except Exception:
                            replay = None
                            status = "budget_exceeded" if anyio.current_time() >= deadline else "error"
                        usage = self._add_usage(usage, observation.get("usage"))
                        model_costs.append(observation.get("resolved_cost_usd"))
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
                if relay is not None:
                    for call in step_calls:
                        relay.push(
                            AgentStreamFrame(
                                turn_id=turn_id,
                                event_type="tool_call",
                                agent_name=active_agent.name,
                                tool_name=call.name,
                                call_id=call.id,
                                payload=deepcopy(call.arguments),
                            )
                        )
                    if relay.congested:
                        await relay.wait_drained()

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
                            execute_tool_calls,
                            {tool.name: tool for tool in tools},
                            step_calls,
                            context=context,
                            span_for_call=partial(self.telemetry.span_tool, agent_name=active_agent.name),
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

                if relay is not None:
                    for result in step_results:
                        relay.push(
                            AgentStreamFrame(
                                turn_id=turn_id,
                                event_type="tool_result",
                                agent_name=active_agent.name,
                                tool_name=result.name,
                                call_id=result.call_id,
                                payload={"output": result.output, "error": result.error, "is_error": result.is_error},
                            )
                        )
                    if relay.congested:
                        await relay.wait_drained()
                if isinstance(self.agent, AgentGroup):
                    for result in step_results:
                        if result.name == TRANSFER_TOOL_NAME and isinstance(result.output, dict):
                            target_name = result.output.get("target_agent")
                            target = self.agent.get_agent(target_name) if isinstance(target_name, str) else None
                            if target is not None:
                                active_agent = target
                                if relay is not None:
                                    relay.push(
                                        AgentStreamFrame(
                                            turn_id=turn_id,
                                            event_type="agent_transfer",
                                            agent_name=active_agent.name,
                                            text=f"Transferred to {active_agent.name}",
                                        )
                                    )
                                break
                if resume_prompt:
                    messages.append(AgentMessage(role="user", content=resume_prompt))
                    resume_prompt = ""
            else:
                status = "budget_exceeded"
            turn_outcome["status"] = status

        return TurnResponse(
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
            cost_usd=sum(cost for cost in model_costs if cost is not None)
            if model_costs and None not in model_costs
            else None,
        )

    async def _consume_model(
        self,
        provider: ModelProvider | BatchedModelProvider,
        messages: Sequence[AgentMessage],
        tools: list[Tool],
        agent: Agent,
        context: AgentContext | None,
        deadline: float,
        observation: dict[str, Any],
        on_delta: Callable[[ModelDelta], None],
        relay: _TurnRelay | None,
    ) -> list[ModelDelta]:
        """Drive one model step with retries and return its validated tool calls."""
        start_batches: Callable[..., AsyncIterator[Sequence[ModelDelta]]] | None = getattr(
            provider, "stream_chat_batches", None
        )
        instruction = agent.system_instruction
        start = time.perf_counter()
        progress = False
        calls: dict[str, ModelDelta] = {}

        def accept(delta: ModelDelta) -> None:
            nonlocal progress
            if delta.raw_started:
                return
            if delta.usage is not None:
                observation["usage"] = self._add_usage(observation["usage"], delta.usage)
            if delta.response_model is not None:
                observation["response_model"] = delta.response_model
            if delta.finish_reason is not None:
                observation["finish_reason"] = delta.finish_reason
            if delta.cost_usd is not None:
                observation["cost_usd"] = delta.cost_usd
            if not progress and (
                delta.text
                or delta.usage is not None
                or delta.provider_metadata is not None
                or delta.cost_usd is not None
            ):
                progress = True
            if delta.event_type != "tool_call":
                on_delta(delta)
                return
            if (
                not isinstance(delta.call_id, str)
                or not delta.call_id
                or not isinstance(delta.tool_name, str)
                or not delta.tool_name
                or (delta.arguments is not None and not isinstance(delta.arguments, dict))
                or delta.call_id in calls
            ):
                raise ValueError("Model produced an invalid or duplicate tool call")
            calls[delta.call_id] = msgspec.structs.replace(delta, provider_metadata=None)
            if delta.provider_metadata is not None:
                on_delta(ModelDelta(event_type="usage", provider_metadata=delta.provider_metadata))

        async def consume() -> None:
            stream: AsyncIterator[Any] = (
                cast(ModelProvider, provider).stream_chat(messages, tools, instruction, context=context)
                if start_batches is None
                else start_batches(messages, tools, instruction, context=context)
            )
            try:
                if start_batches is None:
                    async for delta in stream:
                        if "time_to_first_chunk_seconds" not in observation:
                            observation["time_to_first_chunk_seconds"] = time.perf_counter() - start
                        accept(delta)
                        if relay is not None and relay.congested:
                            await relay.wait_drained()
                else:
                    async for batch in stream:
                        if batch and "time_to_first_chunk_seconds" not in observation:
                            observation["time_to_first_chunk_seconds"] = time.perf_counter() - start
                        for delta in batch:
                            accept(delta)
                        if relay is not None and relay.congested:
                            await relay.wait_drained()
            finally:
                close = getattr(stream, "aclose", None)
                if close is not None:
                    await close()

        attempt = 0
        while True:
            observation["attempt"] = attempt + 1
            progress = False
            calls.clear()
            try:
                await self._await_operation(consume, deadline, context)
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
                attempt += 1
            else:
                return list(calls.values())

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
            if self.confirmation_gate.consume_call_approvals(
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
