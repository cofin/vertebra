"""Anthropic Messages streaming with signed assistant content replay."""

import os
import secrets
from collections.abc import AsyncIterator, Sequence
from typing import Any, Literal, Required, TypedDict

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers._http import HttpProviderTransport, ProviderHTTPError, iter_sse
from vertebra.agent.runtime import ModelDelta
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json, encode_json

__all__ = ("AnthropicOutputConfig", "AnthropicProvider", "AnthropicThinking")

_ANTHROPIC_BASE_URL = "https://api.anthropic.com/v1"
_SUCCESSFUL_STOPS = frozenset({"end_turn", "stop_sequence", "tool_use"})
_BLOCK_TYPES = frozenset({"text", "thinking", "redacted_thinking", "tool_use"})
_BLOCK_DELTAS = {"text_delta": "text", "thinking_delta": "thinking", "signature_delta": "signature"}
_RETRYABLE_ERRORS = {"rate_limit_error": 429, "api_error": 500, "timeout_error": 504, "overloaded_error": 529}


class AnthropicThinking(TypedDict, total=False):
    """Thinking configuration accepted by the selected Claude model."""

    type: Required[Literal["adaptive", "enabled", "disabled"]]
    """Control whether and how the model reasons before responding."""
    budget_tokens: int
    """Token budget for explicit thinking mode."""
    display: Literal["summarized", "omitted"]
    """Display mode for any reasoning summary returned by the API."""


class _OutputFormat(TypedDict):
    type: Literal["json_schema"]
    schema: dict[str, Any]


class AnthropicOutputConfig(TypedDict, total=False):
    """Provider-specific effort and JSON output options."""

    effort: Literal["low", "medium", "high", "xhigh", "max"]
    """Reasoning effort supported by the selected model."""
    format: _OutputFormat
    """JSON Schema for structured output."""


class AnthropicProvider:
    """Stream the Messages API and retain provider-signed content for tool replay."""

    provider_name = "anthropic"

    def __init__(
        self,
        model: str,
        *,
        api_key: str | None = None,
        max_tokens: int = 4096,
        anthropic_version: str = "2023-06-01",
        base_url: str = _ANTHROPIC_BASE_URL,
        thinking: AnthropicThinking | None = None,
        output_config: AnthropicOutputConfig | None = None,
        client: Any | None = None,
        replay_scope: str | None = None,
    ) -> None:
        if max_tokens <= 0:
            raise ValueError("Anthropic max_tokens must be positive")
        self.model = model
        base_url = base_url.rstrip("/")
        self.api_key = (
            api_key
            if api_key is not None
            else (os.getenv("ANTHROPIC_API_KEY") if base_url == _ANTHROPIC_BASE_URL else None)
        )
        self.max_tokens = max_tokens
        self.anthropic_version = anthropic_version
        self.thinking = dict(thinking) if thinking is not None else None
        self.output_config = dict(output_config) if output_config is not None else None
        self.url = f"{base_url}/messages"
        scope = replay_scope if replay_scope is not None else (secrets.token_hex(8) if client is not None else "")
        self.replay_key = f"{self.provider_name}:{self.url}:{scope}"
        self._transport = HttpProviderTransport(client)
        self._client_supplies_auth = client is not None
        self._history_memo = WireHistoryMemo()

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Stream one Messages request and release calls only after message_stop."""
        if not self.api_key and not self._client_supplies_auth:
            raise ValueError("Anthropic requires an API key")
        system = [message.content for message in messages if message.role == "system" and message.content]
        if system_instruction:
            system.insert(0, system_instruction)
        payload: dict[str, Any] = {
            "model": self.model,
            "max_tokens": self.max_tokens,
            "messages": self._history(messages),
            "stream": True,
        }
        if system:
            payload["system"] = "\n\n".join(system)
        if self.thinking is not None:
            payload["thinking"] = self.thinking
        if self.output_config is not None:
            payload["output_config"] = self.output_config
        if tools:
            payload["tools"] = [
                {"name": tool.name, "description": tool.description, "input_schema": tool.input_schema}
                for tool in tools
            ]

        headers = {"anthropic-version": self.anthropic_version}
        if self.api_key:
            headers["x-api-key"] = self.api_key
        blocks: dict[int, dict[str, Any]] = {}
        fragments: dict[int, dict[str, list[str]]] = {}
        open_blocks: set[int] = set()
        arguments: dict[int, list[str]] = {}
        usage: dict[str, Any] = {}
        model: str | None = None
        stop_reason: str | None = None
        first_chunk = True
        async with self._transport.post(self.url, headers=headers, payload=payload) as response:
            async for event_name, data in iter_sse(response):
                if first_chunk:
                    first_chunk = False
                    yield ModelDelta(event_type="usage", raw_started=True)
                event = decode_json(data)
                match event.get("type", event_name):
                    case "message_start":
                        message = event["message"]
                        model = message.get("model")
                        usage.update(message.get("usage") or {})
                        for index, block in enumerate(message.get("content") or ()):
                            blocks[index] = block
                            if block.get("type") == "text" and block.get("text"):
                                yield ModelDelta(event_type="delta", text=block["text"])
                    case "content_block_start":
                        index, block = event["index"], event["content_block"]
                        if index in blocks or block.get("type") not in _BLOCK_TYPES:
                            raise ValueError("Anthropic returned an invalid or unsupported content block")
                        blocks[index] = block
                        open_blocks.add(index)
                        if block["type"] == "text" and block.get("text"):
                            yield ModelDelta(event_type="delta", text=block["text"])
                    case "content_block_delta":
                        index, delta = event["index"], event["delta"]
                        if index not in open_blocks:
                            raise ValueError("Anthropic returned a delta for a closed or unknown block")
                        delta_type = delta["type"]
                        if delta_type == "input_json_delta":
                            if blocks[index]["type"] != "tool_use":
                                raise ValueError("Anthropic returned arguments for a non-tool block")
                            if delta["partial_json"]:
                                arguments.setdefault(index, []).append(delta["partial_json"])
                        elif field := _BLOCK_DELTAS.get(delta_type):
                            value = delta[field]
                            fields = fragments.setdefault(index, {})
                            parts = fields.get(field)
                            if parts is None:
                                seed = blocks[index].get(field)
                                parts = fields[field] = [seed] if seed else []
                            parts.append(value)
                            if value and field == "text":
                                yield ModelDelta(event_type="delta", text=value)
                            elif value and field == "thinking":
                                yield ModelDelta(event_type="thought", text=value)
                    case "content_block_stop":
                        index = event["index"]
                        if index not in open_blocks:
                            raise ValueError("Anthropic returned a stop for a closed or unknown block")
                        open_blocks.remove(index)
                        for field, parts in fragments.pop(index, {}).items():
                            blocks[index][field] = "".join(parts)
                        if partial_json := arguments.pop(index, None):
                            blocks[index]["input"] = decode_json("".join(partial_json))
                    case "message_delta":
                        stop_reason = event["delta"].get("stop_reason") or stop_reason
                        usage.update(event.get("usage") or {})
                    case "message_stop":
                        ordered = [blocks[index] for index in sorted(blocks)]
                        calls = [self._tool_call(block) for block in ordered if block["type"] == "tool_use"]
                        complete = (
                            not open_blocks
                            and stop_reason in _SUCCESSFUL_STOPS
                            and bool(calls) == (stop_reason == "tool_use")
                        )
                        yield ModelDelta(
                            event_type="usage",
                            usage=self._usage(usage),
                            response_model=model,
                            finish_reason=stop_reason,
                            provider_metadata={"content": ordered} if complete and ordered else None,
                        )
                        if not complete:
                            raise ValueError("Anthropic did not complete successfully")
                        for call in calls:
                            yield call
                        return
                    case "error":
                        error = event.get("error") or {}
                        if status := _RETRYABLE_ERRORS.get(error.get("type", "")):
                            raise ProviderHTTPError(status)
                        raise ValueError("Anthropic returned a stream error")
        raise ValueError("Anthropic stream ended without message_stop")

    async def aclose(self) -> None:
        """Release the internally owned HTTP client."""
        await self._transport.aclose()

    def _history(self, messages: Sequence[AgentMessage]) -> list[dict[str, Any]]:
        history: list[dict[str, Any]] = []
        fragment, variant, build = self._history_memo.fragment, self.model, self._content_blocks
        for message in messages:
            if message.role == "system":
                continue
            role, content = fragment(message, variant, build)
            if not content:
                continue
            if history and history[-1]["role"] == role:
                history[-1]["content"].extend(content)
            else:
                history.append({"role": role, "content": list(content)})
        return history

    def _content_blocks(self, message: AgentMessage) -> tuple[str, list[dict[str, Any]]]:
        """Return the wire role and content blocks one message contributes.

        The memo shares the returned list between model steps, so callers copy it before extending.
        """
        role = message.role
        if role == "tool":
            return "user", [self._tool_output(message)]
        replay = message.provider_replay
        if (
            role == "assistant"
            and replay is not None
            and replay.provider_key == self.replay_key
            and replay.model == self.model
        ):
            signed: list[dict[str, Any]] = replay.state["content"]
            return role, signed
        content: list[dict[str, Any]] = [{"type": "text", "text": message.content}] if message.content else []
        content.extend(
            {"type": "tool_use", "id": call.id, "name": call.name, "input": call.arguments}
            for call in message.tool_calls
        )
        return role, content

    @staticmethod
    def _tool_output(message: AgentMessage) -> dict[str, Any]:
        if message.tool_call_id is None:
            raise ValueError("Anthropic tool output requires a call ID")
        result = message.tool_result
        block = {"type": "tool_result", "tool_use_id": message.tool_call_id, "content": message.content}
        if result is not None:
            if result.is_error:
                return {**block, "content": result.error or "Tool failed", "is_error": True}
            block["content"] = encode_json(result.output)
        return block

    @staticmethod
    def _tool_call(block: dict[str, Any]) -> ModelDelta:
        call_id, name, arguments = block.get("id"), block.get("name"), block.get("input")
        if not call_id or not name or not isinstance(arguments, dict):
            raise ValueError("Anthropic returned an invalid or incomplete tool call")
        return ModelDelta(event_type="tool_call", call_id=call_id, tool_name=name, arguments=arguments)

    @staticmethod
    def _usage(usage: dict[str, Any]) -> GenAiUsage | None:
        input_tokens, output_tokens = usage.get("input_tokens"), usage.get("output_tokens")
        if type(input_tokens) is not int or type(output_tokens) is not int:
            return None
        cached = usage.get("cache_read_input_tokens") or 0
        created = usage.get("cache_creation_input_tokens")
        return GenAiUsage(
            input_tokens=input_tokens + cached + (created or 0),
            output_tokens=output_tokens,
            cached_input_tokens=cached,
            cache_write_input_tokens=created,
        )
