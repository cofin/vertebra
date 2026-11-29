"""Streaming Ollama adapter using the native NDJSON chat API."""

import secrets
from collections.abc import AsyncIterator, Sequence
from functools import partial
from typing import Any, Literal

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers._http import HttpProviderTransport, iter_provider_lines
from vertebra.agent.providers.chat import _scoped_replay, _token_count, _tool_result_content, _tool_schema
from vertebra.agent.runtime import ModelDelta
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json

__all__ = ("OllamaProvider",)


class OllamaProvider:
    """Stream a local or remote Ollama endpoint and replay native tool state."""

    provider_name = "ollama"
    operation = "chat"

    def __init__(
        self,
        model: str,
        *,
        base_url: str = "http://localhost:11434",
        api_key: str | None = None,
        client: Any | None = None,
        think: bool | Literal["low", "medium", "high"] | None = None,
        replay_scope: str | None = None,
    ) -> None:
        self.model = model
        endpoint = base_url.rstrip("/")
        self.url = endpoint if endpoint.endswith("/api/chat") else f"{endpoint}/api/chat"
        self.api_key = api_key
        scope = replay_scope if replay_scope is not None else (secrets.token_hex(8) if client is not None else "")
        self.replay_key = f"ollama:chat:{self.url}:{scope}"
        self._think = think
        self._transport = HttpProviderTransport(client)
        self._history_memo = WireHistoryMemo()

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Stream text and hold tool calls until the native done frame arrives."""
        payload: dict[str, Any] = {
            "model": self.model,
            "messages": self._history(messages, system_instruction),
            "stream": True,
        }
        if self._think is not None:
            payload["think"] = self._think
        if tools:
            payload["tools"] = [_tool_schema(tool) for tool in tools]
        headers = {"Authorization": f"Bearer {self.api_key}"} if self.api_key else {}
        first_chunk = True
        thinking: list[str] = []
        native_calls: list[dict[str, Any]] = []
        response_model: str | None = None
        terminal: dict[str, Any] | None = None
        async with self._transport.post(self.url, headers=headers, payload=payload) as response:
            async for line in iter_provider_lines(response):
                if not line.strip():
                    continue
                if first_chunk:
                    first_chunk = False
                    yield ModelDelta(event_type="usage", raw_started=True)
                event = decode_json(line)
                if not isinstance(event, dict) or event.get("error") is not None:
                    raise ValueError("Ollama returned a stream error")
                if isinstance(model := event.get("model"), str) and model:
                    response_model = model
                message = event.get("message") or {}
                if isinstance(reasoning := message.get("thinking"), str) and reasoning:
                    thinking.append(reasoning)
                native_calls.extend(message.get("tool_calls") or ())
                if isinstance(text := message.get("content"), str) and text:
                    yield ModelDelta(event_type="delta", text=text)
                if event.get("done") is True:
                    terminal = event
                    break

        if terminal is None:
            raise ValueError("Ollama stream ended without a done frame")
        finish_reason = terminal.get("done_reason")
        success = finish_reason in (None, "stop", "tool_calls")
        calls = [self._tool_call(call) for call in native_calls] if success else []
        if len({call.call_id for call in calls}) != len(calls):
            raise ValueError("Ollama returned duplicate tool call IDs")
        metadata: dict[str, Any] = {}
        if success and thinking:
            metadata["thinking"] = "".join(thinking)
        if success and native_calls:
            metadata["tool_calls"] = native_calls
        input_tokens = _token_count(terminal.get("prompt_eval_count"))
        output_tokens = _token_count(terminal.get("eval_count"))
        cached_tokens = _token_count(terminal.get("prompt_eval_cached_count")) or 0
        usage = (
            GenAiUsage(
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                cached_input_tokens=cached_tokens if cached_tokens <= input_tokens else 0,
            )
            if input_tokens is not None and output_tokens is not None
            else None
        )
        yield ModelDelta(
            event_type="usage",
            usage=usage,
            response_model=response_model,
            finish_reason=finish_reason if isinstance(finish_reason, str) else None,
            provider_metadata=metadata or None,
        )
        if not success:
            raise ValueError("Ollama did not complete successfully")
        for call in calls:
            yield call

    async def aclose(self) -> None:
        """Release the internally owned HTTP client."""
        await self._transport.aclose()

    def _history(self, messages: Sequence[AgentMessage], system_instruction: str) -> list[dict[str, Any]]:
        history: list[dict[str, Any]] = []
        tool_names: dict[str, str] = {}
        model = self.model
        shared_variant = (model, None)
        fragment = self._history_memo.fragment
        build = self._wire_message
        if system_instruction:
            history.append({"role": "system", "content": system_instruction})
        for message in messages:
            if message.role == "tool":
                name = message.tool_result.name if message.tool_result is not None else message.name
                name = name or tool_names.get(message.tool_call_id or "")
                if not name:
                    raise ValueError("Ollama tool result requires a tool name")
                history.append(fragment(message, (model, name), partial(build, tool_name=name)))
                continue
            if message.role == "assistant":
                tool_names.update((call.id, call.name) for call in message.tool_calls)
            history.append(fragment(message, shared_variant, build))
        return history

    def _wire_message(self, message: AgentMessage, tool_name: str | None = None) -> dict[str, Any]:
        wire: dict[str, Any] = {"role": message.role, "content": message.content}
        if message.role == "assistant":
            replay = _scoped_replay(message, self.replay_key, self.model)
            if isinstance(replay.get("thinking"), str):
                wire["thinking"] = replay["thinking"]
            if isinstance(replay.get("tool_calls"), list):
                wire["tool_calls"] = replay["tool_calls"]
            elif message.tool_calls:
                wire["tool_calls"] = [
                    {"function": {"name": call.name, "arguments": call.arguments}} for call in message.tool_calls
                ]
        elif message.role == "tool":
            wire["tool_name"] = tool_name
            wire["content"] = _tool_result_content(message)
        return wire

    @staticmethod
    def _tool_call(call: dict[str, Any]) -> ModelDelta:
        function = call.get("function") or {}
        name = function.get("name")
        arguments = function.get("arguments")
        call_id = call.get("id") or f"ollama-{secrets.token_hex(8)}"
        if not isinstance(name, str) or not name or not isinstance(arguments, dict) or not isinstance(call_id, str):
            raise ValueError("Ollama returned an invalid tool call")
        return ModelDelta(event_type="tool_call", call_id=call_id, tool_name=name, arguments=arguments)
