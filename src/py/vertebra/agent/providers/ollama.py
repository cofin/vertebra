"""Streaming Ollama adapter using the native NDJSON chat API."""

import secrets
from collections.abc import AsyncGenerator, AsyncIterator, Sequence
from contextlib import aclosing
from functools import partial
from typing import Any, Literal

from vertebra._vertebra import AsyncHttpClient
from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers._http import ProviderTransport, stream_batches
from vertebra.agent.providers.chat import _scoped_replay, _tool_result_content, _tool_schema
from vertebra.agent.runtime import ModelDelta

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
        client: AsyncHttpClient | None = None,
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
        self._transport = ProviderTransport(client)
        self._history_memo = WireHistoryMemo()

    async def stream_chat_batches(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncGenerator[Sequence[ModelDelta]]:
        """Stream every ready delta per wake and release tool calls after the done frame."""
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
        stream = self._transport.open(self.url, headers=headers, payload=payload, dialect="ollama_ndjson")
        async with aclosing(stream_batches(stream, "Ollama did not complete successfully", ModelDelta)) as batches:
            async for batch in batches:
                yield batch

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Stream text and hold tool calls until the native done frame arrives."""
        batches = self.stream_chat_batches(messages, tools, system_instruction, context=context)
        async with aclosing(batches):
            async for batch in batches:
                for delta in batch:
                    yield delta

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
