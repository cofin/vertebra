"""Streaming Ollama adapter using the native NDJSON chat API."""

import base64
import secrets
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import aclosing
from copy import deepcopy
from functools import partial
from typing import Any, Literal

from vertebra._vertebra import AsyncHttpClient
from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers._http import (
    DEFAULT_MAX_BUFFERED_BYTES,
    DEFAULT_MAX_FRAME_BYTES,
    DEFAULT_MAX_HOPS,
    ProviderTransport,
    require_tool_call_id,
    stream_batches,
)
from vertebra.agent.providers._stream import BatchStreamMixin
from vertebra.agent.providers.chat import merge_generation_options, scoped_replay, tool_result_content, tool_schema
from vertebra.agent.providers.types import BinaryPart, ModelCapabilities, ServiceTier, TextPart
from vertebra.agent.runtime import GenerationOptions, ModelDelta

__all__ = ("OllamaProvider",)


class OllamaProvider(BatchStreamMixin):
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
        options: Mapping[str, Any] | None = None,
        replay_scope: str | None = None,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        max_buffered_bytes: int = DEFAULT_MAX_BUFFERED_BYTES,
        timeout_s: float | None = None,
        max_hops: int = DEFAULT_MAX_HOPS,
    ) -> None:
        self.model = model
        endpoint = base_url.rstrip("/")
        self.url = endpoint if endpoint.endswith("/api/chat") else f"{endpoint}/api/chat"
        self.api_key = api_key
        scope = replay_scope if replay_scope is not None else (secrets.token_hex(8) if client is not None else "")
        self.replay_key = f"ollama:chat:{self.url}:{scope}"
        self._think = think
        self._options = deepcopy(dict(options or {}))
        self._transport = ProviderTransport(
            client,
            max_frame_bytes=max_frame_bytes,
            max_buffered_bytes=max_buffered_bytes,
            timeout_s=timeout_s,
            max_hops=max_hops,
        )
        self._history_memo = WireHistoryMemo()

    @property
    def capabilities(self) -> ModelCapabilities:
        """Return declared wire and runtime capabilities for this Ollama provider."""
        return ModelCapabilities(
            supports_streaming=True,
            supports_tools=True,
            supports_multimodal=True,
            supports_structured_output=True,
            supports_thinking=True,
            supports_prompt_caching=False,
            supported_service_tiers=("standard",),
        )

    async def stream_chat_batches(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
        generation_options: GenerationOptions | None = None,
        service_tier: ServiceTier | None = None,
    ) -> AsyncGenerator[Sequence[ModelDelta]]:
        """Stream every ready delta per wake and hold tool calls until the native done frame arrives."""
        generation = merge_generation_options(context, generation_options)
        effective_tier = (
            service_tier if service_tier is not None else (generation.service_tier if generation is not None else None)
        )
        if effective_tier is not None and effective_tier != "standard":
            raise ValueError(f"Unsupported Ollama service tier: {effective_tier!r}")
        payload: dict[str, Any] = {
            "model": self.model,
            "messages": self._history(messages, system_instruction),
            "stream": True,
        }
        request_options = deepcopy(self._options)
        if generation is not None:
            if generation.temperature is not None:
                request_options["temperature"] = generation.temperature
            if generation.max_tokens is not None:
                request_options["num_predict"] = generation.max_tokens
            if generation.top_p is not None:
                request_options["top_p"] = generation.top_p
            if generation.top_k is not None:
                request_options["top_k"] = generation.top_k
            if generation.seed is not None:
                request_options["seed"] = generation.seed
            if generation.stop_sequences is not None:
                if generation.stop_sequences:
                    request_options["stop"] = list(generation.stop_sequences)
                else:
                    request_options.pop("stop", None)
            if generation.output_schema is not None:
                payload["format"] = dict(generation.output_schema)
        if request_options:
            payload["options"] = request_options
        if self._think is not None:
            payload["think"] = self._think
        if tools:
            payload["tools"] = [tool_schema(tool) for tool in tools]
        cleaned_key = self.api_key.strip() if isinstance(self.api_key, str) else ""
        headers = {"Authorization": f"Bearer {cleaned_key}"} if cleaned_key else {}
        stream = self._transport.open(self.url, headers=headers, payload=payload, dialect="ollama_ndjson")
        async with aclosing(
            stream_batches(
                stream,
                "Ollama did not complete successfully",
                ModelDelta,
                max_hops=self._transport.max_hops,
            )
        ) as batches:
            async for batch in batches:
                yield batch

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
                call_id = require_tool_call_id(message.tool_call_id)
                name = message.tool_result.name if message.tool_result is not None else None
                name = name or message.name or tool_names.get(call_id)
                if not name:
                    raise ValueError("Ollama tool result requires a tool name")
                history.append(fragment(message, (model, name), partial(build, tool_name=name)))
                continue
            if message.role == "assistant":
                tool_names.update((call.id, call.name) for call in message.tool_calls)
            history.append(fragment(message, shared_variant, build))
        return history

    def _wire_message(self, message: AgentMessage, tool_name: str | None = None) -> dict[str, Any]:
        if message.role == "tool":
            return {"role": message.role, "tool_name": tool_name, "content": tool_result_content(message)}
        if isinstance(message.content, str):
            wire: dict[str, Any] = {"role": message.role, "content": message.content}
        else:
            texts: list[str] = []
            images: list[str] = []
            for part in message.content:
                if isinstance(part, TextPart):
                    if part.text:
                        texts.append(part.text)
                elif isinstance(part, BinaryPart):
                    mime = part.mime_type.partition(";")[0].strip().lower()
                    if not mime.startswith("image/"):
                        raise ValueError(f"Ollama supports only image/* BinaryPart, got {part.mime_type!r}")
                    images.append(base64.b64encode(part.data).decode("ascii"))
                else:
                    raise ValueError("Ollama does not support FileUriPart content")
            wire = {"role": message.role, "content": "".join(texts)}
            if images:
                wire["images"] = images
        if message.role == "assistant":
            replay = scoped_replay(message, self.replay_key, self.model)
            if isinstance(replay.get("thinking"), str):
                wire["thinking"] = replay["thinking"]
            if isinstance(replay.get("tool_calls"), list):
                wire["tool_calls"] = replay["tool_calls"]
            elif message.tool_calls:
                wire["tool_calls"] = [
                    {"function": {"name": call.name, "arguments": call.arguments}} for call in message.tool_calls
                ]
        return wire
