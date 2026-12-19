"""OpenAI and Azure OpenAI adapters for streaming stateless Responses."""

import base64
import os
import secrets
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import aclosing
from inspect import isawaitable
from typing import Any, Literal, TypedDict
from urllib.parse import urlsplit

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
from vertebra.agent.providers.chat import resolve_generation_options
from vertebra.agent.providers.types import (
    BinaryPart,
    ContentPart,
    ModelCapabilities,
    ServiceTier,
    TextPart,
)
from vertebra.agent.runtime import GenerationOptions, ModelDelta
from vertebra.utils.serializers import encode_json

__all__ = ("AzureOpenAIProvider", "OpenAIProvider", "OpenAIReasoning")

_OPENAI_BASE_URL = "https://api.openai.com/v1"
_RESPONSES_SERVICE_TIERS: dict[str, str] = {
    "standard": "default",
    "flex": "flex",
    "priority": "priority",
}


class OpenAIReasoning(TypedDict, total=False):
    """Responses reasoning settings supported by the selected model."""

    effort: Literal["none", "minimal", "low", "medium", "high", "xhigh", "max"]
    """Reasoning effort supported by the selected model."""
    summary: Literal["auto", "concise", "detailed"]
    """Level of detail for the reasoning summary."""


class OpenAIProvider(BatchStreamMixin):
    """Stream Responses API calls and retain their stateless replay items."""

    provider_name = "openai"

    def __init__(
        self,
        model: str,
        *,
        api_key: str | None = None,
        base_url: str = _OPENAI_BASE_URL,
        reasoning: OpenAIReasoning | None = None,
        max_output_tokens: int | None = None,
        temperature: float | None = None,
        top_p: float | None = None,
        client: AsyncHttpClient | None = None,
        replay_scope: str | None = None,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        max_buffered_bytes: int = DEFAULT_MAX_BUFFERED_BYTES,
        timeout_s: float | None = None,
        max_hops: int = DEFAULT_MAX_HOPS,
    ) -> None:
        self._generation_defaults = GenerationOptions(
            temperature=temperature,
            max_tokens=max_output_tokens,
            top_p=top_p,
        )
        self.model = model
        base_url = base_url.rstrip("/")
        self.api_key = (
            api_key if api_key is not None else (os.getenv("OPENAI_API_KEY") if base_url == _OPENAI_BASE_URL else None)
        )
        self.reasoning = dict(reasoning) if reasoning is not None else None
        self.max_output_tokens = max_output_tokens
        self.temperature = temperature
        self.top_p = top_p
        self.url = f"{base_url}/responses"
        scope = replay_scope if replay_scope is not None else (secrets.token_hex(8) if client is not None else "")
        self.replay_key = f"{self.provider_name}:{self.url}:{scope}"
        self._transport = ProviderTransport(
            client,
            max_frame_bytes=max_frame_bytes,
            max_buffered_bytes=max_buffered_bytes,
            timeout_s=timeout_s,
            max_hops=max_hops,
        )
        self._client_supplies_auth = client is not None
        self._history_memo = WireHistoryMemo()

    @property
    def capabilities(self) -> ModelCapabilities:
        """Return declared wire and runtime capabilities for this Responses provider."""
        return ModelCapabilities(
            supports_streaming=True,
            supports_tools=True,
            supports_multimodal=True,
            supports_structured_output=True,
            supports_thinking=True,
            supports_prompt_caching=True,
            supported_service_tiers=("standard", "flex", "priority"),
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
        previous_response_id: str | None = None,
    ) -> AsyncGenerator[Sequence[ModelDelta]]:
        """Stream every ready delta per wake and completed tool calls from one Responses request."""
        options = self._generation_options(context, generation_options)
        effective_tier = service_tier if service_tier is not None else options.service_tier
        if effective_tier is not None and effective_tier not in _RESPONSES_SERVICE_TIERS:
            raise ValueError(f"Unsupported Responses service tier: {effective_tier!r}")
        if previous_response_id is not None:
            raw_prev_id: Any = previous_response_id
        elif context is not None and "previous_response_id" in context.metadata:
            raw_prev_id = context.metadata["previous_response_id"]
        else:
            raw_prev_id = None
        if raw_prev_id is not None and (not isinstance(raw_prev_id, str) or not raw_prev_id.strip()):
            raise ValueError("previous_response_id must be a non-empty string")
        instructions = self._collect_instructions(system_instruction, messages)
        payload: dict[str, Any] = {
            "model": self.model,
            "input": self._history(messages),
            "include": ["reasoning.encrypted_content"],
            "store": False,
            "stream": True,
        }
        if instructions:
            payload["instructions"] = instructions
        if raw_prev_id is not None:
            payload["previous_response_id"] = raw_prev_id
        if self.reasoning is not None:
            payload["reasoning"] = self.reasoning
        if options.max_tokens is not None:
            payload["max_output_tokens"] = options.max_tokens
        if options.temperature is not None:
            payload["temperature"] = options.temperature
        if options.top_p is not None:
            payload["top_p"] = options.top_p
        if options.prompt_cache_key:
            payload["prompt_cache_key"] = options.prompt_cache_key
        if options.output_schema is not None:
            schema_name = options.output_schema.get("title")
            payload["text"] = {
                "format": {
                    "type": "json_schema",
                    "name": schema_name if isinstance(schema_name, str) and schema_name else "output",
                    "schema": dict(options.output_schema),
                }
            }
        if effective_tier is not None:
            payload["service_tier"] = _RESPONSES_SERVICE_TIERS[effective_tier]
        if tools:
            payload["tools"] = [
                {
                    "type": "function",
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.input_schema,
                    "strict": False,
                }
                for tool in tools
            ]
        if options.tool_choice:
            if options.tool_choice in ("auto", "none", "required"):
                payload["tool_choice"] = options.tool_choice
            else:
                payload["tool_choice"] = {"type": "function", "name": options.tool_choice}

        stream = self._transport.open(
            self.url, headers=await self._auth_headers(), payload=payload, dialect="responses"
        )
        async with aclosing(
            stream_batches(
                stream,
                "Responses did not complete successfully",
                ModelDelta,
                max_hops=self._transport.max_hops,
            )
        ) as batches:
            async for batch in batches:
                yield batch

    async def aclose(self) -> None:
        """Release the internally owned HTTP client."""
        await self._transport.aclose()

    def _generation_options(
        self,
        context: AgentContext | None,
        generation_options: GenerationOptions | None = None,
    ) -> GenerationOptions:
        return resolve_generation_options(context, generation_options, self._generation_defaults)

    async def _auth_headers(self) -> dict[str, str]:
        if not self.api_key:
            if self._client_supplies_auth:
                return {}
            raise ValueError("OpenAI requires an API key")
        return {"Authorization": f"Bearer {self.api_key}"}

    @staticmethod
    def _collect_instructions(system_instruction: str, messages: Sequence[AgentMessage]) -> str:
        parts: list[str] = []
        if system_instruction:
            parts.append(system_instruction)
        for message in messages:
            if message.role != "system":
                continue
            if isinstance(message.content, str):
                if message.content:
                    parts.append(message.content)
            else:
                text_chunks: list[str] = []
                for part in message.content:
                    if not isinstance(part, TextPart):
                        raise ValueError("Responses system messages support only text content")
                    if part.text:
                        text_chunks.append(part.text)
                if text_chunks:
                    parts.append("".join(text_chunks))
        return "\n\n".join(parts)

    def _history(self, messages: Sequence[AgentMessage]) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        fragment, variant, build = self._history_memo.fragment, self.model, self._input_items
        for message in messages:
            if message.role == "system":
                continue
            items.extend(fragment(message, variant, build))
        return items

    def _input_items(self, message: AgentMessage) -> list[dict[str, Any]]:
        """Return the input items one message contributes.

        The memo shares the returned list between model steps, so callers read it without mutating it.
        """
        replay = message.provider_replay
        if (
            message.role == "assistant"
            and replay is not None
            and replay.provider_key == self.replay_key
            and replay.model == self.model
        ):
            output: list[dict[str, Any]] = replay.state["output"]
            return output
        if message.role == "tool":
            call_id = require_tool_call_id(message.tool_call_id)
            result = message.tool_result
            text = message.text_content
            if result is not None:
                text = encode_json({"error": result.error}) if result.is_error else encode_json(result.output)
            return [{"type": "function_call_output", "call_id": call_id, "output": text}]
        if isinstance(message.content, str):
            items: list[dict[str, Any]] = (
                [{"role": message.role, "content": message.content}] if message.content else []
            )
        else:
            text_type = "output_text" if message.role == "assistant" else "input_text"
            parts = [
                _encode_responses_part(part, text_type=text_type)
                for part in message.content
                if not (isinstance(part, TextPart) and not part.text)
            ]
            items = [{"role": message.role, "content": parts}] if parts else []
        items.extend(
            {
                "type": "function_call",
                "call_id": call.id,
                "name": call.name,
                "arguments": encode_json(call.arguments),
            }
            for call in message.tool_calls
        )
        return items


class AzureOpenAIProvider(OpenAIProvider):
    """Stream Azure OpenAI v1 Responses using a deployment and Azure credentials."""

    provider_name = "azure.ai.openai"

    def __init__(
        self,
        deployment: str,
        *,
        endpoint: str | None = None,
        api_key: str | None = None,
        token_provider: Callable[[], str | Awaitable[str]] | None = None,
        reasoning: OpenAIReasoning | None = None,
        max_output_tokens: int | None = None,
        temperature: float | None = None,
        top_p: float | None = None,
        client: AsyncHttpClient | None = None,
        replay_scope: str | None = None,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        max_buffered_bytes: int = DEFAULT_MAX_BUFFERED_BYTES,
        timeout_s: float | None = None,
        max_hops: int = DEFAULT_MAX_HOPS,
    ) -> None:
        configured_endpoint = os.getenv("AZURE_OPENAI_ENDPOINT")
        endpoint = endpoint or configured_endpoint
        if not endpoint:
            raise ValueError("Azure OpenAI requires an endpoint")
        if api_key is not None and token_provider is not None:
            raise ValueError("Use an Azure API key or an access-token provider")
        key = api_key
        if token_provider is None and key is None and configured_endpoint is not None:
            location = urlsplit(endpoint)
            if (
                location.scheme == "https"
                and (location.hostname or "").endswith((".openai.azure.com", ".services.ai.azure.com"))
                and endpoint.rstrip("/").removesuffix("/openai/v1")
                == configured_endpoint.rstrip("/").removesuffix("/openai/v1")
            ):
                key = os.getenv("AZURE_OPENAI_API_KEY")
        base_url = endpoint.rstrip("/")
        if not base_url.endswith("/openai/v1"):
            base_url += "/openai/v1"
        super().__init__(
            deployment,
            api_key=key or "",
            base_url=base_url,
            reasoning=reasoning,
            max_output_tokens=max_output_tokens,
            temperature=temperature,
            top_p=top_p,
            client=client,
            replay_scope=replay_scope,
            max_frame_bytes=max_frame_bytes,
            max_buffered_bytes=max_buffered_bytes,
            timeout_s=timeout_s,
            max_hops=max_hops,
        )
        self.token_provider = token_provider

    async def _auth_headers(self) -> dict[str, str]:
        if self.token_provider is not None:
            token = self.token_provider()
            access_token = await token if isawaitable(token) else token
            if not access_token:
                raise ValueError("Azure OpenAI access-token provider returned no token")
            return {"Authorization": f"Bearer {access_token}"}
        if not self.api_key:
            if self._client_supplies_auth:
                return {}
            raise ValueError("Azure OpenAI requires an API key or an access-token provider")
        return {"api-key": self.api_key}


def _encode_responses_part(part: ContentPart, *, text_type: str) -> dict[str, Any]:
    if isinstance(part, TextPart):
        return {"type": text_type, "text": part.text}
    if isinstance(part, BinaryPart):
        mime = part.mime_type.partition(";")[0].strip().lower()
        data_uri = f"data:{mime};base64,{base64.b64encode(part.data).decode('ascii')}"
        if mime.startswith("image/"):
            return {"type": "input_image", "image_url": data_uri}
        file_item: dict[str, Any] = {"type": "input_file", "file_data": data_uri}
        if part.filename is not None:
            file_item["filename"] = part.filename
        return file_item
    mime = part.mime_type.partition(";")[0].strip().lower() if part.mime_type else ""
    if mime.startswith("image/"):
        return {"type": "input_image", "image_url": part.uri}
    file_url_item: dict[str, Any] = {"type": "input_file", "file_url": part.uri}
    if part.filename is not None:
        file_url_item["filename"] = part.filename
    return file_url_item
