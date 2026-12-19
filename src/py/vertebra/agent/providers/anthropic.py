"""Anthropic Messages streaming with signed assistant content replay."""

import base64
import os
import re
import secrets
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import aclosing
from typing import Any, Literal, Required, TypedDict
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

__all__ = ("AnthropicOutputConfig", "AnthropicProvider", "AnthropicThinking")

_ANTHROPIC_BASE_URL = "https://api.anthropic.com/v1"
_HEADER_NAME_RE = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")
_RESERVED_ANTHROPIC_HEADERS: frozenset[str] = frozenset(
    {
        "host",
        "content-length",
        "transfer-encoding",
        "content-type",
        "authorization",
        "x-api-key",
        "anthropic-version",
        "anthropic-beta",
    }
)
_ANTHROPIC_SERVICE_TIERS: dict[str, str] = {
    "standard": "standard_only",
    "priority": "auto",
}


def _normalized_anthropic_origin(url: str) -> tuple[str, str, int | None] | None:
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    if not scheme or not host:
        return None
    port = parsed.port
    if port is None:
        if scheme == "https":
            port = 443
        elif scheme == "http":
            port = 80
    return (scheme, host, port)


def _validate_anthropic_beta(tokens: object) -> tuple[str, ...]:
    if isinstance(tokens, (str, bytes)) or not isinstance(tokens, Sequence):
        raise ValueError("anthropic_beta must be a sequence of beta tokens")
    validated: list[str] = []
    for token in tokens:
        if (
            not isinstance(token, str)
            or not token
            or not token.strip()
            or "," in token
            or any(ch in token for ch in ("\r", "\n", "\x00"))
            or any(ch.isspace() for ch in token)
        ):
            raise ValueError("Invalid anthropic_beta token")
        validated.append(token)
    return tuple(dict.fromkeys(validated))


def _validate_extra_headers(extra_headers: object) -> tuple[tuple[str, str], ...]:
    if extra_headers is None:
        return ()
    if not isinstance(extra_headers, Mapping):
        raise ValueError("extra_headers must be a mapping")
    validated: list[tuple[str, str]] = []
    seen: set[str] = set()
    for name, value in extra_headers.items():
        if not isinstance(name, str) or not isinstance(value, str):
            raise ValueError("extra_headers names and values must be strings")
        if not _HEADER_NAME_RE.match(name):
            raise ValueError("Invalid HTTP header name in extra_headers")
        if "\r" in value or "\n" in value or "\x00" in value:
            raise ValueError("Invalid HTTP header value in extra_headers")
        lower = name.lower()
        if lower in _RESERVED_ANTHROPIC_HEADERS:
            raise ValueError("Reserved Anthropic header cannot be overridden")
        if lower in seen:
            raise ValueError("Duplicate header name in extra_headers")
        seen.add(lower)
        validated.append((name, value))
    return tuple(validated)


class AnthropicThinking(TypedDict, total=False):
    """Thinking configuration accepted by the selected Claude model."""

    type: Required[Literal["adaptive", "enabled", "disabled"]]
    """Control whether and how the model reasons before responding."""
    budget_tokens: int
    """Token budget for explicit thinking mode."""
    display: Literal["summarized", "omitted"]
    """Display mode for any reasoning summary returned by the API."""


class AnthropicOutputConfig(TypedDict, total=False):
    """Provider-specific effort and JSON output options."""

    effort: Literal["low", "medium", "high", "xhigh", "max"]
    """Reasoning effort supported by the selected model."""
    format: "_OutputFormat"
    """JSON Schema for structured output."""


class AnthropicProvider(BatchStreamMixin):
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
        temperature: float | None = None,
        top_p: float | None = None,
        top_k: int | None = None,
        stop_sequences: Sequence[str] | None = None,
        anthropic_beta: Sequence[str] = (),
        extra_headers: Mapping[str, str] | None = None,
        client: AsyncHttpClient | None = None,
        replay_scope: str | None = None,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        max_buffered_bytes: int = DEFAULT_MAX_BUFFERED_BYTES,
        timeout_s: float | None = None,
        max_hops: int = DEFAULT_MAX_HOPS,
    ) -> None:
        if isinstance(max_tokens, bool) or max_tokens <= 0:
            raise ValueError("Anthropic max_tokens must be positive")
        validated_beta = _validate_anthropic_beta(anthropic_beta)
        validated_extra_headers = _validate_extra_headers(extra_headers)
        stops = tuple(stop_sequences) if stop_sequences is not None else None
        self._generation_defaults = GenerationOptions(
            temperature=temperature,
            max_tokens=max_tokens,
            top_p=top_p,
            top_k=top_k,
            stop_sequences=stops,
        )
        self.model = model
        base_url = base_url.rstrip("/")
        self._is_default_endpoint = _normalized_anthropic_origin(base_url) == _normalized_anthropic_origin(
            _ANTHROPIC_BASE_URL
        )
        self.api_key = (
            api_key if api_key is not None else (os.getenv("ANTHROPIC_API_KEY") if self._is_default_endpoint else None)
        )
        self.max_tokens = max_tokens
        self.anthropic_version = anthropic_version
        self.anthropic_beta = validated_beta
        self._extra_headers = validated_extra_headers
        self.thinking = dict(thinking) if thinking is not None else None
        self.output_config = dict(output_config) if output_config is not None else None
        self.temperature = temperature
        self.top_p = top_p
        self.top_k = top_k
        self.stop_sequences = stops
        self.url = f"{base_url}/messages"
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
        """Return declared wire and runtime capabilities for this Anthropic provider."""
        return ModelCapabilities(
            supports_streaming=True,
            supports_tools=True,
            supports_multimodal=True,
            supports_structured_output=True,
            supports_thinking=True,
            supports_prompt_caching=True,
            supported_service_tiers=("standard", "priority"),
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
        """Stream every ready delta per wake for one Messages request and release calls only after message_stop."""
        cleaned_key = self.api_key.strip() if isinstance(self.api_key, str) else ""
        if self._is_default_endpoint and not cleaned_key and not self._client_supplies_auth:
            raise ValueError("Anthropic requires an API key")
        options = self._generation_options(context, generation_options)
        effective_tier = service_tier if service_tier is not None else options.service_tier
        if effective_tier is not None and effective_tier not in _ANTHROPIC_SERVICE_TIERS:
            raise ValueError(f"Unsupported Anthropic service tier: {effective_tier!r}")
        system = [message.text_content for message in messages if message.role == "system" and message.text_content]
        if system_instruction:
            system.insert(0, system_instruction)
        max_tokens = options.max_tokens if options.max_tokens is not None else self.max_tokens
        payload: dict[str, Any] = {
            "model": self.model,
            "max_tokens": max_tokens,
            "messages": self._history(messages),
            "stream": True,
        }
        if options.temperature is not None:
            payload["temperature"] = options.temperature
        if options.top_p is not None:
            payload["top_p"] = options.top_p
        if options.top_k is not None:
            payload["top_k"] = options.top_k
        if options.stop_sequences:
            payload["stop_sequences"] = list(options.stop_sequences)
        if system:
            system_text = "\n\n".join(system)
            if options.prompt_cache_key:
                payload["system"] = [{"type": "text", "text": system_text, "cache_control": {"type": "ephemeral"}}]
            else:
                payload["system"] = system_text
        if self.thinking is not None:
            payload["thinking"] = self.thinking
        output_config = dict(self.output_config) if self.output_config is not None else {}
        if options.output_schema is not None:
            output_config["format"] = {"type": "json_schema", "schema": dict(options.output_schema)}
        if output_config:
            payload["output_config"] = output_config
        if tools:
            payload["tools"] = [
                {"name": tool.name, "description": tool.description, "input_schema": tool.input_schema}
                for tool in tools
            ]
        if options.tool_choice:
            if options.tool_choice == "auto":
                payload["tool_choice"] = {"type": "auto"}
            elif options.tool_choice == "none":
                payload["tool_choice"] = {"type": "none"}
            elif options.tool_choice == "required":
                payload["tool_choice"] = {"type": "any"}
            else:
                payload["tool_choice"] = {"type": "tool", "name": options.tool_choice}
        if effective_tier is not None:
            payload["service_tier"] = _ANTHROPIC_SERVICE_TIERS[effective_tier]

        headers: dict[str, str] = dict(self._extra_headers)
        headers["anthropic-version"] = self.anthropic_version
        if self.anthropic_beta:
            headers["anthropic-beta"] = ",".join(self.anthropic_beta)
        if cleaned_key:
            headers["x-api-key"] = cleaned_key
        stream = self._transport.open(self.url, headers=headers, payload=payload, dialect="anthropic")
        async with aclosing(
            stream_batches(
                stream,
                "Anthropic did not complete successfully",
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
        if isinstance(message.content, str):
            content: list[dict[str, Any]] = [{"type": "text", "text": message.content}] if message.content else []
        else:
            content = [
                _encode_anthropic_part(part)
                for part in message.content
                if not (isinstance(part, TextPart) and not part.text)
            ]
        content.extend(
            {"type": "tool_use", "id": call.id, "name": call.name, "input": call.arguments}
            for call in message.tool_calls
        )
        return role, content

    @staticmethod
    def _tool_output(message: AgentMessage) -> dict[str, Any]:
        call_id = require_tool_call_id(message.tool_call_id)
        result = message.tool_result
        block = {"type": "tool_result", "tool_use_id": call_id, "content": message.text_content}
        if result is not None:
            if result.is_error:
                return {**block, "content": result.error or "Tool failed", "is_error": True}
            block["content"] = encode_json(result.output)
        return block


class _OutputFormat(TypedDict):
    type: Literal["json_schema"]
    schema: dict[str, Any]


def _encode_anthropic_part(part: ContentPart) -> dict[str, Any]:
    if isinstance(part, TextPart):
        block: dict[str, Any] = {"type": "text", "text": part.text}
        if part.cache_control == "ephemeral":
            block["cache_control"] = {"type": "ephemeral"}
        return block
    if isinstance(part, BinaryPart):
        mime = part.mime_type.partition(";")[0].strip().lower()
        encoded = base64.b64encode(part.data).decode("ascii")
        if mime.startswith("image/"):
            return {"type": "image", "source": {"type": "base64", "media_type": mime, "data": encoded}}
        if mime == "application/pdf":
            return {"type": "document", "source": {"type": "base64", "media_type": "application/pdf", "data": encoded}}
        raise ValueError(f"Unsupported Anthropic binary MIME type: {part.mime_type!r}")
    mime = part.mime_type.partition(";")[0].strip().lower() if part.mime_type else ""
    block_type = "image" if mime.startswith("image/") else "document"
    return {"type": block_type, "source": {"type": "url", "url": part.uri}}
