"""Streaming Chat Completions adapters for OpenRouter and compatible APIs."""

import os
import secrets
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import aclosing
from copy import deepcopy
from hashlib import sha256
from typing import Any, Literal

import msgspec

from vertebra._vertebra import AsyncHttpClient
from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers._http import ProviderTransport, stream_batches
from vertebra.agent.providers._stream import BatchStreamMixin
from vertebra.agent.runtime import GENERATION_OPTIONS_CONTEXT_KEY, GenerationOptions, ModelDelta
from vertebra.utils.serializers import encode_json, encode_json_bytes

__all__ = ("OpenAICompatibleProvider", "OpenRouterProvider")

type ChatProfile = Literal["openai", "groq", "deepseek", "mistral", "xai", "vllm", "openrouter"]


class OpenAICompatibleProvider(BatchStreamMixin):
    """Configure one Chat Completions endpoint and its supported wire fields."""

    operation = "chat"

    def __init__(
        self,
        model: str,
        *,
        profile: ChatProfile = "openai",
        base_url: str | None = None,
        api_key: str | None = None,
        client: AsyncHttpClient | None = None,
        request_options: Mapping[str, Any] | None = None,
        provider_policy: Mapping[str, Any] | None = None,
        replay_scope: str | None = None,
    ) -> None:
        if profile not in _PROFILES:
            raise ValueError("Unknown Chat Completions provider profile")
        config = _PROFILES[profile]
        endpoint = (base_url or config.base_url).rstrip("/")
        self.model = model
        self.provider_name = profile
        self.url = endpoint if endpoint.endswith("/chat/completions") else f"{endpoint}/chat/completions"
        self.api_key = api_key
        if api_key is None and endpoint == config.base_url:
            self.api_key = os.getenv(config.key_env)
        scope = replay_scope if replay_scope is not None else (secrets.token_hex(8) if client is not None else "")
        self.replay_key = f"{profile}:chat.completions:{self.url}:{scope}"
        self._profile = config
        self._transport = ProviderTransport(client)
        self._history_memo = WireHistoryMemo()
        self._options = deepcopy(dict(request_options or {}))
        if _REQUEST_FIELDS.intersection(self._options):
            raise ValueError("Chat Completions options cannot override runtime request fields")
        if config.include_usage:
            self._options.setdefault("stream_options", {"include_usage": True})
        if profile == "openrouter":
            self._options["provider"] = {
                "allow_fallbacks": False,
                "require_parameters": True,
                **deepcopy(dict(provider_policy or {})),
            }
            routing = {field: self._options[field] for field in _OPENROUTER_ROUTING_FIELDS if field in self._options}
            canonical = msgspec.to_builtins(routing, order="deterministic")
            self.replay_key += f":{sha256(encode_json_bytes(canonical)).hexdigest()}"
        elif provider_policy is not None:
            raise ValueError("Provider routing policy is supported by OpenRouter")

    async def stream_chat_batches(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncGenerator[Sequence[ModelDelta]]:
        """Stream visible output as ready deltas per wake and release tool calls after complete accounting."""
        history = self._history(messages, system_instruction)
        payload = {**deepcopy(self._options), "model": self.model, "messages": history, "stream": True}
        if (options := context_generation_options(context)) is not None:
            _apply_chat_generation_options(payload, options)
        if tools:
            payload["tools"] = [tool_schema(tool) for tool in tools]
        headers = {"Authorization": f"Bearer {self.api_key}"} if self.api_key else {}
        stream = self._transport.open(
            self.url, headers=headers, payload=payload, dialect="openai_chat", variant=self.provider_name
        )
        async with aclosing(
            stream_batches(stream, "Chat Completions did not complete successfully", ModelDelta)
        ) as batches:
            async for batch in batches:
                yield batch

    async def aclose(self) -> None:
        """Release the internally owned HTTP client."""
        await self._transport.aclose()

    def _history(self, messages: Sequence[AgentMessage], system_instruction: str) -> list[dict[str, Any]]:
        history: list[dict[str, Any]] = []
        mistral = self.provider_name == "mistral"
        aliases = self._mistral_call_aliases(messages) if mistral else {}
        model = self.model
        shared_variant = (model, None)
        fragment = self._history_memo.fragment

        def build(message: AgentMessage) -> dict[str, Any]:
            return self._wire_message(message, aliases)

        if system_instruction:
            history.append({"role": "system", "content": system_instruction})
        for message in messages:
            variant = (model, _alias_key(message, aliases)) if mistral else shared_variant
            history.append(fragment(message, variant, build))
        return history

    def _wire_message(self, message: AgentMessage, aliases: Mapping[str, str]) -> dict[str, Any]:
        wire: dict[str, Any] = {"role": message.role, "content": message.content}
        if message.role == "assistant":
            replay = scoped_replay(message, self.replay_key, self.model)
            if isinstance(replay.get("tool_calls"), list):
                wire["tool_calls"] = replay["tool_calls"]
            elif message.tool_calls:
                wire["tool_calls"] = [
                    {
                        "id": aliases.get(call.id, call.id),
                        "type": "function",
                        "function": {"name": call.name, "arguments": encode_json(call.arguments)},
                    }
                    for call in message.tool_calls
                ]
            if self.provider_name == "mistral" and isinstance(replay.get("content"), list):
                wire["content"] = replay["content"]
            if self.provider_name == "openrouter" and replay.get("reasoning_details"):
                wire["reasoning_details"] = replay["reasoning_details"]
            elif (field := self._profile.reasoning_field) is not None and isinstance(replay.get(field), str):
                wire[field] = replay[field]
        elif message.role == "tool":
            wire["content"] = tool_result_content(message)
            call_id = message.tool_call_id
            wire["tool_call_id"] = aliases.get(call_id, call_id) if call_id is not None else None
        return wire

    def _mistral_call_aliases(self, messages: Sequence[AgentMessage]) -> dict[str, str]:
        """Map foreign IDs to the format required by older Mistral tokenizers."""
        ids = dict.fromkeys(
            call.id for message in messages if message.role == "assistant" for call in message.tool_calls
        )
        reserved = {call_id for call_id in ids if len(call_id) == 9 and call_id.isascii() and call_id.isalnum()}
        for message in messages:
            replay = scoped_replay(message, self.replay_key, self.model)
            if message.role == "assistant" and isinstance(native_calls := replay.get("tool_calls"), list):
                reserved.update(call["id"] for call in native_calls)

        used = reserved.copy()
        aliases: dict[str, str] = {}
        for call_id in ids:
            if call_id in reserved:
                continue
            candidate = sha256(call_id.encode()).hexdigest()[:9]
            attempt = 0
            while candidate in used:
                attempt += 1
                candidate = sha256(f"{call_id}:{attempt}".encode()).hexdigest()[:9]
            aliases[call_id] = candidate
            used.add(candidate)
        return aliases


class OpenRouterProvider(OpenAICompatibleProvider):
    """Stream OpenRouter responses with explicit upstream routing options."""

    def __init__(
        self,
        model: str,
        *,
        base_url: str | None = None,
        api_key: str | None = None,
        client: AsyncHttpClient | None = None,
        request_options: Mapping[str, Any] | None = None,
        provider_policy: Mapping[str, Any] | None = None,
        replay_scope: str | None = None,
    ) -> None:
        super().__init__(
            model,
            profile="openrouter",
            base_url=base_url,
            api_key=api_key,
            client=client,
            request_options=request_options,
            provider_policy=provider_policy,
            replay_scope=replay_scope,
        )


def context_generation_options(context: AgentContext | None) -> GenerationOptions | None:
    """Return validated per-turn generation options from ``context`` metadata when present."""
    options = context.metadata.get(GENERATION_OPTIONS_CONTEXT_KEY) if context is not None else None
    if options is not None and not isinstance(options, GenerationOptions):
        raise TypeError("agent.generation_options context metadata must be a GenerationOptions instance")
    return options


def _apply_chat_generation_options(payload: dict[str, Any], options: GenerationOptions) -> None:
    if options.temperature is not None:
        payload["temperature"] = options.temperature
    if options.max_tokens is not None:
        payload["max_tokens"] = options.max_tokens
    if options.top_p is not None:
        payload["top_p"] = options.top_p
    if options.stop_sequences is not None:
        if options.stop_sequences:
            payload["stop"] = list(options.stop_sequences)
        else:
            payload.pop("stop", None)


def tool_schema(tool: Tool) -> dict[str, Any]:
    """Build an OpenAI-compatible function tool schema dict for ``tool``."""
    return {
        "type": "function",
        "function": {"name": tool.name, "description": tool.description, "parameters": tool.input_schema},
    }


def tool_result_content(message: AgentMessage) -> str:
    """Serialize a tool result message into its wire text content."""
    result = message.tool_result
    if result is None:
        return message.content
    if result.is_error:
        return encode_json({"error": result.error})
    return result.output if isinstance(result.output, str) else encode_json(result.output)


def scoped_replay(message: AgentMessage, replay_key: str, model: str) -> Mapping[str, Any]:
    """Return provider replay state when it matches ``replay_key`` and ``model``."""
    replay = message.provider_replay
    if replay is not None and replay.provider_key == replay_key and replay.model == model:
        return replay.state
    return {}


class _Profile(msgspec.Struct, frozen=True, gc=False):
    base_url: str
    key_env: str
    include_usage: bool = False
    reasoning_field: str | None = None


_PROFILES: dict[ChatProfile, _Profile] = {
    "openai": _Profile("https://api.openai.com/v1", "OPENAI_API_KEY", True),
    "groq": _Profile("https://api.groq.com/openai/v1", "GROQ_API_KEY"),
    "deepseek": _Profile("https://api.deepseek.com", "DEEPSEEK_API_KEY", True, "reasoning_content"),
    "mistral": _Profile("https://api.mistral.ai/v1", "MISTRAL_API_KEY"),
    "xai": _Profile("https://api.x.ai/v1", "XAI_API_KEY"),
    "vllm": _Profile("http://localhost:8000/v1", "VLLM_API_KEY", True),
    "openrouter": _Profile("https://openrouter.ai/api/v1", "OPENROUTER_API_KEY", False, "reasoning"),
}
_REQUEST_FIELDS = {"model", "messages", "stream", "n", "tools", "functions", "function_call", "provider"}
_OPENROUTER_ROUTING_FIELDS = ("models", "plugins", "preset", "provider", "route", "service_tier", "session_id")


def _alias_key(message: AgentMessage, aliases: Mapping[str, str]) -> tuple[str, ...]:
    """Return the wire IDs a message's fragment depends on."""
    if message.role == "assistant":
        return tuple(aliases.get(call.id, call.id) for call in message.tool_calls)
    if message.role == "tool" and (call_id := message.tool_call_id) is not None:
        return (aliases.get(call_id, call_id),)
    return ()
