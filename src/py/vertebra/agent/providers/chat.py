"""Streaming Chat Completions adapters for OpenRouter and compatible APIs."""

import os
import secrets
import sys
from collections.abc import AsyncIterator, Mapping, Sequence
from copy import deepcopy
from hashlib import sha256
from typing import Any, Literal

import msgspec

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers._http import HttpProviderTransport, iter_sse
from vertebra.agent.runtime import ModelDelta
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json, encode_json, encode_json_bytes

__all__ = ("OpenAICompatibleProvider", "OpenRouterProvider")

type ChatProfile = Literal["openai", "groq", "deepseek", "mistral", "xai", "vllm", "openrouter"]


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
_LEXICAL_OUTPUT_FIELDS = {"text", "refusal"}
_OPENROUTER_ROUTING_FIELDS = ("models", "plugins", "preset", "provider", "route", "service_tier", "session_id")


def _tool_schema(tool: Tool) -> dict[str, Any]:
    return {
        "type": "function",
        "function": {"name": tool.name, "description": tool.description, "parameters": tool.input_schema},
    }


def _tool_result_content(message: AgentMessage) -> str:
    result = message.tool_result
    if result is None:
        return message.content
    if result.is_error:
        return encode_json({"error": result.error})
    return result.output if isinstance(result.output, str) else encode_json(result.output)


def _scoped_replay(message: AgentMessage, replay_key: str, model: str) -> Mapping[str, Any]:
    replay = message.provider_replay
    if replay is not None and replay.provider_key == replay_key and replay.model == model:
        return replay.state
    return {}


def _alias_key(message: AgentMessage, aliases: Mapping[str, str]) -> tuple[str, ...]:
    """Return the wire IDs a message's fragment depends on."""
    if message.role == "assistant":
        return tuple(aliases.get(call.id, call.id) for call in message.tool_calls)
    if message.role == "tool" and (call_id := message.tool_call_id) is not None:
        return (aliases.get(call_id, call_id),)
    return ()


def _token_count(count: Any) -> int | None:
    return count if type(count) is int and count >= 0 else None


def _usage(data: Mapping[str, Any]) -> GenAiUsage | None:
    input_tokens = _token_count(data.get("prompt_tokens"))
    completion_tokens = _token_count(data.get("completion_tokens"))
    if input_tokens is None or completion_tokens is None:
        return None
    completion = data.get("completion_tokens_details") or {}
    prompt = data.get("prompt_tokens_details") or {}
    thoughts = min(completion_tokens, _token_count(completion.get("reasoning_tokens")) or 0)
    cache_read = _token_count(prompt.get("cached_tokens"))
    if cache_read is None:
        cache_read = _token_count(data.get("prompt_cache_hit_tokens")) or 0
    return GenAiUsage(
        input_tokens=input_tokens,
        output_tokens=completion_tokens - thoughts,
        thought_tokens=thoughts,
        cached_input_tokens=cache_read,
        cache_write_input_tokens=_token_count(prompt.get("cache_write_tokens")),
    )


def _cost(data: Mapping[str, Any]) -> float | None:
    cost = data.get("cost")
    if isinstance(cost, (int, float)) and not isinstance(cost, bool) and 0 <= cost <= sys.float_info.max:
        return float(cost)
    return None


class _Call(msgspec.Struct, gc=False):
    id: str = ""
    name: str = ""
    fragments: list[str] = msgspec.field(default_factory=list)
    native_arguments: dict[str, Any] | None = None

    def append(self, item: Mapping[str, Any], *, native_arguments: bool) -> None:
        if item.get("type") not in (None, "function"):
            raise ValueError("Chat Completions returned an unsupported tool call")
        if call_id := item.get("id"):
            if not isinstance(call_id, str) or self.id not in ("", call_id):
                raise ValueError("Chat Completions returned an invalid tool call ID")
            self.id = call_id
        function = item.get("function") or {}
        if name := function.get("name"):
            if not isinstance(name, str) or self.name not in ("", name):
                raise ValueError("Chat Completions returned an invalid tool name")
            self.name = name
        if (arguments := function.get("arguments")) is not None:
            if (
                native_arguments
                and isinstance(arguments, dict)
                and not self.fragments
                and self.native_arguments is None
            ):
                self.native_arguments = arguments
            elif isinstance(arguments, str) and self.native_arguments is None:
                self.fragments.append(arguments)
            else:
                raise ValueError("Chat Completions returned invalid tool arguments")

    def complete(self) -> tuple[ModelDelta, dict[str, Any]]:
        if not self.id or not self.name or (not self.fragments and self.native_arguments is None):
            raise ValueError("Chat Completions returned an incomplete tool call")
        wire_arguments = self.native_arguments if self.native_arguments is not None else "".join(self.fragments)
        arguments = decode_json(wire_arguments) if isinstance(wire_arguments, str) else wire_arguments
        if not isinstance(arguments, dict):
            raise ValueError("Chat Completions tool arguments must be a JSON object")
        return ModelDelta(event_type="tool_call", call_id=self.id, tool_name=self.name, arguments=arguments), {
            "id": self.id,
            "type": "function",
            "function": {"name": self.name, "arguments": wire_arguments},
        }


class _ChatStream(msgspec.Struct, gc=False):
    calls: dict[int, _Call] = msgspec.field(default_factory=dict)
    reasoning_details: list[dict[str, Any]] = msgspec.field(default_factory=list)
    reasoning: list[str] = msgspec.field(default_factory=list)
    content_parts: list[dict[str, Any]] = msgspec.field(default_factory=list)
    mistral_text: list[str] = msgspec.field(default_factory=list)
    accounting: dict[str, Any] = msgspec.field(default_factory=dict)
    finish_reason: str | None = None
    response_model: str | None = None
    routed_provider: str | None = None

    def consume(self, event: dict[str, Any], profile: str, reasoning_field: str | None) -> list[str]:
        if isinstance(model := event.get("model"), str) and model:
            self.response_model = model
        if reasoning_field == "reasoning" and isinstance(routed_provider := event.get("provider"), str):
            self.routed_provider = routed_provider
        accounting = event.get("usage") or (event.get("x_groq") or {}).get("usage")
        if isinstance(accounting, dict):
            self.accounting.update(accounting)
        if not (choices := event.get("choices")):
            return []
        if len(choices) != 1 or choices[0].get("index", 0) != 0:
            raise ValueError("Chat Completions returned multiple choices for one agent step")
        choice = choices[0]
        delta = choice.get("delta") or {}
        finish = choice.get("finish_reason")
        if self.finish_reason is not None and (
            finish not in (None, self.finish_reason) or any(value for key, value in delta.items() if key != "role")
        ):
            raise ValueError("Chat Completions sent output after its finished choice")
        if finish is not None:
            if not isinstance(finish, str):
                raise ValueError("Chat Completions returned an invalid finish reason")
            self.finish_reason = finish
        mistral = profile == "mistral"
        for position, call in enumerate(delta.get("tool_calls") or ()):
            index = _token_count(call.get("index", position if mistral else None))
            if index is None:
                raise ValueError("Chat Completions returned a tool call without a valid index")
            self.calls.setdefault(index, _Call()).append(call, native_arguments=mistral)
        if reasoning_field is not None:
            reasoning = delta.get(reasoning_field)
            if reasoning_field == "reasoning":
                reasoning = reasoning or delta.get("reasoning_content")
                details = delta.get("reasoning_details")
                if isinstance(details, list):
                    self.reasoning_details.extend(details)
            if isinstance(reasoning, str):
                self.reasoning.append(reasoning)
        content = delta.get("content")
        texts: list[str] = []
        if isinstance(content, str) and content:
            texts.append(content)
            if mistral:
                self.mistral_text.append(content)
        elif isinstance(content, list):
            parts = [part for part in content if isinstance(part, dict)]
            if mistral and parts:
                self._flush_mistral_text()
                for part in parts:
                    self._append_mistral_part(part)
            texts.extend(
                part["text"]
                for part in parts
                if part.get("type") in _LEXICAL_OUTPUT_FIELDS and isinstance(part.get("text"), str)
            )
        if isinstance(refusal := delta.get("refusal"), str) and refusal:
            texts.append(refusal)
        return texts

    def _flush_mistral_text(self) -> None:
        if self.mistral_text:
            self.content_parts.append({"type": "text", "text": "".join(self.mistral_text)})
            self.mistral_text.clear()

    def _append_mistral_part(self, part: dict[str, Any]) -> None:
        previous = self.content_parts[-1] if self.content_parts else {}
        if part.get("type") == previous.get("type") == "thinking" and previous.get("closed") is False:
            thinking = previous.get("thinking") or []
            thinking.extend(part.get("thinking") or [])
            previous.update(part, thinking=thinking, closed=part.get("closed", True))
        else:
            self.content_parts.append(part)

    def metadata(self, reasoning_field: str | None) -> dict[str, Any]:
        metadata: dict[str, Any] = {}
        if self.reasoning_details:
            metadata["reasoning_details"] = self.reasoning_details
        elif reasoning_field is not None and self.reasoning:
            metadata[reasoning_field] = "".join(self.reasoning)
        if self.routed_provider is not None:
            metadata["routed_provider"] = self.routed_provider
        if self.content_parts:
            self._flush_mistral_text()
            metadata["content"] = self.content_parts
        return metadata


class OpenAICompatibleProvider:
    """Configure one Chat Completions endpoint and its supported wire fields."""

    operation = "chat"

    def __init__(
        self,
        model: str,
        *,
        profile: ChatProfile = "openai",
        base_url: str | None = None,
        api_key: str | None = None,
        client: Any | None = None,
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
        self._transport = HttpProviderTransport(client)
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

    async def stream_chat(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncIterator[ModelDelta]:
        """Stream visible output and release tool calls after complete accounting."""
        history = self._history(messages, system_instruction)
        payload = {**self._options, "model": self.model, "messages": history, "stream": True}
        if tools:
            payload["tools"] = [_tool_schema(tool) for tool in tools]
        headers = {"Authorization": f"Bearer {self.api_key}"} if self.api_key else {}
        state = _ChatStream()
        first_chunk = True
        done = False
        async with self._transport.post(self.url, headers=headers, payload=payload) as response:
            async for event_name, data in iter_sse(response):
                if first_chunk:
                    first_chunk = False
                    yield ModelDelta(event_type="usage", raw_started=True)
                if data == "[DONE]" and event_name != "error":
                    done = True
                    break
                event = decode_json(data)
                if event_name == "error" or not isinstance(event, dict) or event.get("error") is not None:
                    raise ValueError("Chat Completions returned a stream error")
                for delta in state.consume(event, self.provider_name, self._profile.reasoning_field):
                    yield ModelDelta(event_type="delta", text=delta)

        if not done or state.finish_reason is None:
            raise ValueError("Chat Completions stream ended without a terminal event")
        success = (state.finish_reason == "stop" and not state.calls) or (
            state.finish_reason == "tool_calls" and bool(state.calls)
        )
        calls = [state.calls[index].complete() for index in sorted(state.calls)] if success else []
        if len({call.call_id for call, _ in calls}) != len(calls):
            raise ValueError("Chat Completions returned duplicate tool call IDs")
        metadata = state.metadata(self._profile.reasoning_field) if success else {}
        if calls:
            metadata["tool_calls"] = [wire for _, wire in calls]
        yield ModelDelta(
            event_type="usage",
            usage=_usage(state.accounting),
            response_model=state.response_model,
            finish_reason=state.finish_reason,
            cost_usd=_cost(state.accounting) if self.provider_name == "openrouter" else None,
            provider_metadata=metadata or None,
        )
        if not success:
            raise ValueError("Chat Completions did not complete successfully")
        for call, _ in calls:
            yield call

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
            replay = _scoped_replay(message, self.replay_key, self.model)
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
            wire["content"] = _tool_result_content(message)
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
            replay = _scoped_replay(message, self.replay_key, self.model)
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
        client: Any | None = None,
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
