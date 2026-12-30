"""Gemini Developer and Vertex AI streaming provider on the native HTTP stream."""

import asyncio
import base64
import os
import secrets
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import aclosing
from functools import partial
from typing import Any, Literal, cast

import msgspec

from vertebra._vertebra import (
    AsyncGcpTokenCache,
    AsyncHttpClient,
    GcpTokenSnapshot,
    HttpClientError,
    ProviderDeltaBatch,
    ProviderStream,
)
from vertebra.agent.agents import DEFAULT_AGENT_MODEL, AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.core.validation import (
    is_googleapis_https_url,
    require_positive_finite,
    validate_resource_segment,
)
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers._http import (
    DEFAULT_MAX_BUFFERED_BYTES,
    DEFAULT_MAX_FRAME_BYTES,
    DEFAULT_MAX_HOPS,
    ProviderHttpError,
    ProviderTransport,
    require_tool_call_id,
    stream_batches,
)
from vertebra.agent.providers._stream import BatchStreamMixin
from vertebra.agent.providers.types import BinaryPart, ModelCapabilities, ServiceTier, TextPart
from vertebra.agent.runtime import GENERATION_OPTIONS_CONTEXT_KEY, GenerationOptions, ModelDelta
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.concurrency import fail_after
from vertebra.utils.serializers import encode_json

__all__ = ("GoogleGenAIProvider",)

_GEMINI_INTERACTIONS_CAPABILITIES = ModelCapabilities(
    supports_streaming=True,
    supports_tools=True,
    supports_multimodal=True,
    supports_structured_output=True,
    supports_thinking=True,
    supports_prompt_caching=True,
    supported_service_tiers=("standard", "flex", "priority", "deferred"),
)
_GEMINI_GENERATE_CONTENT_CAPABILITIES = ModelCapabilities(
    supports_streaming=True,
    supports_tools=True,
    supports_multimodal=True,
    supports_structured_output=True,
    supports_thinking=True,
    supports_prompt_caching=True,
    supported_service_tiers=("standard", "flex", "priority"),
)


class GoogleGenAIProvider(BatchStreamMixin):
    """Stream Gemini responses from the Developer or Vertex AI REST API on the native provider stream."""

    def __init__(
        self,
        model: str | None = None,
        api_key: str | None = None,
        client: AsyncHttpClient | None = None,
        *,
        vertexai: bool | None = None,
        project: str | None = None,
        location: str | None = None,
        api_mode: Literal["generate_content", "interactions"] = "generate_content",
        thinking: bool = False,
        base_url: str | None = None,
        token_cache: AsyncGcpTokenCache | None = None,
        replay_scope: str | None = None,
        temperature: float | None = None,
        max_tokens: int | None = None,
        top_p: float | None = None,
        top_k: int | None = None,
        stop_sequences: Sequence[str] | None = None,
        safety_settings: Sequence[Mapping[str, str]] | None = None,
        deferred_poll_initial_s: float = 5.0,
        deferred_poll_max_s: float = 30.0,
        deferred_poll_timeout_s: float = 3600.0,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        max_buffered_bytes: int = DEFAULT_MAX_BUFFERED_BYTES,
        timeout_s: float | None = None,
        max_hops: int = DEFAULT_MAX_HOPS,
    ) -> None:
        if api_mode not in ("generate_content", "interactions"):
            raise ValueError("Unknown Gemini API mode")
        validated_safety = _validate_safety_settings(safety_settings, api_mode=api_mode)
        initial_s = require_positive_finite(deferred_poll_initial_s, "deferred_poll_initial_s")
        max_s = require_positive_finite(deferred_poll_max_s, "deferred_poll_max_s")
        deferred_timeout_s = require_positive_finite(deferred_poll_timeout_s, "deferred_poll_timeout_s")
        if max_s < initial_s:
            raise ValueError("deferred_poll_max_s must be greater than or equal to deferred_poll_initial_s")
        self.model = model if model is not None else ("gemini-4-neon" if thinking else DEFAULT_AGENT_MODEL)
        self._thinking_level = "HIGH" if thinking else ("LOW" if model is None else None)
        if vertexai is None:
            env_vertex = os.getenv("GOOGLE_GENAI_USE_ENTERPRISE", os.getenv("GOOGLE_GENAI_USE_VERTEXAI", ""))
            vertexai = bool(project or location or env_vertex.lower() in ("true", "1"))
        if vertexai:
            project = project or os.getenv("GOOGLE_CLOUD_PROJECT")
            location = location or os.getenv("GOOGLE_CLOUD_LOCATION")
            if (
                api_mode == "interactions" or self.model in (DEFAULT_AGENT_MODEL, "gemini-4-neon")
            ) and location not in ("global", "us", "eu"):
                raise ValueError("Vertex AI requires a location of global, us, or eu for the selected API or model")
            if api_key is not None and (project is not None or location is not None):
                raise ValueError("Use Google Cloud credentials with a Vertex AI project or location")
        elif project is not None or location is not None:
            raise ValueError("A Google Cloud project or location requires Vertex AI")
        if project is not None:
            project = validate_resource_segment(project, "project")
        if location is not None:
            location = validate_resource_segment(location, "location")
        self.api_key = api_key
        self.vertexai = vertexai
        self.project = project
        self.location = location
        self.api_mode = api_mode
        self.base_url = base_url.rstrip("/") if base_url else None
        self.provider_name = "gcp.vertex_ai" if vertexai else "gcp.gemini"
        self.operation = "generate_content"
        scope = replay_scope if replay_scope is not None else (secrets.token_hex(8) if client is not None else "")
        self.replay_key = (
            f"{self.provider_name}:{api_mode}:rest:{project or ''}:{location or ''}:{self.base_url or ''}:{scope}"
        )
        self._token_cache = token_cache
        self._uses_ambient_adc = token_cache is None
        self._transport = ProviderTransport(
            client,
            max_frame_bytes=max_frame_bytes,
            max_buffered_bytes=max_buffered_bytes,
            timeout_s=timeout_s,
            max_hops=max_hops,
        )
        self._history_memo = WireHistoryMemo()
        self._safety_settings = validated_safety
        self._deferred_poll_initial_s = initial_s
        self._deferred_poll_max_s = max_s
        self._deferred_poll_timeout_s = deferred_timeout_s
        self._generation_defaults = GenerationOptions(
            temperature=temperature,
            max_tokens=max_tokens,
            top_p=top_p,
            top_k=top_k,
            stop_sequences=tuple(stop_sequences) if stop_sequences is not None else None,
        )

    @property
    def capabilities(self) -> ModelCapabilities:
        """Return declared wire and runtime capabilities for this Gemini provider."""
        return (
            _GEMINI_INTERACTIONS_CAPABILITIES
            if self.api_mode == "interactions"
            else _GEMINI_GENERATE_CONTENT_CAPABILITIES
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
        """Stream every ready delta per wake, complete tool calls, and measured usage with opaque replay."""
        instruction = "\n\n".join(
            part
            for part in (system_instruction, *(msg.text_content for msg in messages if msg.role == "system"))
            if part
        )
        interactions = self.api_mode == "interactions"
        options = self._generation_options(context, generation_options)
        effective_tier = service_tier if service_tier is not None else options.service_tier
        if effective_tier is not None:
            if effective_tier not in ("standard", "flex", "priority", "deferred"):
                raise ValueError(f"Unsupported Google service tier: {effective_tier!r}")
            if effective_tier == "deferred" and not interactions:
                raise ValueError("Service tier 'deferred' requires api_mode='interactions'")
        url = self._url()
        if interactions and effective_tier == "deferred":
            payload = self._interactions_payload(
                messages, tools, instruction, options, service_tier=effective_tier, deferred=True
            )
            yield await self._poll_deferred_interaction(url, payload, service_tier=effective_tier)
            return

        payload = (
            self._interactions_payload(messages, tools, instruction, options, service_tier=effective_tier)
            if interactions
            else self._generate_content_payload(messages, tools, instruction, options, service_tier=effective_tier)
        )
        dialect: Literal["gemini_interactions", "gemini_generate_content"] = (
            "gemini_interactions" if interactions else "gemini_generate_content"
        )
        token_field = "continuation_token" if interactions else "continuationToken"
        incomplete_message = (
            "Gemini Interactions did not complete successfully"
            if interactions
            else "Gemini GenerateContent did not complete successfully"
        )
        merge_replay = self._merge_interactions_replay if interactions else self._merge_generate_content_replay
        snapshot: GcpTokenSnapshot | None = None

        async def open_stream(request_payload: dict[str, Any]) -> ProviderStream:
            nonlocal snapshot
            headers, snapshot = await self._auth_headers(service_tier=effective_tier)
            if interactions:
                headers["Accept"] = "text/event-stream"
            return self._transport.open(url, headers=headers, payload=request_payload, dialect=dialect)

        def next_hop(token: str) -> ProviderStream:
            return cast("ProviderStream", _AsyncHopStream(lambda: open_stream({**payload, token_field: token})))

        yielded_any = False
        retried = False
        while True:
            stream = await open_stream(payload)
            batches = stream_batches(
                stream,
                incomplete_message,
                ModelDelta,
                next_hop=next_hop,
                merge_replay=merge_replay,
                max_hops=self._transport.max_hops,
            )
            try:
                async with aclosing(batches):
                    async for batch in batches:
                        yielded_any = True
                        yield batch
            except ProviderHttpError as error:
                if error.status_code == 401 and snapshot is not None and self._token_cache is not None:
                    if not retried:
                        self._token_cache.invalidate(snapshot.generation)
                    if not retried and not yielded_any:
                        retried = True
                        continue
                raise
            else:
                return

    async def aclose(self) -> None:
        """Release the internally owned HTTP client."""
        await self._transport.aclose()

    def _url(self) -> str:
        if not self.vertexai:
            base = self.base_url or "https://generativelanguage.googleapis.com"
            if self.api_mode == "interactions":
                return f"{base}/v1beta/interactions"
            return f"{base}/v1beta/models/{self.model}:streamGenerateContent?alt=sse"
        location = self.location or "global"
        if self.base_url:
            base = self.base_url
        elif location == "global":
            base = "https://aiplatform.googleapis.com"
        elif location in ("us", "eu"):
            base = f"https://aiplatform.{location}.rep.googleapis.com"
        else:
            base = f"https://{location}-aiplatform.googleapis.com"
        scope = f"/v1beta1/projects/{self.project}/locations/{location}" if self.project else "/v1beta1"
        if self.api_mode == "interactions":
            return f"{base}{scope}/interactions"
        return f"{base}{scope}/publishers/google/models/{self.model}:streamGenerateContent?alt=sse"

    async def _auth_headers(
        self, *, service_tier: ServiceTier | None = None
    ) -> tuple[dict[str, str], GcpTokenSnapshot | None]:
        url = self._url()
        if self.api_key:
            api_key: str | None = self.api_key
        elif self.vertexai:
            api_key = None
        else:
            env_key = os.getenv("GOOGLE_API_KEY") or os.getenv("GEMINI_API_KEY")
            if env_key and self.base_url is not None and not is_googleapis_https_url(url):
                raise ValueError("Gemini Developer API requires an explicit api_key for non-googleapis.com base_url")
            api_key = env_key
        if api_key:
            headers: dict[str, str] = {"x-goog-api-key": api_key}
            if self.vertexai and service_tier == "priority":
                headers["X-Vertex-AI-LLM-Shared-Request-Type"] = "priority"
            return headers, None
        if not self.vertexai:
            raise ValueError("Gemini requires an API key")
        if self._uses_ambient_adc and self.base_url is not None and not is_googleapis_https_url(url):
            raise ValueError("Ambient Google Cloud ADC credentials cannot be sent outside https://*.googleapis.com")
        if self._token_cache is None:
            self._token_cache = AsyncGcpTokenCache()
        snapshot = await self._token_cache.get_token()
        headers = {"Authorization": f"Bearer {snapshot.access_token}"}
        if snapshot.quota_project_id:
            headers["x-goog-user-project"] = snapshot.quota_project_id
        if service_tier == "priority":
            headers["X-Vertex-AI-LLM-Shared-Request-Type"] = "priority"
        return headers, snapshot

    async def _request_json_with_auth_retry(
        self,
        method: str,
        url: str,
        *,
        payload: Mapping[str, Any] | None = None,
        service_tier: ServiceTier | None = None,
    ) -> dict[str, Any]:
        retried = False
        while True:
            headers, snapshot = await self._auth_headers(service_tier=service_tier)
            try:
                return await self._transport.request_json(method, url, headers=headers, payload=payload)
            except ProviderHttpError as error:
                if error.status_code == 401 and snapshot is not None and self._token_cache is not None and not retried:
                    self._token_cache.invalidate(snapshot.generation)
                    retried = True
                    continue
                raise

    async def _poll_deferred_interaction(
        self,
        url: str,
        payload: Mapping[str, Any],
        *,
        service_tier: ServiceTier | None,
    ) -> list[ModelDelta]:
        async with fail_after(self._deferred_poll_timeout_s):
            hops = 1
            interaction = await self._request_json_with_auth_retry(
                "POST", url, payload=payload, service_tier=service_tier
            )
            status = interaction.get("status")
            if status not in _DEFERRED_TERMINAL_STATUSES:
                interaction_id = interaction.get("id")
                if not isinstance(interaction_id, str) or not interaction_id:
                    raise ValueError("Gemini Interactions deferred response missing interaction id")
                validated_id = validate_resource_segment(interaction_id, "interaction_id")
                poll_url = f"{url.rstrip('/')}/{validated_id}"
                delay = self._deferred_poll_initial_s
                while status not in _DEFERRED_TERMINAL_STATUSES:
                    if hops >= self._transport.max_hops:
                        raise ValueError(
                            f"Gemini Interactions deferred polling exceeded max_hops={self._transport.max_hops}"
                        )
                    await asyncio.sleep(delay)
                    delay = min(self._deferred_poll_max_s, delay * 2.0)
                    hops += 1
                    interaction = await self._request_json_with_auth_retry("GET", poll_url, service_tier=service_tier)
                    status = interaction.get("status")
        if status in _DEFERRED_ERROR_STATUSES:
            raise ValueError(f"Gemini Interactions deferred request {status}")
        return self._decode_deferred_interaction(interaction, str(status))

    @staticmethod
    def _decode_deferred_interaction(interaction: Mapping[str, Any], status: str) -> list[ModelDelta]:
        content_deltas: list[ModelDelta] = []
        tool_call_deltas: list[ModelDelta] = []
        replay_steps: list[dict[str, Any]] = []
        raw_steps = interaction.get("steps")
        if isinstance(raw_steps, list):
            for step in raw_steps:
                if not isinstance(step, dict):
                    continue
                step_type = step.get("type")
                if step_type == "user_input":
                    continue
                replay_steps.append(step)
                if step_type == "model_output":
                    content = step.get("content")
                    if isinstance(content, list):
                        for part in content:
                            if isinstance(part, dict) and part.get("type") == "text":
                                text = part.get("text")
                                if isinstance(text, str) and text:
                                    content_deltas.append(ModelDelta(event_type="delta", text=text))
                elif step_type == "thought":
                    summary = step.get("summary")
                    items = summary if isinstance(summary, list) else step.get("content")
                    if isinstance(items, list):
                        for part in items:
                            if isinstance(part, dict) and part.get("type") == "text":
                                text = part.get("text")
                                if isinstance(text, str) and text:
                                    content_deltas.append(ModelDelta(event_type="thought", text=text))
                elif step_type == "function_call":
                    tool_call_deltas.append(GoogleGenAIProvider._decode_interaction_call(step))
        elif isinstance(raw_outputs := interaction.get("outputs"), list):
            for item in raw_outputs:
                if not isinstance(item, dict):
                    continue
                item_type = item.get("type")
                if item_type == "text":
                    text = item.get("text")
                    if isinstance(text, str) and text:
                        content_deltas.append(ModelDelta(event_type="delta", text=text))
                        replay_steps.append({"type": "model_output", "content": [{"type": "text", "text": text}]})
                elif item_type == "thought":
                    text = item.get("text")
                    if isinstance(text, str) and text:
                        content_deltas.append(ModelDelta(event_type="thought", text=text))
                    replay_steps.append(item)
                elif item_type == "function_call":
                    tool_call_deltas.append(GoogleGenAIProvider._decode_interaction_call(item))
                    replay_steps.append(item)

        usage = GoogleGenAIProvider._decode_interaction_usage(interaction.get("usage"))
        replay = {"steps": replay_steps} if replay_steps else None
        raw_model = interaction.get("model")
        response_model = raw_model if isinstance(raw_model, str) else None
        usage_delta = ModelDelta(
            event_type="usage",
            usage=usage,
            response_model=response_model,
            finish_reason=status,
            cost_usd=None,
            provider_metadata=replay,
        )
        return [
            ModelDelta(event_type="usage", raw_started=True),
            *content_deltas,
            usage_delta,
            *tool_call_deltas,
        ]

    @staticmethod
    def _decode_interaction_call(step: Mapping[str, Any]) -> ModelDelta:
        call_id = step.get("id")
        name = step.get("name")
        arguments = step.get("arguments")
        if not isinstance(call_id, str) or not call_id or not isinstance(name, str) or not name:
            raise ValueError("Gemini Interactions returned an invalid function_call step")
        if arguments is None:
            parsed_args: dict[str, Any] = {}
        elif isinstance(arguments, dict):
            parsed_args = dict(arguments)
        else:
            raise ValueError("Gemini Interactions function arguments must be a JSON object")
        return ModelDelta(
            event_type="tool_call",
            call_id=call_id,
            tool_name=name,
            arguments=parsed_args,
        )

    @staticmethod
    def _decode_interaction_usage(raw_usage: Any) -> GenAiUsage | None:
        if not isinstance(raw_usage, Mapping):
            return None
        input_tokens = raw_usage.get("total_input_tokens")
        output_tokens = raw_usage.get("total_output_tokens")
        if (
            not isinstance(input_tokens, int)
            or isinstance(input_tokens, bool)
            or not isinstance(output_tokens, int)
            or isinstance(output_tokens, bool)
        ):
            return None
        thought_tokens = raw_usage.get("total_thought_tokens", 0)
        cached_tokens = raw_usage.get("total_cached_tokens", 0)
        return GenAiUsage(
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            thought_tokens=(
                thought_tokens if isinstance(thought_tokens, int) and not isinstance(thought_tokens, bool) else 0
            ),
            cached_input_tokens=(
                cached_tokens if isinstance(cached_tokens, int) and not isinstance(cached_tokens, bool) else 0
            ),
            cache_write_input_tokens=None,
        )

    def _generation_options(
        self,
        context: AgentContext | None,
        generation_options: GenerationOptions | None = None,
    ) -> GenerationOptions:
        raw = context.metadata.get(GENERATION_OPTIONS_CONTEXT_KEY) if context is not None else None
        ctx_opts = raw if isinstance(raw, GenerationOptions) else None
        layers = tuple(
            layer for layer in (generation_options, ctx_opts, self._generation_defaults) if layer is not None
        )

        def pick(attr: str) -> Any:
            for layer in layers:
                value = getattr(layer, attr)
                if value is not None:
                    return value
            return None

        merged_extra: dict[str, Any] = {}
        for layer in reversed(layers):
            if layer.extra:
                merged_extra.update(layer.extra)

        return GenerationOptions(
            temperature=pick("temperature"),
            max_tokens=pick("max_tokens"),
            top_p=pick("top_p"),
            top_k=pick("top_k"),
            stop_sequences=pick("stop_sequences"),
            seed=pick("seed"),
            output_schema=pick("output_schema"),
            service_tier=pick("service_tier"),
            tool_choice=pick("tool_choice"),
            prompt_cache_key=pick("prompt_cache_key"),
            extra=merged_extra,
        )

    def _build_generation_config(self, options: GenerationOptions, *, interactions: bool) -> dict[str, Any]:
        config: dict[str, Any] = {}
        if self._thinking_level is not None:
            if interactions:
                config["thinking_level"] = self._thinking_level.lower()
            else:
                config["thinkingConfig"] = {"thinkingLevel": self._thinking_level}
        for attr, gc_key, ic_key in _GOOGLE_GENERATION_FIELDS:
            value = getattr(options, attr)
            if value is not None:
                config[ic_key if interactions else gc_key] = value
        if options.stop_sequences:
            config["stop_sequences" if interactions else "stopSequences"] = list(options.stop_sequences)
        if not interactions and options.output_schema is not None:
            config["responseMimeType"] = "application/json"
            config["responseJsonSchema"] = dict(options.output_schema)
        return config

    def _generate_content_payload(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        instruction: str,
        options: GenerationOptions,
        *,
        service_tier: ServiceTier | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"contents": self._generate_content_history(messages)}
        if instruction:
            payload["systemInstruction"] = {"parts": [{"text": instruction}]}
        if tools:
            payload["tools"] = [
                {
                    "functionDeclarations": [
                        {"name": tool.name, "description": tool.description, "parametersJsonSchema": tool.input_schema}
                        for tool in tools
                    ]
                }
            ]
        if options.tool_choice:
            payload["toolConfig"] = {"functionCallingConfig": _function_calling_config(options.tool_choice)}
        if options.prompt_cache_key:
            payload["cachedContent"] = options.prompt_cache_key
        if service_tier is not None:
            payload["serviceTier"] = _GENERATE_CONTENT_TIERS[service_tier]
        if self._safety_settings:
            payload["safetySettings"] = [dict(item) for item in self._safety_settings]
        payload["generationConfig"] = self._build_generation_config(options, interactions=False)
        return payload

    def _interactions_payload(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        instruction: str,
        options: GenerationOptions,
        *,
        service_tier: ServiceTier | None = None,
        deferred: bool = False,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "model": self.model,
            "input": self._interaction_history(messages),
            "tools": [
                {
                    "type": "function",
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.input_schema,
                }
                for tool in tools
            ],
            "store": deferred,
            "stream": not deferred,
        }
        if deferred:
            payload["background"] = True
        if instruction:
            payload["system_instruction"] = instruction
        if config := self._build_generation_config(options, interactions=True):
            payload["generation_config"] = config
        if options.output_schema is not None:
            payload["response_format"] = dict(options.output_schema)
            payload["response_mime_type"] = "application/json"
        if options.prompt_cache_key:
            payload["cached_content"] = options.prompt_cache_key
        if service_tier is not None:
            payload["service_tier"] = service_tier
        return payload

    @staticmethod
    def _merge_generate_content_replay(replays: list[dict[str, Any]]) -> dict[str, Any]:
        return {
            "parts": [part for replay in replays for part in replay.get("parts", ())],
            "call_ids": {key: value for replay in replays for key, value in replay.get("call_ids", {}).items()},
        }

    @staticmethod
    def _merge_interactions_replay(replays: list[dict[str, Any]]) -> dict[str, Any]:
        return {"steps": [step for replay in replays for step in replay.get("steps", ())]}

    def _generate_content_history(self, messages: Sequence[AgentMessage]) -> list[dict[str, Any]]:
        contents: list[dict[str, Any]] = []
        call_ids: dict[str, str | None] = {}
        previous_role = None
        fragment = self._history_memo.fragment
        base_variant = (self.api_mode, self.model, self.replay_key)
        for message in messages:
            if message.role == "system":
                continue
            replay = self._replay(message)
            if replay is not None and message.role == "assistant":
                parts = fragment(message, base_variant, self._gc_replay_parts)
                contents.append({"role": "model", "parts": list(parts)})
                call_ids.update(replay["call_ids"])
            elif message.role == "tool":
                _, call_id, _, _ = self._tool_result(message)
                native_id = call_ids.get(call_id, call_id)
                tool_variant = (self.api_mode, self.model, self.replay_key, native_id)
                part = fragment(message, tool_variant, partial(self._gc_tool_part, native_id=native_id))
                if previous_role == "tool":
                    contents[-1]["parts"].append(part)
                else:
                    contents.append({"role": "user", "parts": [part]})
            else:
                parts = fragment(message, base_variant, self._gc_message_parts)
                if parts:
                    contents.append({"role": "model" if message.role == "assistant" else "user", "parts": list(parts)})
            previous_role = message.role
        return contents

    def _interaction_history(self, messages: Sequence[AgentMessage]) -> list[dict[str, Any]]:
        steps: list[dict[str, Any]] = []
        fragment = self._history_memo.fragment
        base_variant = (self.api_mode, self.model, self.replay_key)
        for message in messages:
            steps.extend(fragment(message, base_variant, self._interaction_message_steps))
        return steps

    def _gc_replay_parts(self, message: AgentMessage) -> list[dict[str, Any]]:
        replay = self._replay(message)
        if replay is None:
            return []
        return list(replay["parts"])

    def _gc_tool_part(self, message: AgentMessage, *, native_id: str | None) -> dict[str, Any]:
        name, _, value, is_error = self._tool_result(message)
        response: dict[str, Any] = {"name": name, "response": {"error" if is_error else "output": value}}
        if native_id:
            response["id"] = native_id
        return {"functionResponse": response}

    @staticmethod
    def _gc_message_parts(message: AgentMessage) -> list[dict[str, Any]]:
        parts = _encode_generate_content_parts(message)
        parts.extend(
            {"functionCall": {"id": call.id, "name": call.name, "args": call.arguments}} for call in message.tool_calls
        )
        return parts

    def _interaction_message_steps(self, message: AgentMessage) -> list[dict[str, Any]]:
        replay = self._replay(message)
        if replay is not None and message.role == "assistant":
            return list(replay["steps"])
        if message.role == "tool":
            name, call_id, value, is_error = self._tool_result(message)
            return [
                {
                    "type": "function_result",
                    "call_id": call_id,
                    "name": name,
                    "is_error": is_error,
                    "result": msgspec.to_builtins(value) if isinstance(value, (str, dict)) else encode_json(value),
                }
            ]
        if message.role in ("user", "assistant"):
            built: list[dict[str, Any]] = []
            content_blocks = _encode_interaction_blocks(message)
            if content_blocks:
                kind = "user_input" if message.role == "user" else "model_output"
                built.append({"type": kind, "content": content_blocks})
            built.extend(
                {"type": "function_call", "name": call.name, "id": call.id, "arguments": call.arguments}
                for call in message.tool_calls
            )
            return built
        return []

    def _replay(self, message: AgentMessage) -> dict[str, Any] | None:
        replay = message.provider_replay
        if replay is not None and replay.provider_key == self.replay_key and replay.model == self.model:
            return replay.state
        return None

    @staticmethod
    def _tool_result(message: AgentMessage) -> tuple[str, str, Any, bool]:
        result = message.tool_result
        if result is not None:
            call_id = require_tool_call_id(result.call_id)
            return result.name, call_id, result.error if result.is_error else result.output, result.is_error
        call_id = require_tool_call_id(message.tool_call_id)
        return message.name or "", call_id, message.text_content, False


_GOOGLE_GENERATION_FIELDS: tuple[tuple[str, str, str], ...] = (
    ("temperature", "temperature", "temperature"),
    ("max_tokens", "maxOutputTokens", "max_output_tokens"),
    ("top_p", "topP", "top_p"),
    ("top_k", "topK", "top_k"),
    ("seed", "seed", "seed"),
)
_GENERATE_CONTENT_TIERS: dict[str, str] = {
    "standard": "STANDARD",
    "flex": "FLEX",
    "priority": "PRIORITY",
}
_DEFERRED_SUCCESS_STATUSES: frozenset[str] = frozenset({"completed", "requires_action"})
_DEFERRED_ERROR_STATUSES: frozenset[str] = frozenset({"failed", "cancelled", "incomplete"})
_DEFERRED_TERMINAL_STATUSES: frozenset[str] = _DEFERRED_SUCCESS_STATUSES | _DEFERRED_ERROR_STATUSES


def _validate_safety_settings(
    safety_settings: object,
    *,
    api_mode: Literal["generate_content", "interactions"],
) -> tuple[dict[str, str], ...] | None:
    if safety_settings is None:
        return None
    if api_mode == "interactions":
        raise ValueError("safety_settings is not supported in interactions api_mode")
    if isinstance(safety_settings, (str, bytes, Mapping)) or not isinstance(safety_settings, Sequence):
        raise ValueError("safety_settings must be a sequence of category/threshold mappings")
    validated: list[dict[str, str]] = []
    seen_categories: set[str] = set()
    for entry in safety_settings:
        if not isinstance(entry, Mapping):
            raise ValueError("Each safety_settings entry must be a mapping")
        category = entry.get("category")
        threshold = entry.get("threshold")
        if (
            not isinstance(category, str)
            or not category.strip()
            or not isinstance(threshold, str)
            or not threshold.strip()
        ):
            raise ValueError("safety_settings entries require non-empty category and threshold strings")
        if category in seen_categories:
            raise ValueError("Duplicate safety_settings category")
        seen_categories.add(category)
        validated.append({"category": category, "threshold": threshold})
    return tuple(validated)


def _function_calling_config(tool_choice: str) -> dict[str, Any]:
    if tool_choice == "auto":
        return {"mode": "AUTO"}
    if tool_choice == "none":
        return {"mode": "NONE"}
    if tool_choice == "required":
        return {"mode": "ANY"}
    return {"mode": "ANY", "allowedFunctionNames": [tool_choice]}


def _interaction_media_type(mime_type: str | None) -> str:
    if not mime_type:
        return "document"
    normalized = mime_type.partition(";")[0].strip().lower()
    if normalized.startswith("image/"):
        return "image"
    if normalized.startswith("audio/"):
        return "audio"
    if normalized.startswith("video/"):
        return "video"
    return "document"


def _encode_generate_content_parts(message: AgentMessage) -> list[dict[str, Any]]:
    if isinstance(message.content, str):
        return [{"text": message.content}] if message.content else []
    parts: list[dict[str, Any]] = []
    for part in message.content:
        if isinstance(part, TextPart):
            if part.text:
                parts.append({"text": part.text})
        elif isinstance(part, BinaryPart):
            parts.append(
                {
                    "inlineData": {
                        "mimeType": part.mime_type,
                        "data": base64.b64encode(part.data).decode("ascii"),
                    }
                }
            )
        else:
            file_data: dict[str, Any] = {"fileUri": part.uri}
            if part.mime_type is not None:
                file_data["mimeType"] = part.mime_type
            parts.append({"fileData": file_data})
    return parts


def _encode_interaction_blocks(message: AgentMessage) -> list[dict[str, Any]]:
    if isinstance(message.content, str):
        return [{"type": "text", "text": message.content}] if message.content else []
    blocks: list[dict[str, Any]] = []
    for part in message.content:
        if isinstance(part, TextPart):
            if part.text:
                blocks.append({"type": "text", "text": part.text})
        elif isinstance(part, BinaryPart):
            blocks.append(
                {
                    "type": _interaction_media_type(part.mime_type),
                    "mime_type": part.mime_type,
                    "data": base64.b64encode(part.data).decode("ascii"),
                }
            )
        else:
            block: dict[str, Any] = {
                "type": _interaction_media_type(part.mime_type),
                "uri": part.uri,
            }
            if part.mime_type is not None:
                block["mime_type"] = part.mime_type
            blocks.append(block)
    return blocks


class _AsyncHopStream:
    """Lazy ProviderStream adapter that refreshes auth headers on continuation hops."""

    def __init__(self, opener: Callable[[], Awaitable[ProviderStream]]) -> None:
        self._opener = opener
        self._stream: ProviderStream | None = None
        self.closed = False

    async def next_batch(self) -> ProviderDeltaBatch:
        if self._is_closed():
            raise HttpClientError("Provider stream is closed")
        if self._stream is None:
            opened = await self._opener()
            if self._is_closed():
                opened.close()
                raise HttpClientError("Provider stream is closed")
            self._stream = opened
        return await self._stream.next_batch()

    def close(self) -> None:
        self.closed = True
        if self._stream is not None:
            self._stream.close()

    def _is_closed(self) -> bool:
        return self.closed
