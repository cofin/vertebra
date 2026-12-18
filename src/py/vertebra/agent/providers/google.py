"""Gemini Developer and Vertex AI streaming provider on the native HTTP stream."""

import os
import secrets
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import aclosing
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
from vertebra.agent.providers._http import ProviderHttpError, ProviderTransport, stream_batches
from vertebra.agent.providers._stream import BatchStreamMixin
from vertebra.agent.runtime import GENERATION_OPTIONS_CONTEXT_KEY, GenerationOptions, ModelDelta
from vertebra.utils.serializers import encode_json

__all__ = ("GoogleGenAIProvider",)

_GOOGLE_GENERATION_FIELDS: tuple[tuple[str, str, str], ...] = (
    ("temperature", "temperature", "temperature"),
    ("max_tokens", "maxOutputTokens", "max_output_tokens"),
    ("top_p", "topP", "top_p"),
    ("top_k", "topK", "top_k"),
)


class _AsyncHopStream:
    """Lazy ProviderStream adapter that refreshes auth headers on continuation hops."""

    def __init__(self, opener: Callable[[], Awaitable[ProviderStream]]) -> None:
        self._opener = opener
        self._stream: ProviderStream | None = None
        self.closed = False

    def _is_closed(self) -> bool:
        return self.closed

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
    ) -> None:
        if api_mode not in ("generate_content", "interactions"):
            raise ValueError("Unknown Gemini API mode")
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
        self._transport = ProviderTransport(client)
        self._generation_defaults = GenerationOptions(
            temperature=temperature,
            max_tokens=max_tokens,
            top_p=top_p,
            top_k=top_k,
            stop_sequences=tuple(stop_sequences) if stop_sequences is not None else None,
        )

    async def stream_chat_batches(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        system_instruction: str,
        *,
        context: AgentContext | None = None,
    ) -> AsyncGenerator[Sequence[ModelDelta]]:
        """Stream every ready delta per wake, complete tool calls, and measured usage with opaque replay."""
        instruction = "\n\n".join(
            part for part in (system_instruction, *(msg.content for msg in messages if msg.role == "system")) if part
        )
        interactions = self.api_mode == "interactions"
        options = self._generation_options(context)
        payload = (
            self._interactions_payload(messages, tools, instruction, options)
            if interactions
            else self._generate_content_payload(messages, tools, instruction, options)
        )
        url = self._url()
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
            headers, snapshot = await self._auth_headers()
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

    async def _auth_headers(self) -> tuple[dict[str, str], GcpTokenSnapshot | None]:
        api_key = self.api_key or (
            None if self.vertexai else os.getenv("GOOGLE_API_KEY") or os.getenv("GEMINI_API_KEY")
        )
        if api_key:
            return {"x-goog-api-key": api_key}, None
        if not self.vertexai:
            raise ValueError("Gemini requires an API key")
        if self._token_cache is None:
            self._token_cache = AsyncGcpTokenCache()
        snapshot = await self._token_cache.get_token()
        headers = {"Authorization": f"Bearer {snapshot.access_token}"}
        if snapshot.quota_project_id:
            headers["x-goog-user-project"] = snapshot.quota_project_id
        return headers, snapshot

    def _generation_options(self, context: AgentContext | None) -> GenerationOptions:
        raw = context.metadata.get(GENERATION_OPTIONS_CONTEXT_KEY) if context is not None else None
        if not isinstance(raw, GenerationOptions):
            return self._generation_defaults
        defaults = self._generation_defaults
        return GenerationOptions(
            temperature=raw.temperature if raw.temperature is not None else defaults.temperature,
            max_tokens=raw.max_tokens if raw.max_tokens is not None else defaults.max_tokens,
            top_p=raw.top_p if raw.top_p is not None else defaults.top_p,
            top_k=raw.top_k if raw.top_k is not None else defaults.top_k,
            stop_sequences=raw.stop_sequences if raw.stop_sequences is not None else defaults.stop_sequences,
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
        return config

    def _generate_content_payload(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        instruction: str,
        options: GenerationOptions,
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
        payload["generationConfig"] = self._build_generation_config(options, interactions=False)
        return payload

    def _interactions_payload(
        self,
        messages: Sequence[AgentMessage],
        tools: Sequence[Tool],
        instruction: str,
        options: GenerationOptions,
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
            "store": False,
            "stream": True,
        }
        if instruction:
            payload["system_instruction"] = instruction
        if config := self._build_generation_config(options, interactions=True):
            payload["generation_config"] = config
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
                part = {"functionResponse": response}
                if previous_role == "tool":
                    contents[-1]["parts"].append(part)
                else:
                    contents.append({"role": "user", "parts": [part]})
            else:
                parts: list[dict[str, Any]] = [{"text": message.content}] if message.content else []
                parts.extend(
                    {"functionCall": {"id": call.id, "name": call.name, "args": call.arguments}}
                    for call in message.tool_calls
                )
                if parts:
                    contents.append({"role": "model" if message.role == "assistant" else "user", "parts": parts})
            previous_role = message.role
        return contents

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
