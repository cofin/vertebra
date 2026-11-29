"""OpenAI and Azure OpenAI adapters for streaming stateless Responses."""

import os
import secrets
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from inspect import isawaitable
from typing import Any, Literal, TypedDict
from urllib.parse import urlsplit

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.providers._history import WireHistoryMemo
from vertebra.agent.providers._http import HttpProviderTransport, iter_sse
from vertebra.agent.runtime import ModelDelta
from vertebra.telemetry.genai import GenAiUsage
from vertebra.utils.serializers import decode_json, encode_json

__all__ = ("AzureOpenAIProvider", "OpenAIProvider", "OpenAIReasoning")

_OPENAI_BASE_URL = "https://api.openai.com/v1"


class OpenAIReasoning(TypedDict, total=False):
    """Responses reasoning settings supported by the selected model."""

    effort: Literal["none", "minimal", "low", "medium", "high", "xhigh", "max"]
    """Reasoning effort supported by the selected model."""
    summary: Literal["auto", "concise", "detailed"]
    """Level of detail for the reasoning summary."""


class OpenAIProvider:
    """Stream Responses API calls and retain their stateless replay items."""

    provider_name = "openai"

    def __init__(
        self,
        model: str,
        *,
        api_key: str | None = None,
        base_url: str = _OPENAI_BASE_URL,
        reasoning: OpenAIReasoning | None = None,
        client: Any | None = None,
        replay_scope: str | None = None,
    ) -> None:
        self.model = model
        base_url = base_url.rstrip("/")
        self.api_key = (
            api_key if api_key is not None else (os.getenv("OPENAI_API_KEY") if base_url == _OPENAI_BASE_URL else None)
        )
        self.reasoning = dict(reasoning) if reasoning is not None else None
        self.url = f"{base_url}/responses"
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
        """Stream text and completed tool calls from one Responses request."""
        payload: dict[str, Any] = {
            "model": self.model,
            "input": self._history(messages),
            "include": ["reasoning.encrypted_content"],
            "store": False,
            "stream": True,
        }
        if system_instruction:
            payload["instructions"] = system_instruction
        if self.reasoning is not None:
            payload["reasoning"] = self.reasoning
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

        items: dict[int, dict[str, Any]] = {}
        streamed_text: list[str] = []
        first_chunk = True
        async with self._transport.post(self.url, headers=await self._auth_headers(), payload=payload) as response:
            async for event_name, data in iter_sse(response):
                if first_chunk:
                    first_chunk = False
                    yield ModelDelta(event_type="usage", raw_started=True)
                if data == "[DONE]":
                    break
                event = decode_json(data)
                event_type = event.get("type", event_name)
                if event_type in ("response.output_text.delta", "response.refusal.delta") and event.get("delta"):
                    streamed_text.append(event["delta"])
                    yield ModelDelta(event_type="delta", text=event["delta"])
                elif event_type == "response.output_item.done":
                    items[event["output_index"]] = event["item"]
                elif event_type == "response.reasoning_summary_text.delta" and event.get("delta"):
                    yield ModelDelta(event_type="thought", text=event["delta"])
                elif event_type == "error":
                    raise ValueError("Responses returned a stream error")
                elif event_type in ("response.completed", "response.failed", "response.incomplete"):
                    terminal = event.get("response") or {}
                    status = terminal.get("status") or event_type.rsplit(".", 1)[-1]
                    usage = self._usage(terminal.get("usage") or {})
                    model = terminal.get("model")
                    if event_type != "response.completed" or status != "completed":
                        yield ModelDelta(event_type="usage", usage=usage, response_model=model, finish_reason=status)
                        raise ValueError("Responses did not complete successfully")
                    output = terminal.get("output")
                    if output is None:
                        output = [items[index] for index in sorted(items)]
                    else:
                        output = self._restore_reasoning(output, items)
                    calls = [self._tool_call(item) for item in output if item.get("type") == "function_call"]
                    confirmed = self._output_text(output)
                    published = "".join(streamed_text)
                    if confirmed and not confirmed.startswith(published):
                        raise ValueError("Responses terminal text differs from streamed text")
                    if suffix := confirmed[len(published) :]:
                        yield ModelDelta(event_type="delta", text=suffix)
                    yield ModelDelta(
                        event_type="usage",
                        usage=usage,
                        response_model=model,
                        finish_reason="tool_calls" if calls else status,
                        provider_metadata={"output": output} if output else None,
                    )
                    for call in calls:
                        yield call
                    return
        raise ValueError("Responses stream ended without a terminal event")

    async def aclose(self) -> None:
        """Release the internally owned HTTP client."""
        await self._transport.aclose()

    async def _auth_headers(self) -> dict[str, str]:
        if not self.api_key:
            if self._client_supplies_auth:
                return {}
            raise ValueError("OpenAI requires an API key")
        return {"Authorization": f"Bearer {self.api_key}"}

    def _history(self, messages: Sequence[AgentMessage]) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        fragment, variant, build = self._history_memo.fragment, self.model, self._input_items
        for message in messages:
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
            if message.tool_call_id is None:
                raise ValueError("Responses tool output requires a call ID")
            result = message.tool_result
            text = message.content
            if result is not None:
                text = encode_json({"error": result.error}) if result.is_error else encode_json(result.output)
            return [{"type": "function_call_output", "call_id": message.tool_call_id, "output": text}]
        items: list[dict[str, Any]] = [{"role": message.role, "content": message.content}] if message.content else []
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

    @staticmethod
    def _tool_call(item: dict[str, Any]) -> ModelDelta:
        if item.get("status", "completed") != "completed":
            raise ValueError("Responses returned an incomplete function call")
        call_id, name, arguments = item.get("call_id"), item.get("name"), item.get("arguments")
        if not call_id or not name or not isinstance(arguments, str):
            raise ValueError("Responses returned an invalid function call")
        decoded = decode_json(arguments)
        if not isinstance(decoded, dict):
            raise ValueError("Responses function arguments must be a JSON object")
        return ModelDelta(event_type="tool_call", call_id=call_id, tool_name=name, arguments=decoded)

    @staticmethod
    def _restore_reasoning(
        output: list[dict[str, Any]],
        completed_items: dict[int, dict[str, Any]],
    ) -> list[dict[str, Any]]:
        merged: list[dict[str, Any]] = []
        for index, item in enumerate(output):
            completed = completed_items.get(index, {})
            if (
                item.get("type") == completed.get("type") == "reasoning"
                and item.get("id") == completed.get("id")
                and not item.get("encrypted_content")
                and completed.get("encrypted_content")
            ):
                item = {**item, "encrypted_content": completed["encrypted_content"]}
            merged.append(item)
        return merged

    @staticmethod
    def _output_text(items: list[dict[str, Any]]) -> str:
        return "".join(
            content.get("text", "") if content["type"] == "output_text" else content.get("refusal", "")
            for item in items
            if item.get("type") == "message"
            for content in item.get("content", ())
            if content.get("type") in ("output_text", "refusal")
        )

    @staticmethod
    def _usage(usage: dict[str, Any]) -> GenAiUsage | None:
        input_tokens, output_tokens = usage.get("input_tokens"), usage.get("output_tokens")
        if type(input_tokens) is not int or type(output_tokens) is not int:
            return None
        reasoning = (usage.get("output_tokens_details") or {}).get("reasoning_tokens") or 0
        cached = (usage.get("input_tokens_details") or {}).get("cached_tokens") or 0
        return GenAiUsage(
            input_tokens=input_tokens,
            output_tokens=output_tokens - reasoning,
            thought_tokens=reasoning,
            cached_input_tokens=cached,
        )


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
        client: Any | None = None,
        replay_scope: str | None = None,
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
            client=client,
            replay_scope=replay_scope,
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
